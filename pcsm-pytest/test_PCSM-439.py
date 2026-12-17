import time

import pymongo
import pytest
from cluster import Cluster

RECOVERY_TIMEOUT = 90
DB = "pcsm439"
FIRST_DB = "pcsm439_first"
SECOND_DB = "pcsm439_second"
DOCS = 500
FILTERED_START = {"includeNamespaces": [f"{DB}.chosen"], "nsCollisionResolution": "dropColls",
                  "replNumWorkers": 2}
CHECKPOINTS_NS = "percona_clustersync_mongodb.checkpoints"
# Below the 5s /start deadline, so a held start save still answers ok
BLOCK_MS = 2500
# Checkpoint writes are serialized: a periodic save held ahead of the start save would push
# /start past its deadline, so periodic saves are moved out of the test window
def _checkpoint_failpoints(test):
    for mark in (pytest.mark.csync_env({"PCSM_RECOVERY_CHECKPOINT_INTERVAL": "1h"}),
                 pytest.mark.mongod_extra_args("--setParameter enableTestCommands=1"),
                 pytest.mark.mongos_extra_args("--setParameter enableTestCommands=1")):
        test = mark(test)
    return test


def _status(inst):
    """The /status body, or {} if the instance did not answer."""
    return inst.status().get("data") or {}


def _wait_state(inst, state, timeout=60):
    """Wait for a state and return the status body, or None on timeout."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        body = _status(inst)
        if body.get("state") == state:
            return body
        time.sleep(0.5)
    return None


def _checkpoint(dst_cluster):
    """The run PCSM persisted in its checkpoint on the target, {} if there is none."""
    client = pymongo.MongoClient(dst_cluster.connection)
    try:
        doc = client["percona_clustersync_mongodb"]["checkpoints"].find_one({"_id": "pcsm"})
        return (doc or {}).get("data") or {}
    finally:
        client.close()


def _seed(src_cluster, dst_cluster):
    """
    Source holds the collection the run is asked for and a decoy it must stay away from.
    The target already holds its own decoy under the same name
    """
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        src[DB]["chosen"].insert_many([{"_id": i, "v": i} for i in range(DOCS)])
        src[DB]["decoy"].insert_many([{"_id": f"source-{i}"} for i in range(10)])
        dst[DB]["decoy"].insert_one({"_id": "must-survive"})
    finally:
        src.close()
        dst.close()


class _BlockedCheckpointWrites:
    """
    Hold every checkpoint write PCSM sends to the target for BLOCK_MS, so an answer that
    depends on a save cannot arrive before that time. Reads of the checkpoint aren't held.
    On a sharded target the failpoint is set on mongos, which PCSM talks to
    """

    def __init__(self, dst_cluster):
        self.dst_cluster = dst_cluster
        self.entered = 0

    def __enter__(self):
        self.client = pymongo.MongoClient(self.dst_cluster.connection)
        self.count = self.client.admin.command({
            "configureFailPoint": "failCommand", "mode": "alwaysOn",
            "data": {"failCommands": ["findAndModify"], "namespace": CHECKPOINTS_NS,
                     "blockConnection": True, "blockTimeMS": BLOCK_MS}})["count"]
        return self

    def __exit__(self, *exc):
        try:
            count = self.client.admin.command({"configureFailPoint": "failCommand", "mode": "off"})["count"]
            self.entered = count - self.count
        finally:
            self.client.close()


def _start_saved(inst, dst_cluster, raw_args):
    """
    /start with its checkpoint write held: the answer must wait for the save, so it can't
    arrive before the write is let through, and the run is in the checkpoint once it does.
    The clone saves its own start checkpoint moments later, so clone progress may be there too
    """
    started = time.monotonic()
    with _BlockedCheckpointWrites(dst_cluster) as blocked:
        assert inst.start(raw_args=raw_args), f"Failed to start csync on '{inst.name}': {inst.cmd_stdout}"
        elapsed = time.monotonic() - started
    assert blocked.entered >= 1, "/start answered without writing a checkpoint"
    assert elapsed >= BLOCK_MS / 1000, (
        f"/start answered after {elapsed:.2f}s, while its checkpoint write was held for {BLOCK_MS}ms")
    _assert_start_saved(dst_cluster, raw_args)


def _assert_start_saved(dst_cluster, raw_args):
    data = _checkpoint(dst_cluster)
    assert data.get("state") == "running", f"/start answered before its checkpoint was saved: {data}"
    assert data.get("nsInclude") == raw_args["includeNamespaces"], (
        f"The start checkpoint lost the namespace filter: {data}")
    assert data.get("nsCollisionResolution") == raw_args["nsCollisionResolution"], (
        f"The start checkpoint lost the collision resolution: {data}")


def _settle_restored_run(inst, dst_cluster, raw_args):
    """
    A run killed right after /start is restored as the requested run: running again from
    the start checkpoint, or failed as an interrupted clone if the clone already wrote to
    the target. Never idle and never with other options. The interrupted clone needs a
    new /start, as an operator would issue it
    """
    deadline = time.time() + RECOVERY_TIMEOUT
    body = {}
    while time.time() < deadline:
        body = _status(inst)
        state = body.get("state")
        if state is None:
            time.sleep(0.5)
            continue
        assert state != "idle", f"The acknowledged start was lost, the run restored idle: {inst.logs(tail=60)}"
        assert state in ("running", "failed"), f"Unexpected restored state: {body}"
        data = _checkpoint(dst_cluster)
        assert data.get("nsInclude") == raw_args["includeNamespaces"], (
            f"The restored run does not carry the requested filter: {data}")
        assert body.get("nsCollisionResolution") == raw_args["nsCollisionResolution"], (
            f"The restored run does not carry the requested collision resolution: {body}")
        if state == "failed":
            assert "initial clone interrupted" in str(body.get("error")), (
                f"The restored run failed for another reason: {body}")
            Cluster.log("The clone had already written before the kill, starting the run again")
            _start_saved(inst, dst_cluster, raw_args)
        return
    raise AssertionError(f"No restored run on '{inst.name}' within {RECOVERY_TIMEOUT}s: {body}")


def _assert_decoy_untouched(dst_cluster):
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        ids = {doc["_id"] for doc in dst[DB]["decoy"].find({}, {"_id": 1})}
        chosen = dst[DB]["chosen"].count_documents({})
    finally:
        dst.close()
    assert ids == {"must-survive"}, f"The excluded target collection was dropped or overwritten: {sorted(ids)}"
    assert chosen >= DOCS, f"The included collection was not copied: {chosen} of {DOCS}"


def _finalize_saved(inst, dst_cluster, timeout=120):
    """
    Finalize with every checkpoint write held for BLOCK_MS and poll /status meanwhile.
    The finalized save stays on the wire for that long, so a finalized status published
    before its save is seen with an older checkpoint. At the first finalized status the
    checkpoint must already be finalized
    """
    assert inst.wait_for_active(), f"'{inst.name}' is not ACTIVE"
    with _BlockedCheckpointWrites(dst_cluster) as blocked:
        code, body = inst.request("POST", "/finalize", payload={}, timeout=30)
        assert code == 200 and isinstance(body, dict) and body.get("ok"), f"/finalize was rejected: {code} {body}"
        deadline = time.time() + timeout
        while True:
            assert time.time() < deadline, f"'{inst.name}' did not finalize within {timeout}s: {inst.logs(tail=60)}"
            state = _status(inst).get("state")
            if state == "finalized":
                data = _checkpoint(dst_cluster)
                assert data.get("state") == "finalized", f"finalized was reported before it was saved: {data}"
                break
            assert state != "failed", f"Finalization failed: {inst.logs(tail=60)}"
            time.sleep(0.1)
    assert blocked.entered >= 1, "finalized was reported without writing a checkpoint"


def _restart(inst):
    assert inst.kill(), "Failed to kill csync"
    assert inst.start_container(), "Failed to start csync again"
    # The killed instance still holds the lease until it expires
    assert inst.wait_for_role("ACTIVE", timeout=RECOVERY_TIMEOUT), "csync did not become ACTIVE after the restart"


def _assert_not_replicated(src_cluster, dst_cluster, db, wait=10):
    """Write to the source and check that no run picks the write up."""
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        src[db]["chosen"].insert_one({"_id": "after-finalize"})
        time.sleep(wait)
        found = dst[db]["chosen"].find_one({"_id": "after-finalize"})
    finally:
        src.close()
        dst.close()
    assert found is None, f"A write to {db} was replicated after the run was finalized"


@_checkpoint_failpoints
@pytest.mark.parametrize("cluster_configs", ["replicaset", "sharded"], indirect=True)
@pytest.mark.timeout(900, func_only=True)
def test_restart_after_start_and_finalize_PML_T152(start_cluster, src_cluster, dst_cluster, csync):
    """
    PCSM-439: /start and finalized are acknowledged only once saved. A SIGKILL right after
    each answer restores exactly what was acknowledged: the filtered run, not an idle or
    unfiltered one that would drop the decoy; the finalized run, not a running one; and a
    run started after a finalized one, not the previous run from its older checkpoint
    """
    second = {"includeNamespaces": [f"{SECOND_DB}.chosen"], "nsCollisionResolution": "dropColls"}
    _seed(src_cluster, dst_cluster)
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        src[SECOND_DB]["chosen"].insert_many([{"_id": i, "v": i} for i in range(DOCS)])
        assert csync.wait_for_role("ACTIVE"), "csync server didn't come up"
        _start_saved(csync, dst_cluster, FILTERED_START)
        _restart(csync)
        _settle_restored_run(csync, dst_cluster, FILTERED_START)
        assert csync.wait_for_repl_stage(timeout=120), "Failed to reach the replication stage"
        _assert_decoy_untouched(dst_cluster)
        assert csync.wait_for_zero_lag(), "Failed to catch up on replication"
        _finalize_saved(csync, dst_cluster)
        _restart(csync)
        body = _status(csync)
        assert body.get("state") == "finalized", f"A finalized run was restored as {body.get('state')}: {body}"
        _assert_not_replicated(src_cluster, dst_cluster, DB)
        assert _status(csync).get("state") == "finalized", "The restored run left finalized"
        _start_saved(csync, dst_cluster, second)
        _restart(csync)
        _settle_restored_run(csync, dst_cluster, second)
        assert csync.wait_for_repl_stage(timeout=120), "The second run did not reach the replication stage"
        for db in (DB, SECOND_DB):
            src[db]["chosen"].insert_one({"_id": "after-restart"})
        assert csync.wait_for_zero_lag(), "The second run failed to catch up"
        assert dst[SECOND_DB]["chosen"].find_one({"_id": "after-restart"}), "The second run is not replicating"
        assert dst[DB]["chosen"].find_one({"_id": "after-restart"}) is None, (
            "The finalized first run was restored and is replicating again")
        assert csync.finalize(), "Failed to finalize the second run"
        _assert_decoy_untouched(dst_cluster)
    finally:
        src.close()
        dst.close()


@_checkpoint_failpoints
@pytest.mark.ha_instances(3)
@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.timeout(600, func_only=True)
def test_ha_failover_after_start_and_finalize_PML_T153(start_ha_cluster, src_cluster, dst_cluster):
    """
    PCSM-439: the ACTIVE is killed right after /start answers, and the next one right after
    it reports finalized. Each promoted instance restores what was acknowledged: the
    filtered run, then the finalized run, which must not replicate
    """
    group = start_ha_cluster
    _seed(src_cluster, dst_cluster)
    active = group.active()
    _start_saved(active, dst_cluster, FILTERED_START)
    killed = group.kill_active()
    group.wait_for_single_active()
    promoted = group.active()
    assert promoted.name != killed.name, "a different instance must take over"
    _settle_restored_run(promoted, dst_cluster, FILTERED_START)
    assert promoted.wait_for_repl_stage(timeout=120), "Promoted ACTIVE did not reach the replication stage"
    _assert_decoy_untouched(dst_cluster)
    assert promoted.wait_for_zero_lag(), "Promoted ACTIVE failed to catch up"
    _finalize_saved(promoted, dst_cluster)
    killed = group.kill_active()
    group.wait_for_single_active()
    promoted = group.active()
    assert promoted.name != killed.name, "a different instance must take over"
    body = _status(promoted)
    assert body.get("state") == "finalized", f"A finalized run was restored as {body.get('state')}: {body}"
    _assert_not_replicated(src_cluster, dst_cluster, DB)
    assert _status(promoted).get("state") == "finalized", "The restored run left finalized"
    _assert_decoy_untouched(dst_cluster)


@_checkpoint_failpoints
@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.timeout(600, func_only=True)
def test_failed_start_save_keeps_previous_run_PML_T154(start_cluster, src_cluster, dst_cluster, csync):
    """
    PCSM-439: if the start checkpoint can't be saved, /start fails and the previous state
    stays. A run started after a finalized one whose save is rejected must not launch:
    the instance restores the finalized run, which does not replicate, and nothing of the
    new run reaches the target. A retry starts the new run
    """
    first = {"includeNamespaces": [f"{FIRST_DB}.chosen"], "nsCollisionResolution": "dropColls"}
    second = {"includeNamespaces": [f"{SECOND_DB}.chosen"], "nsCollisionResolution": "dropColls"}
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        for db in (FIRST_DB, SECOND_DB):
            src[db]["chosen"].insert_many([{"_id": i, "v": i} for i in range(DOCS)])
        assert csync.wait_for_role("ACTIVE"), "csync server didn't come up"
        assert csync.start(raw_args=first), "Failed to start the first run"
        assert csync.wait_for_repl_stage(), "The first run did not reach the replication stage"
        assert csync.wait_for_zero_lag(), "The first run failed to catch up"
        _finalize_saved(csync, dst_cluster)
        # Let the state-change checkpoint that follows finalized land before the failpoint
        time.sleep(3)
        dst.admin.command({"configureFailPoint": "failCommand", "mode": {"times": 1},
                           "data": {"failCommands": ["findAndModify"], "errorCode": 14031,
                                    "namespace": "percona_clustersync_mongodb.checkpoints"}})
        try:
            assert not csync.start(raw_args=second), "/start answered ok although its checkpoint was rejected"
        finally:
            dst.admin.command({"configureFailPoint": "failCommand", "mode": "off"})
        assert "could not be confirmed" in csync.cmd_stdout, (
            f"/start failed for another reason than its checkpoint: {csync.cmd_stdout}")
        # The rejected write ends the tenure, the next one restores the saved checkpoint
        assert _wait_state(csync, "finalized", timeout=RECOVERY_TIMEOUT), (
            f"The finalized run was not restored: {_status(csync)}: {csync.logs(tail=60)}")
        data = _checkpoint(dst_cluster)
        assert data.get("state") == "finalized", f"The rejected start replaced the checkpoint: {data}"
        assert data.get("nsInclude") == first["includeNamespaces"], f"The checkpoint is not the first run: {data}"
        assert SECOND_DB not in dst.list_database_names(), "The rejected run copied data to the target"
        _assert_not_replicated(src_cluster, dst_cluster, FIRST_DB)
        assert _status(csync).get("state") == "finalized", "The restored run left finalized"
        assert SECOND_DB not in dst.list_database_names(), "The rejected run launched later"
        _start_saved(csync, dst_cluster, second)
        assert csync.wait_for_repl_stage(timeout=120), "The second run did not reach the replication stage"
        assert csync.wait_for_zero_lag(), "The second run failed to catch up"
        assert csync.finalize(), "Failed to finalize the second run"
        assert dst[SECOND_DB]["chosen"].count_documents({}) == DOCS, "The second run's copy is incomplete"
        assert dst[FIRST_DB]["chosen"].find_one({"_id": "after-finalize"}) is None, (
            "A write after the first run was finalized reached the target")
    finally:
        src.close()
        dst.close()
