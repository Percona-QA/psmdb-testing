import os
import re
import time

import pymongo
import pytest
from data_generator import create_all_types_db, stop_all_crud_operations
from data_integrity_check import compare_data

NUM_WORKERS = 3 if os.cpu_count() == 2 else 2
BULK_OPS_SIZE = 100
READ_WORKERS = 3
RECOVERY_TIMEOUT = 90
PAUSE_LOG = "Pausing [PauseOnInitialSync]"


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
    """The checkpoint data PCSM persisted on the target."""
    client = pymongo.MongoClient(dst_cluster.connection)
    try:
        doc = client["percona_clustersync_mongodb"]["checkpoints"].find_one({"_id": "pcsm"})
        return (doc or {}).get("data") or {}
    finally:
        client.close()


def _checkpoint_options(dst_cluster):
    """The run options PCSM persisted in its checkpoint on the target."""
    return _checkpoint(dst_cluster).get("options") or {}


def _wait_checkpoint_state(dst_cluster, state, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if _checkpoint(dst_cluster).get("state") == state:
            return True
        time.sleep(1)
    return False


def _make_pause_pending(dst_cluster):
    """
    Rewrite the paused checkpoint into the one a run saves after the clone finished
    and before replication passed the clone's finish: running, the pause still pending.
    Replication goes back to the clone's start, where a run starts it. PCSM watches for
    the initial sync only if the restored position is before the clone's finish.
    Every instance must be stopped, or its writer overwrites the change
    """
    client = pymongo.MongoClient(dst_cluster.connection)
    try:
        coll = client["percona_clustersync_mongodb"]["checkpoints"]
        doc = coll.find_one({"_id": "pcsm", "data.state": "paused"})
        if not doc:
            return False
        start_ts = doc["data"]["clone"]["startTS"]
        result = coll.update_one({"_id": "pcsm", "data.state": "paused"}, {
            "$set": {"data.state": "running",
                     "data.options.pauseOnInitialSync": True,
                     "data.repl.lastOpTS": start_ts,
                     "data.repl.checkpointOpTS": start_ts},
            "$unset": {"data.repl.pauseTime": "",
                       "data.repl.resumeToken": "",
                       "data.repl.resumeTokenInvalidate": ""}})
        return result.modified_count == 1
    finally:
        client.close()


def _config_pattern(name, value):
    """Match the whole number, so NumWorkers: 2 does not match NumWorkers: 24."""
    return rf"Config: {re.escape(name)}: {value}(?!\d)"


def _wait_for_log_match(inst, pattern, timeout=10, since=None):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if re.search(pattern, inst.logs(tail=None, since=since)):
            return True
        time.sleep(0.5)
    return False


def _assert_options_applied(inst, since=None, timeout=10):
    """
    Replication logs its Config lines when it starts, so they show whether the
    requested options were applied, at start or restored from the checkpoint.
    """
    for name, value in (("NumWorkers", NUM_WORKERS), ("BulkOpsSize", BULK_OPS_SIZE)):
        assert _wait_for_log_match(inst, _config_pattern(name, value), timeout=timeout, since=since), (
            f"Replication did not run with {name}={value}: {inst.logs(tail=60)}")


@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.timeout(600, func_only=True)
def test_rs_restart_restores_run_options_PML_T149(start_cluster, src_cluster, dst_cluster, csync):
    """
    PCSM-398: restoring from the checkpoint keeps the options the run was started with.
    A SIGKILL after the initial sync followed by a start without --reset-state must not
    bring back default replication tuning
    """
    operation_threads = []
    try:
        _, threads = create_all_types_db(src_cluster.connection, "init_test_db", start_crud=True,
                                         is_sharded=src_cluster.is_sharded)
        operation_threads += threads
        assert csync.wait_for_role("ACTIVE"), "csync server didn't come up"
        assert csync.start(raw_args={"replNumWorkers": NUM_WORKERS, "replBulkOpsSize": BULK_OPS_SIZE,
                                     "cloneNumReadWorkers": READ_WORKERS}), "Failed to start csync"
        assert csync.wait_for_repl_stage(), "Failed to reach the replication stage"
        _assert_options_applied(csync)
        assert csync.wait_for_checkpoint(), "Csync failed to save checkpoint"
        # The requested values are stored, not the ones resolved for this host,
        # so an option left on auto stays auto and is not pinned to one host's NumCPU
        options = _checkpoint_options(dst_cluster)
        assert options.get("repl", {}).get("numWorkers") == NUM_WORKERS, f"numWorkers is not in the checkpoint: {options}"
        assert options.get("repl", {}).get("bulkOpsSize") == BULK_OPS_SIZE, f"bulkOpsSize is not in the checkpoint: {options}"
        assert options.get("clone", {}).get("readWorkers") == READ_WORKERS, f"readWorkers is not in the checkpoint: {options}"
        assert "parallelism" not in options.get("clone", {}), f"an option left on auto was stored: {options}"
        assert "workerQueueSize" not in options.get("repl", {}), f"an option left on auto was stored: {options}"
        restarted_at = int(time.time())
        assert csync.kill(), "Failed to kill csync"
        assert csync.start_container(), "Failed to start csync again"
        # The killed instance still holds the lease until it expires
        assert csync.wait_for_role("ACTIVE", timeout=RECOVERY_TIMEOUT), "csync did not become ACTIVE after the restart"
        _assert_options_applied(csync, since=restarted_at, timeout=RECOVERY_TIMEOUT)
        assert _wait_state(csync, "running", timeout=60), (
            f"csync is {_status(csync).get('state')} after the restart, not running")
        _, threads = create_all_types_db(src_cluster.connection, "repl_test_db", start_crud=True,
                                         is_sharded=src_cluster.is_sharded)
        operation_threads += threads
    finally:
        stop_all_crud_operations()
        for thread in operation_threads:
            thread.join()
    assert csync.wait_for_zero_lag(), "Failed to catch up on replication after the restart"
    assert csync.finalize(), "Failed to finalize csync"
    result, mismatch = compare_data(src_cluster, dst_cluster)
    assert result is True, f"Data mismatch after the restart: {mismatch}"


@pytest.mark.ha_instances(2)
@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.timeout(600, func_only=True)
def test_ha_failover_after_initial_sync_pause_PML_T150(start_ha_cluster, src_cluster, dst_cluster):
    """
    PCSM-398: the ACTIVE is killed once its checkpoint records the initial sync pause.
    The promoted instance restores the paused run with the replication tuning it was
    started with. The pause was consumed, so it is neither pending nor done again
    """
    group = start_ha_cluster
    operation_threads = []
    try:
        _, threads = create_all_types_db(src_cluster.connection, "init_test_db", start_crud=True,
                                         is_sharded=src_cluster.is_sharded)
        operation_threads += threads
        active = group.active()
        assert active.start(raw_args={"pauseOnInitialSync": True, "replNumWorkers": NUM_WORKERS,
                                      "replBulkOpsSize": BULK_OPS_SIZE}), "Failed to start csync on ACTIVE"
        assert _wait_checkpoint_state(dst_cluster, "paused"), "The initial sync pause was not checkpointed"
        options = _checkpoint_options(dst_cluster)
        assert not options.get("pauseOnInitialSync"), f"The paused checkpoint still holds a pending pause: {options}"
        killed_at = int(time.time())
        killed = group.kill_active()
        promoted = group.active()
        assert promoted.name != killed.name, "a different instance must take over"
        assert _wait_state(promoted, "paused", timeout=RECOVERY_TIMEOUT), (
            f"promoted ACTIVE is {_status(promoted).get('state')}, not paused: {promoted.logs(tail=60)}")
        _assert_options_applied(promoted, since=killed_at, timeout=RECOVERY_TIMEOUT)
        time.sleep(5)
        status = _status(promoted)
        assert status.get("state") == "paused", f"The run did not stay paused: {status.get('state')}"
        assert not status.get("pauseOnInitialSync"), f"The pause is reported as pending again: {status}"
        assert PAUSE_LOG not in promoted.logs(tail=None, since=killed_at), (
            f"The promoted ACTIVE paused on initial sync a second time: {promoted.logs(tail=60)}")
        _, threads = create_all_types_db(src_cluster.connection, "repl_test_db", start_crud=True,
                                         is_sharded=src_cluster.is_sharded)
        operation_threads += threads
    finally:
        stop_all_crud_operations()
        for thread in operation_threads:
            thread.join()
    promoted = group.active()
    assert promoted.resume(), "Failed to resume after the initial sync pause"
    assert promoted.wait_for_zero_lag(), "Promoted ACTIVE failed to catch up"
    assert promoted.finalize(), "Failed to finalize on the promoted ACTIVE"
    result, mismatch = compare_data(src_cluster, dst_cluster)
    assert result is True, f"Data mismatch after the failover: {mismatch}"


@pytest.mark.ha_instances(2)
@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.timeout(600, func_only=True)
def test_ha_failover_restores_pending_initial_sync_pause_PML_T151(start_ha_cluster, src_cluster, dst_cluster):
    """
    PCSM-398: the ACTIVE fails over with the clone finished and the initial sync pause
    still pending. The promoted instance must restore pauseOnInitialSync with the
    replication tuning and pause once the initial sync completes. The pending checkpoint
    is built from the paused one, since a live run consumes the flag within moments
    """
    group = start_ha_cluster
    operation_threads = []
    try:
        _, threads = create_all_types_db(src_cluster.connection, "init_test_db", start_crud=True,
                                         is_sharded=src_cluster.is_sharded)
        operation_threads += threads
        active = group.active()
        standby = next(inst for inst in group.alive_instances() if inst.name != active.name)
        assert active.start(raw_args={"pauseOnInitialSync": True, "replNumWorkers": NUM_WORKERS,
                                      "replBulkOpsSize": BULK_OPS_SIZE}), "Failed to start csync on ACTIVE"
        assert _wait_checkpoint_state(dst_cluster, "paused"), "The initial sync pause was not checkpointed"
        assert active.kill(), "Failed to kill the ACTIVE"
        assert standby.kill(), "Failed to kill the STANDBY"
        assert _make_pause_pending(dst_cluster), "Failed to make the checkpoint's pause pending"
        restarted_at = int(time.time())
        assert standby.start_container(), "Failed to start the STANDBY again"
        # The killed ACTIVE still holds the lease until it expires
        assert standby.wait_for_role("ACTIVE", timeout=RECOVERY_TIMEOUT), "The STANDBY did not take over"
        _assert_options_applied(standby, since=restarted_at, timeout=RECOVERY_TIMEOUT)
        assert standby.wait_for_log(PAUSE_LOG, timeout=RECOVERY_TIMEOUT, since=restarted_at), (
            f"The pending pauseOnInitialSync was not restored: {standby.logs(tail=60)}")
        assert _wait_state(standby, "paused", timeout=60), (
            f"promoted ACTIVE is {_status(standby).get('state')}, not paused: {standby.logs(tail=60)}")
        assert _wait_checkpoint_state(dst_cluster, "paused"), "The restored pause was not checkpointed"
        time.sleep(5)
        status = _status(standby)
        assert status.get("state") == "paused", f"The run did not stay paused: {status.get('state')}"
        assert not status.get("pauseOnInitialSync"), f"The pause is still reported as pending: {status}"
        options = _checkpoint_options(dst_cluster)
        assert not options.get("pauseOnInitialSync"), f"The checkpoint still holds a pending pause: {options}"
        pauses = standby.logs(tail=None, since=restarted_at).count(PAUSE_LOG)
        assert pauses == 1, f"The initial sync pause was done {pauses} times, expected once"
        _, threads = create_all_types_db(src_cluster.connection, "repl_test_db", start_crud=True,
                                         is_sharded=src_cluster.is_sharded)
        operation_threads += threads
    finally:
        stop_all_crud_operations()
        for thread in operation_threads:
            thread.join()
    assert standby.resume(), "Failed to resume after the initial sync pause"
    assert standby.wait_for_zero_lag(), "Promoted ACTIVE failed to catch up"
    assert standby.finalize(), "Failed to finalize on the promoted ACTIVE"
    result, mismatch = compare_data(src_cluster, dst_cluster)
    assert result is True, f"Data mismatch after the failover: {mismatch}"
