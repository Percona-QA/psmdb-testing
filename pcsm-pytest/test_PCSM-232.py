import time

import pymongo
import pytest
from data_generator import create_all_types_db, generate_dummy_data, stop_all_crud_operations
from data_integrity_check import compare_data

RECOVERY_TIMEOUT = 90
DB = "pcsm232"
DB_A = "pcsm232_a"
DB_B = "pcsm232_b"
LATE_DB = "pcsm232_late"
DOCS = 500
FOREIGN = {"_id": "foreign", "owner": "another writer"}
SYSTEM_DBS = {"admin", "config", "local", "percona_clustersync_mongodb"}
RESOLUTIONS = ("failDbs", "failColls", "dropDbs", "dropColls")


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


def _wait_failed(inst, timeout=60):
    body = _wait_state(inst, "failed", timeout=timeout)
    assert body, f"'{inst.name}' did not fail, it is {_status(inst).get('state')}: {inst.logs(tail=60)}"
    return body


def _checkpoint(dst_cluster):
    """The run PCSM persisted in its checkpoint on the target, {} if there is none."""
    client = pymongo.MongoClient(dst_cluster.connection)
    try:
        doc = client["percona_clustersync_mongodb"]["checkpoints"].find_one({"_id": "pcsm"})
        return (doc or {}).get("data") or {}
    finally:
        client.close()


def _app_dbs(client):
    return set(client.list_database_names()) - SYSTEM_DBS


def _docs(coll):
    return list(coll.find({}).sort("_id", 1))


def _seed(client, db, coll="coll", docs=DOCS):
    client[db][coll].insert_many([{"_id": i, "v": i} for i in range(docs)])


def _restart(inst):
    assert inst.kill(), "Failed to kill csync"
    assert inst.start_container(), "Failed to start csync again"
    # The killed instance still holds the lease until it expires
    assert inst.wait_for_role("ACTIVE", timeout=RECOVERY_TIMEOUT), "csync did not become ACTIVE after the restart"


def _assert_compare(src_cluster, dst_cluster, context):
    result, mismatch = compare_data(src_cluster, dst_cluster)
    assert result is True, f"Data mismatch {context}: {mismatch}"


def _assert_invalid_values_refused(csync, dst_cluster):
    """Values are case sensitive; anything else is refused before a run starts."""
    for value in ("bogus", "FailDbs", "dropColls "):
        code, body = csync.request("POST", "/start", {"nsCollisionResolution": value})
        assert code == 200 and isinstance(body, dict) and body.get("ok") is False, (
            f"/start accepted {value!r}: {code} {body}")
        error = body.get("error") or ""
        assert "invalid namespace collision resolution" in error, f"Unexpected error for {value!r}: {error}"
        assert all(r in error for r in RESOLUTIONS), f"The error does not list the valid values: {error}"
    code, body = csync.request("POST", "/start", {"nsCollisionResolution": 1})
    assert code == 400, f"/start accepted a number: {code} {body}"
    exit_code, out, err = csync.cli("start --ns-collision-resolution=bogus")
    assert exit_code != 0, f"pcsm start accepted bogus: {out} {err}"
    assert "invalid namespace collision resolution" in out + err, f"Unexpected CLI error: {out} {err}"
    _, out, err = csync.cli("start --help")
    assert "--ns-collision-resolution" in out + err, f"The flag is missing from 'pcsm start --help': {out}"
    assert _status(csync).get("state") == "idle", f"A refused start left a run: {_status(csync)}"
    assert not _checkpoint(dst_cluster), f"A refused start was saved: {_checkpoint(dst_cluster)}"


@pytest.mark.parametrize("cluster_configs", ["replicaset", "sharded"], indirect=True)
@pytest.mark.timeout(900, func_only=True)
def test_fail_dbs_at_start_and_during_replication_PML_T155(start_cluster, src_cluster, dst_cluster, csync):
    """
    PCSM-232: default failDbs through the whole run.
    - Invalid values are refused by /start and pcsm start without starting a run.
    - Omitted, empty and null mean failDbs: a run into occupied target databases fails before
      the clone copies anything, the error names every occupied database, an empty
      collection counts. A new start on a cleaned target succeeds.
    - A database occupied by another writer during replication fails the run without
      writing to it; removing it and resuming from the failure recovers.
    - A source dropDatabase drops the target database for real, another writer's collection
      in it included, and the database recreated on the source replicates again
    """
    operation_threads = []
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        try:
            _, threads = create_all_types_db(src_cluster.connection, "init_test_db", start_crud=True,
                                             is_sharded=src_cluster.is_sharded)
            operation_threads += threads
            _seed(src, DB_A)
            _seed(src, DB_B)
            dst[DB_A]["foreign"].insert_one(FOREIGN)
            dst[DB_B].create_collection("empty")
            assert csync.wait_for_role("ACTIVE"), "csync server didn't come up"
            _assert_invalid_values_refused(csync, dst_cluster)

            for raw_args in (None, {"nsCollisionResolution": ""}, {"nsCollisionResolution": None}):
                # The clone never started, so every new /start is admitted and still answers ok
                assert csync.start(raw_args=raw_args), f"/start {raw_args} was rejected: {csync.cmd_stdout}"
                body = _wait_failed(csync)
                error = body.get("error") or ""
                assert "namespace collision" in error, f"The run failed for another reason: {error}"
                assert DB_A in error and DB_B in error, f"The error does not name every occupied database: {error}"
                assert "init_test_db" not in error, f"A free database was reported as occupied: {error}"
                assert body.get("nsCollisionResolution") == "failDbs", f"/start {raw_args} is not failDbs: {body}"
                assert _app_dbs(dst) == {DB_A, DB_B}, f"The clone copied before the check: {_app_dbs(dst)}"
                assert _docs(dst[DB_A]["foreign"]) == [FOREIGN], "The occupied database was changed"
                assert dst[DB_B].list_collection_names() == ["empty"], "The occupied database was changed"
            dst.drop_database(DB_A)
            dst.drop_database(DB_B)
            assert csync.start(), "Failed to start csync on a clean target"
            assert csync.wait_for_repl_stage(timeout=180), "Failed to reach the replication stage"

            dst[LATE_DB]["foreign"].insert_one(FOREIGN)
            _seed(src, LATE_DB, "coll", 10)
            error = _wait_failed(csync).get("error") or ""
            assert f'namespace collision: target database "{LATE_DB}" already exists' in error, (
                f"Unexpected failure: {error}")
            assert dst[LATE_DB].list_collection_names() == ["foreign"], "The run wrote into the occupied database"
            dst.drop_database(LATE_DB)
            assert csync.resume(from_failure=True), "Failed to resume from the failure"
            assert _wait_state(csync, "running"), f"The run did not resume: {_status(csync)}"

            # The run uses the database, so another writer's collection in it isn't protected
            dst[DB_A]["sentinel"].insert_one(FOREIGN)
            src.drop_database(DB_A)
            deadline = time.time() + 60
            while DB_A in _app_dbs(dst):
                assert time.time() < deadline, (
                    f"The target database was not dropped: {dst[DB_A].list_collection_names()}")
                time.sleep(0.5)
            _seed(src, DB_A, "recreated", 10)
        finally:
            stop_all_crud_operations()
            for thread in operation_threads:
                thread.join()
        assert csync.wait_for_zero_lag(), f"Failed to catch up on replication: {csync.last_error}"
        assert csync.finalize(), "Failed to finalize csync"
        assert dst[DB_A].list_collection_names() == ["recreated"], (
            f"The dropped database was not replicated as recreated: {dst[DB_A].list_collection_names()}")
    finally:
        src.close()
        dst.close()
    _assert_compare(src_cluster, dst_cluster, "after the failDbs run")


@pytest.mark.parametrize("cluster_configs", ["replicaset", "sharded"], indirect=True)
@pytest.mark.timeout(600, func_only=True)
def test_fail_colls_at_start_and_during_replication_PML_T156(start_cluster, src_cluster, dst_cluster, csync):
    """
    PCSM-232: failColls fails on a target collection with the exact name the run is about
    to write, before the clone copies anything, and again when a collection created on the
    source during replication already exists on the target. Other collections in the same
    database never collide and are kept. Dropping the occupied collection and resuming
    from the failure recovers
    """
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        _seed(src, DB, "orders")
        _seed(src, DB, "items")
        dst[DB]["orders"].insert_one(FOREIGN)
        dst[DB]["foreign"].insert_one(FOREIGN)
        assert csync.wait_for_role("ACTIVE"), "csync server didn't come up"
        assert csync.start(raw_args={"nsCollisionResolution": "failColls"}), "Failed to start csync"
        body = _wait_failed(csync)
        error = body.get("error") or ""
        assert f'target collection "{DB}.orders" already exists' in error, f"Unexpected failure: {error}"
        assert f"{DB}.foreign" not in error, f"A collection the run doesn't write was reported: {error}"
        assert body.get("nsCollisionResolution") == "failColls", f"The run does not report failColls: {body}"
        assert sorted(dst[DB].list_collection_names()) == ["foreign", "orders"], (
            f"The clone copied before the check: {dst[DB].list_collection_names()}")
        assert _docs(dst[DB]["orders"]) == [FOREIGN], "The occupied collection was changed"
        dst[DB].drop_collection("orders")
        assert csync.start(raw_args={"nsCollisionResolution": "failColls"}), "Failed to start csync again"
        assert csync.wait_for_repl_stage(timeout=180), "Failed to reach the replication stage"
        dst[DB]["late"].insert_one(FOREIGN)
        src[DB]["late"].insert_many([{"_id": i} for i in range(10)])
        error = _wait_failed(csync).get("error") or ""
        assert f'target collection "{DB}.late" already exists' in error, f"Unexpected failure: {error}"
        assert _docs(dst[DB]["late"]) == [FOREIGN], "The run wrote into a collection it did not create"
        dst[DB].drop_collection("late")
        assert csync.resume(from_failure=True), "Failed to resume from the failure"
        assert _wait_state(csync, "running"), f"The run did not resume: {_status(csync)}"
        assert csync.wait_for_zero_lag(), "Failed to catch up after the resume"
        assert csync.finalize(), "Failed to finalize csync"
        assert _docs(dst[DB]["foreign"]) == [FOREIGN], "failColls changed a collection the run did not create"
        dst[DB].drop_collection("foreign")
    finally:
        src.close()
        dst.close()
    _assert_compare(src_cluster, dst_cluster, "after the failColls recovery")


@pytest.mark.ha_instances(2)
@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.timeout(600, func_only=True)
def test_ha_failover_keeps_drop_dbs_PML_T157(start_ha_cluster, src_cluster, dst_cluster):
    """
    PCSM-232: a run started with pcsm start --ns-collision-resolution=dropDbs drops an
    occupied target database before the clone. The resolution belongs to the run: after a
    failover the promoted instance writes on into the run's own databases and drops a
    database occupied later instead of failing under the default failDbs. /resume
    ignores the field, changing it takes a new run
    """
    group = start_ha_cluster
    operation_threads = []
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        try:
            _, threads = create_all_types_db(src_cluster.connection, DB, start_crud=True,
                                             is_sharded=src_cluster.is_sharded)
            operation_threads += threads
            dst[DB]["foreign"].insert_one(FOREIGN)
            active = group.active()
            assert active.start(mode="cli", raw_args=["--ns-collision-resolution=dropDbs"]), (
                f"pcsm start with dropDbs failed: {active.cmd_stdout} {active.cmd_stderr}")
            assert active.wait_for_log(f'Dropped occupied target database "{DB}"', timeout=60), (
                f"The occupied database was not dropped at the start: {active.logs(tail=60)}")
            assert active.wait_for_repl_stage(timeout=180), "Failed to reach the replication stage"
            assert "foreign" not in dst[DB].list_collection_names(), "dropDbs kept the foreign collection"
            assert _checkpoint(dst_cluster).get("nsCollisionResolution") == "dropDbs", "dropDbs was not stored"
            killed_at = int(time.time())
            killed = group.kill_active()
            group.wait_for_single_active()
            promoted = group.active()
            assert promoted.name != killed.name, "a different instance must take over"
            body = _wait_state(promoted, "running", timeout=RECOVERY_TIMEOUT)
            assert body, f"The promoted ACTIVE did not restore the run: {_status(promoted)}"
            assert body.get("nsCollisionResolution") == "dropDbs", f"The promoted ACTIVE lost dropDbs: {body}"
            dst[LATE_DB]["foreign"].insert_one(FOREIGN)
            _seed(src, LATE_DB, "coll", 10)
            assert promoted.wait_for_log(f'Dropped occupied target database "{LATE_DB}"', timeout=60,
                                         since=killed_at), (
                f"The promoted ACTIVE did not drop the occupied database: {promoted.logs(tail=60)}")
            assert _status(promoted).get("state") == "running", f"dropDbs did not continue: {_status(promoted)}"
        finally:
            stop_all_crud_operations()
            for thread in operation_threads:
                thread.join()
        assert promoted.pause(), "Failed to pause on the promoted ACTIVE"
        code, body = promoted.request("POST", "/resume", {"nsCollisionResolution": "failDbs"})
        assert code == 200 and isinstance(body, dict) and body.get("ok"), f"/resume was rejected: {code} {body}"
        body = _wait_state(promoted, "running")
        assert body, f"The run did not resume: {_status(promoted)}"
        assert body.get("nsCollisionResolution") == "dropDbs", f"/resume changed the resolution: {body}"
        assert promoted.wait_for_zero_lag(), "Promoted ACTIVE failed to catch up"
        assert promoted.finalize(), "Failed to finalize on the promoted ACTIVE"
        assert dst[LATE_DB].list_collection_names() == ["coll"], "dropDbs kept the foreign collection"
    finally:
        src.close()
        dst.close()
    _assert_compare(src_cluster, dst_cluster, "after the failover")


@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.timeout(900, func_only=True)
def test_new_start_after_interrupted_clone_meets_own_copy_PML_T158(start_cluster, src_cluster, dst_cluster, csync):
    """
    PCSM-232: an interrupted clone restores as failed and needs a new /start, which meets
    what the earlier attempt copied as occupied under failDbs. A start with dropDbs drops
    that partial copy and clones again
    """
    generate_dummy_data(src_cluster.connection, DB, num_collections=10, doc_size=200000)
    assert csync.wait_for_role("ACTIVE"), "csync server didn't come up"
    assert csync.start(raw_args={"cloneNumParallelCollections": 1, "cloneNumReadWorkers": 1,
                                 "cloneNumInsertWorkers": 1}), "Failed to start a throttled clone"
    deadline = time.time() + 60
    while (_status(csync).get("initialSync") or {}).get("clonedSizeBytes", 0) == 0:
        assert time.time() < deadline, "The clone never copied anything"
        time.sleep(0.2)
    assert not (_status(csync).get("initialSync") or {}).get("cloneCompleted"), (
        "The clone completed before the kill; increase the seed size")
    _restart(csync)
    error = _wait_failed(csync, timeout=RECOVERY_TIMEOUT).get("error") or ""
    assert "initial clone interrupted" in error, f"The restored run failed for another reason: {error}"
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        assert DB in _app_dbs(dst), "The interrupted clone left nothing on the target"
        assert csync.start(), "A new /start after the interrupted clone was rejected"
        error = _wait_failed(csync).get("error") or ""
        assert f'namespace collision: target database "{DB}" already exists' in error, (
            f"The partial copy of the interrupted clone was not met as occupied: {error}")
        assert csync.start(raw_args={"nsCollisionResolution": "dropDbs"}), "A start with dropDbs was rejected"
        assert csync.wait_for_log(f'Dropped occupied target database "{DB}"', timeout=60), (
            f"dropDbs did not drop the partial copy: {csync.logs(tail=60)}")
        assert csync.wait_for_repl_stage(timeout=600), "The new clone did not complete"
        assert csync.wait_for_zero_lag(), "Failed to catch up on replication"
        assert csync.finalize(), "Failed to finalize csync"
    finally:
        dst.close()
    _assert_compare(src_cluster, dst_cluster, "after the clone was started again")
