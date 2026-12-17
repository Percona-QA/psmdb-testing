import re
import time

import pymongo
import pytest
from cluster import Cluster
from clustersync import Clustersync
from data_integrity_check import compare_data

DB = "db_pcsm339"
COLL = "coll"
NAMESPACE = f"{DB}.{COLL}"
SEED_DOCS = 20
NEW_DOCS = 50
FAILPOINT_MARKER = "failCommand"
RETRY_LOG_TIMEOUT = 90
APPLY_TIMEOUT = 90
FAILED_TIMEOUT = 90
RETRY_LINE = re.compile(r"(Retryable error|Transient error)")

CMD_ERROR_189 = {"errorCode": 189, "errorLabels": []}
CMD_ERROR_10107 = {"errorCode": 10107, "errorLabels": []}
WC_ERROR_189 = {"writeConcernError": {
    "code": 189, "codeName": "PrimarySteppedDown",
    "errmsg": "PCSM-339 injected PrimarySteppedDown"}, "errorLabels": []}
WC_ERROR_11602 = {"writeConcernError": {
    "code": 11602, "codeName": "InterruptedDueToReplStateChange",
    "errmsg": "PCSM-339 injected InterruptedDueToReplStateChange"}, "errorLabels": []}


@pytest.fixture(scope="function")
def csync(src_cluster, dst_cluster):
    return Clustersync("csync", src_cluster.csync_connection + "&appName=pcsm",
                       dst_cluster.csync_connection + "&appName=pcsm")


def _arm_failpoint(connection, fail_commands, mode, error, namespace=None):
    client = pymongo.MongoClient(connection)
    data = {"failCommands": fail_commands, "appName": "pcsm", **error}
    if namespace:
        data["namespace"] = namespace
    result = client.admin.command({"configureFailPoint": "failCommand", "mode": mode, "data": data})
    Cluster.log(f"Failpoint {fail_commands} {mode} {error} on {namespace or 'any namespace'}: {result}")
    client.close()


def _disarm_failpoint(connection):
    client = pymongo.MongoClient(connection)
    try:
        client.admin.command({"configureFailPoint": "failCommand", "mode": "off"})
    finally:
        client.close()


def _data_write_failpoint(dst):
    """Replication data writes on the target. 8.0+ applies them with bulkWrite,
    older targets replay inserts as upserting updates. Scoped to the test
    collection on older targets so PCSM's own metadata writes are untouched."""
    if dst.server_info()["versionArray"][0] >= 8:
        return {"fail_commands": ["bulkWrite"]}
    return {"fail_commands": ["update"], "namespace": NAMESPACE}


def _retry_lines(csync, marker):
    """Warnings PCSM logged while retrying the injected error."""
    return [line for line in csync.logs(tail=None, filter=False).splitlines()
            if marker in line and RETRY_LINE.search(line)]


def _wait_for_retry(csync, marker):
    deadline = time.time() + RETRY_LOG_TIMEOUT
    while time.time() < deadline:
        lines = _retry_lines(csync, marker)
        if lines:
            return lines
        status = csync.status()
        data = status.get("data") or {}
        assert data.get("state") != "failed", \
            f"PCSM failed instead of retrying the injected error: {data.get('error')}"
        time.sleep(1)
    pytest.fail(f"PCSM never logged a retry of the injected error {marker!r}, "
                "so the failpoint did not fire or the error was not classified transient")


def _wait_until(predicate, timeout, message):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(1)
    pytest.fail(message)


def _start_to_replication(csync, src):
    src[DB][COLL].insert_many([{"_id": i, "stage": "seed"} for i in range(SEED_DOCS)])
    assert csync.start(), "Failed to start csync service"
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"


def _finish_and_compare(csync, src_cluster, dst_cluster):
    assert csync.wait_for_zero_lag(), "Failed to catch up on replication after the retried error"
    assert csync.finalize(), "Failed to finalize csync service"
    result, summary = compare_data(src_cluster, dst_cluster)
    assert result is True, f"Data mismatch after the retried error: {summary}"


@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.mongod_extra_args("--setParameter enableTestCommands=1")
@pytest.mark.timeout(400, func_only=True)
@pytest.mark.parametrize("scenario", [
    pytest.param({"error": CMD_ERROR_189, "marker": FAILPOINT_MARKER},
                 id="command_error_PrimarySteppedDown"),
    pytest.param({"error": CMD_ERROR_10107, "marker": FAILPOINT_MARKER},
                 id="command_error_NotWritablePrimary"),
    pytest.param({"error": WC_ERROR_189, "marker": "PCSM-339 injected"},
                 id="write_concern_error_PrimarySteppedDown"),
    pytest.param({"error": WC_ERROR_11602, "marker": "PCSM-339 injected"},
                 id="write_concern_error_InterruptedDueToReplStateChange")])
def test_rs_repl_write_transient_error_is_retried_PML_T146(
        start_cluster, src_cluster, dst_cluster, csync, scenario):
    """PCSM-339: a transient error returned by a replication write on the target
    (command error or write concern error) must be retried after PCSM's own
    wrapping instead of failing the pipeline, and every change must still reach
    the target. The RetryableWriteError label is covered by the DDL test: the
    driver retries labeled writes itself, and a client bulkWrite error drops labels."""
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    try:
        _start_to_replication(csync, src)
        _arm_failpoint(dst_cluster.connection, mode={"times": 1},
                       error=scenario["error"], **_data_write_failpoint(dst))
        src[DB][COLL].insert_many([{"_id": SEED_DOCS + i, "stage": "repl"} for i in range(NEW_DOCS)])
        retry_lines = _wait_for_retry(csync, scenario["marker"])
        Cluster.log(f"PCSM retried the injected error: {retry_lines[0]}")
        _wait_until(lambda: dst[DB][COLL].count_documents({}) == SEED_DOCS + NEW_DOCS, APPLY_TIMEOUT,
                    "Documents written while the error was injected never reached the target")
        status = csync.status()["data"]
        assert status.get("state") != "failed", f"PCSM failed after the retry: {status.get('error')}"
    finally:
        _disarm_failpoint(dst_cluster.connection)
        src.close()
        dst.close()

    _finish_and_compare(csync, src_cluster, dst_cluster)


@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.mongod_extra_args("--setParameter enableTestCommands=1")
@pytest.mark.timeout(400, func_only=True)
@pytest.mark.parametrize("scenario", [
    # drop and create return through the driver without conversion, so a write
    # concern error reaches PCSM as the raw driver type, wrapped by "drop collection"
    pytest.param({"command": "drop", "error": CMD_ERROR_189, "marker": FAILPOINT_MARKER},
                 id="drop_command_error_PrimarySteppedDown"),
    pytest.param({"command": "drop", "error": WC_ERROR_189, "marker": "PCSM-339 injected"},
                 id="drop_write_concern_error_PrimarySteppedDown"),
    pytest.param({"command": "create", "error": WC_ERROR_11602, "marker": "PCSM-339 injected"},
                 id="create_write_concern_error_InterruptedDueToReplStateChange"),
    # 14031 is not a transient code, so only the label makes it transient. DDL
    # is not a retryable write, so the driver leaves the error to PCSM
    pytest.param({"command": "drop",
                  "error": {"errorCode": 14031, "errorLabels": ["RetryableWriteError"]},
                  "marker": FAILPOINT_MARKER},
                 id="drop_command_error_RetryableWriteError_label")])
def test_rs_repl_ddl_transient_error_is_retried_PML_T147(
        start_cluster, src_cluster, dst_cluster, csync, scenario):
    """PCSM-339: a transient error returned by a replicated DDL on the target is
    retried, although PCSM wraps it with the operation context
    (for example "drop collection: ...")."""
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    created = "coll_created"
    try:
        _start_to_replication(csync, src)
        if scenario["command"] == "drop":
            ddl_ns = NAMESPACE
        else:
            ddl_ns = f"{DB}.{created}"
        _arm_failpoint(dst_cluster.connection, fail_commands=[scenario["command"]],
                       mode={"times": 1}, error=scenario["error"], namespace=ddl_ns)
        if scenario["command"] == "drop":
            src[DB].drop_collection(COLL)
        else:
            src[DB].create_collection(created)
        retry_lines = _wait_for_retry(csync, scenario["marker"])
        Cluster.log(f"PCSM retried the injected error: {retry_lines[0]}")
        if scenario["command"] == "drop":
            _wait_until(lambda: COLL not in dst[DB].list_collection_names(), APPLY_TIMEOUT,
                        f"{NAMESPACE} was never dropped on the target")
        else:
            _wait_until(lambda: created in dst[DB].list_collection_names(), APPLY_TIMEOUT,
                        f"{DB}.{created} was never created on the target")
        status = csync.status()["data"]
        assert status.get("state") != "failed", f"PCSM failed after the retry: {status.get('error')}"
    finally:
        _disarm_failpoint(dst_cluster.connection)
        src.close()
        dst.close()

    _finish_and_compare(csync, src_cluster, dst_cluster)


@pytest.mark.parametrize("cluster_configs", ["replicaset"], indirect=True)
@pytest.mark.mongod_extra_args("--setParameter enableTestCommands=1")
@pytest.mark.timeout(300, func_only=True)
def test_rs_repl_write_non_transient_error_fails_PML_T148(
        start_cluster, src_cluster, dst_cluster, csync):
    """PCSM-339: the transient classification must not swallow other errors. A target
    write rejected with a non-transient code and no retryable label is not retried:
    PCSM reaches the failed state."""
    src = pymongo.MongoClient(src_cluster.connection)
    dst = pymongo.MongoClient(dst_cluster.connection)
    status = {}
    try:
        _start_to_replication(csync, src)
        _arm_failpoint(dst_cluster.connection, mode="alwaysOn",
                       error={"errorCode": 14031, "errorLabels": []}, **_data_write_failpoint(dst))
        src[DB][COLL].insert_many([{"_id": SEED_DOCS + i, "stage": "repl"} for i in range(NEW_DOCS)])
        deadline = time.time() + FAILED_TIMEOUT
        while time.time() < deadline:
            status = csync.status().get("data") or {}
            if status.get("state") == "failed":
                break
            time.sleep(1)
    finally:
        _disarm_failpoint(dst_cluster.connection)
        src.close()
        dst.close()

    assert status.get("state") == "failed", \
        f"PCSM did not fail on a non-transient target write error, last status: {status}"
    assert not status.get("ok", True), f"Failed status must not be ok: {status}"
    assert status.get("error"), "PCSM reported state='failed' without an error message"
    retries = _retry_lines(csync, FAILPOINT_MARKER)
    assert not retries, "A non-transient error was retried:\n" + "\n".join(retries)
