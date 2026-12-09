import json
import time
from datetime import UTC, datetime

import pymongo
import pytest
from cluster import Cluster

import docker


@pytest.fixture(scope="package")
def config():
    return {"_id": "rs1", "members": [{"host": "rs101"}]}


@pytest.fixture(scope="package")
def cluster(config):
    return Cluster(config)


@pytest.fixture
def start_cluster(cluster, request):
    try:
        cluster.destroy()
        cluster.create()
        cluster.setup_pbm()
        yield True
    finally:
        if request.config.getoption("--verbose"):
            cluster.get_logs()
        cluster.destroy(cleanup_backups=True)


@pytest.fixture(scope="module")
def validation_cluster(cluster):
    cluster.destroy()
    cluster.create()
    cluster.setup_pbm()
    yield True
    cluster.destroy(cleanup_backups=True)


# Shutdowns PBM waits for during a physical restore: (temporary mongod start option, step name in the error).
# "first" is the real mongod, stopped at the start of the restore.
SHUTDOWN_STEPS = {
    "first": (None, None),
    "recover": ("recoverFromOplogAsStandalone", "recover oplog as standalone"),
    "pitr": ("disableLogicalSessionCacheRefresh=true --setParameter takeUnstableCheckpointOnShutdown", "replay pitr oplog"),
}


def _fake_slow_shutdown(step, seconds, finish):
    """Waits for the mongod of `step` to stop, then keeps mongod.lock non-empty for `seconds`
    so PBM thinks it is still shutting down. With finish=True the lock is emptied at the end."""
    option = SHUTDOWN_STEPS[step][0]
    lock = "/var/lib/mongo/mongod.lock"
    match = "-x mongod" if option is None else f"-f '{option[:-1]}[{option[-1]}]'"
    script = (
        f"until pgrep {match} >/dev/null; do sleep 0.05; done; "
        f"while pgrep {match} >/dev/null; do sleep 0.05; done; "
        f"end=$((SECONDS+{seconds})); "
        f"while [ $SECONDS -lt $end ]; do printf 12345 1<> {lock}; sleep 0.05; done"
    )
    if finish:
        script += f"; : > {lock}"
    docker.from_env().containers.get("rs101").exec_run(["bash", "-c", script], detach=True)


def _saved_mongod_shutdown(cluster):
    result = cluster.exec_pbm_cli("config --out json")
    assert result.rc == 0, result.stdout + result.stderr
    restore = json.loads(result.stdout).get("restore") or {}
    return (restore.get("timeouts") or {}).get("mongodShutdown")


@pytest.mark.timeout(600, func_only=True)
@pytest.mark.parametrize("backup_type, step, wait, wait_text", [
    ("physical", "first", 1, "1s"),
    ("physical", "recover", 5, "5s"),
    ("incremental", "recover", 5, "5s"),
    ("pitr", "pitr", 5, "5s"),
])
def test_physical_restore_mongod_shutdown_timeout_PBM_T388(start_cluster, cluster, backup_type, step, wait, wait_text):
    """
    Verify physical, incremental and physical + PITR restores fail when a mongod shutdown takes longer than
    restore.timeouts.mongodShutdown, for the first shutdown and the temporary mongod shutdowns
    """
    client = pymongo.MongoClient(cluster.connection)
    client["test"]["test"].insert_many([{"_id": i} for i in range(1000)])
    if backup_type == "incremental":
        cluster.make_backup("incremental --base")
        client["test"]["test"].insert_many([{"_id": i} for i in range(1000, 1100)])
        backup = cluster.make_backup("incremental")
    elif backup_type == "pitr":
        base = cluster.make_backup("physical")
        cluster.enable_pitr(pitr_extra_args="--set pitr.oplogSpanMin=0.1")
        client["test"]["test"].insert_many([{"_id": i} for i in range(1000, 1100)])
        time.sleep(2)
        pitr = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S")
        cluster.disable_pitr(pitr)
        backup = f"--time={pitr} --base-snapshot={base}"
    else:
        backup = cluster.make_backup("physical")
    result = cluster.exec_pbm_cli(f"config --set restore.timeouts.mongodShutdown={wait}")
    assert result.rc == 0, result.stdout + result.stderr

    _fake_slow_shutdown(step, 180, finish=False)
    result = cluster.make_restore(backup, expect_failure=True, timeout=400)
    output = result.stdout + result.stderr
    Cluster.log(f"Restore rc={result.rc}\n{output}")

    assert result.rc != 0, output
    assert f"timeout ({wait_text}) during waiting for lock file" in output, output
    step_error = SHUTDOWN_STEPS[step][1]
    if step_error:
        assert step_error in output, output


@pytest.mark.timeout(600, func_only=True)
@pytest.mark.parametrize("setting", ["unset", "0"])
def test_physical_restore_mongod_shutdown_default_PBM_T389(start_cluster, cluster, setting):
    """
    Verify physical restore succeeds with a slow mongod shutdown when restore.timeouts.mongodShutdown
    is not set or is 0 (default 30 minutes)
    """
    client = pymongo.MongoClient(cluster.connection)
    client["test"]["test"].insert_many([{"_id": i} for i in range(1000)])
    backup = cluster.make_backup("physical")
    client.drop_database("test")
    if setting == "0":
        result = cluster.exec_pbm_cli("config --set restore.timeouts.mongodShutdown=0")
        assert result.rc == 0, result.stdout + result.stderr
    assert _saved_mongod_shutdown(cluster) is None, "mongodShutdown should not be stored"

    _fake_slow_shutdown("first", 10, finish=True)
    cluster.make_restore(backup, restart_cluster=True, check_pbm_status=True, timeout=400)

    assert pymongo.MongoClient(cluster.connection)["test"]["test"].count_documents({}) == 1000


@pytest.mark.timeout(300, func_only=True)
@pytest.mark.parametrize("method, key, value, expected_rc, expected_saved, expected_error", [
    ("set", "mongodShutdown", "1", 0, 1, None),
    ("set", "mongodShutdown", "1800", 0, 1800, None),
    ("set", "mongodShutdown", "4294967295", 0, 4294967295, None),
    ("set", "mongodShutdown", "0", 0, None, None),
    ("set", "mongodShutdown", "-1", 1, 600, "casting value of restore.timeouts.mongodShutdown"),
    ("set", "mongodShutdown", "abc", 1, 600, "casting value of restore.timeouts.mongodShutdown"),
    ("set", "mongodShutdown", "1.5", 1, 600, "casting value of restore.timeouts.mongodShutdown"),
    ("set", "mongodShutdown", "30m", 1, 600, "casting value of restore.timeouts.mongodShutdown"),
    ("set", "mongodShutdown", "4294967296", 1, 600, "casting value of restore.timeouts.mongodShutdown"),
    ("set", "mongodShutdwn", "60", 1, 600, "invalid config key"),
    ("file", "mongodShutdown", "3600", 0, 3600, None),
    ("file", "mongodShutdown", "-1", 1, 600, "cannot unmarshal"),
    ("file", "mongodShutdown", "abc", 1, 600, "cannot unmarshal"),
    ("file", "mongodShutdown", "1.5", 0, 1, None),  # YAML decimal is truncated, not refused
    ("file", "mongodShutdown", "30m", 1, 600, "cannot unmarshal"),
    ("file", "mongodShutdown", "4294967296", 1, 600, "cannot unmarshal"),
    ("file", "mongodShutdwn", "60", 1, 600, "mongodShutdwn not found"),
])
def test_mongod_shutdown_config_validation_PBM_T390(validation_cluster, cluster, method, key, value,
                                                   expected_rc, expected_saved, expected_error):
    """
    Verify restore.timeouts.mongodShutdown validation via pbm config --set and --file
    """
    assert cluster.exec_pbm_cli("config --set restore.timeouts.mongodShutdown=600").rc == 0
    if method == "set":
        result = cluster.exec_pbm_cli(f"config --set restore.timeouts.{key}={value}")
    else:
        script = ("cp /etc/pbm-aws-provider.conf /tmp/pbm.yaml && "
                  f"printf '\\n%s\\n' 'restore:' '  timeouts:' '    {key}: {value}' >> /tmp/pbm.yaml")
        assert docker.from_env().containers.get("rs101").exec_run(["sh", "-c", script]).exit_code == 0
        result = cluster.exec_pbm_cli("config --file /tmp/pbm.yaml")
    output = result.stdout + result.stderr

    assert result.rc == expected_rc, f"Expected rc={expected_rc}, got rc={result.rc}: {output}"
    if expected_error:
        assert expected_error in output, f"Expected '{expected_error}' in output, got: {output}"
    assert _saved_mongod_shutdown(cluster) == expected_saved
