import json
from datetime import datetime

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


TEMP_MONGOD_STEPS = {
    "recover": ("recoverFromOplogAsStandalone", "recover oplog as standalone"),
    "reset": ("skipShardingConfigurationChecks", "clean-up, rs_reset"),
}


def _fake_slow_shutdown_at_step(option, seconds, finish):
    """ Waits for the temporary mongod started with `option`, waits for it to stop, then
        keeps mongod.lock non-empty for `seconds`. option=None means the first shutdown,
        of the real mongod. """
    lock = "/var/lib/mongo/mongod.lock"
    match = "-x mongod" if option is None else f"-f '{option[:-1]}[{option[-1]}]'"
    script = (
        f"until pgrep {match} >/dev/null; do sleep 0.05; done; "
        f"while pgrep {match} >/dev/null; do sleep 0.05; done; "
        "date -u +%Y-%m-%dT%H:%M:%S > /tmp/fake_start; "
        f"end=$((SECONDS+{seconds})); "
        f"while [ $SECONDS -lt $end ]; do printf 12345 1<> {lock}; sleep 0.05; done"
    )
    if finish:
        script += f"; : > {lock}"
    rs101 = docker.from_env().containers.get("rs101")
    rs101.exec_run(["bash", "-c", script], detach=True)
    return rs101


def _fake_start_time(rs101):
    out = rs101.exec_run(["cat", "/tmp/fake_start"]).output.decode().strip()
    assert out, "fake slow shutdown never started: the restore step was not seen"
    return datetime.strptime(out, "%Y-%m-%dT%H:%M:%S")


def _agent_log_time(rs101, text):
    line = next((ln for ln in rs101.logs().decode().splitlines() if text in ln), None)
    assert line, f"{text!r} not found in the agent log"
    return datetime.strptime(line[:19], "%Y-%m-%dT%H:%M:%S")


@pytest.mark.parametrize(("wait_sec", "wait_text"), [(1, "1s"), (30, "30s"), (120, "2m0s")])
@pytest.mark.timeout(600, func_only=True)
def test_physical_restore_fails_on_mongod_shutdown_timeout(start_cluster, cluster, wait_sec, wait_text):
    """
        Verify mongodShutdown config setting
    """
    client = pymongo.MongoClient(cluster.connection)
    client["test"]["test_coll"].insert_many([{"_id": i, "data": f"value-{i}"} for i in range(1000)])
    backup = cluster.make_backup("physical")

    result = cluster.exec_pbm_cli(f"config --set restore.timeouts.mongodShutdown={wait_sec} --out json")
    assert result.rc == 0, result.stdout + result.stderr
    Cluster.log("Saved restore config: " + cluster.exec_pbm_cli("config --out json").stdout)

    rs101 = _fake_slow_shutdown_at_step(None, 180, finish=False)
    result = cluster.make_restore(backup, expect_failure=True, timeout=400)
    output = result.stdout + result.stderr
    agent_logs = rs101.logs().decode()
    Cluster.log(f"Restore rc={result.rc}\n{output}")
    expected = f"timeout ({wait_text}) during waiting for lock file"
    assert result.rc != 0, output
    assert expected in output, output + "\n" + agent_logs

    waited = (_agent_log_time(rs101, expected) - _fake_start_time(rs101)).total_seconds()
    Cluster.log(f"PBM waited {waited:.0f}s for mongod shutdown (setting: {wait_sec}s)")
    assert wait_sec - 2 <= waited <= wait_sec + 5, f"waited {waited}s, expected about {wait_sec}s"


@pytest.mark.parametrize("setting", ["unset", "0"])
@pytest.mark.timeout(600, func_only=True)
def test_physical_restore_succeeds_when_mongod_shutdown_within_timeout(start_cluster, cluster, setting):
    """
       Verify mongodShutdown does not break restore if shutdown occurs before shutdown
    """
    client = pymongo.MongoClient(cluster.connection)
    docs = [{"_id": i, "data": f"value-{i}"} for i in range(1000)]
    client["test"]["test_coll"].insert_many(docs)
    backup = cluster.make_backup("physical")
    client.drop_database("test")

    if setting == "0":
        result = cluster.exec_pbm_cli("config --set restore.timeouts.mongodShutdown=0 --out json")
        assert result.rc == 0, result.stdout + result.stderr
    assert _saved_mongod_shutdown(cluster) is None, "mongodShutdown should not be stored"

    rs101 = _fake_slow_shutdown_at_step(None, 10, finish=True)
    cluster.make_restore(backup, restart_cluster=True, check_pbm_status=True, timeout=400)

    waited = (_agent_log_time(rs101, "copying backup data") - _fake_start_time(rs101)).total_seconds()
    Cluster.log(f"PBM waited {waited:.0f}s for the slow mongod shutdown (setting: {setting})")
    assert 8 <= waited <= 15, f"waited {waited}s, expected about 10s"
    assert "timeout (" not in rs101.logs().decode(), "unexpected timeout in agent log"

    client = pymongo.MongoClient(cluster.connection)
    assert client["test"]["test_coll"].count_documents({}) == len(docs)

@pytest.mark.parametrize("step", ["recover", "reset"])
@pytest.mark.timeout(600, func_only=True)
def test_physical_restore_fails_on_slow_shutdown_at_temp_mongod_step(start_cluster, cluster, step):
    """
    Verify mongodShutdown is used for the temporary mongod shutdowns after
    "recovering oplog as standalone" and "clean-up and reset replicaset config" stages
    """
    option, step_error = TEMP_MONGOD_STEPS[step]
    client = pymongo.MongoClient(cluster.connection)
    client["test"]["test_coll"].insert_many([{"_id": i, "data": f"value-{i}"} for i in range(1000)])
    backup = cluster.make_backup("physical")

    result = cluster.exec_pbm_cli("config --set restore.timeouts.mongodShutdown=5 --out json")
    assert result.rc == 0, result.stdout + result.stderr

    rs101 = _fake_slow_shutdown_at_step(option, 60, finish=False)
    result = cluster.make_restore(backup, expect_failure=True, timeout=400)
    output = result.stdout + result.stderr
    agent_logs = rs101.logs().decode()
    Cluster.log(f"Restore rc={result.rc}\n{output}")

    expected = "timeout (5s) during waiting for lock file"
    assert result.rc != 0, output
    assert expected in output, output + "\n" + agent_logs
    assert step_error in output, output + "\n" + agent_logs

    waited = (_agent_log_time(rs101, expected) - _fake_start_time(rs101)).total_seconds()
    Cluster.log(f"PBM waited {waited:.0f}s at the {step} step (setting: 5s)")
    assert 3 <= waited <= 10, f"waited {waited}s, expected about 5s"


def _saved_mongod_shutdown(cluster):
    result = cluster.exec_pbm_cli("config --out json")
    assert result.rc == 0, result.stdout + result.stderr
    restore = json.loads(result.stdout).get("restore") or {}
    return (restore.get("timeouts") or {}).get("mongodShutdown")


@pytest.mark.timeout(300, func_only=True)
def test_mongod_shutdown_config_validation(start_cluster, cluster):
    """
        Verify the mongodShutdown validation
    """
    base_conf = "/etc/pbm-aws-provider.conf"
    rs101 = docker.from_env().containers.get("rs101")
    problems = []

    def check(how, value, ok, rc, out, expected_saved, expected_msg=None):
        saved = _saved_mongod_shutdown(cluster)
        Cluster.log(f"[{how}] {value!r}: rc={rc} saved={saved!r} {out.strip()[:200]}")
        if ok and rc != 0:
            problems.append(f"[{how}] {value!r} should be accepted, got rc={rc}: {out}")
        if not ok and rc == 0:
            problems.append(f"[{how}] {value!r} should be refused, but was accepted")
        if not ok and expected_msg and expected_msg not in out:
            problems.append(f"[{how}] {value!r} error should mention {expected_msg!r}: {out}")
        if saved != expected_saved:
            problems.append(f"[{how}] {value!r} saved value is {saved!r}, expected {expected_saved!r}")

    set_cases = [
        ("restore.timeouts.mongodShutdown", "1", True, 1),
        ("restore.timeouts.mongodShutdown", "1800", True, 1800),
        ("restore.timeouts.mongodShutdown", "4294967295", True, 4294967295),
        ("restore.timeouts.mongodShutdown", "0", True, None),   # 0 = default, not stored
        ("restore.timeouts.mongodShutdown", "600", True, 600),
        ("restore.timeouts.mongodShutdown", "-1", False, 600),
        ("restore.timeouts.mongodShutdown", "abc", False, 600),
        ("restore.timeouts.mongodShutdown", "1.5", False, 600),
        ("restore.timeouts.mongodShutdown", "30m", False, 600),
        ("restore.timeouts.mongodShutdown", "4294967296", False, 600),
        ("restore.timeouts.mongodShutdwn", "60", False, 600),
    ]
    for key, value, ok, expected_saved in set_cases:
        result = cluster.exec_pbm_cli(f"config --set {key}={value} --out json")
        msg = f"casting value of {key}" if key.endswith("mongodShutdown") else None
        check(f"--set {key}", value, ok, result.rc, result.stdout + result.stderr, expected_saved, msg)

    file_cases = [
        ("    mongodShutdown: 3600", True, 3600, None),
        ("    mongodShutdown: -1", False, 3600, "cannot unmarshal"),
        ("    mongodShutdown: abc", False, 3600, "cannot unmarshal"),
        ("    mongodShutdown: 1.5", False, 3600, "cannot unmarshal"),
        ("    mongodShutdown: 30m", False, 3600, "cannot unmarshal"),
        ("    mongodShutdown: 4294967296", False, 3600, "cannot unmarshal"),
        ("    mongodShutdwn: 60", False, 3600, "mongodShutdwn not found"),
    ]
    for line, ok, expected_saved, msg in file_cases:
        assert cluster.exec_pbm_cli("config --set restore.timeouts.mongodShutdown=3600").rc == 0
        script = (f"cp {base_conf} /tmp/pbm-1820.yaml && "
                  f"printf '\\n%s\\n' 'restore:' '  timeouts:' '{line}' >> /tmp/pbm-1820.yaml")
        assert rs101.exec_run(["sh", "-c", script]).exit_code == 0
        result = cluster.exec_pbm_cli("config --file /tmp/pbm-1820.yaml --out json")
        check("--file", line.strip(), ok, result.rc, result.stdout + result.stderr, expected_saved, msg)

    assert not problems, "\n".join(problems)
