import json
import os
import re
from datetime import UTC, datetime, timedelta

import pymongo
import pytest
from cluster import Cluster
from clustersync import Clustersync
from conftest import get_cluster_config
from data_generator import create_all_types_db

# PCSM-335 / PCSM-336: YYYY-MM-DDTHH:MM:SS.mmmZ (RFC 3339, UTC)
RFC3339_UTC_TS = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
RFC3339_TS = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}(?:Z|[+-]\d{2}:\d{2})$"
)
CONSOLE_RECORD = re.compile(
    r"^(?P<ts>.+?)\s+(?P<level>TRC|DBG|INF|WRN|ERR|FTL|PNC)\b"
)
ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")
STARTUP_LOG = "Starting HTTP server"

# PCSM-369: --mongodb-operation-timeout belongs only to the commands that open a
# MongoDB connection (server mode and reset). The HTTP client commands talk to an
# already running server, so they must reject it as an unknown flag.
TIMEOUT_FLAG = "--mongodb-operation-timeout"
UNKNOWN_FLAG_ERROR = f"unknown flag: {TIMEOUT_FLAG}"
HTTP_CLIENT_COMMANDS = ["status", "start", "pause", "resume", "finalize"]


@pytest.fixture(scope="module")
def src_cluster():
    """Create src cluster once per module"""
    config = get_cluster_config("replicaset")
    cluster = Cluster(config['src_config'], mongo_image="mongodb-src/local")
    cluster.create()
    yield cluster
    cluster.destroy()

@pytest.fixture(scope="module")
def dst_cluster():
    """Create dst cluster once per module"""
    config = get_cluster_config("replicaset")
    cluster = Cluster(config['dst_config'], mongo_image="mongodb-dst/local")
    cluster.create()
    yield cluster
    cluster.destroy()

@pytest.fixture(scope="function")
def csync(src_cluster, dst_cluster, request, csync_env):
    """Recreate only PCSM container with new env vars/log level for each test"""
    # Extract log level marker
    log_marker = request.node.get_closest_marker("csync_log_level")
    log_level = log_marker.args[0] if log_marker and log_marker.args else "debug"
    cleanup_test_databases(src_cluster.connection)
    cleanup_test_databases(dst_cluster.connection)

    # Create csync instance with env vars from csync_env fixture
    csync = Clustersync('csync',
                        src_cluster.csync_connection,
                        dst_cluster.csync_connection)
    csync.create(extra_args="--reset-state", log_level=log_level, env_vars=csync_env)

    yield csync

    # Only destroy PCSM container, not MongoDB clusters
    csync.destroy()

def cleanup_test_databases(connection):
    """Drop test databases between test runs"""
    db_names = ["test_db", "init_test_db"]
    client = pymongo.MongoClient(connection)
    for db_name in db_names:
        client.drop_database(db_name)
    left = set(db_names) & set(client.list_database_names())
    assert not left, f"Test databases still exist after cleanup: {left}"

def recreate_csync(csync, dst_cluster, **create_kwargs):
    """
    Replace the PCSM container and give the next run an empty target.
    PCSM fails a run whose target databases already hold data, so the target
    copy of the previous run is dropped after its PCSM is gone.
    """
    csync.destroy()
    cleanup_test_databases(dst_cluster.connection)
    csync.create(**create_kwargs)

def create_test_collection(connection):
    """Create a simple test collection with one document"""
    client = pymongo.MongoClient(connection)
    db = client["test_db"]
    collection = db["test_collection"]
    collection.insert_one({"test": "data"})

def check_command_output(expected_output, actual_output):
    """
    Checks if expected output is in the stdout or stderr of the command.
    """
    stdout = actual_output.cmd_stdout.strip()
    stderr = actual_output.cmd_stderr.strip()
    if expected_output in stdout or expected_output in stderr:
        return True
    raise AssertionError(
        f"Expected {expected_output!r} in command output, "
        f"got stdout={stdout!r}, stderr={stderr!r}"
    )

def run_pcsm_cli(csync, args):
    """
    Run an arbitrary pcsm CLI command inside the csync container.

    Returns (exit_code, output) with stdout and stderr merged, since PCSM writes
    the cobra error to stdout and the fatal log record to stderr.
    """
    exec_result = csync.container.exec_run(["pcsm", *args], demux=True)
    stdout, stderr = exec_result.output
    output = (stdout.decode("utf-8", errors="replace") if stdout else "") + \
             (stderr.decode("utf-8", errors="replace") if stderr else "")
    return exec_result.exit_code, output

def _json_logs(csync_env):
    return str(csync_env.get("PCSM_LOG_JSON", "")).lower() in ("true", "1")

def iter_log_timestamps(logs, json_logs):
    """Yield (line, timestamp) for every PCSM log record """
    for line in logs.splitlines():
        line = ANSI_ESCAPE.sub("", line).strip()
        if not line or line == "No logs found":
            continue
        if json_logs:
            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                raise AssertionError(
                    f"PCSM_LOG_JSON is enabled but log line is not JSON: {line}"
                ) from exc
            if not isinstance(payload, dict):
                raise AssertionError(
                    f"JSON log line is not an object: {line}"
                )
            ts = payload.get("time")
            if not ts:
                raise AssertionError(
                    f"JSON log line is missing a time field: {line}"
                )
            yield line, ts
            continue
        match = CONSOLE_RECORD.match(line)
        if not match:
            raise AssertionError(
                f"PCSM console log line is missing a timestamp/level prefix: {line}"
            )
        yield line, match.group("ts")

def collect_log_timestamps(csync, json_logs):
    assert csync.wait_for_log(STARTUP_LOG, timeout=30), (
        f"PCSM did not log startup: {csync.logs(tail=None)}"
    )
    logs = csync.logs(tail=None)
    timestamps = list(iter_log_timestamps(logs, json_logs))
    assert timestamps, f"No timestamped log lines found:\n{logs}"
    return timestamps

def parse_rfc3339(ts):
    return datetime.fromisoformat(ts)

@pytest.mark.timeout(300, func_only=True)
def test_clone_collections_num_PML_T70(csync, src_cluster, dst_cluster):
    """
    Test PCSM --clone-num-parallel-collections and cloneNumParallelCollections argument
    """
    test_cases = [
        (["--clone-num-parallel-collections=true"], False,
         'Error: invalid argument "true" for "--clone-num-parallel-collections" flag: strconv.ParseInt: parsing "true": invalid syntax',
         "", "cli"),
        (["--clone-num-parallel-collections=1"], True, '"ok": true', "NumParallelCollections: 1", "cli"),
        (["--clone-num-parallel-collections=100"], True, '"ok": true', "NumParallelCollections: 100", "cli"),
        (["--clone-num-parallel-collections=1.5"], False,
         'Error: invalid argument "1.5" for "--clone-num-parallel-collections" flag: strconv.ParseInt: parsing "1.5": invalid syntax',
         "", "cli"),
        (["--clone-num-parallel-collections=05"], True, '"ok": true', "NumParallelCollections: 5", "cli"),
        # (["--clone-num-parallel-collections=0"], False, '', "", "cli"), # Note: Test broken due to PCSM-278
        # (["--clone-num-parallel-collections=-1"], False, '', "", "cli"), # Note: Test broken due to PCSM-278
        (["--clone-num-parallel-collections=test"], False,
         'Error: invalid argument "test" for "--clone-num-parallel-collections" flag: strconv.ParseInt: parsing "test": invalid syntax',
         "", "cli"),
        (["--clone-num-parallel-collections"], False, 'flag needs an argument: --clone-num-parallel-collections', "",
         "cli"),
        ({"cloneNumParallelCollections": 5}, True, '"ok":true', "NumParallelCollections: 5", "http"),
        # ({"cloneNumParallelCollections":-1}, False, 'Bad Request', "", "http"), # Note: Test broken due to PCSM-278
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log), \
                    f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_clone_num_read_workers_PML_T71(csync, src_cluster, dst_cluster):
    """
    Test PCSM --clone-num-read-workers and cloneNumReadWorkers argument
    """
    test_cases = [
        (["--clone-num-read-workers=true"], False,
         'Error: invalid argument "true" for "--clone-num-read-workers" flag: strconv.ParseInt: parsing "true": invalid syntax',
         "", "cli"),
        (["--clone-num-read-workers=1"], True, '"ok": true', "NumReadWorkers: 1", "cli"),
        (["--clone-num-read-workers=05"], True, '"ok": true', "NumReadWorkers: 5", "cli"),
        # (["--clone-num-read-workers=0"], False, '', "", "cli"), # Note: Test broken due to PCSM-278
        (["--clone-num-read-workers"], False, 'flag needs an argument: --clone-num-read-workers', "",
         "cli"),
        ({"cloneNumReadWorkers": 5}, True, '"ok":true', "NumReadWorkers: 5", "http"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_clone_num_insert_workers_PML_T72(csync, src_cluster, dst_cluster):
    """
    Test PCSM --clone-num-insert-workers and cloneNumInsertWorkers argument
    """
    test_cases = [
        (["--clone-num-insert-workers=true"], False,
         'Error: invalid argument "true" for "--clone-num-insert-workers" flag: strconv.ParseInt: parsing "true": invalid syntax',
         "", "cli"),
        (["--clone-num-insert-workers=1"], True, '"ok": true', "NumInsertWorkers: 1", "cli"),
        (["--clone-num-insert-workers=05"], True, '"ok": true', "NumInsertWorkers: 5", "cli"),
        # (["--clone-num-insert-workers=0"], False, '', "", "cli"), # Note: Test broken due to PCSM-278
        (["--clone-num-insert-workers"], False, 'flag needs an argument: --clone-num-insert-workers', "",
         "cli"),
        ({"cloneNumInsertWorkers": 5}, True, '"ok":true', "NumInsertWorkers: 5", "http"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), f"Expected '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_clone_segment_size_PML_T73(csync, src_cluster, dst_cluster):
    """
    Test PCSM --clone-segment-size and cloneSegmentSize argument
    """
    test_cases = [
        (["--clone-segment-size=true"], False,
         'Error: invalid clone segment size: invalid cloneSegmentSize value: true: strconv.ParseFloat: parsing "": invalid syntax',
         "", "cli"),
        # Exactly 457.76MiB (true size)
        (["--clone-segment-size=479994880B"], True, '"ok": true', "SegmentSizeBytes: 479994880 (480 MB)", "cli"),
        (["--clone-segment-size=64GiB"], True, '"ok": true', "SegmentSizeBytes: 68719476736 (69 GB)", "cli"),
        ({"cloneSegmentSize": "64GiB"}, True, '"ok":true', "SegmentSizeBytes: 68719476736 (69 GB)", "http"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), f"Expected '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_clone_read_batch_size_PML_T74(csync, src_cluster, dst_cluster):
    """
    Test PCSM --clone-read-batch-size and cloneReadBatchSize argument
    """
    test_cases = [
        (["--clone-read-batch-size=true"], False,
         'Error: invalid clone read batch size: invalid cloneReadBatchSize value: true: strconv.ParseFloat: parsing "": invalid syntax',
         "", "cli"),
        (["--clone-read-batch-size=16777216B"], True, '"ok": true', "ReadBatchSizeBytes: 16777216 (17 MB)", "cli"),
        (["--clone-read-batch-size=16MiB"], True, '"ok": true', "ReadBatchSizeBytes: 16777216 (17 MB)", "cli"),
        # (["--clone-read-batch-size=2GiB"], True, '"ok": true', "", "cli"), Note: Test broken due to PCSM-278
        ({"cloneReadBatchSize":"1GiB"}, True, '"ok":true', "", "http"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), f"Expected '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_clone_skip_presplit_PML_T132(csync, src_cluster, dst_cluster):
    """
    PCSM-382: test PCSM --clone-skip-presplit flag and cloneSkipPresplit HTTP API parameter
    """
    test_cases = [
        (["--clone-skip-presplit"], True, '"ok": true', "cli"),
        (["--clone-skip-presplit=false"], True, '"ok": true', "cli"),
        (["--clone-skip-presplit=1"], True, '"ok": true', "cli"),
        (["--clone-skip-presplit=yes"], False,
         'Error: invalid argument "yes" for "--clone-skip-presplit" flag: strconv.ParseBool: parsing "yes": invalid syntax',
         "cli"),
        ({"cloneSkipPresplit": True}, True, '"ok":true', "http"),
    ]
    failures = []
    _, help_output = run_pcsm_cli(csync, ["start", "--help"])
    if "--clone-skip-presplit" not in help_output:
        failures.append(f"--clone-skip-presplit is missing from 'pcsm start --help': {help_output}")
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases) + 1} cases:\n" + "\n".join(failures))

@pytest.mark.parametrize("csync_env", [{"PCSM_CLONE_SKIP_PRESPLIT": "true"}], indirect=True)
@pytest.mark.timeout(300, func_only=True)
def test_pcsm_clone_skip_presplit_env_var_PML_T133(csync, src_cluster, dst_cluster, csync_env):
    """
    PCSM-382: test the PCSM_CLONE_SKIP_PRESPLIT environment variable
    """
    create_test_collection(src_cluster.connection)
    assert csync.start()
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"
    expected_log = "'clone-skip-presplit' cannot parse value as 'bool'"
    recreate_csync(csync, dst_cluster, extra_args="--reset-state", env_vars={"PCSM_CLONE_SKIP_PRESPLIT": "abc"})
    assert csync.wait_for_log(expected_log, timeout=30), \
        f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"

@pytest.mark.timeout(300, func_only=True)
def test_use_collection_bulk_write_PML_T77(csync, src_cluster, dst_cluster):
    """
    Test PCSM --use-collection-bulk-write argument and useCollectionBulkWrite environment variable
    """
    test_cases = [
        (["--use-collection-bulk-write=True"], True, '"ok": true', "Use collection-level bulk write", "cli"),
        (["--use-collection-bulk-write=False"], True, '"ok": true', "", "cli"),
        (["--use-collection-bulk-write"], True, '"ok": true', "Use collection-level bulk write", "cli"),
        (["--use-collection-bulk-write==true"], False,
         'Error: invalid argument "=true" for "--use-collection-bulk-write" flag: strconv.ParseBool: parsing "=true": invalid syntax',
         "", "cli"),
        ({"useCollectionBulkWrite": True}, True, '"ok":true', "Use collection-level bulk write", "http"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
            assert check_command_output(expected_cmd_return, csync), f"Expected '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.parametrize("csync_env", [
    {"PCSM_LOG_LEVEL": "DEBUG"},
    {"PCSM_LOG_LEVEL": "INFO"},
    {"PCSM_LOG_LEVEL": "WARN"},
    {"PCSM_LOG_LEVEL": "ERROR"},
], indirect=True)
@pytest.mark.parametrize("mode", [
    "cli",
])
@pytest.mark.timeout(300, func_only=True)
def test_pcsm_log_level_env_var_PML_T75(csync, src_cluster, dst_cluster, csync_env, mode):
    """
    Test the PCSM_LOG_LEVEL environment variable
    """
    try:
        _, _operation_threads_1 = create_all_types_db(src_cluster.connection, "init_test_db")
        assert csync.start(mode=mode)
        assert csync.wait_for_repl_stage(), "Failed to start replication stage"

        log_level = csync_env["PCSM_LOG_LEVEL"]

        # Needed to produce ERR in logs
        csync.start(mode=mode)

        logs = csync.logs(tail=None)

        if log_level == "DEBUG":
            assert "DBG" in csync.cmd_stderr, f"Actual log: '{csync.cmd_stderr}'"
            for log_type in ["DBG", "INF", "WRN", "ERR"]:
                assert log_type in logs, f"{log_type} not found in logs"
        elif log_level == "INFO":
            for log_type in ["INF", "WRN", "ERR"]:
                assert log_type in logs, f"{log_type} not found in logs"
            assert "DBG" not in logs, "Unexpected Debug found in logs"
        elif log_level == "WARN":
            for log_type in ["WRN", "ERR"]:
                assert log_type in logs, f"{log_type} not found in logs"
            for unexpected_log_type in ["DBG", "INF"]:
                assert unexpected_log_type not in logs, f"Unexpected '{unexpected_log_type}' found in logs"
        elif log_level == "ERROR":
            for log_type in ["ERR"]:
                assert log_type in logs, f"{log_type} not found in logs"
            for unexpected_log_type in ["DBG", "INF", "WRN"]:
                assert unexpected_log_type not in logs, f"Unexpected '{unexpected_log_type}' found in logs"
    finally:
        recreate_csync(csync, dst_cluster, extra_args="--reset-state")

@pytest.mark.csync_env({"PCSM_LOG_JSON": "True"})
@pytest.mark.timeout(300, func_only=True)
def test_pcsm_log_json_env_var_PML_T76(csync, src_cluster, dst_cluster, csync_env):
    """
    Test the PCSM_LOG_JSON environment variable
    """
    create_test_collection(src_cluster.connection)
    assert csync.start()
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"
    for line in csync.logs().splitlines():
        try:
            json.loads(line)
        except json.JSONDecodeError:
            raise AssertionError(
                f"Log line '{line}' is not valid JSON"
            )

@pytest.mark.parametrize("csync_env", [
    {},
    {"PCSM_LOG_JSON": "True"},
], indirect=True)
@pytest.mark.timeout(300, func_only=True)
def test_log_timestamp_rfc3339_PML_T115(csync, csync_env):
    """
    PCSM-335: log timestamps use RFC 3339 (T separator, milliseconds, timezone).
    Applies to console and JSON output.
    """
    json_logs = _json_logs(csync_env)
    for line, ts in collect_log_timestamps(csync, json_logs):
        assert RFC3339_TS.match(ts), (
            f"PCSM-335: timestamp {ts!r} is not RFC 3339 "
            f"(YYYY-MM-DDTHH:MM:SS.mmmZ or ±HH:MM)\nline: {line}"
        )
        try:
            parse_rfc3339(ts)
        except ValueError as exc:
            raise AssertionError(
                f"PCSM-335: timestamp {ts!r} is not parseable as RFC 3339\nline: {line}"
            ) from exc

@pytest.mark.parametrize("csync_env", [
    {"TZ": "EST5"},
    {"TZ": "NZST-12"},
    {"TZ": "EST5", "PCSM_LOG_JSON": "True"},
    {"TZ": "NZST-12", "PCSM_LOG_JSON": "True"},
], indirect=True)
@pytest.mark.timeout(300, func_only=True)
def test_log_timestamp_utc_PML_T116(csync, csync_env):
    """
    PCSM-336: log timestamps are always UTC, independent of container TZ.
    POSIX TZ=EST5 is UTC-5 and TZ=NZST-12 is UTC+12 (no tzdata required).
    """
    json_logs = _json_logs(csync_env)
    before = datetime.now(UTC) - timedelta(minutes=5)
    timestamps = collect_log_timestamps(csync, json_logs)
    after = datetime.now(UTC) + timedelta(seconds=5)
    tz = csync_env.get("TZ")
    for line, ts in timestamps:
        assert RFC3339_UTC_TS.match(ts), (
            f"PCSM-336: timestamp {ts!r} is not UTC with TZ={tz}\nline: {line}"
        )
        parsed = parse_rfc3339(ts)
        assert parsed.utcoffset() == timedelta(0), (
            f"PCSM-336: timestamp {ts!r} is not UTC with TZ={tz}\nline: {line}"
        )
        assert before <= parsed <= after, (
            f"PCSM-336: timestamp {ts!r} is not wall-clock UTC "
            f"(window {before.isoformat()} .. {after.isoformat()}) with TZ={tz}. "
            "Local time labeled as Z would be offset by hours.\n"
            f"line: {line}"
        )

@pytest.mark.csync_env({"PCSM_USE_COLLECTION_BULK_WRITE": "True"})
@pytest.mark.timeout(300, func_only=True)
@pytest.mark.parametrize("expected_log", [
    "Use collection-level bulk write",
])
def test_pcsm_use_collection_bulk_write_env_var_PML_T78(src_cluster, dst_cluster, csync, expected_log, csync_env):
    """
    Test the PCSM_USE_COLLECTION_BULK_WRITE environment variable
    """
    create_test_collection(src_cluster.connection)
    assert csync.start()
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"
    assert csync.wait_for_log(expected_log), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"

@pytest.mark.timeout(300, func_only=True)
def test_repl_num_workers_PML_T83(csync, src_cluster, dst_cluster):
    """
    Test PCSM --repl-num-workers CLI flag and replNumWorkers HTTP API parameter.
    Validates input parsing, log output, and successful replication with non-default worker counts.
    """
    test_cases = [
        (["--repl-num-workers=2.5"], False, 'invalid syntax', "", "cli"),
        (["--repl-num-workers=2"], True, '"ok": true', "NumWorkers: 2", "cli"),
        ({"replNumWorkers": 4}, True, '"ok":true', "NumWorkers: 4", "http"),
        (["--repl-num-workers=0"], True, '"ok": true', f"NumWorkers: {os.cpu_count()}", "cli"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log, tail=3000), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=3000)}"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.parametrize("csync_env", [{"PCSM_REPL_NUM_WORKERS": "2"}], indirect=True)
@pytest.mark.timeout(300, func_only=True)
def test_pcsm_repl_num_workers_env_var_PML_T84(csync, src_cluster, dst_cluster, csync_env):
    """
    Test the PCSM_REPL_NUM_WORKERS environment variable.
    Verify that setting worker count via env var results in successful replication
    and the worker pool log message reflects the configured count.
    """
    create_test_collection(src_cluster.connection)
    assert csync.start()
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"
    logs = csync.logs(tail=3000)
    assert 'NumWorkers: 2' in logs, "Expected 'NumWorkers: 2' not found in logs"

@pytest.mark.timeout(300, func_only=True)
def test_repl_change_stream_batch_size_PML_T85(csync, src_cluster, dst_cluster):
    """
    Test PCSM --repl-change-stream-batch-size CLI flag and replChangeStreamBatchSize HTTP API parameter.
    """
    test_cases = [
        (["--repl-change-stream-batch-size=true"], False, 'invalid syntax', "", "cli"),
        (["--repl-change-stream-batch-size=20000"], True, '"ok": true', "ChangeStreamBatchSize: 20000", "cli"),
        ({"replChangeStreamBatchSize": 1000}, True, '"ok":true', "ChangeStreamBatchSize: 1000", "http"),
        (["--repl-change-stream-batch-size=0"], True, '"ok": true', "ChangeStreamBatchSize: 10000", "cli"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log, tail=3000), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=3000)}"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_repl_event_queue_size_PML_T86(csync, src_cluster, dst_cluster):
    """
    Test PCSM --repl-event-queue-size CLI flag and replEventQueueSize HTTP API parameter.
    """
    test_cases = [
        (["--repl-event-queue-size=0.5"], False, 'invalid syntax', "", "cli"),
        (["--repl-event-queue-size=100"], True, '"ok": true', "EventQueueSize: 100", "cli"),
        ({"replEventQueueSize": 2000}, True, '"ok":true', "EventQueueSize: 2000", "http"),
        (["--repl-event-queue-size=0"], True, '"ok": true', "EventQueueSize: 5000", "cli"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log, tail=3000), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=3000)}"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_repl_worker_queue_size_PML_T87(csync, src_cluster, dst_cluster):
    """
    Test PCSM --repl-worker-queue-size CLI flag and replWorkerQueueSize HTTP API parameter.
    """
    test_cases = [
        (["--repl-worker-queue-size=true"], False,'invalid syntax', "", "cli"),
        (["--repl-worker-queue-size=100"], True, '"ok": true', "WorkerQueueSize: 100", "cli"),
        ({"replWorkerQueueSize": 2000}, True, '"ok":true', "WorkerQueueSize: 2000", "http"),
        (["--repl-worker-queue-size=0"], True, '"ok": true', "WorkerQueueSize: 5000", "cli"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log, tail=3000), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=3000)}"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_repl_bulk_ops_size_PML_T88(csync, src_cluster, dst_cluster):
    """
    Test PCSM --repl-bulk-ops-size CLI flag and replBulkOpsSize HTTP API parameter.
    """
    test_cases = [
        (["--repl-bulk-ops-size=true"], False, 'invalid syntax', "", "cli"),
        (["--repl-bulk-ops-size=10000"], True, '"ok": true', "BulkOpsSize: 10000", "cli"),
        ({"replBulkOpsSize": 500}, True, '"ok":true', "BulkOpsSize: 500", "http"),
        (["--repl-bulk-ops-size=0"], True, '"ok": true', "BulkOpsSize: 5000", "cli"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log, tail=3000), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=3000)}"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_repl_worker_flush_interval_PML_T89(csync, src_cluster, dst_cluster):
    """
    Test PCSM --repl-worker-flush-interval CLI flag and replWorkerFlushInterval HTTP API parameter
    Note: this flag uses string type (duration), not int.
    """
    test_cases = [
        (["--repl-worker-flush-interval=45"], False, 'missing unit in duration', "", "cli"),
        (["--repl-worker-flush-interval=500ms"], True, '"ok": true', "WorkerFlushInterval: 500ms", "cli"),
        ({"replWorkerFlushInterval": "10s"}, True, '"ok":true', "WorkerFlushInterval: 10s", "http"),
        (["--repl-worker-flush-interval=0s"], True, '"ok": true', "WorkerFlushInterval: 1s", "cli"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log, tail=3000), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=3000)}"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_repl_worker_bulk_queue_size_PML_T90(csync, src_cluster, dst_cluster):
    """
    Test PCSM --repl-worker-bulk-queue-size CLI flag and replWorkerBulkQueueSize HTTP API parameter
    """
    test_cases = [
        (["--repl-worker-bulk-queue-size=true"], False, 'invalid syntax', "", "cli"),
        (["--repl-worker-bulk-queue-size=1"], True, '"ok": true', "WorkerBulkQueueSize: 1", "cli"),
        ({"replWorkerBulkQueueSize": 2}, True, '"ok":true', "WorkerBulkQueueSize: 2", "http"),
        (["--repl-worker-bulk-queue-size=0"], True, '"ok": true', "WorkerBulkQueueSize: 3", "cli"),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (raw_args, should_pass, expected_cmd_return, expected_log, mode) in enumerate(test_cases):
        try:
            result = csync.start(mode=mode, raw_args=raw_args)
            assert result == should_pass, f"Expected should_pass={should_pass}, got {result}"
            assert check_command_output(expected_cmd_return, csync), \
                f"Expected command output '{expected_cmd_return}', got STDOUT: {csync.cmd_stdout} STDERR: {csync.cmd_stderr}"
            if should_pass:
                assert csync.wait_for_repl_stage(), "Failed to start replication stage"
            if expected_log and should_pass:
                assert csync.wait_for_log(expected_log, tail=3000), f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=3000)}"
        except AssertionError as e:
            failures.append(f"Case {idx+1} {raw_args}: {e!s}")
        finally:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.timeout(300, func_only=True)
def test_client_compressors_PML_T91(csync, src_cluster, dst_cluster):
    """
    Test PCSM --source-client-compressors and --target-client-compressors server flags.
    These are server-level flags passed when starting the PCSM server process.
    Invalid compressor values are silently filtered out by the server.
    """
    test_cases = [
        # (extra_args, expected_logs)
        ("", ["source client compressors: [snappy zstd zlib]",
              "target client compressors: [snappy zstd zlib]"]),
        ("--source-client-compressors=zstd", ["source client compressors: [zstd]"]),
        ("--target-client-compressors=snappy", ["target client compressors: [snappy]"]),
        ("--source-client-compressors=zstd,zlib --target-client-compressors=snappy,zstd",
         ["source client compressors: [zstd zlib]", "target client compressors: [snappy zstd]"]),
    ]
    failures = []
    create_test_collection(src_cluster.connection)
    for idx, (extra_args, expected_logs) in enumerate(test_cases):
        try:
            recreate_csync(csync, dst_cluster, extra_args="--reset-state " + extra_args)
            result = csync.start()
            assert result is True, "Failed to start csync"
            assert csync.wait_for_repl_stage(), "Failed to start replication stage"
            logs = csync.logs(tail=None)
            for expected_log in expected_logs:
                assert expected_log in logs, f"Expected '{expected_log}' does not appear in logs"
        except AssertionError as e:
            failures.append(f"Case {idx+1} [{extra_args or 'defaults'}]: {e!s}")
    if failures:
        pytest.fail(f"Failed {len(failures)}/{len(test_cases)} cases:\n" + "\n".join(failures))

@pytest.mark.parametrize("csync_env", [
    {"PCSM_SOURCE_CLIENT_COMPRESSORS": "zstd"},
    {"PCSM_TARGET_CLIENT_COMPRESSORS": "snappy,zlib"},
], indirect=True)
@pytest.mark.timeout(300, func_only=True)
def test_client_compressors_env_var_PML_T92(csync, src_cluster, dst_cluster, csync_env):
    """
    Test PCSM_SOURCE_CLIENT_COMPRESSORS and PCSM_TARGET_CLIENT_COMPRESSORS environment variables.
    """
    create_test_collection(src_cluster.connection)
    assert csync.start()
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"
    logs = csync.logs(tail=None)
    if "PCSM_SOURCE_CLIENT_COMPRESSORS" in csync_env:
        expected = "source client compressors: [zstd]"
        assert expected in logs, f"Expected '{expected}' does not appear in logs"
    if "PCSM_TARGET_CLIENT_COMPRESSORS" in csync_env:
        expected = "target client compressors: [snappy zlib]"
        assert expected in logs, f"Expected '{expected}' does not appear in logs"

@pytest.mark.timeout(300, func_only=True)
def test_mongodb_operation_timeout_PML_T119(csync, src_cluster, dst_cluster):
    """
    Test PCSM --mongodb-operation-timeout flag.

    PCSM-369: the flag belongs to the server, the HTTP client commands reject it.
    """
    # server values that abort PCSM at startup: (flag value, expected error)
    invalid_values = [
        ("abc", "'mongodb-operation-timeout' time: invalid duration"),
        ("45", "'mongodb-operation-timeout' time: missing unit in duration"),
        ("-1s", 'invalid value "-1s" for "Timeout": value must be positive'),
    ]
    # commands that do not accept the flag, with the flag on both sides of the
    # command name: (CLI arguments, expected error)
    rejected_args = [([command, f"{TIMEOUT_FLAG}=1s"], UNKNOWN_FLAG_ERROR)
                     for command in HTTP_CLIENT_COMMANDS + ["version"]]
    rejected_args += [([f"{TIMEOUT_FLAG}=1s", "status"], UNKNOWN_FLAG_ERROR)]
    # where the flag shows up in the help output: (CLI arguments, is listed)
    help_args = [(["--help"], True), (["status", "--help"], False)]
    failures = []
    for args, expected_output in rejected_args:
        try:
            exit_code, output = run_pcsm_cli(csync, args)
            assert exit_code != 0, f"Expected a non-zero exit code, got {exit_code}: {output}"
            assert expected_output in output, f"Expected '{expected_output}', got: {output}"
        except AssertionError as e:
            failures.append(f"pcsm {' '.join(args)}: {e!s}")
    for args, is_listed in help_args:
        try:
            _, output = run_pcsm_cli(csync, args)
            assert (TIMEOUT_FLAG in output) == is_listed, \
                f"Expected {TIMEOUT_FLAG} listed={is_listed}, got: {output}"
        except AssertionError as e:
            failures.append(f"pcsm {' '.join(args)}: {e!s}")
    # restarts PCSM, so it runs after the cases that exec into a live container
    for value, expected_log in invalid_values:
        try:
            recreate_csync(csync, dst_cluster, extra_args=f"--reset-state {TIMEOUT_FLAG}={value}")
            assert csync.wait_for_log(expected_log, timeout=30), \
                f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
        except AssertionError as e:
            failures.append(f"Case {TIMEOUT_FLAG}={value}: {e!s}")
    if failures:
        pytest.fail(f"Failed {len(failures)} cases:\n" + "\n".join(failures))
    # a non-default timeout is accepted and replication starts
    create_test_collection(src_cluster.connection)
    recreate_csync(csync, dst_cluster, extra_args=f"--reset-state {TIMEOUT_FLAG}=70s")
    assert csync.start()
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"

@pytest.mark.timeout(300, func_only=True)
def test_ha_lease_ttl_PML_T142(csync, src_cluster, dst_cluster):
    """
    PCSM-405: test the PCSM --ha-lease-ttl flag.
    """
    lease_ttl_too_short = "--ha-lease-ttl must be at least 10s, got {}"
    invalid_values = [
        ("9s", lease_ttl_too_short.format("9s")),
        ("-1s", lease_ttl_too_short.format("-1s")),
        ("abc", 'invalid argument "abc" for "--ha-lease-ttl" flag'),
        ("45", "missing unit in duration"),
    ]
    valid_values = [
        ("", "10s"),
        ("--ha-lease-ttl=0s", "10s"),
        ("--ha-lease-ttl=10s", "10s"),
        ("--ha-lease-ttl=10.0009s", "10s"),
        ("--ha-lease-ttl=1m", "1m0s"),
    ]
    failures = []
    _, help_output = run_pcsm_cli(csync, ["--help"])
    if "--ha-lease-ttl" not in help_output:
        failures.append(f"--ha-lease-ttl is missing from 'pcsm --help': {help_output}")
    _, output = run_pcsm_cli(csync, ["status", "--ha-lease-ttl=20s"])
    if "unknown flag: --ha-lease-ttl" not in output:
        failures.append(f"'pcsm status' must reject --ha-lease-ttl, got: {output}")
    for value, expected_log in invalid_values:
        try:
            recreate_csync(csync, dst_cluster, extra_args=f"--reset-state --ha-lease-ttl={value}")
            assert csync.wait_for_log(expected_log, timeout=30), \
                f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
            assert "Starting HTTP server" not in csync.logs(tail=None), \
                "PCSM must abort before it serves HTTP with an invalid lease TTL"
        except AssertionError as e:
            failures.append(f"Case --ha-lease-ttl={value}: {e!s}")
    for extra_args, ttl in valid_values:
        expected_log = f"HALeaseTTL: {ttl}"
        try:
            recreate_csync(csync, dst_cluster, extra_args=f"--reset-state {extra_args}")
            assert csync.wait_for_log(expected_log, timeout=30), \
                f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
        except AssertionError as e:
            failures.append(f"Case [{extra_args or 'default'}]: {e!s}")
    if failures:
        pytest.fail(f"Failed {len(failures)} cases:\n" + "\n".join(failures))
    create_test_collection(src_cluster.connection)
    recreate_csync(csync, dst_cluster, extra_args="--reset-state --ha-lease-ttl=30s")
    assert csync.start()
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"
    assert csync.wait_for_zero_lag(), "Failed to catch up on replication"
    assert csync.finalize(), "Failed to finalize csync service"
    assert pymongo.MongoClient(dst_cluster.connection)["test_db"]["test_collection"].count_documents({}) == 1

@pytest.mark.parametrize("csync_env", [{"PCSM_HA_LEASE_TTL": "45s"}], indirect=True)
@pytest.mark.timeout(300, func_only=True)
def test_pcsm_ha_lease_ttl_env_var_PML_T143(csync, src_cluster, dst_cluster, csync_env):
    """
    PCSM-405: test the PCSM_HA_LEASE_TTL environment variable.
    """
    expected_log = "HALeaseTTL: 45s"
    assert csync.wait_for_log(expected_log, timeout=30), \
        f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
    create_test_collection(src_cluster.connection)
    assert csync.start()
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"
    expected_log = "HALeaseTTL: 20s"
    recreate_csync(csync, dst_cluster, extra_args="--reset-state --ha-lease-ttl=20s", env_vars={"PCSM_HA_LEASE_TTL": "60s"})
    assert csync.wait_for_log(expected_log, timeout=30), \
        f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
    for value, expected_log in [
        ("5s", "--ha-lease-ttl must be at least 10s, got 5s"),
        ("abc", "'ha-lease-ttl' time: invalid duration"),
    ]:
        recreate_csync(csync, dst_cluster, extra_args="--reset-state", env_vars={"PCSM_HA_LEASE_TTL": value})
        assert csync.wait_for_log(expected_log, timeout=30), \
            f"PCSM_HA_LEASE_TTL={value}: expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"

@pytest.mark.parametrize("csync_env", [
    {"PCSM_MONGODB_OPERATION_TIMEOUT": "30s"},
    {"PLM_MONGODB_CLI_OPERATION_TIMEOUT": "30s"},
], indirect=True)
@pytest.mark.timeout(300, func_only=True)
def test_pcsm_mongodb_operation_timeout_env_var_PML_T120(csync, src_cluster, dst_cluster, csync_env):
    """
    Test the PCSM_MONGODB_OPERATION_TIMEOUT environment variable and its
    deprecated PLM_MONGODB_CLI_OPERATION_TIMEOUT alias.
    """
    env_var = next(iter(csync_env))
    create_test_collection(src_cluster.connection)
    if env_var == "PLM_MONGODB_CLI_OPERATION_TIMEOUT":
        expected_log = ("Environment variable PLM_MONGODB_CLI_OPERATION_TIMEOUT is deprecated; "
                        "use PCSM_MONGODB_OPERATION_TIMEOUT instead")
        assert csync.wait_for_log(expected_log, timeout=30), \
            f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
    assert csync.start()
    assert csync.wait_for_repl_stage(), "Failed to start replication stage"
    # the variable configures the timeout, an invalid duration aborts PCSM
    expected_log = "'mongodb-operation-timeout' time: invalid duration"
    recreate_csync(csync, dst_cluster, extra_args="--reset-state", env_vars={env_var: "abc"})
    assert csync.wait_for_log(expected_log, timeout=30), \
        f"Expected '{expected_log}' does not appear in logs: {csync.logs(tail=None)}"
