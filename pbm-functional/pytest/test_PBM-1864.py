import json
import os
import time

import pymongo
import pytest
import testinfra
from cluster import Cluster


@pytest.fixture(scope="package")
def config():
    return {"_id": "rs1", "members": [{"host": "rs101"}, {"host": "rs102"}, {"host": "rs103"}]}


@pytest.fixture(scope="package")
def cluster(config):
    return Cluster(config)


@pytest.fixture(scope="function")
def start_cluster(cluster, request):
    upgrade_info = Cluster.prepare_next_major_psmdb()
    if upgrade_info is None:
        pytest.skip(
            f"No next major PSMDB upgrade target (PSMDB >= {Cluster.LATEST_PSMDB} or tarball unavailable for arch/OS)"
        )

    try:
        cluster.destroy()
        os.chmod("/backups", 0o777)
        os.system("rm -rf /backups/*")
        cluster.create()
        cluster.setup_pbm()
        yield upgrade_info
    finally:
        if request.config.getoption("--verbose"):
            cluster.get_logs()
        cluster.destroy(cleanup_backups=True)


def _get_agent_pids(cluster):
    return {
        host: testinfra.get_host("docker://" + host).check_output("pgrep -nx pbm-agent").strip()
        for host in cluster.pbm_hosts
    }


def _get_build_info(connection):
    client = pymongo.MongoClient(connection)
    try:
        info = client.admin.command("buildInfo")
        return {
            "version": info["version"],
            "psmdbVersion": info.get("psmdbVersion", ""),
        }
    finally:
        client.close()


def _get_fcv(connection):
    client = pymongo.MongoClient(connection)
    try:
        res = client.admin.command({"getParameter": 1, "featureCompatibilityVersion": 1})
        return res["featureCompatibilityVersion"]["version"]
    finally:
        client.close()


def _wait_agents_version(cluster, expected_version, expected_psmdb_version, timeout=60):
    end = time.time() + timeout
    last_agents = []
    while time.time() < end:
        client = pymongo.MongoClient(cluster.connection)
        try:
            agents = list(client["admin"]["pbmAgents"].find({}))
        finally:
            client.close()
        last_agents = [(a.get("n"), a.get("mv"), a.get("pv"), a.get("e")) for a in agents]
        if len(agents) == len(cluster.pbm_hosts) and all(
            a.get("mv") == expected_version and a.get("pv") == expected_psmdb_version for a in agents
        ):
            Cluster.log(f"All pbmAgents refreshed to {expected_version}: {last_agents}")
            return
        time.sleep(1)
    assert False, (
        f"Timed out waiting for admin.pbmAgents to report mv={expected_version!r}, "
        f"pv={expected_psmdb_version!r}; last seen: {last_agents}"
    )


def _assert_backup_version(cluster, backup_name, expected_version, expected_fcv):
    res = cluster.exec_pbm_cli(f"describe-backup {backup_name} --out=json")
    assert res.rc == 0, res.stdout + res.stderr
    desc = json.loads(res.stdout)
    assert desc.get("mongodb_version") == expected_version, (
        f"describe-backup mongodb_version mismatch: got {desc.get('mongodb_version')!r}, expected {expected_version!r}"
    )
    assert desc.get("fcv") == expected_fcv, (
        f"describe-backup fcv mismatch: got {desc.get('fcv')!r}, expected {expected_fcv!r}"
    )

    client = pymongo.MongoClient(cluster.connection)
    try:
        meta = client["admin"]["pbmBackups"].find_one({"name": backup_name})
    finally:
        client.close()
    assert meta is not None, f"Backup {backup_name} not found in admin.pbmBackups"
    assert meta.get("mongodb_version") == expected_version, (
        f"pbmBackups mongodb_version mismatch: got {meta.get('mongodb_version')!r}, expected {expected_version!r}"
    )
    assert meta.get("fcv") == expected_fcv, (
        f"pbmBackups fcv mismatch: got {meta.get('fcv')!r}, expected {expected_fcv!r}"
    )
    replsets = meta.get("replsets") or []
    assert replsets, f"pbmBackups replsets empty for {backup_name}"
    for rs in replsets:
        assert rs.get("mongo_version") == expected_version, (
            f"pbmBackups replset {rs.get('name')} mongo_version mismatch: "
            f"got {rs.get('mongo_version')!r}, expected {expected_version!r}"
        )


def _take_backup(cluster, backup_type, extra_doc=None):
    if backup_type == "incremental":
        cluster.make_backup("incremental --base")
        if extra_doc is not None:
            client = pymongo.MongoClient(cluster.connection)
            try:
                client["test"]["test"].insert_one(extra_doc)
            finally:
                client.close()
        return cluster.make_backup("incremental")
    return cluster.make_backup(backup_type)


@pytest.mark.timeout(900, func_only=True)
@pytest.mark.parametrize("upgrade_fcv", [False, True], ids=["without_fcv_upgrade", "with_fcv_upgrade"])
@pytest.mark.parametrize("backup_type", ["physical", "incremental", "logical"])
def test_backup_restore_after_major_mongod_upgrade_PBM_T400(start_cluster, cluster, backup_type, upgrade_fcv):
    """
    Verify pbm-agent refreshes mongod version without restarting after an in-place major version upgrade
    (with and without FCV upgrade), stamps post-upgrade backups with the new version, and restores them.
    """
    upgrade_info = start_cluster
    cluster.check_pbm_status()

    old_build = _get_build_info(cluster.connection)
    old_fcv = _get_fcv(cluster.connection)
    pids_before = _get_agent_pids(cluster)

    client = pymongo.MongoClient(cluster.connection)
    client["test"]["test"].insert_many([{"_id": i, "stage": "pre"} for i in range(100)])
    client.close()

    pre_backup = _take_backup(cluster, backup_type, extra_doc={"_id": 1000, "stage": "pre-incr"})
    _assert_backup_version(cluster, pre_backup, old_build["version"], old_fcv)

    # Rolling upgrade: secondaries first, then primary, without restarting pbm-agent.
    members = [m["host"] for m in cluster.config["members"]]
    for host in members[1:] + [members[0]]:
        Cluster.switch_to_alt_mongod(host, restart_pbm=False)

    assert _get_agent_pids(cluster) == pids_before, "pbm-agent PID changed during mongod upgrade"

    if upgrade_fcv:
        cluster.upgrade_fcv(upgrade_info["target_fcv"])
        expected_fcv = upgrade_info["target_fcv"]
    else:
        expected_fcv = old_fcv
        assert _get_fcv(cluster.connection) == old_fcv

    new_build = _get_build_info(cluster.connection)
    assert new_build["version"] == upgrade_info["target_version"], (
        f"Expected upgraded mongod {upgrade_info['target_version']}, got {new_build['version']}"
    )
    assert new_build["version"] != old_build["version"]

    _wait_agents_version(cluster, new_build["version"], new_build["psmdbVersion"])
    cluster.check_pbm_status()
    assert _get_agent_pids(cluster) == pids_before, "pbm-agent restarted unexpectedly"

    if backup_type in ("physical", "incremental"):
        res = cluster.exec_pbm_cli(f"config --set restore.mongodLocation={upgrade_info['mongod_path']} --wait")
        assert res.rc == 0, res.stdout + res.stderr

    client = pymongo.MongoClient(cluster.connection)
    client["test"]["test"].insert_many([{"_id": i, "stage": "post"} for i in range(100, 200)])
    client.close()

    post_backup = _take_backup(cluster, backup_type, extra_doc={"_id": 2000, "stage": "post-incr"})
    _assert_backup_version(cluster, post_backup, new_build["version"], expected_fcv)

    client = pymongo.MongoClient(cluster.connection)
    expected_count = client["test"]["test"].count_documents({})
    deleted = client["test"]["test"].delete_many({})
    assert deleted.deleted_count == expected_count
    client.close()

    cluster.make_restore(
        post_backup,
        restart_cluster=backup_type in ("physical", "incremental"),
        check_pbm_status=True,
    )

    client = pymongo.MongoClient(cluster.connection)
    try:
        restored_count = client["test"]["test"].count_documents({})
        assert restored_count == expected_count, f"Expected {expected_count} restored docs, got {restored_count}"
    finally:
        client.close()

    if backup_type in ("physical", "incremental"):
        res = cluster.make_restore(pre_backup, expect_failure=True)
        output = res.stdout + res.stderr
        assert res.rc != 0, f"Expected pre-upgrade backup restore to fail: {output}"
        assert "is not compatible with Mongo" in output, output
