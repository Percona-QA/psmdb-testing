import os
import time
from datetime import UTC, datetime

import pymongo
import pytest
from bson.max_key import MaxKey
from bson.min_key import MinKey
from cluster import Cluster
from packaging import version

import docker


def _mongod_version():
    return (
        docker.from_env()
        .containers.run(
            image="replica_member/local",
            remove=True,
            command="bash -c 'mongod --version | head -n1 | sed \"s/db version v//\"'",
        )
        .decode("utf-8", errors="replace")
        .strip()
    )


@pytest.fixture(scope="package")
def config():
    return {
        "mongos": "mongos",
        "configserver": {"_id": "rscfg", "members": [{"host": "rscfg01"}]},
        "shards": [
            {"_id": "rs1", "members": [{"host": "rs101"}]},
            {"_id": "rs2", "members": [{"host": "rs201"}]},
        ],
    }


@pytest.fixture(scope="package")
def cluster(config):
    return Cluster(config)


@pytest.fixture(scope="function")
def start_cluster(cluster, request):
    try:
        cluster.destroy()
        os.chmod("/backups", 0o777)
        os.system("rm -rf /backups/*")
        cluster.create()
        cluster.setup_pbm("/etc/pbm-fs.conf")
        yield True
    finally:
        if request.config.getoption("--verbose"):
            cluster.get_logs()
        cluster.destroy(cleanup_backups=True)


@pytest.fixture(scope="package")
def config_shard_config():
    if version.parse(_mongod_version()) < version.parse("8.0.0"):
        pytest.skip("Unsupported version for config shards (MongoDB < 8.0)")
    return {
        "mongos": "mongos",
        "configserver": {"_id": "rscfg", "members": [{"host": "rscfg01"}]},
        "shards": [
            {"_id": "rs1", "members": [{"host": "rs101"}]},
        ],
    }


@pytest.fixture(scope="package")
def config_shard_cluster(config_shard_config):
    return Cluster(config_shard_config)


@pytest.fixture(scope="function")
def start_config_shard_cluster(config_shard_cluster, request):
    try:
        config_shard_cluster.destroy()
        os.chmod("/backups", 0o777)
        os.system("rm -rf /backups/*")
        config_shard_cluster.create()
        config_shard_cluster.setup_pbm("/etc/pbm-fs.conf")
        client = pymongo.MongoClient(config_shard_cluster.connection)
        client.admin.command({"transitionFromDedicatedConfigServer": 1})
        client.close()
        yield True
    finally:
        if request.config.getoption("--verbose"):
            config_shard_cluster.get_logs()
        config_shard_cluster.destroy(cleanup_backups=True)


def _bound_sort_key(bound):
    val = bound["x"]
    if isinstance(val, MinKey):
        return (0, 0)
    if isinstance(val, MaxKey):
        return (2, 0)
    return (1, val)


def _get_chunks(client, ns):
    coll_meta = client["config"]["collections"].find_one({"_id": ns})
    assert coll_meta is not None, f"Missing config.collections metadata for {ns}"
    chunks = list(
        client["config"]["chunks"].find(
            {"uuid": coll_meta["uuid"]},
            {"_id": 0, "min": 1, "max": 1, "shard": 1},
        )
    )
    chunks.sort(key=lambda c: _bound_sort_key(c["min"]))
    return [(c["min"]["x"], c["max"]["x"], c["shard"]) for c in chunks]


def _assert_range_docs(coll, expected_count, sample_phases, where):
    actual = coll.count_documents({})
    assert actual == expected_count, f"{where}: expected {expected_count} docs, got {actual}"
    for key, expected_phase in sample_phases.items():
        doc = coll.find_one({"x": key})
        assert doc is not None, f"{where}: missing document x={key}"
        assert doc["phase"] == expected_phase, (
            f"{where}: document x={key} has phase={doc['phase']!r}, expected {expected_phase!r}"
        )


def _run_chunk_operations_scenario(cluster, primary_shard, target_shard):
    """
    Exercise split, moveChunk, moveRange, and mergeChunks during a PITR window
    and verify selective PITR restores only the selected collection's data and
    chunk layout while leaving excluded collections untouched.
    """
    client = pymongo.MongoClient(cluster.connection)
    client.admin.command("balancerStop")
    client.admin.command({"enableSharding": "shop", "primaryShard": primary_shard})
    client.admin.command("shardCollection", "shop.selected", key={"x": 1})
    client.admin.command("shardCollection", "shop.excluded", key={"x": 1})

    selected = client["shop"]["selected"]
    excluded = client["shop"]["excluded"]
    selected.insert_many([{"x": i, "phase": "base"} for i in range(400)])
    excluded.insert_many([{"x": i, "phase": "base"} for i in range(200)])

    backup_full = cluster.make_backup("logical")
    backup_selective = cluster.make_backup("logical", ns="shop.selected")
    cluster.enable_pitr(pitr_extra_args="--set pitr.oplogSpanMin=0.1")

    # Core balancer/chunk operations on the selected collection during PITR
    for split_point in (100, 200, 300):
        client.admin.command("split", "shop.selected", middle={"x": split_point})
    client.admin.command("moveChunk", "shop.selected", find={"x": 150}, to=target_shard)
    client.admin.command(
        "moveRange",
        "shop.selected",
        min={"x": 200},
        max={"x": 300},
        toShard=target_shard,
    )
    client.admin.command(
        "mergeChunks",
        "shop.selected",
        bounds=[{"x": 100}, {"x": 300}],
    )

    for key in (50, 150, 250, 350):
        selected.update_one({"x": key}, {"$set": {"phase": "pitr"}})
    selected.insert_many([{"x": i, "phase": "pitr"} for i in range(400, 450)])

    # Concurrent chunk operations on an excluded collection in the same DB during PITR
    client.admin.command("split", "shop.excluded", middle={"x": 100})
    client.admin.command("moveChunk", "shop.excluded", find={"x": 150}, to=target_shard)
    excluded.insert_many([{"x": i, "phase": "pitr"} for i in range(200, 250)])

    expected_selected_chunks = _get_chunks(client, "shop.selected")
    assert expected_selected_chunks == [
        (MinKey(), 100, primary_shard),
        (100, 300, target_shard),
        (300, MaxKey(), primary_shard),
    ], f"Unexpected selected chunks before PITR point: {expected_selected_chunks}"

    time.sleep(2)
    pitr = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S")
    Cluster.log("Time for PITR is: " + pitr)
    time.sleep(2)

    # Diverge both collections after the PITR point
    client.admin.command("moveChunk", "shop.selected", find={"x": 350}, to=target_shard)
    client.admin.command("split", "shop.selected", middle={"x": 200})
    selected.delete_many({"x": {"$lt": 50}})
    selected.insert_many([{"x": i, "phase": "after_pitr"} for i in range(500, 550)])

    client.admin.command("split", "shop.excluded", middle={"x": 150})
    excluded.insert_many([{"x": i, "phase": "after_pitr"} for i in range(250, 300)])
    expected_excluded_chunks = _get_chunks(client, "shop.excluded")
    assert expected_excluded_chunks == [
        (MinKey(), 100, primary_shard),
        (100, 150, target_shard),
        (150, MaxKey(), target_shard),
    ], f"Unexpected excluded chunks before restore: {expected_excluded_chunks}"

    cluster.disable_pitr(pitr)

    selected_samples = {10: "base", 50: "pitr", 150: "pitr", 250: "pitr", 350: "pitr", 425: "pitr"}
    excluded_samples = {10: "base", 125: "base", 225: "pitr", 275: "after_pitr"}

    # 1. Selective PITR restore from full logical base snapshot
    cluster.make_restore(
        f"--time={pitr} --base-snapshot={backup_full}",
        restore_opts=["--ns=shop.selected"],
        check_pbm_status=True,
    )

    client = pymongo.MongoClient(cluster.connection)
    client.admin.command("balancerStop")
    assert client["shop"].command("collstats", "selected").get("sharded") is True
    assert client["shop"].command("collstats", "excluded").get("sharded") is True
    assert _get_chunks(client, "shop.selected") == expected_selected_chunks
    assert _get_chunks(client, "shop.excluded") == expected_excluded_chunks
    _assert_range_docs(client["shop"]["selected"], 450, selected_samples, "selected (from full backup)")
    assert client["shop"]["selected"].count_documents({"phase": "after_pitr"}) == 0
    _assert_range_docs(client["shop"]["excluded"], 300, excluded_samples, "excluded (from full backup)")

    # Drop selected, mutate excluded, then verify selective PITR from selective base snapshot
    client["shop"]["selected"].drop()
    client["shop"]["excluded"].insert_one({"x": 300, "phase": "after_restore_1"})

    # 2. Selective PITR restore from selective logical base snapshot
    cluster.make_restore(
        f"--time={pitr} --base-snapshot={backup_selective}",
        check_pbm_status=True,
    )

    client = pymongo.MongoClient(cluster.connection)
    client.admin.command("balancerStop")
    assert client["shop"].command("collstats", "selected").get("sharded") is True
    assert client["shop"].command("collstats", "excluded").get("sharded") is True
    assert _get_chunks(client, "shop.selected") == expected_selected_chunks
    assert _get_chunks(client, "shop.excluded") == expected_excluded_chunks
    _assert_range_docs(client["shop"]["selected"], 450, selected_samples, "selected (from selective backup)")
    _assert_range_docs(
        client["shop"]["excluded"],
        301,
        {**excluded_samples, 300: "after_restore_1"},
        "excluded (from selective backup)",
    )
    Cluster.log("Finished successfully")


@pytest.mark.timeout(600, func_only=True)
def test_logical_selective_pitr_chunk_operations_PBM_T391(start_cluster, cluster):
    """
    PBM-1686: Verify selective logical PITR replays split, moveChunk, moveRange,
    and mergeChunks for selected collections while preserving excluded collections.
    """
    _run_chunk_operations_scenario(cluster, primary_shard="rs1", target_shard="rs2")


@pytest.mark.timeout(600, func_only=True)
def test_logical_selective_pitr_post_snapshot_collections_PBM_T392(start_cluster, cluster):
    """
    PBM-1686: Verify selective logical PITR restores collections created after
    the base snapshot (both sharded and unsharded) while leaving excluded
    post-snapshot sharded collections untouched.
    """
    client = pymongo.MongoClient(cluster.connection)
    client.admin.command("balancerStop")
    client["base"]["seed"].insert_one({"_id": 1, "v": "seed"})

    backup = cluster.make_backup("logical")
    cluster.enable_pitr(pitr_extra_args="--set pitr.oplogSpanMin=0.1")

    # Create and shard collections only after the base snapshot
    client.admin.command({"enableSharding": "newdb", "primaryShard": "rs1"})
    client.admin.command("shardCollection", "newdb.sharded_sel", key={"x": 1})
    client["newdb"]["sharded_sel"].insert_many([{"x": i, "phase": "pitr"} for i in range(200)])
    client.admin.command("split", "newdb.sharded_sel", middle={"x": 100})
    client.admin.command("moveChunk", "newdb.sharded_sel", find={"x": 150}, to="rs2")

    client["newdb"]["unsharded_sel"].insert_many([{"x": i, "phase": "pitr"} for i in range(100)])

    client.admin.command("shardCollection", "newdb.sharded_excl", key={"x": 1})
    client["newdb"]["sharded_excl"].insert_many([{"x": i, "phase": "pitr"} for i in range(200)])
    client.admin.command("split", "newdb.sharded_excl", middle={"x": 100})
    client.admin.command("moveChunk", "newdb.sharded_excl", find={"x": 150}, to="rs2")

    expected_sharded_sel_chunks = _get_chunks(client, "newdb.sharded_sel")
    assert expected_sharded_sel_chunks == [
        (MinKey(), 100, "rs1"),
        (100, MaxKey(), "rs2"),
    ]

    time.sleep(2)
    pitr = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S")
    Cluster.log("Time for PITR is: " + pitr)
    time.sleep(2)

    # Mutate excluded collection after PITR and drop selected collections before restore
    client.admin.command("split", "newdb.sharded_excl", middle={"x": 50})
    client["newdb"]["sharded_excl"].insert_many([{"x": i, "phase": "after_pitr"} for i in range(200, 250)])
    expected_excl_chunks = _get_chunks(client, "newdb.sharded_excl")
    assert expected_excl_chunks == [
        (MinKey(), 50, "rs1"),
        (50, 100, "rs1"),
        (100, MaxKey(), "rs2"),
    ]

    client["newdb"]["sharded_sel"].drop()
    client["newdb"]["unsharded_sel"].drop()

    cluster.disable_pitr(pitr)

    cluster.make_restore(
        f"--time={pitr} --base-snapshot={backup}",
        restore_opts=["--ns=newdb.sharded_sel,newdb.unsharded_sel"],
        check_pbm_status=True,
    )

    client = pymongo.MongoClient(cluster.connection)
    client.admin.command("balancerStop")
    assert client["newdb"].command("collstats", "sharded_sel").get("sharded") is True
    assert client["newdb"].command("collstats", "unsharded_sel").get("sharded", False) is False
    assert client["newdb"].command("collstats", "sharded_excl").get("sharded") is True

    assert _get_chunks(client, "newdb.sharded_sel") == expected_sharded_sel_chunks
    assert _get_chunks(client, "newdb.sharded_excl") == expected_excl_chunks

    _assert_range_docs(client["newdb"]["sharded_sel"], 200, {25: "pitr", 150: "pitr"}, "sharded_sel")
    _assert_range_docs(client["newdb"]["unsharded_sel"], 100, {0: "pitr", 99: "pitr"}, "unsharded_sel")
    _assert_range_docs(
        client["newdb"]["sharded_excl"],
        250,
        {25: "pitr", 75: "pitr", 150: "pitr", 225: "after_pitr"},
        "sharded_excl",
    )
    Cluster.log("Finished successfully")


@pytest.mark.timeout(600, func_only=True)
def test_logical_selective_pitr_chunk_operations_config_shard_PBM_T393(
    start_config_shard_cluster,
    config_shard_cluster,
):
    """
    PBM-1686: Verify selective logical PITR replays split, moveChunk, moveRange,
    and mergeChunks on a config-shard deployment (MongoDB 8.0+).
    """
    _run_chunk_operations_scenario(config_shard_cluster, primary_shard="rs1", target_shard="config")
