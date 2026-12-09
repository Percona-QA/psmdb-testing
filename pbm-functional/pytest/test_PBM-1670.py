from datetime import UTC, datetime

import pymongo
import pytest
from cluster import Cluster

CONFIGS = {
    "rs": {"_id": "rs1", "members": [{"host": "rs101"}]},
    "sharded": {
        "mongos": "mongos",
        "configserver": {"_id": "rscfg", "members": [{"host": "rscfg01"}]},
        "shards": [
            {"_id": "rs1", "members": [{"host": "rs101"}]},
            {"_id": "rs2", "members": [{"host": "rs201"}]},
        ],
    },
}


@pytest.fixture(params=["rs", "sharded"])
def cluster(request):
    return Cluster(CONFIGS[request.param])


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


def _create_data(client, sharded, suffix):
    """Creates one of each kind of database and collection, named with `suffix`. Returns the expected doc counts"""
    counts = {f"test.coll_{suffix}": 100, f"db_{suffix}.coll": 10, f"test.timeseries_{suffix}": 10}
    client["test"].create_collection(f"timeseries_{suffix}", timeseries={"timeField": "t"})
    client[f"view_db_{suffix}"].create_collection("view", viewOn="source", pipeline=[])
    if sharded:
        # a database whose home is the second shard, and a collection spread over both shards
        client.admin.command({"enableSharding": f"rs2_db_{suffix}", "primaryShard": "rs2"})
        client.admin.command({"enableSharding": f"sharded_db_{suffix}", "primaryShard": "rs1"})
        client.admin.command("shardCollection", f"sharded_db_{suffix}.coll", key={"_id": "hashed"})
        counts.update({f"rs2_db_{suffix}.coll": 10, f"sharded_db_{suffix}.coll": 100})
    for ns, count in counts.items():
        db, coll = ns.split(".", 1)
        docs = [{"_id": i, "t": datetime.now(UTC)} for i in range(count)]
        client[db][coll].insert_many(docs)
    return counts


@pytest.mark.timeout(600, func_only=True)
def test_logical_full_restore_drops_data_not_in_backup_PBM_T391(start_cluster, cluster):
    """
    Verify a full logical restore brings back everything in the backup and removes the databases,
    collections and documents created after the backup
    """
    sharded = cluster.layout == "sharded"
    client = pymongo.MongoClient(cluster.connection)
    before = _create_data(client, sharded, "before")
    backup = cluster.make_backup("logical")

    after = _create_data(client, sharded, "after")
    client["test"]["coll_before"].insert_many([{"_id": i} for i in range(100, 150)])
    after_dbs = {ns.split(".")[0] for ns in after} - {"test"} | {"view_db_after"}
    databases = client.list_database_names()
    assert after_dbs <= set(databases), f"setup failed, expected {after_dbs} in {databases}"

    cluster.make_restore(backup, check_pbm_status=True)

    client = pymongo.MongoClient(cluster.connection)
    databases = client.list_database_names()
    assert {"admin", "config"} <= set(databases), f"system databases should be kept, got {databases}"
    if not sharded:
        assert "local" in databases, f"local should be kept, got {databases}"
    for db in after_dbs:
        assert db not in databases, f"{db} should be removed, got {databases}"
    collections = [c for c in client["test"].list_collection_names() if not c.startswith("system.")]
    assert sorted(collections) == ["coll_before", "timeseries_before"], f"unexpected collections in test: {collections}"
    for ns, count in before.items():
        db, coll = ns.split(".", 1)
        assert client[db][coll].count_documents({}) == count, f"{ns} should have {count} docs"
    assert "view" in client["view_db_before"].list_collection_names(), "view_db_before.view should be restored"
    if sharded:
        home = client["config"]["databases"].find_one({"_id": "rs2_db_before"})["primary"]
        assert home == "rs2", f"rs2_db_before should still live on rs2, got {home}"

@pytest.mark.timeout(600, func_only=True)
@pytest.mark.parametrize("case, ns", [
    ("changed", "test.coll_before"),
    ("collection_dropped", "test.coll_before"),
    ("database_dropped", "db_before.coll"),
    ("whole_database", "db_before.*"),
])
def test_selective_restore_replaces_only_named_namespace_PBM_T392(start_cluster, cluster, case, ns):
    """
    Verify a selective restore of one collection or one whole database puts it back to the backup's copy,
    also when it was dropped, and leaves everything else untouched
    """
    sharded = cluster.layout == "sharded"
    client = pymongo.MongoClient(cluster.connection)
    before = _create_data(client, sharded, "before")
    backup = cluster.make_backup("logical")

    after = _create_data(client, sharded, "after")
    db, coll = ns.split(".", 1)
    if case == "changed":
        client[db][coll].insert_many([{"_id": i} for i in range(100, 150)])
    elif case == "whole_database":
        client[db]["coll"].insert_many([{"_id": i} for i in range(10, 15)])
        client[db]["coll_new"].insert_many([{"_id": i} for i in range(10)])
    elif case == "collection_dropped":
        client[db].drop_collection(coll)
        assert coll not in client[db].list_collection_names()
    else:
        client.drop_database(db)
        assert db not in client.list_database_names()

    cluster.make_restore(backup, restore_opts=[f"--ns={ns}"], check_pbm_status=True)

    client = pymongo.MongoClient(cluster.connection)
    for name, count in {**before, **after}.items():
        name_db, name_coll = name.split(".", 1)
        assert client[name_db][name_coll].count_documents({}) == count, f"{name} should have {count} docs"
    if case == "whole_database":
        collections = client[db].list_collection_names()
        assert collections == ["coll"], f"only coll should be left in {db}, got {collections}"
    for view_db in ["view_db_before", "view_db_after"]:
        assert "view" in client[view_db].list_collection_names(), f"{view_db}.view should be untouched"

