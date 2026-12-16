import copy
import time
from datetime import UTC, datetime

import boto3
import pymongo
import pytest
import testinfra
from botocore.config import Config
from cluster import Cluster
from data_integrity_check import compare_data_state, get_data_state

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
    # shards named differently from their replica sets: PBM must look up the shard name to find its databases
    "sharded_custom_names": {
        "mongos": "mongos",
        "configserver": {"_id": "rscfg", "members": [{"host": "rscfg01"}]},
        "shards": [
            {"_id": "rs1", "name": "shardA", "members": [{"host": "rs101"}]},
            {"_id": "rs2", "name": "shardB", "members": [{"host": "rs201"}]},
        ],
    },
}


@pytest.fixture(params=["rs", "sharded", "sharded_custom_names"])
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
        # shard names by replica set, as shards can have custom names
        shard = {s["host"].split("/")[0]: s["_id"] for s in client.admin.command("listShards")["shards"]}
        # a database whose home is the second shard, and a collection spread over both shards.
        # Sharded on "k", not "_id": a {_id: "hashed"} index can be lost on restore (PBM-1839)
        client.admin.command({"enableSharding": f"rs2_db_{suffix}", "primaryShard": shard["rs2"]})
        client.admin.command({"enableSharding": f"sharded_db_{suffix}", "primaryShard": shard["rs1"]})
        client.admin.command("shardCollection", f"sharded_db_{suffix}.coll", key={"k": "hashed"})
        counts.update({f"rs2_db_{suffix}.coll": 10, f"sharded_db_{suffix}.coll": 100})
    for ns, count in counts.items():
        db, coll = ns.split(".", 1)
        docs = [{"_id": i, "k": i, "t": datetime.now(UTC)} for i in range(count)]
        client[db][coll].insert_many(docs)
    return counts


def _create_after_data(client, sharded):
    """Creates the "after" items and 50 extra documents in test.coll_before"""
    after = _create_data(client, sharded, "after")
    client["test"]["coll_before"].insert_many([{"_id": i} for i in range(100, 150)])
    after_dbs = {ns.split(".")[0] for ns in after} - {"test"} | {"view_db_after"}
    databases = client.list_database_names()
    assert after_dbs <= set(databases), f"setup failed, expected {after_dbs} in {databases}"


def _check_full_restore(cluster, expected_state):
    """Checks the system databases are kept and the user data matches `expected_state` exactly"""
    databases = pymongo.MongoClient(cluster.connection).list_database_names()
    system_dbs = {"admin", "config"} if cluster.layout == "sharded" else {"admin", "config", "local"}
    assert system_dbs <= set(databases), f"system databases {system_dbs} should be kept, got {databases}"
    diffs = compare_data_state(expected_state, get_data_state(cluster))
    assert not diffs, "data after the restore differs from the restore point:\n" + "\n".join(diffs)


@pytest.mark.timeout(600, func_only=True)
def test_logical_full_restore_drops_data_not_in_backup_PBM_T391(start_cluster, cluster):
    """
    Verify a full logical restore brings back everything in the backup and removes the databases,
    collections and documents created after the backup
    """
    sharded = cluster.layout == "sharded"
    client = pymongo.MongoClient(cluster.connection)
    _create_data(client, sharded, "before")
    state_at_backup = get_data_state(cluster)
    backup = cluster.make_backup("logical")
    _create_after_data(client, sharded)

    cluster.make_restore(backup, check_pbm_status=True)

    _check_full_restore(cluster, state_at_backup)


@pytest.mark.timeout(600, func_only=True)
def test_logical_pitr_restore_drops_data_after_restore_time_PBM_T393(start_cluster, cluster):
    """
    Verify a full logical PITR restore brings back everything up to the restore time and removes the
    databases, collections and documents created after it
    """
    sharded = cluster.layout == "sharded"
    client = pymongo.MongoClient(cluster.connection)
    _create_data(client, sharded, "before")
    cluster.make_backup("logical")
    cluster.enable_pitr(pitr_extra_args="--set pitr.oplogSpanMin=0.1")
    # created after the backup but before the restore time, so replayed from the oplog
    _create_data(client, sharded, "middle")
    state_at_pitr = get_data_state(cluster)
    time.sleep(2)
    pitr = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S")
    time.sleep(2)
    _create_after_data(client, sharded)
    cluster.disable_pitr(pitr)

    cluster.make_restore(f"--time={pitr}", check_pbm_status=True)

    _check_full_restore(cluster, state_at_pitr)


def _expected_after_selective(at_backup, before_restore, db, coll):
    """
    Works out what the data should look like after restoring only `db.coll` (or the whole db when coll is "*").
    """
    expected = copy.deepcopy(before_restore)
    for rs in set(at_backup) | set(expected):
        backup_colls = at_backup.get(rs, {}).get(db, {})
        current = expected.setdefault(rs, {})
        if coll == "*":
            current[db] = dict(backup_colls)
        else:
            current.setdefault(db, {}).pop(coll, None)
            if coll in backup_colls:
                current[db][coll] = backup_colls[coll]
        if not current[db]:
            del current[db]
    return expected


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
    _create_data(client, sharded, "before")
    at_backup = get_data_state(cluster)
    backup = cluster.make_backup("logical")

    _create_data(client, sharded, "after")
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
    expected = _expected_after_selective(at_backup, get_data_state(cluster), db, coll)

    cluster.make_restore(backup, restore_opts=[f"--ns={ns}"], check_pbm_status=True)

    diffs = compare_data_state(expected, get_data_state(cluster))
    assert not diffs, f"after restoring {ns} the data is not as expected:\n" + "\n".join(diffs)


def _break_backup_manifests(backup):
    """Overwrites the list of contents (metadata.json) of every replica set in the backup with text PBM can't read."""
    s3 = boto3.client("s3", endpoint_url="http://minio:9000", aws_access_key_id="minio1234",
                      aws_secret_access_key="minio1234", region_name="us-east-1",
                      config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"))
    objects = s3.list_objects_v2(Bucket="bcp", Prefix=f"pbme2etest/{backup}/").get("Contents", [])
    manifests = [o["Key"] for o in objects if o["Key"].endswith("/metadata.json")]
    assert manifests, f"no metadata.json found for backup {backup}: {[o['Key'] for o in objects]}"
    for key in manifests:
        s3.put_object(Bucket="bcp", Key=key, Body=b"this is not a backup manifest")


@pytest.mark.timeout(600, func_only=True)
@pytest.mark.parametrize("restore_opts", ["", "--ns=test.coll_before"], ids=["full", "selective"])
def test_restore_with_unreadable_backup_keeps_data_PBM_T394(start_cluster, cluster, restore_opts):
    """
    If the backup's list of contents can't be read, the restore must fail before PBM deletes anything.
    """
    client = pymongo.MongoClient(cluster.connection)
    sharded = cluster.layout == "sharded"
    _create_data(client, sharded, "before")
    backup = cluster.make_backup("logical")
    _create_after_data(client, sharded)
    before_restore = get_data_state(cluster)
    _break_backup_manifests(backup)

    result = testinfra.get_host("docker://" + cluster.pbm_cli).run(f"timeout 240 pbm restore -y {backup} {restore_opts} --wait")
    output = result.stdout + result.stderr
    Cluster.log("Restore output:\n" + output)
    assert result.rc != 0, f"restore from a broken backup should fail:\n{output}"
    assert "validate snapshot manifest before cleanup" in output, f"unexpected restore error:\n{output}"

    diffs = compare_data_state(before_restore, get_data_state(cluster))
    assert not diffs, "data changed although the restore failed:\n" + "\n".join(diffs)
