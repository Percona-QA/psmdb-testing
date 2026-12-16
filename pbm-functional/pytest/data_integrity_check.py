"""
Data checks for restore tests: record the state of the data at one moment, for example just before
a backup, and compare it with the data after the restore.

For every collection on every replica set (each shard on a sharded cluster) the state holds:
  type       collection, view or timeseries
  options    collection options (time-series settings, view definition, capped size, validator...)
  hash       MongoDB's dbHash md5 of all the documents, equal hashes mean identical documents
  indexes    every index with its keys and options
  shard_key  the shard key, sharded collections only
"""
import pymongo

SYSTEM_DBS = ("admin", "config", "local")
FIELDS = ("type", "options", "hash", "shard_key")


def _replset_uri(rs):
    hosts = ",".join(f"{member['host']}:27017" for member in rs["members"])
    return f"mongodb://root:root@{hosts}/?replicaSet={rs['_id']}"


def _shard_keys(cluster):
    """Shard key of every sharded user collection, from mongos: {namespace: key}"""
    if cluster.layout != "sharded":
        return {}
    client = pymongo.MongoClient(cluster.connection)
    try:
        return {
            doc["_id"]: dict(doc["key"])
            for doc in client["config"]["collections"].find({}, {"key": 1})
            if doc["_id"].split(".")[0] not in SYSTEM_DBS
        }
    finally:
        client.close()


def _indexes(collection):
    """Every index of a collection: {name: {key and options}}, without the index version"""
    return {
        index["name"]: {k: (list(v.items()) if k == "key" else v) for k, v in index.items() if k not in ("v", "ns")}
        for index in collection.list_indexes()
    }


def get_data_state(cluster, databases=None):
    """
    Returns the state of every user collection, per replica set: {rs: {db: {collection: {field: value}}}}.
    databases: only these databases.
    On a sharded cluster each shard is read directly, as mongos does not support dbHash.
    """
    replsets = cluster.config["shards"] if cluster.layout == "sharded" else [cluster.config]
    shard_keys = _shard_keys(cluster)
    state = {}
    for rs in replsets:
        client = pymongo.MongoClient(_replset_uri(rs))
        try:
            state[rs["_id"]] = {}
            for db in client.list_database_names():
                if db in SYSTEM_DBS or (databases is not None and db not in databases):
                    continue
                hashes = client[db].command("dbHash")["collections"]
                state[rs["_id"]][db] = {
                    info["name"]: {
                        "type": info.get("type", "collection"),
                        "options": info.get("options", {}),
                        "hash": hashes.get(info["name"]),
                        "indexes": {} if info.get("type") == "view" else _indexes(client[db][info["name"]]),
                        "shard_key": shard_keys.get(f"{db}.{info['name']}"),
                    }
                    for info in client[db].list_collections()
                }
        finally:
            client.close()
    return state


def compare_data_state(expected, actual):
    """
    Compares two get_data_state() results. Returns a list of differences, empty when they are the same
    """
    diffs = []
    for rs in sorted(set(expected) | set(actual)):
        expected_dbs, actual_dbs = expected.get(rs, {}), actual.get(rs, {})
        for db in sorted(set(expected_dbs) | set(actual_dbs)):
            expected_colls, actual_colls = expected_dbs.get(db, {}), actual_dbs.get(db, {})
            for coll in sorted(set(expected_colls) | set(actual_colls)):
                name = f"{rs}: {db}.{coll}"
                if coll not in actual_colls:
                    diffs.append(f"{name} is missing")
                    continue
                if coll not in expected_colls:
                    diffs.append(f"{name} should not exist")
                    continue
                exp, act = expected_colls[coll], actual_colls[coll]
                for field in FIELDS:
                    if exp[field] != act[field]:
                        label = "data" if field == "hash" else field.replace("_", " ")
                        diffs.append(f"{name} {label} differs: expected {exp[field]}, got {act[field]}")
                for index in sorted(set(exp["indexes"]) | set(act["indexes"])):
                    if index not in act["indexes"]:
                        diffs.append(f"{name} index {index} is missing")
                    elif index not in exp["indexes"]:
                        diffs.append(f"{name} index {index} should not exist")
                    elif exp["indexes"][index] != act["indexes"][index]:
                        diffs.append(f"{name} index {index} differs: expected {exp['indexes'][index]}, "
                                     f"got {act['indexes'][index]}")
    return diffs
