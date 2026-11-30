import contextlib
import json
import time
from collections.abc import Mapping
from contextlib import contextmanager
from typing import Final, Literal

import bson
from cluster import Cluster
from pymongo import MongoClient, timeout
from pymongo.errors import AutoReconnect, ExecutionTimeout, NetworkTimeout, PyMongoError, ServerSelectionTimeoutError

_DBHASH_TIMEOUT_SECONDS: Final = 60

# Fixed codec so doc equality compares raw BSON bytes (Python NaN != NaN)
_BSON_COMPARE_CODEC = bson.CodecOptions(document_class=dict)
def _bson_doc_eq(d1, d2):
    return bson.encode(d1, codec_options=_BSON_COMPARE_CODEC) == \
           bson.encode(d2, codec_options=_BSON_COMPARE_CODEC)

# Connection error types that should trigger retry
_CONNECTION_ERRORS = (ServerSelectionTimeoutError, NetworkTimeout, AutoReconnect, ConnectionError)

def _safe_close_client(client):
    if client:
        with contextlib.suppress(PyMongoError):
            client.close()

@contextmanager
def _mongo_client_with_retry(uri, max_retries=3, retry_delay=1):
    """
    Context manager that provides MongoClient with automatic retry on connection failures
    """
    client = None
    last_error = None
    current_delay = retry_delay
    for attempt in range(max_retries):
        client = None
        try:
            client = MongoClient(uri, serverSelectionTimeoutMS=10000, socketTimeoutMS=8000, connectTimeoutMS=10000)
            client.admin.command("ping")
            try:
                yield client
                _safe_close_client(client)
                return
            except _CONNECTION_ERRORS as e:
                last_error = e
                _safe_close_client(client)
                client = None
                if attempt < max_retries - 1:
                    Cluster.log(f"Connection error during operation: {e}. Retrying in {current_delay}s...")
                    time.sleep(current_delay)
                    current_delay *= 2
                    continue
                else:
                    break
        except _CONNECTION_ERRORS as e:
            last_error = e
            _safe_close_client(client)
            client = None
            if attempt < max_retries - 1:
                Cluster.log(f"Connection attempt {attempt + 1} failed: {e}. Retrying in {current_delay}s...")
                time.sleep(current_delay)
                current_delay *= 2
            else:
                Cluster.log(f"Failed to connect after {max_retries} attempts: {e}")
        except Exception:
            _safe_close_client(client)
            raise
    _safe_close_client(client)
    if last_error:
        raise last_error

def compare_data(db1, db2):
    """
    Unified function to compare data between two MongoDB setups,
    works with both replica set and sharded clusters
    """
    def resolve_container_or_uri(db):
        if hasattr(db, "connection"):
            return db.connection
        if isinstance(db, str) and db.startswith(("mongodb://", "mongodb+srv://")):
            return db
        return None

    db1_container = resolve_container_or_uri(db1)
    db2_container = resolve_container_or_uri(db2)
    if db1_container is None or db2_container is None:
        raise ValueError("Invalid database argument: must be cluster object or connection string")

    is_sharded = (
        (hasattr(db1, "layout") and db1.layout == "sharded")
        or (hasattr(db2, "layout") and db2.layout == "sharded"))

    mismatch_summary = []
    # Hash mismatch is only checked for replica sets, not sharded clusters.
    # dbHash on capped collections is skipped; they are validated separately
    # via record-by-record comparison below
    if not is_sharded:
        _, mismatch_dbs_hash, mismatch_coll_hash = compare_database_hashes(db1_container, db2_container)
        # A differing hash is not proof of differing data, so confirm each one
        # against the documents before failing the comparison on it.
        mismatch_dbs_hash, mismatch_coll_hash = recheck_hash_mismatches(
            db1_container, db2_container, mismatch_dbs_hash, mismatch_coll_hash)
        if mismatch_dbs_hash:
            mismatch_summary.extend(mismatch_dbs_hash)
        if mismatch_coll_hash:
            mismatch_summary.extend(mismatch_coll_hash)

    _, capped_mismatches = compare_capped_collections(db1_container, db2_container)
    if capped_mismatches:
        mismatch_summary.extend(capped_mismatches)

    all_collections, mismatch_dbs_count, mismatch_coll_count = compare_entries_number(db1_container, db2_container)
    mismatch_metadata = compare_collection_metadata(db1_container, db2_container)
    mismatch_indexes = compare_collection_indexes(db1_container, db2_container, all_collections)

    if mismatch_dbs_count:
        mismatch_summary.extend(mismatch_dbs_count)
    if mismatch_coll_count:
        mismatch_summary.extend(mismatch_coll_count)
    if mismatch_metadata:
        mismatch_summary.extend(mismatch_metadata)
    if mismatch_indexes:
        mismatch_summary.extend(mismatch_indexes)

    if is_sharded:
        mismatch_sharding = compare_collection_sharding(db1_container, db2_container, all_collections)
        if mismatch_sharding:
            mismatch_summary.extend(mismatch_sharding)

    if not mismatch_summary:
        Cluster.log("Data and indexes are consistent between source and destination databases")
        return True, []

    Cluster.log(f"Mismatched databases, collections, or indexes found: {mismatch_summary}")
    return False, mismatch_summary

def compare_collection_records(src_client, dst_client, full_name, max_reported=3):
    """
    Compare one collection document by document, sorted by _id.
    Returns a reason string, or None when every document matches.
    """
    db_name, coll_name = full_name.split(".", 1)
    src_coll = src_client[db_name][coll_name]
    dst_coll = dst_client[db_name][coll_name]
    try:
        src_count = src_coll.count_documents({})
        dst_count = dst_coll.count_documents({})
    except PyMongoError as e:
        Cluster.log(f"Collection '{full_name}': count failed: {e}")
        return f"count error: {e}"

    if src_count != dst_count:
        Cluster.log(f"Collection '{full_name}': record count mismatch {src_count} != {dst_count}")
        return f"record count mismatch: src={src_count}, dst={dst_count}"

    # Stream both cursors in lockstep instead of materializing them
    src_cursor = src_coll.find({}, sort=[("_id", 1)])
    dst_cursor = dst_coll.find({}, sort=[("_id", 1)])
    differing = 0
    try:
        for i, (s_doc, d_doc) in enumerate(zip(src_cursor, dst_cursor)):
            # Byte-level BSON compare so NaN, Decimal128(NaN), binary
            # subtypes etc. are not flagged as different just because
            # Python's value-level equality says so (NaN != NaN)
            if _bson_doc_eq(s_doc, d_doc):
                continue
            differing += 1
            if differing <= max_reported:
                try:
                    s_hex = bson.encode(s_doc, codec_options=_BSON_COMPARE_CODEC).hex()
                    d_hex = bson.encode(d_doc, codec_options=_BSON_COMPARE_CODEC).hex()
                except (bson.errors.BSONError, TypeError, OverflowError):
                    s_hex = d_hex = "<unencodable>"
                Cluster.log(
                    f"Collection '{full_name}' doc[{i}] mismatch:\n"
                    f"  src: {s_doc}\n"
                    f"  dst: {d_doc}\n"
                    f"  src bson: {s_hex}\n"
                    f"  dst bson: {d_hex}")
    except PyMongoError as e:
        Cluster.log(f"Collection '{full_name}': find failed: {e}")
        return f"find error: {e}"
    finally:
        src_cursor.close()
        dst_cursor.close()

    if differing:
        Cluster.log(f"Collection '{full_name}': {differing} of {src_count} docs differ")
        return f"{differing} document(s) differ"

    Cluster.log(f"Collection '{full_name}': {src_count} docs match")
    return None

def recheck_hash_mismatches(db1_container, db2_container, mismatched_dbs, mismatched_collections):
    """
    Confirm dbHash mismatches document by document.
    dbHash covers on-disk details the documents themselves do not - ordering,
    collation and index state - so two independent clusters can hash
    differently while holding identical data. Keep only the mismatches where
    the documents really differ, and report which ones.
    """
    suspect = [name for name, reason in mismatched_collections if reason == "hash mismatch"]
    if not suspect:
        return mismatched_dbs, mismatched_collections

    Cluster.log(f"Re-checking {len(suspect)} collection hash mismatch(es) record-by-record...")
    confirmed = set()
    with _mongo_client_with_retry(db1_container) as src_client, \
         _mongo_client_with_retry(db2_container) as dst_client:
        for full_name in suspect:
            reason = compare_collection_records(src_client, dst_client, full_name)
            if reason:
                confirmed.add(full_name)
                Cluster.log(f"Collection '{full_name}': hash mismatch confirmed, {reason}")
            else:
                Cluster.log(
                    f"Collection '{full_name}': hash differs but every document matches, "
                    "not a data mismatch")
    collections = [
        (name, reason) for name, reason in mismatched_collections
        if reason != "hash mismatch" or name in confirmed]

    # Drop database hash mismatches only when their collections were rechecked
    # and found to match.
    rechecked = {name.split(".", 1)[0] for name in suspect}
    remaining = {name.split(".", 1)[0] for name, _ in collections}
    dbs = [
        (name, reason) for name, reason in mismatched_dbs
        if reason != "hash mismatch" or name not in rechecked or name in remaining
    ]
    return dbs, collections

def compare_capped_collections(db1, db2, databases=None):
    """
    Record-by-record comparison of capped collections, sorted by _id.
    Why this exists: dbHash hashes capped collections in natural (insertion) order
    rather than by _id, which is not portable across independent MongoDB instances
    (PCSM source vs target) and changed behavior between 6.0 and 7.0.26+
    (SERVER-82180 / SERVER-86692). So for capped collections we validate
    correctness via count + per-document equality instead of dbHash.
    """
    def resolve_uri(db):
        if hasattr(db, "connection"):
            return db.connection
        if isinstance(db, str) and db.startswith(("mongodb://", "mongodb+srv://")):
            return db
        raise ValueError("Invalid database argument: must be cluster object or connection string")

    src_uri = resolve_uri(db1)
    dst_uri = resolve_uri(db2)

    def list_capped(uri):
        result = {}
        with _mongo_client_with_retry(uri) as client:
            for db_name in client.list_database_names():
                if db_name in ["admin", "local", "config", "percona_clustersync_mongodb"]:
                    continue
                if databases is not None and db_name not in databases:
                    continue
                db = client[db_name]
                try:
                    capped = [coll["name"] for coll in db.list_collections(filter={"options.capped": True})]
                except PyMongoError as e:
                    Cluster.log(f"Warning: could not list capped collections in '{db_name}': {e}")
                    continue
                if capped:
                    result[db_name] = capped
        return result

    Cluster.log("Comparing capped collections record-by-record (sorted by _id)...")
    src_capped = list_capped(src_uri)
    dst_capped = list_capped(dst_uri)

    all_capped = set()
    for db_name, colls in src_capped.items():
        for c in colls:
            all_capped.add(f"{db_name}.{c}")
    for db_name, colls in dst_capped.items():
        for c in colls:
            all_capped.add(f"{db_name}.{c}")

    if not all_capped:
        Cluster.log("No capped collections found to compare")
        return True, []

    mismatches = []
    with _mongo_client_with_retry(src_uri) as src_client, \
         _mongo_client_with_retry(dst_uri) as dst_client:
        for full_name in sorted(all_capped):
            db_name, coll_name = full_name.split(".", 1)
            src_present = coll_name in src_capped.get(db_name, [])
            dst_present = coll_name in dst_capped.get(db_name, [])
            if not src_present:
                mismatches.append((full_name, "missing in src DB"))
                Cluster.log(f"Capped '{full_name}' exists in destination_DB but not in source_DB")
                continue
            if not dst_present:
                mismatches.append((full_name, "missing in dst DB"))
                Cluster.log(f"Capped '{full_name}' exists in source_DB but not in destination_DB")
                continue

            reason = compare_collection_records(src_client, dst_client, full_name)
            if reason:
                mismatches.append((full_name, reason))

    return len(mismatches) == 0, mismatches

def compare_database_hashes(
    db1_container: str, db2_container: str
) -> tuple[set[str], list[tuple[str, str]], list[tuple[str, str]]]:
    """Compare hashes and report unreadable databases separately from mismatches."""
    def get_db_hashes_and_collections(
        uri: str, side: Literal["src", "dst"]
    ) -> tuple[Mapping[str, str], Mapping[str, str], list[tuple[str, str]]]:
        with _mongo_client_with_retry(uri) as client:
            db_hashes: dict[str, str] = {}
            collection_hashes: dict[str, str] = {}
            failures: list[tuple[str, str]] = []

            for db_name in client.list_database_names():
                if db_name in ["admin", "local", "config", "percona_clustersync_mongodb"]:
                    continue
                db = client[db_name]
                # dbHash reads capped collections in insertion order, which is
                # not portable across clusters or MongoDB versions. Compare
                # those record by record instead (SERVER-82180 / SERVER-86692).
                try:
                    non_capped = [
                        coll["name"] for coll in db.list_collections()
                        if not coll.get("options", {}).get("capped")
                    ]
                except PyMongoError as e:
                    reason = f"listCollections failed on {side}: {e}"
                    Cluster.log(f"Warning: database '{db_name}': {reason}")
                    failures.append((db_name, reason))
                    continue
                if not non_capped:
                    continue
                try:
                    with timeout(_DBHASH_TIMEOUT_SECONDS):
                        result = db.command("dbHash", collections=non_capped)
                except PyMongoError as e:
                    reason = f"dbHash failed on {side}: {e}"
                    Cluster.log(f"Warning: database '{db_name}': {reason}")
                    failures.append((db_name, reason))
                    continue
                db_hashes[db_name] = result["md5"]
                for coll, coll_hash in result["collections"].items():
                    collection_hashes[f"{db_name}.{coll}"] = coll_hash
            return db_hashes, collection_hashes, failures

    db1_hashes, db1_collections, src_failures = get_db_hashes_and_collections(db1_container, "src")
    db2_hashes, db2_collections, dst_failures = get_db_hashes_and_collections(db2_container, "dst")
    failures = src_failures + dst_failures
    unverified_dbs = {db_name for db_name, _ in failures}

    def compare_hashes(
        src: Mapping[str, str], dst: Mapping[str, str], kind: Literal["Database", "Collection"]
    ) -> list[tuple[str, str]]:
        differences = []
        for name in sorted(src.keys() | dst.keys()):
            if name.split(".", 1)[0] in unverified_dbs:
                continue
            if name not in src:
                differences.append((name, "missing in src DB"))
                Cluster.log(f"{kind} '{name}' exists in destination_DB but not in source_DB")
            elif name not in dst:
                differences.append((name, "missing in dst DB"))
                Cluster.log(f"{kind} '{name}' exists in source_DB but not in destination_DB")
            elif src[name] != dst[name]:
                differences.append((name, "hash mismatch"))
                Cluster.log(f"{kind} '{name}' hash mismatch: {src[name]} != {dst[name]}")
        return differences

    Cluster.log("Comparing database hashes...")
    database_differences = compare_hashes(db1_hashes, db2_hashes, "Database")
    Cluster.log("Comparing collection hashes...")
    return (
        db1_collections.keys() | db2_collections.keys(),
        failures + database_differences,
        compare_hashes(db1_collections, db2_collections, "Collection"),
    )

def compare_entries_number(db1_container, db2_container):
    def get_collection_counts(uri):
        with _mongo_client_with_retry(uri) as client:
            collection_counts = {}
            for db_name in client.list_database_names():
                if db_name in ["admin", "local", "config", "percona_clustersync_mongodb"]:
                    continue
                db = client[db_name]
                for coll_name in db.list_collection_names():
                    if coll_name.startswith("system."):
                        continue
                    try:
                        collection_counts[f"{db_name}.{coll_name}"] = db[coll_name].count_documents({})
                    except (ServerSelectionTimeoutError, NetworkTimeout, ExecutionTimeout) as e:
                        # Timeout errors - skip this collection and continue
                        Cluster.log(f"Warning: Timeout counting documents in {db_name}.{coll_name}: {e}. Skipping...")
                        continue
                    except PyMongoError as e:
                        Cluster.log(f"Warning: Could not count documents in {db_name}.{coll_name}: {e}")
                        continue
            return collection_counts

    db1_counts = get_collection_counts(db1_container)
    db2_counts = get_collection_counts(db2_container)

    Cluster.log("Comparing collection record counts...")
    mismatched_dbs = []
    mismatched_collections = []

    for coll_name in db1_counts:
        if coll_name not in db2_counts:
            mismatched_collections.append((coll_name, "missing in dst DB"))
            Cluster.log(f"Collection '{coll_name}' exists in source_DB but not in destination_DB")
        elif db1_counts[coll_name] != db2_counts[coll_name]:
            mismatched_collections.append((coll_name, "record count mismatch"))
            Cluster.log(f"Collection '{coll_name}' record count mismatch: {db1_counts[coll_name]} != {db2_counts[coll_name]}")

    for coll_name in db2_counts:
        if coll_name not in db1_counts:
            mismatched_collections.append((coll_name, "missing in src DB"))
            Cluster.log(f"Collection '{coll_name}' exists in destination_DB but not in source_DB")

    return db1_counts.keys() | db2_counts.keys(), mismatched_dbs, mismatched_collections

def compare_collection_metadata(db1_container, db2_container):
    Cluster.log("Comparing collection metadata...")
    mismatched_metadata = []

    db1_metadata = get_all_collection_metadata(db1_container)
    db2_metadata = get_all_collection_metadata(db2_container)

    db1_collections = {f"{coll['db']}.{coll['name']}": coll for coll in db1_metadata}
    db2_collections = {f"{coll['db']}.{coll['name']}": coll for coll in db2_metadata}

    all_collections = set(db1_collections.keys()).union(set(db2_collections.keys()))

    for coll_name in all_collections:
        if coll_name not in db2_collections:
            mismatched_metadata.append((coll_name, "missing in dst DB"))
            Cluster.log(f"Collection '{coll_name}' exists in source_DB but not in destination_DB")
            continue

        if coll_name not in db1_collections:
            mismatched_metadata.append((coll_name, "missing in src DB"))
            Cluster.log(f"Collection '{coll_name}' exists in destination_DB but not in source_DB")
            continue

        for field in ["type", "options", "idIndex"]:
            if db1_collections[coll_name].get(field) != db2_collections[coll_name].get(field):
                mismatched_metadata.append((coll_name, f"{field} mismatch"))
                Cluster.log(f"Collection '{coll_name}' has different {field} in source and destination.")
                Cluster.log(f"Source_DB: {json.dumps(db1_collections[coll_name].get(field), indent=2)}")
                Cluster.log(f"Destination_DB: {json.dumps(db2_collections[coll_name].get(field), indent=2)}")

    return mismatched_metadata

def get_all_collection_metadata(uri):
    try:
        with _mongo_client_with_retry(uri) as client:
            metadata_list = []

            for db_name in client.list_database_names():
                if db_name in ["admin", "local", "config", "percona_clustersync_mongodb"]:
                    continue
                db = client[db_name]
                try:
                    for coll in db.list_collections():
                        metadata_list.append({
                            "db": db_name,
                            "name": coll["name"],
                            "type": coll.get("type"),
                            "options": coll.get("options"),
                            "idIndex": coll.get("idIndex")
                        })
                except (ServerSelectionTimeoutError, NetworkTimeout, ExecutionTimeout, AutoReconnect) as e:
                    Cluster.log(f"Warning: Timeout accessing metadata for DB '{db_name}': {e!s}. Skipping DB...")
                    continue
                except PyMongoError as e:
                    Cluster.log(f"Warning: Could not access metadata for DB '{db_name}': {e!s}")
                    continue
            return metadata_list
    except (ServerSelectionTimeoutError, NetworkTimeout, ExecutionTimeout, AutoReconnect) as e:
        Cluster.log(f"Warning: Connection error retrieving metadata: {e}. Returning empty list...")
        return []

def compare_collection_indexes(db1_container, db2_container, all_collections):
    Cluster.log("Comparing collection indexes...")
    mismatched_indexes = []

    for coll_name in all_collections:
        db1_indexes = get_indexes(db1_container, coll_name)
        db2_indexes = get_indexes(db2_container, coll_name)

        db1_index_dict = {index["name"]: index for index in db1_indexes if "name" in index}
        db2_index_dict = {index["name"]: index for index in db2_indexes if "name" in index}

        for index_name in db1_index_dict:
            if index_name not in db2_index_dict:
                mismatched_indexes.append((coll_name, index_name))
                Cluster.log(f"Collection '{coll_name}': Index '{index_name}' exists in source_DB but not in destination_DB")

        for index_name in db2_index_dict:
            if index_name not in db1_index_dict:
                mismatched_indexes.append((coll_name, index_name))
                Cluster.log(f"Collection '{coll_name}': Index '{index_name}' exists in destination_DB but not in source_DB")

        for index_name in set(db1_index_dict.keys()).intersection(db2_index_dict.keys()):
            index1 = db1_index_dict[index_name]
            index2 = db2_index_dict[index_name]

            fields_to_compare = [
                "key", "unique", "sparse", "hidden", "storageEngine", "collation",
                "partialFilterExpression", "expireAfterSeconds", "weights",
                "default_language", "language_override", "textIndexVersion",
                "2dsphereIndexVersion", "bits", "min", "max", "wildcardProjection"
            ]

            index1_filtered = {k: index1[k] for k in fields_to_compare if k in index1}
            index2_filtered = {k: index2[k] for k in fields_to_compare if k in index2}

            if index1_filtered != index2_filtered:
                mismatched_indexes.append((coll_name, index_name))
                Cluster.log(f"Collection '{coll_name}': Index '{index_name}' differs in structure.")
                Cluster.log(f"Source_DB: {json.dumps(index1_filtered, indent=2)}")
                Cluster.log(f"Destination_DB: {json.dumps(index2_filtered, indent=2)}")

    return mismatched_indexes

def get_indexes(uri, collection_name):
    db_name, coll_name = collection_name.split(".", 1)

    try:
        with _mongo_client_with_retry(uri) as client:
            indexes = list(client[db_name][coll_name].list_indexes())
            return sorted([
                {
                    "name": index.get("name"),
                    "key": index.get("key"),
                    "unique": index.get("unique", False),
                    "sparse": index.get("sparse", False),
                    "hidden": index.get("hidden", False),
                    "storageEngine": index.get("storageEngine"),
                    "collation": index.get("collation"),
                    "partialFilterExpression": index.get("partialFilterExpression"),
                    "expireAfterSeconds": index.get("expireAfterSeconds"),
                    "weights": index.get("weights"),
                    "default_language": index.get("default_language"),
                    "language_override": index.get("language_override"),
                    "textIndexVersion": index.get("textIndexVersion"),
                    "2dsphereIndexVersion": index.get("2dsphereIndexVersion"),
                    "bits": index.get("bits"),
                    "min": index.get("min"),
                    "max": index.get("max"),
                    "wildcardProjection": index.get("wildcardProjection"),
                }
                for index in indexes if "key" in index and "name" in index
            ], key=lambda x: x["name"])
    except (ServerSelectionTimeoutError, NetworkTimeout, ExecutionTimeout, AutoReconnect) as e:
        # Timeout or connection errors - return empty list (indexes will be marked as missing)
        Cluster.log(f"Warning: Could not retrieve indexes for {collection_name}: {e}. Skipping...")
        return []
    except PyMongoError:
        return []

def compare_collection_sharding(db1_container, db2_container, all_collections):
    Cluster.log("Comparing collection sharding information...")
    mismatched_sharding = []

    def get_sharding_info(uri):
        with _mongo_client_with_retry(uri) as client:
            sharding_info = {}
            try:
                config_db = client.get_database("config")
                collection_names = config_db.list_collection_names()
                if "collections" in collection_names:
                    for coll_doc in config_db["collections"].find({}):
                        ns = coll_doc.get("_id")
                        if ns:
                            sharding_info[ns] = {
                                "key": coll_doc.get("key"),
                                "unique": coll_doc.get("unique", False)}
                else:
                    Cluster.log("Warning: No sharded collections found")
            except PyMongoError as e:
                Cluster.log(f"Warning: Could not access sharding info: {e!s}")
            return sharding_info

    db1_sharding = get_sharding_info(db1_container)
    db2_sharding = get_sharding_info(db2_container)

    for coll_name in all_collections:
        db1_info = db1_sharding.get(coll_name)
        db2_info = db2_sharding.get(coll_name)

        db1_is_sharded = db1_info is not None and db1_info.get("key") is not None
        db2_is_sharded = db2_info is not None and db2_info.get("key") is not None

        if db1_is_sharded != db2_is_sharded:
            mismatched_sharding.append((coll_name, "sharding status mismatch"))
            Cluster.log(f"Collection '{coll_name}': sharded={db1_is_sharded} in source, sharded={db2_is_sharded} in destination")
            continue

        if db1_is_sharded and db2_is_sharded:
            db1_key = db1_info.get("key")
            db2_key = db2_info.get("key")
            if db1_key != db2_key:
                mismatched_sharding.append((coll_name, "shard key mismatch"))
                Cluster.log(f"Collection '{coll_name}': shard key mismatch")
                Cluster.log(f"Source_DB shard key: {json.dumps(db1_key, indent=2)}")
                Cluster.log(f"Destination_DB shard key: {json.dumps(db2_key, indent=2)}")

            db1_unique = db1_info.get("unique", False)
            db2_unique = db2_info.get("unique", False)
            if db1_unique != db2_unique:
                mismatched_sharding.append((coll_name, "shard key unique flag mismatch"))
                Cluster.log(f"Collection '{coll_name}': shard key unique flag mismatch: {db1_unique} != {db2_unique}")

    return mismatched_sharding
