import os
import time

import pymongo
import pytest
from cluster import Cluster

BASE_DOCS = 20
WINDOW_DOCS = 20
AFTER_DOCS = 10
# User documents must stay under 16MB; the matching oplog entry is larger.
BIG_DOC_BYTES = 16 * 1024 * 1024 - 4096
CHUNK_SPAN_MIN = 0.1
CHUNK_WAIT_SEC = 120


@pytest.fixture(scope="package")
def config():
    return {"_id": "rs1", "members": [{"host": "rs101"}, {"host": "rs102"}, {"host": "rs103"}]}


@pytest.fixture(scope="package")
def cluster(config):
    return Cluster(config)


@pytest.fixture(scope="function")
def start_cluster(cluster, request):
    try:
        cluster.destroy(cleanup_backups=True)
        os.chmod("/backups", 0o777)
        os.system("rm -rf /backups/*")
        cluster.create()
        cluster.setup_pbm()
        yield True
    finally:
        if request.config.getoption("--verbose"):
            cluster.get_logs()
        cluster.destroy(cleanup_backups=True)


def _format_ts(ts):
    return f"{ts.time},{ts.inc}"


def _last_oplog_ts(connection):
    client = pymongo.MongoClient(connection)
    try:
        entry = client.local.oplog.rs.find().sort("$natural", pymongo.DESCENDING).limit(1)[0]
        return entry["ts"]
    finally:
        client.close()


def _pitr_chunks(connection):
    client = pymongo.MongoClient(connection)
    try:
        return list(client["admin"]["pbmPITRChunks"].find().sort("start_ts", pymongo.ASCENDING))
    finally:
        client.close()


def _wait_for_chunk_covering(cluster, target, wait=CHUNK_WAIT_SEC):
    deadline = time.time() + wait
    last = []
    while time.time() < deadline:
        last = _pitr_chunks(cluster.connection)
        if last and last[-1]["end_ts"] >= target:
            Cluster.log(
                f"PITR chunk {last[-1]['fname']} covers {_format_ts(target)}: "
                f"{last[-1]['start_ts']} - {last[-1]['end_ts']}"
            )
            return last
        time.sleep(1)
    assert False, (
        f"No PITR chunk covering {_format_ts(target)} within {wait}s, "
        f"saw {[(c.get('start_ts'), c.get('end_ts')) for c in last]}"
    )


def _seed_baseline(client):
    docs = client["native"]["docs"]
    docs.insert_many([{"_id": i, "phase": "base", "n": i} for i in range(BASE_DOCS)])
    docs.create_index([("phase", 1)], name="phase_1")
    docs.create_index([("legacy", 1)], name="legacy_1")
    client["native"]["keep"].insert_one({"_id": "keep", "phase": "base"})


def _apply_pitr_window(client):
    docs = client["native"]["docs"]
    docs.insert_many([{"_id": BASE_DOCS + i, "phase": "window", "n": i} for i in range(WINDOW_DOCS)])
    time.sleep(8)

    docs.update_many({"phase": "base"}, {"$set": {"n": 100}})
    docs.delete_one({"_id": 0})
    docs.drop_index("legacy_1")
    docs.create_index([("n", 1)], name="n_1")
    client["native"].create_collection("created")
    client["native"]["created"].insert_one({"_id": 1, "phase": "window"})
    client["native"]["keep"].drop()
    time.sleep(8)

    with client.start_session() as session, session.start_transaction():
        docs.update_one({"_id": 1}, {"$set": {"phase": "txn"}}, session=session)
        client["native"]["txn"].insert_one({"_id": 1, "ok": True}, session=session)

    client["native"]["big"].insert_one({"_id": "big", "pad": "x" * BIG_DOC_BYTES})
    # Let the periodic noop writer add noops to the window.
    time.sleep(12)
    docs.insert_one({"_id": "marker", "phase": "window"})


def _apply_after_pitr(client):
    client["native"]["docs"].insert_many(
        [{"_id": f"after-{i}", "phase": "after_pitr", "n": i} for i in range(AFTER_DOCS)]
    )
    client["native"]["docs"].create_index([("after", 1)], name="after_1")
    client["native"]["created"].insert_one({"_id": 2, "phase": "after_pitr"})


def _mutate_live_cluster(client):
    client["native"]["docs"].delete_many({})
    client["native"]["docs"].insert_one({"_id": "mutated", "phase": "mutated"})
    if "created" in client["native"].list_collection_names():
        client["native"]["created"].drop()
    client["native"]["keep"].insert_one({"_id": "keep", "phase": "mutated"})


def _assert_pitr_state(client, where):
    docs = client["native"]["docs"]
    names = set(client["native"].list_collection_names())
    indexes = set(docs.index_information())

    assert docs.count_documents({}) == BASE_DOCS + WINDOW_DOCS, where
    assert docs.count_documents({"phase": "after_pitr"}) == 0, where
    assert docs.count_documents({"phase": "mutated"}) == 0, where
    assert docs.find_one({"_id": 0}) is None, where
    assert docs.find_one({"_id": 1})["phase"] == "txn", where
    assert docs.find_one({"_id": 2})["n"] == 100, where
    assert docs.find_one({"_id": "marker"})["phase"] == "window", where
    assert "legacy_1" not in indexes, where
    assert "phase_1" in indexes, where
    assert "n_1" in indexes, where
    assert "after_1" not in indexes, where
    assert "created" in names, where
    assert "keep" not in names, where
    assert "txn" in names, where
    assert client["native"]["created"].find_one({"_id": 1})["phase"] == "window", where
    assert client["native"]["created"].find_one({"_id": 2}) is None, where
    assert client["native"]["txn"].find_one({"_id": 1})["ok"] is True, where
    big = client["native"]["big"].find_one({"_id": "big"})
    assert big is not None and len(big["pad"]) == BIG_DOC_BYTES, where


def _prepare_external_pitr_snapshot(cluster):
    """Physical backup lets PITR start; the external snapshot is taken while chunks are sliced."""
    client = pymongo.MongoClient(cluster.connection)
    _seed_baseline(client)
    cluster.make_backup("physical")
    cluster.enable_pitr(pitr_extra_args=f"--set pitr.oplogSpanMin={CHUNK_SPAN_MIN}")
    cluster.wait_pitr_chunk()

    backup = cluster.external_backup_start()
    cluster.external_backup_copy(backup)
    cluster.external_backup_finish(backup)
    return client, backup


@pytest.mark.jenkins
@pytest.mark.timeout(900, func_only=True)
def test_native_pitr_external_restore_PBM_T401(start_cluster, cluster):
    """
    External restore of a replica set with --native-pitr replays the PITR window
    with mongod startup recovery and lands on the requested cluster time.
    """
    cluster.check_pbm_status()
    client, backup = _prepare_external_pitr_snapshot(cluster)

    _apply_pitr_window(client)
    target = _last_oplog_ts(cluster.connection)
    native_pitr = _format_ts(target)
    Cluster.log("Native PITR target: " + native_pitr)
    time.sleep(2)
    _apply_after_pitr(client)

    chunks = _wait_for_chunk_covering(cluster, target)
    assert len(chunks) >= 2, f"Need PITR coverage across chunks, got {len(chunks)}"
    cluster.disable_pitr()

    _mutate_live_cluster(client)
    client.close()

    restore = cluster.external_restore_start(native_pitr=native_pitr)
    cluster.external_restore_copy(backup)
    cluster.external_restore_finish(restore)

    client = pymongo.MongoClient(cluster.connection)
    _assert_pitr_state(client, "after native PITR restore")
    client["native"]["docs"].insert_one({"_id": "after-restore", "phase": "after_restore"})
    client.close()

    cluster.check_pbm_status()
    Cluster.log("Finished successfully")
