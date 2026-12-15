import os
import re
import threading
import time
from datetime import UTC, datetime

import pymongo
import pytest
from cluster import Cluster

BACKUP_SPAN_MIN = 0.017
BULK_DOCS = 400000
MIN_CHUNKS = 8

SHARD_DBS = {"rs1": "SwapTest1", "rs2": "SwapTest2"}
CHUNK_RE = re.compile(r"/(\w+)/oplog/(\d{14})-(\d+)\.(\d{14})-(\d+)")
RESTORE_RE = re.compile(r"\[restore/([^\]]+)\]")


@pytest.fixture(scope="package")
def config():
    return {"_id": "rs1", "members": [{"host": "rs101"}, {"host": "rs102"}, {"host": "rs103"}]}

@pytest.fixture(scope="package")
def sharded_config():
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

@pytest.fixture(scope="package")
def sharded_cluster(sharded_config):
    return Cluster(sharded_config)

@pytest.fixture(scope="function")
def start_cluster(cluster, request):
    try:
        cluster.destroy(cleanup_backups=True)
        cluster.create()
        cluster.setup_pbm()
        result = cluster.exec_pbm_cli(f"config --set backup.oplogSpanMin={BACKUP_SPAN_MIN}")
        assert result.rc == 0, result.stdout + result.stderr
        yield True
    finally:
        if request.config.getoption("--verbose"):
            cluster.get_logs()
        cluster.destroy(cleanup_backups=True)

@pytest.fixture(scope="function")
def start_sharded_cluster(sharded_cluster, request):
    try:
        sharded_cluster.destroy(cleanup_backups=True)
        sharded_cluster.create()
        sharded_cluster.setup_pbm()
        result = sharded_cluster.exec_pbm_cli(f"config --set backup.oplogSpanMin={BACKUP_SPAN_MIN}")
        assert result.rc == 0, result.stdout + result.stderr
        yield True
    finally:
        if request.config.getoption("--verbose"):
            sharded_cluster.get_logs()
        sharded_cluster.destroy(cleanup_backups=True)

def load_bulk_data(client):
    """
    Load BULK_DOCS random 1 KB documents, so the backup runs long enough to be stored as many oplog chunks.
    """
    for start in range(0, BULK_DOCS, 10000):
        client["bulk"]["data"].insert_many([{"i": i, "p": os.urandom(1024)} for i in range(start, start + 10000)])


def writer(connection, db_name, stop_event):
    """
    Keep writing until stop_event is set: each loop adds a new Ledger entry and sets the Counter to the same number.
    """
    client = pymongo.MongoClient(connection)
    db = client[db_name]
    seq = 0
    try:
        while not stop_event.is_set():
            seq += 1
            with client.start_session() as session, session.start_transaction():
                db["Ledger"].insert_one({"seq": seq}, session=session)
                db["Counter"].update_one({"_id": 1}, {"$set": {"seq": seq}}, upsert=True, session=session)
            time.sleep(0.05)
    finally:
        client.close()

def replayed_backup_chunks(cluster):
    """
    Read the PBM restore log and return the backup oplog chunks each replica set replayed, in the order it replayed them.
    PITR chunks are left out: they come from PBM's own sorted list and were never affected.
    """
    result = cluster.exec_pbm_cli("logs -e restore -s D -t 0")
    assert result.rc == 0, result.stdout + result.stderr
    replayed = {}
    for line in result.stdout.splitlines():
        if "+ applying" not in line:
            continue
        name = RESTORE_RE.search(line)
        chunk = CHUNK_RE.search(line)
        if name and chunk:
            rs, *times = chunk.groups()
            replayed.setdefault((name.group(1), rs), []).append(tuple(times))
    return replayed


def in_time_order(chunks):
    return chunks == sorted(chunks, key=lambda c: (c[0], int(c[1])))

@pytest.mark.timeout(1800, func_only=True)
def test_logical_restore_replays_chunks_in_order_PBM_T398(start_cluster, cluster):
    """
    Verify logical restore replays a backup's oplog chunks in time order and no updates are lost
    """
    client = pymongo.MongoClient(cluster.connection)
    load_bulk_data(client)
    client["SwapTest"].create_collection("Ledger")
    client["SwapTest"].create_collection("Counter")

    stop_event = threading.Event()
    thread = threading.Thread(target=writer, args=(cluster.connection, "SwapTest", stop_event))
    thread.start()
    try:
        backup = cluster.make_backup("logical", compression="gzip", **{"compression-level": 9})
    finally:
        stop_event.set()
        thread.join()

    cluster.make_restore(backup, restore_opts=['--ns="SwapTest.*"'])
    replayed = replayed_backup_chunks(cluster)
    assert len(replayed) == 1, f"expected one restore in the log, found {list(replayed)}"
    _, chunks = replayed.popitem()
    assert len(chunks) >= MIN_CHUNKS, f"backup has only {len(chunks)} oplog chunks, need {MIN_CHUNKS}+"
    in_order = in_time_order(chunks)
    counter = client["SwapTest"]["Counter"].find_one({"_id": 1})["seq"]
    ledger_max = client["SwapTest"]["Ledger"].find_one(sort=[("seq", -1)])["seq"]
    client.close()
    assert in_order and counter == ledger_max, (
        f"Out-of-order oplog replay: in order={in_order}, Counter.seq={counter}, max(Ledger.seq)={ledger_max}"
    )


@pytest.mark.timeout(1800, func_only=True)
def test_logical_pitr_restore_replays_chunks_in_order_sharded_PBM_T399(start_sharded_cluster, sharded_cluster):
    """
    Verify a logical PITR restore on a sharded cluster replays the base backup's oplog chunks in time order
    on every shard, and no updates are lost
    """
    cluster = sharded_cluster
    client = pymongo.MongoClient(cluster.connection)
    for shard, db_name in SHARD_DBS.items():
        client.admin.command("enableSharding", db_name, primaryShard=shard)
        client[db_name].create_collection("Ledger")
        client[db_name].create_collection("Counter")
    load_bulk_data(client)

    stop_event = threading.Event()
    threads = [threading.Thread(target=writer, args=(cluster.connection, db_name, stop_event))
               for db_name in SHARD_DBS.values()]
    for thread in threads:
        thread.start()
    try:
        cluster.make_backup("logical", compression="gzip", **{"compression-level": 9})
        cluster.enable_pitr(pitr_extra_args="--set pitr.oplogSpanMin=0.1")
        time.sleep(10)
    finally:
        stop_event.set()
        for thread in threads:
            thread.join()
    pitr = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S")
    cluster.disable_pitr(pitr)

    cluster.make_restore("--time=" + pitr, check_pbm_status=True)
    replayed = replayed_backup_chunks(cluster)
    replsets = {rs for _, rs in replayed}
    assert set(SHARD_DBS) <= replsets, f"expected backup chunks for both shards: {replsets}"
    failures = []
    for (_, rs), chunks in replayed.items():
        if rs not in SHARD_DBS:
            continue
        assert len(chunks) >= MIN_CHUNKS, f"{rs}: backup has only {len(chunks)} oplog chunks, need {MIN_CHUNKS}+"
        in_order = in_time_order(chunks)
        db = client[SHARD_DBS[rs]]
        counter = db["Counter"].find_one({"_id": 1})["seq"]
        ledger_max = db["Ledger"].find_one(sort=[("seq", -1)])["seq"]
        result = f"{rs}: {len(chunks)} chunks, in time order: {in_order}, Counter.seq={counter}, max(Ledger.seq)={ledger_max}"
        if not in_order or counter != ledger_max:
            failures.append(result)
    client.close()
    assert not failures, "Out-of-order oplog replay:\n" + "\n".join(failures)
