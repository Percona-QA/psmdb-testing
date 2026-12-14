import os
import re
import threading
import time

import pymongo
import pytest
from cluster import Cluster

# Backup oplog is cut into a new chunk file every BACKUP_SPAN_MIN minutes (0.017 min = just over 1 s).
# Chunks stay longer than 1 s so no two chunks start in the same second.
# The bulk data is random (does not compress) and the backup uses slow single-threaded gzip level 9,
# so the backup runs long enough to be stored as many oplog chunks.
BACKUP_SPAN_MIN = 0.017
BULK_DOCS = 400000
MIN_CHUNKS = 8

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
        cluster.create()
        cluster.setup_pbm()
        result = cluster.exec_pbm_cli(f"config --set backup.oplogSpanMin={BACKUP_SPAN_MIN}")
        assert result.rc == 0, result.stdout + result.stderr
        yield True
    finally:
        if request.config.getoption("--verbose"):
            cluster.get_logs()
        cluster.destroy(cleanup_backups=True)

def writer(connection, stop):
    """
    Keep writing until stop is set: each loop adds a new Ledger entry and sets the Counter to the same number.
    Both writes are in one transaction, so a restore can never stop between them.
    """
    client = pymongo.MongoClient(connection)
    db = client["SwapTest"]
    db.create_collection("Ledger")
    db.create_collection("Counter")
    seq = 0
    while not stop.is_set():
        seq += 1
        with client.start_session() as session, session.start_transaction():
            db["Ledger"].insert_one({"seq": seq}, session=session)
            db["Counter"].update_one({"_id": 1}, {"$set": {"seq": seq}}, upsert=True, session=session)
        time.sleep(0.05)
    client.close()

CHUNK_RE = re.compile(r"oplog/(\d{14})-(\d+)\.(\d{14})-(\d+)")
RESTORE_RE = re.compile(r"\[restore/([^\]]+)\]")

def replayed_chunks_by_restore(cluster):
    """
    Read the PBM restore log and return the oplog chunks each restore replayed, in the order it replayed them.
    """
    result = cluster.exec_pbm_cli("logs -e restore -s D -t 0")
    assert result.rc == 0, result.stdout + result.stderr
    restores = {}
    for line in result.stdout.splitlines():
        if "+ applying" not in line:
            continue
        name = RESTORE_RE.search(line)
        chunk = CHUNK_RE.search(line)
        if name and chunk:
            restores.setdefault(name.group(1), []).append(chunk.groups())
    return restores


@pytest.mark.timeout(1800, func_only=True)
def test_logical_restore_replays_chunks_in_order_PBM_T398(start_cluster, cluster):
    """
     Verify logical restore replays a backup's oplog chunks in time order and no updates are lost
    """
    client = pymongo.MongoClient(cluster.connection)
    for start in range(0, BULK_DOCS, 10000):
        client["bulk"]["data"].insert_many([{"i": i, "p": os.urandom(1024)} for i in range(start, start + 10000)])

    stop = threading.Event()
    thread = threading.Thread(target=writer, args=(cluster.connection, stop))
    thread.start()
    time.sleep(2)
    try:
        backup = cluster.make_backup("logical", compression="gzip", **{"compression-level": 9})
    finally:
        stop.set()
        thread.join()

    cluster.make_restore(backup, restore_opts=['--ns="SwapTest.*"'])
    restores = replayed_chunks_by_restore(cluster)
    assert len(restores) == 1, f"expected one restore in the log, found {list(restores)}"
    _, chunks = restores.popitem()
    assert len(chunks) >= MIN_CHUNKS, f"backup has only {len(chunks)} oplog chunks, need {MIN_CHUNKS}+"
    in_order = chunks == sorted(chunks, key=lambda c: (c[0], int(c[1])))
    counter = client["SwapTest"]["Counter"].find_one({"_id": 1})["seq"]
    ledger_max = client["SwapTest"]["Ledger"].find_one(sort=[("seq", -1)])["seq"]
    client.close()
    Cluster.log(f"{len(chunks)} chunks, in time order: {in_order}, Counter.seq={counter}, max(Ledger.seq)={ledger_max}")
    assert in_order and counter == ledger_max, (
        f"Out-of-order oplog replay: in order={in_order}, Counter.seq={counter}, max(Ledger.seq)={ledger_max}"
    )
