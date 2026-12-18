import os

import pymongo
import pytest
from cluster import Cluster

documents=[{"a": 1}, {"b": 2}, {"c": 3}, {"d": 4}]

@pytest.fixture(scope="package")
def config():
    return { "mongos": "mongos",
             "configserver":
                            {"_id": "rscfg", "members": [{"host":"rscfg01"},{"host": "rscfg02"},{"host": "rscfg03" }]},
             "shards":[
                            {"_id": "rs1", "members": [{"host":"rs101"},{"host": "rs102"},{"host": "rs103" }]}
                      ]}

@pytest.fixture(scope="package")
def cluster(config):
    return Cluster(config)

@pytest.fixture(scope="function")
def start_cluster(cluster,request):
    try:
        Cluster.prepare_ce_mongod()
        cluster.destroy()
        os.chmod("/backups",0o777)
        os.system("rm -rf /backups/*")
        cluster.create()
        cluster.setup_pbm()
        client=pymongo.MongoClient(cluster.connection)
        client.admin.command("enableSharding", "test")
        client.admin.command("shardCollection", "test.test", key={"_id": "hashed"})
        yield True

    finally:
        if request.config.getoption("--verbose"):
            cluster.get_logs()
        cluster.destroy(cleanup_backups=True)

@pytest.mark.timeout(600,func_only=True)
def test_physical_mixed_env_PBM_T248(start_cluster,cluster):
    cluster.check_pbm_status()
    pymongo.MongoClient(cluster.connection)["test"]["test"].insert_many(documents)

    #primary cfgsrv - CE, else - PSMDB, backup should pass
    Cluster.switch_to_alt_mongod("rscfg01")
    cluster.check_pbm_status()
    assert cluster.exec_pbm_cli("backup -t physical --wait").rc == 0
    Cluster.switch_to_default_mongod("rscfg01")

    #primary cfgsrv - PSMDB, else - CE, backup should pass
    Cluster.switch_to_alt_mongod("rscfg02")
    Cluster.switch_to_alt_mongod("rscfg03")
    cluster.check_pbm_status()
    assert cluster.exec_pbm_cli("backup -t physical --wait").rc == 0
    Cluster.switch_to_default_mongod("rscfg02")
    Cluster.switch_to_default_mongod("rscfg03")

    #one shard - CE, backup should fail on preflight check
    Cluster.switch_to_alt_mongod("rs101")
    Cluster.switch_to_alt_mongod("rs102")
    Cluster.switch_to_alt_mongod("rs103")
    cluster.check_pbm_status()
    #removed preflight checks on the cli side due to PBM-1512
    assert cluster.exec_pbm_cli("backup -t physical --wait ").rc == 1
#    assert cluster.exec_pbm_cli("backup -t physical").rc == 1
#    assert cluster.exec_pbm_cli("backup -t physical -o json").rc == 1
