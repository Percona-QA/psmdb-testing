import concurrent.futures
import copy
import glob
import json
import os
import re
import shutil
import tarfile
import time
from datetime import datetime

import pymongo
import requests
import testinfra
from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient
from packaging import version as pkg_version

import docker

# the structure of the cluster could be one of
# 1. { _id: "rsname", members: [{host: "host", hidden: boolean, priority: int, arbiterOnly: bool}, ...]} for replicaset
# https://www.mongodb.com/docs/manual/reference/replica-configuration/#std-label-replica-set-configuration-document
# required parameters are: _id (str), members (array of members), host (str)
# allowed parameters are: hidden (bool), priority (int), arbiterOnly( bool )
# the first member of replica is not allowed to be hidden or arbiter - it's reserved to become primary member for each replica with priority 1000
# 2. { mongos: 'host', configserver: { replicaset }, shards: [replicaset1, replicaset2 ...]} for sharded
# required parameters: are mongos (str), configserver (replicaset), shards (array of replicasets)
# mongos - hostname for mongos instance


class Cluster:
    def __init__(self, config, **kwargs):
        self.config = config
        self.mongod_extra_args = kwargs.get('mongod_extra_args', " --setParameter=logicalSessionRefreshMillis=10000 --setParameter=shutdownTimeoutMillisForSignaledShutdown=300")
        self.mongod_datadir = kwargs.get('mongod_datadir', "/var/lib/mongo")
        self.pbm_mongodb_uri = kwargs.get('pbm_mongodb_uri', "mongodb://pbm:pbmpass@127.0.0.1:27017/?authSource=admin")
        self.no_auth = kwargs.get('no_auth', False)
        self.cmd_stdout = ""
        self.cmd_stderr = ""
        self.extra_environment = kwargs.get('extra_environment') or {}

    @property
    def config(self):
        return self._config

    @property
    def mongod_extra_args(self):
        return self._mongod_extra_args

    @mongod_extra_args.setter
    def mongod_extra_args(self, value):
        assert isinstance(value, str)
        self._mongod_extra_args = value

    @property
    def mongod_datadir(self):
        return self._mongod_datadir

    @mongod_datadir.setter
    def mongod_datadir(self, value):
        assert isinstance(value, str)
        self._mongod_datadir = value

    @property
    def pbm_mongodb_uri(self):
        return self._pbm_mongodb_uri

    @pbm_mongodb_uri.setter
    def pbm_mongodb_uri(self, value):
        assert isinstance(value, str)
        self._pbm_mongodb_uri = value

    # config validator
    @config.setter
    def config(self, value):
        assert isinstance(value, dict)

        def validate_rs(rs):
            assert isinstance(rs['_id'], str) and isinstance(
                rs['members'], list)
            #assert len(rs['members']) % 2 == 1
            arbiter = False
            hosts = []
            for id, member in enumerate(rs['members']):
                assert isinstance(member, dict)
                assert set(member.keys()) <= {
                    'host', 'priority', 'arbiterOnly', 'hidden', 'secondaryDelaySecs', 'slaveDelay', 'votes', 'buildIndexes', 'tags', 'mongod_extra_args'}
                assert 'host' in member and isinstance(member['host'], str)
                if id == 0:
                    allowed_first_keys = {'host', 'tags', 'mongod_extra_args'}
                    assert set(member.keys()).issubset(allowed_first_keys)
                if 'priority' in member:
                    assert isinstance(member['priority'], int)
                if 'arbiterOnly' in member:
                    assert isinstance(member['arbiterOnly'], bool)
                if 'hidden' in member:
                    assert isinstance(member['hidden'], bool)
                if 'secondaryDelaySecs' in member:
                    assert isinstance(member['secondaryDelaySecs'], int)
                if 'slaveDelay' in member:
                    assert isinstance(member['slaveDelay'], int)
                if 'votes' in member:
                    assert isinstance(member['votes'], int)
                    assert member['votes'] in [0,1]
                    if member['votes'] == 0:
                        assert member['priority'] == 0
                if 'buildIndexes' in member:
                    assert isinstance(member['buildIndexes'], bool)
                if 'tags' in member:
                    assert isinstance(member['tags'], dict)
                if member['host'] not in hosts:
                    hosts.append(member['host'])
                else:
                    assert False
                if member.get('arbiterOnly'):
                    if arbiter:
                        assert False
                    arbiter = True
            return True
        if set(value.keys()) == {'_id', 'members'}:
            assert validate_rs(value)
        elif set(value.keys()) == {'mongos', 'configserver', 'shards'}:
            assert isinstance(value['configserver'], dict) and isinstance(
                value['shards'], list) and isinstance(value['mongos'], str)
            hosts = []
            ids = []
            assert validate_rs(value['configserver'])
            ids.append(value['configserver']['_id'])
            for member in value['configserver']['members']:
                if member['host'] not in hosts:
                    hosts.append(member['host'])
                else:
                    assert False
            for shard in value['shards']:
                assert validate_rs(shard)
                if shard['_id'] not in ids:
                    ids.append(shard['_id'])
                else:
                    assert False
                for member in shard['members']:
                    if member['host'] not in hosts:
                        hosts.append(member['host'])
                    else:
                        assert False
        else:
            assert False
        self._config = value

    # returns replicaset or sharded
    @property
    def layout(self):
        if set(self.config.keys()) == {'_id', 'members'}:
            return "replicaset"
        else:
            return "sharded"

    # returns primary host of configserver or primary member in case of repicaset layout
    @property
    def pbm_cli(self):
        if self.layout == "replicaset":
            return self.config['members'][0]['host']
        else:
            return self.config['configserver']['members'][0]['host']

    # returns mongodb connection string to cluster, for replicaset layout we excpect that the first member will always be primary
    @property
    def connection(self):
        credentials = "" if self.no_auth else "root:root@"
        if self.layout == "replicaset":
            return "mongodb://" + credentials + self.config['members'][0]['host'] + ":27017/"
        else:
            return "mongodb://" + credentials + self.config['mongos'] + ":27017/"

    # returns array of hosts with pbm-agent - all hosts except mongos and arbiters
    @property
    def pbm_hosts(self):
        hosts = []
        if self.layout == "replicaset":
            for host in self.config['members']:
                if "arbiterOnly" in host:
                    if not host['arbiterOnly']:
                        hosts.append(host['host'])
                else:
                    hosts.append(host['host'])
        else:
            for shard in self.config['shards']:
                for host in shard['members']:
                    if "arbiterOnly" in host:
                        if not host['arbiterOnly']:
                            hosts.append(host['host'])
                    else:
                        hosts.append(host['host'])
            for host in self.config['configserver']['members']:
                if "arbiterOnly" in host:
                    if not host['arbiterOnly']:
                        hosts.append(host['host'])
                else:
                    hosts.append(host['host'])
        return hosts

    # returns array of hosts with arbiter - it's necessary for physical/incremental restores
    @property
    def arbiter_hosts(self):
        hosts = []
        if self.layout == "replicaset":
            for host in self.config['members']:
                if host.get('arbiterOnly'):
                    hosts.append(host['host'])
        else:
            for shard in self.config['shards']:
                for host in shard['members']:
                    if host.get('arbiterOnly'):
                        hosts.append(host['host'])
            for host in self.config['configserver']['members']:
                if host.get('arbiterOnly'):
                    hosts.append(host['host'])
        return hosts

    # returns array of hosts with mongod - all hosts except mongos
    @property
    def mongod_hosts(self):
        hosts = []
        if self.layout == "replicaset":
            for host in self.config['members']:
                hosts.append(host['host'])
        else:
            for shard in self.config['shards']:
                for host in shard['members']:
                    hosts.append(host['host'])
            for host in self.config['configserver']['members']:
                hosts.append(host['host'])
        return hosts

    # returns primary members for all shards and primary for configserver
    @property
    def primary_hosts(self):
        hosts = []
        if self.layout == "replicaset":
            hosts.append(self.config['members'][0]['host'])
        else:
            for shard in self.config['shards']:
                hosts.append(shard['members'][0]['host'])
            hosts.append(self.config['configserver']['members'][0]['host'])
        return hosts

    # returns all hosts of the cluster
    @property
    def all_hosts(self):
        hosts = []
        if self.layout == "replicaset":
            for host in self.config['members']:
                hosts.append(host['host'])
        else:
            for shard in self.config['shards']:
                for host in shard['members']:
                    hosts.append(host['host'])
            for host in self.config['configserver']['members']:
                hosts.append(host['host'])
            hosts.append(self.config['mongos'])
        return hosts

    # configures and starts all docker-containers, creates necessary layout, setups athorization
    def create(self):
        start = time.time()
        Cluster.log("Creating cluster: " + str(self.config))
        if self.layout == "replicaset":
            for host in self.config['members']:
                Cluster.log("Creating container " + host['host'])
                pbm_mongodb_uri = copy.deepcopy(self.pbm_mongodb_uri)
                if 'tags' in host and (host['tags'].get('ce') == "true" or host['tags'].get('alt') == "true"):
                    autostart_alt = "true"
                    autostart_psmdb = "false"
                else:
                    autostart_alt = "false"
                    autostart_psmdb = "true"
                if "authMechanism=GSSAPI" in pbm_mongodb_uri:
                    pbm_mongodb_uri = pbm_mongodb_uri.replace("127.0.0.1",host['host'])
                mongod_args = host.pop("mongod_extra_args", self.mongod_extra_args)
                env_list = ["AUTOSTART_ALT=" + autostart_alt, "AUTOSTART_PSMDB=" + autostart_psmdb,
                            "PBM_MONGODB_URI=" + pbm_mongodb_uri, "DATADIR=" + self.mongod_datadir,
                            "KRB5_KTNAME=/keytabs/" + host['host'] + "/mongodb.keytab",
                            "KRB5_CLIENT_KTNAME=/keytabs/" + host['host'] + "/pbm.keytab",
                            "MONGODB_EXTRA_ARGS= --port 27017 --replSet " + self.config['_id'] + ("" if self.no_auth else " --keyFile /etc/keyfile") + " " + mongod_args,
                            "GOCOVERDIR=/gocoverdir/reports"]
                env_list += [k + "=" + str(v) for k, v in self.extra_environment.items()]
                docker.from_env().containers.run(
                    image='replica_member/local',
                    name=host['host'],
                    hostname=host['host'],
                    detach=True,
                    network='test',
                    environment=env_list,
                    volumes=["fs:/backups","keytabs:/keytabs","gocoverdir:/gocoverdir","alt_mongodb:/opt/mongodb"],
                    cap_add=["NET_ADMIN", "NET_RAW"]
                )
                if host.get('arbiterOnly'):
                    self.__delete_pbm(host['host'])
            time.sleep(2)
            Cluster.setup_replicaset(self.config)
            if not self.no_auth:
                Cluster.setup_authorization(self.config['members'][0]['host'],self.pbm_mongodb_uri)
        else:
            shards = []
            for shard in self.config['shards']:
                conn = shard['_id'] + "/"
                for host in shard['members']:
                    Cluster.log("Creating container " + host['host'])
                    pbm_mongodb_uri = copy.deepcopy(self.pbm_mongodb_uri)
                    if 'tags' in host and (host['tags'].get('ce') == 'true' or host['tags'].get('alt') == 'true'):
                        autostart_alt = "true"
                        autostart_psmdb = "false"
                    else:
                        autostart_alt = "false"
                        autostart_psmdb = "true"
                    if "authMechanism=GSSAPI" in pbm_mongodb_uri:
                        pbm_mongodb_uri = pbm_mongodb_uri.replace("127.0.0.1",host['host'])
                    mongod_args = host.pop("mongod_extra_args", self.mongod_extra_args)
                    env_list = ["AUTOSTART_ALT=" + autostart_alt, "AUTOSTART_PSMDB=" + autostart_psmdb,
                                "PBM_MONGODB_URI=" + pbm_mongodb_uri, "DATADIR=" + self.mongod_datadir,
                                "KRB5_KTNAME=/keytabs/" + host['host'] + "/mongodb.keytab",
                                "KRB5_CLIENT_KTNAME=/keytabs/" + host['host'] + "/pbm.keytab",
                                "KRB5_TRACE=/dev/stderr",
                                "MONGODB_EXTRA_ARGS= --port 27017 --replSet " + shard['_id'] + " --shardsvr" + ("" if self.no_auth else " --keyFile /etc/keyfile") + " " + mongod_args,
                                "GOCOVERDIR=/gocoverdir/reports"]
                    env_list += [k + "=" + str(v) for k, v in self.extra_environment.items()]
                    docker.from_env().containers.run(
                        image='replica_member/local',
                        name=host['host'],
                        hostname=host['host'],
                        detach=True,
                        network='test',
                        environment=env_list,
                        volumes=["fs:/backups","keytabs:/keytabs","gocoverdir:/gocoverdir","alt_mongodb:/opt/mongodb"]
                    )
                    if host.get('arbiterOnly'):
                        self.__delete_pbm(host['host'])
                    if 'hidden' not in host or not host['hidden']:
                        conn = conn + host['host'] + ':27017,'
                conn = conn[:-1]
                # optional shard name, when the shard should not be named after its replica set
                shards.append({"addShard": conn, **({"name": shard["name"]} if "name" in shard else {})})
            conn = self.config['configserver']['_id'] + "/"
            for host in self.config['configserver']['members']:
                Cluster.log("Creating container " + host['host'])
                pbm_mongodb_uri = copy.deepcopy(self.pbm_mongodb_uri)
                if 'tags' in host and (host['tags'].get('ce') == 'true' or host['tags'].get('alt') == 'true'):
                    autostart_alt = "true"
                    autostart_psmdb = "false"
                else:
                    autostart_alt = "false"
                    autostart_psmdb = "true"
                if "authMechanism=GSSAPI" in pbm_mongodb_uri:
                    pbm_mongodb_uri = pbm_mongodb_uri.replace("127.0.0.1",host['host'])
                mongod_args = host.pop("mongod_extra_args", self.mongod_extra_args)
                env_list = ["AUTOSTART_ALT=" + autostart_alt, "AUTOSTART_PSMDB=" + autostart_psmdb,
                            "PBM_MONGODB_URI=" + pbm_mongodb_uri, "DATADIR=" + self.mongod_datadir,
                            "KRB5_KTNAME=/keytabs/" + host['host'] + "/mongodb.keytab",
                            "KRB5_CLIENT_KTNAME=/keytabs/" + host['host'] + "/pbm.keytab",
                            "KRB5_TRACE=/dev/stderr",
                            "MONGODB_EXTRA_ARGS= --port 27017 --replSet " +
                            self.config['configserver']['_id'] + " --configsvr" + ("" if self.no_auth else " --keyFile /etc/keyfile") + " " + mongod_args,
                            "GOCOVERDIR=/gocoverdir/reports"]
                env_list += [k + "=" + str(v) for k, v in self.extra_environment.items()]
                docker.from_env().containers.run(
                    image='replica_member/local',
                    name=host['host'],
                    hostname=host['host'],
                    detach=True,
                    network='test',
                    environment=env_list,
                    volumes=["fs:/backups","keytabs:/keytabs","gocoverdir:/gocoverdir","alt_mongodb:/opt/mongodb"]
                )
                if host.get('arbiterOnly'):
                    self.__delete_pbm(host['host'])
                conn = conn + host['host'] + ':27017,'
            conn = conn[:-1]
            configdb = conn
            time.sleep(2)
            self.__setup_replicasets(
                self.config['shards'] + [self.config['configserver']])
            if not self.no_auth:
                self.__setup_authorizations(self.config['shards'])
            Cluster.log("Creating container " + self.config['mongos'])
            keyfile_arg = "" if self.no_auth else "--keyFile=/etc/keyfile "
            docker.from_env().containers.run(
                image='replica_member/local',
                name=self.config['mongos'],
                hostname=self.config['mongos'],
                command='mongos ' + keyfile_arg + '--configdb ' +
                configdb + ' --port 27017 --bind_ip 0.0.0.0',
                detach=True,
                network='test'
            )
            if not self.no_auth:
                Cluster.setup_authorization(self.config['mongos'],self.pbm_mongodb_uri)
            connection = self.connection
            client = pymongo.MongoClient(connection)
            set_default_rw_done = False
            for shard in shards:
                try:
                    result = client.admin.command(shard)
                    Cluster.log("Adding shard " + str(shard) + ":\n" + str(result))
                except pymongo.errors.OperationFailure as e:
                    errmsg = str(e.details.get("errmsg", ""))
                    if e.code == 96 and "setDefaultRWConcern" in errmsg and not set_default_rw_done:
                        client.admin.command({"setDefaultRWConcern": 1, "defaultWriteConcern": {"w": "majority"}})
                        set_default_rw_done = True
                        result = client.admin.command(shard)
                        Cluster.log("Adding shard " + str(shard) + " (after setDefaultRWConcern):\n" + str(result))
                    else:
                        raise
        self.restart_pbm_agents()
        duration = time.time() - start
        Cluster.log(f"The cluster was prepared in {duration} seconds")

    # setups pbm from default config-file, minio as storage
    def setup_pbm(self, file="/etc/pbm-aws-provider.conf", retries=3):
        host = self.pbm_cli
        n = testinfra.get_host("docker://" + host)
        for attempt in range(retries):
            result = n.run(f'pbm config --file={file} --wait')
            if result.rc == 0:
                Cluster.log("Setup PBM:\n" + result.stdout)
                break
            Cluster.log(f"Setup PBM attempt {attempt + 1} failed (rc={result.rc}):\n"
                f"{result.stdout}\n{result.stderr}")
            if attempt < retries:
                time.sleep(1)
            else:
                raise RuntimeError(f"Setup PBM command failed after {retries} attempts")
        self.wait_pbm_status(wait=60)

    # pbm --force-resync
    def make_resync(self, timeout=60):
        # wait for a just-finished operation to release its lock before resync
        n = testinfra.get_host("docker://" + self.pbm_cli)
        end = time.time() + timeout
        result = None
        while time.time() < end:
            result = n.run('pbm config --force-resync --wait')
            if result.rc == 0:
                Cluster.log("Resync storage:\n" + result.stdout)
                return
            output = (result.stdout + result.stderr).lower()
            assert "another operation in progress" in output, result.stdout + result.stderr
            time.sleep(1)
        assert False, f"Timeout waiting to start resync: STDOUT={result.stdout} STDERR={result.stderr}"

    # creates backup based on type (no checking input - it's hack for situation like 'incremental --base')
    def make_backup(self, type=None, allow_fail=False, **kwargs):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        timeout = time.time() + 120
        while True:
            running = self.get_status()['running']
            Cluster.log("Current operation: " + str(running))
            if not running:
                cmd = 'pbm backup --out=json'
                for flag, value in kwargs.items():
                    cmd += f' --{flag}={value}'
                if type:
                    cmd += f' --type={type}'
                start = n.run(cmd)
                if start.rc == 0:
                    name = json.loads(start.stdout)['name']
                    Cluster.log("Backup started")
                    self.cmd_stdout = start.stdout
                    self.cmd_stderr = start.stderr
                    break
                elif "resync" in start.stdout.lower() or "resync" in start.stderr.lower():
                    Cluster.log(f"Resync in progress, retrying: {start.stdout}")
                else:
                    logs = n.check_output("pbm logs -sD -t0")
                    self.cmd_stdout = start.stdout
                    self.cmd_stderr = start.stderr
                    if allow_fail:
                        return False
                    assert False, f"Backup failed: STDOUT={start.stdout} STDERR={start.stderr}\n{logs}"
            if time.time() > timeout:
                assert False, "Timeout for backup start exceeded"
            time.sleep(1)
        timeout = time.time() + 900
        while True:
            status = self.get_status()
            Cluster.log("Current operation: " + str(status['running']))
            if status['backups']['snapshot']:
                for snapshot in status['backups']['snapshot']:
                    if snapshot['name'] == name:
                        if snapshot['status'] == 'done':
                            Cluster.log("Backup found: " + str(snapshot))
                            time.sleep(1) #wait for releasing locks
                            return name
                        elif snapshot['status'] == 'error':
                            logs = n.check_output("pbm logs -sD -t0")
                            assert False, snapshot['error'] + '\n' + logs
            if time.time() > timeout:
                assert False, "Backup timeout exceeded"
            time.sleep(1)

    # restores backup from name, accept extra-args:
    # 1. restart_cluster = bool - restarts cluster after the restore, necessary for physical/incremental
    # 2. make_resync = bool - `pbm --force-resync` after the restore
    # 3. check_pbm_status = bool - check `pbm status` output, raises error if any agent is failed
    def make_restore(self, name, **kwargs):
        # Optional custom restore options (e.g., ["--fallback-enabled=true", "--allow-partly-done=false"])
        restore_opts = kwargs.get('restore_opts', [])

        if self.layout == "sharded":
            self.stop_mongos()
        self.stop_arbiters()
        n = testinfra.get_host("docker://" + self.pbm_cli)
        timeout = time.time() + 60

        while True:
            if not self.get_status()['running']:
                break
            if time.time() > timeout:
                assert False, "Cannot start restore, another operation running"
            time.sleep(1)
        Cluster.log("Restore started")
        timeout=kwargs.get('timeout', 240)
        confirm_flag = '-y ' if kwargs.get('confirm', True) else ''
        result = n.run('SSL_CERT_FILE=/etc/nginx-minio/ca.crt timeout ' + str(timeout) +
            ' pbm restore ' + name + ' ' + confirm_flag + ' '.join(restore_opts) + ' --wait')
        if kwargs.get('expect_failure', False):
            Cluster.log(result.stdout, result.stderr)
            if self.layout == "sharded":
                self.start_mongos()
                client = pymongo.MongoClient(self.connection)
                res = client.admin.command("balancerStart")
                Cluster.log("Starting balancer: " + str(res))
                client.close()
            return result
        if "--fallback-enabled=true" in restore_opts and result.rc == 1 and "fallback is applied" in result.stderr.lower():
            # if fallback is enabled and restore fails, PBM should revert the cluster
            # to the state before restore, so just continue execution without raising error
            Cluster.log(result.stdout, result.stderr)
        elif result.rc == 0 and "Error" not in result.stdout:
            Cluster.log(result.stdout, result.stderr)
        elif result.rc == 0 and "Error" in result.stdout:
            assert False, result.stdout + result.stderr
        else:
            # try to catch possible failures if timeout exceeded
            error=''
            for host in self.mongod_hosts:
                try:
                    container = docker.from_env().containers.get(host)
                    get_logs = container.exec_run(
                        'cat /var/lib/mongo/pbm.restore.log', stderr=False)
                    if get_logs.exit_code == 0:
                        Cluster.log(
                            f"!!!!Possible failure on {host}, file pbm.restore.log was found:")
                        logs = get_logs.output.decode('utf-8')
                        Cluster.log(logs)
                        if '"s":"F"' in logs:
                            error = logs
                except docker.errors.APIError:
                    pass
            if error:
                assert False, result.stdout + result.stderr + "\n" + error
            else:
                assert False, result.stdout + result.stderr

        restart_cluster=kwargs.get('restart_cluster', False)
        if restart_cluster:
            self.restart()
            self.restart_pbm_agents()
            time.sleep(3)
            self.check_initsync()

        make_resync=kwargs.get('make_resync', True)
        if make_resync:
            self.make_resync()

        check_pbm_status=kwargs.get('check_pbm_status', True)
        if check_pbm_status:
            self.wait_pbm_status()

        if self.layout == "sharded":
            self.start_mongos()
            client = pymongo.MongoClient(self.connection)
            result = client.admin.command("balancerStart")
            Cluster.log("Starting balancer: " + str(result))
            client.close()

    # destroys cluster
    def destroy(self,**kwargs):
        print("\n")
        cleanup=kwargs.get('cleanup_backups', False)
        if cleanup:
            try:
                timeout = time.time() + 30
                self.disable_pitr()
                result=self.exec_pbm_cli("delete-pitr --all --force --yes --wait")
                Cluster.log(result.stdout + result.stderr)
                while True:
                    if not self.get_status()['running'] or time.time() > timeout:
                        break
                result=self.exec_pbm_cli("delete-backup --older-than=0d --force --yes")
                Cluster.log(result.stdout + result.stderr)
                while True:
                    if not self.get_status()['running'] or time.time() > timeout:
                        break
            except AssertionError:
                pass

        for host in self.all_hosts:
            try:
                container = docker.from_env().containers.get(host)
                container.remove(force=True)
                Cluster.log(f"Container {host} was removed")
            except docker.errors.NotFound:
                pass

    # restarts all containers with mongod sequentially
    def restart(self):
        for host in self.mongod_hosts:
            Cluster.log("Restarting " + host)
            docker.from_env().containers.get(host).restart()
        time.sleep(1)
        self.wait_for_primaries()

    # stops mongos container
    def stop_mongos(self):
        if self.layout == "sharded":
            Cluster.log("Stopping " + self.config['mongos'])
            docker.from_env().containers.get(self.config['mongos']).kill()

    # starts mongos container
    def start_mongos(self):
        if self.layout == "sharded":
            Cluster.log("Starting " + self.config['mongos'])
            docker.from_env().containers.get(self.config['mongos']).start()
            time.sleep(1)
            Cluster.wait_for_primary(
                self.config['mongos'], "mongodb://root:root@127.0.0.1:27017")

    # stops mongod's on arbiter hosts
    def stop_arbiters(self):
        for host in self.arbiter_hosts:
            Cluster.log("Stopping arbiter on " + host)
            n = testinfra.get_host("docker://" + host)
            n.check_output("supervisorctl stop mongod")

    # starts mongod's on arbiter hosts
    def start_arbiters(self):
        for host in self.arbiter_hosts:
            Cluster.log("Starting arbiter on " + host)
            n = testinfra.get_host("docker://" + host)
            n.check_output("supervisorctl start mongod")

    # enables PITR
    def enable_pitr(self,**kwargs):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        pitr_extra_args = kwargs.get('pitr_extra_args', "")
        result = n.check_output(
            "pbm config --set pitr.enabled=true --set pitr.compression=none --wait  " + pitr_extra_args)
        Cluster.log("Enabling PITR: " + result)
        self.wait_pitr()

    # disables PITR
    def disable_pitr(self, time_param=None, wait=120):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        if time_param:
            target_time = int(datetime.fromisoformat(time_param).timestamp())
            pitr_end = 0
            Cluster.log('Wait for the chunks with timestamp:' + str(target_time))
            for i in range(wait):
                result = n.check_output("pbm s -s backups -o json")
                backups = json.loads(result)
                if 'backups' in backups and 'pitrChunks' in backups['backups'] and 'pitrChunks' in backups['backups']['pitrChunks']:
                   chunks = []
                   for j in backups['backups']['pitrChunks']['pitrChunks']:
                       chunks.append(j.get('range', {}).get('end', None))
                   pitr_end_cur = max(chunks)
                   # pitr_end_cur = backups['backups']['pitrChunks']['pitrChunks'][0].get('range', {}).get('end', None)
                   Cluster.log('Current chunks end is: ' + str(pitr_end_cur))
                   if pitr_end_cur is not None:
                        pitr_end = pitr_end_cur
                if pitr_end < target_time:
                    time.sleep(1)
                else:
                   Cluster.log("Found necessary chunk with end timestamp: " + str(pitr_end))
                   break
            assert pitr_end >= target_time, "Didn't find the chunks with necessary timestamp " + str(target_time)
        result = n.check_output(
            "pbm config --set pitr.enabled=false --wait")
        Cluster.log("Disabling PITR: " + result)
        self.wait_pitr(enabled=False)

    def get_last_pitr_chunk_end(self):
        """Returns the end timestamp (epoch seconds) of the latest closed PITR chunk"""
        n = testinfra.get_host("docker://" + self.pbm_cli)
        result = n.check_output("pbm s -s backups -o json")
        backups = json.loads(result)
        chunks = (backups.get('backups', {})
                         .get('pitrChunks', {})
                         .get('pitrChunks', []))
        ends = [c.get('range', {}).get('end') for c in chunks if c.get('range', {}).get('end') is not None]
        assert ends, "No PITR chunks found"
        return max(ends)

    def oplog_replay(self, start, end, allow_fail=False, **kwargs):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        cmd = f'pbm oplog-replay --start="{start}" --end="{end}"'
        for flag, value in kwargs.items():
            cmd += f' --{flag}={value}'
        cmd += ' --wait'
        Cluster.log(f"Starting oplog replay: {cmd}")
        result = n.run(cmd)
        self.cmd_stdout = result.stdout
        self.cmd_stderr = result.stderr
        if result.rc != 0:
            if allow_fail:
                return result
            logs = n.check_output("pbm logs -sD -t0")
            assert False, f"Oplog replay failed: STDOUT={result.stdout} STDERR={result.stderr}\n{logs}"
        Cluster.log("Oplog replay finished successfully")
        return result

    # executes any pbm command e.g. cluster.exec_pbm_cli("status"), doesn't raise any errors, output from
    # https://testinfra.readthedocs.io/en/latest/modules.html#testinfra.host.Host.run
    def exec_pbm_cli(self, params):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        return n.run("pbm " + params)

    @staticmethod
    def setup_replicaset(replicaset):
        primary = replicaset['members'][0]['host']
        primary = testinfra.get_host("docker://" + primary)
        rs = copy.deepcopy(replicaset)
        rs.pop('name', None)
        rs['members'][0]['priority'] = 1000
        for id, data in enumerate(rs['members']):
            rs['members'][id]['_id'] = id
            rs['members'][id]['host'] = rs['members'][id]['host'] + ":27017"
        rs['settings'] = {'electionTimeoutMillis': 3000}
        init_rs = ('\'config =' +
                   json.dumps(rs) +
                   ';rs.initiate(config);\'')
        max_iterations = 10
        wait_time = 0.5
        for i in range(max_iterations):
            result = primary.run("mongo --quiet --eval " + init_rs)
            if result.rc == 0 or 'already initialized' in result.stderr.lower():
                break
            time.sleep(wait_time)
        Cluster.log("Setup replicaset " + json.dumps(rs) + ":\n" + result.stdout.strip())

    def __setup_replicasets(self, replicasets):
        with concurrent.futures.ProcessPoolExecutor(max_workers=10) as executor:
            for rs in replicasets:
                executor.submit(Cluster.setup_replicaset, rs)

    @staticmethod
    def setup_authorization(host,uri):
        primary = testinfra.get_host("docker://" + host)
        Cluster.wait_for_primary(host, "mongodb://127.0.0.1:27017")
        Cluster.log("Setup authorization on " + host)
        Cluster.log("Adding root user on " + host)
        init_root_user = '\'db.getSiblingDB("admin").createUser({ user: "root", pwd: "root", roles: [ "root", "userAdminAnyDatabase", "clusterAdmin" ] });\''
        logs = primary.check_output("mongo --quiet --eval " + init_root_user)
        #Cluster.log(logs)
        Cluster.log("Adding pbm role on " + host)
        init_pbm_role = '\'db.getSiblingDB("admin").createRole({"role": "pbmAnyAction","privileges":[{"resource":{"anyResource":true},"actions":["anyAction"]}],"roles":[]});\''
        logs = primary.check_output(
            "mongo -u root -p root --quiet --eval " + init_pbm_role)
        #Cluster.log(logs)
        Cluster.log("Adding pbm user on " + host)
        init_pbm_user = ('\'db.getSiblingDB("admin").createUser({user:"pbm",pwd:"pbmpass","roles":[' +
                         '{"db":"admin","role":"readWrite","collection":""},' +
                         '{"db":"admin","role":"backup" },' +
                         '{"db":"admin","role":"clusterMonitor" },' +
                         '{"db":"admin","role":"restore" },' +
                         '{"db":"admin","role":"pbmAnyAction" }]});\'')
        init_pbm_t_user = ('\'db.getSiblingDB("admin").createUser({user:"pbm_test",pwd:"pbmpass_test1","roles":[' +
                         '{"db":"admin","role":"readWrite","collection":""},' +
                         '{"db":"admin","role":"backup" },' +
                         '{"db":"admin","role":"clusterMonitor" },' +
                         '{"db":"admin","role":"restore" },' +
                         '{"db":"admin","role":"pbmAnyAction" }]});\'')
        x509_pbm_user = ('\'db.getSiblingDB("$external").runCommand({createUser:"emailAddress=pbm@percona.com,CN=pbm,OU=client,O=Percona,L=SanFrancisco,ST=California,C=US","roles":[' +
                         '{"db":"admin","role":"readWrite","collection":""},' +
                         '{"db":"admin","role":"backup" },' +
                         '{"db":"admin","role":"clusterMonitor" },' +
                         '{"db":"admin","role":"restore" },' +
                         '{"db":"admin","role":"pbmAnyAction" }]});\'')
        krb_pbm_user = ('\'db.getSiblingDB("$external").runCommand({createUser:"pbm@PERCONATEST.COM","roles":[' +
                         '{"db":"admin","role":"readWrite","collection":""},' +
                         '{"db":"admin","role":"backup" },' +
                         '{"db":"admin","role":"clusterMonitor" },' +
                         '{"db":"admin","role":"restore" },' +
                         '{"db":"admin","role":"pbmAnyAction" }]});\'')
        ldap_mongo_grp = ('\'db.getSiblingDB("admin").runCommand({createRole:"cn=readers,ou=groups,dc=example,dc=org",privileges: [],"roles":[' +
                         '{"db":"admin","role":"readWrite","collection":""},' +
                         '{"db":"admin","role":"backup" },' +
                         '{"db":"admin","role":"clusterMonitor" },' +
                         '{"db":"admin","role":"restore" },' +
                         '{"db":"admin","role":"pbmAnyAction" }]});\'')
        oidc_pbm_user = ('\'db.getSiblingDB("$external").runCommand({createUser:"keycloak/pbmclient","roles":[' +
                         '{"db":"admin","role":"readWrite","collection":""},' +
                         '{"db":"admin","role":"backup" },' +
                         '{"db":"admin","role":"clusterMonitor" },' +
                         '{"db":"admin","role":"restore" },' +
                         '{"db":"admin","role":"pbmAnyAction" }]});\'')
        logs = primary.check_output(
            "mongo -u root -p root --quiet --eval " + init_pbm_user)
        logs = primary.check_output(
            "mongo -u root -p root --quiet --eval " + init_pbm_t_user)
        Cluster.log(logs)
        if "authMechanism=MONGODB-X509" in uri:
            logs = primary.check_output(
                "mongo -u root -p root --quiet --eval " + x509_pbm_user)
            Cluster.log(logs)
        if "authMechanism=GSSAPI" in uri:
            logs = primary.check_output(
                "mongo -u root -p root --quiet --eval " + krb_pbm_user)
            Cluster.log(logs)
        if "authMechanism=PLAIN" in uri:
            logs = primary.check_output(
                "mongo -u root -p root --quiet --eval " + ldap_mongo_grp)
            Cluster.log(logs)
        if "authMechanism=MONGODB-OIDC" in uri:
            logs = primary.check_output(
                "mongo -u root -p root --quiet --eval " + oidc_pbm_user)
            Cluster.log(logs)

    def __setup_authorizations(self, replicasets):
        with concurrent.futures.ProcessPoolExecutor(max_workers=10) as executor:
            for rs in replicasets:
                executor.submit(Cluster.setup_authorization,
                                rs['members'][0]['host'], self.pbm_mongodb_uri)
        time.sleep(1)

    @staticmethod
    def wait_for_primary(host, connection):
        n = testinfra.get_host("docker://" + host)
        timeout = time.time() + 60
        Cluster.log("Checking ismaster() on host " + host)
        while True:
            result = n.run(
                "mongo " + connection + " --quiet --eval 'db.hello().isWritablePrimary'")
            if 'true' in result.stdout.lower():
                Cluster.log("Host " + host + " became primary")
                return True
                break
            elif 'mongoservererror' in result.stderr.lower():
                assert False, result.stderr
            else:
                Cluster.log("Waiting for " + host + " to became primary")
            if time.time() > timeout:
                assert False
            time.sleep(1)

    def wait_for_primaries(self):
        Cluster.log(self.primary_hosts)
        with concurrent.futures.ProcessPoolExecutor(max_workers=10) as executor:
            for primary in self.primary_hosts:
                executor.submit(Cluster.wait_for_primary, primary,
                                "mongodb://root:root@127.0.0.1:27017")

    def __delete_pbm(self, host):
        n = testinfra.get_host("docker://" + host)
        n.check_output("supervisorctl stop pbm-agent")
        n.check_output("rm -rf /etc/supervisord.d/pbm-agent.ini")

    def __find_event_msg(self, event, msg):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        command = "pbm logs --tail=0 --out=json --event=" + event
        logs = n.check_output(command)
        for log in json.loads(logs):
            if log['msg'] == msg:
                return log
                break

    def get_status(self):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        status = n.check_output('pbm status --out=json')
        return json.loads(status)

    def get_version(self):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        status = n.check_output('pbm version --out=json')
        return json.loads(status)

    def check_pitr(self):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        status = n.check_output('pbm status --out=json')
        running = json.loads(status)['pitr']['run']
        return bool(running)

    def wait_pitr(self,wait=180,enabled=True):
        for i in range(wait):
            if self.check_pitr() == enabled:
                break
            else:
                time.sleep(1)
        assert self.check_pitr() == enabled, self.get_status()['pitr']

    def wait_pitr_chunk(self, wait=30):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        for _ in range(wait):
            result = n.check_output("pbm s -s backups -o json")
            backups = json.loads(result)
            chunks = (backups.get('backups', {})
                             .get('pitrChunks', {})
                             .get('pitrChunks', []))
            if chunks:
                return
            time.sleep(1)
        assert False, f"No PITR chunk appeared within {wait}s"

    def check_pbm_status(self):
        parsed_result = self.get_status()
        hosts = []
        for replicaset in parsed_result['cluster']:
            for host in replicaset['nodes']:
                if host['role'] != "A":
                    hosts.append(host)
                    assert host['ok'], f"pbm agent not ok: {host} in rs {replicaset.get('rs')}"
        assert len(hosts) == len(self.pbm_hosts)

    def wait_pbm_status(self,wait=10):
        for i in range(wait):
            try:
                self.check_pbm_status()
                break
            except AssertionError:
                time.sleep(1)
        self.check_pbm_status()
        Cluster.log("PBM status: " + str(self.get_status()))

    @staticmethod
    def restart_pbm_agent(host):
        Cluster.log("Restarting pbm-agent on host " + host)
        n = testinfra.get_host("docker://" + host)
        n.check_output('supervisorctl restart pbm-agent')
        assert n.supervisor('pbm-agent').is_running

    def restart_pbm_agents(self):
        with concurrent.futures.ProcessPoolExecutor(max_workers=10) as executor:
            for host in self.pbm_hosts:
                executor.submit(Cluster.restart_pbm_agent, host)
        time.sleep(1)

    @staticmethod
    def downgrade_single(host,**kwargs):
        tarball=kwargs.get('tarball',"")
        n = testinfra.get_host("docker://" + host)
        n.check_output('supervisorctl stop pbm-agent')
        if tarball:
            n.check_output('curl -Lf -o /tmp/pbm.tar.gz ' + tarball)
            n.check_output("tar -xf /tmp/pbm.tar.gz --transform 's,^/*[^/]*,,S' -C /usr/bin")
        else:
            n.check_output('cp -rf /pbm-old/* /usr/bin/')
        n.check_output('supervisorctl start pbm-agent')
        assert n.supervisor('pbm-agent').is_running

    def downgrade(self,**kwargs):
        Cluster.log("Downgrading PBM")
        ver = self.get_version()
        Cluster.log("Current PBM version: " + str(ver))
        with concurrent.futures.ProcessPoolExecutor() as executor:
            for host in self.pbm_hosts:
                executor.submit(Cluster.downgrade_single, host, **kwargs)
        time.sleep(5)
        ver = self.get_version()
        Cluster.log("New PBM version: " + str(ver))

    @staticmethod
    def upgrade_single(host):
        n = testinfra.get_host("docker://" + host)
        n.check_output('supervisorctl stop pbm-agent')
        n.check_output('cp -rf /pbm-new/* /usr/bin/')
        n.check_output('supervisorctl start pbm-agent')
        assert n.supervisor('pbm-agent').is_running

    def upgrade(self):
        Cluster.log("Upgrading PBM" )
        ver = self.get_version()
        Cluster.log("Current PBM version: " + str(ver))
        with concurrent.futures.ProcessPoolExecutor() as executor:
            for host in self.pbm_hosts:
                executor.submit(Cluster.upgrade_single, host)
        time.sleep(5)
        ver = self.get_version()
        Cluster.log("New PBM version: " + str(ver))

    def get_logs(self):
        for container in self.pbm_hosts:
            header = f"Logs from {container}:"
            Cluster.log(header, '', "=" * len(header))
            try:
                print(docker.from_env().containers.get(
                    container).logs().decode("utf-8", errors="replace"))
            except docker.errors.NotFound:
                pass

    @staticmethod
    def check_initsync_single(host):
        n = testinfra.get_host("docker://" + host)
        result = n.check_output("mongo -u root -p root --quiet --eval \"db.adminCommand( { getLog:'global'} ).log.forEach(x => {print(x)})\" | grep INITSYNC")
        assert "INITSYNC" not in result, 'INITSYNC found on ' + host + ' :\n' + result

    def check_initsync(self):
        with concurrent.futures.ProcessPoolExecutor(max_workers=10) as executor:
            for host in self.pbm_hosts:
                executor.submit(Cluster.check_initsync_single, host)

    @staticmethod
    def log(*args, **kwargs):
        print(f"[{datetime.now():%Y-%m-%dT%H:%M:%S}]", *args, **kwargs)

    def delete_backup(self, name=None, allow_fail=False, **kwargs):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        cmd = 'pbm delete-backup -y'
        if name:
            cmd += f' {name}'
        for flag, value in kwargs.items():
            cmd += f' --{flag}={value}'
        result = n.run(cmd)
        self.cmd_stdout = result.stdout
        self.cmd_stderr = result.stderr
        if re.search(r"\[done\](?!.*\berror\b)", result.stdout):
            timeout = time.time() + 15
            while True:
                if not self.get_status()['running']:
                    break
                if time.time() > timeout:
                    assert False, 'Backup deletion timeout exceeded'
                time.sleep(0.5)
            Cluster.log(result.stdout)
            return True
        else:
            if allow_fail:
                return False
            assert False, result.stdout

    def external_backup_start(self):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        result = n.check_output("pbm backup -t external -o json")
        backup = json.loads(result)['name']
        Cluster.log("External backup name: " + backup)
        timeout = time.time() + 300
        while True:
            status = self.get_status()
            Cluster.log(status['running'])
            if status['running'] and status['running']['status'] == "copyReady":
                break
            if time.time() > timeout:
                assert False
            time.sleep(1)
        result = n.check_output("pbm describe-backup " + backup + " -o json")
        Cluster.log("External backup status: " + result)
        return backup

    def external_backup_copy(self, name):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        result = n.check_output("pbm describe-backup " + name + " -o json")
        description=json.loads(result)
        assert "replsets" in description

        os.system("mkdir -p /backups/" + name)
        for rs in description['replsets']:
            Cluster.log("Performing backup for RS " + rs['name'] + " source node: " + rs['node'].split(':')[0])
            n = testinfra.get_host("docker://" + rs['node'].split(':')[0])
            dir = "/backups/" + name + "/" + rs['name'] + "/"
            os.system("mkdir -p " + dir)
            n.check_output("cp -rp /var/lib/mongo/* "  + dir)

    def external_backup_finish(self, name):
        n = testinfra.get_host("docker://" + self.pbm_cli)
        result = n.check_output("pbm backup-finish " + name)
        Cluster.log("External backup finished: " + result)

    def external_restore_start(self, exit=False, confirm=True, native_pitr=None):
        timeout = time.time() + 60
        while True:
            if not self.get_status()['running']:
                break
            if time.time() > timeout:
                n = testinfra.get_host("docker://" + self.pbm_cli)
                logs = n.check_output("pbm logs -sD -t0")
                assert False, "Cannot start restore, another operation running: " + str(self.get_status()['running']) + "\n" + logs
            time.sleep(1)
        Cluster.log("Restore started")

        if self.layout == "sharded":
            client = pymongo.MongoClient(self.connection)
            result = client.admin.command("balancerStop")
            client.close()
            Cluster.log("Stopping balancer: " + str(result))
            self.stop_mongos()
        self.stop_arbiters()
        n = testinfra.get_host("docker://" + self.pbm_cli)
        confirm_flag = "-y " if confirm else ""
        cmd = "pbm restore " + confirm_flag + "--external"
        if exit:
            cmd += " --exit"
        if native_pitr:
            cmd += " --native-pitr=" + native_pitr
        result = n.check_output(cmd)
        Cluster.log(result)
        restore=result.split()[2]
        Cluster.log("Restore name: " + restore)
        return restore

    def external_restore_copy(self, backup):
        if self.layout == "sharded":
            rsname = self.config['configserver']['_id']
            for node in self.config['configserver']['members']:
                n = testinfra.get_host("docker://" + node['host'])
                n.check_output("rm -rf /var/lib/mongo/*")
                files="/backups/" + backup + "/" + rsname + "/*"
                n.check_output("cp -rp "  + files + " /var/lib/mongo/")
                n.check_output("touch /var/lib/mongo/pbm.restore.log && chown mongodb /var/lib/mongo/pbm.restore.log")
                Cluster.log("Copying files " + files + " to host " + node['host'])

            for shard in self.config['shards']:
                rsname = shard['_id']
                for node in shard['members']:
                    n = testinfra.get_host("docker://" + node['host'])
                    n.check_output("rm -rf /var/lib/mongo/*")
                    files="/backups/" + backup + "/" + rsname + "/*"
                    if node['host'] not in self.arbiter_hosts:
                        n.check_output("cp -rp "  + files + " /var/lib/mongo/")
                        n.check_output("touch /var/lib/mongo/pbm.restore.log && chown mongodb /var/lib/mongo/pbm.restore.log")
                        Cluster.log("Copying files " + files + " to host " + node['host'])
        else:
            rsname = self.config['_id']
            for node in self.config['members']:
                n = testinfra.get_host("docker://" + node['host'])
                n.check_output("rm -rf /var/lib/mongo/*")
                files="/backups/" + backup + "/" + rsname + "/*"
                if node['host'] not in self.arbiter_hosts:
                    n.check_output("cp -rp "  + files + " /var/lib/mongo/")
                    n.check_output("touch /var/lib/mongo/pbm.restore.log && chown mongodb /var/lib/mongo/pbm.restore.log")
                    Cluster.log("Copying files " + files + " to host " + node['host'])

    def external_restore_finish(self, restore, exit=False):
        if exit:
            if self.layout == "sharded":
                rsname = self.config['configserver']['_id']
                for node in self.config['configserver']['members']:
                    n = testinfra.get_host("docker://" + node['host'])
                    pbm_agent_external_command="command=/usr/bin/pbm-agent restore-finish " + restore + " -c /etc/pbm-aws-provider.conf " + " --rs " + rsname + " --node " + node['host'] + ":27017"
                    n.check_output("sed '2d' -i /etc/supervisord.d/pbm-agent-external.ini")
                    n.check_output("echo '" + pbm_agent_external_command + "' >>/etc/supervisord.d/pbm-agent-external.ini")
                    n.check_output("supervisorctl reread")
                    n.check_output("supervisorctl update")
                    result=n.check_output("supervisorctl start pbm-agent-external")
                    Cluster.log("Starting pbm-agent on host " + node['host'] + " :\n" + result)
                for shard in self.config['shards']:
                    rsname = shard['_id']
                    for node in shard['members']:
                        n = testinfra.get_host("docker://" + node['host'])
                        pbm_agent_external_command="command=/usr/bin/pbm-agent restore-finish " + restore + " -c /etc/pbm-aws-provider.conf " + " --rs " + rsname + " --node " + node['host'] + ":27017"
                        n.check_output("sed '2d' -i /etc/supervisord.d/pbm-agent-external.ini")
                        n.check_output("echo '" + pbm_agent_external_command + "' >>/etc/supervisord.d/pbm-agent-external.ini")
                        n.check_output("supervisorctl reread")
                        n.check_output("supervisorctl update")
                        result=n.check_output("supervisorctl start pbm-agent-external")
                        Cluster.log("Starting pbm-agent on host " + node['host'] + " :\n" + result)
            else:
                rsname = self.config['_id']
                for node in self.config['members']:
                    n = testinfra.get_host("docker://" + node['host'])
                    pbm_agent_external_command="command=/usr/bin/pbm-agent restore-finish " + restore + " -c /etc/pbm-aws-provider.conf " + " --rs " + rsname + " --node " + node['host'] + ":27017"
                    n.check_output("sed '2d' -i /etc/supervisord.d/pbm-agent-external.ini")
                    n.check_output("echo '" + pbm_agent_external_command + "' >>/etc/supervisord.d/pbm-agent-external.ini")
                    n.check_output("supervisorctl reread")
                    n.check_output("supervisorctl update")
                    result=n.check_output("supervisorctl start pbm-agent-external")
                    Cluster.log("Starting pbm-agent on host " + node['host'] + " :\n" + result)
        n = testinfra.get_host("docker://" + self.pbm_cli)
        result = n.check_output("pbm restore-finish " + restore + " -c /etc/pbm-aws-provider.conf")
        Cluster.log(result)
        timeout = time.time() + 300
        while True:
            result = n.check_output("pbm describe-restore " + restore + " -c /etc/pbm-aws-provider.conf -o json")
            status = json.loads(result)
            Cluster.log(status['status'])
            if status['status']=='done':
                Cluster.log(status)
                break
            if time.time() > timeout:
                assert False
            time.sleep(1)

        self.restart()
        self.restart_pbm_agents()
        self.make_resync()
        self.wait_pbm_status()
        if self.layout == "sharded":
            self.start_mongos()
            client = pymongo.MongoClient(self.connection)
            result = client.admin.command("balancerStart")
            Cluster.log("Starting balancer: " + str(result))

    ALT_MONGODB_DIR = "/opt/mongodb"
    PERCONA_DOWNLOADS_API = "https://www.percona.com/wp-admin/admin-ajax.php"
    LATEST_PSMDB = os.environ.get("LATEST_PSMDB", "9.0")

    @staticmethod
    def inspect_base_mongod():
        """Inspect base replica_member/local image for mongod version, arch, and OS tarball tag."""
        cmd = (
            "bash -c '"
            'mongod --version | tail -n +2 | sed "s/^Build Info: //"; '
            'echo "===OS_RELEASE==="; '
            "cat /etc/os-release"
            "'"
        )
        out = (
            docker.from_env()
            .containers.run(image="replica_member/local", remove=True, command=cmd)
            .decode("utf-8", errors="replace")
        )
        build_info_str, os_release_str = out.split("===OS_RELEASE===", 1)
        build_info = json.loads(build_info_str.strip())

        os_info = {}
        for line in os_release_str.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                os_info[k.strip()] = v.strip().strip('"')

        os_id = os_info.get("ID", "").lower()
        ver_id = os_info.get("VERSION_ID", "")
        ver_major = ver_id.split(".")[0] if ver_id else ""
        codename = os_info.get("VERSION_CODENAME", "").lower()

        if os_id in {"ol", "rhel", "rocky", "almalinux", "centos", "amzn"}:
            os_tag = f"ol{ver_major}"
        elif codename:
            os_tag = codename
        else:
            os_tag = f"{os_id}{ver_major}"

        full_ver = build_info["version"]
        return {
            "version": full_ver,
            "base_version": full_ver.split("-", 1)[0],
            "psmdb_version": build_info.get("psmdbVersion", ""),
            "arch": build_info.get("environment", {}).get("distarch", "x86_64"),
            "os_tag": os_tag,
        }

    @staticmethod
    def _set_current_alt_mongod(extract_name):
        current_link = os.path.join(Cluster.ALT_MONGODB_DIR, "current")
        tmp_link = os.path.join(Cluster.ALT_MONGODB_DIR, f".current.{os.getpid()}.tmp")
        if os.path.lexists(tmp_link):
            os.unlink(tmp_link)
        os.symlink(extract_name, tmp_link)
        os.replace(tmp_link, current_link)

    @staticmethod
    def _download_and_extract_tarball(urls, tarball_name, extract_name):
        """Download and extract a mongod tarball once into /opt/mongodb and point /opt/mongodb/current at it."""
        cache_dir = os.path.join(Cluster.ALT_MONGODB_DIR, "cache")
        os.makedirs(cache_dir, exist_ok=True)
        os.chmod(Cluster.ALT_MONGODB_DIR, 0o755)
        os.chmod(cache_dir, 0o755)

        tarball_path = os.path.join(cache_dir, tarball_name)
        extract_dir = os.path.join(Cluster.ALT_MONGODB_DIR, extract_name)
        mongod_bin = os.path.join(extract_dir, "bin", "mongod")

        if not os.path.exists(tarball_path):
            last_err = None
            tmp_tarball = tarball_path + f".{os.getpid()}.tmp"
            for url in urls:
                Cluster.log(f"Downloading mongod tarball: {url}")
                try:
                    with requests.get(url, stream=True, timeout=120) as resp:
                        if resp.status_code != 200:
                            last_err = f"HTTP {resp.status_code} for {url}"
                            continue
                        with open(tmp_tarball, "wb") as fh:
                            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                                if chunk:
                                    fh.write(chunk)
                    os.replace(tmp_tarball, tarball_path)
                    last_err = None
                    break
                except (requests.RequestException, OSError) as exc:
                    last_err = exc
                    if os.path.exists(tmp_tarball):
                        os.unlink(tmp_tarball)
            if last_err is not None:
                raise RuntimeError(f"Failed to download tarball {tarball_name}: {last_err}")
        else:
            Cluster.log(f"Using cached mongod tarball: {tarball_path}")

        if not os.path.exists(mongod_bin):
            tmp_extract = extract_dir + f".{os.getpid()}.tmp"
            if os.path.exists(tmp_extract):
                shutil.rmtree(tmp_extract)
            os.makedirs(tmp_extract, exist_ok=True)
            Cluster.log(f"Extracting {tarball_path} to {extract_dir}")
            try:
                with tarfile.open(tarball_path, "r:gz") as tar:
                    tar.extractall(tmp_extract)
                if os.path.exists(os.path.join(tmp_extract, "bin", "mongod")):
                    src_dir = tmp_extract
                else:
                    subdirs = [
                        os.path.join(tmp_extract, entry)
                        for entry in os.listdir(tmp_extract)
                        if os.path.isdir(os.path.join(tmp_extract, entry))
                    ]
                    matching = [d for d in subdirs if os.path.exists(os.path.join(d, "bin", "mongod"))]
                    assert matching, f"bin/mongod not found after extracting {tarball_path}"
                    src_dir = matching[0]

                os.chmod(src_dir, 0o755)
                bin_dir = os.path.join(src_dir, "bin")
                os.chmod(bin_dir, 0o755)
                for binary in os.listdir(bin_dir):
                    bin_path = os.path.join(bin_dir, binary)
                    if os.path.isfile(bin_path):
                        os.chmod(bin_path, 0o755)

                if os.path.exists(extract_dir):
                    shutil.rmtree(extract_dir)
                os.replace(src_dir, extract_dir)
            finally:
                if os.path.exists(tmp_extract):
                    shutil.rmtree(tmp_extract)
        else:
            Cluster.log(f"Using cached extracted mongod directory: {extract_dir}")

        Cluster._set_current_alt_mongod(extract_name)
        return extract_dir

    @staticmethod
    def prepare_ce_mongod():
        """Ensure matching MongoDB CE binary is downloaded/extracted in /opt/mongodb and active as current."""
        info = Cluster.inspect_base_mongod()
        ver = info["base_version"]
        arch = info["arch"]
        urls = [
            f"https://fastdl.mongodb.org/linux/mongodb-linux-{arch}-rhel93-{ver}.tgz",
            f"https://fastdl.mongodb.org/linux/mongodb-linux-{arch}-rhel90-{ver}.tgz",
        ]
        tarball_name = f"mongodb-linux-{arch}-{ver}.tgz"
        extract_name = f"ce-{ver}-{arch}"
        extract_dir = Cluster._download_and_extract_tarball(urls, tarball_name, extract_name)
        return {
            "version": ver,
            "arch": arch,
            "extract_dir": extract_dir,
            "mongod_path": f"{Cluster.ALT_MONGODB_DIR}/current/bin/mongod",
        }

    @staticmethod
    def prepare_next_major_psmdb():
        """Ensure next major PSMDB binary tarball is downloaded/extracted in /opt/mongodb and active as current."""
        info = Cluster.inspect_base_mongod()
        cur_parsed = pkg_version.parse(info["base_version"])
        if cur_parsed >= pkg_version.parse(Cluster.LATEST_PSMDB):
            return None
        next_major = cur_parsed.major + 1
        next_major_minor = f"{next_major}.0"
        product_id = f"percona-server-mongodb-{next_major_minor}"
        arch = info["arch"]
        os_tag = info["os_tag"]

        def _release_sort_key(rel):
            ver_str = rel.removeprefix("percona-server-mongodb-")
            base, _, rev = ver_str.partition("-")
            return (pkg_version.parse(base), int(rev) if rev.isdigit() else 0)

        # Reuse cached tarball on the shared volume if already downloaded for this target major/arch/OS.
        cache_dir = os.path.join(Cluster.ALT_MONGODB_DIR, "cache")
        cached_pattern = os.path.join(
            cache_dir, f"percona-server-mongodb-{next_major}.0.*-{arch}.{os_tag}-minimal.tar.gz"
        )
        cached_tarballs = glob.glob(cached_pattern)
        if cached_tarballs:
            cached_tarballs.sort(
                key=lambda p: _release_sort_key(os.path.basename(p).removesuffix(f"-{arch}.{os_tag}-minimal.tar.gz"))
            )
            tarball_name = os.path.basename(cached_tarballs[-1])
            extract_name = tarball_name.removesuffix(".tar.gz")
            release = extract_name.removesuffix(f"-{arch}.{os_tag}-minimal")
            extract_dir = Cluster._download_and_extract_tarball([], tarball_name, extract_name)
            return {
                "current_version": info["version"],
                "current_fcv": f"{cur_parsed.major}.{cur_parsed.minor}",
                "target_release": release,
                "target_version": release.removeprefix("percona-server-mongodb-"),
                "target_fcv": next_major_minor,
                "extract_dir": extract_dir,
                "mongod_path": f"{Cluster.ALT_MONGODB_DIR}/current/bin/mongod",
            }

        headers = {"content-type": "application/x-www-form-urlencoded; charset=UTF-8"}
        ver_resp = requests.post(
            Cluster.PERCONA_DOWNLOADS_API,
            data={"action": "percona_downloads", "product_id": product_id},
            headers=headers,
            timeout=30,
        )
        if ver_resp.status_code != 200:
            return None
        ver_payload = ver_resp.json()
        versions = (ver_payload.get("data") or {}).get("versions") or []
        if not ver_payload.get("success") or not versions:
            return None

        latest_release = max(versions, key=_release_sort_key)

        files_resp = requests.post(
            Cluster.PERCONA_DOWNLOADS_API,
            data={
                "action": "percona_downloads",
                "product_id": product_id,
                "version": latest_release,
                "software": "binary",
            },
            headers=headers,
            timeout=30,
        )
        if files_resp.status_code != 200:
            return None
        files_payload = files_resp.json()
        files = (files_payload.get("data") or {}).get("files") or []
        expected_filename = f"{latest_release}-{arch}.{os_tag}-minimal.tar.gz"
        matched = [f for f in files if f.get("filename") == expected_filename]
        if not matched:
            return None

        extract_name = expected_filename.removesuffix(".tar.gz")
        extract_dir = Cluster._download_and_extract_tarball([matched[0]["url"]], expected_filename, extract_name)
        return {
            "current_version": info["version"],
            "current_fcv": f"{cur_parsed.major}.{cur_parsed.minor}",
            "target_release": latest_release,
            "target_version": latest_release.removeprefix("percona-server-mongodb-"),
            "target_fcv": next_major_minor,
            "extract_dir": extract_dir,
            "mongod_path": f"{Cluster.ALT_MONGODB_DIR}/current/bin/mongod",
        }

    @staticmethod
    def _set_mongod_autostart(n, default_autostart, alt_autostart):
        n.check_output(
            f"sed -i 's|^autostart=.*|autostart={str(default_autostart).lower()}|' /etc/supervisord.d/mongod.ini"
        )
        n.check_output(
            f"sed -i 's|^autostart=.*|autostart={str(alt_autostart).lower()}|' /etc/supervisord.d/mongod-alt.ini"
        )

    @staticmethod
    def _switch_mongod(host, stop_program, start_program, default_autostart, alt_autostart, restart_pbm=True):
        n = testinfra.get_host("docker://" + host)
        is_primary = n.check_output("mongo --quiet --eval 'db.hello().isWritablePrimary'").strip() == "true"
        expected_role = "primary" if is_primary else "secondary"
        Cluster.log(
            f"Switching {host} ({expected_role}) from {stop_program} to {start_program} (restart_pbm={restart_pbm})"
        )
        n.check_output(f"supervisorctl stop {stop_program}")
        Cluster._set_mongod_autostart(n, default_autostart=default_autostart, alt_autostart=alt_autostart)
        n.check_output(f"supervisorctl start {start_program}")
        if restart_pbm:
            n.check_output("supervisorctl restart pbm-agent")
        time.sleep(5)
        eval_expr = "db.hello().isWritablePrimary" if is_primary else "db.hello().secondary"
        timeout = time.time() + 60
        while True:
            res = n.run(f"mongo --quiet --eval '{eval_expr}'")
            state = res.stdout.strip()
            Cluster.log(f"Waiting for {host} to become {expected_role}: {eval_expr}={state!r}")
            if res.rc == 0 and state == "true":
                break
            if time.time() > timeout:
                assert False, (
                    f"Timeout waiting for {host} to return to {expected_role} state "
                    f"(rc={res.rc}, stdout={state!r}, stderr={res.stderr!r})"
                )
            time.sleep(1)
        Cluster.log(f"Mongodb on {host} is back in {expected_role} state running {start_program}")

    @staticmethod
    def switch_to_alt_mongod(host, restart_pbm=True):
        Cluster._switch_mongod(
            host,
            stop_program="mongod",
            start_program="mongod-alt",
            default_autostart=False,
            alt_autostart=True,
            restart_pbm=restart_pbm,
        )

    @staticmethod
    def switch_to_default_mongod(host, restart_pbm=True):
        Cluster._switch_mongod(
            host,
            stop_program="mongod-alt",
            start_program="mongod",
            default_autostart=True,
            alt_autostart=False,
            restart_pbm=restart_pbm,
        )

    def upgrade_fcv(self, target_fcv):
        Cluster.log(f"Upgrading featureCompatibilityVersion to {target_fcv}")
        client = pymongo.MongoClient(self.connection)
        try:
            result = client.admin.command({"setFeatureCompatibilityVersion": target_fcv, "confirm": True})
            Cluster.log(f"setFeatureCompatibilityVersion result: {result}")
            current = client.admin.command({"getParameter": 1, "featureCompatibilityVersion": 1})
            actual_fcv = current["featureCompatibilityVersion"]["version"]
            assert actual_fcv == target_fcv, f"Expected FCV {target_fcv}, got {actual_fcv}"
            return actual_fcv
        finally:
            client.close()

    def network_interruption(self, delay=120, stop_event=None, loss_percent=100):
        client = docker.from_env()
        if self.layout == "replicaset":
            names = [m["host"] for m in self.config["members"]]
        elif self.layout == "sharded":
            names = [m["host"] for m in self.config["configserver"]["members"]]
            for shard in self.config["shards"]:
                names += [m["host"] for m in shard["members"]]
        else:
            return
        containers = [client.containers.get(n) for n in names]
        try:
            for c in containers:
                cmd = f"tc qdisc add dev eth0 root netem loss {loss_percent}%"
                c.exec_run(cmd, privileged=True)
                Cluster.log(f"Simulating {loss_percent}% network loss for {c.name}")
            elapsed = 0
            while elapsed < delay and (not stop_event or not stop_event.is_set()):
                time.sleep(1)
                elapsed += 1
            if stop_event and stop_event.is_set():
                Cluster.log("Network interruption stopped early due to stop signal")
        finally:
            for c in containers:
                c.exec_run("tc qdisc del dev eth0 root netem", privileged=True)
                Cluster.log(f"Restored network connectivity for {c.name}")

    def setup_azurite(self):
        connect_str = "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite:10000/devstoreaccount1;"
        blob_service_client = BlobServiceClient.from_connection_string(connect_str)
        container_name = "test-container"
        try:
            blob_service_client.create_container(container_name)
            Cluster.log(f"Container '{container_name}' created successfully.")
        except ResourceExistsError:
            Cluster.log(f"Container '{container_name}' already exists.")
