import os
import re

import pytest
import requests
from packaging import version

PSMDB_VER = os.environ.get("PSMDB_VERSION")
MAJ_VER = PSMDB_VER.split("-")[0]
FCV_VER = MAJ_VER.split(".")[0] + "." + MAJ_VER.split(".")[1]
if version.parse(PSMDB_VER) > version.parse("9.0.0"):
    SOFTWARE_FILES = ['bookworm','trixie','binary','redhat/9','redhat/8','redhat/10','source','jammy','noble','resolute','redhat/2023']
elif version.parse(PSMDB_VER) > version.parse("8.0.0") and version.parse(PSMDB_VER) < version.parse("9.0.0"):
    SOFTWARE_FILES = ['bookworm','binary','redhat/9','redhat/8','source','jammy','noble','redhat/2023']
    if version.parse(PSMDB_VER) < version.parse("8.3.0"):
        SOFTWARE_FILES += ['trixie','redhat/10']
elif version.parse(PSMDB_VER) > version.parse("7.0.0") and version.parse(PSMDB_VER) < version.parse("8.0.0"):
    SOFTWARE_FILES = ['bookworm','binary','redhat/9','redhat/8','source','jammy','redhat/2023']
    if version.parse(MAJ_VER) < version.parse("7.0.43"):
        SOFTWARE_FILES.append('bullseye')
elif version.parse(PSMDB_VER) > version.parse("6.0.0") and version.parse(PSMDB_VER) < version.parse("7.0.0"):
    SOFTWARE_FILES = ['bullseye','binary','redhat/9','redhat/8','source','jammy','redhat/2023']
    if (MAJ_VER.startswith("5") and version.parse(MAJ_VER) > version.parse("5.0.27")):
       SOFTWARE_FILES.append('noble')
    if (MAJ_VER.startswith("6") and version.parse(MAJ_VER) > version.parse("6.0.15")):
       SOFTWARE_FILES.append('noble')
    if (MAJ_VER.startswith("7") and version.parse(MAJ_VER) > version.parse("7.0.12")):
       SOFTWARE_FILES.append('noble')
else:
    SOFTWARE_FILES = ['bullseye','binary','redhat/8','source','jammy']

PRODUCT_ID = 'percona-server-mongodb-' + FCV_VER
DOWNLOADS_API_URL = "https://www.percona.com/wp-admin/admin-ajax.php"

TESTING_BRANCH = os.environ.get("TESTING_BRANCH", "main")
TARBALL_OS = {'redhat/10': 'ol10', 'redhat/9': 'ol9', 'redhat/8': 'ol8', 'redhat/7': 'ol7', 'redhat/2023': 'ol2023'}

def get_tools_ver():
    url = "https://raw.githubusercontent.com/Percona-QA/psmdb-testing/" + TESTING_BRANCH + "/MONGO_TOOLS_VERSION"
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    return r.text.rstrip()

TARBALL_FILES = [TARBALL_OS.get(name, name) for name in SOFTWARE_FILES if name not in ['source', 'binary']]
MONGO_TOOLS_VER = get_tools_ver()

def get_package_tuples():
    list = []
    psmdb_version = 'percona-server-mongodb-' + PSMDB_VER
    for software_files in SOFTWARE_FILES:
        data = {
            'action': 'percona_downloads',
            'product_id': PRODUCT_ID,
            'version': psmdb_version,
            'software': software_files,
        }
        req = requests.post(
            DOWNLOADS_API_URL,
            data=data,
            headers={"content-type": "application/x-www-form-urlencoded; charset=UTF-8"},
        )
        assert req.status_code == 200, software_files
        payload = req.json()
        assert payload.get('success') is True, software_files
        files = payload.get('data', {}).get('files', []) or []
        assert len(files) > 0, software_files
        if software_files == 'binary':
            if (MAJ_VER.startswith("5") and version.parse(MAJ_VER) > version.parse("5.0.27")) or \
               (MAJ_VER.startswith("6") and version.parse(MAJ_VER) > version.parse("6.0.15")) or \
               (MAJ_VER.startswith("7") and version.parse(MAJ_VER) > version.parse("7.0.12")) or \
               (MAJ_VER.startswith("8") and version.parse(MAJ_VER) > version.parse("8.0.0")) or \
               (MAJ_VER.startswith("9") and version.parse(MAJ_VER) > version.parse("9.0.0")) :
                for os in TARBALL_FILES:
                  assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64." + os + "-minimal.tar.gz" in req.text
                  assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64." + os + "-minimal.tar.gz.sha256sum" in req.text
                  assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64." + os + ".tar.gz" in req.text
                  assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64." + os + ".tar.gz.sha256sum" in req.text
            else:
                assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64.glibc2.17-minimal.tar.gz" in req.text
                assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64.glibc2.17-minimal.tar.gz.sha256sum" in req.text
                assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64.glibc2.35-minimal.tar.gz" in req.text
                assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64.glibc2.35-minimal.tar.gz.sha256sum" in req.text
                assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64.glibc2.17.tar.gz" in req.text
                assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64.glibc2.17.tar.gz.sha256sum" in req.text
                assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64.glibc2.35.tar.gz" in req.text
                assert "percona-server-mongodb-" + PSMDB_VER + "-x86_64.glibc2.35.tar.gz.sha256sum" in req.text
            for suffix in TARBALL_FILES:
                tools_tarball = r"percona-server-mongodb-tools-" + re.escape(MONGO_TOOLS_VER) + r"-\d+-x86_64\." + re.escape(suffix) + r"\.tar\.gz"
                assert re.search(tools_tarball + r"(?!\.)", req.text), suffix
                assert re.search(tools_tarball + r"\.sha256sum", req.text), suffix
        elif software_files == 'source':
            assert "percona-server-mongodb-" + PSMDB_VER + ".tar.gz" in req.text
        else:
            assert "percona-server-mongodb-" + PSMDB_VER + "." in req.text or "percona-server-mongodb_" + PSMDB_VER + "." in req.text
            assert "percona-server-mongodb-server-" + PSMDB_VER in req.text or "percona-server-mongodb-server_" + PSMDB_VER in req.text
            assert "percona-server-mongodb-mongos-" + PSMDB_VER in req.text or "percona-server-mongodb-mongos_" + PSMDB_VER in req.text
            assert "percona-server-mongodb-tools-" + MONGO_TOOLS_VER in req.text or "percona-server-mongodb-tools_" + MONGO_TOOLS_VER in req.text
            assert "percona-telemetry-agent" in req.text
            assert "dbg" in req.text or "debug" in req.text
            if version.parse(PSMDB_VER) > version.parse("6.0.0"):
                assert "mongosh" in req.text
            else:
                assert "percona-server-mongodb-shell-" + PSMDB_VER in req.text or "percona-server-mongodb-shell_" + PSMDB_VER in req.text
        for file in files:
            list.append( (software_files,file['filename'],file['url']) )
    return list

LIST_OF_PACKAGES = get_package_tuples()

@pytest.mark.parametrize(('software_files','filename','link'),LIST_OF_PACKAGES)
def test_packages_site(software_files,filename,link):
    print('\nTesting ' + software_files + ', file: ' + filename)
    print(link)
    req = requests.head(link, allow_redirects=True)
    if re.search(r'percona-telemetry-agent.*\.diff\.gz', link):
        return
    assert req.status_code == 200, link
    if re.search(r'telemetry-enhanced\.json$', link):
        return
    assert int(req.headers['content-length']) > 0, link
