import os

import testinfra.utils.ansible_runner

testinfra_hosts = testinfra.utils.ansible_runner.AnsibleRunner(
    os.environ['MOLECULE_INVENTORY_FILE']).get_hosts('all')

RESMOKE_SUITE = 'mongot_community_fixture_e2e_single_node'
INSTALL_DIR = '/usr/bin'
BUNDLE_DIR = f'{INSTALL_DIR}/mongot-community'
MONGOT_BIN = f'{BUNDLE_DIR}/mongot'
BUNDLE_FILES = (
    'VERSION.txt',
    'config.default.yml',
    'bin/jdk/bin/java',
    'bin/mongot_community_deploy.jar',
)
EMBEDDING_CATALOG = 'embedding-service-configs.yml'
SBOM_GLOB = 'percona-search-mongodb-*.cdx.json'
# bc-fips extracts its JNI probe into java.io.tmpdir and dlopens it, which fails on a
# noexec /tmp (RHEL 8+). The JVM ignores TMPDIR for that property, so it is set through
# JAVA_TOOL_OPTIONS, which any JVM picks up: both the direct --version call and the
# mongot processes resmoke spawns with an inherited environment. A launcher that passes
# -Djava.io.tmpdir itself (1.70.4+) overrides this on the command line.
MONGOT_TMPDIR = '/var/lib/mongot/tmp'
MONGOT_ENV = f'JAVA_TOOL_OPTIONS=-Djava.io.tmpdir={MONGOT_TMPDIR}'


def test_mongot_bundle_layout(host):
    with host.sudo():
        binary = host.file(MONGOT_BIN)
        assert binary.exists, f'{MONGOT_BIN} is missing'
        assert binary.mode & 0o111, oct(binary.mode)
        for name in BUNDLE_FILES:
            assert host.file(f'{BUNDLE_DIR}/{name}').exists, name
        if EMBEDDING_CATALOG in binary.content_string:
            assert host.file(f'{BUNDLE_DIR}/{EMBEDDING_CATALOG}').exists

def test_mongot_version(host):
    with host.sudo():
        version_file = host.file(f'{BUNDLE_DIR}/VERSION.txt')
        expected = version_file.content_string.split()[-1]
        result = host.run(f'{MONGOT_ENV} {MONGOT_BIN} --version')
        assert result.rc == 0, result.stderr
        assert expected in result.stdout, result.stdout


def test_mongot_sbom(host):
    """Verify SBOM exists in the tarball and passes format validation and vulnerability scan"""
    with host.sudo():
        # the bundle carries percona-search-mongodb-<version>.cdx.json at its root
        found = host.run(f'ls {BUNDLE_DIR}/{SBOM_GLOB}')
        assert found.rc == 0, (
            f'SBOM {SBOM_GLOB} not found in tarball: {host.run(f"ls {BUNDLE_DIR}").stdout}')
        sbom_files = found.stdout.split()
        assert len(sbom_files) == 1, f'expected exactly one SBOM in tarball, got {sbom_files}'
        sbom_path = sbom_files[0]

        trivy_result = host.run(
            f'trivy sbom --severity HIGH,CRITICAL --ignore-unfixed --exit-code 1 {sbom_path}')
        assert trivy_result.rc == 0, (
            f'trivy sbom scan found HIGH/CRITICAL vulnerabilities:\n'
            f'{trivy_result.stdout}\n{trivy_result.stderr}')

        cdx_cmd = 'DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=1 /usr/local/bin/cyclonedx'
        cdx_result = host.run(
            f'{cdx_cmd} validate --input-file {sbom_path} --input-format json --input-version v1_6')
        assert cdx_result.rc == 0, (
            f'CycloneDX 1.6 schema validation failed: {cdx_result.stdout}\n{cdx_result.stderr}')


def test_mongot_community_fixture_e2e_single_node(host):
    cmd = (
        "cd /percona-server-mongodb && "
        f"{MONGOT_ENV} /opt/venv/bin/python buildscripts/resmoke.py run "
        f"--suite {RESMOKE_SUITE} --installDir {INSTALL_DIR} --continueOnFailure"
    )
    with host.sudo():
        result = host.run(cmd)
        print(result.stderr)
    assert result.rc == 0, result.stdout
