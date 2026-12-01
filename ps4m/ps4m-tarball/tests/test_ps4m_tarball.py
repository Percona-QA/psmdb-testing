import os

import pytest
import testinfra.utils.ansible_runner

testinfra_hosts = testinfra.utils.ansible_runner.AnsibleRunner(
    os.environ['MOLECULE_INVENTORY_FILE']).get_hosts('all')

RESMOKE_SUITE = 'mongot_community_fixture_e2e_single_node'
# The suite is run in groups (one resmoke run each), so that every group is reported as
# its own test, the way psmdb-tarball reports its jstests and suites. The groups are the
# suite's selector roots split by directory: (directory, find arguments). resmoke does not
# expand globs in test paths, so the files are listed on the host with find.
JSTESTS_DIR = 'jstests/with_mongot'
JSTEST_GROUPS = {
    'e2e': (f'{JSTESTS_DIR}/e2e', "-maxdepth 1 -name '*.js'"),
    'e2e_explain_execution_stats': (f'{JSTESTS_DIR}/e2e/explain_execution_stats', "-name '*.js'"),
    'e2e_hybridSearch': (f'{JSTESTS_DIR}/e2e/hybridSearch', "-name '*.js'"),
    'e2e_metadata': (f'{JSTESTS_DIR}/e2e/metadata', "-name '*.js'"),
    'e2e_search': (f'{JSTESTS_DIR}/e2e/search', "-name '*.js'"),
    'e2e_vector_search': (f'{JSTESTS_DIR}/e2e/vector_search', "-name '*.js'"),
    'e2e_views': (f'{JSTESTS_DIR}/e2e/views', "-name '*.js'"),
    'e2e_infrastructure_tests': (f'{JSTESTS_DIR}/e2e_infrastructure_tests', "-maxdepth 1 -name '*.js'"),
    'e2e_lib': (f'{JSTESTS_DIR}/e2e_lib', "-maxdepth 1 -name '*_test.js'"),
}
# excluded by the suite itself (needs sharding), not run by any group
SUITE_EXCLUDED_DIRS = (f'{JSTESTS_DIR}/e2e/sharding_no_passthrough/',)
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
# A resmoke run prints the whole suite config and every test path, thousands of lines.
# Only its summary of failed tests goes into the assertion message (and so into the
# junit report), cut to these limits.
SUMMARY_MAX_LINES = 150
SUMMARY_MAX_LINE_LENGTH = 400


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


def resmoke_failure_summary(output):
    """The part of resmoke output that says which jstests failed and why.

    resmoke ends a suite with "N test(s) ran in ... (X succeeded, ... Y failed ...)" followed
    by the failed tests with their exit codes and extracted exceptions. Falls back to the
    end of the output when that summary is not there (e.g. resmoke itself failed)."""
    lines = output.splitlines()
    start = max((i for i, line in enumerate(lines) if 'test(s) ran in' in line), default=None)
    excerpt = lines[start:] if start is not None else lines[-SUMMARY_MAX_LINES:]
    cut = [line if len(line) <= SUMMARY_MAX_LINE_LENGTH else line[:SUMMARY_MAX_LINE_LENGTH] + '...'
           for line in excerpt[:SUMMARY_MAX_LINES]]
    if len(excerpt) > SUMMARY_MAX_LINES:
        cut.append(f'... {len(excerpt) - SUMMARY_MAX_LINES} more lines')
    return '\n'.join(cut)


def find_jstests(host, directory, find_args):
    with host.sudo():
        result = host.run(f'cd /percona-server-mongodb && find {directory} {find_args} | sort')
    assert result.rc == 0, result.stderr
    return result.stdout.split()


def test_jstest_groups_cover_suite(host):
    """Fail when the PSMDB sources have a mongot jstest that no group runs (e.g. a new
    directory), so that the split into groups can not silently skip tests."""
    in_groups = set()
    for directory, find_args in JSTEST_GROUPS.values():
        in_groups.update(find_jstests(host, directory, find_args))
    in_suite = set()
    # the same roots as in the suite: everything under e2e, plus the two flat directories
    in_suite.update(find_jstests(host, f'{JSTESTS_DIR}/e2e', "-name '*.js'"))
    in_suite.update(find_jstests(host, f'{JSTESTS_DIR}/e2e_infrastructure_tests', "-maxdepth 1 -name '*.js'"))
    in_suite.update(find_jstests(host, f'{JSTESTS_DIR}/e2e_lib', "-maxdepth 1 -name '*_test.js'"))
    in_suite = {path for path in in_suite if not path.startswith(SUITE_EXCLUDED_DIRS)}
    uncovered = sorted(in_suite - in_groups)
    assert not uncovered, f'jstests not run by any group in JSTEST_GROUPS: {uncovered}'


@pytest.mark.parametrize('group', JSTEST_GROUPS)
def test_mongot_community_fixture_e2e_single_node(host, group):
    directory, find_args = JSTEST_GROUPS[group]
    tests = find_jstests(host, directory, find_args)
    if not tests:
        # without test paths resmoke would run the whole suite
        pytest.skip(f'no jstests in {directory} in these PSMDB sources')
    # explicit test paths replace the suite's selector, --skipExcludedTests drops the
    # tests the suite itself excludes (exclude_files and requires_sharding) from them
    cmd = (
        "cd /percona-server-mongodb && "
        f"{MONGOT_ENV} /opt/venv/bin/python buildscripts/resmoke.py run "
        f"--suite {RESMOKE_SUITE} --installDir {INSTALL_DIR} --continueOnFailure "
        f"--skipExcludedTests {' '.join(tests)}"
    )
    with host.sudo():
        result = host.run(cmd)
    # `assert result.rc` would make pytest print the whole CommandResult, stdout included
    rc = result.rc
    assert rc == 0, (f'resmoke exited with {rc} for {group} ({len(tests)} jstests):\n'
                     f'{resmoke_failure_summary(result.stdout + result.stderr)}')
