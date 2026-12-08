import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import tempfile
from textwrap import dedent
import unittest
from unittest.mock import call, patch

from affected_lanes import BOOT


WORKFLOW = (Path(__file__).resolve().parents[2] / '.github/workflows/ci.yml').read_text()


def job_block(job):
    return re.search(rf'(?ms)^  {job}:\n(.*?)(?=^  [\w-]+:|\Z)', WORKFLOW)[1]


def job_steps(job):
    # Read the affected jobs' inline steps without adding a YAML dependency to workflow-lint.
    return re.split(r'(?m)^      - ', job_block(job))[1:]


def shared_cache_key():
    fingerprint = next(step for step in job_steps('changes') if 'id: cache-key' in step)
    return setting(fingerprint, 'M2_SHARED_KEY')


def setting(step, name):
    return re.search(rf'(?m)^\s*{name}: (.+)$', step)[1]


class SpringCacheWorkflowTest(unittest.TestCase):
    def test_main_warmers_queue_by_exact_shared_restore_key(self):
        guard = "github.event_name == 'push' && github.ref == 'refs/heads/main'"
        key_output = '${{ needs.changes.outputs.m2_shared_key }}'
        fingerprint = next(step for step in job_steps('changes') if 'id: cache-key' in step)
        self.assertIn('m2_shared_key: ${{ steps.cache-key.outputs.key }}', job_block('changes'))
        self.assertEqual(setting(fingerprint, 'if'), guard)
        self.assertEqual(setting(fingerprint, 'run'), 'echo "key=$M2_SHARED_KEY" >> "$GITHUB_OUTPUT"')
        self.assertIn("'infra/ci/warm_spring_models.py'", shared_cache_key())

        warmer = job_block('cache-warm')
        self.assertEqual(setting(warmer, 'if'), guard +
                         " && !cancelled() && needs.changes.outputs.m2_shared_key != ''")
        self.assertEqual(setting(warmer, 'needs'), 'changes')
        self.assertEqual(setting(warmer, 'group'), 'cache-warm-' + key_output)
        self.assertEqual(setting(warmer, 'cancel-in-progress'), 'false')
        self.assertEqual(setting(warmer, 'queue'), 'max')
        self.assertEqual(len(re.findall(r'(?m)^\s*queue:', WORKFLOW)), 1)
        self.assertNotIn('cache-warm', setting(job_block('ci-required'), 'needs'))

        steps = job_steps('cache-warm')
        restore, = [step for step in steps if step.startswith('uses: actions/cache/restore')]
        purge = next(step for step in steps if 'name: Keep Ratchet artifacts out' in step)
        save, = [step for step in steps if step.startswith('uses: actions/cache/save')]
        self.assertEqual(setting(restore, 'key'), key_output)
        self.assertEqual(setting(save, 'key'), '${{ steps.m2.outputs.cache-primary-key }}')
        self.assertEqual(setting(purge, 'if'), "steps.m2.outputs.cache-hit != 'true'")
        self.assertEqual(setting(save, 'if'), setting(purge, 'if'))
        self.assertLess(steps.index(purge), steps.index(save))

    def test_shared_fallback_runs_after_same_boot_cache_misses(self):
        warmer = next(s for s in job_steps('cache-warm') if s.startswith('uses: actions/cache/restore'))
        for lane in ('consumer', 'runtime', 'micrometer'):
            with self.subTest(lane=lane):
                steps = job_steps('spring-boot-' + lane)
                restores = [s for s in steps if 'uses: actions/cache/restore' in s]
                self.assertEqual(len(restores), 3)
                primary, shared = restores[:2] if lane == 'consumer' else restores[1:]
                # Each prefix must pin the requested Boot BOM.
                prefix = 'm2-spring-boot-' + lane + '-${{ runner.os }}-${{ matrix.boot }}-'
                expected = [prefix]
                if lane == 'micrometer':
                    # Boot 4 JVM lookups can find original JVM keys or keys from
                    # the Java 17-warmed publisher. Keep the broad fallback for Boot 3 only.
                    expected = [
                        "${{ startsWith(matrix.boot, '4.') && format('m2-spring-boot-micrometer-{0}-{1}-jvm-{2}', "
                        "runner.os, matrix.boot, hashFiles('**/pom.xml')) || '' }}",
                        "${{ startsWith(matrix.boot, '4.') && "
                        "format('m2-spring-boot-micrometer-{0}-{1}-java17-native-v1-', runner.os, matrix.boot) || '' }}",
                        prefix + '${{ matrix.mode }}-',
                        "${{ !startsWith(matrix.boot, '4.') && "
                        "format('m2-spring-boot-micrometer-{0}-{1}-', runner.os, matrix.boot) || '' }}",
                    ]
                    self.assertEqual(setting(primary, 'key'),
                                     prefix + "${{ startsWith(matrix.boot, '4.') && 'java17-native-v1' || matrix.mode }}-"
                                     "${{ hashFiles('**/pom.xml') }}")
                prefixes = re.findall(r'(?m)^ {12}(\S.*)$', primary.split('restore-keys: |')[1])
                self.assertEqual(prefixes, expected)
                shared_miss = "steps.m2.outputs.cache-matched-key == ''"
                shared_match = "steps.shared-m2.outputs.cache-matched-key != ''"
                exact_hit = "steps.exact-shared-m2.outputs.cache-hit == 'true'"
                exact_miss = "steps.exact-shared-m2.outputs.cache-hit != 'true'"
                micrometer_boot_35 = "startsWith(matrix.boot, '3.5.') && matrix.mode == 'jvm'"
                if lane == 'runtime':
                    shared_miss = exact_miss + ' && ' + shared_miss
                    shared_match = exact_hit + ' || ' + shared_match
                elif lane == 'micrometer':
                    shared_miss += f' && !({micrometer_boot_35})'
                    shared_match = "steps.preferred-shared-m2.outputs.cache-matched-key != '' || " + shared_match
                self.assertEqual(setting(shared, 'if'), shared_miss)
                self.assertEqual(setting(shared, 'path'), setting(warmer, 'path'))
                self.assertEqual(setting(shared, 'key'), shared_cache_key())
                self.assertEqual(setting(shared, 'restore-keys'), 'm2-shared-')
                move = next(s for s in steps if s.startswith('name: Seed the lane'))
                self.assertEqual(setting(move, 'if'), shared_match)
                save, = [s for s in steps if s.startswith('uses: actions/cache/save')]
                self.assertEqual(setting(save, 'path'), setting(primary, 'path'))
                self.assertEqual(setting(save, 'key'), '${{ steps.m2.outputs.cache-primary-key }}')
                cleanup = next(s for s in steps if s.startswith('name: Keep Ratchet artifacts out'))
                self.assertEqual(setting(save, 'if'), setting(cleanup, 'if'))
                writer_guard = ("github.event_name == 'push' && github.ref == 'refs/heads/main' && "
                                "steps.m2.outputs.cache-hit != 'true'")
                if lane == 'consumer':
                    writer_guard += (" && matrix.store == 'postgresql' && matrix.java == 21"
                                     " && matrix.provider == 'default'")
                    formatter = next(s for s in steps if s.startswith('name: Warm Spring consumer formatting'))
                    self.assertEqual(setting(formatter, 'if'), writer_guard)
                    purge = next(s for s in steps if s.startswith('name: Remove cached Ratchet artifacts'))
                    stage = next(s for s in steps if s.startswith('name: Stage Spring Boot artifacts'))
                    verify = next(s for s in steps if s.startswith('name: Verify independent Boot consumer'))
                    last_resort = restores[2]
                    self.assertEqual(setting(last_resort, 'if'), "steps.m2.outputs.cache-matched-key == '' && "
                                     "steps.shared-m2.outputs.cache-matched-key == ''")
                    self.assertEqual(setting(last_resort, 'key'), '${{ steps.m2.outputs.cache-primary-key }}')
                    self.assertEqual(setting(last_resort, 'restore-keys'), 'm2-spring-boot-consumer-${{ runner.os }}-')
                    self.assertEqual(setting(last_resort, 'path'), setting(primary, 'path'))
                    expected_order = (primary, shared, move, last_resort, purge, stage, formatter, verify, cleanup, save)
                    order = [steps.index(s) for s in expected_order]
                    self.assertEqual(order, sorted(order))
                elif lane == 'runtime':
                    boot_35 = "startsWith(matrix.boot, '3.5.')"
                    writer_guard += ' && !' + boot_35
                    exact = restores[0]
                    clear = next(s for s in steps if s.startswith('name: Clear a nonexact shared restore'))
                    purge = next(s for s in steps if s.startswith('name: Remove cached Ratchet artifacts'))
                    stage = next(s for s in steps if s.startswith('name: Stage current Spring artifacts'))
                    verify = next(s for s in steps if s.startswith('name: Verify Spring runtime failure scenarios'))
                    self.assertEqual(setting(exact, 'key'), shared_cache_key())
                    self.assertEqual(setting(exact, 'path'), setting(shared, 'path'))
                    self.assertNotIn('restore-keys:', exact)
                    self.assertEqual(setting(exact, 'if'), boot_35)
                    self.assertEqual(setting(clear, 'if'), boot_35 + ' && ' + exact_miss)
                    self.assertEqual(setting(primary, 'if'), exact_miss)
                    self.assertEqual(setting(primary, 'key'), prefix + "${{ hashFiles('**/pom.xml') }}")
                    order = [steps.index(s) for s in (exact, clear, primary, shared, move, purge, stage, verify,
                                                      cleanup, save)]
                    self.assertEqual(order, sorted(order))
                elif lane == 'micrometer':
                    warm_guard = writer_guard + " && startsWith(matrix.boot, '4.') && matrix.mode == 'native'"
                    writer_guard += " && (!startsWith(matrix.boot, '4.') || matrix.mode == 'native')"
                    writer_guard += f' && !({micrometer_boot_35})'
                    preferred = restores[0]
                    self.assertEqual(setting(preferred, 'if'), micrometer_boot_35)
                    self.assertEqual(setting(preferred, 'path'), setting(shared, 'path'))
                    self.assertEqual(setting(preferred, 'key'), setting(shared, 'key'))
                    self.assertEqual(setting(preferred, 'restore-keys'), 'm2-shared-')
                    self.assertEqual(setting(primary, 'if'), "steps.preferred-shared-m2.outputs.cache-matched-key == ''")
                    self.assertEqual(setting(primary, 'path'), '${{ runner.temp }}/ratchet-micrometer-repository')
                    purge = next(s for s in steps if s.startswith('name: Remove cached Ratchet artifacts'))
                    stage = next(s for s in steps if s.startswith('name: Stage current Spring and Micrometer artifacts'))
                    verify = next(s for s in steps if s.startswith('name: Verify Micrometer scenario'))
                    setup = next(s for s in steps if s.startswith('uses: actions/setup-java')
                                 and setting(s, 'if') == warm_guard)
                    formatter = next(s for s in steps if s.startswith('name: Warm Micrometer consumer formatting'))
                    self.assertEqual(setting(setup, 'java-version'), "'17'")
                    self.assertEqual(setting(setup, 'distribution'), "'temurin'")
                    self.assertEqual(setting(formatter, 'if'), warm_guard)
                    self.assertIn('-Dspring-boot.version=${{ matrix.boot }} -Dstore=postgresql', formatter)
                    self.assertIn('-pl :sql-consumer -am -Pmicrometer spotless:check', formatter)
                    self.assertIn('-Dmaven.repo.local="$RUNNER_TEMP/ratchet-micrometer-repository"', formatter)
                    order = [steps.index(s) for s in (preferred, primary, shared, move, purge, stage, verify,
                                                      setup, formatter, cleanup, save)]
                    self.assertEqual(order, sorted(order))
                self.assertEqual(setting(save, 'if'), writer_guard)

    def test_runtime_discards_nonexact_shared_files_without_touching_other_maven_paths(self):
        steps = job_steps('spring-boot-runtime')
        clear = next(s for s in steps if s.startswith('name: Clear a nonexact shared restore'))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            m2 = root / '.m2'
            active = m2 / 'repository'
            active.mkdir(parents=True)
            (active / 'partial-restore').touch()
            (m2 / 'settings.xml').touch()
            dedicated = root / 'ratchet-runtime-repository'
            dedicated.mkdir()
            cmd = setting(clear, 'run')
            for _ in range(2):  # A failed extraction can leave files or an empty path.
                subprocess.run(['bash', '-eu', '-c', cmd], check=True, env={**os.environ, 'HOME': str(root)})
                self.assertFalse(active.exists())
                self.assertTrue((m2 / 'settings.xml').is_file())
                self.assertTrue(dedicated.is_dir())

    def test_chaos_uses_one_sql_cache_and_retains_shared_fallback(self):
        steps = job_steps('chaos')
        stage_java, run_java = [step for step in steps if step.startswith('uses: actions/setup-java')]
        primary, shared = [step for step in steps if step.startswith('uses: actions/cache/restore')]
        warmer = next(step for step in job_steps('cache-warm')
                      if step.startswith('uses: actions/cache/restore'))
        prefix = 'm2-chaos-sql-v1-${{ runner.os }}-${{ env.CHAOS_BOOT_VERSION }}-'
        self.assertIn("CHAOS_BOOT_VERSION: '3.5.16'", job_block('chaos'))
        self.assertIn('store: [postgresql, mysql]', job_block('chaos'))
        self.assertEqual(setting(primary, 'key'),
                         prefix + "${{ hashFiles('**/pom.xml', 'infra/ci/warm-chaos-cache.sh') }}")
        self.assertEqual(setting(primary, 'restore-keys'), prefix)
        self.assertEqual(setting(shared, 'if'), "steps.m2.outputs.cache-matched-key == ''")
        self.assertEqual(setting(shared, 'path'), setting(warmer, 'path'))
        self.assertEqual(setting(shared, 'key'), shared_cache_key())
        self.assertEqual(setting(shared, 'restore-keys'), 'm2-shared-')

        seed = next(step for step in steps if step.startswith('name: Seed the lane'))
        cleanup = next(step for step in steps if step.startswith('name: Remove cached Ratchet artifacts'))
        stage = next(step for step in steps if step.startswith('name: Stage current Spring artifacts'))
        verify = next(step for step in steps if step.startswith('name: Verify chaos scenarios'))
        warm = next(step for step in steps
                    if step.startswith('name: Verify the SQL chaos cache offline before saving'))
        prune = next(step for step in steps if step.startswith('name: Keep Ratchet artifacts out'))
        save, = [step for step in steps if step.startswith('uses: actions/cache/save')]
        order = [steps.index(step)
                 for step in (stage_java, primary, shared, seed, cleanup, stage,
                              run_java, verify, warm, prune, save)]
        self.assertEqual(order, sorted(order))
        self.assertEqual(setting(stage_java, 'id'), 'stage-java')
        self.assertEqual(setting(stage_java, 'java-version'), "'17'")
        self.assertEqual(setting(run_java, 'java-version'), "'21'")
        self.assertEqual(setting(seed, 'if'), "steps.shared-m2.outputs.cache-matched-key != ''")
        self.assertIn("-Pchaos -Dstore=${{ matrix.store }} -Dspring-boot.version=\"$CHAOS_BOOT_VERSION\"", verify)
        self.assertIn("'-Dit.test=*ChaosIT'", verify)
        self.assertNotIn('if:', verify)
        self.assertEqual(setting(warm, 'run'), 'bash infra/ci/warm-chaos-cache.sh')
        self.assertEqual(setting(warm, 'CHAOS_STAGE_JAVA_HOME'), '${{ steps.stage-java.outputs.path }}')
        writer_guard = ("success() && github.event_name == 'push' && github.ref == 'refs/heads/main' && "
                        "matrix.store == 'postgresql' && "
                        "steps.m2.outputs.cache-hit != 'true'")
        self.assertEqual(setting(warm, 'if'), writer_guard)
        self.assertEqual(setting(prune, 'if'), writer_guard)
        self.assertEqual(setting(save, 'if'), writer_guard)
        self.assertEqual(setting(save, 'path'), setting(primary, 'path'))
        self.assertEqual(setting(save, 'key'), '${{ steps.m2.outputs.cache-primary-key }}')

    def test_chaos_publisher_rebuilds_and_probes_both_sql_backends_offline(self):
        result, calls = self.run_chaos_warmer('passing')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([(phase, store, offline) for phase, store, offline, _, _ in calls], [
            ('stage', 'mysql', False), ('probe', 'mysql', False),
            ('stage', 'mysql', True), ('probe', 'mysql', True),
            ('stage', 'postgresql', True), ('probe', 'postgresql', True),
        ])
        for phase, store, _, java, args in calls:
            with self.subTest(phase=phase, store=store):
                if phase == 'stage':
                    self.assertEqual(java, 'selected-java17')
                    self.assertIn(f':ratchet-spring-boot-starter,:ratchet-store-{store}', args)
                    self.assertIn('-Pgithub', args)
                    self.assertIn('install', args)
                else:
                    self.assertEqual(java, 'java21')
                    self.assertIn('-Dspring-boot.version=3.5.16', args)
                    self.assertIn('-Pchaos', args)
                    self.assertIn('verify', args)
                    self.assertIn('-Dit.test=RatchetPersistenceMetadataTest#metadataViewUsesItsOwnIdentity', args)
                self.assertIn('clean', args)

    def test_chaos_publisher_requires_actual_passing_failsafe_result(self):
        for report in ('missing', 'empty', 'failed', 'wrong-method'):
            with self.subTest(report=report):
                result, calls = self.run_chaos_warmer(report)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(calls[-1][:3], ['probe', 'postgresql', True])

    def run_chaos_warmer(self, report):
        helper = Path(__file__).with_name('warm-chaos-cache.sh').resolve()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository = root / 'ratchet-chaos-repository'
            project = repository / 'run/ratchet'
            project.mkdir(parents=True)
            (project / 'stale').touch()
            (repository / 'third-party').touch()
            maven = root / 'mvn'
            maven.write_text(dedent('''\
                #!/usr/bin/env python3
                import json
                import os
                from pathlib import Path
                import sys

                args = sys.argv[1:]
                root = Path(os.environ['RUNNER_TEMP'])
                repository = root / 'ratchet-chaos-repository'
                assert f'-Dmaven.repo.local={repository}' in args
                assert (repository / 'third-party').is_file()
                project = repository / 'run/ratchet'
                stage = 'install' in args
                selector = ':ratchet-store-' if stage else '-Dstore='
                store = next(arg.split(selector)[1] for arg in args if selector in arg)
                with (root / 'calls.jsonl').open('a') as log:
                    log.write(json.dumps([
                        'stage' if stage else 'probe', store, '-o' in args,
                        Path(os.environ['JAVA_HOME']).name, args,
                    ]) + '\\n')
                if stage:
                    assert not project.exists(), 'project artifacts were not pruned before staging'
                    project.mkdir(parents=True)
                    (project / store).touch()
                    sys.exit()
                assert (project / store).is_file(), 'backend was not staged'
                report = Path('integrations/ratchet-spring-boot/consumer-tests/sql/target/'
                              'failsafe-reports/TEST-run.ratchet.spring.boot.autoconfigure.jpa.'
                              'RatchetPersistenceMetadataTest.xml')
                report.parent.mkdir(parents=True, exist_ok=True)
                report.unlink(missing_ok=True)  # Model the clean lifecycle before the probe.
                outcome = os.environ['PROBE_REPORT'] if store == 'postgresql' else 'passing'
                if outcome != 'missing':
                    tests = 0 if outcome == 'empty' else 1
                    failures = 1 if outcome == 'failed' else 0
                    method = 'wrongMethod' if outcome == 'wrong-method' else 'metadataViewUsesItsOwnIdentity'
                    report.write_text(
                        f'<testsuite tests="{tests}" errors="0" failures="{failures}" skipped="0">'
                        f'<testcase name="{method}"/></testsuite>')
                '''))
            maven.chmod(0o755)
            result = subprocess.run(['bash', str(helper)], check=False, cwd=root, env={
                **os.environ, 'PATH': f'{root}{os.pathsep}{os.environ["PATH"]}',
                'RUNNER_TEMP': str(root), 'JAVA_HOME_17_X64': str(root / 'preinstalled-java17'),
                'CHAOS_STAGE_JAVA_HOME': str(root / 'selected-java17'),
                'JAVA_HOME': str(root / 'java21'), 'CHAOS_BOOT_VERSION': '3.5.16',
                'PROBE_REPORT': report,
            }, capture_output=True, text=True)
            return result, [json.loads(line) for line in (root / 'calls.jsonl').read_text().splitlines()]

    @patch('subprocess.run')
    def test_shared_writer_warms_each_runtime_dependency_graph_and_formatter(self, run):
        steps = job_steps('cache-warm')
        warm = next(s for s in steps if 'run: python3 infra/ci/warm_spring_models.py' in s)
        self.assertEqual(setting(warm, 'if'), "steps.m2.outputs.cache-hit != 'true'")
        setup = next(s for s in steps if s.startswith('uses: actions/setup-java'))
        self.assertIn("java-version: |\n            17\n            21\n", setup)
        stage = next(s for s in steps if s.startswith('name: Resolve full reactor dependencies'))
        prune = next(s for s in steps if s.startswith('name: Keep Ratchet artifacts out'))
        save = next(s for s in steps if s.startswith('uses: actions/cache/save'))
        self.assertIn('run: mvn -B -ntp install', stage)
        order = [steps.index(s) for s in (setup, stage, warm, prune, save)]
        self.assertEqual(order, sorted(order))
        self.assertEqual(setting(stage, 'if'), setting(warm, 'if'))
        verify = next(s for s in job_steps('spring-boot-runtime')
                      if s.startswith('name: Verify Spring runtime failure scenarios'))
        self.assertIn('-Dstore=postgresql', verify)
        self.assertEqual(setting(verify, 'SPRING_BOOT_VERSION'), '${{ matrix.boot }}')
        self.assertIn('if [[ "$SPRING_BOOT_VERSION" == 4.* ]]; then profiles=runtime,runtime-boot4; fi', verify)
        self.assertIn('-Dspring-boot.version="$SPRING_BOOT_VERSION"', verify)
        self.assertIn('-P "$profiles" verify', verify)
        versions = [*BOOT, '4.2.0']
        with patch('affected_lanes.BOOT', versions), patch.dict(
            os.environ, {'JAVA_HOME_17_X64': '/jdk17', 'JAVA_HOME': '/jdk21', 'PATH': '/jdk21/bin'}
        ):
            runpy.run_module('warm_spring_models', run_name='__main__')
            java17 = {**os.environ, 'JAVA_HOME': '/jdk17', 'PATH': '/jdk17/bin:/jdk21/bin'}
            consumer = 'integrations/ratchet-spring-boot/consumer-tests'
            formatter = ['mvn', '-B', '-ntp', '-N', '-f', consumer + '/sql/pom.xml',
                         '-Dspring-boot.version=' + versions[-1], 'spotless:check']
            expected = []
            for version, profiles in [('3.5.16', 'runtime'), ('4.1.1', 'runtime,runtime-boot4'),
                                      ('4.2.0', 'runtime,runtime-boot4')]:
                runtime = ['mvn', '-B', '-ntp', '-f', consumer + '/pom.xml',
                           '-pl', ':sql-consumer,:mongodb-consumer', '-am',
                           '-Dspring-boot.version=' + version, '-Dstore=postgresql', '-P', profiles,
                           '-DskipTests', '-DskipITs', '-Dspotless.skip=true', 'clean', 'verify']
                expected.extend([call(runtime, check=True, env=java17), call(runtime, check=True)])
            expected.extend([call(formatter, check=True, env=java17), call(formatter, check=True)])
            self.assertEqual(run.call_args_list, expected)

    def test_restored_files_and_cleanup_stay_in_the_expected_repository(self):
        for job, lane in (('spring-boot-consumer', 'staged'), ('spring-boot-runtime', 'runtime'),
                          ('spring-boot-micrometer', 'micrometer'),
                          ('chaos', 'chaos')):
            with self.subTest(lane=lane), tempfile.TemporaryDirectory() as root:
                root = Path(root)
                shared = root / '.m2/repository'
                lane_dir = root / ('ratchet-' + lane + '-repository')
                sibling = root / 'other-repository/run/ratchet'
                sibling.mkdir(parents=True)
                (shared / 'run/ratchet').mkdir(parents=True)
                (shared / 'dependency.pom').write_bytes(b'third-party')
                steps = job_steps(job)
                names = ('Seed the lane', 'Remove cached Ratchet artifacts',
                         'Keep Ratchet artifacts out')
                for name in names:
                    step = next(s for s in steps if s.startswith('name: ' + name))
                    cmd = setting(step, 'run').replace('$HOME', '$FIXTURE_ROOT')
                    subprocess.run(['bash', '-eu', '-c', cmd], check=True, env={
                        **os.environ, 'FIXTURE_ROOT': str(root), 'RUNNER_TEMP': str(root)})
                    self.assertEqual((lane_dir / 'dependency.pom').read_bytes(), b'third-party')
                    self.assertTrue(sibling.is_dir())
                    if name != 'Seed the lane':
                        self.assertFalse((lane_dir / 'run/ratchet').exists())
                        if name == 'Remove cached Ratchet artifacts':
                            (lane_dir / 'run/ratchet').mkdir()  # model newly staged artifacts
