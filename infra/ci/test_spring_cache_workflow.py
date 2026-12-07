import os
from pathlib import Path
import re
import runpy
import subprocess
import tempfile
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
                self.assertEqual(len(restores), 3 if lane == 'consumer' else 2)
                primary, shared = restores[:2]
                # Each prefix must pin the requested Boot BOM. A different mode
                # at the same version can still seed the Micrometer lane.
                prefix = 'm2-spring-boot-' + lane + '-${{ runner.os }}-${{ matrix.boot }}-'
                expected = [prefix + '${{ matrix.mode }}-', prefix] if lane == 'micrometer' else [prefix]
                prefixes = re.findall(r'(?m)^ {12}(\S.*)$', primary.split('restore-keys: |')[1])
                self.assertEqual(prefixes, expected)
                self.assertEqual(setting(shared, 'if'), "steps.m2.outputs.cache-matched-key == ''")
                self.assertEqual(setting(shared, 'path'), setting(warmer, 'path'))
                self.assertEqual(setting(shared, 'key'), shared_cache_key())
                self.assertEqual(setting(shared, 'restore-keys'), 'm2-shared-')
                move = next(s for s in steps if s.startswith('name: Seed the lane'))
                self.assertEqual(setting(move, 'if'), "steps.shared-m2.outputs.cache-matched-key != ''")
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
                self.assertEqual(setting(save, 'if'), writer_guard)

    def test_chaos_uses_shared_cache_only_after_both_chaos_prefixes_miss(self):
        steps = job_steps('chaos')
        primary, shared = [step for step in steps if step.startswith('uses: actions/cache/restore')]
        warmer = next(step for step in job_steps('cache-warm')
                      if step.startswith('uses: actions/cache/restore'))
        prefix = 'm2-chaos-${{ runner.os }}-'
        store_prefix = prefix + '${{ matrix.store }}-'
        self.assertEqual(setting(primary, 'key'), store_prefix + "${{ hashFiles('**/pom.xml') }}")
        prefixes = re.findall(r'(?m)^ {12}(\S.*)$', primary.split('restore-keys: |')[1])
        self.assertEqual(prefixes, [store_prefix, prefix])
        self.assertEqual(setting(shared, 'if'), "steps.m2.outputs.cache-matched-key == ''")
        self.assertEqual(setting(shared, 'path'), setting(warmer, 'path'))
        self.assertEqual(setting(shared, 'key'), shared_cache_key())
        self.assertEqual(setting(shared, 'restore-keys'), 'm2-shared-')

        seed = next(step for step in steps if step.startswith('name: Seed the lane'))
        cleanup = next(step for step in steps if step.startswith('name: Remove cached Ratchet artifacts'))
        stage = next(step for step in steps if step.startswith('name: Stage current Spring artifacts'))
        verify = next(step for step in steps if step.startswith('name: Verify chaos scenarios'))
        prune = next(step for step in steps if step.startswith('name: Keep Ratchet artifacts out'))
        save, = [step for step in steps if step.startswith('uses: actions/cache/save')]
        order = [steps.index(step) for step in (primary, shared, seed, cleanup, stage, verify, prune, save)]
        self.assertEqual(order, sorted(order))
        self.assertEqual(setting(seed, 'if'), "steps.shared-m2.outputs.cache-matched-key != ''")
        writer_guard = ("github.event_name == 'push' && github.ref == 'refs/heads/main' && "
                        "steps.m2.outputs.cache-hit != 'true'")
        self.assertEqual(setting(prune, 'if'), writer_guard)
        self.assertEqual(setting(save, 'if'), writer_guard)
        self.assertEqual(setting(save, 'path'), setting(primary, 'path'))
        self.assertEqual(setting(save, 'key'), '${{ steps.m2.outputs.cache-primary-key }}')

    @patch('subprocess.run')
    def test_shared_writer_warms_each_runtime_profile_and_formatter_before_saving(self, run):
        steps = job_steps('cache-warm')
        warm = next(s for s in steps if 'run: python3 infra/ci/warm_spring_models.py' in s)
        self.assertEqual(setting(warm, 'if'), "steps.m2.outputs.cache-hit != 'true'")
        setup = next(s for s in steps if s.startswith('uses: actions/setup-java'))
        self.assertIn("java-version: |\n            17\n            21\n", setup)
        save = next(s for s in steps if s.startswith('uses: actions/cache/save'))
        self.assertLess(steps.index(setup), steps.index(warm))
        self.assertLess(steps.index(warm), steps.index(save))
        with patch.dict(os.environ, {'JAVA_HOME_17_X64': '/jdk17', 'JAVA_HOME': '/jdk21', 'PATH': '/jdk21/bin'}):
            runpy.run_module('warm_spring_models', run_name='__main__')
            formatter = ['mvn', '-B', '-ntp', '-N', '-f', 'integrations/ratchet-spring-boot/consumer-tests/sql/pom.xml',
                         '-Dspring-boot.version=' + BOOT[-1], 'spotless:check']
            self.assertEqual(run.call_args_list, [
                call(['mvn', '-B', '-ntp', '-N', '-f', 'integrations/ratchet-spring-boot/consumer-tests/pom.xml',
                      '-Dspring-boot.version=' + version, '-Pruntime', 'generate-test-sources'],
                     check=True)
                for version in BOOT
            ] + [
                call(formatter, check=True, env={**os.environ, 'JAVA_HOME': '/jdk17', 'PATH': '/jdk17/bin:/jdk21/bin'}),
                call(formatter, check=True),
            ])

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
