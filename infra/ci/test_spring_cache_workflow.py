import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest


WORKFLOW = (Path(__file__).resolve().parents[2] / '.github/workflows/ci.yml').read_text()


def job_steps(job):
    # Read the affected jobs' inline steps without adding a YAML dependency to workflow-lint.
    block = re.search(rf'(?ms)^  {job}:\n(.*?)(?=^  [\w-]+:|\Z)', WORKFLOW)[1]
    return re.split(r'(?m)^      - ', block)[1:]


def setting(step, name):
    return re.search(rf'(?m)^\s*{name}: (.+)$', step)[1]


class SpringCacheWorkflowTest(unittest.TestCase):
    def test_cold_fallback_matches_warmer_without_changing_save_or_prefix_hit_behavior(self):
        warmer = next(s for s in job_steps('cache-warm') if s.startswith('uses: actions/cache/restore'))
        for lane in ('runtime', 'micrometer'):
            with self.subTest(lane=lane):
                steps = job_steps('spring-boot-' + lane)
                primary, shared = [s for s in steps if s.startswith('uses: actions/cache/restore')]
                self.assertEqual(setting(shared, 'if'), "steps.m2.outputs.cache-matched-key == ''")
                self.assertEqual(setting(shared, 'path'), setting(warmer, 'path'))
                self.assertEqual(setting(shared, 'key'), setting(warmer, 'key'))
                self.assertEqual(setting(shared, 'restore-keys'), 'm2-shared-')
                move = next(s for s in steps if s.startswith('name: Seed the lane'))
                self.assertEqual(setting(move, 'if'), "steps.shared-m2.outputs.cache-matched-key != ''")
                save, = [s for s in steps if s.startswith('uses: actions/cache/save')]
                self.assertEqual(setting(save, 'path'), setting(primary, 'path'))
                self.assertEqual(setting(save, 'key'), '${{ steps.m2.outputs.cache-primary-key }}')
                cleanup = next(s for s in steps if s.startswith('name: Keep Ratchet artifacts out'))
                self.assertEqual(setting(save, 'if'), setting(cleanup, 'if'))
                self.assertEqual(setting(save, 'if'), "github.event_name == 'push' && "
                                 "github.ref == 'refs/heads/main' && steps.m2.outputs.cache-hit != 'true'")

    def test_restored_files_and_cleanup_stay_in_the_expected_repository(self):
        for lane in ('runtime', 'micrometer'):
            with self.subTest(lane=lane), tempfile.TemporaryDirectory() as root:
                root = Path(root)
                shared = root / '.m2/repository'
                lane_dir = root / ('ratchet-' + lane + '-repository')
                sibling = root / 'other-repository/run/ratchet'
                sibling.mkdir(parents=True)
                (shared / 'run/ratchet').mkdir(parents=True)
                (shared / 'dependency.pom').write_bytes(b'third-party')
                steps = job_steps('spring-boot-' + lane)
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
