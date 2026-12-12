import runpy
import subprocess
import unittest
from unittest.mock import call, patch

from affected_lanes import SERVERS
from test_spring_cache_workflow import job_steps, setting, shared_cache_key


def expected_call(server):
    return call(
        ["mvn", "-B", "-ntp", "-pl", ":ratchet-testsuite", "-am", "-P", server, "test-compile"],
        check=True,
    )


class WarmJakartaProfilesTest(unittest.TestCase):
    @patch("subprocess.run")
    def test_warms_managed_adapters_and_reactor_wide_ee11_profile(self, run):
        runpy.run_module("warm_jakarta_profiles", run_name="__main__")

        self.assertEqual(run.call_args_list, [
            *[expected_call(server) for server in SERVERS],
            call(["mvn", "-B", "-ntp", "-P", "jakarta-ee11-verify", "clean", "test",
                  "-Dtest=JobPageTest", "-Dsurefire.failIfNoSpecifiedTests=false"], check=True),
        ])

    @patch("subprocess.run")
    def test_stops_after_second_profile_fails(self, run):
        failure = subprocess.CalledProcessError(1, "mvn")
        run.side_effect = [None, failure]
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            runpy.run_module("warm_jakarta_profiles", run_name="__main__")

        self.assertIs(raised.exception, failure)
        self.assertEqual(run.call_args_list, [expected_call(server) for server in SERVERS[:2]])


class Ee11VerificationCacheWorkflowTest(unittest.TestCase):
    def test_verifier_prefers_shared_fingerprint_and_never_saves_a_dedicated_cache(self):
        steps = job_steps("ee11-verify")
        restore, = [step for step in steps if step.startswith("uses: actions/cache/restore")]
        self.assertEqual(setting(restore, "key"), shared_cache_key())
        self.assertEqual(setting(restore, "path"), "~/.m2/repository")
        prefixes = restore.split("restore-keys: |\n", 1)[1].strip().splitlines()
        self.assertEqual([prefix.strip() for prefix in prefixes], [
            "m2-ee11-${{ hashFiles('**/pom.xml') }}", "m2-ee11-", "m2-shared-", "m2-",
        ])
        self.assertFalse(any(step.startswith("uses: actions/cache/save") for step in steps))

    def test_shared_fingerprint_covers_ee11_warmup_before_pruning_and_saving(self):
        steps = job_steps("cache-warm")
        warmer = next(step for step in steps if "run: python3 infra/ci/warm_jakarta_profiles.py" in step)
        prune = next(step for step in steps if "run: python3 infra/ci/compatibility_baseline.py prune" in step)
        save, = [step for step in steps if step.startswith("uses: actions/cache/save")]
        self.assertIn("'infra/ci/warm_jakarta_profiles.py'", shared_cache_key())
        self.assertEqual(setting(warmer, "if"), "steps.m2.outputs.cache-hit != 'true'")
        self.assertLess(steps.index(warmer), steps.index(prune))
        self.assertLess(steps.index(prune), steps.index(save))


class ServerDistributionCacheWorkflowTest(unittest.TestCase):
    def test_wildfly_jobs_check_for_a_publisher_after_integration_tests(self):
        steps = job_steps("integration-test")
        restore, lookup = [
            step for step in steps
            if step.startswith("uses: actions/cache/restore") and "steps.dist.outputs.key" in step
        ]
        save, = [step for step in steps if step.startswith("uses: actions/cache/save")]
        tests = next(step for step in steps if step.startswith("name: Integration tests ("))

        self.assertEqual(setting(restore, "id"), "dist-cache")
        self.assertEqual(setting(lookup, "id"), "dist-published")
        self.assertNotIn("lookup-only:", restore)
        self.assertEqual(setting(lookup, "lookup-only"), "true")
        for step in (restore, lookup, save):
            self.assertEqual(setting(step, "path"), "${{ steps.dist.outputs.path }}")
            self.assertEqual(setting(step, "key"), "${{ steps.dist.outputs.key }}")
        self.assertNotIn("restore-keys:", lookup)
        self.assertLess(steps.index(restore), steps.index(tests))
        self.assertLess(steps.index(tests), steps.index(lookup))
        self.assertLess(steps.index(lookup), steps.index(save))

        trusted = "github.event_name == 'push' && github.ref == 'refs/heads/main'"
        initial_miss = "steps.dist-cache.outputs.cache-hit != 'true'"
        self.assertEqual(setting(lookup, "if"),
                         f"{trusted} && matrix.server == 'wildfly-managed' && {initial_miss}")
        self.assertEqual(setting(save, "if"),
                         f"{trusted} && (matrix.database == 'postgresql' || matrix.server == 'wildfly-managed')"
                         f" && {initial_miss} && steps.dist-published.outputs.cache-hit != 'true'")
