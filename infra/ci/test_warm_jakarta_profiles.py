import runpy
import subprocess
import unittest
from unittest.mock import call, patch

from affected_lanes import SERVERS
from test_spring_cache_workflow import job_steps, setting


def expected_call(server):
    return call(
        ["mvn", "-B", "-ntp", "-pl", ":ratchet-testsuite", "-am", "-P", server, "test-compile"],
        check=True,
    )


class WarmJakartaProfilesTest(unittest.TestCase):
    @patch("subprocess.run")
    def test_warms_each_managed_profile(self, run):
        runpy.run_module("warm_jakarta_profiles", run_name="__main__")

        self.assertEqual(run.call_args_list, [expected_call(server) for server in SERVERS])

    @patch("subprocess.run")
    def test_stops_after_second_profile_fails(self, run):
        failure = subprocess.CalledProcessError(1, "mvn")
        run.side_effect = [None, failure]
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            runpy.run_module("warm_jakarta_profiles", run_name="__main__")

        self.assertIs(raised.exception, failure)
        self.assertEqual(run.call_args_list, [expected_call(server) for server in SERVERS[:2]])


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
