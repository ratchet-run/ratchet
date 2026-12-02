import runpy
import subprocess
import unittest
from unittest.mock import call, patch

from affected_lanes import SERVERS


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
