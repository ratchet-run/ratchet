"""Resolve Jakarta verification and managed test dependencies before caching Maven artifacts."""

import subprocess

from affected_lanes import SERVERS


if __name__ == "__main__":
    for server in SERVERS:
        # Each profile selects its own adapter. Server distributions are unpacked in
        # pre-integration-test and already have separate caches.
        subprocess.run(
            ["mvn", "-B", "-ntp", "-pl", ":ratchet-testsuite", "-am",
             "-P", server, "test-compile"],
            check=True,
        )

    # Managed profiles resolve the testsuite's server adapters. The reactor-wide
    # profile also changes the individual Jakarta APIs and activates a JDK 21 check.
    # One test resolves the Surefire provider without running the entire suite.
    subprocess.run(
        ["mvn", "-B", "-ntp", "-P", "jakarta-ee11-verify", "clean", "test",
         "-Dtest=JobPageTest", "-Dsurefire.failIfNoSpecifiedTests=false"],
        check=True,
    )
