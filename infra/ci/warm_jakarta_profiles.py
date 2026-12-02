"""Resolve the managed test adapters and compile-time plugins before caching Maven artifacts."""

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
