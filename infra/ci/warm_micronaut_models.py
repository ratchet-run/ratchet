"""Resolve the supported Micronaut consumer platform models before caching Maven artifacts."""

import subprocess

from affected_lanes import MICRONAUT_VERSIONS


if __name__ == "__main__":
    for lane, _ in MICRONAUT_VERSIONS:
        # Model resolution needs no execution toolchain. The actual consumers still enforce
        # their Java versions, including Java 25 for MN5, in the normal build lanes.
        subprocess.run(
            ["mvn", "-B", "-ntp", "-N", "-f", "integrations/ratchet-micronaut/consumer-tests/pom.xml",
             "-P" + lane, "-Denforcer.skip=true", "validate"],
            check=True,
        )
