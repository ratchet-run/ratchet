"""Warm the Spring consumer BOMs and runtime source plugin before caching Maven artifacts."""

import subprocess

from affected_lanes import BOOT


if __name__ == "__main__":
    for version in BOOT:
        subprocess.run(
            ["mvn", "-B", "-ntp", "-N", "-f", "integrations/ratchet-spring-boot/consumer-tests/pom.xml",
             "-Dspring-boot.version=" + version, "-Pruntime", "generate-test-sources"],
            check=True,
        )
