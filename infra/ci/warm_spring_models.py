"""Resolve Spring consumer contracts, the runtime source plugin, and formatters."""

import os
from pathlib import Path
import subprocess

from affected_lanes import BOOT


if __name__ == "__main__":
    consumer = Path("integrations/ratchet-spring-boot/consumer-tests")
    maven = ["mvn", "-B", "-ntp", "-N", "-f"]
    # The trusted warmer stages Ratchet first, so resolve the contracts POM's
    # actual dependency graph under each BOM before project artifacts are pruned.
    for version in BOOT:
        subprocess.run(
            [*maven, str(consumer / "contracts/pom.xml"), "-Dspring-boot.version=" + version,
             "-Pruntime", "generate-test-sources",
             "org.apache.maven.plugins:maven-dependency-plugin:3.10.0:resolve"],
            check=True,
        )

    # Spotless resolves removeUnusedImports against the running JVM. The SQL
    # consumer has Java sources and inherits the same formatter for all Boot BOMs.
    formatter = [*maven, str(consumer / "sql/pom.xml"),
                 "-Dspring-boot.version=" + BOOT[-1], "spotless:check"]
    java17 = Path(os.environ["JAVA_HOME_17_X64"])
    subprocess.run(formatter, check=True, env={
        **os.environ, "JAVA_HOME": str(java17), "PATH": str(java17 / "bin") + os.pathsep + os.environ["PATH"],
    })
    subprocess.run(formatter, check=True)
