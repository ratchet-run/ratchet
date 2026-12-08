"""Warm the Spring runtime consumer reactor and its formatters."""

import os
from pathlib import Path
import subprocess

from affected_lanes import BOOT


if __name__ == "__main__":
    consumer = Path("integrations/ratchet-spring-boot/consumer-tests")
    maven = ["mvn", "-B", "-ntp"]
    java17 = Path(os.environ["JAVA_HOME_17_X64"])
    java17_env = {
        **os.environ, "JAVA_HOME": str(java17), "PATH": str(java17 / "bin") + os.pathsep + os.environ["PATH"],
    }

    # Resolve the independent consumers' test, repackaging, and Failsafe dependencies.
    # Compile the tests without running them. Formatters are warmed separately below.
    for version in BOOT:
        profiles = "runtime,runtime-boot4" if version.startswith("4.") else "runtime"
        runtime = [*maven, "-f", str(consumer / "pom.xml"),
                   "-pl", ":sql-consumer,:mongodb-consumer", "-am",
                   "-Dspring-boot.version=" + version, "-Dstore=postgresql", "-P", profiles,
                   "-DskipTests", "-DskipITs", "-Dspotless.skip=true", "clean", "verify"]
        subprocess.run(runtime, check=True, env=java17_env)
        subprocess.run(runtime, check=True)

    # Spotless resolves removeUnusedImports against the running JVM. The SQL
    # consumer has Java sources and inherits the same formatter for all Boot BOMs.
    formatter = [*maven, "-N", "-f", str(consumer / "sql/pom.xml"),
                 "-Dspring-boot.version=" + BOOT[-1], "spotless:check"]
    subprocess.run(formatter, check=True, env=java17_env)
    subprocess.run(formatter, check=True)
