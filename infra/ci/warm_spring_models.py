"""Resolve Spring consumer BOMs, the runtime source plugin, and the formatters."""

import os
from pathlib import Path
import subprocess

from affected_lanes import BOOT


if __name__ == "__main__":
    consumer = Path("integrations/ratchet-spring-boot/consumer-tests")
    maven = ["mvn", "-B", "-ntp", "-N", "-f"]
    for version in BOOT:
        subprocess.run(
            [*maven, str(consumer / "pom.xml"), "-Dspring-boot.version=" + version,
             "-Pruntime", "generate-test-sources"],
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
