"""Warm the Quarkus JVM application models after installing the full reactor."""

from pathlib import Path
import subprocess

from affected_lanes import LANES, QUARKUS, read_pom


if __name__ == "__main__":
    version = read_pom(Path(QUARKUS).parent / "pom.xml").findtext("properties/quarkus.version")
    if not version:
        raise ValueError("Missing Quarkus Maven plugin version")
    goal = f"io.quarkus:quarkus-maven-plugin:{version}:go-offline"
    # Quarkus resolves deployment artifacts through its own application model.
    # Replay each test-mode model offline before the shared cache can be saved.
    for options in ([], ["-o"]):
        for lane in LANES["quarkus_jvm"]:
            subprocess.run(
                ["mvn", "-B", "-ntp", *options, "-pl", QUARKUS, "-P" + lane["profile"], goal, "-Dmode=test"],
                check=True,
            )
