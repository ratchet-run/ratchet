"""Resolve and verify the Quarkus 4 MySQL test dependencies before caching."""

from pathlib import Path
import subprocess

from affected_lanes import QUARKUS, read_pom


if __name__ == "__main__":
    version = read_pom(Path(QUARKUS).parent / "pom.xml").findtext("properties/quarkus4.version")
    if not version:
        raise SystemExit("Missing Quarkus 4 Maven plugin version")

    maven = "./mvnw" if Path("mvnw").is_file() else "mvn"
    reactor = [maven, "-B", "-ntp", "-pl", QUARKUS, "-Pquarkus4,db-mysql"]
    # Stage this checkout's artifacts for Quarkus to resolve as a standalone model.
    subprocess.run([*reactor, "-am", "-DskipTests", "-Dspotbugs.skip=true", "install"], check=True)

    goal = f"io.quarkus:quarkus-maven-plugin:{version}:go-offline"
    for mode, options in (("online", []), ("offline", ["-o"])):
        print(f"Resolve the Quarkus 4 MySQL test model {mode}", flush=True)
        subprocess.run([*reactor, *options, goal, "-Dmode=test"], check=True)

    quarkus_repo = Path.home() / ".m2/repository/io/quarkus"
    for artifact in ("quarkus-jdbc-mysql", "quarkus-jdbc-mysql-deployment"):
        for suffix in ("pom", "jar"):
            path = quarkus_repo / artifact / version / f"{artifact}-{version}.{suffix}"
            if not path.is_file() or path.stat().st_size == 0:
                raise SystemExit(f"Missing required Quarkus 4 MySQL artifact: {path.name}")
