"""Resolve the snapshot publisher's build plugins without signing or uploading."""

from pathlib import Path
import subprocess

from affected_lanes import read_pom


if __name__ == "__main__":
    maven = ["mvn", "-B", "-ntp"]
    gpg_version = read_pom(Path("pom.xml")).findtext("properties/maven-gpg-plugin.version")
    if not gpg_version:
        raise ValueError("Missing Maven GPG plugin version")
    subprocess.run(
        [*maven, "-N", f"org.apache.maven.plugins:maven-gpg-plugin:{gpg_version}:help",
         "org.apache.maven.plugins:maven-deploy-plugin:3.1.4:help"],
        check=True,
    )

    # The regular reactor excludes the Quarkus 4 distribution modules.
    subprocess.run(
        [*maven, "install", "-Pgithub,quarkus4-distribution",
         "-pl", ":ratchet-quarkus-observability-integration-tests,:ratchet-quarkus4-deployment,"
         ":ratchet-quarkus4-mongodb-deployment", "-am", "-DskipTests", "-Dspotbugs.skip=true"],
        check=True,
    )
