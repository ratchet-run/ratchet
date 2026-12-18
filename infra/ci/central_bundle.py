"""Check the signed Maven bundle and prepare the Central and GitHub release files."""

from io import BytesIO
from pathlib import Path
import re
import sys
from zipfile import ZIP_DEFLATED, ZipFile

POMS = {"ratchet-parent", "ratchet-bom", "ratchet-quarkus-parent", "ratchet-quarkus4-parent"}
JARS = {
    "ratchet", "ratchet-api", "ratchet-security-jakarta", "ratchet-encryption",
    "ratchet-store-core", "ratchet-store-sql", "ratchet-store-mysql",
    "ratchet-store-postgresql", "ratchet-store-oracle", "ratchet-store-sqlserver",
    "ratchet-store-mongodb", "ratchet-coordinator-common", "ratchet-coordinator-postgresql",
    "ratchet-coordinator-jms", "ratchet-coordinator-infinispan", "ratchet-coordinator-hazelcast",
    "ratchet-micrometer", "ratchet-otel",
    "ratchet-spring-boot-autoconfigure", "ratchet-spring-boot-autoconfigure-jpa",
    "ratchet-spring-boot-autoconfigure-mongodb", "ratchet-spring-boot-starter",
    "ratchet-spring-boot-starter-mongodb", "ratchet-micronaut", "ratchet-micronaut-processor",
    "ratchet-micronaut-jpa", "ratchet-micronaut-mongodb",
    "ratchet-tck-util", "ratchet-tck-store", "ratchet-tck-api", "ratchet-tck-jakarta",
    "ratchet-tck-coordinator",
} | {
    prefix + suffix
    for prefix in ("ratchet-quarkus", "ratchet-quarkus4")
    for suffix in ("", "-deployment", "-core", "-core-deployment", "-mongodb", "-mongodb-deployment")
}
CLASSIFIERS = {
    "ratchet-quarkus": "-codestarts.jar",
    "ratchet-quarkus4": "-codestarts.jar",
    "ratchet-tck-store": "-tests.jar",
}
# The testsuite loads SqlDialectTestSupport from these attached JARs in the reactor.
LOCAL_TESTS = {"ratchet-store-" + db for db in ("mysql", "postgresql", "oracle", "sqlserver")}
SBOMS = ("-cyclonedx.json", "-cyclonedx.xml")
# Only a build on JDK 25 or later adds these. See the java25-layer profile in ratchet/pom.xml.
JAVA25_CLASSES = {
    f"META-INF/versions/25/run/ratchet/ri/payload/{name}.class"
    for name in ("LambdaBodyReader", "ClassFileLambdaBodyReader")
}
SIDECARS = ("", ".asc", ".md5", ".sha1", ".sha256", ".sha512")


def multi_release(manifest):
    """Read Multi-Release as java.util.jar.JarFile does.

    JarFile parses the main section only if the raw bytes contain "Multi-Release: true", ignoring
    case. A header starts with "name: " on one line; a continuation line, which starts with a
    space, extends only the value. The value is kept as written, so "true " is not true.
    """
    if b"multi-release: true" not in manifest.lower():
        return False
    main, name = {}, None
    for line in re.split(r"\r\n|\r|\n", manifest.decode("utf-8")):
        if not line:
            break
        if line.startswith(" "):
            if name is None:
                return False
            main[name] += line[1:]
            continue
        name, separator, value = line.partition(": ")
        if not separator or ":" in name:
            return False
        name = name.lower()
        main[name] = value
    return main.get("multi-release", "").lower() == "true"


def base(artifact, version):
    return f"run/ratchet/{artifact}/{version}/{artifact}-{version}"


def inventory(version):
    for artifact in POMS | JARS:
        name = base(artifact, version)
        yield name + ".pom"
        for suffix in SBOMS:
            yield name + suffix
        if artifact in JARS:
            for suffix in (".jar", "-sources.jar", "-javadoc.jar"):
                yield name + suffix
        if artifact in CLASSIFIERS:
            yield name + CLASSIFIERS[artifact]


def prepare(version, source, output, assets):
    expected = {name + suffix for name in inventory(version) for suffix in SIDECARS}
    local = {base(a, version) + "-tests.jar" + s for a in LOCAL_TESTS for s in SIDECARS}
    github = {base(a, version) + s for a in JARS for s in (".jar", *SBOMS)}
    with ZipFile(source) as staged:
        files = [item for item in staged.infolist() if not item.is_dir()]
        names = {item.filename for item in files}
        if len(names) != len(files):
            raise ValueError("Duplicate Central bundle entries")
        if any(item.file_size == 0 for item in files if item.filename in expected):
            raise ValueError("Empty Central bundle entry")
        missing = expected - names
        unexpected = names - expected - local
        if missing or unexpected:
            raise ValueError(f"Missing {sorted(missing)}\nUnexpected {sorted(unexpected)}")
        with ZipFile(BytesIO(staged.read(base("ratchet", version) + ".jar"))) as jar:
            if (not JAVA25_CLASSES <= set(jar.namelist())
                    or not multi_release(jar.read("META-INF/MANIFEST.MF"))):
                raise ValueError("The ratchet JAR has no Java 25 layer. Build on JDK 25 or later.")

        assets.mkdir()
        with ZipFile(output, "x", compression=ZIP_DEFLATED) as checked:
            for name in sorted(expected):
                data = staged.read(name)
                checked.writestr(name, data)
                if name in github:
                    (assets / Path(name).name).write_bytes(data)
    print(f"Checked {len(expected)} files for {len(POMS | JARS)} Central modules")


if __name__ == "__main__":
    central = Path("target/central")
    prepare(sys.argv[1], central / "central-bundle.zip", central / "checked.zip", Path("release-assets"))
