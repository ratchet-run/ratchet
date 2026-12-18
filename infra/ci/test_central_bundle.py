"""Exercise the release gate with local ZIPs and a simulated Portal."""

from io import BytesIO
import os
import shutil
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from zipfile import ZipFile

from central_bundle import JAVA25_CLASSES, SIDECARS, base, inventory, prepare


class CentralBundleTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = self.root / "staged.zip"
        self.output = self.root / "checked.zip"
        self.assets = self.root / "release-assets"
        self.version = "1.2.3"
        self.files = {name + s for name in inventory(self.version) for s in SIDECARS}
        self.manifest = "Multi-Release: true\n"
        self.classes = JAVA25_CLASSES

    def ratchet_jar(self):
        data = BytesIO()
        with ZipFile(data, "w") as jar:
            jar.writestr("META-INF/MANIFEST.MF", self.manifest)
            for name in self.classes:
                jar.writestr(name, b"class")
        return data.getvalue()

    def build(self):
        ratchet = base("ratchet", self.version) + ".jar"
        with ZipFile(self.source, "w") as staged:
            for name in self.files:
                staged.writestr(name, self.ratchet_jar() if name == ratchet else name.encode())
        prepare(self.version, self.source, self.output, self.assets)

    def test_keeps_public_files_and_strips_only_local_sql_tests_and_sidecars(self):
        approved = self.files.copy()
        for db in ("mysql", "postgresql", "oracle", "sqlserver"):
            jar = base("ratchet-store-" + db, self.version) + "-tests.jar"
            self.files.update(jar + s for s in SIDECARS)
        self.build()
        with ZipFile(self.output) as bundle:
            self.assertCountEqual(bundle.namelist(), approved)
            for artifact, suffix in (("ratchet-tck-store", "-tests.jar"),
                                     ("ratchet-quarkus", "-codestarts.jar"),
                                     ("ratchet-quarkus4", "-codestarts.jar"),
                                     ("ratchet-bom", ".pom")):
                name = base(artifact, self.version) + suffix
                self.assertEqual(bundle.read(name), name.encode())
            for suffix in (".jar", "-cyclonedx.json", "-cyclonedx.xml"):
                name = base("ratchet-store-mysql", self.version) + suffix
                self.assertEqual((self.assets / Path(name).name).read_bytes(), bundle.read(name))

    def test_rejects_unapproved_modules_and_classifiers(self):
        for artifact, suffix in (("ratchet-tck", ".pom"), ("ratchet-new", ".jar"),
                                 ("ratchet-store-mongodb", "-tests.jar"),
                                 ("ratchet-store-mysql", "-debug.jar")):
            with self.subTest(artifact=artifact):
                name = base(artifact, self.version) + suffix
                self.files.add(name)
                with self.assertRaisesRegex(ValueError, "Unexpected"):
                    self.build()
                self.assertFalse(self.output.exists())
                self.files.remove(name)

    def test_requires_signatures_and_classifiers(self):
        for suffix in (".pom.asc", "-sources.jar", "-javadoc.jar", "-cyclonedx.json.sha256"):
            with self.subTest(suffix=suffix):
                name = base("ratchet-api", self.version) + suffix
                self.files.remove(name)
                with self.assertRaisesRegex(ValueError, "Missing"):
                    self.build()
                self.assertFalse(self.output.exists())
                self.files.add(name)

    def test_requires_the_java_25_layer(self):
        incomplete = [("Multi-Release: true\n", JAVA25_CLASSES - {name}) for name in JAVA25_CLASSES]
        manifests = ["Created-By: test\n", "X-Multi-Release: true\n", "Multi-Release: false\n",
                     "Manifest-Version: 1.0\n\nName: a/B.class\nMulti-Release: true\n",
                     "Multi-Release: true \r\n", "Multi-Release:  true\r\n",
                     "Multi-Release:true\r\n", "Multi-Rel\r\n ease: true\r\n",
                     "Multi-Release: tr\r\n ue\r\n"]
        for manifest, classes in [*((m, JAVA25_CLASSES) for m in manifests), *incomplete]:
            with self.subTest(manifest=manifest, classes=classes):
                self.manifest, self.classes = manifest, classes
                with self.assertRaisesRegex(ValueError, "no Java 25 layer"):
                    self.build()
                self.assertFalse(self.output.exists())


    def test_reads_multi_release_like_the_jdk(self):
        for manifest in ("Multi-Release: TRUE\n", "multi-release: true\r\n",
                         "Manifest-Version: 1.0\r\nMulti-Release: true\r\n\r\n",
                         "Multi-Release: true\r\n \r\n\r\n"):
            with self.subTest(manifest=manifest):
                self.manifest = manifest
                self.build()
                self.assertTrue(self.output.exists())
                self.output.unlink()
                shutil.rmtree(self.assets)


class PortalTest(unittest.TestCase):
    def test_only_validated_allows_tagging(self):
        script = Path(__file__).with_name("stage-central.sh").resolve()
        with TemporaryDirectory() as tmp:
            curl = Path(tmp) / "curl"
            curl.write_text("""#!/bin/bash
case "$*" in
  *bundle=@target/central/checked.zip*upload?publishingType=USER_MANAGED*) echo deployment ;;
  *POST*status?id=deployment*) echo "{\\"deploymentState\\":\\"$STATE\\"}" ;;
  *) exit 9 ;;
esac
""")
            curl.chmod(0o755)
            for state in ("VALIDATED", "FAILED", "UNKNOWN"):
                env = dict(os.environ, PATH=f"{tmp}:{os.environ['PATH']}", STATE=state,
                           OSSRH_USERNAME="test", OSSRH_TOKEN="test", RELEASE_VERSION="1.2.3")
                result = subprocess.run(["bash", script], cwd=tmp, env=env, capture_output=True)
                self.assertEqual(result.returncode == 0, state == "VALIDATED", result)
