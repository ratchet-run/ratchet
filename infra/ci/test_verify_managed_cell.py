from io import BytesIO
import hashlib
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET
from zipfile import ZipFile

import verify_managed_cell as managed


DIALECT = "run.ratchet.store.sql.SqlDialectProvider"
BOOTSTRAP = "run.ratchet.store.sql.SqlStoreBootstrap"
SERVICE = "META-INF/services/"
PROVIDER = "run.ratchet.store.postgresql.PostgresqlSqlDialectProvider"
SERVER = "wildfly-managed"
DATABASE = "postgresql"
RECIPE = f"timeout --kill-after=60 45m mvn verify -P {SERVER},{DATABASE} -B"


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


class ManagedCellTest(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.source = Path(temporary.name)
        self.suite = self.source / managed.SUITE

    def test_digest_empty_and_multichunk_files(self):
        path = self.source / "artifact.bin"
        for data in (b"", bytes(range(256)) * 4096 + b"final partial chunk"):
            with self.subTest(size=len(data)):
                path.write_bytes(data)
                self.assertEqual(managed.digest(path), hashlib.sha256(data).hexdigest())

    def source_service(self, interface, provider=PROVIDER):
        resource = self.source / "stores/ratchet-store-postgresql/src/main/resources" / (SERVICE + interface)
        write(resource, provider + "\n")
        java = self.source / "stores/ratchet-store-sql/src/main/java" / (interface.replace(".", "/") + ".java")
        write(java, "interface Synthetic {}\n")

    def deployment(self, interface=None, provider=PROVIDER, alternate=None, *, stale=False, missing_class=False):
        database = DATABASE if interface else "mongodb"
        exported = self.suite / "target/deployments/_DEFAULT___DEFAULT__ratchet-test.war"
        exported.parent.mkdir(parents=True, exist_ok=True)
        with ZipFile(exported, "w") as war:
            war.writestr("WEB-INF/classes/ratchet-testsuite.properties", f"ratchet.test.db.type={database}\n")
            for store in ((database, "sql") if interface else (database,)):
                archive = BytesIO()
                with ZipFile(archive, "w") as jar:
                    if store == "sql":
                        jar.writestr(interface.replace(".", "/") + ".class", b"synthetic interface")
                    elif interface:
                        jar.writestr(SERVICE + interface, provider + "\n")
                        if alternate:
                            jar.writestr(SERVICE + alternate, provider + "\n")
                        if not missing_class:
                            jar.writestr(PROVIDER.replace(".", "/") + ".class", b"synthetic implementation")
                    else:
                        jar.writestr("synthetic.txt", b"MongoDB provider")
                name = f"ratchet-store-{store}-1.0-SNAPSHOT.jar"
                war.writestr("WEB-INF/lib/" + name, archive.getvalue())
                reactor = self.source / "stores" / f"ratchet-store-{store}" / "target" / name
                reactor.parent.mkdir(parents=True, exist_ok=True)
                reactor.write_bytes(b"stale" if stale and store == database else archive.getvalue())
        return exported

    def test_both_checkout_service_contracts_match_their_exports(self):
        for interface, other in ((DIALECT, BOOTSTRAP), (BOOTSTRAP, DIALECT)):
            with self.subTest(interface=interface):
                self.source_service(interface)
                exported = self.deployment(interface)
                receipt = managed.verify_export(self.source, DATABASE)
                self.assertEqual(receipt["bootstrap"], {
                    "entry": SERVICE + interface, "provider": PROVIDER, "absent_entry": SERVICE + other,
                })
                self.assertEqual(receipt["war_sha256"], hashlib.sha256(exported.read_bytes()).hexdigest())
                self.assertEqual(set(receipt["jars"]), {DATABASE, "sql"})
                for jar in receipt["jars"].values():
                    self.assertEqual(jar["sha256"], jar["reactor_sha256"])
                resources = self.source / "stores/ratchet-store-postgresql/src/main/resources"
                (resources / (SERVICE + interface)).unlink()

    def test_mongodb_requires_only_its_provider_jar(self):
        self.deployment()
        receipt = managed.verify_export(self.source, "mongodb")
        self.assertIsNone(receipt["bootstrap"])
        self.assertEqual(set(receipt["jars"]), {"mongodb"})

    def test_packaged_descriptor_cannot_select_or_override_the_source_contract(self):
        self.source_service(DIALECT)
        for args, kwargs, error in (
            ((BOOTSTRAP,), {}, "Expected one packaged SQL provider descriptor"),
            ((DIALECT,), {"alternate": BOOTSTRAP}, "Alternate SQL provider descriptor"),
            ((DIALECT,), {"provider": "wrong.Provider"}, "Wrong packaged SQL provider"),
            ((DIALECT,), {"missing_class": True}, "Expected one packaged SQL provider class"),
            ((DIALECT,), {"stale": True}, "reactor postgresql JAR bytes differ"),
        ):
            with self.subTest(kwargs=kwargs, interface=args[0]):
                self.deployment(*args, **kwargs)
                with self.assertRaisesRegex(ValueError, error):
                    managed.verify_export(self.source, DATABASE)

    def test_checkout_requires_one_descriptor_naming_its_exact_provider(self):
        self.deployment(DIALECT)
        with self.assertRaisesRegex(ValueError, "Expected one SQL provider descriptor"):
            managed.verify_export(self.source, DATABASE)
        self.source_service(DIALECT, "wrong.Provider")
        with self.assertRaisesRegex(ValueError, "Wrong SQL provider in the source descriptor"):
            managed.verify_export(self.source, DATABASE)
        self.source_service(BOOTSTRAP)
        with self.assertRaisesRegex(ValueError, "Expected one SQL provider descriptor"):
            managed.verify_export(self.source, DATABASE)

    def test_reports_require_matching_live_oracles_and_summary(self):
        reports = self.suite / "target/failsafe-reports"
        reports.mkdir(parents=True)
        properties = {
            "arquillian.launch": SERVER, "testsuite.profile": SERVER, "ratchet.test.db.type": DATABASE,
            "ratchet.tck.runtime.name": f"{SERVER}/{DATABASE}", "java.specification.version": "21",
            "basedir": str(self.suite),
        }
        for name, cases in managed.REQUIRED_CASES.items():
            suite = ET.Element("testsuite", tests=str(len(cases)))
            props = ET.SubElement(suite, "properties")
            for key, value in properties.items():
                ET.SubElement(props, "property", name=key, value=value)
            for case in sorted(cases):
                ET.SubElement(suite, "testcase", classname=name, name=case)
            ET.ElementTree(suite).write(reports / f"TEST-{name}.xml")
        summary = reports / "failsafe-summary.xml"
        write(summary, '<failsafe-summary result="null" timeout="false"><completed>5</completed>'
              '<failures>0</failures><errors>0</errors><skipped>0</skipped></failsafe-summary>')
        log = "\n".join(f"[INFO] Running {name}" for name in managed.REQUIRED_CASES)
        log += f"\nDatabase container ready: jdbc:{DATABASE}:synthetic\n[INFO] BUILD SUCCESS\n"
        receipt = managed.verify_reports(self.source, log, SERVER, DATABASE)
        self.assertEqual(receipt["passed"], 5)
        self.assertEqual(receipt["xml_sha256"][summary.relative_to(self.source).as_posix()],
                         hashlib.sha256(summary.read_bytes()).hexdigest())
        with self.assertRaisesRegex(ValueError, "Missing stock database startup"):
            managed.verify_reports(self.source, log.replace("Database container ready", "Database failed"), SERVER, DATABASE)
        with self.assertRaisesRegex(ValueError, "Wrong ratchet.test.db.type"):
            managed.verify_reports(self.source, log, SERVER, "mysql")
        write(summary, summary.read_text().replace("<completed>5", "<completed>4"))
        with self.assertRaisesRegex(ValueError, "summary disagrees"):
            managed.verify_reports(self.source, log, SERVER, DATABASE)

    def test_maven_failure_returns_process_status_and_writes_no_receipt(self):
        env = {
            "GITHUB_WORKSPACE": str(self.source), "RUNNER_TEMP": str(self.source),
            "GITHUB_EVENT_NAME": "workflow_dispatch", "MANAGED_SERVER": SERVER,
            "MANAGED_DATABASE": DATABASE, "MANAGED_RECIPE": RECIPE, "MAVEN_ARGS": "-V",
        }
        execute = managed.execute

        def fake_maven(command, log):
            self.assertEqual(command, RECIPE.split())
            return execute([sys.executable, "-c", "raise SystemExit(124)"], log)

        with patch.dict("os.environ", env, clear=True), patch.object(Path, "cwd", return_value=self.source), \
                patch.object(managed, "source_identity", return_value={}), patch.object(managed, "toolchain"), \
                patch.object(managed, "execute", side_effect=fake_maven):
            self.assertEqual(managed.main(), 124)
        self.assertFalse((self.source / "ratchet-managed/receipt.json").exists())
