from pathlib import Path
import re
import runpy
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import call, patch
import xml.etree.ElementTree as ET

from test_spring_cache_workflow import job_block, job_steps, setting, shared_cache_key


class QuarkusCacheWorkflowTest(unittest.TestCase):
    def test_quarkus4_mysql_cache_fallback_and_single_writer(self):
        steps = job_steps("quarkus4-extension-verify")
        restore, = [step for step in steps if step.startswith("uses: actions/cache/restore")]
        self.assertEqual(
            setting(restore, "key"),
            "m2-quarkus-ext-v4-mysql-v2-${{ hashFiles('**/pom.xml', "
            "'!/integrations/ratchet-spring-boot/consumer-tests/**', '.mvn/**', 'mvnw', "
            "'infra/ci/affected_lanes.py', 'infra/ci/verify_quarkus4_jvm.py', "
            "'infra/ci/warm_quarkus4_mysql.py') }}",
        )
        fallbacks = restore.split("restore-keys: |\n", 1)[1].strip().splitlines()
        self.assertEqual(
            [entry.strip() for entry in fallbacks[:2]],
            [
                "m2-quarkus-ext-v4-mysql-v1-${{ hashFiles('**/pom.xml', 'infra/ci/warm_quarkus4_mysql.py') }}",
                "m2-quarkus-ext-v4-${{ hashFiles('**/pom.xml') }}",
            ],
        )
        verify = next(step for step in steps if "run: python3 infra/ci/verify_quarkus4_jvm.py" in step)
        warm = next(step for step in steps if "run: python3 infra/ci/warm_quarkus4_mysql.py" in step)
        purge = next(step for step in steps if "name: Keep Ratchet artifacts out" in step)
        save, = [step for step in steps if step.startswith("uses: actions/cache/save")]
        guard = (
            "github.event_name == 'push' && github.ref == 'refs/heads/main' && "
            "matrix.db == 'postgres' && steps.m2.outputs.cache-hit != 'true'"
        )
        for step in (warm, purge, save):
            self.assertEqual(setting(step, "if"), guard)
            self.assertNotIn("continue-on-error", step)
        self.assertEqual(setting(save, "key"), "${{ steps.m2.outputs.cache-primary-key }}")
        order = [steps.index(step) for step in (restore, verify, warm, purge, save)]
        self.assertEqual(order, sorted(order))
        self.assertNotIn("'infra/ci/warm_quarkus4_mysql.py'", shared_cache_key())

    @patch("subprocess.run")
    def test_quarkus4_mysql_warm_stages_and_verifies_only_the_mysql_test_model(self, run):
        script = Path(__file__).with_name("warm_quarkus4_mysql.py")
        integration = "integrations/ratchet-quarkus/integration-tests"
        ns = {"m": "http://maven.apache.org/POM/4.0.0"}
        pom = Path(integration).parent / "pom.xml"
        version = ET.parse(pom).findtext("m:properties/m:quarkus4.version", namespaces=ns)
        maven = "./mvnw" if Path("mvnw").is_file() else "mvn"
        reactor = [maven, "-B", "-ntp", "-pl", integration, "-Pquarkus4,db-mysql"]
        goal = f"io.quarkus:quarkus-maven-plugin:{version}:go-offline"
        expected = [
            call([*reactor, "-am", "-DskipTests", "-Dspotbugs.skip=true", "install"], check=True),
            call([*reactor, goal, "-Dmode=test"], check=True),
            call([*reactor, "-o", goal, "-Dmode=test"], check=True),
        ]
        with TemporaryDirectory() as home, patch.object(Path, "home", return_value=Path(home)):
            repository = Path(home) / ".m2/repository/io/quarkus"
            for artifact in ("quarkus-jdbc-mysql", "quarkus-jdbc-mysql-deployment"):
                directory = repository / artifact / version
                directory.mkdir(parents=True)
                for extension in ("jar", "pom"):
                    (directory / f"{artifact}-{version}.{extension}").write_text("fixture")
            runpy.run_path(str(script), run_name="__main__")
            self.assertEqual(run.call_args_list, expected)

            missing = directory / f"{artifact}-{version}.pom"
            missing.unlink()
            with self.assertRaisesRegex(SystemExit, re.escape(missing.name)):
                runpy.run_path(str(script), run_name="__main__")

            run.reset_mock()
            run.side_effect = [None, None, subprocess.CalledProcessError(1, expected[-1].args[0])]
            with self.assertRaises(subprocess.CalledProcessError):
                runpy.run_path(str(script), run_name="__main__")
            self.assertEqual(run.call_args_list, expected)

    def test_jvm_lanes_restore_only_and_the_shared_writer_warms_before_saving(self):
        producer = job_block("cache-warm")
        self.assertIn("github.event_name == 'push' && github.ref == 'refs/heads/main'", setting(producer, "if"))
        steps = job_steps("cache-warm")
        install = next(step for step in steps if "name: Resolve full reactor dependencies" in step)
        warm = next(step for step in steps if "run: python3 infra/ci/warm_quarkus_jvm.py" in step)
        purge = next(step for step in steps if "name: Keep Ratchet artifacts out" in step)
        save, = [step for step in steps if step.startswith("uses: actions/cache/save")]
        self.assertEqual(setting(warm, "if"), "steps.m2.outputs.cache-hit != 'true'")
        self.assertNotIn("continue-on-error:", warm)
        order = [steps.index(step) for step in (install, warm, purge, save)]
        self.assertEqual(order, sorted(order))

        jvm = job_steps("quarkus-extension-verify")
        restore, = [step for step in jvm if step.startswith("uses: actions/cache/restore")]
        self.assertEqual(setting(restore, "key"), shared_cache_key())
        self.assertEqual(setting(restore, "path"), setting(save, "path"))
        self.assertIn("m2-shared-", restore)
        self.assertIn("m2-quarkus-ext-${{ matrix.db }}-", restore)
        self.assertFalse(any("actions/cache/save" in step for step in jvm))

        workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
        self.assertIn("'infra/ci/warm_quarkus_jvm.py'", shared_cache_key())
        for workflow in workflows.glob("*.yml"):
            keys = re.findall(r"(?m)^ +(?:key|M2_SHARED_KEY): (m2-shared-.+)$", workflow.read_text())
            for key in keys:
                self.assertEqual(key, shared_cache_key(), workflow.name)

    def test_native_lanes_share_the_quarkus3_mongodb_cache(self):
        steps = job_steps("quarkus-extension-native")
        restore, = [step for step in steps if step.startswith("uses: actions/cache/restore")]
        smoke = next(step for step in steps if step.startswith("name: Native smoke test"))
        purge = next(step for step in steps if step.startswith("name: Keep Ratchet artifacts out"))
        save, = [step for step in steps if step.startswith("uses: actions/cache/save")]
        guard = (
            "github.event_name == 'push' && github.ref == 'refs/heads/main' && "
            "matrix.db == 'mongodb' && steps.m2.outputs.cache-hit != 'true'"
        )

        self.assertEqual(setting(restore, "id"), "m2")
        self.assertEqual(setting(restore, "key"),
                         "m2-quarkus-ext-native-mongo-${{ hashFiles('**/pom.xml') }}")
        fallbacks = re.findall(r"(?m)^ {12}(\S.*)$", restore.split("restore-keys: |\n", 1)[1])
        self.assertEqual(fallbacks,
                         ["m2-quarkus-ext-native-${{ matrix.cache }}-",
                          "${{ matrix.cache != 'mongo' && 'm2-quarkus-ext-native-mongo-' || '' }}",
                          "m2-quarkus-ext-", "m2-"])
        self.assertEqual(setting(purge, "if"), guard)
        self.assertEqual(setting(save, "if"), guard)
        self.assertEqual(setting(purge, "run"), 'rm -rf "$HOME/.m2/repository/run/ratchet"')
        self.assertEqual(setting(save, "path"), setting(restore, "path"))
        self.assertEqual(setting(save, "key"), "${{ steps.m2.outputs.cache-primary-key }}")
        order = [steps.index(step) for step in (restore, smoke, purge, save)]
        self.assertEqual(order, sorted(order))

    @patch("subprocess.run")
    def test_warmer_checks_every_jvm_test_model_offline(self, run):
        script = Path(__file__).with_name("warm_quarkus_jvm.py")
        runpy.run_path(str(script), run_name="__main__")
        integration = "integrations/ratchet-quarkus/integration-tests"
        pom = Path(integration).parent / "pom.xml"
        ns = {"m": "http://maven.apache.org/POM/4.0.0"}
        version = ET.parse(pom).findtext("m:properties/m:quarkus.version", namespaces=ns)
        goal = f"io.quarkus:quarkus-maven-plugin:{version}:go-offline"
        expected = [
            call(["mvn", "-B", "-ntp", *options, "-pl", integration, "-P" + profile, goal, "-Dmode=test"],
                 check=True)
            for options in ([], ["-o"])
            for profile in ("db-postgres", "db-mysql", "db-oracle", "db-sqlserver", "db-mongo")
        ]
        self.assertEqual(run.call_args_list, expected)

        run.reset_mock()
        run.side_effect = [None] * 5 + [subprocess.CalledProcessError(1, expected[5].args[0])]
        with self.assertRaises(subprocess.CalledProcessError):
            runpy.run_path(str(script), run_name="__main__")
        self.assertEqual(run.call_args_list, expected[:6])

    @patch("subprocess.run")
    def test_snapshot_uses_the_protected_shared_cache_and_safe_publisher_warm(self, run):
        workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
        snapshot = (workflows / "snapshot.yml").read_text()
        steps = re.split(r"(?m)^      - ", snapshot)[1:]
        setup = next(step for step in steps if step.startswith("uses: actions/setup-java"))
        restore, = [step for step in steps if step.startswith("uses: actions/cache/restore")]
        baseline = next(step for step in steps if step.startswith("uses: ./.github/actions/compatibility-baseline"))
        publish = next(step for step in steps if step.startswith("name: Publish snapshot"))
        self.assertNotIn("cache: maven", setup)
        for field, value in (
            ("server-id", "github"), ("server-username", "GITHUB_ACTOR"), ("server-password", "GITHUB_TOKEN"),
            ("gpg-private-key", "${{ secrets.MAVEN_GPG_PRIVATE_KEY }}"), ("gpg-passphrase", "MAVEN_GPG_PASSPHRASE"),
        ):
            self.assertEqual(setting(setup, field), value)
        self.assertEqual(setting(restore, "key"), shared_cache_key())
        self.assertEqual(setting(restore, "restore-keys"), "m2-shared-")
        self.assertNotIn("actions/cache/save", snapshot)
        order = [steps.index(step) for step in (setup, restore, baseline, publish)]
        self.assertEqual(order, sorted(order))

        writer = job_steps("cache-warm")
        warm = next(step for step in writer if "run: python3 infra/ci/warm_snapshot_publishing.py" in step)
        prune = next(step for step in writer if "name: Keep Ratchet artifacts out" in step)
        save, = [step for step in writer if step.startswith("uses: actions/cache/save")]
        self.assertEqual(setting(warm, "if"), "steps.m2.outputs.cache-hit != 'true'")
        self.assertNotIn("continue-on-error:", warm)
        self.assertEqual(setting(restore, "path"), setting(save, "path"))
        order = [writer.index(step) for step in (warm, prune, save)]
        self.assertEqual(order, sorted(order))
        self.assertIn("'infra/ci/warm_snapshot_publishing.py'", shared_cache_key())

        runpy.run_module("warm_snapshot_publishing", run_name="__main__")
        self.assertEqual(run.call_args_list, [
            call(["mvn", "-B", "-ntp", "-N", "org.apache.maven.plugins:maven-gpg-plugin:3.2.8:help",
                  "org.apache.maven.plugins:maven-deploy-plugin:3.1.4:help"], check=True),
            call(["mvn", "-B", "-ntp", "install", "-Pgithub,quarkus4-distribution", "-pl",
                  ":ratchet-quarkus-observability-integration-tests,:ratchet-quarkus4-deployment,"
                  ":ratchet-quarkus4-mongodb-deployment", "-am", "-DskipTests", "-Dspotbugs.skip=true"], check=True),
        ])
