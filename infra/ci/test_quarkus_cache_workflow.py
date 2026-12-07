from pathlib import Path
import re
import runpy
import subprocess
import unittest
from unittest.mock import call, patch
import xml.etree.ElementTree as ET

from test_spring_cache_workflow import job_block, job_steps, setting, shared_cache_key


class QuarkusCacheWorkflowTest(unittest.TestCase):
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

        native = job_steps("quarkus-extension-native")
        native_restore, = [step for step in native if step.startswith("uses: actions/cache/restore")]
        native_save, = [step for step in native if step.startswith("uses: actions/cache/save")]
        self.assertEqual(setting(native_restore, "key"),
                         "m2-quarkus-ext-native-${{ matrix.cache }}-${{ hashFiles('**/pom.xml') }}")
        self.assertEqual(setting(native_save, "if"),
                         "github.event_name == 'push' && github.ref == 'refs/heads/main' && steps.m2.outputs.cache-hit != 'true'")

        workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
        self.assertIn("'infra/ci/warm_quarkus_jvm.py'", shared_cache_key())
        for workflow in workflows.glob("*.yml"):
            keys = re.findall(r"(?m)^ +(?:key|M2_SHARED_KEY): (m2-shared-.+)$", workflow.read_text())
            for key in keys:
                self.assertEqual(key, shared_cache_key(), workflow.name)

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
