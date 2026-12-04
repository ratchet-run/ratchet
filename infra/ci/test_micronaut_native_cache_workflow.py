import os
from pathlib import Path
import re
import runpy
import subprocess
import tempfile
import unittest
from unittest.mock import call, patch

from affected_lanes import MICRONAUT_VERSIONS


WORKFLOW = (Path(__file__).resolve().parents[2] / ".github/workflows/ci.yml").read_text()


def job_steps(job):
    # Read the inline steps without adding a YAML dependency to workflow-lint.
    block = re.search(rf"(?ms)^  {job}:\n(.*?)(?=^  [\w-]+:|\Z)", WORKFLOW)[1]
    return re.split(r"(?m)^      - ", block)[1:]


def setting(step, name):
    return re.search(rf"(?m)^\s*{name}: (.+)$", step)[1]


class MicronautNativeCacheWorkflowTest(unittest.TestCase):
    def test_each_native_writer_resolves_every_store_for_both_lanes(self):
        script = Path(__file__).with_name("warm-consumer-cache.sh").resolve()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            maven = root / "mvn"
            maven.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$*" >> "$MAVEN_LOG"\n')
            maven.chmod(0o755)
            log = root / "maven.log"
            for writer, _ in MICRONAUT_VERSIONS:
                with self.subTest(writer=writer):
                    log.write_text("")
                    subprocess.run(["bash", str(script), "micronaut", writer, "native-repo", "native"],
                                   check=True, env={**os.environ, "PATH": str(root) + os.pathsep + os.environ["PATH"],
                                                    "MAVEN_LOG": str(log)})
                    install, *resolves = log.read_text().splitlines()
                    self.assertIn(" -Pgithub -am install ", install)
                    self.assertCountEqual(resolves, [
                        "-B -ntp -Dmaven.repo.local=native-repo "
                        "-f integrations/ratchet-micronaut/consumer-tests/pom.xml "
                        f"-Dgoogle-java-format.version=1.35.0 -pl :{module}-consumer -am "
                        f"-Dstore={store} -P{lane},native dependency:go-offline"
                        for lane, _ in MICRONAUT_VERSIONS
                        for store, module in (("mysql", "sql"), ("postgresql", "sql"), ("mongodb", "mongodb"),
                                              ("oracle", "sql"), ("sqlserver", "sql"))
                    ])

    @patch("subprocess.run")
    def test_shared_writer_validates_each_consumer_model_before_saving(self, run):
        steps = job_steps("cache-warm")
        warm = [step for step in steps if "run: python3 infra/ci/warm_micronaut_models.py" in step]
        self.assertEqual(len(warm), 1, "the shared cache must warm the Micronaut consumer models")
        save, = [step for step in steps if step.startswith("uses: actions/cache/save")]
        self.assertEqual(setting(warm[0], "if"), "steps.m2.outputs.cache-hit != 'true'")
        self.assertLess(steps.index(warm[0]), steps.index(save))
        runpy.run_module("warm_micronaut_models", run_name="__main__")
        self.assertEqual(run.call_args_list, [
            call(["mvn", "-B", "-ntp", "-N", "-f", "integrations/ratchet-micronaut/consumer-tests/pom.xml",
                  "-P" + lane, "-Denforcer.skip=true", "validate"], check=True)
            for lane, _ in MICRONAUT_VERSIONS
        ])

    def test_shared_cache_only_seeds_a_complete_native_miss(self):
        steps = job_steps("micronaut-native")
        native, shared = [step for step in steps if step.startswith("uses: actions/cache/restore")]
        warmer = next(step for step in job_steps("cache-warm")
                      if step.startswith("uses: actions/cache/restore"))
        lane_prefix = "m2-micronaut-native-v3-${{ runner.os }}-"
        self.assertEqual(setting(native, "key"),
                         lane_prefix + "${{ matrix.lane }}-all-stores-${{ hashFiles('**/pom.xml', "
                         "'infra/ci/warm-consumer-cache.sh', 'infra/ci/warm-micronaut5-mysql.sh') }}")
        prefixes = re.findall(r"(?m)^ {12}(\S.*)$", native.split("restore-keys: |")[1])
        self.assertEqual(prefixes, [lane_prefix + "${{ matrix.lane }}-", lane_prefix])
        self.assertEqual(setting(shared, "if"), "steps.m2.outputs.cache-matched-key == ''")
        self.assertEqual(setting(shared, "path"), setting(warmer, "path"))
        self.assertEqual(setting(warmer, "key"), "${{ needs.changes.outputs.m2_shared_key }}")
        fingerprint = next(step for step in job_steps("changes") if "id: cache-key" in step)
        self.assertEqual(setting(shared, "key"), setting(fingerprint, "M2_SHARED_KEY"))
        self.assertEqual(setting(shared, "restore-keys"), "m2-shared-")

        seed = next(step for step in steps if step.startswith("name: Seed the native repository"))
        cleanup = next(step for step in steps if step.startswith("name: Remove cached Ratchet artifacts"))
        stage = next(step for step in steps if step.startswith("name: Stage Micronaut artifacts"))
        self.assertEqual(setting(seed, "if"), "steps.shared-m2.outputs.cache-matched-key != ''")
        before_stage = [steps.index(step) for step in (native, shared, seed, cleanup, stage)]
        self.assertEqual(before_stage, sorted(before_stage))

        warm = next(step for step in steps if step.startswith("name: Warm the cache for every store"))
        managed = next(step for step in steps if step.startswith("name: Warm managed dependencies"))
        prune = next(step for step in steps if step.startswith("name: Keep Ratchet artifacts out"))
        save, = [step for step in steps if step.startswith("uses: actions/cache/save")]
        before_save = [steps.index(step) for step in (stage, warm, managed, prune, save)]
        self.assertEqual(before_save, sorted(before_save))
        writer_guard = ("github.event_name == 'push' && github.ref == 'refs/heads/main' && "
                        "steps.m2.outputs.cache-hit != 'true' && matrix.store == 'postgresql'")
        for step in (warm, managed, prune, save):
            self.assertEqual(setting(step, "if"), writer_guard)
        self.assertIn("bash infra/ci/warm-micronaut5-mysql.sh", managed)
        self.assertEqual(setting(save, "path"), setting(native, "path"))
        self.assertEqual(setting(save, "key"), "${{ steps.m2.outputs.cache-primary-key }}")

    def test_seed_and_cleanup_use_the_isolated_native_repository(self):
        steps = job_steps("micronaut-native")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            shared = root / ".m2/repository"
            native = root / "ratchet-micronaut-native-repository"
            (shared / "run/ratchet").mkdir(parents=True)
            (shared / "dependency.pom").write_bytes(b"third-party")
            sibling = root / "other-repository/run/ratchet"
            sibling.mkdir(parents=True)
            for name in ("Seed the native repository", "Remove cached Ratchet artifacts",
                         "Keep Ratchet artifacts out"):
                step = next(step for step in steps if step.startswith("name: " + name))
                subprocess.run(["bash", "-eu", "-c", setting(step, "run")], check=True,
                               env={**os.environ, "HOME": str(root), "RUNNER_TEMP": str(root)})
                self.assertFalse(shared.exists())
                self.assertEqual((native / "dependency.pom").read_bytes(), b"third-party")
                self.assertTrue(sibling.is_dir())
                if name != "Seed the native repository":
                    self.assertFalse((native / "run/ratchet").exists())
                if name == "Remove cached Ratchet artifacts":
                    (native / "run/ratchet").mkdir()  # Model newly staged artifacts.
