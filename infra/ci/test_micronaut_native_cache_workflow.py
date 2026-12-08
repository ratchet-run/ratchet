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


class MicronautJvmCacheWorkflowTest(unittest.TestCase):
    def test_mn4_jvm_writer_warms_managed_mysql_dependencies_before_saving(self):
        steps = job_steps("micronaut-consumer")
        restore, shared = [step for step in steps if step.startswith("uses: actions/cache/restore")]
        seed = next(step for step in steps if step.startswith("name: Seed the lane repository"))
        cleanup = next(step for step in steps if step.startswith("name: Remove cached Ratchet artifacts"))
        save, = [step for step in steps if step.startswith("uses: actions/cache/save")]
        stage = next(step for step in steps if step.startswith("name: Stage Micronaut artifacts"))
        verify = next(step for step in steps if step.startswith("name: Verify independent"))
        warm = next(step for step in steps if step.startswith("name: Warm the cache for every store"))
        mn4_warmers = [step for step in steps if step.startswith("name: Warm the managed Micronaut 4")]
        self.assertEqual(len(mn4_warmers), 1, "the MN4 JVM cache needs the managed MySQL warmer")
        mn4, = mn4_warmers
        mn5 = next(step for step in steps if step.startswith("name: Warm the managed Micronaut 5"))
        prune = next(step for step in steps if step.startswith("name: Keep Ratchet artifacts out"))
        stage_java, consumer_java = [step for step in steps if step.startswith("uses: actions/setup-java")]
        self.assertEqual(setting(stage_java, "java-version"), "'17'")
        self.assertEqual(setting(consumer_java, "java-version"), "${{ matrix.java }}")
        self.assertEqual(dict(MICRONAUT_VERSIONS)["mn4"], 17)
        order = [steps.index(step) for step in (stage_java, restore, shared, seed, cleanup, stage, consumer_java, verify,
                                               warm, mn4, mn5, prune, save)]
        self.assertEqual(order, sorted(order))

        prefix = "m2-micronaut-consumer-${{ runner.os }}-"
        self.assertEqual(setting(restore, "key"), prefix + "${{ matrix.lane }}-all-stores-"
                         "${{ format('{0}-', hashFiles(matrix.lane == 'mn5' && "
                         "'infra/ci/warm-micronaut5-mysql.sh' || 'infra/ci/warm-micronaut-mysql.sh')) }}"
                         "${{ hashFiles('**/pom.xml', 'infra/ci/warm-consumer-cache.sh') }}")
        fallback_keys = re.findall(r"(?m)^ {12}(\S.*)$", restore.split("restore-keys: |")[1])
        self.assertEqual(fallback_keys, [prefix + "${{ matrix.lane }}-", prefix])
        self.assertEqual(setting(restore, "path"), "${{ runner.temp }}/ratchet-staged-repository")
        self.assertEqual(setting(save, "key"), "${{ steps.m2.outputs.cache-primary-key }}")
        self.assertEqual(setting(save, "path"), setting(restore, "path"))

        writer_guard = ("github.event_name == 'push' && github.ref == 'refs/heads/main' && "
                        "steps.m2.outputs.cache-hit != 'true' && matrix.store == 'postgresql'")
        for step in (warm, prune, save):
            self.assertEqual(setting(step, "if"), writer_guard)
        self.assertEqual(setting(mn4, "if"), writer_guard + " && matrix.lane == 'mn4'")
        self.assertEqual(setting(mn5, "if"), writer_guard + " && matrix.lane == 'mn5'")
        self.assertEqual(mn4.partition("run: >-")[2].split(), [
            "bash", "infra/ci/warm-micronaut-mysql.sh", "mn4",
            '-Dmaven.repo.local="$RUNNER_TEMP/ratchet-staged-repository"',
        ])
        self.assertIn("bash infra/ci/warm-micronaut5-mysql.sh", mn5)

    def test_shared_cache_only_seeds_jvm_readers_on_a_complete_dedicated_miss(self):
        steps = job_steps("micronaut-consumer")
        _, shared = [step for step in steps if step.startswith("uses: actions/cache/restore")]
        seed = next(step for step in steps if step.startswith("name: Seed the lane repository"))
        fingerprint = next(step for step in job_steps("changes") if "id: cache-key" in step)
        warmer = next(step for step in job_steps("cache-warm")
                      if step.startswith("uses: actions/cache/restore"))
        self.assertEqual(setting(shared, "path"), setting(warmer, "path"))
        self.assertEqual(setting(shared, "key"), setting(fingerprint, "M2_SHARED_KEY"))
        self.assertEqual(setting(shared, "restore-keys"), "m2-shared-")
        self.assertEqual(setting(seed, "if"), "steps.shared-m2.outputs.cache-matched-key != ''")

        self.assertEqual(setting(shared, "if"), "steps.m2.outputs.cache-matched-key == '' && "
                         "!(github.event_name == 'push' && github.ref == 'refs/heads/main' "
                         "&& matrix.store == 'postgresql')")

    def test_shared_seed_replaces_a_partial_jvm_restore(self):
        seed = next(step for step in job_steps("micronaut-consumer")
                    if step.startswith("name: Seed the lane repository"))
        command = setting(seed, "run")
        if command == "|":
            command = seed.split("run: |\n", 1)[1]
        for partial in (False, True):
            with self.subTest(partial=partial), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                home, runner = root / "home", root / "runner"
                shared = home / ".m2/repository"
                staged = runner / "ratchet-staged-repository"
                shared.mkdir(parents=True)
                (shared / "shared.pom").write_text("shared Maven descriptor")
                (home / ".m2/settings.xml").touch()
                runner.mkdir()
                (runner / "unrelated").touch()
                if partial:
                    staged.mkdir()
                    (staged / "partial.pom").touch()
                subprocess.run(["bash", "-eu", "-c", command], check=True,
                               env={**os.environ, "HOME": str(home), "RUNNER_TEMP": str(runner)})
                self.assertEqual({path.name for path in staged.iterdir()}, {"shared.pom"})
                self.assertEqual((staged / "shared.pom").read_text(), "shared Maven descriptor")
                self.assertFalse(shared.exists())
                self.assertTrue((home / ".m2/settings.xml").is_file())
                self.assertTrue((runner / "unrelated").is_file())

    def test_mn4_jvm_warmer_requires_the_managed_protobuf_jar_and_pom(self):
        script = Path(__file__).with_name("warm-micronaut-mysql.sh")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            maven = root / "mvn"
            maven.write_text("""#!/usr/bin/env bash
set -eu
printf '%s\n' "$@" > "$MAVEN_LOG"
for argument; do
    if [[ $argument == -DoutputDirectory=* ]]; then output=${argument#*=}; fi
done
printf jar > "$output/protobuf-java-3.25.8.jar"
if [[ $PROTOBUF_POM == present ]]; then
    printf pom > "$output/protobuf-java-3.25.8.pom"
fi
""")
            maven.chmod(0o755)
            log = root / "maven.log"
            environment = {**os.environ, "PATH": str(root) + os.pathsep + os.environ["PATH"],
                           "MAVEN_LOG": str(log), "TMPDIR": str(root)}
            command = ["bash", str(script), "mn4", "-Dmaven.repo.local=jvm-repo"]
            missing = subprocess.run(command, env={**environment, "PROTOBUF_POM": "missing"},
                                     capture_output=True, text=True)
            self.assertEqual(missing.returncode, 1, missing.stderr)
            self.assertIn("and its matching POM", missing.stderr)
            complete = subprocess.run(command, env={**environment, "PROTOBUF_POM": "present"},
                                      check=True, capture_output=True, text=True)
            self.assertIn("mn4 MySQL consumer resolved protobuf-java-3.25.8.jar and protobuf-java-3.25.8.pom",
                          complete.stdout)
            *arguments, destination = log.read_text().splitlines()
            self.assertEqual(arguments, [
                "-B", "-ntp", "-Dmaven.repo.local=jvm-repo", "-f",
                "integrations/ratchet-micronaut/consumer-tests/pom.xml", "-Pmn4", "-Dstore=mysql",
                "-pl", ":sql-consumer", "-am", "test-compile", "dependency:copy-dependencies",
                "-DincludeGroupIds=com.google.protobuf", "-DincludeArtifactIds=protobuf-java",
                "-Dmdep.copyPom=true",
            ])
            self.assertTrue(destination.startswith("-DoutputDirectory=" + str(root)))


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
        fingerprint = ("${{ hashFiles('**/pom.xml', 'infra/ci/warm-consumer-cache.sh', "
                       "'infra/ci/warm-micronaut5-mysql.sh') }}")
        self.assertEqual(setting(native, "key"), lane_prefix + "mn4-all-stores-" + fingerprint)
        prefixes = re.findall(r"(?m)^ {12}(\S.*)$", native.split("restore-keys: |")[1])
        self.assertEqual(prefixes, [
            lane_prefix + "mn5-all-stores-" + fingerprint,
            lane_prefix + "mn4-",
            lane_prefix + "mn5-",
        ])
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

    def test_main_mn4_postgresql_publishes_canonical_key_on_exact_miss(self):
        steps = job_steps("micronaut-native")
        native = next(step for step in steps if step.startswith("uses: actions/cache/restore"))
        stage = next(step for step in steps if step.startswith("name: Stage Micronaut artifacts"))
        verify = next(step for step in steps if step.startswith("name: Build and verify native"))
        warm = next(step for step in steps if step.startswith("name: Warm the cache for every store"))
        managed = next(step for step in steps if step.startswith("name: Warm managed dependencies"))
        prune = next(step for step in steps if step.startswith("name: Keep Ratchet artifacts out"))
        save, = [step for step in steps if step.startswith("uses: actions/cache/save")]
        before_save = [steps.index(step) for step in (stage, verify, warm, managed, prune, save)]
        self.assertEqual(before_save, sorted(before_save))
        writer_guard = ("github.event_name == 'push' && github.ref == 'refs/heads/main' && "
                        "steps.m2.outputs.cache-hit != 'true' && matrix.store == 'postgresql' "
                        "&& matrix.lane == 'mn4'")
        # A legacy cache match suppresses the shared seed, yet the exact miss still republishes.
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
