import hashlib
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile

from test_micronaut_native_cache_workflow import job_steps, setting


CI = Path(__file__).resolve().parent
CHECKER = CI / "CheckJarManifests.java"
WRAPPER = CI / "run-consumer-build.sh"
BAD_MANIFEST = b"missing colon\r\n\r\n"
COMPILE = "[INFO] Compiling 5 source files with javac [debug release 17] to target/classes"
FAILURE = """[ERROR] COMPILATION ERROR :
[ERROR] cannot access example
  invalid header field (line 1)"""


def write_jar(path, manifest=b"Manifest-Version: 1.0\r\n\r\n"):
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as jar:
        jar.writestr("META-INF/MANIFEST.MF", manifest)
        jar.writestr("example/App.class", b"\xca\xfe\xba\xbe")
    return path


class JarCheckerTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.report = self.root / "damaged.txt"
        self.evidence = self.root / "evidence"
        self.repository = self.root / "repository"
        write_jar(self.repository / "healthy.jar")

    def check(self, *args):
        return subprocess.run(["java", CHECKER, "--report", self.report, "--evidence", self.evidence,
                               *args], capture_output=True, text=True)

    def test_reports_broken_manifest_and_non_zip_without_overwriting_evidence(self):
        malformed = write_jar(self.repository / "one/lib.jar", BAD_MANIFEST + b"x" * 64)
        with zipfile.ZipFile(malformed) as jar:
            self.assertIsNone(jar.testzip())
        broken = self.repository / "two/lib.jar"
        broken.parent.mkdir()
        broken.write_bytes(b"not a zip")

        result = self.check("--release", "17", self.repository)
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertCountEqual(self.report.read_text().splitlines(), [str(malformed), str(broken)])
        for jar in (malformed, broken):
            self.assertIn(f"DAMAGED {jar}\n", result.stdout)
            self.assertIn(hashlib.sha256(jar.read_bytes()).hexdigest(), result.stdout)
            copy = self.evidence / jar.relative_to(self.root)
            self.assertEqual(copy.read_bytes(), jar.read_bytes())
        self.assertIn("JarFile.getManifest(): java.io.IOException: invalid header field (line 1)", result.stdout)
        prefix = r"missing colon\x0d\x0a\x0d\x0a" + "x" * (64 - len(BAD_MANIFEST))
        self.assertIn(f"META-INF/MANIFEST.MF: {prefix}\n", result.stdout)
        self.assertIn("java.util.zip.ZipException", result.stdout)
        self.assertTrue(result.stdout.endswith("Checked 3 jars: 2 damaged.\n"))

    def test_single_jar_that_only_the_zip_file_system_rejects(self):
        path = write_jar(self.root / "bad-path.jar")
        with zipfile.ZipFile(path, "a") as jar:
            jar.writestr("example/./Other.class", b"")
        result = self.check("--release", "17", path)
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertNotIn("JarFile.getManifest()", result.stdout)
        self.assertIn("Zip file system (release 17)", result.stdout)
        self.assertEqual(self.report.read_text().splitlines(), [str(path)])
        self.assertEqual((self.evidence / path.name).read_bytes(), path.read_bytes())

    def test_healthy_tree_clears_report(self):
        self.report.write_text("stale\n")
        result = self.check("--release", "17", self.repository)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.report.read_text(), "")
        self.assertIn("Checked 1 jars: 0 damaged.", result.stdout)

    def test_missing_release_or_path_is_a_usage_error(self):
        for args in [(self.repository,), ("--release", "17", self.root / "missing")]:
            with self.subTest(args=args):
                result = self.check(*args)
                self.assertEqual(result.returncode, 2, result.stderr)


class ConsumerBuildTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repository = self.root / "maven repository"
        self.consumers = self.root / "consumer-tests"
        self.repository.mkdir()
        self.consumers.mkdir()
        self.evidence = self.root / "build-jar-check"
        self.retry = self.root / "build-retry.log"
        self.command = self.root / "mvn"
        self.command.write_text("""#!/usr/bin/env bash
set -eu
if [[ -s calls ]]; then
  echo retry >> calls
  rm -f consumer-tests/app/target/lib/app.jar
  echo "retry output"
  exit "$2"
fi
echo build >> calls
echo "$3" >&2
exit "$1"
""")
        self.command.chmod(0o755)

    def build(self, *, first=9, second=0, output=COMPILE + "\n" + FAILURE, wrapper=WRAPPER):
        result = subprocess.run(["bash", wrapper, "build.log", self.repository.name, self.consumers.name,
                                 "--", self.command, str(first), str(second), output],
                                cwd=self.root, capture_output=True, text=True)
        self.assertEqual((self.root / "build.log").read_text(), output + "\n")
        return result

    def assert_no_retry(self, result, status=9):
        self.assertEqual(result.returncode, status, result.stdout + result.stderr)
        self.assertEqual((self.root / "calls").read_text().splitlines(), ["build"])
        self.assertFalse(self.retry.exists())

    def assert_retry(self, result, status=0):
        self.assertEqual(result.returncode, status, result.stdout + result.stderr)
        self.assertEqual((self.root / "calls").read_text().splitlines(), ["build", "retry"])
        self.assertEqual(self.retry.read_text(), "retry output\n")

    def test_success_never_checks_jars(self):
        self.assert_no_retry(self.build(first=0), 0)
        self.assertFalse(self.evidence.exists())

    def test_header_error_without_compilation_error(self):
        self.assert_no_retry(self.build(output="invalid header field (line 1)"))
        self.assertFalse(self.evidence.exists())

    def test_unrelated_compilation_error(self):
        self.assert_no_retry(self.build(output="COMPILATION ERROR\ncannot find symbol"))
        self.assertFalse(self.evidence.exists())

    def test_healthy_jars_are_saved_before_retry_cleans_the_reactor(self):
        reactor = write_jar(self.consumers / "app/target/lib/app.jar")
        staged = write_jar(self.repository / "run/ratchet/core/1/core.jar")
        write_jar(self.repository / "third-party.jar")
        original = reactor.read_bytes()
        hashes = [f"{hashlib.sha256(jar.read_bytes()).hexdigest()}  {jar}" for jar in (reactor, staged)]
        result = self.build()
        self.assert_retry(result)
        self.assertIn("::warning title=Consumer compile retried::", result.stdout)
        self.assertIn("Checked 3 jars: 0 damaged.", result.stdout)
        self.assertFalse(reactor.exists())
        self.assertEqual((self.evidence / "reactor/app/target/lib/app.jar").read_bytes(), original)
        self.assertCountEqual((self.evidence / "sha256.txt").read_text().splitlines(), hashes)
        self.assertEqual((self.evidence / "damaged.txt").read_text(), "")

    def test_failed_retry_returns_second_status(self):
        result = self.build(output=FAILURE, second=7)
        self.assert_retry(result, 7)
        self.assertIn("::warning title=Consumer compile retried::", result.stdout)
        self.assertIn("::group::Check jar manifests for release 17", result.stdout)

    def test_deletes_only_damaged_dependencies_and_uses_first_release(self):
        jar = write_jar(self.repository / "org/example/lib.jar", BAD_MANIFEST)
        original = jar.read_bytes()
        healthy = write_jar(self.repository / "org/example/other.jar")
        result = self.build(output=COMPILE.replace("17", "11") + "\n" + COMPILE + "\n" + FAILURE)
        self.assert_retry(result)
        self.assertFalse(jar.exists())
        self.assertTrue(healthy.exists())
        copy = self.evidence / "damaged" / jar.relative_to(self.root)
        self.assertEqual(copy.read_bytes(), original)
        self.assertIn("Zip file system (release 11)", result.stdout)
        self.assertIn(f"::warning title=Damaged jar deleted::Deleted {jar}", result.stdout)

    def test_damaged_staged_jar_stops_build_even_with_damaged_dependency(self):
        staged = write_jar(self.repository / "run/ratchet/core/1/core.jar", BAD_MANIFEST)
        dependency = write_jar(self.repository / "org/lib.jar", BAD_MANIFEST)
        result = self.build()
        self.assert_no_retry(result)
        self.assertTrue(staged.exists())
        self.assertFalse(dependency.exists())
        self.assertIn(f"::error title=Damaged jar::Cannot repair {staged}", result.stdout)

    def test_damaged_reactor_jar_stops_build(self):
        jar = write_jar(self.consumers / "app/target/app.jar", BAD_MANIFEST)
        result = self.build()
        self.assert_no_retry(result)
        self.assertTrue(jar.exists())
        self.assertIn(f"::error title=Damaged jar::Cannot repair {jar}", result.stdout)
        self.assertEqual((self.evidence / "reactor/app/target/app.jar").read_bytes(), jar.read_bytes())

    def test_invalid_release_cannot_mark_a_multi_release_jar_as_damaged(self):
        jar = write_jar(self.repository / "lib.jar", b"Manifest-Version: 1.0\r\nMulti-Release: true\r\n\r\n")
        result = self.build(output=COMPILE.replace("17", "1234567890123") + "\n" + FAILURE)
        self.assert_no_retry(result)
        self.assertTrue(jar.exists())
        self.assertIn("::error title=Jar check failed::Checker exited with status 2", result.stdout)

    def test_checker_compile_failure_stops_build(self):
        wrapper = self.root / WRAPPER.name
        shutil.copyfile(WRAPPER, wrapper)
        (self.root / CHECKER.name).write_text("invalid Java source")
        result = self.build(wrapper=wrapper)
        self.assert_no_retry(result)
        self.assertIn("::error title=Jar check failed::", result.stdout)


class ConsumerBuildWorkflowTest(unittest.TestCase):
    def test_build_commands_and_artifacts(self):
        spring = "integrations/ratchet-spring-boot/consumer-tests"
        micronaut = "integrations/ratchet-micronaut/consumer-tests"
        for job, step, log, repository, consumers in [
            ("spring-boot-native", "Verify generated AOT application on the JVM",
             "aot-build", "ratchet-native-repository", spring),
            ("spring-boot-native", "Build and verify native executable",
             "native-build", "ratchet-native-repository", spring),
            ("micronaut-native", "Build and verify native Micronaut consumer",
             "micronaut-native-build", "ratchet-micronaut-native-repository", micronaut),
            ("spring-boot-micrometer", "Verify Micrometer scenario",
             "micrometer-build", "ratchet-micrometer-repository", spring),
        ]:
            with self.subTest(step=step):
                steps = job_steps(job)
                build = next(s for s in steps if s.startswith("name: " + step + "\n"))
                command = " ".join(build.split("run: |\n")[1].replace("\\\n", " ").split())
                self.assertIn(f'bash infra/ci/run-consumer-build.sh {log}.log '
                              f'"$RUNNER_TEMP/{repository}" {consumers} -- mvn ', command)
                upload = next(s for s in steps if "uses: actions/upload-artifact" in s)
                # A retry that passes leaves the job green, so the upload must not need a failure.
                self.assertEqual(setting(upload, "if"), "always()")
                paths = upload.split("path: |\n")[1].split()
                self.assertIn(f"{log}.log", paths)
                self.assertIn(f"{log}-retry.log", paths)
                self.assertIn(f"{log}-jar-check/", paths)

    def test_java_17_is_available_for_workflow_tests(self):
        steps = job_steps("workflow-lint")
        setup = next(s for s in steps if s.startswith("uses: actions/setup-java@v6"))
        tests = next(s for s in steps if s.startswith("name: Test dependency license policy and audit reporting"))
        self.assertEqual(setting(setup, "distribution"), "'temurin'")
        self.assertEqual(setting(setup, "java-version"), "'17'")
        self.assertLess(steps.index(setup), steps.index(tests))
