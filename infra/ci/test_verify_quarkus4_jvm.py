from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

from affected_lanes import LANES
import verify_quarkus4_jvm as checker


class Quarkus4JvmReportTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.expected = {("integration-tests", "ExampleTest"): ("boots", "submits")}
        self.reports = self.root / "integration-tests" / "target" / "surefire-reports"
        self.reports.mkdir(parents=True)
        self.report = self.reports / "TEST-example.ExampleTest.xml"

    def write_report(self, *, submissions=True, unsuccessful=None, path=None):
        suite = ET.Element("testsuite")
        ET.SubElement(suite, "testcase", name="boots")
        if submissions:
            submit = ET.SubElement(suite, "testcase", name="submits(String)[1]")
            if unsuccessful:
                ET.SubElement(submit, unsuccessful)
        ET.ElementTree(suite).write(path or self.report, encoding="unicode")

    def test_all_required_methods_pass(self):
        self.write_report()
        with redirect_stdout(StringIO()) as output:
            checker.verify_reports(self.root, self.expected)
        self.assertIn("ExampleTest: 2 expected tests passed.", output.getvalue())

    def test_missing_report_fails(self):
        with self.assertRaisesRegex(SystemExit, "Expected one ExampleTest report.*found 0"):
            checker.verify_reports(self.root, self.expected)

    def test_duplicate_reports_fail(self):
        self.write_report()
        self.write_report(path=self.reports / "TEST-other.ExampleTest.xml")
        with self.assertRaisesRegex(SystemExit, "Expected one ExampleTest report.*found 2"):
            checker.verify_reports(self.root, self.expected)

    def test_invalid_report_fails(self):
        self.report.write_text("<testsuite>")
        with self.assertRaises(ET.ParseError):
            checker.verify_reports(self.root, self.expected)

    def test_missing_required_method_fails(self):
        self.write_report(submissions=False)
        with self.assertRaisesRegex(SystemExit, "ExampleTest did not pass: submits"):
            checker.verify_reports(self.root, self.expected)

    def test_unsuccessful_required_method_fails(self):
        for outcome in ("failure", "error", "skipped"):
            with self.subTest(outcome=outcome):
                self.write_report(unsuccessful=outcome)
                with self.assertRaisesRegex(SystemExit, "ExampleTest did not pass: submits"):
                    checker.verify_reports(self.root, self.expected)

    def test_only_postgres_requires_both_seed_profiles(self):
        for row in LANES["quarkus_jvm_v4"]:
            with self.subTest(database=row["db"]):
                expected = checker.expected_tests(row["db"])
                for suite, method in (
                    ("DefaultSeedTest", "runsApplicationSeedOnce"),
                    ("NamedSeedTest", "honorsExplicitRatchetSeed"),
                ):
                    key = ("integration-tests", suite)
                    if row["db"] == "postgres":
                        self.assertEqual(expected[key], (method,))
                    else:
                        self.assertNotIn(key, expected)

    def test_lambda_processor_runs_once_in_quarkus4_postgresql(self):
        suite = "RatchetNativeLambdaProcessorTest"
        for row in LANES["quarkus_jvm_v4"]:
            with (
                self.subTest(database=row["db"]),
                patch.object(sys, "argv", ["verify", row["profile"]]),
                patch.object(checker.subprocess, "run") as maven,
                patch.object(checker, "verify_reports") as verify,
            ):
                checker.main()
                args = maven.call_args.args[0]
                self.assertIn(f"-P{row['profile']}", args)
                test_option = next(arg for arg in args if arg.startswith("-Dtest="))
                selectors = test_option.split("=", 1)[1].split(",")
                expected = verify.call_args.args[1]
                if row["db"] == "postgres":
                    self.assertEqual(selectors.count(suite), 1)
                    self.assertIn(
                        "detectsInitializerLambdasForCapturingClassRegistration",
                        expected[("v4/core-deployment", suite)],
                    )
                else:
                    self.assertFalse(any(selector.startswith(suite) for selector in selectors))
                    self.assertNotIn(("v4/core-deployment", suite), expected)


if __name__ == "__main__":
    unittest.main()
