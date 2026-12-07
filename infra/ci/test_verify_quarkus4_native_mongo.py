from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET

from verify_quarkus4_native_mongo import EXPECTED_CASES, verify


class Quarkus4NativeMongoReportTest(unittest.TestCase):
    case = "methodReferenceJobExecutesInNativeMongoApp"

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.target = Path(temporary.name)
        self.metadata = self.target / "quarkus-artifact.properties"
        self.metadata.write_text("type=native\n")
        self.runner = self.target / "example-runner"
        self.runner.write_bytes(b"\x7fELF")
        reports = self.target / "failsafe-reports"
        reports.mkdir()
        self.report = reports / "TEST-run.ratchet.quarkus.it.RatchetQuarkusMongoNativeIT.xml"

    def write_report(self, *, cases=None, unsuccessful=None):
        suite = ET.Element("testsuite")
        for name in sorted(EXPECTED_CASES) if cases is None else cases:
            case = ET.SubElement(suite, "testcase", name=name)
            if name == self.case and unsuccessful:
                ET.SubElement(case, unsuccessful)
        ET.ElementTree(suite).write(self.report, encoding="unicode")

    def test_elf_file_and_all_required_cases_pass(self):
        self.write_report()
        with redirect_stdout(StringIO()) as output:
            verify(self.target)
        self.assertIn("passed all", output.getvalue())

    def test_non_native_artifact_metadata_fails(self):
        self.write_report()
        self.metadata.write_text("type=jar\n")
        with self.assertRaisesRegex(SystemExit, "Quarkus did not package a native executable"):
            verify(self.target)

    def test_missing_or_duplicate_executable_fails(self):
        self.write_report()
        self.runner.unlink()
        with self.assertRaisesRegex(SystemExit, "Expected one native runner, found 0"):
            verify(self.target)
        self.runner.write_bytes(b"\x7fELF")
        (self.target / "second-runner").write_bytes(b"\x7fELF")
        with self.assertRaisesRegex(SystemExit, "Expected one native runner, found 2"):
            verify(self.target)

    def test_invalid_executable_fails(self):
        self.write_report()
        self.runner.write_bytes(b"invalid")
        with self.assertRaisesRegex(SystemExit, "missing the ELF header"):
            verify(self.target)

    def test_missing_report_fails(self):
        with self.assertRaises(FileNotFoundError):
            verify(self.target)

    def test_invalid_report_fails(self):
        self.report.write_text("<testsuite>")
        with self.assertRaises(ET.ParseError):
            verify(self.target)

    def test_missing_required_case_fails(self):
        for name in (self.case, "submissionDoesNotDependOnInjectionShape(String)[9]",
                     "submissionDoesNotDependOnInjectionShape(String)[10]"):
            with self.subTest(name=name):
                self.write_report(cases=EXPECTED_CASES - {name})
                with self.assertRaisesRegex(SystemExit, "Missing or unsuccessful"):
                    verify(self.target)

    def test_duplicate_case_fails(self):
        self.write_report(cases=[*EXPECTED_CASES, self.case])
        with self.assertRaisesRegex(SystemExit, "Expected .* passing MongoDB native cases"):
            verify(self.target)

    def test_unsuccessful_required_case_fails(self):
        for outcome in ("failure", "error", "skipped"):
            with self.subTest(outcome=outcome):
                self.write_report(unsuccessful=outcome)
                with self.assertRaisesRegex(SystemExit, self.case):
                    verify(self.target)


if __name__ == "__main__":
    unittest.main()
