#!/usr/bin/env python3
"""Require the Quarkus 4 MongoDB executable and its complete native test report."""

from pathlib import Path
import xml.etree.ElementTree as ET

from affected_lanes import QUARKUS


EXPECTED_CASES = {
    "capturedRecordArgumentJobExecutesInNativeMongoApp",
    "capturedStringArgumentJobExecutesInNativeMongoApp",
    "classPolicyRejectsDisallowedJobTargetInNativeMongoApp",
    "methodReferenceJobExecutesInNativeMongoApp",
    "nettyClientSslPreservesProtocolAndHostnameVerification",
    "recurringJobRegisteredViaOnRuntimeStartExecutesInNativeMongoApp",
    "savesFailedJobLogs",
    "unmanagedSubmitterJobExecutesInNativeMongoApp",
    *(f"submissionDoesNotDependOnInjectionShape(String)[{case}]" for case in range(1, 11)),
}


def verify(target):
    artifact = (target / "quarkus-artifact.properties").read_text().splitlines()
    if "type=native" not in artifact:
        raise SystemExit("Quarkus did not package a native executable.")
    executables = list(target.glob("*-runner"))
    if len(executables) != 1:
        raise SystemExit(f"Expected one native runner, found {len(executables)}.")
    with executables[0].open("rb") as runner:
        if runner.read(4) != b"\x7fELF":
            raise SystemExit(f"{executables[0]} is missing the ELF header.")

    report = target / "failsafe-reports" / "TEST-run.ratchet.quarkus.it.RatchetQuarkusMongoNativeIT.xml"
    cases = ET.parse(report).getroot().findall("testcase")
    passed = {
        case.attrib["name"]
        for case in cases
        if not any(case.find(tag) is not None for tag in ("failure", "error", "skipped"))
    }
    if len(cases) != len(EXPECTED_CASES) or passed != EXPECTED_CASES:
        missing = sorted(EXPECTED_CASES - passed)
        unexpected = sorted(passed - EXPECTED_CASES)
        raise SystemExit(f"Expected {len(EXPECTED_CASES)} passing MongoDB native cases, found {len(cases)}. "
                         f"Missing or unsuccessful: {missing}. Unexpected passing cases: {unexpected}.")
    print(f"Quarkus 4 MongoDB native executable passed all {len(passed)} expected cases.")


if __name__ == "__main__":
    verify(Path(QUARKUS) / "target")
