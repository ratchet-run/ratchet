#!/usr/bin/env python3
"""Run and verify the focused Quarkus 4 tests for the selected database."""

import argparse
from pathlib import Path
import subprocess
import xml.etree.ElementTree as ET

from affected_lanes import LANES


QUARKUS_ROOT = Path("integrations/ratchet-quarkus")
LIFECYCLE_TESTS = {
    ("integration-tests", "QuarkusJobLifecycleTckTest"): (
        "submit_thenStartsAndCompletes",
        "submit_failingTaskTransitionsToFailed",
    ),
}
SQL_TESTS = {
    ("integration-tests", "SqlStoreTransactionBindingsTest"): (
        "resolvesEveryStoreMethodInsideRealJtaBoundary",
        "honorsRollbackExceptionsOnCreateAndCreateOrAdvance",
    ),
}
MONGO_TESTS = {
    ("v4/mongodb-deployment", "MongoOnlyBootTest"): ("bootsMongoStoreWithoutJpa",),
}
POSTGRES_TESTS = {
    ("integration-tests", "NamedSeedTest"): ("honorsExplicitRatchetSeed",),
    ("integration-tests", "DefaultSeedTest"): ("runsApplicationSeedOnce",),
    ("integration-tests", "RatchetQuarkusSmokeTest"): (
        "applicationDefaultPersistenceUnitCoexistsWithRatchet",
    ),
    ("integration-tests", "PostgresqlReturningMutationTest"): (
        "flushesBatchChangesBeforeReturningAndRollsBackMutation",
    ),
    ("v4/core-deployment", "RatchetNativeLambdaProcessorTest"): (
        "tracksLexicalMethodsOverloadsAndMarkerInterfaces",
        "skipsCompilerDeserializeReplayAndOrdinaryNonSerializableLambdas",
        "ordinaryJvmWriteReplaceReportsSameLexicalOwnerAndFunctionalInterface",
        "keepsApplicationAndDependencyScopeAndReadsOnlyRuntimeBytes",
        "detectsInitializerLambdasForCapturingClassRegistration",
    ),
}


def expected_tests(database):
    expected = LIFECYCLE_TESTS | (MONGO_TESTS if database == "mongodb" else SQL_TESTS)
    if database == "postgres":
        expected.update(POSTGRES_TESTS)
    return expected


def test_selector(suite, methods):
    if suite in {"QuarkusJobLifecycleTckTest", "MongoOnlyBootTest", "RatchetNativeLambdaProcessorTest"}:
        return suite
    return f"{suite}#{'+'.join(methods)}"


def verify_reports(extension_root, expected):
    for (module, suite), methods in expected.items():
        report_dir = extension_root / module / "target" / "surefire-reports"
        reports = list(report_dir.glob(f"TEST-*.{suite}.xml"))
        if len(reports) != 1:
            raise SystemExit(f"Expected one {suite} report in {report_dir}, found {len(reports)}.")
        cases = ET.parse(reports[0]).getroot().findall("testcase")
        passed = {
            case.attrib["name"].split("(", 1)[0]
            for case in cases
            if not any(case.find(tag) is not None for tag in ("failure", "error", "skipped"))
        }
        missing = sorted(set(methods) - passed)
        if missing:
            raise SystemExit(f"{suite} did not pass: {', '.join(missing)}")
        print(f"{suite}: {len(methods)} expected tests passed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    profiles = {row["profile"]: row["db"] for row in LANES["quarkus_jvm_v4"]}
    parser.add_argument("profiles", choices=profiles)
    profile = parser.parse_args().profiles
    expected = expected_tests(profiles[profile])
    selectors = ",".join(test_selector(suite, methods) for (_, suite), methods in expected.items())
    subprocess.run(
        ["mvn", "-B", "-ntp", "-Dspotbugs.skip=true",
         "-pl", ":ratchet-quarkus-integration-tests", "-am",
         "-Dsurefire.failIfNoSpecifiedTests=false", "-Dit.test=ZZZ_NoMatch",
         "-Dfailsafe.failIfNoSpecifiedTests=false",
         f"-P{profile}", f"-Dtest={selectors}",
         "clean", "verify"],
        check=True,
    )
    # Upstream reactor modules have no matching tests, so Surefire cannot be
    # configured to fail on every missing match. Check the concrete cases here.
    verify_reports(QUARKUS_ROOT, expected)


if __name__ == "__main__":
    main()
