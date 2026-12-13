#!/usr/bin/env python3
"""Run the managed integration recipe and attest its reports and deployed store bytes."""
from io import BytesIO
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from zipfile import BadZipFile, ZipFile

SUITE = "testing/ratchet-testsuite"
LIFECYCLE = "run.ratchet.testsuite.tck.RiJobLifecycleIT"
LIFECYCLE_CASES = {"submit_thenStartsAndCompletes", "submit_failingTaskTransitionsToFailed"}
REQUIRED_CASES = {
    LIFECYCLE: LIFECYCLE_CASES,
    "run.ratchet.testsuite.tck.RiJobQueryIT": {
        "getJobDetail_returnsSubmittedJob", "getRecurringMasters_roundTripsIncludingPausedState"
    },
    "run.ratchet.testsuite.tck.RiSimpleWorkflowIT": {"thenChain_executesInDeclaredOrder"},
}
STORES = {"mysql", "postgresql", "mongodb", "oracle", "sqlserver"}
SERVICE_PREFIX = "META-INF/services/"
SQL_SERVICES = (
    "run.ratchet.store.sql.SqlDialectProvider",
    "run.ratchet.store.sql.SqlStoreBootstrap",
)
PROVIDERS = {"mysql": "Mysql", "postgresql": "Postgresql", "oracle": "Oracle", "sqlserver": "Sqlserver"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            checksum.update(chunk)
    return checksum.hexdigest()


def provider_class(database):
    return f"run.ratchet.store.{database}.{PROVIDERS[database]}SqlDialectProvider"


def source_service(source, database):
    resources = source / "stores" / f"ratchet-store-{database}" / "src/main/resources"
    present = [service for service in SQL_SERVICES if (resources / (SERVICE_PREFIX + service)).is_file()]
    require(len(present) == 1, f"Expected one SQL provider descriptor in the {database} sources")
    active, = present
    alternate, = [service for service in SQL_SERVICES if service != active]
    entry = SERVICE_PREFIX + active
    provider = provider_class(database)
    require((resources / entry).read_text(encoding="utf-8").split() == [provider],
            "Wrong SQL provider in the source descriptor")
    interface = source / "stores/ratchet-store-sql/src/main/java" / (active.replace(".", "/") + ".java")
    require(interface.is_file(), f"Missing shared SQL interface source {active}")
    return {"entry": entry, "provider": provider, "absent_entry": SERVICE_PREFIX + alternate}


def jars(archive, database, service):
    required = {database} if database == "mongodb" else {database, "sql"}
    with ZipFile(archive) as bundle:
        config = bundle.read("WEB-INF/classes/ratchet-testsuite.properties").decode().splitlines()
        db_properties = [line for line in config if line.startswith("ratchet.test.db.type=")]
        require(db_properties == [f"ratchet.test.db.type={database}"], "Deployable WAR config selects a different database")
        modules = {}
        for entry in bundle.namelist():
            match = re.fullmatch(r"WEB-INF/lib/ratchet-store-(core|sql|mysql|postgresql|mongodb|oracle|sqlserver)-[0-9][^/]*\.jar", entry)
            if not match or entry.endswith(("-tests.jar", "-sources.jar", "-javadoc.jar")):
                continue
            module = match[1]
            require(module not in modules, f"Duplicate packaged store artifact {module}")
            modules[module] = entry
        require(set(modules) & STORES == {database}, f"Packaged dialect does not uniquely match {database}")
        require(required <= modules.keys(), f"Missing packaged modules {required - modules.keys()}")
        result = {}
        for module in sorted(required):
            entry = modules[module]
            contents = bundle.read(entry)
            result[module] = {"file": Path(entry).name, "sha256": hashlib.sha256(contents).hexdigest()}
            if service and module == database:
                with ZipFile(BytesIO(contents)) as store:
                    entries = store.namelist()
                    entry = service["entry"]
                    require(entries.count(entry) == 1, f"Expected one packaged SQL provider descriptor {entry}")
                    require(store.read(entry).decode().split() == [service["provider"]],
                            "Wrong packaged SQL provider service")
                    require(service["absent_entry"] not in entries, "Alternate SQL provider descriptor still packaged")
                    provider_class_entry = service["provider"].replace(".", "/") + ".class"
                    require(entries.count(provider_class_entry) == 1, "Expected one packaged SQL provider class")
            if service and module == "sql":
                with ZipFile(BytesIO(contents)) as store:
                    interface = service["entry"].removeprefix(SERVICE_PREFIX).replace(".", "/") + ".class"
                    require(store.namelist().count(interface) == 1, "Expected one packaged SQL service interface")
    return result


def verify_export(source, database):
    service = source_service(source, database) if database != "mongodb" else None
    exports = source / SUITE / "target/deployments"
    issues = []
    for archive in sorted(exports.rglob("*ratchet-test.war")):
        try:
            packaged = jars(archive, database, service)
            for module, info in packaged.items():
                reactor = source / "stores" / f"ratchet-store-{module}" / "target" / info["file"]
                require(reactor.is_file(), f"Missing reactor JAR {module}")
                info["reactor_sha256"] = digest(reactor)
                require(info["reactor_sha256"] == info["sha256"], f"Packaged and reactor {module} JAR bytes differ")
            return {"export": archive.relative_to(exports).as_posix(), "war_sha256": digest(archive),
                    "jars": packaged, "bootstrap": service}
        except (ValueError, KeyError, BadZipFile) as error:
            issues.append(str(error))
    raise ValueError("No exported ordinary WAR with the exact reactor store JARs: " + "; ".join(issues[:4]))


def verify_reports(source, log, server, database):
    testsuite_reports = source / SUITE / "target/failsafe-reports"
    expected = {
        "arquillian.launch": server,
        "testsuite.profile": server,
        "ratchet.test.db.type": database,
        "ratchet.tck.runtime.name": f'{server}/{database}',
        "java.specification.version": "21",
        "basedir": str(source / SUITE),
    }
    files = sorted(testsuite_reports.glob("TEST-*.xml"))
    require(bool(files), "No managed testsuite Failsafe XML")
    total = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
    cases_seen = set()
    database_output = []
    required_pass = {class_name: set() for class_name in REQUIRED_CASES}
    skipped_cases = []
    for path in files:
        root = ET.parse(path).getroot()
        require(root.tag == "testsuite", f"Unexpected managed report root in {path.name}")
        tests = root.findall("testcase")
        database_output.extend(node.text for tag in ("system-out", "system-err")
                               for node in root.iter(tag) if node.text)
        attrs = {key: int(root.attrib.get(key, "0")) for key in total}
        require(attrs["tests"] == len(tests), f"Case count mismatch in {path.name}")
        for key, child in (("failures", "failure"), ("errors", "error"), ("skipped", "skipped")):
            require(attrs[key] == sum(case.find(child) is not None for case in tests), f"{key} mismatch in {path.name}")
        for key, value in attrs.items():
            total[key] += value
        if attrs["tests"] > attrs["skipped"]:
            props = {p.attrib["name"]: p.attrib.get("value") for p in root.findall("./properties/property")}
            for name, value in expected.items():
                require(props.get(name) == value, f"Wrong {name} in {path.name}")
        for case in tests:
            case_id = (case.attrib["classname"], case.attrib["name"])
            require(case_id not in cases_seen, f"Duplicate managed case {case_id}")
            cases_seen.add(case_id)
            skipped = case.find("skipped")
            if skipped is not None:
                skipped_cases.append("::".join(case_id))
            elif case.find("failure") is None and case.find("error") is None and case_id[0] in required_pass:
                required_pass[case_id[0]].add(case_id[1])
    require(total["failures"] == total["errors"] == 0, "Managed case failures/errors")
    for class_name, expected_cases in REQUIRED_CASES.items():
        missing = expected_cases - required_pass[class_name]
        require(not missing, f"Missing live {class_name} oracles: {sorted(missing)}")
    require(re.search(r"\[INFO\]\s+BUILD SUCCESS\b", log), "Maven success marker missing")
    for class_name in REQUIRED_CASES:
        require(f"Running {class_name}" in log, f"{class_name} was not logged")
    require(not re.search(r"\[WARNING\].*The requested profile.+could not be activated", log),
            "Requested Maven profile was not activated")
    readiness = ("MongoDB container ready for database ratchet_test" if database == "mongodb"
                 else f"Database container ready: jdbc:{database}:")
    require(readiness in log or any(readiness in output for output in database_output),
            f"Missing stock database startup evidence for {database}")
    summary = ET.parse(testsuite_reports / "failsafe-summary.xml").getroot()
    require(summary.tag == "failsafe-summary" and summary.attrib.get("timeout") == "false"
            and summary.attrib.get("result") in ("null", "0"), "Unsuccessful Failsafe summary")
    for field, expected_count in (("completed", total["tests"]), ("failures", 0),
                                  ("errors", 0), ("skipped", total["skipped"])):
        require(summary.findtext(field) == str(expected_count), f"Failsafe summary disagrees on {field}")
    report_hashes = {}
    for path in sorted(source.glob("**/target/failsafe-reports/*.xml")):
        if path.name.startswith("TEST-") and path.parent != testsuite_reports:
            root = ET.parse(path).getroot()
            require(not int(root.attrib.get("errors", "0")) and not int(root.attrib.get("failures", "0")),
                    f"Additional failing Failsafe suite {path.name}")
        report_hashes[path.relative_to(source).as_posix()] = digest(path)
    return {**total, "passed": total["tests"] - total["skipped"], "suite_reports": len(files),
            "oracles": {name: sorted(cases) for name, cases in required_pass.items()},
            "skipped_cases": sorted(skipped_cases), "readiness_marker": readiness, "xml_sha256": report_hashes}


def source_identity(source):
    def git(*args):
        return subprocess.check_output(["git", "--no-optional-locks", "-C", str(source), *args], text=True).strip()

    commit, tree = git("show", "-s", "--format=%H%n%T").splitlines()
    require(commit == os.environ["GITHUB_SHA"], "Checkout differs from the workflow source SHA")
    require(not git("status", "--porcelain=v1", "--untracked-files=all"), "Managed source tree is dirty")
    return {"commit": commit, "tree": tree}


def toolchain():
    located_maven = shutil.which("mvn")
    require(located_maven is not None, "No Maven executable on PATH")
    maven = Path(located_maven).resolve()
    core = sorted((maven.parent.parent / "lib").glob("maven-core-*.jar"))
    require(len(core) == 1, "Could not identify the Maven core JAR")
    java_home = Path(os.environ["JAVA_HOME"])
    java_release = java_home / "release"
    release = java_release.read_text()
    version = re.search(r'^JAVA_VERSION="(21(?:\.[^"]*)?)"', release, re.MULTILINE)
    require(version is not None, "Managed lane requires Java 21")
    return {
        "maven": str(maven), "maven_sha256": digest(maven), "maven_core": core[0].name,
        "maven_core_sha256": digest(core[0]), "java_version": version[1], "java_release_sha256": digest(java_release),
        "java_sha256": digest(java_home / "bin/java"),
    }


def execute(command, log):
    with log.open("wb") as output, subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
        for line in process.stdout:
            output.write(line)
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()
        return process.wait()


def main():
    source = Path.cwd()
    require(source == Path(os.environ["GITHUB_WORKSPACE"]).resolve(), "Unexpected managed working directory")
    require(os.environ["GITHUB_EVENT_NAME"] == "workflow_dispatch", "Managed evidence requires a manual dispatch")
    server, database = os.environ["MANAGED_SERVER"], os.environ["MANAGED_DATABASE"]
    command = shlex.split(os.environ["MANAGED_RECIPE"])
    require(command[:7] == ["timeout", "--kill-after=60", "45m", "mvn", "verify", "-P", f"{server},{database}"],
            "Unexpected managed Maven command")
    maven_args = os.environ["MAVEN_ARGS"]
    require("-V" in shlex.split(maven_args), "Expected Maven version in the build log")
    before = source_identity(source)
    tools = toolchain()
    dest = Path(os.environ["RUNNER_TEMP"]) / "ratchet-managed"
    dest.mkdir()
    log = dest / "maven.log"
    exit_code = execute(command, log)
    print(f"Managed Maven exit code: {exit_code}", flush=True)
    if exit_code:
        return exit_code if exit_code > 0 else 128 - exit_code

    require(source_identity(source) == before, "Managed source identity changed during Maven")
    maven_output = re.sub(r"\x1b\[[0-9;]*m", "", log.read_text(errors="replace"))
    version = re.search(r"(?m)^Apache Maven [^\r\n]+", maven_output)
    require(version is not None, "Maven version missing from the managed build log")
    tools["maven_version"] = version[0]
    receipt = {"source": before, "server": server, "database": database, "command": command,
               "maven_args": maven_args, "exit": exit_code, "tools": tools,
               "run_id": os.environ["GITHUB_RUN_ID"], "attempt": os.environ["GITHUB_RUN_ATTEMPT"],
               "job": os.environ["GITHUB_JOB"], "verifier_sha256": digest(Path(__file__)),
               "maven_log_sha256": digest(log),
               "reports": verify_reports(source, maven_output, server, database),
               "deployment": verify_export(source, database)}
    pending = dest / "receipt.pending"
    pending.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    pending.replace(dest / "receipt.json")
    print(f"Verified managed deployment and Failsafe evidence for {server}/{database}", flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, ET.ParseError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
