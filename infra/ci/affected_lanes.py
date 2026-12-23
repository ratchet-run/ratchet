"""Pick the CI lanes and matrix rows that a pull request can affect.

A row runs when its Maven module closure (parent, dependency, plugin and import
edges under the row's -P profiles) contains a changed module. A store module
change only counts for rows that run that store: another store can only break
a row at compile time, and the build job for code changes compiles the whole reactor.
Pull requests then get a reduced matrix in which every selected dimension value
appears at least once. Merge groups scope unit tests to their combined diff.
Main and release stay exhaustive.
"""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

JAVA = [17, 21]
BOOT = ["3.5.16", "4.1.1"]
SERVERS = ["wildfly-managed", "wildfly-ee11-managed", "payara-managed", "payara-ee11-managed",
           "openliberty-managed", "openliberty-ee11-managed", "glassfish-managed"]
DATABASES = ["mysql", "postgresql", "mongodb", "oracle", "sqlserver"]
STORE_MODULES = {db: f"stores/ratchet-store-{db}" for db in DATABASES}
STARTER = "integrations/ratchet-spring-boot/ratchet-spring-boot-starter"
MONGO_STARTER = "integrations/ratchet-spring-boot/ratchet-spring-boot-starter-mongodb"
MICRONAUT_MODULES = [f"integrations/ratchet-micronaut/{module}" for module in
                     ["ratchet-micronaut", "ratchet-micronaut-processor",
                      "ratchet-micronaut-jpa", "ratchet-micronaut-mongodb"]]
MICRONAUT_ROOTS = MICRONAUT_MODULES + ["testing/ratchet-tck/api", "testing/ratchet-tck/store"]
MICRONAUT_STORES = ["postgresql", "mysql", "oracle", "sqlserver", "mongodb"]
MICRONAUT_VERSIONS = [("mn4", 17), ("mn5", 25)]
TESTSUITE = "testing/ratchet-testsuite"
COVERAGE = "testing/ratchet-coverage"
COVERAGE_CELL = {"server": "wildfly-managed", "database": "mysql"}
# The managed-server cell that also runs on MariaDB in the mariadb-integration job.
MARIADB_CELL = {"server": "wildfly-managed", "database": "mysql"}
QUARKUS_ROOT = "integrations/ratchet-quarkus"
QUARKUS_V4 = f"{QUARKUS_ROOT}/v4"
QUARKUS = f"{QUARKUS_ROOT}/integration-tests"
QUARKUS_DATABASE_PROFILES = {"postgres": "db-postgres", "mysql": "db-mysql", "oracle": "db-oracle",
                             "sqlserver": "db-sqlserver", "mongodb": "db-mongo"}
SHOWCASE = "testing/ratchet-showcase"
LANES = {
    "integration": [{"server": server, "database": db} for server in SERVERS for db in DATABASES],
    "quarkus_jvm": [{"db": db, "profile": profile}
                    for db, profile in QUARKUS_DATABASE_PROFILES.items()],
    "quarkus_jvm_v4": [{"db": db, "profile": f"quarkus4,{profile}"}
                       for db, profile in QUARKUS_DATABASE_PROFILES.items()],
    "quarkus_native": [{"db": "mongodb", "cache": "mongo", "profile": "db-mongo,native-mongo"},
                       {"db": "sql", "cache": "sql", "profile": "db-postgres,native-sql"},
                       {"db": "mongodb-quarkus4", "cache": "mongo-v4",
                        "profile": "quarkus4,db-mongo,native-mongo", "mandrel": "mandrel-25.0.4.1-Final"}],
    "spring_consumer": [{"java": java, "boot": boot, "store": store, "provider": "default"}
                        for java in JAVA for boot in BOOT for store in DATABASES] +
                       [{"java": java, "boot": boot, "store": "postgresql", "provider": "eclipselink"}
                        for java in JAVA for boot in BOOT] +
                       # Releases compile on Java 21, so this row stages on 21 and runs on 17 (issue #294).
                       [{"java": 17, "stage_java": 21, "boot": "3.5.16", "store": "postgresql", "provider": "default"}],
    "spring_micrometer": [{"boot": "3.5.16", "mode": "jvm"},
                          {"boot": "4.1.1", "mode": "jvm"},
                          {"boot": "4.1.1", "mode": "native"}],
    "spring_native": [{"boot": boot, "store": store} for boot in BOOT for store in DATABASES],
    "micronaut_consumer": [{"lane": lane, "java": java, "store": store}
                           for lane, java in MICRONAUT_VERSIONS for store in MICRONAUT_STORES],
    "micronaut_native": [{"lane": lane, "store": store}
                         for lane, _ in MICRONAUT_VERSIONS for store in MICRONAUT_STORES],
    "spring_runtime": [{"java": java, "boot": boot} for java in JAVA for boot in BOOT],
}


def read_pom(path):
    root = ET.parse(path).getroot()
    for element in root.iter():
        element.tag = element.tag.rsplit("}", 1)[-1]
    return root


class Graph:
    def __init__(self, repo_root):
        self.poms = {}
        self.artifacts = {}
        self.repo_root = Path(repo_root).resolve()

        def discover(directory):
            pom = read_pom(self.repo_root / directory / "pom.xml")
            if directory == ".":
                self.root = pom
            if directory != ".":
                if directory in self.poms:
                    return
                artifact = pom.findtext("artifactId", "").strip()
                if "${" in artifact:
                    raise ValueError(f"Unresolved reactor artifactId in {directory}/pom.xml: {artifact}")
                self.poms[directory] = pom
                self.artifacts[artifact] = directory
            for module in pom.findall("modules/module") + pom.findall("profiles/profile/modules/module"):
                discover(self.module_path(directory, module))
        discover(".")

    def module_path(self, directory, module):
        child = (self.repo_root / directory / module.text.strip()).resolve()
        return child.relative_to(self.repo_root).as_posix()

    @staticmethod
    def active_blocks(pom, profiles):
        blocks = [pom]
        declared = pom.findall("profiles/profile")
        explicit_here = any(p.findtext("id") in profiles for p in declared)
        for profile in declared:
            activation = profile.find("activation")
            default = profile.findtext("activation/activeByDefault") == "true"
            other = activation is not None and any(e.tag != "activeByDefault" for e in activation)
            if profile.findtext("id") in profiles or other or (default and not explicit_here):
                blocks.append(profile)
        return blocks

    def active_modules(self, profiles):
        found = set()
        pending = ["."]
        while pending:
            directory = pending.pop()
            if directory in found:
                continue
            found.add(directory)
            pom = self.root if directory == "." else self.poms[directory]
            for block in self.active_blocks(pom, profiles):
                pending.extend(self.module_path(directory, module) for module in block.findall("modules/module"))
        return found - {"."}

    def properties(self, pom, profiles):
        parent = self.artifacts.get(pom.findtext("parent/artifactId"))
        props = self.properties(self.poms[parent], profiles) if parent else {}
        for block in self.active_blocks(pom, profiles):
            props.update((p.tag, p.text.strip()) for p in block.findall("properties/*") if p.text)
        return props

    def edges(self, module, profiles):
        pom = self.poms[module]
        blocks = self.active_blocks(pom, profiles)
        artifacts = set()
        paths = ["parent/artifactId", "dependencies/dependency/artifactId",
                 "build/plugins/plugin/artifactId", "build/plugins/plugin/dependencies/dependency/artifactId",
                 "build/extensions/extension/artifactId"]
        for block in blocks:
            for path in paths:
                artifacts.update(e.text.strip() for e in block.findall(path) if e.text)
            for dep in block.findall("dependencyManagement/dependencies/dependency"):
                if dep.findtext("scope") == "import":
                    artifacts.add(dep.findtext("artifactId", "").strip())
        if any("${" in artifact for artifact in artifacts):
            props = self.properties(pom, profiles)
            artifacts = {re.sub(r"\$\{([^}]+)\}", lambda m: props.get(m[1], m[0]), artifact)
                         for artifact in artifacts}
        return {self.artifacts[a] for a in artifacts if a in self.artifacts}

    def closure(self, roots, profiles=frozenset()):
        found = set()
        pending = list(roots)
        while pending:
            module = pending.pop()
            if module not in found:
                found.add(module)
                pending.extend(self.edges(module, profiles) - found)
        return found

    def downstream(self, changed, profiles=frozenset()):
        return {m for m in self.poms if self.closure([m], profiles) & changed}


def is_documentation(path):
    # Packaged resources include Markdown templates such as Quarkus codestarts.
    return path.startswith("website/") or path == "LICENSE" or (
        path.endswith((".md", ".adoc")) and "/src/" not in "/" + path
    )


def classify(graph, paths):
    changed, triggers, reasons = set(), set(), []
    code = web = False
    for path in paths:
        web |= path.startswith("website/")
        if is_documentation(path):
            continue
        code = True
        if path in {"pom.xml", ".github/workflows/ci.yml", "infra/ci/affected_lanes.py", "infra/ci/parallel_tests.py"} or path.startswith((".mvn/", ".github/actions/")):
            reasons.append(path)
        elif path.startswith("integrations/ratchet-spring-boot/consumer-tests/"):
            triggers.update({"spring_consumer", "spring_native", "spring_runtime", "spring_micrometer"})
        elif path.startswith("integrations/ratchet-micronaut/consumer-tests/"):
            triggers.update({"micronaut_consumer", "micronaut_native"})
        elif path in {"infra/ci/check_runtime_consumer_reports.py", "infra/ci/runtime-consumer-expected.json"}:
            triggers.add("spring_runtime")
        elif path in {"infra/ci/run-consumer-build.sh", "infra/ci/CheckJarManifests.java"}:
            triggers.update({"spring_native", "spring_micrometer", "micronaut_native"})
        elif path == "infra/ci/verify_quarkus4_jvm.py":
            triggers.add("quarkus_jvm_v4")
        elif path == "infra/ci/verify_quarkus4_native_mongo.py":
            triggers.add("quarkus_native_v4")
        else:
            matches = [m for m in graph.poms if path == m or path.startswith(m + "/")]
            if matches:
                module = max(matches, key=len)
                changed.add(module)
                # Both Quarkus extension generations compile the same source trees.
                v4 = f"{QUARKUS_V4}/{Path(module).name}"
                if module == f"{QUARKUS_ROOT}/{Path(module).name}" and v4 in graph.poms and path.startswith(f"{module}/src/"):
                    changed.add(v4)
            elif path.startswith((".github/", "scripts/", "infra/", "examples/", "src/main/javadoc/", ".githooks/")) or path in {
                "qodana.yaml", "qodana.sarif.json", "owasp-suppressions.xml", "spotbugs-include.xml",
                ".gitignore", ".dockerignore", "NOTICE"}:
                continue
            else:
                reasons.append(path)
    if not paths:
        reasons.append("empty changed-files list")
    return changed, triggers, reasons, code, web


def row_model(lane, row):
    if lane == "integration":
        return [TESTSUITE], {row["server"], row["database"]}, {row["database"]}
    if lane.startswith("quarkus_"):
        profiles = set(row["profile"].split(","))
        store = {"db-postgres": "postgresql", "db-mysql": "mysql", "db-oracle": "oracle",
                 "db-sqlserver": "sqlserver", "db-mongo": "mongodb"}
        return [QUARKUS], profiles, {store[p] for p in profiles if p in store}
    if lane == "mysql_read_committed":
        return [STORE_MODULES["mysql"]], set(), {"mysql"}
    if lane == "mariadb_integration":
        return [TESTSUITE], set(MARIADB_CELL.values()), {"mysql"}
    if lane == "showcase":
        return [SHOWCASE], {"wildfly-managed", "postgresql"}, {"postgresql"}
    if lane == "spring_micrometer":
        return [STARTER, STORE_MODULES["postgresql"]], {"github"}, {"postgresql"}
    store = row.get("store", "postgresql")
    if lane in {"micronaut_consumer", "micronaut_native"}:
        return MICRONAUT_ROOTS + [STORE_MODULES[store]], {"github"}, {store}
    owned = {"postgresql", "mongodb"} if lane == "spring_runtime" else {store}
    return [STARTER, MONGO_STARTER, STORE_MODULES[store]], {"github"}, owned


def reduce_rows(lane, rows):
    if not rows or lane.startswith("quarkus_") or lane == "spring_micrometer":
        return rows
    if lane == "spring_consumer":
        groups = {}
        for row in rows:
            groups.setdefault((row["provider"], row.get("stage_java")), []).append(row)
        return [row for group in groups.values() for row in diagonal(group)]
    # Micronaut consumer lane/java values have matching order in the source
    # rows, so diagonal preserves the mn4/17 and mn5/25 pairs.
    return diagonal(rows)


def diagonal(rows):
    if not rows:
        return []
    values = {key: list(dict.fromkeys(r[key] for r in rows)) for key in rows[0]}
    result = [{key: items[i % len(items)] for key, items in values.items()}
              for i in range(max(map(len, values.values())))]
    return result


def standalone_stores(graph, rows, *, separate_coverage=False):
    """Preserve the union of store ITs in the selected Maven reactors.

    Unsplit runs keep coverage inputs local. PRs collect the execution
    data from the store matrix and managed jobs in a separate job.
    """
    required = set()
    retained = set()
    for row in rows:
        profiles = {row["server"], row["database"]}
        modules = graph.closure([TESTSUITE, COVERAGE], profiles)
        required.update(modules)
        if not separate_coverage and row == COVERAGE_CELL:
            retained.update(modules)
    missing = required - retained
    return [db for db, module in STORE_MODULES.items() if module in missing]


def select(repo_root, paths=None):
    graph = Graph(repo_root)
    full = paths is None
    changed, triggers, reasons, code, web = (set(), set(), [], True, True) if full else classify(graph, paths)
    global_change = full or bool(reasons)
    outputs = {"mode": "full" if full else "pr", "code": str(code).lower(), "web": str(web).lower()}
    for scope, profiles in [("unit", set()), ("ee11", {"jakarta-ee11-verify"})]:
        active = graph.active_modules(profiles)
        modules = graph.downstream(changed, profiles) & active if not global_change else active
        value = "none" if not modules else "all" if modules == active else "modules"
        outputs[scope + "_scope"] = value
        outputs[scope + "_modules"] = ",".join(sorted(modules)) if value == "modules" else ""

    def affected(lane, row):
        if global_change or lane in triggers or (lane == "integration" and COVERAGE in changed):
            return True
        if lane == "quarkus_native" and row.get("mandrel") and "quarkus_native_v4" in triggers:
            return True
        roots, profiles, owned = row_model(lane, row)
        # Unowned stores can only break compilation here; the always-on build compiles the whole reactor.
        ignored = {module for store, module in STORE_MODULES.items() if store not in owned}
        if owned == {"mongodb"}:
            ignored.add("stores/ratchet-store-sql")
        return bool((graph.closure(roots, profiles) & changed) - ignored)

    for lane, rows in LANES.items():
        selected = [row for row in rows if affected(lane, row)]
        if not full:
            selected = reduce_rows(lane, selected)
        outputs[lane] = json.dumps(selected, separators=(",", ":"))
        outputs["has_" + lane] = str(bool(selected)).lower()
    outputs["store_its"] = json.dumps(standalone_stores(graph, json.loads(outputs["integration"])))
    outputs["has_showcase"] = str(affected("showcase", {})).lower()
    outputs["has_mysql_read_committed"] = str(affected("mysql_read_committed", {})).lower()
    outputs["has_mariadb_integration"] = str(affected("mariadb_integration", {})).lower()
    return outputs, changed, reasons


def event_paths(root, event, payload):
    """Return the complete change set, or None to require full validation."""
    def git(*args):
        return subprocess.check_output(["git", "-C", root, *args], stderr=subprocess.PIPE)

    try:
        if event == "pull_request":
            parents = git("rev-list", "--parents", "-n1", "HEAD").split()
            if len(parents) != 3:
                return None
            base = parents[1].decode()
        elif event == "merge_group":
            group = payload.get("merge_group") or {}
            base = group.get("base_sha") or ""
            if not re.fullmatch("[0-9a-f]{40}", base) or group.get("head_sha") != git("rev-parse", "HEAD").decode().strip():
                return None
            git("merge-base", "--is-ancestor", base, "HEAD")
        else:
            return None
        # Treat moves as delete + add so the old owner is always represented.
        diff = git("diff", "--name-only", "-z", "--no-renames", base, "HEAD", "--")
        return diff.decode().split("\0")[:-1] or None
    except (subprocess.CalledProcessError, UnicodeDecodeError):
        return None


def validation_plan(root, event, paths):
    """Keep release and main exhaustive. Only PRs and verified groups can narrow work."""
    if event not in ("pull_request", "merge_group") or not paths:
        return select(root)
    plan, changed, reasons = select(root, paths)
    if event == "merge_group":
        # A script or other non-reactor input may alter every module. Do not
        # interpret an unmapped code change as a group with no tests.
        unmapped = any(
            not is_documentation(path) and not any(path.startswith(m + "/") for m in changed)
            for path in paths
        )
        if unmapped or (plan["code"] == "true" and plan["unit_scope"] == "none"):
            return select(root)
        plan["mode"] = "merge_group"
    elif ".github/workflows/ci.yml" in paths:
        # Workflow changes exercise every Java/Boot pairing.
        plan["spring_runtime"] = json.dumps(LANES["spring_runtime"], separators=(",", ":"))
    return plan, changed, reasons


# Job IDs are the seam between the planner, workflow conditions and the gate.
MATRIX_JOBS = {
    "integration": "integration-test",
    "quarkus_jvm": "quarkus-extension-verify",
    "quarkus_jvm_v4": "quarkus4-extension-verify",
    "quarkus_native": "quarkus-extension-native",
    "spring_consumer": "spring-boot-consumer",
    "spring_native": "spring-boot-native",
    "spring_runtime": "spring-boot-runtime",
    "spring_micrometer": "spring-boot-micrometer",
    "micronaut_consumer": "micronaut-consumer",
    "micronaut_native": "micronaut-native",
}


def required_jobs(plan, event, managed_only=False):
    jobs = ["workflow-lint", "changes"]
    if event != "merge_group" and json.loads(plan["store_its"]):
        jobs.append("store-integration")
    if event == "pull_request" and not managed_only and any(
            all(row[k] == value for k, value in COVERAGE_CELL.items())
            for row in json.loads(plan["integration"])):
        jobs.append("managed-coverage")
    if managed_only:
        return jobs + ["build", "integration-test"]
    if plan["code"] == "true":
        jobs.extend(["build", "spotbugs", "license-gate"])
    if plan["unit_scope"] != "none":
        jobs.append("unit-tests")
    if plan["has_mysql_read_committed"] == "true":
        jobs.extend(["mysql-read-committed", "mariadb-store"])
    if event != "merge_group":
        if plan["has_mariadb_integration"] == "true":
            jobs.append("mariadb-integration")
        if plan["ee11_scope"] != "none":
            jobs.append("ee11-verify")
        if plan["web"] == "true":
            jobs.append("a11y")
        if plan["has_showcase"] == "true":
            jobs.append("showcase-smoke")
        jobs.extend(job for lane, job in MATRIX_JOBS.items() if plan["has_" + lane] == "true")
    return jobs


def shadow_plan(paths, plan):
    """Report a possible narrower selection without ever changing job outputs."""
    if paths and all(path.startswith("ratchet/src/test/java/") and path.endswith("Test.java")
                     for path in paths):
        rows = sum(len(json.loads(plan[lane])) for lane in LANES)
        return f"Private ratchet tests only: try the owning module instead of {rows} matrix rows."
    return None


def configure_actions(plan, graph, event, managed_only=False):
    """Keep Actions metadata out of the public conformance matrices."""
    from parallel_tests import expand

    rows = json.loads(plan["integration"])
    if event == "pull_request" and not managed_only:
        plan["store_its"] = json.dumps(standalone_stores(graph, rows, separate_coverage=True))
    plan["required_jobs"] = json.dumps(required_jobs(plan, event, managed_only))
    plan["integration"] = json.dumps([dict(row, coverage=row == COVERAGE_CELL) for row in rows])
    expand(plan, graph, STORE_MODULES, "workflow_dispatch" if managed_only else event)
    if managed_only:
        plan.update(mode="managed", code="false", web="false")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[2])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--full", action="store_true")
    mode.add_argument("--changed-files", type=Path)
    mode.add_argument("--github-event", action="store_true")
    mode.add_argument("--managed-only", action="store_true")
    args = parser.parse_args()
    event = os.environ.get("GITHUB_EVENT_NAME") if args.github_event else "pull_request"
    try:
        paths = None
        if args.github_event:
            payload = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
            paths = event_paths(args.repo_root, event, payload)
        elif args.changed_files:
            paths = [line.strip() for line in args.changed_files.read_text().splitlines() if line.strip()]
        outputs, changed, reasons = validation_plan(args.repo_root, event, paths)
    except (ValueError, OSError, ET.ParseError) as error:
        parser.exit(1, f"affected_lanes: {error}\n")
    if args.github_event or args.managed_only:
        configure_actions(outputs, Graph(args.repo_root), event, args.managed_only)
    content = "".join(f"{key}={value}\n" for key, value in outputs.items())
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
            stream.write(content)
    else:
        sys.stdout.write(content)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
            stream.write(f"### Lane selection: {outputs['mode']}\n\n")
            if reasons or outputs["mode"] == "full":
                stream.write("Global: " + (", ".join(reasons) if reasons else "full mode") + "\n")
            else:
                stream.write("Changed modules: " + (", ".join(sorted(changed)) or "none") + "\n")
            if "required_jobs" in outputs:
                stream.write(f"- Required jobs: {', '.join(json.loads(outputs['required_jobs']))}\n")
            if event != "merge_group":
                stream.write(f"- Standalone store ITs: {', '.join(json.loads(outputs['store_its'])) or 'none'}\n")
            if args.managed_only:
                stream.write(f"- Managed deployments: {len(LANES['integration'])}\n")
                return
            stream.write(f"- Unit scope: {outputs['unit_scope']} {outputs['unit_modules']}\n")
            stream.write(f"- mysql_read_committed: {outputs['has_mysql_read_committed']}\n")
            stream.write(f"- mariadb_integration: {outputs['has_mariadb_integration']}\n")
            if event == "merge_group":
                stream.write("- Queue validation excludes PR-only matrices.\n")
                return
            if proposal := shadow_plan(paths, outputs):
                stream.write(f"- Shadow only (no jobs skipped): {proposal}\n")
            for lane in LANES:
                rows = json.loads(outputs[lane])
                owned = set().union(*(row_model(lane, row)[2] for row in rows))
                stores = [store for store in DATABASES if store in owned]
                stream.write(f"- {lane}: {len(rows)} rows; databases/stores: {', '.join(stores) or 'none'}\n")
            stream.write(f"- showcase: {outputs['has_showcase']}\n")


if __name__ == "__main__":
    main()
