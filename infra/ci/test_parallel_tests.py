"""Check that PR partitioning runs each selected test exactly once."""
import json
import re
import shlex
import unittest
from pathlib import Path

import affected_lanes as lanes
import parallel_tests as parallel


ROOT = Path(__file__).resolve().parents[2]


def matches(pattern, path):
    # The subset of Maven's Ant patterns used in the CI split.
    if pattern.endswith("/**"):
        return path.startswith(pattern[:-2])
    regex = re.escape(pattern).replace(r"\*\*/", "(.*/)?").replace(r"\*", "[^/]*")
    return re.fullmatch(regex, path) is not None


def selected(parts, path, plugin):
    for name, args in parts:
        if plugin == "failsafe" and "-DskipITs=true" in args:
            continue
        flags = dict(arg.split("=", 1) for arg in args)
        includes = flags.get(f"-D{plugin}.includes")
        excludes = flags.get(f"-D{plugin}.excludes", "")
        if includes and not any(matches(pattern, path) for pattern in includes.split(",")):
            continue
        if not any(matches(pattern, path) for pattern in excludes.split(",")):
            yield name


class PartitionTest(unittest.TestCase):
    def setUp(self):
        self.graph = lanes.Graph(ROOT)

    def test_unit_partitions_cover_exact_module_scope(self):
        for prefix, profiles in (("unit", set()), ("ee11", {"jakarta-ee11-verify"})):
            active = self.graph.active_modules(profiles)
            for paths in [None, ["README.md"], ["ratchet/pom.xml"],
                          *([p + "/pom.xml"] for p in lanes.STORE_MODULES.values())]:
                with self.subTest(prefix=prefix, paths=paths):
                    plan = lanes.select(ROOT, paths)[0]
                    scope = plan[prefix + "_scope"]
                    modules = plan[prefix + "_modules"]
                    rows = parallel.unit_groups(scope, modules, active, lanes.STORE_MODULES)
                    actual = [m for row in rows for m in row["modules"].split(",")]
                    self.assertCountEqual(actual, active if scope == "all" else modules.split(",") if modules else [])

    def check_classes(self, parts, roots, plugin, suffix):
        paths = [file.relative_to(root).as_posix() for root in roots for file in root.rglob("*" + suffix)]
        self.assertTrue(paths)
        owners = set()
        for path in paths + ["new/Unassigned" + suffix]:
            jobs = list(selected(parts, path, plugin))
            self.assertEqual(len(jobs), 1, (path, jobs))
            owners.update(jobs)
        return owners

    def test_deployments_and_store_coverage(self):
        roots = list((ROOT / lanes.TESTSUITE / "src/test").glob("java*"))
        parts = list(parallel.managed_parts())
        self.assertEqual(self.check_classes(parts, roots, "failsafe", "IT.java"),
                         {"core", "contracts", "remaining"})
        self.assertEqual(list(selected(parts, "run/ratchet/testsuite/tck/ExampleIT.java", "failsafe")),
                         ["contracts"])
        self.assertEqual(list(selected(parts, "run/ratchet/store/mysql/ExampleIT.java", "failsafe")),
                         [])

    def test_pr_coverage_moves_all_upstream_store_tests_to_the_store_matrix(self):
        for paths in (["ratchet/pom.xml"], [lanes.STORE_MODULES["mysql"] + "/pom.xml"],
                      [lanes.STORE_MODULES["oracle"] + "/pom.xml"], ["README.md"]):
            plan = lanes.select(ROOT, paths)[0]
            rows = json.loads(plan["integration"])
            expected = set(json.loads(plan["store_its"]))
            if lanes.COVERAGE_CELL in rows:
                expected.update(set(lanes.DATABASES) - {"sqlserver"})
            lanes.configure_actions(plan, self.graph, "pull_request")
            self.assertCountEqual(json.loads(plan["store_its"]), expected)
            jobs = json.loads(plan["required_jobs"])
            self.assertEqual("store-integration" in jobs, bool(expected))
            self.assertEqual("managed-coverage" in jobs, lanes.COVERAGE_CELL in rows)

    def test_consumers_keep_packaged_tests_and_future_classes(self):
        for lane, project in (("spring_consumer", "ratchet-spring-boot"), ("micronaut_consumer", "ratchet-micronaut")):
            roots = [ROOT / "integrations" / project / "consumer-tests/sql/src/test/java"]
            parts = list(parallel.consumer_parts(lane))
            self.assertEqual(self.check_classes(parts, roots, "surefire", "Test.java"),
                             {"transactions", "contracts", "schema", "remaining"})
            self.assertEqual(self.check_classes(parts, roots, "failsafe", "IT.java"), {"remaining"})

    def test_quarkus_includes_only_extension_in_first_job(self):
        parts = list(parallel.parts("quarkus_jvm", {"db": "oracle"}))
        self.assertEqual(self.check_classes(parts, [ROOT / lanes.QUARKUS / "src/test/java"], "surefire", "Test.java"),
                         {"extension", "remaining"})
        self.assertEqual(list(selected(parts, "run/ratchet/store/oracle/StoreIT.java", "failsafe")), ["remaining"])

    def test_only_pr_expands_heavy_jobs(self):
        for event in ("push", "workflow_dispatch", "merge_group", "pull_request"):
            plan = lanes.select(ROOT, ["ratchet/pom.xml"])[0]
            rows = [dict(row, coverage=row == lanes.COVERAGE_CELL) for row in json.loads(plan["integration"])]
            plan["integration"] = json.dumps(rows)
            original = plan.copy()
            parallel.expand(plan, self.graph, lanes.STORE_MODULES, event)
            if event != "pull_request":
                self.assertEqual({k: plan[k] for k in original}, original)
                continue
            for lane in lanes.LANES:
                before = json.loads(original[lane])
                after = json.loads(plan[lane])
                for row in before:
                    copies = [x for x in after if {k: v for k, v in x.items() if k not in ("part", "options")} == row]
                    self.assertTrue(copies)
                    self.assertEqual(len(copies), len({x.get("part") for x in copies}))
                    for copy in copies:
                        for option in shlex.split(copy.get("options", "")):
                            self.assertTrue(option.startswith("-D"))
            self.assertEqual(len(json.loads(plan["integration"])), len(rows) * 3)
            for row in json.loads(original["spring_native"]):
                parts = [item["part"] for item in json.loads(plan["spring_native"])
                         if item["store"] == row["store"] and item["boot"] == row["boot"]]
                self.assertCountEqual(parts, ["all"] if row["store"] == "mongodb" else ["native", "aot"])
            self.assertIn("managed-coverage", lanes.required_jobs(plan, event))
            narrow = lanes.select(ROOT, [lanes.STORE_MODULES["oracle"] + "/pom.xml"])[0]
            self.assertNotIn("managed-coverage", lanes.required_jobs(narrow, event))
