"""Exercise the event-to-plan interface against actual Git history."""
import json
import os
import re
import textwrap
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import affected_lanes as lanes
from test_spring_cache_workflow import job_block, job_steps, setting

ROOT = Path(__file__).resolve().parents[2]


class ValidationPlanTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.git("init", "-q")
        self.base = self.commit("pom.xml")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.root), *args], text=True).strip()

    def commit(self, path):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("test")
        self.git("add", "--all")
        self.git("-c", "user.name=CI", "-c", "user.email=ci@example.org",
                 "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
        return self.git("rev-parse", "HEAD")

    def group(self, base=None):
        return lanes.event_paths(self.root, "merge_group", {
            "merge_group": {"base_sha": base or self.base, "head_sha": self.git("rev-parse", "HEAD")}
        })

    def test_cli_on_a_website_group(self):
        self.commit("website/package.json")
        # Let Git provide the fixture diff while the planner reads the real reactor.
        payload = self.root / "event.json"
        payload.write_text(json.dumps({"merge_group": {
            "head_sha": self.git("rev-parse", "HEAD"), "base_sha": self.base
        }}))
        output = self.root / "output"
        summary = self.root / "summary"
        env = dict(os.environ, GITHUB_EVENT_NAME="merge_group", GITHUB_EVENT_PATH=str(payload),
                   GITHUB_OUTPUT=str(output), GITHUB_STEP_SUMMARY=str(summary),
                   GIT_DIR=str(self.root / ".git"), GIT_WORK_TREE=str(self.root))
        subprocess.run([sys.executable, str(ROOT / "infra/ci/affected_lanes.py"), "--github-event"],
                       env=env, check=True)
        plan = dict(line.split("=", 1) for line in output.read_text().splitlines())
        self.assertEqual(json.loads(plan["required_jobs"]), ["workflow-lint", "changes"])
        self.assertEqual(plan["code"], "false")
        self.assertIn("Queue validation", summary.read_text())

    def test_queue_includes_whole_group_and_both_sides_of_a_move(self):
        self.commit("ratchet/src/main/java/A.java")
        self.commit("README.md")
        self.assertEqual(self.group(), ["README.md", "ratchet/src/main/java/A.java"])
        self.git("mv", "pom.xml", "new.md")
        self.commit("docs.md")
        self.assertIn("pom.xml", self.group())

    def test_unknown_or_mismatched_history_runs_full_validation(self):
        self.commit("website/docs/a.md")
        self.assertIsNone(self.group("a" * 40))
        self.assertIsNone(self.group("HEAD"))
        self.assertIsNone(lanes.event_paths(self.root, "merge_group", {}))
        self.assertIsNone(lanes.event_paths(self.root, "merge_group", {
            "merge_group": {"base_sha": self.base, "head_sha": "a" * 40}
        }))
        self.assertIsNone(lanes.event_paths(self.root, "pull_request", {}))
        self.assertIsNone(lanes.event_paths(self.root, "push", {}))
        self.assertIsNone(self.group(self.git("rev-parse", "HEAD")))

    def test_pr_uses_first_parent_and_preserves_path_boundaries(self):
        self.git("checkout", "-qb", "feature")
        change = self.commit("website/docs/a\nb.md")
        self.git("checkout", "-qb", "base", self.base)
        self.commit("ratchet/Other.java")
        self.git("-c", "user.name=CI", "-c", "user.email=ci@example.org",
                 "-c", "commit.gpgsign=false", "merge", "-q", "--no-edit", change)
        self.assertEqual(lanes.event_paths(self.root, "pull_request", {}), ["website/docs/a\nb.md"])

    def test_docs_website_mixed_and_unknown(self):
        for event in ("pull_request", "merge_group"):
            for paths in (["README.md"], ["website/package-lock.json", "website/package.json"]):
                plan = lanes.validation_plan(ROOT, event, paths)[0]
                self.assertEqual(plan["code"], "false")
                self.assertEqual(plan["unit_scope"], "none")
                self.assertEqual(plan["has_mysql_read_committed"], "false")
                self.assertEqual(plan["web"], str(paths[0].startswith("website/")).lower())
            for paths in (None, [], ["unknown"], ["pom.xml", "website/docs/a.md"]):
                plan = lanes.validation_plan(ROOT, event, paths)[0]
                self.assertEqual(plan["code"], "true")
                self.assertEqual(plan["unit_scope"], "all")

    def test_packaged_markdown_is_code(self):
        path = "integrations/ratchet-quarkus/runtime/src/main/codestarts/base/README.tpl.qute.md"
        self.assertEqual(lanes.validation_plan(ROOT, "pull_request", [path])[0]["code"], "true")

    def test_queue_scopes_known_modules_preserves_unknown_coverage(self):
        plan = lanes.validation_plan(ROOT, "merge_group", ["stores/ratchet-store-mysql/pom.xml"])[0]
        self.assertEqual(plan["unit_scope"], "modules")
        self.assertIn("stores/ratchet-store-mysql", plan["unit_modules"].split(","))
        self.assertEqual(plan["has_mysql_read_committed"], "true")
        for path in ["scripts/build-javadoc.sh", ".github/workflows/ci.yml"]:
            self.assertEqual(lanes.validation_plan(ROOT, "merge_group", [path])[0]["unit_scope"], "all")

    def test_no_reduction_for_main_release_or_manual(self):
        for event in ("push", "workflow_dispatch", "workflow_call"):
            plan = lanes.validation_plan(ROOT, event, ["README.md"])[0]
            self.assertEqual(plan, lanes.select(ROOT)[0])

    def test_private_tests_are_shadow_only(self):
        paths = ["ratchet/src/test/java/run/ratchet/ExampleTest.java"]
        plan = lanes.validation_plan(ROOT, "pull_request", paths)[0]
        self.assertEqual(plan, lanes.select(ROOT, paths)[0])
        self.assertTrue(json.loads(plan["integration"]))
        self.assertIn("ratchet", lanes.shadow_plan(paths, plan))
        self.assertIsNone(lanes.shadow_plan(paths + ["ratchet/src/main/java/A.java"], plan))
        self.assertIsNone(lanes.shadow_plan(["stores/ratchet-store-mysql/src/test/java/CaseTest.java"], plan))


class RequiredChecksTest(unittest.TestCase):
    def test_mariadb_integration_events(self):
        full = lanes.select(ROOT)[0]
        for event in ("push", "pull_request", "workflow_call"):
            with self.subTest(event=event):
                self.assertIn("mariadb-integration", lanes.required_jobs(full, event))
        self.assertNotIn("mariadb-integration", lanes.required_jobs(full, "merge_group"))
        self.assertNotIn("mariadb-integration", lanes.required_jobs(full, "workflow_call", managed_only=True))

    def test_mariadb_integration_follows_the_mysql_store(self):
        for store, expected in (("mysql", True), ("postgresql", False)):
            with self.subTest(store=store):
                plan = lanes.select(ROOT, [f"stores/ratchet-store-{store}/pom.xml"])[0]
                self.assertEqual("mariadb-integration" in lanes.required_jobs(plan, "pull_request"), expected)

    def test_mariadb_integration_uses_the_newest_store_image(self):
        versions = re.findall(r"'([^']+)'", setting(job_block("mariadb-store"), "version"))
        job = job_block("mariadb-integration")
        images = re.findall(r"-Dratchet\.mysql\.test\.image=mariadb:(\S+)", job)
        self.assertEqual(images, [versions[-1]])
        self.assertEqual(setting(job, "name"), f"integration-test (${{{{ matrix.server }}}}, MariaDB {versions[-1]})")

    def test_mariadb_integration_rows_cover_both_providers_drivers_and_isolation_levels(self):
        rows = dict(re.findall(r"(?m)^\s+- server: (\S+)\n\s+options: (.*)$", job_block("mariadb-integration")))
        self.assertEqual(rows, {
            "wildfly-managed": "''",
            "glassfish-managed": "-Dratchet.mysql.test.driver=mariadb -Dratchet.mysql.test.isolation=4",
        })

    def test_mariadb_integration_requires_non_skipped_hint_and_pool_tests(self):
        step = next(s for s in job_steps("mariadb-integration") if s.startswith("name: Check MariaDB"))
        script = textwrap.dedent(step.split("run: |\n", 1)[1])
        passed = '<testsuite tests="1" skipped="0"><testcase/></testsuite>'
        for name, other in [("MariadbStatementHintIT", "MariadbPoolIT"), ("MariadbPoolIT", "MariadbStatementHintIT")]:
            with tempfile.TemporaryDirectory() as directory:
                reports = Path(directory) / lanes.TESTSUITE / "target/failsafe-reports"
                reports.mkdir(parents=True)
                (reports / "TEST-OtherIT.xml").write_text(passed)
                (reports / f"TEST-run.ratchet.testsuite.mariadb.{other}.xml").write_text(passed)
                report = reports / f"TEST-run.ratchet.testsuite.mariadb.{name}.xml"
                for xml, expected in [
                    (None, False),
                    ('<testsuite tests="0" skipped="0"/>', False),
                    ('<testsuite tests="1" skipped="1"><testcase><skipped/></testcase></testsuite>', False),
                    (passed, True),
                ]:
                    with self.subTest(name=name, xml=xml):
                        if xml:
                            report.write_text(xml)
                        result = subprocess.run(["bash", "-ec", script], cwd=directory, capture_output=True)
                        self.assertEqual(result.returncode == 0, expected, result.stderr)

    def test_actions_keeps_one_coverage_cell_and_requires_remaining_stores(self):
        with tempfile.TemporaryDirectory() as directory:
            payload = Path(directory) / "event.json"
            payload.write_text("{}")
            env = dict(os.environ, GITHUB_EVENT_NAME="push", GITHUB_EVENT_PATH=str(payload),
                       GITHUB_OUTPUT="", GITHUB_STEP_SUMMARY="")
            for mode in ("--github-event", "--managed-only", "--full"):
                with self.subTest(mode=mode):
                    output = subprocess.check_output([sys.executable, lanes.__file__, mode], env=env, text=True)
                    plan = dict(line.split("=", 1) for line in output.splitlines())
                    rows = json.loads(plan["integration"])
                    if mode != "--full":
                        coverage = [row for row in rows if row.pop("coverage")]
                        self.assertEqual(coverage, [lanes.COVERAGE_CELL])
                        self.assertEqual(json.loads(plan["store_its"]), ["sqlserver"])
                        self.assertIn("store-integration", json.loads(plan["required_jobs"]))
                    self.assertEqual(rows, lanes.LANES["integration"])

    def test_store_filter_cannot_hide_deployment_tests(self):
        suite = ROOT / lanes.TESTSUITE / "src/test/java"
        self.assertTrue(list(suite.rglob("*IT.java")))
        self.assertFalse(list((suite / "run/ratchet/store").rglob("*.java")))

    def test_workflow_and_plan_agree_on_all_gate_dependencies(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        gate = workflow.split("  ci-required:\n", 1)[1]
        needs = re.search(r"needs: \[(.+)\]", gate)[1].split(", ")
        self.assertCountEqual(lanes.MATRIX_JOBS, lanes.LANES)
        full = lanes.select(ROOT)[0]
        self.assertCountEqual(needs, lanes.required_jobs(full, "pull_request"))
        self.assertCountEqual(set(needs) - {"managed-coverage"}, lanes.required_jobs(full, "push"))
        for job in set(needs) - {"changes", "workflow-lint"}:
            block = re.search(rf"(?ms)^  {job}:\n.*?(?=^  [\w-]+:|\Z)", workflow)[0]
            dependencies = "[changes, integration-test, store-integration]" if job == "managed-coverage" else "changes"
            self.assertIn(f"    needs: {dependencies}\n", block)
            self.assertIn(f"contains(fromJSON(needs.changes.outputs.required_jobs), '{job}')", block)

    def test_gate_accepts_only_expected_skips(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        script = textwrap.dedent(workflow.split("  ci-required:\n", 1)[1].split("run: |\n")[1])
        def passes(jobs, status, extra="skipped"):
            needs = {
                "changes": {"result": "success", "outputs": {"required_jobs": jobs}},
                "workflow-lint": {"result": "success"},
                "unit-tests": {"result": status},
                "build": {"result": extra},
            }
            return subprocess.run(["bash", "-ec", script], capture_output=True,
                                  env=dict(os.environ, RESULTS=json.dumps(needs))).returncode == 0

        required = json.dumps(["changes", "workflow-lint", "unit-tests"])
        self.assertTrue(passes(required, "success"))
        self.assertTrue(passes(json.dumps(["changes", "workflow-lint"]), "skipped"))
        for status in ("skipped", "failure", "cancelled"):
            self.assertFalse(passes(required, status))
        self.assertFalse(passes(required, "success", "failure"))
        for missing in (None, "", "[]", "{}", "invalid", '["changes","workflow-lint","lost"]'):
            self.assertFalse(passes(missing, "success"))

    def test_website_and_queue_jobs(self):
        for event in ("pull_request", "merge_group"):
            plan = lanes.validation_plan(ROOT, event, ["website/package.json"])[0]
            expected = ["workflow-lint", "changes"]
            if event == "pull_request":
                expected.append("a11y")
            self.assertCountEqual(lanes.required_jobs(plan, event), expected)
        broad = lanes.select(ROOT)[0]
        self.assertCountEqual(lanes.required_jobs(broad, "merge_group"), [
            "changes", "workflow-lint", "unit-tests", "build", "spotbugs", "license-gate",
            "mysql-read-committed", "mariadb-store"
        ])
        self.assertCountEqual(lanes.required_jobs(broad, "workflow_dispatch", True),
                              ["changes", "workflow-lint", "build", "store-integration", "integration-test"])


class RunMetricsTest(unittest.TestCase):
    def test_counts_parallel_work_and_rejects_incomplete_or_duplicate_pages(self):
        from run_metrics import summarize
        first = dict(id=1, run_id=23, run_attempt=1, name="first", status="completed", conclusion="success",
                     runner_id=10, created_at="2026-12-12T12:00:00Z", started_at="2026-12-12T12:01:00Z",
                     completed_at="2026-12-12T12:05:00Z")
        second = dict(first, id=2, name="second", completed_at="2026-12-12T12:06:00Z")
        pages = [dict(total_count=3, jobs=[first, second]),
                 dict(total_count=3, jobs=[dict(first, id=3, conclusion="skipped")])]
        result = summarize(pages)
        self.assertEqual(result["runner_minutes"], 9)
        self.assertEqual(result["elapsed_minutes"], 6)
        self.assertEqual(result["longest_job"], "second")
        inconsistent = [pages[0], dict(pages[1], total_count=4)]
        for invalid in (pages[:1], pages + [pages[1]], inconsistent):
            with self.assertRaises(ValueError):
                summarize(invalid)
