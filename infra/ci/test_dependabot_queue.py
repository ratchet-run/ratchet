import unittest

from dependabot_queue import eligible_pr, non_major_update


REPOSITORY = "ratchet-run/ratchet"
REPO = {"id": 1224683189}
HEAD = "4" * 40
BASE = "b" * 40
BRANCH = "dependabot/npm_and_yarn/website/website-minor-and-patch-example"
BOT = {"login": "dependabot[bot]", "id": 49699333, "type": "Bot"}
MESSAGE = (
    "Bump website dependencies\n\n"
    "---\nupdated-dependencies:\n"
    "- dependency-name: playwright\n  update-type: version-update:semver-patch\n"
    "- dependency-name: vitepress\n  update-type: version-update:semver-minor\n...\n"
)
CI = {
    "workflow_id": 272272455, "path": ".github/workflows/ci.yml", "id": 20,
    "event": "pull_request", "status": "completed", "conclusion": "success",
    "head_sha": HEAD, "head_branch": BRANCH, "repository": REPO,
    "head_repository": REPO, "check_suite_id": 310, "pull_requests": [],
}
CODEQL = {
    **CI, "workflow_id": 272272456, "path": ".github/workflows/codeql.yml",
    "id": 30, "check_suite_id": 320,
}


def check(run, name, job):
    return {
        "name": name, "id": job, "head_sha": HEAD, "status": "completed", "conclusion": "success",
        "app": {"id": 15368}, "check_suite": {"id": run["check_suite_id"]},
        "details_url": f"https://github.com/{REPOSITORY}/actions/runs/{run['id']}/job/{job}",
    }


class DependabotQueueTest(unittest.TestCase):
    def setUp(self):
        self.pr = {
            "number": 732, "user": BOT, "state": "open", "draft": False, "changed_files": 2,
            "base": {"ref": "main", "repo": REPO, "sha": BASE},
            "head": {"ref": BRANCH, "repo": REPO, "sha": HEAD},
        }
        self.comparison = {
            "total_commits": 1,
            "commits": [{"sha": HEAD, "author": BOT,
                         "commit": {"verification": {"verified": True}, "message": MESSAGE}}],
            "files": [
                {"filename": "website/package.json", "status": "modified"},
                {"filename": "website/package-lock.json", "status": "modified"},
            ],
        }
        self.codeql_check = check(CODEQL, "Analyze (Java)", 130)
        self.api = {
            f"commits/{HEAD}/pulls?per_page=100": [self.pr],
            "pulls/732": self.pr,
            f"compare/{BASE}...{HEAD}": self.comparison,
            f"commits/{HEAD}/check-runs?filter=latest&per_page=100": {
                "check_runs": [check(CI, "CI required", 120), self.codeql_check],
            },
            "actions/runs/20": CI,
            "actions/runs/30": CODEQL,
        }

    def evaluate(self, run=CI):
        def get(path, query=None):
            return self.api[path]

        return eligible_pr(get, {"repository": REPO, "workflow_run": run}, REPOSITORY)

    def test_empty_workflow_pr_list_resolves_signed_update_on_either_completion(self):
        for run in (CI, CODEQL):
            with self.subTest(workflow=run["path"]):
                self.assertEqual(self.evaluate(run), (732, HEAD))

    def test_manual_or_wrong_workflow_does_not_supply_required_pr_evidence(self):
        for run in ({**CI, "event": "workflow_dispatch"}, {**CI, "workflow_id": 200},
                    {**CI, "head_repository": {"id": 10}}):
            self.assertIsNone(self.evaluate(run))

    def test_contributor_cannot_qualify_with_the_same_branch_shape(self):
        self.pr["user"] = {"login": "contributor", "id": 67, "type": "User"}
        self.assertIsNone(self.evaluate())

    def test_changed_head_disables_queue(self):
        self.api["pulls/732"] = {**self.pr, "head": {**self.pr["head"], "sha": "a" * 40}}
        self.assertIsNone(self.evaluate())

    def test_only_verified_website_manifest_update_is_eligible(self):
        self.comparison["files"][1]["filename"] = ".github/workflows/ci.yml"
        self.assertIsNone(self.evaluate())
        self.comparison["files"][1]["filename"] = "website/package-lock.json"
        self.comparison["commits"][0]["commit"]["verification"]["verified"] = False
        self.assertIsNone(self.evaluate())

    def test_both_required_actions_checks_must_match_exact_head_and_workflow(self):
        self.codeql_check["conclusion"] = "failure"
        self.assertIsNone(self.evaluate())
        self.codeql_check["conclusion"] = "success"
        self.api["actions/runs/30"] = {**CODEQL, "head_sha": BASE}
        self.assertIsNone(self.evaluate())

    def test_every_grouped_update_must_be_explicitly_minor_or_patch(self):
        self.assertTrue(non_major_update(MESSAGE))
        self.assertFalse(non_major_update(MESSAGE.replace("semver-minor", "semver-major")))
        self.assertFalse(non_major_update(MESSAGE.replace("  update-type: version-update:semver-minor\n", "")))
