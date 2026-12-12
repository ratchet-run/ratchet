"""Find a Dependabot website update eligible for the protected main queue."""

import json
import os
from pathlib import Path
import re
import subprocess


BOT = "dependabot[bot]"
BOT_ID = 49699333
BRANCH = "dependabot/npm_and_yarn/website/"
MANIFESTS = {"website/package.json", "website/package-lock.json"}
CHECKS = {
    "CI required": (272272455, ".github/workflows/ci.yml"),
    "Analyze (Java)": (272272456, ".github/workflows/codeql.yml"),
}
ACTIONS_APP_ID = 15368
SHA = re.compile(r"[0-9a-f]{40}")


def is_dependabot(author):
    return author and author["login"] == BOT and author["id"] == BOT_ID and author["type"] == "Bot"


def non_major_update(message):
    # Dependabot's signed commit includes a structured block for all updates.
    block = re.search(r"^---\nupdated-dependencies:\n(.*?)^\.\.\.$", message, re.MULTILINE | re.DOTALL)
    if block is None:
        return False
    entries = re.split(r"^- dependency-name: \S[^\n]*\n", block[1], flags=re.MULTILINE)
    return len(entries) > 1 and not entries[0] and all(
        re.findall(r"^  update-type: (.*)$", entry, re.MULTILINE)
        in (["version-update:semver-patch"], ["version-update:semver-minor"])
        for entry in entries[1:]
    )


def required_run(run, workflow, repo_id, sha, branch):
    return (
        (run["workflow_id"], run["path"]) == workflow
        and run["event"] == "pull_request"
        and run["status"] == "completed"
        and run["conclusion"] == "success"
        and run["head_sha"] == sha
        and run["head_branch"] == branch
        and (run.get("head_repository") or {}).get("id") == repo_id
        and run["repository"]["id"] == repo_id
    )


def verified_update(comparison, sha, expected_files):
    commits = comparison["commits"]
    files = comparison["files"]
    paths = {file["filename"] for file in files}
    if not (paths and paths <= MANIFESTS and len(files) == len(paths) == expected_files
            and all(file["status"] == "modified" for file in files)):
        return False
    if comparison["total_commits"] != 1 or len(commits) != 1:
        return False
    commit = commits[0]
    return (
        commit["sha"] == sha
        and is_dependabot(commit.get("author"))
        and commit["commit"]["verification"]["verified"] is True
        and non_major_update(commit["commit"]["message"])
    )


def eligible_pr(api, event, repository):
    repo_id = event["repository"]["id"]
    run = event["workflow_run"]
    sha, branch = run["head_sha"], run["head_branch"]
    if not (SHA.fullmatch(sha) and branch.startswith(BRANCH) and
            any(required_run(run, workflow, repo_id, sha, branch) for workflow in CHECKS.values())):
        return None

    # The workflow_run's pull_requests list can be empty even for a same-repo PR.
    candidates = api(f"commits/{sha}/pulls?per_page=100")
    matches = [
        pr for pr in candidates
        if pr["state"] == "open" and pr["draft"] is False
        and is_dependabot(pr["user"])
        and pr["base"]["ref"] == "main" and pr["base"]["repo"]["id"] == repo_id
        and pr["head"]["sha"] == sha and pr["head"]["ref"] == branch
        and (pr["head"].get("repo") or {}).get("id") == repo_id
    ]
    if len(matches) != 1:
        return None

    pr = api(f"pulls/{matches[0]['number']}")
    if (pr["head"]["sha"] != sha or pr["base"]["ref"] != "main"
            or pr["state"] != "open" or pr["draft"] is not False
            or not SHA.fullmatch(pr["base"]["sha"])):
        return None

    # Compare immutable SHAs. Request only manifest paths and signed commit metadata.
    comparison = api(f"compare/{pr['base']['sha']}...{sha}", query=(
        "{total_commits, files: [.files[] | {filename, status}], "
        "commits: [.commits[] | {sha, author, commit: {verification: .commit.verification, message: .commit.message}}]}"
    ))
    if not verified_update(comparison, sha, pr["changed_files"]):
        return None

    checks = api(f"commits/{sha}/check-runs?filter=latest&per_page=100")["check_runs"]
    for name, workflow in CHECKS.items():
        matching = [
            check for check in checks if check["name"] == name and check["app"]["id"] == ACTIONS_APP_ID
            and check["head_sha"] == sha
        ]
        if len(matching) != 1:
            return None
        check = matching[0]
        if check["status"] != "completed" or check["conclusion"] != "success":
            return None
        link = re.fullmatch(
            rf"https://github\.com/{re.escape(repository)}/actions/runs/([0-9]+)/job/{check['id']}",
            check["details_url"],
        )
        if link is None:
            return None
        checked_run = api(f"actions/runs/{link[1]}")
        if (checked_run["check_suite_id"] != check["check_suite"]["id"]
                or not required_run(checked_run, workflow, repo_id, sha, branch)):
            return None

    return pr["number"], sha


def main():
    repository = os.environ["GITHUB_REPOSITORY"]

    def api(path, query=None):
        command = ["gh", "api", f"repos/{repository}/{path}"]
        if query is not None:
            command.extend(["--jq", query])
        return json.loads(subprocess.check_output(command, text=True))

    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    result = eligible_pr(api, event, repository)
    if result is None:
        print("No verified Dependabot website head with both required checks.")
        return

    number, head = result
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        output.write(f"number={int(number)}\nhead={head}\n")
    print(f"Verified Dependabot pull request #{number} at {head}.")


if __name__ == "__main__":
    main()
