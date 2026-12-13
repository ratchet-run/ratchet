"""Summarize paginated Actions jobs from one CI attempt without adding a CI job."""
import json
import sys
from datetime import datetime


def summarize(pages):
    jobs = [job for page in pages for job in page["jobs"]]
    unique_jobs = len({job["id"] for job in jobs})
    if not jobs or unique_jobs != len(jobs) or any(page["total_count"] != unique_jobs for page in pages):
        raise ValueError("Missing or incomplete job pages")
    if len({(job["run_id"], job["run_attempt"]) for job in jobs}) != 1:
        raise ValueError("Use a single workflow run attempt")
    if any(job["status"] != "completed" for job in jobs):
        raise ValueError("Wait for the attempt to complete")
    executed = [job for job in jobs if job["conclusion"] != "skipped" and job["runner_id"]]
    if not executed:
        raise ValueError("No jobs ran")

    def timestamp(value):
        # Python 3.10 needs an explicit UTC offset for GitHub timestamps.
        return datetime.fromisoformat(value.replace("Z", "+00:00"))

    def minutes(start, end):
        return (timestamp(end) - timestamp(start)).total_seconds() / 60

    return {
        "run": jobs[0]["run_id"],
        "attempt": jobs[0]["run_attempt"],
        "executed": len(executed),
        "runner_minutes": round(sum(minutes(j["started_at"], j["completed_at"]) for j in executed), 2),
        "elapsed_minutes": round(minutes(min(j["created_at"] for j in jobs),
                                         max(j["completed_at"] for j in executed)), 2),
        "longest_job": max(executed, key=lambda j: minutes(j["started_at"], j["completed_at"]))["name"],
    }


if __name__ == "__main__":
    print(json.dumps(summarize(json.load(sys.stdin)), indent=2))
