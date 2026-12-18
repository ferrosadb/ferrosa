#!/usr/bin/env python3
# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Fail when a scheduled workflow has stopped running on its schedule.

The `alert` job on each scheduled workflow fires only when a run happens and
fails. It cannot report a run that never started: GitHub disables a schedule
after 60 days without repository activity, a workflow can be disabled by hand,
and a broken workflow file produces no run at all. This check covers that
half. It reads every workflow under .github/workflows with a `schedule:`
trigger, takes the longest gap its crons allow (a daily cron may go 48 h, a
weekly one 8 days), and fails if the newest `schedule` run is older than that,
if there is none, or if the workflow is not `active`.

Usage: check-scheduled-workflows-ran.py [--repo owner/name]
Needs `gh` authenticated with actions: read.
"""

import argparse
import datetime as dt
import json
import pathlib
import re
import subprocess
import sys

WORKFLOWS = pathlib.Path(__file__).resolve().parents[2] / ".github" / "workflows"
DAY = dt.timedelta(days=1)


def crons(text: str) -> list[str]:
    head = text.split("\njobs:\n", 1)[0]
    if not re.search(r"(?m)^  schedule:", head):
        return []
    return re.findall(r"cron:\s*['\"]([^'\"]+)['\"]", head)


def allowed_gap(cron: str) -> dt.timedelta:
    """Two periods of the cron: one missed run is tolerated, two are not."""
    fields = cron.split()
    if len(fields) != 5:
        raise ValueError(f"not a five-field cron: {cron!r}")
    _minute, _hour, dom, month, dow = fields
    if dom == "*" and month == "*" and dow == "*":
        return 2 * DAY
    if dom == "*" and month == "*":
        return 8 * DAY
    raise ValueError(f"cron {cron!r}: only daily and weekly schedules are understood; extend allowed_gap")


def scheduled_workflows() -> dict[str, dt.timedelta]:
    found = {}
    for path in sorted(WORKFLOWS.glob("*.yml")):
        entries = crons(path.read_text(encoding="utf-8"))
        if entries:
            found[path.name] = min(allowed_gap(c) for c in entries)
    if not found:
        raise SystemExit(f"no scheduled workflow found under {WORKFLOWS}; the parser is wrong")
    return found


def gh_json(repo: str, endpoint: str) -> dict:
    out = subprocess.run(
        ["gh", "api", f"repos/{repo}/{endpoint}"], check=True, capture_output=True, text=True
    )
    return json.loads(out.stdout)


def check(repo: str, name: str, gap: dt.timedelta, now: dt.datetime) -> str | None:
    workflow = gh_json(repo, f"actions/workflows/{name}")
    if workflow["state"] != "active":
        return f"{name}: workflow state is {workflow['state']!r}, so its schedule does not fire"
    runs = gh_json(repo, f"actions/workflows/{name}/runs?event=schedule&per_page=1")["workflow_runs"]
    if not runs:
        return f"{name}: no scheduled run on record"
    created = dt.datetime.fromisoformat(runs[0]["created_at"].replace("Z", "+00:00"))
    age = now - created
    if age > gap:
        return f"{name}: last scheduled run {runs[0]['html_url']} is {age} old (allowed {gap})"
    print(f"ok  {name}: last scheduled run {age} ago (allowed {gap})")
    return None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", required=True)
    args = parser.parse_args()
    now = dt.datetime.now(dt.timezone.utc)
    problems = [p for name, gap in scheduled_workflows().items() if (p := check(args.repo, name, gap, now))]
    for problem in problems:
        print(f"::error::{problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
