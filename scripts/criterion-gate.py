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

"""Fail closed on missing Criterion evidence; reject a confident >5% slowdown.

The 5% budget is an explicit initial CI policy, not an empirically calibrated
platform SLA. The ABBA runner requires both independent comparisons to reject
before failing on timing; missing/malformed evidence always fails immediately.
"""
import argparse
import json
import math
from pathlib import Path

EXPECTED = {"task_pool/warm_lookup", "task_pool/parallel_lookup_4"}


def evaluate(root, budget, invert=False):
    observed = {}
    for path in root.glob("**/change/estimates.json"):
        identity = json.loads((path.parent.parent / "new/benchmark.json").read_text())["full_id"]
        mean = json.loads(path.read_text())["mean"]
        interval = mean["confidence_interval"]
        low, high = interval["lower_bound"], interval["upper_bound"]
        if not all(math.isfinite(x) and x > -1 for x in (low, high)) or low > high:
            raise ValueError(f"invalid confidence interval for {identity}")
        if identity in observed:
            raise ValueError(f"duplicate measurement for {identity}")
        if invert:
            low, high = 1 / (1 + high) - 1, 1 / (1 + low) - 1
        observed[identity] = {"lower": low, "upper": high, "regression": low > budget}
    if set(observed) != EXPECTED:
        raise ValueError(f"missing/unexpected measurements: expected {sorted(EXPECTED)}, got {sorted(observed)}")
    return observed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, nargs="?")
    parser.add_argument("--combine", type=Path, nargs=2)
    parser.add_argument("--budget-percent", type=float, default=5.0)
    parser.add_argument("--invert", action="store_true")
    args = parser.parse_args()
    try:
        if args.combine:
            reports = [json.loads(path.read_text())["measurements"] for path in args.combine]
            if any(set(report) != EXPECTED for report in reports):
                raise ValueError("missing/unexpected measurements in paired verdicts")
            if any(type(row["regression"]) is not bool for report in reports for row in report.values()):
                raise ValueError("regression flags must be booleans")
            failed = sorted(key for key in EXPECTED if all(report[key]["regression"] for report in reports))
            print(json.dumps({"reproduced_regressions": failed}))
            return int(bool(failed))
        if args.root is None:
            raise ValueError("measurement root is required")
        if not math.isfinite(args.budget_percent) or args.budget_percent < 0:
            raise ValueError("budget must be finite and non-negative")
        measurements = evaluate(args.root, args.budget_percent / 100, args.invert)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(json.dumps({"error": str(error)}))
        return 2
    print(json.dumps({"budget_percent": args.budget_percent, "measurements": measurements}, sort_keys=True))
    return int(any(row["regression"] for row in measurements.values()))


if __name__ == "__main__":
    raise SystemExit(main())
