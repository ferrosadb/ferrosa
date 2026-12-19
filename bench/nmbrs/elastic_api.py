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

"""Check the fork's v8 HTTP contract on an isolated Ferrosa node."""

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

import node


def differences(known, failures, strict):
    """Require an explicit baseline edit for both fixes and regressions."""
    return set(failures) if strict else known.symmetric_difference(failures)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ferrosa-bin", type=Path, required=True)
    parser.add_argument("--nmbrs-bin", type=Path, required=True)
    parser.add_argument(
        "--source", type=Path, required=True, help="Pinned nmbrs checkout"
    )
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args()
    os.environ["NMBRS_SOURCE"] = str(args.source.resolve())
    sys.path.insert(0, str(Path(__file__).resolve().with_name("elastic")))
    import behavior
    import contract
    import examples

    for key in node.PORTS:
        node.PORTS[key] += args.offset
    with tempfile.TemporaryDirectory() as tmp:
        server = node.Node(
            args.ferrosa_bin.resolve(),
            Path(tmp),
            extra_env={"FERROSA_SEARCH_ENABLED": "true"},
        )
        try:
            server.start()
            regressions = contract.replay(
                args.nmbrs_bin,
                node.PORTS["graph"],
                behavior.REFERENCE,
                behavior.project,
            )
            regressions.update(
                contract.replay(
                    args.nmbrs_bin,
                    node.PORTS["graph"],
                    examples.REFERENCE,
                    examples.project,
                )
            )
            failures = contract.replay(args.nmbrs_bin, node.PORTS["graph"])
        finally:
            server.stop()
    matches = {"success": [], "negative": [], "guarded": []}
    for row in contract.cases():
        if row["id"] not in failures:
            category = (
                "guarded"
                if row.get("guarded")
                else "success"
                if row["status"] < 300
                else "negative"
            )
            matches[category].append(row["id"])
    args.report.write_text(
        json.dumps(
            {
                "matches": matches,
                "mismatches": failures,
                "behavior_failures": regressions,
            },
            indent=2,
        )
        + "\n"
    )
    print(
        {key: len(value) for key, value in matches.items()}, len(failures), "mismatches"
    )
    known = set(Path(__file__).with_name("elastic_gaps.txt").read_text().splitlines())
    changed = differences(known, failures, args.strict)
    for op in sorted(changed):
        print(op, failures.get(op, "now matches, remove from elastic_gaps.txt"))
    print("Behavior mismatches:", len(regressions), regressions)
    return int(bool(changed or regressions))


if __name__ == "__main__":
    raise SystemExit(main())
