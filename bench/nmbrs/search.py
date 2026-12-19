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

"""Run the ferrosa-search HTTP contract against a disposable local endpoint."""

import argparse
import json
import math
import re
import secrets
import tempfile
from pathlib import Path

import yaml

import gate
import node

WORKLOAD = gate.WORKLOADS / "search_coverage.yaml"
REFERENCE = gate.ROOT / "references/search.jsonl"
VERSION = "8.17.0"
INDEX = "nmbrs-search-example"


def validate(rows):
    ops = yaml.safe_load(WORKLOAD.read_text())["phases"]["contract"]["ops"]
    if not ops or len(rows) != len(ops):
        raise ValueError(f"expected {len(ops)} operations, got {len(rows)}")
    for cycle, ((name, fields), row) in enumerate(zip(ops.items(), rows)):
        if (row["op"], row["cycle"], row["fields"]) != (name, cycle, fields):
            raise ValueError(f"request mismatch at cycle {cycle}: expected {name}")
        if not re.fullmatch(r"[24][0-9]{2}", fields["ok_status"]):
            raise ValueError(f"{name} requires a single expected status")


def reference():
    rows = list(gate.records(REFERENCE))
    validate(rows)
    if (
        any(r["status"] != "ok" for r in rows)
        or rows[0]["body"]["version"]["number"] != VERSION
    ):
        raise ValueError("invalid search reference")
    return rows


def canonical(value, key=""):
    # Preserve the exact document, even when a field name looks like metadata.
    if key == "_source":
        return value
    if isinstance(value, list):
        return [canonical(item) for item in value]
    if isinstance(value, dict):
        if key == "error":
            return {"type": value.get("type"), "has_reason": bool(value.get("reason"))}
        return {k: canonical(v, k) for k, v in value.items()}
    if (
        key in ("took", "_seq_no", "_primary_term")
        and type(value) is int
        and value >= 0
    ):
        return "<integer>"
    if (
        key in ("_score", "max_score")
        and type(value) in (float, int)
        and math.isfinite(value)
        and value >= 0
    ):
        return "<score>"
    return value


def result(row):
    body = row["body"]
    if row["op"] == "auto_id" and isinstance(body, dict):
        if isinstance(body.get("_id"), str) and body["_id"]:
            return canonical({**body, "_id": "<generated>"})
    if row["op"] == "info":
        # Product names, build metadata and server versions need not match.
        version = body.get("version") if isinstance(body, dict) else None
        number = version.get("number") if isinstance(version, dict) else None
        return isinstance(number, str) and bool(number)
    if row["op"] == "health" and isinstance(body, dict):
        return {k: body.get(k) for k in ("status", "timed_out", "number_of_nodes")}
    if row["op"] in ("get_source", "replacement_source", "updated_source"):
        return body
    return canonical(body)


def compare(actual, expected):
    validate(actual)
    failures = []
    for row, ref in zip(actual, expected, strict=True):
        if row["status"] != "ok":
            failures.append(
                f"{row['op']}: {row.get('message', 'HTTP operation failed')}"
            )
            continue
        left, right = (json.dumps(result(r), sort_keys=True) for r in (row, ref))
        if left != right:
            failures.append(f"{row['op']}: expected {right}, got {left}")
    return failures


def run(binary, endpoint, index):
    with tempfile.TemporaryDirectory(prefix="ferrosa-search-") as tmp:
        work = Path(tmp)
        output = work / "actual.jsonl"
        workload = node.with_record_file(WORKLOAD, output, work / "run.yaml")
        summary = node.nmbrs(
            binary.resolve(),
            work,
            [
                f"workload={workload}",
                f"endpoint={endpoint}",
                f"idx={index}",
            ],
        )
        if summary["exit"] or not output.is_file():
            raise RuntimeError((work / "nmbrs.log").read_text()[-1500:])
        rows = [
            json.loads(line.replace(index, INDEX))
            for line in output.read_text().splitlines()
        ]
        validate(rows)
        return rows


def record(rows, dest):
    validate(rows)
    if (
        any(r["status"] != "ok" for r in rows)
        or rows[0]["body"]["version"]["number"] != VERSION
    ):
        raise ValueError(f"recording requires a successful Elasticsearch {VERSION} run")
    info = rows[0]["body"]
    info["name"], info["cluster_name"], info["cluster_uuid"] = (
        "reference",
        "reference",
        "reference",
    )
    rows[1]["body"]["cluster_name"] = "reference"
    duplicate = next(r for r in rows if r["op"] == "duplicate_index")
    uuid = duplicate["body"]["error"]["index_uuid"]
    with dest.open("x") as out:
        for row in rows:
            line = json.dumps(row, separators=(",", ":"), sort_keys=True)
            print(line.replace(uuid, "reference-uuid"), file=out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nmbrs-bin", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--record", type=Path, help="write a new reference for review")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("invalid port")
    index = "nmbrs-search-" + secrets.token_hex(8)
    print(f"Test index: {index}", flush=True)
    if not args.record:
        gate.check_fixtures()
    rows = run(args.nmbrs_bin, f"http://127.0.0.1:{args.port}", index)
    if args.record:
        record(rows, args.record)
        return 0
    failures = compare(rows, reference())
    for failure in failures:
        print(failure)
    print(f"{len(rows)} operations, {len(failures)} failures")
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
