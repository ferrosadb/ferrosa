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

"""Compare every operation and cycle against the pinned reference run."""

import argparse
from contextlib import nullcontext
from dashboard import Dashboard
import hashlib
import json
import os
from pathlib import Path
import signal
import tempfile

import yaml
import node
import oracle

ROOT = Path(__file__).resolve().parent
WORKLOADS = ROOT / "workloads"
SUITES = {
    "pg": "pg_coverage",
    "bolt": "cypher_coverage",
    "sparql": "sparql_coverage",
    "cql": "cql_coverage",
}


def inventory(records):
    result = {}
    for record in records:
        key = record["op"], record["cycle"]
        if key in result or record["status"] not in ("ok", "error"):
            raise ValueError(f"duplicate or malformed record {key}")
        result[key] = record
    return result


def compare(actual, reference, expected):
    a, b = inventory(actual), inventory(reference)
    errors = {}
    for key in sorted(a.keys() | b.keys()):
        if key not in a or key not in b:
            errors[key] = "missing result or reference"
            continue
        verdict, detail = oracle.judge(key[0], a[key], b[key], expected.get(key[0]))
        if verdict != oracle.PASS:
            errors[key] = f"{verdict} {detail}"
    return errors


def records(path):
    with path.open() as src:
        yield from map(json.loads, src)


def check_fixtures():
    manifest = json.loads((ROOT / "fixtures.json").read_text())
    files = [
        *WORKLOADS.glob("*.yaml"),
        *(ROOT / "references").glob("*.jsonl"),
        ROOT / "expected.json",
    ]
    if manifest != {
        str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in files
    }:
        raise ValueError(
            "Fixture change requires reviewing the reference and updating fixtures.json"
        )
    for proto, name in SUITES.items():
        document = yaml.safe_load((WORKLOADS / f"{name}.yaml").read_text())
        ops = [
            op
            for phase in document["scenarios"]["default"]
            for op in document["phases"][phase]["ops"]
        ]
        ref = inventory(records(ROOT / "references" / f"{proto}.jsonl"))
        if not ops or len(set(ops)) != len(ops) or set(ops) != {k[0] for k in ref}:
            raise ValueError(f"operation inventory mismatch for {name}")
        if set(oracle.load_expected(ROOT / "expected.json", name)) - set(ops):
            raise ValueError(f"orphan expectations for {name}")


def run(args, tmp, pw):
    failed = 0
    for proto in args.protocols:
        name = SUITES[proto]
        work = tmp / proto
        creds = [f"username={node.ADMIN_USER}", f"password_file={pw}", "concurrency=1"]
        host = "127.0.0.1"
        endpoint = [f"host={host}", f"port={node.PORTS[proto]}"]
        if proto == "bolt":
            setup = node.nmbrs(
                args.nmbrs_bin,
                work / "schema",
                [
                    f"workload={WORKLOADS / 'movies_graph_schema.yaml'}",
                    f"host={host}",
                    f"port={node.PORTS['cql']}",
                    "keyspace=movies",
                    "rf=1",
                    *creds,
                ],
            )
            if setup["exit"] or setup["errors"] or setup["log_errors"]:
                raise RuntimeError("Bolt schema setup failed")
            endpoint.append("database=movies")
        elif proto == "cql":
            endpoint.append("connect_keyspace=")
        elif proto == "sparql":
            url = f"http://{host}:{node.PORTS[proto]}/sparql"
            endpoint = [f"query_url={url}", f"update_url={url}/update"]
        output = work / "actual.jsonl"
        wl = node.with_record_file(
            WORKLOADS / f"{name}.yaml", output, work / "run.yaml"
        )
        phases = node.run_phases(args, work, wl, endpoint + creds, output)
        if any(phases["exit"]):
            raise RuntimeError(f"{proto} failed to execute all phases")
        ref = list(records(ROOT / "references" / f"{proto}.jsonl"))
        actual = list(records(output))
        expected = oracle.load_expected(ROOT / "expected.json", name)
        failures = compare(actual, ref, expected)
        failed += len(failures)
        if args.report:
            args.report.result(
                proto, len({r["op"] for r in ref}), len(actual), len(failures)
            )
        print(
            f"{proto} — {len(set(r['op'] for r in ref))} operations, {len(ref)} cycles, {len(failures)} failures",
            flush=True,
        )
        for (op, cycle), detail in failures.items():
            print(f"  {op}[{cycle}] {detail.splitlines()[0][:180]}")
    return int(bool(failed))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--ferrosa-bin", required=True, type=Path)
    parser.add_argument("--nmbrs-bin", required=True, type=Path)
    parser.add_argument("--protocols", nargs="+", choices=SUITES, default=list(SUITES))
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--dashboard", type=int, nargs="?", const=8080, metavar="PORT")
    parser.add_argument(
        "--results", type=Path, help="New directory for the local report"
    )
    args = parser.parse_args()
    if args.dashboard is not None and not 1 <= args.dashboard <= 65535:
        parser.error("invalid loopback dashboard port")
    if args.dashboard and not args.results:
        from datetime import datetime

        args.results = Path("nmbrs-results") / datetime.now().strftime("%Y%m%d-%H%M%S")
    args.nmbrs_bin = args.nmbrs_bin.resolve(strict=True)
    args.ferrosa_bin = args.ferrosa_bin.resolve(strict=True)
    check_fixtures()
    signal.signal(signal.SIGTERM, node._raise_interrupt)
    os.umask(0o077)
    for k in node.PORTS:
        node.PORTS[k] += args.offset
    with tempfile.TemporaryDirectory(prefix="nmbrs-") as path:
        tmp = Path(path).resolve()
        pw = node.make_password_file(tmp / "admin.pw")
        server = node.Node(args.ferrosa_bin, tmp / "node", pw.read_text())
        try:
            server.start()
            report = (
                Dashboard(args.results, args.dashboard)
                if args.results
                else nullcontext()
            )
            with report as args.report:
                return run(args, tmp, pw)
        finally:
            server.stop()


if __name__ == "__main__":
    raise SystemExit(main())
