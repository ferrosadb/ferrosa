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

"""Run isolated protocol workloads. The lab option requires disposable data."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import signal
import tempfile
import time

import yaml
import node

ROOT = Path(__file__).resolve().parent / "load"
CASES = {
    "keyvalue": "cql",
    "iot": "cql",
    "pg_vector_knn": "pg",
    "benchrow_graph": "bolt",
    "sparql_benchrow": "sparql",
}


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def workload_args(name, proto, host, ports, rf, opts):
    args = [f"workload={ROOT / (name + '.yaml')}", "scenario=default"]
    if proto == "sparql":
        url = f"http://{host}:{ports[proto]}/sparql"
        args.extend([f"query_url={url}", f"update_url={url}/update"])
    else:
        args.extend([f"host={host}", f"port={ports[proto]}"])
    if proto == "cql":
        args.extend(["connect_keyspace=", f"rf={rf}"])
    if name == "graph_schema":
        return args + ["keyspace=bench", "concurrency=1"]
    args += [f"concurrency={opts.concurrency}", f"verify_count={min(1000, opts.rows)}"]
    if name == "iot":
        return args + [f"rampup_readings={opts.rows}", f"main_cycles={opts.iot_cycles}"]
    size = "keycount" if name == "keyvalue" else "rows"
    return args + [
        f"{size}={opts.rows}",
        f"main_ms={opts.seconds * 1000}",
        f"main_chunk={opts.main_chunk or (opts.concurrency * 4 if proto == 'sparql' else min(opts.rows, 1000))}",
    ]


def fixed_workload(name, out, cycles, source):
    # Replace only the timed cursor. Keep the driver operations and verification.
    if name == "sparql_benchrow":
        base = source / "crates/nmbrs/drivers/sparql/keyed_records.yaml"
        if (
            sha(base)
            != "f1ce610e53769db48a528951bb8083d3a0a34c707d85b36cfefa8e7bed269a8e"
        ):
            raise ValueError("unexpected SPARQL driver version")
        text = (
            base.read_text()
            .replace("params:\n", "params:\n  adapter: http\n", 1)
            .replace("urn:nmbrs:records", "urn:ferrosa:benchmark")
        )
    else:
        text = (ROOT / f"{name}.yaml").read_text()
    cursor = "until_elapsed(main_chunk, main_ms)"
    if text.count(cursor) != 1:
        raise ValueError(f"unexpected cursor in {name}")
    path = out / f"{name}.yaml"
    spec = yaml.safe_load(text.replace(cursor, f"range(0, {cycles})"))
    spec["scenarios"] = {"default": spec["scenarios"]["default"]}
    for key in ("main_chunk", "main_ms"):
        del spec["params"][key]
    path.write_text(yaml.safe_dump(spec, sort_keys=False))
    return path


def main():
    p = argparse.ArgumentParser(description=__doc__)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--ferrosa-bin", type=Path)
    mode.add_argument(
        "--disposable-lab",
        type=Path,
        help="private endpoint config; benchmark tables are reset",
    )
    p.add_argument("--nmbrs-bin", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--cases", nargs="+", choices=CASES, default=list(CASES))
    p.add_argument("--offset", type=int, default=16000)
    p.add_argument("--rows", type=int, default=100)
    p.add_argument("--concurrency", type=int, default=1)
    p.add_argument("--main-chunk", type=int, help="Initial sample for timed workloads")
    p.add_argument("--cycles", type=int, help="Exact main work per case, including IoT")
    p.add_argument(
        "--nmbrs-source", type=Path, help="Pinned driver checkout for fixed SPARQL"
    )
    p.add_argument("--seconds", type=int, default=2)
    p.add_argument("--iot-cycles", type=int, default=200)
    p.add_argument("--reps", type=int, default=1)
    a = p.parse_args()
    if min(a.rows, a.concurrency, a.seconds, a.iot_cycles, a.reps) < 1:
        p.error("positive sizes and durations required")
    if a.main_chunk is not None and a.main_chunk < 1:
        p.error("main chunk must be positive")
    if a.cycles is not None:
        if a.cycles < 1:
            p.error("positive cycle count required")
        if "sparql_benchrow" in a.cases and not a.nmbrs_source:
            p.error("fixed SPARQL needs --nmbrs-source")
        a.iot_cycles = a.cycles
    os.umask(0o077)
    signal.signal(signal.SIGTERM, node._raise_interrupt)
    out = a.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    binary = a.nmbrs_bin.resolve(strict=True)
    fixed = {
        name: fixed_workload(name, out, a.cycles, a.nmbrs_source)
        for name in a.cases
        if a.cycles and name != "iot"
    }
    failed = False
    with ExitStack() as stack:
        if a.ferrosa_bin:
            root = Path(
                stack.enter_context(tempfile.TemporaryDirectory(prefix="load-node-"))
            ).resolve()
            host = "127.0.0.1"
            ports = node.PORTS
            for k in ports:
                ports[k] += a.offset
            pw = node.make_password_file(root / "admin.pw")
            server = node.Node(
                a.ferrosa_bin.resolve(strict=True), root / "node", pw.read_text()
            )
            stack.callback(server.stop)
            server.start()
            rf = 1
            server_sha = sha(a.ferrosa_bin)
        else:
            cfg = json.loads(a.disposable_lab.read_text())
            if cfg["environment"] != "ferrosa-lab" or not cfg["dedicated"]:
                p.error("requires a disposable ferrosa-lab cluster")
            host, ports, rf = cfg["host"], cfg["ports"], cfg["rf"]
            pw = Path(cfg["password_file"]).resolve(strict=True)
            server_sha = cfg["server_sha256"]
        meta = dict(
            driver_sha256=sha(binary),
            server_sha256=server_sha,
            local=bool(a.ferrosa_bin),
            rf=rf,
            rows=a.rows,
            concurrency=a.concurrency,
            seconds=a.seconds,
            cycles=a.cycles,
            fixed_workloads={name: sha(f) for name, f in fixed.items()},
            main_chunk=a.main_chunk,
            iot_cycles=a.iot_cycles,
            reps=a.reps,
            cases=a.cases,
            workloads={f.name: sha(f) for f in ROOT.glob("*.yaml")},
        )
        (out / "run.json").write_text(json.dumps(meta, indent=2))
        for rep in range(a.reps):
            for case in a.cases:
                for name in (
                    ["graph_schema", case] if case == "benchrow_graph" else [case]
                ):
                    proto = CASES.get(name, "cql")
                    work = out / f"r{rep}-{name}"
                    args = workload_args(name, proto, host, ports, rf, a)
                    if name in fixed:
                        args[0] = f"workload={fixed[name]}"
                        args = [
                            arg
                            for arg in args
                            if not arg.startswith(("main_chunk=", "main_ms="))
                        ]
                    print(work.name, flush=True)
                    start = time.time()
                    r = node.nmbrs(
                        binary,
                        work,
                        args + [f"username={node.ADMIN_USER}", f"password_file={pw}"],
                    )
                    passed = {
                        p["phase"] for p in r["phases"] if p["status"] == "completed"
                    }
                    needed = (
                        {"schema"}
                        if name == "graph_schema"
                        else {"rampup", "verify", "main"}
                    )
                    ok = (
                        not (r["exit"] or r["errors"] or r["log_errors"])
                        and needed <= passed
                    )
                    record = dict(
                        name=name,
                        rep=rep,
                        start=start,
                        elapsed=time.time() - start,
                        ok=ok,
                        exit=r["exit"],
                        errors=len(r["errors"]),
                        log_errors=len(r["log_errors"]),
                        phases=r["phases"],
                    )
                    (work / "outcome.json").write_text(json.dumps(record, indent=2))
                    print(record, flush=True)
                    if not ok:
                        failed = True
                        break
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
