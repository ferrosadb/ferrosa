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

"""Fixed-work paired trials for the nmbrs protocol workloads."""

import argparse
from contextlib import closing, contextmanager
import hashlib
from functools import lru_cache
import heapq
import json
import math
import os
from pathlib import Path
import re
import select
import shlex
import signal
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import yaml
import ab_host
import ab_report
import load_test as load
import node
import review_load

CODECS = {"lz4": "LZ4Compressor", "zstd": "ZstdCompressor", "none": "NoCompressor"}


def schedule(reps):
    for rep in range(reps):
        for arm in "AB" if rep % 2 == 0 else "BA":
            yield rep, arm


def per_op(hosts, cycles):
    totals = {}
    for key in set().union(*(h["events"] for h in hosts)):
        values = [h["events"].get(key, {}).get("count") for h in hosts]
        scopes = {h["events"].get(key, {}).get("scope") for h in hosts}
        totals[key] = (
            sum(values) / cycles
            if cycles and None not in values and len(scopes) == 1
            else None
        )
    return totals


def check_hosts(nodes):
    if len({(n["ssh"], n["pid"]) for n in nodes}) != len(nodes):
        raise ValueError("duplicate database process")
    if any(
        not Path(n["data_dir"]).is_absolute()
        or not n["ssh"]
        or n["ssh"].startswith("-")
        or int(n["pid"]) < 1
        for n in nodes
    ):
        raise ValueError("require host, absolute data directory and positive PID")


def compression(samples, codec):
    raw = sum(h["after"]["logical"] for h in samples)
    stored = sum(h["after"]["stored"] for h in samples)
    seen = {c for h in samples for c in h["after"]["codecs"]}
    if (
        codec
        and seen
        and ("uncompressed" if codec == "none" else CODECS[codec]) not in seen
    ):
        raise ValueError(f"requested {codec} but observed {sorted(seen)}")
    return raw, stored, raw / stored if stored else None


def window_counts(samples, total, duration):
    events = per_op(samples, total)
    for key in events:
        for h in samples:
            window = h["window_s"]
            if h["events"].get(key, {}).get("scope") == "process":
                window = h.get("process_window_s", window)
            if not duration or abs(window / duration - 1) > 0.05:
                events[key] = None
                break
    return events


def delta(a, b):
    mismatches = [key for key in ("hardware", "workload", "cycles") if a[key] != b[key]]
    if not a["ok"] or not b["ok"] or mismatches:
        return dict(valid=False, reasons=mismatches or ["failed trial"])

    def pct(x, y):
        return round((y / x - 1) * 100, 4) if x and y is not None else None

    return dict(
        valid=True,
        throughput_pct=pct(a["rate"], b["rate"]),
        cycles_per_op_pct=pct(
            a.get("per_op", {}).get("cycles"), b.get("per_op", {}).get("cycles")
        ),
        cpu_us_pct=pct(
            a.get("per_op", {}).get("cpu_us"), b.get("per_op", {}).get("cpu_us")
        ),
        worst_p99_pct=pct(a.get("p99"), b.get("p99")),
    )


def recall(expected, actual):
    if len(set(actual)) != len(actual) or len(actual) > len(expected):
        raise ValueError("duplicate or excess neighbors")
    return len(set(expected).intersection(actual)) / len(expected)


def neighbors(rows, query, metric, k):
    def score(item):
        i, vector = item
        if metric == "l2":
            return sum((x - y) ** 2 for x, y in zip(vector, query, strict=True)), i
        dot = sum(x * y for x, y in zip(vector, query, strict=True))
        # Query norm is constant for ranking.
        return -dot / math.sqrt(sum(x * x for x in vector)), i

    return [i for i, _ in heapq.nsmallest(k, enumerate(rows), key=score)]


@lru_cache(maxsize=1536)
def coefficients(i):
    # Mirror these bounded integer operations in the nmbrs bindings.
    seed = hashlib.sha256(str(i).encode()).digest()
    return (
        int.from_bytes(seed[:2], "little") + 1,
        int.from_bytes(seed[2:4], "little") + 1,
        997 + 2 * i,
    )


def vector(index, dims):
    return [((index + x) * y) % mod for x, y, mod in map(coefficients, range(dims))]


def vector_workload(spec, dims, k):
    spec["params"]["k"] = str(k)
    phases = spec["phases"]
    schema = phases["schema"]["ops"]["create_table"]
    schema["simple"] = schema["simple"].replace("vector(8)", f"vector({dims})")
    for phase, index, prefix in [
        ("rampup", "id", "v"),
        ("verify", "id", "v"),
        ("main", "add(op, 10000003)", "q"),
    ]:
        p = phases[phase]
        code = re.sub(r"(?m)^" + prefix + r"\d+\s*:=.*\n?", "", p["bindings"])
        fields = []
        for i in range(dims):
            x, y, mod = coefficients(i)
            code += f"{prefix}{i} := u64_mod(u64_mul(add({index}, {x}), {y}), {mod})\n"
            fields.append("{" + prefix + str(i) + "}")
        p["bindings"] = code
        for op in p["ops"].values():
            op["simple"] = re.sub(
                r"\[\{" + prefix + r"0\}[^\]]*\]",
                lambda _: "[" + ",".join(fields) + "]",
                op["simple"],
            )


def recall_run(opts, work, run):
    # Probe the immutable rampup corpus before mixed writes. Keep the exact
    # reference streaming and bounded by k, independent of the DB index.
    k = min(opts.rows, opts.k)
    phases = {}
    truth = {}
    for j in range(opts.queries):
        q = vector(opts.rows + 100003 + j, opts.dims)
        for metric, operator in (("l2", "<->"), ("cosine", "<=>")):
            label = f"{metric}{j}"
            truth[label] = neighbors(
                (vector(i, opts.dims) for i in range(opts.rows)), q, metric, k
            )
            sql = f"SELECT id FROM knn_items ORDER BY embedding {operator} '{json.dumps(q)}' LIMIT {k}"
            phases[label] = {"concurrency": 1, "ops": {label: {"simple": sql}}}
    record = work / "neighbors.jsonl"
    spec = dict(
        params=dict(adapter="pg", record_file=str(record)),
        scenarios=dict(default=list(phases)),
        phases=phases,
    )
    run("recall", spec, [])
    found = {}
    with record.open() as f:
        for line in f:
            op = json.loads(line)
            label = op["op"]
            if label in found or op["status"] != "ok":
                raise ValueError("bad recall record")
            ids = [int(r["id"]) for r in op["body"]]
            if any(i < 0 or i >= opts.rows for i in ids):
                raise ValueError("unexpected vector id")
            found[label] = dict(
                expected=truth[label], actual=ids, recall=recall(truth[label], ids)
            )
    if found.keys() != truth.keys():
        raise ValueError("missing recall results")
    (work / "recall.json").write_text(json.dumps(found, indent=2))
    return {
        m: statistics.mean(
            r["recall"] for name, r in found.items() if name.startswith(m)
        )
        for m in ("l2", "cosine")
    }


def payload(spec, size):
    spec["params"].pop("valuecount")
    for p in spec["phases"].values():
        if "bindings" in p:
            p["bindings"] = re.sub(
                r"(?m)^((?:seq|rw)_value\s*:=).*",
                lambda m: (
                    f"{m[1]} hashed_lorem_extract(hash({'op' if m[1].startswith('rw') else 'row'}), {size}, {size + 1})"
                ),
                p["bindings"],
            )


def line(proc, timeout=60):
    if not select.select([proc.stdout], [], [], timeout)[0]:
        raise TimeoutError("DB probe timed out")
    msg = proc.stdout.readline().strip()
    if not msg:
        raise RuntimeError("DB probe stopped; inspect host log")
    return msg


def send(proc, msg):
    proc.stdin.write(msg + "\n")
    proc.stdin.flush()


@contextmanager
def measure(hosts, work, prepare):
    probes = []
    samples = []
    try:
        for i, host in enumerate(hosts):
            program = Path(ab_host.__file__)
            cmd = [sys.executable, "-u", str(program)]
            if host.get("ssh"):
                cmd = [
                    "ssh",
                    "-T",
                    "-oBatchMode=yes",
                    "-oConnectTimeout=10",
                    "--",
                    host["ssh"],
                    "python3 -u -c " + shlex.quote(program.read_text()),
                ]
            with (work / f"host{i}.log").open("w") as log:
                proc = subprocess.Popen(
                    cmd,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=log,
                    text=True,
                )
            probes.append(proc)
            send(proc, json.dumps(host))
            samples.append(json.loads(line(proc, 120)))
        prepare()
        for proc in probes:
            send(proc, "ready")
        for proc in probes:
            if line(proc) != "ready":
                raise RuntimeError("probe not ready")
        for proc in probes:
            send(proc, "start")
        for proc in probes:
            if line(proc) != "started":
                raise RuntimeError("unexpected DB probe response")
        yield samples
        for proc in probes:
            send(proc, "stop")
        for proc, sample in zip(probes, samples):
            sample.update(json.loads(line(proc)))
            if proc.wait(timeout=10):
                raise RuntimeError("DB collector failed")
    finally:
        for proc in probes:
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass
            try:
                proc.wait(timeout=7)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            proc.stdout.close()


def main_metrics(work):
    with closing(
        sqlite3.connect(
            (work / "sessions/latest/metrics.db").resolve().as_uri() + "?mode=ro",
            uri=True,
        )
    ) as db:
        total = 0
        p99 = None
        for _, _, count, _, _, percentile, _ in review_load.metrics(db, "main"):
            if count < total:
                raise ValueError("main counter reset")
            if count > total and percentile is not None:
                p99 = max(p99 or 0, percentile / 1e6)
            total = count
        return total, p99


def trial(a, arm, rep, name, env):
    work = a.out / f"{rep}-{arm}-{name}"
    work.mkdir()
    proto = load.CASES[name]
    host, ports, pw, rf, hosts, codec = env

    def args_for(case):
        return (
            ["cqldriver=scylla"] if load.CASES.get(case, "cql") == "cql" else []
        ) + [
            x
            for x in load.workload_args(
                case, load.CASES.get(case, "cql"), host, ports, rf, a
            )[2:]
            if not x.startswith(("main_ms=", "main_chunk="))
        ]

    args = args_for(name)

    def run(stage, doc, params):
        path = work / (stage + ".yaml")
        path.write_text(yaml.safe_dump(doc, sort_keys=False))
        if stage == "recall":
            params = [f"host={host}", f"port={ports['pg']}"]
        result = node.nmbrs(
            a.nmbrs_bin,
            work / stage,
            [
                f"workload={path}",
                "scenario=default",
                *params,
                f"username={node.ADMIN_USER}",
                f"password_file={pw}",
            ],
        )
        phases = result["phases"]
        if (
            result["exit"]
            or result["errors"]
            or result["log_errors"]
            or [p["phase"] for p in phases if p["status"] == "completed"]
            != doc["scenarios"]["default"]
        ):
            raise RuntimeError(f"{stage} failed, inspect {work.name}/{stage}/nmbrs.log")
        return phases

    path = (
        load.ROOT / "iot.yaml"
        if name == "iot"
        else load.fixed_workload(name, work, a.cycles, a.nmbrs_source)
    )
    spec = yaml.safe_load(path.read_text())
    if name == "keyvalue" and a.payload_bytes:
        payload(spec, a.payload_bytes)
    if name == "pg_vector_knn":
        vector_workload(spec, a.dims, min(a.rows, a.k))
    fingerprint = hashlib.sha256(
        json.dumps([spec, a.rows, a.cycles, a.concurrency, rf], sort_keys=True).encode()
    ).hexdigest()
    if name == "iot" and codec:
        spec["params"]["compression"] = CODECS[codec]
    if name == "keyvalue" and codec:
        op = spec["phases"]["schema"]["ops"]["create_table"]
        op["raw"] += " WITH compression = {'class':'" + CODECS[codec] + "'}"

    def scenario(phases):
        return dict(spec, scenarios={"default": phases})

    setup = spec["scenarios"]["default"][:-1]
    scores = {}

    def prepare():
        if proto == "bolt":
            run(
                "graph_schema",
                yaml.safe_load((load.ROOT / "graph_schema.yaml").read_text()),
                args_for("graph_schema"),
            )
        run("setup", scenario(setup), args)
        if proto == "pg":
            scores.update(recall_run(a, work, run))

    with measure(hosts, work, prepare) as samples:
        main = run("main", scenario(["main"]), args)[0]
    total, p99 = main_metrics(work / "main")
    duration = main["duration_s"]
    valid = (
        total == a.cycles
        and duration > 0
        and all(x >= a.min_recall for x in scores.values())
    )
    (work / "hosts.json").write_text(json.dumps(samples, indent=2))
    events = window_counts(samples, total, duration)
    excess = max(h["window_s"] / duration - 1 for h in samples) if duration else None
    raw, stored, ratio = compression(samples, codec)
    if a.require_compression and any(not h["after"]["stored"] for h in samples):
        valid = False
    if a.require_counters and any(events.get(e) is None for e in a.events):
        valid = False
    return dict(
        arm=arm,
        rep=rep,
        case=name,
        ok=valid,
        workload=fingerprint,
        cycles=total,
        seconds=duration,
        rate=total / duration if duration else None,
        p99=p99,
        recall=scores,
        per_op=events,
        window_overhead=excess,
        logical_bytes=raw,
        stored_bytes=stored,
        ratio=ratio,
        hardware=[
            hashlib.sha256(
                json.dumps(
                    [
                        h["hardware"],
                        {k: v.get("scope") for k, v in h["events"].items()},
                    ],
                    sort_keys=True,
                ).encode()
            ).hexdigest()
            for h in samples
        ],
    )


@contextmanager
def endpoint(a, arm):
    cfg = a.arms[arm]
    codec = cfg.get("codec")
    if "binary" in cfg:
        with tempfile.TemporaryDirectory(prefix="nmbrs-ab-") as tmp:
            root = Path(tmp)
            pw = node.make_password_file(root / "admin.pw")
            env = {"FERROSA_SSTABLE_COMPRESSION": codec} if codec else {}
            if a.flush_bytes:
                env["FERROSA_FLUSH_THRESHOLD_BYTES"] = str(a.flush_bytes)
            server = node.Node(
                Path(cfg["binary"]), root / "node", pw.read_text(), extra_env=env
            )
            try:
                server.start()
                hosts = [
                    dict(
                        pid=server.proc.pid,
                        data_dir=str(server.root / "data"),
                        sha256=cfg["sha256"],
                        events=a.events,
                    )
                ]
                yield "127.0.0.1", node.PORTS, pw, 1, hosts, codec
            finally:
                server.stop()
    else:
        hosts = [
            dict(h, sha256=cfg["server_sha256"], events=a.events) for h in cfg["nodes"]
        ]
        yield (
            cfg["host"],
            cfg["ports"],
            Path(cfg["password_file"]).resolve(strict=True),
            cfg["rf"],
            hosts,
            codec,
        )


def save(a, results):
    pairs = []
    for name in a.cases:
        for rep in range(a.reps):
            rows = {
                x["arm"]: x for x in results if x["case"] == name and x["rep"] == rep
            }
            if len(rows) == 2:
                pairs.append(dict(case=name, rep=rep, **delta(rows["A"], rows["B"])))
    stats = {}
    for name in a.cases:
        accepted = [p for p in pairs if p["case"] == name and p["valid"]]
        stats[name] = {}
        for key in (
            "throughput_pct",
            "cycles_per_op_pct",
            "cpu_us_pct",
            "worst_p99_pct",
        ):
            values = [p[key] for p in accepted if p.get(key) is not None]
            stats[name][key] = dict(
                n=len(values), median=statistics.median(values) if values else None
            )
    complete = len(pairs) == a.reps * len(a.cases) and all(p["valid"] for p in pairs)
    summary = dict(complete=complete, trials=results, pairs=pairs, stats=stats)
    temp = a.out / "summary.tmp"
    temp.write_text(json.dumps(summary, indent=2, allow_nan=False))
    temp.replace(a.out / "summary.json")
    ab_report.write(a.out, a.out / "index.html")
    return complete


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--nmbrs-bin", type=Path, required=True)
    p.add_argument("--nmbrs-source", type=Path)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--arms", type=Path, required=True)
    p.add_argument("--cases", nargs="+", choices=load.CASES, default=list(load.CASES))
    for key, default in [
        ("cycles", 10000),
        ("rows", 1000),
        ("reps", 3),
        ("concurrency", 4),
        ("dims", 128),
        ("k", 10),
        ("queries", 8),
        ("offset", 16000),
        ("payload-bytes", 600),
    ]:
        p.add_argument("--" + key, type=int, default=default)
    p.add_argument(
        "--events", nargs="+", choices=ab_host.EVENTS, default=list(ab_host.EVENTS)
    )
    p.add_argument("--flush-bytes", type=int, default=0)
    p.add_argument("--require-compression", action="store_true")
    p.add_argument("--require-counters", action="store_true")
    p.add_argument("--min-recall", type=float, default=0.95)
    a = p.parse_args()
    if (
        min(a.cycles, a.rows, a.reps, a.concurrency, a.dims, a.k, a.queries) < 1
        or not 0 <= a.min_recall <= 1
        or not 0 <= a.payload_bytes <= 8192
        or len(set(a.cases)) != len(a.cases)
        or a.flush_bytes < 0
        or a.dims > 1536
    ):
        p.error("invalid trial parameters")
    if "sparql_benchrow" in a.cases and not a.nmbrs_source:
        p.error("SPARQL requires --nmbrs-source")
    a.seconds = 1
    a.main_chunk = None
    a.iot_cycles = a.cycles
    a.nmbrs_bin = a.nmbrs_bin.resolve(strict=True)
    a.arms = json.loads(a.arms.read_text())
    if set(a.arms) != {"A", "B"}:
        p.error("two arms A and B required")
    if len({"binary" in cfg for cfg in a.arms.values()}) != 1:
        p.error("cannot pair a remote server with a local server")
    manifest = {}
    for key, cfg in a.arms.items():
        if cfg.get("codec") and cfg["codec"] not in CODECS:
            p.error("invalid codec")
        if "binary" in cfg:
            cfg["binary"] = str(Path(cfg["binary"]).resolve(strict=True))
            cfg["sha256"] = load.sha(Path(cfg["binary"]))
        elif (
            cfg.get("environment") != "ferrosa-lab"
            or cfg.get("dedicated") is not True
            or not cfg.get("nodes")
            or not all(h.get("ssh") for h in cfg["nodes"])
        ):
            p.error("requires dedicated ferrosa-lab and per-node SSH configuration")
        else:
            check_hosts(cfg["nodes"])
            if a.flush_bytes:
                p.error("configure remote flush thresholds on the servers")
        manifest[key] = dict(
            sha256=cfg.get("sha256") or cfg["server_sha256"], codec=cfg.get("codec")
        )
    os.umask(0o077)
    signal.signal(signal.SIGTERM, node._raise_interrupt)
    a.out = a.out.resolve()
    a.out.mkdir(parents=True, exist_ok=False)
    for k in node.PORTS:
        node.PORTS[k] += a.offset
    (a.out / "run.json").write_text(
        json.dumps(
            dict(
                arms=manifest,
                driver=load.sha(a.nmbrs_bin),
                client=ab_host.hardware(),
                **{
                    k: v
                    for k, v in vars(a).items()
                    if k not in ("arms", "out", "nmbrs_bin", "nmbrs_source")
                },
            ),
            indent=2,
        )
    )
    results = []
    save(a, results)
    for name in a.cases:
        for rep, arm in schedule(a.reps):
            with endpoint(a, arm) as env:
                print(rep, arm, name, flush=True)
                row = trial(a, arm, rep, name, env)
                results.append(row)
                save(a, results)
                print(json.dumps(row), flush=True)
    return int(not save(a, results))


if __name__ == "__main__":
    raise SystemExit(main())
