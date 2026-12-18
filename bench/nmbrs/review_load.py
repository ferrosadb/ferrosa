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

"""Render saved nmbrs data offline. Raw logs, connection settings and databases stay private."""

import argparse
from contextlib import closing
from html import escape
import json
from pathlib import Path
import sqlite3


def metrics(db, phase):
    return db.execute(
        """
        SELECT s.timestamp_ms,s.interval_ms,s.count,s.p50,s.p95,s.p99,s.p999
        FROM metric_instance i JOIN metric_family f ON i.family_id=f.id
        JOIN sample_value s ON s.instance_id=i.id
        WHERE f.name='cycles_responsetime' AND instr(i.spec, ?) > 0
        ORDER BY s.timestamp_ms
    """,
        (f'phase="{phase}"',),
    )


def report(source, dest):
    meta = json.loads((source / "run.json").read_text())
    dest.mkdir(parents=True, exist_ok=True)
    results = []
    with (dest / "intervals.jsonl").open("w") as out:
        for file in sorted(source.glob("r*/outcome.json")):
            case = json.loads(file.read_text())
            path = file.parent / "sessions/latest/metrics.db"
            main = next((x for x in case["phases"] if x["phase"] == "main"), None)
            if case["name"] == "graph_schema" and case["ok"]:
                continue
            total = 0
            peak = [None] * 4
            if path.is_file():
                with closing(
                    sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
                ) as db:
                    for p in case["phases"]:
                        previous = 0
                        for stamp, interval, count, *latency in metrics(db, p["phase"]):
                            if count < previous:
                                raise ValueError("Counter reset within phase")
                            delta = count - previous
                            previous = count
                            if not delta:
                                continue
                            ms = [None if n is None else n / 1e6 for n in latency]
                            sample = dict(
                                case=case["name"],
                                rep=case["rep"],
                                phase=p["phase"],
                                timestamp_ms=stamp,
                                interval_ms=interval,
                                cycles=delta,
                                p50_ms=ms[0],
                                p95_ms=ms[1],
                                p99_ms=ms[2],
                                p999_ms=ms[3],
                            )
                            print(json.dumps(sample), file=out)
                            if p["phase"] == "main":
                                total = count
                                for i, x in enumerate(ms):
                                    if x is not None and (
                                        peak[i] is None or x > peak[i]
                                    ):
                                        peak[i] = x
            duration = main["duration_s"] if main else 0
            ok = bool(
                case["ok"]
                and total
                and duration
                and (not meta.get("cycles") or total == meta["cycles"])
            )
            results.append(
                dict(
                    name=case["name"],
                    rep=case["rep"],
                    ok=ok,
                    errors=case["errors"],
                    cycles=total,
                    seconds=duration,
                    rate=total / duration if ok else None,
                    worst_window_ms=peak,
                )
            )
    complete = all(x["ok"] for x in results) and {
        (x["name"], x["rep"]) for x in results
    } == {(name, rep) for rep in range(meta["reps"]) for name in meta["cases"]}
    (dest / "summary.json").write_text(
        json.dumps(dict(**meta, complete=complete, results=results), indent=2)
    )
    label = "Local smoke test" if meta["local"] else "Ferrosa lab"
    policy = (
        f"Each main phase requests {meta['cycles']} cycles."
        if meta.get("cycles")
        else f"IoT uses a fixed cycle count. Other workloads target {meta['seconds']} seconds."
    )
    html = f"""<!doctype html><html lang="en"><meta charset="utf-8"><title>Ferrosa load review</title>
<style>body{{font:16px system-ui;background:#101a29;color:#eef5ff;max-width:1150px;margin:4em auto;padding:0 1em}}
b,a,h2{{color:#74dfc2}} td,th{{text-align:right;padding:12px;border-bottom:1px solid #344155}}td:first-child,th:first-child{{text-align:left}}table{{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}}p{{line-height:1.7;color:#c0cddd}} .bad{{color:#ff9e95}}</style>
<h1>Ferrosa · {label}</h1><h2>{"Complete" if complete else "Incomplete"} · RF {meta["rf"]} · concurrency {meta["concurrency"]} · {meta["rows"]:,} seed rows</h2>
<p>Main phase only. Setup and verification are excluded. Rates use measured phase duration. {policy}
Percentiles show the highest sampled window for each percentile, in milliseconds. Errors count driver phase errors across all phases.</p>
<table><tr><th>Workload<th>Rep<th>Status<th>Cycles<th>Seconds<th>Cycles/s<th>P50 ms<th>P95 ms<th>P99 ms<th>P99.9 ms<th>Errors</tr>"""
    for x in results:
        status = "<b>Pass</b>" if x["ok"] else '<b class="bad">Failed</b>'
        vals = [
            escape(x["name"]),
            x["rep"] + 1,
            status,
            x["cycles"],
            x["seconds"],
            x["rate"],
            *x["worst_window_ms"],
            x["errors"],
        ]
        html += (
            "<tr>"
            + "".join(
                "<td>"
                + (
                    "—"
                    if v is None
                    else f"{v:,.3f}"
                    if isinstance(v, float)
                    else str(v)
                )
                + "</td>"
                for v in vals
            )
            + "</tr>"
        )
    html += """</table><p>Inspect the <a href="intervals.jsonl">phase intervals</a> or <a href="summary.json">summary and binary hashes</a>.
Each workload has a different operation mix. Vector readback uses a keyed zero-distance check. The local smoke test does not estimate cluster capacity.</p></html>"""
    (dest / "index.html").write_text(html)
    return complete


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("dest", type=Path)
    a = p.parse_args()
    raise SystemExit(not report(a.source, a.dest))
