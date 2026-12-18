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

"""Write a shareable offline report using only aggregate fields."""

import argparse
from html import escape
import json
from pathlib import Path


def fmt(value):
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:,.3f}"
    return escape(str(value))


def table(head, rows):
    return (
        "<div><table><thead><tr>"
        + "".join(f"<th>{escape(x)}</th>" for x in head)
        + "</tr></thead><tbody>"
        + "".join(
            "<tr>" + "".join(f"<td>{fmt(x)}</td>" for x in row) + "</tr>"
            for row in rows
        )
        + "</tbody></table></div>"
    )


def render(data, meta):
    state = "Complete" if data["complete"] else "Incomplete"
    out = [
        """<!doctype html><meta charset="utf-8"><title>nmbrs paired trials</title>
<style>body{font:15px system-ui;margin:3vw;color:#183542}table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}td,th{padding:8px;text-align:right;white-space:nowrap}th{background:#16465b;color:white}td:first-child,th:first-child{text-align:left}tr:nth-child(even){background:#edf5f6}div{overflow:auto}h2{margin-top:2em}</style>
<h1>nmbrs paired trials</h1>""",
        f"<p>{state} · {int(meta['reps'])} requested pair(s) per workload. "
        "Fewer than three pairs are a smoke test. Dashes indicate unavailable measurements.</p>",
    ]
    for key, arm in meta["arms"].items():
        out.append(
            f"<p>{fmt(key)} · {fmt(arm['codec'] or 'server default')} · <code>{fmt(arm['sha256'])}</code></p>"
        )
    out.append(
        "<h2>Median change from A to B</h2><p>Positive throughput is faster. Negative latency and cycles/op are better. Only valid pairs contribute.</p>"
    )
    out.append(
        table(
            [
                "Case",
                "Pairs",
                "Throughput Δ %",
                "Worst p99 Δ %",
                "CPU time pairs",
                "CPU µs/op Δ %",
                "Cycle pairs",
                "CPU cycles/op Δ %",
            ],
            (
                [
                    name,
                    s["throughput_pct"]["n"],
                    s["throughput_pct"]["median"],
                    s["worst_p99_pct"]["median"],
                    s.get("cpu_us_pct", {}).get("n", 0),
                    s.get("cpu_us_pct", {}).get("median"),
                    s["cycles_per_op_pct"]["n"],
                    s["cycles_per_op_pct"]["median"],
                ]
                for name, s in data["stats"].items()
            ),
        )
    )
    out.append(
        "<h2>Individual trials</h2><p>Worst sampled p99 for the main phase. Ratio is logical bytes divided by stored Data.db bytes for new SSTables. Recall is measured before mixed writes.</p>"
    )
    out.append(
        table(
            [
                "Case",
                "Pair",
                "Arm",
                "Check",
                "Ops",
                "Seconds",
                "Ops/s",
                "p99 ms",
                "Logical B",
                "Stored B",
                "Ratio ×",
                "L2 recall",
                "Cosine recall",
            ],
            (
                [
                    r["case"],
                    r["rep"] + 1,
                    r["arm"],
                    "pass" if r["ok"] else "failed",
                    r["cycles"],
                    r["seconds"],
                    r["rate"],
                    r["p99"],
                    r["logical_bytes"],
                    r["stored_bytes"],
                    r["ratio"],
                    r["recall"].get("l2"),
                    r["recall"].get("cosine"),
                ]
                for r in data["trials"]
            ),
        )
    )
    events = sorted({k for r in data["trials"] for k in r["per_op"]})
    out.append(
        "<h2>DB process events per completed operation</h2><p>All replicas combined. Linux cpu_us is user plus system CPU time in microseconds. Storage counters are bytes charged to the process, including background work. Excludes invalid or incomplete counters and windows outside 5% of the main phase.</p>"
    )
    out.append(
        table(
            [
                "Case",
                "Pair",
                "Arm",
                *(
                    e.replace("_B", " (bytes)").replace("cpu_us", "CPU (µs)")
                    for e in events
                ),
            ],
            (
                [
                    r["case"],
                    r["rep"] + 1,
                    r["arm"],
                    *(r["per_op"].get(e) for e in events),
                ]
                for r in data["trials"]
            ),
        )
    )
    for p in data["pairs"]:
        if not p["valid"]:
            out.append(
                f"<p>Excluded {fmt(p['case'])} pair {p['rep'] + 1} · {fmt(', '.join(p['reasons']))}</p>"
            )
    return "\n".join(out)


def write(source, path):
    doc = render(
        json.loads((source / "summary.json").read_text()),
        json.loads((source / "run.json").read_text()),
    )
    path.parent.mkdir(exist_ok=True, parents=True)
    tmp = path.with_suffix(".html.tmp")
    tmp.write_text(doc)
    tmp.replace(path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    write(args.source, args.path)
