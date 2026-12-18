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

"""Optional loopback output for short nmbrs conformance phases."""

from contextlib import closing
from http.client import HTTPConnection, HTTPException
import html
import json
import sqlite3
import threading
import time


def samples(db):
    cursor = db.execute("""
        SELECT s.timestamp_ms, s.interval_ms, s.count, s.p50, s.p95, s.p99, s.p999
        FROM sample_value s JOIN metric_instance i ON i.id=s.instance_id
        JOIN metric_family f ON f.id=i.family_id
        WHERE f.name='cycles_responsetime' AND s.count > 0
        ORDER BY s.timestamp_ms
    """)
    keys = (
        "timestamp_ms",
        "interval_ms",
        "count",
        "p50_ns",
        "p95_ns",
        "p99_ns",
        "p999_ns",
    )
    for row in cursor:
        yield dict(zip(keys, row))


def frame(cycles, errors, p99):
    text = f"cycles_total {cycles}\nerrors_total {errors}\n"
    if p99 is not None:
        text += f'response_seconds_count 1\nresponse_seconds{{quantile="0.99"}} {p99 / 1e9}\n'
    return text


class Dashboard:
    def __init__(self, directory, port):
        self.directory = directory.resolve()
        self.directory.mkdir(parents=True, exist_ok=False)
        self.port = port
        self.cycles = self.errors = 0
        self.p99 = None
        self.stop = threading.Event()
        self.worker = threading.Thread(target=self.publish, daemon=True)
        self.summary = []
        self.phases = []
        self.offsets = {}
        self.started = time.monotonic()

    def publish(self):
        # The native importer treats each frame as a one-second interval.
        warned = False
        while True:
            done = self.stop.wait(1)
            try:
                with closing(
                    HTTPConnection("127.0.0.1", self.port, timeout=0.7)
                ) as conn:
                    conn.request(
                        "POST",
                        "/api/v1/import/prometheus",
                        frame(self.cycles, self.errors, self.p99),
                        {"Content-Type": "text/plain"},
                    )
                    if conn.getresponse().status != 204:
                        raise OSError("unexpected import status")
            except (OSError, HTTPException) as exc:
                if not warned:
                    print(
                        f"Dashboard unavailable ({exc}). Saving the local report.",
                        flush=True,
                    )
                    warned = True
            if done:
                return

    def phase(self, protocol, phase, attempt, work, record):
        # Read only newly completed records. Never retain result bodies or passwords.
        offset = self.offsets.get(record, 0)
        count = 0
        if record.exists():
            with record.open("rb") as src:
                src.seek(offset)
                count = sum(1 for line in src if line.strip())
                self.offsets[record] = src.tell()
        self.cycles += count
        self.p99 = None
        path = work / "sessions/latest/metrics.db"
        label = dict(protocol=protocol, phase=phase, attempt=attempt)
        if path.is_file():
            with closing(
                sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
            ) as db:
                with (self.directory / "intervals.jsonl").open("a") as dst:
                    for row in samples(db):
                        self.p99 = row["p99_ns"]
                        print(json.dumps({**label, **row}), file=dst)
        self.phases.append({**label, "cycles": count, "p99_ns": self.p99})
        self.render("Running")

    def result(self, protocol, operations, cycles, errors):
        self.summary.append(
            dict(protocol=protocol, operations=operations, cycles=cycles, errors=errors)
        )
        self.errors += errors
        self.render("Running")

    def __enter__(self):
        self.render("Starting")
        print(f"Report: {(self.directory / 'index.html').as_uri()}", flush=True)
        if self.port:
            print(f"nmbrs: http://127.0.0.1:{self.port}/", flush=True)
            self.worker.start()
        return self

    def __exit__(self, kind, *_):
        self.stop.set()
        if self.port:
            self.worker.join()
        self.render("Interrupted" if kind else "Failed" if self.errors else "Complete")

    def render(self, state):
        data = dict(
            state=state,
            elapsed_s=round(time.monotonic() - self.started, 2),
            cycles=self.cycles,
            errors=self.errors,
            protocols=self.summary,
            phases=self.phases,
        )
        refresh = (
            '<meta http-equiv="refresh" content="3">'
            if state in ("Starting", "Running")
            else ""
        )
        body = f"""<!DOCTYPE html><html lang="en"><meta charset="utf-8">{refresh}
<title>Ferrosa · nmbrs</title><style>
body{{max-width:960px;margin:4em auto;background:#0f1825;color:#edf4fa;font:16px system-ui;padding:0 2em}}
table{{width:100%;border-collapse:collapse}} td,th{{padding:.65em;border-bottom:1px solid #354359;text-align:right}}
td:first-child,th:first-child{{text-align:left}} h2, a{{color:#60dfc1}}p{{color:#bccad8;line-height:1.6}}
</style><h1>Ferrosa · nmbrs conformance</h1>
<h2>{state} · {self.cycles} cycles · {self.errors} mismatches</h2>
<p>Single client. Counts include expected refusals. Mismatches are evaluated after each protocol completes.
These short phases measure correctness. Rates include driver startup and are unsuitable for capacity comparisons.</p>
<table><tr><th>Protocol<th>Operations<th>Cycles<th>Mismatches</tr>"""
        for row in self.summary:
            body += (
                "<tr>"
                + "".join(f"<td>{html.escape(str(v))}</td>" for v in row.values())
                + "</tr>"
            )
        body += """</table><h2>Phase detail</h2><p>Newest first. P99 is the latest recorded response interval in the phase.
A dash means no sample was available. <a href="intervals.jsonl">All intervals (ns)</a></p>
<table><tr><th>Protocol<th>Phase<th>Attempt<th>Cycles<th>P99 (ms)</tr>"""
        for row in reversed(self.phases):
            ms = "—" if row["p99_ns"] is None else f"{row['p99_ns'] / 1e6:,.3f}"
            body += f"<tr><td>{html.escape(row['protocol'])}<td>{html.escape(row['phase'])}<td>{row['attempt'] + 1}<td>{row['cycles']}<td>{ms}</tr>"
        for name, content in (
            ("summary.json", json.dumps(data)),
            ("index.html", body + "</table></html>"),
        ):
            tmp = self.directory / (name + ".tmp")
            tmp.write_text(content)
            tmp.replace(self.directory / name)
