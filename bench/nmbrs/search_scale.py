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

"""Load a disposable Search node in bounded nmbrs batches and verify results."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import time
import json
from pathlib import Path
import subprocess
import tempfile
import urllib.request
import node


def load(binary, root, endpoint, first, end, batch):
    # Keep the generator and the driver's operation table independent of total size.
    work = root / "load"
    work.mkdir(exist_ok=True)
    path = work / "bulk.yaml"
    output = work / f"responses-{first}.jsonl"
    with path.open("w") as f:
        f.write(f"""params:
  record_file: "{output}"
  adapter: http
  concurrency: "1"
  errors: ".*:stop"
scenarios:
  default: [load]
phases:
  load:
    ops:
""")
        for start in range(first, end, batch):
            f.write(f"""      b{start}:
        method: "POST"
        uri: "{endpoint}/scale/_bulk"
        ok_status: "200"
        content_type: "application/x-ndjson"
        body: |
""")
            for i in range(start, min(start + batch, end)):
                for line in ({"create": {"_id": str(i)}}, {"n": i, "group": i % 10}):
                    f.write(
                        "          "
                        + json.dumps(line).replace("{", r"\{").replace("}", r"\}")
                        + "\n"
                    )
    report = node.nmbrs(binary, work, [f"workload={path}"])
    if report["exit"] or not output.exists():
        raise RuntimeError((work / "nmbrs.log").read_text()[-1200:])

    with output.open() as responses:
        seen = 0
        for line in responses:
            row = json.loads(line)
            body = row.get("body", {})
            if row["status"] != "ok" or body.get("errors") is not False:
                raise AssertionError((row["op"], row["status"], str(body)[-500:]))
            for item in body["items"]:
                created = item["create"]
                if (
                    created["status"] != 201
                    or created["_id"] != str(first + seen)
                    or created["_seq_no"] != first + seen
                ):
                    raise AssertionError((first + seen, created))
                seen += 1
        if seen != end - first:
            raise AssertionError((seen, end - first))
    output.unlink()


def rewrite(call, total):
    result = call(
        "/_reindex", "POST", {"source": {"index": "scale"}, "dest": {"index": "copy"}}
    )
    if result["created"] != total or call("/copy/_count")["count"] != total:
        raise AssertionError("incomplete reindex")
    pit = call("/copy/_pit?keep_alive=5m", "POST")["id"]
    removed = call("/copy/_delete_by_query", "POST", {"query": {"term": {"group": 0}}})
    expected = (total + 9) // 10
    if (
        removed["deleted"] != expected
        or call("/copy/_count")["count"] != total - expected
    ):
        raise AssertionError("incorrect deletion")
    snapshot = call("/_search", "POST", {"pit": {"id": pit}, "size": 0})
    if snapshot["hits"]["total"]["value"] != total:
        raise AssertionError("snapshot changed")
    call("/_pit", "DELETE", {"id": pit})
    call("/copy", "DELETE")
    call("/copy", "PUT", {})
    if call("/copy/_count")["count"] != 0:
        raise AssertionError("deleted rows resurfaced")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ferrosa-bin", type=Path, required=True)
    parser.add_argument("--nmbrs-bin", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=2_000_000)
    parser.add_argument("--batch", type=int, default=500)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument(
        "--rewrite",
        action="store_true",
        help="Also check reindex, PIT, deletion and recreation",
    )
    parser.add_argument(
        "--max-rss-kib",
        type=int,
        help="Fail if a sample exceeds this host-specific budget",
    )
    args = parser.parse_args()
    for key in node.PORTS:
        node.PORTS[key] += args.offset
    if min(args.batch, args.rows) < 1:
        parser.error("positive rows and batch required")
    endpoint = f"http://127.0.0.1:{node.PORTS['graph']}"

    def call(path, method="GET", data=None):
        req = urllib.request.Request(
            endpoint + path,
            method=method,
            data=json.dumps(data).encode() if data is not None else None,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=600) as res:
            return json.load(res)

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        server = node.Node(
            args.ferrosa_bin.resolve(),
            root / "node",
            extra_env={"FERROSA_SEARCH_ENABLED": "true"},
        )
        try:
            server.start()
            call("/scale", "PUT", {})

            def rss():
                value = int(
                    subprocess.check_output(
                        ["ps", "-o", "rss=", "-p", str(server.proc.pid)]
                    )
                )
                if args.max_rss_kib is not None and value > args.max_rss_kib:
                    raise AssertionError(("RSS KiB", value, args.max_rss_kib))
                return value

            def measure(label, action):
                start = time.monotonic()
                before = peak = rss()
                with ThreadPoolExecutor(1) as pool:
                    future = pool.submit(action)
                    while not future.done():
                        peak = max(peak, rss())
                        try:
                            future.result(timeout=0.25)
                        except TimeoutError:
                            pass
                    data = future.result()
                print(
                    json.dumps(
                        {
                            "phase": label,
                            "seconds": time.monotonic() - start,
                            "before_kib": before,
                            "peak_kib": max(peak, rss()),
                        }
                    ),
                    flush=True,
                )
                return data

            for first in range(0, args.rows, 25000):
                end = min(args.rows, first + 25000)
                measure(
                    "load",
                    lambda: load(
                        args.nmbrs_bin.resolve(), root, endpoint, first, end, args.batch
                    ),
                )
                if call(f"/scale/_doc/{end - 1}")["_source"]["n"] != end - 1:
                    raise AssertionError("incorrect document")
                print(json.dumps({"rows": end, "rss_kib": rss()}), flush=True)
            total = measure("count", lambda: call("/scale/_count"))["count"]
            if total != args.rows:
                raise AssertionError((total, args.rows))
            result = measure(
                "top",
                lambda: call(
                    "/scale/_search",
                    "POST",
                    {
                        "sort": [{"n": "desc"}],
                        "size": 1,
                        "aggs": {"stats": {"stats": {"field": "n"}}},
                    },
                ),
            )
            if result["hits"]["hits"][0]["_source"]["n"] != total - 1:
                raise AssertionError("incorrect maximum")
            if result["aggregations"]["stats"]["sum"] != total * (total - 1) // 2:
                raise AssertionError("incorrect sum")
            if args.rewrite:
                rewrite(call, total)
        finally:
            server.stop()


if __name__ == "__main__":
    main()
