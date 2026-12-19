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

"""Compile Elastic's pinned OpenAPI operations into an ordered nmbrs HTTP phase."""

import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

ROOT = Path(os.environ["NMBRS_SOURCE"]).resolve() / "workloads/elasticsearch"
REFERENCE = ROOT / "v8.jsonl"
SHA256 = "4130d4de52a9e959bf27b905a1f1ae96bf05a5c6f5e1d9a506088a390a9d3d74"
INDEX = "nmbrs-books"
DOC = {"title": "Dune"}
QUERY = {"query": {"match_all": {}}}
BODIES = {
    "indices-create": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {"properties": {"title": {"type": "text"}}},
    },
    "index": DOC,
    "create": DOC,
    "update": {"doc": {"title": "Dune Messiah"}},
    "mget": {"ids": ["1", "missing"]},
    "mtermvectors": {"ids": ["1"]},
    "search": QUERY,
    "explain": QUERY,
    "indices-validate-query": QUERY,
    "async-search-submit": QUERY,
    "indices-analyze": {"text": "Red planet"},
    "indices-put-mapping": {"properties": {"year": {"type": "integer"}}},
    "indices-put-settings": {"index": {"number_of_replicas": 0}},
    "terms-enum": {"field": "title.keyword", "string": "Du"},
    "sql-query": {"query": "SELECT 1 AS n"},
    "esql-query": {"query": "ROW n = 1"},
    "search-template": {"source": '{"query":{"match_all":{}}}'},
    "update-by-query": {"query": {"match_none": {}}},
    "delete-by-query": {"query": {"match_none": {}}},
    "reindex": {"source": {"index": INDEX}, "dest": {"index": "nmbrs-copy"}},
    "bulk": '{"index":{"_id":"3"}}\n{"title":"Children of Dune"}\n',
    "msearch": '{}\n{"query":{"match_all":{}}}\n',
}
FIRST = [
    "info",
    "ping",
    "indices-create",
    "index",
    "create",
    "bulk",
    "indices-put-alias",
    "indices-refresh",
]
LAST = ["update", "delete", "indices-delete-alias", "indices-delete"]
# Never execute cluster-wide changes or disable the fixture index.
GUARDED = {
    "indices-close",
    "indices-add-block",
    "indices-unfreeze",
    "indices-migrate-reindex",
    "indices-shrink",
    "indices-split",
    "indices-clone",
    "indices-rollover",
    "indices-downsample",
}
PARAMS = {
    "index": INDEX,
    "id": "1",
    "name": "nmbrs-alias",
    "alias": "nmbrs-alias",
    "field": "title",
    "fields": "title",
    "node_id": "_local",
    "metric": "_all",
    "index_metric": "_all",
    "zoom": "0",
    "x": "0",
    "y": "0",
    "block": "write",
    "task_id": "nmbrs:1",
    "type": "_doc",
}


def compact(obj):
    return json.dumps(obj, separators=(",", ":"))


def requests(spec):
    data = Path(spec).read_bytes()
    if hashlib.sha256(data).hexdigest() != SHA256:
        raise ValueError("Unexpected OpenAPI revision")

    def order(row):
        op = row["id"]
        return (
            FIRST.index(op)
            if op in FIRST
            else len(FIRST) + 1 + LAST.index(op)
            if op in LAST
            else len(FIRST)
        )

    rows = []
    for path, methods in json.loads(data)["paths"].items():
        for method, operation in methods.items():
            op = operation["operationId"]
            fields = PARAMS | {"id": "2" if op == "create" else "1"}
            if op == "indices-get-settings":
                fields["name"] = "index.number_of_shards"
            uri = re.sub(
                r"\{([^}]+)\}", lambda m: fields.get(m[1], "nmbrs-missing"), path
            )
            row = dict(id=op, method=method.upper(), path=path)
            if op.startswith("cat-"):
                uri += "?format=json"
            elif op in ("index", "create", "bulk"):
                uri += "?refresh=true"
            elif op == "reindex":
                uri += "?refresh=true"
            elif op == "open-point-in-time":
                uri += "?keep_alive=1m"
            elif op in GUARDED or (
                method not in ("get", "head")
                and op not in BODIES
                and op not in FIRST + LAST
                and (
                    op.startswith(("shutdown-", "license-"))
                    or (
                        "{" not in path
                        and op.startswith(
                            (
                                "features-",
                                "migration-",
                                "ml-",
                                "transform-",
                                "slm-",
                                "ilm-",
                                "watcher-",
                                "cluster-",
                            )
                        )
                    )
                )
            ):
                uri += "?nmbrs_invalid=true"
                row["guarded"] = True
            row["uri"] = uri
            if op in BODIES:
                body = BODIES[op]
                row["body"] = body if isinstance(body, str) else compact(body)
            rows.append(row)
    return sorted(rows, key=order)


def project(op, value):
    if value is None or value == "":
        return {"empty": True}
    if isinstance(value, list):
        return {"array": True}
    if not isinstance(value, dict):
        return {"body": type(value).__name__}
    if "error" in value:
        err = value["error"]
        return {
            "error": err.get("type", "unknown") if isinstance(err, dict) else "text"
        }
    if op == "get-source":
        return {"source": value}
    if op == "transform-get-node-stats":
        return {"total": "total" in value, "nodes": len(value) - 1}
    result = {"keys": sorted(value)}
    duration = value.get("last_run_duration_in_millis")
    if (
        op == "indices-get-data-lifecycle-stats"
        and type(duration) is int
        and duration >= 0
    ):
        result["keys"].remove("last_run_duration_in_millis")
    for field in [
        "acknowledged",
        "found",
        "_id",
        "_source",
        "result",
        "count",
        "errors",
        "valid",
    ]:
        if field in value:
            result[field] = value[field]
    if op in ("reindex", "update-by-query", "delete-by-query"):
        for field in (
            "created",
            "updated",
            "deleted",
            "total",
            "failures",
            "version_conflicts",
        ):
            if field in value:
                result[field] = value[field]
    if op in ("sql-query", "esql-query"):
        result["columns"] = value.get("columns")
        result["values"] = value.get("rows", value.get("values"))
    if op == "async-search-submit":
        result["response"] = project("search", value.get("response"))
    if op == "indices-analyze":
        result["tokens"] = [item.get("token") for item in value.get("tokens", [])]
    if op in ("indices-get", "indices-get-mapping"):
        result["mapping"] = value.get(INDEX, {}).get("mappings")
    if op in ("search", "search-template", "fleet-search", "rollup-rollup-search"):
        hits = value.get("hits", {})
        result["total"] = hits.get("total")
        result["docs"] = {
            hit.get("_id", ""): hit.get("_source") for hit in hits.get("hits", [])
        }
    if op in ("bulk", "mget", "msearch"):
        for field in ("items", "docs", "responses"):
            if field in value:
                result[field] = [
                    project("index", item.get("index", {}))
                    if field == "items"
                    else project("search" if field == "responses" else "get", item)
                    for item in value[field]
                ]
    return result


def content_type(row):
    return (
        "application/x-ndjson"
        if row["id"] in ("bulk", "msearch") or row["id"].endswith("-bulk")
        else "application/json"
    )


def send(port, method, uri, body=None, mime="application/json"):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        conn.request(method, uri, body, {"Content-Type": mime})
        reply = conn.getresponse()
        raw = reply.read()
        try:
            return reply.status, json.loads(raw)
        except (ValueError, UnicodeError):
            return reply.status, raw.decode(errors="replace") if raw else None
    finally:
        conn.close()


def check_node(port):
    status, info = send(port, "GET", "/")
    if (
        status != 200
        or info.get("cluster_name") != "nmbrs-es819-isolated"
        or info.get("name") != "nmbrs-es819"
        or info["version"]["number"] != "8.19.0"
    ):
        raise ValueError("Expected the isolated 8.19.0 reference node")
    if send(port, "HEAD", "/" + INDEX)[0] != 404:
        raise ValueError("Expected a fresh fixture index")
    if send(port, "HEAD", "/nmbrs-copy")[0] != 404:
        raise ValueError("Use an empty data directory for each run")


def record(spec, port, dest):
    check_node(port)
    for row in requests(spec):
        status, body = send(
            port, row["method"], row["uri"], row.get("body"), content_type(row)
        )
        row["status"] = status
        row["expect"] = project(row["id"], body)
        print(compact(row), file=dest, flush=True)


def cases(path=REFERENCE):
    with path.open() as src:
        for line in src:
            yield json.loads(line)


def fields(row):
    op = {
        "method": row["method"],
        "uri": "{endpoint}" + row["uri"],
        "ok_status": str(row["status"]),
    }
    if "body" in row:
        # nmbrs expands [name] even inside JSON strings. Escape only string
        # contents so arrays and NDJSON boundaries retain their structure.
        body = re.sub(
            r'"(?:[^"\\]|\\.)*"',
            lambda m: m[0].replace("[", r"\u005b").replace("]", r"\u005d"),
            row["body"],
        )
        op.update(
            content_type=content_type(row),
            body=body.replace("{", r"\{").replace("}", r"\}"),
        )
    return op


def workload(dest, record_file, port, reference=REFERENCE):
    with dest.open("w") as out:
        print("params:", file=out)
        for key, value in dict(
            adapter="http",
            endpoint=f"http://127.0.0.1:{port}",
            record_file=str(record_file),
            concurrency="1",
            errors=".*:warn,count",
        ).items():
            print("  " + key + ": " + compact(value), file=out)
        print(
            "scenarios:\n  default: [contract]\nphases:\n  contract:\n    ops:",
            file=out,
        )
        for row in cases(reference):
            print("      " + row["id"] + ": " + compact(fields(row)), file=out)


def compare(records, expected, projection=project):
    for cycle, (row, actual) in enumerate(zip(expected, records, strict=True)):
        op = row["id"]
        if actual["cycle"] != cycle or actual["op"] != op:
            raise ValueError(
                f"Expected cycle {cycle} ({op}), got {actual['cycle']} ({actual['op']})"
            )
        if actual["status"] != "ok":
            kind = actual.get("error_name", "")
            match = re.fullmatch(r"HttpStatus([234]\d\d)", kind)
            if actual["status"] != "error" or not match:
                raise ValueError(f"{op}: failed operation ({kind or actual['status']})")
            yield op, "HTTP " + match[1]
        else:
            observed = projection(op, actual.get("body"))
            if observed != row["expect"]:
                yield (
                    op,
                    (
                        "body"
                        if projection is project
                        else f"expected {row['expect']}, received {observed}"
                    ),
                )


def replay(binary, port, reference=REFERENCE, projection=project):
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        phase = reference.with_suffix(".yaml")
        records = work / f"{reference.stem}-results.jsonl"
        with (work / "nmbrs.log").open("w+b") as log:
            run = subprocess.run(
                [
                    str(binary.resolve()),
                    "run",
                    f"workload={phase}",
                    f"endpoint=http://127.0.0.1:{port}",
                ],
                cwd=work,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                timeout=240,
            )
            if run.returncode or not records.exists():
                log.seek(max(0, log.tell() - 1200))
                raise RuntimeError(log.read().decode(errors="replace"))
        return dict(compare(cases(records), cases(reference), projection))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--nmbrs", type=Path)
    parser.add_argument("--port", type=int, default=19219)
    mode.add_argument("--record", type=Path, metavar="OPENAPI_JSON")
    args = parser.parse_args()
    if args.record:
        with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
            path = Path(tmp) / "v8.jsonl"
            with path.open("w") as out:
                record(args.record, args.port, out)
            path.replace(REFERENCE)
    else:
        check_node(args.port)
        failures = replay(args.nmbrs, args.port)
        print(f"{len(failures)} mismatches", failures)
        return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
