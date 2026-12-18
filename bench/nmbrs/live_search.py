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

"""Run the HTTP search contract, then verify persistence across a server restart."""

import argparse
import time
import json
from pathlib import Path
import tempfile
import secrets
import base64
import urllib.request
import urllib.error
import node
import search
import gate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ferrosa-bin", type=Path, required=True)
    parser.add_argument("--nmbrs-bin", type=Path, required=True)
    parser.add_argument("--offset", type=int, default=0)
    args = parser.parse_args()
    gate.check_fixtures()
    for name in node.PORTS:
        node.PORTS[name] += args.offset
    url = f"http://127.0.0.1:{node.PORTS['graph']}"

    def send(path, method="GET", body=None, token=None):
        req = urllib.request.Request(
            url + path,
            method=method,
            data=body
            if isinstance(body, bytes)
            else json.dumps(body).encode()
            if body is not None
            else None,
            headers={
                "Content-Type": "application/x-ndjson"
                if isinstance(body, bytes)
                else "application/json"
            },
        )
        if token:
            req.add_header("Authorization", "Basic " + token)
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.load(resp)

    def expect(path, status, method="GET", body=None):
        try:
            send(path, method, body)
        except urllib.error.HTTPError as exc:
            if exc.code == status:
                return
            raise
        raise AssertionError(f"{path} should have returned {status}")

    with tempfile.TemporaryDirectory() as tmp:
        server = node.Node(
            args.ferrosa_bin.resolve(),
            Path(tmp),
            extra_env={"FERROSA_SEARCH_ENABLED": "true"},
        )
        try:
            server.start()
            expect("/_jobs/_run", 403, "POST", {})
            info = send("/")
            local = send("/_nodes/_local/_all")
            if (
                local["cluster_name"] != info["cluster_name"]
                or info["name"] not in local["nodes"]
            ):
                raise ValueError("local node metadata disagrees with service root")
            if send("/_cat/health?format=json")[0]["cluster"] != info["cluster_name"]:
                raise ValueError("CAT health lost the configured cluster name")
            rows = search.run(args.nmbrs_bin, url, "nmbrs-search-live")
            failures = search.compare(rows, search.reference())
            print(f"{len(rows)} operations, {len(failures)} failures")
            if failures:
                for error in failures:
                    print(error[:550])
                raise SystemExit(1)
            send(
                "/restart",
                "PUT",
                {"mappings": {"properties": {"name": {"type": "text"}}}},
            )
            send("/restart/_doc/123", "PUT", {"name": "river"})
            copied = send(
                "/_reindex",
                "POST",
                {"source": {"index": "restart"}, "dest": {"index": "rivers"}},
            )
            if copied["created"] != 1:
                raise ValueError("wrong reindex count")
            send("/rivers/_update_by_query", "POST", {"query": {"match_all": {}}})
            send("/rivers/_doc/delete", "PUT", {"name": "stream"})
            send(
                "/rivers/_delete_by_query",
                "POST",
                {"query": {"match": {"name": "stream"}}},
            )
            submitted = send(
                "/_reindex?wait_for_completion=false",
                "POST",
                {"source": {"index": "restart"}, "dest": {"index": "async-copy"}},
            )
            task = "/_tasks/" + submitted["task"]
            for _ in range(200):
                result = send(task)
                if result["completed"]:
                    break
                time.sleep(0.05)
            if result.get("response", {}).get("created") != 1:
                raise ValueError(f"one-off job did not finish: {result}")
            if send("/async-copy/_doc/123")["_source"] != {"name": "river"}:
                raise ValueError("task completed before its output was visible")
            send("/_connector/feed", "PUT", {"index_name": "restart"})
            expect(
                "/_connector/feed/_scheduling",
                403,
                "PUT",
                {"scheduling": {"full": {"enabled": True, "interval": "0 * * * * ?"}}},
            )
            queued = send("/_connector/_sync_job", "POST", {"id": "feed"})
            job = "/_connector/_sync_job/" + queued["id"]
            send(job + "/_claim", "PUT", {"worker_hostname": "first"})
            send(
                "/_ingest/pipeline/names",
                "PUT",
                {"processors": [{"lowercase": {"field": "name"}}]},
            )
            server.stop()
            server.start()
            if send(task)["response"] != result["response"]:
                raise ValueError("lost one-off task history")
            if send(job)["status"] != "in_progress":
                raise ValueError("lost job claim after restart")
            expect(job + "/_claim", 409, "PUT", {"worker_hostname": "second"})
            expect("/_connector/feed", 409, "DELETE")
            send(job + "/_error", "PUT", {"error": "source offline"})
            send(job, "DELETE")
            send("/_connector/feed", "DELETE")
            send("/restart/_doc/sample?pipeline=names", "PUT", {"name": "RIVER"})
            if send("/restart/_doc/sample")["_source"]["name"] != "river":
                raise ValueError("pipeline lost after restart")
            send("/restart/_doc/sample", "DELETE")
            restored = send("/restart/_doc/123")
            copy = send("/rivers/_doc/123")
            if copy["_source"] != {"name": "river"} or copy["_version"] != 2:
                raise ValueError("reindexed data or update lost on restart")
            expect("/rivers/_doc/delete", 404)
            if restored["_source"] != {"name": "river"} or restored["_version"] != 1:
                raise ValueError("lost document on restart")
            expect("/nmbrs-search-live/_mapping", 404)
            expect("/restart/_search", 400, "POST", {"query": {"unknown": {}}})
            expect("/restart/_bulk", 400, "POST", {"create": {"_id": "x"}})
            # A late framing error must discard the first staged write.
            expect(
                "/restart/_bulk",
                400,
                "POST",
                b'{"index":{"_id":"staged"}}\n{"name":"brook"}\n{"index":{}}\n',
            )
            expect("/restart/_doc/staged", 404)
            send("/restart/_doc/id%20space", "PUT", {"name": "escaped"})
            if send("/restart/_doc/id%20space")["_id"] != "id space":
                raise ValueError("document IDs must be URL decoded")
            send("/restart/_alias/read-only", "PUT", {})
            expect("/read-only", 400, "DELETE")
            expect("/restart/_doc/123?version=500", 400, "DELETE")
            if send("/restart/_doc/123")["_source"] != {"name": "river"}:
                raise ValueError("unsupported requests changed stored data")
            print("Restart and write guards verified")
        finally:
            server.stop()

    with tempfile.TemporaryDirectory() as tmp:
        password = secrets.token_hex(16)
        server = node.Node(
            args.ferrosa_bin.resolve(),
            Path(tmp),
            admin_password=password,
            extra_env={"FERROSA_SEARCH_ENABLED": "true"},
        )
        try:
            server.start()
            expect("/private", 401, "PUT", {})
            token = base64.b64encode(f"{node.ADMIN_USER}:{password}".encode()).decode()
            req = urllib.request.Request(
                url + "/", headers={"Authorization": "Basic " + token}
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                if not json.load(resp)["version"]["number"]:
                    raise ValueError("missing authenticated version")
            send("/graph/health")
            # Core Wasm fixture. alloc returns 0 and run returns its input range.
            echo = (
                "0061736d01000000010d0260017f017f60027f7f027f7f"
                "03030200010503010001071803066d656d6f72790200"
                "05616c6c6f6300000372756e00010a0d02040041000b0600200020010b"
            )
            submit = send(
                "/_jobs/_run", "POST", {"wasm": echo, "records": [{"n": 42}]}, token
            )
            for _ in range(200):
                completed = send("/_tasks/" + submit["task"], token=token)
                if completed["completed"]:
                    break
                time.sleep(0.05)
            if completed.get("response", {}).get("records") != [{"n": 42}]:
                raise ValueError(f"authenticated WASM job failed: {completed}")
            print("Graph, authenticated search and WASM job verified")
        finally:
            server.stop()

    with tempfile.TemporaryDirectory() as tmp:
        server = node.Node(args.ferrosa_bin.resolve(), Path(tmp))
        try:
            server.start()
            expect("/", 404)
            send("/graph/health")
            print("Default-off listener verified")
        finally:
            server.stop()


if __name__ == "__main__":
    main()
