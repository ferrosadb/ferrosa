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

"""Compare pristine and installed Python clients against authenticated Ferrosa."""

import asyncio
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile


async def probe(mode, url, auth, stock):
    from elasticsearch import (
        Elasticsearch,
        AsyncElasticsearch,
        AuthenticationException,
        UnsupportedProductError,
        NotFoundError,
    )

    cls = Elasticsearch if mode == "sync" else AsyncElasticsearch

    async def call(func, **kwargs):
        value = func(**kwargs)
        return await value if mode == "async" else value

    for credentials in (None, auth):
        client = cls(url, basic_auth=credentials, max_retries=0)
        try:
            if credentials is None:
                try:
                    await call(client.info)
                except AuthenticationException as e:
                    from search_contract import check_anonymous

                    check_anonymous(e.status_code)
                    continue
                raise AssertionError("anonymous access permitted")
            try:
                info = await call(client.info)
            except UnsupportedProductError:
                if not stock:
                    raise
                print(mode, "stock: 401 preserved, product check rejected server")
                continue
            if stock or info["tagline"] != "Ferrosa":
                raise AssertionError("unexpected product response")
            idx = "books-" + mode
            from search_contract import check_trace

            trace = []

            async def record(name, fn, **kwargs):
                response = await call(fn, **kwargs)
                trace.append((name, response.meta.status, response.body))

            doc = {"title": "Dune"}
            await record(
                "create",
                client.indices.create,
                index=idx,
                mappings={"properties": {"title": {"type": "text"}}},
            )
            await record("index", client.index, index=idx, id="42", document=doc)
            await record("refresh", client.indices.refresh, index=idx)
            await record(
                "search", client.search, index=idx, query={"match": {"title": "Dune"}}
            )
            await record("delete", client.delete, index=idx, id="42")
            try:
                await call(client.get, index=idx, id="42")
            except NotFoundError as e:
                trace.append(("get", e.status_code, e.body))
            check_trace(trace, idx, "42", doc)
            before = await call(
                client.nodes.usage, node_id="_local", metric="rest_actions"
            )
            pools = await call(client.cat.thread_pool, format="json")
            missing = await call(
                client.cat.thread_pool,
                format="json",
                thread_pool_patterns="nmbrs-missing",
            )
            if not pools.body or missing.body != []:
                raise AssertionError("pool selection mismatch")
            after = await call(client.nodes.usage, node_id="_local", metric="_all")

            def calls(response):
                local = next(iter(response["nodes"].values()))
                return local["rest_actions"].get("cat_thread_pool_action", 0)

            if calls(after) - calls(before) != 2:
                raise AssertionError("pool calls not accounted")
            master = await call(client.cat.master, format="json")
            nodes = await call(client.cat.nodes, format="json")
            placement = await call(client.search_shards, index=idx)
            identity = nodes[0]["id"]
            if (
                len(nodes) != 1
                or master[0]["id"] != identity
                or placement["shards"][0][0]["node"] != identity
            ):
                raise AssertionError("standalone topology mismatch")
            for n in range(41):
                await call(client.index, index=idx, id=f"{n:02}", document=doc)
            opened = await call(client.open_point_in_time, index=idx, keep_alive="1m")
            token = opened["id"]
            ids = []
            cursor = None
            for page in range(7):
                data = await call(
                    client.search,
                    pit={"id": token, "keep_alive": "1m"},
                    size=7,
                    sort=["_shard_doc"],
                    search_after=cursor,
                )
                token = data["pit_id"]
                hits = data["hits"]["hits"]
                if not hits:
                    break
                cursor = hits[-1]["sort"]
                ids.extend(h["_id"] for h in hits)
                if page == 0:
                    await call(client.delete, index=idx, id="20")
                    await call(client.index, index=idx, id="99", document=doc)
            if ids != [f"{n:02}" for n in range(41)]:
                raise AssertionError("pagination changed membership")
            for expected in (1, 0):
                result = await call(client.close_point_in_time, id=token)
                if result["num_freed"] != expected:
                    raise AssertionError("close did not release exactly once")
            try:
                await call(client.search, pit={"id": token})
            except NotFoundError:
                pass
            else:
                raise AssertionError("closed view still live")
            print(
                mode,
                "discovery, 41 stable hits, concurrent changes, renewal and close passed",
            )
            if mode == "sync":
                from elasticsearch import ApiError

                for limit in (1, 16, 32):
                    handles = []
                    try:
                        for _ in range(limit):
                            view = await call(
                                client.open_point_in_time, index=idx, keep_alive="1m"
                            )
                            handles.append(view["id"])
                        if limit == 32:
                            try:
                                await call(
                                    client.open_point_in_time,
                                    index=idx,
                                    keep_alive="1m",
                                )
                            except ApiError as exc:
                                if exc.status_code != 429:
                                    raise
                            else:
                                raise AssertionError("33rd view exceeded capacity")
                        for handle in handles:
                            page = await call(client.search, pit={"id": handle}, size=1)
                            if page["hits"]["total"]["value"] != 41:
                                raise AssertionError("incorrect view membership")
                    finally:
                        for handle in handles:
                            closed = await call(client.close_point_in_time, id=handle)
                            if closed["num_freed"] != 1:
                                raise AssertionError("slot leaked")
                print("1, 16, 32 open views, overload and cleanup passed")
            await call(client.indices.delete, index=idx)
            print(
                mode, "fork: 401, info, create, index, search, delete, 404, drop passed"
            )
        finally:
            await call(client.close)


def run(root, client, fork):
    sys.path.insert(0, str(root / "bench/nmbrs"))
    import node

    for key in node.PORTS:
        node.PORTS[key] += 6800
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        password = secrets.token_hex(18)
        server = node.Node(
            root / "target/debug/ferrosa",
            work / "server",
            admin_password=password,
            extra_env={"FERROSA_SEARCH_ENABLED": "true"},
        )
        try:
            server.start()
            for tree in (client, fork):
                subprocess.run(
                    [
                        sys.executable,
                        "-I",
                        "-B",
                        str(Path(__file__).resolve()),
                        "child",
                        str(tree),
                        str(client),
                    ],
                    input=json.dumps(
                        [node.PORTS["graph"], node.ADMIN_USER, password, tree == client]
                    ),
                    text=True,
                    check=True,
                    timeout=90,
                )
        finally:
            server.stop()


if __name__ == "__main__":
    if sys.argv[1] == "child":
        sys.path[:0] = [str(Path(__file__).resolve().parent), sys.argv[2], sys.argv[3]]
        port, user, password, stock = json.load(sys.stdin)
        for mode in ("sync", "async"):
            asyncio.run(
                probe(mode, f"http://127.0.0.1:{port}", (user, password), stock)
            )
    else:
        run(*(Path(arg).resolve() for arg in sys.argv[1:]))

# (C) 2026, Ferrosa, Inc.
