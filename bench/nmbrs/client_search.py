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
            await call(client.indices.delete, index=idx)
            print(
                mode, "fork: 401, info, create, index, search, delete, 404, drop passed"
            )
        finally:
            await call(client.close)


def run(root, client):
    sys.path.insert(0, str(root / "bench/nmbrs"))
    import node

    for key in node.PORTS:
        node.PORTS[key] += 6800
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        fork = Path(sys.argv[3])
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
        run(Path(sys.argv[1]), Path(sys.argv[2]))

# (C) 2026, Ferrosa, Inc.
