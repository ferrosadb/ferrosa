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

"""Check PIT ownership, TLS, role revocation and restart on disposable nodes."""

from pathlib import Path
import secrets
import subprocess
import tempfile

from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster
from elasticsearch import Elasticsearch, AuthorizationException, NotFoundError
from elastic_transport import TlsError

import node


def check_tls_and_restart():
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        cert, key = root / "cert.pem", root / "key.pem"
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                key,
                "-out",
                cert,
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-addext",
                "subjectAltName=IP:127.0.0.1",
            ],
            check=True,
            stderr=subprocess.DEVNULL,
        )
        password = secrets.token_hex(16)
        n = node.Node(
            Path("target/debug/ferrosa").resolve(),
            root / "node",
            admin_password=password,
            extra_env={
                "FERROSA_SEARCH_ENABLED": "true",
                "FERROSA_GRAPH_TLS_CERT": str(cert),
                "FERROSA_GRAPH_TLS_KEY": str(key),
                "FERROSA_GRAPH_REQUIRE_TLS": "true",
            },
        )
        url = f"https://127.0.0.1:{node.PORTS['graph']}"
        try:
            n.start()
            with Elasticsearch(url, max_retries=0) as bad:
                try:
                    bad.info()
                except TlsError:
                    print("untrusted certificate rejected", flush=True)
                else:
                    raise AssertionError("invalid TLS accepted")

            def client():
                return Elasticsearch(
                    url,
                    basic_auth=(node.ADMIN_USER, password),
                    ca_certs=str(cert),
                    max_retries=0,
                )

            with client() as c:
                c.indices.create(index="books")
                c.index(index="books", id="1", document={"price": 1})
                token = c.open_point_in_time(index="books", keep_alive="5m")["id"]
                if c.search(pit={"id": token})["hits"]["total"]["value"] != 1:
                    raise AssertionError("missing hit")
                print("authenticated TLS and PIT passed", flush=True)
            n.stop()
            n.start()
            with client() as c:
                if c.get(index="books", id="1")["_source"] != {"price": 1}:
                    raise AssertionError("document lost after restart")
                try:
                    c.search(pit={"id": token})
                except NotFoundError:
                    print(
                        "durable document, old handle rejected on restart", flush=True
                    )
                else:
                    raise AssertionError("old handle live")
        finally:
            n.stop()


def check_revocation():
    with tempfile.TemporaryDirectory() as tmp:
        admin = secrets.token_hex(22)
        password = secrets.token_hex(22)
        n = node.Node(
            Path("target/debug/ferrosa").resolve(),
            Path(tmp),
            admin_password=admin,
            extra_env={"FERROSA_SEARCH_ENABLED": "true"},
        )
        try:
            n.start()
            url = f"http://127.0.0.1:{node.PORTS['graph']}"
            with Cluster(
                ["127.0.0.1"],
                port=node.PORTS["cql"],
                protocol_version=4,
                auth_provider=PlainTextAuthProvider(
                    username=node.ADMIN_USER, password=admin
                ),
            ) as cluster:
                db = cluster.connect()
                db.execute(
                    "CREATE ROLE search_reader WITH PASSWORD = '"
                    + password
                    + "' AND SUPERUSER = true AND LOGIN = true"
                )
                with (
                    Elasticsearch(url, basic_auth=(node.ADMIN_USER, admin)) as root,
                    Elasticsearch(url, basic_auth=("search_reader", password)) as user,
                ):
                    root.indices.create(index="books")
                    token = user.open_point_in_time(index="books", keep_alive="2m")[
                        "id"
                    ]
                    if user.search(pit={"id": token})["hits"]["total"]["value"] != 0:
                        raise AssertionError("expected empty view")
                    try:
                        root.search(pit={"id": token})
                    except NotFoundError:
                        print("different user rejected", flush=True)
                    else:
                        raise AssertionError("foreign read")
                    db.execute("ALTER ROLE search_reader WITH SUPERUSER = false")
                    try:
                        user.search(pit={"id": token})
                    except AuthorizationException:
                        print("revoked role denied", flush=True)
                    else:
                        raise AssertionError("revoked user read")
        finally:
            n.stop()


if __name__ == "__main__":
    for key in node.PORTS:
        node.PORTS[key] += 4400
    check_tls_and_restart()
    check_revocation()

# (C) 2026, Ferrosa, Inc.
