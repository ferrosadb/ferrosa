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

"""Run search through real Ferrosa processes on loopback."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
import time
import urllib.error
import urllib.request
import uuid

import gate
import node
import search


# Earlier nodes open outbound connections before later listeners bind.
# Keep all six nodes below the Linux default ephemeral range.
DEFAULT_OFFSET = 2200


def call(port, path, method="GET", body=None, **headers):
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}" + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json", **headers},
    )
    try:
        response = urllib.request.urlopen(req, timeout=60)
    except urllib.error.HTTPError as err:
        response = err
    with response:
        return response.status, json.load(response)


def check(condition, details):
    if not condition:
        raise AssertionError(details)


def placement(port, index, expected):
    status, result = call(port, f"/{index}/_search_shards", "POST", {})
    check(status == 200, result)
    copies = result["shards"][0]
    check({row["node"] for row in copies} == set(expected), result)
    check(sum(row["primary"] for row in copies) == 1, result)


def multi_dc(ports, hosts):
    east, west = ports[0]["graph"], ports[3]["graph"]
    deadline = time.monotonic() + 90
    for p in ports:
        while True:
            code, data = call(p["graph"], "/_cluster/health")
            if code == 200 and data.get("number_of_nodes") == 6:
                break
            check(time.monotonic() < deadline, (p["graph"], code, data))
            time.sleep(0.5)
        stats = data["ferrosa"]
        check(stats["reachable_by_dc"] == {"east": 3, "west": 3}, stats)
        check(
            stats["raft"]["voters"] == 3 and stats["accord"]["slow_quorum"] == 4, stats
        )
    result = call(east, "/books", "PUT", {})
    check(result[0] == 200, result)
    placement(west, "books", hosts)
    doc = "/books/_doc/one"
    result = call(east, doc, "PUT", {"edition": 1})
    check(result[0] == 201, result)
    code, data = call(west, doc)
    check(code == 200 and data["_source"] == {"edition": 1}, (code, data))
    path = f"{doc}?if_seq_no={data['_seq_no']}&if_primary_term={data['_primary_term']}"
    with ThreadPoolExecutor(2) as pool:
        results = list(
            pool.map(
                lambda port: call(port, path, "PUT", {"edition": port}), [east, west]
            )
        )
    check(sorted(r[0] for r in results) == [200, 409], results)
    winner = east if results[0][0] == 200 else west
    for p in ports:
        code, data = call(p["graph"], doc)
        check(code == 200 and data["_source"]["edition"] == winner, (code, data))
    for port in (east, west):
        code, count = call(port, "/books/_count")
        check(code == 200 and count["count"] == 1, (code, count))
    print(
        "Cross-DC write, version conflict, readback and quorum statistics passed",
        flush=True,
    )


def run(args, root, servers):
    base = node.PORTS.copy()
    ports = []
    # On first formation CQL assigns the lower UUID to the primary.
    count = 6 if args.multi_dc else 3
    offset = node.cluster_offset(args.offset, DEFAULT_OFFSET, count)
    hosts = sorted(str(uuid.uuid4()) for _ in range(count))
    for i in range(count):
        node.PORTS.update({name: n + offset + i for name, n in base.items()})
        ports.append(node.PORTS.copy())
        env = {
            "FERROSA_SEARCH_ENABLED": "true",
            "FERROSA_HOST_ID": hosts[i],
            "FERROSA_INTERNODE_BROADCAST": f"127.0.0.1:{ports[i]['internode']}",
            "RUST_MIN_STACK": "33554432",
        }
        if args.multi_dc:
            env["FERROSA_DATA_CENTER"] = "east" if i < 3 else "west"
        seeds = [i - i % 3] if i % 3 else []
        if i == 5:
            # Form the west voter set before connecting to the east group.
            env["FERROSA_EXPECTED_CLUSTER_SIZE"] = "3"
            seeds.extend([4, 0, 1, 2])
        if seeds:
            env["FERROSA_SEED"] = ",".join(
                f"127.0.0.1:{ports[j]['internode']}" for j in seeds
            )
        server = node.Node(args.ferrosa_bin.resolve(), root / str(i), extra_env=env)
        servers.append(server)
        server.start()
        if args.multi_dc:
            if i in (0, 3):
                from cassandra.cluster import Cluster

                with Cluster(
                    ["127.0.0.1"], port=ports[i]["cql"], protocol_version=4
                ) as client:
                    client.connect().execute(
                        "CREATE KEYSPACE ferrosa_search WITH replication = {'class':'NetworkTopologyStrategy','east':3,'west':3}"
                    )
                result = call(ports[i]["graph"], "/_cluster/health")
                check(result[0] == 200, result)
            continue
        a = ports[0]["graph"]
        if i == 0:
            result = call(a, "/upgrade", "PUT", {})
            check(result[0] == 200, result)
            check(
                call(a, "/upgrade/_doc/one", "PUT", {"v": 1})[0] == 201, "single write"
            )
        if i == 1:
            b = ports[1]["graph"]
            deadline = time.monotonic() + 60
            while True:
                code, data = call(b, "/upgrade/_doc/one")
                if code == 200 and data["_source"] == {"v": 1}:
                    break
                check(time.monotonic() < deadline, (code, data))
                time.sleep(0.3)
            check(
                call(b, "/upgrade/_doc/one", "PUT", {"v": 3})[0] == 403,
                "follower write",
            )
            result = call(a, "/upgrade/_doc/one", "PUT", {"v": 2})
            check(result[0] == 200, result)
            check(call(b, "/upgrade/_doc/one")[1]["_source"] == {"v": 2}, "pair read")
            placement(b, "upgrade", hosts[:2])
            check(
                call(b, "/_cat/master?format=json")[1][0]["id"] == hosts[0],
                "pair primary",
            )
            print("Standalone to pair passed", flush=True)
            if args.promotion:
                servers[0].stop()
                # A missed heartbeat is suspicion, never a transfer of authority.
                time.sleep(4)
                doc = "/upgrade/_doc/one"
                check(call(b, doc)[1]["_source"] == {"v": 2}, "degraded read")
                headers = {"X-Ferrosa-Consistency": "ONE"}
                check(
                    call(b, doc, "PUT", {"v": 3}, **headers)[0] == 403,
                    "automatic promotion",
                )
                # The stopped primary has been fenced. Restart the survivor to
                # clear its stale connection and exercise durable pair authority.
                server.stop()
                server.start()
                result = call(b, doc, "PUT", {"v": 3}, **headers)
                check(result[0] in (403, 503), result)
                result = call(ports[1]["web"], "/api/cluster/promote", "POST")
                check(result[0] == 200, result)
                check(
                    call(b, doc, "PUT", {"v": 3})[0] == 503,
                    "ALL requires both replicas",
                )
                result = call(b, doc, "PUT", {"v": 3}, **headers)
                check(result[0] == 200, result)
                check(call(b, doc)[1]["_source"] == {"v": 3}, "promoted write")
                print("Manual pair promotion passed", flush=True)
                return
    if args.multi_dc:
        return multi_dc(ports, hosts)
    a, b, c = [p["graph"] for p in ports]
    deadline = time.monotonic() + 100
    while True:
        health = [call(port, "/_cluster/health") for port in (a, b, c)]
        if all(
            code == 200 and data.get("number_of_nodes") == 3 for code, data in health
        ):
            break
        check(time.monotonic() < deadline, health)
        time.sleep(0.3)
    check(call(c, "/upgrade/_doc/one")[1]["_source"] == {"v": 2}, "pair to cluster")
    placement(c, "upgrade", hosts)
    check(
        {r["id"] for r in call(a, "/_cat/nodes?format=json")[1]} == set(hosts),
        "membership",
    )
    status, opened = call(a, "/upgrade/_pit?keep_alive=1m", "POST")
    check(status == 200, opened)
    request = {"pit": {"id": opened["id"]}}
    check(call(b, "/_search", "POST", request)[0] == 404, "foreign view")
    check(
        call(a, "/_search", "POST", request)[1]["hits"]["total"]["value"] == 1,
        "owner view",
    )
    print("Three search endpoints ready", flush=True)
    code, data = call(
        b, "/places", "PUT", {"mappings": {"properties": {"city": {"type": "text"}}}}
    )
    check(code == 200, (code, data))
    code, data = call(a, "/places/_doc/one", "PUT", {"city": "Dublin"})
    check(code == 201, (code, data))
    code, read = call(c, "/places/_doc/one")
    check(code == 200 and read["_source"] == {"city": "Dublin"}, (code, read))
    path = f"/places/_doc/one?if_seq_no={read['_seq_no']}&if_primary_term={read['_primary_term']}"
    with ThreadPoolExecutor(2) as pool:
        results = list(
            pool.map(
                lambda item: call(item[0], path, "PUT", {"city": item[1]}),
                [(a, "London"), (b, "Berlin")],
            )
        )
    check(sorted(x[0] for x in results) == [200, 409], results)
    winner = "London" if results[0][0] == 200 else "Berlin"
    for port in (a, b, c):
        code, data = call(
            port, "/places/_search", "POST", {"query": {"match": {"city": winner}}}
        )
        check(
            code == 200 and data["hits"]["hits"][0]["_source"] == {"city": winner},
            (code, data),
        )
    print(
        "Cross-node writes, readback, competing updates and search passed", flush=True
    )
    # Both writers now enter the same coordinator without a search mutex.
    code, read = call(a, "/places/_doc/one")
    check(code == 200, (code, read))
    path = f"/places/_doc/one?if_seq_no={read['_seq_no']}&if_primary_term={read['_primary_term']}"
    with ThreadPoolExecutor(2) as pool:
        results = list(
            pool.map(
                lambda city: call(a, path, "PUT", {"city": city}), ["Rome", "Oslo"]
            )
        )
    check(sorted(x[0] for x in results) == [200, 409], results)
    winner = "Rome" if results[0][0] == 200 else "Oslo"
    code, read = call(c, "/places/_doc/one")
    check(code == 200 and read["_source"] == {"city": winner}, (code, read))
    rows = search.run(args.nmbrs_bin, f"http://127.0.0.1:{c}", "nmbrs-cluster")
    expected = search.reference()
    for row in expected:
        if row["op"] == "health":
            row["body"]["number_of_nodes"] = 3
    failures = search.compare(rows, expected)
    check(not failures, failures[:3])
    print(f"{len(rows)} cluster operations passed", flush=True)
    check(call(b, "/nmbrs-cluster/_mapping")[0] == 404, "drop did not replicate")

    stats = call(a, "/_cluster/health")[1]["ferrosa"]
    check(stats["accord"]["slow_quorum"] == stats["raft"]["majority"] == 2, stats)
    leader = stats["raft"]["leader"]
    ring = call(ports[0]["web"], "/api/cluster/ring")[1]
    old = next(n["host_id"] for n in ring["nodes"] if n["node_id"] == leader)
    check(call(a, "/_cat/master?format=json")[1][0]["id"] == old, "leader identity")
    servers[hosts.index(old)].stop()
    remaining = [p["graph"] for h, p in zip(hosts, ports) if h != old]
    deadline = time.monotonic() + 60
    while True:
        code, data = call(remaining[0], "/_cluster/health")
        if code == 200:
            raft = data["ferrosa"]["raft"]
            if (
                raft["leader"] not in (None, leader)
                and raft["term"] > stats["raft"]["term"]
                and raft["leader_live"]
            ):
                break
        check(time.monotonic() < deadline, (code, data))
        time.sleep(0.3)
    code, master = call(remaining[0], "/_cat/master?format=json")
    check(code == 200, (code, master))
    check(master[0]["id"] != old, "stale leader")
    check(
        master[0]["id"]
        == next(n["host_id"] for n in ring["nodes"] if n["node_id"] == raft["leader"]),
        "CAT returned a different leader from Raft",
    )
    check(call(remaining[0], "/_search", "POST", request)[0] == 404, "stale lease")
    result = call(remaining[0], "/places/_doc/two", "PUT", {"city": "Paris"})
    check(result[0] == 201, result)
    result = call(remaining[1], "/places/_doc/two")
    check(result[0] == 200 and result[1]["_source"]["city"] == "Paris", result)
    print("Raft leader replacement and quorum write passed", flush=True)
    servers[[p["graph"] for p in ports].index(remaining[1])].stop()
    time.sleep(3)
    result = call(remaining[0], "/places/_doc/three", "PUT", {"city": "Rome"})
    check(result[0] == 503, result)
    print("Minority refused write", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ferrosa-bin", type=Path, required=True)
    parser.add_argument("--nmbrs-bin", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--promotion", action="store_true")
    mode.add_argument("--multi-dc", action="store_true")
    parser.add_argument("--offset", type=int)
    parser.add_argument(
        "--logs", type=Path, help="new directory for local node data and logs"
    )
    args = parser.parse_args()
    gate.check_fixtures()
    with tempfile.TemporaryDirectory() as tmp:
        root = args.logs.resolve() if args.logs else Path(tmp)
        if args.logs:
            root.mkdir()
        servers = []
        try:
            run(args, root, servers)
        finally:
            for server in reversed(servers):
                server.stop()


if __name__ == "__main__":
    main()
