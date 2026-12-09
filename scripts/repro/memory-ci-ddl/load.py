#!/usr/bin/env python3
"""Concurrent DDL load shaped like ferrosa-memory's needs_cluster suite.

That suite runs many tests at once against a fresh 3-node cluster. Each test
opens its own session to one node, issues CREATE KEYSPACE / CREATE TABLE IF
NOT EXISTS (often the same statement as a sibling test), then reads and
writes. A DDL issued on a node that is not the Raft leader is forwarded.

Every DDL is timed and its outcome recorded, server errors verbatim. Nothing
is retried: a failed statement is a finding, and the summary counts it.

Usage: load.py --hosts IP1,IP2,IP3 --workers N --rounds R [--inserts I] --out FILE
"""

import argparse
import json
import threading
import time
import uuid

from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import WhiteListRoundRobinPolicy


def session_for(host):
    profile = ExecutionProfile(
        load_balancing_policy=WhiteListRoundRobinPolicy([host]),
        request_timeout=30,
    )
    cluster = Cluster(
        [host],
        execution_profiles={EXEC_PROFILE_DEFAULT: profile},
        protocol_version=4,
        # The driver's own schema-agreement wait is not what is measured.
        max_schema_agreement_wait=0,
        connect_timeout=20,
    )
    return cluster, cluster.connect()


def timed(session, stmt, kind, worker, results, lock):
    started = time.monotonic()
    error = None
    try:
        session.execute(stmt)
    except Exception as e:  # recorded verbatim, never swallowed
        error = f"{type(e).__name__}: {e}"
    elapsed = time.monotonic() - started
    with lock:
        results.append(
            {"worker": worker, "kind": kind, "s": round(elapsed, 3), "error": error}
        )
    return error is None


def worker(idx, host, rounds, inserts, results, lock):
    cluster, session = session_for(host)
    try:
        ks = f"repro_w{idx}"
        timed(
            session,
            f"CREATE KEYSPACE IF NOT EXISTS {ks} WITH replication = "
            "{'class': 'SimpleStrategy', 'replication_factor': 3}",
            "create_keyspace",
            idx,
            results,
            lock,
        )
        for r in range(rounds):
            # Shared statement, as sibling tests issue it.
            timed(
                session,
                "CREATE TABLE IF NOT EXISTS agent_memory.test_vector_blob "
                "(id uuid PRIMARY KEY, embedding vector<float, 4>)",
                "create_shared_table",
                idx,
                results,
                lock,
            )
            table = f"{ks}.t{r}"
            if timed(
                session,
                f"CREATE TABLE IF NOT EXISTS {table} "
                "(id uuid PRIMARY KEY, v text, n int)",
                "create_table",
                idx,
                results,
                lock,
            ):
                for _ in range(inserts):
                    timed(
                        session,
                        f"INSERT INTO {table} (id, v, n) VALUES ({uuid.uuid4()}, 'x', 1)",
                        "insert",
                        idx,
                        results,
                        lock,
                    )
    finally:
        cluster.shutdown()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hosts", required=True)
    ap.add_argument("--workers", type=int, default=24)
    ap.add_argument("--rounds", type=int, default=6)
    ap.add_argument("--inserts", type=int, default=20)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    hosts = args.hosts.split(",")
    assert len(hosts) == 3, f"expected the 3 node addresses, got {hosts}"

    # The keyspace the failing test writes into; memory's migrate step makes it.
    cluster, session = session_for(hosts[0])
    session.execute(
        "CREATE KEYSPACE IF NOT EXISTS agent_memory WITH replication = "
        "{'class': 'SimpleStrategy', 'replication_factor': 3}"
    )
    cluster.shutdown()

    results, lock = [], threading.Lock()
    threads = [
        threading.Thread(
            target=worker, args=(i, hosts[i % 3], args.rounds, args.inserts, results, lock)
        )
        for i in range(args.workers)
    ]
    started = time.monotonic()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.monotonic() - started

    ddl = [r for r in results if r["kind"] != "insert"]
    failed = [r for r in results if r["error"]]
    summary = {
        "wall_s": round(wall, 1),
        "statements": len(results),
        "ddl": len(ddl),
        "ddl_max_s": max((r["s"] for r in ddl), default=0),
        "ddl_over_5s": sum(1 for r in ddl if r["s"] > 5),
        "failed": len(failed),
        "failures": failed[:40],
    }
    with open(args.out, "w") as f:
        json.dump({"summary": summary, "results": results}, f)
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
