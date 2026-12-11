#!/usr/bin/env python3
"""Run DDL statements one at a time against one node and time each.

Used by profile-one-ddl.sh to drive a single, uncontended DDL while strace
watches every node. Prints one JSON line per statement with wall-clock start
and end (epoch seconds, to line up with node logs) and the error, if any.

Usage: one_ddl.py HOST STATEMENT [STATEMENT ...]
"""

import json
import sys
import time

from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import WhiteListRoundRobinPolicy


def main():
    host, statements = sys.argv[1], sys.argv[2:]
    if not statements:
        sys.exit("usage: one_ddl.py HOST STATEMENT [STATEMENT ...]")
    # Every statement goes to HOST, so whether it is forwarded to the leader is fixed.
    profile = ExecutionProfile(load_balancing_policy=WhiteListRoundRobinPolicy([host]), request_timeout=30)
    cluster = Cluster([host], execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=4,
                      max_schema_agreement_wait=0, connect_timeout=20)
    session = cluster.connect()
    failed = False
    try:
        for stmt in statements:
            started = time.time()
            error = None
            try:
                session.execute(stmt, timeout=30)
            except Exception as e:  # recorded verbatim, never swallowed
                error = f"{type(e).__name__}: {e}"
                failed = True
            print(json.dumps({"stmt": stmt, "start": started, "end": time.time(),
                              "s": round(time.time() - started, 4), "error": error}), flush=True)
    finally:
        cluster.shutdown()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
