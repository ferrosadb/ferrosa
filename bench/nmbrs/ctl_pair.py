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

"""Exercise the authenticated admin CLI against an existing node and a fresh replica."""

import argparse
import base64
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
import uuid

from cluster_search import call, check
import node


# Reserve a separate range below Linux ephemeral ports for all three nodes.
DEFAULT_OFFSET = 1200


def run(args, root, servers):
    password = secrets.token_hex(24)
    auth = {
        "Authorization": "Basic "
        + base64.b64encode(f"{node.ADMIN_USER}:{password}".encode()).decode()
    }
    base = node.PORTS.copy()
    ports = []
    offset = node.cluster_offset(args.offset, DEFAULT_OFFSET, 3)

    def start(i, host, secure=True):
        node.PORTS.update({k: v + offset + i for k, v in base.items()})
        p = node.PORTS.copy()
        ports.append(p)
        env = {
            "FERROSA_HOST_ID": str(host),
            "FERROSA_SEARCH_ENABLED": "true",
            "FERROSA_INTERNODE_BROADCAST": f"127.0.0.1:{p['internode']}",
        }
        if i == 1:
            env["FERROSA_SEED"] = f"127.0.0.1:{ports[0]['internode']}"
        server = node.Node(
            args.ferrosa_bin.resolve(),
            root / str(i),
            admin_password=password if secure else None,
            extra_env=env,
        )
        servers.append(server)
        server.start()
        return server

    def ctl(i, *command, secret=password, fail=False):
        cmd = [str(args.ctl_bin.resolve()), "--web-port", str(ports[i]["web"])]
        if secret is not None:
            cmd.extend(["--username", node.ADMIN_USER, "--password-stdin"])
        result = subprocess.run(
            cmd + list(command),
            input=(secret or "") + "\n",
            capture_output=True,
            text=True,
            timeout=40,
            env={},
        )
        check(password not in result.stderr + result.stdout, "credential leaked")
        check(
            (result.returncode != 0) == fail,
            (command, result.returncode, result.stdout, result.stderr),
        )
        return result.stdout.strip()

    # A high incumbent UUID would lose a random first pairing almost every time.
    old = uuid.UUID("ffffeeee-aaaa-4000-8000-000000000001")
    primary = start(0, old)
    ctl(0, "add-node", secret=None, fail=True)
    ctl(0, "add-node", secret="incorrect", fail=True)
    ctl(0, "add-node", str(uuid.UUID(int=1)), fail=True)
    check(
        json.loads(ctl(0, "cluster", "status"))["host_id"] == str(old),
        "wrong incumbent",
    )
    a = ports[0]["graph"]
    check(call(a, "/retain", "PUT", {}, **auth)[0] == 200, "create index")
    check(
        call(a, "/retain/_doc/one", "PUT", {"v": 1}, **auth)[0] == 201,
        "insert document",
    )
    new = uuid.UUID(ctl(0, "add-node"))
    check(new > old, new)
    secondary = start(1, new)
    b = ports[1]["graph"]
    deadline = time.monotonic() + 45
    while True:
        code, data = call(b, "/retain/_doc/one", **auth)
        if code == 200 and data["_source"] == {"v": 1}:
            break
        check(time.monotonic() < deadline, (code, data))
        time.sleep(0.3)

    def role(i):
        return json.loads(ctl(i, "cluster", "status"))["role"].lower()

    check((role(0), role(1)) == ("primary", "secondary"), "incorrect pair roles")
    ctl(0, "cluster", "switchover", secret="incorrect", fail=True)
    ctl(0, "cluster", "switchover")
    check((role(0), role(1)) == ("secondary", "primary"), "switchover failed")
    check(
        call(a, "/retain/_doc/one", "PUT", {"v": 2}, **auth)[0] == 403,
        "old primary still writable",
    )
    check(
        call(b, "/retain/_doc/one", "PUT", {"v": 2}, **auth)[0] == 200,
        "new primary cannot write",
    )
    ctl(0, "cluster", "promote", "--primary-fenced", fail=True)
    secondary.stop()
    primary.stop()
    node.PORTS.update(ports[0])
    primary.start()
    ctl(0, "cluster", "promote", "--primary-fenced")
    check(role(0) == "primary", "manual promotion failed")
    check(
        call(a, "/retain/_doc/one", **auth)[1]["_source"] == {"v": 2},
        "lost committed write",
    )
    primary.stop()
    start(2, uuid.uuid4(), secure=False)
    ctl(2, "add-node", fail=True)
    print(
        "Authenticated allocation, catch-up, switchover, fencing and promotion passed"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ferrosa-bin", type=Path, required=True)
    parser.add_argument("--ctl-bin", type=Path, required=True)
    parser.add_argument("--offset", type=int)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        servers = []
        try:
            run(args, Path(tmp), servers)
        finally:
            for server in reversed(servers):
                server.stop()
