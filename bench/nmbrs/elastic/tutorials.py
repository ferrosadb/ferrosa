# Copyright (C) 2026, Ferrosa, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Verify the public Search tutorials against the pinned nmbrs examples."""

import json
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import tempfile

import contract
import examples

ROOT = Path(__file__).resolve().parents[3] / "examples/search"
BLOCK = re.compile(r"^// request: ([\w-]+)\n(.*?)^// end request$", re.M | re.S)


def answer(case):
    e = case["expect"]
    if "items" in e:
        return f"{len(e['items'])} documents created. Check that +errors+ is +false+."
    if "aggregations" in e:
        parts = []
        for name, agg in e["aggregations"].items():
            if "buckets" in agg:
                values = ", ".join(
                    f"{b['key']} ({b['doc_count']})" for b in agg["buckets"]
                )
                if agg["sum_other_doc_count"]:
                    values += f", other documents ({agg['sum_other_doc_count']})"
            elif "value" in agg:
                values = str(agg["value"])
            else:
                values = ", ".join(f"{k} {v}" for k, v in agg.items())
            parts.append(f"**{name}** — {values}")
        return ". ".join(parts) + "."
    if "docs" in e:
        ids = e.get("order", sorted(e["docs"]))
        label = "IDs in order" if "order" in e else "IDs"
        hits = f"{label} {', '.join(ids)}." if ids else "No hits on this page."
        if "total_absent" in e:
            return hits + " The response omits +hits.total+."
        return hits + f" Total matches {e['total']['value']}."
    return ""


def block(case):
    method = case["method"]
    action = "-I" if method == "HEAD" else "-X " + method
    cmd = f'curl -sS -u ferrosa_admin {action} "$base{case["uri"]}"'
    if "body" in case:
        body = case["body"]
        if contract.content_type(case) == "application/x-ndjson":
            option = "-H 'Content-Type: application/x-ndjson' --data-binary"
        else:
            option = "--json"
            body = json.dumps(json.loads(body), ensure_ascii=False)
            if len(body) > 90:
                body = json.dumps(json.loads(body), indent=2, ensure_ascii=False)
        cmd += " \\\n  " + option + " " + shlex.quote(body)
    result = f"HTTP {case['status']}. {answer(case)}".rstrip()
    return f"[source,bash]\n----\n{cmd}\n----\n\n{result}\n"


def check_block(case, text):
    if block(case) != text:
        raise ValueError(f"{case['id']}: command or expected result differs from nmbrs")


def verified(root):
    blocks = {}
    by_index = {}
    for path in sorted(root.glob("search-*.adoc")):
        source = path.read_text()
        entries = BLOCK.findall(source)
        if not entries or len(entries) != source.count("[source,bash]"):
            raise ValueError(f"{path}: untested command")
        for key, text in entries:
            by_index.setdefault(key.split("-")[0], []).append(key)
            if key in blocks:
                raise ValueError(f"Duplicate tutorial request {key}")
            blocks[key] = text
    for case in contract.cases(examples.REFERENCE):
        key = case["id"]
        order = by_index.get(key.split("-")[0])
        if not order or order.pop(0) != key:
            raise ValueError(f"{key}: missing or out-of-order request")
        text = blocks.pop(key, "")
        check_block(case, text)
        yield case, text.split("\n----\n")[1]
    if blocks:
        raise ValueError(f"Unknown tutorial requests {sorted(blocks)}")


def replay(binary, root=ROOT):
    import node

    password = secrets.token_hex(16)
    with tempfile.TemporaryDirectory() as tmp:
        server = node.Node(
            binary.resolve(),
            Path(tmp),
            admin_password=password,
            extra_env={"FERROSA_SEARCH_ENABLED": "true"},
        )
        base = f"http://127.0.0.1:{node.PORTS['graph']}"
        try:
            server.start()
            for count, (case, command) in enumerate(verified(root), 1):
                # No shell evaluation. Supply curl's password via stdin, never argv.
                args = shlex.split(command.replace("\\\n", ""))
                args[2:4] = ["--config", "-"]
                args[args.index("$base" + case["uri"])] = base + case["uri"]
                run = subprocess.run(
                    [*args, "-w", "\n%{http_code}"],
                    input=f'user = "{node.ADMIN_USER}:{password}"\n',
                    capture_output=True,
                    text=True,
                    timeout=30,
                    check=True,
                )
                body, status = run.stdout.rsplit("\n", 1)
                if int(status) != case["status"]:
                    raise ValueError(
                        f"{case['id']}: HTTP {status}, expected {case['status']}"
                    )
                value = None if case["method"] == "HEAD" else json.loads(body)
                if examples.project(case["id"], value) != case["expect"]:
                    raise ValueError(
                        f"{case['id']}: response differs from Elasticsearch"
                    )
            print(f"{count} authenticated tutorial requests matched")
        finally:
            server.stop()


if __name__ == "__main__":
    import argparse
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ferrosa-bin", type=Path, required=True)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args()
    replay(args.ferrosa_bin, args.root)
