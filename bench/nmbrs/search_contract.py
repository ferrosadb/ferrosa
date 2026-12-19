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

"""Check an authenticated one-document lifecycle on a fresh index."""

import json


def check_anonymous(status):
    """Only a challenge proves this anonymous request was denied as expected."""
    if status != 401:
        raise ValueError(f"anonymous request expected 401, got {status}")


def check_trace(trace, index, doc_id, source, *, refresh=True):
    """Require ordered (operation, status, parsed body) triples, including the final 404."""
    steps = [("create", 200), ("index", 201)]
    if refresh:
        steps.append(("refresh", 200))
    steps.extend([("search", 200), ("delete", 200), ("get", 404)])
    for (step, expected), (name, status, body) in zip(steps, trace, strict=True):
        if name != step or status != expected:
            raise ValueError(f"expected {step} {expected}, got {name} {status}")
        if (
            not isinstance(body, dict)
            or "error" in body
            or body.get("errors")
            or body.get("failures")
        ):
            raise ValueError(f"{step}: malformed or failed response")
        if step == "create":
            if (
                body.get("index") != index
                or body.get("acknowledged") is not True
                or body.get("shards_acknowledged") is not True
            ):
                raise ValueError("create: expected acknowledged index and shards")
            continue
        if step != "get":
            _check_shards(step, body.get("_shards"))
        if step == "refresh":
            continue
        if step == "search":
            body = _single_hit(body)
            # Canonical JSON keeps booleans distinct from numbers in nested fields.
            if json.dumps(
                body.get("_source"), sort_keys=True, allow_nan=False
            ) != json.dumps(source, sort_keys=True, allow_nan=False):
                raise ValueError("search: unexpected source")
        if body.get("_index") != index or body.get("_id") != doc_id:
            raise ValueError(f"{step}: unexpected document identity")
        if step == "get" and (body.get("found") is not False or "_source" in body):
            raise ValueError("get: expected absent document")
        if step in ("index", "delete"):
            result = "created" if step == "index" else "deleted"
            if body.get("result") != result:
                raise ValueError(f"{step}: expected {result}")


def _check_shards(step, shards):
    if not isinstance(shards, dict) or any(
        type(shards.get(k)) is not int for k in ("total", "successful", "failed")
    ):
        raise ValueError(f"{step}: missing shard counts")
    if (
        shards["failed"]
        or shards.get("failures")
        or shards["total"] < 1
        or shards["successful"] != shards["total"]
    ):
        raise ValueError(f"{step}: incomplete shard response")


def _single_hit(body):
    hits = body.get("hits")
    if body.get("timed_out") is not False or not isinstance(hits, dict):
        raise ValueError("search: incomplete response")
    total = hits.get("total")
    rows = hits.get("hits")
    if total != {"value": 1, "relation": "eq"} or type(total["value"]) is not int:
        raise ValueError("search: expected exactly one match")
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise ValueError("search: expected one hit")
    return rows[0]
