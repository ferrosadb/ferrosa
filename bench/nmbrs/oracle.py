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

"""Protocol answer comparison adapted from lab-nb d9340db23."""

import json
import math
import re
from pathlib import Path

UNFILED = "UNFILED"
PASS, FAIL, ERROR, NOT_IMPL, KNOWN, MISSING = (
    "PASS",
    "FAIL",
    "ERROR",
    "NOT_IMPLEMENTED",
    "KNOWN",
    "MISSING",
)
# Worst first: a feature takes the first of these any of its ops has.
SEVERITY = [MISSING, UNFILED, ERROR, FAIL, KNOWN, NOT_IMPL, PASS]

NOT_IMPL_RE = re.compile(
    r"not (yet )?(implemented|supported)|unsupported|feature_not_supported|0A000", re.I
)
ORDER_RE = re.compile(r"\border\s+by\b", re.I)
BNODE_RE = re.compile(r"_:[A-Za-z0-9_.-]+")
# Keys a server assigns on its own (graph element ids); never compared.
VOLATILE_KEYS = {
    "id",
    "element_id",
    "elementId",
    "identity",
    "start",
    "end",
    "start_element_id",
    "end_element_id",
    "startNodeElementId",
    "endNodeElementId",
    "start_id",
    "end_id",
}


class CoverageError(Exception):
    """A harness fault: unreadable input, a record without an op name."""


def op_text(rec: dict) -> str:
    """The statement the op sent, from its recorded fields."""
    f = rec.get("fields") or {}
    for k in ("raw", "simple", "prepared", "cypher", "body", "stmt", "query"):
        v = f.get(k)
        if isinstance(v, str):
            return v
    return ""


NUMERIC_TEXT = re.compile(r"-?(\d+\.?\d*|\.\d+)([eE][-+]?\d+)?")


def _number(v):
    """A number, or numeric text (a simple-protocol cell), as a float."""
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str) and NUMERIC_TEXT.fullmatch(v):
        return float(v)
    return None


XSD_STRING = "http://www.w3.org/2001/XMLSchema#string"


def canon(v, bnodes: dict[str, str], graph=False):
    """A comparable form of one answer value. RDF 1.1 makes a simple
    literal and an xsd:string literal the same term, so that datatype is
    dropped before comparing."""
    if (
        isinstance(v, dict)
        and v.get("type") == "literal"
        and v.get("datatype") == XSD_STRING
    ):
        v = {k: x for k, x in v.items() if k != "datatype"}
    if isinstance(v, dict):
        return {
            k: canon(x, bnodes, graph)
            for k, x in sorted(v.items())
            if not graph or k not in VOLATILE_KEYS
        }
    if isinstance(v, list):
        return [canon(x, bnodes, graph) for x in v]
    if isinstance(v, str):
        return BNODE_RE.sub(
            lambda m: bnodes.setdefault(m.group(0), f"_:b{len(bnodes)}"), v
        )
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return str(v)
    return v


def values_equal(a, b, tol: float) -> bool:
    if a == b and type(a) is type(b):
        return True
    if all(
        isinstance(x, int)
        and not isinstance(x, bool)
        or isinstance(x, str)
        and re.fullmatch(r"-?\d+", x)
        for x in (a, b)
    ):
        return int(a) == int(b)
    na, nb = _number(a), _number(b)
    if na is not None and nb is not None:
        return na == nb or math.isclose(na, nb, rel_tol=tol, abs_tol=tol * 1e-3)
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(values_equal(a[k], b[k], tol) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(values_equal(x, y, tol) for x, y in zip(a, b))
    return a == b


def _sort_key(v) -> str:
    """Order rows for a multiset compare: numbers rounded so a 1e-9
    difference cannot reorder them."""

    def r(x):
        if isinstance(x, bool) or not isinstance(x, (int, float)):
            return x
        return float(f"{x:.6g}")

    def walk(x):
        if isinstance(x, dict):
            return {k: walk(y) for k, y in x.items()}
        if isinstance(x, list):
            return [walk(y) for y in x]
        return r(x)

    return json.dumps(walk(v), sort_keys=True, default=str)


def answer(rec: dict):
    """(rows, ordered-or-not) for an ok record. A text body (N-Triples,
    CSV) becomes its sorted lines with blank nodes renamed per side."""
    bnodes: dict[str, str] = {}
    body = rec.get("body")
    if isinstance(body, str):
        lines = sorted(
            BNODE_RE.sub("_:b", ln).replace(f'"^^<{XSD_STRING}>', '"')
            for ln in body.splitlines()
            if ln.strip()
        )
        return lines
    if isinstance(body, dict) and isinstance(body.get("rows"), list):
        body = body["rows"]
    if isinstance(body, dict) and "boolean" in body:
        return [body["boolean"]]
    return canon(body, bnodes, "cypher" in (rec.get("fields") or {}))


def answers_match(f_ans, r_ans, ordered: bool, tol: float) -> bool:
    if isinstance(f_ans, list) and isinstance(r_ans, list):
        if len(f_ans) != len(r_ans):
            return False
        if not ordered:
            f_ans, r_ans = sorted(f_ans, key=_sort_key), sorted(r_ans, key=_sort_key)
        return all(values_equal(a, b, tol) for a, b in zip(f_ans, r_ans))
    return values_equal(f_ans, r_ans, tol)


def failure_text(op: str, rec: dict) -> str:
    return f"op={op} {rec.get('error_name') or ''} {rec.get('message') or ''}".strip()


def judge(
    op: str, f: dict | None, r: dict | None, expected: dict | None
) -> tuple[str, str]:
    """(raw status, detail) before divergence labelling."""
    if f is None:
        return MISSING, "no ferrosa record"
    if expected is not None:
        r = {"op": op, **expected}
    if r is None:
        return MISSING, "no reference record"
    f_ok, r_ok = f.get("status") == "ok", r.get("status") == "ok"
    if not f_ok and not r_ok:
        return PASS, "both refused"
    if f_ok and not r_ok:
        return (
            FAIL,
            f"ferrosa accepted what the reference refuses: {r.get('message', '')[:300]}",
        )
    if not f_ok:
        msg = f.get("message") or ""
        if NOT_IMPL_RE.search(msg):
            return NOT_IMPL, msg[:300]
        return ERROR, msg[:300]
    if expected is not None and "body" not in expected:
        return PASS, f"status-only expectation: {expected['why']}"
    if op.startswith("describe__"):
        rows = answer(f)
        return (PASS, "succeeded with output") if rows else (FAIL, "empty DESCRIBE")
    ordered = bool(ORDER_RE.search(op_text(f)))
    tol = 1e-4 if "approx" in op else 1e-6
    f_ans, r_ans = answer(f), answer(r)
    # Only these projections enumerate unordered property keys / incident edges.
    # Normalize the selected nested list, preserving multiplicity and every other field.
    unordered_field = {
        "match__labels_keys_properties": "keys(m)",
        "list__pattern_comprehension": "directors",
    }.get(op)
    if unordered_field and not ordered:
        for rows in (f_ans, r_ans):
            if isinstance(rows, list):
                for row in rows:
                    if isinstance(row, dict) and isinstance(
                        row.get(unordered_field), list
                    ):
                        row[unordered_field].sort(key=_sort_key)
    if answers_match(f_ans, r_ans, ordered, tol):
        return PASS, ""
    return FAIL, (
        f"ferrosa={json.dumps(f_ans, default=str)[:400]} "
        f"reference={json.dumps(r_ans, default=str)[:400]}"
    )


def load_expected(path: Path, workload: str) -> dict[str, dict]:
    if not path.exists():
        return {}
    doc = json.loads(path.read_text())
    out = doc.get(workload, {})
    for op, exp in out.items():
        if exp.get("status") not in ("ok", "error"):
            raise CoverageError(f"{path}: {workload}.{op}: status must be ok or error")
        if not exp.get("why"):
            raise CoverageError(f"{path}: {workload}.{op}: every override says why")
    return out
