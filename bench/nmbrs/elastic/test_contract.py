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

import tempfile
import unittest
from pathlib import Path
import examples
import behavior
import contract as api


class Contract(unittest.TestCase):
    def test_native_workloads(self):
        with tempfile.TemporaryDirectory() as directory:
            for reference in (api.REFERENCE, behavior.REFERENCE, examples.REFERENCE):
                path = Path(directory) / reference.with_suffix(".yaml").name
                api.workload(path, f"{reference.stem}-results.jsonl", 19219, reference)
                self.assertEqual(
                    path.read_bytes(), reference.with_suffix(".yaml").read_bytes()
                )

    def test_example_requests(self):
        rows = list(api.cases(examples.REFERENCE))
        self.assertEqual(len({r["id"] for r in rows}), 124)
        for row, (op, method, uri, data) in zip(rows, examples.requests(), strict=True):
            self.assertEqual((row["id"], row["method"], row["uri"]), (op, method, uri))
            self.assertEqual(
                row.get("body"), examples.encode(data) if data is not None else None
            )

    def test_bulk_and_transaction_response_checks(self):
        rows = {row["id"]: row for row in api.cases(examples.REFERENCE)}
        bulk = rows["transactions-bulk"]
        self.assertEqual(api.content_type(bulk), "application/x-ndjson")
        self.assertTrue(bulk["body"].endswith("\n"))
        self.assertFalse(bulk["expect"]["errors"])
        lean = rows["transactions-query-lean"]["expect"]
        self.assertEqual(lean["order"], ["4", "2", "1"])
        self.assertTrue(lean["total_absent"])
        hits = {"hits": []}
        absent = examples.project("transactions-query-lean", {"hits": hits})
        hits["total"] = None
        self.assertNotEqual(
            absent, examples.project("transactions-query-lean", {"hits": hits})
        )
        self.assertEqual(
            rows["usfec-query-net"]["expect"]["aggregations"]["net"]["value"], 75.0
        )

    def test_query_inventory(self):
        rows = list(api.cases(behavior.REFERENCE))
        self.assertEqual(len({r["id"] for r in rows}), 152)
        for row, case in zip(rows, behavior.requests(), strict=True):
            op, method, uri, data = case
            self.assertEqual((row["id"], row["method"], row["uri"]), (op, method, uri))
            self.assertEqual(
                row.get("body"), api.compact(data) if data is not None else None
            )
            if op.startswith("edge-query-"):
                ids = row["expect"]["ids"]
                self.assertEqual(len(set(ids)), len(ids))
                self.assertEqual(
                    row["expect"]["total"], {"value": len(ids), "relation": "eq"}
                )

    def test_wrong_hit_with_correct_total_fails(self):
        def project(ids):
            return behavior.project(
                "edge-query-test",
                {
                    "hits": {
                        "total": {"value": 2, "relation": "eq"},
                        "hits": [{"_id": i} for i in ids],
                    }
                },
            )

        self.assertEqual(project("ab"), project("ba"))
        self.assertNotEqual(project("ab"), project("ac"))
        self.assertNotEqual(project("ab"), project("aa"))

    def test_brackets_in_values_are_not_workload_bindings(self):
        row = dict(id="probe", method="POST", uri="/", status=200, body='["A[B]"]')
        self.assertEqual(api.fields(row)["body"], r'["A\u005bB\u005d"]')

    def test_manifest(self):
        rows = list(api.cases())
        self.assertEqual(len(rows), 540)
        self.assertEqual(len({r["id"] for r in rows}), 540)
        self.assertEqual(len({(r["method"], r["path"]) for r in rows}), 540)
        self.assertEqual(len({r["path"] for r in rows}), 422)

    def test_wrong_or_missing_error(self):
        expected = {"error": "index_not_found_exception"}
        self.assertNotEqual(api.project("get", {}), expected)
        self.assertNotEqual(
            api.project("get", {"error": {"type": "unsupported"}}), expected
        )

    def test_published_operation_inventory(self):
        import hashlib

        operations = sorted(
            f"{r['id']} {r['method']} {r['path']}\n" for r in api.cases()
        )
        self.assertEqual(
            hashlib.sha256("".join(operations).encode()).hexdigest(),
            "77130b4f88c08a96cc265de36f41278a5eb722e51ad499a01b215702bc6cbf91",
        )
        for row in api.cases():
            self.assertTrue(row["uri"].startswith("/"))
            self.assertNotIn("{", row["uri"])
            self.assertEqual(api.fields(row)["ok_status"], str(row["status"]))
            if row.get("guarded"):
                self.assertGreaterEqual(row["status"], 400)
            if row["id"] in ("bulk", "msearch"):
                self.assertTrue(row["body"].endswith("\n"))

    def test_missing_extra_duplicate_and_reordered_cycles(self):
        rows = [
            {"id": "a", "expect": {"empty": True}},
            {"id": "b", "expect": {"empty": True}},
        ]
        a, b = (
            {"cycle": i, "op": r["id"], "status": "ok", "body": ""}
            for i, r in enumerate(rows)
        )
        self.assertEqual(list(api.compare([a, b], rows)), [])
        for actual in ([a], [a, b, b], [a, a], [b, a]):
            with self.assertRaises(ValueError):
                list(api.compare(actual, rows))

    def test_wrong_status_or_source(self):
        row = {
            "id": "get",
            "expect": api.project("get", {"_source": {"title": "Dune"}}),
        }
        record = {
            "cycle": 0,
            "op": "get",
            "status": "ok",
            "body": {"_source": {"title": "Other"}},
        }
        self.assertEqual(dict(api.compare([record], [row])), {"get": "body"})
        record["status"] = "error"
        record["error_name"] = "HttpStatus404"
        self.assertEqual(dict(api.compare([record], [row])), {"get": "HTTP 404"})

    def test_bad_spec(self):
        with self.assertRaises(ValueError):
            api.requests(api.REFERENCE)

    def test_transport_errors_are_never_known_route_gaps(self):
        for kind in ("Timeout", "HttpStatus503", "HttpStatus500", "Adapter"):
            record = {"op": "index", "cycle": 0, "status": "error", "error_name": kind}
            with self.assertRaises(ValueError):
                dict(api.compare([record], [{"id": "index", "status": 201}]))

    def test_batch_counts_and_literal_values_are_checked(self):
        self.assertNotEqual(
            api.project("reindex", {"created": 3}),
            api.project("reindex", {"created": 0}),
        )
        self.assertNotEqual(
            api.project("sql-query", {"rows": [[1]]}),
            api.project("sql-query", {"rows": [[9]]}),
        )
