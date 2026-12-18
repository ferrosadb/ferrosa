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

import unittest
from gate import compare, inventory


def record(n, value=1):
    return {"op": "read", "cycle": n, "status": "ok", "body": [{"v": value}]}


class Gate(unittest.TestCase):
    def test_udt_field_write_and_full_readback_are_compared(self):
        update = dict(record(16), op="udt__update_field")
        old = dict(update, status="error", message="expected Eq, got Dot")
        read = dict(
            record(0), op="types__read_full_row", body=[{"nad": "99999", "d": "1.25"}]
        )
        stale = dict(read, body=[{"nad": "54321", "d": "1.25"}])
        self.assertEqual(
            set(compare([old, stale], [update, read], {})),
            {("udt__update_field", 16), ("types__read_full_row", 0)},
        )

    def test_earlier_cycle_cannot_be_hidden(self):
        self.assertTrue(compare([record(0, 2), record(1)], [record(0), record(1)], {}))

    def test_lost_cycle(self):
        self.assertTrue(compare([record(1)], [record(0), record(1)], {}))

    def test_new_op_without_reference(self):
        self.assertTrue(compare([record(1)], [], {}))

    def test_duplicate_cycle(self):
        with self.assertRaises(ValueError):
            inventory([record(0), record(0)])

    def test_positive(self):
        self.assertFalse(compare([record(0)], [record(0)], {}))

    def test_wrong_rejection(self):
        self.assertTrue(compare([record(0)], [dict(record(0), status="error")], {}))

    def test_wrong_value(self):
        self.assertTrue(compare([record(0, 2)], [record(0)], {}))

    def test_unordered_cypher_lists_keep_multiplicity_and_other_properties(self):
        for op, field in [
            ("list__pattern_comprehension", "directors"),
            ("match__labels_keys_properties", "keys(m)"),
        ]:

            def row(values, year=1989):
                return dict(record(0), op=op, body=[{field: values, "year": year}])

            ref = [row(["a", "a", "b"])]
            self.assertFalse(compare([row(["b", "a", "a"])], ref, {}))
            self.assertTrue(compare([row(["a", "b", "b"])], ref, {}))
            self.assertTrue(compare([row(["a", "b"])], ref, {}))
            self.assertTrue(compare([row(["b", "a", "a"], 1990)], ref, {}))

    def test_ordinary_lists_are_ordered(self):
        self.assertTrue(compare([record(0, ["x", "y"])], [record(0, ["y", "x"])], {}))

    def test_relational_identifiers_are_significant(self):
        for key in ("raw", "simple", "prepared"):
            r = dict(record(0), body=[{"id": 1}], fields={key: "SELECT id FROM t"})
            self.assertTrue(compare([dict(r, body=[{"id": 2}])], [r], {}))

    def test_update_effect_and_counts(self):
        from gate import ROOT, oracle

        expected = oracle.load_expected(ROOT / "expected.json", "sparql_coverage")
        ref = dict(record(0), op="update__delete_insert_where", body="")
        counts = {"triples_inserted": 1, "triples_deleted": 1}
        self.assertFalse(compare([dict(ref, body=counts)], [ref], expected))
        for bad in (
            "",
            dict(counts, triples_deleted=0),
            dict(counts, triples_inserted=2),
        ):
            self.assertTrue(compare([dict(ref, body=bad)], [ref], expected))
        r = dict(record(0), op="update__read_after_updates")
        self.assertTrue(compare([dict(r, body=[])], [r], expected))

    def test_table_inventory_checks_every_table(self):
        from gate import ROOT, oracle, records

        exp = oracle.load_expected(ROOT / "expected.json", "cql_coverage")
        ref = next(
            x
            for x in records(ROOT / "references/cql.jsonl")
            if x["op"] == "system__schema_tables"
        )
        tables = ref["body"] + [{"table_name": "ucs_events"}]
        self.assertFalse(compare([dict(ref, body=tables)], [ref], exp))
        for bad in (tables[:-1], tables[1:], tables + [tables[0]]):
            self.assertTrue(compare([dict(ref, body=bad)], [ref], exp))
