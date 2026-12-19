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

"""Independent fixtures for the one-document search workflow."""

import unittest

from search_contract import check_anonymous, check_trace


def trace():
    def shards():
        return {"_shards": {"total": 1, "successful": 1, "failed": 0}}

    doc = {"_index": "books", "_id": "42"}
    hit = {**doc, "_source": {"tags": ["rust"], "count": 1}, "_score": 1}
    hits = {"total": {"value": 1, "relation": "eq"}, "hits": [hit]}
    return [
        (
            "create",
            200,
            {"index": "books", "acknowledged": True, "shards_acknowledged": True},
        ),
        ("index", 201, {**doc, "result": "created", **shards()}),
        ("refresh", 200, shards()),
        ("search", 200, {"timed_out": False, "hits": hits, **shards()}),
        ("delete", 200, {**doc, "result": "deleted", **shards()}),
        ("get", 404, {**doc, "found": False}),
    ]


def verify(events, **kwargs):
    check_trace(iter(events), "books", "42", {"count": 1, "tags": ["rust"]}, **kwargs)


class SearchContract(unittest.TestCase):
    def test_cluster_listeners_avoid_linux_ephemeral_ports(self):
        import cluster_search
        import ctl_pair
        import node

        ports = [
            base + offset + i
            for offset, count in (
                (cluster_search.DEFAULT_OFFSET, 6),
                (ctl_pair.DEFAULT_OFFSET, 3),
            )
            for base in node.PORTS.values()
            for i in range(count)
        ]
        self.assertEqual(len(ports), len(set(ports)))
        self.assertLess(max(ports), 32768)

    def test_busy_last_node_is_detected_before_starting_the_primary(self):
        from unittest.mock import patch
        import ctl_pair
        import node

        base = ctl_pair.DEFAULT_OFFSET
        busy = node.PORTS["internode"] + base + 2
        with patch.object(node, "port_free", side_effect=lambda port: port != busy):
            self.assertEqual(node.cluster_offset(None, base, 3), base + 3)
            self.assertEqual(node.cluster_offset(base, base, 3), base)
        with patch.object(node, "port_free", return_value=False):
            with self.assertRaises(node.HarnessError):
                node.cluster_offset(None, 32768 - max(node.PORTS.values()) - 3, 3)

    def test_complete_and_explicit_no_refresh(self):
        events = trace()
        verify(events)
        events.pop(2)
        verify(events, refresh=False)
        with self.assertRaises(ValueError):
            verify(trace(), refresh=False)

    def test_exact_sequence_and_status(self):
        rows = trace()
        for i, (name, _, body) in enumerate(rows):
            for replacement in (
                [],
                [rows[i]] * 2,
                [(name, 401, body)],
                [("unknown", 200, body)],
            ):
                with (
                    self.subTest(name=name, replacement=replacement),
                    self.assertRaises(ValueError),
                ):
                    verify(rows[:i] + replacement + rows[i + 1 :])
        with self.assertRaises(ValueError):
            verify([*rows, rows[-1]])
        rows[1], rows[2] = rows[2], rows[1]
        with self.assertRaises(ValueError):
            verify(rows)

    def test_corrupt_response(self):
        for step, patch in [
            (0, {"acknowledged": False}),
            (0, {"shards_acknowledged": False}),
            (0, {"index": "other"}),
            (1, {"result": "updated"}),
            (1, {"_index": "other"}),
            (3, {"timed_out": True}),
            (3, {"hits": None}),
            (3, {"errors": True}),
            (4, {"_id": "43"}),
            (4, {"result": "not_found"}),
            (5, {"found": True}),
            (5, {"error": "index_not_found_exception"}),
            (5, {"_source": {}}),
        ]:
            events = trace()
            events[step][2].update(patch)
            with self.subTest(step=step, patch=patch), self.assertRaises(ValueError):
                verify(events)

    def test_partial_shards(self):
        for i in (1, 2, 3, 4):
            for patch in (
                {"failed": 1},
                {"successful": 0},
                {"total": 2},
                {"failures": [{}]},
            ):
                events = trace()
                events[i][2]["_shards"].update(patch)
                with self.subTest(i=i, patch=patch), self.assertRaises(ValueError):
                    verify(events)

    def test_wrong_hit(self):
        for patch in (
            {"_index": "other"},
            {"_id": 42},
            {"_source": {"tags": ["rust"], "count": True}},
            {"_source": {}},
        ):
            events = trace()
            events[3][2]["hits"]["hits"][0].update(patch)
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                verify(events)

    def test_wrong_cardinality(self):
        for patch in (
            {"hits": []},
            {"hits": [{}, {}]},
            {"total": {"value": 1, "relation": "gte"}},
            {"total": {"value": 2, "relation": "eq"}},
        ):
            events = trace()
            events[3][2]["hits"].update(patch)
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                verify(events)

    def test_anonymous_requires_401(self):
        check_anonymous(401)
        for status in (200, 403, 404, 500):
            with self.assertRaises(ValueError):
                check_anonymous(status)
