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

"""The recorded contract is independent of a live Ferrosa node."""

import copy
import unittest

import search


class SearchContract(unittest.TestCase):
    def setUp(self):
        self.reference = search.reference()
        self.actual = copy.deepcopy(self.reference)
        self.by_name = {row["op"]: row for row in self.actual}

    def check(self):
        return search.compare(self.actual, self.reference)

    def test_workload_matches_reference(self):
        search.validate(self.reference)
        self.assertEqual([], self.check())

    def test_coverage(self):
        for rows in (
            self.actual[:-1],
            self.actual + self.actual[:1],
            self.actual[::-1],
        ):
            with self.assertRaises(ValueError):
                search.validate(rows)

    def test_failed_status(self):
        self.by_name["missing_index"]["status"] = "error"
        self.assertTrue(self.check())

    def test_status_contract_cannot_be_weakened(self):
        self.by_name["create_conflict"]["fields"]["ok_status"] = "200-499"
        with self.assertRaises(ValueError):
            search.validate(self.actual)

    def test_bulk_partial_failure(self):
        self.by_name["bulk"]["body"]["items"][2]["create"]["status"] = 201
        self.assertTrue(self.check())

    def test_wrong_hit_order(self):
        self.by_name["match"]["body"]["hits"]["hits"].reverse()
        self.assertTrue(self.check())

    def test_wrong_error(self):
        self.by_name["bad_query"]["body"]["error"]["type"] = "internal_error"
        self.assertTrue(self.check())

    def test_source_fields_are_user_data(self):
        self.by_name["get_realtime"]["body"]["_source"]["took"] = 1
        self.assertTrue(self.check())

    def test_boolean_is_not_a_number(self):
        self.by_name["get_realtime"]["body"]["_source"]["active"] = 1
        self.assertTrue(self.check())

    def test_scores_and_time_can_vary(self):
        body = self.by_name["ranked"]["body"]
        body["took"] += 10
        body["hits"]["hits"][0]["_score"] += 0.1
        self.assertFalse(self.check())
        body["hits"]["hits"][0]["_score"] = None
        self.assertTrue(self.check())

    def test_auto_id_must_be_nonempty(self):
        body = self.by_name["auto_id"]["body"]
        body["_id"] = "another-id"
        self.assertFalse(self.check())
        body["_id"] = ""
        self.assertTrue(self.check())

    def test_ranked_winner_matters(self):
        self.by_name["ranked"]["body"]["hits"]["hits"][0]["_id"] = "wrong"
        self.assertTrue(self.check())
