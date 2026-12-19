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
import elastic_api


class Gate(unittest.TestCase):
    def test_new_or_resolved_gaps_require_review(self):
        known = {"open-point-in-time"}
        self.assertFalse(
            elastic_api.differences(known, {"open-point-in-time": "HTTP 400"}, False)
        )
        self.assertTrue(
            elastic_api.differences(
                known, {"open-point-in-time": "HTTP 400", "index": "body"}, False
            )
        )
        self.assertTrue(elastic_api.differences(known, {}, False))
        self.assertTrue(
            elastic_api.differences(known, {"open-point-in-time": "HTTP 400"}, True)
        )
        self.assertFalse(elastic_api.differences(known, {}, True))
