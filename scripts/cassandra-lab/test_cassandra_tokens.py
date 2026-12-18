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
from cassandra_tokens import assignments

ALIASES = ["db0", "db1", "db2"]


class TokenAssignmentTests(unittest.TestCase):
    def test_all_nodes_have_sixteen_distinct_signed_tokens(self):
        result = assignments(ALIASES)
        self.assertEqual(set(result), set(ALIASES))
        self.assertEqual([len(result[a]) for a in ALIASES], [16, 16, 16])
        tokens = [t for a in ALIASES for t in result[a]]
        self.assertEqual(len(set(tokens)), 48)
        self.assertTrue(all((-(1 << 63) < t < 1 << 63 for t in tokens)))


class TokenConfigurationTests(unittest.TestCase):
    def test_reordering_inventory_does_not_reassign_tokens(self):
        self.assertEqual(assignments(ALIASES), assignments(list(reversed(ALIASES))))

    def test_invalid_or_duplicate_node_inventory_is_rejected(self):
        for aliases in [[], ["db0", "db0", "db2"]]:
            with self.subTest(aliases=aliases), self.assertRaises(ValueError):
                assignments(aliases)


class AppliedConfigurationTests(unittest.TestCase):
    def test_overlapping_deployed_tokens_are_rejected(self):
        import cassandra_tokens as tokens

        configs = {a: tokens.initial_config(ALIASES, a) for a in ALIASES}
        configs["db2"]["initial_token"] = configs["db0"]["initial_token"]
        with self.assertRaisesRegex(ValueError, "db2"):
            tokens.validate_configurations(configs, ALIASES)

    def test_incomplete_deployed_inventory_is_rejected(self):
        import cassandra_tokens as tokens

        configs = {a: tokens.initial_config(ALIASES, a) for a in ALIASES[:2]}
        with self.assertRaises(ValueError):
            tokens.validate_configurations(configs, ALIASES)

    def test_correct_applied_configuration_is_accepted(self):
        import cassandra_tokens as tokens

        tokens.validate_configurations(
            {a: tokens.initial_config(ALIASES, a) for a in ALIASES}, ALIASES
        )


class ArbitraryClusterSizeTests(unittest.TestCase):
    def test_arbitrary_positive_node_and_vnode_counts(self):
        for n in [1, 2, 3, 4, 5, 8, 16, 31, 128]:
            for v in [1, 2, 7, 16, 31]:
                with self.subTest(nodes=n, vnodes=v):
                    aliases = [f"host-{i:03}" for i in range(n)]
                    result = assignments(aliases, tokens_per_node=v)
                    self.assertEqual(set(result), set(aliases))
                    self.assertTrue(all((len(t) == v for t in result.values())))
                    flat = sorted((t for ts in result.values() for t in ts))
                    self.assertEqual(len(set(flat)), n * v)
                    self.assertTrue(all((-(1 << 63) < t < 1 << 63 for t in flat)))
                    self.assertEqual(flat[-1], (1 << 63) - 1)
                    widths = [flat[0] + (1 << 63) + 1] + [
                        b - a for a, b in zip(flat, flat[1:])
                    ]
                    self.assertEqual(sum(widths), 1 << 64)
                    self.assertLessEqual(max(widths) - min(widths), 1)

    def test_nonpositive_vnode_counts_and_token_space_exhaustion_are_rejected(self):
        for v in [0, -1, (1 << 64) + 1]:
            with self.subTest(vnodes=v), self.assertRaises(ValueError):
                assignments(["node"], tokens_per_node=v)


if __name__ == "__main__":
    unittest.main()
