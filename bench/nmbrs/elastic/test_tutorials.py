# Copyright (C) 2026, Ferrosa, Inc.
# SPDX-License-Identifier: Apache-2.0

"""The public curl examples must agree with the native HTTP reference."""

import unittest

import contract
import examples
import tutorials


class Tutorials(unittest.TestCase):
    def test_every_example_is_published_once(self):
        cases = list(tutorials.verified(tutorials.ROOT))
        self.assertEqual(len(cases), 124)

    def test_edits_to_the_command_or_answer_fail(self):
        case = next(contract.cases(examples.REFERENCE))
        block = tutorials.block(case)
        for edit in (
            block.replace("PUT", "GET"),
            block.replace("HTTP 200", "HTTP 400"),
        ):
            with self.assertRaises(ValueError):
                tutorials.check_block(case, edit)
