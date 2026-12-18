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

"""Explicit tokens for a fresh, empty, N-node lab cluster.

The endpoint formula and its configured output are checked in
scripts/cassandra-lab/proof/TokenRanges.lean. Do not use this initializer to expand a populated ring.
"""

RING_SIZE = 1 << 64
SIGNED_OFFSET = 1 << 63
TOKENS_PER_NODE = 16


def assignments(aliases, tokens_per_node=TOKENS_PER_NODE):
    """Assign each vnode to one distinct, evenly spaced token-ring endpoint."""
    aliases = sorted(aliases)
    if not aliases or len(set(aliases)) != len(aliases):
        raise ValueError("Expected a nonempty, distinct database inventory")
    if tokens_per_node <= 0 or len(aliases) * tokens_per_node > RING_SIZE:
        raise ValueError(
            "Vnodes must be positive and total assignments must fit the token space"
        )
    nodes = len(aliases)
    slots = nodes * tokens_per_node
    return {
        alias: [
            ((node + nodes * vnode + 1) * RING_SIZE // slots) - 1 - SIGNED_OFFSET
            for vnode in range(tokens_per_node)
        ]
        for node, alias in enumerate(aliases)
    }


def initial_config(aliases, alias, tokens_per_node=TOKENS_PER_NODE):
    """Fields shared by the first preflight and every fresh measured round."""
    tokens = assignments(aliases, tokens_per_node)[alias]
    return {
        "initial_token": ",".join(map(str, tokens)),
        "num_tokens": tokens_per_node,
        "allocate_tokens_for_local_replication_factor": None,
        "auto_bootstrap": False,
    }


def validate_configurations(configs, aliases, tokens_per_node=TOKENS_PER_NODE):
    """Validate read-back node configurations before any measured startup."""
    assignments(aliases, tokens_per_node)
    if set(configs) != set(aliases):
        raise ValueError("Applied node inventory does not match expected nodes")
    for alias in aliases:
        expected = initial_config(aliases, alias, tokens_per_node)
        for key, value in expected.items():
            if key not in configs[alias] or configs[alias][key] != value:
                raise ValueError(
                    f"{alias}: applied {key} does not match proved assignment"
                )
