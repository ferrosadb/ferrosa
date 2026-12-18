---
title: "Cassandra lab token initialization"
executive_summary:
  purpose: >-
    The lab assigns nonoverlapping tokens to Cassandra nodes before startup.
  critical_items:
    - >-
      Only use this helper for fresh empty clusters.
---

# Cassandra lab token initialization

[Ferrosa internals](../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Giving each lab node its share

A token marks a boundary on the ring. If two lab machines start with the same
boundary, the test can fail before the first query. Assigning tokens ahead of
time makes overlap visible in the configuration.

```mermaid
flowchart LR
    N0["Aliases"] --> N1["Ordered slots"] --> N2["Signed tokens"] --> N3["Node configuration"]
```

Try two names and two virtual nodes per name in [the
helper](cassandra_tokens.py). Check that the four boundaries are distinct and
that repeating the assignment preserves them. The
[tests](test_cassandra_tokens.py) check the implementation. The
[proof](proof/README.md) explains the general case.

## Token assignment for empty clusters

A reusable helper for **fresh empty clusters**. Automatic allocation in the local
lab produced overlapping tokens; explicit assignments let startup reject a bad
configuration before load begins. This changes Cassandra lab setup, not Ferrosa.

`assignments(aliases, tokens_per_node=16)` accepts any positive number of distinct
node aliases and positive vnode count, with total assignments at most2^64.
Alias sorting makes assignments stable under inventory reordering. For node n,
vnode v and N nodes, slot i=n+N*v receives endpoint
`floor((i+1)*2^64/(N*V))-1-2^63`.

Use `initial_config(aliases, alias, tokens_per_node)` when configuring each fresh
node. It supplies `initial_token`, `num_tokens`, disables automatic allocation,
and disables bootstrap streaming for the empty ring. Read back each applied YAML
configuration, then call `validate_configurations(read_back, expected_aliases,
tokens_per_node)` **before starting any node**. Extra configuration fields are
allowed, but all assignment fields must match exactly. Start all expected nodes
and require real ring-membership and CQL readiness checks before population.
Persisted restarts reuse the same directories and configuration.

Changing N or V on a populated cluster requires Cassandra's normal membership
and streaming procedures. Do not apply this initializer to populated clusters.

Run portable tests from the repository root:

```sh
python3 -m unittest discover -s scripts/cassandra-lab -p 'test_*.py' -v
python3 scripts/cassandra-lab/verify-token-proof.py --nodes 3 --tokens-per-node 16
python3 scripts/cassandra-lab/verify-token-proof.py --nodes 5 --tokens-per-node 7
```

Lean4 v4.36.0 must be installed via elan. `--output-directory /tmp/token-proof`
retains generated configuration, checked Lean source and a JSON report with
hashes and axiom output. Without it, temporary generated files are cleaned up.
See [proof scope](proof/README.md).

---

Previous · [Reading an upstream example as a test](../../cassandra/README.md)

Next · [Who owns the end of a range?](proof/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../LICENSE). See [NOTICE](../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
