# Cassandra lab token initialization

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
