# Generic token-assignment proof

The model accepts positive N nodes and positive V vnodes per node. Endpoint bounds
and injectivity require N*V≤2^64. No theorem is specialized to three nodes.

`TokenRanges.lean` proves complete and unique primary-range ownership of every
signed64-bit position, Cassandra `(previous,current]` endpoints and wraparound,
a bijection between slots and valid node/vnode coordinates, V assignments per
node, distinct signed64-bit endpoints, and range widths differing by at most one.

`../verify-token-proof.py` embeds actual Python-generated vectors and kernel-checks
their equality with the model using `decide`. CI checks3×16,5×7 and2×1 fixtures in
addition to the universal theorems. Warnings and `sorryAx` fail verification.
Reports contain exact source hashes and axiom output. Only standard Lean axioms
are used; concrete emitted-vector equality uses none.

This does not formally verify the Python interpreter, Cassandra's implementation,
live cluster convergence, replication, crash recovery, or load balance under skewed
keys. It concerns primary ranges, not the number of replicas. The initializer is
for fresh empty clusters; resizing populated rings requires normal streaming.
