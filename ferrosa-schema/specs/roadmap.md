---
crate: ferrosa-schema
doc: roadmap
last_updated: 2026-10-15
---

# ferrosa-schema — Roadmap

Sourced from the FMEA gaps ([fmea.md](fmea.md)), in-code doc-comments
(D4 SCRAM, `apply_snapshot` registration caveat, the TLS-stub comment at
`startup.rs:138`), and the dependency/usage review. No `TODO`/`FIXME` markers
exist in the source — the gaps below come from code review, not grep.

## Now (highest value)

- **Production mutual TLS** (FMEA SC-2 follow-on). One-way TLS on every listener
  and internode is enforced (t_d5d122ba); `CqlMutualTlsNotConfigured`,
  `InternodeMutualTlsNotConfigured` and `UnencryptedLocalStorage` are still never
  pushed. Mutual TLS is t_b6c820f4.

- **Keep development seed credentials confined to development** (FMEA SC-1).
  Production now generates random passwords, and the legacy `cassandra` role
  requires an explicit secret. The remaining risk is operational: a development
  node still uses documented `ferrosa_admin` / `ferrosa_user` credentials and
  must not be exposed to untrusted networks.

- **Report `vector<...>` in `system_schema.columns`** (FMEA SC-T9bc4db01,
  decision t_ed765f58). Blocked on moving the scylla 0.15 clients
  (ferrosa-memory, ferrosa-dbaas) to a driver that parses vector metadata.

## Next

- **Enforce StorageEngine registration after `apply_snapshot`** (FMEA SC-3).
  Today the in-memory snapshot and the storage table set can silently diverge if
  a caller forgets `engine.register_table()`. Either return the list of tables
  that need registration, or surface a check/assertion so the divergence is
  loud.

- **Populate SCRAM verifiers for `HASHED PASSWORD` roles** (FMEA SC-4, D4).
  Decide a policy: reject `HASHED PASSWORD` for roles that need Postgres login,
  or document the plaintext-reset requirement at the DDL boundary so operators
  aren't surprised by a silently-unauthenticatable Postgres role.

- **Log auto-rehash failures** (FMEA SC-7). Add `tracing::warn!` to the error
  arm of the login-time hash upgrade so a persistently-failing rehash is visible.

## Later

- **Bound the snapshot-clone cost** (FMEA SC-6). If schema cardinality grows
  large, the per-mutation full clone becomes O(schema size). Consider a
  copy-on-write structural-sharing layout (e.g. persistent maps) so writes only
  clone touched sub-trees while keeping lock-free reads.

- **Widen identifier validation** (FMEA SC-8) to match Cassandra's
  quoted/Unicode identifier rules if a front-end needs them.

## Non-goals

- **Durability / SSTable writes** — this crate publishes the column-index
  contract and `SystemTableMutation`; persisting rows belongs to
  `ferrosa-storage`.
- **Raft replication mechanics** — the `*_internal` mutators are the trusted
  apply surface; the consensus and convergence logic lives in `ferrosa-cluster`.
- **Wire-protocol framing / query planning** — those belong to the front-ends
  (`ferrosa-cql`, `ferrosa-postgres`, `ferrosa-flight`).
</content>

## jsonb (T-150)

Done: type threading. Remaining: None for T-150.

## T-300 / D24 / D32 — REMOVED

The interim jsonb DDL capability gate (D24, D32, D15a) was REMOVED from the
source tree, not disabled. jsonb is a first-class data type: it ships standalone,
paired and clustered with no flag, env var, config key or operator action, and it
cannot be turned off again. The engine already replicates graph materialization
over Raft, so a column type is not special; a gate that can refuse a data type is
itself the defect.

The follow-ups this section used to track are all moot and closed: there is no
gate verdict to publish, no capability-check call sites to replace with a ledger,
and no per-refusal counter to export. The surviving jsonb constraint is the
placement rule (T-154a, D3, D21) — jsonb is refused in partition/clustering keys
(any depth), as a set element, as a map key and as a vector element. See
[fmea.md](fmea.md) T-154a.

## T-154a follow-ups

- T-154b: (withdrawn) it proposed a jsonb capability ledger at propose and apply,
  to replace the interim gate. That gate was REMOVED as the defect, so the ledger
  replacement is dropped — jsonb needs no ledger.
- ALTER ... TYPE to or from jsonb is not applied by any path yet (the CQL router
  rejects ALTER TYPE outright), so no rule exists for it here.


### PostgreSQL table incarnation isolation (2026-10-26)

The registry exposes `lifecycle_read()` for synchronous validation plus physical apply and `lifecycle_write()` for synchronous schema/storage reconciliation. Read leases may overlap; mutation leases are exclusive and reentrant on their acquiring thread. Registry writers acquire lifecycle before the registry mutex. Callers must acquire the lifecycle fence before storage locks and must never hold either guard across an await. Table retirement, replacement, keyspace retirement and snapshot restore therefore wait for admitted PostgreSQL applies to finish. The fence is shared across the registry, so DDL can wait for applies to unrelated tables too.

Snapshot import adopts an incoming different table UUID and removes superseded index metadata. The registry owns no storage: callers must retire the old physical incarnation under the write fence before publishing this replacement. Same-UUID imports preserve the existing definition.

Storage schemas now persist the authoritative UUID in the reserved `ferrosa.table_id` extension (overwriting caller-supplied values). Restore prefers that provenance, with the local schema registry supplying legacy provenance when available. Unidentified data or malformed UUID metadata is refused before any table is retired; recoverable data is preserved for explicit repair. Empty registrations can adopt the incoming schema.
