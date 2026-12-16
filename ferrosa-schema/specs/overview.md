---
crate: ferrosa-schema
status: implemented
last_updated: 2026-10-15
executive_summary: >
  The authority for schema state in a Ferrosa node: keyspaces, tables, columns,
  roles, grants, indexes, UDTs/UDFs/UDAs, the system keyspaces, the audit
  pipeline, and startup security validation. The central Schema type holds an
  immutable SchemaSnapshot behind an ArcSwap (lock-free reads) and serialises
  mutations behind a write lock (clone-mutate-swap-bump-audit). Every
  user-facing mutation is auth-checked (ADR-006) and emits an audit event
  (ADR-008); *_internal variants bypass both for Raft/pair-mode replication.
---

# ferrosa-schema — Architecture Overview

## Purpose & boundary

`ferrosa-schema` is the **policy and metadata authority** for a node. It answers
two questions for every DDL/DML-gating operation:

1. *Is this operation permitted?* — via `check_permission` over the RBAC grant
   and role-hierarchy graph.
2. *What is the resulting schema state?* — via an atomically-swapped
   `SchemaSnapshot`.

Its boundary stops at **durability**: this crate never writes SSTables. It
publishes the column-index contract (`system::persistence`) and a
`SystemTableMutation` type so that `ferrosa-storage` can persist
`system_schema.*` / `system_auth.*` rows, and the cluster layer can replicate
schema changes through Raft. The in-memory registry is the cache; the persisted
rows are the source of truth on reboot.

## Module map

| Module | Responsibility |
|--------|----------------|
| `registry` (`src/registry.rs`, ~3.9k LoC) | `Schema`, `SchemaSnapshot`, `SchemaConfig`, `AuthMethod`; all auth-checked + `*_internal` CRUD; `apply_snapshot`; `would_create_cycle` |
| `metadata/` | `KeyspaceMetadata`, `TableMetadata`/`TableParams`/`TableFlag`, `ColumnMetadata`/`ColumnKind`/`ColumnMask`, `IndexMetadata`, `UserTypeMetadata`, `UserFunctionMetadata`, `UserAggregateMetadata` |
| `auth/` | `AuthContext`, `RoleMetadata`, `Permission`/`Resource`, recursive `check_permission`; `PasswordHasher` (bcrypt/argon2id), `PasswordPolicy`, `AuthRateLimiter`, `scram` (D4), `bootstrap` seed roles |
| `audit/` | `AuditSink` trait + `LogAuditSink`/`SystemTableAuditSink`/`CompositeSink`/`TestAuditSink`; `AuditEvent`/`AuditEventKind` |
| `system/` | Query builders for `system.local`, `system.peers(_v2)`, `system_schema.*`, `system_auth.*`; `persistence` column-index contract + `SystemTableMutation`; `system_schema.columns` renders types as Cassandra does (tuples frozen) except vectors, still `blob` (t_9bc4db01, t_ed765f58) |
| `virtual_table` + `virtual_registry` | `VirtualTable` trait for code-backed observability tables; lock-free `VirtualTableRegistry` |
| `validation` | Identifier / partition-key / replication validation for DDL |
| `startup` | `DeploymentMode`, `validate_production_requirements`, `ProductionViolation` |
| `convert` | `cql_to_marshal_type`, `TableMetadata → ferrosa_common::schema::TableSchema` |
| `secrets` | `SecretsProvider` trait + `EnvSecretsProvider` |
| `error` | `SchemaError(Box<SchemaErrorKind>)` (8 bytes; `Result<(), SchemaError>` is 8) and `SchemaErrorKind` (`#[non_exhaustive]`, 56 bytes: payloads above two `String`s boxed as `UdtField`, `JsonbInKeyInfo`, `JsonbNestingInfo`, `Box<Resource>`), `Result` alias |

## Data flow

See [data-flow.md](data-flow.md) for the full sequence diagram. In brief:

**Auth-checked DDL** (front-end → registry): a request carries an `AuthContext`
→ `Schema::create_table` calls `check_permission(auth, Create, Keyspace(ks))`
→ rejects system keyspaces → takes `write_lock` → clones the current snapshot →
validates (`validate_table`, graph-extension rules) → inserts → bumps
`version = Uuid::new_v4()` → `ArcSwap::store` → `emit_audit_with_actor`. Readers
on other threads see either the old or new snapshot atomically; no read ever
blocks.

**Replication path** (Raft/pair-mode → registry): the leader-applied entry calls
the matching `*_internal` method, which skips `check_permission` and audit and
applies the change idempotently. `set_schema_version` is then called so all
nodes converge on one `version` UUID. `apply_snapshot` takes the version from the
snapshot it is handed (a snapshot names the state it holds), so a node restored
from its persisted `schema.json` — or brought up to a peer's snapshot in pair
catch-up — adopts that state's version rather than keeping the random UUID minted
at construction. Note: `apply_snapshot` and `create_table_internal` do **not**
register the table with the `StorageEngine` — the caller must do that separately.

**Auth path** (login): `Schema::authenticate` checks the rate limiter *before*
hashing (DoS guard), verifies the password against the role's `salted_hash`
(with a decoy hash on miss to defeat timing side-channels), auto-rehashes if the
configured algorithm differs, and returns an `AuthContext`.

## Key invariants

1. **Atomic snapshot swaps.** Every mutation clones the whole `SchemaSnapshot`,
   mutates the clone, and `ArcSwap::store`s it under `write_lock`. Readers never
   observe a partially-applied DDL.
2. **Version bump per user mutation.** Auth-checked mutations set
   `version = Uuid::new_v4()` so CQL clients (cqlsh) detect schema changes.
   `*_internal` paths deliberately do **not** bump; the Raft state machine sets
   the version explicitly via `set_schema_version` for cross-node convergence.
   `apply_snapshot` adopts the version of the snapshot it is applied, so a
   restored or caught-up node holds the version its state actually names rather
   than the random one minted when the registry was constructed
   (bug: schema_version diverges after restart, t_7dda9421).
3. **System keyspaces/tables are protected.** `is_system_keyspace` and
   `TableMetadata::is_system` reject user DDL on `system`, `system_schema`,
   `system_auth`, `system_observability`.
4. **No SCRAM verifier without cleartext.** A bcrypt/argon2 hash cannot derive a
   SCRAM verifier, so `HASHED PASSWORD` roles get `scram = None` (D4 gap — see
   FMEA SC-4).
5. **Role hierarchy is acyclic.** `would_create_cycle` rejects grants that would
   form a cycle; `check_permission` is additionally cycle-safe via a `visited`
   set.
6. **Mutations are auth-checked + audited; replication is not.** Public methods
   take `&AuthContext` and emit audit; `*_internal` methods are the only
   un-audited mutators and exist solely for trusted replication.

## Position in the dependency graph

A mid-layer crate: depends only on `ferrosa-common`, `ferrosa-index`,
`ferrosa-sstable`, and is depended on by 12 crates (`ferrosa`,
`ferrosa-cluster`, `ferrosa-cql`, `ferrosa-ctl`, `ferrosa-flight`,
`ferrosa-graph`, `ferrosa-loadgen`, `ferrosa-postgres`, `ferrosa-row-bridge`,
`ferrosa-session`, `ferrosa-storage`, `ferrosa-view`). See the
[root crate index](../../specs/crates.md) for the full graph.
</content>

## jsonb (T-150)

`system_schema.aggregates` initcond rendering lists `CqlValue::Jsonb` with the other non-literal values (T-150). No schema behaviour changed.

## jsonb placement rules (T-154a)

`jsonb_rules.rs` reads each column's type string with a small recursive reader
and refuses jsonb in key columns (any depth, UDTs resolved through the snapshot's
type map) and the D21 nestings. Every schema-mutating entry point calls it, and
`apply_snapshot` checks the whole snapshot before applying anything.

## jsonb DDL capability gate — REMOVED (T-300, D24, D32, D15a)

The interim jsonb DDL capability gate (D24/D32/D15a) was REMOVED from the tree,
not disabled. jsonb is a first-class data type: it ships standalone, paired and
clustered with no flag, env var, config key or operator action, and it cannot be
turned off again. The engine already replicates graph materialization over Raft,
so a column type is not special; a gate that can refuse a data type is itself the
defect. The cluster jsonb-readiness cell, the entry and apply-time gate calls and
the table scan that blocked leaving standalone were all deleted; nothing about a
deployment shape can refuse jsonb now.

The only surviving jsonb constraint is the placement rule above (T-154a, D3,
D21).


### PostgreSQL table incarnation isolation (2026-10-26)

The registry exposes `lifecycle_read()` for synchronous validation plus physical apply and `lifecycle_write()` for synchronous schema/storage reconciliation. Read leases may overlap; mutation leases are exclusive and reentrant on their acquiring thread. Registry writers acquire lifecycle before the registry mutex. Callers must acquire the lifecycle fence before storage locks and must never hold either guard across an await. Table retirement, replacement, keyspace retirement and snapshot restore therefore wait for admitted PostgreSQL applies to finish. The fence is shared across the registry, so DDL can wait for applies to unrelated tables too.

Snapshot import adopts an incoming different table UUID and removes superseded index metadata. The registry owns no storage: callers must retire the old physical incarnation under the write fence before publishing this replacement. Same-UUID imports preserve the existing definition.

Storage schemas now persist the authoritative UUID in the reserved `ferrosa.table_id` extension (overwriting caller-supplied values). Restore prefers that provenance, with the local schema registry supplying legacy provenance when available. Unidentified data or malformed UUID metadata is refused before any table is retired; recoverable data is preserved for explicit repair. Empty registrations can adopt the incoming schema.

## Immutable scalar scan values

System-schema metadata uses the immutable shared text/blob variants of the common CQL runtime value type. Schema statement formatting still explicitly produces owned textual CQL literals. Schema metadata contents, encoding and persistence contracts remain unchanged.


### Canonical permission JSON

System-table grant projection sorts permission names before JSON encoding. The array representation remains compatible with older rows, while its bytes depend on the permission set rather than hash iteration order. This canonical encoding does not replace projection ordering or conflict resolution.

### Graph password verification lifetime

The graph-only entry point uses a lazy, per-registry table of 1,024 slots.
Each slot holds a keyed digest of length-delimited credentials, a weak
reference to the verified schema snapshot and the time of verification.
A slot hit requires the same digest and snapshot and expires after 60
seconds even under continuous traffic. A collision can replace an entry
only after successful verification. Concurrent misses share a slot lock.

Schema publication invalidates old proofs. A snapshot change during
verification sends the request through ordinary authentication. If the
random key cannot be initialized, the registry uses normal verification.
Rate limits, audit events, login eligibility and authorization still apply
on each request. The table stores no passwords or role grants.

### Standalone PostgreSQL extension registration

SchemaSnapshot includes an optional vector_extension record. Older JSON
snapshots default to an empty registry. The standalone PostgreSQL listener
uses register_vector_extension to persist its registration under the schema
writer lock before publication. A persistence failure leaves the current
snapshot unchanged.

## Native UDT fields

The CQL CREATE TABLE and ALTER TABLE ADD paths persist the resolved
UserType layout for non-frozen UDT columns under the reserved
`ferrosa.udt.layout.` prefix. Conversion checks the declared type and column
name before using this layout in the SSTable header. The CQL type name
stays unchanged. Columns without a layout keep their prior storage encoding.
