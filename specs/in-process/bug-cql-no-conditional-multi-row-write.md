---
title: CQL has no working conditional multi-row write (Batch CAS, transaction IF, read-set validation)
status: in-process
priority: P1
source: ferrosa-memory Trust Center M1 (t_c30f13c0), driver probe
created: 2026-12-02
updated: 2026-12-02
component: cql-router, transaction-manager
executive_summary: >
  Ferrosa Memory needs one atomic write that changes several rows across tables only if a
  revision cell still holds the value it read (compare-and-set over many rows). Measured through
  the scylla 0.15 driver (the ferrosa-memory path) on a three-node cluster of
  ferrosa-v2026.12.01.0056, every documented way to do that is refused or silently wrong. Two of
  the five results are SILENT: a driver BATCH with an IF reports success and applies the
  unconditional members anyway, and an interactive transaction commits after a concurrent write
  to the row it read (lost update). specs/reference/cql.md:275-282 documents Batch CAS as
  supported; it is not.
  PARTIAL FIX (2026-12-02, branch fix/cql-batch-if-fail-loud): findings 1-3 are now LOUD on both
  spellings — one `route_batch` for the text form and opcode 0x0D, so a conditional BATCH is
  refused by name and a LOGGED batch is atomic. Findings 4 and 5 (`IN TRANSACTION` read-set
  validation, LET) are NOT fixed and still block the Trust Center slice.
---

# CQL has no working conditional multi-row write

## Why this matters

Ferrosa Memory's Trust Center (t_c30f13c0) keeps all trust state in Ferrosa tables. One trust
verb changes several rows (an ownership transfer changes the authority row, users and devices),
and must apply only if `trust_authority.revision` is still `R`, bumping it to `R+1`. The repo
rule there is "no workarounds for Ferrosa bugs": no app-side seqlock or journal. So the slice is
**blocked** until one of the shapes below works.

## Setup (reproducible, throwaway)

- Binary: `~/.ferrosa/bin/ferrosa-v2026.12.01.0056` (also checked standalone, see 5).
- Three local processes, `FERROSA_AUTH_DISABLED=true`, CQL on 127.0.0.1:19650/19660/19670,
  `FERROSA_SEED=127.0.0.1:19651` on nodes 2 and 3; logs show
  "bootstrap complete — all nodes promoted to Normal".
- Client: scylla-rust-driver fork `ferrosadb/scylla-rust-driver@6b28c385` (0.15,
  `LegacySession`), the exact driver ferrosa-memory uses. Serial consistency `SERIAL` on the
  conditional requests.

Schema:

```sql
CREATE KEYSPACE tcprobe WITH replication = {'class':'SimpleStrategy','replication_factor':1};
CREATE TABLE tcprobe.auth  (k text PRIMARY KEY, revision bigint);
CREATE TABLE tcprobe.users (k text, u text, role text, PRIMARY KEY (k, u));
INSERT INTO tcprobe.auth (k, revision) VALUES ('a', 0);
```

## Findings

### 1. Text `BEGIN BATCH ... IF ... APPLY BATCH` is refused (doc says supported)

```sql
BEGIN BATCH
  UPDATE tcprobe.auth SET revision = 1 WHERE k = 'a' IF revision = 0;
  INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'alice', 'owner');
APPLY BATCH;
```

-> `Invalid: IF conditions are not supported in a BATCH statement: the statement was rejected
and nothing was written`. Loud and safe (router.rs `route_batch`), but
`specs/reference/cql.md:275-282` said "Batch CAS ... routed through AccordCoordinator".

**Fixed as a documentation defect:** the doc now states that Batch CAS is NOT implemented and that
a conditional BATCH is refused. The refusal is the intended behaviour until Accord Batch CAS
exists; it is a ledger red in `specs/lean4/Ferrosa/Cql/Batch.lean`.

### 2. SILENT: a driver BATCH (protocol opcode 0x0D) with an IF applies the other members and reports success

Same two statements, sent with the driver's `Batch` API (`session.batch(&batch, values)`),
serial consistency SERIAL, and the condition **true** (`IF revision = 0` while revision is 0):

- reply: void success, no `[applied]` row;
- `auth.revision` stays **0** (the conditional member did not apply even though it matched);
- the `users` row **was written**.

With a **false** condition (stale revision) the unconditional INSERT/DELETE is also applied and
the batch also reports success. Cause, read off the code: `connection.rs::handle_batch` (~2161)
routes each member through `router::route` one by one and discards each result, so it never
reaches `route_batch`'s conditional refusal, ignores the batch type (no atomicity) and drops the
`[applied]` verdict. This is fail-silent on a write path: a client is told a conditional batch
succeeded while its condition was never honoured.

Expected: the opcode path must go through the same `route_batch` as the text form (refusing IF
until Batch CAS exists), apply LOGGED batches atomically, and return the `[applied]` row.

**FIXED (t_70b83093):** `connection::handle_batch` now maps the type byte through
`batch_type_from_wire` (an unknown byte is refused, not folded into LOGGED) and routes the whole
batch as `Statement::Batch` through `route_batch`. The `[applied]` row is NOT returned — that is
Batch CAS, still a red item; the batch is refused instead. Regressions at the wire:
`ferrosa-cql/tests/batch_conditional_wire.rs` (true condition, stale condition, UNLOGGED, LOGGED
atomicity, and a batch at serial consistency). Lean: `Ferrosa/Cql/Batch.lean`.

### 3. `IF` inside a `BEGIN TRANSACTION ...; COMMIT TRANSACTION;` block is refused

`IF conditions are not supported in a BEGIN TRANSACTION block`. Loud and safe, but it removes the
other documented conditional shape.

**NOT FIXED.** Needs a condition slot plus a read set on `TransactionWrite` (t_6c7b36e2). Ledger
red in `Ferrosa/Cql/Batch.lean`.

### 4. SILENT: an interactive transaction commits after a concurrent write to a row it READ (lost update)

```
s1: BEGIN TRANSACTION                                  -> txn_id
s1: SELECT revision FROM tcprobe.auth WHERE k='a' IN TRANSACTION <id>   -> 0
s2: UPDATE tcprobe.auth SET revision = 99 WHERE k='a'  (separate session, commits)
s1: UPDATE tcprobe.auth SET revision = 5 WHERE k='a' IN TRANSACTION <id>
s1: INSERT INTO tcprobe.users (...) VALUES ('a','grace','admin') IN TRANSACTION <id>
s1: COMMIT TRANSACTION <id>                            -> SUCCESS (void)
read: revision = 5, grace present; s2's 99 is gone
```

Under the documented "serializable isolation via Accord" (cql.md:358) the COMMIT must be refused
(the read-set row changed after the read). It is accepted, so the transaction's decision was
based on a value that was no longer current. Repeated with the concurrent write landing after
the read and before a write-only commit (case K): same result. This is the CQL-front-end
counterpart of the PostgreSQL read-set work in `bug-txn-read-modify-write-loses-the-cell.md`
(RT-2): the CQL `IN TRANSACTION` SELECT does not register a read that COMMIT validates.

### 5. `LET` read-modify-write: refused for bigint, silently not applied for int; no transactions on a standalone node

- `BEGIN TRANSACTION; LET cur = SELECT revision FROM tcprobe.auth WHERE k='a'; UPDATE
  tcprobe.auth SET revision = cur + 1 WHERE k='a'; ...; COMMIT TRANSACTION;` with `revision
  bigint` -> refused: "`revision` is written from `cur` with a non-integer operand; only exact
  integer arithmetic is supported inside a transaction". bigint is an exact integer.
- The same block on an `int` column COMMITS with success and the value read immediately
  afterwards is unchanged (1, want 2). Same symptom class as RT-3 in
  `bug-txn-read-modify-write-loses-the-cell.md`.
- On a single standalone node, any `COMMIT` fails with "multi-statement transactions require
  cluster mode (Accord)". Loud, but it means a single-node install has no multi-row atomic write
  at all; single-row LWT (`UPDATE ... IF revision = R`) does work there and on the cluster.

**NOT FIXED.** Separate from the batch defect. The single-node answer for the Trust Center needs
its own slice: either a local read-set validated against the per-partition lock `local_lwt.rs`
already takes, or a documented "single node cannot do this".

## What works (control)

- Single-row LWT on the cluster: `UPDATE tcprobe.auth SET revision = 8 WHERE k='m' IF revision = 7`
  -> `[applied]=true`; repeated -> `[applied]=false, revision=8`. Correct.
- Blind multi-row interactive transaction with no interference: commits and reads back correctly.

## What ferrosa-memory needs (any ONE unblocks it)

- (a) Batch CAS across tables/partitions via Accord, as cql.md documents, on BOTH the text and the
  opcode path, returning `[applied]` (and the current values when not applied); or
- (b) `IF` inside a `BEGIN TRANSACTION` block, aborting the whole block when false; or
- (c) interactive transactions whose COMMIT is refused when any row read `IN TRANSACTION` changed
  after the read (serializable read-set validation), with a named error the client can retry on.

Plus: a single-node (standalone) answer for whichever shape is chosen, since ferrosa-memory also
runs on single-node installs.

## Test list (red first)

- [x] T1 opcode BATCH with an IF member is refused by name exactly like the text form (until (a)).
      `batch_conditional_wire.rs::a_batch_opcode_whose_member_is_conditional_is_refused_by_name`
      and `..._an_unlogged_batch_opcode_...`; watched RED first (reply was RESULT(void) and the
      unconditional member was written).
- [x] T2 opcode LOGGED BATCH members are applied atomically (one fails -> none visible).
      `..._a_batch_opcode_whose_later_member_fails_applies_nothing`; watched RED first (first
      member's row present behind the error reply).
- [x] T3a single-partition Batch CAS, 2026-12-16: `router/conditional_batch.rs`, on the text form
      and the opcode, standalone and in a cluster. `local_lwt::tests::deadline`,
      `lwt_deadline_wire.rs`. T1's refusal now applies to a batch that leaves its partition or
      table (`a_conditional_batch_opcode_over_two_tables_is_refused_by_name`).
- [ ] T3 (a) cross-table Batch CAS: condition true -> all applied + `[applied]=true`; false -> none
      applied + `[applied]=false` with current values. **NOT DONE** — needs multi-key Batch CAS;
      refused loudly in the meantime (ledger red in `Ferrosa/Cql/Batch.lean`).
- [ ] T4 (c) interactive txn: concurrent write to a read row between SELECT and COMMIT -> COMMIT
      refused, nothing applied; disjoint concurrent write -> COMMIT succeeds. **NOT DONE**
      (finding 4; the remaining blocker).
- [ ] T5 LET over bigint accepted; LET int RMW value reads back as old+1 after COMMIT ack.
      **NOT DONE** (finding 5; `resolve_bound_operands` matches `CqlValue::Int` only).
- [x] T6 cql.md Batch CAS section matches behaviour. Rewritten: it now says Batch CAS is not
      implemented and that a conditional BATCH is refused, and it points at the Lean contract.
- [x] T7 (added during the cycle) a BATCH at serial consistency is refused by name rather than
      taking the Accord single-statement path, which would have applied only its first member.
      `..._a_batch_at_serial_consistency_is_refused_by_name`; watched RED first (the old verdict
      was "LWT routing to Accord is not yet implemented").

## Implementation Notes

Branch `fix/cql-batch-if-fail-loud` off `origin/main` (2e9534aba).

**Root cause of the two silent findings.** One batch, two code paths. `handle_batch` decoded the
members and then routed each through `router::route` on its own, discarding every result and
answering `encode_void()`; it never reached `route_batch`. So the conditional refusal at
`router.rs::route_batch` was unreachable from the opcode path, and the `[byte] batch_type` was
bound to `_batch_type` and dropped — which is why a LOGGED batch was not atomic. The text form was
already correct, so the bug was never in the batch semantics, only in which function the wire
decoder called.

**Fix.** `handle_batch` builds one `ast::BatchStatement` and routes `Statement::Batch`; the type
byte goes through `batch_type_from_wire`, which refuses an unknown value instead of defaulting to
LOGGED (a silent downgrade is what let the byte be ignored). The Accord arm in `route()` refuses a
`Statement::Batch` by name before the coordinator-wiring check: `route_lwt_via_accord` materializes
one mutation, so a batch reaching it would apply only its first member — part of the batch, on a
linearizable path.

**What is deliberately NOT fixed.** Findings 4 and 5, and Batch CAS. Each is a red ledger item in
`specs/lean4/Ferrosa/Cql/Batch.lean` with the theorem that exhibits it, so none can be closed by
deleting a comment. Finding 4 is still the Trust Center blocker.

**Gates run locally:** `cargo fmt --check`; `cargo clippy -p ferrosa-cql --all-targets
--all-features -- -D warnings`; `cargo test -p ferrosa-cql` (1348 passed, 0 failed) and
`-p ferrosa-cql --features test-util`; `RUSTDOCFLAGS="-D warnings" cargo doc -p ferrosa-cql
--no-deps --all-features`; `scripts/guard-no-memory-public.sh`; `lake build` in `specs/lean4`
(103 jobs) and `lake env lean --run Ferrosa/Ledgers.lean` ("registry OK — 27 ledgers").

## Repro source

`specs/todo/repro/cql-conditional-multi-row-probe/`: `start-node.sh <1|2|3>` starts one node of
the throwaway cluster (data beside the script); `cargo run -- 127.0.0.1:19650` runs every case,
`cargo run -- 127.0.0.1:19650 lwt` runs M and N. The probe refuses ports 9042 and 19044 (live
nodes on the dev Mac). Not committed: this file and the repro dir sit untracked in the ferrosa
working tree for the owner to place. Cases: A/B (text batch),
C0/C/D/E (opcode batch), F/G (txn block IF), H (SERIAL read), I/K (lost update), J (control),
L (LET bigint), M (single-row LWT control), N (LET int).
