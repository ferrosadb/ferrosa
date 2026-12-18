-- Copyright (C) 2026, Ferrosa, Inc.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     https://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

/-
  What is not proved, and which kind of not-proved it is
  ======================================================

  A ledger entry that says a property is not proved is one word for several situations, and only the
  first is a defect: no code path at all, a requirement no implementation can meet as written, a
  missing proof of behaviour that may well be right, a claim that needs measurement rather than a
  theorem, a third-party protocol's decision, a design nobody has settled yet, and a claim that has
  since been discharged. The classification is machine-checked rather than asserted: a row names an
  exact ledger item instead of describing one, every row's item exists and is red, every red item of
  every registered ledger is named by exactly one row, and each area's row count equals its red count,
  so the totals agree as a consequence rather than a coincidence. The area ledgers are enumerated once,
  in `areas`, and that single list is both what prints and what `ledgerTotal` sums, so a ledger cannot
  print without being counted or be counted without printing. Rows that were red when written and are
  discharged now are kept in `discharged` rather than deleted, because deleting a row is how a count
  stays balanced while the bookkeeping goes wrong.
-/
import Ferrosa.Ledger
import Ferrosa.Commons.Hll
import Ferrosa.Testing.Jepsen
import Ferrosa.Testing.JepsenModels
import Ferrosa.Testing.Histories
import Ferrosa.Testing.Guarantees
import Ferrosa.Unsafe.Invariants
import Ferrosa.Cdc.Subscribe
import Ferrosa.Flight.Subscribe
import Ferrosa.Broken
import Ferrosa.Cql.AggregateObligations
import Ferrosa.Cql.Subscribe
import Ferrosa.Cql.Batch
import Ferrosa.Storage.Recovery
import Ferrosa.Storage.Tombstone
import Ferrosa.Storage.Format
import Ferrosa.Storage.CommitLogFrame
import Ferrosa.Storage.ObjectFormat
import Ferrosa.Sql.Semantics
import Ferrosa.Bolt.Session
import Ferrosa.Sparql.Semantics
import Ferrosa.Sql.Index
import Ferrosa.Sql.Txn
import Ferrosa.Sql.AutocommitRetry
import Ferrosa.Sql.ScanStarvation
import Ferrosa.Sql.ReadyzVerdict
import Ferrosa.Sql.NumericCompare
import Ferrosa.Storage.Mvcc
import Ferrosa.Storage.Streaming
import Ferrosa.Ownership.Obligations
import Ferrosa.Streaming.Audit
import Ferrosa.Sql.Consistency
import Ferrosa.Raft.Obligations
import Ferrosa.SystemTables.Projection
import Ferrosa.Codec.Audit

namespace Ferrosa.Unimplemented

open Ferrosa.Ledger

set_option maxRecDepth 8000

/-! ## The registry: every area ledger, named once

`Area` pairs a module key with its ledger and the function that prints it, so one entry carries both what is counted and what appears in the output. `areas` is the only enumeration of the area ledgers: `printAllLedgers` walks it and `ledgerTotal` sums it, so the printed set and the counted set cannot drift apart. `Ferrosa/Cql/AggregateObligations.lean` predates the shared ledger types and carries its own copy, so `cqlAggregateLedger` maps it into the common shape and that module counts like every other area.
-/

/-- One area ledger: its module key, the ledger itself, and how to print it. -/
structure Area where
  /-- Module key, matching the file path under `Ferrosa/` (`Ferrosa.Storage.Mvcc`). -/
  key : String
  ledger : List SpecItem
  print : IO Unit

/-- `Ferrosa/Cql/AggregateObligations.lean` predates the shared ledger types and carries its own
    copy of `Status`/`SpecItem`; this maps its ledger into the shared type so it is counted with
    everything else rather than summed as a literal. -/
def cqlAggregateLedger : List SpecItem :=
  Ferrosa.Cql.AggregateObligations.ledger.map fun i =>
    match i.status with
    | .met p => ⟨i.name, .met p⟩
    | .failing why wit => ⟨i.name, .failing why wit⟩

/-- The bridge does not change the count: the six the module pins for itself are the six counted
    here. -/
theorem cql_aggregate_bridge_preserves_reds :
    redCount cqlAggregateLedger = Ferrosa.Cql.AggregateObligations.redCount := by decide

/-- Every area ledger in the corpus. This is the only enumeration of them: `printAllLedgers` walks
    it and `ledgerTotal` sums it, so the printed set and the counted set cannot drift apart.
    `Ferrosa/Ledgers.lean` re-scans the source tree and fails the run if a file defining
    `def ledger : List SpecItem` is missing from this list. -/
def areas : List Area := [
  ⟨"Ferrosa.Cql.AggregateObligations", cqlAggregateLedger, Ferrosa.Cql.AggregateObligations.main⟩,
  ⟨"Ferrosa.Storage.Recovery", Ferrosa.Storage.Recovery.ledger, Ferrosa.Storage.Recovery.main⟩,
  ⟨"Ferrosa.Storage.Tombstone", Ferrosa.Storage.Tombstone.ledger, Ferrosa.Storage.Tombstone.main⟩,
  ⟨"Ferrosa.Storage.Format", Ferrosa.Storage.Format.ledger, Ferrosa.Storage.Format.main⟩,
  ⟨"Ferrosa.Storage.CommitLogFrame", Ferrosa.Storage.CommitLogFrame.ledger,
   Ferrosa.Storage.CommitLogFrame.main⟩,
  ⟨"Ferrosa.Storage.ObjectFormat", Ferrosa.Storage.ObjectFormat.ledger,
   Ferrosa.Storage.ObjectFormat.main⟩,
  ⟨"Ferrosa.Sql.Semantics", Ferrosa.Sql.ledger, Ferrosa.Sql.main⟩,
  ⟨"Ferrosa.Bolt.Session", Ferrosa.Bolt.ledger, Ferrosa.Bolt.main⟩,
  ⟨"Ferrosa.Sparql.Semantics", Ferrosa.Sparql.ledger, Ferrosa.Sparql.main⟩,
  ⟨"Ferrosa.Sql.Index", Ferrosa.Sql.Index.ledger, Ferrosa.Sql.Index.main⟩,
  ⟨"Ferrosa.Sql.Txn", Ferrosa.Sql.Txn.ledger, Ferrosa.Sql.Txn.main⟩,
  ⟨"Ferrosa.Sql.AutocommitRetry", Ferrosa.Sql.AutocommitRetry.ledger,
    Ferrosa.Sql.AutocommitRetry.main⟩,
  ⟨"Ferrosa.Sql.ScanStarvation", Ferrosa.Sql.ScanStarvation.ledger,
    Ferrosa.Sql.ScanStarvation.main⟩,
  ⟨"Ferrosa.Sql.ReadyzVerdict", Ferrosa.Sql.ReadyzVerdict.ledger,
    Ferrosa.Sql.ReadyzVerdict.main⟩,
  ⟨"Ferrosa.Sql.NumericCompare", Ferrosa.Sql.NumericCompare.ledger,
    Ferrosa.Sql.NumericCompare.main⟩,
  ⟨"Ferrosa.Storage.Mvcc", Ferrosa.Storage.Mvcc.ledger, Ferrosa.Storage.Mvcc.main⟩,
  ⟨"Ferrosa.Storage.Streaming", Ferrosa.Storage.Streaming.ledger, Ferrosa.Storage.Streaming.main⟩,
  ⟨"Ferrosa.Ownership.Obligations", Ferrosa.Ownership.ledger, Ferrosa.Ownership.main⟩,
  ⟨"Ferrosa.Streaming.Audit", Ferrosa.Streaming.ledger, Ferrosa.Streaming.main⟩,
  ⟨"Ferrosa.Sql.Consistency", Ferrosa.Sql.Consistency.ledger, Ferrosa.Sql.Consistency.main⟩,
  ⟨"Ferrosa.Cdc.Subscribe", Ferrosa.Cdc.ledger, Ferrosa.Cdc.main⟩,
  ⟨"Ferrosa.Cql.Subscribe", Ferrosa.Cql.Subscribe.ledger, Ferrosa.Cql.Subscribe.main⟩,
  ⟨"Ferrosa.Cql.Batch", Ferrosa.Cql.Batch.ledger, Ferrosa.Cql.Batch.main⟩,
  ⟨"Ferrosa.Flight.Subscribe", Ferrosa.Flight.ledger, Ferrosa.Flight.main⟩,
  ⟨"Ferrosa.Commons.Hll", Ferrosa.Commons.Hll.ledger, Ferrosa.Commons.Hll.main⟩,
  ⟨"Ferrosa.Testing.Jepsen", Ferrosa.Testing.Jepsen.ledger, Ferrosa.Testing.Jepsen.main⟩,
  ⟨"Ferrosa.Testing.JepsenModels", Ferrosa.Testing.Models.ledger, Ferrosa.Testing.Models.main⟩,
  ⟨"Ferrosa.Testing.Histories", Ferrosa.Testing.Histories.ledger, Ferrosa.Testing.Histories.main⟩,
  ⟨"Ferrosa.Testing.Guarantees", Ferrosa.Testing.Guarantees.ledger, Ferrosa.Testing.Guarantees.main⟩,
  ⟨"Ferrosa.Unsafe.Invariants", Ferrosa.Unsafe.ledger, Ferrosa.Unsafe.main⟩,
  ⟨"Ferrosa.Raft.Obligations", Ferrosa.Raft.ledger, Ferrosa.Raft.main⟩,
  ⟨"Ferrosa.SystemTables.Projection", Ferrosa.SystemTables.ledger, Ferrosa.SystemTables.main⟩,
  ⟨"Ferrosa.Codec.Audit", Ferrosa.Codec.ledger, Ferrosa.Codec.main⟩
]

/-- Look up an area ledger by module key. -/
def findLedger : List Area → String → Option (List SpecItem)
  | [], _ => none
  | a :: rest, k => if a.key = k then some a.ledger else findLedger rest k

def ledgerOf (k : String) : Option (List SpecItem) := findLedger areas k

/-- A `find?` result is a list element: the registry cannot answer with a ledger it does not hold. -/
theorem findLedger_mem : ∀ (as : List Area) (k : String) (l : List SpecItem),
    findLedger as k = some l → ∃ a ∈ as, a.key = k ∧ a.ledger = l := by
  intro as
  induction as with
  | nil =>
    intro k l h
    simp [findLedger] at h
  | cons a rest ih =>
    intro k l h
    by_cases hk : a.key = k
    · simp [findLedger, hk, Option.some.injEq] at h
      exact ⟨a, List.mem_cons_self .., hk, h⟩
    · simp [findLedger, hk] at h
      obtain ⟨b, hb, hbk, hbl⟩ := ih k l h
      exact ⟨b, List.mem_cons_of_mem a hb, hbk, hbl⟩

/-- Registering one ledger twice would double-count it, so the registry is a set of keys. -/
theorem area_keys_are_distinct : (areas.map (·.key)).Nodup := by decide

/-- Pinned so that dropping a ledger with no reds — which the total cannot see — is still a build
    failure rather than a quietly smaller registry. -/
theorem registered_ledger_count : areas.length = 33 := by decide

/-! ## The total, derived

`ledgerTotal` is the sum of the registered ledgers' red counts and contains no literal term, so there is nothing for it to fall out of step with and `ledgerTotal_is_the_registry_sum` records only its definition. The pin at one hundred and thirty-one guards the opposite failure: dropping a whole ledger from `areas` shrinks the total without changing any local count. `ledgerTotal_pinned` makes that a build failure rather than a quieter number.
-/

/-- The number of red items across the corpus: the sum of the registered ledgers' `redCount`.
    There is no literal term here. -/
def ledgerTotal : Nat := (areas.map fun a => redCount a.ledger).sum

/-- The corpus total is by definition the sum of the registered ledgers' red counts; there is no
    literal term anywhere that could fall out of step with the ledgers it counts. -/
theorem ledgerTotal_is_the_registry_sum :
    ledgerTotal = (areas.map fun a => redCount a.ledger).sum := rfl

/-- Pinned so that removing a ledger from the registry — the drift that has recurred here — is a
    build failure rather than a silently smaller total. One hundred and twenty-seven. Among the
    changes that moved it: the raft surface audit added three reds without adding an area, the
    startup and replay audit added three, partial application two, the grant projection one,
    `6c270518` closed one, the projection layer added seven, the quarantine design added six, the
    memory-discipline audit added an area of thirty-six items with fourteen reds, removing the
    SSTable reader's vector-returning scan closed one, and the v2 commit-log design added two (its
    codec and its quarantine action). The engine's quarantine action is built and pinned by tests,
    which closed one of those two. -/
theorem ledgerTotal_pinned : ledgerTotal = 131 := by decide

/-- Print every registered ledger, with the header its area module prints. -/
def printAllLedgers : IO Unit := do
  for a in areas do
    a.print
    IO.println ""

/-! ## The classification rows

`Item` says an obligation has no code path at all, and `Other` says it is one of the other kinds of not-proved with `why` naming which — a requirement no implementation can meet, a missing proof of behaviour that may well be right, a claim needing measurement, inherited protocol behaviour, an undecided design, or an item since closed. Both lists name an exact `SpecItem.name` rather than describing one, so a renamed item breaks the build instead of silently unmatching. What the rows claim is then checked against the registered ledgers rather than asserted here.
-/

/-- Absent: no code path, no format field, no plan node. -/
structure Item where
  area : String
  what : String
  /-- Module key of the area ledger this row classifies. -/
  ledger : String
  /-- The exact `SpecItem.name` in that ledger. -/
  item : String

def unimplemented : List Item := [
  ⟨"CQL BATCH", "Batch CAS over several partitions or tables applies atomically through Accord",
   "Ferrosa.Cql.Batch",
   "Batch CAS over several partitions or tables applies atomically through Accord"⟩,
  ⟨"CQL BATCH", "a conditional statement inside a BEGIN TRANSACTION block aborts the block",
   "Ferrosa.Cql.Batch",
   "a conditional statement inside a BEGIN TRANSACTION block aborts the block"⟩,
  ⟨"CQL aggregate", "COUNT(DISTINCT) merges across shards",
   "Ferrosa.Cql.AggregateObligations", "COUNT(DISTINCT) merges across shards"⟩,
  ⟨"CQL aggregate", "COUNT(ESTIMATE_DISTINCT) has a relative error bound",
   "Ferrosa.Cql.AggregateObligations", "COUNT(ESTIMATE_DISTINCT) has a relative error bound"⟩,
  ⟨"CQL aggregate", "COUNT(ESTIMATE_DISTINCT) merges across shards",
   "Ferrosa.Cql.AggregateObligations", "COUNT(ESTIMATE_DISTINCT) merges across shards"⟩,
  ⟨"CQL aggregate", "the CQL surface accepts COUNT(DISTINCT c)",
   "Ferrosa.Cql.AggregateObligations", "CQL surface accepts COUNT(DISTINCT c)"⟩,
  ⟨"CQL aggregate", "the CQL surface accepts COUNT(ESTIMATE_DISTINCT c)",
   "Ferrosa.Cql.AggregateObligations", "CQL surface accepts COUNT(ESTIMATE_DISTINCT c)"⟩,
  ⟨"Recovery", "a corrupted payload is detected",
   "Ferrosa.Storage.Recovery", "a corrupted payload is detected"⟩,
  ⟨"Recovery", "corruption is quarantined, never deleted",
   "Ferrosa.Storage.Recovery", "corruption is quarantined, never deleted"⟩,
  ⟨"Tombstone", "gc_grace is enforced against that precondition",
   "Ferrosa.Storage.Tombstone", "the purge path checks the grace window and propagation before removing a tombstone"⟩,
  ⟨"fnf", "a flush can resume at the last verified record",
   "Ferrosa.Storage.Format", "a flush can resume at the last verified record"⟩,
  ⟨"fnf", "a table can be exported to BTI for Cassandra by compaction",
   "Ferrosa.Storage.Format", "a table can be exported to BTI for Cassandra by compaction"⟩,
  ⟨"commit log v2", "the Rust codec is the codec proved in CommitLogFrame",
   "Ferrosa.Storage.CommitLogFrame", "code: the Rust codec is the codec proved here"⟩,
  ⟨"fnf object storage", "a partition larger than one frame is stored as a chain of bounded frames",
   "Ferrosa.Storage.ObjectFormat",
   "a partition larger than one frame is stored as a chain of bounded frames"⟩,
  ⟨"fnf object storage", "every manifest version is signed, names its predecessor, and is anchored outside the bucket",
   "Ferrosa.Storage.ObjectFormat",
   "every manifest version is signed, names its predecessor, and is anchored outside the bucket"⟩,
  ⟨"fnf object storage", "the index under construction is durable before each part is shipped",
   "Ferrosa.Storage.ObjectFormat",
   "the index under construction is durable before each part is shipped"⟩,
  ⟨"fnf object storage", "the wrapped file key is durable before the first encrypted unit",
   "Ferrosa.Storage.ObjectFormat",
   "the wrapped file key is durable before the first encrypted unit"⟩,
  ⟨"fnf object storage", "fnf components are read by range through a chunk directory",
   "Ferrosa.Storage.ObjectFormat", "fnf components are read by range through a chunk directory"⟩,
  ⟨"fnf object storage", "an object may be as large as the store accepts",
   "Ferrosa.Storage.ObjectFormat", "an object may be as large as the store accepts"⟩,
  ⟨"fnf object storage", "a scalar secondary index is a component of the file, with locators",
   "Ferrosa.Storage.ObjectFormat",
   "a scalar secondary index is a component of the file, with locators"⟩,
  ⟨"fnf object storage", "SSTable components are encrypted per unit under a customer-held key",
   "Ferrosa.Storage.ObjectFormat",
   "SSTable components are encrypted per unit under a customer-held key"⟩,
  ⟨"fnf object storage",
   "an encrypted unit is bound to its record and ordinal, not only to its offset",
   "Ferrosa.Storage.ObjectFormat",
   "an encrypted unit is bound to its record and ordinal, not only to its offset"⟩,
  ⟨"fnf object storage",
   "every setting that shaped a file is recorded in the file or its manifest entry",
   "Ferrosa.Storage.ObjectFormat",
   "every setting that shaped a file is recorded in the file or its manifest entry"⟩,
  ⟨"SQL", "a multi-statement transaction is atomic",
   "Ferrosa.Sql.Semantics", "a multi-statement transaction is atomic"⟩,
  ⟨"Bolt", "queued result streams are bounded",
   "Ferrosa.Bolt.Session", "queued result streams are bounded"⟩,
  ⟨"Txn", "SERIALIZABLE isolation is available",
   "Ferrosa.Sql.Txn", "SERIALIZABLE isolation is available"⟩,
  ⟨"distinct", "the relative error of the HLL estimate is bounded by 1.04/sqrt(m)",
   "Ferrosa.Commons.Hll", "the relative error is bounded by 1.04/sqrt(m)"⟩,
  ⟨"distinct", "a HyperLogLog estimator backs COUNT(ESTIMATE_DISTINCT)",
   "Ferrosa.Commons.Hll", "a HyperLogLog estimator backs COUNT(ESTIMATE_DISTINCT)"⟩,
  ⟨"Jepsen", "every run's verdict preserves lost, unexpected and recovered as multisets",
   "Ferrosa.Testing.Histories", "every run records lost, unexpected and recovered as multisets, not as a single error count"⟩,
  ⟨"Jepsen", "a run tells a recovered timed-out write from a fabricated value",
   "Ferrosa.Testing.Histories", "every run separates recovered indeterminate writes from fabricated values, and only fabrication refutes"⟩,
  ⟨"Jepsen", "a durability run issues a final read, and a failed one is a run failure",
   "Ferrosa.Testing.Histories", "every durability run issues a final read after healing, and a final read that fails is a run failure, not a verdict"⟩,
  ⟨"Unsafe", "every unsafe site is discharged by a Kani harness rather than by review",
   "Ferrosa.Unsafe.Invariants", "every `unsafe` site in `docs/unsafe-ledger.md` is discharged by a Kani harness, not by review"⟩,
  ⟨"Unsafe", "the truncation contract is enforced in the safe rename and GC paths",
   "Ferrosa.Unsafe.Invariants", "the truncation contract is enforced in the safe rename/GC paths, where it can be proved"⟩,
  ⟨"Unsafe", "there is a machine-checked route to proving unsafe code, rather than a documented one",
   "Ferrosa.Unsafe.Invariants", "the Aeneas/separation-logic route to proving `unsafe` is not available yet"⟩,
  ⟨"Jepsen", "the set model is ported, including its multi-value reads",
   "Ferrosa.Testing.JepsenModels", "the set model is ported, including its multi-value reads"⟩,
  ⟨"Jepsen", "the set-full and unique-ids models are ported",
   "Ferrosa.Testing.JepsenModels", "the set-full and unique-ids models are ported"⟩,
  ⟨"Jepsen", "the generators, nemeses and stats assertions are ported",
   "Ferrosa.Testing.JepsenModels", "Jepsen's generators, nemeses and stats assertions are ported"⟩,
  ⟨"Jepsen", "the suite asserts strict serializability for multi-key transactions",
   "Ferrosa.Testing.Jepsen", "the Jepsen suite asserts strict serializability for multi-key transactions"⟩,
  ⟨"Jepsen", "the checker runs Elle with read-only transactions in the graph",
   "Ferrosa.Testing.Jepsen", "the checker runs Elle with read-only transactions in the graph"⟩,
  ⟨"MVCC", "versions are stored in the fnf record",
   "Ferrosa.Storage.Mvcc", "versions are stored in the fnf record so the probe stays constant"⟩,
  ⟨"MVCC", "compaction carries the spill pointer forward",
   "Ferrosa.Storage.Mvcc", "compaction carries the spill pointer forward"⟩,
  ⟨"Streaming", "buffer memory is one shared pool sized by a shared_memory setting",
   "Ferrosa.Storage.Streaming", "buffer memory is one shared pool sized by a shared_memory setting"⟩,
  ⟨"Consistency", "the write path captures a transaction's read set and validates it before committing",
   "Ferrosa.Sql.Consistency", "the write path captures a transaction's read set and validates it before committing"⟩,
  ⟨"MVCC", "the read path records a predicate lock for every row it reads",
   "Ferrosa.Storage.Mvcc", "the write path records a predicate lock for every read it takes"⟩,
  ⟨"SUBSCRIBE", "the gap signal carries the position to replay from",
   "Ferrosa.Cdc.Subscribe", "the wire gap signal carries the position to replay from"⟩,
  ⟨"SUBSCRIBE", "a cancelled subscription reports its final cursor",
   "Ferrosa.Cdc.Subscribe", "a cancelled subscription reports its final cursor"⟩,
  ⟨"SUBSCRIBE", "the Flight surface can plan and serve a stream ticket",
   "Ferrosa.Flight.Subscribe", "plan.rs can produce a stream ticket"⟩,
  ⟨"SUBSCRIBE", "each consumer's unacknowledged messages are queued on disk and truncated by acknowledgement",
   "Ferrosa.Cdc.Subscribe", "a slow consumer's overflow spills to disk instead of being dropped"⟩,
  ⟨"SUBSCRIBE", "a proportional controller drives the fair share",
   "Ferrosa.Cdc.Subscribe", "the fair share is driven by a proportional controller"⟩,
  ⟨"MVCC", "an asynchronous vacuum decrements reference counts after each commit",
   "Ferrosa.Storage.Mvcc", "vacuum runs asynchronously after the committing transaction completes, off the write path"⟩,
  ⟨"Tombstone", "the purge path cannot resurrect a deleted row",
   "Ferrosa.Storage.Tombstone", "deleted data cannot be resurrected"⟩,
  ⟨"Streaming", "a spill reserves disk space before it writes, instead of discovering ENOSPC inside the merge",
   "Ferrosa.Streaming.Audit", "a spill reserves disk space before it writes"⟩,
  ⟨"Streaming", "a node admits memory-bearing work through one permit rather than one per surface",
   "Ferrosa.Streaming.Audit", "a node admits memory-bearing work through one permit"⟩,
  ⟨"Streaming", "spill directories an earlier process left behind are reconciled at startup",
   "Ferrosa.Streaming.Audit", "orphaned spill directories are reconciled at startup"⟩,
  ⟨"Streaming", "spill files are written to a filesystem the node knows is not memory-backed",
   "Ferrosa.Streaming.Audit", "spill files land on a filesystem that is not memory"⟩,
  ⟨"Streaming", "a PITR rewrap exists as a transform that publishes a new version atomically",
   "Ferrosa.Streaming.Audit", "a PITR rewrap publishes a new version atomically"⟩
]

/-- Everything the ledgers list that is neither broken nor absent. -/
structure Other where
  area : String
  what : String
  why : String
  /-- Module key of the area ledger this row classifies. -/
  ledger : String
  /-- The exact `SpecItem.name` in that ledger. -/
  item : String

def nonDefects : List Other := [
  ⟨"Tombstone", "the merge is order-independent",
   "proof: only the colliding cases are checked, not the general statement",
   "Ferrosa.Storage.Tombstone", "the merge is order-independent"⟩,
  ⟨"Autocommit retry", "the model's `afterLosses` is the Rust `note_contender`",
   "refinement: the Rust growth rule is pinned by its own tests, not by a proof against this model",
   "Ferrosa.Sql.AutocommitRetry", "the model's `afterLosses` is the Rust `note_contender`"⟩,
  ⟨"Scan starvation", "the model's `starved` is the Rust `ScanAdmission::starved_rather_than_wedged`",
   "refinement: the Rust threshold is pinned by its own test, not by a proof against this model",
   "Ferrosa.Sql.ScanStarvation", "the model's `starved` is the Rust `ScanAdmission::starved_rather_than_wedged`"⟩,
  ⟨"Numeric compare", "the model's `cmpOperand` is the Rust `Value::sql_cmp`",
   "refinement: the Rust float arm decomposes an f64 into mantissa * 2^exp, a representation this model does not carry",
   "Ferrosa.Sql.NumericCompare", "the model's `cmpOperand` is the Rust `Value::sql_cmp`"⟩,
  ⟨"Readyz verdict", "the model's `policyFor` is the readiness loop's behaviour",
   "refinement: the readiness loop is shell, pinned by a python test that runs it against a stubbed /readyz",
   "Ferrosa.Sql.ReadyzVerdict", "the model's `policyFor` is the readiness loop's behaviour"⟩,
  ⟨"fnf", "record CRCs cost less than 5% of point-read p99",
   "measurement: needs the harness, not a theorem",
   "Ferrosa.Storage.Format", "record CRCs cost less than 5% of point-read p99"⟩,
  ⟨"fnf object storage", "a cold point read issues at most two requests against the data component",
   "measurement: needs a real object store, not a theorem",
   "Ferrosa.Storage.ObjectFormat",
   "a cold point read issues at most two requests against the data component"⟩,
  ⟨"Bolt", "replies can be paired to messages by index",
   "inherited: Bolt pairs them by arrival, and a FAILURE carries no statement identity",
   "Ferrosa.Bolt.Session", "replies can be paired to messages by index"⟩,
  ⟨"Bolt", "a failure is attributable to a statement",
   "inherited: the protocol has nowhere to put the identity",
   "Ferrosa.Bolt.Session", "a failure is attributable to a statement"⟩,
  ⟨"SPARQL", "OPTIONAL scoping is specified",
   "undecided: no representation in the plan types yet",
   "Ferrosa.Sparql.Semantics", "OPTIONAL scoping is specified"⟩,
  ⟨"CQL aggregate", "COUNT(DISTINCT) is O(1) in memory",
   "closed: count.rs implements DistinctExact with a disk-backed slot table, 19/19 tests",
   "Ferrosa.Cql.AggregateObligations", "COUNT(DISTINCT) is O(1) in memory"⟩,
  ⟨"MVCC", "a snapshot lookup stops at the first file holding the key",
   "requirement: refuted — the newest file's version may be invisible to the snapshot, so every file holding a version must be consulted; one probe per SSTable in the view is the real bound, and that is what is proved",
   "Ferrosa.Storage.Mvcc", "a snapshot lookup can stop at the first file holding the key"⟩,
  ⟨"Raft", "the staged copy leaves no trace until it publishes",
   "requirement: the staged copy clones the metadata but shares the schema, engine and system-writer handles, so the physical transition is visible before publication; what sharing keeps is that the metadata and the published index move together (`Raft.metadata_published_with_index`)",
   "Ferrosa.Raft.Obligations", "the staged copy leaves no trace until it publishes"⟩
]

/-! ## Rows that are discharged now

Six rows classify items that are met now. In some the ledger absorbed the claim. In others the code
was fixed, or built, after the claim was written into the ledger. They are kept, not deleted —
deleting a row is how the count stayed balanced while the bookkeeping went wrong — and each one is
required to name a real ledger item whose status is `.met`. They are not part of the classification:
`nothing_discharged_is_still_classified` keeps the two lists apart.
-/

/-- A row that was red when it was written and is discharged now: either the ledger absorbed the
claim, or the code was fixed and the claim was written into the ledger afterwards. `why` carries the
regression witness's name in the second case. -/
structure Discharged where
  area : String
  what : String
  why : String
  /-- Module key of the area ledger that now proves it. -/
  ledger : String
  /-- The exact `SpecItem.name` of the discharging entry. -/
  item : String

def discharged : List Discharged := [
  ⟨"Recovery", "an acknowledged write survives a crash",
   "discharged: the ledger states the narrower claim — every mode except the operator-opted-in periodic one — and proves it with `Recovery.the_ack_guarantee_is_a_configuration_not_a_law`, which is this row's requirement",
   "Ferrosa.Storage.Recovery", "an acknowledged write survives a crash under every mode except periodic, which the operator opts into"⟩,
  ⟨"Index", "a range lookup on an indexed column is constant in nodes",
   "discharged: the claim was narrowed to one round trip per node, which is what a BTree costs, and `Sql.Index.scatter_gather_is_the_accepted_shape` proves that narrower claim; the O(1) version was never implementable",
   "Ferrosa.Sql.Index", "a range lookup on an indexed column costs one round trip per node, which is accepted"⟩,
  ⟨"Jepsen", "a multi-DC run with local reads treats a semantics consequence as a failure",
   "discharged: `ferrosa-jepsen/src/checker/profile.rs` classifies a run that declares a cross-datacenter read as not tested rather than failed (`cross_datacenter_read_defeats_the_overlap`), a report with any not-tested run is not all-passed, and a profile declaration that does not parse is refused before the run (`a_value_that_does_not_parse_is_refused`) instead of falling back to QUORUM/QUORUM",
   "Ferrosa.Testing.Jepsen", "a multi-DC run under LOCAL_QUORUM or DC_QUORUM must expect strict-serializability violations after a failover"⟩,
  ⟨"Raft", "an entry is published only when its ordered system-table write landed",
   "discharged by 6c270518: `flush_pending_system_writes` now returns its error (state_machine.rs:2171-2199) into the latch, so the entry does not publish, and `Raft.sysfail_blocks_publication` is the trace the old disproof used, ending with nothing published. The pre-fix shape is kept as `Raft.sysfail_publishes_without_row`; what the fix does not settle is the physical effects that land before the flush and replay idempotency, which are `Ferrosa.Raft.Partial`'s obligations",
   "Ferrosa.Raft.Obligations", "an entry is published only when its ordered system-table write landed"⟩,
  ⟨"Raft", "a published grant projection carries the complete permission set",
   "regression witness for 1a89858a: `Raft.the_persisted_delta_contradicts_the_live_cell` records the shape the fix removed, where Grant persisted `entry.clone()` (the delta) and Revoke persisted a whole-resource tombstone while the state machine kept the union and the remainder, so a restart changed a role's authorization answers with nothing logged and nothing failing. The fix's own tests assert only the post-state, which is why the pre-fix shape is recorded here",
   "Ferrosa.Raft.Obligations", "a published grant projection carries the complete permission set"⟩,
  ⟨"commit log v2", "the engine quarantines a failed section instead of stopping",
   "discharged: the v2 reader is built. `SegmentReader::quarantine` (ferrosa-storage/src/commitlog/reader/v2.rs) copies a failed run byte for byte to `quarantine_path`, writes a report, counts it in `ferrosa_commitlog_quarantined_sections_total` and `_bytes_total`, and replay goes on. Engine startup replays through `open_and_replay_streaming_with_rejections`. The tests `the_engine_quarantines_a_failed_section_instead_of_stopping` and `v2_quarantine_keeps_every_byte` (ferrosa-storage/src/commitlog/v2_integration_tests.rs) pin it: the damaged section is not applied, the later sections replay, the segment is kept, and the quarantine file holds every byte of the run. `CommitLogFrame.the_engine_quarantines_a_failed_section_instead_of_stopping` records that shape",
   "Ferrosa.Storage.CommitLogFrame", "code: the engine quarantines a failed section instead of stopping"⟩
]

/-! ## The checks

`rows` is the concatenation of the broken, unimplemented and non-defect classifications, and every theorem under this heading is a statement about that list. `resolves` answers whether a `(ledger, item)` pair names a real item satisfying a predicate, and `resolves_spec` turns a `true` into a witness in the registry so a failure names the row rather than returning a boolean. The three directions are `every_classified_row_is_red`, `every_red_is_classified_exactly_once` and `per_area_counts`: nothing classifies a met item, no red goes unclassified, and no area's row count disagrees with its red count.
-/

/-- The (ledger, item) pairs the classification claims to cover. -/
def rows : List (String × String) :=
  (Ferrosa.Broken.broken.map fun i => (i.ledger, i.item))
    ++ (unimplemented.map fun i => (i.ledger, i.item))
    ++ (nonDefects.map fun o => (o.ledger, o.item))

/-- `r` names an item of ledger `r.1` that satisfies `p`. -/
def resolves (p : SpecItem → Bool) (r : String × String) : Bool :=
  match ledgerOf r.1 with
  | none => false
  | some l => (l.filter p).any fun i => i.name == r.2

/-- A `resolves` hit is a real row of a real registered ledger — the witness form of the same
    fact, so a failure names the item instead of a boolean. -/
theorem resolves_spec (p : SpecItem → Bool) (r : String × String) (h : resolves p r = true) :
    ∃ a ∈ areas, a.key = r.1 ∧ ∃ i ∈ a.ledger, p i = true ∧ i.name = r.2 := by
  unfold resolves at h
  split at h
  · simp at h
  · rename_i l hl
    obtain ⟨a, ha, hk, hlk⟩ := findLedger_mem areas r.1 l hl
    rw [List.any_eq_true] at h
    obtain ⟨i, hi, hbeq⟩ := h
    obtain ⟨hi, hp⟩ := List.mem_filter.mp hi
    exact ⟨a, ha, hk, i, by rw [hlk]; exact hi, hp, beq_iff_eq.mp hbeq⟩

/-- **(a)** Every classification row names a ledger item, and that item is red. A row that names
    a discharged item, a renamed one, or a ledger that is not registered fails here. -/
theorem every_classified_row_is_red : rows.all (resolves isRed) = true := by decide

/-- **(a)**, in witness form. -/
theorem every_row_names_a_red_item (r : String × String) (h : r ∈ rows) :
    ∃ a ∈ areas, a.key = r.1 ∧ ∃ i ∈ a.ledger, isRed i = true ∧ i.name = r.2 :=
  resolves_spec isRed r (List.all_eq_true.mp every_classified_row_is_red r h)

/-- **(b)** Every red item of every registered ledger is named by exactly one row: no red is
    unclassified, and none is classified twice. Structural over both lists — the registry is
    discharged by case split, and within an area the obligation is a fold over that ledger's own
    red items, each named by its `SpecItem.name`. Adding, removing or renaming a red item changes
    the obligation at a named position instead of shrinking an opaque count. -/
theorem every_red_is_classified_exactly_once (a : Area) (ha : a ∈ areas) :
    (a.ledger.filter isRed).all (fun i => rows.count (a.key, i.name) == 1) = true := by
  obtain ⟨k, l, p⟩ := a
  simp only [areas, List.mem_cons, List.not_mem_nil, or_false] at ha
  rcases ha with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩
  all_goals decide

/-- **(c)** Each area's rows number exactly that area's reds. -/
theorem per_area_counts (a : Area) (ha : a ∈ areas) :
    (rows.filter fun r => r.1 == a.key).length = redCount a.ledger := by
  obtain ⟨k, l, p⟩ := a
  simp only [areas, List.mem_cons, List.not_mem_nil, or_false] at ha
  rcases ha with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩
  all_goals decide

/-- The pairs the discharged rows name: not part of the classification, but still checked. -/
def dischargedRows : List (String × String) := discharged.map fun d => (d.ledger, d.item)

/-- A discharged row still names a real ledger item, so a row cannot rot into a dangling string. -/
theorem every_discharged_row_names_an_item : dischargedRows.all (resolves isMet) = true := by decide

/-- …and the item it names is `.met`: a row that names a *red* item is in the wrong list, and one
    that names nothing at all fails above. -/
theorem discharged_rows_name_met_items (r : String × String) (h : r ∈ dischargedRows) :
    ∃ a ∈ areas, a.key = r.1 ∧ ∃ i ∈ a.ledger, isMet i = true ∧ i.name = r.2 :=
  resolves_spec isMet r (List.all_eq_true.mp every_discharged_row_names_an_item r h)

/-- A discharged row is not also a classification row, so the partition cannot hide a red here. -/
theorem nothing_discharged_is_still_classified :
    (dischargedRows.filter fun r => rows.contains r).length = 0 := by decide

/-- The totals agree, which is now a consequence of (a), (b) and (c) rather than a coincidence. -/
theorem rows_are_the_ledger_reds : rows.length = ledgerTotal := by decide

/-! ## The pinned counts

Three counts are pinned because each is somewhere the bookkeeping could drift silently: the items with no code path at all, the entries that are not defects, and the comparison of live defects in `Ferrosa/Broken.lean` against everything else. `every_ledger_item_is_classified` closes the loop, making the three list lengths sum to `ledgerTotal` so the partition and the total cannot disagree. The last of the three is the one that has moved: live defects outnumber the rest only since the memory specs added their reds.
-/

/-- **Every red item in every ledger appears here or in `Broken.broken`, exactly once.** -/
theorem every_ledger_item_is_classified :
    Ferrosa.Broken.broken.length + unimplemented.length + nonDefects.length = ledgerTotal := by
  native_decide

/-- Fifty-six items have no code path yet, and the count is pinned so a row cannot disappear
    between commits without this failing. The local-read Jepsen row left for `discharged`; the
    Jepsen-evidence spec added three (the indeterminate split, the final read, and Elle's exit
    code), packet JE-2 closed the exit-code row, and the memory-discipline audit added five:
    no spill admission, no node-wide permit, no orphan reconciliation for the engine roots, no
    check that the spill medium is not memory, and no PITR rewrap to hold to the transform rule.
    The BATCH contract added two: Accord-backed Batch CAS, and a condition inside a
    `BEGIN TRANSACTION` block. Both are now REFUSED loudly — the reds record that the feature the
    documentation promises is absent, not that a client can be misled by it. The object-storage
    design for `fnf` added six: the ranged reader, the upload path for objects past 78 GiB, index
    components with locators, per-unit encryption, the binding of an encrypted unit to its record,
    and settings recorded in the file. Its design review added four: a partition as a chain of
    frames, a signed and anchored manifest, a durable index checkpoint before each shipped part, and the file key durable before
    the data. The v2 commit-log design added two: its Rust codec and the engine's quarantine
    action. The quarantine action is built now, and its row moved to `discharged`. -/
theorem unimplemented_has_the_right_length : unimplemented.length = 56 := by native_decide

/-- Ten: two rows were discharged into the ledger itself (see `discharged`), one new
    row records the refuted constant-probe claim in the MVCC ledger, one records the staging
    requirement the staged apply does not meet, and one records that the autocommit retry
    budget's growth rule is pinned by tests rather than by a refinement proof. -/
theorem thirteen_are_not_defects : nonDefects.length = 13 := by native_decide

/-- **Live defects now outnumber everything else.**  Sixty-two reds against nine requirements,
    proofs, measurements, inherited protocol behaviour and closures. This theorem had the opposite
    direction until the memory specs found three more: the closer the specs get to the code, the
    more of it turns out to be shipping something that is not true. The raft surface audit added
    three, all of them a durable effect that did not happen while publication advanced, the
    system-table projection layer added seven, and the memory-discipline audit added nine. -/
theorem live_defects_outnumber_the_rest : nonDefects.length < Ferrosa.Broken.broken.length := by
  native_decide

def main : IO Unit := do
  IO.println s!"unimplemented — no code path yet: {unimplemented.length} items"
  for i in unimplemented do
    IO.println s!"  [{i.area}] {i.what}"
  IO.println ""
  IO.println s!"not defects — requirement, proof, measurement, inherited, undecided, closed: {nonDefects.length}"
  for o in nonDefects do
    IO.println s!"  [{o.area}] {o.what}"
    IO.println s!"      {o.why}"
  IO.println ""
  IO.println s!"discharged — was red here, the ledger now proves it: {discharged.length}"
  for d in discharged do
    IO.println s!"  [{d.area}] {d.what}  ({d.ledger})"
    IO.println s!"      {d.why}"
  IO.println ""
  IO.println s!"red items across the registered ledgers: {ledgerTotal}"
  IO.println s!"classified: {Ferrosa.Broken.broken.length} broken + {unimplemented.length} unimplemented + {nonDefects.length} not defects = {Ferrosa.Broken.broken.length + unimplemented.length + nonDefects.length}"

end Ferrosa.Unimplemented
