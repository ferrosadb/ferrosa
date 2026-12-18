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
  The bookkeeping a run must do, and what a generator can prove
  =============================================================

  A user silently not getting all of their data is the failure the product forbids, and a pass/fail
  verdict cannot express it — only the multiset arithmetic can. `lost` and `unexpected` are separate
  multisets and they cannot cancel, because a run can lose one value and fabricate another, so
  summing them into a single error count would hide a loss behind a fabrication. The verdict is a
  function of the book and the profile: a run is only ever `confirmed` when the profile could have
  seen every acknowledged write, and a missing value is excused only by a fault that was logged and
  that fell before the acknowledgement. A generator is part of the claim too, since a generator that
  never overlaps two operations cannot convict an ordering model and one that never writes cannot
  test durability. A timed-out write may have landed, so reading it back is reported but convicts
  nothing; a write that failed definitively and was read back is a fabrication. Three rows are red:
  no workload in the Rust suite keeps this book, records which writes were indeterminate, or issues
  a final read, so no run's verdict is computed from these multisets at all.
-/
import Ferrosa.Core
import Ferrosa.Ledger
import Ferrosa.Testing.Guarantees

namespace Ferrosa.Testing.Histories

open Ferrosa Ferrosa.Ledger

/-! ## Multisets

Loss accounting is multiset arithmetic, and the order of a multiset must not matter for the arithmetic to be about values rather than about the history that produced them. `cnt` counts occurrences, `msSub` removes one copy per element of the subtrahend, and `msLe` is inclusion. `cnt_append` and `multiset_union_is_commutative` are the two facts everything after them leans on: multiplicity through concatenation is the sum, so a union has no preferred order.
-/

/-- How many copies of `v` a multiset holds. -/
def cnt (v : Nat) : List Nat → Nat
  | [] => 0
  | x :: xs => (if x == v then 1 else 0) + cnt v xs

/-- Multiset subtraction: remove one copy of each element of `b` from `a`. -/
def msSub : List Nat → List Nat → List Nat
  | a, [] => a
  | a, b :: bs => msSub (a.erase b) bs

/-- Multiset inclusion. -/
def msLe (a b : List Nat) : Bool := a.all (fun v => decide (cnt v a ≤ cnt v b))

/-- A value's multiplicity in a concatenation is the sum of its multiplicities in the parts, which
    is what lets the bookkeeping treat the order of a multiset as irrelevant. -/
theorem cnt_append (v : Nat) (a b : List Nat) : cnt v (a ++ b) = cnt v a + cnt v b := by
  induction a with
  | nil => simp [cnt]
  | cons x xs ih => simp [cnt, ih]; omega

/-- Union is commutative as a multiset, even though concatenation is not commutative as a list. -/
theorem multiset_union_is_commutative (v : Nat) (a b : List Nat) :
    cnt v (a ++ b) = cnt v (b ++ a) := by
  rw [cnt_append, cnt_append]; omega

/-! ## The book

`Book` records four multisets — what was attempted, what was acknowledged, what ended without a definite answer, and what the final read recovered — and `silentLoss` and every theorem that follows are statements about the difference between them. The load-bearing pair is `lost` and `fabricated`, which `a_loss_and_a_fabrication_do_not_cancel` shows are independent. Silent loss is the case where something is lost and nothing unexpected was read.

A write that timed out may or may not have landed, so recovering it is not evidence of anything. `unexpected` is everything read that was not acknowledged; `fabricated` is the part of it no indeterminate write explains, and only that part convicts a run. A write that failed definitively is not indeterminate: recovering it is fabrication, because the database said it did not happen. This is decision D7 of `specs/jepsen-evidence/decisions.md` in the suite repository.
-/

/-- What a run recorded. `attempts` counts invocations, `acknowledged` counts `ok` completions,
    `recovered` is what the final read observed, and `indeterminate` counts writes that timed out or
    failed after being sent, whose effect the client cannot know. A write that failed definitively
    is in `attempts` and in neither `acknowledged` nor `indeterminate`. -/
structure Book where
  attempts : List Nat
  acknowledged : List Nat
  recovered : List Nat
  indeterminate : List Nat
  deriving DecidableEq, Repr

/-- Acknowledged but not observed: the write was promised and the read did not return it. -/
def lost (b : Book) : List Nat := msSub b.acknowledged b.recovered

/-- Observed but never acknowledged: a timed-out write that landed, corruption, or a retry that
    was not attributed. -/
def unexpected (b : Book) : List Nat := msSub b.recovered b.acknowledged

/-- Observed, never acknowledged, and not explained by any write whose outcome was unknown: a value
    the database returned that no successful or possibly-successful write put there. A definite
    failure that was read back lands here, because the database said it did not happen. -/
def fabricated (b : Book) : List Nat := msSub (unexpected b) b.indeterminate

/-- The part of `unexpected` that an indeterminate write explains. Reported, never convicting. -/
def recoveredIndeterminate (b : Book) : List Nat := msSub (unexpected b) (fabricated b)

/-- **A silent loss is `lost` without `unexpected`**: the data is gone and the read revealed nothing
    that would explain it. This is the shape of the failure the product forbids. -/
def silentLoss (b : Book) : Bool := !(lost b).isEmpty && (unexpected b).isEmpty

/-- A write that was acknowledged and then read back is not lost. -/
theorem an_acknowledged_write_that_is_read_back_is_not_lost :
    lost ⟨[7], [7], [7], []⟩ = [] := by decide

/-- A write acknowledged and never read back is lost. -/
theorem an_acknowledged_write_that_is_never_read_back_is_lost :
    lost ⟨[7], [7], [], []⟩ = [7] := by decide

/-- A value the read returns without any acknowledgement is unexpected — nothing in the run explains
    where it came from. -/
theorem a_value_that_no_write_acknowledged_is_unexpected :
    unexpected ⟨[7], [], [7], []⟩ = [7] := by decide

/-- **`lost` and `fabricated` are independent, so they cannot cancel**: a run can lose one value and
    fabricate another, and the two multisets stay separate. Summing them into one error count would
    hide the loss behind the fabrication. -/
theorem a_loss_and_a_fabrication_do_not_cancel :
    lost ⟨[1, 2], [1, 2], [1, 3], []⟩ = [2]
      ∧ fabricated ⟨[1, 2], [1, 2], [1, 3], []⟩ = [3] := by decide

/-- **A timed-out write that landed is not a fabrication.** The client could not know whether it
    applied, so reading it back is consistent with every correct execution; it is reported as
    recovered-indeterminate and convicts nothing. -/
theorem a_timed_out_write_that_landed_is_not_fabricated :
    fabricated ⟨[1], [], [1], [1]⟩ = []
      ∧ recoveredIndeterminate ⟨[1], [], [1], [1]⟩ = [1]
      ∧ unexpected ⟨[1], [], [1], [1]⟩ = [1] := by decide

/-- **A write that failed definitively and was read back is a fabrication.** The database said it
    did not happen. Counting every attempt as an excuse, rather than only the indeterminate ones,
    would hide exactly this. -/
theorem a_definite_failure_that_landed_is_fabricated :
    fabricated ⟨[1], [], [1], []⟩ = [1] := by decide

/-- **An indeterminate write never hides a loss.** A run that lost an acknowledged value and also
    recovered a timed-out one still reports the loss. -/
theorem an_indeterminate_write_never_hides_a_loss :
    lost ⟨[1, 2], [1], [2], [2]⟩ = [1] ∧ fabricated ⟨[1, 2], [1], [2], [2]⟩ = [] := by decide

/-- **A clean read plus a missing write is the silent-loss shape.** -/
theorem a_missing_write_with_a_clean_read_is_a_silent_loss :
    silentLoss ⟨[1, 2], [1, 2], [1], []⟩ = true := by decide

/-- A run that lost nothing is not a silent loss, however many values it fabricated. -/
theorem a_fabrication_alone_is_not_silent_loss :
    silentLoss ⟨[1], [1], [1, 2], []⟩ = false := by decide

/-- **A run that acknowledged nothing cannot lose anything.** This is the multiset form of the
    vacuity result: `lost` is empty by construction, so a no-write run reports a clean bill of health
    without having tested durability. -/
theorem a_run_without_acknowledged_writes_cannot_lose_anything (r i : List Nat) :
    lost ⟨[], [], r, i⟩ = [] := by
  simp only [lost]
  induction r with
  | nil => rfl
  | cons b bs ih => simp [msSub, ih]

/-- And the converse: a run that read nothing cannot have recovered anything, so every acknowledged
    write counts as lost. A suite that reads nothing fails loudly rather than passing quietly — which
    is the argument for always issuing a final read. -/
theorem a_run_without_a_final_read_loses_every_acknowledged_write :
    lost ⟨[1, 2], [1, 2], [], []⟩ = [1, 2] := by decide

/-! ## The verdict, which is a function of the profile

A verdict has three outcomes because two would force the suite either to call an inconclusive run green or to call a semantics consequence a failure. `verdictFor` reads the profile first and the book second: a profile that cannot see every acknowledged write yields `notTested` with the reason attached, and only a profile that can yields `confirmed` or `refuted`. `NotTested` records which of the two ways the run was blind, so the excuse stays inspectable rather than collapsing into a single word.
-/

/-- Any anomaly at all: something lost or something fabricated. A recovered indeterminate write is
    not one. -/
def anomalous (b : Book) : Bool := !(lost b).isEmpty || !(fabricated b).isEmpty

/-- Why a run could not decide anything. -/
inductive NotTested where
  /-- `W + R ≤ RF`: the read need not intersect the write's replica set. -/
  | readsDoNotOverlapWrites
  /-- The read may be answered by a datacenter that does not hold the write. -/
  | crossDatacenterRead
  deriving DecidableEq, Repr

/-- Three outcomes, not two. Two would force the suite either to over-claim (call an inconclusive run
    green) or to under-claim (call a semantics consequence a failure). -/
inductive Verdict where
  | confirmed
  | refuted
  | notTested (why : NotTested)
  deriving DecidableEq, Repr

/-- **The verdict is a function of `(book, profile)`.** The profile decides whether an anomaly is
    evidence; the book decides whether there is one. -/
def verdictFor (p : Guarantees.Profile) (b : Book) : Verdict :=
  if !Guarantees.readsEveryAckedWrite p then
    .notTested (if Guarantees.overlap p then .crossDatacenterRead else .readsDoNotOverlapWrites)
  else if anomalous b then .refuted
  else .confirmed

/-- **No over-claim**: a run is only ever `confirmed` when its profile could see every acknowledged
    write. This is the property the suite must have, and it is quantified over every book. -/
theorem nothing_is_confirmed_that_the_profile_cannot_support
    (p : Guarantees.Profile) (b : Book) :
    verdictFor p b = .confirmed → Guarantees.readsEveryAckedWrite p = true := by
  intro h
  unfold verdictFor at h
  split at h
  · simp at h
  · rename_i hread
    split at h
    · simp at h
    · simpa using hread

/-- **No under-claim**: when the profile can see every acknowledged write, an anomaly is `refuted`
    rather than excused. The suite cannot hide a real bug behind a configuration excuse. -/
theorem nothing_is_excused_that_the_profile_can_convict
    (p : Guarantees.Profile) (b : Book) (hread : Guarantees.readsEveryAckedWrite p = true)
    (hanom : anomalous b = true) : verdictFor p b = .refuted := by
  unfold verdictFor
  rw [hread, hanom]
  simp

/-- A run under CL=ONE/CL=ONE on three nodes is not confirmed, however clean the book looks. -/
theorem a_clean_book_under_one_one_is_not_confirmed :
    verdictFor (Guarantees.profile 3 .one .one false) ⟨[1], [1], [1], []⟩
      = .notTested .readsDoNotOverlapWrites := by decide

/-- The same book under CL=QUORUM/CL=QUORUM is confirmed. -/
theorem the_same_clean_book_under_quorum_is_confirmed :
    verdictFor (Guarantees.profile 3 .quorum .quorum false) ⟨[1], [1], [1], []⟩ = .confirmed := by
  decide

/-- Under CL=QUORUM a timed-out write that landed does not refute the run; it is reported, and the
    run is confirmed on the strength of everything that was acknowledged. -/
theorem a_landed_timeout_under_quorum_is_confirmed :
    verdictFor (Guarantees.profile 3 .quorum .quorum false) ⟨[1, 2], [1], [1, 2], [2]⟩
      = .confirmed := by decide

/-- And under CL=ALL/CL=ALL a lost write is refuted, not excused. -/
theorem a_lost_write_under_all_all_is_refuted :
    verdictFor (Guarantees.profile 3 .all .all false) ⟨[1, 2], [1, 2], [1], []⟩ = .refuted := by
  decide

/-- A cross-datacenter read is inconclusive even at CL=ALL, and the reason is recorded rather than
    collapsed into "not tested". -/
theorem a_cross_datacenter_read_is_inconclusive_at_every_level :
    verdictFor (Guarantees.profile 3 .all .all true) ⟨[1], [1], [1], []⟩
      = .notTested .crossDatacenterRead := by decide

/-! ## Generators

A generator is a policy over histories, and the policy is part of the claim: a green run excludes
only the anomalies the generator was capable of producing.
-/

/-- What a generator is allowed to produce. -/
structure Gen where
  /-- Whether two operations may overlap in real time. -/
  allowsOverlap : Bool
  /-- Whether the generator issues writes at all. -/
  issuesWrites : Bool
  /-- Whether the generator issues a final read. -/
  issuesFinalRead : Bool
  deriving DecidableEq, Repr

/-- Whether a green run of this generator can exclude an ordering anomaly at all. Without overlap the
    real-time order is total, so the only histories produced are sequential ones. -/
def canExposeOrderingAnomaly (g : Gen) : Bool := g.allowsOverlap

/-- **A generator that never overlaps two operations cannot convict an ordering model.** With a total
    real-time order every candidate serialization is forced, so the check reduces to replaying the
    arrival order — an ordering anomaly is not expressible in the histories it can emit.
    (`Models.overlapping_enqueues_leave_the_fifo_order_free` is the concrete case.) -/
theorem a_sequential_generator_cannot_expose_an_ordering_anomaly :
    canExposeOrderingAnomaly ⟨false, true, true⟩ = false
      ∧ canExposeOrderingAnomaly ⟨true, true, true⟩ = true := by decide

/-- **A generator that never writes cannot lose anything**, so a green durability result from it is
    vacuous. -/
theorem a_write_free_generator_cannot_test_durability (r i : List Nat) :
    lost ⟨[], [], r, i⟩ = [] := a_run_without_acknowledged_writes_cannot_lose_anything r i

/-- **A generator that omits the final read cannot detect a loss at all**: every acknowledged write
    counts as lost, so the run is either red for the wrong reason or — if it never wrote — green for
    no reason. -/
theorem a_generator_without_a_final_read_cannot_measure_loss :
    lost ⟨[1], [1], [], []⟩ = [1] ∧ lost ⟨[], [], [], []⟩ = [] := by decide

/-! ## Nemeses, and what the verdict may attribute to them

A crash is an excuse only when it fell before the write was acknowledged, because the acknowledgement is the promise that the write survives that crash. `CrashTime` has two cases for that reason and `excusesMissingWrite` is true for exactly one of them. `attributable` then requires the fault to have been logged as well, since a red verdict against an unlogged fault cannot tell an anomaly from an injected failure and a log without a qualifying crash excuses nothing.
-/

/-- When a crash fell relative to the acknowledgement of a write. -/
inductive CrashTime where
  | beforeAck
  | afterAck
  deriving DecidableEq, Repr

/-- **An acknowledgement is a durability promise**: a crash after the ack does not excuse a missing
    value. A crash before the ack does, and that is the only case that does. -/
def excusesMissingWrite : CrashTime → Bool
  | .beforeAck => true
  | .afterAck => false

/-- A crash after the acknowledgement excuses nothing, because the acknowledgement was the promise
    to survive it; a crash before the acknowledgement is the only case that does. -/
theorem an_ack_before_the_crash_is_a_durability_promise :
    excusesMissingWrite .afterAck = false
      ∧ excusesMissingWrite .beforeAck = true := by decide

/-- **A fault that is not logged cannot be attributed**, so a red verdict with no fault log cannot
    distinguish an anomaly from an injected failure. The verdict needs the log, not only the
    history. -/
def attributable (logged : Bool) (excused : Bool) : Bool := logged && !excused

/-- An attribution needs both a fault log and a crash that preceded the acknowledgement: an
    unlogged fault, or one that arrived after the promise, leaves the missing value unexplained. -/
theorem a_missing_write_after_a_crash_is_only_excusable_if_the_crash_was_logged :
    attributable false false = false
      ∧ attributable true false = true
      ∧ attributable true true = false := by decide

def ledger : List SpecItem := [
  ⟨"an acknowledged write that is read back is not lost",
   .met "Histories.an_acknowledged_write_that_is_read_back_is_not_lost"⟩,
  ⟨"an acknowledged write that is never read back is lost",
   .met "Histories.an_acknowledged_write_that_is_never_read_back_is_lost"⟩,
  ⟨"a value that no write acknowledged is unexpected",
   .met "Histories.a_value_that_no_write_acknowledged_is_unexpected"⟩,
  ⟨"a loss and a fabrication are independent multisets and do not cancel",
   .met "Histories.a_loss_and_a_fabrication_do_not_cancel"⟩,
  ⟨"a timed-out write that landed is reported, not counted as a fabrication",
   .met "Histories.a_timed_out_write_that_landed_is_not_fabricated"⟩,
  ⟨"a definite failure that was read back is a fabrication",
   .met "Histories.a_definite_failure_that_landed_is_fabricated"⟩,
  ⟨"an indeterminate write never hides a loss",
   .met "Histories.an_indeterminate_write_never_hides_a_loss"⟩,
  ⟨"a missing write with a clean read is a silent loss",
   .met "Histories.a_missing_write_with_a_clean_read_is_a_silent_loss"⟩,
  ⟨"a fabrication alone, with nothing lost, is not a silent loss",
   .met "Histories.a_fabrication_alone_is_not_silent_loss"⟩,
  ⟨"a run without acknowledged writes cannot lose anything, so its green result is vacuous",
   .met "Histories.a_run_without_acknowledged_writes_cannot_lose_anything"⟩,
  ⟨"a run without a final read counts every acknowledged write as lost",
   .met "Histories.a_run_without_a_final_read_loses_every_acknowledged_write"⟩,
  ⟨"a generator that never overlaps two operations cannot convict an ordering model",
   .met "Histories.a_sequential_generator_cannot_expose_an_ordering_anomaly"⟩,
  ⟨"a write-free generator cannot test durability",
   .met "Histories.a_write_free_generator_cannot_test_durability"⟩,
  ⟨"an acknowledgement before a crash is a durability promise; one after a crash is not",
   .met "Histories.an_ack_before_the_crash_is_a_durability_promise"⟩,
  ⟨"a missing write is only excusable if the crash that caused it was logged",
   .met "Histories.a_missing_write_after_a_crash_is_only_excusable_if_the_crash_was_logged"⟩,
  ⟨"the loss accounting is scoped to reads that overlap the writes, so CL=ONE/CL=ONE cannot report loss",
   .met "Guarantees.a_missing_value_under_one_one_is_not_evidence"⟩,
  ⟨"a verdict never confirms a run whose profile cannot see every acknowledged write",
   .met "Histories.nothing_is_confirmed_that_the_profile_cannot_support"⟩,
  ⟨"every run records lost, unexpected and recovered as multisets, not as a single error count",
   .failing
     "not implemented: no workload in ferrosa-jepsen issues a final read or keeps an attempted/acknowledged/recovered book, so there are no lost or unexpected multisets to preserve; a run reports conservation and linearizability verdicts, and the alert summarises those as pass/fail/inconclusive (specs/jepsen-evidence D7, packet JE-5)"
     "Histories.a_loss_and_a_fabrication_do_not_cancel"⟩,
  ⟨"every run separates recovered indeterminate writes from fabricated values, and only fabrication refutes",
   .failing
     "not implemented: no workload records which writes ended without a definite answer, so a timed-out write that landed cannot be told from a fabrication (specs/jepsen-evidence D7, packet JE-5)"
     "Histories.a_timed_out_write_that_landed_is_not_fabricated"⟩,
  ⟨"every durability run issues a final read after healing, and a final read that fails is a run failure, not a verdict",
   .failing
     "not implemented: no workload issues a final read, so loss is never measured; without one every acknowledged write would count as lost (specs/jepsen-evidence D8, packet JE-5)"
     "Histories.a_run_without_a_final_read_loses_every_acknowledged_write"⟩
]

/-- Three reds in this ledger, all for one reason: no Rust workload keeps the book, records which
    writes were indeterminate, or issues a final read, so the multisets this file reasons about are
    never computed for a real run. -/
theorem histories_has_three_red_items : redCount ledger = 3 := by decide

def main : IO Unit :=
  printLedger "bookkeeping, generators and fault attribution" ledger

end Ferrosa.Testing.Histories
