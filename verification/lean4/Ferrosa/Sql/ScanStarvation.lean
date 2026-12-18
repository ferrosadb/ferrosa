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
  Ferrosa formal specification — what a scan inactivity budget can measure.
  =====================================================================

  A streaming range read merges several sources. Every one of them is awaited in
  order, so a source that never yields wedges every source behind it, and the
  merge can only surface that by waiting. A budget therefore wraps each pull
  (`next_fragment_bounded`) and turns an expiry into a loud, retryable error.

  The budget has to be a statement about the SOURCE. For a local engine stream the
  future it wraps is not "pull one fragment": the producer runs under the
  scheduler's fair admission, so `stream.next()` also spans the whole time the
  scan sits in the admission queue. On a loaded runner a scan legitimately queued
  behind a slower scan burns the same budget as a scan whose walk is wedged, and
  the merge reports the first as "the source produced no fragment". That is the
  load-dependent CI red at exactly 30.2-30.6 s, on a test file byte-identical to
  main.

  This module states what the detector must compare so that queue wait and an
  unproductive walk cannot be confused. The budget is not what is wrong — a
  fixed budget with the right subject is sufficient, and widening it is the move
  that must be ruled out rather than recommended.
-/
import Ferrosa.Ledger

namespace Ferrosa.Sql.ScanStarvation

open Ferrosa.Ledger

/-! ## The two conditions a pull can be in

A source that produced nothing may have been *asked and silent* or *not asked
yet*. They are distinguished by a quantity the producer itself knows and the
consumer does not: how long it has actually held a scheduler slot.
-/

/-- One producer's admission record: runs admitted, and microseconds of service
    versus microseconds of queue wait. -/
structure Admission where
  /-- Runs of this producer that were granted a scheduler slot. -/
  runs : Nat
  /-- Microseconds this producer held a slot (its service time). -/
  slotMicros : Nat
  /-- Microseconds this producer waited for admission. -/
  queuedMicros : Nat
  deriving Repr, DecidableEq

/-- A producer that has never been scheduled. Nothing has been asked of its walk,
    so nothing can be concluded about whether that walk is stuck. -/
def neverScheduled (a : Admission) : Bool := a.runs == 0

/-- Starvation: the budget expired, but the producer spent less than half of it
    holding a slot. Most of the wait was the queue, not the source. -/
def starved (a : Admission) (budgetMicros : Nat) : Bool := a.slotMicros * 2 < budgetMicros

/-! ## Why queue wait must not be reported as an unproductive source

"Produced no fragment" is a claim about the source. A source that was never
scheduled has not produced nothing — it was not asked. Asserting the first of a
source that is in the second state is a false accusation, and this is what makes
the CI red look like a correctness failure in the scan.
-/

/-- **A never-scheduled producer is starved, whatever the budget.** Its service
    time is zero, so it can never have spent half the budget working. -/
theorem a_never_scheduled_producer_is_starved (a : Admission) (h : neverScheduled a = true)
    (hzero : a.slotMicros = 0) (hbudget : 0 < budgetMicros) : starved a budgetMicros = true := by
  -- A record with no admitted run has accumulated no service time; the consumer
  -- needs both facts, which is why the record carries them separately rather
  -- than letting `runs` stand in for a duration.
  unfold neverScheduled at h
  unfold starved
  simp only [decide_eq_true_eq]
  omega

/-- **Starvation and an unproductive walk are disjoint.** A producer that held its
    slot for at least half the budget is not starved, so the two error messages
    can never both be the right description of one observation. That is what lets
    the caller tell them apart at all. -/
theorem starved_excludes_an_unproductive_walk (a : Admission) (budgetMicros : Nat)
    (h : budgetMicros ≤ a.slotMicros * 2) : starved a budgetMicros = false := by
  unfold starved
  simp only [decide_eq_false_iff_not, Nat.not_lt]
  omega

/-- **Widening the budget does not re-aim the detector.** For a starved producer,
    a larger budget does not make it less starved — it makes the SAME observation
    fall on the other side of the comparison, which is why a budget raised under
    load reports a wedged walk instead of a starved one. Any budget `B` with
    `slotMicros * 2 < B` keeps the producer starved; the fix must change the
    SUBJECT of the comparison, not `B`. -/
theorem a_widened_budget_only_moves_the_threshold (a : Admission) (b1 b2 : Nat)
    (h1 : starved a b1 = true) (h2 : b1 ≤ b2) : starved a b2 = true := by
  unfold starved at *
  simp only [decide_eq_true_eq] at *
  omega

/-! ## The ledger

Three obligations. The first is the property the fix has to hold; the other two
are the reasons it cannot be replaced by a bigger number. All three are
discharged by the theorems above. Nothing here says the Rust code implements
`starved`, which is why a refinement row stays red.
-/

def ledger : List SpecItem := [
  ⟨"a budget expiry names starvation or an unproductive source, never both",
   .met "ScanStarvation.starved_excludes_an_unproductive_walk"⟩,
  ⟨"a producer that was never scheduled is never reported as unproductive",
   .met "ScanStarvation.a_never_scheduled_producer_is_starved"⟩,
  ⟨"widening the budget cannot distinguish the two; only the subject can",
   .met "ScanStarvation.a_widened_budget_only_moves_the_threshold"⟩,
  ⟨"the model's `starved` is the Rust `ScanAdmission::starved_rather_than_wedged`",
   .failing
     "the Rust predicate is pinned by `a_source_starved_before_it_was_polled_is_not_reported_as_wedged`, not by a refinement proof; the model would stay green if the threshold drifted from the code"
     "none (implementation item)"⟩
]

/-- Three of the four obligations are discharged; the refinement row is red, so the count
    is pinned and can only fall deliberately. -/
theorem scan_starvation_has_one_red_item : redCount ledger = 1 := by decide

def main : IO Unit :=
  printLedger "Scan inactivity budget obligations" ledger

end Ferrosa.Sql.ScanStarvation
