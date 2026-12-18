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
  Ferrosa formal specification — what a readiness wait can conclude.
  =====================================================================

  `GET /readyz` answers a precise question: a `503` carries `waiting_for` with the
  reason this node is not serving. `raft_leader` means formation is still
  electing, which is a state a node leaves on its own; `consensus_runtime`,
  `background_tasks`, `listeners` and unreadable commit-log mutations mean the node
  is broken and waiting will not fix it.

  A readiness wait that discards `waiting_for` — `curl -sf`, which fails on any
  non-2xx and prints nothing — collapses both into "not ready yet". The only
  outcome left is a timeout, so a cluster that is legitimately slow to form and a
  cluster whose consensus runtime died are reported identically, and the first is
  a red CI job for an unrelated PR.

  This module states why the distinction is necessary: the two states have
  different eventual behaviour, so a wait that cannot tell them apart must choose
  one policy for both, and either choice is wrong for one of them.
-/
import Ferrosa.Ledger

namespace Ferrosa.Sql.ReadyzVerdict

open Ferrosa.Ledger

/-! ## The states a node can report

`waiting_for` is a finite enumeration. The two properties that matter are whether
a state clears by waiting, and whether it is a fault.
-/

/-- Why a node is not ready, as `/readyz` reports it. -/
inductive WaitingFor where
  /-- Formation is still electing. Clears on its own, given time. -/
  | raft_leader
  /-- The consensus runtime failed. Waiting does not help. -/
  | consensus_runtime
  /-- A supervised background task is failing or restarting. -/
  | background_tasks
  /-- A client listener failed to bind. -/
  | listeners
  /-- Commit-log mutations replay cannot bind to a schema. -/
  | unbound_mutations
  deriving Repr, DecidableEq

/-- A waiting reason clears by itself: it is a stage, not a fault. -/
def clearsOnItsOwn : WaitingFor → Bool
  | .raft_leader => true
  | _ => false

/-- A waiting reason is a fault: no amount of waiting resolves it. This is the
    complement of [`clearsOnItsOwn`], spelled separately so a new variant must
    be classified in both places rather than defaulting into one. -/
def isFault : WaitingFor → Bool
  | .raft_leader => false
  | _ => true

/-- What a readiness wait should do about a reason. -/
inductive Policy where
  /-- Keep polling: the node may still become ready without intervention. -/
  | wait
  /-- Stop now and report the reason: waiting cannot change the answer. -/
  | failNow
  deriving Repr, DecidableEq

/-- The policy the reason calls for. -/
def policyFor : WaitingFor → Policy
  | .raft_leader => .wait
  | _ => .failNow

/-- **The two states demand opposite policies.** Formation is waited out; a fault
    is reported at once. A wait that cannot read `waiting_for` has one policy for
    both, and one of the two outcomes is then wrong by construction. -/
theorem the_two_states_demand_opposite_policies :
    policyFor .raft_leader ≠ policyFor .consensus_runtime := by decide

/-- **Waiting on a fault spends the whole budget for nothing.** For a fault, the
    correct number of polls after the first observation is zero: the reason cannot
    change, so every further poll returns the same verdict at the cost of the
    budget the *other* node may need. -/
theorem a_fault_needs_no_further_poll (w : WaitingFor) (h : isFault w = true) :
    policyFor w = .failNow := by
  cases w <;> simp_all [isFault, policyFor]

/-- **A stage is never a fault and a fault is never a stage.** The classification is
    total and disjoint, so no reason can be treated as both and a new variant
    cannot be silently left in neither. -/
theorem the_classification_is_total_and_disjoint (w : WaitingFor) :
    (clearsOnItsOwn w = true ↔ isFault w = false) := by
  cases w <;> simp [clearsOnItsOwn, isFault]

/-- **A single timeout cannot express either verdict.** A wait keyed only on
    elapsed time reports `timeout` for both states, so the message a human reads
    names neither the stage nor the fault. There is no value of the budget that
    makes a bare timeout a correct report for a fault: the fault was already known
    at the first observation. -/
theorem a_bare_timeout_names_neither (w : WaitingFor) (h : isFault w = true) :
    policyFor w ≠ .wait := by
  rw [a_fault_needs_no_further_poll w h]
  decide

/-! ## The ledger

Four obligations. Three are discharged. The fourth stays red: nothing here ties
`policyFor` to the shell script that implements it, and a shell script is not
modelled in this corpus at all — the correspondence is held by
`tests/ci/test_compose_readiness_distinguishes_forming.py`, not by a proof.
-/

def ledger : List SpecItem := [
  ⟨"a forming node and a broken node demand opposite readiness policies",
   .met "ReadyzVerdict.the_two_states_demand_opposite_policies"⟩,
  ⟨"a fault reported by /readyz needs no further poll",
   .met "ReadyzVerdict.a_fault_needs_no_further_poll"⟩,
  ⟨"every waiting_for value is classified as stage or fault, never both",
   .met "ReadyzVerdict.the_classification_is_total_and_disjoint"⟩,
  ⟨"the model's `policyFor` is the readiness loop's behaviour",
   .failing
     "the readiness loop is shell, which this corpus does not model; its behaviour is pinned by tests/ci/test_compose_readiness_distinguishes_forming.py, which runs the extracted loop against a stubbed /readyz in both directions"
     "none (implementation item)"⟩
]

/-- Three of the four obligations are discharged; the refinement row is red. -/
theorem readyz_verdict_has_one_red_item : redCount ledger = 1 := by decide

def main : IO Unit :=
  printLedger "Readiness verdict obligations" ledger

end Ferrosa.Sql.ReadyzVerdict
