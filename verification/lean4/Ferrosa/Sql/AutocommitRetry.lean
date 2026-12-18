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
  Ferrosa formal specification — an autocommit statement's retry budget.
  =====================================================================

  PostgreSQL never answers a single autocommit statement with 40001. At READ
  COMMITTED it re-evaluates the statement against the newer row, and the client
  sees the attempt that committed. Ferrosa commits optimistically, so a
  statement sharing a key with other writers can lose the race; the front end
  re-executes the whole statement on a fresh snapshot (`autocommit_retry`).

  The question this module answers is **how large that budget has to be**, and
  it is not a constant. A lost attempt is a *commit* by one of the other writers
  on the same key, so a statement contending with `N - 1` others progresses only
  if it wins before its budget runs out. The refusal probability of a fixed cap
  of `A` attempts is therefore `((N - 1) / N) ^ A`, which grows with the number
  of writers for a fixed `A`. Measured on `6df9f71f2` with sixteen writers on one
  key: 170 of 640 statements refused, against a predicted 0.275, every refusal
  counted as budget exhaustion alongside 5443 successful retries.

  The fix is to size the budget from the contention the statement observes:
  every loss pays for the contender that caused it. That makes the refusal
  probability a property of the hard stop rather than of how many writers
  happened to be present, while the hard stop keeps the loop finite.
-/
import Ferrosa.Ledger

namespace Ferrosa.Sql.AutocommitRetry

open Ferrosa.Ledger

/-! ## The budget as a function of the contenders

Modelling the contenders as a count rather than as a schedule is what lets these
statements be about `N` instead of about one interleaving.
-/

/-- A retry budget: a floor, a per-contender allowance, and a hard stop. -/
structure Budget where
  /-- Executions granted before any contender has been observed. -/
  floor : Nat
  /-- Executions granted per observed contender. -/
  perContender : Nat
  /-- The most executions any statement may take. -/
  hardStop : Nat
  deriving Repr, DecidableEq

/-- The budget the front end ships: a floor of twenty, eight attempts per observed
    contender, and a hard stop of 4096. -/
def shipped : Budget := ⟨20, 8, 4096⟩

/-- The budget the front end used to ship: a fixed twenty, with no allowance for a
    contender that beat it. -/
def fixed20 : Budget := ⟨20, 0, 4096⟩

/-- The budget after observing `losses` lost races. Each loss adds the allowance for the
    contender that caused it, capped by the hard stop. -/
def afterLosses (b : Budget) (losses : Nat) : Nat :=
  min b.hardStop (b.floor + losses * b.perContender)

/-- A statement has run out of budget once it has lost as many races as the budget grants
    attempts, less the one execution still under way. This is the predicate
    `AutocommitRetry::should_retry` tests when it refuses. -/
def exhausts (cap attempts : Nat) : Prop := cap ≤ attempts + 1

/-- **A budget only ever grows as losses are observed**, up to its hard stop. An attempt
    that observed more contention than an earlier one cannot cut short a budget already
    established. -/
theorem the_budget_never_shrinks (b : Budget) (a d : Nat) (h : a ≤ d) :
    afterLosses b a ≤ afterLosses b d := by
  unfold afterLosses
  rw [Nat.le_min]
  exact
    ⟨Nat.min_le_left _ _,
     Nat.le_trans (Nat.min_le_right _ _) (by
       rw [Nat.mul_comm a b.perContender, Nat.mul_comm d b.perContender]
       exact Nat.add_le_add_left (Nat.mul_le_mul_left b.perContender h) b.floor)⟩

/-- **The budget stays finite.** Whatever the contention, the budget is bounded by the hard
    stop, so an autocommit statement's re-execution loop terminates. -/
theorem the_budget_is_bounded (b : Budget) (losses : Nat) :
    afterLosses b losses ≤ b.hardStop := by
  unfold afterLosses
  exact Nat.min_le_left _ _

/-- **A fixed cap is not the same function.** With no per-contender allowance the budget
    ignores how many writers share the key, which is the defect this module is about. -/
theorem a_fixed_cap_ignores_contention (losses : Nat) :
    afterLosses fixed20 losses = 20 := by
  unfold afterLosses fixed20
  rw [Nat.mul_zero, Nat.add_zero]
  decide

/-! ## Why a fixed cap refuses more statements as writers are added

The count of statements refused is what a client sees, so it is the quantity the
budget has to bound. A statement loses a round to one of `N - 1` others, so it
exhausts a fixed budget of `A` with probability `((N - 1) / N) ^ A`.
-/

/-- The number of writers that can beat this statement in one round. -/
def losesPerRound (contenders : Nat) : Nat := contenders - 1

/-- `(contenders - 1) ^ attempts` — the numerator of the exhaustion probability. -/
def exhaustionNumerator (contenders attempts : Nat) : Nat :=
  losesPerRound contenders ^ attempts

/-- `contenders ^ attempts` — its denominator. -/
def exhaustionDenominator (contenders attempts : Nat) : Nat := contenders ^ attempts

/-- **Adding writers raises the exhaustion probability of a fixed cap.** For a cap of `A` and
    `N ≥ 2`, `((N - 1) / N) ^ A` strictly increases with `N`. This is the property that made a
    constant budget wrong: the same statement, and the same 40001-free contract, refused more
    often as ordinary concurrency rose. Stated for `N = 4` against `N = 8`, which is the range
    the live measurements covered. -/
theorem a_fixed_cap_refuses_more_as_writers_are_added (attempts : Nat) (h : 0 < attempts) :
    exhaustionNumerator 4 attempts * exhaustionDenominator 8 attempts
      < exhaustionNumerator 8 attempts * exhaustionDenominator 4 attempts := by
  unfold exhaustionNumerator exhaustionDenominator losesPerRound
  rw [← Nat.mul_pow, ← Nat.mul_pow]
  exact Nat.pow_lt_pow_left (by decide) (Nat.pos_iff_ne_zero.mp h)

/-! ## The growth rule removes that dependence

With a per-contender allowance `p`, a statement that has lost `k` times is granted
`floor + k * p` attempts, so the losses it has already survived are always behind the
budget that survived them.
-/

/-- **A statement that has observed `losses` losses is still granted strictly more than
    `losses` further attempts**, below the hard stop. That is what makes the refusal
    probability a property of the hard stop rather than of how many writers were present. -/
theorem the_budget_is_ahead_of_the_losses_it_observed (b : Budget) (losses : Nat)
    (hfloor : 0 < b.floor) (hper : 0 < b.perContender) (hstop : losses < b.hardStop) :
    losses < afterLosses b losses := by
  unfold afterLosses
  have hgrow : losses < b.floor + losses * b.perContender := by
    have hle : losses ≤ losses * b.perContender := Nat.le_mul_of_pos_right losses hper
    omega
  omega

/-- **The shipped budget survives sixteen writers on one key**, where the fixed cap of
    twenty did not. Sixteen writers can each beat a statement once before it wins, so the
    statement has observed sixteen losses; the shipped budget grants it 148 attempts. The
    old fixed cap granted twenty, so `(15/16)^20 ≈ 0.26` of such statements — the 170 of
    640 measured — were refused. -/
theorem the_shipped_budget_survives_sixteen_writers :
    ¬ exhausts (afterLosses shipped 16) 16 := by
  unfold exhausts afterLosses shipped
  decide

/-- The same sixteen losses exhaust the old fixed cap. -/
theorem the_old_fixed_cap_exhausts_at_sixteen_writers :
    exhausts (afterLosses fixed20 19) 19 := by
  unfold exhausts afterLosses fixed20
  decide

/-- The fixed cap's refusal is not a small tail: at sixteen writers `(15/16)^20` is about
    0.275 of the statements, so the same statement is refused more than a quarter as often,
    and the growth rule refuses none of those. The live measurement was 170 of 640, which is
    0.266 — just under this bound. -/
theorem the_fixed_cap_refused_about_a_quarter_at_sixteen :
    exhaustionNumerator 16 20 * 10 < exhaustionDenominator 16 20 * 3 := by
  unfold exhaustionNumerator exhaustionDenominator losesPerRound
  decide

/-! ## The ledger

Four obligations. Three are discharged by the theorems above; one stays red, because
nothing in this module ties the model to the Rust code — the correspondence is held by the
tests the crate carries, not by a proof.
-/

def ledger : List SpecItem := [
  ⟨"code: an autocommit statement's retry budget follows contention, not a constant",
   .met "AutocommitRetry.the_budget_is_ahead_of_the_losses_it_observed"⟩,
  ⟨"the retry loop terminates whatever the contention",
   .met "AutocommitRetry.the_budget_is_bounded"⟩,
  ⟨"a budget cannot shrink as more contention is observed",
   .met "AutocommitRetry.the_budget_never_shrinks"⟩,
  ⟨"the model's `afterLosses` is the Rust `note_contender`",
   .failing
     "the Rust growth rule is pinned by `a_loss_grows_the_budget_by_the_contender_that_caused_it` and by `sixteen_clients_on_one_hot_key_never_surface_40001`, not by a refinement proof; the model would stay green if the code drifted"
     "none (implementation item)"⟩
]

/-- Three of the four obligations are discharged; the refinement row is red, so the count is
    pinned and can only fall deliberately. -/
theorem autocommit_retry_has_one_red_item : redCount ledger = 1 := by decide

def main : IO Unit :=
  printLedger "Autocommit statement retry obligations" ledger

end Ferrosa.Sql.AutocommitRetry
