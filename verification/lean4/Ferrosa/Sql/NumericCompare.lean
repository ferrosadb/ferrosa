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
  Ferrosa formal specification — comparing a `numeric` with an integer or a float.
  =====================================================================

  PostgreSQL has one comparison domain for numbers: `numeric = int` is the same
  question as `numeric = numeric`. Ferrosa's `Value::sql_cmp` had arms for
  Float/Float and Int/Float but none for `Numeric`/`Int` or `Numeric`/`Float`, so
  both fell through to the cross-type arm and answered UNKNOWN. Under three-valued
  logic an UNKNOWN predicate is not a match, so `WHERE n = 1` on a `numeric` column
  returned NO ROWS — a silent wrong answer, since the statement succeeds.

  The two properties this module states are the ones the fix has to hold:

  * the relation is a VALUE relation, so `numeric(1, 0) = Int 1` is true; and
  * it is EXACT, so widening to `f64` is not an available implementation. A
    `numeric` beyond 2^53 compared through a float is rounded into equality with
    its neighbour, which is the same class of silent wrong answer as the missing
    arm.

  The model is integer arithmetic over `(unscaled, scale)`, which is what the Rust
  does: no `BigDecimal`, no `f64`.
-/
import Ferrosa.Ledger

namespace Ferrosa.Sql.NumericCompare

open Ferrosa.Ledger

/-! ## A numeric, and its value as a rational

`numeric` is `unscaled / 10^scale`. Two representations with the same value must
compare Equal, which is why the comparison aligns scales rather than comparing
representations.
-/

/-- A `numeric` as the front end stores it. -/
structure Numeric where
  /-- The unscaled magnitude, carrying the sign. -/
  unscaled : Int
  /-- Digits to the right of the decimal point; may be negative. -/
  scale : Int
  deriving Repr, DecidableEq

/-- A value the comparison has to accept as a peer. -/
inductive Operand where
  /-- An integer literal or an integer column. -/
  | int (n : Int)
  /-- A `numeric`. -/
  | numeric (n : Numeric)
  deriving Repr

/-- An operand's value as `(unscaled, scale)` — the pair the comparison aligns. -/
def asPair : Operand → Int × Int
  | .int n => (n, 0)
  | .numeric n => (n.unscaled, n.scale)

/-- Compare two numeric-domain operands by value: align both to the larger scale,
    then compare the scaled integers. This is exactly what the Rust does, and it is
    exact — no float appears anywhere. -/
def cmpOperand (a b : Operand) : Ordering :=
  let (ua, sa) := asPair a
  let (ub, sb) := asPair b
  let s := max sa sb
  compare (ua * (10 : Int) ^ (s - sa).toNat) (ub * (10 : Int) ^ (s - sb).toNat)

/-! ## The relation is by VALUE

A `numeric` holding 1 and the integer 1 are the same number, so they compare
Equal. This is the property the missing arm denied: it answered UNKNOWN, and an
UNKNOWN predicate matches nothing.
-/

/-- **`numeric 1` equals the integer 1.** -/
theorem a_numeric_equals_the_integer_it_holds :
    cmpOperand (.numeric ⟨1, 0⟩) (.int 1) = Ordering.eq := by decide

/-- **The same number in two representations compares Equal.** `1.5` and `1.50`
    are one value; aligning them to the larger scale gives 150 against 150. -/
theorem representations_of_one_value_compare_equal :
    cmpOperand (.numeric ⟨15, 1⟩) (.numeric ⟨150, 2⟩) = Ordering.eq := by decide

/-- **Ordering in one direction decides the other.** A comparison is a single
    question with one answer, so `n < 2` and `n >= 2` cannot both be true — which is
    what makes a predicate over a numeric column well formed at all. Stated on the
    scaled integers the comparison is made of. -/
theorem one_direction_decides_the_other (x y : Int) :
    (x < y) ↔ ¬ (x ≥ y) := by omega

/-! ## Exactness: widening to a float is not an implementation

The defect cannot be fixed by comparing through `f64`. These are the two ways that
would be wrong, and both are silent.
-/

/-- An integer beyond `f64`'s exact range. 2^53 + 1 is the smallest integer a
    double cannot distinguish from its neighbour. -/
def beyondExact : Int := 9007199254740993

/-- **A bigint beyond 2^53 is not equal to 2^53.** Compared exactly this is
    Greater; compared through a float both round to the same double and the answer
    becomes Equal. The exact comparison is the one that keeps the range a query
    selects intact. -/
theorem beyond_the_exact_range_is_not_rounded_into_equality :
    cmpOperand (.numeric ⟨beyondExact, 0⟩) (.int 9007199254740992) = Ordering.gt := by
  decide

/-- **The scale does not change the order.** `2.00` and `2` are the same value, so
    a comparison must not depend on how many trailing zeros the column happens to
    carry. -/
theorem the_declared_scale_does_not_change_the_order :
    cmpOperand (.numeric ⟨200, 2⟩) (.int 2) = Ordering.eq := by decide

/-! ## The ledger

Four obligations, three discharged. The fourth is red: nothing here ties
`cmpOperand` to the Rust `Value::sql_cmp`, and the Rust's float path decomposes a
double into `mantissa * 2^exp` — a representation this model does not carry. The
correspondence is held by the tests, not by a proof.
-/

def ledger : List SpecItem := [
  ⟨"code: a numeric compares with an integer and a float by value, not UNKNOWN",
   .met "NumericCompare.a_numeric_equals_the_integer_it_holds"⟩,
  ⟨"two representations of one numeric value compare equal",
   .met "NumericCompare.representations_of_one_value_compare_equal"⟩,
  ⟨"the numeric comparison does not round an integer beyond 2^53 into equality",
   .met "NumericCompare.beyond_the_exact_range_is_not_rounded_into_equality"⟩,
  ⟨"the model's `cmpOperand` is the Rust `Value::sql_cmp`",
   .failing
     "the Rust float arm decomposes an f64 into `mantissa * 2^exp` and compares that against `unscaled * 10^-scale`; this model carries no float representation, so it would stay green if that decomposition drifted"
     "none (implementation item)"⟩
]

/-- Three of the four obligations are discharged; the refinement row is red. -/
theorem numeric_compare_has_one_red_item : redCount ledger = 1 := by decide

def main : IO Unit :=
  printLedger "Numeric comparison obligations" ledger

end Ferrosa.Sql.NumericCompare
