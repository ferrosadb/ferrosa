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
  Ferrosa formal specification — UNNEST(a, …) [WITH ORDINALITY]
  ==============================================================

  `specs/in-process/pg-mbx-cache-sql.md` item 6; implementation
  `ferrosa-sql/src/general/run.rs` (`zip_longest`, `unnest_items`).

  PostgreSQL's multi-argument UNNEST zips its arrays: row `i` holds element `i` of
  every array, NULL (`none`) where an array is shorter, and has as many rows as the
  longest array. `WITH ORDINALITY` appends `i + 1`. A NULL array contributes no
  elements (it is the empty list here).

  Theorems:

  * `rows_length` — there are exactly `maxLen arrays` rows.
  * `cell_is_element` — row `i`, column `j` is element `i` of array `j` (or `none`).
  * `ordinal_is_one_based` — with ordinality, row `i`'s ordinal is `i + 1`.
  * `single_array_roundtrip` — UNNEST of one array is that array, element-wise.
-/

namespace Ferrosa.Sql.Unnest

variable {V : Type}

/-- The longest array's length. -/
def maxLen : List (List V) → Nat
  | [] => 0
  | a :: rest => max a.length (maxLen rest)

/-- Row `i`: element `i` of each array, `none` past an array's end. -/
def rowAt (arrays : List (List V)) (i : Nat) : List (Option V) :=
  arrays.map (fun a => a[i]?)

/-- The zipped rows, each paired with its 1-based ordinal. -/
def unnest (arrays : List (List V)) : List (List (Option V) × Nat) :=
  (List.range (maxLen arrays)).map (fun i => (rowAt arrays i, i + 1))

/-- UNNEST yields exactly as many rows as its longest array. -/
theorem rows_length (arrays : List (List V)) :
    (unnest arrays).length = maxLen arrays := by
  simp [unnest]

/-- Row `i`, column `j` is element `i` of array `j`, or NULL past that array's end. -/
theorem cell_is_element (arrays : List (List V)) (i j : Nat)
    (hi : i < maxLen arrays) (hj : j < arrays.length) :
    ∃ row, (unnest arrays)[i]? = some row ∧ row.1[j]? = some (arrays[j][i]?) := by
  refine ⟨(rowAt arrays i, i + 1), ?_, ?_⟩
  · simp [unnest, hi]
  · simp [rowAt, hj]

/-- `WITH ORDINALITY` gives row `i` the ordinal `i + 1`. -/
theorem ordinal_is_one_based (arrays : List (List V)) (i : Nat) (hi : i < maxLen arrays) :
    ((unnest arrays)[i]?).map Prod.snd = some (i + 1) := by
  simp [unnest, hi]

/-- UNNEST of a single array yields its elements, one per row, in order. -/
theorem single_array_roundtrip (a : List V) :
    (unnest [a]).map (fun r => r.1) = a.map (fun v => [some v]) := by
  apply List.ext_getElem
  · simp [unnest, maxLen]
  · intro i h1 h2
    simp [unnest, rowAt]

end Ferrosa.Sql.Unnest
