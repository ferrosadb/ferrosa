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
  Ferrosa formal specification — INSERT ... ON CONFLICT
  =====================================================

  `specs/in-process/pg-mbx-cache-sql.md` items 8 and 9; implementation
  `ferrosa-postgres/src/query.rs` (`conflict_action`, `conflict_outcome`).

  A table is a map from primary key to row: at most one row per key by construction,
  which is the property a key-unique table must keep. An INSERT ... ON CONFLICT
  statement folds its proposed rows, in order, over the table, carrying the keys the
  statement has already claimed and the count it reports.

  * `DO NOTHING`: a proposed row whose key exists — in the table, or claimed by an earlier
    proposed row of the same statement — is skipped.
  * `DO UPDATE`: the existing row becomes `f old excluded`; a key claimed earlier in the
    same statement is an error (PostgreSQL's 21000, "cannot affect row a second time").

  Theorems:

  * `nothing_keeps_existing` — DO NOTHING never changes an existing row.
  * `nothing_inserts_fresh` — a key with no row and no earlier claim gets the proposed row.
  * `update_sees_old` — DO UPDATE writes `f old excluded`: it sees the existing row.
  * `update_twice_fails` — a second proposed row with a claimed key fails the statement.
  * `step_other_keys` — a proposed row changes no other key's row (both actions).
  * `nothing_counts_only_inserts` — a skipped row does not count.
-/

namespace Ferrosa.Sql.Upsert

variable {K V : Type} [DecidableEq K]

abbrev Table (K V : Type) := K → Option V

def upd (t : Table K V) (k : K) (v : V) : Table K V :=
  fun k' => if k' = k then some v else t k'

/-- Statement state: the table, the keys claimed so far, the rows affected. -/
structure St (K V : Type) where
  table : Table K V
  claimed : List K
  count : Nat

/-- One proposed row under `DO NOTHING`. -/
def stepNothing (s : St K V) (k : K) (v : V) : St K V :=
  if k ∈ s.claimed then s
  else match s.table k with
    | some _ => { s with claimed := k :: s.claimed }
    | none => ⟨upd s.table k v, k :: s.claimed, s.count + 1⟩

/-- One proposed row under `DO UPDATE` with `f old excluded`; `none` is the 21000 error. -/
def stepUpdate (f : V → V → V) (s : St K V) (k : K) (v : V) : Option (St K V) :=
  if k ∈ s.claimed then none
  else match s.table k with
    | some old => some ⟨upd s.table k (f old v), k :: s.claimed, s.count + 1⟩
    | none => some ⟨upd s.table k v, k :: s.claimed, s.count + 1⟩

/-- `DO NOTHING` never changes a row that already exists. -/
theorem nothing_keeps_existing (s : St K V) (k j : K) (v r : V) (h : s.table j = some r) :
    (stepNothing s k v).table j = some r := by
  unfold stepNothing
  split
  · exact h
  · split
    · exact h
    · next hk =>
      simp only [upd]
      by_cases hj : j = k
      · subst hj; rw [h] at hk; exact absurd hk (by simp)
      · simp [hj, h]

/-- `DO NOTHING` inserts a proposed row whose key has no row and was not claimed earlier in the statement. -/
theorem nothing_inserts_fresh (s : St K V) (k : K) (v : V)
    (hc : k ∉ s.claimed) (ht : s.table k = none) :
    (stepNothing s k v).table k = some v := by
  simp [stepNothing, hc, ht, upd]

/-- `DO UPDATE` writes `f old excluded`: the update sees the existing row and counts once. -/
theorem update_sees_old (f : V → V → V) (s : St K V) (k : K) (v old : V)
    (hc : k ∉ s.claimed) (ht : s.table k = some old) :
    stepUpdate f s k v = some ⟨upd s.table k (f old v), k :: s.claimed, s.count + 1⟩ := by
  simp [stepUpdate, hc, ht]

/-- A second proposed row for a key already claimed in the same `DO UPDATE` fails the statement (21000). -/
theorem update_twice_fails (f : V → V → V) (s : St K V) (k : K) (v : V)
    (hc : k ∈ s.claimed) : stepUpdate f s k v = none := by
  simp [stepUpdate, hc]

/-- A proposed row changes no other key's row, under either action. -/
theorem step_other_keys (f : V → V → V) (s : St K V) (k j : K) (v : V) (hj : j ≠ k) :
    (stepNothing s k v).table j = s.table j ∧
      ∀ s', stepUpdate f s k v = some s' → s'.table j = s.table j := by
  constructor
  · unfold stepNothing
    split
    · rfl
    · split
      · rfl
      · simp [upd, hj]
  · intro s' h
    unfold stepUpdate at h
    split at h
    · exact absurd h (by simp)
    · split at h <;> (cases h; simp [upd, hj])

/-- A row skipped by `DO NOTHING` does not count toward the command tag. -/
theorem nothing_counts_only_inserts (s : St K V) (k : K) (v r : V)
    (ht : s.table k = some r) : (stepNothing s k v).count = s.count := by
  unfold stepNothing
  split
  · rfl
  · simp [ht]

end Ferrosa.Sql.Upsert
