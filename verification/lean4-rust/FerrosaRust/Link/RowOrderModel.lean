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

/-! # One replica's rows, put in strict clustering order (t_f8252859)

A MODEL, not an extraction, of `ferrosa_storage::merge::ensure_rows_strictly_ordered`, the
function the coordinator's streaming replica merge runs on every fragment a replica sends. Why a
model: the Rust body is `slice::is_sorted_by`, a stable `Vec::sort_by`, `Vec::dedup_by` and the
typed clustering comparator, none of which the Aeneas standard library models (SYNC.md records the
same wall for `Iterator::count`), so an extraction of it does not elaborate.

What ties the model to the Rust is the property test
`ferrosa_storage::merge::tests::ensure_rows_strictly_ordered_matches_the_lean_model`, which checks
the same four properties over random rows against the Rust: the output is strictly increasing in
the key order (`strictlyOrdered_ensure`), it holds exactly the input's keys (`keys_ensure`), no key
appears twice (`key_once`), and each key's surviving row carries the newest timestamp among that
key's input rows (`newest_survives`). The model compares keys as integers, which is the typed order
of a signed clustering key; the Rust takes its order from a `ClusteringComparator`, and the
proptest draws signed `int` keys so the two coincide.

Why the merge needs exactly this: it pairs equal keys across replicas by walking every replica in
key order. A replica whose rows are out of that order (0.38.10 streams raw byte order) makes equal
keys miss each other and each comes back twice; a key repeated inside one replica's rows comes back
twice too.

Not modelled: cell-level last-write-wins inside a row (the model keeps whole rows, `lww`), and the
merge across replicas itself.
-/

namespace FerrosaRust.RowOrder

/-- A row as the merge sees it: its clustering key, and the write timestamp that decides
last-write-wins. -/
structure Row where
  key : Int
  ts : Nat
  deriving DecidableEq, Repr

/-- Last-write-wins between two versions of one key: the newer wins, and the EARLIER one on a tie
(a stable sort keeps input order, and the fold keeps the earlier row). -/
def lww (earlier later : Row) : Row := if earlier.ts < later.ts then later else earlier

/-- Strictly increasing keys: in order, and no key twice. -/
def StrictlyOrdered (rs : List Row) : Prop := rs.Pairwise (fun a b => a.key < b.key)

instance (rs : List Row) : Decidable (StrictlyOrdered rs) := by
  unfold StrictlyOrdered; infer_instance

/-- Insert one row into a strictly ordered list, folding it into an equal key by `lww`. -/
def ins (r : Row) : List Row → List Row
  | [] => [r]
  | x :: xs =>
    if r.key < x.key then r :: x :: xs
    else if r.key = x.key then lww x r :: xs
    else x :: ins r xs

/-- Sort and fold, one row at a time, earliest first. -/
def sortFold (rs : List Row) : List Row := rs.foldl (fun acc r => ins r acc) []

/-- The model: rows already strictly ordered are returned as they are; otherwise sorted and folded. -/
def ensure (rs : List Row) : List Row :=
  if StrictlyOrdered rs then rs else sortFold rs

theorem lww_cases (x r : Row) : lww x r = x ∨ lww x r = r := by
  unfold lww; split <;> simp

theorem lww_key {x r : Row} (h : r.key = x.key) : (lww x r).key = x.key := by
  rcases lww_cases x r with e | e <;> rw [e]; exact h

theorem lww_ts_ge_left (x r : Row) : x.ts ≤ (lww x r).ts := by
  unfold lww; split <;> omega

theorem lww_ts_ge_right (x r : Row) : r.ts ≤ (lww x r).ts := by
  unfold lww; split <;> omega

/-- What a row of `ins r xs` can be, for a strictly ordered `xs`: `r` itself under a key `xs`
lacked, an untouched row of `xs` under another key, or the fold of `r` into the row of `xs` that
shares its key. -/
theorem mem_ins {r y : Row} : ∀ {xs : List Row}, StrictlyOrdered xs → y ∈ ins r xs →
    (y = r ∧ ∀ x ∈ xs, x.key ≠ r.key) ∨ (y ∈ xs ∧ y.key ≠ r.key) ∨
      (∃ x ∈ xs, x.key = r.key ∧ y = lww x r)
  | [], _, h => by simp [ins] at h; left; simp [h]
  | x :: xs, ho, h => by
    unfold StrictlyOrdered at ho
    rw [List.pairwise_cons] at ho
    by_cases h1 : r.key < x.key
    · simp only [ins, h1, ↓reduceIte, List.mem_cons] at h
      rcases h with h | h | h
      · left; refine ⟨h, ?_⟩
        intro z hz
        rcases List.mem_cons.mp hz with hz | hz
        · subst hz; omega
        · have := ho.1 z hz; omega
      · right; left; subst h; exact ⟨List.mem_cons_self .., by omega⟩
      · right; left; have := ho.1 y h; exact ⟨List.mem_cons_of_mem _ h, by omega⟩
    by_cases h2 : r.key = x.key
    · simp only [ins, h2, Int.lt_irrefl, ↓reduceIte, List.mem_cons] at h
      rcases h with h | h
      · right; right; exact ⟨x, List.mem_cons_self .., h2.symm, h⟩
      · right; left; have := ho.1 y h; exact ⟨List.mem_cons_of_mem _ h, by omega⟩
    · simp only [ins, h1, h2, ↓reduceIte, List.mem_cons] at h
      rcases h with h | h
      · right; left; subst h; exact ⟨List.mem_cons_self .., by omega⟩
      · rcases mem_ins ho.2 h with ⟨e, hn⟩ | ⟨hm, hk⟩ | ⟨z, hz, hzk, e⟩
        · left; refine ⟨e, ?_⟩
          intro z hz
          rcases List.mem_cons.mp hz with hz | hz
          · subst hz; omega
          · exact hn z hz
        · right; left; exact ⟨List.mem_cons_of_mem _ hm, hk⟩
        · right; right; exact ⟨z, List.mem_cons_of_mem _ hz, hzk, e⟩

theorem strictlyOrdered_ins (r : Row) : ∀ {xs : List Row}, StrictlyOrdered xs →
    StrictlyOrdered (ins r xs)
  | [], _ => by simp [ins, StrictlyOrdered]
  | x :: xs, h => by
    have h' := h
    unfold StrictlyOrdered at h ⊢
    rw [List.pairwise_cons] at h
    by_cases h1 : r.key < x.key
    · simp only [ins, h1, ↓reduceIte]
      rw [List.pairwise_cons, List.pairwise_cons]
      refine ⟨?_, h.1, h.2⟩
      intro y hy
      rcases List.mem_cons.mp hy with hy | hy
      · rw [hy]; exact h1
      · have := h.1 y hy; omega
    by_cases h2 : r.key = x.key
    · simp only [ins, h2, Int.lt_irrefl, ↓reduceIte]
      rw [List.pairwise_cons]
      refine ⟨?_, h.2⟩
      intro y hy
      rw [lww_key h2]; exact h.1 y hy
    · simp only [ins, h1, h2, ↓reduceIte]
      rw [List.pairwise_cons]
      refine ⟨?_, strictlyOrdered_ins r h.2⟩
      intro y hy
      rcases mem_ins h.2 hy with ⟨e, _⟩ | ⟨hm, _⟩ | ⟨z, hz, hzk, e⟩
      · rw [e]; omega
      · exact h.1 y hm
      · rw [e, lww_key hzk.symm]; exact h.1 z hz

theorem strictlyOrdered_foldl : ∀ (rs acc : List Row), StrictlyOrdered acc →
    StrictlyOrdered (rs.foldl (fun acc r => ins r acc) acc)
  | [], _, h => h
  | r :: rs, acc, h => strictlyOrdered_foldl rs (ins r acc) (strictlyOrdered_ins r h)

/-- **The output is strictly ordered**: increasing in the key order, so the merge can pair it. -/
theorem strictlyOrdered_ensure (rs : List Row) : StrictlyOrdered (ensure rs) := by
  unfold ensure
  split
  · assumption
  · exact strictlyOrdered_foldl rs [] List.Pairwise.nil

/-- **No key twice** in strictly ordered rows. -/
theorem key_once : ∀ {rs : List Row}, StrictlyOrdered rs → ∀ a ∈ rs, ∀ b ∈ rs,
    a.key = b.key → a = b
  | [], _, a, ha, _, _, _ => by simp at ha
  | x :: xs, h, a, ha, b, hb, hk => by
    unfold StrictlyOrdered at h
    rw [List.pairwise_cons] at h
    rcases List.mem_cons.mp ha with ha | ha <;> rcases List.mem_cons.mp hb with hb | hb
    · rw [ha, hb]
    · have := h.1 b hb; subst ha; omega
    · have := h.1 a ha; subst hb; omega
    · exact key_once h.2 a ha b hb hk

theorem keys_ins {r : Row} {k : Int} : ∀ {xs : List Row},
    (∃ y ∈ ins r xs, y.key = k) ↔ (r.key = k ∨ ∃ y ∈ xs, y.key = k)
  | [] => by simp [ins]
  | x :: xs => by
    by_cases h1 : r.key < x.key
    · simp only [ins, h1, ↓reduceIte, List.mem_cons, exists_eq_or_imp]
    by_cases h2 : r.key = x.key
    · have hk : (lww x r).key = x.key := lww_key h2
      simp only [ins, h2, Int.lt_irrefl, ↓reduceIte, List.mem_cons, exists_eq_or_imp, hk]
      constructor
      · rintro (h | h)
        · exact Or.inl h
        · exact Or.inr (Or.inr h)
      · rintro (h | h | h)
        · exact Or.inl h
        · exact Or.inl h
        · exact Or.inr h
    · simp only [ins, h1, h2, ↓reduceIte, List.mem_cons, exists_eq_or_imp, keys_ins]
      constructor
      · rintro (h | h | h)
        · exact Or.inr (Or.inl h)
        · exact Or.inl h
        · exact Or.inr (Or.inr h)
      · rintro (h | h | h)
        · exact Or.inr (Or.inl h)
        · exact Or.inl h
        · exact Or.inr (Or.inr h)

theorem keys_foldl {k : Int} : ∀ (rs acc : List Row),
    (∃ y ∈ rs.foldl (fun acc r => ins r acc) acc, y.key = k) ↔
      ((∃ y ∈ acc, y.key = k) ∨ ∃ y ∈ rs, y.key = k)
  | [], acc => by simp
  | r :: rs, acc => by
    rw [List.foldl_cons, keys_foldl rs (ins r acc), keys_ins]
    simp only [List.mem_cons, exists_eq_or_imp]
    constructor
    · rintro ((h | h) | h)
      · exact Or.inr (Or.inl h)
      · exact Or.inl h
      · exact Or.inr (Or.inr h)
    · rintro (h | h | h)
      · exact Or.inl (Or.inr h)
      · exact Or.inl (Or.inl h)
      · exact Or.inr h

/-- **Exactly the input's keys**: nothing lost, nothing invented. -/
theorem keys_ensure (rs : List Row) (k : Int) :
    (∃ y ∈ ensure rs, y.key = k) ↔ ∃ y ∈ rs, y.key = k := by
  unfold ensure
  split
  · exact Iff.rfl
  · rw [sortFold, keys_foldl]; simp

/-- The fold's invariant over the rows `src` folded so far into `acc`: every folded key is in
`acc`, and `acc`'s row for a key is at least as new as every folded row with that key. -/
def Inv (acc src : List Row) : Prop :=
  StrictlyOrdered acc ∧ (∀ z ∈ src, ∃ x ∈ acc, x.key = z.key) ∧
    (∀ y ∈ acc, ∀ z ∈ src, z.key = y.key → z.ts ≤ y.ts)

theorem inv_ins {acc src : List Row} (r : Row) (h : Inv acc src) : Inv (ins r acc) (src ++ [r]) := by
  obtain ⟨ho, hcov, hdom⟩ := h
  refine ⟨strictlyOrdered_ins r ho, ?_, ?_⟩
  · intro z hz
    rcases List.mem_append.mp hz with hz | hz
    · obtain ⟨x, hx, hxk⟩ := hcov z hz
      have : ∃ y ∈ ins r acc, y.key = x.key := keys_ins.mpr (Or.inr ⟨x, hx, rfl⟩)
      obtain ⟨y, hy, hyk⟩ := this
      exact ⟨y, hy, hyk.trans hxk⟩
    · rw [List.mem_singleton.mp hz]
      exact keys_ins.mpr (Or.inl rfl)
  · intro y hy z hz hzk
    rcases mem_ins ho hy with ⟨e, hn⟩ | ⟨hm, hk⟩ | ⟨x, hx, hxk, e⟩
    · rcases List.mem_append.mp hz with hz | hz
      · obtain ⟨x, hx, hxk'⟩ := hcov z hz
        exact absurd (hxk'.trans (hzk.trans (congrArg Row.key e))) (hn x hx)
      · rw [List.mem_singleton.mp hz, e]; exact Nat.le_refl _
    · rcases List.mem_append.mp hz with hz | hz
      · exact hdom y hm z hz hzk
      · rw [List.mem_singleton.mp hz] at hzk; exact absurd hzk.symm hk
    · rw [e]
      rcases List.mem_append.mp hz with hz | hz
      · have hkx : z.key = x.key := by rw [hzk, e, lww_key hxk.symm]
        exact Nat.le_trans (hdom x hx z hz hkx) (lww_ts_ge_left x r)
      · rw [List.mem_singleton.mp hz]; exact lww_ts_ge_right x r

theorem inv_foldl : ∀ (rs acc src : List Row), Inv acc src →
    Inv (rs.foldl (fun acc r => ins r acc) acc) (src ++ rs)
  | [], acc, src, h => by simpa using h
  | r :: rs, acc, src, h => by
    have := inv_foldl rs (ins r acc) (src ++ [r]) (inv_ins r h)
    simpa [List.append_assoc] using this

/-- **Last write wins**: each surviving row is at least as new as every input row with its key. -/
theorem newest_survives (rs : List Row) : ∀ y ∈ ensure rs, ∀ z ∈ rs,
    z.key = y.key → z.ts ≤ y.ts := by
  unfold ensure
  split
  · rename_i h
    intro y hy z hz hk
    rw [key_once h z hz y hy hk]; exact Nat.le_refl _
  · have := inv_foldl rs [] [] ⟨List.Pairwise.nil, by simp, by simp⟩
    simp only [List.nil_append] at this
    exact this.2.2

end FerrosaRust.RowOrder
