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
  Deterministic full-text ranking
  ==============================

  Model of the score-ordering contract used by Ferrosa's full-text search:

  * rank is score descending, then doc key ascending;
  * the comparator is a total order, so no hash/arrival order can leak into
    the result;
  * top-k keeps the best k hits;
  * merging ranked lists preserves rank order.

  The model is intentionally core-only. BM25 arithmetic, analyzers, postings,
  and query parsing are outside this module; scores are natural numbers.
-/

import Ferrosa.Core

namespace Ferrosa.Index.FullText

structure Hit where
  score : Nat
  docKey : Nat
  deriving DecidableEq, Repr

/-- Rank order: score descending, then doc key ascending. -/
def rankLE (a b : Hit) : Bool :=
  decide (b.score < a.score ∨ (a.score = b.score ∧ a.docKey ≤ b.docKey))

/-- The canonical ranking of a hit multiset. -/
def rank (xs : List Hit) : List Hit :=
  xs.mergeSort rankLE

/-- The first `k` hits in rank order. -/
def topK (k : Nat) (xs : List Hit) : List Hit :=
  (rank xs).take k

/-- Merge of two already-ranked lists. -/
def mergeSorted (xs ys : List Hit) : List Hit :=
  xs.merge ys rankLE

/-- Score-descending order, the property callers observe. -/
def ScoreDesc (xs : List Hit) : Prop :=
  xs.Pairwise (fun a b => b.score ≤ a.score)

/-- Score order is the primary component of rank order. -/
theorem rankLE_score {a b : Hit} (h : rankLE a b = true) : b.score ≤ a.score := by
  simp [rankLE] at h
  omega

/-- Rank order is reflexive. -/
theorem rankLE_refl (a : Hit) : rankLE a a = true := by
  simp [rankLE]

/-- Rank order is transitive. -/
theorem rankLE_trans (a b c : Hit)
    (hab : rankLE a b = true) (hbc : rankLE b c = true) : rankLE a c = true := by
  simp [rankLE] at hab hbc ⊢
  omega

/-- Equal-ranked hits are identical. -/
theorem rankLE_antisymm {a b : Hit}
    (hab : rankLE a b = true) (hba : rankLE b a = true) : a = b := by
  simp [rankLE] at hab hba
  cases a with
  | mk sa ka =>
    cases b with
    | mk sb kb =>
      simp at hab hba ⊢
      omega

/-- Any two hits are comparable in rank order. -/
theorem rankLE_total (a b : Hit) : (rankLE a b || rankLE b a) = true := by
  simp [rankLE]
  by_cases h : a.score = b.score
  · by_cases k : a.docKey ≤ b.docKey
    · exact Or.inl (Or.inr ⟨h, k⟩)
    · exact Or.inr (Or.inr ⟨h.symm, by omega⟩)
  · rcases Nat.lt_or_gt_of_ne h with hlt | hgt
    · exact Or.inr (Or.inl hlt)
    · exact Or.inl (Or.inl hgt)

/-- Ranking produces a sorted list. -/
theorem rank_sorted (xs : List Hit) :
    (rank xs).Pairwise (fun a b => rankLE a b = true) := by
  exact List.pairwise_mergeSort rankLE_trans rankLE_total xs

/-- Ranking preserves the input multiset. -/
theorem rank_perm (xs : List Hit) : (rank xs).Perm xs := by
  exact List.mergeSort_perm xs rankLE

/-- An already-ranked sublist remains in order after ranking. -/
theorem rank_stable {xs ys : List Hit}
    (sorted : ys.Pairwise (fun a b => rankLE a b = true))
    (sub : ys.Sublist xs) : ys.Sublist (rank xs) := by
  exact List.sublist_mergeSort rankLE_trans rankLE_total sorted sub

/-- Ranking is independent of input/arrival order. -/
theorem rank_deterministic {xs ys : List Hit} (h : xs.Perm ys) : rank xs = rank ys := by
  apply List.Perm.eq_of_pairwise
  · intro a b _ _ hab hba
    exact rankLE_antisymm hab hba
  · exact rank_sorted xs
  · exact rank_sorted ys
  · exact (rank_perm xs).trans (h.trans (rank_perm ys).symm)

/-- Top-k returns exactly the requested bounded length. -/
theorem topK_length (k : Nat) (xs : List Hit) :
    (topK k xs).length = min k xs.length := by
  simp [topK, rank, List.length_take]

/-- Every retained top-k hit ranks at least as well as every discarded hit. -/
theorem topK_best {k : Nat} {xs : List Hit} {x y : Hit}
    (hx : x ∈ topK k xs) (hy : y ∈ xs) (hy' : y ∉ topK k xs) :
    rankLE x y = true := by
  let ranked := rank xs
  have hy_ranked : y ∈ ranked := (rank_perm xs).mem_iff.mpr hy
  have hy_drop : y ∈ ranked.drop k := by
    have hsplit : y ∈ ranked.take k ++ ranked.drop k := by
      simpa [List.take_append_drop] using hy_ranked
    rcases List.mem_append.mp hsplit with htake | hdrop
    · exact (hy' htake).elim
    · exact hdrop
  exact List.Pairwise.rel_of_mem_take_of_mem_drop (R := fun a b => rankLE a b = true) (rank_sorted xs) hx hy_drop

/-- Top-k is independent of input/arrival order. -/
theorem topK_deterministic (k : Nat) {xs ys : List Hit} (h : xs.Perm ys) :
    topK k xs = topK k ys := by
  simp [topK, rank_deterministic h]

/-- Top-k preserves score-descending order. -/
theorem topK_score_order (k : Nat) (xs : List Hit) : ScoreDesc (topK k xs) := by
  exact (rank_sorted xs).take.imp (fun h => rankLE_score h)

/-- Merging ranked lists preserves rank order. -/
theorem mergeSorted_sorted {xs ys : List Hit}
    (hxs : xs.Pairwise (fun a b => rankLE a b = true))
    (hys : ys.Pairwise (fun a b => rankLE a b = true)) :
    (mergeSorted xs ys).Pairwise (fun a b => rankLE a b = true) := by
  exact List.pairwise_merge rankLE_trans rankLE_total xs ys hxs hys

/-- Merging ranked lists preserves the input multiset. -/
theorem mergeSorted_perm (xs ys : List Hit) :
    (mergeSorted xs ys).Perm (xs ++ ys) := by
  exact List.merge_perm_append rankLE

/-- Merging ranked lists preserves score-descending order. -/
theorem mergeSorted_score_order {xs ys : List Hit}
    (hxs : xs.Pairwise (fun a b => rankLE a b = true))
    (hys : ys.Pairwise (fun a b => rankLE a b = true)) :
    ScoreDesc (mergeSorted xs ys) := by
  exact (mergeSorted_sorted hxs hys).imp (fun h => rankLE_score h)

end Ferrosa.Index.FullText
