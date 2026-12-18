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
  Accord dep-wait graph: the single cycle search (t_41fc23b5, CL-103)
  ====================================================================

  Rust: `ferrosa-cluster/src/accord/dep_wait.rs`, `DepWaitGraph::register_waits` and
  `find_cycle_through`.

  `register_waits` adds every edge `waiter -> dep` for the dependencies a transaction parks
  on, then searches ONCE: forward from the newly added dependencies along `waiting_on`,
  backward from the waiter along `waited_by`, until the two sides meet (a cycle) or one
  side is exhausted (none). It used to run a fresh full DFS per dependency.

  This file proves the two facts that make the cheaper search correct, over an abstract
  graph (a list of `(waiter, dep)` edges) rather than extracted code: the Rust search uses
  `std::collections::HashMap`/`HashSet`, which the Charon/Aeneas extraction in
  `verification/lean4-rust` does not model. The tie to the Rust is the proptest
  `dep_wait::tests::register_waits_refuses_exactly_what_a_naive_full_dfs_refuses`, which
  checks the Rust answer against a naive whole-graph DFS on every generated sequence.

  1. `cycle_iff_seed_reaches_waiter`: if the graph was acyclic, adding the waiter's edges
     creates a cycle IFF some added dependency already reaches the waiter. So searching
     only from the added edges, only for the waiter, is complete and sound.
  2. The search's stopping rules are sound and its visits are bounded by reachability:
     a meeting node proves a path (`meet_proves_reach`); an exhausted forward side that
     never visited the waiter proves there is none (`forward_exhausted_refutes`), and
     symmetrically backward (`backward_exhausted_refutes`); and expanding a node keeps
     each side's visited set inside the nodes reachable from (or reaching) its start
     (`expand_forward_stays_reachable`, `expand_backward_stays_reachable`), so a search
     never visits a node outside those sets.
-/

namespace Ferrosa.Accord.DepWaitCycle

/-- An edge `(a, b)`: transaction `a` waits on transaction `b`. -/
abbrev Edge := Nat × Nat

/-- A nonempty walk `a -> ... -> b` along the edges of `g`. -/
inductive Path (g : List Edge) : Nat → Nat → Prop
  | edge {a b : Nat} : (a, b) ∈ g → Path g a b
  | step {a b c : Nat} : (a, b) ∈ g → Path g b c → Path g a c

/-- Reflexive reachability. -/
def Reaches (g : List Edge) (a b : Nat) : Prop := a = b ∨ Path g a b

/-- No transaction waits on itself, directly or transitively. -/
def Acyclic (g : List Edge) : Prop := ∀ a, ¬ Path g a a

/-- The graph after `waiter` registers waits on `seeds`. -/
def addWaits (g : List Edge) (waiter : Nat) (seeds : List Nat) : List Edge :=
  g ++ seeds.map (fun s => (waiter, s))

theorem path_trans {g : List Edge} {a b c : Nat} (h₁ : Path g a b) (h₂ : Path g b c) :
    Path g a c := by
  induction h₁ with
  | edge he => exact Path.step he h₂
  | step he _ ih => exact Path.step he (ih h₂)

theorem reaches_trans {g : List Edge} {a b c : Nat} (h₁ : Reaches g a b) (h₂ : Reaches g b c) :
    Reaches g a c := by
  rcases h₁ with rfl | p₁
  · exact h₂
  · rcases h₂ with rfl | p₂
    · exact Or.inr p₁
    · exact Or.inr (path_trans p₁ p₂)

theorem path_mono {g h : List Edge} {a b : Nat} (hp : Path g a b) : Path (g ++ h) a b := by
  induction hp with
  | edge he => exact Path.edge (List.mem_append.mpr (Or.inl he))
  | step he _ ih => exact Path.step (List.mem_append.mpr (Or.inl he)) ih

theorem mem_addWaits {g : List Edge} {w : Nat} {seeds : List Nat} {a b : Nat}
    (he : (a, b) ∈ addWaits g w seeds) : (a, b) ∈ g ∨ (a = w ∧ b ∈ seeds) := by
  unfold addWaits at he
  rcases List.mem_append.mp he with hg | hn
  · exact Or.inl hg
  · obtain ⟨s, hs, heq⟩ := List.mem_map.mp hn
    cases heq
    exact Or.inr ⟨rfl, hs⟩

/-- Decomposition: a walk in the extended graph either stays in `g`, or it reaches the
    waiter and ends on a pure-`g` walk from some added dependency. -/
theorem path_addWaits_split {g : List Edge} {w : Nat} {seeds : List Nat} {a b : Nat}
    (hp : Path (addWaits g w seeds) a b) :
    Path g a b ∨ (Reaches (addWaits g w seeds) a w ∧ ∃ s, s ∈ seeds ∧ Reaches g s b) := by
  induction hp with
  | @edge x y he =>
    rcases mem_addWaits he with hg | ⟨rfl, hs⟩
    · exact Or.inl (Path.edge hg)
    · exact Or.inr ⟨Or.inl rfl, y, hs, Or.inl rfl⟩
  | @step x y z he _ ih =>
    rcases mem_addWaits he with hg | ⟨rfl, hs⟩
    · rcases ih with hpg | ⟨hrw, s, hs, hrs⟩
      · exact Or.inl (Path.step hg hpg)
      · refine Or.inr ⟨?_, s, hs, hrs⟩
        have hxy : Path (addWaits g w seeds) x y :=
          Path.edge (List.mem_append.mpr (Or.inl hg))
        rcases hrw with rfl | hpw
        · exact Or.inr hxy
        · exact Or.inr (path_trans hxy hpw)
    · rcases ih with hpg | ⟨_, s, hs', hrs⟩
      · exact Or.inr ⟨Or.inl rfl, y, hs, Or.inr hpg⟩
      · exact Or.inr ⟨Or.inl rfl, s, hs', hrs⟩

/-- **Correctness of searching only from the added edges for the waiter.** If the graph
    was acyclic, registering `waiter`'s waits on `seeds` creates a cycle exactly when one
    of the seeds already reaches the waiter (or is the waiter itself). -/
theorem cycle_iff_seed_reaches_waiter {g : List Edge} {w : Nat} {seeds : List Nat}
    (hacyc : Acyclic g) :
    (∃ a, Path (addWaits g w seeds) a a) ↔ ∃ s, s ∈ seeds ∧ Reaches g s w := by
  constructor
  · rintro ⟨a, hp⟩
    rcases path_addWaits_split hp with hpg | ⟨hrw, s, hs, hrs⟩
    · exact absurd hpg (hacyc a)
    · rcases hrw with rfl | hpw
      · exact ⟨s, hs, hrs⟩
      · rcases path_addWaits_split hpw with hpg | ⟨_, s', hs', hrs'⟩
        · exact ⟨s, hs, reaches_trans hrs (Or.inr hpg)⟩
        · exact ⟨s', hs', hrs'⟩
  · rintro ⟨s, hs, hrs⟩
    refine ⟨w, ?_⟩
    have hws : (w, s) ∈ addWaits g w seeds :=
      List.mem_append.mpr (Or.inr (List.mem_map.mpr ⟨s, hs, rfl⟩))
    rcases hrs with rfl | hp
    · exact Path.edge hws
    · exact Path.step hws (path_mono hp)

/-! ## The bidirectional search's stopping rules and visit bound

A side's visited set is modelled as a predicate. The forward side starts from the seeds
and follows `waiting_on` (edges `(n, m)`); the backward side starts from the waiter and
follows `waited_by` (edges `(m, n)` read backwards). -/

/-- Nodes reachable from some seed: everything the forward side may visit. -/
def ForwardReach (g : List Edge) (seeds : List Nat) (n : Nat) : Prop :=
  ∃ s, s ∈ seeds ∧ Reaches g s n

/-- Nodes that reach the waiter: everything the backward side may visit. -/
def BackwardReach (g : List Edge) (w : Nat) (n : Nat) : Prop := Reaches g n w

/-- A node visited by both sides proves a seed reaches the waiter: a meeting is a cycle. -/
theorem meet_proves_reach {g : List Edge} {w : Nat} {seeds : List Nat}
    {F B : Nat → Prop} (hF : ∀ n, F n → ForwardReach g seeds n)
    (hB : ∀ n, B n → BackwardReach g w n) {n : Nat} (hf : F n) (hb : B n) :
    ∃ s, s ∈ seeds ∧ Reaches g s w := by
  obtain ⟨s, hs, hsn⟩ := hF n hf
  exact ⟨s, hs, reaches_trans hsn (hB n hb)⟩

theorem closed_contains_reach {g : List Edge} {V : Nat → Prop}
    (hclosed : ∀ n m, V n → (n, m) ∈ g → V m) {a b : Nat} (ha : V a) (hp : Path g a b) :
    V b := by
  induction hp with
  | edge he => exact hclosed _ _ ha he
  | step he _ ih => exact ih (hclosed _ _ ha he)

/-- An EXHAUSTED forward side (it holds every seed, and every visited node's successors
    are visited) that never visited the waiter proves no seed reaches it: answering
    "no cycle" when the forward stack empties is sound. -/
theorem forward_exhausted_refutes {g : List Edge} {w : Nat} {seeds : List Nat}
    {F : Nat → Prop} (hseeds : ∀ s, s ∈ seeds → F s)
    (hclosed : ∀ n m, F n → (n, m) ∈ g → F m) (hw : ¬ F w) :
    ¬ ∃ s, s ∈ seeds ∧ Reaches g s w := by
  rintro ⟨s, hs, hrs⟩
  rcases hrs with rfl | hp
  · exact hw (hseeds _ hs)
  · exact hw (closed_contains_reach hclosed (hseeds s hs) hp)

/-- The mirror: an exhausted backward side (it holds the waiter, and every visited
    node's waiters are visited) that never visited a seed proves no seed reaches the
    waiter. -/
theorem backward_exhausted_refutes {g : List Edge} {w : Nat} {seeds : List Nat}
    {B : Nat → Prop} (hw : B w) (hclosed : ∀ n m, B n → (m, n) ∈ g → B m)
    (hseeds : ∀ s, s ∈ seeds → ¬ B s) :
    ¬ ∃ s, s ∈ seeds ∧ Reaches g s w := by
  have back : ∀ a b, Path g a b → B b → B a := by
    intro a b hp
    induction hp with
    | edge he => exact fun hb => hclosed _ _ hb he
    | step he _ ih => exact fun hc => hclosed _ _ (ih hc) he
  rintro ⟨s, hs, hrs⟩
  rcases hrs with rfl | hp
  · exact hseeds _ hs hw
  · exact hseeds s hs (back _ _ hp hw)

/-- Expanding a forward-visited node adds only its successors, so the forward visited set
    never leaves the nodes reachable from the seeds: forward visits are bounded by them. -/
theorem expand_forward_stays_reachable {g : List Edge} {seeds : List Nat}
    {F : Nat → Prop} (hF : ∀ n, F n → ForwardReach g seeds n) {n : Nat} (hn : F n) :
    ∀ m, (F m ∨ (n, m) ∈ g) → ForwardReach g seeds m := by
  rintro m (hm | he)
  · exact hF m hm
  · obtain ⟨s, hs, hsn⟩ := hF n hn
    exact ⟨s, hs, reaches_trans hsn (Or.inr (Path.edge he))⟩

/-- Expanding a backward-visited node adds only the transactions waiting on it, so the
    backward visited set never leaves the nodes that reach the waiter. -/
theorem expand_backward_stays_reachable {g : List Edge} {w : Nat}
    {B : Nat → Prop} (hB : ∀ n, B n → BackwardReach g w n) {n : Nat} (hn : B n) :
    ∀ m, (B m ∨ (m, n) ∈ g) → BackwardReach g w m := by
  rintro m (hm | he)
  · exact hB m hm
  · exact reaches_trans (Or.inr (Path.edge he)) (hB n hn)

end Ferrosa.Accord.DepWaitCycle
