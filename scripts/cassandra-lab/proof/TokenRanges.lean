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

import Std.Tactic

/-! Deterministic assignments for arbitrary positive N nodes and V vnodes/node.
The only capacity assumption is N * V ≤ 2^64.  Fresh empty rings only.
Cassandra range ownership uses (previous endpoint, current endpoint]. -/
namespace LabTokens

def ringSize : Nat := 18446744073709551616

def boundary (slots i : Nat) : Nat := i * ringSize / slots

def inRange (slots i t : Nat) : Prop := boundary slots i ≤ t ∧ t < boundary slots (i + 1)

def token (slots i : Nat) : Int := (boundary slots (i + 1) : Int) - 1 - 9223372036854775808

def slot (nodes node vnode : Nat) : Nat := node + nodes * vnode

theorem boundary_zero (slots : Nat) : boundary slots 0 = 0 := by simp [boundary]

theorem boundary_total (slots : Nat) (hs : 0 < slots) : boundary slots slots = ringSize := by
  unfold boundary
  exact Nat.mul_div_cancel_left ringSize hs

theorem boundary_mono (slots i j : Nat) (h : i ≤ j) : boundary slots i ≤ boundary slots j :=
  Nat.div_le_div_right (Nat.mul_le_mul_right ringSize h)

theorem boundary_strict (slots i j : Nat) (hs : 0 < slots) (cap : slots ≤ ringSize)
    (h : i < j) : boundary slots i < boundary slots j := by
  have h1 : i * ringSize + slots ≤ i * ringSize + ringSize := Nat.add_le_add_left cap _
  have h2 : i * ringSize + ringSize ≤ j * ringSize := by
    calc
      i * ringSize + ringSize = (i + 1) * ringSize := by rw [Nat.add_mul]; simp
      _ ≤ j * ringSize := Nat.mul_le_mul_right ringSize h
  have hd := Nat.div_le_div_right (c := slots) (Nat.le_trans h1 h2)
  rw [Nat.add_div_right _ hs] at hd
  unfold boundary
  omega

-- Induction proves coverage for any prefix; no enumeration of token positions.
theorem prefix_coverage (slots k t : Nat) (ht : t < boundary slots k) :
    ∃ i, i < k ∧ inRange slots i t := by
  induction k with
  | zero => simp [boundary] at ht
  | succ k ih =>
    by_cases h : t < boundary slots k
    · obtain ⟨i, hi, ir⟩ := ih h
      exact ⟨i, by omega, ir⟩
    · exact ⟨k, by omega, by unfold inRange; omega⟩

theorem ranges_cover_the_ring (slots t : Nat) (hs : 0 < slots) (ht : t < ringSize) :
    ∃ i, i < slots ∧ inRange slots i t := by
  apply prefix_coverage
  rw [boundary_total slots hs]
  exact ht

theorem ranges_are_disjoint (slots i j t : Nat)
    (a : inRange slots i t) (b : inRange slots j t) : i = j := by
  rcases a with ⟨al, ah⟩
  rcases b with ⟨bl, bh⟩
  by_cases h : i < j
  · have hm := boundary_mono slots (i + 1) j h
    omega
  · by_cases h2 : j < i
    · have hm := boundary_mono slots (j + 1) i h2
      omega
    · omega

theorem tokens_are_signed_64_bit (slots i : Nat)
    (hs : 0 < slots) (cap : slots ≤ ringSize) (hi : i < slots) :
    -9223372036854775808 ≤ token slots i ∧ token slots i ≤ 9223372036854775807 := by
  have hlo := boundary_strict slots 0 (i + 1) hs cap (by omega)
  rw [boundary_zero] at hlo
  have hhi := boundary_mono slots (i + 1) slots hi
  rw [boundary_total slots hs] at hhi
  unfold token ringSize at *
  omega

theorem token_assignments_are_injective (slots i j : Nat)
    (hs : 0 < slots) (cap : slots ≤ ringSize)
    (h : token slots i = token slots j) : i = j := by
  unfold token at h
  by_cases hij : i < j
  · have hm := boundary_strict slots (i + 1) (j + 1) hs cap (by omega)
    omega
  · by_cases hji : j < i
    · have hm := boundary_strict slots (j + 1) (i + 1) hs cap (by omega)
      omega
    · omega

theorem node_vnode_coordinates_cover_slots (nodes vnodes i : Nat)
    (hn : 0 < nodes) (hi : i < nodes * vnodes) :
    i % nodes < nodes ∧ i / nodes < vnodes ∧ slot nodes (i % nodes) (i / nodes) = i := by
  refine ⟨Nat.mod_lt _ hn, ?_, Nat.mod_add_div _ _⟩
  apply (Nat.div_lt_iff_lt_mul hn).mpr
  simpa [Nat.mul_comm] using hi

theorem node_vnode_assignment_is_injective (nodes a b x y : Nat)
    (hn : 0 < nodes) (ha : a < nodes) (hb : b < nodes)
    (h : slot nodes a x = slot nodes b y) : a = b ∧ x = y := by
  have hab := congrArg (fun z => z % nodes) h
  simp [slot, Nat.add_mod, Nat.mod_eq_of_lt ha, Nat.mod_eq_of_lt hb] at hab
  have hxy : nodes * x = nodes * y := by
    unfold slot at h
    rw [hab] at h
    exact Nat.add_left_cancel h
  exact ⟨hab, Nat.eq_of_mul_eq_mul_left hn hxy⟩

theorem every_node_vnode_slot_is_valid (nodes vnodes node vnode : Nat)
    (hn : node < nodes) (hv : vnode < vnodes) : slot nodes node vnode < nodes * vnodes := by
  have hm : nodes * (vnode + 1) ≤ nodes * vnodes := Nat.mul_le_mul_left nodes hv
  have ha : node + nodes * vnode < nodes + nodes * vnode := Nat.add_lt_add_right hn _
  unfold slot
  rw [Nat.mul_add] at hm
  omega

def assignedTokens (nodes vnodes node : Nat) : List Int :=
  List.ofFn (fun v : Fin vnodes => token (nodes * vnodes) (slot nodes node v.val))

theorem every_node_has_v_assignments (nodes vnodes node : Nat) :
    (assignedTokens nodes vnodes node).length = vnodes := by simp [assignedTokens]

def cassandraOwns (slots i : Nat) (t : Int) : Prop :=
  if i = 0 then token slots (slots - 1) < t ∨ t ≤ token slots 0
  else token slots (i - 1) < t ∧ t ≤ token slots i

theorem final_endpoint_is_max (slots : Nat) (hs : 0 < slots) :
    token slots (slots - 1) = 9223372036854775807 := by
  have h : slots - 1 + 1 = slots := by omega
  unfold token
  rw [h, boundary_total slots hs]
  rfl

theorem range_matches_cassandra (slots i t : Nat) (hs : 0 < slots) (ht : t < ringSize) :
    inRange slots i t ↔ cassandraOwns slots i ((t : Int) - 9223372036854775808) := by
  by_cases h : i = 0
  · subst i
    change (boundary slots 0 ≤ t ∧ t < boundary slots 1) ↔
      (token slots (slots - 1) < (t : Int) - 9223372036854775808 ∨
       (t : Int) - 9223372036854775808 ≤ token slots 0)
    rw [final_endpoint_is_max slots hs, boundary_zero]
    unfold token ringSize at *
    simp only [Nat.zero_add] at *
    omega
  · simp only [cassandraOwns, h, ↓reduceIte]
    have prev : i - 1 + 1 = i := by omega
    unfold token inRange
    rw [prev]
    omega

theorem every_signed_token_has_exactly_one_vnode (slots : Nat) (hs : 0 < slots) (t : Int)
    (lo : -9223372036854775808 ≤ t) (hi : t ≤ 9223372036854775807) :
    ∃ i, i < slots ∧ cassandraOwns slots i t ∧
      ∀ j, j < slots → cassandraOwns slots j t → j = i := by
  let u := (t + 9223372036854775808).toNat
  have hu : (u : Int) = t + 9223372036854775808 := Int.toNat_of_nonneg (by omega)
  have bound : u < ringSize := by unfold ringSize; omega
  have translate : (u : Int) - 9223372036854775808 = t := by omega
  obtain ⟨i, ib, ir⟩ := ranges_cover_the_ring slots u hs bound
  have equiv := range_matches_cassandra slots i u hs bound
  rw [translate] at equiv
  refine ⟨i, ib, equiv.mp ir, ?_⟩
  intro j jb jr
  have jm := range_matches_cassandra slots j u hs bound
  rw [translate] at jm
  exact ranges_are_disjoint slots j i u (jm.mpr jr) ir

theorem ranges_differ_in_size_by_at_most_one (slots i : Nat) (hs : 0 < slots) :
    ringSize / slots ≤ boundary slots (i + 1) - boundary slots i ∧
    boundary slots (i + 1) - boundary slots i ≤ ringSize / slots + 1 := by
  unfold boundary
  rw [Nat.add_mul]
  simp only [Nat.one_mul]
  rw [Nat.add_div hs]
  simp only [Nat.add_assoc, Nat.add_sub_cancel_left]
  split <;> omega

theorem every_signed_token_has_exactly_one_node_vnode
    (nodes vnodes : Nat) (hn : 0 < nodes) (hv : 0 < vnodes) (t : Int)
    (lo : -9223372036854775808 ≤ t) (hi : t ≤ 9223372036854775807) :
    ∃ node, node < nodes ∧ ∃ vnode, vnode < vnodes ∧
      cassandraOwns (nodes * vnodes) (slot nodes node vnode) t ∧
      ∀ otherNode otherVnode, otherNode < nodes → otherVnode < vnodes →
        cassandraOwns (nodes * vnodes) (slot nodes otherNode otherVnode) t →
        otherNode = node ∧ otherVnode = vnode := by
  have hs := Nat.mul_pos hn hv
  obtain ⟨i, ib, ir, unique⟩ := every_signed_token_has_exactly_one_vnode (nodes * vnodes) hs t lo hi
  obtain ⟨nb, vb, coords⟩ := node_vnode_coordinates_cover_slots nodes vnodes i hn ib
  refine ⟨i % nodes, nb, i / nodes, vb, ?_, ?_⟩
  · rw [coords]
    exact ir
  · intro otherNode otherVnode onb ovb own
    have otherBound := every_node_vnode_slot_is_valid nodes vnodes otherNode otherVnode onb ovb
    have eq := unique (slot nodes otherNode otherVnode) otherBound own
    rw [← coords] at eq
    exact node_vnode_assignment_is_injective nodes otherNode (i % nodes) otherVnode (i / nodes) hn onb nb eq

#print axioms every_signed_token_has_exactly_one_vnode
#print axioms token_assignments_are_injective
#print axioms node_vnode_coordinates_cover_slots
#print axioms node_vnode_assignment_is_injective
#print axioms every_signed_token_has_exactly_one_node_vnode
#print axioms ranges_differ_in_size_by_at_most_one
end LabTokens
