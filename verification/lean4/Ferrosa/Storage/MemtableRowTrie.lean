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
  The memtable's row trie: same rows, same order as the sorted-Vec merge it replaced
  ================================================================================

  A memtable partition kept its clustered rows in a sorted `Vec`, so a row whose clustering key
  landed mid-partition moved the partition's tail: O(N) per write (t_1150572d). The rows now live in
  a byte trie keyed by `ClusteringComparator::encode_sort_key` (`ferrosa-storage/src/memtable/
  row_trie.rs`). Its leaves are short sorted runs and its inner nodes branch on one sort-key byte, so
  a write touches one leaf.

  This is a model, not an extraction: the trie lives behind `Arc` and `RwLock` and calls a
  comparator closure, none of which the Aeneas pipeline in `verification/lean4-rust` extracts. The shipping
  code is tied to the model by a proptest (`memtable::mem_partition::tests`) that runs the trie and
  the sorted-`Vec` reference (`merge_row_into_partition`) side by side on random writes and checks
  contents, point and slice reads, size accounting and the shape invariants after every write.

  What is proved here:

  * **Trie order is comparator order.** Two keys that agree on a prefix and differ at the next byte
    compare as those bytes do, and a prefix sorts before every extension of it, so the trie's in-order
    walk (value, then children by byte, each leaf in order) is sorted lexicographically by sort key.
    Because `encode_sort_key` is an order embedding of the clustering comparator, sorted by sort key
    is sorted by the comparator.
  * **Contents are the reference merge.** The trie's in-order rows are a sequence of leaf segments;
    a write lands in the one segment whose key range holds it, and a write into one segment of a
    sorted list equals the reference merge into the whole list. Splitting a full leaf, or moving it
    under a new inner node, regroups segments without changing the rows. So after any sequence of
    writes the trie holds exactly what the sorted-`Vec` merge holds.
  * **A tie keeps the tombstone.** Both merges resolve an existing row with the same cell rule, so
    an equal-timestamp delete beats the value in the trie exactly as it did in the `Vec`.
-/
import Ferrosa.Storage.Tombstone

namespace Ferrosa.Storage.MemtableRowTrie

open Ferrosa.Storage.Tombstone (Obs merge_tombstone_wins_tie)

/-! ## Sort keys and their order

A sort key is the byte string `encode_sort_key` produces. Bytes are modelled as `Nat`; nothing here
depends on their range. `cmpKey` is lexicographic comparison, which is what the trie's byte routing
computes.
-/

abbrev Key := List Nat

/-- Lexicographic comparison of two sort keys. -/
def cmpKey : Key → Key → Ordering
  | [], [] => .eq
  | [], _ :: _ => .lt
  | _ :: _, [] => .gt
  | a :: as, b :: bs => if a < b then .lt else if b < a then .gt else cmpKey as bs

/-- A key compares equal to itself. -/
theorem cmpKey_self (k : Key) : cmpKey k k = .eq := by
  induction k with
  | nil => rfl
  | cons a as ih => simp [cmpKey, ih]

/-- Keys compare equal exactly when they are the same bytes: the order is total and no two
    distinct keys tie, which is why a stored row is found by key alone. -/
theorem cmpKey_eq_iff (a b : Key) : cmpKey a b = .eq ↔ a = b := by
  induction a generalizing b with
  | nil => cases b <;> simp [cmpKey]
  | cons x xs ih =>
    cases b with
    | nil => simp [cmpKey]
    | cons y ys =>
      simp only [cmpKey]
      by_cases hxy : x < y
      · simp [hxy]; omega
      · by_cases hyx : y < x
        · simp [hxy, hyx]; omega
        · have : x = y := by omega
          subst this
          simp [ih]

/-- The comparison is antisymmetric: `a` before `b` is `b` after `a`. -/
theorem cmpKey_swap_lt (a b : Key) : cmpKey a b = .lt ↔ cmpKey b a = .gt := by
  induction a generalizing b with
  | nil => cases b <;> simp [cmpKey]
  | cons x xs ih =>
    cases b with
    | nil => simp [cmpKey]
    | cons y ys =>
      simp only [cmpKey]
      by_cases hxy : x < y
      · have : ¬ y < x := by omega
        simp [hxy, this]
      · by_cases hyx : y < x
        · simp [hxy, hyx]
        · simp [hxy, hyx, ih]

/-- The comparison is transitive, so a sorted run is sorted pairwise. -/
theorem cmpKey_lt_trans (a b c : Key) (hab : cmpKey a b = .lt) (hbc : cmpKey b c = .lt) :
    cmpKey a c = .lt := by
  induction a generalizing b c with
  | nil => cases c with
    | nil => cases b <;> simp [cmpKey] at hab hbc
    | cons _ _ => rfl
  | cons x xs ih =>
    cases b with
    | nil => simp [cmpKey] at hab
    | cons y ys =>
      cases c with
      | nil => simp [cmpKey] at hbc
      | cons z zs =>
        simp only [cmpKey] at hab hbc ⊢
        by_cases hxy : x < y
        · have : x < z := by
            by_cases hyz : y < z
            · omega
            · by_cases hzy : z < y
              · simp [hyz, hzy] at hbc
              · omega
          simp [this]
        · by_cases hyx : y < x
          · simp [hxy, hyx] at hab
          · have hx : x = y := by omega
            subst hx
            simp [hxy] at hab
            by_cases hxz : x < z
            · simp [hxz]
            · by_cases hzx : z < x
              · simp [hxz, hzx] at hbc
              · simp [hxz, hzx] at hbc ⊢
                exact ih ys zs hab hbc

/-- No key sorts before itself. -/
theorem cmpKey_lt_irrefl (a : Key) : cmpKey a a ≠ .lt := by
  simp [cmpKey_self]

/-! ## Trie order is lexicographic order

An inner node at depth `d` holds rows whose keys share a `d`-byte prefix `p`. Its value is the row
whose key is exactly `p`; its children are ordered by the byte at `d`. These two lemmas are the whole
reason the in-order walk is sorted.
-/

/-- **Keys that agree up to a byte compare as that byte does.** Children ordered by their byte at
    the node's depth are ordered by key. -/
theorem prefix_then_smaller_byte_is_less (p as bs : Key) (x y : Nat) (h : x < y) :
    cmpKey (p ++ x :: as) (p ++ y :: bs) = .lt := by
  induction p with
  | nil => simp [cmpKey, h]
  | cons a rest ih => simp [cmpKey, ih]

/-- **A prefix sorts before every extension of it.** An inner node's value comes before its
    children. -/
theorem prefix_is_less_than_extension (p bs : Key) (y : Nat) :
    cmpKey p (p ++ y :: bs) = .lt := by
  induction p with
  | nil => simp [cmpKey]
  | cons a rest ih => simp [cmpKey, ih]

/-- The comparator bridge: when the clustering comparator is the sort-key order pulled back
    through `encode_sort_key` (`ClusteringComparator::encode_sort_key`'s contract, proptested in
    `ferrosa-common/tests/clustering_order_tests.rs`), a list sorted by sort key is sorted by the
    comparator and back. -/
theorem sorted_by_key_iff_sorted_by_comparator {C : Type} (enc : C → Key)
    (compare : C → C → Ordering) (embedding : ∀ a b, compare a b = cmpKey (enc a) (enc b))
    (l : List C) :
    l.Pairwise (fun a b => compare a b = .lt) ↔ l.Pairwise (fun a b => cmpKey (enc a) (enc b) = .lt) := by
  simp [embedding]

/-! ## Rows and the reference merge

A row is its sort key and one cell, merged by the corpus's cell rule (`Tombstone.Obs.merge`: newer
timestamp, then tombstone over value). One cell stands for each of a row's cells: the trie never
looks inside a row, it only decides which stored row a written row merges into, and both stores
then call the same `merge_into_existing_row`.
-/

structure Row where
  key : Key
  cell : Obs
  deriving DecidableEq, Repr

/-- The sorted-`Vec` merge (`merge_row_into_partition`): find the row's position by key; merge into
    an equal key, else insert there. -/
def refUpsert : List Row → Row → List Row
  | [], r => [r]
  | x :: xs, r =>
    match cmpKey r.key x.key with
    | .lt => r :: x :: xs
    | .eq => { x with cell := x.cell.merge r.cell } :: xs
    | .gt => x :: refUpsert xs r

/-- Strictly increasing by sort key. -/
def KeyLt (a b : Row) : Prop := cmpKey a.key b.key = .lt

abbrev Sorted (l : List Row) : Prop := l.Pairwise KeyLt

/-- Every key the merge leaves is the written key or one that was there. -/
theorem refUpsert_keys (l : List Row) (r : Row) :
    ∀ y ∈ refUpsert l r, y.key = r.key ∨ ∃ x ∈ l, y.key = x.key := by
  induction l with
  | nil => simp [refUpsert]
  | cons x xs ih =>
    intro y hy
    simp only [refUpsert] at hy
    split at hy
    · simp at hy
      rcases hy with h | h | h
      · exact .inl (by rw [h])
      · exact .inr ⟨x, by simp, by rw [h]⟩
      · exact .inr ⟨y, by simp [h], rfl⟩
    · simp at hy
      rcases hy with h | h
      · exact .inr ⟨x, by simp, by rw [h]⟩
      · exact .inr ⟨y, by simp [h], rfl⟩
    · simp at hy
      rcases hy with h | h
      · exact .inr ⟨x, by simp, by rw [h]⟩
      · rcases ih y h with h' | ⟨z, hz, hk⟩
        · exact .inl h'
        · exact .inr ⟨z, by simp [hz], hk⟩

/-- The reference merge keeps a sorted list sorted. -/
theorem refUpsert_sorted (l : List Row) (r : Row) (h : Sorted l) : Sorted (refUpsert l r) := by
  induction l with
  | nil => simp [refUpsert, Sorted]
  | cons x xs ih =>
    have hx := List.pairwise_cons.mp h
    simp only [refUpsert]
    split
    · next hlt =>
      refine List.pairwise_cons.mpr ⟨?_, h⟩
      intro y hy
      simp at hy
      rcases hy with rfl | hy
      · exact hlt
      · exact cmpKey_lt_trans _ _ _ hlt (hx.1 y hy)
    · next heq =>
      refine List.pairwise_cons.mpr ⟨?_, hx.2⟩
      intro y hy
      exact hx.1 y hy
    · next hgt =>
      refine List.pairwise_cons.mpr ⟨?_, ih hx.2⟩
      intro y hy
      rcases refUpsert_keys xs r y hy with hk | ⟨z, hz, hk⟩
      · show cmpKey x.key y.key = .lt
        rw [hk]; exact (cmpKey_swap_lt _ _).mpr hgt
      · show cmpKey x.key y.key = .lt
        rw [hk]; exact hx.1 z hz

/-! ## Locality: a write touches only the segment that holds its key

The trie's in-order rows are its leaves (and inner values) one after another. A written row lands in
the one segment whose key range holds it. These two lemmas say that merging into that segment alone
is the same as merging into the whole list.
-/

/-- Rows wholly before the written key pass through the merge untouched. -/
theorem refUpsert_skips_smaller (A B : List Row) (r : Row)
    (hA : ∀ a ∈ A, cmpKey a.key r.key = .lt) :
    refUpsert (A ++ B) r = A ++ refUpsert B r := by
  induction A with
  | nil => rfl
  | cons a as ih =>
    have ha : cmpKey r.key a.key = .gt := (cmpKey_swap_lt _ _).mp (hA a (by simp))
    simp only [List.cons_append, refUpsert, ha]
    rw [ih (fun x hx => hA x (by simp [hx]))]

/-- Rows wholly after the written key pass through the merge untouched. -/
theorem refUpsert_stops_before_larger (B C : List Row) (r : Row)
    (hC : ∀ c ∈ C, cmpKey r.key c.key = .lt) :
    refUpsert (B ++ C) r = refUpsert B r ++ C := by
  induction B with
  | nil =>
    cases C with
    | nil => rfl
    | cons c cs => simp [refUpsert, hC c (by simp)]
  | cons b bs ih =>
    simp only [List.cons_append, refUpsert]
    split <;> simp [ih]

/-! ## The trie as segments

`segments` are the trie's leaves in walk order (an inner node's value is a one-row segment). The
trie's shape invariant, checked after every write by `RowTrie::check_shape`, gives `WellFormed`:
each segment is sorted, and every row of an earlier segment sorts before every row of a later one —
which the two order lemmas above deliver from the byte ranges.
-/

/-- Every row of `s` sorts before every row of `t`. -/
def Before (s t : List Row) : Prop := ∀ a ∈ s, ∀ b ∈ t, KeyLt a b

structure WellFormed (segs : List (List Row)) : Prop where
  sorted : ∀ s ∈ segs, Sorted s
  ordered : segs.Pairwise Before

/-- **Trie order is sorted order**: a well-formed trie's in-order walk is sorted by sort key. -/
theorem walk_is_sorted (segs : List (List Row)) (h : WellFormed segs) : Sorted segs.flatten := by
  induction segs with
  | nil => simp [Sorted]
  | cons s rest ih =>
    have hp := List.pairwise_cons.mp h.ordered
    have hrest : WellFormed rest := ⟨fun t ht => h.sorted t (by simp [ht]), hp.2⟩
    simp only [List.flatten_cons]
    refine List.pairwise_append.mpr ⟨h.sorted s (by simp), ih hrest, ?_⟩
    intro a ha b hb
    obtain ⟨t, ht, hbt⟩ := List.mem_flatten.mp hb
    exact hp.1 t ht a ha b hbt

/-- The trie's write, on segments: the row goes into the segment `S` between `A` and `C` whose
    range holds its key (an empty `S` is a new leaf for a byte no child covered). -/
def trieUpsert (A : List (List Row)) (S : List Row) (C : List (List Row)) (r : Row) :
    List (List Row) :=
  A ++ [refUpsert S r] ++ C

/-- **The trie holds what the sorted-`Vec` merge holds.** Writing into the one segment whose range
    holds the key gives exactly the reference merge of the whole walk. -/
theorem trie_upsert_is_the_reference_merge (A : List (List Row)) (S : List Row)
    (C : List (List Row)) (r : Row)
    (hA : ∀ s ∈ A, ∀ a ∈ s, KeyLt a r) (hC : ∀ s ∈ C, ∀ c ∈ s, KeyLt r c) :
    (trieUpsert A S C r).flatten = refUpsert (A ++ [S] ++ C).flatten r := by
  have hAf : ∀ a ∈ A.flatten, cmpKey a.key r.key = .lt := by
    intro a ha
    obtain ⟨t, ht, hat⟩ := List.mem_flatten.mp ha
    exact hA t ht a hat
  have hCf : ∀ c ∈ C.flatten, cmpKey r.key c.key = .lt := by
    intro c hc
    obtain ⟨t, ht, hct⟩ := List.mem_flatten.mp hc
    exact hC t ht c hct
  have lhs : (trieUpsert A S C r).flatten = A.flatten ++ (refUpsert S r ++ C.flatten) := by
    simp [trieUpsert]
  have rhs : (A ++ [S] ++ C).flatten = A.flatten ++ (S ++ C.flatten) := by simp
  rw [lhs, rhs, refUpsert_skips_smaller _ _ _ hAf, refUpsert_stops_before_larger _ _ _ hCf]

/-- The write keeps the trie well formed: the segment stays sorted and stays between its
    neighbours. -/
theorem trie_upsert_stays_well_formed (A : List (List Row)) (S : List Row)
    (C : List (List Row)) (r : Row) (h : WellFormed (A ++ [S] ++ C))
    (hA : ∀ s ∈ A, ∀ a ∈ s, KeyLt a r) (hC : ∀ s ∈ C, ∀ c ∈ s, KeyLt r c) :
    WellFormed (trieUpsert A S C r) := by
  have hS : Sorted S := h.sorted S (by simp)
  have hord := h.ordered
  simp only [List.append_assoc, List.singleton_append] at hord
  have hsplit := List.pairwise_append.mp hord
  have hSC := List.pairwise_cons.mp hsplit.2.1
  -- every row the write leaves in the segment is the written row or one that was there
  have keys := refUpsert_keys S r
  have before_new (s : List Row) (hs : s ∈ A) : Before s (refUpsert S r) := by
    intro a ha y hy
    rcases keys y hy with hk | ⟨z, hz, hk⟩
    · show cmpKey a.key y.key = .lt
      rw [hk]; exact hA s hs a ha
    · show cmpKey a.key y.key = .lt
      rw [hk]; exact hsplit.2.2 s hs S (by simp) a ha z hz
  have new_before (t : List Row) (ht : t ∈ C) : Before (refUpsert S r) t := by
    intro y hy c hc
    rcases keys y hy with hk | ⟨z, hz, hk⟩
    · show cmpKey y.key c.key = .lt
      rw [hk]; exact hC t ht c hc
    · show cmpKey y.key c.key = .lt
      rw [hk]; exact hSC.1 t ht z hz c hc
  refine ⟨?_, ?_⟩
  · intro s hs
    simp only [trieUpsert, List.mem_append, List.mem_singleton] at hs
    rcases hs with (hs | rfl) | hs
    · exact h.sorted s (by simp [hs])
    · exact refUpsert_sorted S r hS
    · exact h.sorted s (by simp [hs])
  · simp only [trieUpsert, List.append_assoc, List.singleton_append]
    refine List.pairwise_append.mpr ⟨hsplit.1, List.pairwise_cons.mpr ⟨new_before, hSC.2⟩, ?_⟩
    intro s hs t ht
    simp only [List.mem_cons] at ht
    rcases ht with rfl | ht
    · exact before_new s hs
    · exact hsplit.2.2 s hs t (by simp [ht])

/-! ## Splits regroup rows and change nothing else

A full leaf splits at a byte boundary (or moves under a new inner node, which is the same leaf one
level down). Either way its rows are cut into a front and a back in order.
-/

/-- **Splitting a leaf changes no row and no order.** -/
theorem split_keeps_the_rows (A C : List (List Row)) (S : List Row) (i : Nat) :
    (A ++ [S.take i, S.drop i] ++ C).flatten = (A ++ [S] ++ C).flatten := by
  simp only [List.flatten_append, List.flatten_cons, List.flatten_nil, List.append_nil]
  rw [List.take_append_drop]

/-- A split leaves the trie well formed. -/
theorem split_stays_well_formed (A C : List (List Row)) (S : List Row) (i : Nat)
    (h : WellFormed (A ++ [S] ++ C)) : WellFormed (A ++ [S.take i, S.drop i] ++ C) := by
  have hS : Sorted S := h.sorted S (by simp)
  have hord := h.ordered
  simp only [List.append_assoc, List.singleton_append] at hord
  have hsplit := List.pairwise_append.mp hord
  have hSC := List.pairwise_cons.mp hsplit.2.1
  have hparts := List.pairwise_append.mp (by rw [List.take_append_drop]; exact hS :
    Sorted (S.take i ++ S.drop i))
  have mem_take {x : Row} (hx : x ∈ S.take i) : x ∈ S := List.mem_of_mem_take hx
  have mem_drop {x : Row} (hx : x ∈ S.drop i) : x ∈ S := List.mem_of_mem_drop hx
  refine ⟨?_, ?_⟩
  · intro s hs
    simp only [List.mem_append, List.mem_cons, List.mem_nil_iff, or_false] at hs
    rcases hs with (hs | rfl | rfl) | hs
    · exact h.sorted s (by simp [hs])
    · exact hparts.1
    · exact hparts.2.1
    · exact h.sorted s (by simp [hs])
  · simp only [List.append_assoc, List.cons_append, List.nil_append]
    refine List.pairwise_append.mpr ⟨hsplit.1, ?_, ?_⟩
    · refine List.pairwise_cons.mpr ⟨?_, List.pairwise_cons.mpr ⟨?_, hSC.2⟩⟩
      · intro t ht
        simp only [List.mem_cons] at ht
        rcases ht with rfl | ht
        · exact hparts.2.2
        · intro a ha c hc; exact hSC.1 t ht a (mem_take ha) c hc
      · intro t ht a ha c hc; exact hSC.1 t ht a (mem_drop ha) c hc
    · intro s hs t ht
      simp only [List.mem_cons] at ht
      rcases ht with rfl | rfl | ht
      · intro a ha b hb; exact hsplit.2.2 s hs S (by simp) a ha b (mem_take hb)
      · intro a ha b hb; exact hsplit.2.2 s hs S (by simp) a ha b (mem_drop hb)
      · exact hsplit.2.2 s hs t (by simp [ht])

/-! ## The tombstone still wins a tie

A written row whose key is already stored merges into that row with the cell rule, in the trie as
in the reference, so an equal-timestamp delete beats the stored value.
-/

/-- **An equal-timestamp delete beats the stored value in the trie's merge.** -/
theorem trie_merge_keeps_the_tombstone_on_a_tie (A C : List (List Row)) (S : List Row)
    (x r : Row) (hx : S = [x]) (hkey : r.key = x.key) (hts : r.cell.ts = x.cell.ts)
    (htb : r.cell.tb = true) (hval : x.cell.tb = false) :
    trieUpsert A S C r = A ++ [[{ x with cell := r.cell }]] ++ C := by
  subst hx
  have hm : x.cell.merge r.cell = r.cell := by
    have := merge_tombstone_wins_tie r.cell x.cell hts htb hval
    cases hr : r.cell with
    | mk ts tb val =>
      cases hc : x.cell with
      | mk ts' tb' val' =>
        rw [hr, hc] at this
        simp only [hr, hc] at hts htb hval
        subst hts
        simp [Obs.merge, htb, hval]
  simp [trieUpsert, refUpsert, hkey, cmpKey_self, hm]

/-! ## Two representations: a sorted list while small, the trie past a threshold

A partition holds its rows as one sorted list (the `Vec` the sorted-`Vec` merge works on) until it
has more than `t` rows (`[storage] memtable_small_partition_rows`, t_c79b0200), then converts once
to the trie. A whole-partition read of a small partition hands out the stored list itself. What
must hold is that a reader cannot tell which representation answered: the rows, in order, are the
reference merge's either way, including across the write that converts.
-/

/-- The two ways a partition holds its rows. -/
inductive Rep where
  | small (rows : List Row)
  | large (segs : List (List Row))

/-- The rows a whole-partition read returns, in order: the list itself, or the trie's walk. -/
def Rep.rows : Rep → List Row
  | .small rows => rows
  | .large segs => segs.flatten

/-- The invariant of each representation: a sorted list, or a well-formed trie. -/
def Rep.Ok : Rep → Prop
  | .small rows => Sorted rows
  | .large segs => WellFormed segs

/-- The conversion: the sorted list becomes the trie's one leaf (the Rust then splits it as it
    grows, which `split_keeps_the_rows` and `split_stays_well_formed` cover). -/
def convert (rows : List Row) : Rep := .large [rows]

/-- **The conversion changes no row and no order.** -/
theorem convert_keeps_the_rows (rows : List Row) : (convert rows).rows = rows := by
  simp [convert, Rep.rows]

/-- A sorted list converts to a well-formed trie. -/
theorem convert_is_well_formed (rows : List Row) (h : Sorted rows) : (convert rows).Ok := by
  refine ⟨?_, ?_⟩
  · intro s hs
    simp at hs
    subst hs
    exact h
  · simp

/-- A write into a small partition: the reference merge, then a conversion if that took the
    partition past `t` rows. -/
def smallUpsert (t : Nat) (rows : List Row) (r : Row) : Rep :=
  if (refUpsert rows r).length > t then convert (refUpsert rows r) else .small (refUpsert rows r)

/-- **A small partition's write is the reference merge, whether or not it converts.** -/
theorem small_upsert_is_the_reference_merge (t : Nat) (rows : List Row) (r : Row) :
    (smallUpsert t rows r).rows = refUpsert rows r := by
  unfold smallUpsert
  split
  · exact convert_keeps_the_rows _
  · rfl

/-- The write keeps the representation's invariant on either side of the threshold. -/
theorem small_upsert_stays_ok (t : Nat) (rows : List Row) (r : Row) (h : Sorted rows) :
    (smallUpsert t rows r).Ok := by
  unfold smallUpsert
  split
  · exact convert_is_well_formed _ (refUpsert_sorted rows r h)
  · exact refUpsert_sorted rows r h

/-- **Across a conversion, the trie's next write is still the reference merge.** The trie built
    from a small partition's rows, written into at the segment holding the key, holds exactly the
    reference merge of those rows. -/
theorem trie_write_after_conversion_is_the_reference_merge (rows : List Row)
    (A : List (List Row)) (S : List Row) (C : List (List Row)) (r : Row)
    (hsegs : A ++ [S] ++ C = [rows])
    (hA : ∀ s ∈ A, ∀ a ∈ s, KeyLt a r) (hC : ∀ s ∈ C, ∀ c ∈ s, KeyLt r c) :
    (Rep.large (trieUpsert A S C r)).rows = refUpsert (convert rows).rows r := by
  rw [convert_keeps_the_rows, Rep.rows, trie_upsert_is_the_reference_merge A S C r hA hC, hsegs]
  simp

/-- **Reads agree across the representations.** A point read finds the same row in either, since
    both hold the same rows in the same order. -/
theorem point_read_agrees (a b : Rep) (same : a.rows = b.rows) (k : Key) :
    a.rows.find? (fun x => x.key == k) = b.rows.find? (fun x => x.key == k) := by
  rw [same]

end Ferrosa.Storage.MemtableRowTrie
