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
  Ferrosa formal specification — Accord, part 6: validating a CQL transaction's
  reads against the data, beside plain writes (ADR-025, FMEA CL-90).
  ==========================================================================

  A CQL transaction (`BEGIN; SELECT … IN TRANSACTION; writes; COMMIT`) takes a snapshot
  `ts_s` at BEGIN, reads rows while it is open, and commits at `ts_c`. Plain CQL writes
  run beside it and never pass through a commit lock. The decision (stakeholder,
  2026-12-05) is option (c): at COMMIT, for every read key, read the newest stored write
  timestamp and refuse when it is newer than `ts_s` (or inside the skew margin).

  The data check alone is NOT enough, and this file shows why before it proves anything.
  A plain write is stamped when it is issued and lands in storage later. If it lands on a
  read key after the transaction read that key, it was invisible to the read; if its stamp
  is at or below `ts_s` (issued before the snapshot) or lands after validation looked
  (stamp anywhere up to `ts_c`), the check passes, timestamp order places the write BEFORE
  the transaction, and the transaction never saw it. `lateWrite_not_serializable` is that
  history, rejected by the same checker the Jepsen driver uses.

  The repair is a per-key timestamp watermark (a CockroachDB-style timestamp cache):
  - a transactional read of `k` raises `wm(k)` to `ts_s` before it reads;
  - COMMIT raises `wm(k)` to `ts_c` for every key it read or writes before it checks;
  - a plain write that reaches storage with a stamp at or below `wm(k)` is refused.
  With those three rules (`ReadReg`, `ValReg`, `Check` below) every history the protocol
  produces is strictly serializable, in the order of commit timestamps, plain writes at
  their stored timestamps: `commit_validation_strictly_serializable`.

  Premises kept apart from the protocol, as `Strict.lean` keeps `DeadlineSound` apart:
  timestamps respect real time (`realTime`, the HLC causality premise; it is what refusing
  a backdating `USING TIMESTAMP` and the skew margin buy), and the run lists its items in
  timestamp order with distinct timestamps (`sorted`).
-/
import Ferrosa.Accord.Strict

namespace Ferrosa.Accord.CommitValidation

open Ferrosa.Accord

/-! ## Items: transactions and plain writes, as storage and the clock see them

An item is one committed unit: a CQL transaction (reads at real-time instants, then writes at
its commit timestamp) or a plain write (no reads, one write at its stored timestamp). A read
sees every value that reached storage before it, in timestamp order, and the client's record
of an item is built from what its reads saw. -/

/-- One committed item. A CQL transaction reads first (each read at a real-time
    instant) and then writes, all at its commit timestamp `ts`. A plain write is an item
    with no reads and one write, `ts` being the timestamp storage holds for it. -/
structure Item where
  id : TxnId
  reads : List (Key × Nat)
  writes : List (Key × Val)
  snap : Nat
  ts : Nat
  validatedAt : Nat
  appliedAt : Nat
  invokeUs : Nat
  completeUs : Nat

/-- A transaction's op list: its reads, then its writes (staged writes are not read
    back inside the transaction). -/
def Item.ops (x : Item) : List Op :=
  x.reads.map (fun r => Op.read r.1) ++ x.writes.map (fun w => Op.append w.1 w.2)

/-- The values `y` wrote to `k`. -/
def Item.valsTo (k : Key) (y : Item) : List Val :=
  (y.writes.filter (fun w => w.1 == k)).map Prod.snd

/-- What a read of `k` at instant `r` returns: every value that reached storage before
    `r`, in timestamp order (the run lists its items in timestamp order). -/
def observed (its : List Item) (k : Key) (r : Nat) : List Val :=
  its.flatMap (fun y => if y.appliedAt < r then y.valsTo k else [])

/-- The committed record a client sees for `x`. -/
def Item.toRec (its : List Item) (x : Item) : TxnRec :=
  ⟨x.id, x.ops, x.reads.map (fun r => observed its r.1 r.2), x.invokeUs, x.completeUs⟩

/-- The committed set of the run. -/
def recs (its : List Item) : List TxnRec := its.map (Item.toRec its)

/-- The serial order the theorem names: the run's items by commit timestamp. -/
def tsOrder (its : List Item) : List TxnId := its.map Item.id

/-- `y` wrote `k`. -/
def Writes (y : Item) (k : Key) : Prop := ∃ v, (k, v) ∈ y.writes

/-! ## The protocol, as obligations on a run

Each field is one rule the implementation enforces; the Rust side names the code that
enforces it (ADR-025). -/
structure Run (its : List Item) : Prop where
  /-- Items are listed by strictly increasing timestamp. -/
  sorted : its.Pairwise (fun a b => a.ts < b.ts)
  /-- Each item has one id. -/
  nodup : (its.map Item.id).Nodup
  /-- A read runs after the snapshot is taken and before validation. -/
  snapBefore : ∀ x ∈ its, ∀ r ∈ x.reads, x.snap < x.ts ∧ r.2 < x.validatedAt
  /-- A transaction's own writes land after its reads. -/
  ownAfter : ∀ x ∈ its, ∀ r ∈ x.reads, ¬ x.appliedAt < r.2
  /-- **ReadReg** (read watermark): a write to `k` that lands at or after a transactional
      read of `k` is stamped above that transaction's snapshot. -/
  readReg : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ¬ y.appliedAt < r.2 → x.snap < y.ts
  /-- **ValReg** (validation watermark): a write to a read key that lands at or after
      validation is stamped above the commit timestamp. -/
  valReg : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ¬ y.appliedAt < x.validatedAt → x.ts < y.ts
  /-- **Check** (option (c), the data check): a committed transaction found no write to a
      read key, stored before validation, stamped above its snapshot. -/
  check : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    y.appliedAt < x.validatedAt → y.ts ≤ x.snap
  /-- Premise: timestamps respect real time (HLC causality, no backdated stamps). -/
  realTime : ∀ a ∈ its, ∀ b ∈ its, a.completeUs ≤ b.invokeUs → a.ts < b.ts

/-! ## Visibility is timestamp order

The three watermark rules together pin down visibility: a write to a key a transaction read
was visible to that read exactly when the write's timestamp is below the transaction's. -/

/-- An item that does not write `k` contributes no values to `k`. -/
theorem valsTo_nil_of_not_writes {y : Item} {k : Key} (h : ¬ Writes y k) : y.valsTo k = [] := by
  unfold Item.valsTo
  rw [List.map_eq_nil_iff, List.filter_eq_nil_iff]
  intro w hw hk
  apply h
  refine ⟨w.2, ?_⟩
  have : w.1 = k := by simpa using hk
  rw [← this]
  exact hw

/-- **The key lemma.** A write to a read key was visible to the read exactly when it is
    ordered before the reader by timestamp. -/
theorem visible_iff_earlier {its : List Item} (run : Run its) {x y : Item} (hx : x ∈ its)
    (hy : y ∈ its) {r : Key × Nat} (hr : r ∈ x.reads) (hne : y.ts ≠ x.ts) (hw : Writes y r.1) :
    y.appliedAt < r.2 ↔ y.ts < x.ts := by
  obtain ⟨hsnap, hrv⟩ := run.snapBefore x hx r hr
  constructor
  · intro ha
    have := run.check x hx r hr y hy hne hw (by omega)
    omega
  · intro hlt
    apply Classical.byContradiction
    intro ha
    have h1 := run.readReg x hx r hr y hy hne hw ha
    by_cases hv : y.appliedAt < x.validatedAt
    · have := run.check x hx r hr y hy hne hw hv
      omega
    · have := run.valReg x hx r hr y hy hne hw hv
      omega

/-! ## Replaying the order

Replaying the items in timestamp order reproduces every committed record: the keyspace before
an item is the values of the items listed before it, and that is exactly what its reads saw. -/

/-- The keyspace after replaying `pre`. -/
def stateOf (pre : List Item) : State := fun k => pre.flatMap (Item.valsTo k)

/-- Replaying reads leaves the keyspace unchanged. -/
theorem runOps_reads (s : State) (ks : List (Key × Nat)) :
    s.runOps (ks.map (fun r => Op.read r.1)) = s := by
  induction ks generalizing s with
  | nil => rfl
  | cons a rest ih => simpa [State.runOps, State.step] using ih s

/-- Replaying writes appends, to each key, the values written to it in order. -/
theorem runOps_writes (s : State) (ws : List (Key × Val)) (k : Key) :
    (s.runOps (ws.map (fun w => Op.append w.1 w.2))) k =
      s k ++ (ws.filter (fun w => w.1 == k)).map Prod.snd := by
  induction ws generalizing s with
  | nil => simp [State.runOps]
  | cons w rest ih =>
      simp only [List.map_cons, State.runOps, State.step]
      rw [ih]
      by_cases h : k = w.1
      · subst h
        simp
      · have h' : (w.1 == k) = false := by
          simp only [beq_eq_false_iff_ne]
          exact fun e => h e.symm
        simp [h, h']

/-- An item's reads, replayed from `s`, return the value of `s` at each read key: its own writes come after its reads. -/
theorem readsOf_ops (s : State) (x : Item) :
    s.readsOf x.ops = x.reads.map (fun r => s r.1) := by
  unfold Item.ops
  induction x.reads generalizing s with
  | nil =>
      simp only [List.map_nil, List.nil_append]
      generalize x.writes = ws
      induction ws generalizing s with
      | nil => rfl
      | cons w rest ih => simp [State.readsOf, State.step, ih]
  | cons a rest ih => simp [State.readsOf, State.step, ih]

/-- Replaying one more item extends the replayed prefix by that item. -/
theorem stateOf_snoc (pre : List Item) (x : Item) :
    (stateOf pre).runOps x.ops = stateOf (pre ++ [x]) := by
  funext k
  unfold Item.ops
  rw [← State.runOps_append, runOps_reads, runOps_writes]
  simp [stateOf, List.flatMap_append, Item.valsTo]

/-- With distinct ids, looking up an item's id finds that item. -/
theorem find_item {its : List Item} (hnd : (its.map Item.id).Nodup) {x : Item} (hx : x ∈ its) :
    its.find? (fun y => y.id == x.id) = some x := by
  induction its with
  | nil => cases hx
  | cons a rest ih =>
      rw [List.map_cons, List.nodup_cons] at hnd
      rcases List.mem_cons.mp hx with h | h
      · subst h
        simp
      · have hne : a.id ≠ x.id := by
          intro e
          apply hnd.1
          rw [e]
          exact List.mem_map_of_mem h
        simp [hne, ih hnd.2 h]

/-- With distinct ids, looking up an item's id in the committed set finds its record. -/
theorem findTxn_recs {its : List Item} (hnd : (its.map Item.id).Nodup) {x : Item} (hx : x ∈ its) :
    findTxn (recs its) x.id = some (x.toRec its) := by
  unfold findTxn recs
  rw [List.find?_map]
  have : ((fun r : TxnRec => r.id == x.id) ∘ Item.toRec its) = (fun y => y.id == x.id) := by
    funext y
    rfl
  rw [this, find_item hnd hx]
  rfl

/-- `flatMap` over a list depends only on the function's values at the list's members. -/
theorem flatMap_congr' {α β : Type} {f g : α → List β} : ∀ {l : List α},
    (∀ a ∈ l, f a = g a) → l.flatMap f = l.flatMap g
  | [], _ => rfl
  | a :: as, h => by
      rw [List.flatMap_cons, List.flatMap_cons, h a (by simp),
        flatMap_congr' (fun b hb => h b (by simp [hb]))]

/-- What `x`'s read of `k` saw is the keyspace after the items before it. -/
theorem observed_eq_prefix {its : List Item} (run : Run its) {pre post : List Item} {x : Item}
    (hsplit : its = pre ++ x :: post) {r : Key × Nat} (hr : r ∈ x.reads) :
    observed its r.1 r.2 = stateOf pre r.1 := by
  have hx : x ∈ its := by rw [hsplit]; simp
  have hsorted := run.sorted
  rw [hsplit, List.pairwise_append, List.pairwise_cons] at hsorted
  obtain ⟨_, ⟨hxpost, _⟩, hcross⟩ := hsorted
  unfold observed stateOf
  rw [hsplit, List.flatMap_append, List.flatMap_cons]
  have hpre : pre.flatMap (fun y => if y.appliedAt < r.2 then y.valsTo r.1 else []) =
      pre.flatMap (Item.valsTo r.1) := by
    apply flatMap_congr'
    intro y hy
    have hyits : y ∈ its := by rw [hsplit]; simp [hy]
    have hlt : y.ts < x.ts := hcross y hy x (by simp)
    by_cases hw : Writes y r.1
    · have hc := (visible_iff_earlier run hx hyits hr (by omega) hw).mpr hlt
      simp [hc]
    · rw [valsTo_nil_of_not_writes hw]
      split <;> rfl
  have hself : (if x.appliedAt < r.2 then x.valsTo r.1 else []) = [] := by
    have hc := run.ownAfter x hx r hr
    simp [hc]
  have hpost : post.flatMap (fun y => if y.appliedAt < r.2 then y.valsTo r.1 else []) = [] := by
    rw [List.flatMap_eq_nil_iff]
    intro y hy
    have hyits : y ∈ its := by rw [hsplit]; simp [hy]
    have hgt : x.ts < y.ts := hxpost y hy
    by_cases hw : Writes y r.1
    · have hc : ¬ y.appliedAt < r.2 := fun ha => by
        have := (visible_iff_earlier run hx hyits hr (by omega) hw).mp ha
        omega
      simp [hc]
    · rw [valsTo_nil_of_not_writes hw]
      split <;> rfl
  rw [hpre, hself, hpost]
  simp

/-- Replaying any suffix of the run, starting from the keyspace its prefix leaves, agrees with every committed record in it. -/
theorem orderOk_from {its : List Item} (run : Run its) :
    ∀ post pre, its = pre ++ post →
      orderOkFrom (recs its) (stateOf pre) (post.map Item.id) = true := by
  intro post
  induction post with
  | nil => intro _ _; rfl
  | cons x rest ih =>
      intro pre hsplit
      have hx : x ∈ its := by rw [hsplit]; simp
      simp only [List.map_cons, orderOkFrom, findTxn_recs run.nodup hx]
      have hreads : (stateOf pre).readsOf x.ops = x.reads.map (fun r => observed its r.1 r.2) := by
        rw [readsOf_ops]
        apply List.map_congr_left
        intro r hr
        exact (observed_eq_prefix run hsplit hr).symm
      simp only [State.evalOps, Item.toRec, hreads, beq_self_eq_true, Bool.true_and]
      rw [stateOf_snoc]
      exact ih (pre ++ [x]) (by rw [hsplit]; simp)

/-! ## Covering, and real time

The timestamp order is a valid serial order: it names each committed item once, and it never
places an item before one that completed before it started. -/

/-- Removing duplicates from a list that has none leaves it unchanged. -/
theorem eraseDups_of_nodup : ∀ (l : List Nat), l.Nodup → l.eraseDups = l
  | [], _ => rfl
  | a :: as, h => by
      rw [List.nodup_cons] at h
      rw [List.eraseDups_cons]
      have hf : as.filter (fun b => !b == a) = as := by
        rw [List.filter_eq_self]
        intro b hb
        have : b ≠ a := fun e => h.1 (e ▸ hb)
        simpa using this
      rw [hf, eraseDups_of_nodup as h.2]

/-- The timestamp order lists every committed item exactly once. -/
theorem coversAll_tsOrder {its : List Item} (run : Run its) :
    coversAll (recs its) (tsOrder its) = true := by
  unfold coversAll tsOrder
  rw [eraseDups_of_nodup _ run.nodup]
  simp only [beq_self_eq_true, Bool.true_and, Bool.and_eq_true, List.all_eq_true]
  constructor
  · intro r hr
    unfold recs at hr
    obtain ⟨y, hy, rfl⟩ := List.mem_map.mp hr
    simpa [Item.toRec] using List.mem_map_of_mem (f := Item.id) hy
  · intro id hid
    obtain ⟨y, hy, rfl⟩ := List.mem_map.mp hid
    rw [findTxn_recs run.nodup hy]
    rfl

/-- An entry `(i, id)` of `idxFrom n l` names position `i - n` of `l`, and that position holds `id`. -/
theorem mem_idxFrom : ∀ (l : List TxnId) (n i : Nat) (id : TxnId), (i, id) ∈ idxFrom n l →
    ∃ h : i - n < l.length, n ≤ i ∧ l[i - n] = id
  | [], _, _, _, h => by cases h
  | a :: as, n, i, id, h => by
      simp only [idxFrom, List.mem_cons, Prod.mk.injEq] at h
      rcases h with ⟨rfl, rfl⟩ | h
      · exact ⟨by simp, Nat.le_refl _, by simp⟩
      · obtain ⟨hl, hle, hget⟩ := mem_idxFrom as (n + 1) i id h
        refine ⟨by simp; omega, by omega, ?_⟩
        have : i - n = (i - (n + 1)) + 1 := by omega
        simp only [this, List.getElem_cons_succ]
        exact hget

/-- The timestamp order respects real time: an item that completed before another began is ordered before it. -/
theorem realTimeOk_tsOrder {its : List Item} (run : Run its) :
    realTimeOk (recs its) (tsOrder its) = true := by
  unfold realTimeOk
  rw [List.all_eq_true]
  intro ib hib
  rw [List.all_eq_true]
  intro ja hja
  split
  · rename_i hlt
    obtain ⟨hb, _, hbget⟩ := mem_idxFrom _ 0 ib.1 ib.2 hib
    obtain ⟨ha, _, haget⟩ := mem_idxFrom _ 0 ja.1 ja.2 hja
    simp only [Nat.sub_zero, tsOrder, List.length_map] at hb ha hbget haget
    rw [List.getElem_map] at hbget haget
    have hbm : its[ib.1] ∈ its := List.getElem_mem hb
    have ham : its[ja.1] ∈ its := List.getElem_mem ha
    rw [← hbget, ← haget, findTxn_recs run.nodup ham, findTxn_recs run.nodup hbm]
    have hord : its[ja.1].ts < its[ib.1].ts :=
      (List.pairwise_iff_getElem.mp run.sorted) ja.1 ib.1 ha hb hlt
    simp only [Item.toRec, Bool.not_eq_true']
    rw [Bool.eq_false_iff]
    intro hb'
    have hle := Nat.ble_eq.mp hb'
    have := run.realTime _ hbm _ ham (by omega)
    omega
  · rfl

/-! ## The theorem

Put together: replay agrees with every record, the order covers the committed set, and it
respects real time, so a run that obeys the protocol is strictly serializable. -/

/-- **CL-90 (ADR-025): option (c) with the timestamp watermark is strictly serializable.**
    Every run that obeys the protocol (`Run`) commits a set of transactions and plain
    writes that is strictly serializable in timestamp order: transactions at their commit
    timestamps, plain writes at their stored (refused-if-stale) timestamps. -/
theorem commit_validation_strictly_serializable {its : List Item} (run : Run its) :
    strictlySerializableBy (recs its) (tsOrder its) = true := by
  unfold strictlySerializableBy serializableBy orderOk
  rw [coversAll_tsOrder run, realTimeOk_tsOrder run]
  have := orderOk_from run its [] (by simp)
  have he : stateOf [] = State.empty := by funext k; rfl
  rw [he] at this
  simpa [tsOrder] using this

/-- The same statement in the `History` form the checker uses. -/
theorem commit_validation_history {its : List Item} (run : Run its) (h : History)
    (hc : h.committed = recs its) : StrictlySerializable h :=
  ⟨tsOrder its, hc ▸ commit_validation_strictly_serializable run⟩

/-! ## Counterexample: the data check without the watermark

The run (key `0`):
- plain write `W` (`append 0 1`) is stamped `5`, before the transaction's snapshot;
- transaction `X` takes snapshot `10`, reads key `0` at instant `20` and sees `[]`;
- `W` lands in storage at instant `25`, after the read;
- `X` validates at `30`: the newest stamp on key `0` is `5 ≤ 10`, so the data check
  passes, and `X` commits `append 0 2` at `40`;
- a later reader `R` sees both values in timestamp order, `[1, 2]`.
The same history arises with `W` stamped `35 ∈ (10, 40]` landing at `32`, after
validation. And on a cluster it arises with no race at all when `W` is acknowledged at
`ONE` by a replica the validation read did not ask: `CommitValidationCluster` proves the
quorum protocol and gives that history as `oneWrite_not_serializable` (ADR-025 point 10). `ReadReg` (first shape) and `ValReg` (second) are the rules that refuse `W`.
-/

def hLateWrite : History := ⟨[
  invEv 0 1 [.append 0 1] 0,
  invEv 1 2 [.read 0, .append 0 2] 15,
  okEv 0 1 [.append 0 1] [] 0 26,
  okEv 1 2 [.read 0, .append 0 2] [[]] 15 41,
  invEv 2 3 [.read 0] 50,
  okEv 2 3 [.read 0] [[1, 2]] 50 60]⟩

/-- **Counterexample: the data check alone admits a history with no serial order.**
    `X` read `[]`, yet `W`'s value sits before `X`'s in the final list, so neither order
    of the two reproduces both observations. -/
theorem lateWrite_not_serializable : serializableB hLateWrite = false := by native_decide

end Ferrosa.Accord.CommitValidation
