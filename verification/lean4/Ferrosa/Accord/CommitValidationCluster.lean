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
  Ferrosa formal specification — Accord, part 7: CL-90 on a replicated cluster
  (ADR-025 point 10, FMEA CL-90, t_f3a9ba6a).
  ==========================================================================

  `CommitValidation` proves option (c) with the row watermark strictly serializable when every
  row has ONE copy. A cluster keeps several copies of a row, and a read, a commit's validation
  and a plain write each reach only some of them. The stakeholder decision (2026-12-05) is:

  - every write to a table a transaction involves is acknowledged by a QUORUM of the row's
    replicas (QUORUM, EACH_QUORUM, ALL, or SERIAL-class), enforced by a cluster-wide
    "transactional table" advisory that every coordinator checks;
  - the transactional read, the commit's watermark raise and its data check each run on a
    QUORUM of the row's replicas, applying the single-copy rules on every replica asked;
  - no transaction on a table validates until every node enforces that table's advisory.

  This file proves that protocol strictly serializable and shows why the advisory is needed.

  1. `VisRun` restates the single-copy theorem with visibility as a parameter: whenever a read
     sees exactly the writes ordered before its transaction by timestamp, the committed set is
     strictly serializable in timestamp order (`visRun_strictly_serializable`). The single-copy
     protocol is one instance (`Run.toVisRun`).
  2. `ClusterRun` is the replicated protocol. Its rules are the single-copy rules applied on each
     replica asked, plus `readCheck` (a transactional read that returns a write stamped after the
     snapshot dooms the transaction) and `advisory` (every write landed on and was acknowledged by
     a quorum). Quorum intersection turns the per-replica rules into the visibility law
     (`ClusterRun.visIff`), so the cluster protocol is strictly serializable:
     **`cluster_commit_validation_strictly_serializable`**.
  3. `oneWrite_not_serializable` is the counterexample: a plain write acknowledged by ONE replica
     that neither the read nor the validation asked breaks no per-replica rule
     (`oneWrite_obeys_replica_rules`), and yet the history has no serial order.

  4. `RepairFenceRun` covers writes acknowledged at ONE before the table carried the advisory
     (t_c57e6b0f). The fence waits for every member to apply the advisory, then for a repair
     that leaves every write on a quorum, and only then lets a transaction read and validate.
     A copy between replicas is exempt from the watermark rules, and the fence puts every copy
     on the quorum holding a write before every transactional read:
     **`repair_then_fence_strictly_serializable`**. The fence without the
     repair (`fenceWithoutRepair_not_serializable`) and a repair still copying after a
     transaction read (`repairAfterRead_not_serializable`) are both counterexamples.

  The fence is what makes `advisory` a property of the run rather than of a lucky schedule: a
  coordinator that has not applied a table's advisory can still acknowledge a write at ONE. The
  advisory is carried in the Raft-replicated schema, and a transaction on the table refuses,
  retryably, until every member has applied the log index that set it; after that no
  coordinator admits a sub-quorum write to the table. A sub-quorum write admitted BEFORE the
  fence and still in flight is refused on every replica that applied the advisory by that
  replica's watermark floor (set to its HLC when it applied the advisory). One that already
  landed is what the repair of part 4 spreads to a quorum.
-/
import Ferrosa.Accord.CommitValidation

namespace Ferrosa.Accord.CommitValidationCluster

open Ferrosa.Accord
open Ferrosa.Accord.CommitValidation

/-! ## Visibility as a parameter

The single-copy proof uses one fact about visibility: a write to a read key was visible
exactly when it is ordered earlier. Here visibility is a parameter `vis`, so the same proof
covers any model that supplies that fact, the replicated one included. -/

/-- Who a read saw: `vis x r y` holds when read `r` of `x` returned `y`'s writes. -/
abbrev Vis := Item → (Key × Nat) → Item → Bool

/-- What read `r` of `x` returned under `vis`, in timestamp order. -/
def observedBy (vis : Vis) (its : List Item) (x : Item) (r : Key × Nat) : List Val :=
  its.flatMap (fun y => if vis x r y then y.valsTo r.1 else [])

/-- The committed record a client sees for `x` under `vis`. -/
def toRecBy (vis : Vis) (its : List Item) (x : Item) : TxnRec :=
  ⟨x.id, x.ops, x.reads.map (fun r => observedBy vis its x r), x.invokeUs, x.completeUs⟩

/-- The committed set of the run under `vis`. -/
def recsBy (vis : Vis) (its : List Item) : List TxnRec := its.map (toRecBy vis its)

/-- A run whose reads see exactly the writes ordered before their transaction. -/
structure VisRun (vis : Vis) (its : List Item) : Prop where
  sorted : its.Pairwise (fun a b => a.ts < b.ts)
  nodup : (its.map Item.id).Nodup
  /-- A transaction does not read its own staged writes. -/
  ownHidden : ∀ x ∈ its, ∀ r ∈ x.reads, vis x r x = false
  /-- **The visibility law**: a read saw a write exactly when it is ordered earlier. -/
  visIff : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    (vis x r y = true ↔ y.ts < x.ts)
  /-- Premise: timestamps respect real time. -/
  realTime : ∀ a ∈ its, ∀ b ∈ its, a.completeUs ≤ b.invokeUs → a.ts < b.ts

theorem findTxn_recsBy {vis : Vis} {its : List Item} (hnd : (its.map Item.id).Nodup) {x : Item}
    (hx : x ∈ its) : findTxn (recsBy vis its) x.id = some (toRecBy vis its x) := by
  unfold findTxn recsBy
  rw [List.find?_map]
  have : ((fun r : TxnRec => r.id == x.id) ∘ toRecBy vis its) = (fun y => y.id == x.id) := by
    funext y
    rfl
  rw [this, find_item hnd hx]
  rfl

/-- Under a visibility that obeys `VisRun`, what a read of `x` saw is the keyspace after the items listed before `x`. -/
theorem observedBy_eq_prefix {vis : Vis} {its : List Item} (run : VisRun vis its)
    {pre post : List Item} {x : Item} (hsplit : its = pre ++ x :: post) {r : Key × Nat}
    (hr : r ∈ x.reads) : observedBy vis its x r = stateOf pre r.1 := by
  have hx : x ∈ its := by rw [hsplit]; simp
  have hsorted := run.sorted
  rw [hsplit, List.pairwise_append, List.pairwise_cons] at hsorted
  obtain ⟨_, ⟨hxpost, _⟩, hcross⟩ := hsorted
  unfold observedBy stateOf
  rw [hsplit, List.flatMap_append, List.flatMap_cons]
  have hpre : pre.flatMap (fun y => if vis x r y then y.valsTo r.1 else []) =
      pre.flatMap (Item.valsTo r.1) := by
    apply flatMap_congr'
    intro y hy
    have hyits : y ∈ its := by rw [hsplit]; simp [hy]
    have hlt : y.ts < x.ts := hcross y hy x (by simp)
    by_cases hw : Writes y r.1
    · have hc := (run.visIff x hx r hr y hyits (by omega) hw).mpr hlt
      simp [hc]
    · rw [valsTo_nil_of_not_writes hw]
      split <;> rfl
  have hself : (if vis x r x then x.valsTo r.1 else []) = [] := by
    simp [run.ownHidden x hx r hr]
  have hpost : post.flatMap (fun y => if vis x r y then y.valsTo r.1 else []) = [] := by
    rw [List.flatMap_eq_nil_iff]
    intro y hy
    have hyits : y ∈ its := by rw [hsplit]; simp [hy]
    have hgt : x.ts < y.ts := hxpost y hy
    by_cases hw : Writes y r.1
    · have hc : vis x r y = false := by
        cases h : vis x r y with
        | false => rfl
        | true =>
            have := (run.visIff x hx r hr y hyits (by omega) hw).mp h
            omega
      simp [hc]
    · rw [valsTo_nil_of_not_writes hw]
      split <;> rfl
  rw [hpre, hself, hpost]
  simp

/-- Replaying any suffix of a `VisRun`, starting from the keyspace its prefix leaves, agrees with every committed record in it. -/
theorem orderOk_fromBy {vis : Vis} {its : List Item} (run : VisRun vis its) :
    ∀ post pre, its = pre ++ post →
      orderOkFrom (recsBy vis its) (stateOf pre) (post.map Item.id) = true := by
  intro post
  induction post with
  | nil => intro _ _; rfl
  | cons x rest ih =>
      intro pre hsplit
      have hx : x ∈ its := by rw [hsplit]; simp
      simp only [List.map_cons, orderOkFrom, findTxn_recsBy run.nodup hx]
      have hreads : (stateOf pre).readsOf x.ops =
          x.reads.map (fun r => observedBy vis its x r) := by
        rw [readsOf_ops]
        apply List.map_congr_left
        intro r hr
        exact (observedBy_eq_prefix run hsplit hr).symm
      simp only [State.evalOps, toRecBy, hreads, beq_self_eq_true, Bool.true_and]
      rw [stateOf_snoc]
      exact ih (pre ++ [x]) (by rw [hsplit]; simp)

/-- The timestamp order lists every item of a `VisRun` exactly once. -/
theorem coversAll_tsOrderBy {vis : Vis} {its : List Item} (run : VisRun vis its) :
    coversAll (recsBy vis its) (tsOrder its) = true := by
  unfold coversAll tsOrder
  rw [eraseDups_of_nodup _ run.nodup]
  simp only [beq_self_eq_true, Bool.true_and, Bool.and_eq_true, List.all_eq_true]
  constructor
  · intro r hr
    unfold recsBy at hr
    obtain ⟨y, hy, rfl⟩ := List.mem_map.mp hr
    simpa [toRecBy] using List.mem_map_of_mem (f := Item.id) hy
  · intro id hid
    obtain ⟨y, hy, rfl⟩ := List.mem_map.mp hid
    rw [findTxn_recsBy run.nodup hy]
    rfl

/-- The timestamp order of a `VisRun` respects real time. -/
theorem realTimeOk_tsOrderBy {vis : Vis} {its : List Item} (run : VisRun vis its) :
    realTimeOk (recsBy vis its) (tsOrder its) = true := by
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
    rw [← hbget, ← haget, findTxn_recsBy run.nodup ham, findTxn_recsBy run.nodup hbm]
    have hord : its[ja.1].ts < its[ib.1].ts :=
      (List.pairwise_iff_getElem.mp run.sorted) ja.1 ib.1 ha hb hlt
    simp only [toRecBy, Bool.not_eq_true']
    rw [Bool.eq_false_iff]
    intro hb'
    have hle := Nat.ble_eq.mp hb'
    have := run.realTime _ hbm _ ham (by omega)
    omega
  · rfl

/-- **Any run that obeys the visibility law is strictly serializable in timestamp order.** -/
theorem visRun_strictly_serializable {vis : Vis} {its : List Item} (run : VisRun vis its) :
    strictlySerializableBy (recsBy vis its) (tsOrder its) = true := by
  unfold strictlySerializableBy serializableBy orderOk
  rw [coversAll_tsOrderBy run, realTimeOk_tsOrderBy run]
  have := orderOk_fromBy run its [] (by simp)
  have he : stateOf [] = State.empty := by funext k; rfl
  rw [he] at this
  simpa [tsOrder] using this

/-- Single-copy visibility: a read saw what reached storage before it. -/
def singleCopyVis : Vis := fun _ r y => decide (y.appliedAt < r.2)

/-- The single-copy protocol of `CommitValidation` is an instance of the visibility law. -/
theorem Run.toVisRun {its : List Item} (run : Run its) : VisRun singleCopyVis its where
  sorted := run.sorted
  nodup := run.nodup
  ownHidden := by
    intro x hx r hr
    simp [singleCopyVis, run.ownAfter x hx r hr]
  visIff := by
    intro x hx r hr y hy hne hw
    simp only [singleCopyVis, decide_eq_true_eq]
    exact visible_iff_earlier run hx hy hr hne hw
  realTime := run.realTime

/-! ## The replicated protocol

Each write lands on some replicas at some instants. A read, a validation and a write each
reach a quorum, any two quorums share a replica, and the advisory fence refuses a write
acknowledged by fewer than a quorum. These rules give the visibility fact the generic proof
needs. -/

/-- A replica, by index. -/
abbrev Replica := Nat

/-- Where the cluster put each write and which replicas each step asked. -/
structure Placement where
  /-- The instant `y`'s write of key `k` landed on replica `ρ`; `none` if it never did. -/
  landed : TxnId → Key → Replica → Option Nat
  /-- The replicas transactional read `r` of `x` asked. -/
  readQ : TxnId → Key × Nat → List Replica
  /-- The replicas `x`'s COMMIT validation asked for read key `k`. -/
  valQ : TxnId → Key → List Replica
  /-- The replicas whose landing acknowledged `y`'s write of `k` to its client. -/
  ackQ : TxnId → Key → List Replica

/-- `y`'s write of `k` had landed on `ρ` before instant `t`. -/
def landedBefore (p : Placement) (y : TxnId) (k : Key) (ρ : Replica) (t : Nat) : Bool :=
  match p.landed y k ρ with
  | some a => decide (a < t)
  | none => false

/-- A read saw a write when it landed, before the read, on a replica the read asked. -/
def Placement.vis (p : Placement) : Vis :=
  fun x r y => (p.readQ x.id r).any (fun ρ => landedBefore p y.id r.1 ρ r.2)

/-- Quorums per key: any two quorums of a key share a replica. `R + W > N` for
    QUORUM/QUORUM, and per-DC majorities for EACH_QUORUM. LOCAL_QUORUM is NOT a quorum
    here when the keyspace spans several data centres: two LOCAL_QUORUMs in different
    data centres share no replica. -/
structure Quorums where
  isQ : Key → List Replica → Prop
  inter : ∀ k A B, isQ k A → isQ k B → ∃ ρ, ρ ∈ A ∧ ρ ∈ B

/-- The cluster protocol, as obligations on a run. -/
structure ClusterRun (q : Quorums) (p : Placement) (its : List Item) : Prop where
  sorted : its.Pairwise (fun a b => a.ts < b.ts)
  nodup : (its.map Item.id).Nodup
  snapBefore : ∀ x ∈ its, ∀ r ∈ x.reads, x.snap < x.ts ∧ r.2 < x.validatedAt
  /-- A transactional read asks a quorum. -/
  readQuorum : ∀ x ∈ its, ∀ r ∈ x.reads, q.isQ r.1 (p.readQ x.id r)
  /-- COMMIT validation asks a quorum of each read key. -/
  valQuorum : ∀ x ∈ its, ∀ r ∈ x.reads, q.isQ r.1 (p.valQ x.id r.1)
  /-- **Advisory (and its fence)**: every write to a key a transaction reads landed on, and was
      acknowledged by, a quorum of that key's replicas. -/
  advisory : ∀ y ∈ its, ∀ k, Writes y k →
    q.isQ k (p.ackQ y.id k) ∧ ∀ ρ ∈ p.ackQ y.id k, (p.landed y.id k ρ).isSome = true
  /-- A transaction's own writes land after its reads. -/
  ownAfter : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ ρ ∈ p.readQ x.id r,
    landedBefore p x.id r.1 ρ r.2 = false
  /-- **ReadCheck**: a read that returned a write stamped after the snapshot dooms its
      transaction, so a committed transaction read none. -/
  readCheck : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ∀ ρ ∈ p.readQ x.id r, landedBefore p y.id r.1 ρ r.2 = true → y.ts ≤ x.snap
  /-- **ReadReg**, on each replica the read asked. -/
  readReg : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ∀ ρ ∈ p.readQ x.id r, ∀ a, p.landed y.id r.1 ρ = some a → ¬ a < r.2 → x.snap < y.ts
  /-- **Check**, on each replica validation asked. -/
  check : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ∀ ρ ∈ p.valQ x.id r.1, ∀ a, p.landed y.id r.1 ρ = some a → a < x.validatedAt →
      y.ts ≤ x.snap
  /-- **ValReg**, on each replica validation asked. -/
  valReg : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ∀ ρ ∈ p.valQ x.id r.1, ∀ a, p.landed y.id r.1 ρ = some a → ¬ a < x.validatedAt →
      x.ts < y.ts
  /-- Premise: timestamps respect real time. -/
  realTime : ∀ a ∈ its, ∀ b ∈ its, a.completeUs ≤ b.invokeUs → a.ts < b.ts

theorem landedBefore_true {p : Placement} {y : TxnId} {k : Key} {ρ : Replica} {t : Nat}
    (h : landedBefore p y k ρ t = true) : ∃ a, p.landed y k ρ = some a ∧ a < t := by
  unfold landedBefore at h
  split at h
  · rename_i a ha
    exact ⟨a, ha, of_decide_eq_true h⟩
  · cases h

/-- A write that landed on replica `ρ` at `a`, and is not reported as landed before `t`, landed at or after `t`. -/
theorem landedBefore_false {p : Placement} {y : TxnId} {k : Key} {ρ : Replica} {t a : Nat}
    (ha : p.landed y k ρ = some a) (h : landedBefore p y k ρ t = false) : ¬ a < t := by
  unfold landedBefore at h
  rw [ha] at h
  exact of_decide_eq_false h

/-- **Quorum intersection gives the visibility law.** -/
theorem ClusterRun.visIff {q : Quorums} {p : Placement} {its : List Item}
    (run : ClusterRun q p its) {x y : Item} (hx : x ∈ its) (hy : y ∈ its) {r : Key × Nat}
    (hr : r ∈ x.reads) (hne : y.ts ≠ x.ts) (hw : Writes y r.1) :
    p.vis x r y = true ↔ y.ts < x.ts := by
  obtain ⟨hsnap, _⟩ := run.snapBefore x hx r hr
  constructor
  · intro hv
    obtain ⟨ρ, hρ, hl⟩ := List.any_eq_true.mp hv
    have := run.readCheck x hx r hr y hy hne hw ρ hρ hl
    omega
  · intro hlt
    apply Classical.byContradiction
    intro hv
    have hvf : p.vis x r y = false := by simpa using hv
    obtain ⟨hackQ, hlands⟩ := run.advisory y hy r.1 hw
    -- The write's quorum meets the read's quorum: it landed there after the read.
    obtain ⟨ρ0, hρ0a, hρ0r⟩ := q.inter r.1 _ _ hackQ (run.readQuorum x hx r hr)
    obtain ⟨a0, ha0⟩ := Option.isSome_iff_exists.mp (hlands ρ0 hρ0a)
    have hnot0 : landedBefore p y.id r.1 ρ0 r.2 = false := by
      have := List.any_eq_false.mp hvf ρ0 hρ0r
      simpa using this
    have hsnap_lt := run.readReg x hx r hr y hy hne hw ρ0 hρ0r a0 ha0
      (landedBefore_false ha0 hnot0)
    -- The write's quorum meets the validation quorum: Check or ValReg refuses it.
    obtain ⟨ρ1, hρ1a, hρ1v⟩ := q.inter r.1 _ _ hackQ (run.valQuorum x hx r hr)
    obtain ⟨a1, ha1⟩ := Option.isSome_iff_exists.mp (hlands ρ1 hρ1a)
    by_cases hval : a1 < x.validatedAt
    · have := run.check x hx r hr y hy hne hw ρ1 hρ1v a1 ha1 hval
      omega
    · have := run.valReg x hx r hr y hy hne hw ρ1 hρ1v a1 ha1 hval
      omega

/-- A run that obeys the replicated protocol is a `VisRun` under its placement's visibility: quorum intersection gives the visibility fact. -/
theorem ClusterRun.toVisRun {q : Quorums} {p : Placement} {its : List Item}
    (run : ClusterRun q p its) : VisRun p.vis its where
  sorted := run.sorted
  nodup := run.nodup
  ownHidden := by
    intro x hx r hr
    unfold Placement.vis
    rw [List.any_eq_false]
    intro ρ hρ
    simp [run.ownAfter x hx r hr ρ hρ]
  visIff := fun x hx r hr y hy hne hw => run.visIff hx hy hr hne hw
  realTime := run.realTime

/-- **CL-90, cluster half (ADR-025 point 10): QUORUM writes under the advisory, with the
    transactional read, the watermark raise and the data check at QUORUM, are strictly
    serializable** in timestamp order: transactions at their commit timestamps, plain writes at
    their stored timestamps. -/
theorem cluster_commit_validation_strictly_serializable {q : Quorums} {p : Placement}
    {its : List Item} (run : ClusterRun q p its) :
    strictlySerializableBy (recsBy p.vis its) (tsOrder its) = true :=
  visRun_strictly_serializable run.toVisRun

/-- The same statement in the `History` form the checker uses. -/
theorem cluster_commit_validation_history {q : Quorums} {p : Placement} {its : List Item}
    (run : ClusterRun q p its) (h : History) (hc : h.committed = recsBy p.vis its) :
    StrictlySerializable h :=
  ⟨tsOrder its, hc ▸ cluster_commit_validation_strictly_serializable run⟩

/-! ## Counterexample: a write acknowledged by ONE replica, without the advisory

Three replicas `0, 1, 2` of key `0`; a quorum is any two.
- plain write `W` (`append 0 1`, id 1) is stamped `5` and acknowledged at `ONE` by replica `2`
  alone, landing there at instant `3`;
- transaction `X` (id 2) takes snapshot `10`, reads key `0` from replicas `{0, 1}` at instant
  `20` and sees `[]`; it validates on `{0, 1}` at `30`, finds no write, and commits `append 0 2`
  at timestamp `40`, landing on all three replicas at `35`;
- a later reader `R` (id 3) reads key `0` from `{1, 2}` at instant `50` and sees `[1, 2]`.

`W` finished before `X` began, so real time and timestamps both put it first, yet `X` read
`[]`. No replica `X` asked ever held `W`, so ReadReg, ValReg, Check and ReadCheck all hold on
every replica asked (`oneWrite_obeys_replica_rules`); only `advisory` fails. -/

def itW : Item := ⟨1, [], [(0, 1)], 0, 5, 0, 3, 0, 4⟩
def itX : Item := ⟨2, [(0, 20)], [(0, 2)], 10, 40, 30, 35, 15, 41⟩
def itR : Item := ⟨3, [(0, 50)], [], 45, 60, 55, 99, 50, 60⟩
def oneWriteRun : List Item := [itW, itX, itR]

def oneWritePlacement : Placement where
  landed := fun id _ ρ =>
    if id = 1 then (if ρ = 2 then some 3 else none)
    else if id = 2 then some 35 else none
  readQ := fun id _ => if id = 2 then [0, 1] else [1, 2]
  valQ := fun id _ => if id = 2 then [0, 1] else [1, 2]
  ackQ := fun id _ => if id = 1 then [2] else [0, 1, 2]

/-- What the run commits: `X` read `[]`, `R` read `[1, 2]`. -/
theorem oneWrite_records :
    (recsBy oneWritePlacement.vis oneWriteRun).map TxnRec.reads = [[], [[]], [[1, 2]]] := by
  native_decide

/-- Every per-replica rule holds on every replica `X` asked: the write was never there. -/
theorem oneWrite_obeys_replica_rules :
    (oneWritePlacement.readQ 2 (0, 20)).all
        (fun ρ => !landedBefore oneWritePlacement 1 0 ρ 20 &&
          (oneWritePlacement.landed 1 0 ρ).isNone) = true ∧
      (oneWritePlacement.valQ 2 0).all
        (fun ρ => (oneWritePlacement.landed 1 0 ρ).isNone) = true := by
  native_decide

/-- **Counterexample: without the advisory, the committed set has no serial order.** -/
theorem oneWrite_not_serializable :
    (perms ((recsBy oneWritePlacement.vis oneWriteRun).map TxnRec.id)).any
      (fun order => serializableBy (recsBy oneWritePlacement.vis oneWriteRun) order) = false := by
  native_decide

/-- The write's acknowledging set is one replica, not a quorum of three: `advisory` is the only
    rule this run breaks. -/
theorem oneWrite_breaks_only_the_advisory : (oneWritePlacement.ackQ 1 0).length = 1 := by
  native_decide

/-! ## Repair, then fence (t_c57e6b0f)

The advisory makes every write admitted after it quorum-acknowledged. It says nothing about a
write acknowledged at `ONE` BEFORE the table carried the advisory: such a write may sit on fewer
than a quorum of replicas, and a hint that would spread it is refused by the watermark floor.
The stakeholder decision (2026-12-05): such rows are repaired to quorum, and the fence holds
until that repair completes. The fence, in order:

1. every member applies the table's advisory, so no coordinator admits a new sub-quorum write
   and every replica's watermark floor refuses one still in flight;
2. a repair of the table compares every replica of every range and copies each write to the
   replicas missing it, so every write that landed anywhere is held by a quorum;
3. only then may a transaction on the table validate.

A copy made by one replica for another (repair, bootstrap streaming, read repair) carries the
write's original timestamp, which can be below the watermark floor, so it cannot pass the
plain-write rule; it is written past the watermark. The proof needs the watermark rules only on
the replicas of ONE quorum holding each write (`heldQ`): the write's own acknowledging quorum
after the advisory, or the quorum the fence's repair left it on before. A copy outside that
quorum is constrained only by what a read or a validation does with it (ReadCheck, Check). A
copy inside it, made by the fence's repair, is safe because the fence keeps every transactional
read of the table waiting until the repair is done: it landed before every such read.

`RepairFenceRun` states this: every write is held by a quorum once the repair is done
(`repaired`); on that quorum, a copy (`byCopy`) precedes every transactional read of its key
(`fence`) and every other landing obeys ReadReg and ValReg. It is strictly serializable
(**`repair_then_fence_strictly_serializable`**). Two counterexamples show each half is needed:
`fenceWithoutRepair_not_serializable` (the fence alone, with no repair) and
`repairAfterRead_not_serializable` (a repair whose copy lands after a transaction read). -/

/-- A placement in which some landings are copies made by another replica. -/
structure RepairPlacement extends Placement where
  /-- `y`'s write of `k` reached `ρ` as a copy from another replica (repair, streaming, read
      repair), not through `y`'s own write path, so the watermark did not admit it. -/
  byCopy : TxnId → Key → Replica → Bool
  /-- A quorum of replicas holding `y`'s write of `k` once the fence's repair completed. -/
  heldQ : TxnId → Key → List Replica

/-- The replicated protocol with repair-then-fence in place of the advisory premise. -/
structure RepairFenceRun (q : Quorums) (p : RepairPlacement) (its : List Item) : Prop where
  sorted : its.Pairwise (fun a b => a.ts < b.ts)
  nodup : (its.map Item.id).Nodup
  snapBefore : ∀ x ∈ its, ∀ r ∈ x.reads, x.snap < x.ts ∧ r.2 < x.validatedAt
  readQuorum : ∀ x ∈ its, ∀ r ∈ x.reads, q.isQ r.1 (p.readQ x.id r)
  valQuorum : ∀ x ∈ its, ∀ r ∈ x.reads, q.isQ r.1 (p.valQ x.id r.1)
  /-- **Repaired**: once the repair is done, every write to a key is held by a quorum: a
      write admitted after the advisory by its acknowledgement, an earlier one by the repair. -/
  repaired : ∀ y ∈ its, ∀ k, Writes y k →
    q.isQ k (p.heldQ y.id k) ∧ ∀ ρ ∈ p.heldQ y.id k, (p.landed y.id k ρ).isSome = true
  /-- **Fence**: on the quorum holding a write, every copy landed before every transactional
      read of its key. -/
  fence : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ρ a, ρ ∈ p.heldQ y r.1 →
    p.byCopy y r.1 ρ = true → p.landed y r.1 ρ = some a → a < r.2
  ownAfter : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ ρ ∈ p.readQ x.id r,
    landedBefore p.toPlacement x.id r.1 ρ r.2 = false
  readCheck : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ∀ ρ ∈ p.readQ x.id r, landedBefore p.toPlacement y.id r.1 ρ r.2 = true → y.ts ≤ x.snap
  /-- **ReadReg**, on the quorum holding the write, for every landing that is not a copy. -/
  readReg : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ∀ ρ ∈ p.readQ x.id r, ρ ∈ p.heldQ y.id r.1 → p.byCopy y.id r.1 ρ = false →
      ∀ a, p.landed y.id r.1 ρ = some a → ¬ a < r.2 → x.snap < y.ts
  /-- **Check**, on every landing: the data check reads whatever the replica stores. -/
  check : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ∀ ρ ∈ p.valQ x.id r.1, ∀ a, p.landed y.id r.1 ρ = some a → a < x.validatedAt →
      y.ts ≤ x.snap
  /-- **ValReg**, on the quorum holding the write, for every landing that is not a copy. -/
  valReg : ∀ x ∈ its, ∀ r ∈ x.reads, ∀ y ∈ its, y.ts ≠ x.ts → Writes y r.1 →
    ∀ ρ ∈ p.valQ x.id r.1, ρ ∈ p.heldQ y.id r.1 → p.byCopy y.id r.1 ρ = false →
      ∀ a, p.landed y.id r.1 ρ = some a → ¬ a < x.validatedAt → x.ts < y.ts
  realTime : ∀ a ∈ its, ∀ b ∈ its, a.completeUs ≤ b.invokeUs → a.ts < b.ts

/-- **Repair-then-fence gives the visibility law.** The quorum holding the write meets the
    read's quorum and the validation's quorum; a copy on either landed before the read, so it
    was seen or the data check refused it, and any other landing obeys the watermark rules. -/
theorem RepairFenceRun.visIff {q : Quorums} {p : RepairPlacement} {its : List Item}
    (run : RepairFenceRun q p its) {x y : Item} (hx : x ∈ its) (hy : y ∈ its) {r : Key × Nat}
    (hr : r ∈ x.reads) (hne : y.ts ≠ x.ts) (hw : Writes y r.1) :
    p.vis x r y = true ↔ y.ts < x.ts := by
  obtain ⟨hsnap, hval⟩ := run.snapBefore x hx r hr
  constructor
  · intro hv
    obtain ⟨ρ, hρ, hl⟩ := List.any_eq_true.mp hv
    have := run.readCheck x hx r hr y hy hne hw ρ hρ hl
    omega
  · intro hlt
    apply Classical.byContradiction
    intro hv
    have hvf : p.vis x r y = false := by simpa using hv
    obtain ⟨hheld, hlands⟩ := run.repaired y hy r.1 hw
    -- The quorum holding the write meets the read's quorum.
    obtain ⟨ρ0, hρ0h, hρ0r⟩ := q.inter r.1 _ _ hheld (run.readQuorum x hx r hr)
    obtain ⟨a0, ha0⟩ := Option.isSome_iff_exists.mp (hlands ρ0 hρ0h)
    have hnot0 : landedBefore p.toPlacement y.id r.1 ρ0 r.2 = false := by
      have := List.any_eq_false.mp hvf ρ0 hρ0r
      simpa using this
    have hlate0 := landedBefore_false ha0 hnot0
    have hsnap_lt : x.snap < y.ts := by
      cases hrep0 : p.byCopy y.id r.1 ρ0 with
      | true =>
          -- A copy on the holding quorum landed before the read, so the read saw it.
          have := run.fence x hx r hr y.id ρ0 a0 hρ0h hrep0 ha0
          omega
      | false => exact run.readReg x hx r hr y hy hne hw ρ0 hρ0r hρ0h hrep0 a0 ha0 hlate0
    -- The quorum holding the write meets the validation's quorum.
    obtain ⟨ρ1, hρ1h, hρ1v⟩ := q.inter r.1 _ _ hheld (run.valQuorum x hx r hr)
    obtain ⟨a1, ha1⟩ := Option.isSome_iff_exists.mp (hlands ρ1 hρ1h)
    by_cases hbefore : a1 < x.validatedAt
    · have := run.check x hx r hr y hy hne hw ρ1 hρ1v a1 ha1 hbefore
      omega
    · cases hrep1 : p.byCopy y.id r.1 ρ1 with
      | true =>
          have := run.fence x hx r hr y.id ρ1 a1 hρ1h hrep1 ha1
          omega
      | false =>
          have := run.valReg x hx r hr y hy hne hw ρ1 hρ1v hρ1h hrep1 a1 ha1 hbefore
          omega

/-- A repair-then-fence run is a `VisRun` under its placement's visibility. -/
theorem RepairFenceRun.toVisRun {q : Quorums} {p : RepairPlacement} {its : List Item}
    (run : RepairFenceRun q p its) : VisRun p.vis its where
  sorted := run.sorted
  nodup := run.nodup
  ownHidden := by
    intro x hx r hr
    unfold Placement.vis
    rw [List.any_eq_false]
    intro ρ hρ
    simp [run.ownAfter x hx r hr ρ hρ]
  visIff := fun x hx r hr y hy hne hw => run.visIff hx hy hr hne hw
  realTime := run.realTime

/-- **t_c57e6b0f: rows written below quorum before the advisory, repaired to quorum while the
    fence holds, keep the cluster protocol strictly serializable** in timestamp order. -/
theorem repair_then_fence_strictly_serializable {q : Quorums} {p : RepairPlacement}
    {its : List Item} (run : RepairFenceRun q p its) :
    strictlySerializableBy (recsBy p.vis its) (tsOrder its) = true :=
  visRun_strictly_serializable run.toVisRun

/-- The same statement in the `History` form the checker uses. -/
theorem repair_then_fence_history {q : Quorums} {p : RepairPlacement} {its : List Item}
    (run : RepairFenceRun q p its) (h : History) (hc : h.committed = recsBy p.vis its) :
    StrictlySerializable h :=
  ⟨tsOrder its, hc ▸ repair_then_fence_strictly_serializable run⟩

/-! ### Counterexample: the fence without the repair

The history of `oneWrite_not_serializable`, read as a write `W` acknowledged at `ONE` before the
table carried the advisory. Every member has since applied the advisory and the fence has
opened, but no repair ran: `W` is still held by replica `2` alone. The fence premise holds (the
repair made no copy at all), every per-replica rule holds on every replica `X` asked, and only
`repaired` fails. -/

def fenceNoRepair : RepairPlacement :=
  { oneWritePlacement with
    byCopy := fun _ _ _ => false
    heldQ := fun id _ => if id = 1 then [2] else [0, 1, 2] }

/-- The fence premise holds: there is no repair copy to land late. -/
theorem fenceWithoutRepair_fence_holds :
    ∀ y k ρ, fenceNoRepair.byCopy y k ρ = false := fun _ _ _ => rfl

/-- Without the repair, `W` is held by one replica of three, not a quorum. -/
theorem fenceWithoutRepair_breaks_only_repaired : (fenceNoRepair.heldQ 1 0).length = 1 := by
  decide

/-- **Counterexample: the fence without the repair has no serial order.** -/
theorem fenceWithoutRepair_not_serializable :
    (perms ((recsBy fenceNoRepair.vis oneWriteRun).map TxnRec.id)).any
      (fun order => serializableBy (recsBy fenceNoRepair.vis oneWriteRun) order) = false := by
  decide

/-! ### Counterexample: a repair copy that lands after a transaction read

The same `W` (stamped `5`, on replica `2` from instant `3`). The fence opens too early, while the
repair is still running: `X` takes snapshot `10` and reads key `0` from `{0, 1}` at instant `20`,
seeing `[]`. The repair then copies `W` to replica `1` at instant `25`, past the watermark `X`'s
read raised. `X` validates on `{0, 1}` at `30`: replica `1` now holds `W`, but `W`'s stamp `5` is
not after the snapshot, so the data check passes, and `X` commits at `40`. `W` is held by the
quorum `{1, 2}`, so `repaired` holds; the repair copy landed after `X`'s read, so `fence` fails.
The history is the one above and has no serial order. -/

def repairAfterRead : RepairPlacement :=
  { landed := fun id _ ρ =>
      if id = 1 then (if ρ = 2 then some 3 else if ρ = 1 then some 25 else none)
      else if id = 2 then some 35 else none
    readQ := fun id _ => if id = 2 then [0, 1] else [1, 2]
    valQ := fun id _ => if id = 2 then [0, 1] else [1, 2]
    ackQ := fun id _ => if id = 1 then [2] else [0, 1, 2]
    byCopy := fun id _ ρ => id = 1 && ρ = 1
    heldQ := fun id _ => if id = 1 then [1, 2] else [0, 1, 2] }

/-- What the run commits: `X` read `[]`, `R` read `[1, 2]`, as in `oneWrite_records`. -/
theorem repairAfterRead_records :
    (recsBy repairAfterRead.vis oneWriteRun).map TxnRec.reads = [[], [[]], [[1, 2]]] := by
  decide

/-- The repair left `W` on a quorum (two of three replicas), and the data check on the replica
    `X` validated against passes, because `W`'s stamp is not after `X`'s snapshot. -/
theorem repairAfterRead_repaired_and_checked :
    (repairAfterRead.heldQ 1 0).length = 2 ∧
      (repairAfterRead.heldQ 1 0).all (fun ρ => (repairAfterRead.landed 1 0 ρ).isSome) = true ∧
      decide (itW.ts ≤ itX.snap) = true := by
  decide

/-- The one rule broken: the repair's copy on replica `1` landed at `25`, after `X`'s read at `20`. -/
theorem repairAfterRead_breaks_only_the_fence :
    repairAfterRead.byCopy 1 0 1 = true ∧ 1 ∈ repairAfterRead.heldQ 1 0 ∧
      repairAfterRead.landed 1 0 1 = some 25 ∧
      ¬ (25 < 20) := by
  decide

/-- **Counterexample: a repair that finishes after the fence opens has no serial order.** -/
theorem repairAfterRead_not_serializable :
    (perms ((recsBy repairAfterRead.vis oneWriteRun).map TxnRec.id)).any
      (fun order => serializableBy (recsBy repairAfterRead.vis oneWriteRun) order) = false := by
  decide

end Ferrosa.Accord.CommitValidationCluster
