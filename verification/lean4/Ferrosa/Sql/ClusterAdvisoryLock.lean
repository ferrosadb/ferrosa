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
  Ferrosa formal specification — cluster-wide session advisory locks
  ==================================================================

  `AdvisoryLock.lean` is one node's lock table. On a cluster, sessions on different nodes
  must exclude each other (forge t_b2d244ba). The table moves into a linearizable
  compare-and-set store (Accord's single-row conditional write, the path CQL `IF` uses);
  `ferrosa-postgres/src/advisory_cluster.rs` is the implementation.

  Two kinds of row:

  * a **lock row** per key: `(node, incarnation, session, count)`;
  * a **liveness row** per node: `(incarnation, heartbeat, dead)`.

  Every change is one CAS on one row: it succeeds only if the row still equals what the
  caller read. So the store is the single serialization point, and a lock row names at
  most one owner — the per-node model's `try_excludes_other`, lifted to the cluster.

  A node that stops (crash, partition) must not hold its keys forever. Clocks are NOT
  assumed synchronized; only their RATES are bounded: every node's monotonic clock
  advances between `lo` and `hi` local ticks per real tick.

  * The holder renews its liveness row every R. If it cannot complete a renewal within
    `F` local ticks of STARTING one, it **fences**: it terminates every session holding a
    cluster lock (the client learns its locks are gone, as on a PostgreSQL crash) and
    stops renewing.
  * A contender may take a key held by node `n` only after it has seen `n`'s liveness row
    unchanged for `L` local ticks, and only by first CAS-marking that exact row dead
    (so a late renewal of `n` fails), then CAS-replacing the lock row.

  Section 1 proves the CAS layer's exclusion. Section 2 proves the timing condition:
  with `F * hi < L * lo`, the holder has fenced before any contender takes over, so two
  sessions never both believe they hold a key.

  Known gap (documented in `ferrosa-postgres/specs/fmea.md`): a COMMIT the fenced session
  had already handed to Accord may still land after the takeover. PostgreSQL has the
  same window when a backend's lock is dropped by a crash after its commit record is
  flushed; closing it needs fencing tokens on writes, which advisory locks do not carry.
-/

namespace Ferrosa.Sql.ClusterAdvisoryLock

abbrev Key := Int

/-- A session, globally named by its node, that node's incarnation and the local id. -/
structure Owner where
  node : Nat
  incarnation : Nat
  session : Nat
  deriving DecidableEq, Repr

structure LockRow where
  owner : Owner
  count : Nat
  deriving DecidableEq, Repr

abbrev Locks := Key → Option LockRow

def upd (st : Locks) (k : Key) (v : Option LockRow) : Locks :=
  fun k' => if k' = k then v else st k'

/-- One compare-and-set: applies only when the row still equals `expected`. -/
def cas (st : Locks) (k : Key) (expected new : Option LockRow) : Bool × Locks :=
  if st k = expected then (true, upd st k new) else (false, st)

/-! ## 1. The CAS layer

  Every change to a lock row is one compare-and-set against the row as read, so
  two nodes racing for the same key cannot both apply: the loser's expected row
  is stale and its write is refused.
-/

/-- `pg_try_advisory_lock` as the engine issues it: read the row, then CAS. -/
def tryLock (st : Locks) (o : Owner) (k : Key) : Bool × Locks :=
  match st k with
  | none => cas st k none (some ⟨o, 1⟩)
  | some r => if r.owner = o then cas st k (some r) (some ⟨o, r.count + 1⟩) else (false, st)

def unlock (st : Locks) (o : Owner) (k : Key) : Bool × Locks :=
  match st k with
  | none => (false, st)
  | some r =>
    if r.owner = o then
      cas st k (some r) (if r.count ≤ 1 then none else some ⟨o, r.count - 1⟩)
    else (false, st)

/-- A compare-and-set against a row that has changed applies nothing and reports failure. -/
theorem cas_stale_fails (st : Locks) (k : Key) (e n : Option LockRow) (h : st k ≠ e) :
    cas st k e n = (false, st) := by
  simp [cas, h]

/-- A compare-and-set against the row as read applies the new row and reports success. -/
theorem cas_fresh_applies (st : Locks) (k : Key) (e n : Option LockRow) (h : st k = e) :
    cas st k e n = (true, upd st k n) := by
  simp [cas, h]

/-- A key held by one owner cannot be taken by another. -/
theorem try_excludes_other (st : Locks) (o : Owner) (k : Key) (r : LockRow)
    (hk : st k = some r) (hne : r.owner ≠ o) : tryLock st o k = (false, st) := by
  simp [tryLock, hk, hne]

/-- After a successful try by `o`, the row names `o`. -/
theorem try_success_owns (st : Locks) (o : Owner) (k : Key)
    (h : (tryLock st o k).1 = true) : ∃ c, (tryLock st o k).2 k = some ⟨o, c⟩ := by
  unfold tryLock at h ⊢
  cases hk : st k with
  | none => exact ⟨1, by simp [cas, hk, upd]⟩
  | some r =>
    by_cases ho : r.owner = o
    · exact ⟨r.count + 1, by simp [ho, cas, hk, upd]⟩
    · simp [hk, ho] at h

/-- Two different owners can never both have succeeded: after `o` takes `k`, a try by
    any other owner fails. -/
theorem no_two_owners (st : Locks) (o p : Owner) (k : Key)
    (h : (tryLock st o k).1 = true) (hne : o ≠ p) :
    (tryLock (tryLock st o k).2 p k).1 = false := by
  obtain ⟨c, hc⟩ := try_success_owns st o k h
  generalize (tryLock st o k).2 = st' at hc ⊢
  simp [tryLock, hc, hne]

/-- Unlock by a non-owner changes nothing. -/
theorem unlock_other_noop (st : Locks) (o : Owner) (k : Key) (r : LockRow)
    (hk : st k = some r) (hne : r.owner ≠ o) : unlock st o k = (false, st) := by
  simp [unlock, hk, hne]

/-- Takeover of a dead incarnation's row: a CAS against exactly the row that was seen.
    If the holder changed the row meanwhile (renewed its count, unlocked), it fails. -/
def takeover (st : Locks) (k : Key) (seen : LockRow) (o : Owner) : Bool × Locks :=
  cas st k (some seen) (some ⟨o, 1⟩)

/-- A takeover applies only if the row is still the one the contender saw; any change in between makes it fail. -/
theorem takeover_needs_unchanged (st : Locks) (k : Key) (seen : LockRow) (o : Owner)
    (h : st k ≠ some seen) : takeover st k seen o = (false, st) :=
  cas_stale_fails st k _ _ h

/-! ## 2. Fencing before takeover

  Real time is `Nat`. A node's local clock advances at a rate in `[lo, hi]` local ticks per
  real tick, so over a real interval `d` it advances by at least `d * lo` and at most
  `d * hi`.

  * `tr`: real time the holder STARTED its last successful renewal. The renewal's CAS
    lands at or after `tr`.
  * `to`: real time the contender first observed that renewed liveness row; `tr ≤ to`.
  * `tf`: real time the holder fences: it fences once its local clock has advanced `F`
    since `tr`, so `(tf - tr) * lo ≤ F`.
  * `tt`: real time of the takeover: the contender waits until its local clock has
    advanced `L` since `to`, so `L ≤ (tt - to) * hi`.
-/

/-- The holder's fence time, bounded by its slowest clock. -/
structure HolderFence (tr tf F lo : Nat) : Prop where
  after : tr ≤ tf
  by_deadline : (tf - tr) * lo ≤ F

/-- The contender's takeover time, bounded by its fastest clock. -/
structure Takeover (to tt L hi : Nat) : Prop where
  after : to ≤ tt
  waited : L ≤ (tt - to) * hi

/-- The configuration condition. -/
def SafeTiming (F L lo hi : Nat) : Prop := F * hi < L * lo

/-- **Fencing happens strictly before takeover.** -/
theorem fence_before_takeover (tr to tf tt F L lo hi : Nat)
    (hobs : tr ≤ to) (hf : HolderFence tr tf F lo) (ht : Takeover to tt L hi)
    (hsafe : SafeTiming F L lo hi) : tf < tt := by
  have hlo : 0 < lo := by
    rcases Nat.eq_zero_or_pos lo with h | h
    · simp [SafeTiming, h] at hsafe
    · exact h
  -- (tf - tr) * lo * hi ≤ F * hi < L * lo ≤ (tt - to) * hi * lo
  have h1 : (tf - tr) * lo * hi ≤ F * hi := Nat.mul_le_mul_right hi hf.by_deadline
  have h2 : L * lo ≤ (tt - to) * hi * lo := Nat.mul_le_mul_right lo ht.waited
  have h3' : (tf - tr) * lo * hi < (tt - to) * hi * lo :=
    Nat.lt_of_le_of_lt h1 (Nat.lt_of_lt_of_le hsafe h2)
  have h3 : (tf - tr) * (lo * hi) < (tt - to) * (lo * hi) := by
    rw [← Nat.mul_assoc, show (tt - to) * (lo * hi) = (tt - to) * hi * lo by
      rw [Nat.mul_assoc, Nat.mul_comm lo hi, ← Nat.mul_assoc]]
    exact h3'
  have h4 : tf - tr < tt - to := Nat.lt_of_mul_lt_mul_right h3
  have := hf.after
  have := ht.after
  omega

/-- A session believes it holds `k` when the row names it and its node has not fenced. -/
def believes (row : Option LockRow) (fenced : Nat → Bool) (o : Owner) : Prop :=
  row = some ⟨o, (row.map LockRow.count).getD 0⟩ ∧ fenced o.node = false

/-- With safe timing (`fence_before_takeover`) the old holder's node has fenced when the
    contender's takeover CAS lands. After it, the row names the contender and the old
    holder no longer believes it holds the key: at most one believer. -/
theorem single_believer_after_takeover (holder contender : Owner) (k : Key) (st : Locks)
    (seen : LockRow) (hseen : st k = some seen) (fenced : Nat → Bool)
    (hf : fenced holder.node = true) :
    (takeover st k seen contender).2 k = some ⟨contender, 1⟩ ∧
      ¬ believes ((takeover st k seen contender).2 k) fenced holder := by
  refine ⟨by simp [takeover, cas, hseen, upd], ?_⟩
  intro hb
  have h2 := hb.2
  rw [hf] at h2
  exact Bool.noConfusion h2

end Ferrosa.Sql.ClusterAdvisoryLock
