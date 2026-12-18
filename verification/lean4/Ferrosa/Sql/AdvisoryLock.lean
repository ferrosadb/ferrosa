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
  Ferrosa formal specification — session-level advisory locks
  ===========================================================

  `pg_advisory_lock(bigint)`, `pg_try_advisory_lock(bigint)` and
  `pg_advisory_unlock(bigint)`, as sqlx's migrator and mbx-cache use them
  (`specs/in-process/pg-mbx-cache-sql.md`, item 1).

  PostgreSQL's contract (documentation, "Advisory Lock Functions"):

  * a session-level advisory lock is held by one session at a time;
  * it is **re-entrant**: a session that already holds a key may take it again, and must
    unlock it as many times as it locked it before another session can take it;
  * `pg_try_advisory_lock` never waits: it returns `true` and takes the lock, or `false`
    and changes nothing;
  * `pg_advisory_unlock` returns `false` (with a WARNING) for a key the session does not
    hold, and changes nothing;
  * every lock a session holds is released when the session ends.

  `pg_advisory_lock` waits until the try would succeed and then takes it, so it is the
  same transition as a successful try (`lock_is_successful_try`); the model has no
  separate state for waiting.

  The implementation is `ferrosa-postgres/src/advisory.rs`: one `AdvisoryHub` per node
  holding `key → (owner, count)`, and a per-session `AdvisorySession` whose `Drop`
  releases its holds. Scope: the hub is **node-local**, so this model is one node's
  table. A cluster node refuses `lock`/`try` with `0A000` rather than exclude only
  locally (`ferrosa-postgres/specs/fmea.md`). Cross-node locks are forge t_b2d244ba.

  * `try_excludes_other` / `try_after_try_fails` — mutual exclusion.
  * `lock_n_unlock_n_frees` — re-entrancy: n takes need n releases.
  * `unlock_not_held` — unlocking a key you do not hold is `false` and a no-op.
  * `release_drops_owner` / `release_keeps_others` — disconnect frees exactly that
    session's keys.
  * `*_preserves_wf` — a hold always has a positive count.
-/

namespace Ferrosa.Sql.AdvisoryLock

abbrev Key := Int
abbrev Session := Nat

structure Hold where
  owner : Session
  count : Nat
  deriving DecidableEq, Repr

/-- The node's lock table: who holds each key, and how many times. -/
abbrev State := Key → Option Hold

def upd (st : State) (k : Key) (v : Option Hold) : State :=
  fun k' => if k' = k then v else st k'

/-- Writing `v` at `k` and reading `k` back gives `v`. -/
@[simp] theorem upd_same (st : State) (k : Key) (v : Option Hold) : upd st k v k = v := by
  simp [upd]

/-- Writing at `k` leaves every other key's hold unchanged. -/
@[simp] theorem upd_other (st : State) (k k' : Key) (v : Option Hold) (h : k' ≠ k) :
    upd st k v k' = st k' := by
  simp [upd, h]

/-- `pg_try_advisory_lock(k)` by session `s`: the result and the next state. -/
def tryLock (st : State) (s : Session) (k : Key) : Bool × State :=
  match st k with
  | none => (true, upd st k (some ⟨s, 1⟩))
  | some h => if h.owner = s then (true, upd st k (some ⟨s, h.count + 1⟩)) else (false, st)

/-- `pg_advisory_lock(k)`: enabled exactly when the try succeeds, and then the same step. -/
def lockEnabled (st : State) (s : Session) (k : Key) : Prop := (tryLock st s k).1 = true

def lock (st : State) (s : Session) (k : Key) : State := (tryLock st s k).2

/-- `pg_advisory_unlock(k)` by session `s`. -/
def unlock (st : State) (s : Session) (k : Key) : Bool × State :=
  match st k with
  | none => (false, st)
  | some h =>
    if h.owner = s then
      (true, upd st k (if h.count ≤ 1 then none else some ⟨s, h.count - 1⟩))
    else (false, st)

/-- Session end: every key `s` holds is released; other sessions' holds stay. -/
def release (st : State) (s : Session) : State :=
  fun k => match st k with
    | some h => if h.owner = s then none else some h
    | none => none

/-- Well-formed: a recorded hold has a positive count. -/
def WF (st : State) : Prop := ∀ k h, st k = some h → 0 < h.count

/-- When `pg_advisory_lock` may proceed (the key is free or already ours), it does exactly what a successful `pg_advisory_try_lock` does. -/
theorem lock_is_successful_try (st : State) (s : Session) (k : Key) (_h : lockEnabled st s k) :
    lock st s k = (tryLock st s k).2 := rfl

/-- A key held by another session cannot be taken by a try, and the try changes nothing. -/
theorem try_excludes_other (st : State) (s : Session) (k : Key) (h : Hold)
    (hk : st k = some h) (hne : h.owner ≠ s) :
    tryLock st s k = (false, st) := by
  simp [tryLock, hk, hne]

/-- After `s` takes a key, any other session's try on it fails. -/
theorem try_after_try_fails (st : State) (s t : Session) (k : Key)
    (hs : (tryLock st s k).1 = true) (hne : s ≠ t) :
    (tryLock (tryLock st s k).2 t k).1 = false := by
  unfold tryLock at hs ⊢
  cases hk : st k with
  | none => simp [hne]
  | some h =>
    by_cases ho : h.owner = s
    · simp [ho, hne]
    · simp [hk, ho] at hs

/-- Unlocking a key the session does not hold returns `false` and changes nothing. -/
theorem unlock_not_held (st : State) (s : Session) (k : Key)
    (h : ∀ hd, st k = some hd → hd.owner ≠ s) :
    unlock st s k = (false, st) := by
  unfold unlock
  cases hk : st k with
  | none => rfl
  | some hd => simp [h hd hk]

/-- `n` takes by one session from a free key. -/
def lockN (s : Session) (k : Key) : Nat → State → State
  | 0, st => st
  | n + 1, st => lockN s k n (lock st s k)

/-- `n` releases by one session. -/
def unlockN (s : Session) (k : Key) : Nat → State → State
  | 0, st => st
  | n + 1, st => unlockN s k n (unlock st s k).2

/-- Locking a key the session already holds `c + 1` times, `n` more times, leaves it held `c + 1 + n` times (re-entrancy counts). -/
theorem lockN_count (s : Session) (k : Key) :
    ∀ (n c : Nat) (st : State), st k = some ⟨s, c + 1⟩ →
      lockN s k n st k = some ⟨s, c + 1 + n⟩
  | 0, c, st, h => by simpa [lockN] using h
  | n + 1, c, st, h => by
    have step : lock st s k k = some ⟨s, c + 2⟩ := by
      simp [lock, tryLock, h]
    have := lockN_count s k n (c + 1) (lock st s k) step
    simp only [lockN]
    rw [this]
    congr 2
    omega

/-- A session holding a key `n > 0` times frees it after exactly `n` unlocks. -/
theorem unlockN_count (s : Session) (k : Key) :
    ∀ (n : Nat) (st : State), st k = some ⟨s, n⟩ → 0 < n → unlockN s k n st k = none
  | 0, _, _, hpos => absurd hpos (Nat.lt_irrefl 0)
  | n + 1, st, h, _ => by
    simp only [unlockN]
    cases n with
    | zero => simp [unlockN, unlock, h]
    | succ m =>
      have step : (unlock st s k).2 k = some ⟨s, m + 1⟩ := by
        simp [unlock, h]
      exact unlockN_count s k (m + 1) _ step (Nat.succ_pos m)

/-- Re-entrancy: from a free key, `n ≥ 1` takes followed by `n` releases free it again. -/
theorem lock_n_unlock_n_frees (st : State) (s : Session) (k : Key) (n : Nat)
    (hfree : st k = none) (hn : 0 < n) :
    unlockN s k n (lockN s k n st) k = none := by
  cases n with
  | zero => exact absurd hn (Nat.lt_irrefl 0)
  | succ m =>
    have first : lock st s k k = some ⟨s, 0 + 1⟩ := by simp [lock, tryLock, hfree]
    have held : lockN s k (m + 1) st k = some ⟨s, m + 1⟩ := by
      simp only [lockN]
      rw [lockN_count s k m 0 (lock st s k) first]
      congr 2
      omega
    exact unlockN_count s k (m + 1) _ held (Nat.succ_pos m)

/-- With fewer releases than takes, another session still cannot take the key. -/
theorem partial_unlock_still_excludes (st : State) (s t : Session) (k : Key) (n : Nat)
    (hfree : st k = none) (hne : s ≠ t) :
    (tryLock (unlockN s k n (lockN s k (n + 1) st)) t k).1 = false := by
  have first : lock st s k k = some ⟨s, 0 + 1⟩ := by simp [lock, tryLock, hfree]
  have held : lockN s k (n + 1) st k = some ⟨s, n + 1⟩ := by
    simp only [lockN]
    rw [lockN_count s k n 0 (lock st s k) first]
    congr 2
    omega
  have rest : ∀ (j c : Nat) (st' : State), st' k = some ⟨s, c + j + 1⟩ →
      unlockN s k j st' k = some ⟨s, c + 1⟩ := by
    intro j
    induction j with
    | zero => intro c st' h; simpa [unlockN] using h
    | succ j ih =>
      intro c st' h
      simp only [unlockN]
      apply ih c
      have hc : ¬ (c + (j + 1) + 1 ≤ 1) := by omega
      simp [unlock, h, hc]
      omega
  have left : unlockN s k n (lockN s k (n + 1) st) k = some ⟨s, 0 + 1⟩ :=
    rest n 0 _ (by rw [held]; congr 2; omega)
  simp [tryLock, left, hne]

/-- After session end, no key is held by that session. -/
theorem release_drops_owner (st : State) (s : Session) (k : Key) (h : Hold)
    (hk : release st s k = some h) : h.owner ≠ s := by
  unfold release at hk
  cases hst : st k with
  | none => simp [hst] at hk
  | some h' =>
    by_cases ho : h'.owner = s
    · simp [hst, ho] at hk
    · simp [hst, ho] at hk
      rw [← hk]
      exact ho

/-- Session end leaves every other session's hold untouched. -/
theorem release_keeps_others (st : State) (s : Session) (k : Key) (h : Hold)
    (hk : st k = some h) (hne : h.owner ≠ s) : release st s k = some h := by
  simp [release, hk, hne]

/-- A try-lock keeps every hold's count positive (well-formedness). -/
theorem tryLock_preserves_wf (st : State) (s : Session) (k : Key) (hw : WF st) :
    WF (tryLock st s k).2 := by
  intro k' h' hk'
  unfold tryLock at hk'
  cases hk : st k with
  | none =>
    simp only [hk] at hk'
    by_cases e : k' = k
    · subst e; simp at hk'; rw [← hk']; exact Nat.one_pos
    · rw [upd_other _ _ _ _ e] at hk'; exact hw k' h' hk'
  | some h =>
    simp only [hk] at hk'
    by_cases ho : h.owner = s
    · simp only [ho, ↓reduceIte] at hk'
      by_cases e : k' = k
      · subst e; simp at hk'; rw [← hk']; exact Nat.succ_pos _
      · rw [upd_other _ _ _ _ e] at hk'; exact hw k' h' hk'
    · simp only [ho, ↓reduceIte] at hk'; exact hw k' h' hk'

/-- An unlock keeps every hold's count positive: the last unlock removes the hold rather than leaving a zero count. -/
theorem unlock_preserves_wf (st : State) (s : Session) (k : Key) (hw : WF st) :
    WF (unlock st s k).2 := by
  intro k' h' hk'
  unfold unlock at hk'
  cases hk : st k with
  | none => simp only [hk] at hk'; exact hw k' h' hk'
  | some h =>
    simp only [hk] at hk'
    by_cases ho : h.owner = s
    · simp only [ho, ↓reduceIte] at hk'
      by_cases e : k' = k
      · subst e
        by_cases hc : h.count ≤ 1
        · simp [hc] at hk'
        · simp [hc] at hk'; rw [← hk']; show 0 < h.count - 1; omega
      · rw [upd_other _ _ _ _ e] at hk'; exact hw k' h' hk'
    · simp only [ho, ↓reduceIte] at hk'; exact hw k' h' hk'

/-- Releasing a session's holds on disconnect keeps the state well-formed. -/
theorem release_preserves_wf (st : State) (s : Session) (hw : WF st) : WF (release st s) := by
  intro k h hk
  unfold release at hk
  cases hst : st k with
  | none => simp [hst] at hk
  | some h' =>
    by_cases ho : h'.owner = s
    · simp [hst, ho] at hk
    · simp [hst, ho] at hk; rw [← hk]; exact hw k h' hst

end Ferrosa.Sql.AdvisoryLock
