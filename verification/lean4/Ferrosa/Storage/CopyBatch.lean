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

import Std

/-! Functional specification of the local COPY optimizations.
The codec round trip is a premise checked separately by Rust tests. No claim
about allocation identity, syscall success, or concurrent CAS fairness. -/
namespace Ferrosa.CopyBatch

variable {α β : Type}

/-- Switching at any prefix, including the empty prefix, preserves replay order. -/
theorem spill_replay (enc : α → β) (dec : β → α)
    (roundtrip : ∀ x, dec (enc x) = x) (front suffix : List α) :
    ((front.map enc) ++ (suffix.map enc)).map dec = front ++ suffix := by
  simp [List.map_append, List.map_map, Function.comp_def, roundtrip]

/-- Slicing a complete field without a transformation gives exactly the
copied field, regardless of surrounding columns or frame suffix. -/
theorem field_view (pre field post : List UInt8) :
    ((pre ++ field ++ post).drop pre.length).take field.length = field := by
  simp [List.append_assoc]

/-- One update per relation has the same visible epoch as per-row updates.
Keys represent (name, incarnation), so recreating a table yields a new key. -/
def publish (commit : Nat) (old : Nat → Nat) (keys : List Nat) (q : Nat) : Nat :=
  keys.foldl (fun e k => if k = q then commit else e) (old q)

/-- Publication updates precisely the keys present in the batch. -/
theorem epoch_at (commit : Nat) (old : Nat → Nat) (keys : List Nat) (q : Nat) :
    publish commit old keys q = if q ∈ keys then commit else old q := by
  unfold publish
  generalize old q = x
  induction keys generalizing x with
  | nil => simp
  | cons k ks ih =>
    rw [List.foldl_cons, ih]
    by_cases h : q ∈ ks <;> simp [h, eq_comm]

/-- Reordering or deduplicating keys preserves every published epoch. -/
theorem same_epochs (commit : Nat) (old : Nat → Nat) (xs ys : List Nat)
    (same : ∀ k, k ∈ xs ↔ k ∈ ys) :
    publish commit old xs = publish commit old ys := by
  funext q
  simp only [epoch_at, same]

/-- A combined admission and size scan makes the same accept/reject
decision as two complete passes for the same observed predicates. -/
theorem preflight (admit valid : α → Bool) (xs : List α) :
    xs.all (fun x => admit x && valid x) = (xs.all admit && xs.all valid) := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.all_cons, ih]
    cases admit x <;> cases valid x <;> simp

inductive Event where
  | wal | barrier | apply | notify
  deriving DecidableEq

def effects (accepted durable : Bool) (xs : List α) : List Event :=
  if accepted then xs.map (fun _ => .wal) ++ [.barrier] ++
    (if durable then xs.map (fun _ => .apply) ++ xs.map (fun _ => .notify) else [])
  else []

/-- A failed durability barrier prevents both row application and observer notification. -/
theorem failed_sync_no_visibility (xs : List α) :
    Event.apply ∉ effects true false xs ∧ Event.notify ∉ effects true false xs := by
  simp [effects]

/-- Combining the admission and validity passes preserves the batch event sequence. -/
theorem same_effects (admit valid : α → Bool) (xs : List α) (durable : Bool) :
    effects (xs.all (fun x => admit x && valid x)) durable xs =
    effects (xs.all admit && xs.all valid) durable xs := by
  rw [preflight]

/-- A fresh snapshot can reuse the immutable write set. For a snapshot that
already observed keys, the union must preserve all earlier observations. -/
def register (seen written : α → Prop) : α → Prop := fun k => seen k ∨ written k

/-- With no prior observations the registered set equals the write set. -/
theorem share_fresh_root (written : α → Prop) :
    register (fun _ => False) written = written := by
  funext k
  simp [register]

/-- Registering writes preserves each key already observed by the snapshot. -/
theorem retain_observations (seen written : α → Prop) (k : α) (h : seen k) :
    register seen written k := Or.inl h

/-- Reusing a fixed statement shape agrees with constructing a fresh map
when every supplied/defaulted slot is overwritten, including SQL NULL. -/
theorem overwrite_slots (shape : α → Bool) (old row : α → Option β)
    (fixed : ∀ k, shape k = false → old k = none) :
    (fun k => if shape k then row k else old k) =
    (fun k => if shape k then row k else none) := by
  funext k
  cases h : shape k with
  | false => simp [fixed k h]
  | true => rfl

/-- Cache the most recent qualified storage identity. Both components must
match, including across changes of keyspace and replay pass boundaries. -/
def reuseTable (cached : Option (String × String)) (ks name : String) :=
  match cached with
  | some (a, b) => if a = ks ∧ b = name then (a,b) else (ks,name)
  | none => (ks,name)

/-- Reusing a cached table identity always returns the requested keyspace and table. -/
theorem reuse_exact (cached : Option (String × String)) (ks name : String) :
    reuseTable cached ks name = (ks,name) := by
  rcases cached with _ | ⟨a,b⟩
  · rfl
  · unfold reuseTable
    split <;> simp_all

/-- Local versions keep identity, key and both images. Partition routing
bytes can be left out when the consumer factors through this projection. -/
theorem local_projection (rows : List (α × β)) (applyLocal : α → α) :
    (rows.map Prod.fst).map applyLocal =
      rows.map (fun r => applyLocal r.1) := by
  simp [List.map_map, Function.comp_def]

end Ferrosa.CopyBatch
