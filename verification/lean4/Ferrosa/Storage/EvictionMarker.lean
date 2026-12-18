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
  Ferrosa formal specification — an eviction marker always names a generation
  that still exists, and the reconcile only removes the ones that cannot
  ==========================================================================

  A `<gen>.evicted` marker tells startup "this generation's `Data.db` is in the
  object store; serve it remote-backed".  Startup refuses to come up when a
  marker names a generation that is neither on local disk nor listed in the
  manifest (`register_evicted_sstables_remote_with`), because serving the table
  without it could silently drop rows.  `startupOk` below is that guard.

  On 2026-11-16/17 (production, 0.36.0) and again on 2026-11-28 (the local
  memory cluster's node2, 0.36.1) the free-space evictor wrote markers for
  generations compaction had just retired: it chose candidates from a manifest
  snapshot, awaited the store check, and then wrote the marker without taking
  the generation guard or re-checking that the generation still existed.
  `buggyEvict` is that write and `the_race_leaves_a_node_that_cannot_start`
  machine-checks the incident: retire then buggy-evict yields a state the
  guard refuses.  `evict` is the ST-114 fix (PR #681): under the generation
  guard, evict only a generation that is still local and listed.
  `evict_preserves_startupOk` and `retire_preserves_startupOk` prove that no
  interleaving of the fixed evictor with retirement can produce an orphan.

  Nodes that already hold orphans need `reconcile`
  (`ferrosa-ctl sstable reconcile-evicted`).  It drops only markers whose
  generation is unlisted, has no stored object, and has a newer listed
  generation that a compaction would have produced.
  `reconcile_keeps_every_stored_generation` and
  `reconcile_keeps_every_listed_generation` prove that it can never move aside a
  marker whose rows still exist on this node, and `reconcile_restores_startup`
  proves that when nothing blocks, the reconciled node passes the guard.

  Generations are `Nat`s (the engine's microsecond generation ids); a table is
  the unit, so one `Node` here is one table directory of one node.
  Transcribed from `ferrosa-storage/src/engine.rs` (`evict_live_generation`,
  `register_evicted_sstables_remote_with`), `compaction/retire.rs`, and
  `evicted_reconcile.rs`.
-/
import Ferrosa.Core

namespace Ferrosa.Storage.EvictionMarker

/-- One table directory of one node, and what its object-store prefix holds. -/
structure Node where
  /-- Generations the node's manifest lists. -/
  listed : List Nat
  /-- Generations whose `Data.db` is on local disk. -/
  onDisk : List Nat
  /-- Generations with at least one object under their key prefix. -/
  stored : List Nat
  /-- Generations carrying a `<gen>.evicted` marker. -/
  markers : List Nat
  deriving DecidableEq, Repr

/-- **The startup guard.**  Every marker names a generation that is local or
    listed; otherwise startup refuses. -/
def startupOk (n : Node) : Prop :=
  ∀ g ∈ n.markers, g ∈ n.onDisk ∨ g ∈ n.listed

instance (n : Node) : Decidable (startupOk n) := by
  unfold startupOk; infer_instance

/-- Compaction retires an input: it leaves the manifest, its files and objects
    go, and (since 39c453808) any marker of it is cleared, all under the
    generation guard. -/
def retire (g : Nat) (n : Node) : Node :=
  { listed := n.listed.filter (· ≠ g)
    onDisk := n.onDisk.filter (· ≠ g)
    stored := n.stored.filter (· ≠ g)
    markers := n.markers.filter (· ≠ g) }

/-- **The defect.**  The 0.36 evictor writes the marker for a candidate taken
    from its pass-start snapshot, whether or not the generation still exists,
    then deletes whatever local files remain. -/
def buggyEvict (g : Nat) (n : Node) : Node :=
  { n with onDisk := n.onDisk.filter (· ≠ g), markers := g :: n.markers }

/-- **The fix (ST-114).**  Under the generation guard: re-check that the
    generation is still local and listed, then mark and delete; otherwise skip. -/
def evict (g : Nat) (n : Node) : Node :=
  if g ∈ n.onDisk ∧ g ∈ n.listed then
    { n with onDisk := n.onDisk.filter (· ≠ g), markers := g :: n.markers }
  else n

/-- The incident: a live, uploaded generation is retired by compaction, then the
    old evictor marks it.  The node can no longer start. -/
theorem the_race_leaves_a_node_that_cannot_start :
    let n0 : Node := { listed := [1], onDisk := [1], stored := [1], markers := [] }
    startupOk n0 ∧ ¬ startupOk (buggyEvict 1 (retire 1 n0)) := by
  decide

/-- The fixed evictor, run in the same interleaving, leaves a startable node. -/
theorem the_fix_on_the_incident_interleaving :
    let n0 : Node := { listed := [1], onDisk := [1], stored := [1], markers := [] }
    startupOk (evict 1 (retire 1 n0)) := by
  decide

/-- The fixed evictor never breaks the startup guard. -/
theorem evict_preserves_startupOk (g : Nat) (n : Node) (h : startupOk n) :
    startupOk (evict g n) := by
  unfold evict
  split
  · rename_i hlive
    intro x hx
    simp only [List.mem_cons] at hx
    rcases hx with rfl | hx
    · exact Or.inr hlive.2
    · rcases h x hx with hd | hl
      · by_cases hxg : x = g
        · subst hxg; exact Or.inr hlive.2
        · exact Or.inl (List.mem_filter.mpr ⟨hd, by simpa using hxg⟩)
      · exact Or.inr hl
  · exact h

/-- Retirement never breaks the startup guard: it clears the marker it orphans. -/
theorem retire_preserves_startupOk (g : Nat) (n : Node) (h : startupOk n) :
    startupOk (retire g n) := by
  intro x hx
  simp only [retire, List.mem_filter, decide_eq_true_eq] at hx ⊢
  rcases h x hx.1 with hd | hl
  · exact Or.inl ⟨hd, hx.2⟩
  · exact Or.inr ⟨hl, hx.2⟩

/-- A marker the reconcile may move aside: unlisted, not local, nothing stored,
    and the table has a newer listed generation that could have absorbed it. -/
def retiredOrphan (n : Node) (g : Nat) : Bool :=
  !(n.onDisk.contains g) && !(n.listed.contains g) && !(n.stored.contains g)
    && n.listed.any (fun l => decide (g < l))

/-- A marker that blocks the reconcile: startup refuses it, and it is not a
    retired orphan (still stored, or nothing newer to hold its rows). -/
def blocking (n : Node) (g : Nat) : Bool :=
  !(n.onDisk.contains g) && !(n.listed.contains g) && !(retiredOrphan n g)

/-- `ferrosa-ctl sstable reconcile-evicted --apply` on a plan with no blocking
    marker: move aside exactly the retired orphans. -/
def reconcile (n : Node) : Node :=
  { n with markers := n.markers.filter (fun g => !(retiredOrphan n g)) }

/-- The reconcile never moves aside a marker whose generation still has objects:
    the rows the marker points at are never orphaned by it. -/
theorem reconcile_keeps_every_stored_generation (n : Node) (g : Nat)
    (hm : g ∈ n.markers) (hs : g ∈ n.stored) : g ∈ (reconcile n).markers := by
  simp [reconcile, retiredOrphan, List.mem_filter, hm, hs]

/-- Nor one whose generation is listed (startup serves it remote-backed). -/
theorem reconcile_keeps_every_listed_generation (n : Node) (g : Nat)
    (hm : g ∈ n.markers) (hl : g ∈ n.listed) : g ∈ (reconcile n).markers := by
  simp [reconcile, retiredOrphan, List.mem_filter, hm, hl]

/-- With no blocking marker, the reconciled node passes the startup guard. -/
theorem reconcile_restores_startup (n : Node)
    (hb : ∀ g ∈ n.markers, blocking n g = false) : startupOk (reconcile n) := by
  intro g hg
  change g ∈ n.onDisk ∨ g ∈ n.listed
  simp only [reconcile, List.mem_filter] at hg
  have hblk := hb g hg.1
  have hkeep := hg.2
  simp only [blocking, Bool.and_eq_false_iff, Bool.not_eq_false'] at hblk
  simp only [Bool.not_eq_true'] at hkeep
  rcases hblk with (hd | hl) | ho
  · exact Or.inl (by simpa using hd)
  · exact Or.inr (by simpa using hl)
  · simp [hkeep] at ho

end Ferrosa.Storage.EvictionMarker
