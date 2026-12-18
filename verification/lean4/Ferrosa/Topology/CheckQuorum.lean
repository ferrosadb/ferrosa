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
  Ferrosa formal specification — CheckQuorum demotes a leader, or it does not
  ==========================================================================

  A leader that has lost quorum contact must give up leadership and its lease, without
  bumping its term, so that the nodes that can still reach each other may pre-vote and
  elect someone.  On 2026-12-01 a three-node production cluster lost one node and did
  none of that: the surviving leader logged `CheckQuorum: leader has lost quorum
  contact, stepping down` every 450 ms for over 1000 s while `ferrosa_raft_is_leader`
  stayed `1`, its followers kept refusing pre-votes on its account, and every write
  failed with `Quorum, required: 2, alive: 1` until the dead node was restarted by hand.

  The cause is a name: the tick handler called `engine.leader_step_down`, which is
  upstream's "step down once a membership *without this node* is committed" routine.
  A leader that is still a voter in the current membership evaluates that transition
  straight back to `Leader`, so the call is the identity on this state.  `buggyTick`
  below is exactly that routine — the identity — and `buggyTick_keeps_leadership`
  machine-checks the defect rather than describing it.  `tick` is the transition the
  handler must perform instead, and the theorems that follow are the four properties
  the incident needed: the role changes (`tick_demotes_a_leader_without_quorum`), the
  term and vote do not (`tick_preserves_term`, `tick_preserves_vote` — a demotion is
  not an election, and a bumped term would defeat pre-vote), the lease is released
  (`tick_drops_the_lease`, hence `demoted_leader_grants_vote`), and a leader that does
  hold quorum is left alone (`tick_keeps_a_leader_with_quorum`).

  Times are milliseconds on a monotone clock.  The ratio is carried as an integer
  fraction so the deadline is exact, and `Nat` subtraction saturates: an ack stamped
  later than `now` reads as a fresh ack, which is the safe direction (it can only
  delay a demotion, never force one).  Transcribed from the fork's
  `openraft/src/engine/check_quorum.rs` (`CheckQuorum::should_step_down`, which is
  already correct) and `openraft/src/core/raft_core.rs` (`handle_tick_check_quorum`,
  which is not).
-/
import Ferrosa.Core

namespace Ferrosa.Topology.CheckQuorum

/-- A node's role in the Raft protocol. -/
inductive Role where
  /-- This node believes it is the leader. -/
  | leader
  /-- This node follows a leader. -/
  | follower
  /-- This node is soliciting votes. -/
  | candidate
  deriving DecidableEq, Repr

/-- The part of a node's Raft state that CheckQuorum reads and writes. -/
structure State where
  /-- Current role. -/
  role : Role
  /-- Current term.  A demotion must not change this. -/
  term : Nat
  /-- The node voted for in this term.  A demotion must not change this either. -/
  vote : Option Nat
  /-- When a quorum last acknowledged this leader, in milliseconds.  `none` means the
      leader has not been acknowledged since it took office. -/
  lastQuorumAck : Option Nat
  /-- When this node became leader.  Only used to grant the `NeverAcked` grace period. -/
  electedAt : Nat
  /-- Until when this node's lease makes it refuse other nodes' vote requests.  A
      deposed leader must not keep one: it is the lease, not the role, that blocks
      pre-vote on the followers' side. -/
  leaseUntil : Nat
  deriving DecidableEq, Repr

/-- CheckQuorum configuration.  `ratioNum / ratioDen` is `check_quorum_ratio`, and
    `ratioNum = 0` is the upstream-compatible "disabled" setting. -/
structure Config where
  /-- `election_timeout_max`, in milliseconds. -/
  electionTimeoutMaxMs : Nat
  /-- Numerator of `check_quorum_ratio`. -/
  ratioNum : Nat
  /-- Denominator of `check_quorum_ratio`. -/
  ratioDen : Nat

/-- The window a leader may go without a quorum ack:
    `check_quorum_ratio × election_timeout_max`. -/
def deadline (c : Config) : Nat :=
  c.electionTimeoutMaxMs * c.ratioNum / c.ratioDen

/-- CheckQuorum is disabled: the upstream default, and a no-op by contract. -/
def disabled (c : Config) : Bool := c.ratioNum == 0

/-- The leader has heard a quorum ack within the deadline. -/
def hasQuorumAck (now : Nat) (s : State) (c : Config) : Bool :=
  match s.lastQuorumAck with
  | some t => now - t ≤ deadline c
  | none => false

/-- **The transition the tick handler must perform.**  A leader that has lost quorum
    contact becomes a follower and releases its lease; the term and the vote are
    untouched, because demoting is not electing.  Everything else is left alone, and a
    disabled CheckQuorum changes nothing. -/
def tick (now : Nat) (s : State) (c : Config) : State :=
  if disabled c then s
  else if s.role = Role.leader ∧ ¬ hasQuorumAck now s c then
    { s with role := Role.follower, leaseUntil := 0 }
  else s

/-- **The defect, as a state transition.**  This is `engine.leader_step_down` — upstream's
    "step down once a membership without this node is committed" — applied to a leader
    that is still a voter: the state comes back unchanged.  The tick handler ran this,
    logged a step-down, and kept the cluster blocked. -/
def buggyTick (_now : Nat) (s : State) (_c : Config) : State := s

/-- Whether this node still refuses other nodes' vote requests: a leader, or a node
    whose lease from a leader it heard from has not run out. -/
def refusesVote (now : Nat) (s : State) : Prop :=
  s.role = Role.leader ∨ now < s.leaseUntil

/-- A node that is not blocking anyone grants its vote. -/
def grantsVote (now : Nat) (s : State) : Prop :=
  ¬ refusesVote now s

/-- **A demotion is not an election:** the term survives it. -/
theorem tick_preserves_term (now : Nat) (s : State) (c : Config) :
    (tick now s c).term = s.term := by
  unfold tick
  repeat' split <;> simp

/-- **A demotion is not an election:** the vote survives it too, so the node does not
    carry a self-vote into the next term by stepping down. -/
theorem tick_preserves_vote (now : Nat) (s : State) (c : Config) :
    (tick now s c).vote = s.vote := by
  unfold tick
  repeat' split <;> simp

/-- **The role changes.**  A leader that has not been acknowledged by a quorum within
    `ratio × election_timeout_max` is no longer a leader after the tick. -/
theorem tick_demotes_a_leader_without_quorum (now : Nat) (s : State) (c : Config)
    (hEnabled : disabled c = false) (hLeader : s.role = Role.leader)
    (hLost : ¬ hasQuorumAck now s c) :
    (tick now s c).role = Role.follower := by
  unfold tick
  simp [hEnabled, hLeader, hLost]

/-- **The lease is released.**  Before the tick the leader held a lease until
    `s.leaseUntil`; after a demotion the lease is over, at every time. -/
theorem tick_drops_the_lease (now : Nat) (s : State) (c : Config)
    (hEnabled : disabled c = false) (hLeader : s.role = Role.leader)
    (hLost : ¬ hasQuorumAck now s c) :
    (tick now s c).leaseUntil = 0 := by
  unfold tick
  simp [hEnabled, hLeader, hLost]

/-- **A leader that holds quorum keeps its role.**  CheckQuorum is a watchdog, not a
    timeout: being acknowledged inside the window leaves the state exactly as it was. -/
theorem tick_keeps_a_leader_with_quorum (now : Nat) (s : State) (c : Config)
    (hAck : hasQuorumAck now s c = true) :
    tick now s c = s := by
  unfold tick
  by_cases hDisabled : disabled c = true
  · simp [hDisabled]
  · simp [hDisabled, hAck]

/-- **A follower is not touched.**  Only a leader runs CheckQuorum, so a tick on a node
    that is not a leader is the identity. -/
theorem tick_keeps_a_non_leader (now : Nat) (s : State) (c : Config)
    (hRole : s.role ≠ Role.leader) :
    tick now s c = s := by
  unfold tick
  by_cases hDisabled : disabled c = true
  · simp [hDisabled]
  · simp [hDisabled, hRole]

/-- **Disabled CheckQuorum changes nothing.**  The upstream-compatible default: a
    configuration with `check_quorum_ratio = 0` must not demote anyone. -/
theorem disabled_check_quorum_changes_nothing (now : Nat) (s : State) (c : Config)
    (hDisabled : disabled c = true) :
    tick now s c = s := by
  unfold tick
  simp [hDisabled]

/-- **What the bug did.**  The old transition is the identity, so the leader it was
    supposed to remove stays leader — which is why the incident's log said "stepping
    down" for over 1000 s while `ferrosa_raft_is_leader` stayed `1`. -/
theorem buggyTick_keeps_leadership (now : Nat) (s : State) (c : Config) :
    (buggyTick now s c).role = s.role := by
  rfl

/-- **A demoted leader grants votes.**  With the lease gone and the role changed, the
    node that used to block pre-vote no longer does.  This is the property the cluster
    needed: after the demotion the other nodes can agree on a leader again. -/
theorem demoted_leader_grants_vote (now : Nat) (s : State) (c : Config)
    (hEnabled : disabled c = false) (hLeader : s.role = Role.leader)
    (hLost : ¬ hasQuorumAck now s c) :
    grantsVote now (tick now s c) := by
  have hRole := tick_demotes_a_leader_without_quorum now s c hEnabled hLeader hLost
  have hLease := tick_drops_the_lease now s c hEnabled hLeader hLost
  unfold grantsVote refusesVote
  simp [hRole, hLease]

/-- The blocking state, for contrast: the buggy transition leaves a node that refuses
    votes for as long as its lease runs. -/
theorem buggyTick_keeps_refusing_votes (now : Nat) (s : State) (c : Config)
    (hLeader : s.role = Role.leader) :
    refusesVote now (buggyTick now s c) := by
  unfold refusesVote buggyTick
  exact Or.inl hLeader

/-- **The fix is observable on exactly the incident's state.**  There is a lost-quorum
    leader on which the two transitions disagree, so this is a behavioural fix and not
    a rename. -/
theorem the_fix_changes_the_incident_state :
    ∃ (now : Nat) (s : State) (c : Config),
      disabled c = false ∧
      s.role = Role.leader ∧
      ¬ hasQuorumAck now s c ∧
      (buggyTick now s c).role ≠ (tick now s c).role := by
  refine ⟨10_000, { role := Role.leader, term := 38_840, vote := some 3,
                    lastQuorumAck := some 0, electedAt := 0, leaseUntil := 60_000 },
          { electionTimeoutMaxMs := 6_000, ratioNum := 3, ratioDen := 4 }, ?_, rfl, ?_, ?_⟩
  · -- ratio 3/4 of 6000 ms is a 4500 ms window, so CheckQuorum is enabled.
    decide
  · -- 10_000 ms without an ack is past the 4500 ms window.
    decide
  · -- The buggy transition keeps `leader`; the fixed one is `follower`.
    decide

end Ferrosa.Topology.CheckQuorum
