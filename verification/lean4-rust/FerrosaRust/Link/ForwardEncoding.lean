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

import FerrosaRust.ForwardEncoding

open Aeneas Aeneas.Std Result
open ferrosa_cluster

/-! ## Which encoding a forwarded Raft command is sent in, as Charon and Aeneas see it

`FerrosaRust.ForwardEncoding` is extracted from `ferrosa-cluster/src/raft_forward_encoding.rs`:
the decision `forward_raft_command_to_leader` makes before it encodes a forwarded command. The
theorems are about that extracted code:

  * `choose_encoding` never fails, on any input;
  * a leader never seen to advertise anything, and an op the frame does not cover, get bincode;
  * **no width is sent in a frame a leader cannot read it from**: whenever a command that carries a
    `char_width` is sent as Cap'n Proto, the leader advertised the char_width bit;
  * the frame is only ever sent to a leader that advertised the frame bit;
  * on the concrete advertisements that exist: a v0.41.4/v0.41.5 leader (frame bit only) gets a
    width as bincode and everything else framed, and this build's leader (both bits) gets it framed.

What is NOT proved here: that bincode with a width is refused by v0.41.4 (pinned by golden-byte
tests in `ferrosa-cluster`), and that the restated bits equal `ferrosa_net::handshake`'s (a unit
test, `the_restated_bits_are_the_handshake_bits`).
-/

namespace FerrosaRust.ForwardEncoding

open raft_forward_encoding

theorem capnp_bit : CAP_RAFT_SCHEMA_CAPNP = ok 128#u32 := by
  unfold CAP_RAFT_SCHEMA_CAPNP; rfl

theorem char_width_bit : CAP_RAFT_SCHEMA_CHAR_WIDTH = ok 32768#u32 := by
  unfold CAP_RAFT_SCHEMA_CHAR_WIDTH; rfl

theorem has_all_spec (c b : U32) : has_all c b = ok (decide ((c &&& b) = b)) := by
  unfold has_all; simp [lift]

/-- `choose_encoding`, stated without the monad. -/
theorem choose_encoding_spec (caps : Option U32) (framed width : Bool) :
    choose_encoding caps framed width =
      ok (match caps with
          | none => ForwardEncoding.Bincode
          | some c =>
            if framed ∧ (c &&& 128#u32) = 128#u32 ∧ (width = false ∨ (c &&& 32768#u32) = 32768#u32)
            then ForwardEncoding.Capnp else ForwardEncoding.Bincode) := by
  unfold choose_encoding
  cases caps with
  | none => simp
  | some c =>
    simp only [capnp_bit, char_width_bit, has_all_spec]
    cases framed <;> cases width <;> by_cases h1 : (c &&& 128#u32) = 128#u32 <;>
      by_cases h2 : (c &&& 32768#u32) = 32768#u32 <;> simp [h1, h2]

/-- Total: every input yields an encoding; there is no failure path. -/
theorem choose_encoding_total (caps : Option U32) (framed width : Bool) :
    ∃ e, choose_encoding caps framed width = ok e :=
  ⟨_, choose_encoding_spec caps framed width⟩

/-- An unknown peer is sent bincode. -/
theorem unknown_peer_is_bincode (framed width : Bool) :
    choose_encoding none framed width = ok ForwardEncoding.Bincode := by
  rw [choose_encoding_spec]

/-- An op the frame does not cover is sent bincode, whatever the leader advertised. -/
theorem unframed_is_bincode (caps : Option U32) (width : Bool) :
    choose_encoding caps false width = ok ForwardEncoding.Bincode := by
  rw [choose_encoding_spec]; cases caps <;> simp

/-- The frame goes only to a leader that advertised the frame bit. -/
theorem capnp_needs_frame_bit (c : U32) (framed width : Bool)
    (h : choose_encoding (some c) framed width = ok ForwardEncoding.Capnp) :
    (c &&& 128#u32) = 128#u32 := by
  rw [choose_encoding_spec] at h
  by_contra hc
  simp [hc] at h

/-- No width is lost: a command that carries a `char_width` is sent as a frame only to a leader
that advertised the char_width bit, i.e. one whose frame reader reads the width. -/
theorem width_goes_capnp_only_to_a_width_reader (c : U32) (framed : Bool)
    (h : choose_encoding (some c) framed true = ok ForwardEncoding.Capnp) :
    (c &&& 32768#u32) = 32768#u32 := by
  rw [choose_encoding_spec] at h
  by_contra hc
  simp [hc] at h

/-- v0.41.4 and v0.41.5 advertise the frame bit and not the width bit: a width goes as bincode. -/
theorem old_leader_gets_a_width_as_bincode :
    choose_encoding (some 128#u32) true true = ok ForwardEncoding.Bincode := by
  rw [choose_encoding_spec]; rfl

/-- ...and a command without a width still goes framed, so ordinary DDL keeps the frame. -/
theorem old_leader_gets_the_rest_framed :
    choose_encoding (some 128#u32) true false = ok ForwardEncoding.Capnp := by
  rw [choose_encoding_spec]; rfl

/-- A leader advertising both bits gets the width in the frame. -/
theorem new_leader_gets_a_width_framed :
    choose_encoding (some 32896#u32) true true = ok ForwardEncoding.Capnp := by
  rw [choose_encoding_spec]; rfl

/-! ### The cluster gate for a `char(n)` width (CL-102)

`member_reads_char_width` is the per-member half of `ddl_path::require_members_read_char_width`:
a DDL carrying a width is proposed only when every other Raft member answers `true`. -/

/-- `member_reads_char_width`, stated without the monad. -/
theorem member_reads_char_width_spec (caps : Option U32) :
    member_reads_char_width caps =
      ok (match caps with
          | none => false
          | some c => decide ((c &&& 32768#u32) = 32768#u32)) := by
  unfold member_reads_char_width
  cases caps <;> simp [char_width_bit, has_all_spec]

/-- A member never seen to advertise anything is not assumed to read a width. -/
theorem unknown_member_does_not_read_a_width :
    member_reads_char_width none = ok false := by
  rw [member_reads_char_width_spec]

/-- A member that reads a width advertised the width bit: the gate admits nobody else. -/
theorem a_width_reader_advertised_the_bit (c : U32)
    (h : member_reads_char_width (some c) = ok true) :
    (c &&& 32768#u32) = 32768#u32 := by
  rw [member_reads_char_width_spec] at h
  simpa using h

/-- 0.38.10's `LOCAL_CAPABILITIES` is bits 0..=5 and 7..=11 (4031), never the width bit: it is
refused. -/
theorem v0_38_10_member_does_not_read_a_width :
    member_reads_char_width (some 4031#u32) = ok false := by
  rw [member_reads_char_width_spec]; rfl

/-- v0.41.4 / v0.41.5 (frame bit, no width bit) are refused too. -/
theorem frame_bit_alone_does_not_read_a_width :
    member_reads_char_width (some 128#u32) = ok false := by
  rw [member_reads_char_width_spec]; rfl

end FerrosaRust.ForwardEncoding
