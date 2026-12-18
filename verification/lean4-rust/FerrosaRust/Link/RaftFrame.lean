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

import FerrosaRust.RaftFrame
import FerrosaRust.Link.RaftFrameModel

open Aeneas Aeneas.Std Result
open ferrosa_cluster

/-! ## The Raft log entry frame, as Charon and Aeneas see it

`FerrosaRust.RaftFrame` is extracted from `ferrosa-cluster/src/raft/entry_frame.rs`: the header
dispatch `deserialize_entry` runs before it decodes a body. The theorems here are about that
extracted code, not a transcription of it:

  * `classify` never fails (no index panics) on any byte string, and every result is one of the four
    frames;
  * a tagged entry's frame is decided by its fifth byte alone, and only the bytes `1` and `2` name a
    layout: every other byte is `Unsupported` carrying itself, so an unknown format is refused by
    name and never read as a known layout;
  * the byte the writer emits classifies back to the layout it wrote.

`RaftFrameModel` proves the per-format decode (`decode_encodeV1`, `decode_encodeV2`,
`decode_write`) over a hand model; `frameOf_is_format_frame` below is the seam: the model's dispatch
IS the extracted one. The body layouts are pinned to the Rust by golden-byte tests, not here.
-/

namespace FerrosaRust.RaftFrame

open raft.entry_frame

/-- `format_frame` names a layout for `1` and `2` only; any other byte is refused with itself. -/
theorem format_frame_spec (b : U8) :
    format_frame b =
      ok (if b = 1#u8 then EntryFrame.PreCharWidth
          else if b = 2#u8 then EntryFrame.CharWidth
          else EntryFrame.Unsupported b) := by
  unfold format_frame FORMAT_PRE_CHAR_WIDTH FORMAT_CHAR_WIDTH
  by_cases h1 : b = 1#u8 <;> by_cases h2 : b = 2#u8 <;> simp [h1, h2]

/-- An unknown format byte is never classified as a layout. -/
theorem format_frame_unknown (b : U8) (h1 : b ≠ 1#u8) (h2 : b ≠ 2#u8) :
    format_frame b = ok (EntryFrame.Unsupported b) := by
  rw [format_frame_spec]; simp [h1, h2]

/-- The writer's byte reads back as the layout it wrote. -/
theorem format_byte_round_trips (carries : Bool) :
    (do let b ← format_byte carries; format_frame b) =
      ok (if carries then EntryFrame.CharWidth else EntryFrame.PreCharWidth) := by
  cases carries <;>
    simp [format_byte, format_frame, FORMAT_PRE_CHAR_WIDTH, FORMAT_CHAR_WIDTH]

/-- A byte string shorter than the header is a bare entry. -/
theorem classify_short (s : Slice U8) (h : s.length < 5) :
    classify s = ok EntryFrame.Bare := by
  unfold classify TAGGED_HEADER_LEN
  simp [Slice.len, h]

/-- `classify` is total: on every byte string it returns a frame and never fails (every index it
takes is guarded by the length check, so no panic path exists). -/
theorem classify_total (s : Slice U8) : ∃ f, classify s = ok f := by
  unfold classify TAGGED_HEADER_LEN ENTRY_MAGIC
  by_cases h : s.length < 5
  · exact ⟨EntryFrame.Bare, by simp [Slice.len, h]⟩
  · have h0 : 0 < s.length := by omega
    have h1 : 1 < s.length := by omega
    have h2 : 2 < s.length := by omega
    have h3 : 3 < s.length := by omega
    have h4 : 4 < s.length := by omega
    simp [Slice.len, h, Slice.index_usize, h0, h1, h2, h3, h4, Array.index_usize, Array.make]
    split_ifs <;> first | exact ⟨_, rfl⟩ | exact ⟨_, format_frame_spec _⟩

/-- A tagged entry (`FRE1` + at least one more byte) is classified by its fifth byte alone. -/
theorem classify_tagged (s : Slice U8) (h : 5 ≤ s.length)
    (m0 : s.val[0]! = 70#u8) (m1 : s.val[1]! = 82#u8) (m2 : s.val[2]! = 69#u8)
    (m3 : s.val[3]! = 49#u8) :
    classify s = format_frame s.val[4]! := by
  unfold classify TAGGED_HEADER_LEN ENTRY_MAGIC
  have h0 : 0 < s.length := by omega
  have h1 : 1 < s.length := by omega
  have h2 : 2 < s.length := by omega
  have h3 : 3 < s.length := by omega
  have h4 : 4 < s.length := by omega
  have hn : ¬ s.length < 5 := by omega
  simp_all [Slice.len, Slice.index_usize, Array.index_usize, Array.make]

/-- The model's dispatch is the extracted one: on every byte, `format_frame` and the model's
`frameOf` agree. -/
def toModel : EntryFrame → FerrosaRust.Link.RaftFrameModel.Frame
  | .Bare => .bare
  | .PreCharWidth => .preCharWidth
  | .CharWidth => .charWidth
  | .Unsupported b => .unsupported b.val

theorem frameOf_is_format_frame (b : U8) :
    ∃ f, format_frame b = ok f ∧ toModel f = FerrosaRust.Link.RaftFrameModel.frameOf b.val := by
  rw [format_frame_spec]
  unfold FerrosaRust.Link.RaftFrameModel.frameOf
  by_cases h1 : b = 1#u8
  · subst h1; exact ⟨_, rfl, by simp [toModel]⟩
  · by_cases h2 : b = 2#u8
    · subst h2; exact ⟨_, rfl, by simp [toModel]⟩
    · have h1' : b.val ≠ 1 := fun e => h1 (by scalar_tac)
      have h2' : b.val ≠ 2 := fun e => h2 (by scalar_tac)
      exact ⟨_, rfl, by simp [h1, h2, h1', h2', toModel]⟩

end FerrosaRust.RaftFrame
