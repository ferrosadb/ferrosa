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

/-! # Raft log entry layouts across `ColumnMetadata::char_width` — the model

This file is a MODEL, transcribed by hand from `ferrosa-cluster/src/raft/log_store.rs`
(`serialize_entry`, `deserialize_entry`) and `ferrosa-schema/src/metadata/column.rs`
(`char_width_wire`). It is not extracted: the encoders are serde/bincode, which Aeneas cannot
translate. What ties it to the Rust is stated, not proved, and is pinned on the Rust side:

  * the frame dispatch `frameOf` is the extracted `entry_frame::format_frame`
    (`FerrosaRust/Link/RaftFrame.lean`, `frameOf_is_format_frame`), so that half IS about the code;
  * the body layouts are pinned by golden bytes captured from v0.41.4's own encoders
    (`ferrosa-cluster/tests/fixtures/*_v0_41_4.bin`): `table_entries_written_by_0_41_4_read_back_…`
    (decodeV1 ∘ encodeV1 = upgrade) and `an_entry_without_char_width_is_written_byte_identical_…`
    (the writer chooses format 1 when lossless), and
    `an_entry_with_char_width_is_tagged_current_and_round_trips` (format 2 round-trips).

Bodies are lists of `Nat` tokens rather than bytes: the claims are about which layout is chosen
and whether the field survives, not about bincode's integer encoding. A column is reduced to the
one field whose presence differs between layouts (`width`) plus `rest`, standing for every field
v0.41.4 already had. -/

namespace FerrosaRust.Link.RaftFrameModel

/-- A column as this build knows it. -/
structure Column where
  rest : Nat
  width : Option Nat
  deriving DecidableEq, Repr

/-- What a v0.41.4 column carries: no width. -/
abbrev OldColumn := Nat

/-- The four frames `entry_frame::classify` distinguishes. -/
inductive Frame where
  | bare
  | preCharWidth
  | charWidth
  | unsupported (format : Nat)
  deriving DecidableEq, Repr

/-- `entry_frame::format_frame`, over the format byte's value. -/
def frameOf (format : Nat) : Frame :=
  if format = 1 then .preCharWidth else if format = 2 then .charWidth else .unsupported format

/-- `b"FRE1"`. -/
def magic : List Nat := [70, 82, 69, 49]

/-! ## Bodies -/

/-- v0.41.4's column layout: the width is absent. -/
def bodyPre (cols : List OldColumn) : List Nat := cols.length :: cols

/-- The `char_width` layout: each column's width follows as an `Option` (tag, value). -/
def encCol : Column → List Nat
  | ⟨r, none⟩ => [r, 0]
  | ⟨r, some w⟩ => [r, 1, w]

def bodyCw (cols : List Column) : List Nat := cols.length :: (cols.map encCol).flatten

/-- Read `n` old columns. -/
def readPre : Nat → List Nat → Option (List OldColumn)
  | 0, _ => some []
  | n + 1, r :: rest => (readPre n rest).map (r :: ·)
  | _ + 1, [] => none

/-- Read `n` columns in the `char_width` layout; an `Option` tag other than 0 or 1 is refused. -/
def readCw : Nat → List Nat → Option (List Column)
  | 0, _ => some []
  | n + 1, r :: 0 :: rest => (readCw n rest).map (⟨r, none⟩ :: ·)
  | n + 1, r :: 1 :: w :: rest => (readCw n rest).map (⟨r, some w⟩ :: ·)
  | _ + 1, _ => none

def decodePre : List Nat → Option (List OldColumn)
  | n :: rest => readPre n rest
  | [] => none

def decodeCw : List Nat → Option (List Column)
  | n :: rest => readCw n rest
  | [] => none

/-! ## Entries -/

/-- An entry as v0.41.4 writes it: format byte 1. -/
def encodeV1 (old : List OldColumn) : List Nat := magic ++ 1 :: bodyPre old

/-- An entry in the `char_width` layout: format byte 2. -/
def encodeV2 (cols : List Column) : List Nat := magic ++ 2 :: bodyCw cols

/-- How a v0.41.4 value reads in this build: every width is `None`. -/
def upgrade (old : List OldColumn) : List Column := old.map (⟨·, none⟩)

/-- `serialize_entry`: v0.41.4's layout when it loses nothing, else format 2. -/
def write (cols : List Column) : List Nat :=
  if cols.all (·.width = none) then encodeV1 (cols.map (·.rest)) else encodeV2 cols

/-- The outcome of `deserialize_entry` on a tagged entry. -/
inductive Decoded where
  | ok (cols : List Column)
  | corrupt
  | unsupportedFormat (format : Nat)
  | bare
  deriving DecidableEq, Repr

/-- `entry_frame::classify`. -/
def classify : List Nat → Frame
  | a :: b :: c :: d :: f :: _ => if [a, b, c, d] = magic then frameOf f else .bare
  | _ => .bare

/-- `deserialize_entry` restricted to the layouts that decide the char_width question: format 1
reads v0.41.4's layout and upgrades it, format 2 reads the current layout, any other format byte
is refused by name. (The 0.35.x retry inside format 1 and the bare path are out of this model.) -/
def decode (bytes : List Nat) : Decoded :=
  match classify bytes with
  | .preCharWidth => match decodePre (bytes.drop 5) with
    | some old => .ok (upgrade old)
    | none => .corrupt
  | .charWidth => match decodeCw (bytes.drop 5) with
    | some cols => .ok cols
    | none => .corrupt
  | .unsupported f => .unsupportedFormat f
  | .bare => .bare

/-! ## Theorems -/

theorem readPre_bodyPre (old : List OldColumn) : readPre old.length old = some old := by
  induction old with
  | nil => rfl
  | cons r rest ih => simp [readPre, ih]

theorem readCw_enc (cols : List Column) (tail : List Nat) :
    readCw cols.length ((cols.map encCol).flatten ++ tail) = some cols := by
  induction cols with
  | nil => rfl
  | cons c rest ih =>
    obtain ⟨r, w⟩ := c
    cases w <;> simp [encCol, readCw, ih]

/-- Every supported format byte classifies to its layout; every other one to `unsupported`. The
dispatch is total and no unknown byte is read as a known layout. -/
theorem frameOf_spec (f : Nat) :
    (f = 1 ∧ frameOf f = .preCharWidth) ∨ (f = 2 ∧ frameOf f = .charWidth) ∨
      (f ≠ 1 ∧ f ≠ 2 ∧ frameOf f = .unsupported f) := by
  unfold frameOf
  by_cases h1 : f = 1
  · simp [h1]
  · by_cases h2 : f = 2
    · simp [h2]
    · simp [h1, h2]

/-- Format 1: a v0.41.4 entry reads back as its upgrade (`char_width = None`, all else equal). -/
theorem decode_encodeV1 (old : List OldColumn) : decode (encodeV1 old) = .ok (upgrade old) := by
  simp [decode, encodeV1, classify, magic, frameOf, decodePre, bodyPre, readPre_bodyPre]

/-- Format 2: the current layout round-trips. -/
theorem decode_encodeV2 (cols : List Column) : decode (encodeV2 cols) = .ok cols := by
  have h := readCw_enc cols []
  simp only [List.append_nil] at h
  simp [decode, encodeV2, classify, magic, frameOf, decodeCw, bodyCw, h]

theorem upgrade_rests (cols : List Column) (h : cols.all (·.width = none) = true) :
    upgrade (cols.map (·.rest)) = cols := by
  induction cols with
  | nil => rfl
  | cons c rest ih =>
    obtain ⟨r, w⟩ := c
    simp only [List.all_cons, Bool.and_eq_true, decide_eq_true_eq] at h
    obtain ⟨hw, hrest⟩ := h
    subst hw
    have := ih hrest
    simp only [upgrade, List.map_cons, List.map_map] at this ⊢
    simp only [List.cons.injEq, true_and]
    exact this

/-- What this build writes, it reads back unchanged, whichever format it chose. -/
theorem decode_write (cols : List Column) : decode (write cols) = .ok cols := by
  unfold write
  split
  · rename_i h
    rw [decode_encodeV1, upgrade_rests cols h]
  · exact decode_encodeV2 cols

/-- A value with no width is written exactly as v0.41.4 writes it, so v0.41.4 reads it. -/
theorem write_lossless_is_v1 (cols : List Column) (h : cols.all (·.width = none) = true) :
    write cols = encodeV1 (cols.map (·.rest)) := by
  simp [write, h]

/-- A value carrying a width is never written in format 1, which v0.41.4 would accept. -/
theorem write_with_width_is_v2 (cols : List Column) (h : cols.all (·.width = none) = false) :
    write cols = encodeV2 cols := by
  simp [write, h]

/-- An entry under any format byte other than 1 or 2 is refused by that byte, whatever its body:
it is never decoded as either layout. -/
theorem decode_unknown_format (f : Nat) (body : List Nat) (h1 : f ≠ 1) (h2 : f ≠ 2) :
    decode (magic ++ f :: body) = .unsupportedFormat f := by
  simp [decode, classify, magic, frameOf, h1, h2]

end FerrosaRust.Link.RaftFrameModel
