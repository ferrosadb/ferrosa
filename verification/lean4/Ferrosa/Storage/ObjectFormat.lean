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
  `fnf` in the object store: a read inside a 50 TB file costs what it asks for
  ============================================================================

  The object store is the durable copy and local disk is a cache, so an `fnf` file has to be read
  where it lies, by byte range, at a cost that does not depend on how large the file is. This module
  states what the layout must provide for that to hold: an index of pointers to chunks that turns a
  byte range into the chunks covering it, checks that match the units a reader fetches, offsets wide
  enough for the largest object the store accepts, and an upload that never has to be undone.

  Three further things ride on the same layout and are stated here against it. A secondary index
  holds a locator into its own file and is checked against the row it lands on, so it can miss and
  cannot lie. Encryption is applied per unit, and the model shows which binding a unit needs: its
  place in the file is not enough, it has to be bound to the thing it is a part of. And every
  setting that shaped a file travels with the file, so a tuning change never strands an old one.

  Everything proved here is proved of a model. None of it is implemented; the ledger says so.
-/
import Ferrosa.Ledger

set_option linter.deprecated false

namespace Ferrosa.Storage.ObjectFormat

open Ferrosa.Ledger

/-! ## The chunk directory: from a byte range to the chunks that hold it

Anything too large to fetch as one unit is stored as a run of chunks, each compressed and encrypted
on its own, and reached through a directory with one entry per chunk. An entry gives the chunk's
place and size as stored, which is the range to request, and its size before compression. The
uncompressed sizes are what make the directory an index: the position of every chunk in the
plaintext is the sum of the sizes before it, so a reader can go from "these bytes of the value" to
"these chunks" without fetching anything.
-/

/-- One directory entry. `storedOff` and `storedLen` are the byte range to request; `plainLen` is
    the size of the chunk once decompressed; `crc` is over the stored bytes. -/
structure Entry where
  storedOff : Nat
  storedLen : Nat
  plainLen : Nat
  crc : Nat
  deriving DecidableEq, Repr

/-- The entry at position `n`. -/
def nthEntry : List Entry → Nat → Option Entry
  | [], _ => none
  | e :: _, 0 => some e
  | _ :: rest, n + 1 => nthEntry rest n

/-- Plaintext bytes held by the first `n` chunks: where chunk `n` starts. -/
def plainStart : List Entry → Nat → Nat
  | [], _ => 0
  | _, 0 => 0
  | e :: rest, n + 1 => e.plainLen + plainStart rest n

/-- Plaintext bytes in the whole directory. -/
def plainTotal : List Entry → Nat
  | [] => 0
  | e :: rest => e.plainLen + plainTotal rest

/-- Which chunk holds plaintext byte `b`, and where inside it. Uses only the directory. -/
def locate : List Entry → Nat → Option (Nat × Nat)
  | [], _ => none
  | e :: rest, b =>
    if b < e.plainLen then some (0, b)
    else
      match locate rest (b - e.plainLen) with
      | some (i, o) => some (i + 1, o)
      | none => none

/-- **Every byte the value holds can be located.**  A position inside the plaintext always resolves
    to a chunk, so no part of a large value is reachable only by reading the whole of it. -/
theorem every_byte_is_located (d : List Entry) : ∀ b, b < plainTotal d →
    ∃ i o, locate d b = some (i, o) := by
  induction d with
  | nil => intro b h; simp [plainTotal] at h
  | cons e rest ih =>
    intro b h
    by_cases hb : b < e.plainLen
    · exact ⟨0, b, by simp [locate, hb]⟩
    · have hrest : b - e.plainLen < plainTotal rest := by
        simp only [plainTotal] at h; omega
      obtain ⟨i, o, hio⟩ := ih (b - e.plainLen) hrest
      exact ⟨i + 1, o, by simp [locate, hb, hio]⟩

/-- **The directory locates the right byte.**  The chunk and offset a lookup returns name a chunk
    the directory holds, an offset inside that chunk, and together they are exactly the position
    asked for: the chunk's start plus the offset. A reader that decompresses that one chunk and
    indexes into it has the byte, with no other chunk involved. -/
theorem locate_is_correct (d : List Entry) : ∀ b i o, locate d b = some (i, o) →
    ∃ e, nthEntry d i = some e ∧ o < e.plainLen ∧ plainStart d i + o = b := by
  induction d with
  | nil => intro b i o h; simp [locate] at h
  | cons e rest ih =>
    intro b i o h
    by_cases hb : b < e.plainLen
    · simp only [locate, hb, if_true, Option.some.injEq, Prod.mk.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      exact ⟨e, rfl, hb, by simp [plainStart]⟩
    · simp only [locate, hb, if_false] at h
      split at h
      · rename_i j o' hj
        simp only [Option.some.injEq, Prod.mk.injEq] at h
        obtain ⟨rfl, rfl⟩ := h
        obtain ⟨e', hn, ho, hs⟩ := ih (b - e.plainLen) j o' hj
        refine ⟨e', by simpa [nthEntry] using hn, ho, ?_⟩
        simp only [plainStart]
        omega
      · simp at h

/-- A position past the end of the plaintext resolves to nothing, so a reader cannot be sent to a
    chunk for bytes the value does not have. -/
theorem past_the_end_is_not_located (d : List Entry) : ∀ b, plainTotal d ≤ b →
    locate d b = none := by
  induction d with
  | nil => intro b _; rfl
  | cons e rest ih =>
    intro b h
    simp only [plainTotal] at h
    have hb : ¬ b < e.plainLen := by omega
    have hrest := ih (b - e.plainLen) (by omega)
    simp [locate, hb, hrest]

/-! ## The cost of a ranged read does not mention the size of the file

A read of plaintext bytes `lo` up to `hi` fetches the chunks that overlap that range. The chunks
wholly inside the range hold no more than the range itself; at most one chunk overhangs each end.
So the bytes fetched are bounded by the bytes asked for plus two chunks, and that bound has no term
for the length of the directory or the size of the object. This is the property that makes a 50 TB
file usable: a read inside it costs the same as the same read inside a small one.
-/

/-- The chunks overlapping plaintext `[lo, hi)`, walking the directory with `start` as the running
    plaintext position. -/
def covering : List Entry → Nat → Nat → Nat → List Entry
  | [], _, _, _ => []
  | e :: rest, start, lo, hi =>
    if start < hi ∧ lo < start + e.plainLen
    then e :: covering rest (start + e.plainLen) lo hi
    else covering rest (start + e.plainLen) lo hi

/-- Once the walk is past the end of the range it fetches nothing more. -/
theorem nothing_is_fetched_past_the_range (d : List Entry) : ∀ start lo hi, hi ≤ start →
    covering d start lo hi = [] := by
  induction d with
  | nil => intro _ _ _ _; rfl
  | cons e rest ih =>
    intro start lo hi h
    have hc : ¬ (start < hi ∧ lo < start + e.plainLen) := by omega
    simp only [covering, hc, if_false]
    exact ih (start + e.plainLen) lo hi (by omega)

/-- From a position at or after the start of the range, the walk fetches at most the rest of the
    range plus one chunk: the one that overhangs the end. -/
theorem fetched_from_inside_the_range (c : Nat) (d : List Entry)
    (hc : ∀ e ∈ d, e.plainLen ≤ c) : ∀ start lo hi, lo ≤ start →
    plainTotal (covering d start lo hi) ≤ (hi - start) + c := by
  induction d with
  | nil => intro _ _ _ _; simp [covering, plainTotal]
  | cons e rest ih =>
    intro start lo hi hlo
    have he : e.plainLen ≤ c := hc e (List.mem_cons_self ..)
    have hrest : ∀ x ∈ rest, x.plainLen ≤ c := fun x hx => hc x (List.mem_cons_of_mem e hx)
    by_cases hend : hi ≤ start + e.plainLen
    · -- nothing after this chunk is fetched
      have hz := nothing_is_fetched_past_the_range rest (start + e.plainLen) lo hi hend
      by_cases hcond : start < hi ∧ lo < start + e.plainLen
      · simp only [covering, hcond, and_self, if_true, plainTotal, hz]; omega
      · simp only [covering, hcond, if_false, hz, plainTotal]; omega
    · have ih' := ih hrest (start + e.plainLen) lo hi (by omega)
      by_cases hcond : start < hi ∧ lo < start + e.plainLen
      · simp only [covering, hcond, and_self, if_true, plainTotal]; omega
      · simp only [covering, hcond, if_false]; omega

/-- **A ranged read fetches at most what it asked for plus two chunks.**  With every chunk at most
    `c` bytes, reading `[lo, hi)` fetches no more than `(hi - lo) + 2c` plaintext bytes. Neither the
    number of chunks in the directory nor the size of the object appears in the bound. -/
theorem ranged_read_cost_is_independent_of_file_size (c : Nat) (d : List Entry)
    (hc : ∀ e ∈ d, e.plainLen ≤ c) : ∀ start lo hi, start ≤ lo →
    plainTotal (covering d start lo hi) ≤ (hi - lo) + 2 * c := by
  induction d with
  | nil => intro _ _ _ _; simp [covering, plainTotal]
  | cons e rest ih =>
    intro start lo hi hs
    have he : e.plainLen ≤ c := hc e (List.mem_cons_self ..)
    have hrest : ∀ x ∈ rest, x.plainLen ≤ c := fun x hx => hc x (List.mem_cons_of_mem e hx)
    by_cases hbefore : start + e.plainLen ≤ lo
    · -- this chunk ends before the range begins
      have hcond : ¬ (start < hi ∧ lo < start + e.plainLen) := by omega
      simp only [covering, hcond, if_false]
      exact ih hrest (start + e.plainLen) lo hi hbefore
    · have hin := fetched_from_inside_the_range c rest hrest (start + e.plainLen) lo hi (by omega)
      by_cases hcond : start < hi ∧ lo < start + e.plainLen
      · simp only [covering, hcond, and_self, if_true, plainTotal]; omega
      · simp only [covering, hcond, if_false]; omega

/-- **Nothing the range needs is left out.**  If a byte lies in `[lo, hi)`, the chunk that holds it
    is among those fetched. Together with the bound above: the read fetches every chunk it needs
    and almost nothing it does not. -/
theorem every_needed_chunk_is_fetched (d : List Entry) : ∀ start lo hi b i o e,
    locate d b = some (i, o) → nthEntry d i = some e → lo ≤ start + b → start + b < hi →
    e ∈ covering d start lo hi := by
  induction d with
  | nil => intro _ _ _ b i o e h; simp [locate] at h
  | cons e0 rest ih =>
    intro start lo hi b i o e hloc hnth hlo hhi
    by_cases hb : b < e0.plainLen
    · simp only [locate, hb, if_true, Option.some.injEq, Prod.mk.injEq] at hloc
      obtain ⟨rfl, rfl⟩ := hloc
      simp only [nthEntry, Option.some.injEq] at hnth
      subst hnth
      have hcond : start < hi ∧ lo < start + e0.plainLen := by omega
      simp only [covering, hcond, and_self, if_true]
      exact List.mem_cons_self ..
    · simp only [locate, hb, if_false] at hloc
      split at hloc
      · rename_i j o' hj
        simp only [Option.some.injEq, Prod.mk.injEq] at hloc
        obtain ⟨rfl, rfl⟩ := hloc
        simp only [nthEntry] at hnth
        have hmem := ih (start + e0.plainLen) lo hi (b - e0.plainLen) j o' e hj hnth
          (by omega) (by omega)
        by_cases hcond : start < hi ∧ lo < start + e0.plainLen
        · simp only [covering, hcond, and_self, if_true]
          exact List.mem_cons_of_mem _ hmem
        · simp only [covering, hcond, if_false]
          exact hmem
      · simp at hloc

/-! ## A fetched unit is checked before it is used

The whole-record checksum can only be verified by a reader that holds the whole record, and a
reader working by range never does. So each unit a reader can fetch alone carries its own check:
the head of the record, and every chunk. A unit that fails is refused; a unit that passes is the
only thing decoded. The consequence that matters to an operator is the blast radius. Damage to one
chunk costs the reads that need that chunk and no others, because no read of a different chunk ever
looks at it.
-/

/-- A unit as fetched: the bytes received, and the checksum the directory recorded for them. -/
structure Unit' where
  payload : Nat
  crcStored : Nat
  crcComputed : Nat
  lenStored : Nat
  lenReceived : Nat
  deriving DecidableEq, Repr

/-- A unit is usable only when all of it arrived and its checksum matches. -/
def Unit'.verified (u : Unit') : Bool :=
  (u.lenStored == u.lenReceived) && (u.crcStored == u.crcComputed)

/-- Decode a fetched unit: its payload if it verifies, nothing otherwise. -/
def decodeUnit (u : Unit') : Option Nat := if u.verified then some u.payload else none

/-- **No range-fetched bytes are decoded before their checksum passes.**  Whatever a decode returns
    came from a unit that arrived whole and matched its checksum. -/
theorem only_verified_units_are_decoded (u : Unit') (v : Nat) (h : decodeUnit u = some v) :
    u.verified = true ∧ v = u.payload := by
  unfold decodeUnit at h
  split at h
  · rename_i hv
    simp only [Option.some.injEq] at h
    exact ⟨hv, h.symm⟩
  · simp at h

/-- A short response is refused: fewer bytes than the directory promised is an error, not a
    shorter answer. -/
theorem a_short_response_is_refused (u : Unit') (h : u.lenReceived < u.lenStored) :
    decodeUnit u = none := by
  have hne : u.lenStored ≠ u.lenReceived := by omega
  simp [decodeUnit, Unit'.verified, hne]

/-- A record on object storage: a head (key, counts, directory) and its chunks, each a unit. -/
structure Record where
  key : Nat
  head : Unit'
  chunks : Nat → Unit'

/-- Read chunk `i` of a record: the head must verify, then the chunk must verify. Nothing else in
    the record is fetched. -/
def readChunk (r : Record) (i : Nat) : Option Nat :=
  if r.head.verified then decodeUnit (r.chunks i) else none

/-- Replace chunk `j` of a record with other bytes. -/
def Record.damage (r : Record) (j : Nat) (u : Unit') : Record :=
  { r with chunks := fun n => if n = j then u else r.chunks n }

/-- **Damage to one chunk costs only the reads of that chunk.**  A read of chunk `i` returns the same
    answer whatever has happened to any other chunk `j`, because it never fetches it. This is the
    one-record blast radius of the framing, carried down to one chunk for partial reads. -/
theorem damage_elsewhere_does_not_change_a_read (r : Record) (i j : Nat) (u : Unit')
    (h : i ≠ j) : readChunk (r.damage j u) i = readChunk r i := by
  simp [readChunk, Record.damage, h]

/-- A read through a damaged head returns nothing, whatever the chunks hold: the head is where the
    key and the directory are, and neither is trusted unverified. -/
theorem a_damaged_head_yields_nothing (r : Record) (i : Nat) (h : r.head.verified = false) :
    readChunk r i = none := by
  simp [readChunk, h]

/-- Point lookup by range: the index proposes a record, the head must verify and carry the key that
    was asked for, and only then is a chunk read. -/
def lookupByRange (r : Record) (k i : Nat) : Option Nat :=
  if r.key == k then readChunk r i else none

/-- **The key check needs only the head.**  A lookup that lands on the wrong record is refused
    without fetching a single chunk of it, so the "index cannot return a wrong value" guarantee
    costs a partial read nothing extra. -/
theorem a_wrong_record_is_refused_at_the_head (r : Record) (k i : Nat) (h : r.key ≠ k) :
    lookupByRange r k i = none := by
  simp [lookupByRange, h]

/-! ## Offsets, parts and the largest object

The store sets the ceiling: at most 10,000 parts of at most 5 GiB. That is a little under 49 TiB,
and it is far past what a 32-bit offset can address, so every offset that names a place in a file
is 64-bit. The same arithmetic shows what the upload path has to change. A fixed 8 MiB part reaches
its 10,000th part at about 78 GiB, so part size has to be chosen from the size of the object, and
the choice below always fits the part limit.
-/

/-- The most parts one upload may have. -/
def maxParts : Nat := 10000

/-- The largest single part: 5 GiB. -/
def maxPartBytes : Nat := 5 * 2 ^ 30

/-- The smallest part that is not the last: 5 MiB. -/
def minPartBytes : Nat := 5 * 2 ^ 20

/-- The largest object the store accepts. -/
def maxObjectBytes : Nat := maxParts * maxPartBytes

/-- The largest object is between 48 and 49 TiB: the "48.8 TiB" the store documents. -/
theorem the_largest_object_is_just_under_49_TiB :
    48 * 2 ^ 40 < maxObjectBytes ∧ maxObjectBytes < 49 * 2 ^ 40 := by decide

/-- **A file offset needs 64 bits.**  The largest object does not fit a 32-bit offset and fits a
    64-bit one with room to spare, so trie payloads, directory entries, the footer's index offset
    and component trailers are all 64-bit. -/
theorem a_file_offset_needs_64_bits :
    ¬ (maxObjectBytes < 2 ^ 32) ∧ maxObjectBytes < 2 ^ 64 := by decide

/-- **The fixed 8 MiB part caps an object at about 78 GiB.**  Ten thousand parts of 8 MiB is 80,000
    MiB, which is under 79 GiB. The upload manager's constant part size is therefore a limit on
    object size several hundred times below the store's own. -/
theorem a_fixed_8MiB_part_caps_an_object_under_79_GiB :
    maxParts * (8 * 2 ^ 20) < 79 * 2 ^ 30 ∧ 78 * 2 ^ 30 < maxParts * (8 * 2 ^ 20) := by decide

/-- The part size for an object expected to be `size` bytes: the smallest that keeps it within the
    part count, and never below the store's minimum. -/
def partSizeFor (size : Nat) : Nat := max minPartBytes ((size + (maxParts - 1)) / maxParts)

/-- Parts needed to upload `size` bytes at part size `p`. -/
def partsNeeded (size p : Nat) : Nat := (size + (p - 1)) / p

/-- **The chosen part size always fits.**  For any object the store accepts, the part size chosen
    from its expected size is within the store's part limits and needs no more than 10,000 parts. -/
theorem the_chosen_part_size_always_fits (size : Nat) (h : size ≤ maxObjectBytes) :
    minPartBytes ≤ partSizeFor size ∧ partSizeFor size ≤ maxPartBytes ∧
    partsNeeded size (partSizeFor size) ≤ maxParts := by
  have hmax : maxObjectBytes = 10000 * (5 * 2 ^ 30) := rfl
  have hp : partSizeFor size = max (5 * 2 ^ 20) ((size + 9999) / 10000) := rfl
  refine ⟨?_, ?_, ?_⟩
  · rw [hp]; exact Nat.le_max_left _ _
  · rw [hp]
    apply Nat.max_le.mpr
    constructor
    · decide
    · show (size + 9999) / 10000 ≤ maxPartBytes
      have : maxPartBytes = 5 * 2 ^ 30 := rfl
      rw [this]
      omega
  · have hpos : 0 < partSizeFor size := by
      rw [hp]
      have : 5 * 2 ^ 20 ≤ max (5 * 2 ^ 20) ((size + 9999) / 10000) := Nat.le_max_left _ _
      omega
    have hge : size ≤ partSizeFor size * 10000 := by
      rw [hp]
      have : (size + 9999) / 10000 ≤ max (5 * 2 ^ 20) ((size + 9999) / 10000) :=
        Nat.le_max_right _ _
      omega
    have hlt : partsNeeded size (partSizeFor size) < 10001 := by
      unfold partsNeeded
      rw [Nat.div_lt_iff_lt_mul hpos]
      omega
    show partsNeeded size (partSizeFor size) ≤ 10000
    omega

/-- One directory that itself fits a 2 MiB unit, with 20-byte entries and 2 MiB chunks, indexes
    more than 200 GiB. -/
theorem one_directory_unit_indexes_over_200_GiB :
    200 * 2 ^ 30 < (2 ^ 21 / 20) * 2 ^ 21 := by decide

/-- **One root level is enough.**  A directory split once, with a root of pointers to directory
    units, indexes more than the largest object the store accepts. No deeper nesting is needed at
    the default sizes. -/
theorem one_root_level_covers_the_largest_object :
    maxObjectBytes < (2 ^ 21 / 20) * (2 ^ 21 / 20) * 2 ^ 21 := by decide

/-- **The record layout's 32-bit value fields cap a value at 4 GiB.**  A value offset and length
    held in 32 bits cannot describe a 5 GiB value, so a writer must refuse one until those fields
    are widened or values are addressed by chunk. -/
theorem u32_value_fields_cannot_describe_a_5_GiB_value : ¬ (5 * 2 ^ 30 < 2 ^ 32) := by decide

/-- **A 32-bit frame length cannot frame a 5 GiB partition.**  The frame's own length field is 32
    bits, so a partition past 4 GiB cannot be one record, and one that fits still has to be known
    in full before its first byte is written. A partition has to be a chain of bounded frames. -/
theorem a_32_bit_frame_length_cannot_frame_a_5_GiB_partition : ¬ (5 * 2 ^ 30 < 2 ^ 32) := by
  decide

/-! ## A partition is a chain of bounded frames

The decision taken after the design review: a partition is written as one or more frames. Each
frame is bounded, carries its position in the chain and says whether it is the last. A writer
holds one frame at a time, so its memory does not depend on the partition's size. A reader puts
the chain back together, and refuses a chain with a frame missing or with no last frame: rows
that are absent because a frame is gone must be reported, never merged as if they had never been
written, since a lost frame can hold a tombstone.
-/

/-- One frame of a partition: its position in the chain, whether it ends the chain, and the rows
    it holds. -/
structure Frame where
  seq : Nat
  last : Bool
  rows : List Nat

/-- The writer: one frame per group of rows, numbered in order, the final one marked last. -/
def mkChain : Nat → List (List Nat) → List Frame
  | _, [] => []
  | n, c :: rest => ⟨n, rest.isEmpty, c⟩ :: mkChain (n + 1) rest

/-- The reader's check: positions count up from `n` with no gap, and the chain ends exactly at
    the frame marked last. -/
def wellFormed : Nat → List Frame → Bool
  | _, [] => false
  | n, f :: rest => f.seq == n && (if f.last then rest.isEmpty else wellFormed (n + 1) rest)

/-- Rows of a chain, in order. -/
def rowsOf : List Frame → List Nat
  | [] => []
  | f :: rest => f.rows ++ rowsOf rest

/-- Rows of the groups the writer was given, in order. -/
def flat : List (List Nat) → List Nat
  | [] => []
  | c :: rest => c ++ flat rest

/-- A partition read: the rows, or a refusal. -/
def reassemble (fs : List Frame) : Option (List Nat) :=
  if wellFormed 0 fs then some (rowsOf fs) else none

/-- Every chain the writer produces passes the reader's check. -/
theorem a_written_chain_is_well_formed :
    ∀ (cs : List (List Nat)) (n : Nat), cs ≠ [] → wellFormed n (mkChain n cs) = true := by
  intro cs
  induction cs with
  | nil => intro n h; exact absurd rfl h
  | cons c rest ih =>
    intro n _
    cases rest with
    | nil => simp [mkChain, wellFormed]
    | cons d rest' =>
      have h := ih (n + 1) (by simp)
      simpa [mkChain, wellFormed] using h

/-- A chain holds exactly the rows it was written from, in order. -/
theorem a_chain_holds_the_rows_in_order :
    ∀ (cs : List (List Nat)) (n : Nat), rowsOf (mkChain n cs) = flat cs := by
  intro cs
  induction cs with
  | nil => intro n; rfl
  | cons c rest ih => intro n; simp [mkChain, rowsOf, flat, ih]

/-- **A chain of frames reads back as the partition.**  Whatever the partition's size and however
    it was split, the reader returns exactly the rows the writer was given, in order. -/
theorem a_chain_reads_back_as_the_partition (cs : List (List Nat)) (h : cs ≠ []) :
    reassemble (mkChain 0 cs) = some (flat cs) := by
  simp [reassemble, a_written_chain_is_well_formed cs 0 h, a_chain_holds_the_rows_in_order]

/-- **A chain cut before its last frame is refused.**  A torn or truncated partition is not
    served as if it were whole. -/
theorem a_chain_with_no_last_frame_is_refused :
    ∀ (fs : List Frame) (n : Nat), (∀ f ∈ fs, f.last = false) → wellFormed n fs = false := by
  intro fs
  induction fs with
  | nil => intro n _; rfl
  | cons f rest ih =>
    intro n h
    have hf : f.last = false := h f (List.mem_cons_self ..)
    have hr : wellFormed (n + 1) rest = false :=
      ih (n + 1) (fun g hg => h g (List.mem_cons_of_mem _ hg))
    simp [wellFormed, hf, hr]

/-- **A chain that does not start at its first frame is refused.** -/
theorem a_chain_missing_its_first_frame_is_refused (f : Frame) (rest : List Frame)
    (h : f.seq ≠ 0) : reassemble (f :: rest) = none := by
  simp [reassemble, wellFormed, h]

/-- **A gap in the middle of a chain is refused.**  The frame after position `n` must be at
    position `n + 1`. -/
theorem a_gap_in_a_chain_is_refused (n : Nat) (f g : Frame) (rest : List Frame)
    (h : g.seq ≠ n + 1) : wellFormed n (f :: g :: rest) = false := by
  cases hl : f.last <;> simp [wellFormed, hl, h]

/-- A frame at the default ceiling fits its 32-bit length field with room to spare. -/
theorem a_frame_at_the_ceiling_fits_its_length_field : 2 * 2 ^ 20 < 2 ^ 32 := by decide

/-! ## Uploading while writing, and resuming without undoing

An object of this size cannot wait on local disk until it is complete, so parts are shipped while
the file is still being written. That is safe only under one rule: a byte is shipped after it is
durable locally, never before. A crash loses whatever was written and not yet synced, and the
writer resumes from the durable end. Under the rule the durable end is never behind what was
shipped, so resuming never has to rewrite a byte the store already holds. Without the rule it can
be, and the model produces the state in which it is.
-/

/-- The writer's three high-water marks, in bytes. -/
structure Writer where
  written : Nat
  durable : Nat
  uploaded : Nat
  deriving DecidableEq, Repr

/-- What the writer may do. `ship` is guarded: only durable bytes are sent. -/
inductive Step : Writer → Writer → Prop where
  | append (w : Writer) (n : Nat) : Step w { w with written := w.written + n }
  | sync (w : Writer) : Step w { w with durable := w.written }
  | ship (w : Writer) (n : Nat) (h : w.uploaded + n ≤ w.durable) :
      Step w { w with uploaded := w.uploaded + n }
  | crash (w : Writer) : Step w { w with written := w.durable }

/-- States reachable from an empty file. -/
inductive Reachable : Writer → Prop where
  | start : Reachable ⟨0, 0, 0⟩
  | step {a b : Writer} : Reachable a → Step a b → Reachable b

/-- The invariant: shipped bytes are durable, and durable bytes were written. -/
def Writer.ok (w : Writer) : Prop := w.uploaded ≤ w.durable ∧ w.durable ≤ w.written

/-- Every step preserves the invariant. -/
theorem step_preserves_ok {a b : Writer} (h : a.ok) (s : Step a b) : b.ok := by
  unfold Writer.ok at *
  cases s with
  | append n => exact ⟨h.1, Nat.le_trans h.2 (Nat.le_add_right _ _)⟩
  | sync => exact ⟨Nat.le_trans h.1 h.2, Nat.le_refl _⟩
  | ship n hn => exact ⟨hn, h.2⟩
  | crash => exact ⟨h.1, Nat.le_refl _⟩

/-- The invariant holds in every reachable state. -/
theorem reachable_is_ok {w : Writer} (h : Reachable w) : w.ok := by
  induction h with
  | start => exact ⟨Nat.le_refl _, Nat.le_refl _⟩
  | step _ s ih => exact step_preserves_ok ih s

/-- **A resumed writer never rewrites a shipped byte.**  In every reachable state, including the one
    right after a crash, the file on disk is at least as long as what the store holds. The writer
    continues from the end of the file and every part already sent stays valid. -/
theorem resume_never_rewrites_shipped_bytes {w : Writer} (h : Reachable w) :
    w.uploaded ≤ w.written := by
  have hok := reachable_is_ok h
  exact Nat.le_trans hok.1 hok.2

/-- The same writer with the guard removed: it ships whatever has been written, synced or not. -/
inductive LooseStep : Writer → Writer → Prop where
  | append (w : Writer) (n : Nat) : LooseStep w { w with written := w.written + n }
  | ship (w : Writer) (n : Nat) (h : w.uploaded + n ≤ w.written) :
      LooseStep w { w with uploaded := w.uploaded + n }
  | crash (w : Writer) : LooseStep w { w with written := w.durable }

/-- **Shipping unsynced bytes breaks resume.**  Write eight bytes, ship them without syncing, crash:
    the store now holds eight bytes the local file does not have. The resumed writer will write
    different bytes at those offsets, and the parts already sent no longer match the file. -/
theorem shipping_unsynced_bytes_breaks_resume :
    ∃ a b c : Writer, LooseStep ⟨0, 0, 0⟩ a ∧ LooseStep a b ∧ LooseStep b c ∧
      c.written < c.uploaded := by
  refine ⟨⟨8, 0, 0⟩, ⟨8, 0, 8⟩, ⟨0, 0, 8⟩, ?_, ?_, ?_, by decide⟩
  · exact LooseStep.append ⟨0, 0, 0⟩ 8
  · exact LooseStep.ship ⟨8, 0, 0⟩ 8 (by decide)
  · exact LooseStep.crash ⟨8, 0, 8⟩

/-- Local bytes that must be kept because the store does not have them yet. -/
def Writer.heldLocally (w : Writer) : Nat := w.written - w.uploaded

/-- **Local disk holds the unshipped tail, not the file.**  Once everything durable has been
    shipped, what must stay on local disk is only what has not been synced yet, whatever the size
    of the file. An upload that waits for the whole file holds all of it. -/
theorem local_disk_holds_only_the_unshipped_tail (w : Writer) (h : w.uploaded = w.durable) :
    w.heldLocally = w.written - w.durable := by
  simp [Writer.heldLocally, h]

/-- What a reader of the store can see of an object being uploaded in parts. -/
def visibleParts (sent : List Nat) (completed : Bool) : Option (List Nat) :=
  if completed then some sent else none

/-- **A remote object is never a prefix.**  Until the upload is completed the object does not exist
    for readers, and when it exists it is every part that was sent. So the recoverable-prefix state
    is a state of local files only, and a remote file without its footer is damage. -/
theorem a_remote_object_is_never_a_prefix (sent seen : List Nat) (completed : Bool)
    (h : visibleParts sent completed = some seen) : seen = sent ∧ completed = true := by
  unfold visibleParts at h
  split at h
  · rename_i hc
    simp only [Option.some.injEq] at h
    exact ⟨h.symm, hc⟩
  · simp at h

/-! ## Secondary indexes: a locator that can miss and cannot lie

A posting carries the indexed value, the row's key, and a locator: the position of the row in the
same file. The locator turns an index hit into one ranged read. It is not trusted. The row found at
the locator has to carry the key and the value the posting claims, and it has to verify; otherwise
the posting yields nothing. So a stale, damaged or wrong index costs a miss and a scan, exactly as
the trie does, and an index built from the file finds every matching row.
-/

/-- A row as stored: its key, the value of the indexed column, the rest, and whether it verifies. -/
structure Row where
  key : Nat
  indexed : Nat
  payload : Nat
  verified : Bool
  deriving DecidableEq, Repr

/-- A posting: indexed value, row key, and the row's position in this file. -/
structure Posting where
  indexed : Nat
  key : Nat
  locator : Nat
  deriving DecidableEq, Repr

/-- The row at a position. -/
def nthRow : List Row → Nat → Option Row
  | [], _ => none
  | r :: _, 0 => some r
  | _ :: rest, n + 1 => nthRow rest n

/-- A row read at a position is a row the file holds. -/
theorem nthRow_mem (rows : List Row) : ∀ n r, nthRow rows n = some r → r ∈ rows := by
  induction rows with
  | nil => intro n r h; simp [nthRow] at h
  | cons g rest ih =>
    intro n r h
    cases n with
    | zero => simp only [nthRow, Option.some.injEq] at h; rw [h]; exact List.mem_cons_self ..
    | succ m => exact List.mem_cons_of_mem g (ih m r (by simpa [nthRow] using h))

/-- Does the row at the posting's locator confirm the posting for value `v`? -/
def confirms (rows : List Row) (v : Nat) (p : Posting) : Option Row :=
  match nthRow rows p.locator with
  | none => none
  | some r =>
    if r.verified && (r.key == p.key) && (r.indexed == v) && (p.indexed == v) then some r else none

/-- The rows an index read returns for value `v`. -/
def indexRead (rows : List Row) (v : Nat) : List Posting → List Row
  | [] => []
  | p :: rest =>
    match confirms rows v p with
    | some r => r :: indexRead rows v rest
    | none => indexRead rows v rest

/-- **A posting cannot return a wrong row.**  Whatever the index holds, every row an index read
    returns is a row of the file, verifies, and has the value that was asked for. -/
theorem a_posting_cannot_return_a_wrong_row (rows : List Row) (v : Nat) (ps : List Posting)
    (r : Row) (h : r ∈ indexRead rows v ps) :
    r ∈ rows ∧ r.verified = true ∧ r.indexed = v := by
  induction ps with
  | nil => simp [indexRead] at h
  | cons p rest ih =>
    simp only [indexRead] at h
    split at h
    · rename_i r' hc
      rcases List.mem_cons.mp h with rfl | h
      · unfold confirms at hc
        split at hc
        · simp at hc
        · rename_i r0 hn
          split at hc
          · rename_i hok
            simp only [Option.some.injEq] at hc
            subst hc
            simp only [Bool.and_eq_true, beq_iff_eq] at hok
            exact ⟨nthRow_mem rows p.locator r0 hn, hok.1.1.1, hok.1.2⟩
          · simp at hc
      · exact ih h
    · exact ih h

/-- The rows a scan of the file returns for value `v`: the verified rows that hold it. -/
def scanRead (rows : List Row) (v : Nat) : List Row :=
  rows.filter fun r => r.verified && (r.indexed == v)

/-- **The index is a speed-up.**  Every row an index read returns is one the scan returns, so a
    damaged or missing index is replaced by a scan and never changes an answer for the worse. -/
theorem index_answer_agrees_with_the_scan (rows : List Row) (v : Nat) (ps : List Posting)
    (r : Row) (h : r ∈ indexRead rows v ps) : r ∈ scanRead rows v := by
  obtain ⟨hm, hv, hi⟩ := a_posting_cannot_return_a_wrong_row rows v ps r h
  simp [scanRead, hm, hv, hi]

/-- The index built from a file: one posting per row, with the row's position as its locator. -/
def buildIndex : List Row → Nat → List Posting
  | [], _ => []
  | r :: rest, pos => ⟨r.indexed, r.key, pos⟩ :: buildIndex rest (pos + 1)

/-- The row after a prefix is at the position equal to the prefix's length. -/
theorem nthRow_after_prefix (pre : List Row) (r : Row) (post : List Row) :
    nthRow (pre ++ r :: post) pre.length = some r := by
  induction pre with
  | nil => rfl
  | cons g rest ih => simpa [nthRow] using ih

/-- A posting that is confirmed appears in the index read. -/
theorem confirmed_posting_is_returned (rows : List Row) (v : Nat) (ps : List Posting)
    (p : Posting) (r : Row) (hp : p ∈ ps) (hc : confirms rows v p = some r) :
    r ∈ indexRead rows v ps := by
  induction ps with
  | nil => simp at hp
  | cons q rest ih =>
    rcases List.mem_cons.mp hp with rfl | hp
    · simp [indexRead, hc]
    · simp only [indexRead]
      split
      · exact List.mem_cons_of_mem _ (ih hp)
      · exact ih hp

/-- Every row of a file has its posting in the index built from that file, at its own position. -/
theorem built_index_has_every_row (pre : List Row) : ∀ (rows : List Row) (r : Row), r ∈ rows →
    ∃ pre' post, pre ++ rows = pre' ++ r :: post ∧
      (⟨r.indexed, r.key, pre'.length⟩ : Posting) ∈ buildIndex rows pre.length := by
  intro rows
  induction rows generalizing pre with
  | nil => intro r h; simp at h
  | cons g rest ih =>
    intro r h
    rcases List.mem_cons.mp h with rfl | h
    · exact ⟨pre, rest, rfl, by simp [buildIndex]⟩
    · obtain ⟨pre', post, heq, hmem⟩ := ih (pre ++ [g]) r h
      refine ⟨pre', post, by simpa using heq, ?_⟩
      simp only [buildIndex]
      have hlen : (pre ++ [g]).length = pre.length + 1 := by simp
      rw [hlen] at hmem
      exact List.mem_cons_of_mem _ hmem

/-- **An index built from the file finds every matching row.**  Each verified row holding the value
    is returned by a read of the built index. With the two theorems above: a built index returns
    exactly what the scan returns, and anything less than a built index returns a subset. -/
theorem a_built_index_finds_every_matching_row (rows : List Row) (r : Row) (hm : r ∈ rows)
    (hv : r.verified = true) : r ∈ indexRead rows r.indexed (buildIndex rows 0) := by
  obtain ⟨pre', post, heq, hmem⟩ := built_index_has_every_row [] rows r hm
  simp only [List.nil_append, List.length_nil] at heq hmem
  apply confirmed_posting_is_returned rows r.indexed (buildIndex rows 0) _ r hmem
  have hn : nthRow rows pre'.length = some r := by
    rw [heq]; exact nthRow_after_prefix pre' r post
  simp [confirms, hn, hv]

/-- **A locator is good only in its own file.**  The posting that finds a row in one file finds
    nothing in the file compaction wrote in its place, where the row has moved. It misses; it does
    not return the row that now sits at that position. This is why a link between files is always a
    key and never a position. -/
theorem a_locator_from_another_file_misses :
    indexRead [⟨7, 1, 0, true⟩, ⟨9, 2, 0, true⟩] 2 [⟨2, 9, 1⟩] = [⟨9, 2, 0, true⟩] ∧
    indexRead [⟨9, 2, 0, true⟩, ⟨7, 1, 0, true⟩] 2 [⟨2, 9, 1⟩] = [] := by
  decide

/-! ## Index coverage is named, never assumed

An index is built per file, so at any moment some files may have it and some may not. A query that
uses the index on the files that have it and ignores the rest returns a short answer that looks
complete. The rule is that a file without a built index is scanned or the query is refused. Under
that rule any answer returned is the full answer.
-/

/-- Whether a file's index can be used. -/
inductive IndexState where
  | built
  | building
  | absent
  | damaged
  deriving DecidableEq, Repr

/-- One file as a query sees it: the state of its index, what the index returns, and what a scan
    of the file returns. -/
structure Gen where
  state : IndexState
  viaIndex : List Nat
  viaScan : List Nat
  deriving DecidableEq, Repr

/-- What one file contributes: its index if built, otherwise a scan. -/
def Gen.contribution (g : Gen) : List Nat :=
  if g.state = .built then g.viaIndex else g.viaScan

/-- Answer a query across files. With scanning allowed, unbuilt files are scanned; without it, the
    query is refused unless every file's index is built. -/
def answer (allowScan : Bool) (gens : List Gen) : Option (List Nat) :=
  if allowScan || gens.all (fun g => g.state = .built)
  then some (gens.flatMap Gen.contribution)
  else none

/-- The whole answer: what scanning every file returns. -/
def fullAnswer (gens : List Gen) : List Nat := gens.flatMap (·.viaScan)

/-- **Partial index coverage is never presented as the whole answer.**  Where a built index returns
    what a scan of its file returns, any answer the query gives is the full answer. The alternative
    to a full answer is a refusal. -/
theorem an_answer_is_the_whole_answer (allowScan : Bool) (gens : List Gen) (rows : List Nat)
    (hbuilt : ∀ g ∈ gens, g.state = .built → g.viaIndex = g.viaScan)
    (h : answer allowScan gens = some rows) : rows = fullAnswer gens := by
  have hc : ∀ g ∈ gens, g.contribution = g.viaScan := by
    intro g hg
    unfold Gen.contribution
    split
    · rename_i hs; exact hbuilt g hg hs
    · rfl
  have hflat : ∀ (l : List Gen), (∀ g ∈ l, g.contribution = g.viaScan) →
      l.flatMap Gen.contribution = l.flatMap (·.viaScan) := by
    intro l
    induction l with
    | nil => intro _; rfl
    | cons g rest ih =>
      intro hl
      simp only [List.flatMap_cons]
      rw [hl g (List.mem_cons_self ..), ih (fun x hx => hl x (List.mem_cons_of_mem g hx))]
  unfold answer at h
  split at h
  · simp only [Option.some.injEq] at h
    rw [← h]
    exact hflat gens hc
  · simp at h

/-- The reader that uses built indexes and skips the other files. -/
def answerSkipping (gens : List Gen) : List Nat :=
  (gens.filter fun g => g.state = .built).flatMap (·.viaIndex)

/-- **Skipping unbuilt files loses rows.**  Two files each hold one matching row and only the first
    has its index built. The skipping reader returns one row; the answer has two. -/
theorem skipping_unbuilt_files_loses_rows :
    answerSkipping [⟨.built, [1], [1]⟩, ⟨.building, [], [2]⟩] = [1] ∧
    fullAnswer [⟨.built, [1], [1]⟩, ⟨.building, [], [2]⟩] = [1, 2] := by
  decide

/-! ## Links: one pass over a sorted batch

A graph hop and the inner side of a join are the same operation: a batch of references to rows,
each resolved by key. Each reference carries the target's token, so the batch can be sorted before
it is resolved. Sorted, references that fall on the same page of the target file are neighbours and
are served by one request. The number of requests is then the number of distinct pages touched,
which is never more than the number of references and is usually far fewer.
-/

/-- Requests needed for a batch of page numbers in the order given: one per run of equal pages. -/
def requestsFor : List Nat → Nat
  | [] => 0
  | [_] => 1
  | a :: b :: rest => (if a = b then 0 else 1) + requestsFor (b :: rest)

/-- **A sorted batch never needs more requests than it has links.** -/
theorem coalesced_requests_never_exceed_links : ∀ (pages : List Nat),
    requestsFor pages ≤ pages.length
  | [] => by simp [requestsFor]
  | [_] => by simp [requestsFor]
  | a :: b :: rest => by
    have ih := coalesced_requests_never_exceed_links (b :: rest)
    simp only [requestsFor, List.length_cons] at *
    split <;> omega

/-- **Sorting is what makes the batch cheap.**  Six links onto two pages cost two requests when
    resolved in token order and six when resolved in the order they were found. -/
theorem sorting_a_batch_coalesces_it :
    requestsFor [4, 4, 4, 9, 9, 9] = 2 ∧ requestsFor [4, 9, 4, 9, 4, 9] = 6 := by decide

/-! ## Encryption: what a unit has to be bound to

Each unit is encrypted and authenticated on its own, with some associated data it must match to
open. The first design bound a unit to its byte offset. That stops a unit being moved, and it is
not enough: the directory is not secret, so someone who can write to the bucket can change a
directory entry to point at a different genuine unit, which opens perfectly well at its own offset
and is returned as the value. The unit has to be bound to what it is a part of — which record, and
which chunk of that record. The reader knows that from the question it is asking, not from the
directory, so a redirected read presents the wrong identity and fails to open.
-/

/-- An encrypted unit as stored: where it is, what it is a part of, and its contents. `owner` is the
    record it belongs to and `ordinal` its place in that record. -/
structure Sealed where
  offset : Nat
  owner : Nat
  ordinal : Nat
  payload : Nat
  deriving DecidableEq, Repr

/-- Open a unit bound to its offset only: the reader supplies the offset it fetched from. -/
def openByOffset (u : Sealed) (fetchedAt : Nat) : Option Nat :=
  if u.offset = fetchedAt then some u.payload else none

/-- Open a unit bound to its identity: the reader supplies the record and chunk it wants. -/
def openByIdentity (u : Sealed) (owner ordinal : Nat) : Option Nat :=
  if u.owner = owner ∧ u.ordinal = ordinal then some u.payload else none

/-- A unit moved to another offset does not open there, under either binding's offset check. -/
theorem a_moved_unit_does_not_open (u : Sealed) (off : Nat) (h : u.offset ≠ off) :
    openByOffset u off = none := by
  simp [openByOffset, h]

/-- **Binding to the offset alone admits a redirect.**  The reader wants chunk 0 of record 100. A
    tampered directory sends it to offset 900, where chunk 3 of record 200 lives. That unit is
    genuine and at its own offset, so it opens, and its contents are returned as the value. -/
theorem binding_to_the_offset_alone_admits_a_redirect :
    ∃ (wanted other : Sealed), wanted.owner = 100 ∧ wanted.ordinal = 0 ∧
      other.owner ≠ wanted.owner ∧
      openByOffset other other.offset = some other.payload ∧ other.payload ≠ wanted.payload := by
  refine ⟨⟨500, 100, 0, 11⟩, ⟨900, 200, 3, 22⟩, rfl, rfl, by decide, by decide, by decide⟩

/-- **Binding to the identity refuses the redirect.**  A unit opens only as the chunk of the record
    it was written as. Wherever a tampered directory points, the reader either gets the unit it
    asked for or gets nothing. -/
theorem binding_to_the_identity_refuses_a_redirect (u : Sealed) (owner ordinal v : Nat)
    (h : openByIdentity u owner ordinal = some v) :
    u.owner = owner ∧ u.ordinal = ordinal ∧ v = u.payload := by
  unfold openByIdentity at h
  split at h
  · rename_i hc
    simp only [Option.some.injEq] at h
    exact ⟨hc.1, hc.2, h.symm⟩
  · simp at h

/-! ## Encryption: a nonce is never used twice under one key

A nonce derived from the unit's offset costs no stored bytes, and it is wrong for a writer that can
resume: after a crash the writer writes new bytes at offsets it has already encrypted for, under
the same key, and the nonce repeats. A fresh nonce stored with the unit does not repeat. Fresh is a
property of how nonces are issued; with random nonces it holds with a probability that falls as
more are issued under one key, which is why the number of units per key is bounded below.
-/

/-- The nonces used when a writer encrypts units at these offsets with offset-derived nonces. -/
def derivedNonces (offsets : List Nat) : List Nat := offsets

/-- **An offset-derived nonce repeats on resume.**  The writer encrypts units at offsets 0 and 64,
    crashes before the second is durable, resumes and encrypts a different unit at offset 64. The
    nonce for offset 64 has been used twice under one key. -/
theorem an_offset_derived_nonce_repeats_on_resume :
    ¬ (derivedNonces [0, 64, 64]).Nodup := by decide

/-- Nonces issued fresh: `n` of them, starting from a counter that only moves forward. -/
def issue : Nat → Nat → List Nat
  | _, 0 => []
  | c, n + 1 => c :: issue (c + 1) n

/-- Every nonce issued is at or after the counter it was issued from. -/
theorem issued_nonces_are_not_before_the_counter : ∀ (n c x : Nat), x ∈ issue c n → c ≤ x
  | 0, c, x, h => by simp [issue] at h
  | n + 1, c, x, h => by
    simp only [issue, List.mem_cons] at h
    rcases h with rfl | h
    · exact Nat.le_refl _
    · have := issued_nonces_are_not_before_the_counter n (c + 1) x h
      omega

/-- **Fresh nonces never repeat**, however many times the writer crashes and resumes, because a
    resume issues new nonces and does not reuse the ones lost with the torn bytes. -/
theorem fresh_nonces_never_repeat : ∀ (n c : Nat), (issue c n).Nodup
  | 0, _ => by simp [issue]
  | n + 1, c => by
    simp only [issue, List.nodup_cons]
    refine ⟨?_, fresh_nonces_never_repeat n (c + 1)⟩
    intro hmem
    have := issued_nonces_are_not_before_the_counter n (c + 1) c hmem
    omega

/-- The span of stored bytes one derived key covers: 1 GiB. -/
def spanBytes : Nat := 2 ^ 30

/-- The smallest an encrypted unit can be: its nonce and its tag. -/
def minUnitBytes : Nat := 28

/-- The number of encryptions under one key beyond which random nonces are not considered safe. -/
def nonceBound : Nat := 2 ^ 32

/-- **One key over a large file exceeds the bound.**  A 50 TB file of 228-byte units holds more
    units than may be encrypted under one key with random nonces. -/
theorem one_key_over_the_largest_file_exceeds_the_bound :
    nonceBound < maxObjectBytes / 228 := by decide

/-- **A key per span stays under the bound at any file size.**  However small the units, the number
    that fit in one span is below the bound, and the span a unit belongs to is its offset divided
    by the span size, so the key costs no stored bytes. -/
theorem a_key_per_span_stays_under_the_bound (units : Nat)
    (h : units * minUnitBytes ≤ spanBytes) : units < nonceBound := by
  unfold minUnitBytes spanBytes at h
  unfold nonceBound
  omega

/-! ## Only post-quantum algorithms

A quantum computer weakens a symmetric cipher and breaks a classical public-key one. Searching for
a key costs the square root of the classical effort, so a symmetric key keeps half its length in
security; factoring and discrete logarithms fall altogether. The policy follows from that: bulk
encryption needs a 256-bit key, and nothing built on factoring or elliptic curves may wrap a key
or establish a connection. The list is fixed, a file names what it used, and the reader applies
the same list, so there is no older mode to be pushed back into.
-/

/-- The algorithms a configuration or a file can name. -/
inductive Alg where
  | aes128gcm
  | aes256gcm
  | rsaOaep
  | ecdh
  | mlKem1024
  | mlDsa87
  deriving DecidableEq, Repr

/-- Security in bits against an attacker with a large quantum computer. A symmetric key keeps half
    its length; factoring and elliptic-curve schemes keep none; the lattice standards at their
    highest parameter sets are taken at the 128-bit floor this policy requires. -/
def Alg.quantumBits : Alg → Nat
  | .aes128gcm => 64
  | .aes256gcm => 128
  | .rsaOaep => 0
  | .ecdh => 0
  | .mlKem1024 => 128
  | .mlDsa87 => 128

/-- The floor: 128 bits against a quantum attacker. -/
def quantumFloor : Nat := 128

/-- The allow-list. -/
def Alg.allowed : Alg → Bool
  | .aes256gcm => true
  | .mlKem1024 => true
  | .mlDsa87 => true
  | _ => false

/-- Accept an algorithm named in a table option or by a key provider. -/
def acceptAlg (a : Alg) : Option Alg := if a.allowed then some a else none

/-- **An accepted algorithm is post-quantum.**  Whatever configuration is accepted names an
    algorithm at or above the floor. -/
theorem an_accepted_algorithm_is_post_quantum (a b : Alg) (h : acceptAlg a = some b) :
    quantumFloor ≤ b.quantumBits := by
  cases a <;> simp [acceptAlg, Alg.allowed] at h <;> subst h <;> decide

/-- **Every classical public-key algorithm is refused**, and so is a symmetric key too short to
    survive the halving. -/
theorem every_classical_public_key_algorithm_is_refused :
    acceptAlg .rsaOaep = none ∧ acceptAlg .ecdh = none ∧ acceptAlg .aes128gcm = none := by
  decide

/-- Open a file that declares the algorithm it was encrypted with. -/
def openDeclared (declared : Alg) (payload : Nat) : Option Nat :=
  if declared.allowed then some payload else none

/-- **A file declaring a refused algorithm is not opened.**  The reader applies the allow-list to
    what the file says about itself, so changing the declared algorithm cannot move a read onto a
    weaker one: there is no weaker one to move onto. -/
theorem a_file_declaring_a_refused_algorithm_is_not_opened (a : Alg) (payload : Nat)
    (h : a.quantumBits < quantumFloor) : openDeclared a payload = none := by
  cases a <;> simp [openDeclared, Alg.allowed] <;> revert h <;> decide

/-! ## A key that cannot be fetched is an error

When the key service is unreachable and the key is not cached, the data cannot be read. The read
has to say so. A reader that turns that failure into an empty result has told the client the rows
do not exist, which the client will act on.
-/

/-- The outcome of a read of an encrypted table. -/
inductive ReadOutcome where
  | rows (r : List Nat)
  | keyUnavailable
  deriving DecidableEq, Repr

/-- Read with the key if it is available; otherwise report that it is not. -/
def readEncrypted (keyAvailable : Bool) (stored : List Nat) : ReadOutcome :=
  if keyAvailable then .rows stored else .keyUnavailable

/-- **An unavailable key is never an empty result.**  Without the key the outcome is the named
    error, for every table, including an empty one. -/
theorem an_unavailable_key_is_never_an_empty_result (stored : List Nat) :
    readEncrypted false stored ≠ .rows [] := by
  simp [readEncrypted]

/-- The recovery scan as it runs over stored bytes: it takes units until one fails its checksum.
    The key is a parameter it never uses, because checksums are over the stored bytes. -/
def recoveryScan (_key : Option Nat) : List Unit' → List Unit'
  | [] => []
  | u :: rest => if u.verified then u :: recoveryScan _key rest else []

/-- **Recovery needs no key.**  The scan returns the same verified prefix with the key, with a
    different key, or with none, so a file can be checked, resynchronised and declared complete or
    recoverable by a process that cannot read it. -/
theorem recovery_needs_no_key (k : Option Nat) (units : List Unit') :
    recoveryScan k units = recoveryScan none units := by
  induction units with
  | nil => rfl
  | cons u rest ih => simp only [recoveryScan, ih]

/-! ## Tunables: a file carries the settings that shaped it

Object size, chunk size and the unit ceiling are settings, and they will be changed. That is safe
only if a reader never consults the current setting to read a file. The file records its own chunk
boundaries in its directory, and reading goes through the directory alone. A value outside a
setting's bounds is refused when it is set: adjusting it quietly would leave the operator believing
the system runs with a value it does not.
-/

/-- Read a plaintext position from a file. `currentChunkSetting` is whatever the node is configured
    with now; the directory is what the file was written with. -/
def readWith (_currentChunkSetting : Nat) (d : List Entry) (b : Nat) : Option (Nat × Nat) :=
  locate d b

/-- **A reader never needs the writer's setting.**  The same file reads the same way under any
    current chunk-size setting, so files written under different settings are read side by side and
    a change never requires rewriting anything. -/
theorem a_reader_never_needs_the_writers_setting (s₁ s₂ : Nat) (d : List Entry) (b : Nat) :
    readWith s₁ d b = readWith s₂ d b := rfl

/-- Accept a chunk size only inside its bounds. -/
def acceptChunkSize (lo hi v : Nat) : Option Nat := if lo ≤ v ∧ v ≤ hi then some v else none

/-- Adjust a chunk size into its bounds without saying so. -/
def clampChunkSize (lo hi v : Nat) : Nat := max lo (min hi v)

/-- **An accepted setting is the one that was asked for**, and it is inside its bounds. -/
theorem an_accepted_setting_is_what_was_asked (lo hi v w : Nat)
    (h : acceptChunkSize lo hi v = some w) : w = v ∧ lo ≤ w ∧ w ≤ hi := by
  unfold acceptChunkSize at h
  split at h
  · rename_i hc
    simp only [Option.some.injEq] at h
    subst h
    exact ⟨rfl, hc.1, hc.2⟩
  · simp at h

/-- **Clamping runs with a value nobody set.**  Asked for an 8 MiB chunk under a 2 MiB ceiling, the
    clamping form runs at 2 MiB and reports nothing; the checking form refuses. -/
theorem clamping_runs_with_a_value_nobody_set :
    clampChunkSize (4 * 2 ^ 10) (2 * 2 ^ 20) (8 * 2 ^ 20) ≠ 8 * 2 ^ 20 ∧
    acceptChunkSize (4 * 2 ^ 10) (2 * 2 ^ 20) (8 * 2 ^ 20) = none := by decide

/-- The unit ceiling's own upper bound: a stored length is 32 bits, so no unit can exceed it. -/
theorem the_unit_ceiling_fits_a_stored_length : 2 * 2 ^ 20 < 2 ^ 32 := by decide

/-! ## The set of files is authenticated, and cannot be rolled back

Per-file checks say nothing about which files exist. The decision: every version of the manifest
is signed and names its predecessor, and the cluster keeps the latest version number and digest
outside the bucket. The digest is modelled as the manifest itself, which is the assumption that
the hash has no collisions.
-/

/-- A manifest version: its number and the files it lists (each by its root digest). -/
structure SignedManifest where
  version : Nat
  files : List Nat
  deriving DecidableEq

/-- What the cluster keeps outside the bucket. -/
structure Anchor where
  version : Nat
  digest : SignedManifest
  deriving DecidableEq

/-- A manifest read from the bucket is accepted only if it is the one the anchor names. -/
def acceptManifest (a : Anchor) (m : SignedManifest) : Bool :=
  m.version == a.version && decide (m = a.digest)

/-- **An older manifest is refused.**  Putting back an earlier version, however well formed and
    correctly signed it was in its day, does not pass. -/
theorem a_rolled_back_manifest_is_refused (a : Anchor) (m : SignedManifest)
    (h : m.version < a.version) : acceptManifest a m = false := by
  have : m.version ≠ a.version := Nat.ne_of_lt h
  simp [acceptManifest, this]

/-- **A manifest with a file added, dropped or swapped is refused.** -/
theorem an_altered_manifest_is_refused (a : Anchor) (m : SignedManifest)
    (h : m ≠ a.digest) : acceptManifest a m = false := by
  simp [acceptManifest, h]

/-- The manifest the anchor names is accepted. -/
theorem the_anchored_manifest_is_accepted (m : SignedManifest) :
    acceptManifest ⟨m.version, m⟩ m = true := by
  simp [acceptManifest]

/-! ## The ledger

Each claim the object-storage design makes is listed with the theorem that carries it. Every proved
row is a statement about the model, and says nothing about shipping code, because none of this is
built. The red rows are the pieces of implementation the model depends on, and one measurement.
The count is pinned so that a row cannot leave the list quietly.
-/

def ledger : List SpecItem := [
  ⟨"a directory locates every byte of a chunked value, and locates it correctly",
   .met "ObjectFormat.locate_is_correct"⟩,
  ⟨"a ranged read fetches at most the bytes asked for plus two chunks, whatever the file size",
   .met "ObjectFormat.ranged_read_cost_is_independent_of_file_size"⟩,
  ⟨"a ranged read fetches every chunk the range needs",
   .met "ObjectFormat.every_needed_chunk_is_fetched"⟩,
  ⟨"no range-fetched bytes are decoded before a checksum over exactly those bytes passes",
   .met "ObjectFormat.only_verified_units_are_decoded"⟩,
  ⟨"damage to one chunk costs only the reads of that chunk",
   .met "ObjectFormat.damage_elsewhere_does_not_change_a_read"⟩,
  ⟨"a lookup that lands on the wrong record is refused from the record head alone",
   .met "ObjectFormat.a_wrong_record_is_refused_at_the_head"⟩,
  ⟨"every offset that addresses a file is 64-bit",
   .met "ObjectFormat.a_file_offset_needs_64_bits"⟩,
  ⟨"the part size chosen for an object always fits the store's part limits",
   .met "ObjectFormat.the_chosen_part_size_always_fits"⟩,
  ⟨"one directory root level indexes the largest object the store accepts",
   .met "ObjectFormat.one_root_level_covers_the_largest_object"⟩,
  ⟨"a resumed writer never rewrites a byte already uploaded",
   .met "ObjectFormat.resume_never_rewrites_shipped_bytes"⟩,
  ⟨"a remote object is never a servable prefix",
   .met "ObjectFormat.a_remote_object_is_never_a_prefix"⟩,
  ⟨"a secondary-index posting can never return a wrong row",
   .met "ObjectFormat.a_posting_cannot_return_a_wrong_row"⟩,
  ⟨"a secondary index is a speed-up: its answer is a subset of the scan's, and equal when built",
   .met "ObjectFormat.a_built_index_finds_every_matching_row"⟩,
  ⟨"a locator is never followed into another file",
   .met "ObjectFormat.a_locator_from_another_file_misses"⟩,
  ⟨"partial index coverage is never presented as the whole answer",
   .met "ObjectFormat.an_answer_is_the_whole_answer"⟩,
  ⟨"a sorted batch of links needs no more requests than links",
   .met "ObjectFormat.coalesced_requests_never_exceed_links"⟩,
  ⟨"an encrypted unit opens only as the chunk of the record it was written as",
   .met "ObjectFormat.binding_to_the_identity_refuses_a_redirect"⟩,
  ⟨"a nonce is never used twice under one key, across crash and resume",
   .met "ObjectFormat.fresh_nonces_never_repeat"⟩,
  ⟨"the number of units encrypted under one key stays under the nonce bound at any file size",
   .met "ObjectFormat.a_key_per_span_stays_under_the_bound"⟩,
  ⟨"only post-quantum algorithms are accepted in configuration",
   .met "ObjectFormat.an_accepted_algorithm_is_post_quantum"⟩,
  ⟨"a file declaring a refused algorithm is not opened, so there is no downgrade",
   .met "ObjectFormat.a_file_declaring_a_refused_algorithm_is_not_opened"⟩,
  ⟨"an unavailable key is an error, never an empty result",
   .met "ObjectFormat.an_unavailable_key_is_never_an_empty_result"⟩,
  ⟨"recovery and verification run without the key",
   .met "ObjectFormat.recovery_needs_no_key"⟩,
  ⟨"a reader never needs the writer's settings",
   .met "ObjectFormat.a_reader_never_needs_the_writers_setting"⟩,
  ⟨"an out-of-range setting is refused, not adjusted",
   .met "ObjectFormat.an_accepted_setting_is_what_was_asked"⟩,
  ⟨"fnf components are read by range through a chunk directory",
   .failing
     "no fnf reader exists. The BTI evicted-read path downloads index components whole and pages Data.db by compression chunk (ferrosa-storage/src/evicted_read.rs), and full-generation rehydration still owns compaction inputs and startup restore"
     "none (implementation item)"⟩,
  ⟨"an object may be as large as the store accepts",
   .failing
     "the upload manager uses a fixed 8 MiB part (S3_UPLOAD_PART_BYTES, ferrosa-storage/src/upload/manager.rs:24), uploads only after the file is complete, and restarts a failed multipart upload from the first part"
     "ObjectFormat.a_fixed_8MiB_part_caps_an_object_under_79_GiB"⟩,
  ⟨"a scalar secondary index is a component of the file, with locators",
   .failing
     "index sidecars are separate memory-mapped files whose postings hold the row key and no locator (ferrosa-storage/src/index/sidecar.rs), so an index hit costs a bloom probe and a trie descent, and the file must be local"
     "none (implementation item)"⟩,
  ⟨"SSTable components are encrypted per unit under a customer-held key",
   .failing
     "no application-level encryption exists; SSTables in the bucket are protected only by bucket-side encryption (specs/security/threat-model.md, T19)"
     "none (implementation item)"⟩,
  ⟨"an encrypted unit is bound to its record and ordinal, not only to its offset",
   .failing
     "no encryption exists yet. The binding is recorded separately because the first draft of ADR-022 bound a unit to its byte offset only, which a tampered directory entry defeats; the implementation must bind the owning record and the unit's ordinal"
     "ObjectFormat.binding_to_the_offset_alone_admits_a_redirect"⟩,
  ⟨"every setting that shaped a file is recorded in the file or its manifest entry",
   .failing
     "the fnf header and footer carry no chunk size, unit ceiling, index block size or bloom segment size, and a manifest entry carries no part size (ferrosa-storage/src/manifest.rs, ManifestEntry)"
     "none (implementation item)"⟩,
  ⟨"a chain of frames reads back as the partition it was written from",
   .met "ObjectFormat.a_chain_reads_back_as_the_partition"⟩,
  ⟨"a chain with a frame missing, or with no last frame, is refused",
   .met "ObjectFormat.a_gap_in_a_chain_is_refused"⟩,
  ⟨"a rolled-back or altered manifest is refused",
   .met "ObjectFormat.a_rolled_back_manifest_is_refused"⟩,
  ⟨"a partition larger than one frame is stored as a chain of bounded frames",
   .failing
     "decided, not built: no fnf writer or reader exists. A single frame cannot do it, since its len is u32 and its length and CRC precede the body"
     "ObjectFormat.a_32_bit_frame_length_cannot_frame_a_5_GiB_partition"⟩,
  ⟨"every manifest version is signed, names its predecessor, and is anchored outside the bucket",
   .failing
     "the manifest is unsigned JSON written by compare-and-swap (ferrosa-storage/src/manifest.rs); a file's header and footer are plaintext with CRCs; nothing detects a rollback of the set of files"
     "ObjectFormat.a_rolled_back_manifest_is_refused"⟩,
  ⟨"the index under construction is durable before each part is shipped",
   .failing
     "parts of an incomplete multipart upload cannot be read back, so after a crash the trie, bloom filter and statistics under construction cannot be rebuilt from shipped bytes; the resume theorem covers byte offsets only"
     "ObjectFormat.a_remote_object_is_never_a_prefix"⟩,
  ⟨"the wrapped file key is durable before the first encrypted unit",
   .failing
     "no ordering rule exists; a crash between the first unit and the wrapped key leaves a verified prefix that cannot be decrypted"
     "none (implementation item)"⟩,
  ⟨"a cold point read issues at most two requests against the data component",
   .failing
     "a measurement, not a theorem: request count and bytes fetched per read must be measured against a real object store"
     "none (measurement gate, ADR-022)"⟩
]

/-- Eleven obligations here are red. Five are implementation that does not exist: the ranged reader,
    the upload path for large objects, index components with locators, encryption, and settings
    recorded in the file. One is a correction to the design that the model forced: binding an
    encrypted unit to its offset alone lets a tampered directory return another unit's contents.
    Four came from the design review: a partition larger than one frame, the state a streamed
    upload needs in order to resume, the order in which a file's key and its data become durable,
    and authentication of the set of files. One is a measurement. The count is pinned so none can
    be dropped quietly. -/
theorem object_format_has_eleven_red_items : redCount ledger = 11 := by decide

def main : IO Unit :=
  printLedger "fnf on object storage (ADR-022)" ledger

end Ferrosa.Storage.ObjectFormat
