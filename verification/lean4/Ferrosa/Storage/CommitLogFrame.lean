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
  The commit log on fnf framing: one checked frame per synced section
  ====================================================================

  The v2 commit log (`ferrosa-suite/specs/commitlog-fnf/architecture.md`) writes each synced
  section as one fnf frame: a sync word, a length, a checksum over the frame head and body, a
  frame head binding the frame to its segment and ordinal, and a body holding varint-encoded
  entries and a table dictionary. Entries carry no checksum of their own beyond a one-byte
  boundary check; the section checksum is the integrity evidence.

  This module proves the format's recovery properties over a model of the bytes:

  * **Round trip.** Every entry and every section decodes to what was encoded.
  * **Soundness.** Replay applies a section only when its bytes form a frame whose checksum
    verifies and whose head names this segment.
  * **Nothing is lost.** Every input byte ends up in an applied frame or in quarantine, in
    order; nothing is dropped.
  * **Resync.** A damaged region costs only itself: the sections after it are applied, unless
    some suffix of the damage itself forms a verifying frame (a checksum collision), which is
    the stated hypothesis.
  * **Idempotent replay.** Replaying a log twice gives the state of replaying it once, provided
    every non-idempotent operation carries an id, which the encoder enforces.
  * **Flush link.** A flush that computes the checksum only after every entry in the section
    is encoded writes a frame that verifies; one that computes it earlier can write a frame
    that does not.

  The checksum is a parameter (`crc`). Every theorem holds for every checksum function; what a
  real CRC32C adds is that the collision hypothesis of the resync theorem is unlikely, which is
  a probability claim and is not proved here.

  Model abstractions, stated so a reader can tell the model from the code: the stream is a list
  of `Nat` words, the sync word is one word, and fixed-width fields are written as varints.
  The byte-exact claims belong to the extracted codec (`verification/lean4-rust`, decision D5).
-/
import Ferrosa.Ledger

namespace Ferrosa.Storage.CommitLogFrame

open Ferrosa.Ledger

/-! ## Varints and length-prefixed fields

Every variable-length field in an entry is a varint or a varint-prefixed run of words. The
decoder must consume exactly the words the encoder wrote, whatever follows, or the next field
would be read from the wrong place.
-/

/-- LEB128-style varint: seven bits per word, high bit set on every word but the last. -/
def varint (n : Nat) : List Nat :=
  if n < 128 then [n] else (n % 128 + 128) :: varint (n / 128)
termination_by n
decreasing_by omega

/-- Decodes one varint from the front of a stream. -/
def unvarint : List Nat → Option (Nat × List Nat)
  | [] => none
  | b :: rest =>
    if b < 128 then some (b, rest)
    else match unvarint rest with
      | some (n, r) => some (b - 128 + 128 * n, r)
      | none => none

/-- **A varint decodes to the number it encodes, and consumes exactly its own words.** -/
theorem unvarint_varint (n : Nat) (r : List Nat) : unvarint (varint n ++ r) = some (n, r) := by
  unfold varint
  split
  · simp [unvarint, *]
  · rename_i h
    have ih := unvarint_varint (n / 128) r
    have hb : ¬ (n % 128 + 128 < 128) := by omega
    simp only [List.cons_append, unvarint, hb, ite_false, ih]
    congr 2
    omega
termination_by n
decreasing_by omega

/-- **Every word of a varint is a byte.** -/
theorem varint_bytes (n : Nat) : ∀ b ∈ varint n, b < 256 := by
  unfold varint
  split
  · intro b hb
    simp at hb
    omega
  · intro b hb
    simp only [List.mem_cons] at hb
    rcases hb with hb | hb
    · omega
    · exact varint_bytes (n / 128) b hb
termination_by n
decreasing_by omega

/-- A varint is never empty, so a decoder always makes progress. -/
theorem varint_ne_nil (n : Nat) : varint n ≠ [] := by
  unfold varint
  split <;> simp

/-- A length-prefixed field. -/
def lp (bs : List Nat) : List Nat := varint bs.length ++ bs

def unlp (xs : List Nat) : Option (List Nat × List Nat) :=
  match unvarint xs with
  | some (n, r) => if n ≤ r.length then some (r.take n, r.drop n) else none
  | none => none

/-- A length-prefixed field decodes to its bytes and hands back what follows. -/
theorem unlp_lp (bs r : List Nat) : unlp (lp bs ++ r) = some (bs, r) := by
  simp [lp, unlp, List.append_assoc, unvarint_varint]

/-! ## Timestamp deltas

An entry stores its timestamp as a signed delta from the section's base, zigzag-encoded so a
small delta in either direction takes one or two words.
-/

/-- Zigzag: a signed delta as an unsigned number, small magnitudes small. -/
def zig (i : Int) : Nat := if 0 ≤ i then 2 * i.toNat else 2 * (-i).toNat - 1

def unzig (n : Nat) : Int := if n % 2 = 0 then (n / 2 : Nat) else -(((n + 1) / 2 : Nat) : Int)

/-- **Zigzag is lossless over the whole integer range.** So a timestamp delta from the section
    base can never wrap or flip sign (FMEA row CF-7). -/
theorem unzig_zig (i : Int) : unzig (zig i) = i := by
  unfold zig unzig
  split <;> split <;> omega

/-! ## Entries

An entry is a flags word, a table index into the section's dictionary, an optional id, the
key, a timestamp delta from the section base, and its cells. It is framed by its body length
and a one-word check: the low byte of the checksum over the length and body. Replay trusts the
section checksum, not this byte; the byte lets salvage find entry boundaries inside a section
whose checksum failed (decision D1).
-/

structure Cell where
  col : Nat
  value : List Nat
  deriving DecidableEq, Repr

structure Entry where
  /-- A counter increment or list append: applying it twice is not applying it once. -/
  nonIdem : Bool
  id : Option Nat
  table : Nat
  key : List Nat
  ts : Int
  cells : List Cell
  deriving DecidableEq, Repr

def encCell (c : Cell) : List Nat := varint c.col ++ lp c.value

def encCells : List Cell → List Nat
  | [] => []
  | c :: cs => encCell c ++ encCells cs

def decCells : Nat → List Nat → Option (List Cell × List Nat)
  | 0, r => some ([], r)
  | k + 1, xs =>
    match unvarint xs with
    | none => none
    | some (col, r1) =>
      match unlp r1 with
      | none => none
      | some (v, r2) =>
        match decCells k r2 with
        | none => none
        | some (cs, r3) => some (⟨col, v⟩ :: cs, r3)

/-- A run of cells decodes to the cells encoded, given their count. -/
theorem decCells_encCells (cs : List Cell) (r : List Nat) :
    decCells cs.length (encCells cs ++ r) = some (cs, r) := by
  induction cs with
  | nil => simp [decCells, encCells]
  | cons c cs ih =>
    simp [decCells, encCells, encCell, List.append_assoc, unvarint_varint, unlp_lp, ih]

def flagsOf (e : Entry) : Nat := (if e.nonIdem then 1 else 0) + (if e.id.isSome then 2 else 0)

def encId : Option Nat → List Nat
  | some i => varint i
  | none => []

def encBody (base : Int) (e : Entry) : List Nat :=
  flagsOf e :: (varint e.table ++ (encId e.id ++ (lp e.key ++
    (varint (zig (e.ts - base)) ++ (varint e.cells.length ++ encCells e.cells)))))

def decId (hasId : Bool) (xs : List Nat) : Option (Option Nat × List Nat) :=
  if hasId then (unvarint xs).map (fun p => (some p.1, p.2)) else some (none, xs)

def decBody (base : Int) : List Nat → Option Entry
  | [] => none
  | f :: r0 =>
    if f < 4 then
      match unvarint r0 with
      | none => none
      | some (table, r1) =>
        match decId (f / 2 % 2 == 1) r1 with
        | none => none
        | some (id, r2) =>
          match unlp r2 with
          | none => none
          | some (key, r3) =>
            match unvarint r3 with
            | none => none
            | some (z, r4) =>
              match unvarint r4 with
              | none => none
              | some (n, r5) =>
                match decCells n r5 with
                | some (cells, []) =>
                  some ⟨f % 2 == 1, id, table, key, unzig z + base, cells⟩
                | _ => none
    else none

/-- The optional id decodes as it was encoded, given the flag that says whether it is present. -/
theorem decId_encId (id : Option Nat) (r : List Nat) :
    decId (id.isSome) (encId id ++ r) = some (id, r) := by
  cases id <;> simp [decId, encId, unvarint_varint]

/-- **An entry body decodes to the entry it encodes.** -/
theorem decBody_encBody (base : Int) (e : Entry) : decBody base (encBody base e) = some e := by
  obtain ⟨ni, id, table, key, ts, cells⟩ := e
  have hf : flagsOf ⟨ni, id, table, key, ts, cells⟩ < 4 := by
    unfold flagsOf; split <;> split <;> simp
  have hid : (flagsOf ⟨ni, id, table, key, ts, cells⟩ / 2 % 2 == 1) = id.isSome := by
    unfold flagsOf; cases ni <;> cases id <;> simp
  have hni : (flagsOf ⟨ni, id, table, key, ts, cells⟩ % 2 == 1) = ni := by
    unfold flagsOf; cases ni <;> cases id <;> simp
  have hc := decCells_encCells cells []
  simp only [List.append_nil] at hc
  simp only [encBody, decBody, hf, ite_true, unvarint_varint, hid, decId_encId, unlp_lp, hc, hni,
    unzig_zig]
  simp

/-- The check word: the low byte of the checksum over the length and body. -/
def checkOf (crc : List Nat → Nat) (len : List Nat) (body : List Nat) : Nat := crc (len ++ body) % 256

def encEntry (crc : List Nat → Nat) (base : Int) (e : Entry) : List Nat :=
  let b := encBody base e
  varint b.length ++ (checkOf crc (varint b.length) b :: b)

/-- Decodes one entry, checking the boundary word. -/
def decEntry (crc : List Nat → Nat) (base : Int) (xs : List Nat) : Option (Entry × List Nat) :=
  match unvarint xs with
  | none => none
  | some (len, r) =>
    match r with
    | [] => none
    | c :: r2 =>
      if len ≤ r2.length ∧ c = checkOf crc (varint len) (r2.take len) then
        (decBody base (r2.take len)).map (fun e => (e, r2.drop len))
      else none

/-- **An entry decodes to itself and consumes exactly its own words.** -/
theorem decEntry_encEntry (crc : List Nat → Nat) (base : Int) (e : Entry) (r : List Nat) :
    decEntry crc base (encEntry crc base e ++ r) = some (e, r) := by
  simp [encEntry, decEntry, List.append_assoc, unvarint_varint, decBody_encBody]

def encEntries (crc : List Nat → Nat) (base : Int) : List Entry → List Nat
  | [] => []
  | e :: es => encEntry crc base e ++ encEntries crc base es

/-- Decodes entries until the region is used up. Fuel is the region's length: every entry
    consumes at least one word. -/
def decEntries (crc : List Nat → Nat) (base : Int) : Nat → List Nat → Option (List Entry)
  | _, [] => some []
  | 0, _ :: _ => none
  | k + 1, xs =>
    match decEntry crc base xs with
    | none => none
    | some (e, r) => (decEntries crc base k r).map (e :: ·)

/-- An encoded entry is never empty, so decoding a region always makes progress. -/
theorem encEntry_length_pos (crc : List Nat → Nat) (base : Int) (e : Entry) :
    0 < (encEntry crc base e).length := by
  simp [encEntry]
  omega

/-- A region of encoded entries decodes to those entries, given fuel at least its length. -/
theorem decEntries_encEntries (crc : List Nat → Nat) (base : Int) (es : List Entry) (k : Nat)
    (hk : (encEntries crc base es).length ≤ k) :
    decEntries crc base k (encEntries crc base es) = some es := by
  induction es generalizing k with
  | nil => cases k <;> simp [encEntries, decEntries]
  | cons e es ih =>
    have hpos := encEntry_length_pos crc base e
    cases k with
    | zero => simp only [encEntries, List.length_append] at hk; omega
    | succ k =>
      have hne : encEntries crc base (e :: es) ≠ [] := by
        intro h; simp [encEntries] at h; simp [h] at hpos
      have hk' : (encEntries crc base es).length ≤ k := by
        simp only [encEntries, List.length_append] at hk; omega
      obtain ⟨x, xs, hx⟩ := List.exists_cons_of_ne_nil hne
      rw [hx]
      simp only [decEntries]
      rw [← hx]
      simp [encEntries, decEntry_encEntry, ih k hk']

/-- **A varint decoder reads only its own words.** Whatever follows the varint, the decoder
    returns the same number and hands back the follower untouched. -/
theorem unvarint_split (xs : List Nat) (n : Nat) (r : List Nat) (h : unvarint xs = some (n, r)) :
    ∃ p, xs = p ++ r ∧ p ≠ [] ∧ ∀ r', unvarint (p ++ r') = some (n, r') := by
  induction xs generalizing n r with
  | nil => simp [unvarint] at h
  | cons b rest ih =>
    by_cases hb : b < 128
    · simp [unvarint, hb] at h
      obtain ⟨rfl, rfl⟩ := h
      exact ⟨[b], rfl, by simp, fun r' => by simp [unvarint, hb]⟩
    · simp only [unvarint, hb, ite_false] at h
      split at h
      · rename_i n' r'' hr
        simp at h
        obtain ⟨rfl, rfl⟩ := h
        obtain ⟨p, hp, _, hall⟩ := ih n' r'' hr
        refine ⟨b :: p, by simp [hp], by simp, fun r' => ?_⟩
        simp [unvarint, hb, hall r']
      · simp at h

/-! ## Sections and frames

A section body opens with the frame kind (`LOG`), the section's ordinal and segment id, the
timestamp base and the length of the entry region; then the entries; then the trailer listing
the table names the entries index. A frame is the sync word, the body length, the checksum of
the body, and the body.
-/

def syncWord : Nat := 0x464E4601
def kindLog : Nat := 3

structure Section where
  seg : Nat
  ord : Nat
  base : Int
  tables : List (List Nat)
  entries : List Entry
  deriving DecidableEq, Repr

def encTables : List (List Nat) → List Nat
  | [] => []
  | t :: ts => lp t ++ encTables ts

def decTables : Nat → List Nat → Option (List (List Nat) × List Nat)
  | 0, r => some ([], r)
  | k + 1, xs =>
    match unlp xs with
    | none => none
    | some (t, r) =>
      match decTables k r with
      | none => none
      | some (ts, r2) => some (t :: ts, r2)

/-- The trailer's table names decode as encoded, given their count. -/
theorem decTables_encTables (ts : List (List Nat)) (r : List Nat) :
    decTables ts.length (encTables ts ++ r) = some (ts, r) := by
  induction ts with
  | nil => simp [decTables, encTables]
  | cons t ts ih => simp [decTables, encTables, List.append_assoc, unlp_lp, ih]

def encSection (crc : List Nat → Nat) (s : Section) : List Nat :=
  let es := encEntries crc s.base s.entries
  kindLog :: (varint s.ord ++ (varint s.seg ++ (varint (zig s.base) ++ (varint es.length ++
    (es ++ (varint s.tables.length ++ encTables s.tables))))))

def decSection (crc : List Nat → Nat) (seg : Nat) : List Nat → Option Section
  | [] => none
  | k :: r0 =>
    if k = kindLog then
      match unvarint r0 with
      | none => none
      | some (ord, r1) =>
        match unvarint r1 with
        | none => none
        | some (sg, r2) =>
          if sg = seg then
            match unvarint r2 with
            | none => none
            | some (z, r3) =>
              match unvarint r3 with
              | none => none
              | some (len, r4) =>
                if len ≤ r4.length then
                  match decEntries crc (unzig z) len (r4.take len) with
                  | none => none
                  | some es =>
                    match unvarint (r4.drop len) with
                    | none => none
                    | some (nt, r5) =>
                      match decTables nt r5 with
                      | some (ts, []) => some ⟨sg, ord, unzig z, ts, es⟩
                      | _ => none
                else none
          else none
    else none

/-- **A section body decodes to the section it encodes**, when it names this segment. -/
theorem decSection_encSection (crc : List Nat → Nat) (s : Section) (seg : Nat) (h : s.seg = seg) :
    decSection crc seg (encSection crc s) = some s := by
  obtain ⟨sg, ord, base, tables, entries⟩ := s
  simp only at h
  subst h
  have he := decEntries_encEntries crc base entries (encEntries crc base entries).length (Nat.le_refl _)
  have ht := decTables_encTables tables []
  simp only [List.append_nil] at ht
  simp [encSection, decSection, unvarint_varint, unzig_zig, he, ht]

/-- A section whose head names another segment is refused. -/
theorem decSection_refuses_foreign_segment (crc : List Nat → Nat) (s : Section) (seg : Nat)
    (h : s.seg ≠ seg) : decSection crc seg (encSection crc s) = none := by
  simp [encSection, decSection, unvarint_varint, h]

def encFrame (crc : List Nat → Nat) (s : Section) : List Nat :=
  let b := encSection crc s
  syncWord :: (varint b.length ++ (crc b :: b))

/-- Reads one frame at the front of the stream and returns it with what follows. A frame is
    accepted only when its length fits, its checksum matches the body, and the body decodes as
    a section of this segment. -/
def decFrame (crc : List Nat → Nat) (seg : Nat) : List Nat → Option (Section × List Nat)
  | [] => none
  | w :: ws =>
    if w = syncWord then
      match unvarint ws with
      | none => none
      | some (len, r) =>
        match r with
        | [] => none
        | c :: r2 =>
          if len ≤ r2.length ∧ c = crc (r2.take len) then
            (decSection crc seg (r2.take len)).map (fun s => (s, r2.drop len))
          else none
    else none

/-- **A frame of this segment decodes to its section** and hands back exactly what follows it. -/
theorem decFrame_encFrame (crc : List Nat → Nat) (s : Section) (seg : Nat) (h : s.seg = seg)
    (r : List Nat) : decFrame crc seg (encFrame crc s ++ r) = some (s, r) := by
  simp [encFrame, decFrame, List.append_assoc, unvarint_varint, decSection_encSection crc s seg h]

/-- **What it means for words to be a verified frame of this segment.** The words are the sync
    word, a length header, a checksum and a body; the header decodes to the body's length
    whatever follows it; the checksum is the checksum of the body; and the body decodes as a
    section of this segment. -/
def Verified (crc : List Nat → Nat) (seg : Nat) (bs : List Nat) (s : Section) : Prop :=
  ∃ hdr c body, bs = syncWord :: (hdr ++ (c :: body))
    ∧ (∀ r', unvarint (hdr ++ r') = some (body.length, r'))
    ∧ c = crc body
    ∧ decSection crc seg body = some s

/-- **The frame reader is sound.** Whatever it accepts is a verified frame of this segment
    sitting at the front of the stream, followed by exactly what it hands back. -/
theorem decFrame_sound (crc : List Nat → Nat) (seg : Nat) (xs : List Nat) (s : Section)
    (rest : List Nat) (h : decFrame crc seg xs = some (s, rest)) :
    ∃ fb, xs = fb ++ rest ∧ fb ≠ [] ∧ Verified crc seg fb s := by
  match xs, h with
  | w :: ws, h =>
    simp only [decFrame] at h
    split at h
    · rename_i hw
      split at h
      · simp at h
      · rename_i len r hr
        split at h
        · simp at h
        · rename_i c r2
          split at h
          · rename_i hok
            cases hs : decSection crc seg (r2.take len) with
            | none => simp [hs] at h
            | some s' =>
              simp [hs] at h
              obtain ⟨rfl, rfl⟩ := h
              obtain ⟨p, hp, _, hall⟩ := unvarint_split ws len (c :: r2) hr
              have hlen : (r2.take len).length = len := by simp; omega
              refine ⟨syncWord :: (p ++ c :: r2.take len), ?_, by simp, ?_⟩
              · rw [hw, hp]
                conv => lhs; rw [← List.take_append_drop len r2]
                simp
              · exact ⟨p, c, r2.take len, rfl, by rw [hlen]; exact hall, hok.2, hs⟩
          · simp at h
    · simp at h

/-- What the frame reader hands back is shorter than its input, so the scan terminates. -/
theorem decFrame_shorter (crc : List Nat → Nat) (seg : Nat) (xs : List Nat) (s : Section)
    (rest : List Nat) (h : decFrame crc seg xs = some (s, rest)) :
    rest.length < xs.length := by
  obtain ⟨fb, hx, hne, _⟩ := decFrame_sound crc seg xs s rest h
  subst hx
  have : 0 < fb.length := List.length_pos_iff.mpr hne
  simp; omega

/-- Taking the front of `fb ++ rest` by the difference in lengths gives back `fb`. -/
theorem take_front (fb rest : List Nat) :
    (fb ++ rest).take ((fb ++ rest).length - rest.length) = fb := by
  have : (fb ++ rest).length - rest.length = fb.length := by simp
  rw [this]
  simp

/-! ## Replay's scan: apply verified frames, quarantine everything else

The scan walks the stream. Where a verified frame starts, it takes the frame; anywhere else it
moves one word into quarantine and tries again at the next word. That is the resync: after
damage, the next sync word that begins a verified frame restarts replay.
-/

inductive Piece where
  | frame (s : Section) (bytes : List Nat)
  | junk (w : Nat)
  deriving DecidableEq, Repr

def Piece.bytes : Piece → List Nat
  | .frame _ bs => bs
  | .junk w => [w]

def scan (crc : List Nat → Nat) (seg : Nat) (xs : List Nat) : List Piece :=
  match xs with
  | [] => []
  | w :: ws =>
    match _h : decFrame crc seg (w :: ws) with
    | some (s, rest) =>
      .frame s ((w :: ws).take ((w :: ws).length - rest.length)) :: scan crc seg rest
    | none => .junk w :: scan crc seg ws
termination_by xs.length
decreasing_by
  · exact decFrame_shorter crc seg _ s rest _h
  · simp

/-- The scan of an empty stream is empty. -/
theorem scan_nil (crc : List Nat → Nat) (seg : Nat) : scan crc seg [] = [] := by
  simp [scan]

/-- Where a verified frame starts, the scan takes it and continues after it. -/
theorem scan_of_some (crc : List Nat → Nat) (seg : Nat) (xs : List Nat) (s : Section)
    (rest : List Nat) (h : decFrame crc seg xs = some (s, rest)) :
    scan crc seg xs = .frame s (xs.take (xs.length - rest.length)) :: scan crc seg rest := by
  match xs, h with
  | w :: ws, h =>
    rw [scan.eq_def]
    simp only
    split
    · rename_i s' rest' h'
      rw [h] at h'
      simp at h'
      obtain ⟨rfl, rfl⟩ := h'
      rfl
    · rename_i h'
      rw [h] at h'
      simp at h'

/-- Where no verified frame starts, the scan quarantines one word and continues at the next. -/
theorem scan_of_none (crc : List Nat → Nat) (seg : Nat) (w : Nat) (ws : List Nat)
    (h : decFrame crc seg (w :: ws) = none) :
    scan crc seg (w :: ws) = .junk w :: scan crc seg ws := by
  rw [scan.eq_def]
  simp only
  split
  · rename_i s' rest' h'
    rw [h] at h'
    simp at h'
  · rfl

/-- The sections replay applies: the frames of the scan, in order. -/
def applied (ps : List Piece) : List Section :=
  ps.filterMap fun | .frame s _ => some s | .junk _ => none

/-- The quarantined words, in order. -/
def quarantined (ps : List Piece) : List Nat :=
  ps.flatMap fun | .frame _ _ => [] | .junk w => [w]

/-- **Nothing is lost.** Concatenating the scan's pieces gives back the input, word for word,
    in order: every word is in an applied frame or in quarantine. Quarantine copies; it never
    drops (decision D3, FMEA row CF-6). -/
theorem scan_preserves_bytes (crc : List Nat → Nat) (seg : Nat) (xs : List Nat) :
    (scan crc seg xs).flatMap Piece.bytes = xs := by
  match xs with
  | [] => simp [scan_nil]
  | w :: ws =>
    cases h : decFrame crc seg (w :: ws) with
    | some p =>
      obtain ⟨s, rest⟩ := p
      have hlt := decFrame_shorter crc seg (w :: ws) s rest h
      obtain ⟨fb, hx, _, _⟩ := decFrame_sound crc seg (w :: ws) s rest h
      rw [scan_of_some crc seg (w :: ws) s rest h]
      simp only [List.flatMap_cons, Piece.bytes]
      rw [scan_preserves_bytes crc seg rest, hx, take_front]
    | none =>
      rw [scan_of_none crc seg w ws h]
      simp [Piece.bytes, scan_preserves_bytes crc seg ws]
termination_by xs.length
decreasing_by all_goals simp_all

/-- **Replay applies only verified frames.** Every frame the scan yields is a verified frame of
    this segment: its checksum matches and its head names this segment. -/
theorem scan_sound (crc : List Nat → Nat) (seg : Nat) (xs : List Nat) (s : Section)
    (bs : List Nat) (hm : Piece.frame s bs ∈ scan crc seg xs) : Verified crc seg bs s := by
  match xs with
  | [] => simp [scan_nil] at hm
  | w :: ws =>
    cases h : decFrame crc seg (w :: ws) with
    | some p =>
      obtain ⟨s', rest⟩ := p
      have hlt := decFrame_shorter crc seg (w :: ws) s' rest h
      rw [scan_of_some crc seg (w :: ws) s' rest h] at hm
      simp only [List.mem_cons, Piece.frame.injEq] at hm
      rcases hm with ⟨rfl, rfl⟩ | hm
      · obtain ⟨fb, hx, _, hv⟩ := decFrame_sound crc seg (w :: ws) s rest h
        rw [hx, take_front]
        exact hv
      · exact scan_sound crc seg rest s bs hm
    | none =>
      rw [scan_of_none crc seg w ws h] at hm
      simp only [List.mem_cons, reduceCtorEq, false_or] at hm
      exact scan_sound crc seg ws s bs hm
termination_by xs.length
decreasing_by all_goals simp_all

/-- **An undamaged log replays every section, in order, and quarantines nothing.** -/
theorem scan_encoded (crc : List Nat → Nat) (seg : Nat) (secs : List Section)
    (hseg : ∀ s ∈ secs, s.seg = seg) (r : List Nat) :
    scan crc seg ((secs.flatMap (encFrame crc)) ++ r)
      = secs.map (fun s => Piece.frame s (encFrame crc s)) ++ scan crc seg r := by
  induction secs with
  | nil => simp
  | cons s secs ih =>
    have hs : s.seg = seg := hseg s (by simp)
    have ih' := ih (fun t ht => hseg t (by simp [ht]))
    have hd := decFrame_encFrame crc s seg hs (secs.flatMap (encFrame crc) ++ r)
    simp only [List.flatMap_cons, List.append_assoc, List.map_cons, List.cons_append]
    rw [scan_of_some crc seg _ s _ hd, take_front, ih']

/-- **A damaged region costs only itself.** If no suffix of the damaged words, followed by the
    rest of the log, reads as a verified frame, then the scan quarantines exactly the damaged
    words and resumes at the first word after them. The hypothesis is the checksum-collision
    case: damaged words that happen to form a frame with a matching checksum and this segment's
    id. With a real CRC32C it is a probability, not a certainty, and the theorem states it as
    the assumption it is. -/
theorem scan_skips_damage (crc : List Nat → Nat) (seg : Nat) (junk ys : List Nat)
    (hno : ∀ j, j ≠ [] → j <:+ junk → decFrame crc seg (j ++ ys) = none) :
    scan crc seg (junk ++ ys) = junk.map Piece.junk ++ scan crc seg ys := by
  induction junk with
  | nil => simp
  | cons a js ih =>
    have hnone : decFrame crc seg (a :: (js ++ ys)) = none := by
      have := hno (a :: js) (by simp) (List.suffix_refl _)
      simpa using this
    have ih' := ih (fun j hj hs => hno j hj (hs.trans (List.suffix_cons a js)))
    simp only [List.cons_append, List.map_cons]
    rw [scan_of_none crc seg a _ hnone, ih']

/-- The applied sections of two runs of pieces are the applied sections of each, in order. -/
theorem applied_append (a b : List Piece) : applied (a ++ b) = applied a ++ applied b := by
  simp [applied, List.filterMap_append]

/-- A run of frame pieces applies exactly its sections. -/
theorem applied_frames (secs : List Section) (f : Section → List Nat) :
    applied (secs.map fun s => Piece.frame s (f s)) = secs := by
  induction secs with
  | nil => simp [applied]
  | cons s secs ih => simpa [applied] using ih

/-- A run of quarantined words applies nothing. -/
theorem applied_junk (js : List Nat) : applied (js.map Piece.junk) = [] := by
  induction js with
  | nil => simp [applied]
  | cons a js ih => simp [applied]

/-- The quarantined words of two runs of pieces are those of each, in order. -/
theorem quarantined_append (a b : List Piece) :
    quarantined (a ++ b) = quarantined a ++ quarantined b := by
  simp [quarantined, List.flatMap_append]

/-- A run of frame pieces quarantines nothing. -/
theorem quarantined_frames (secs : List Section) (f : Section → List Nat) :
    quarantined (secs.map fun s => Piece.frame s (f s)) = [] := by
  induction secs with
  | nil => simp [quarantined]
  | cons s secs ih => simp [quarantined]

/-- A run of quarantined words quarantines exactly those words. -/
theorem quarantined_junk (js : List Nat) : quarantined (js.map Piece.junk) = js := by
  induction js with
  | nil => simp [quarantined]
  | cons a js ih => simpa [quarantined] using ih

/-- **Resync recovers every section after the damage.** A log of good sections, a damaged
    region, and more good sections replays both runs of good sections and quarantines exactly
    the damaged words, under the collision hypothesis of `scan_skips_damage`. Stopping at the
    damage, as the legacy reader does, would lose `post`. -/
theorem resync_recovers_later_sections (crc : List Nat → Nat) (seg : Nat)
    (pre post : List Section) (junk : List Nat)
    (hpre : ∀ s ∈ pre, s.seg = seg) (hpost : ∀ s ∈ post, s.seg = seg)
    (hno : ∀ j, j ≠ [] → j <:+ junk →
      decFrame crc seg (j ++ post.flatMap (encFrame crc)) = none) :
    applied (scan crc seg (pre.flatMap (encFrame crc) ++ (junk ++ post.flatMap (encFrame crc))))
        = pre ++ post
      ∧ quarantined
          (scan crc seg (pre.flatMap (encFrame crc) ++ (junk ++ post.flatMap (encFrame crc))))
        = junk := by
  have hp := scan_encoded crc seg post hpost []
  simp only [List.append_nil, scan_nil] at hp
  rw [scan_encoded crc seg pre hpre, scan_skips_damage crc seg junk _ hno, hp]
  refine ⟨?_, ?_⟩
  · simp [applied_append, applied_frames, applied_junk]
  · simp [quarantined_append, quarantined_frames, quarantined_junk]

/-- **Damage holding no sync word is skipped exactly, with no hypothesis left.** The collision
    hypothesis of `resync_recovers_later_sections` is met outright when no damaged word is the
    sync word, because no frame can start inside the damage. So the theorem is not vacuous: the
    common case of a torn or zeroed region discharges it. -/
theorem resync_when_damage_has_no_sync_word (crc : List Nat → Nat) (seg : Nat)
    (pre post : List Section) (junk : List Nat)
    (hpre : ∀ s ∈ pre, s.seg = seg) (hpost : ∀ s ∈ post, s.seg = seg)
    (hclean : ∀ w ∈ junk, w ≠ syncWord) :
    applied (scan crc seg (pre.flatMap (encFrame crc) ++ (junk ++ post.flatMap (encFrame crc))))
        = pre ++ post
      ∧ quarantined
          (scan crc seg (pre.flatMap (encFrame crc) ++ (junk ++ post.flatMap (encFrame crc))))
        = junk := by
  apply resync_recovers_later_sections crc seg pre post junk hpre hpost
  intro j hj hs
  obtain ⟨w, ws, rfl⟩ := List.exists_cons_of_ne_nil hj
  have hw : w ∈ junk := hs.subset (List.mem_cons_self ..)
  simp [decFrame, hclean w hw]

/-! ## Idempotent replay

Replay may run twice over the same sections: a crash during replay restarts it. A cell write
lands by last-write-wins on (timestamp, value), so applying it again changes nothing. A counter
increment is not idempotent, so replay records its id and skips an id it has seen. The encoder
refuses a non-idempotent entry without an id (decision D2), which is the hypothesis below.
-/

/-- The operations replay applies, read from decoded entries. -/
inductive Op where
  | put (k : Nat) (ts : Nat) (v : Nat)
  | inc (k : Nat) (id : Option Nat)
  deriving DecidableEq, Repr

/-- Replay state: per key the winning (timestamp, value) of cell writes, per key a counter,
    and the ids of increments already applied. -/
structure St where
  cell : Nat → Option (Nat × Nat)
  ctr : Nat → Nat
  seen : List Nat

/-- Last-write-wins: the later timestamp wins, and a tie goes to the larger value, so the
    winner never depends on the order writes arrive in. -/
def lww (a : Option (Nat × Nat)) (b : Nat × Nat) : Nat × Nat :=
  match a with
  | none => b
  | some a => if a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 < b.2) then b else a

def Op.apply (s : St) : Op → St
  | .put k ts v => { s with cell := fun j => if j = k then some (lww (s.cell k) (ts, v)) else s.cell j }
  | .inc k none => { s with ctr := fun j => if j = k then s.ctr j + 1 else s.ctr j }
  | .inc k (some i) =>
    if i ∈ s.seen then s
    else { s with ctr := fun j => if j = k then s.ctr j + 1 else s.ctr j, seen := i :: s.seen }

def replayOps (s : St) : List Op → St
  | [] => s
  | o :: os => replayOps (o.apply s) os

/-- Every non-idempotent operation carries an id. -/
def Op.wellFormed : Op → Bool
  | .put _ _ _ => true
  | .inc _ id => id.isSome

/-- `b` is already accounted for in `s`: the cell's winner is at least `b`, or the increment's
    id is recorded. -/
def Covered (s : St) : Op → Prop
  | .put k ts v => ∃ w, s.cell k = some w ∧ lww (some w) (ts, v) = w
  | .inc _ id => ∃ i, id = some i ∧ i ∈ s.seen

/-- Merging the same write into a cell twice gives the result of merging it once. -/
theorem lww_absorbs (w b : Nat × Nat) : lww (some (lww (some w) b)) b = lww (some w) b := by
  obtain ⟨w1, w2⟩ := w; obtain ⟨b1, b2⟩ := b
  simp only [lww]
  split <;> (try split) <;> simp_all <;> omega

/-- A write a cell already absorbs stays absorbed after any other write is merged in. -/
theorem lww_assoc_absorb (w x b : Nat × Nat) (h : lww (some w) b = w) :
    lww (some (lww (some w) x)) b = lww (some w) x := by
  obtain ⟨w1, w2⟩ := w; obtain ⟨x1, x2⟩ := x; obtain ⟨b1, b2⟩ := b
  simp only [lww] at *
  split at h <;> (try split) <;> (try split) <;> simp_all <;> omega

/-- Applying any operation keeps everything already covered, covered. -/
theorem covered_stable (s : St) (o b : Op) (h : Covered s b) : Covered (o.apply s) b := by
  cases b with
  | put k ts v =>
    obtain ⟨w, hw, hl⟩ := h
    cases o with
    | put k' ts' v' =>
      by_cases hk : k = k'
      · subst hk
        refine ⟨lww (s.cell k) (ts', v'), by simp [Op.apply], ?_⟩
        rw [hw]
        exact lww_assoc_absorb w (ts', v') (ts, v) hl
      · exact ⟨w, by simp [Op.apply, hk, hw], hl⟩
    | inc k' id =>
      cases id with
      | none => exact ⟨w, by simp [Op.apply, hw], hl⟩
      | some i =>
        simp only [Op.apply]
        split
        · exact ⟨w, hw, hl⟩
        · exact ⟨w, by simp [hw], hl⟩
  | inc k id =>
    obtain ⟨i, rfl, hi⟩ := h
    cases o with
    | put k' ts' v' => exact ⟨i, rfl, by simpa [Op.apply] using hi⟩
    | inc k' id' =>
      cases id' with
      | none => exact ⟨i, rfl, by simpa [Op.apply] using hi⟩
      | some j =>
        simp only [Op.apply]
        split
        · exact ⟨i, rfl, hi⟩
        · exact ⟨i, rfl, by simp [hi]⟩

/-- A covered operation changes nothing. -/
theorem covered_noop (s : St) (o : Op) (h : Covered s o) : o.apply s = s := by
  cases o with
  | put k ts v =>
    obtain ⟨w, hw, hl⟩ := h
    simp only [Op.apply, hw, hl]
    congr 1
    funext j
    by_cases hj : j = k
    · subst hj; simp [hw]
    · simp [hj]
  | inc k id =>
    obtain ⟨i, rfl, hi⟩ := h
    simp [Op.apply, hi]

/-- A well-formed operation is covered once it has been applied. -/
theorem applied_is_covered (s : St) (o : Op) (hw : o.wellFormed = true) : Covered (o.apply s) o := by
  cases o with
  | put k ts v =>
    refine ⟨lww (s.cell k) (ts, v), by simp [Op.apply], ?_⟩
    cases hc : s.cell k with
    | none => simp [lww]
    | some w => exact lww_absorbs w (ts, v)
  | inc k id =>
    cases id with
    | none => simp [Op.wellFormed] at hw
    | some i =>
      refine ⟨i, rfl, ?_⟩
      simp only [Op.apply]
      split
      · assumption
      · simp

/-- Replay never uncovers an operation: what is accounted for stays accounted for. -/
theorem replay_keeps_covered (s : St) (os : List Op) (b : Op) (h : Covered s b) :
    Covered (replayOps s os) b := by
  induction os generalizing s with
  | nil => exact h
  | cons o os ih => exact ih (o.apply s) (covered_stable s o b h)

/-- After replaying well-formed operations, every one of them is accounted for. -/
theorem replay_covers_all (s : St) (os : List Op) (hw : ∀ o ∈ os, o.wellFormed = true) :
    ∀ o ∈ os, Covered (replayOps s os) o := by
  induction os generalizing s with
  | nil => simp
  | cons o os ih =>
    intro b hb
    simp only [List.mem_cons] at hb
    rcases hb with rfl | hb
    · exact replay_keeps_covered _ os b (applied_is_covered s b (hw b (by simp)))
    · exact ih (o.apply s) (fun x hx => hw x (by simp [hx])) b hb

/-- Replaying operations that are all already accounted for leaves the state unchanged. -/
theorem replay_of_covered (s : St) (os : List Op) (h : ∀ o ∈ os, Covered s o) :
    replayOps s os = s := by
  induction os with
  | nil => rfl
  | cons o os ih =>
    simp only [replayOps]
    rw [covered_noop s o (h o (by simp))]
    exact ih (fun x hx => h x (by simp [hx]))

/-- **Replay is idempotent.** Replaying the same operations a second time, from the state the
    first replay left, changes nothing — provided every non-idempotent operation carries an id,
    which the encoder enforces (D2). This closes the obligation `Recovery.lean` records red for
    the legacy log, whose zero ids are never deduplicated. -/
theorem replay_is_idempotent (s : St) (os : List Op) (hw : ∀ o ∈ os, o.wellFormed = true) :
    replayOps (replayOps s os) os = replayOps s os :=
  replay_of_covered _ os (replay_covers_all s os hw)

/-- **Without the id, a replayed increment counts twice.** The hypothesis of
    `replay_is_idempotent` is needed: one increment with no id, replayed twice, moves the
    counter by two. -/
theorem replay_without_id_double_counts :
    (replayOps (replayOps ⟨fun _ => none, fun _ => 0, []⟩ [.inc 0 none]) [.inc 0 none]).ctr 0 = 2 := by
  simp [replayOps, Op.apply]

/-! ## The flush link: the checksum is taken after every entry is encoded

Writers claim slots in the section concurrently and encode into them. The flusher computes the
section checksum and writes the frame. The model represents a slot still being encoded as
`none`. A flush that waits until every slot is filled writes a frame that verifies; a flush
that checksums early can write a frame that does not (FMEA row CF-1).
-/

/-- The frame a flush writes, if every slot is complete; otherwise it must not flush. -/
def flushFrame (crc : List Nat → Nat) (seg ord : Nat) (base : Int) (tables : List (List Nat))
    (slots : List (Option Entry)) : Option (List Nat) :=
  if slots.all Option.isSome then
    some (encFrame crc ⟨seg, ord, base, tables, slots.filterMap id⟩)
  else none

/-- **A flush that waits for every writer writes a frame that verifies.** Replay applies it,
    with every entry the writers encoded. -/
theorem flushed_frame_replays (crc : List Nat → Nat) (seg ord : Nat) (base : Int)
    (tables : List (List Nat)) (slots : List (Option Entry)) (bs : List Nat)
    (h : flushFrame crc seg ord base tables slots = some bs) (r : List Nat) :
    decFrame crc seg (bs ++ r) = some (⟨seg, ord, base, tables, slots.filterMap id⟩, r) := by
  unfold flushFrame at h
  split at h
  · simp at h
    subst h
    exact decFrame_encFrame crc _ seg rfl r
  · simp at h

/-- A slot read before its writer finished: the flusher sees zeros where the entry will be. -/
def earlyBody (crc : List Nat → Nat) (base : Int) (e : Entry) : List Nat :=
  (encEntry crc base e).map (fun _ => 0)

/-- **A checksum taken before a writer finished can disagree with the bytes that reach the
    disk.** With the checksum "sum of the words", the frame checksummed over a zeroed slot
    carries a checksum that does not match the body once the writer fills the slot, so replay
    rejects a section of acknowledged writes. This is why the flusher must wait (CF-1). -/
theorem early_checksum_can_reject :
    let crc := fun (xs : List Nat) => xs.foldl (· + ·) 0
    let e : Entry := ⟨false, none, 0, [1], 0, []⟩
    crc (earlyBody crc 0 e) ≠ crc (encEntry crc 0 e) := by
  simp [earlyBody, encEntry, encBody, flagsOf, encId, lp, varint, zig, encCells, checkOf]

/-! ## Structured mutation ids and the per-section prefix dictionary (decision D8)

A mutation id is 128 bits, written as bytes 0..16 in big-endian order. A *structured* id is an
RFC 9562 UUIDv8:
- the high 64 bits (bytes 0..8) carry a 60-bit per-process random prefix around the version
  nibble 8;
- the low 64 bits (bytes 8..16) carry the variant `0b10` above a 62-bit counter.

Every other id is *foreign* (a UUIDv4 from an older build, a test constant).

Each segment keeps a registry of prefix records `(index, prefix, base)`. An entry whose id is
structured and whose prefix is registered stores the record's index and the zigzag delta of its
counter field from the record's base; every other id is stored whole. A section's trailer lists
the records its entries used. The theorems below say that whatever the encoder picks, the
reader gets back the exact 128 bits, against any trailer that lists the record used, and that
distinct (prefix, counter) pairs give distinct ids, so a generator that never repeats a pair
never repeats an id.
-/

/-- `2^64`: one half of an id. -/
def half : Nat := 2 ^ 64

/-- The high half of an id (bytes 0..8): the prefix field. -/
def idHi (id : Nat) : Nat := id / half

/-- The low half of an id (bytes 8..16): the counter field, variant bits included. -/
def idLo (id : Nat) : Nat := id % half

/-- The UUIDv8 shape: version nibble 8 in the high nibble of byte 6 (bits 12..15 of the high
    half) and variant `0b10` in the top two bits of the low half. -/
def structured (id : Nat) : Bool :=
  idHi id / 2 ^ 12 % 16 == 8 && idLo id / 2 ^ 62 == 2

/-- The id a generator issues for a 60-bit prefix and a 62-bit counter: the prefix's high 48
    bits, the version nibble, the prefix's low 12 bits; then the variant and the counter. -/
def mkId (p c : Nat) : Nat :=
  ((p / 2 ^ 12) * 2 ^ 16 + 8 * 2 ^ 12 + p % 2 ^ 12) * half + (2 * 2 ^ 62 + c)

/-- One record of a segment's prefix registry, listed in a section's trailer. -/
structure PrefixRec where
  idx : Nat
  pfx : Nat
  base : Nat
  deriving DecidableEq, Repr

/-- How an entry carries its id. -/
inductive IdRef where
  | inline (id : Nat)
  | dict (idx : Nat) (delta : Int)
  deriving DecidableEq, Repr

/-- The registry record the encoder uses for `id`, if any: only a structured id whose prefix is
    registered goes through the dictionary. -/
def usedRec (reg : List PrefixRec) (id : Nat) : Option PrefixRec :=
  if structured id then reg.find? (·.pfx == idHi id) else none

def encIdRef (reg : List PrefixRec) (id : Nat) : IdRef :=
  match usedRec reg id with
  | some r => .dict r.idx ((idLo id : Int) - r.base)
  | none => .inline id

/-- Resolves an id against a section trailer. A delta that lands outside the low half is
    refused, never wrapped. -/
def resolveId (t : List PrefixRec) : IdRef → Option Nat
  | .inline id => some id
  | .dict i delta =>
    match t.find? (·.idx == i) with
    | none => none
    | some r =>
      let lo := (r.base : Int) + delta
      if 0 ≤ lo ∧ lo < half then some (r.pfx * half + lo.toNat) else none

/-- In a trailer whose indices are distinct, looking a record up by its index finds it. -/
theorem find_idx_of_mem (t : List PrefixRec) (r : PrefixRec)
    (hn : (t.map (·.idx)).Nodup) (hr : r ∈ t) : t.find? (·.idx == r.idx) = some r := by
  induction t with
  | nil => simp at hr
  | cons a t ih =>
    simp only [List.map_cons, List.nodup_cons, List.mem_map] at hn
    obtain ⟨hna, hnt⟩ := hn
    simp only [List.mem_cons] at hr
    rcases hr with rfl | hr
    · simp
    · have hne : a.idx ≠ r.idx := fun h => hna ⟨r, hr, h.symm⟩
      simp [hne, ih hnt hr]

/-- A foreign id is always stored whole. -/
theorem encIdRef_foreign (reg : List PrefixRec) (id : Nat) (h : structured id = false) :
    encIdRef reg id = .inline id := by
  simp [encIdRef, usedRec, h]

/-- An id whose prefix the registry does not hold (a full registry, a new coordinator) is
    stored whole: the fallback never drops the id. -/
theorem encIdRef_unregistered (reg : List PrefixRec) (id : Nat)
    (h : reg.find? (·.pfx == idHi id) = none) : encIdRef reg id = .inline id := by
  have hu : usedRec reg id = none := by
    unfold usedRec
    split
    · exact h
    · rfl
  simp [encIdRef, hu]

/-- **Dictionary resolution.** Whatever form the encoder picks, the reader gets the original id
    back from any trailer whose indices are distinct and which lists the record the entry used.
    So a section is self-contained: it needs no other section's dictionary (D6, D8). -/
theorem resolve_encode (reg t : List PrefixRec) (id : Nat)
    (hn : (t.map (·.idx)).Nodup) (hlist : ∀ r, usedRec reg id = some r → r ∈ t) :
    resolveId t (encIdRef reg id) = some id := by
  unfold encIdRef
  split
  · rename_i r hr
    have hmem := hlist r hr
    have hp : r.pfx = idHi id := by
      unfold usedRec at hr
      split at hr
      · have := List.find?_some hr
        simpa using this
      · simp at hr
    have hhalf : 0 < half := Nat.two_pow_pos 64
    have hlo : idLo id < half := Nat.mod_lt _ hhalf
    have h1 : (r.base : Int) + ((idLo id : Int) - r.base) = (idLo id : Int) := by omega
    have h2 : (0 : Int) ≤ (idLo id : Int) ∧ (idLo id : Int) < (half : Int) :=
      ⟨Int.natCast_nonneg _, Int.ofNat_lt.mpr hlo⟩
    have hid : idHi id * half + idLo id = id := by
      unfold idHi idLo
      rw [Nat.mul_comm]
      exact Nat.div_add_mod id half
    simp only [resolveId, find_idx_of_mem t r hn hmem]
    rw [h1]
    simp only [h2, and_self, ↓reduceIte, Int.toNat_natCast, hp, hid]
  · rfl

/-- **The dictionary path costs nothing in information:** an encoded id never resolves to a
    different id, from any trailer at all. A trailer missing the record is refused, not
    misread. -/
theorem resolve_never_misreads (reg t : List PrefixRec) (id : Nat)
    (hn : (t.map (·.idx)).Nodup) (hlist : ∀ r, usedRec reg id = some r → r ∈ t) (x : Nat)
    (h : resolveId t (encIdRef reg id) = some x) : x = id := by
  rw [resolve_encode reg t id hn hlist] at h
  exact (Option.some.inj h).symm

/-- The id layout's halves, for a 60-bit prefix and a 62-bit counter. -/
theorem mkId_halves (p c : Nat) (_hp : p < 2 ^ 60) (hc : c < 2 ^ 62) :
    idHi (mkId p c) = (p / 2 ^ 12) * 2 ^ 16 + 8 * 2 ^ 12 + p % 2 ^ 12 ∧
    idLo (mkId p c) = 2 * 2 ^ 62 + c := by
  have hlo : 2 * 2 ^ 62 + c < half := by unfold half; omega
  unfold idHi idLo mkId
  constructor
  · rw [Nat.add_comm, Nat.add_mul_div_right _ _ (by unfold half; omega),
      Nat.div_eq_of_lt hlo, Nat.zero_add]
  · rw [Nat.add_comm, Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hlo]

/-- **Every generated id is structured**, so it takes the dictionary path when its prefix is
    registered. -/
theorem mkId_structured (p c : Nat) (hp : p < 2 ^ 60) (hc : c < 2 ^ 62) :
    structured (mkId p c) = true := by
  obtain ⟨hh, hl⟩ := mkId_halves p c hp hc
  simp only [structured, hh, hl, Bool.and_eq_true, beq_iff_eq]
  omega

/-- **Distinct (prefix, counter) pairs give distinct ids.** A generator that never repeats a
    pair (one atomic counter, a fresh prefix instead of a wrap) never repeats an id: the hard
    invariant of D8, reduced to the generator's state. -/
theorem mkId_injective (p c p' c' : Nat) (hp : p < 2 ^ 60) (hc : c < 2 ^ 62)
    (hp' : p' < 2 ^ 60) (hc' : c' < 2 ^ 62) (h : mkId p c = mkId p' c') : p = p' ∧ c = c' := by
  obtain ⟨hh, hl⟩ := mkId_halves p c hp hc
  obtain ⟨hh', hl'⟩ := mkId_halves p' c' hp' hc'
  rw [h] at hh hl
  rw [hh] at hh'
  rw [hl] at hl'
  omega

/-! ### The id on the wire

An entry flags which form its id takes; the trailer lists the prefix records. Both decode to
what was encoded. -/

/-- The id field's words: a whole id as one word in this model (the codec writes 16 bytes);
    a dictionary id as the index and the zigzag delta. -/
def encIdField : IdRef → List Nat
  | .inline id => varint id
  | .dict i d => varint i ++ varint (zig d)

def decIdField (viaDict : Bool) (xs : List Nat) : Option (IdRef × List Nat) :=
  if viaDict then
    match unvarint xs with
    | none => none
    | some (i, r) => (unvarint r).map (fun p => (.dict i (unzig p.1), p.2))
  else (unvarint xs).map (fun p => (.inline p.1, p.2))

def IdRef.viaDict : IdRef → Bool
  | .inline _ => false
  | .dict _ _ => true

/-- The id field decodes to the form encoded, given the entry flag that names the form. -/
theorem decIdField_encIdField (x : IdRef) (r : List Nat) :
    decIdField x.viaDict (encIdField x ++ r) = some (x, r) := by
  cases x <;> simp [decIdField, encIdField, IdRef.viaDict, List.append_assoc, unvarint_varint,
    unzig_zig]

def encPrefixRecs : List PrefixRec → List Nat
  | [] => []
  | r :: rs => varint r.idx ++ (varint r.pfx ++ (varint r.base ++ encPrefixRecs rs))

def decPrefixRecs : Nat → List Nat → Option (List PrefixRec × List Nat)
  | 0, r => some ([], r)
  | k + 1, xs =>
    match unvarint xs with
    | none => none
    | some (i, r1) =>
      match unvarint r1 with
      | none => none
      | some (p, r2) =>
        match unvarint r2 with
        | none => none
        | some (b, r3) =>
          match decPrefixRecs k r3 with
          | none => none
          | some (rs, r4) => some (⟨i, p, b⟩ :: rs, r4)

/-- The trailer's prefix records decode as encoded, given their count. -/
theorem decPrefixRecs_encPrefixRecs (rs : List PrefixRec) (r : List Nat) :
    decPrefixRecs rs.length (encPrefixRecs rs ++ r) = some (rs, r) := by
  induction rs with
  | nil => simp [decPrefixRecs, encPrefixRecs]
  | cons x rs ih =>
    simp [decPrefixRecs, encPrefixRecs, List.append_assoc, unvarint_varint, ih]

/-- **End to end:** an id encoded against the segment registry, written as its id field,
    and read back against the decoded trailer of its section, is the id. -/
theorem id_round_trip (reg t : List PrefixRec) (id : Nat) (r r' : List Nat)
    (hn : (t.map (·.idx)).Nodup) (hlist : ∀ x, usedRec reg id = some x → x ∈ t) :
    ((decIdField (encIdRef reg id).viaDict (encIdField (encIdRef reg id) ++ r)).bind
      (fun p => (decPrefixRecs t.length (encPrefixRecs t ++ r')).bind
        (fun q => resolveId q.1 p.1))) = some id := by
  rw [decIdField_encIdField, decPrefixRecs_encPrefixRecs]
  simpa using resolve_encode reg t id hn hlist

/-! ## What the engine does with a failed frame

The model's `scan` sets a run that fails its check aside and goes on to the next sync word. The
engine has the same shape. `SegmentReader::quarantine` (`ferrosa-storage/src/commitlog/reader/v2.rs`)
copies the failed run byte for byte to `quarantine_path(segment, offset)`, writes a `.report` beside
it, logs it, and counts it in `ferrosa_commitlog_quarantined_sections_total` and
`ferrosa_commitlog_quarantined_bytes_total` (`commitlog/mod.rs`). It applies none of the run's
entries, and replay goes on with the next section. Engine startup replays through
`CommitLog::open_and_replay_streaming_with_rejections` (`ferrosa-storage/src/engine.rs`), which
reports the rejection, keeps the segment and carries on. The legacy reader's other shape, stopping at
the first bad record, is kept below for contrast.
-/

/-- The two things a replay can do on reaching a frame that fails its check. -/
inductive OnFailedFrame where
  | stop
  | quarantine
  deriving DecidableEq, Repr

/-- The intact sections after the damage that a replay applies, given `n` of them. -/
def appliedAfterDamage : OnFailedFrame → Nat → Nat
  | .stop, _ => 0
  | .quarantine, n => n

/-- What the engine's v2 replay does: `SegmentReader::quarantine` in
    `ferrosa-storage/src/commitlog/reader/v2.rs`. -/
def engineOnFailedFrame : OnFailedFrame := .quarantine

/-- **The engine quarantines a failed section instead of stopping.**  Whatever follows the damage,
    the engine applies every intact section after it. A reader that stopped there would apply none,
    which is strictly fewer when at least one section follows. Code evidence, in
    `ferrosa-storage/src/commitlog/v2_integration_tests.rs`:
    `the_engine_quarantines_a_failed_section_instead_of_stopping` corrupts the first of three
    sections and replays through `open_and_replay_streaming_with_rejections`, as engine startup does.
    Only the two later sections are delivered, one rejection is reported, the segment is kept and the
    quarantine file exists. `v2_quarantine_keeps_every_byte` checks that the quarantine file holds
    exactly the damaged run's bytes and that its report says the entries were never applied. -/
theorem the_engine_quarantines_a_failed_section_instead_of_stopping (n : Nat) :
    appliedAfterDamage engineOnFailedFrame n = n ∧
      (0 < n → appliedAfterDamage .stop n < appliedAfterDamage engineOnFailedFrame n) := by
  refine ⟨rfl, fun h => ?_⟩
  simp only [engineOnFailedFrame, appliedAfterDamage]
  omega

/-! ## Ledger

What this module discharges and what it leaves red. One red item remains. The Rust codec exists
(`ferrosa-storage/src/commitlog/v2_codec.rs` and `v2_codec/`), but nothing ties it to this model:
`verification/lean4-rust` extracts no commit-log code, so the theorems above are about the model only. The
engine's quarantine action is built, and the item for it is discharged with the tests that pin it.
-/

def ledger : List SpecItem := [
  ⟨"an entry decodes to the entry encoded, consuming exactly its own words",
   .met "CommitLogFrame.decEntry_encEntry"⟩,
  ⟨"a section decodes to the section encoded when it names this segment",
   .met "CommitLogFrame.decSection_encSection"⟩,
  ⟨"a section naming another segment is refused",
   .met "CommitLogFrame.decSection_refuses_foreign_segment"⟩,
  ⟨"a timestamp delta never wraps or flips sign",
   .met "CommitLogFrame.unzig_zig"⟩,
  ⟨"replay applies only frames whose checksum verifies and whose head names this segment",
   .met "CommitLogFrame.scan_sound"⟩,
  ⟨"every word of the log is in an applied frame or in quarantine, in order",
   .met "CommitLogFrame.scan_preserves_bytes"⟩,
  ⟨"an undamaged log replays every section in order and quarantines nothing",
   .met "CommitLogFrame.scan_encoded"⟩,
  ⟨"a damaged region costs only itself; later sections replay (absent a checksum collision)",
   .met "CommitLogFrame.resync_recovers_later_sections"⟩,
  ⟨"damage holding no sync word is skipped exactly and later sections replay",
   .met "CommitLogFrame.resync_when_damage_has_no_sync_word"⟩,
  ⟨"replay is idempotent when every non-idempotent operation carries an id",
   .met "CommitLogFrame.replay_is_idempotent"⟩,
  ⟨"a flush that waits for every writer writes a frame that replays",
   .met "CommitLogFrame.flushed_frame_replays"⟩,
  ⟨"a mutation id read back through the section's prefix dictionary is the id written (D8)",
   .met "CommitLogFrame.id_round_trip"⟩,
  ⟨"distinct (prefix, counter) pairs give distinct mutation ids (D8)",
   .met "CommitLogFrame.mkId_injective"⟩,
  ⟨"code: the Rust codec is the codec proved here",
   .failing
     "the v2 codec is written (ferrosa-storage/src/commitlog/v2_codec.rs, v2_codec/entry.rs, v2_codec/frame.rs, v2_codec/scan.rs) but nothing links it to this model: verification/lean4-rust has no CommitLogFrame extraction, and the Rust tests in v2_codec/tests.rs mirror these theorems by name without proving the codec is the one proved here"
     "none (implementation item)"⟩,
  ⟨"code: the engine quarantines a failed section instead of stopping",
   .met "CommitLogFrame.the_engine_quarantines_a_failed_section_instead_of_stopping"⟩
]

/-- One obligation is red: the Rust codec must be the proved codec, and nothing links the two yet.
    The engine's quarantine action was the second red and is discharged by
    `the_engine_quarantines_a_failed_section_instead_of_stopping`. The count is pinned so closing
    the last one, or adding another, moves the ledger. -/
theorem commitlog_frame_has_one_red_item : redCount ledger = 1 := by decide

def main : IO Unit :=
  printLedger "Commit log on fnf framing" ledger

end Ferrosa.Storage.CommitLogFrame
