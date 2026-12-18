// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Property tests for the v2 codec. Each mirrors a theorem of
//! `specs/lean4/Ferrosa/Storage/CommitLogFrame.lean`, named in its doc line.

// test code: proptest's `TestCaseError` never runs on a request path, so the
// register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use proptest::prelude::*;

use super::entry::{decode_entry, encode_entry};
use super::frame::is_torn_frame_start;
use super::*;

fn arb_bytes(max: usize) -> impl Strategy<Value = Vec<u8>> {
    proptest::collection::vec(any::<u8>(), 0..max)
}

fn arb_i32_or(default: i32) -> impl Strategy<Value = i32> {
    prop_oneof![Just(default), any::<i32>()]
}

/// Timestamps near a base (the common case) and anywhere in `i64`.
fn arb_ts() -> impl Strategy<Value = i64> {
    prop_oneof![
        (-5_000i64..5_000).prop_map(|d| 1_765_500_000_000_000 + d),
        any::<i64>(),
        Just(i64::MIN),
        Just(i64::MAX),
    ]
}

fn arb_cell() -> impl Strategy<Value = EntryCell> {
    (
        0u16..=0x3FFF,
        any::<bool>(),
        arb_ts(),
        arb_i32_or(0),
        arb_i32_or(i32::MAX),
        proptest::option::of(arb_bytes(40)),
        proptest::option::of(arb_bytes(20)),
    )
        .prop_map(
            |(column, rebind_list_path, timestamp, ttl, ldt, value, path)| EntryCell {
                column,
                rebind_list_path,
                timestamp,
                ttl,
                local_deletion_time: ldt,
                value,
                path,
            },
        )
}

/// A row; `None` liveness means "the entry's default", filled in later.
fn arb_row() -> impl Strategy<Value = (EntryRow, bool)> {
    (
        arb_bytes(10),
        prop_oneof![Just(NO_DELETION), (arb_ts(), any::<u32>())],
        prop_oneof![
            Just(None),
            (arb_ts(), arb_i32_or(0), arb_i32_or(i32::MAX)).prop_map(Some)
        ],
        proptest::collection::vec(arb_cell(), 0..4),
    )
        .prop_map(|(clustering, deletion, liveness, cells)| {
            let default = liveness.is_none();
            let row = EntryRow {
                clustering,
                deletion,
                liveness: liveness.unwrap_or((0, 0, i32::MAX)),
                cells,
            };
            (row, default)
        })
}

prop_compose! {
    fn arb_entry()(
        txn in any::<bool>(),
        id in prop_oneof![Just([0u8; 16]), any::<[u8; 16]>()],
        table in prop_oneof![0u32..8, any::<u32>()],
        key in arb_bytes(32),
        timestamp in arb_ts(),
        rows in proptest::collection::vec(arb_row(), 0..4),
    ) -> Entry {
        let rows: Vec<EntryRow> = rows
            .into_iter()
            .map(|(mut row, default)| {
                if default {
                    row.liveness = (timestamp, 0, i32::MAX);
                }
                row
            })
            .collect();
        // A valid entry: the flag is what the cells say, and a
        // non-idempotent one carries an id.
        let non_idempotent = rows_are_non_idempotent(&rows);
        let mut mutation_id = id;
        if non_idempotent && mutation_id == [0u8; 16] {
            mutation_id[0] = 1;
        }
        Entry {
            kind: if txn { EntryKind::TransactionRecord } else { EntryKind::Mutation },
            non_idempotent,
            mutation_id,
            id_dict: None,
            table,
            key,
            timestamp,
            rows,
        }
    }
}

prop_compose! {
    /// Any entry at all: random cells (rebind or not), any id, and a caller
    /// claim of non-idempotence the encoder must ignore.
    fn arb_raw_entry()(
        claimed in any::<bool>(),
        id in prop_oneof![Just([0u8; 16]), any::<[u8; 16]>()],
        key in arb_bytes(8),
        rows in proptest::collection::vec(arb_row(), 0..3),
    ) -> Entry {
        Entry {
            kind: EntryKind::Mutation,
            non_idempotent: claimed,
            mutation_id: id,
            id_dict: None,
            table: 0,
            key,
            timestamp: BASE,
            rows: rows.into_iter().map(|(row, _)| row).collect(),
        }
    }
}

proptest! {
    /// Decision D2, both sides: whatever the cells and flags, no
    /// non-idempotent entry is written or read without an id, and the flag
    /// read back is always the one the cells imply.
    #[test]
    fn no_non_idempotent_entry_exists_without_an_id(
        entry in arb_raw_entry(),
        flip_flag in any::<bool>(),
    ) {
        let derived = rows_are_non_idempotent(&entry.rows);
        match entry_size(&entry.head(), BASE, &entry.rows) {
            Err(CodecError::NonIdempotentWithoutId) => {
                prop_assert!(derived && entry.mutation_id == [0u8; 16]);
            }
            Err(other) => prop_assert!(false, "unexpected refusal {other}"),
            Ok(_) => {
                prop_assert!(!derived || entry.mutation_id != [0u8; 16]);
                let (bytes, _) = encode(&entry, BASE);
                let stored = if flip_flag {
                    with_entry_flags(&bytes, |f| f ^ NON_IDEMPOTENT_FLAG)
                } else {
                    bytes
                };
                match decode_entry(&stored, BASE) {
                    Ok((decoded, _)) => {
                        prop_assert!(!flip_flag, "a flipped flag decoded");
                        prop_assert_eq!(decoded.non_idempotent, derived);
                        let has_id = decoded.mutation_id != [0u8; 16];
                        prop_assert!(!decoded.non_idempotent || has_id);
                    }
                    Err(e) => {
                        prop_assert!(flip_flag, "an unflipped entry failed: {e}");
                        let refused = matches!(
                            e,
                            CodecError::NonIdempotentFlagMismatch { .. }
                                | CodecError::NonIdempotentWithoutId
                        );
                        prop_assert!(refused, "{e}");
                    }
                }
            }
        }
    }
}

fn encode(entry: &Entry, base: i64) -> (Vec<u8>, EntryCrc) {
    let size = entry_size(&entry.head(), base, &entry.rows).expect("valid entry");
    let mut out = vec![0u8; size.total];
    let crc = encode_entry(&mut out, size, &entry.head(), base, &entry.rows);
    (out, crc)
}

/// Owned trailer rows and the borrowed form `encode_section` takes.
struct Tables(Vec<(u32, Vec<u8>, Vec<u8>)>);

impl Tables {
    fn for_entries(entries: &[Entry]) -> Self {
        let mut indices: Vec<u32> = entries.iter().map(|e| e.table).collect();
        indices.sort_unstable();
        indices.dedup();
        Self(
            indices
                .into_iter()
                .map(|i| {
                    (
                        i,
                        format!("ks{i}").into_bytes(),
                        format!("t{i}").into_bytes(),
                    )
                })
                .collect(),
        )
    }

    fn refs(&self) -> Vec<(u32, &[u8], &[u8])> {
        self.0
            .iter()
            .map(|(i, k, t)| (*i, k.as_slice(), t.as_slice()))
            .collect()
    }
}

fn section_bytes(seg: u64, ord: u32, base: i64, entries: &[Entry]) -> Vec<u8> {
    let tables = Tables::for_entries(entries);
    encode_section((ord, seg, base), &tables.refs(), &[], entries).expect("encodable")
}

fn applied(pieces: &[Piece]) -> Vec<&Section> {
    pieces
        .iter()
        .filter_map(|p| match p {
            Piece::Frame { section, .. } => Some(section),
            _ => None,
        })
        .collect()
}

fn entries_of(section: &Section) -> Vec<Entry> {
    section.entries.iter().map(|(_, e)| e.clone()).collect()
}

/// The pieces tile the input: contiguous, in order, from 0 to the end.
fn assert_tiles(pieces: &[Piece], len: usize) -> Result<(), TestCaseError> {
    let mut at = 0;
    for p in pieces {
        prop_assert_eq!(p.range().start, at, "pieces must be contiguous");
        prop_assert!(!p.range().is_empty(), "no empty piece");
        at = p.range().end;
    }
    prop_assert_eq!(at, len, "pieces must cover every byte");
    Ok(())
}

const LIMIT: u32 = 1 << 20;
const BASE: i64 = 1_765_500_000_000_000;

proptest! {
    /// `unvarint_varint`, `varint_ne_nil`: a varint decodes to its number and
    /// consumes exactly its own bytes, whatever follows.
    #[test]
    fn varint_round_trips_and_consumes_exactly_its_bytes(v in any::<u64>(), rest in arb_bytes(8)) {
        let mut out = Vec::new();
        Sink::varint(&mut out, v);
        prop_assert_eq!(out.len(), varint_len(v));
        prop_assert!(!out.is_empty());
        out.extend_from_slice(&rest);
        let mut r = Reader::new(&out);
        prop_assert_eq!(r.varint("v").unwrap(), v);
        prop_assert_eq!(r.pos(), varint_len(v));
    }

    /// `unzig_zig`: zigzag is lossless over all of `i64`.
    #[test]
    fn zigzag_round_trips_over_all_of_i64(v in any::<i64>()) {
        prop_assert_eq!(unzigzag(zigzag(v)), v);
    }

    /// FMEA CF-7: a timestamp's delta from any base round-trips, over the
    /// whole `i64` range of both, so LWW order can never invert.
    #[test]
    fn v2_ts_delta_round_trips_full_range(ts in any::<i64>(), base in any::<i64>()) {
        prop_assert_eq!(ts_from_delta(ts_delta(ts, base), base), ts);
    }

    /// `decEntry_encEntry`: an entry decodes to itself and consumes exactly
    /// its own bytes; the published CRC is the CRC of those bytes.
    #[test]
    fn an_entry_round_trips_and_consumes_exactly_its_bytes(
        entry in arb_entry(), base in arb_ts(), rest in arb_bytes(16)
    ) {
        let (mut bytes, crc) = encode(&entry, base);
        prop_assert_eq!(crc.len as usize, bytes.len());
        prop_assert_eq!(crc.crc, crc32c::crc32c(&bytes));
        let total = bytes.len();
        bytes.extend_from_slice(&rest);
        let (back, used) = decode_entry(&bytes, base).expect("decodes");
        prop_assert_eq!(used, total);
        prop_assert_eq!(back, entry);
    }

    /// `decSection_encSection`, `decFrame_encFrame`, `flushed_frame_replays`:
    /// a section built from its writers' entry checksums decodes to itself.
    #[test]
    fn a_section_round_trips(
        entries in proptest::collection::vec(arb_entry(), 0..6),
        seg in any::<u64>(), ord in any::<u32>(), base in arb_ts(),
    ) {
        let bytes = section_bytes(seg, ord, base, &entries);
        let (section, used) = decode_frame(&bytes, seg, u32::MAX).expect("verifies");
        prop_assert_eq!(used, bytes.len());
        prop_assert_eq!(section.ordinal, ord);
        prop_assert_eq!(section.base_ts, base);
        prop_assert_eq!(entries_of(&section), entries);
    }

    /// `decSection_refuses_foreign_segment`.
    #[test]
    fn a_section_of_another_segment_is_refused(
        entries in proptest::collection::vec(arb_entry(), 0..3),
        seg in any::<u64>(), other in any::<u64>(),
    ) {
        prop_assume!(seg != other);
        let bytes = section_bytes(seg, 0, BASE, &entries);
        prop_assert_eq!(
            decode_frame(&bytes, other, u32::MAX).map(|_| ()),
            Err(FrameError::ForeignSegment { found: seg })
        );
    }

    /// `scan_encoded`: an undamaged log replays every section, in order, and
    /// quarantines nothing.
    #[test]
    fn an_undamaged_log_replays_every_section_and_quarantines_nothing(
        sections in proptest::collection::vec(proptest::collection::vec(arb_entry(), 0..4), 0..5),
    ) {
        let mut log = Vec::new();
        for (ord, entries) in sections.iter().enumerate() {
            log.extend(section_bytes(7, ord as u32, BASE, entries));
        }
        let pieces = scan(&log, 7, LIMIT);
        assert_tiles(&pieces, log.len())?;
        let all_frames = pieces.iter().all(|p| matches!(p, Piece::Frame { .. }));
        prop_assert!(all_frames, "an undamaged log must quarantine nothing");
        let got: Vec<Vec<Entry>> = applied(&pieces).into_iter().map(entries_of).collect();
        prop_assert_eq!(got, sections);
    }

    /// `scan_preserves_bytes` and `scan_sound`: whatever the damage, the
    /// pieces cover every byte in order, and every applied frame is one whose
    /// checksum verifies and whose head names this segment.
    #[test]
    fn every_byte_is_applied_or_quarantined_and_every_applied_frame_verifies(
        sections in proptest::collection::vec(proptest::collection::vec(arb_entry(), 0..3), 1..4),
        flips in proptest::collection::vec((any::<prop::sample::Index>(), 1u8..=255), 0..4),
        cut in proptest::option::of(any::<prop::sample::Index>()),
        noise in arb_bytes(40),
    ) {
        let mut log = Vec::new();
        for (ord, entries) in sections.iter().enumerate() {
            log.extend(section_bytes(7, ord as u32, BASE, entries));
            if ord == 0 {
                log.extend_from_slice(&noise);
            }
        }
        for (at, xor) in flips {
            let i = at.index(log.len());
            log[i] ^= xor;
        }
        if let Some(cut) = cut {
            log.truncate(cut.index(log.len() + 1));
        }
        let pieces = scan(&log, 7, LIMIT);
        assert_tiles(&pieces, log.len())?;
        for p in &pieces {
            if let Piece::Frame { section, .. } = p {
                let bytes = &log[p.range()];
                let stored = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
                prop_assert_eq!(stored, crc32c::crc32c(&bytes[FRAME_PREFIX_LEN..]));
                let (again, used) = decode_frame(bytes, 7, LIMIT).expect("re-verifies");
                prop_assert_eq!(used, bytes.len());
                prop_assert_eq!(&again, section);
                prop_assert_eq!(section.segment_id, 7);
            }
        }
    }

    /// `resync_when_damage_has_no_sync_word`, `resync_recovers_later_sections`:
    /// damage holding no sync word costs only itself; every section after it
    /// replays and exactly the damaged bytes are quarantined.
    #[test]
    fn damage_without_a_sync_word_costs_only_itself(
        pre in proptest::collection::vec(proptest::collection::vec(arb_entry(), 0..3), 0..3),
        post in proptest::collection::vec(proptest::collection::vec(arb_entry(), 0..3), 1..3),
        junk in proptest::collection::vec(any::<u8>(), 1..200),
    ) {
        let sync = SYNC.to_le_bytes();
        prop_assume!(!junk.windows(4).any(|w| w == sync));
        let mut log = Vec::new();
        let mut ord = 0u32;
        for entries in &pre {
            log.extend(section_bytes(7, ord, BASE, entries));
            ord += 1;
        }
        let junk_at = log.len();
        log.extend_from_slice(&junk);
        for entries in &post {
            log.extend(section_bytes(7, ord, BASE, entries));
            ord += 1;
        }
        let pieces = scan(&log, 7, LIMIT);
        assert_tiles(&pieces, log.len())?;
        let quarantined: Vec<_> = pieces
            .iter()
            .filter(|p| !matches!(p, Piece::Frame { .. }))
            .map(Piece::range)
            .collect();
        prop_assert_eq!(quarantined, vec![junk_at..junk_at + junk.len()]);
        let got: Vec<Vec<Entry>> = applied(&pieces).into_iter().map(entries_of).collect();
        let want: Vec<Vec<Entry>> = pre.into_iter().chain(post).collect();
        prop_assert_eq!(got, want);
    }

    /// FMEA CF-5: an entry naming a table the trailer does not list makes
    /// the section undecodable, so it is quarantined, never half-applied.
    #[test]
    fn a_section_whose_trailer_misses_a_used_table_is_not_applied(
        entries in proptest::collection::vec(arb_entry(), 1..4),
    ) {
        let mut tables = Tables::for_entries(&entries);
        let dropped = tables.0.remove(0).0;
        let bytes = encode_section((0, 7, BASE), &tables.refs(), &[], &entries).unwrap();
        prop_assert_eq!(
            decode_frame(&bytes, 7, LIMIT).map(|_| ()),
            Err(FrameError::UnknownTable { index: dropped })
        );
        let pieces = scan(&bytes, 7, LIMIT);
        prop_assert!(applied(&pieces).is_empty());
    }
}

/// FMEA CF-3, decision D2: a non-idempotent entry (here a list append, the
/// one kind storage carries) with a zero id is refused by the encoder, as an
/// error, before any byte is allocated.
#[test]
fn v2_encoder_refuses_counter_without_id() {
    let entry = Entry {
        kind: EntryKind::Mutation,
        non_idempotent: true,
        mutation_id: [0u8; 16],
        id_dict: None,
        table: 0,
        key: b"counter-row".to_vec(),
        timestamp: BASE,
        rows: vec![rebind_row()],
    };
    assert_eq!(
        entry_size(&entry.head(), BASE, &entry.rows),
        Err(CodecError::NonIdempotentWithoutId)
    );
    let with_id = Entry {
        mutation_id: [9u8; 16],
        id_dict: None,
        ..entry
    };
    assert!(entry_size(&with_id.head(), BASE, &with_id.rows).is_ok());
}

fn rebind_row() -> EntryRow {
    EntryRow {
        clustering: vec![],
        deletion: NO_DELETION,
        liveness: (BASE, 0, i32::MAX),
        cells: vec![EntryCell {
            column: 3,
            rebind_list_path: true,
            timestamp: BASE,
            ttl: 0,
            local_deletion_time: i32::MAX,
            value: Some(b"appended".to_vec()),
            path: Some(vec![0; 16]),
        }],
    }
}

/// The entry's flag byte rewritten by `f`, with its check byte recomputed so
/// only the decoder's own consistency checks can catch the change.
fn with_entry_flags(bytes: &[u8], f: impl Fn(u8) -> u8) -> Vec<u8> {
    let len_len = bytes
        .iter()
        .position(|b| b & 0x80 == 0)
        .expect("varint end")
        + 1;
    let mut out = bytes.to_vec();
    out[len_len + 1] = f(out[len_len + 1]);
    let crc = crc32c::crc32c_append(crc32c::crc32c(&out[..len_len]), &out[len_len + 1..]);
    out[len_len] = (crc & 0xFF) as u8;
    out
}

const NON_IDEMPOTENT_FLAG: u8 = 1 << 5;

/// Decision D2 at the codec boundary: a list-path rebind cell makes the entry
/// non-idempotent whatever the caller says, so a zero id is refused.
#[test]
fn the_encoder_derives_non_idempotent_from_a_rebind_cell_and_refuses_a_zero_id() {
    let entry = Entry {
        kind: EntryKind::Mutation,
        non_idempotent: false,
        mutation_id: [0u8; 16],
        id_dict: None,
        table: 0,
        key: b"list-row".to_vec(),
        timestamp: BASE,
        rows: vec![rebind_row()],
    };
    assert_eq!(
        entry_size(&entry.head(), BASE, &entry.rows),
        Err(CodecError::NonIdempotentWithoutId)
    );
    let with_id = Entry {
        mutation_id: [7u8; 16],
        id_dict: None,
        ..entry
    };
    let (bytes, _) = encode(&with_id, BASE);
    let (decoded, _) = decode_entry(&bytes, BASE).unwrap();
    assert!(
        decoded.non_idempotent,
        "the encoder must set the flag itself"
    );
}

/// A stored flag that disagrees with the cells is corruption: the decoder
/// refuses it rather than apply an entry whose replay safety it cannot know.
#[test]
fn the_decoder_rejects_a_non_idempotent_flag_that_disagrees_with_the_cells() {
    let rebind = Entry {
        kind: EntryKind::Mutation,
        non_idempotent: true,
        mutation_id: [7u8; 16],
        id_dict: None,
        table: 0,
        key: b"list-row".to_vec(),
        timestamp: BASE,
        rows: vec![rebind_row()],
    };
    let (bytes, _) = encode(&rebind, BASE);
    let cleared = with_entry_flags(&bytes, |f| f & !NON_IDEMPOTENT_FLAG);
    assert!(matches!(
        decode_entry(&cleared, BASE),
        Err(CodecError::NonIdempotentFlagMismatch { flagged: false })
    ));

    let plain = one_entry(4);
    let plain = Entry {
        mutation_id: [5u8; 16],
        id_dict: None,
        ..plain
    };
    let (bytes, _) = encode(&plain, BASE);
    let set = with_entry_flags(&bytes, |f| f | NON_IDEMPOTENT_FLAG);
    assert!(matches!(
        decode_entry(&set, BASE),
        Err(CodecError::NonIdempotentFlagMismatch { flagged: true })
    ));
}

/// `early_checksum_can_reject`: a section checksum built while an entry was
/// still zeros does not match the bytes once the writer has filled them, so
/// replay rejects the section. This is why the CRC needs every slot (D7).
#[test]
fn a_checksum_taken_before_a_writer_finished_rejects_the_section() {
    let entry = Entry {
        kind: EntryKind::Mutation,
        non_idempotent: false,
        mutation_id: [0u8; 16],
        id_dict: None,
        table: 0,
        key: b"k".to_vec(),
        timestamp: BASE,
        rows: vec![],
    };
    let (bytes, crc) = encode(&entry, BASE);
    let early = EntryCrc {
        crc: crc32c::crc32c(&vec![0u8; bytes.len()]),
        len: crc.len,
    };
    let head = SectionHead {
        ordinal: 0,
        segment_id: 7,
        base_ts: BASE,
        entries_len: crc.len,
    };
    let trailer = encode_trailer(&[(0, b"ks", b"t")], &[]);
    let mut section_crc = SectionCrc::new(head);
    section_crc.push(early);
    let mut frame = section_crc.finish(&trailer).unwrap().to_vec();
    frame.extend_from_slice(&bytes);
    frame.extend_from_slice(&trailer);
    assert!(matches!(
        decode_frame(&frame, 7, LIMIT),
        Err(FrameError::Checksum { .. })
    ));
    let pieces = scan(&frame, 7, LIMIT);
    assert!(
        applied(&pieces).is_empty(),
        "an early checksum must never verify"
    );
}

#[test]
fn the_section_checksum_refuses_entries_that_do_not_cover_entries_len() {
    let head = SectionHead {
        ordinal: 0,
        segment_id: 7,
        base_ts: BASE,
        entries_len: 10,
    };
    let crc = SectionCrc::new(head);
    assert!(
        crc.finish(&[0]).is_err(),
        "a missing entry must fail the flush"
    );
}

fn one_entry(n: u8) -> Entry {
    Entry {
        kind: EntryKind::Mutation,
        non_idempotent: false,
        mutation_id: [0u8; 16],
        id_dict: None,
        table: 0,
        key: vec![n; 8],
        timestamp: BASE + i64::from(n),
        rows: vec![EntryRow {
            clustering: vec![],
            deletion: NO_DELETION,
            liveness: (BASE + i64::from(n), 0, i32::MAX),
            cells: vec![EntryCell {
                column: 1,
                rebind_list_path: false,
                timestamp: BASE + i64::from(n),
                ttl: 0,
                local_deletion_time: i32::MAX,
                value: Some(vec![n; 30]),
                path: None,
            }],
        }],
    }
}

/// A section of `t` tables (listed in reverse, the worst order for a scan)
/// and one entry per table.
fn many_table_section(t: u32) -> Vec<u8> {
    let names: Vec<(u32, Vec<u8>)> = (0..t)
        .rev()
        .map(|i| (i, format!("t{i}").into_bytes()))
        .collect();
    let tables: Vec<(u32, &[u8], &[u8])> = names
        .iter()
        .map(|(i, n)| (*i, &b"ks"[..], &n[..]))
        .collect();
    let entries: Vec<Entry> = (0..t)
        .map(|i| Entry {
            table: i,
            ..one_entry(i as u8)
        })
        .collect();
    encode_section((1, 7, BASE), &tables, &[], &entries).unwrap()
}

/// Dictionary probes to decode a section of `t` tables and resolve every
/// entry's table.
fn probes_to_decode(t: u32) -> u64 {
    let bytes = many_table_section(t);
    let before = frame::dict_probes();
    let (section, _) = decode_frame(&bytes, 7, u32::MAX).unwrap();
    for (_, entry) in &section.entries {
        assert!(section.table(entry.table).is_some());
    }
    frame::dict_probes() - before
}

/// Review finding 5: duplicate detection and entry resolution are constant
/// per table and per entry, not a scan of the dictionary. The probe count
/// grows linearly with the table count (T tables, T entries).
#[test]
fn table_dictionary_cost_is_linear_in_tables_and_entries() {
    for t in [16u32, 128, 1024] {
        let probes = probes_to_decode(t);
        let bound = 4 * u64::from(t);
        assert!(
            probes <= bound,
            "{t} tables and {t} entries took {probes} dictionary probes; a constant-time \
             lookup takes at most {bound}"
        );
    }
}

/// A trailer that lists one index twice is refused, sparse indices too.
#[test]
fn a_trailer_listing_an_index_twice_is_refused_and_sparse_indices_resolve() {
    let entry = |table| Entry {
        table,
        ..one_entry(1)
    };
    let twice = encode_section(
        (1, 7, BASE),
        &[(5, b"ks", b"a"), (9, b"ks", b"b"), (5, b"ks", b"c")],
        &[],
        &[entry(5)],
    )
    .unwrap();
    assert!(decode_frame(&twice, 7, u32::MAX).is_err());
    let far = u32::MAX - 1;
    let sparse = encode_section(
        (1, 7, BASE),
        &[(far, b"ks", b"far"), (3, b"ks", b"near")],
        &[],
        &[entry(far), entry(3)],
    )
    .unwrap();
    let (section, _) = decode_frame(&sparse, 7, u32::MAX).unwrap();
    assert_eq!(section.table(far).unwrap().table, b"far");
    assert_eq!(section.table(3).unwrap().table, b"near");
    assert!(section.table(4).is_none());
}

/// A damaged trailer quarantines its section; the check bytes still walk
/// every entry for the quarantine report.
#[test]
fn salvage_walks_every_entry_of_a_section_whose_trailer_is_damaged() {
    let entries: Vec<Entry> = (0..3).map(one_entry).collect();
    let mut bytes = section_bytes(7, 0, BASE, &entries);
    let last = bytes.len() - 1;
    bytes[last] ^= 0x55;
    let pieces = scan(&bytes, 7, LIMIT);
    let [Piece::Junk { offset: 0, len, .. }] = pieces[..] else {
        panic!("one quarantined run expected, got {pieces:?}");
    };
    assert_eq!(len, bytes.len());
    let (walked, base) = salvage_walk(&bytes);
    assert_eq!(base, Some(BASE));
    assert_eq!(walked.len(), 3, "every entry's check byte still holds");
    assert_eq!(walked[0].offset, SECTION_PREFIX_LEN);
}

/// A damaged entry body stops the walk at that entry; the ones before it are
/// listed.
#[test]
fn salvage_stops_at_the_first_entry_whose_check_byte_fails() {
    let entries: Vec<Entry> = (0..3).map(one_entry).collect();
    let mut bytes = section_bytes(7, 0, BASE, &entries);
    let (walked, _) = salvage_walk(&bytes);
    let second = walked[1];
    // Find a flip of the second entry's last byte that the check byte catches
    // (255 of 256 do); the walk must then list only the first entry.
    let at = second.offset + second.len - 1;
    let original = bytes[at];
    let caught = (1u8..=255).find(|x| {
        bytes[at] = original ^ x;
        salvage_walk(&bytes).0.len() == 1
    });
    assert!(
        caught.is_some(),
        "some single-byte flip must fail the check byte"
    );
}

/// A torn last write ends the scan as an incomplete tail, not as quarantine:
/// it was never acknowledged, and a reader tailing the open segment waits on
/// it. All-zero bytes after the last frame are reserved, unwritten space.
#[test]
fn a_torn_or_unwritten_tail_is_classified_not_quarantined() {
    let first = section_bytes(7, 0, BASE, &[one_entry(1)]);
    let second = section_bytes(7, 1, BASE, &[one_entry(2)]);
    for cut in 1..second.len() {
        let mut log = first.clone();
        log.extend_from_slice(&second[..cut]);
        let pieces = scan(&log, 7, LIMIT);
        assert_eq!(applied(&pieces).len(), 1, "cut {cut}");
        assert!(
            matches!(pieces.last(), Some(Piece::IncompleteTail { .. })),
            "cut {cut}: {:?}",
            pieces.last()
        );
        assert!(is_torn_frame_start(&second[..cut], LIMIT));
    }
    let mut zeros = first.clone();
    zeros.extend_from_slice(&[0u8; 38]);
    let pieces = scan(&zeros, 7, LIMIT);
    assert!(matches!(
        pieces.last(),
        Some(Piece::Unwritten { len: 38, .. })
    ));
}

#[test]
fn a_frame_longer_than_the_readers_ceiling_is_refused_before_it_is_read() {
    let bytes = section_bytes(7, 0, BASE, &[one_entry(1)]);
    let limit = (bytes.len() - FRAME_PREFIX_LEN - 1) as u32;
    assert!(matches!(
        decode_frame(&bytes, 7, limit),
        Err(FrameError::Length { .. })
    ));
}
