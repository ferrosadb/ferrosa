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

//! Module: the v2 (fnf-framed) half of [`SegmentReader`].
//! Correctness: only CRC-verified sections are applied; every other non-zero
//! byte is copied to a quarantine file, logged and counted, and the segment
//! is reported as holding rejected records so replay retains it (D3).
//! Last revised: 2026-12-13
//! Last changed: one section at a time, in bounded memory (review finding 3).
//!
//! The reader walks the segment one section at a time, the same walk as
//! [`v2_codec::scan`](super::super::v2_codec::scan) but without holding the
//! file:
//!
//! - It reads a frame's 12-byte prefix, bounds its length by the max section
//!   size ([`V2Tunables::max_section`]) BEFORE reading further, then reads
//!   and verifies that one frame. Entries longer than the caller's payload
//!   limit are walked, not decoded, so their bytes are never copied out.
//! - A run that is not a verified frame is followed in fixed windows to the
//!   next sync word that starts a verified frame (or to the end of the file),
//!   then copied to quarantine in the same windows.
//!
//! Memory: one section buffer (at most `max_section` bytes), one scan window
//! ([`WINDOW`] bytes), and the decoded entries of one section.

use std::collections::VecDeque;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use super::super::config::CommitLogPosition;
use super::super::segment_v2::V2Tunables;
use super::super::v2_codec::{
    decode_entry_in, is_torn_frame_head, salvage_walk, verify_frame, FrameError, LazyEntry,
    Section, FRAME_PREFIX_LEN, SYNC,
};
use super::super::v2_entry::entry_to_mutation;
use super::{SegmentEntryRead, SegmentReader};

static QUARANTINED_SECTIONS_TOTAL: AtomicU64 = AtomicU64::new(0);
static QUARANTINED_BYTES_TOTAL: AtomicU64 = AtomicU64::new(0);
static INCOMPLETE_TAILS_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Bytes a damaged run is scanned and copied in.
pub(super) const WINDOW: usize = 64 * 1024;

/// Damaged v2 runs copied to a quarantine file since the process started.
pub(crate) fn quarantined_sections_total() -> u64 {
    QUARANTINED_SECTIONS_TOTAL.load(Ordering::Relaxed)
}

/// Bytes in those runs.
pub(crate) fn quarantined_bytes_total() -> u64 {
    QUARANTINED_BYTES_TOTAL.load(Ordering::Relaxed)
}

/// v2 segments that ended in a torn, never-acknowledged frame.
pub(crate) fn incomplete_tails_total() -> u64 {
    INCOMPLETE_TAILS_TOTAL.load(Ordering::Relaxed)
}

/// Where the run at `offset` of `segment` is copied.
pub(crate) fn quarantine_path(segment: &std::path::Path, offset: u64) -> PathBuf {
    let mut name = segment.as_os_str().to_owned();
    name.push(format!(".quarantine.{offset}"));
    PathBuf::from(name)
}

/// A verified section whose entries are being handed out.
struct LoadedSection {
    frame_at: u64,
    section: Section,
    pending: VecDeque<LazyEntry>,
}

/// Where a v2 reader is, and the only buffers it holds.
pub(super) struct V2Cursor {
    /// The first byte the walk has not consumed.
    next: u64,
    /// Largest frame length after the 12-byte prefix.
    limit: u32,
    /// The current frame's bytes; never longer than `FRAME_PREFIX_LEN + limit`.
    buf: Vec<u8>,
    /// Scan and copy window for damaged runs.
    window: Vec<u8>,
    section: Option<LoadedSection>,
    /// High-water mark of `buf` and `window`, for tests and the log.
    peak: usize,
    /// Entry bytes decoded so far, for tests.
    decoded: u64,
}

impl V2Cursor {
    pub(super) fn new(start: u64) -> Self {
        Self::with_max_section(start, V2Tunables::get().max_section)
    }

    pub(super) fn with_max_section(start: u64, max_section: usize) -> Self {
        let limit = u32::try_from(max_section.saturating_sub(FRAME_PREFIX_LEN)).unwrap_or(u32::MAX);
        Self {
            next: start,
            limit,
            buf: Vec::new(),
            window: Vec::new(),
            section: None,
            peak: 0,
            decoded: 0,
        }
    }

    /// The most bytes the cursor has held in its buffers.
    pub(super) fn peak_bytes(&self) -> usize {
        self.peak
    }

    /// Entry bytes decoded into entries so far.
    pub(super) fn decoded_bytes(&self) -> u64 {
        self.decoded
    }

    fn note_peak(&mut self) {
        self.peak = self.peak.max(self.buf.capacity() + self.window.capacity());
    }
}

/// What one step of the walk produced.
enum Step {
    /// Entries were queued (or the section was empty); call again.
    Progress,
    /// The next entry is over the caller's limit; it was not consumed.
    TooLarge(CommitLogPosition, usize),
    /// Nothing more until the file grows.
    End,
}

/// Where a run that is not a verified frame ends.
enum RunEnd {
    /// At this sync word, which starts a verified frame.
    Frame(u64),
    /// At the end of the file; `all_zero` if every byte of it is zero.
    Eof { all_zero: bool },
}

impl SegmentReader {
    /// One step of the v2 walk for [`next_entry_bounded`](Self::next_entry_bounded).
    pub(super) fn step_v2(
        &mut self,
        max_payload: usize,
    ) -> ferrosa_common::Result<Option<SegmentEntryRead>> {
        match self.v2_step(max_payload)? {
            Step::Progress => Ok(None),
            Step::TooLarge(position, bytes) => {
                Ok(Some(SegmentEntryRead::PayloadTooLarge { position, bytes }))
            }
            Step::End => {
                self.finished = true;
                Ok(None)
            }
        }
    }

    fn cursor(&mut self) -> &mut V2Cursor {
        self.v2.as_deref_mut().expect("a v2 reader")
    }

    fn v2_step(&mut self, max_payload: usize) -> ferrosa_common::Result<Step> {
        if self.cursor().section.is_none() && !self.load_next_section(max_payload)? {
            return Ok(Step::End);
        }
        let segment_id = self.descriptor.segment_id;
        let cursor = self.v2.as_deref_mut().expect("a v2 reader");
        let loaded = cursor.section.as_mut().expect("loaded above");
        let Some(item) = loaded.pending.front() else {
            cursor.section = None;
            return Ok(Step::Progress);
        };
        let position = CommitLogPosition {
            segment_id,
            offset: loaded.frame_at + u64::from(item.offset),
        };
        if item.len as usize > max_payload {
            return Ok(Step::TooLarge(position, item.len as usize));
        }
        let item = loaded.pending.pop_front().expect("front exists");
        let entry = match item.entry {
            Some(entry) => Ok(entry),
            None => {
                let at = item.offset as usize;
                cursor.decoded += u64::from(item.len);
                decode_entry_in(
                    &cursor.buf[at..at + item.len as usize],
                    loaded.section.base_ts,
                    &loaded.section.prefixes,
                )
                .map(|(entry, _)| entry)
                .map_err(|e| ferrosa_common::Error::InvalidFormat(e.to_string()))
            }
        };
        let decoded = entry
            .and_then(|entry| entry_to_mutation(entry, &loaded.section))
            .and_then(super::super::transaction_record::decode);
        match decoded {
            Ok(mutations) => {
                self.transaction_entries
                    .extend(mutations.into_iter().enumerate().map(|(index, mutation)| {
                        (
                            CommitLogPosition {
                                offset: position.offset + index as u64,
                                ..position
                            },
                            mutation,
                        )
                    }))
            }
            Err(error) => {
                // The section verified, so these are the bytes written: a
                // format problem, skipped like a corrupt entry, never silently.
                self.rejected_records = true;
                tracing::error!(
                    segment_id,
                    offset = position.offset,
                    %error,
                    "commit log v2: a verified entry does not decode as a mutation; \
                     skipping it during replay"
                );
            }
        }
        Ok(Step::Progress)
    }

    /// Walks from the cursor to the next verified section and loads it,
    /// quarantining any damaged run on the way. `false`: nothing more until
    /// the file grows (unwritten zeros, a torn tail, or the end).
    fn load_next_section(&mut self, max_payload: usize) -> ferrosa_common::Result<bool> {
        // Each turn either loads a frame or consumes a non-empty run.
        loop {
            let at = self.cursor().next;
            if at >= self.file_len {
                return Ok(false);
            }
            let reason = match self.read_frame(at, max_payload)? {
                Ok(()) => return Ok(true),
                Err(reason) => reason,
            };
            match self.find_run_end(at, max_payload)? {
                RunEnd::Frame(end) => {
                    self.quarantine(at, end, &reason)?;
                    self.cursor().next = end;
                }
                RunEnd::Eof { all_zero: true } => return Ok(false),
                RunEnd::Eof { all_zero: false } => {
                    let run_len = self.file_len - at;
                    if self.is_torn_tail(at, run_len)? {
                        self.note_incomplete_tail(at, run_len);
                        return Ok(false);
                    }
                    self.quarantine(at, self.file_len, &reason)?;
                    self.cursor().next = self.file_len;
                    return Ok(false);
                }
            }
        }
    }

    /// Reads and verifies the frame at `at` into the section buffer; on
    /// success it is loaded and the cursor moves past it. The length is
    /// checked against the max section before anything past the prefix is
    /// read, so a damaged length can never size the buffer.
    fn read_frame(
        &mut self,
        at: u64,
        max_payload: usize,
    ) -> ferrosa_common::Result<Result<(), FrameError>> {
        let remaining = self.file_len - at;
        let mut prefix = [0u8; FRAME_PREFIX_LEN];
        if remaining < FRAME_PREFIX_LEN as u64 {
            return Ok(Err(FrameError::Truncated {
                need: FRAME_PREFIX_LEN as u64,
                have: remaining,
            }));
        }
        self.file.seek(SeekFrom::Start(at))?;
        self.file.read_exact(&mut prefix)?;
        if prefix[..4] != SYNC.to_le_bytes() {
            return Ok(Err(FrameError::Sync));
        }
        let limit = self.cursor().limit;
        let len = u32::from_le_bytes(prefix[4..8].try_into().expect("four bytes"));
        if len > limit {
            return Ok(Err(FrameError::Length {
                len: u64::from(len),
                limit,
            }));
        }
        let need = FRAME_PREFIX_LEN as u64 + u64::from(len);
        if need > remaining {
            return Ok(Err(FrameError::Truncated {
                need,
                have: remaining,
            }));
        }
        let segment_id = self.descriptor.segment_id;
        let cursor = self.v2.as_deref_mut().expect("a v2 reader");
        cursor.buf.clear();
        cursor.buf.reserve_exact(need as usize);
        cursor.buf.extend_from_slice(&prefix);
        cursor.buf.resize(need as usize, 0);
        cursor.note_peak();
        self.file.read_exact(&mut cursor.buf[FRAME_PREFIX_LEN..])?;
        let verified = match verify_frame(&cursor.buf, segment_id, limit, max_payload) {
            Ok(verified) => verified,
            Err(reason) => return Ok(Err(reason)),
        };
        cursor.decoded += verified
            .entries
            .iter()
            .filter(|e| e.entry.is_some())
            .map(|e| u64::from(e.len))
            .sum::<u64>();
        cursor.next = at + verified.len as u64;
        cursor.section = Some(LoadedSection {
            frame_at: at,
            section: verified.section,
            pending: verified.entries.into(),
        });
        Ok(Ok(()))
    }

    /// Follows the run starting at `start` in [`WINDOW`]-byte reads to the
    /// first later sync word that starts a verified frame, or to the end.
    fn find_run_end(&mut self, start: u64, max_payload: usize) -> ferrosa_common::Result<RunEnd> {
        let sync = SYNC.to_le_bytes();
        let mut all_zero = true;
        let mut at = start;
        // Each read covers WINDOW new bytes (plus 3 of overlap for a sync
        // word straddling two reads), so the loop ends at the file's end.
        while at < self.file_len {
            let n = (self.file_len - at).min(WINDOW as u64) as usize;
            let with_overlap = (self.file_len - at).min((WINDOW + sync.len() - 1) as u64) as usize;
            let mut window = std::mem::take(&mut self.cursor().window);
            window.resize(with_overlap, 0);
            self.cursor().window = window;
            self.cursor().note_peak();
            self.file.seek(SeekFrom::Start(at))?;
            let mut window = std::mem::take(&mut self.cursor().window);
            let read = self.file.read_exact(&mut window[..with_overlap]);
            let candidates: Vec<u64> = window[..with_overlap]
                .windows(sync.len())
                .enumerate()
                .filter(|(i, w)| *i < n && *w == sync)
                .map(|(i, _)| at + i as u64)
                .filter(|pos| *pos > start)
                .collect();
            all_zero &= window[..n].iter().all(|b| *b == 0);
            self.cursor().window = window;
            read?;
            for candidate in candidates {
                if self.read_frame(candidate, max_payload)?.is_ok() {
                    // Found; let the caller load it again from `candidate`
                    // after the run is quarantined.
                    self.cursor().section = None;
                    return Ok(RunEnd::Frame(candidate));
                }
            }
            at += n as u64;
        }
        Ok(RunEnd::Eof { all_zero })
    }

    fn is_torn_tail(&mut self, at: u64, run_len: u64) -> ferrosa_common::Result<bool> {
        let mut head = [0u8; 8];
        let n = run_len.min(8) as usize;
        self.file.seek(SeekFrom::Start(at))?;
        self.file.read_exact(&mut head[..n])?;
        Ok(is_torn_frame_head(&head[..n], run_len, self.cursor().limit))
    }

    fn note_incomplete_tail(&mut self, at: u64, len: u64) {
        self.incomplete_tail = true;
        INCOMPLETE_TAILS_TOTAL.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            segment_id = self.descriptor.segment_id,
            offset = at,
            bytes = len,
            "commit log v2: segment ends in a torn frame (a flush cut short); its bytes were \
             never acknowledged and are not applied; the segment is retained"
        );
    }

    /// Copies `[start, end)` byte for byte to its quarantine file in
    /// [`WINDOW`]-byte pieces, writes the report beside it, logs and counts
    /// it. Its entries are never applied.
    fn quarantine(
        &mut self,
        start: u64,
        end: u64,
        reason: &FrameError,
    ) -> ferrosa_common::Result<()> {
        self.rejected_records = true;
        let path = quarantine_path(&self.path, start);
        let len = end - start;
        self.copy_range(start, len, &path)?;
        // A section is at most one max section long, so salvage looks no
        // further; the rest of a longer run is in the file, not the report.
        let limit = self.cursor().limit;
        let salvage_len = len.min(FRAME_PREFIX_LEN as u64 + u64::from(limit)) as usize;
        let mut buf = std::mem::take(&mut self.cursor().buf);
        buf.clear();
        buf.reserve_exact(salvage_len);
        buf.resize(salvage_len, 0);
        self.cursor().buf = buf;
        self.cursor().note_peak();
        self.file.seek(SeekFrom::Start(start))?;
        let mut buf = std::mem::take(&mut self.cursor().buf);
        let read = self.file.read_exact(&mut buf);
        let (salvaged, base_ts) = salvage_walk(&buf);
        self.cursor().buf = buf;
        read?;
        let mut report = format!(
            "segment {}\noffset {start}\nbytes {len}\nreason {reason}\nclaimed base_ts \
             {base_ts:?}\nsalvage looked at the first {salvage_len} bytes\nentries the check \
             bytes walk (never applied; repair restores them from replicas):\n",
            self.descriptor.segment_id,
        );
        for entry in &salvaged {
            report.push_str(&format!("{} {}\n", start + entry.offset as u64, entry.len));
        }
        let mut report_path = path.clone().into_os_string();
        report_path.push(".report");
        let mut file = fs::File::create(PathBuf::from(report_path))?;
        file.write_all(report.as_bytes())?;
        file.sync_all()?;
        QUARANTINED_SECTIONS_TOTAL.fetch_add(1, Ordering::Relaxed);
        QUARANTINED_BYTES_TOTAL.fetch_add(len, Ordering::Relaxed);
        tracing::error!(
            segment_id = self.descriptor.segment_id,
            offset = start,
            bytes = len,
            %reason,
            salvageable_entries = salvaged.len(),
            quarantine = %path.display(),
            "commit log v2: section failed its check; copied to quarantine, not applied, \
             segment retained; replay continues at the next verified section"
        );
        Ok(())
    }

    /// Streams `len` bytes from `start` into a new, synced file at `path`.
    fn copy_range(
        &mut self,
        start: u64,
        len: u64,
        path: &std::path::Path,
    ) -> ferrosa_common::Result<()> {
        let mut out = fs::File::create(path)?;
        let mut window = std::mem::take(&mut self.cursor().window);
        window.resize(WINDOW.min(len as usize).max(window.len()), 0);
        self.cursor().window = window;
        self.cursor().note_peak();
        let mut window = std::mem::take(&mut self.cursor().window);
        self.file.seek(SeekFrom::Start(start))?;
        let mut left = len;
        let copied = (|| {
            // `left` shrinks by at least one byte each turn.
            while left > 0 {
                let n = left.min(window.len() as u64) as usize;
                self.file.read_exact(&mut window[..n])?;
                out.write_all(&window[..n])?;
                left -= n as u64;
            }
            out.sync_all()
        })();
        self.cursor().window = window;
        copied?;
        Ok(())
    }
}
