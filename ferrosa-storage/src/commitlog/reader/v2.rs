//! Module: the v2 (fnf-framed) half of [`SegmentReader`].
//! Correctness: only CRC-verified sections are applied; every other non-zero
//! byte is copied to a quarantine file, logged and counted, and the segment
//! is reported as holding rejected records so replay retains it (D3).
//! Last revised: 2026-12-12
//! Last changed: New (commit log v2, step P3).
//!
//! The reader scans the bytes from its next unread offset to the end of the
//! file with [`v2_codec::scan`], which resyncs on the sync word after a
//! failure. One scan holds those bytes in memory: at most one segment.

use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use super::super::config::CommitLogPosition;
use super::super::v2_codec::{salvage_walk, scan, FrameError, Piece, Section};
use super::super::v2_entry::entry_to_mutation;
use super::SegmentReader;

static QUARANTINED_SECTIONS_TOTAL: AtomicU64 = AtomicU64::new(0);
static QUARANTINED_BYTES_TOTAL: AtomicU64 = AtomicU64::new(0);
static INCOMPLETE_TAILS_TOTAL: AtomicU64 = AtomicU64::new(0);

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

impl SegmentReader {
    /// Scans what the file holds past the last scan, queueing every entry of
    /// each verified section and quarantining everything else. Sets
    /// `finished`; [`refresh`](Self::refresh) clears it for a tailing reader.
    pub(super) fn fill_v2(&mut self, start: u64) -> ferrosa_common::Result<()> {
        self.finished = true;
        if start >= self.file_len {
            return Ok(());
        }
        let len = usize::try_from(self.file_len - start).map_err(|_| {
            ferrosa_common::Error::InvalidFormat("commit-log segment exceeds memory".into())
        })?;
        let mut buf = vec![0u8; len];
        self.file.seek(SeekFrom::Start(start))?;
        self.file.read_exact(&mut buf)?;
        let limit = u32::try_from(self.file_len).unwrap_or(u32::MAX);
        let mut next = start;
        for piece in scan(&buf, self.descriptor.segment_id, limit) {
            let range = piece.range();
            let at = start + range.start as u64;
            match piece {
                Piece::Frame { section, .. } => {
                    self.queue_section(at, section);
                    next = start + range.end as u64;
                }
                Piece::Junk { reason, .. } => {
                    self.quarantine(at, &buf[range.clone()], &reason)?;
                    next = start + range.end as u64;
                }
                Piece::IncompleteTail { len, .. } => {
                    self.incomplete_tail = true;
                    INCOMPLETE_TAILS_TOTAL.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        segment_id = self.descriptor.segment_id,
                        offset = at,
                        bytes = len,
                        "commit log v2: segment ends in a torn frame (a flush cut short); \
                         its bytes were never acknowledged and are not applied; the segment \
                         is retained"
                    );
                    break;
                }
                Piece::Unwritten { .. } => break,
            }
        }
        self.v2_next = Some(next);
        Ok(())
    }

    /// Queues the entries of a verified section in offset order.
    fn queue_section(&mut self, frame_at: u64, mut section: Section) {
        let entries = std::mem::take(&mut section.entries);
        for (offset, entry) in entries {
            let position = CommitLogPosition {
                segment_id: self.descriptor.segment_id,
                offset: frame_at + u64::from(offset),
            };
            let decoded = entry_to_mutation(entry, &section)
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
                        segment_id = self.descriptor.segment_id,
                        offset = position.offset,
                        %error,
                        "commit log v2: a verified entry does not decode as a mutation; \
                         skipping it during replay"
                    );
                }
            }
        }
    }

    /// Copies a damaged run byte for byte to its quarantine file, writes the
    /// report beside it, logs and counts it. Its entries are never applied.
    fn quarantine(
        &mut self,
        offset: u64,
        bytes: &[u8],
        reason: &FrameError,
    ) -> ferrosa_common::Result<()> {
        self.rejected_records = true;
        let path = quarantine_path(&self.path, offset);
        write_synced(&path, bytes)?;
        let (salvaged, base_ts) = salvage_walk(bytes);
        let mut report = format!(
            "segment {}\noffset {offset}\nbytes {}\nreason {reason}\nclaimed base_ts {base_ts:?}\n\
             entries the check bytes walk (never applied; repair restores them from replicas):\n",
            self.descriptor.segment_id,
            bytes.len()
        );
        for entry in &salvaged {
            report.push_str(&format!("{} {}\n", offset + entry.offset as u64, entry.len));
        }
        let mut report_path = path.clone().into_os_string();
        report_path.push(".report");
        write_synced(&PathBuf::from(report_path), report.as_bytes())?;
        QUARANTINED_SECTIONS_TOTAL.fetch_add(1, Ordering::Relaxed);
        QUARANTINED_BYTES_TOTAL.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        tracing::error!(
            segment_id = self.descriptor.segment_id,
            offset,
            bytes = bytes.len(),
            %reason,
            salvageable_entries = salvaged.len(),
            quarantine = %path.display(),
            "commit log v2: section failed its check; copied to quarantine, not applied, \
             segment retained; replay continues at the next verified section"
        );
        Ok(())
    }
}

fn write_synced(path: &std::path::Path, bytes: &[u8]) -> ferrosa_common::Result<()> {
    let mut file = fs::File::create(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}
