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

//! Module: Windowed, read-ahead positional reader for sequential SSTable scans.
//! Correctness: Correct when every `read_at` returns exactly the bytes the inner
//!   reader would (any offset, any length, EOF included), the number of inner reads
//!   for a sequential scan is bounded by `ceil(len / window)`, at most one inner read
//!   is ever in flight per reader, memory held is bounded by two windows (current +
//!   one prefetch), with payload buffers moved back for reuse, and an inner failure — foreground or on the prefetch thread —
//!   reaches the caller as an error.
//! Last revised: 2026-09-26
//! Last changed: New module — compaction input reads were one small `pread` per
//!   compression chunk with no read-ahead (CASSANDRA-15452), which is latency-bound
//!   on disaggregated storage.

use crate::io::ReadAt;
use ferrosa_common::Result;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

fn eof_error(at: u64, len: u64) -> ferrosa_common::Error {
    ferrosa_common::Error::Io(std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        format!("read-ahead: source ended at {at} but reported length {len}"),
    ))
}

/// Read `[pos, pos + min(window, len - pos))` from `inner` into `buf` (resized).
/// A source that ends early is `UnexpectedEof`, never a silently short window.
fn read_window<R: ReadAt + ?Sized>(
    inner: &R,
    len: u64,
    window: usize,
    pos: u64,
    buf: &mut Vec<u8>,
    fetched: &AtomicU64,
) -> Result<()> {
    let want = (len - pos).min(window as u64) as usize;
    buf.resize(want, 0);
    let mut filled = 0;
    while filled < want {
        let n = match inner.read_at(&mut buf[filled..], pos + filled as u64) {
            Ok(n) => n,
            Err(error) => {
                buf.clear();
                return Err(error);
            }
        };
        if n == 0 {
            buf.clear();
            return Err(eof_error(pos + filled as u64, len));
        }
        filled += n;
    }
    fetched.fetch_add(want as u64, Ordering::Relaxed);
    Ok(())
}

/// Bytes one [`ReadAheadReader`] fetched from the file it wraps, by cause.
/// A one-pass scan of an `n`-byte file should fetch about `n` bytes in all;
/// the excess is `discarded_prefetch_bytes + sparse_bytes` plus any window a
/// backward seek read again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScanReadStats {
    /// Bytes fetched as whole windows, in the foreground or by the prefetch
    /// thread, whether or not the scan went on to use them.
    pub window_bytes: u64,
    /// Bytes fetched around the window for a read it did not hold.
    pub sparse_bytes: u64,
    /// Bytes of prefetched windows thrown away because the next read was
    /// somewhere else.
    pub discarded_prefetch_bytes: u64,
}

impl ScanReadStats {
    /// Every byte fetched from the wrapped file.
    pub fn fetched_bytes(&self) -> u64 {
        self.window_bytes + self.sparse_bytes
    }
}

/// What the resident-first compaction cursors of one task read, by where the
/// bytes came from. Shared by every input cursor of the task; each cursor adds
/// to it as it loads chunks and, when it is dropped, adds what its cold source
/// fetched from the file.
#[derive(Debug, Default)]
pub struct CompactionInputCounters {
    resident_stored_bytes: AtomicU64,
    cold_stored_bytes: AtomicU64,
    window_bytes: AtomicU64,
    sparse_bytes: AtomicU64,
    discarded_prefetch_bytes: AtomicU64,
}

/// A reading of [`CompactionInputCounters`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactionInputStats {
    /// Stored bytes of the chunks taken from memory: no disk read.
    pub resident_stored_bytes: u64,
    /// Stored bytes of the chunks loaded from the cold source.
    pub cold_stored_bytes: u64,
    /// What the cold sources fetched from their files for those chunks.
    /// `fetched_bytes()` above `cold_stored_bytes` is input read more than once.
    pub cold_fetch: ScanReadStats,
}

impl CompactionInputCounters {
    pub(crate) fn add_resident(&self, stored_bytes: u64) {
        self.resident_stored_bytes
            .fetch_add(stored_bytes, Ordering::Relaxed);
    }

    pub(crate) fn add_cold(&self, stored_bytes: u64) {
        self.cold_stored_bytes
            .fetch_add(stored_bytes, Ordering::Relaxed);
    }

    pub(crate) fn add_cold_fetch(&self, fetch: ScanReadStats) {
        self.window_bytes
            .fetch_add(fetch.window_bytes, Ordering::Relaxed);
        self.sparse_bytes
            .fetch_add(fetch.sparse_bytes, Ordering::Relaxed);
        self.discarded_prefetch_bytes
            .fetch_add(fetch.discarded_prefetch_bytes, Ordering::Relaxed);
    }

    /// The totals so far. A cursor's cold fetches appear once it is dropped.
    pub fn snapshot(&self) -> CompactionInputStats {
        CompactionInputStats {
            resident_stored_bytes: self.resident_stored_bytes.load(Ordering::Relaxed),
            cold_stored_bytes: self.cold_stored_bytes.load(Ordering::Relaxed),
            cold_fetch: ScanReadStats {
                window_bytes: self.window_bytes.load(Ordering::Relaxed),
                sparse_bytes: self.sparse_bytes.load(Ordering::Relaxed),
                discarded_prefetch_bytes: self.discarded_prefetch_bytes.load(Ordering::Relaxed),
            },
        }
    }
}

#[derive(Default)]
struct Fetches {
    window_bytes: AtomicU64,
    sparse_bytes: AtomicU64,
    discarded_prefetch_bytes: AtomicU64,
}

/// The bytes currently buffered: `data` holds file bytes `[start, start + data.len())`.
struct Window {
    start: u64,
    data: Vec<u8>,
}

impl Window {
    fn slice_from(&self, pos: u64) -> Option<&[u8]> {
        let end = self.start + self.data.len() as u64;
        (pos >= self.start && pos < end).then(|| &self.data[(pos - self.start) as usize..])
    }
}

type Fetched = (u64, Vec<u8>, Result<()>);

/// One background thread that reads a requested window and sends it back. It runs
/// one request at a time, and the reader issues one request at a time, so at most
/// one prefetch is ever outstanding.
struct Worker {
    requests: Option<Sender<(u64, Vec<u8>)>>,
    responses: Receiver<Fetched>,
    handle: Option<JoinHandle<()>>,
}

impl Worker {
    // Pre-dates T-033's D7 channel discipline (crossbeam-only, blocking
    // select!/recv(), decisions.md). This is the separate B1 read-ahead
    // worker; T-033 only scopes ferrosa-sstable's pump.rs, so converting this
    // std::sync::mpsc usage to crossbeam belongs to whichever packet lands
    // B1's D7 alignment, not this one.
    #[allow(clippy::disallowed_methods)]
    fn spawn<R: ReadAt + Send + Sync + 'static>(
        inner: Arc<R>,
        len: u64,
        window: usize,
        fetches: Arc<Fetches>,
    ) -> Result<Self> {
        let (req_tx, req_rx) = channel::<(u64, Vec<u8>)>();
        let (resp_tx, resp_rx) = channel::<Fetched>();
        let handle = std::thread::Builder::new()
            .name("sstable-readahead".into())
            .spawn(move || {
                while let Ok((pos, mut buffer)) = req_rx.recv() {
                    let result = read_window(
                        &*inner,
                        len,
                        window,
                        pos,
                        &mut buffer,
                        &fetches.window_bytes,
                    );
                    // Return the same allocation on success or failure. If the
                    // reader has gone away, SendError drops it deliberately.
                    if resp_tx.send((pos, buffer, result)).is_err() {
                        break;
                    }
                }
            })?;
        Ok(Self {
            requests: Some(req_tx),
            responses: resp_rx,
            handle: Some(handle),
        })
    }

    // The `Err` hands the caller's buffer back so it is reused, not dropped;
    // it only fires when the prefetch worker is gone, never per block.
    #[allow(clippy::result_large_err)]
    fn request(
        &self,
        pos: u64,
        buffer: Vec<u8>,
    ) -> std::result::Result<(), (ferrosa_common::Error, Vec<u8>)> {
        self.requests
            .as_ref()
            .expect("requests sender present until drop")
            .send((pos, buffer))
            .map_err(|error| (worker_gone(), error.0 .1))
    }

    fn take_response(&self) -> Result<Fetched> {
        self.responses.recv().map_err(|_| worker_gone())
    }
}

fn worker_gone() -> ferrosa_common::Error {
    ferrosa_common::Error::Io(std::io::Error::other(
        "read-ahead worker exited unexpectedly",
    ))
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Closing the request channel ends the worker loop after its current read.
        drop(self.requests.take());
        if let Some(handle) = self.handle.take() {
            if handle.join().is_err() {
                tracing::error!("read-ahead worker panicked");
            }
        }
    }
}

struct State {
    window: Window,
    /// Start offset of the window the worker is currently reading, if any.
    pending: Option<u64>,
    /// The second payload buffer, moved into each prefetch request.
    spare: Option<Vec<u8>>,
    worker: Option<Worker>,
}

/// Wraps a [`ReadAt`] with a single bounded window so a sequential scan issues one
/// large inner read per window instead of one per caller read.
///
/// The wrapped file must be immutable (SSTable components are): `len` is read once
/// at construction. A source that returns fewer bytes than its own `len()` promised
/// is reported as `UnexpectedEof`, never padded or truncated silently.
pub struct ReadAheadReader<R: ReadAt> {
    inner: Arc<R>,
    len: u64,
    window: usize,
    state: Mutex<State>,
    prefetch_hits: AtomicU64,
    fetches: Arc<Fetches>,
}

impl<R: ReadAt> ReadAheadReader<R> {
    /// Build a reader whose window is `window` bytes. `window` must be non-zero.
    pub fn new(inner: R, window: usize) -> Result<Self> {
        Self::build(inner, window, |_, _, _, _| Ok(None))
    }

    fn build(
        inner: R,
        window: usize,
        make_worker: impl FnOnce(&Arc<R>, u64, usize, &Arc<Fetches>) -> Result<Option<Worker>>,
    ) -> Result<Self> {
        if window == 0 {
            return Err(ferrosa_common::Error::InvalidData(
                "ReadAheadReader window must be non-zero".into(),
            ));
        }
        let len = inner.len()?;
        let inner = Arc::new(inner);
        let fetches = Arc::new(Fetches::default());
        let worker = make_worker(&inner, len, window, &fetches)?;
        let capacity = len.min(window as u64) as usize;
        let spare = worker.as_ref().map(|_| Vec::with_capacity(capacity));
        Ok(Self {
            inner,
            len,
            window,
            state: Mutex::new(State {
                window: Window {
                    start: 0,
                    data: Vec::with_capacity(capacity),
                },
                pending: None,
                spare,
                worker,
            }),
            prefetch_hits: AtomicU64::new(0),
            fetches,
        })
    }

    /// What this reader has fetched from the wrapped file so far.
    pub fn read_stats(&self) -> ScanReadStats {
        ScanReadStats {
            window_bytes: self.fetches.window_bytes.load(Ordering::Relaxed),
            sparse_bytes: self.fetches.sparse_bytes.load(Ordering::Relaxed),
            discarded_prefetch_bytes: self
                .fetches
                .discarded_prefetch_bytes
                .load(Ordering::Relaxed),
        }
    }

    /// Windows served from a prefetch instead of a foreground read.
    pub fn prefetch_hits(&self) -> u64 {
        self.prefetch_hits.load(Ordering::Relaxed)
    }

    /// Make `state.window` start at `pos` (`pos < len`), from the outstanding
    /// prefetch when it is for `pos`, otherwise with a foreground read; then start
    /// prefetching the window after it.
    fn refill(&self, state: &mut State, pos: u64) -> Result<()> {
        let prefetched = match (state.pending.take(), state.worker.as_ref()) {
            (Some(expected), Some(worker)) => Some((expected, worker.take_response()?)),
            _ => None,
        };
        match prefetched {
            Some((expected, (_, buffer, result))) if expected == pos => {
                if let Err(error) = result {
                    state.spare = Some(buffer);
                    return Err(error);
                }
                self.prefetch_hits.fetch_add(1, Ordering::Relaxed);
                state.spare = Some(std::mem::replace(&mut state.window.data, buffer));
            }
            other => {
                if let Some((_, (_, buffer, result))) = other {
                    // A random seek drains its irrelevant prefetch, including
                    // any error, but retains the payload allocation for reuse.
                    if result.is_ok() {
                        self.fetches
                            .discarded_prefetch_bytes
                            .fetch_add(buffer.len() as u64, Ordering::Relaxed);
                    }
                    state.spare = Some(buffer);
                }
                read_window(
                    &*self.inner,
                    self.len,
                    self.window,
                    pos,
                    &mut state.window.data,
                    &self.fetches.window_bytes,
                )?;
            }
        }
        state.window.start = pos;
        let next = pos + state.window.data.len() as u64;
        if let Some(worker) = state.worker.as_ref() {
            if next < self.len {
                let spare = state.spare.take().ok_or_else(worker_gone)?;
                if let Err((error, spare)) = worker.request(next, spare) {
                    state.spare = Some(spare);
                    return Err(error);
                }
                state.pending = Some(next);
            }
        }
        Ok(())
    }
}

impl<R: ReadAt + Send + Sync + 'static> ReadAheadReader<R> {
    /// Like [`Self::new`], plus a background read of the *next* window while the
    /// caller consumes the current one. Holds at most two windows in memory.
    pub fn with_prefetch(inner: R, window: usize) -> Result<Self> {
        Self::build(inner, window, |inner, len, window, fetches| {
            Worker::spawn(Arc::clone(inner), len, window, Arc::clone(fetches)).map(Some)
        })
    }
}

impl<R: ReadAt> ReadAt for ReadAheadReader<R> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        if buf.is_empty() || offset >= self.len {
            return Ok(0);
        }
        let target = buf.len().min((self.len - offset) as usize);
        let mut state = self.state.lock().expect("read-ahead state poisoned");
        let mut copied = 0;
        while copied < target {
            let pos = offset + copied as u64;
            if state.window.slice_from(pos).is_none() {
                self.refill(&mut state, pos)?;
            }
            let avail = state
                .window
                .slice_from(pos)
                .expect("window covers pos after refill");
            let n = avail.len().min(target - copied);
            buf[copied..copied + n].copy_from_slice(&avail[..n]);
            copied += n;
        }
        Ok(copied)
    }

    fn read_at_sparse(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        if buf.is_empty() || offset >= self.len {
            return Ok(0);
        }
        let target = buf.len().min((self.len - offset) as usize);
        let state = self.state.lock().expect("read-ahead state poisoned");
        if let Some(cached) = state.window.slice_from(offset) {
            if cached.len() >= target {
                buf[..target].copy_from_slice(&cached[..target]);
                return Ok(target);
            }
        }
        // Metadata can jump past an entire payload and then revisit it. Keep
        // the sequential window and its outstanding prefetch for payload reads.
        drop(state);
        self.inner.read_exact_at(&mut buf[..target], offset)?;
        self.fetches
            .sparse_bytes
            .fetch_add(target as u64, Ordering::Relaxed);
        Ok(target)
    }

    fn len(&self) -> Result<u64> {
        Ok(self.len)
    }
}

/// Default read-ahead window for compaction input scans.
pub const DEFAULT_SCAN_WINDOW: usize = 1024 * 1024;

/// Largest accepted window; bounds per-input memory (two windows) so a typo cannot
/// allocate gigabytes per input.
pub const MAX_SCAN_WINDOW: usize = 256 * 1024 * 1024;

/// Parse `FERROSA_COMPACTION_READAHEAD_BYTES`. Absent ⇒ [`DEFAULT_SCAN_WINDOW`].
/// The result is rounded up to a whole [`crate::direct::MIN_BLOCK`]. Unparseable, zero
/// or oversized values are an `Err` describing the problem — the caller must log it
/// and choose the default visibly, never silently.
pub fn parse_scan_window(value: Option<&str>) -> std::result::Result<usize, String> {
    let Some(raw) = value else {
        return Ok(DEFAULT_SCAN_WINDOW);
    };
    let bytes: usize = raw
        .trim()
        .parse()
        .map_err(|e| format!("read-ahead window {raw:?} is not a byte count: {e}"))?;
    if bytes == 0 {
        return Err("read-ahead window must be non-zero".into());
    }
    if bytes > MAX_SCAN_WINDOW {
        return Err(format!(
            "read-ahead window {bytes} exceeds the {MAX_SCAN_WINDOW}-byte cap"
        ));
    }
    Ok(bytes.next_multiple_of(crate::direct::MIN_BLOCK))
}

#[cfg(test)]
mod tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;
    use proptest::prelude::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    /// Oracle-backed source that counts how it is called.
    struct CountingSource {
        data: Vec<u8>,
        reads: Arc<AtomicU64>,
        largest: Arc<AtomicU64>,
    }

    impl CountingSource {
        fn new(len: usize) -> (Self, Arc<AtomicU64>, Arc<AtomicU64>) {
            let reads = Arc::new(AtomicU64::new(0));
            let largest = Arc::new(AtomicU64::new(0));
            let data = (0..len).map(|i| (i * 31 % 251) as u8).collect();
            (
                Self {
                    data,
                    reads: Arc::clone(&reads),
                    largest: Arc::clone(&largest),
                },
                reads,
                largest,
            )
        }
    }

    impl ReadAt for CountingSource {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.largest.fetch_max(buf.len() as u64, Ordering::SeqCst);
            self.data.as_slice().read_at(buf, offset)
        }

        fn len(&self) -> Result<u64> {
            Ok(self.data.len() as u64)
        }
    }

    #[test]
    fn scan_window_parsing_is_strict_and_block_aligned() {
        assert_eq!(parse_scan_window(None), Ok(DEFAULT_SCAN_WINDOW));
        assert_eq!(parse_scan_window(Some("4194304")), Ok(4 * 1024 * 1024));
        assert_eq!(parse_scan_window(Some(" 8192 ")), Ok(8192));
        assert_eq!(
            parse_scan_window(Some("1000")),
            Ok(4096),
            "rounds up to a block"
        );
        assert!(parse_scan_window(Some("0")).is_err());
        assert!(parse_scan_window(Some("lots")).is_err());
        assert!(parse_scan_window(Some("-5")).is_err());
        assert!(parse_scan_window(Some(&(MAX_SCAN_WINDOW + 1).to_string())).is_err());
        assert_eq!(
            parse_scan_window(Some(&MAX_SCAN_WINDOW.to_string())),
            Ok(MAX_SCAN_WINDOW)
        );
    }

    #[test]
    fn zero_window_is_rejected() {
        let (src, _, _) = CountingSource::new(10);
        assert!(ReadAheadReader::new(src, 0).is_err());
    }

    #[test]
    fn sequential_scan_is_byte_exact_with_one_inner_read_per_window() {
        let (src, reads, _) = CountingSource::new(10_000);
        let oracle = src.data.clone();
        let r = ReadAheadReader::new(src, 1024).expect("new");
        let mut out = Vec::new();
        let mut buf = [0u8; 100];
        let mut off = 0u64;
        loop {
            let n = r.read_at(&mut buf, off).expect("read");
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
            off += n as u64;
        }
        assert_eq!(out, oracle);
        // ceil(10_000 / 1024) = 10 windows; the final EOF probe is served from the
        // already-known length and must not hit the source again.
        assert_eq!(reads.load(Ordering::SeqCst), 10);
    }

    #[test]
    fn inner_reads_never_exceed_the_window() {
        let (src, _, largest) = CountingSource::new(5_000);
        let r = ReadAheadReader::new(src, 512).expect("new");
        let mut big = vec![0u8; 4_000];
        // A caller read larger than the window is still served, in window steps.
        assert_eq!(r.read_at(&mut big, 0).expect("read"), 4_000);
        assert!(largest.load(Ordering::SeqCst) <= 512);
    }

    #[test]
    fn eof_semantics_match_the_inner_reader() {
        let (src, _, _) = CountingSource::new(1_000);
        let oracle = src.data.clone();
        let r = ReadAheadReader::new(src, 256).expect("new");
        let mut buf = [0u8; 64];
        assert_eq!(r.read_at(&mut buf, 990).expect("tail"), 10);
        assert_eq!(&buf[..10], &oracle[990..]);
        assert_eq!(r.read_at(&mut buf, 1_000).expect("at eof"), 0);
        assert_eq!(r.read_at(&mut buf, 5_000).expect("past eof"), 0);
        assert_eq!(r.read_at(&mut [], 10).expect("empty buf"), 0);
        assert_eq!(r.len().expect("len"), 1_000);
    }

    /// Source that tracks concurrent in-flight reads and can be told to fail.
    struct ProbeSource {
        data: Vec<u8>,
        in_flight: Arc<AtomicU64>,
        max_in_flight: Arc<AtomicU64>,
        fail_at_or_after: Option<u64>,
    }

    impl ReadAt for ProbeSource {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(now, Ordering::SeqCst);
            let out = match self.fail_at_or_after {
                Some(limit) if offset >= limit => Err(ferrosa_common::Error::Io(
                    std::io::Error::other("injected source failure"),
                )),
                _ => self.data.as_slice().read_at(buf, offset),
            };
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            out
        }

        fn len(&self) -> Result<u64> {
            Ok(self.data.len() as u64)
        }
    }

    fn probe(len: usize, fail_at: Option<u64>) -> (ProbeSource, Arc<AtomicU64>) {
        let max = Arc::new(AtomicU64::new(0));
        let src = ProbeSource {
            data: (0..len).map(|i| (i * 17 % 253) as u8).collect(),
            in_flight: Arc::new(AtomicU64::new(0)),
            max_in_flight: Arc::clone(&max),
            fail_at_or_after: fail_at,
        };
        (src, max)
    }

    fn scan_all<R: ReadAt>(r: &R, step: usize) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut buf = vec![0u8; step];
        let mut off = 0u64;
        loop {
            let n = r.read_at(&mut buf, off)?;
            if n == 0 {
                return Ok(out);
            }
            out.extend_from_slice(&buf[..n]);
            off += n as u64;
        }
    }

    #[test]
    fn prefetch_serves_every_window_after_the_first() {
        let (src, _) = probe(10_000, None);
        let oracle = src.data.clone();
        let r = ReadAheadReader::with_prefetch(src, 1024).expect("new");
        assert_eq!(scan_all(&r, 100).expect("scan"), oracle);
        // 10 windows: window 0 is a foreground read, windows 1..=9 were prefetched.
        assert_eq!(r.prefetch_hits(), 9);
    }

    #[test]
    fn at_most_one_read_is_ever_in_flight() {
        let (src, max_in_flight) = probe(20_000, None);
        let r = ReadAheadReader::with_prefetch(src, 512).expect("new");
        scan_all(&r, 300).expect("scan");
        assert_eq!(max_in_flight.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_failure_on_the_prefetch_thread_reaches_the_caller() {
        let (src, _) = probe(4_096, Some(1_024));
        let r = ReadAheadReader::with_prefetch(src, 1_024).expect("new");
        let err = scan_all(&r, 128).expect_err("second window must fail loudly");
        assert!(err.to_string().contains("injected source failure"), "{err}");
    }

    #[test]
    fn sparse_failure_preserves_the_sequential_prefetch() {
        let (src, _) = probe(8_192, Some(4_096));
        let oracle = src.data[..4_096].to_vec();
        let r = ReadAheadReader::with_prefetch(src, 1_024).unwrap();
        let mut byte = [0u8; 1];
        r.read_exact_at(&mut byte, 0).unwrap();
        let error = r.read_at_sparse(&mut byte, 4_096).unwrap_err();
        assert!(error.to_string().contains("injected source failure"));
        let mut block = [0u8; 1_024];
        for (i, expected) in oracle.chunks(1_024).enumerate() {
            r.read_exact_at(&mut block, (i * 1_024) as u64).unwrap();
            assert_eq!(block.as_slice(), expected);
        }
        assert_eq!(r.prefetch_hits(), 3);
        assert!(r
            .read_at(&mut byte, 4_096)
            .unwrap_err()
            .to_string()
            .contains("injected source failure"));
    }

    #[test]
    fn dropping_the_reader_stops_the_worker_and_releases_the_source() {
        let (src, _) = probe(8_192, None);
        let shared = Arc::new(src);
        struct Shared(Arc<ProbeSource>);
        impl ReadAt for Shared {
            fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
                self.0.read_at(buf, offset)
            }
            fn len(&self) -> Result<u64> {
                self.0.len()
            }
        }
        let r = ReadAheadReader::with_prefetch(Shared(Arc::clone(&shared)), 1_024).expect("new");
        let mut buf = [0u8; 10];
        r.read_at(&mut buf, 0).expect("read"); // leaves a prefetch outstanding
        drop(r);
        assert_eq!(Arc::strong_count(&shared), 1, "worker must have exited");
    }

    proptest! {
        #[test]
        fn prefetching_reader_matches_the_oracle_for_any_access_pattern(
            len in 0usize..6_000,
            window in 1usize..1_024,
            reads in prop::collection::vec((0u64..7_000, 0usize..2_000), 1..30),
        ) {
            let (src, _) = probe(len, None);
            let oracle = src.data.clone();
            let r = ReadAheadReader::with_prefetch(src, window).expect("new");
            for (off, want) in reads {
                let mut got = vec![0u8; want];
                let n = r.read_at(&mut got, off).expect("read");
                let mut expect = vec![0u8; want];
                let m = oracle.as_slice().read_at(&mut expect, off).expect("oracle");
                prop_assert_eq!(n, m);
                prop_assert_eq!(&got[..n], &expect[..m]);
            }
        }
    }

    proptest! {
        #[test]
        fn any_read_matches_the_oracle(
            len in 0usize..6_000,
            window in 1usize..2_048,
            reads in prop::collection::vec((0u64..7_000, 0usize..3_000), 1..30),
        ) {
            let (src, _, _) = CountingSource::new(len);
            let oracle = src.data.clone();
            let r = ReadAheadReader::new(src, window).expect("new");
            for (off, want) in reads {
                let mut got = vec![0u8; want];
                let n = r.read_at(&mut got, off).expect("read");
                let mut expect = vec![0u8; want];
                let m = oracle.as_slice().read_at(&mut expect, off).expect("oracle");
                prop_assert_eq!(n, m);
                prop_assert_eq!(&got[..n], &expect[..m]);
            }
        }
    }
    include!("scan_backpressure_tests.rs");
}
