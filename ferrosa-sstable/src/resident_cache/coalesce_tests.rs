//! Chunk-load coalescing: single-flight, merged adjacent misses, read-ahead,
//! failure fan-out, takeover, waiter cap, and no lock across the device read
//! (t_2aa63e9e).

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]
// Test scaffolding: `thread::sleep` simulates device latency and paces the
// setup of races; one `mpsc` channel bounds a wait with a timeout. Neither is
// a pump wait (the reason clippy.toml bans them).
#![allow(clippy::disallowed_methods)]

use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::time::{Duration, Instant};

const CHUNK: usize = 4096;

/// The deterministic bytes of chunk `c` (offset-dependent, so a reader given
/// another chunk's bytes, or bytes from the wrong offset, is caught).
fn expected(c: usize) -> Vec<u8> {
    (0..CHUNK)
        .map(|i| ((c * 131 + i * 7) % 251) as u8)
        .collect()
}

/// Room for several concurrent arena maps (each up to 2 MiB) beside the
/// directory, so a test of coalescing never sees an admission refusal.
/// 4 MiB refused one of three concurrent first loads under load.
const TEST_CACHE_BYTES: u64 = 64 * 1024 * 1024;

/// An in-memory "file" of `chunks` uncompressed chunks with device hooks:
/// counts reads, records each read's extent, can stall or fail reads.
struct TestSource {
    chunks: usize,
    file: Vec<u8>,
    reads: AtomicUsize,
    /// `(offset, len)` of every device read, in order.
    extents: Mutex<Vec<(u64, usize)>>,
    /// While set, every device read spins until it is cleared.
    stall: AtomicBool,
    /// Reads that entered and are stalled now.
    stalled: AtomicUsize,
    fail: AtomicBool,
    panic_once: AtomicBool,
}

impl TestSource {
    fn new(chunks: usize) -> Self {
        Self {
            chunks,
            file: (0..chunks).flat_map(expected).collect(),
            reads: AtomicUsize::new(0),
            extents: Mutex::new(Vec::new()),
            stall: AtomicBool::new(false),
            stalled: AtomicUsize::new(0),
            fail: AtomicBool::new(false),
            panic_once: AtomicBool::new(false),
        }
    }

    fn device(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.extents.lock().unwrap().push((offset, buf.len()));
        if self.stall.load(Ordering::SeqCst) {
            self.stalled.fetch_add(1, Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_secs(20);
            while self.stall.load(Ordering::SeqCst) {
                assert!(Instant::now() < deadline, "stalled read never released");
                std::thread::sleep(Duration::from_millis(1));
            }
            self.stalled.fetch_sub(1, Ordering::SeqCst);
        }
        if self.panic_once.swap(false, Ordering::SeqCst) {
            panic!("controlled loader panic");
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(Error::Io(std::io::Error::other("injected device error")));
        }
        let start = offset as usize;
        buf.copy_from_slice(&self.file[start..start + buf.len()]);
        Ok(())
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

impl ChunkSource for TestSource {
    fn chunk_count(&self) -> usize {
        self.chunks
    }
    fn decoded_len(&self, _chunk: usize) -> usize {
        CHUNK
    }
    fn extent(&self, chunk: usize) -> Result<(u64, usize)> {
        Ok(((chunk * CHUNK) as u64, CHUNK))
    }
    fn read_span(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.device(offset, buf)
    }
    fn decode(&self, _chunk: usize, raw: &[u8], out: &mut [u8]) -> Result<usize> {
        out[..raw.len()].copy_from_slice(raw);
        Ok(raw.len())
    }
    fn load_one(&self, chunk: usize, out: &mut [u8]) -> Result<usize> {
        self.device((chunk * CHUNK) as u64, out)?;
        Ok(out.len())
    }
}

fn merging(window_ms: u64, span_chunks: usize, gap_chunks: usize) -> Coalesce {
    Coalesce {
        window: Duration::from_millis(window_ms),
        max_span_bytes: span_chunks * CHUNK,
        max_gap_bytes: gap_chunks * CHUNK,
        read_ahead_chunks: 0,
        warm: false,
    }
}

fn wait_until(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// N concurrent readers of one cold chunk: exactly one device read, every
/// reader gets the chunk's own bytes.
#[test]
fn concurrent_misses_on_one_chunk_cause_one_device_read() {
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = Arc::new(cache.handle());
    let source = Arc::new(TestSource::new(16));
    source.stall.store(true, Ordering::SeqCst);
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let (reader, source) = (Arc::clone(&reader), Arc::clone(&source));
            std::thread::spawn(move || {
                reader
                    .load_from(5, &*source, Coalesce::SINGLE_FLIGHT)
                    .unwrap()
                    .expect("admitted")
                    .as_ref()
                    .to_vec()
            })
        })
        .collect();
    wait_until("the leader to stall", || {
        source.stalled.load(Ordering::SeqCst) == 1
    });
    wait_until("followers to wait", || {
        reader.owner.flights.in_flight() == 1
            && threads.iter().filter(|t| !t.is_finished()).count() == 8
    });
    std::thread::sleep(Duration::from_millis(50));
    source.stall.store(false, Ordering::SeqCst);
    for thread in threads {
        assert_eq!(thread.join().unwrap(), expected(5));
    }
    assert_eq!(source.reads(), 1, "single-flight: one device read");
    let stats = cache.stats();
    assert_eq!(stats.device_reads, 1, "{stats:?}");
    assert_eq!(stats.duplicate_loads, 0, "{stats:?}");
    assert!(stats.coalesced_waits >= 1, "{stats:?}");
}

/// The same through the closure API every older caller uses.
#[test]
fn concurrent_closure_loads_of_one_chunk_run_the_loader_once() {
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = Arc::new(cache.handle());
    let calls = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(std::sync::Barrier::new(6));
    let threads: Vec<_> = (0..6)
        .map(|_| {
            let (reader, calls, barrier) = (
                Arc::clone(&reader),
                Arc::clone(&calls),
                Arc::clone(&barrier),
            );
            std::thread::spawn(move || {
                barrier.wait();
                reader
                    .load(9, CHUNK, |b| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(200));
                        b.copy_from_slice(&expected(9));
                        Ok(b.len())
                    })
                    .unwrap()
                    .unwrap()
                    .as_ref()
                    .to_vec()
            })
        })
        .collect();
    for thread in threads {
        assert_eq!(thread.join().unwrap(), expected(9));
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the loader ran more than once"
    );
}

/// Misses on adjacent chunks that arrive inside the leader's window become
/// one device read; every reader gets exactly its own chunk.
#[test]
fn adjacent_misses_in_the_window_merge_into_one_read() {
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = Arc::new(cache.handle());
    let source = Arc::new(TestSource::new(16));
    // A long window: the joiners must arrive inside it even when the host is
    // loaded (300 ms missed about one run in ten beside a parallel suite).
    let config = merging(1500, 8, 1);
    let leader = {
        let (reader, source) = (Arc::clone(&reader), Arc::clone(&source));
        std::thread::spawn(move || {
            reader
                .load_from(4, &*source, config)
                .unwrap()
                .unwrap()
                .as_ref()
                .to_vec()
        })
    };
    wait_until("the leader to open its gather", || {
        reader.owner.flights.in_flight() == 1
    });
    // Chunk 5 must join before chunk 7 asks. The gather admits a chunk at
    // most one chunk away from what it already holds: 7 is two away from
    // 4..=4 and one away from 4..=5. Started together, 7 sometimes asked
    // first, was refused, and led a read of its own (t_02a1c01d).
    let mut joiners = Vec::new();
    for (c, in_flight) in [(5usize, 2usize), (7, 3)] {
        let (joining, source) = (Arc::clone(&reader), Arc::clone(&source));
        joiners.push(std::thread::spawn(move || {
            (
                c,
                joining
                    .load_from(c, &*source, config)
                    .unwrap()
                    .unwrap()
                    .as_ref()
                    .to_vec(),
            )
        }));
        wait_until("the joiner to take its place in the gather", || {
            reader.owner.flights.in_flight() == in_flight
        });
    }
    assert_eq!(leader.join().unwrap(), expected(4));
    for joiner in joiners {
        let (c, bytes) = joiner.join().unwrap();
        assert_eq!(bytes, expected(c), "chunk {c} got another range's bytes");
    }
    assert_eq!(source.reads(), 1, "one merged read for chunks 4, 5 and 7");
    assert_eq!(
        source.extents.lock().unwrap()[0],
        ((4 * CHUNK) as u64, 4 * CHUNK),
        "the read covers 4..=7, gap chunk 6 included"
    );
    let stats = cache.stats();
    assert_eq!(
        (stats.merged_reads, stats.merged_chunks),
        (1, 3),
        "{stats:?}"
    );
    // The gap chunk was read anyway: it is published (speculatively), with
    // its own bytes, so it is never fetched a second time.
    assert_eq!(
        reader.get(6).expect("gap chunk").as_ref(),
        expected(6).as_slice()
    );
    assert_eq!(stats.read_ahead_chunks, 1, "{stats:?}");
}

/// Span and gap caps bound a merged read: a chunk outside them leads its own.
#[test]
fn a_miss_beyond_the_span_or_gap_cap_reads_separately() {
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = Arc::new(cache.handle());
    let source = Arc::new(TestSource::new(32));
    let config = merging(300, 2, 0);
    let leader = {
        let (reader, source) = (Arc::clone(&reader), Arc::clone(&source));
        std::thread::spawn(move || {
            reader
                .load_from(10, &*source, config)
                .unwrap()
                .unwrap()
                .as_ref()
                .to_vec()
        })
    };
    wait_until("the leader to open its gather", || {
        reader.owner.flights.in_flight() == 1
    });
    let others: Vec<_> = [11usize, 12, 14]
        .into_iter()
        .map(|c| {
            let (reader, source) = (Arc::clone(&reader), Arc::clone(&source));
            std::thread::spawn(move || {
                (
                    c,
                    reader
                        .load_from(c, &*source, config)
                        .unwrap()
                        .unwrap()
                        .as_ref()
                        .to_vec(),
                )
            })
        })
        .collect();
    assert_eq!(leader.join().unwrap(), expected(10));
    for other in others {
        let (c, bytes) = other.join().unwrap();
        assert_eq!(bytes, expected(c));
    }
    for (offset, len) in source.extents.lock().unwrap().iter() {
        assert!(
            *len <= 2 * CHUNK,
            "read at {offset} of {len} bytes exceeds the span cap"
        );
    }
    assert!(
        source.reads() >= 2,
        "chunks 12 and 14 cannot join a 2-chunk span at 10"
    );
}

/// A failed load fails every waiter it covered with an error, never with
/// empty data, and is not cached: the next read loads again.
#[test]
fn a_failed_load_fails_every_waiter_and_is_not_cached() {
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = Arc::new(cache.handle());
    let source = Arc::new(TestSource::new(16));
    source.fail.store(true, Ordering::SeqCst);
    source.stall.store(true, Ordering::SeqCst);
    let config = merging(200, 8, 0);
    let threads: Vec<_> = [3usize, 3, 3, 4]
        .into_iter()
        .map(|c| {
            let (reader, source) = (Arc::clone(&reader), Arc::clone(&source));
            std::thread::spawn(move || reader.load_from(c, &*source, config).map(|v| v.is_some()))
        })
        .collect();
    wait_until("a read to stall", || {
        source.stalled.load(Ordering::SeqCst) >= 1
    });
    std::thread::sleep(Duration::from_millis(100));
    source.stall.store(false, Ordering::SeqCst);
    for thread in threads {
        let error = thread
            .join()
            .unwrap()
            .expect_err("a failed load must surface as an error");
        assert!(
            error.to_string().contains("injected device error"),
            "{error}"
        );
    }
    source.fail.store(false, Ordering::SeqCst);
    let bytes = reader.load_from(3, &*source, config).unwrap().unwrap();
    assert_eq!(bytes.as_ref(), expected(3).as_slice());
}

/// A leader that unwinds mid-load abandons its flight: followers do not
/// hang, one of them takes over, and all get the right bytes.
#[test]
fn a_leader_that_panics_is_taken_over_by_a_follower() {
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = Arc::new(cache.handle());
    let source = Arc::new(TestSource::new(16));
    source.stall.store(true, Ordering::SeqCst);
    source.panic_once.store(true, Ordering::SeqCst);
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let (reader, source) = (Arc::clone(&reader), Arc::clone(&source));
            std::thread::spawn(move || {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    reader
                        .load_from(2, &*source, Coalesce::SINGLE_FLIGHT)
                        .unwrap()
                        .unwrap()
                        .as_ref()
                        .to_vec()
                }))
            })
        })
        .collect();
    wait_until("the leader to stall", || {
        source.stalled.load(Ordering::SeqCst) == 1
    });
    std::thread::sleep(Duration::from_millis(50));
    source.stall.store(false, Ordering::SeqCst);
    let mut panicked = 0;
    for thread in threads {
        match thread.join().unwrap() {
            Ok(bytes) => assert_eq!(bytes, expected(2)),
            Err(_) => panicked += 1,
        }
    }
    assert_eq!(panicked, 1, "only the leader panics; followers take over");
    assert_eq!(
        source.reads(),
        2,
        "the abandoned read, then one takeover read"
    );
    assert_eq!(reader.owner.flights.in_flight(), 0);
}

/// Waiters per load are capped: the overflow reads uncached (`Ok(None)`),
/// counted, and the capped waiters still get the bytes.
#[test]
fn waiters_over_the_cap_read_uncached_and_are_counted() {
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = Arc::new(cache.handle_with_waiters(1));
    let source = Arc::new(TestSource::new(16));
    source.stall.store(true, Ordering::SeqCst);
    let spawn = |reader: &Arc<CacheHandle>, source: &Arc<TestSource>| {
        let (reader, source) = (Arc::clone(reader), Arc::clone(source));
        std::thread::spawn(move || {
            reader
                .load_from(1, &*source, Coalesce::SINGLE_FLIGHT)
                .unwrap()
                .map(|b| b.as_ref().to_vec())
        })
    };
    let leader = spawn(&reader, &source);
    wait_until("the leader to stall", || {
        source.stalled.load(Ordering::SeqCst) == 1
    });
    let follower = spawn(&reader, &source);
    std::thread::sleep(Duration::from_millis(50));
    let overflow = spawn(&reader, &source).join().unwrap();
    assert_eq!(
        overflow, None,
        "a caller over the waiter cap reads uncached"
    );
    assert_eq!(cache.stats().waiter_overflows, 1);
    source.stall.store(false, Ordering::SeqCst);
    assert_eq!(leader.join().unwrap(), Some(expected(1)));
    assert_eq!(follower.join().unwrap(), Some(expected(1)));
}

/// No lock is held across the device read: while one read is stalled on the
/// "device", a hit on the same reader, a load of a far chunk of the same
/// reader, and a load on another reader all complete.
#[test]
fn a_stalled_device_read_holds_no_lock_other_reads_need() {
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = Arc::new(cache.handle());
    let other = Arc::new(cache.handle());
    let source = Arc::new(TestSource::new(64));
    reader
        .load_from(0, &*source, Coalesce::SINGLE_FLIGHT)
        .unwrap()
        .unwrap();
    source.stall.store(true, Ordering::SeqCst);
    // One stalled single-chunk read and one stalled merged (read-ahead) read.
    let read_ahead = Coalesce {
        read_ahead_chunks: 2,
        ..merging(0, 8, 1)
    };
    let stalled: Vec<_> = [(10, merging(0, 8, 1)), (20, read_ahead)]
        .into_iter()
        .map(|(chunk, config)| {
            let (reader, source) = (Arc::clone(&reader), Arc::clone(&source));
            std::thread::spawn(move || reader.load_from(chunk, &*source, config).unwrap().is_some())
        })
        .collect();
    wait_until("both reads to stall", || {
        source.stalled.load(Ordering::SeqCst) == 2
    });

    let free = Arc::new(TestSource::new(64));
    let (tx, rx) = std::sync::mpsc::channel();
    {
        let (reader, other, free) = (Arc::clone(&reader), Arc::clone(&other), Arc::clone(&free));
        std::thread::spawn(move || {
            let hit = reader.get(0).is_some();
            let far = reader
                .load_from(40, &*free, Coalesce::SINGLE_FLIGHT)
                .unwrap()
                .is_some();
            let elsewhere = other
                .load_from(10, &*free, Coalesce::SINGLE_FLIGHT)
                .unwrap()
                .is_some();
            tx.send((hit, far, elsewhere)).unwrap();
        });
    }
    let outcome = rx.recv_timeout(Duration::from_secs(3));
    source.stall.store(false, Ordering::SeqCst);
    for read in stalled {
        assert!(read.join().unwrap());
    }
    assert_eq!(
        outcome.expect("a read waited on a lock held across another read's device I/O"),
        (true, true, true)
    );
}

/// Read-ahead pulls the following chunks in with the miss, in one read; the
/// prefetched chunks are hits later, and bytes never read are counted unused.
#[test]
fn read_ahead_loads_following_chunks_in_the_same_read() {
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = cache.handle();
    let source = TestSource::new(16);
    let config = Coalesce {
        read_ahead_chunks: 2,
        ..merging(0, 8, 0)
    };
    let bytes = reader.load_from(3, &source, config).unwrap().unwrap();
    assert_eq!(bytes.as_ref(), expected(3).as_slice());
    assert_eq!(source.reads(), 1);
    assert_eq!(
        source.extents.lock().unwrap()[0],
        ((3 * CHUNK) as u64, 3 * CHUNK)
    );
    assert_eq!(
        reader.get(4).expect("read ahead").as_ref(),
        expected(4).as_slice()
    );
    let stats = cache.stats();
    assert_eq!(stats.read_ahead_chunks, 2, "{stats:?}");
    assert_eq!(
        stats.used_loaded_bytes,
        2 * CHUNK as u64,
        "chunk 3 and the hit on 4"
    );
    drop(reader);
    assert_eq!(
        cache.stats().unused_dropped_bytes,
        CHUNK as u64,
        "chunk 5 never read"
    );
    // Read-ahead never runs past the file's end.
    let reader = cache.handle();
    reader.load_from(15, &source, config).unwrap().unwrap();
    assert_eq!(
        source.extents.lock().unwrap()[1],
        ((15 * CHUNK) as u64, CHUNK)
    );
}

/// Eviction racing a waiter: bytes handed to a follower stay valid and
/// correct even when the entry is evicted before the follower reads them.
#[test]
fn a_waiter_keeps_correct_bytes_when_the_entry_is_evicted() {
    // A small cache: loading every chunk of a 256-chunk file evicts.
    let cache = ResidentCache::new(256 * 1024).unwrap();
    let reader = Arc::new(cache.handle());
    let source = Arc::new(TestSource::new(256));
    source.stall.store(true, Ordering::SeqCst);
    let waiters: Vec<_> = (0..3)
        .map(|_| {
            let (reader, source) = (Arc::clone(&reader), Arc::clone(&source));
            std::thread::spawn(move || {
                reader
                    .load_from(0, &*source, Coalesce::SINGLE_FLIGHT)
                    .unwrap()
            })
        })
        .collect();
    wait_until("the leader to stall", || {
        source.stalled.load(Ordering::SeqCst) == 1
    });
    std::thread::sleep(Duration::from_millis(30));
    source.stall.store(false, Ordering::SeqCst);
    for c in 1..256 {
        let _ = reader
            .load_from(c, &*source, Coalesce::SINGLE_FLIGHT)
            .unwrap();
    }
    for waiter in waiters {
        if let Some(bytes) = waiter.join().unwrap() {
            assert_eq!(bytes.as_ref(), expected(0).as_slice());
        }
    }
    assert!(
        cache.stats().evictions > 0,
        "the test must evict to mean anything"
    );
}

fn warm_config(span_chunks: usize) -> crate::resident_cache::WarmConfig {
    crate::resident_cache::WarmConfig {
        enabled: true,
        rate_bytes_per_sec: 1 << 40,
        max_bytes: 1 << 40,
        max_duration: Duration::from_secs(10),
        span_bytes: span_chunks * CHUNK,
    }
}

/// Warming loads every chunk, one device read per span, with each chunk's
/// own bytes; the chunks are speculative until read.
#[test]
fn warming_loads_every_chunk_in_span_reads() {
    use crate::resident_cache::WarmOutcome;
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = cache.handle();
    let source = TestSource::new(20);
    let report = reader.warm(&source, &warm_config(8));
    assert_eq!(report.outcome, WarmOutcome::Complete);
    assert_eq!((report.chunks, report.warmed_chunks), (20, 20));
    assert_eq!(source.reads(), 3, "20 chunks in runs of 8: three reads");
    assert_eq!(reader.resident_count(20), 20);
    for c in 0..20 {
        assert_eq!(reader.get(c).unwrap().as_ref(), expected(c).as_slice());
    }
    let stats = cache.stats();
    assert_eq!(stats.warmed_chunks, 20);
    assert_eq!(stats.used_loaded_bytes, 20 * CHUNK as u64, "used once read");
    // A second warm finds everything resident and reads nothing.
    assert_eq!(
        reader.warm(&source, &warm_config(8)).outcome,
        WarmOutcome::Complete
    );
    assert_eq!(source.reads(), 3);
}

/// A file over `max_bytes`, or over the cache's free room, is not warmed:
/// counted, nothing read, nothing evicted.
#[test]
fn warming_skips_files_too_big_for_the_cap_or_the_cache() {
    use crate::resident_cache::WarmOutcome;
    let cache = ResidentCache::new(256 * 1024).unwrap();
    let reader = cache.handle();
    let source = TestSource::new(80); // 320 KiB of chunks in a 256 KiB cache
    let capped = crate::resident_cache::WarmConfig {
        max_bytes: 4 * CHUNK as u64,
        ..warm_config(8)
    };
    assert_eq!(reader.warm(&source, &capped).outcome, WarmOutcome::TooLarge);
    assert_eq!(
        reader.warm(&source, &warm_config(8)).outcome,
        WarmOutcome::NoRoom
    );
    assert_eq!(source.reads(), 0);
    assert_eq!(cache.stats().warm_skipped, 2);
    let off = crate::resident_cache::WarmConfig {
        enabled: false,
        ..warm_config(8)
    };
    assert_eq!(reader.warm(&source, &off).outcome, WarmOutcome::Disabled);
}

/// Warming never competes with a foreground miss: while one is loading,
/// warming waits (here until its deadline) and reads nothing.
#[test]
fn warming_waits_while_a_foreground_miss_is_loading() {
    use crate::resident_cache::WarmOutcome;
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = Arc::new(cache.handle());
    let fg_source = Arc::new(TestSource::new(4));
    fg_source.stall.store(true, Ordering::SeqCst);
    let fg = {
        let (reader, source) = (Arc::clone(&reader), Arc::clone(&fg_source));
        std::thread::spawn(move || {
            reader
                .load_from(0, &*source, Coalesce::SINGLE_FLIGHT)
                .unwrap()
        })
    };
    wait_until("the foreground miss to stall", || {
        fg_source.stalled.load(Ordering::SeqCst) == 1
    });
    let other = cache.handle();
    let warm_source = TestSource::new(8);
    let short = crate::resident_cache::WarmConfig {
        max_duration: Duration::from_millis(150),
        ..warm_config(4)
    };
    let report = other.warm(&warm_source, &short);
    assert_eq!(report.outcome, WarmOutcome::Deadline);
    assert_eq!(
        warm_source.reads(),
        0,
        "warming read while a foreground miss was loading"
    );
    assert_eq!(cache.stats().warm_incomplete, 1);
    fg_source.stall.store(false, Ordering::SeqCst);
    fg.join().unwrap();
    assert_eq!(
        other.warm(&warm_source, &warm_config(4)).outcome,
        WarmOutcome::Complete
    );
}

/// A failed read stops warming with the error; nothing wrong is cached.
#[test]
fn warming_stops_on_a_failed_read_and_caches_nothing_from_it() {
    use crate::resident_cache::WarmOutcome;
    let cache = ResidentCache::new(TEST_CACHE_BYTES).unwrap();
    let reader = cache.handle();
    let source = TestSource::new(8);
    source.fail.store(true, Ordering::SeqCst);
    let report = reader.warm(&source, &warm_config(4));
    assert!(
        matches!(report.outcome, WarmOutcome::Failed(ref m) if m.contains("injected")),
        "{report:?}"
    );
    assert_eq!(reader.resident_count(8), 0);
    assert_eq!(cache.stats().warm_incomplete, 1);
}

#[test]
fn plan_runs_respects_span_and_gap() {
    let limits = MergeLimits {
        max_span_chunks: 4,
        max_gap_chunks: 1,
    };
    let chunks = [1, 2, 4, 5, 6, 9, 10];
    let runs = plan_runs(&chunks, limits);
    assert_eq!(runs, vec![&[1, 2, 4][..], &[5, 6][..], &[9, 10][..]]);
    assert!(plan_runs(&[], limits).is_empty());
}

mod prop {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        /// Random concurrent requests over a file: each reader gets exactly
        /// its chunk's bytes; with a cache that never evicts, each chunk's
        /// range is fetched from the device at most once; no device read
        /// exceeds the span cap, and no merged read has a gap over the cap.
        #[test]
        fn concurrent_requests_get_their_own_bytes_and_fetch_each_range_once(
            requests in proptest::collection::vec(0usize..48, 1..40),
            span_chunks in 1usize..6,
            gap_chunks in 0usize..3,
            window_ms in 0u64..3,
        ) {
            let gap_chunks = gap_chunks.min(span_chunks);
            // Each concurrent first allocation maps a whole 2 MiB arena, so
            // 40 cold threads need ~80 MiB of budget or admission refuses.
            let cache = ResidentCache::new(256 * 1024 * 1024).unwrap();
            let reader = Arc::new(cache.handle());
            let source = Arc::new(TestSource::new(48));
            let config = merging(window_ms, span_chunks, gap_chunks);
            let barrier = Arc::new(std::sync::Barrier::new(requests.len()));
            let threads: Vec<_> = requests
                .iter()
                .map(|&c| {
                    let (reader, source, barrier) =
                        (Arc::clone(&reader), Arc::clone(&source), Arc::clone(&barrier));
                    std::thread::spawn(move || {
                        barrier.wait();
                        (c, reader.load_from(c, &*source, config).unwrap().unwrap().as_ref().to_vec())
                    })
                })
                .collect();
            for thread in threads {
                let (c, bytes) = thread.join().unwrap();
                prop_assert_eq!(bytes, expected(c));
            }
            let extents = source.extents.lock().unwrap().clone();
            let mut fetched = vec![0usize; 48];
            for (offset, len) in &extents {
                prop_assert!(*len <= span_chunks * CHUNK, "read of {} > span", len);
                let first = *offset as usize / CHUNK;
                for n in &mut fetched[first..first + len / CHUNK] {
                    *n += 1;
                }
            }
            for (c, n) in fetched.iter().enumerate() {
                prop_assert!(*n <= 1, "chunk {} fetched {} times", c, n);
            }
            let distinct: std::collections::BTreeSet<_> = requests.iter().copied().collect();
            for c in distinct {
                prop_assert_eq!(fetched[c], 1, "requested chunk {} never fetched", c);
            }
        }
    }
}
