//! Read-ahead evaluation (t_2aa63e9e, step 4): for a lab-shaped point-read
//! workload, compare
//!
//! - (a) `point`: a miss reads its one chunk;
//! - (b) `ahead-K`: a miss reads its chunk and the next K in one read;
//! - (c) `warm`: misses read one chunk, while a background thread reads every
//!   file sequentially in 1 MiB blocks into the cache, rate-capped and yielding
//!   whenever a foreground miss is in flight.
//!
//! Files are read with the page cache bypassed (`O_DIRECT` on Linux,
//! `F_NOCACHE` on macOS), so every miss reaches the device, like an SSTable
//! fresh from an `O_DIRECT` flush or compaction. The cache holds everything
//! (the lab's data set is ~6% of RAM and ~11% of the cache budget), so this
//! measures warm-up: how fast a cold file stops costing device reads, and what
//! the foreground pays meanwhile.
//!
//! Workload: open loop (each thread paced to rate/threads), uniform random
//! chunk per op (cassandra-easy-stress KeyValue's default distribution).
//! Latency is each op's service time; the achieved rate is printed, so a run
//! that fell behind its schedule shows.
//!
//! ```text
//! cargo run --release -p ferrosa-sstable --example read_ahead_eval -- \
//!   --dir target/read-ahead-eval --files 14 --file-mib 128 --rate 20000 \
//!   --threads 16 --secs 15 --warm-mb-s 200
//! ```
// Scaffolding: `thread::sleep` paces the open-loop schedule and the warmer's
// rate cap; neither is a pump wait (the reason clippy.toml bans it).
#![allow(clippy::disallowed_methods)]

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

const CHUNK: usize = 16 * 1024;
const BLOCK: usize = 1024 * 1024;
const ALIGN: usize = 4096;

#[derive(Clone, Copy, Debug)]
enum Strategy {
    Point,
    Ahead(usize),
    Warm,
}

struct Args {
    dir: PathBuf,
    files: usize,
    file_mib: usize,
    rate: u64,
    threads: usize,
    secs: u64,
    warm_mb_s: u64,
}

fn parse_args() -> Args {
    let mut a = Args {
        dir: PathBuf::from("target/read-ahead-eval"),
        files: 14,
        file_mib: 128,
        rate: 20_000,
        threads: 16,
        secs: 15,
        warm_mb_s: 200,
    };
    let argv: Vec<String> = std::env::args().skip(1).collect();
    for pair in argv.chunks(2) {
        let [flag, value] = pair else {
            panic!("flags take one value each: {argv:?}");
        };
        let n = || {
            value
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("{flag}: not a number: {value}"))
        };
        match flag.as_str() {
            "--dir" => a.dir = PathBuf::from(value),
            "--files" => a.files = n() as usize,
            "--file-mib" => a.file_mib = n() as usize,
            "--rate" => a.rate = n(),
            "--threads" => a.threads = n() as usize,
            "--secs" => a.secs = n(),
            "--warm-mb-s" => a.warm_mb_s = n(),
            other => panic!("unknown flag {other}"),
        }
    }
    assert!(a.files > 0 && a.file_mib > 0 && a.threads > 0 && a.rate > 0);
    a
}

/// A buffer whose usable slice starts on an `ALIGN` boundary (`O_DIRECT`).
struct Aligned {
    raw: Vec<u8>,
    start: usize,
    len: usize,
}
impl Aligned {
    fn new(len: usize) -> Self {
        let raw = vec![0u8; len + ALIGN];
        let start = raw.as_ptr().align_offset(ALIGN);
        assert!(start < ALIGN, "cannot align a heap buffer");
        Self { raw, start, len }
    }
    fn slice(&mut self, len: usize) -> &mut [u8] {
        assert!(len <= self.len);
        &mut self.raw[self.start..self.start + len]
    }
}

fn open_uncached(path: &Path, write: bool) -> File {
    let mut options = OpenOptions::new();
    options.read(true);
    if write {
        options.write(true).create(true).truncate(true);
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        if !write {
            options.custom_flags(libc::O_DIRECT);
        }
    }
    let file = options
        .open(path)
        .unwrap_or_else(|e| panic!("open {}: {e}", path.display()));
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: fcntl on a valid, owned descriptor with an int argument.
        let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) };
        assert_eq!(
            rc,
            0,
            "F_NOCACHE failed: {}",
            std::io::Error::last_os_error()
        );
    }
    file
}

/// Write the data files once (reused across runs), never through the cache.
fn ensure_files(a: &Args) -> Vec<PathBuf> {
    std::fs::create_dir_all(&a.dir).expect("create data dir");
    let bytes = a.file_mib * BLOCK;
    (0..a.files)
        .map(|f| {
            let path = a.dir.join(format!("data-{f}.db"));
            let ok = std::fs::metadata(&path).is_ok_and(|m| m.len() == bytes as u64);
            if !ok {
                let mut file = open_uncached(&path, true);
                let mut block = vec![0u8; BLOCK];
                let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ f as u64;
                for _ in 0..a.file_mib {
                    for b in block.chunks_mut(8) {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        b.copy_from_slice(&x.to_le_bytes()[..b.len()]);
                    }
                    file.write_all(&block).expect("write data file");
                }
                file.sync_all().expect("fsync data file");
                drop(file);
                #[cfg(target_os = "linux")]
                {
                    use std::os::fd::AsRawFd;
                    let file = File::open(&path).expect("reopen");
                    // SAFETY: advice on a valid descriptor; no memory is touched.
                    let rc = unsafe {
                        libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED)
                    };
                    assert_eq!(rc, 0, "posix_fadvise failed");
                }
            }
            path
        })
        .collect()
}

struct Store {
    files: Vec<File>,
    chunks_per_file: usize,
    slots: Vec<OnceLock<Box<[u8]>>>,
    resident: AtomicU64,
    device_reads: AtomicU64,
    device_bytes: AtomicU64,
    /// Bytes read for chunks that were already resident.
    wasted_bytes: AtomicU64,
    fg_inflight: AtomicU64,
}

impl Store {
    fn read(&self, file: usize, offset: u64, buf: &mut [u8]) {
        use std::os::unix::fs::FileExt;
        self.device_reads.fetch_add(1, Ordering::Relaxed);
        self.device_bytes
            .fetch_add(buf.len() as u64, Ordering::Relaxed);
        self.files[file]
            .read_exact_at(buf, offset)
            .unwrap_or_else(|e| panic!("pread file {file} at {offset}: {e}"));
    }

    /// Publish chunk `c` from `bytes` unless it is resident already.
    fn offer(&self, c: usize, bytes: &[u8]) {
        if self.slots[c].set(bytes.into()).is_ok() {
            self.resident.fetch_add(1, Ordering::Relaxed);
        } else {
            self.wasted_bytes
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        }
    }

    /// Foreground access of chunk `c`; returns whether it missed.
    fn access(&self, c: usize, strategy: Strategy, buf: &mut Aligned) -> bool {
        if self.slots[c].get().is_some() {
            return false;
        }
        let (file, index) = (c / self.chunks_per_file, c % self.chunks_per_file);
        let extra = match strategy {
            Strategy::Ahead(k) => k.min(self.chunks_per_file - 1 - index),
            Strategy::Point | Strategy::Warm => 0,
        };
        self.fg_inflight.fetch_add(1, Ordering::SeqCst);
        // OnceLock::get_or_init is single-flight: concurrent misses on `c` wait.
        self.slots[c].get_or_init(|| {
            let span = buf.slice((extra + 1) * CHUNK);
            self.read(file, (index * CHUNK) as u64, span);
            for n in 1..=extra {
                self.offer(c + n, &span[n * CHUNK..(n + 1) * CHUNK]);
            }
            self.resident.fetch_add(1, Ordering::Relaxed);
            span[..CHUNK].into()
        });
        self.fg_inflight.fetch_sub(1, Ordering::SeqCst);
        true
    }
}

/// Background warmer: sequential 1 MiB blocks, at most `rate` bytes/s, and
/// never while a foreground miss is in flight. Skips fully resident blocks.
fn warm(store: &Store, rate: u64, stop: &AtomicBool) {
    let mut buf = Aligned::new(BLOCK);
    let per_block = BLOCK / CHUNK;
    let started = Instant::now();
    let mut sent = 0u64;
    for file in 0..store.files.len() {
        for block in 0..store.chunks_per_file / per_block {
            let first = file * store.chunks_per_file + block * per_block;
            if (first..first + per_block).all(|c| store.slots[c].get().is_some()) {
                continue;
            }
            // Bounded yield: at most 10 s total of waiting per block.
            for _ in 0..100_000 {
                let budget_ok = sent * 1_000_000 <= rate * started.elapsed().as_micros() as u64;
                if stop.load(Ordering::Relaxed)
                    || (budget_ok && store.fg_inflight.load(Ordering::SeqCst) == 0)
                {
                    break;
                }
                std::thread::sleep(Duration::from_micros(100));
            }
            if stop.load(Ordering::Relaxed) {
                return;
            }
            let span = buf.slice(BLOCK);
            store.read(file, (block * BLOCK) as u64, span);
            sent += BLOCK as u64;
            for i in 0..per_block {
                store.offer(first + i, &span[i * CHUNK..(i + 1) * CHUNK]);
            }
        }
    }
}

struct Outcome {
    ops: usize,
    secs: f64,
    miss_us: Vec<u32>,
    latencies_us: Vec<u32>,
    t99: Option<f64>,
    t100: Option<f64>,
}

fn run(paths: &[PathBuf], a: &Args, strategy: Strategy) -> (Outcome, Arc<Store>) {
    let chunks_per_file = a.file_mib * BLOCK / CHUNK;
    let total = chunks_per_file * a.files;
    let store = Arc::new(Store {
        files: paths.iter().map(|p| open_uncached(p, false)).collect(),
        chunks_per_file,
        slots: (0..total).map(|_| OnceLock::new()).collect(),
        resident: AtomicU64::new(0),
        device_reads: AtomicU64::new(0),
        device_bytes: AtomicU64::new(0),
        wasted_bytes: AtomicU64::new(0),
        fg_inflight: AtomicU64::new(0),
    });
    let stop = Arc::new(AtomicBool::new(false));
    let warmer = matches!(strategy, Strategy::Warm).then(|| {
        let (store, stop) = (Arc::clone(&store), Arc::clone(&stop));
        let rate = a.warm_mb_s * 1_000_000;
        std::thread::spawn(move || warm(&store, rate, &stop))
    });
    let start = Instant::now();
    let interval = Duration::from_secs_f64(a.threads as f64 / a.rate as f64);
    let per_thread = (a.rate * a.secs) as usize / a.threads;
    let workers: Vec<_> = (0..a.threads)
        .map(|t| {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let mut buf = Aligned::new(64 * CHUNK + CHUNK);
                let mut x = 0x2545_f491_4f6c_dd1du64 ^ ((t as u64 + 1) << 32);
                let mut lat = Vec::with_capacity(per_thread);
                let mut misses = Vec::with_capacity(per_thread);
                let offset = interval.mul_f64(t as f64 / 16.0);
                for i in 0..per_thread {
                    let scheduled = start + offset + interval * i as u32;
                    let now = Instant::now();
                    if now < scheduled {
                        std::thread::sleep(scheduled - now);
                    }
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let c = (x % total as u64) as usize;
                    // Service time of the op. (Measuring from the scheduled
                    // start instead adds the OS's sleep overshoot, ~0.5 ms
                    // on macOS, to every op, hits included.)
                    let began = Instant::now();
                    let missed = store.access(c, strategy, &mut buf);
                    let us = began.elapsed().as_micros().min(u32::MAX as u128) as u32;
                    lat.push(us);
                    if missed {
                        misses.push(us);
                    }
                }
                (lat, misses)
            })
        })
        .collect();
    // Sample residency to find the 99% and 100% times.
    let (mut t99, mut t100) = (None, None);
    while workers.iter().any(|w| !w.is_finished()) {
        let r = store.resident.load(Ordering::Relaxed) as f64 / total as f64;
        let t = start.elapsed().as_secs_f64();
        if r >= 0.99 && t99.is_none() {
            t99 = Some(t);
        }
        if r >= 1.0 && t100.is_none() {
            t100 = Some(t);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    stop.store(true, Ordering::Relaxed);
    let mut outcome = Outcome {
        ops: 0,
        secs: 0.0,
        miss_us: Vec::new(),
        latencies_us: Vec::new(),
        t99,
        t100,
    };
    for w in workers {
        let (lat, misses) = w.join().expect("worker panicked");
        outcome.ops += lat.len();
        outcome.miss_us.extend(misses);
        outcome.latencies_us.extend(lat);
    }
    outcome.secs = start.elapsed().as_secs_f64();
    if let Some(w) = warmer {
        w.join().expect("warmer panicked");
    }
    (outcome, store)
}

fn pct(sorted: &[u32], q: f64) -> u32 {
    sorted[((sorted.len() - 1) as f64 * q).round() as usize]
}

fn main() {
    let a = parse_args();
    let paths = ensure_files(&a);
    let total = a.file_mib * BLOCK / CHUNK * a.files;
    println!(
        "files={} x {} MiB, chunks={total} x 16 KiB, rate={}/s, threads={}, secs={}, warm cap={} MB/s",
        a.files, a.file_mib, a.rate, a.threads, a.secs, a.warm_mb_s
    );
    println!(
        "| strategy | ops/s | fg misses | p99 us | p99.9 us | miss p50 us | miss p99 us | device reads | device MiB | wasted MiB | resident % | t99 s | t100 s |"
    );
    println!("|---|---|---|---|---|---|---|---|---|---|---|---|---|");
    for strategy in [
        Strategy::Point,
        Strategy::Ahead(1),
        Strategy::Ahead(3),
        Strategy::Ahead(7),
        Strategy::Ahead(15),
        Strategy::Warm,
    ] {
        let (mut o, store) = run(&paths, &a, strategy);
        o.latencies_us.sort_unstable();
        o.miss_us.sort_unstable();
        let (l, m) = (&o.latencies_us, &o.miss_us);
        let mib = |n: &AtomicU64| n.load(Ordering::Relaxed) as f64 / (1 << 20) as f64;
        let fmt = |t: Option<f64>| t.map_or("-".into(), |t| format!("{t:.1}"));
        let mp = |q| if m.is_empty() { 0 } else { pct(m, q) };
        println!(
            "| {:?} | {:.0} | {} | {} | {} | {} | {} | {} | {:.0} | {:.0} | {:.1} | {} | {} |",
            strategy,
            o.ops as f64 / o.secs,
            m.len(),
            pct(l, 0.99),
            pct(l, 0.999),
            mp(0.5),
            mp(0.99),
            store.device_reads.load(Ordering::Relaxed),
            mib(&store.device_bytes),
            mib(&store.wasted_bytes),
            100.0 * store.resident.load(Ordering::Relaxed) as f64 / total as f64,
            fmt(o.t99),
            fmt(o.t100),
        );
    }
}
