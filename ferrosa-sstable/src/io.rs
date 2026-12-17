//! Last revised: 2026-12-14
//! Last changed: A mapped index read is served to a resident-only read when the pages it spans
//!   were locked resident by an earlier blocking read (`index_residency`); otherwise refused as before.
//! Correctness: Positional reads share file ownership; eviction preserves active handles.
//!
//! Positional I/O traits and file-system implementations.
//!
//! [`ReadAt`] and [`WriteAt`] decouple SSTable logic from the backing store.
//! This module provides file-system implementations ([`FileReadAt`] and
//! [`FileWriteAt`]) using `pread`/`pwrite` on Unix. The S3 implementation
//! lives in `ferrosa-storage`.
//!
//! # Design
//!
//! Positional I/O avoids shared file offset state, making it safe to read
//! from multiple threads without external synchronization (each call specifies
//! its offset). This matches SSTable access patterns where multiple index
//! lookups happen concurrently.

/// Sequential bytes accepted by an encoder. File implementations apply
/// backpressure; the Vec implementation preserves owned-byte compatibility.
pub trait AppendSink {
    /// Append bytes in order, propagating sink failures.
    fn append(&mut self, bytes: &[u8]) -> ferrosa_common::Result<()>;
}

impl AppendSink for Vec<u8> {
    fn append(&mut self, bytes: &[u8]) -> ferrosa_common::Result<()> {
        self.extend_from_slice(bytes);
        Ok(())
    }
}

use ferrosa_common::read_scope::{self, ReadRefusal};
use ferrosa_common::Result;
use std::path::Path;
use std::sync::{Arc, OnceLock, RwLock};

/// Positional read — read bytes at an offset without seeking.
///
/// ```no_run
/// use ferrosa_sstable::io::ReadAt;
/// use ferrosa_common::Result;
///
/// fn read_header(reader: &impl ReadAt) -> Result<[u8; 4]> {
///     let mut buf = [0u8; 4];
///     reader.read_at(&mut buf, 0)?;
///     Ok(buf)
/// }
/// ```
pub trait ReadAt {
    /// Read bytes into `buf` starting at `offset`.
    /// Returns the number of bytes read (may be less than `buf.len()` at EOF).
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize>;

    /// Borrow immutable bytes when the reader already owns them; otherwise
    /// read into the caller's reusable scratch buffer. The returned view is
    /// valid only while both the reader and scratch remain borrowed.
    ///
    /// ```compile_fail
    /// use ferrosa_sstable::io::{FileReadAt, ReadAt};
    /// fn cannot_outlive_mapping(reader: FileReadAt) {
    ///     let mut scratch = [0; 1];
    ///     let view = reader.read_exact_slice(&mut scratch, 0).unwrap();
    ///     drop(reader);
    ///     let _ = view[0];
    /// }
    /// ```
    fn read_exact_slice<'a>(&'a self, scratch: &'a mut [u8], offset: u64) -> Result<&'a [u8]> {
        self.read_exact_at(scratch, offset)?;
        Ok(scratch)
    }

    /// Run one bounded synchronous operation using a stable reader.
    ///
    /// Ordinary readers need no setup. File readers may borrow one shared
    /// descriptor for the operation, avoiding a path/cache lookup per small read.
    /// The callback cannot retain the temporary reader after it returns.
    ///
    /// ```compile_fail
    /// use ferrosa_sstable::io::{FileReadAt, ReadAt};
    /// fn cannot_escape(reader: &FileReadAt) {
    ///     let escaped = reader.with_read_session(|session| Ok(session));
    /// }
    /// ```
    fn with_read_session<T>(&self, read: impl FnOnce(&Self) -> Result<T>) -> Result<T>
    where
        Self: Sized,
    {
        read(self)
    }

    /// Read a sparse range without disturbing sequential read-ahead state.
    /// The byte/error contract matches `read_at`; adapters may ignore the hint.
    fn read_at_sparse(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        self.read_at(buf, offset)
    }

    /// Validate a skipped payload without retaining it. Adapters with checksum
    /// chunks may override this to verify chunks without copying their payloads.
    fn validate_range(&self, offset: u64, len: usize) -> Result<()> {
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| ferrosa_common::Error::InvalidData("payload extent overflow".into()))?;
        if end > self.len()? {
            return Err(ferrosa_common::Error::InvalidData(
                "payload extends beyond data".into(),
            ));
        }
        let mut scratch = [0u8; 4096];
        let mut done = 0;
        while done < len {
            let n = (len - done).min(scratch.len());
            self.read_exact_at(&mut scratch[..n], offset + done as u64)?;
            done += n;
        }
        Ok(())
    }

    /// Returns the total length of the underlying data.
    fn len(&self) -> Result<u64>;

    /// The reader that owns this component has finished opening it. A demand-paged index
    /// mapping forgets that the opener's own reads locked pages, so a refused inline read of a
    /// generation no read has used yet is named `cold_mapping`. A no-op for every other reader.
    fn opened(&self) {}

    /// Lock every page of a demand-paged index mapping before any read reaches it, from free
    /// index budget only (see [`crate::index_residency::LockAhead`]). `None` for every other
    /// reader. Blocking: may fault pages in; never call inside a read scope.
    fn lock_ahead(&self) -> Option<crate::index_residency::LockAhead> {
        None
    }

    /// Returns true if the underlying data is empty.
    fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Read exactly `buf.len()` bytes at `offset`, or return an error.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let n = self.read_at(buf, offset)?;
        if n != buf.len() {
            return Err(ferrosa_common::Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("read_exact_at: wanted {} bytes, got {}", buf.len(), n),
            )));
        }
        Ok(())
    }
}

/// A generation's immutable logical extent survives local file rehydration.
/// The backing reader still owns descriptor acquisition and remote identity.
pub(crate) struct FixedLengthRead<'a, R> {
    pub(crate) data: &'a R,
    pub(crate) len: u64,
}
impl<R: ReadAt> ReadAt for FixedLengthRead<'_, R> {
    fn read_at(&self, out: &mut [u8], offset: u64) -> Result<usize> {
        self.data.read_at(out, offset)
    }
    fn read_exact_slice<'b>(&'b self, out: &'b mut [u8], offset: u64) -> Result<&'b [u8]> {
        self.data.read_exact_slice(out, offset)
    }
    fn len(&self) -> Result<u64> {
        Ok(self.len)
    }
}

impl<T: ReadAt + ?Sized> ReadAt for &T {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        (**self).read_at(buf, offset)
    }

    fn read_exact_slice<'a>(&'a self, scratch: &'a mut [u8], offset: u64) -> Result<&'a [u8]> {
        (**self).read_exact_slice(scratch, offset)
    }

    fn read_at_sparse(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        (**self).read_at_sparse(buf, offset)
    }

    fn len(&self) -> Result<u64> {
        (**self).len()
    }
    fn validate_range(&self, offset: u64, len: usize) -> Result<()> {
        (**self).validate_range(offset, len)
    }
    fn opened(&self) {
        (**self).opened();
    }
    fn lock_ahead(&self) -> Option<crate::index_residency::LockAhead> {
        (**self).lock_ahead()
    }
}

/// Positional write — write bytes at an offset.
pub trait WriteAt {
    /// Write `buf` starting at `offset`.
    /// Returns the number of bytes written.
    fn write_at(&mut self, buf: &[u8], offset: u64) -> Result<usize>;

    /// Flush any buffered data to the underlying store.
    fn flush(&mut self) -> Result<()>;

    /// Write all bytes in `buf` at `offset`, or return an error.
    fn write_all_at(&mut self, buf: &[u8], offset: u64) -> Result<()> {
        let n = self.write_at(buf, offset)?;
        if n != buf.len() {
            return Err(ferrosa_common::Error::Io(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                format!("write_all_at: wanted {} bytes, wrote {}", buf.len(), n),
            )));
        }
        Ok(())
    }
}

struct FdEntry {
    file: std::sync::Arc<std::fs::File>,
    last_used: std::sync::atomic::AtomicU64,
}

type FdEntries = std::collections::HashMap<std::path::PathBuf, std::sync::Arc<FdEntry>>;

/// Bounded LRU cache of open file descriptors shared by all `FileReadAt`
/// instances that route through it. Same path => one cached `Arc<File>`,
/// reused by every read until the entry is evicted by capacity pressure
/// or by `FileReadAt::drop` (which removes its own path on the way out so
/// a compacted SSTable's inode is not kept alive by a stale fd).
///
/// `pread` is offsetful (no shared seek state), so sharing one `File` via
/// `Arc` across threads is safe — see `std::os::unix::fs::FileExt::read_at`.
///
/// Capacity is a tunable (`FERROSA_FD_CACHE_SIZE`, default 1024 before
/// runtime headroom is applied) chosen so a node with hundreds of active
/// SSTables fits comfortably under typical `RLIMIT_NOFILE` values while still
/// amortising opens across queries. On Linux the effective default is capped to
/// one quarter of the process soft open-file limit so test/CI runs with
/// `ulimit -n 1024` keep enough descriptor headroom for writers, tempdirs,
/// commit logs, and other crates.
pub struct FdCache {
    inner: std::sync::Mutex<FdEntries>,
    published: arc_swap::ArcSwap<FdEntries>,
    capacity: usize,
    clock: std::sync::atomic::AtomicU64,
    opens: std::sync::atomic::AtomicU64,
}

impl FdCache {
    /// Build a bounded cache. Hits borrow immutable map snapshots and only
    /// update an atomic recency stamp; registration and eviction are cold writes.
    pub fn with_capacity(capacity: std::num::NonZeroUsize) -> Self {
        Self {
            inner: std::sync::Mutex::new(FdEntries::new()),
            published: arc_swap::ArcSwap::from_pointee(FdEntries::new()),
            capacity: capacity.get(),
            clock: std::sync::atomic::AtomicU64::new(0),
            opens: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Number of entries currently held.
    pub fn len(&self) -> usize {
        self.published.load().len()
    }

    /// True when no entries are cached.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether `path` is cached, without changing recency.
    pub fn contains(&self, path: &std::path::Path) -> bool {
        self.published.load().contains_key(path)
    }

    /// Cumulative number of actual opens, including concurrent cold misses.
    pub fn opens_observed(&self) -> u64 {
        self.opens.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn touch(&self, entry: &FdEntry) -> std::sync::Arc<std::fs::File> {
        use std::sync::atomic::Ordering::Relaxed;
        entry
            .last_used
            .fetch_max(self.clock.fetch_add(1, Relaxed), Relaxed);
        std::sync::Arc::clone(&entry.file)
    }

    fn evict_oldest(&self, entries: &mut FdEntries) {
        let victim = entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used.load(std::sync::atomic::Ordering::Relaxed))
            .map(|(key, _)| key.clone());
        if let Some(victim) = victim {
            entries.remove(&victim);
        }
    }

    /// Eviction removes cache ownership; active readers retain their `Arc<File>`.
    fn invalidate(&self, path: &std::path::Path) {
        let mut entries = self.inner.lock().expect("fd cache poisoned");
        if entries.remove(path).is_none() {
            return;
        }
        let previous = self.published.swap(std::sync::Arc::new(entries.clone()));
        drop(entries);
        drop(previous); // Closing old files must not retain the writer guard.
    }

    #[doc(hidden)]
    pub fn invalidate_for_test(&self, path: &std::path::Path) {
        self.invalidate(path);
    }

    /// Hits do not acquire the writer mutex. Misses preserve the pre-open
    /// eviction needed on low-RLIMIT hosts, and recheck before publishing.
    fn get_or_open(&self, path: &std::path::Path) -> Result<std::sync::Arc<std::fs::File>> {
        if let Some(entry) = self.published.load().get(path) {
            return Ok(self.touch(entry));
        }
        {
            let mut entries = self.inner.lock().expect("fd cache poisoned");
            if let Some(entry) = entries.get(path) {
                return Ok(self.touch(entry));
            }
            if entries.len() >= self.capacity {
                self.evict_oldest(&mut entries);
                let previous = self.published.swap(std::sync::Arc::new(entries.clone()));
                drop(entries);
                drop(previous);
            }
        }
        ferrosa_common::read_scope::assert_may_block("fd cache open");
        let file = std::sync::Arc::new(std::fs::File::open(path)?);
        self.opens
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut entries = self.inner.lock().expect("fd cache poisoned");
        if let Some(entry) = entries.get(path) {
            return Ok(self.touch(entry));
        }
        // A different miss may have filled the reserved room while open ran.
        if entries.len() >= self.capacity {
            self.evict_oldest(&mut entries);
        }
        entries.insert(
            path.to_path_buf(),
            std::sync::Arc::new(FdEntry {
                file: std::sync::Arc::clone(&file),
                last_used: std::sync::atomic::AtomicU64::new(
                    self.clock
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                ),
            }),
        );
        let previous = self.published.swap(std::sync::Arc::new(entries.clone()));
        drop(entries);
        drop(previous);
        Ok(file)
    }
}

#[cfg(test)]
const DEFAULT_FD_CACHE_CAPACITY: usize = 1024;
#[cfg(test)]
const MIN_FD_CACHE_CAPACITY: usize = 64;

#[cfg(test)]
fn fd_cache_capacity(
    env_value: Option<&str>,
    soft_nofile_limit: Option<usize>,
) -> std::num::NonZeroUsize {
    let requested = env_value
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(DEFAULT_FD_CACHE_CAPACITY);
    let capped = soft_nofile_limit
        .map(|limit| {
            let headroom_cap = (limit / 4).max(MIN_FD_CACHE_CAPACITY);
            requested.min(headroom_cap)
        })
        .unwrap_or(requested)
        .max(1);
    std::num::NonZeroUsize::new(capped).expect("fd cache capacity is non-zero")
}

/// File-system implementation of [`ReadAt`] for immutable SSTable components.
///
/// Production opens mmap the small, hot index components (`Partitions.db` and
/// `Rows.db`) and use cached `pread` for `Data.db`. That keeps index traversal
/// lock-free without letting a corrupted or externally truncated data component
/// crash the process with SIGBUS.
pub struct FileReadAt {
    inner: FileReadAtInner,
}

enum FileReadAtInner {
    /// Operation-scoped descriptor ownership; never stored on an idle reader.
    Pinned(std::sync::Arc<std::fs::File>),
    BufferedIndex(std::sync::Arc<crate::index_memory::BufferedIndex>),
    /// A demand-paged index mapping; pages a blocking read touched are locked
    /// resident and then served to resident-only reads (`index_residency`).
    Mmap {
        mapped: std::sync::Arc<crate::index_residency::MappedIndex>,
        len: u64,
    },
    Empty,
    CachedFd {
        path: std::path::PathBuf,
        cache: std::sync::Arc<FdCache>,
    },
    /// Cache-bypassing, read-ahead sequential scan — see [`FileReadAt::open_scan`].
    #[cfg(unix)]
    Scan(Box<crate::scan::ReadAheadReader<crate::direct::DirectReadFile>>),
}

static GLOBAL_FD_CACHE: std::sync::OnceLock<std::sync::Arc<FdCache>> = std::sync::OnceLock::new();
type FileReadRehydrationHook = dyn Fn(&Path) -> Result<bool> + Send + Sync + 'static;
type FileReadRangeHook =
    dyn Fn(&Path, u64, usize) -> Result<Option<Vec<u8>>> + Send + Sync + 'static;
type FileReadLenHook = dyn Fn(&Path) -> Result<Option<u64>> + Send + Sync + 'static;
static FILE_READ_REHYDRATION_HOOKS: OnceLock<RwLock<Vec<Arc<FileReadRehydrationHook>>>> =
    OnceLock::new();
static FILE_READ_RANGE_HOOKS: OnceLock<RwLock<Vec<Arc<FileReadRangeHook>>>> = OnceLock::new();
static FILE_READ_LEN_HOOKS: OnceLock<RwLock<Vec<Arc<FileReadLenHook>>>> = OnceLock::new();

fn file_read_rehydration_hooks() -> &'static RwLock<Vec<Arc<FileReadRehydrationHook>>> {
    FILE_READ_REHYDRATION_HOOKS.get_or_init(|| RwLock::new(Vec::new()))
}

fn file_read_range_hooks() -> &'static RwLock<Vec<Arc<FileReadRangeHook>>> {
    FILE_READ_RANGE_HOOKS.get_or_init(|| RwLock::new(Vec::new()))
}

fn file_read_len_hooks() -> &'static RwLock<Vec<Arc<FileReadLenHook>>> {
    FILE_READ_LEN_HOOKS.get_or_init(|| RwLock::new(Vec::new()))
}

/// Register a process-wide hook that can restore an immutable component file
/// after it has been evicted from local disk.
///
/// Hooks are called only when a lazy file read observes `NotFound`. The first
/// hook to return `Ok(true)` wins and the read is retried. This keeps the
/// SSTable crate independent from object storage while allowing storage engines
/// to provide S3-backed read-through for uploaded local-cache entries.
pub fn register_file_read_rehydration_hook(hook: Arc<FileReadRehydrationHook>) {
    file_read_rehydration_hooks()
        .write()
        .expect("file read rehydration hook registry poisoned")
        .push(hook);
}

/// Register a process-wide hook that can satisfy a positional read directly
/// when an immutable component file has been evicted from local disk.
///
/// This is the fast path for S3-backed SSTable cache misses: point reads can
/// fetch only the addressed byte range instead of rehydrating the whole
/// component locally before retrying the read.
pub fn register_file_read_range_hook(hook: Arc<FileReadRangeHook>) {
    file_read_range_hooks()
        .write()
        .expect("file read range hook registry poisoned")
        .push(hook);
}

/// Register a process-wide hook that can return the length of an evicted
/// immutable component without restoring it to local disk.
pub fn register_file_read_len_hook(hook: Arc<FileReadLenHook>) {
    file_read_len_hooks()
        .write()
        .expect("file read len hook registry poisoned")
        .push(hook);
}

/// The registered hooks, copied out so they are CALLED with no registry lock
/// held. A hook does network I/O — a rehydration downloads whole components,
/// minutes for a large `Data.db` — and a read guard held across that let a
/// registration queue as a writer, after which every evicted read in the
/// process blocked behind it until the download finished. Cloning a handful
/// of `Arc`s happens only on the NotFound path, which goes to object storage.
fn snapshot_hooks<H: ?Sized>(registry: &RwLock<Vec<Arc<H>>>, name: &str) -> Vec<Arc<H>> {
    registry
        .read()
        .unwrap_or_else(|_| panic!("file read {name} hook registry poisoned"))
        .clone()
}

fn try_read_file_range(path: &Path, offset: u64, buf: &mut [u8]) -> Result<Option<usize>> {
    ferrosa_common::read_scope::assert_may_block("file read range hook");
    let hooks = snapshot_hooks(file_read_range_hooks(), "range");
    for hook in &hooks {
        if let Some(bytes) = hook(path, offset, buf.len())? {
            let n = bytes.len().min(buf.len());
            buf[..n].copy_from_slice(&bytes[..n]);
            return Ok(Some(n));
        }
    }
    Ok(None)
}

fn try_file_len(path: &Path) -> Result<Option<u64>> {
    ferrosa_common::read_scope::assert_may_block("file len hook");
    let hooks = snapshot_hooks(file_read_len_hooks(), "len");
    for hook in &hooks {
        if let Some(len) = hook(path)? {
            return Ok(Some(len));
        }
    }
    Ok(None)
}

fn try_rehydrate_file(path: &Path) -> Result<bool> {
    ferrosa_common::read_scope::assert_may_block("file rehydration hook");
    let hooks = snapshot_hooks(file_read_rehydration_hooks(), "rehydration");
    for hook in &hooks {
        if hook(path)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Try to restore an immutable component file through the registered
/// read-through hooks.
///
/// Storage-engine maintenance code uses this before opening evicted SSTable
/// components for compaction. The SSTable crate remains object-store agnostic:
/// callers only learn whether some registered hook restored the local path.
pub fn rehydrate_file(path: impl AsRef<Path>) -> Result<bool> {
    try_rehydrate_file(path.as_ref())
}

/// Return the length of an immutable component through registered read-through
/// hooks without restoring it locally.
pub fn remote_file_len(path: impl AsRef<Path>) -> Result<Option<u64>> {
    try_file_len(path.as_ref())
}

fn is_not_found(err: &ferrosa_common::Error) -> bool {
    matches!(err.kind(), ferrosa_common::ErrorKind::Io(e) if e.kind() == std::io::ErrorKind::NotFound)
}

fn global_fd_cache() -> std::sync::Arc<FdCache> {
    std::sync::Arc::clone(GLOBAL_FD_CACHE.get_or_init(|| {
        std::sync::Arc::new(FdCache::with_capacity(
            std::num::NonZeroUsize::new(1024).expect("fd cache capacity is non-zero"),
        ))
    }))
}

/// Drop the cached descriptor for `path` from the process-global `Data.db` fd
/// cache, if present. Test-only.
///
/// An open fd survives `unlink` on Unix, so a still-cached descriptor would let
/// a positional read succeed even after the file is deleted. The residual
/// read-vs-compaction race test must model a read whose `Data.db` was deleted
/// *and* whose fd has been evicted, so the next `read_at` re-opens by path and
/// observes `ENOENT` — exactly the mid-read error the fix recovers from.
#[doc(hidden)]
pub fn evict_global_fd_for_test(path: impl AsRef<Path>) {
    global_fd_cache().invalidate(path.as_ref());
}

/// Environment variable naming the largest index component (`-Partitions.db`,
/// `-Rows.db`) served from a whole-file memory map.
///
/// Defaults to half of effective physical/cgroup memory. Smaller components
/// use a shared immutable buffer up to [`INDEX_BUFFER_MAX_BYTES_ENV`], then
/// demand-paged read-only mappings. The OS can reclaim clean mapped pages;
/// this ceiling does not pin pages or guarantee a process RSS bound.
/// Components above the ceiling remain fully readable through bounded,
/// fd-cached positional reads, without whole-file materialization.
pub const INDEX_MMAP_MAX_BYTES_ENV: &str = "FERROSA_SSTABLE_INDEX_MMAP_MAX_BYTES";

/// Small indexes are read once into a shared immutable buffer. This limit
/// selects that fast path; it is not the maximum index mapping size.
const DEFAULT_INDEX_BUFFER_MAX_BYTES: u64 = 16 * 1024 * 1024;

/// Largest index loaded once into an immutable shared buffer (default 16 MiB).
pub const INDEX_BUFFER_MAX_BYTES_ENV: &str = "FERROSA_SSTABLE_INDEX_BUFFER_MAX_BYTES";

/// The resolved index-mapping ceiling, read at open time so an operator can
/// retune it without a rebuild.
///
/// A malformed value is an error naming the variable, not the default: a typo
/// must not leave an index ceiling the operator believes they changed.
fn index_mmap_max_bytes() -> Result<u64> {
    let raw = ferrosa_common::tunable::env_text(INDEX_MMAP_MAX_BYTES_ENV)
        .map_err(ferrosa_common::Error::InvalidData)?;
    index_mmap_limit_from_value(
        raw.as_deref(),
        crate::index_memory::effective_memory_bytes(),
    )
    .map_err(ferrosa_common::Error::InvalidData)
}

fn index_mmap_limit_from_value(
    value: Option<&str>,
    effective_memory_bytes: u64,
) -> std::result::Result<u64, String> {
    ferrosa_common::tunable::resolve_num_in(
        INDEX_MMAP_MAX_BYTES_ENV,
        value,
        effective_memory_bytes / 2,
        0,
        u64::MAX,
    )
}

fn index_buffer_limit_from_value(value: Option<&str>) -> std::result::Result<u64, String> {
    ferrosa_common::tunable::resolve_num_in(
        INDEX_BUFFER_MAX_BYTES_ENV,
        value,
        DEFAULT_INDEX_BUFFER_MAX_BYTES,
        0,
        u64::MAX,
    )
}

/// Check the index ceilings, the shared index budget and the page-lock switch
/// in the environment. Called once at startup so a typo is a clean error
/// rather than a failed index open.
///
/// # Errors
/// A variable is set but malformed; the message names it.
pub fn validate_index_env() -> std::result::Result<(), String> {
    let mmap = ferrosa_common::tunable::env_text(INDEX_MMAP_MAX_BYTES_ENV)?;
    index_mmap_limit_from_value(
        mmap.as_deref(),
        crate::index_memory::effective_memory_bytes(),
    )?;
    let buffer = ferrosa_common::tunable::env_text(INDEX_BUFFER_MAX_BYTES_ENV)?;
    index_buffer_limit_from_value(buffer.as_deref())?;
    crate::index_memory::buffer_budget_from_env()?;
    crate::index_residency::lock_resident_from_env()?;
    crate::index_residency::drain_timeout_from_env()?;
    Ok(())
}

mod compaction_scan;

/// Whether `path` names an index component this crate maps when it is small
/// enough. The length test is applied by the caller, which knows the file size.
///
/// Staged names count too. Flush and compaction open the reader they go on to
/// publish while its components are still named `{component}.{pid}.tmp`, and
/// keep that reader after the rename ([`FileReadAt::after_rename`]); treating
/// the staged index as an ordinary file left every lookup through the
/// published reader doing positional file reads.
fn is_index_component(path: &std::path::Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .map(staged_component_base)
        .map(|name| name.ends_with("-Partitions.db") || name.ends_with("-Rows.db"))
        .unwrap_or(false)
}

/// `{component}.{pid}.tmp` -> `{component}`; any other name is returned as is.
fn staged_component_base(name: &str) -> &str {
    name.strip_suffix(".tmp")
        .and_then(|rest| rest.rsplit_once('.'))
        .filter(|(_, pid)| !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()))
        .map_or(name, |(base, _)| base)
}

/// Load one bounded immutable component, retaining its byte reservation with
/// the bytes. Capacity pressure chooses mmap instead; actual I/O errors remain
/// errors rather than publishing incomplete index contents.
fn read_buffered_index(
    file: &mut std::fs::File,
    len: u64,
) -> Result<Option<crate::index_memory::BufferedIndex>> {
    let Ok(size) = usize::try_from(len) else {
        return Ok(None);
    };
    let Some(reservation) = crate::index_memory::buffer_budget().reserve(len) else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    if bytes.try_reserve_exact(size).is_err() {
        return Ok(None);
    }
    use std::io::Read;
    bytes.resize(size, 0);
    file.read_exact(&mut bytes)?;
    Ok(Some(crate::index_memory::BufferedIndex {
        bytes,
        _reservation: reservation,
    }))
}

impl FileReadAt {
    /// Open a file for positional reading.
    ///
    /// Small indexes are read once into an immutable shared buffer. Larger
    /// indexes use demand-paged mappings up to the configured limit (half of
    /// effective memory by default). Both return borrowed lookup slices.
    /// Resident buffers share a byte budget; exhausted buffers fall back to
    /// mapping, and files over the limit use bounded positional reads.
    /// See [`INDEX_MMAP_MAX_BYTES_ENV`].
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if !is_index_component(&path) {
            return Self::open_with_cache(path, global_fd_cache());
        }

        Self::open_index_with_max_bytes(&path, index_mmap_max_bytes()?)
    }

    /// Open an immutable index for recovery or integrity validation without
    /// copying the entire component into a heap buffer. Mapping still honors
    /// the configured limit and falls back to bounded positional reads.
    pub fn open_index_for_validation(path: &Path) -> Result<Self> {
        Self::open_index_with_policy(path, index_mmap_max_bytes()?, 0)
    }

    fn open_index_with_max_bytes(path: &Path, max_bytes: u64) -> Result<Self> {
        let raw = ferrosa_common::tunable::env_text(INDEX_BUFFER_MAX_BYTES_ENV)
            .map_err(ferrosa_common::Error::InvalidData)?;
        let buffer_max_bytes = index_buffer_limit_from_value(raw.as_deref())
            .map_err(ferrosa_common::Error::InvalidData)?;
        Self::open_index_with_policy(path, max_bytes, buffer_max_bytes)
    }

    fn open_index_with_policy(path: &Path, max_bytes: u64, buffer_max_bytes: u64) -> Result<Self> {
        let locking = crate::index_residency::PageLocking::from_env()
            .map_err(ferrosa_common::Error::InvalidData)?;
        Self::open_index_with_locking(path, max_bytes, buffer_max_bytes, locking)
    }

    /// The mapped index behind this reader, if it is one.
    #[cfg(test)]
    pub(crate) fn mapped_index(
        &self,
    ) -> Option<&std::sync::Arc<crate::index_residency::MappedIndex>> {
        match &self.inner {
            FileReadAtInner::Mmap { mapped, .. } => Some(mapped),
            _ => None,
        }
    }

    pub(crate) fn open_index_with_locking(
        path: &Path,
        max_bytes: u64,
        buffer_max_bytes: u64,
        locking: crate::index_residency::PageLocking,
    ) -> Result<Self> {
        let mut file = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && try_rehydrate_file(path)? => {
                std::fs::File::open(path)?
            }
            Err(e) => return Err(e.into()),
        };
        let len = file.metadata()?.len();
        if len == 0 {
            return Ok(Self {
                inner: FileReadAtInner::Empty,
            });
        }
        if len > max_bytes {
            // Respect the operator's limit without materializing the file.
            drop(file);
            return Self::open_with_cache(path, global_fd_cache());
        }

        if len <= buffer_max_bytes {
            if let Some(buffer) = read_buffered_index(&mut file, len)? {
                return Ok(Self {
                    inner: FileReadAtInner::BufferedIndex(std::sync::Arc::new(buffer)),
                });
            }
        }

        // SAFETY: SSTable component files are immutable after they are opened by
        // the reader. Compaction deletes whole files after readers are dropped;
        // it does not mutate bytes through this mapping.
        let mmap = match unsafe { memmap2::MmapOptions::new().map(&file) } {
            Ok(mmap) => mmap,
            Err(error) => {
                tracing::debug!(%error, path = %path.display(), "index mapping unavailable; using bounded positional reads");
                return Self::open_with_cache(path, global_fd_cache());
            }
        };
        Ok(Self {
            inner: FileReadAtInner::Mmap {
                mapped: crate::index_residency::MappedIndex::open(mmap, locking),
                len,
            },
        })
    }

    /// Open against an explicit cache — used by tests so capacity and
    /// eviction can be observed in isolation from the global cache.
    pub fn open_with_cache(
        path: impl AsRef<std::path::Path>,
        cache: std::sync::Arc<FdCache>,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        match std::fs::File::open(&path) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && try_rehydrate_file(&path)? => {
                std::fs::File::open(&path)?;
            }
            Err(e) => return Err(e.into()),
        }
        Ok(Self {
            inner: FileReadAtInner::CachedFd { path, cache },
        })
    }
}

impl FileReadAt {
    /// Retarget path bookkeeping after the owner renames this exact sealed file.
    /// Memory-backed indexes already retain their bytes; no component is reloaded.
    pub fn after_rename(mut self, from: &Path, to: &Path) -> Self {
        if let FileReadAtInner::CachedFd { path, cache } = &mut self.inner {
            if path == from {
                cache.invalidate(path);
                *path = to.to_path_buf();
            }
        }
        self
    }

    /// Open a component whose local copy is known to be evicted, for ranged
    /// read-through.
    ///
    /// [`Self::open`] and [`Self::open_with_cache`] restore a missing file
    /// through the rehydration hooks, which downloads the whole generation.
    /// This constructor does not touch the file system at all: every read is
    /// offered to the range hook (and `len` to the len hook) while the file is
    /// missing, and goes to the local file once it exists (a later full
    /// rehydrate, e.g. by compaction). A read that no hook can serve fails
    /// exactly as an `open_with_cache` reader's would, so a missing object is
    /// an error, never an empty read.
    pub fn open_evicted(path: impl AsRef<std::path::Path>) -> Self {
        Self {
            inner: FileReadAtInner::CachedFd {
                path: path.as_ref().to_path_buf(),
                cache: global_fd_cache(),
            },
        }
    }

    /// True when this reader is a cache-bypassing sequential scan
    /// ([`Self::open_scan`]) rather than a shared, page-cached reader.
    pub fn is_scan(&self) -> bool {
        #[cfg(unix)]
        {
            matches!(self.inner, FileReadAtInner::Scan(_))
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    /// Bytes a scan reader ([`Self::open_scan`]) has fetched from its file, by
    /// cause; `None` for every other kind of reader.
    pub fn scan_read_stats(&self) -> Option<crate::scan::ScanReadStats> {
        #[cfg(unix)]
        if let FileReadAtInner::Scan(reader) = &self.inner {
            return Some(reader.read_stats());
        }
        None
    }

    /// Open `path` for a one-pass sequential scan (compaction input): reads bypass
    /// the OS page cache ([`crate::direct::DirectReadFile`]) and the next
    /// `window`-byte span is fetched in the background while the current one is
    /// consumed ([`crate::scan::ReadAheadReader`]). Holds at most two windows.
    ///
    /// Not for point reads: random access defeats the window. The file must already
    /// be local — callers rehydrate evicted components first, as compaction does.
    #[cfg(unix)]
    pub fn open_scan(path: impl AsRef<Path>, window: usize) -> Result<Self> {
        let direct = crate::direct::DirectReadFile::open(path)?;
        let reader = crate::scan::ReadAheadReader::with_prefetch(direct, window)?;
        Ok(Self {
            inner: FileReadAtInner::Scan(Box::new(reader)),
        })
    }
}

impl Drop for FileReadAt {
    fn drop(&mut self) {
        if let FileReadAtInner::CachedFd { path, cache } = &self.inner {
            cache.invalidate(path);
        }
    }
}

/// Use the standard positional-read primitive once descriptor ownership is resolved.
fn read_file_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> Result<usize> {
    ferrosa_common::read_scope::assert_may_block("positional file read");
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        Ok(file.read_at(buf, offset)?)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = file.try_clone()?;
        file.seek(SeekFrom::Start(offset))?;
        Ok(file.read(buf)?)
    }
}

impl ReadAt for FileReadAt {
    fn read_exact_slice<'a>(&'a self, scratch: &'a mut [u8], offset: u64) -> Result<&'a [u8]> {
        let (memory, mapped) = match &self.inner {
            FileReadAtInner::Mmap { mapped, .. } => {
                // A demand-paged mapping can fault to the device unless the
                // pages this read spans are locked resident.
                mapped.admit(offset, scratch.len())?;
                (Some(mapped.mmap.as_ref()), Some(mapped))
            }
            FileReadAtInner::BufferedIndex(index) => (Some(index.bytes.as_slice()), None),
            _ => (None, None),
        };
        if let Some(memory) = memory {
            if scratch.is_empty() {
                return Ok(&memory[..0]);
            }
            let available = usize::try_from(offset)
                .ok()
                .and_then(|start| memory.get(start..))
                .unwrap_or(&[]);
            if available.len() < scratch.len() {
                return Err(ferrosa_common::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "read_exact_at: wanted {} bytes, got {}",
                        scratch.len(),
                        available.len()
                    ),
                )));
            }
            if let Some(mapped) = mapped {
                mapped.touched(offset, scratch.len());
            }
            return Ok(&available[..scratch.len()]);
        }
        self.read_exact_at(scratch, offset)?;
        Ok(scratch)
    }

    fn with_read_session<T>(&self, read: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
        if let FileReadAtInner::CachedFd { path, cache } = &self.inner {
            // A resident-only read must not open a descriptor it may never
            // use; if it does reach the file, `read_at` refuses.
            if read_scope::active() {
                return read(self);
            }
            match cache.get_or_open(path) {
                Ok(file) => {
                    return read(&Self {
                        inner: FileReadAtInner::Pinned(file),
                    })
                }
                // Preserve ranged reads and full rehydration for missing files.
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(e),
            }
        }
        read(self)
    }

    fn read_at_sparse(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        #[cfg(unix)]
        if let FileReadAtInner::Scan(reader) = &self.inner {
            return reader.read_at_sparse(buf, offset);
        }
        self.read_at(buf, offset)
    }

    fn opened(&self) {
        if let FileReadAtInner::Mmap { mapped, .. } = &self.inner {
            mapped.resident.opened();
        }
    }

    fn lock_ahead(&self) -> Option<crate::index_residency::LockAhead> {
        match &self.inner {
            FileReadAtInner::Mmap { mapped, .. } => Some(mapped.lock_ahead()),
            _ => None,
        }
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        match &self.inner {
            FileReadAtInner::Pinned(file) => {
                read_scope::gate(ReadRefusal::FileIo)?;
                read_file_at(file, buf, offset)
            }
            FileReadAtInner::BufferedIndex(index) => {
                let available = usize::try_from(offset)
                    .ok()
                    .and_then(|start| index.bytes.get(start..))
                    .unwrap_or(&[]);
                let count = available.len().min(buf.len());
                buf[..count].copy_from_slice(&available[..count]);
                Ok(count)
            }
            FileReadAtInner::Mmap { mapped, len, .. } => {
                if buf.is_empty() || offset >= *len {
                    return Ok(0);
                }
                let mmap = &mapped.mmap;
                let start = offset as usize;
                let n = buf.len().min(mmap.len().saturating_sub(start));
                // A demand-paged mapping can fault to the device unless the
                // pages this read spans are locked resident.
                mapped.admit(offset, n)?;
                buf[..n].copy_from_slice(&mmap[start..start + n]);
                mapped.touched(offset, n);
                Ok(n)
            }
            FileReadAtInner::Empty => Ok(0),
            #[cfg(unix)]
            FileReadAtInner::Scan(reader) => {
                read_scope::gate(ReadRefusal::FileIo)?;
                reader.read_at(buf, offset)
            }
            FileReadAtInner::CachedFd { path, cache } => {
                read_scope::gate(ReadRefusal::FileIo)?;
                let file = match cache.get_or_open(path) {
                    Ok(file) => file,
                    Err(e) if is_not_found(&e) => {
                        if let Some(n) = try_read_file_range(path, offset, buf)? {
                            return Ok(n);
                        }
                        if try_rehydrate_file(path)? {
                            cache.invalidate(path);
                            cache.get_or_open(path)?
                        } else {
                            return Err(e);
                        }
                    }
                    Err(e) => return Err(e),
                };
                read_file_at(&file, buf, offset)
            }
        }
    }

    fn len(&self) -> Result<u64> {
        match &self.inner {
            FileReadAtInner::Pinned(file) => {
                read_scope::gate(ReadRefusal::FileIo)?;
                Ok(file.metadata()?.len())
            }
            FileReadAtInner::BufferedIndex(index) => Ok(index.bytes.len() as u64),
            FileReadAtInner::Mmap { len, .. } => Ok(*len),
            FileReadAtInner::Empty => Ok(0),
            #[cfg(unix)]
            FileReadAtInner::Scan(reader) => {
                read_scope::gate(ReadRefusal::FileIo)?;
                reader.len()
            }
            FileReadAtInner::CachedFd { path, cache } => {
                read_scope::gate(ReadRefusal::FileIo)?;
                match std::fs::metadata(path) {
                    Ok(metadata) => Ok(metadata.len()),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        if let Some(len) = try_file_len(path)? {
                            return Ok(len);
                        }
                        if try_rehydrate_file(path)? {
                            cache.invalidate(path);
                            Ok(std::fs::metadata(path)?.len())
                        } else {
                            Err(e.into())
                        }
                    }
                    Err(e) => Err(e.into()),
                }
            }
        }
    }
}

/// File-system implementation of [`WriteAt`] using `pwrite` on Unix.
pub struct FileWriteAt {
    file: std::fs::File,
}

impl FileWriteAt {
    /// Create a new file for positional writing.
    pub fn create(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let file = std::fs::File::create(path)?;
        Ok(Self { file })
    }
}

impl WriteAt for FileWriteAt {
    fn write_at(&mut self, buf: &[u8], offset: u64) -> Result<usize> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            Ok(self.file.write_at(buf, offset)?)
        }
        #[cfg(not(unix))]
        {
            use std::io::{Seek, SeekFrom, Write};
            self.file.seek(SeekFrom::Start(offset))?;
            Ok(self.file.write(buf)?)
        }
    }

    fn flush(&mut self) -> Result<()> {
        use std::io::Write;
        Ok(self.file.flush()?)
    }
}

/// In-memory implementation of [`ReadAt`] for testing.
impl ReadAt for &[u8] {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let offset = offset as usize;
        let slice_len = <[u8]>::len(self);
        if offset >= slice_len {
            return Ok(0);
        }
        let available = &self[offset..];
        let n = buf.len().min(available.len());
        buf[..n].copy_from_slice(&available[..n]);
        Ok(n)
    }

    fn len(&self) -> Result<u64> {
        Ok(<[u8]>::len(self) as u64)
    }
}

/// In-memory implementation of [`ReadAt`] for testing.
impl ReadAt for Vec<u8> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        self.as_slice().read_at(buf, offset)
    }

    fn len(&self) -> Result<u64> {
        Ok(Vec::len(self) as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    struct CountingReadAt {
        data: Vec<u8>,
        reads: Arc<AtomicU64>,
        len_calls: Arc<AtomicU64>,
    }

    impl CountingReadAt {
        fn new(data: Vec<u8>) -> (Self, Arc<AtomicU64>, Arc<AtomicU64>) {
            let reads = Arc::new(AtomicU64::new(0));
            let len_calls = Arc::new(AtomicU64::new(0));
            (
                Self {
                    data,
                    reads: Arc::clone(&reads),
                    len_calls: Arc::clone(&len_calls),
                },
                reads,
                len_calls,
            )
        }
    }

    impl ReadAt for CountingReadAt {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.data.read_at(buf, offset)
        }

        fn len(&self) -> Result<u64> {
            self.len_calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.data.len() as u64)
        }
    }

    #[cfg(unix)]
    #[test]
    fn open_scan_reads_are_byte_exact_and_prefetched() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("scan-Data.db");
        let expected: Vec<u8> = (0..300_000usize).map(|i| (i * 7 % 253) as u8).collect();
        std::fs::write(&path, &expected).expect("write");

        let f = FileReadAt::open_scan(&path, 64 * 1024).expect("open_scan");
        assert_eq!(f.len().expect("len"), expected.len() as u64);
        let mut out = Vec::new();
        let mut buf = vec![0u8; 5_000];
        let mut off = 0u64;
        loop {
            let n = f.read_at(&mut buf, off).expect("read");
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
            off += n as u64;
        }
        assert_eq!(out, expected);
    }

    #[cfg(unix)]
    #[test]
    fn open_scan_of_a_missing_file_is_an_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(FileReadAt::open_scan(dir.path().join("gone-Data.db"), 4096).is_err());
    }

    #[test]
    fn read_session_resolves_descriptor_once_for_many_positional_reads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session-Data.db");
        std::fs::write(&path, b"abcdefgh").unwrap();
        let cache = Arc::new(FdCache::with_capacity(
            std::num::NonZeroUsize::new(1).unwrap(),
        ));
        let reader = FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap();
        let before = cache.clock.load(Ordering::Relaxed);
        reader
            .with_read_session(|session| {
                let after_acquire = cache.clock.load(Ordering::Relaxed);
                assert_eq!(after_acquire - before, 1);
                for offset in 0..8 {
                    let mut byte = [0];
                    session.read_exact_at(&mut byte, offset).unwrap();
                    assert_eq!(byte[0], b'a' + offset as u8);
                }
                let mut tail = [0; 4];
                assert_eq!(session.read_at(&mut tail, 6).unwrap(), 2);
                assert_eq!(&tail[..2], b"gh");
                assert_eq!(session.read_at(&mut tail, 8).unwrap(), 0);
                assert!(session.read_exact_at(&mut tail, 6).is_err());
                assert_eq!(session.len().unwrap(), 8);
                assert_eq!(cache.clock.load(Ordering::Relaxed), after_acquire);
                Ok(())
            })
            .unwrap();
        assert_eq!(cache.opens_observed(), 1);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn read_session_survives_eviction_and_releases_its_descriptor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("original-Data.db");
        let other = dir.path().join("other-Data.db");
        std::fs::write(&path, b"original").unwrap();
        std::fs::write(&other, b"other").unwrap();
        let cache = Arc::new(FdCache::with_capacity(
            std::num::NonZeroUsize::new(1).unwrap(),
        ));
        let reader = FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap();
        let weak = reader
            .with_read_session(|session| {
                let FileReadAtInner::Pinned(file) = &session.inner else {
                    panic!("expected scoped file")
                };
                let weak = Arc::downgrade(file);
                let _other = cache.get_or_open(&other)?;
                assert!(!cache.contains(&path));
                assert_eq!(cache.len(), 1);
                let mut bytes = [0; 8];
                session.read_exact_at(&mut bytes, 0)?;
                assert_eq!(&bytes, b"original");
                Ok(weak)
            })
            .unwrap();
        assert!(
            weak.upgrade().is_none(),
            "operation must release the evicted descriptor"
        );
    }

    #[test]
    fn read_session_preserves_missing_file_error() {
        let dir = tempfile::tempdir().unwrap();
        let reader = FileReadAt::open_evicted(dir.path().join("missing-Data.db"));
        assert!(reader
            .with_read_session(|session| session.read_at(&mut [0], 0))
            .is_err());
    }

    #[test]
    fn mapped_slice_borrows_pages_without_touching_scratch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("borrow-Partitions.db");
        std::fs::write(&path, b"abcdefgh").unwrap();
        let reader = FileReadAt::open_index_with_policy(&path, u64::MAX, 0).unwrap();
        let mut scratch = [0x55; 3];
        let bytes = reader.read_exact_slice(&mut scratch, 2).unwrap();
        assert_eq!(bytes, b"cde");
        let FileReadAtInner::Mmap { mapped, .. } = &reader.inner else {
            panic!("expected mapped index")
        };
        assert_eq!(bytes.as_ptr(), mapped.mmap[2..].as_ptr());
        assert_eq!(scratch, [0x55; 3]);
        assert!(reader.read_exact_slice(&mut scratch, 7).is_err());
    }

    #[test]
    fn mapped_and_positional_slices_agree_at_all_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("boundaries-Partitions.db");
        let data: &[u8] = b"abcdefgh";
        std::fs::write(&path, data).unwrap();
        let mapped = FileReadAt::open_index_with_policy(&path, u64::MAX, 0).unwrap();
        for offset in [0, 1, 7, 8, 9, u64::MAX] {
            for len in [0, 1, 3, 8, 16] {
                let mut direct_scratch = [0; 16];
                let mut fallback_scratch = [0; 16];
                let direct = mapped.read_exact_slice(&mut direct_scratch[..len], offset);
                let fallback = data.read_exact_slice(&mut fallback_scratch[..len], offset);
                match (direct, fallback) {
                    (Ok(a), Ok(b)) => assert_eq!(a, b),
                    (Err(a), Err(b)) => assert_eq!(a.to_string(), b.to_string()),
                    other => panic!("slice mismatch at offset={offset}, len={len}: {other:?}"),
                }
            }
        }
    }

    #[test]
    fn positional_slice_fallback_fills_reusable_scratch() {
        let reader: &[u8] = b"abcdefgh";
        let mut scratch = [0x55; 3];
        let bytes = reader.read_exact_slice(&mut scratch, 2).unwrap();
        assert_eq!(bytes, b"cde");
        assert_eq!(bytes.as_ptr(), scratch.as_ptr());
        assert!(reader.read_exact_slice(&mut scratch, 7).is_err());
    }

    #[test]
    fn slice_read_at_basic() {
        let data: &[u8] = b"hello world";
        let mut buf = [0u8; 5];
        let n = data.read_at(&mut buf, 0).unwrap();
        assert_eq!(n, 5);
        assert_eq!(&buf, b"hello");
    }

    #[test]
    fn positional_reader_preserves_overlapping_ranges_and_length() {
        let (reader, reads, len_calls) = CountingReadAt::new(b"abcdefgh".to_vec());

        let mut first = [0u8; 2];
        reader.read_exact_at(&mut first, 0).unwrap();
        assert_eq!(&first, b"ab");

        let mut second = [0u8; 2];
        reader.read_exact_at(&mut second, 1).unwrap();
        assert_eq!(&second, b"bc");

        let mut third = [0u8; 2];
        reader.read_exact_at(&mut third, 5).unwrap();
        assert_eq!(&third, b"fg");

        assert_eq!(reader.len().unwrap(), 8);
        assert_eq!(reads.load(Ordering::Relaxed), 3);
        assert_eq!(len_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn slice_read_at_offset() {
        let data: &[u8] = b"hello world";
        let mut buf = [0u8; 5];
        let n = data.read_at(&mut buf, 6).unwrap();
        assert_eq!(n, 5);
        assert_eq!(&buf, b"world");
    }

    #[test]
    fn slice_read_at_past_eof() {
        let data: &[u8] = b"hi";
        let mut buf = [0u8; 5];
        let n = data.read_at(&mut buf, 100).unwrap();
        assert_eq!(n, 0);
    }

    #[test]
    fn slice_read_at_partial() {
        let data: &[u8] = b"hi";
        let mut buf = [0u8; 5];
        let n = data.read_at(&mut buf, 0).unwrap();
        assert_eq!(n, 2);
        assert_eq!(&buf[..2], b"hi");
    }

    #[test]
    fn slice_len() {
        let data: &[u8] = b"hello";
        assert_eq!(ReadAt::len(&data).unwrap(), 5);
    }

    #[test]
    fn slice_is_empty() {
        let empty: &[u8] = b"";
        assert!(ReadAt::is_empty(&empty).unwrap());
        let nonempty: &[u8] = b"x";
        assert!(!ReadAt::is_empty(&nonempty).unwrap());
    }

    #[test]
    fn read_exact_at_success() {
        let data: &[u8] = b"hello";
        let mut buf = [0u8; 5];
        data.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"hello");
    }

    #[test]
    fn read_exact_at_eof_error() {
        let data: &[u8] = b"hi";
        let mut buf = [0u8; 5];
        let err = data.read_exact_at(&mut buf, 0).unwrap_err();
        assert!(err.to_string().contains("wanted 5 bytes, got 2"));
    }

    #[test]
    fn file_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.dat");

        let data = b"hello world from ferrosa";
        {
            let mut writer = FileWriteAt::create(&path).unwrap();
            writer.write_all_at(data, 0).unwrap();
            writer.flush().unwrap();
        }

        let reader = FileReadAt::open(&path).unwrap();
        assert_eq!(reader.len().unwrap(), data.len() as u64);

        let mut buf = vec![0u8; data.len()];
        reader.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(buf, data);

        // Partial read at offset
        let mut buf2 = [0u8; 5];
        reader.read_exact_at(&mut buf2, 6).unwrap();
        assert_eq!(&buf2, b"world");
    }

    #[test]
    fn data_component_truncation_returns_eof_instead_of_sigbus() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1-Data.db");
        std::fs::write(&path, b"0123456789").unwrap();

        let reader = FileReadAt::open(&path).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(1)
            .unwrap();

        let mut buf = [0u8; 4];
        let err = reader.read_exact_at(&mut buf, 6).unwrap_err();
        assert!(
            err.to_string().contains("wanted 4 bytes"),
            "truncated data component must surface EOF, got: {err}"
        );
    }

    #[test]
    fn small_index_components_use_shared_buffers() {
        let dir = tempfile::tempdir().unwrap();
        let partitions = dir.path().join("1-Partitions.db");
        let rows = dir.path().join("1-Rows.db");
        std::fs::write(&partitions, b"partitions").unwrap();
        std::fs::write(&rows, b"rows").unwrap();

        assert!(matches!(
            FileReadAt::open(&partitions).unwrap().inner,
            FileReadAtInner::BufferedIndex(_)
        ));
        assert!(matches!(
            FileReadAt::open(&rows).unwrap().inner,
            FileReadAtInner::BufferedIndex(_)
        ));
    }

    /// Flush and compaction open the reader they publish on the staged names
    /// (`{gen}-Partitions.db.{pid}.tmp`) and keep it after the rename. Its
    /// index must be held in memory like any other, or every lookup through
    /// the published reader is a positional file read.
    #[test]
    fn staged_index_components_use_shared_buffers() {
        let dir = tempfile::tempdir().unwrap();
        let staged = |name: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, b"index bytes").unwrap();
            FileReadAt::open(&path).unwrap()
        };

        for name in ["7-Partitions.db.4242.tmp", "7-Rows.db.4242.tmp"] {
            let reader = staged(name);
            assert!(
                matches!(reader.inner, FileReadAtInner::BufferedIndex(_)),
                "{name} must be memory-backed"
            );
            // After promotion the bytes are still served, from memory.
            let published = dir.path().join(name.trim_end_matches(".4242.tmp"));
            std::fs::rename(dir.path().join(name), &published).unwrap();
            let reader = reader.after_rename(&dir.path().join(name), &published);
            let mut buf = [0u8; 5];
            reader.read_exact_at(&mut buf, 0).unwrap();
            assert_eq!(&buf, b"index");
        }
        // Not index components: staged data, and names that only resemble one.
        for name in [
            "7-Data.db.4242.tmp",
            "7-Partitions.db.bak",
            "7-Partitions.db.x1.tmp",
            "7-Partitions.db..tmp",
        ] {
            assert!(
                matches!(staged(name).inner, FileReadAtInner::CachedFd { .. }),
                "{name} must stay file-backed"
            );
        }
    }

    /// A resident-only read is served by memory-backed components and stops
    /// before any descriptor is opened or read on a file-backed one.
    #[test]
    fn resident_only_reads_refuse_file_backed_components() {
        use ferrosa_common::read_scope::{resident_only, ReadBudget, ReadRefusal};

        let dir = tempfile::tempdir().unwrap();
        let index = dir.path().join("1-Partitions.db");
        let data = dir.path().join("1-Data.db");
        std::fs::write(&index, b"partitions").unwrap();
        std::fs::write(&data, b"data bytes").unwrap();
        let cache = Arc::new(FdCache::with_capacity(
            std::num::NonZeroUsize::new(4).unwrap(),
        ));
        let buffered = FileReadAt::open(&index).unwrap();
        let file_backed = FileReadAt::open_with_cache(&data, Arc::clone(&cache)).unwrap();
        let mapped = FileReadAt::open_index_with_policy(&index, u64::MAX, 0).unwrap();
        assert!(matches!(mapped.inner, FileReadAtInner::Mmap { .. }));

        let (read, refused) = resident_only(ReadBudget::default(), || {
            let mut buf = [0u8; 4];
            buffered.with_read_session(|r| r.read_exact_at(&mut buf, 0))?;
            Ok::<_, ferrosa_common::Error>(buf)
        });
        assert_eq!((&read.unwrap(), refused), (b"part", None));

        let opens_before = cache.opens_observed();
        for (reader, expected) in [
            (&file_backed, ReadRefusal::FileIo),
            (&mapped, ReadRefusal::IndexMapped),
        ] {
            let (read, refused) = resident_only(ReadBudget::default(), || {
                let mut buf = [0u8; 4];
                reader.with_read_session(|r| r.read_exact_at(&mut buf, 0))
            });
            assert!(read.is_err());
            assert_eq!(refused, Some(expected));
        }
        let (len, refused) = resident_only(ReadBudget::default(), || file_backed.len());
        assert!(len.is_err());
        assert_eq!(refused, Some(ReadRefusal::FileIo));
        assert_eq!(
            cache.opens_observed(),
            opens_before,
            "a refused read opens no descriptor"
        );

        // Outside a scope the same readers read normally.
        let mut buf = [0u8; 4];
        file_backed.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"data");
        mapped.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"part");
    }

    fn os_page_size() -> usize {
        // SAFETY: sysconf has no preconditions.
        usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap()
    }

    /// A patterned index component large enough to span several OS pages,
    /// opened as a demand-paged mapping (the buffer limit is 0).
    fn mapped_index(pages: usize) -> (tempfile::TempDir, FileReadAt, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1-Partitions.db");
        let bytes: Vec<u8> = (0..pages * os_page_size())
            .map(|i| (i % 251) as u8)
            .collect();
        std::fs::write(&path, &bytes).unwrap();
        let reader = FileReadAt::open_index_with_policy(&path, u64::MAX, 0).unwrap();
        assert!(matches!(reader.inner, FileReadAtInner::Mmap { .. }));
        (dir, reader, bytes)
    }

    fn inline_read(
        reader: &FileReadAt,
        offset: u64,
        len: usize,
    ) -> (
        Result<Vec<u8>>,
        Option<ferrosa_common::read_scope::ReadRefusal>,
    ) {
        use ferrosa_common::read_scope::{resident_only, ReadBudget};
        resident_only(ReadBudget::default(), || {
            let mut buf = vec![0u8; len];
            reader.read_exact_at(&mut buf, offset)?;
            Ok(buf)
        })
    }

    /// The lab profile's hop: a mapped index read refused inline on every
    /// read although its pages were resident. Once a blocking read has
    /// touched (and locked) a range, the same range is served inline, with
    /// the same bytes.
    #[test]
    fn a_range_read_on_the_blocking_path_is_served_inline_afterwards() {
        let page = os_page_size();
        let (_dir, mapped, bytes) = mapped_index(4);
        let offset = page as u64 + 16;
        let mut blocking = vec![0u8; 4096];
        mapped.read_exact_at(&mut blocking, offset).unwrap();
        assert_eq!(blocking, bytes[page + 16..page + 16 + 4096]);

        let (read, refused) = inline_read(&mapped, offset, 4096);
        assert_eq!(refused, None, "a locked mapped range must be read inline");
        assert_eq!(read.unwrap(), blocking);

        // The borrowed-slice path takes the same gate.
        let (slice, refused) = ferrosa_common::read_scope::resident_only(
            ferrosa_common::read_scope::ReadBudget::default(),
            || {
                let mut scratch = vec![0u8; 4096];
                mapped
                    .read_exact_slice(&mut scratch, offset)
                    .map(<[u8]>::to_vec)
            },
        );
        assert_eq!(refused, None);
        assert_eq!(slice.unwrap(), blocking);
    }

    /// Negative control: a range no blocking read touched is still refused,
    /// and the refusal leaves it unread.
    #[test]
    fn a_range_never_read_on_the_blocking_path_is_still_refused() {
        use ferrosa_common::read_scope::ReadRefusal;
        let page = os_page_size() as u64;
        let (_dir, mapped, _) = mapped_index(4);
        let mut blocking = vec![0u8; 64];
        mapped.read_exact_at(&mut blocking, 0).unwrap();

        let (read, refused) = inline_read(&mapped, 2 * page, 64);
        assert!(read.is_err());
        assert_eq!(refused, Some(ReadRefusal::IndexMapped));
    }

    /// A range spanning a locked page and an unlocked one is refused: one
    /// page that can fault is enough to block a runtime worker.
    #[test]
    fn a_range_spanning_a_locked_and_an_unlocked_page_is_refused() {
        use ferrosa_common::read_scope::ReadRefusal;
        let page = os_page_size() as u64;
        let (_dir, mapped, bytes) = mapped_index(4);
        let mut first = vec![0u8; 32];
        mapped.read_exact_at(&mut first, page - 32).unwrap();
        // The touched page alone is served inline...
        let (read, refused) = inline_read(&mapped, page - 32, 32);
        assert_eq!((read.unwrap(), refused), (first, None));
        // ...but not a range that runs into the next page.
        let (read, refused) = inline_read(&mapped, page - 32, 64);
        assert!(read.is_err());
        assert_eq!(refused, Some(ReadRefusal::IndexMapped));
        // Once the blocking path has read across the boundary, it is inline.
        let mut across = vec![0u8; 64];
        mapped.read_exact_at(&mut across, page - 32).unwrap();
        let (read, refused) = inline_read(&mapped, page - 32, 64);
        assert_eq!((read.unwrap(), refused), (across.clone(), None));
        assert_eq!(across, bytes[page as usize - 32..page as usize + 32]);
    }

    fn mapped_index_with(
        pages: usize,
        enabled: bool,
        budget_bytes: u64,
    ) -> (
        tempfile::TempDir,
        FileReadAt,
        Arc<crate::index_memory::IndexBufferBudget>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("2-Partitions.db");
        std::fs::write(&path, vec![9u8; pages * os_page_size()]).unwrap();
        let budget = Arc::new(crate::index_memory::IndexBufferBudget::new(budget_bytes));
        let locking = crate::index_residency::PageLocking {
            enabled,
            budget: Arc::clone(&budget),
            drain_timeout: std::time::Duration::from_secs(5),
        };
        let reader = FileReadAt::open_index_with_locking(&path, u64::MAX, 0, locking).unwrap();
        assert!(matches!(reader.inner, FileReadAtInner::Mmap { .. }));
        (dir, reader, budget)
    }

    /// When the budget cannot hold the pages, nothing is locked or marked:
    /// the read is refused inline as before, and the refusal is counted.
    #[test]
    fn a_page_lock_the_budget_refuses_leaves_the_range_refused_and_counted() {
        use crate::index_residency::{page_lock_refused_total, PageLockRefusal};
        use ferrosa_common::read_scope::ReadRefusal;
        let page = os_page_size() as u64;
        let (_dir, mapped, budget) = mapped_index_with(2, true, page - 1);
        let before = page_lock_refused_total(PageLockRefusal::Budget);

        let mut buf = vec![0u8; 16];
        mapped.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(buf, vec![9u8; 16], "the blocking read itself is unaffected");

        assert!(page_lock_refused_total(PageLockRefusal::Budget) > before);
        assert_eq!(budget.used(), 0, "a refused lock holds no budget");
        let (read, refused) = inline_read(&mapped, 0, 16);
        assert!(read.is_err());
        assert_eq!(refused, Some(ReadRefusal::IndexMapped));
    }

    /// With the switch off, pages are never locked, every inline read of the
    /// mapping is refused as before, and the blocking reads are counted.
    #[test]
    fn with_page_locking_off_mapped_reads_are_refused_and_counted() {
        use crate::index_residency::{page_lock_refused_total, PageLockRefusal};
        use ferrosa_common::read_scope::ReadRefusal;
        let (_dir, mapped, budget) = mapped_index_with(2, false, u64::MAX);
        let before = page_lock_refused_total(PageLockRefusal::Disabled);

        let mut buf = vec![0u8; 16];
        mapped.read_exact_at(&mut buf, 0).unwrap();

        assert!(page_lock_refused_total(PageLockRefusal::Disabled) > before);
        assert_eq!(budget.used(), 0);
        let (read, refused) = inline_read(&mapped, 0, 16);
        assert!(read.is_err());
        assert_eq!(refused, Some(ReadRefusal::IndexMapped));
    }

    /// Locked bytes are reserved once per page, and the reservation goes back
    /// to the budget when the mapping's last owner drops.
    #[test]
    fn locked_page_bytes_are_reserved_once_and_released_when_the_mapping_drops() {
        let page = os_page_size() as u64;
        let (_dir, mapped, budget) = mapped_index_with(4, true, u64::MAX);
        let mut buf = vec![0u8; 16];
        mapped.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(budget.used(), page);
        // Re-reading a locked page reserves nothing more; a new page does.
        mapped.read_exact_at(&mut buf, 8).unwrap();
        assert_eq!(budget.used(), page);
        mapped.read_exact_at(&mut buf, 2 * page - 8).unwrap();
        assert_eq!(budget.used(), 3 * page);
        let FileReadAtInner::Mmap { mapped: index, .. } = &mapped.inner else {
            panic!("expected mapped index")
        };
        assert_eq!(index.resident.held_bytes(), 3 * page);

        drop(mapped);
        assert_eq!(
            budget.used(),
            0,
            "dropping the mapping releases its locked bytes"
        );
    }

    #[test]
    fn the_page_lock_switch_takes_booleans_and_refuses_typos() {
        use crate::index_residency::{lock_resident_from, INDEX_MMAP_LOCK_RESIDENT_ENV};
        assert_eq!(lock_resident_from(None), Ok(true));
        assert_eq!(lock_resident_from(Some(" ")), Ok(true));
        assert_eq!(lock_resident_from(Some("on")), Ok(true));
        for off in ["0", "false", "OFF", " no "] {
            assert_eq!(lock_resident_from(Some(off)), Ok(false), "{off:?}");
        }
        let err = lock_resident_from(Some("maybe")).unwrap_err();
        assert!(err.contains(INDEX_MMAP_LOCK_RESIDENT_ENV), "{err}");
    }

    #[test]
    fn a_malformed_index_budget_is_an_error_naming_the_variable() {
        use crate::index_memory::buffer_budget_from;
        assert_eq!(buffer_budget_from(None, 1024), Ok(512));
        assert_eq!(buffer_budget_from(Some("4096"), 1024), Ok(4096));
        let err = buffer_budget_from(Some("lots"), 1024).unwrap_err();
        assert!(
            err.contains("FERROSA_SSTABLE_INDEX_BUFFER_BUDGET_BYTES"),
            "{err}"
        );
    }

    #[test]
    fn page_lock_metrics_render_every_reason() {
        let mut out = String::new();
        crate::index_residency::render_prometheus(&mut out);
        for reason in crate::index_residency::PageLockRefusal::ALL {
            assert!(
                out.contains(&format!(
                    "ferrosa_sstable_index_page_lock_refused_total{{reason=\"{}\"}}",
                    reason.name()
                )),
                "{out}"
            );
        }
        assert!(out.contains("ferrosa_sstable_index_locked_bytes "));
        assert!(out.contains("ferrosa_sstable_index_page_unlocked_total{reason=\"budget\"} "));
        assert!(out.contains("ferrosa_sstable_index_page_unlock_drain_timeouts_total "));
    }

    #[test]
    fn the_unlock_drain_timeout_takes_milliseconds_in_range_and_refuses_typos() {
        use crate::index_residency::{drain_timeout_from, INDEX_UNLOCK_DRAIN_TIMEOUT_MS_ENV};
        use std::time::Duration;
        assert_eq!(drain_timeout_from(None), Ok(Duration::from_millis(1_000)));
        assert_eq!(
            drain_timeout_from(Some(" ")),
            Ok(Duration::from_millis(1_000))
        );
        assert_eq!(
            drain_timeout_from(Some("250")),
            Ok(Duration::from_millis(250))
        );
        for bad in ["0", "60001", "soon", "-5"] {
            let err = drain_timeout_from(Some(bad)).unwrap_err();
            assert!(
                err.contains(INDEX_UNLOCK_DRAIN_TIMEOUT_MS_ENV),
                "{bad}: {err}"
            );
        }
    }

    /// The mapping's SAFETY claim is that a component is never truncated or rewritten in place:
    /// compaction publishes a replacement by rename, and GC unlinks. Both leave the mapped inode
    /// intact, so a reader opened before the compaction must keep answering with the bytes it
    /// opened. Truncation is the one operation that would fault (SIGBUS), and no test can call it
    /// without killing the process — so pin the two operations that actually happen instead.
    #[test]
    fn a_mapped_index_survives_replacement_and_removal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1-Partitions.db");
        std::fs::write(&path, b"first").unwrap();
        let reader = FileReadAt::open_index_with_policy(&path, u64::MAX, 0).unwrap();
        assert!(matches!(reader.inner, FileReadAtInner::Mmap { .. }));

        // Compaction publishes the replacement by rename, never in place.
        let tmp = dir.path().join("1-Partitions.db.tmp");
        std::fs::write(&tmp, b"second").unwrap();
        std::fs::rename(&tmp, &path).unwrap();

        let mut buf = [0u8; 5];
        assert_eq!(reader.read_at(&mut buf, 0).unwrap(), 5);
        assert_eq!(&buf, b"first", "the mapping still sees the inode it opened");

        // GC unlinks the file while a reader holds the mapping.
        std::fs::remove_file(&path).unwrap();
        let mut buf = [0u8; 5];
        assert_eq!(reader.read_at(&mut buf, 0).unwrap(), 5);
        assert_eq!(
            &buf, b"first",
            "an unlinked mapping stays readable until it is dropped"
        );
    }

    #[test]
    fn file_write_at_offset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("offset.dat");

        let mut writer = FileWriteAt::create(&path).unwrap();
        // Write "hello" at offset 0
        writer.write_all_at(b"hello", 0).unwrap();
        // Write "world" at offset 10
        writer.write_all_at(b"world", 10).unwrap();
        writer.flush().unwrap();

        let reader = FileReadAt::open(&path).unwrap();
        assert_eq!(reader.len().unwrap(), 15);

        let mut buf = [0u8; 5];
        reader.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"hello");

        reader.read_exact_at(&mut buf, 10).unwrap();
        assert_eq!(&buf, b"world");
    }

    // ---- LRU fd-cache contracts ----
    //
    // The previous contract ("idle FileReadAt holds no fd AND each read closes
    // its transient descriptor immediately") was reopen-per-pread. Profiling
    // (`specs/in-process/bug-streaming-range-read-perf-50x-floor.md`) showed
    // this dominated streaming range-read cost — ~10 reopen syscalls per
    // partition body decode. The new contract:
    //
    //   1. Constructing a `FileReadAt` does not open an fd (idle = no fd).
    //   2. First `read_at` opens the fd and inserts it into a tunable LRU
    //      cache keyed by path. Subsequent reads to the same path reuse it.
    //   3. When capacity is exceeded the LRU entry is evicted; its fd closes
    //      when the last `Arc<File>` drops.
    //   4. Dropping a `FileReadAt` evicts its entry — so when compaction
    //      removes an SSTable on disk, the cache does not pin its inode.

    use super::{FdCache, FileReadAt, ReadAt, WriteAt};
    use std::num::NonZeroUsize;

    #[test]
    fn cached_fd_hit_does_not_wait_for_cache_writer() {
        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(2).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock-free-hit.db");
        std::fs::write(&path, b"immutable bytes").unwrap();
        let reader = FileReadAt::open_with_cache(&path, cache.clone()).unwrap();
        let mut initial = [0u8; 15];
        reader.read_exact_at(&mut initial, 0).unwrap();
        let opens = cache.opens_observed();
        let writer = cache.inner.lock().unwrap();
        let (tx, rx) = crossbeam_channel::bounded(1);
        let job = std::thread::spawn(move || {
            let mut bytes = [0u8; 15];
            reader.read_exact_at(&mut bytes, 0).unwrap();
            tx.send(bytes).unwrap();
        });
        let result = rx.recv_timeout(std::time::Duration::from_secs(1));
        drop(writer);
        job.join().unwrap();
        assert_eq!(
            result.expect("fd cache hit waited for writer"),
            *b"immutable bytes"
        );
        assert_eq!(cache.opens_observed(), opens);
    }

    #[test]
    fn open_does_not_populate_cache() {
        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(8).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("idle.db");
        std::fs::write(&path, b"abcd").unwrap();

        let _reader = FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap();

        assert_eq!(
            cache.len(),
            0,
            "constructing FileReadAt must not insert into the fd cache"
        );
    }

    #[test]
    fn first_read_populates_cache_and_subsequent_reads_reuse_it() {
        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(8).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reuse.db");
        std::fs::write(&path, b"abcdefghij").unwrap();

        let reader = FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap();
        let opens_before = cache.opens_observed();

        for offset in 0..8 {
            let mut buf = [0u8; 2];
            reader.read_exact_at(&mut buf, offset).unwrap();
        }

        let opens_after = cache.opens_observed();
        assert_eq!(cache.len(), 1, "single path => single cache entry");
        assert!(cache.contains(&path));
        assert_eq!(
            opens_after - opens_before,
            1,
            "the underlying file must be opened exactly once across N reads"
        );
    }

    #[test]
    fn many_readers_same_path_share_one_fd() {
        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(8).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.db");
        std::fs::write(&path, b"ferrosa shared component").unwrap();
        let readers: Vec<_> = (0..32)
            .map(|_| FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap())
            .collect();
        let opens_before = cache.opens_observed();

        for r in &readers {
            let mut buf = [0u8; 7];
            r.read_exact_at(&mut buf, 0).unwrap();
            assert_eq!(&buf, b"ferrosa");
        }

        assert_eq!(cache.len(), 1, "all 32 readers must collapse to one entry");
        assert_eq!(
            cache.opens_observed() - opens_before,
            1,
            "underlying open() must be called exactly once across all readers"
        );
    }

    #[test]
    fn default_fd_cache_capacity_leaves_headroom_under_low_ulimit() {
        let cap = super::fd_cache_capacity(None, Some(1024));

        assert!(
            cap.get() <= 256,
            "default fd cache cap must leave process headroom under ulimit 1024, got {}",
            cap
        );
    }

    #[test]
    fn lru_evicts_least_recently_used_when_capacity_exceeded() {
        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(3).unwrap()));
        let dir = tempfile::tempdir().unwrap();

        let mut entries = Vec::new();
        for i in 0..4 {
            let p = dir.path().join(format!("file-{i}.db"));
            std::fs::write(&p, b"data").unwrap();
            let r = FileReadAt::open_with_cache(&p, Arc::clone(&cache)).unwrap();
            let mut buf = [0u8; 2];
            r.read_exact_at(&mut buf, 0).unwrap();
            entries.push((p, r));
        }

        assert_eq!(cache.len(), 3, "cache must not exceed capacity");
        assert!(
            !cache.contains(&entries[0].0),
            "oldest entry must be evicted: {:?}",
            entries[0].0
        );
        for (p, _) in &entries[1..] {
            assert!(cache.contains(p), "recent entry missing: {p:?}");
        }
    }

    #[test]
    fn dropping_filereadat_evicts_cache_entry() {
        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(8).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("drop.db");
        std::fs::write(&path, b"xyz").unwrap();

        let reader = FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap();
        let mut buf = [0u8; 2];
        reader.read_exact_at(&mut buf, 0).unwrap();
        assert!(cache.contains(&path));

        drop(reader);

        assert!(
            !cache.contains(&path),
            "Drop must evict the entry so a deleted SSTable's inode does not stay pinned"
        );
    }

    #[test]
    fn read_returns_error_when_underlying_file_is_unreadable() {
        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(4).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.db");
        // Validation at open time still requires the file to exist; first read
        // populates the cache from the same path.
        std::fs::write(&path, b"present").unwrap();
        let reader = FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap();

        // Remove the file *and* drop the FileReadAt's cache entry, so the next
        // read has to reopen. The reopen must fail loudly.
        std::fs::remove_file(&path).unwrap();
        cache.invalidate_for_test(&path);

        let mut buf = [0u8; 4];
        let err = reader.read_exact_at(&mut buf, 0).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("No such file") || msg.contains("missing.db") || msg.contains("ENOENT"),
            "expected open-error surfaced from read_at, got: {msg}"
        );
    }

    #[test]
    fn cached_data_component_rehydrates_missing_file_before_retrying_read() {
        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(4).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1-Data.db");
        let restored = b"restored sstable bytes";
        std::fs::write(&path, b"original bytes").unwrap();

        let reader = FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap();
        std::fs::remove_file(&path).unwrap();
        cache.invalidate_for_test(&path);

        let hook_path = path.clone();
        let hook_calls = Arc::new(AtomicU64::new(0));
        let hook_calls_for_hook = Arc::clone(&hook_calls);
        register_file_read_rehydration_hook(Arc::new(move |missing_path| {
            if missing_path != hook_path {
                return Ok(false);
            }
            hook_calls_for_hook.fetch_add(1, Ordering::Relaxed);
            std::fs::write(missing_path, restored)?;
            Ok(true)
        }));

        let mut buf = vec![0u8; restored.len()];
        reader
            .with_read_session(|session| session.read_exact_at(&mut buf, 0))
            .unwrap();

        assert_eq!(buf, restored);
        assert_eq!(hook_calls.load(Ordering::Relaxed), 1);
        assert_eq!(reader.len().unwrap(), restored.len() as u64);
    }

    #[test]
    fn cached_data_component_reads_evicted_range_without_full_rehydrate() {
        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(4).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("range-fast-path-Data.db");
        std::fs::write(&path, b"local seed bytes").unwrap();

        let reader = FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap();
        std::fs::remove_file(&path).unwrap();
        cache.invalidate_for_test(&path);

        let remote = Arc::new(b"0123456789abcdef".to_vec());
        let hook_path = path.clone();
        let range_calls = Arc::new(AtomicU64::new(0));
        let len_calls = Arc::new(AtomicU64::new(0));
        let range_calls_for_hook = Arc::clone(&range_calls);
        let remote_for_range = Arc::clone(&remote);
        register_file_read_range_hook(Arc::new(move |missing_path, offset, len| {
            if missing_path != hook_path {
                return Ok(None);
            }
            range_calls_for_hook.fetch_add(1, Ordering::Relaxed);
            let start = offset as usize;
            let end = start.saturating_add(len).min(remote_for_range.len());
            Ok(Some(remote_for_range[start..end].to_vec()))
        }));

        let hook_path = path.clone();
        let remote_for_len = Arc::clone(&remote);
        let len_calls_for_hook = Arc::clone(&len_calls);
        register_file_read_len_hook(Arc::new(move |missing_path| {
            if missing_path != hook_path {
                return Ok(None);
            }
            len_calls_for_hook.fetch_add(1, Ordering::Relaxed);
            Ok(Some(remote_for_len.len() as u64))
        }));

        let mut buf = [0u8; 4];
        reader
            .with_read_session(|session| session.read_exact_at(&mut buf, 4))
            .unwrap();

        assert_eq!(&buf, b"4567");
        assert_eq!(reader.len().unwrap(), remote.len() as u64);
        assert_eq!(range_calls.load(Ordering::Relaxed), 1);
        assert_eq!(len_calls.load(Ordering::Relaxed), 1);
        assert!(
            !path.exists(),
            "range fast path must not rehydrate the whole component"
        );
    }

    #[test]
    fn open_evicted_serves_ranges_without_touching_or_rehydrating_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("evicted-open-Data.db");
        let remote = Arc::new(b"0123456789abcdef".to_vec());
        let rehydrations = Arc::new(AtomicU64::new(0));

        let hook_path = path.clone();
        let remote_for_range = Arc::clone(&remote);
        register_file_read_range_hook(Arc::new(move |p, offset, len| {
            if p != hook_path {
                return Ok(None);
            }
            let start = offset as usize;
            let end = start.saturating_add(len).min(remote_for_range.len());
            Ok(Some(remote_for_range[start..end].to_vec()))
        }));
        let hook_path = path.clone();
        let remote_for_len = Arc::clone(&remote);
        register_file_read_len_hook(Arc::new(move |p| {
            Ok((p == hook_path).then(|| remote_for_len.len() as u64))
        }));
        let hook_path = path.clone();
        let rehydrations_for_hook = Arc::clone(&rehydrations);
        register_file_read_rehydration_hook(Arc::new(move |p| {
            if p == hook_path {
                rehydrations_for_hook.fetch_add(1, Ordering::Relaxed);
            }
            Ok(false)
        }));

        let reader = FileReadAt::open_evicted(&path);
        let mut buf = [0u8; 4];
        reader.read_exact_at(&mut buf, 6).unwrap();

        assert_eq!(&buf, b"6789");
        assert_eq!(reader.len().unwrap(), remote.len() as u64);
        assert!(!path.exists(), "no local file may appear");
        assert_eq!(
            rehydrations.load(Ordering::Relaxed),
            0,
            "a servable range must not trigger a whole-generation rehydrate"
        );
    }

    /// A hook call in flight must not hold the hook registry. Hooks do network
    /// I/O (a rehydration downloads whole components, minutes for a large
    /// `Data.db`); with the registry's read guard held across the call, a
    /// registration queued as a writer and every later evicted read in the
    /// process blocked behind it until that download finished.
    #[test]
    fn a_hook_call_in_flight_does_not_block_hook_registration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("slow-remote-Data.db");
        let (entered_tx, entered_rx) = crossbeam_channel::unbounded::<()>();
        let (release_tx, release_rx) = crossbeam_channel::unbounded::<()>();
        let hook_path = path.clone();
        register_file_read_range_hook(Arc::new(move |p, _offset, len| {
            if p != hook_path {
                return Ok(None);
            }
            entered_tx.send(()).expect("test is waiting");
            release_rx.recv().expect("test releases the hook");
            Ok(Some(vec![7u8; len]))
        }));

        let reader_path = path.clone();
        let reader = std::thread::spawn(move || {
            let mut buf = [0u8; 4];
            FileReadAt::open_evicted(&reader_path)
                .read_at(&mut buf, 0)
                .map(|n| buf[..n].to_vec())
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the read reaches the hook");

        let (registered_tx, registered_rx) = crossbeam_channel::unbounded::<()>();
        let registrar = std::thread::spawn(move || {
            // The SAME registry the in-flight call is reading.
            register_file_read_range_hook(Arc::new(|_, _, _| Ok(None)));
            registered_tx.send(()).expect("test is waiting");
        });
        let registered_in_flight = registered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .is_ok();
        // Release before asserting: a hook left parked would wedge every
        // other test that reads through the shared registry.
        release_tx.send(()).expect("hook is parked");
        let read = reader.join().expect("reader thread");
        registrar.join().expect("registrar thread");

        assert!(
            registered_in_flight,
            "registering a hook waited for an unrelated hook call to finish"
        );
        assert_eq!(read.expect("the read is served"), vec![7u8; 4]);
    }

    /// The same for the rehydration registry, whose hooks download whole
    /// components: a `rehydrate_file` in flight must not block registration.
    #[test]
    fn a_rehydration_in_flight_does_not_block_hook_registration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("slow-rehydrate-Data.db");
        let (entered_tx, entered_rx) = crossbeam_channel::unbounded::<()>();
        let (release_tx, release_rx) = crossbeam_channel::unbounded::<()>();
        let hook_path = path.clone();
        register_file_read_rehydration_hook(Arc::new(move |p| {
            if p != hook_path {
                return Ok(false);
            }
            entered_tx.send(()).expect("test is waiting");
            release_rx.recv().expect("test releases the hook");
            Ok(true)
        }));

        let rehydrate_path = path.clone();
        let rehydrator = std::thread::spawn(move || rehydrate_file(&rehydrate_path));
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the rehydration reaches the hook");

        let (registered_tx, registered_rx) = crossbeam_channel::unbounded::<()>();
        let registrar = std::thread::spawn(move || {
            register_file_read_rehydration_hook(Arc::new(|_| Ok(false)));
            registered_tx.send(()).expect("test is waiting");
        });
        let registered_in_flight = registered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .is_ok();
        release_tx.send(()).expect("hook is parked");
        let rehydrated = rehydrator.join().expect("rehydrator thread");
        registrar.join().expect("registrar thread");

        assert!(
            registered_in_flight,
            "registering a hook waited for an in-flight rehydration to finish"
        );
        assert!(
            rehydrated.expect("rehydration result"),
            "the hook reported success"
        );
    }

    #[test]
    fn open_evicted_fails_loud_when_no_hook_can_serve_the_read() {
        let dir = tempfile::tempdir().unwrap();
        let reader = FileReadAt::open_evicted(dir.path().join("nobody-owns-this-Data.db"));
        let mut buf = [0u8; 4];

        let err = reader
            .read_at(&mut buf, 0)
            .expect_err("an unservable read of a missing file must be an error");

        assert!(is_not_found(&err), "expected NotFound, got {err}");
        assert!(reader.len().is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn idle_filereadat_holds_no_process_fd() {
        fn open_fd_count() -> usize {
            std::fs::read_dir("/proc/self/fd").unwrap().count()
        }

        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(64).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("idle-proc-fd.db");
        std::fs::write(&path, b"ferrosa idle bytes").unwrap();

        let baseline = open_fd_count();
        let readers: Vec<_> = (0..256)
            .map(|_| FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap())
            .collect();
        let after_open = open_fd_count();

        assert!(
            after_open <= baseline + 8,
            "constructing FileReadAt must not pin fds: baseline={baseline}, after_open={after_open}"
        );
        drop(readers);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn active_same_path_readers_pin_at_most_one_fd() {
        fn open_fd_count() -> usize {
            std::fs::read_dir("/proc/self/fd").unwrap().count()
        }

        let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(64).unwrap()));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("active-proc-fd.db");
        std::fs::write(&path, b"ferrosa active bytes").unwrap();

        let baseline = open_fd_count();
        let readers: Vec<_> = (0..256)
            .map(|_| FileReadAt::open_with_cache(&path, Arc::clone(&cache)).unwrap())
            .collect();
        for r in &readers {
            let mut buf = [0u8; 7];
            r.read_exact_at(&mut buf, 0).unwrap();
            assert_eq!(&buf, b"ferrosa");
        }
        let after_reads = open_fd_count();

        assert!(
            after_reads <= baseline + 16,
            "same-path readers must share one cache entry, not 256 fds: baseline={baseline}, after_reads={after_reads}"
        );
    }
}

#[cfg(test)]
mod index_policy_tests {
    use super::*;
    use std::io::{Seek, SeekFrom, Write};

    fn sparse_index(directory: &Path, length: u64) -> std::path::PathBuf {
        let path = directory.join("1-Partitions.db");
        let mut file = std::fs::File::create(&path).unwrap();
        file.set_len(length).unwrap();
        file.seek(SeekFrom::Start(length - 8)).unwrap();
        file.write_all(b"index-v1").unwrap();
        path
    }

    #[test]
    fn index_policy_default_is_half_effective_memory_and_override_is_exact() {
        let memory = 128 * 1024 * 1024;
        assert_eq!(index_mmap_limit_from_value(None, memory), Ok(memory / 2));
        assert_eq!(
            index_mmap_limit_from_value(Some(""), memory),
            Ok(memory / 2)
        );
        assert_eq!(index_mmap_limit_from_value(Some("4096"), memory), Ok(4096));
        assert_eq!(index_mmap_limit_from_value(Some("0"), memory), Ok(0));
    }

    #[test]
    fn a_malformed_index_ceiling_is_an_error_naming_the_variable() {
        for bad in ["invalid", "-1", "1.5", "16MiB"] {
            let err = index_mmap_limit_from_value(Some(bad), 1 << 27).unwrap_err();
            assert!(err.contains(INDEX_MMAP_MAX_BYTES_ENV), "{bad}: {err}");
            let err = index_buffer_limit_from_value(Some(bad)).unwrap_err();
            assert!(err.contains(INDEX_BUFFER_MAX_BYTES_ENV), "{bad}: {err}");
        }
        assert_eq!(index_buffer_limit_from_value(None), Ok(16 * 1024 * 1024));
        assert_eq!(index_buffer_limit_from_value(Some("0")), Ok(0));
        assert_eq!(
            index_buffer_limit_from_value(Some("1048576")),
            Ok(1_048_576)
        );
    }

    #[test]
    fn index_policy_large_default_index_returns_borrowed_mapped_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let length = 32 * 1024 * 1024;
        let path = sparse_index(directory.path(), length);
        let limit = index_mmap_limit_from_value(None, 128 * 1024 * 1024).unwrap();
        let reader = FileReadAt::open_index_with_max_bytes(&path, limit).unwrap();
        let mut first_scratch = [0; 8];
        let mut second_scratch = [0; 8];
        let first = reader
            .read_exact_slice(&mut first_scratch, length - 8)
            .unwrap();
        let second = reader
            .read_exact_slice(&mut second_scratch, length - 8)
            .unwrap();
        assert_eq!(first, b"index-v1");
        assert_eq!(second, first);
        assert_eq!(
            first.as_ptr(),
            second.as_ptr(),
            "live views must share the mapped index, not copy into separate scratch buffers"
        );
        assert!(matches!(reader.inner, FileReadAtInner::Mmap { .. }));
    }

    #[test]
    fn index_policy_small_index_is_read_once_into_shared_immutable_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let length = 4096;
        let path = sparse_index(directory.path(), length);
        let reader = FileReadAt::open_index_with_max_bytes(&path, u64::MAX).unwrap();
        assert!(
            !matches!(reader.inner, FileReadAtInner::Mmap { .. }),
            "small indexes use one buffered read instead of a mapping"
        );
        let mut first_scratch = [0; 8];
        let mut second_scratch = [0; 8];
        let first = reader
            .read_exact_slice(&mut first_scratch, length - 8)
            .unwrap();
        let second = reader
            .read_exact_slice(&mut second_scratch, length - 8)
            .unwrap();
        assert_eq!(first, b"index-v1");
        assert_eq!(second, first);
        assert_eq!(
            first.as_ptr(),
            second.as_ptr(),
            "both live borrows share the loaded immutable buffer"
        );
    }
}
