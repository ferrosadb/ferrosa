//! Application-owned immutable SSTable bytes, separate from the OS page cache.
//! Correctness: leased bytes remain immutable and charged until ownership ends.
//! Last revised: 2026-12-05.
//! Last changed: Start TDD for the shared resident byte budget and configuration.

#[cfg(test)]
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub(crate) mod arena;
pub(crate) mod chunks;
pub(crate) use chunks::ResidentCache;

mod aligned;
mod budget;
mod directory;
use budget::Budget;
use budget::Reservation;

/// One process-wide payload budget, resolved against effective host/cgroup RAM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CacheConfig {
    pub(crate) bytes: u64,
}

impl CacheConfig {
    /// Parses over bytes, without closures, so the Lean extraction translates it (see
    /// [`crate::index_memory::parse_decimal_u64`], which accepts what `parse::<u64>` does).
    fn from_value(value: Option<&str>, effective_memory: u64) -> Result<Self, &'static str> {
        let bytes = match value {
            None => effective_memory / 2,
            Some(value) => match crate::index_memory::parse_decimal_u64(value.as_bytes()) {
                Some(bytes) => bytes,
                None => return Err("expected a byte count"),
            },
        };
        if effective_memory > 0 && bytes > effective_memory {
            return Err("cache budget exceeds effective memory");
        }
        Ok(Self { bytes })
    }
}

static GLOBAL: std::sync::OnceLock<Result<Arc<ResidentCache>, String>> = std::sync::OnceLock::new();

pub(crate) fn global() -> ferrosa_common::Result<&'static Arc<ResidentCache>> {
    // The closure is one call, and the results are matched rather than mapped, so the Lean
    // extraction translates this function and isolates what it cannot in `init_global`.
    match GLOBAL.get_or_init(|| init_global(std::env::var("FERROSA_STORAGE_CACHE_BYTES"))) {
        Ok(cache) => Ok(cache),
        Err(error) => Err(ferrosa_common::Error::InvalidFormat(format!(
            "FERROSA_STORAGE_CACHE_BYTES: {error}"
        ))),
    }
}

fn init_global(setting: Result<String, std::env::VarError>) -> Result<Arc<ResidentCache>, String> {
    let value = match setting {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(error.to_string()),
    };
    let config = match CacheConfig::from_value(
        value.as_deref(),
        crate::index_memory::effective_memory_bytes(),
    ) {
        Ok(config) => config,
        Err(error) => return Err(error.to_owned()),
    };
    let cache = match ResidentCache::new(config.bytes) {
        Ok(cache) => cache,
        Err(error) => return Err(error.to_string()),
    };
    tracing::info!(
        bytes = config.bytes,
        "immutable SSTable native data cache initialized"
    );
    Ok(cache)
}

/// Append process-wide native data-cache counters to the Prometheus scrape.
/// No cache or native arena is allocated by scraping an uninitialized cache.
pub fn render_data_cache_metrics(out: &mut String) {
    use std::fmt::Write;
    let Some(Ok(cache)) = GLOBAL.get() else {
        return;
    };
    let stats = cache.stats();
    for (name, value) in [
        ("capacity_bytes", stats.capacity_bytes),
        ("mapped_bytes", stats.mapped_bytes),
        ("used_bytes", stats.used_bytes),
        ("metadata_bytes", stats.metadata_bytes),
        ("cached_bytes", stats.cached_bytes),
        ("hits_total", stats.hits),
        ("misses_total", stats.misses),
        ("loads_total", stats.loads),
        ("loaded_bytes_total", stats.loaded_bytes),
        ("evictions_total", stats.evictions),
        ("admission_refusals_total", stats.admission_refusals),
    ] {
        let kind = if name.ends_with("_total") {
            "counter"
        } else {
            "gauge"
        };
        let _=writeln!(out,"# TYPE ferrosa_sstable_data_cache_{name} {kind}\nferrosa_sstable_data_cache_{name} {value}");
    }
}

/// Development probe of the process-wide cache implementation using an isolated budget.
#[cfg(feature = "test-support")]
pub struct ResidentCacheProbe {
    cache: Arc<ResidentCache>,
    handle: chunks::CacheHandle,
}
#[cfg(feature = "test-support")]
impl ResidentCacheProbe {
    /// Create an isolated native cache with the production admission policy.
    pub fn new(bytes: u64) -> std::io::Result<Self> {
        let cache = ResidentCache::new(bytes)?;
        let handle = cache.handle();
        Ok(Self { cache, handle })
    }
    /// Load a deterministic pattern directly into a native lease.
    pub fn load_pattern(
        &self,
        index: usize,
        len: usize,
        value: u8,
    ) -> ferrosa_common::Result<bool> {
        Ok(self
            .handle
            .load(index, len, |bytes| {
                bytes.fill(value);
                Ok(bytes.len())
            })?
            .is_some())
    }
    /// Inspect immutable bytes while the production read pin remains alive.
    pub fn with_hit(&self, index: usize, inspect: impl FnOnce(&[u8])) -> bool {
        match self.handle.get(index) {
            Some(bytes) => {
                inspect(bytes.as_ref());
                true
            }
            None => false,
        }
    }
    /// Native mapping charge includes retained reader pins and reusable slots.
    pub fn mapped_bytes(&self) -> u64 {
        self.cache.stats().mapped_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resident_budget_charges_until_the_owner_releases() {
        let budget = Budget::new(16);
        let held = budget.reserve(16).expect("initial bounded reservation");
        assert_eq!(budget.used.load(Ordering::Acquire), 16);
        assert!(budget.reserve(1).is_none());
        drop(held);
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
        assert!(budget.reserve(16).is_some());
    }

    #[test]
    fn resident_budget_concurrent_admission_never_overcommits() {
        let budget = Budget::new(128);
        let barrier = std::sync::Barrier::new(5);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let budget = Arc::clone(&budget);
                let barrier = &barrier;
                scope.spawn(move || {
                    let reservation = budget.reserve(64);
                    barrier.wait();
                    barrier.wait();
                    drop(reservation);
                });
            }
            barrier.wait();
            let reserved = budget.used.load(Ordering::Acquire);
            barrier.wait(); // Release workers even when the RED assertion fails.
            assert_eq!(reserved, 128);
        });
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn resident_budget_rejects_oversize_without_overflow() {
        let budget = Budget::new(16);
        assert!(budget.reserve(17).is_none());
        assert!(budget.reserve(u64::MAX).is_none());
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
        assert!(Budget::new(0).reserve(1).is_none());
    }

    #[test]
    fn resident_cache_defaults_to_half_effective_memory() {
        assert_eq!(CacheConfig::from_value(None, 1024).unwrap().bytes, 512);
        assert_eq!(CacheConfig::from_value(None, 1025).unwrap().bytes, 512);
        assert_eq!(CacheConfig::from_value(None, 0).unwrap().bytes, 0);
    }

    #[test]
    fn resident_cache_explicit_byte_override_and_disable() {
        assert_eq!(
            CacheConfig::from_value(Some("768"), 1024).unwrap().bytes,
            768
        );
        assert_eq!(CacheConfig::from_value(Some("0"), 1024).unwrap().bytes, 0);
    }

    #[test]
    fn resident_cache_rejects_invalid_or_impossible_override() {
        for value in ["", "-1", "2GiB", "18446744073709551616", "1025"] {
            assert!(
                CacheConfig::from_value(Some(value), 1024).is_err(),
                "{value}"
            );
        }
    }

    /// The `str::parse` form `from_value` was rewritten from.
    fn reference_from_value(
        value: Option<&str>,
        effective_memory: u64,
    ) -> Result<CacheConfig, &'static str> {
        let bytes = match value {
            None => effective_memory / 2,
            Some(value) => value.parse::<u64>().map_err(|_| "expected a byte count")?,
        };
        if effective_memory > 0 && bytes > effective_memory {
            return Err("cache budget exceeds effective memory");
        }
        Ok(CacheConfig { bytes })
    }

    proptest::proptest! {
        #[test]
        fn resident_cache_override_parse_matches_str_parse(
            text in "[ +\\-0-9a]{0,22}",
            effective_memory in proptest::prelude::any::<u64>(),
        ) {
            proptest::prop_assert_eq!(
                CacheConfig::from_value(Some(&text), effective_memory),
                reference_from_value(Some(&text), effective_memory)
            );
        }
    }
}
