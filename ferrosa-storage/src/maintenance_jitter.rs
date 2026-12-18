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

//! Seeded background-work offsets. No timers, allocations or RNG on row writes.
use ferrosa_common::{Error, Result};
use std::{
    hash::{BuildHasher, Hash, Hasher},
    time::Duration,
};

/// Immutable per-node policy; zero percent preserves the original schedule.
#[derive(Clone, Copy, Debug)]
pub struct MaintenanceJitter {
    seed: u64,
    percent: u8,
}
impl MaintenanceJitter {
    /// Validate the maximum positive threshold/phase offset percentage.
    pub fn new(seed: u64, percent: u8) -> Result<Self> {
        if percent > 100 {
            return Err(Error::InvalidFormat(
                "maintenance jitter percent must be between 0 and 100".into(),
            ));
        }
        Ok(Self { seed, percent })
    }
    /// Keep deterministic fixtures and explicit control arms unjittered.
    pub const fn disabled() -> Self {
        Self {
            seed: 0,
            percent: 0,
        }
    }
    /// Seed recorded in node/table scheduling evidence.
    pub fn seed(&self) -> u64 {
        self.seed
    }
    /// Configured maximum percentage; hard memory pressure remains independent.
    pub fn percent(&self) -> u8 {
        self.percent
    }
    /// Apply a positive offset bounded below the hard memory admission limit.
    pub fn flush_threshold(&self, base: u64, hard: u64, table: &impl Hash) -> u64 {
        let spread = ((base as u128 * self.percent as u128) / 100) as u64;
        let headroom = if hard == 0 {
            u64::MAX - base
        } else {
            hard.saturating_sub(base).saturating_sub(1)
        };
        let spread = spread.min(headroom);
        let extra =
            ((self.sample("flush-volume", table) as u128 * (spread as u128 + 1)) >> 64) as u64;
        base + extra
    }
    /// Select a reproducible offset within a fraction of a maintenance interval.
    pub fn phase_offset(&self, period: Duration, domain: &str) -> Duration {
        let window = (period.as_nanos() * self.percent as u128 / 100).min(u64::MAX as u128) as u64;
        Duration::from_nanos(((self.sample(domain, &0u8) as u128 * window as u128) >> 64) as u64)
    }
    fn sample(&self, domain: &str, key: &impl Hash) -> u64 {
        let mut hash = StableHash(self.seed ^ 0xcbf29ce484222325);
        domain.hash(&mut hash);
        key.hash(&mut hash);
        hash.finish()
    }
    /// Read once during engine construction; row writes use precomputed bytes.
    /// Host identity makes a shared run seed produce different per-node offsets.
    pub fn from_env() -> Result<Self> {
        let identity = std::env::var("FERROSA_HOST_ID").ok();
        Self::read_environment(identity.as_deref())
    }
    /// Use the server's validated persisted host ID on new, replay and restore paths.
    pub fn from_env_for_identity(identity: &str) -> Result<Self> {
        Self::read_environment(Some(identity))
    }
    fn read_environment(identity: Option<&str>) -> Result<Self> {
        let seed = std::env::var("FERROSA_MAINTENANCE_JITTER_SEED").ok();
        let percent = std::env::var("FERROSA_MAINTENANCE_JITTER_PERCENT").ok();
        let random_seed = if identity.is_none() && seed.is_none() {
            std::collections::hash_map::RandomState::new()
                .build_hasher()
                .finish()
        } else {
            0
        };
        Self::from_values(seed.as_deref(), identity, percent.as_deref(), random_seed)
    }
    fn from_values(
        seed: Option<&str>,
        identity: Option<&str>,
        percent: Option<&str>,
        random_seed: u64,
    ) -> Result<Self> {
        let parse_error =
            |name: &str| Error::InvalidFormat(format!("invalid {name} configuration"));
        let run_seed = seed
            .map(|v| {
                v.parse::<u64>()
                    .map_err(|_| parse_error("FERROSA_MAINTENANCE_JITTER_SEED"))
            })
            .transpose()?;
        let seed = match identity {
            Some(identity) => {
                let mut hash = StableHash(run_seed.unwrap_or(0) ^ 0xcbf29ce484222325);
                identity.hash(&mut hash);
                hash.finish()
            }
            None => run_seed.unwrap_or(random_seed),
        };
        let percent = percent
            .map(|v| {
                v.parse::<u8>()
                    .map_err(|_| parse_error("FERROSA_MAINTENANCE_JITTER_PERCENT"))
            })
            .transpose()?
            .unwrap_or(10);
        Self::new(seed, percent)
    }
}

// Explicit wrapping arithmetic is safe and stable across restarts of the same
// node. This is scheduling dispersion, not a cryptographic hash or identity.
struct StableHash(u64);
impl Hasher for StableHash {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 ^ byte as u64).wrapping_mul(0x100000001b3);
        }
    }
    fn finish(&self) -> u64 {
        let x = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
        x ^ (x >> 31)
    }
}

#[cfg(test)]
mod tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;
    #[test]
    fn node_and_table_seeds_spread_flush_thresholds_without_crossing_pressure() {
        let a = MaintenanceJitter::new(1, 10).unwrap();
        let b = MaintenanceJitter::new(2, 10).unwrap();
        let base = 16 * 1024 * 1024;
        let hard = 64 * 1024 * 1024;
        let first = a.flush_threshold(base, hard, &"ks.table");
        assert_ne!(first, b.flush_threshold(base, hard, &"ks.table"));
        assert_ne!(first, a.flush_threshold(base, hard, &"ks.other"));
        assert_eq!(first, a.flush_threshold(base, hard, &"ks.table"));
        assert!((base..=base + base / 10).contains(&first));
        assert!(first < hard);
    }
    #[test]
    fn periodic_offsets_are_seeded_bounded_and_optional() {
        let period = Duration::from_secs(10);
        let a = MaintenanceJitter::new(1, 10).unwrap();
        let b = MaintenanceJitter::new(2, 10).unwrap();
        let offset = a.phase_offset(period, "compaction");
        assert!(offset > Duration::ZERO);
        assert!(offset <= Duration::from_secs(1));
        assert_ne!(offset, b.phase_offset(period, "compaction"));
        assert_ne!(offset, a.phase_offset(period, "flush"));
        assert_eq!(offset, a.phase_offset(period, "compaction"));
        assert_eq!(
            MaintenanceJitter::disabled().phase_offset(period, "compaction"),
            Duration::ZERO
        );
        assert_eq!(
            MaintenanceJitter::disabled().flush_threshold(100, 400, &"t"),
            100
        );
    }
    #[test]
    fn shared_run_seed_still_spreads_nodes_and_records_replayable_identity() {
        let a = MaintenanceJitter::from_values(Some("42"), Some("node-a"), Some("10"), 1).unwrap();
        let replay =
            MaintenanceJitter::from_values(Some("42"), Some("node-a"), Some("10"), 2).unwrap();
        let b = MaintenanceJitter::from_values(Some("42"), Some("node-b"), Some("10"), 1).unwrap();
        assert_eq!(a.seed(), replay.seed());
        assert_ne!(a.seed(), b.seed());
        assert!(MaintenanceJitter::from_values(Some("invalid"), None, None, 1).is_err());
        assert!(MaintenanceJitter::from_values(None, None, Some("101"), 1).is_err());
    }
    proptest::proptest! {
        #[test]
        fn thresholds_preserve_soft_and_hard_bounds(seed in proptest::prelude::any::<u64>(),base in 1u64..u64::MAX,extra in 1u64..1_000_000,percent in 0u8..=100) {
            let hard=base.saturating_add(extra);
            let j=MaintenanceJitter::new(seed,percent).unwrap();let actual=j.flush_threshold(base,hard,&"table");
            proptest::prop_assert!(actual>=base);
            if hard>base {proptest::prop_assert!(actual<hard);}
            else {proptest::prop_assert_eq!(actual,base);}
            proptest::prop_assert!(j.phase_offset(Duration::from_secs(10),"compact")<=Duration::from_secs(10));
        }
    }

    #[test]
    fn extreme_thresholds_and_tight_hard_limits_do_not_overflow() {
        for seed in 0..100 {
            let j = MaintenanceJitter::new(seed, 100).unwrap();
            assert_eq!(j.flush_threshold(u64::MAX, u64::MAX, &"t"), u64::MAX);
            assert_eq!(j.flush_threshold(100, 101, &"t"), 100);
        }
        assert!(MaintenanceJitter::new(0, 101).is_err());
    }
}
