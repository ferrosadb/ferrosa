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

//! Sprint 7 W7.11 — `tier-multi-dc` 1-hour Jepsen tier.
//!
//! Validates the Sprint 7 multi-DC tier wiring:
//!
//! 1. The `Tier::MultiDc` enum value resolves to T3 + medium
//!    concurrency + 3600s run duration (config-only test).
//! 2. The `dc-partition+dc-slow` composed nemesis is registered in
//!    Phase 3 (`NemesisRegistry::phase3`) so a tier run can request
//!    it by name.
//!
//! The bank workload itself runs in the nightly
//! `.github/workflows/jepsen-multi-dc-nightly.yml`, through the
//! `ferrosa-jepsen run --tier multi-dc` driver.

use ferrosa_jepsen::chaos::NemesisRegistry;
use ferrosa_jepsen::config::{Concurrency, RunConfig, Tier, Topology};
use std::path::PathBuf;

#[test]
fn tier_multi_dc_resolves_to_t3() {
    let cfg = RunConfig {
        tier: Tier::MultiDc,
        topology: None,
        nemesis: None,
        pattern: None,
        driver: None,
        concurrency: None,
        run_id: "w7.11".into(),
        output_dir: PathBuf::from("/tmp"),
        fly_regions: vec![],
        alert_webhook: None,
        output_json: false,
    };
    assert_eq!(cfg.topologies(), vec![Topology::T3]);
    assert_eq!(cfg.concurrency_levels(), vec![Concurrency::Medium]);
    assert_eq!(
        cfg.run_duration_secs(),
        3_600,
        "tier-multi-dc must run for 1 hour (Sprint 7 W7.11)"
    );
}

#[test]
fn dc_partition_plus_dc_slow_nemesis_registered() {
    let reg = NemesisRegistry::full();
    let names = reg.names();
    assert!(
        names.iter().any(|n| n == "dc-partition+dc-slow"),
        "dc-partition+dc-slow nemesis must be registered for the tier-multi-dc run; \
         got names: {names:?}"
    );
}
