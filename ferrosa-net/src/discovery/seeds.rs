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

use super::Discovery;
use std::net::SocketAddr;

/// Static seed list parsed from CLI args or FERROSA_SEED env var.
pub struct SeedDiscovery {
    seeds: Vec<SocketAddr>,
}

impl SeedDiscovery {
    pub fn new(seeds: Vec<SocketAddr>) -> Self {
        Self { seeds }
    }

    pub fn parse(input: &str) -> Vec<SocketAddr> {
        input
            .split(',')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .filter_map(|s| s.parse().ok())
            .collect()
    }

    pub fn from_config(config: &crate::config::NetConfig) -> Self {
        Self::new(config.seeds.clone())
    }
}

impl Discovery for SeedDiscovery {
    fn peers(&self) -> Vec<SocketAddr> {
        self.seeds.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_seeds_from_comma_separated() {
        let seeds = SeedDiscovery::parse("10.0.1.5:7000,10.0.1.6:7000");
        assert_eq!(seeds.len(), 2);
        assert_eq!(seeds[0], "10.0.1.5:7000".parse().unwrap());
    }

    #[test]
    fn parse_seeds_empty_string() {
        let seeds = SeedDiscovery::parse("");
        assert!(seeds.is_empty());
    }

    #[test]
    fn parse_seeds_trims_whitespace() {
        let seeds = SeedDiscovery::parse(" 10.0.1.5:7000 , 10.0.1.6:7000 ");
        assert_eq!(seeds.len(), 2);
    }

    #[test]
    fn parse_seeds_skips_invalid() {
        let seeds = SeedDiscovery::parse("10.0.1.5:7000,not-an-addr,10.0.1.6:7000");
        assert_eq!(seeds.len(), 2);
    }
}
