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

//! Local search counters count authorized requests, including failed attempts.
//! Fixed action names keep user input out of both labels and retained state.

use super::*;
use ferrosa_schema::NodeConfig;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const ACTIONS: [&str; 10] = [
    "search_action",
    "get_action",
    "index_action",
    "delete_action",
    "bulk_action",
    "count_action",
    "open_point_in_time_action",
    "close_point_in_time_action",
    "nodes_usage_action",
    "cat_thread_pool_action",
];

pub(super) struct Usage {
    since: u64,
    counters: [AtomicU64; ACTIONS.len()],
}

fn millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
impl Default for Usage {
    fn default() -> Self {
        Self {
            since: millis(),
            counters: std::array::from_fn(|_| AtomicU64::default()),
        }
    }
}
impl Usage {
    pub(super) fn record(&self, method: &Method, path: &str) {
        let mut parts = path.trim_matches('/').split('/');
        let Some(first) = parts.next() else { return };
        let index = match (
            method.as_str(),
            first,
            parts.next(),
            parts.next(),
            parts.next(),
        ) {
            ("GET" | "POST", "_search", None, None, None)
            | ("GET" | "POST", _, Some("_search"), None, None) => 0,
            ("GET", _, Some("_doc"), Some(_), None) => 1,
            ("PUT" | "POST", _, Some("_doc" | "_create"), _, None) => 2,
            ("DELETE", _, Some("_doc"), Some(_), None) => 3,
            ("POST" | "PUT", "_bulk", None, None, None)
            | ("POST" | "PUT", _, Some("_bulk"), None, None) => 4,
            ("GET" | "POST", _, Some("_count"), None, None) => 5,
            ("POST", _, Some("_pit"), None, None) => 6,
            ("DELETE", "_pit", None, None, None) => 7,
            ("GET", "_nodes", Some("_local"), Some("usage"), _) => 8,
            ("GET", "_cat", Some("thread_pool"), _, None) => 9,
            _ => return,
        };
        self.counters[index].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn report(&self, node: &NodeConfig, metric: &str) -> Reply {
        if !matches!(metric, "_all" | "rest_actions") {
            return Err(bad("unsupported usage metric"));
        }
        let mut result = json!({"_nodes":shards(),"cluster_name":node.cluster_name,"nodes":{}});
        let mut usage = json!({"timestamp":millis(),"since":self.since,"rest_actions":{}});
        for (action, value) in ACTIONS.iter().zip(&self.counters) {
            let n = value.load(Ordering::Relaxed);
            if n != 0 {
                usage["rest_actions"][*action] = n.into();
            }
        }
        result["nodes"][node.host_id.to_string()] = usage;
        ok(result)
    }

    pub(super) fn local(&self, node: &NodeConfig, route: &str) -> Option<Reply> {
        if route == "_nodes/_local/usage" {
            return Some(self.report(node, "_all"));
        }
        if let Some(metric) = route.strip_prefix("_nodes/_local/usage/") {
            return Some(self.report(node, metric));
        }
        if route == "_cat/thread_pool" {
            return Some(pools(node, "*"));
        }
        route
            .strip_prefix("_cat/thread_pool/")
            .map(|pattern| pools(node, pattern))
    }
}

// Asterisk is the only metacharacter. Each match consumes a disjoint prefix.
fn matches_pool(pattern: &str, name: &str) -> bool {
    let Some((prefix, rest)) = pattern.split_once('*') else {
        return pattern == name;
    };
    let Some(mut remaining) = name.strip_prefix(prefix) else {
        return false;
    };
    let mut parts = rest.split('*').peekable();
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            return remaining.ends_with(part);
        }
        let Some((_, suffix)) = remaining.split_once(part) else {
            return false;
        };
        remaining = suffix;
    }
    false
}

pub(super) fn pools(node: &NodeConfig, raw: &str) -> Reply {
    if raw.len() > 1024 {
        return Err(bad("pool selector too long"));
    }
    let selectors = percent_encoding::percent_decode_str(raw)
        .decode_utf8()
        .map_err(|_| bad("invalid pool selector"))?;
    if selectors
        .split(',')
        .any(|p| p.is_empty() || p.contains('/'))
    {
        return Err(bad("invalid pool selector"));
    }
    let rows = ferrosa_common::task_pool::blocking_pool_stats()
        .into_iter()
        .filter(|pool| selectors.split(',').any(|p| matches_pool(p, pool.name)))
        .map(|pool| {
            json!({"node_name":node.host_id,"name":pool.name,
            "size":pool.capacity.to_string(),"active":pool.in_flight.to_string(),
            "queue":pool.waiting.to_string()})
        })
        .collect();
    ok(V::Array(rows))
}
