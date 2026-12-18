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

//! CPU per `TokenRing::nts_replicas` call, the replica lookup every coordinated
//! read and write makes. Shapes: the lab cluster (3 nodes, one DC and rack,
//! RF3, 256 vnodes each) and a two-DC, multi-rack ring.
//!
//! `cargo bench -p ferrosa-cluster --bench nts_replicas`

use std::collections::HashMap;
use std::hint::black_box;

use criterion::{criterion_group, criterion_main, Criterion};
use ferrosa_cluster::raft::{NodeInfo, NodeState};
use ferrosa_cluster::ring::TokenRing;

fn ring(nodes: &[(&str, &str)], vnodes: i64) -> TokenRing {
    let mut ring = TokenRing::new();
    let count = nodes.len() as i64;
    let step = u64::MAX / (count * vnodes) as u64;
    for (i, (dc, rack)) in nodes.iter().enumerate() {
        let id = i as u64 + 1;
        ring.add_node(
            id,
            NodeInfo {
                host_id: uuid::Uuid::new_v4(),
                addr: "10.0.0.1:7000".to_string(),
                data_center: dc.to_string(),
                rack: rack.to_string(),
                state: NodeState::Normal,
                cql_broadcast: None,
            },
        );
        let tokens: Vec<i64> = (0..vnodes)
            .map(|v| i64::MIN.wrapping_add(((v * count + i as i64) as u64 * step) as i64))
            .collect();
        ring.assign_tokens(id, &tokens);
    }
    ring
}

fn bench(c: &mut Criterion) {
    let lab = ring(&[("dc1", "rack1"); 3], 256);
    let lab_rf = HashMap::from([("dc1".to_string(), 3usize)]);
    let mut token = 0u64;
    c.bench_function("nts_replicas/lab_3n_1dc_rf3_256v", |b| {
        b.iter(|| {
            token = token.wrapping_add(0x9E37_79B9_7F4A_7C15);
            black_box(lab.nts_replicas(black_box(token as i64), &lab_rf))
        })
    });

    let multi = ring(
        &[
            ("dc1", "r1"),
            ("dc1", "r2"),
            ("dc1", "r3"),
            ("dc1", "r1"),
            ("dc2", "r1"),
            ("dc2", "r2"),
            ("dc2", "r1"),
        ],
        16,
    );
    let multi_rf = HashMap::from([("dc1".to_string(), 3usize), ("dc2".to_string(), 2usize)]);
    c.bench_function("nts_replicas/7n_2dc_racks_16v", |b| {
        b.iter(|| {
            token = token.wrapping_add(0x9E37_79B9_7F4A_7C15);
            black_box(multi.nts_replicas(black_box(token as i64), &multi_rf))
        })
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
