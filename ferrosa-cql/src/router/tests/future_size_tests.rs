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

//! Module: Size of the router futures a CQL request awaits.
//! Correctness: Every arm of `route` is a field of the spawned request task, so the
//! largest arm sets the size every request pays; these probes attribute it.
//! Last revised: 2026-12-11
//! Last changed: Added per-arm future size probes (t_7cba4b23).

use super::*;
use std::mem::size_of_val;

fn parse(cql: &str) -> Statement {
    crate::parser::parse(cql).expect("probe statement parses")
}

pub(crate) fn router_arm_sizes() -> Vec<(&'static str, usize)> {
    let (state, _dir) = setup();
    let auth = dev_auth();
    let ks = Some("ks".to_string());
    let ctx = test_ctx(&auth, &ks);
    let mut sizes = Vec::new();
    let Statement::Select(select) = parse("SELECT v FROM ks.t WHERE k = 1") else {
        unreachable!()
    };
    sizes.push((
        "route_accord_read",
        size_of_val(&route_accord_read(&state, &ctx, &select)),
    ));
    sizes.push((
        "route_select",
        size_of_val(&route_select(&state, &ctx, select)),
    ));
    let Statement::Insert(insert) = parse("INSERT INTO ks.t (k, v) VALUES (1, 2)") else {
        unreachable!()
    };
    sizes.push((
        "route_insert",
        size_of_val(&route_insert(&state, &ctx, insert, None)),
    ));
    let Statement::Update(update) = parse("UPDATE ks.t SET v = 2 WHERE k = 1") else {
        unreachable!()
    };
    sizes.push((
        "route_update",
        size_of_val(&route_update(&state, &ctx, update, None)),
    ));
    let Statement::Delete(delete) = parse("DELETE FROM ks.t WHERE k = 1") else {
        unreachable!()
    };
    sizes.push((
        "route_delete",
        size_of_val(&route_delete(&state, &ctx, delete, None)),
    ));
    let Statement::Batch(batch) =
        parse("BEGIN BATCH INSERT INTO ks.t (k, v) VALUES (1, 2); APPLY BATCH")
    else {
        unreachable!()
    };
    sizes.push((
        "route_batch",
        size_of_val(&route_batch(&state, &ctx, batch, None)),
    ));
    let Statement::CreateTable(create) = parse("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
    else {
        unreachable!()
    };
    sizes.push((
        "route_create_table",
        size_of_val(&route_create_table(&state, &ctx, create)),
    ));
    let Statement::CreateIndex(index) = parse("CREATE INDEX ON ks.t (v)") else {
        unreachable!()
    };
    sizes.push((
        "route_create_index",
        size_of_val(&route_create_index(&state, &ctx, index)),
    ));
    let lwt = parse("INSERT INTO ks.t (k, v) VALUES (1, 2) IF NOT EXISTS");
    sizes.push(("route", size_of_val(&route(&state, &ctx, lwt))));
    sizes.sort_by_key(|(_, size)| std::cmp::Reverse(*size));
    sizes
}

#[tokio::test]
async fn report_router_arm_sizes() {
    for (name, size) in router_arm_sizes() {
        eprintln!("future size: {name:<32} {size:>7} bytes");
    }
}
