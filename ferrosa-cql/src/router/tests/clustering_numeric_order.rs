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

//! Signed numeric clustering keys must order NUMERICALLY, as Cassandra does.
//!
//! Board task t_8f93be9a: storage orders a partition's rows by the raw bytes
//! of the clustering key, and `encode_value` writes int/bigint/timestamp as
//! plain big-endian two's complement. If nothing else intervenes, `-1`
//! (`ff ff ff ff`) sorts AFTER `1` (`00 00 00 01`). Cassandra compares these
//! columns with a type-aware comparator, so `ck ASC` reads `-1, 0, 1` and
//! `ck DESC` reads `1, 0, -1`.
//!
//! Every case goes through `route_select_raw` (the CQL entry point) and
//! asserts the returned clustering VALUES in order. Half the rows are flushed
//! to an SSTable and half stay in the memtable, so the merged read is what is
//! checked. All types are checked before failing, so one run shows the full
//! picture.

use super::*;

const KS: &str = "cnum";

/// One clustering column type under test: CQL type name and literals in
/// strictly ascending numeric order.
struct Case {
    cql_type: &'static str,
    ascending_literals: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        cql_type: "int",
        ascending_literals: &["-2147483648", "-300", "-1", "0", "1", "300", "2147483647"],
    },
    Case {
        cql_type: "bigint",
        // i64::MIN itself is not used: the CQL parser reads the literal
        // `-9223372036854775808` as a float (a separate parser defect).
        ascending_literals: &["-9223372036854775807", "-70000", "-1", "0", "1", "70000"],
    },
    Case {
        cql_type: "smallint",
        ascending_literals: &["-32768", "-5", "-1", "0", "1", "5", "32767"],
    },
    Case {
        cql_type: "varint",
        // Encoded lengths differ (1..8 bytes). Literals beyond i64 are not
        // used: the parser reads them as floats (the same parser defect).
        ascending_literals: &[
            "-9223372036854775807",
            "-256",
            "-1",
            "0",
            "1",
            "127",
            "128",
            "9223372036854775807",
        ],
    },
    Case {
        cql_type: "decimal",
        ascending_literals: &["-12.5", "-1", "-0.25", "0", "0.25", "1", "1.5", "12.5"],
    },
    Case {
        cql_type: "timestamp",
        // -86400000 ms is 1969-12-31; negative epoch millis predate 1970.
        ascending_literals: &["-86400000", "-1", "0", "1", "86400000"],
    },
    Case {
        cql_type: "float",
        ascending_literals: &["-1000.5", "-1.5", "-0.5", "0.0", "0.5", "1.5", "1000.5"],
    },
    Case {
        cql_type: "double",
        ascending_literals: &["-1000.5", "-1.5", "-0.5", "0.0", "0.5", "1.5", "1000.5"],
    },
];

fn select(cql: &str) -> SelectStatement {
    match crate::parser::parse(cql).unwrap() {
        Statement::Select(s) => s,
        other => panic!("expected SELECT, got {other:?}"),
    }
}

/// A numeric clustering value as f64, for order comparison only.
fn numeric(cell: &Option<CqlValue>) -> f64 {
    match cell {
        Some(CqlValue::Int(v)) => f64::from(*v),
        Some(CqlValue::Smallint(v)) => f64::from(*v),
        Some(CqlValue::Bigint(v)) | Some(CqlValue::Timestamp(v)) => *v as f64,
        Some(CqlValue::Float(bits)) => f64::from(f32::from_bits(*bits)),
        Some(CqlValue::Double(bits)) => f64::from_bits(*bits),
        Some(CqlValue::Varint(v)) => v.to_string().parse().expect("varint as f64"),
        Some(CqlValue::Decimal { scale, unscaled }) => {
            let unscaled: f64 = unscaled.to_string().parse().expect("decimal as f64");
            unscaled / 10f64.powi(*scale)
        }
        other => panic!("expected a numeric cell, got {other:?}"),
    }
}

async fn exec(state: &SharedState, cql: &str) {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    run_ddl(state, &paging_ctx(&auth, &ks, None, None), cql).await;
}

async fn read_cks(state: &SharedState, table: &str) -> Vec<f64> {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    let ctx = paging_ctx(&auth, &ks, None, None);
    let cql = format!("SELECT ck FROM {KS}.{table} WHERE pk = 0");
    let res = route_select_raw(state, &ctx, &select(&cql))
        .await
        .unwrap_or_else(|e| panic!("SELECT failed [{cql}]: {e}"));
    res.rows.iter().map(|row| numeric(&row[0])).collect()
}

/// Insert every literal (interleaved so neither storage nor insert order is
/// already sorted), flushing half way, then read the partition back.
async fn round_trip(state: &SharedState, case: &Case, order: &str) -> (Vec<f64>, Vec<f64>) {
    let table = format!("t_{}_{}", case.cql_type, order.to_ascii_lowercase());
    exec(
        state,
        &format!(
            "CREATE TABLE {KS}.{table} (pk int, ck {}, v int, PRIMARY KEY (pk, ck)) \
             WITH CLUSTERING ORDER BY (ck {order})",
            case.cql_type
        ),
    )
    .await;
    let lits = case.ascending_literals;
    // Odd positions descending, then even positions ascending: every literal
    // once, never in sorted order.
    let mut insert_order: Vec<&str> = lits.iter().skip(1).step_by(2).rev().copied().collect();
    insert_order.extend(lits.iter().step_by(2).copied());
    let half = insert_order.len() / 2;
    let mut written = std::collections::BTreeSet::new();
    for (i, lit) in insert_order.iter().enumerate() {
        if !written.insert(*lit) {
            continue;
        }
        exec(
            state,
            &format!("INSERT INTO {KS}.{table} (pk, ck, v) VALUES (0, {lit}, 0)"),
        )
        .await;
        if i + 1 == half {
            state
                .engine
                .flush(&ferrosa_storage::TableId::new(KS, &table))
                .unwrap_or_else(|e| panic!("flush {KS}.{table}: {e}"));
        }
    }
    assert_eq!(written.len(), lits.len(), "every literal written once");
    let mut expected: Vec<f64> = lits
        .iter()
        .map(|l| l.parse::<f64>().expect("literal as f64"))
        .collect();
    if order == "DESC" {
        expected.reverse();
    }
    (read_cks(state, &table).await, expected)
}

#[tokio::test]
async fn signed_numeric_clustering_keys_read_in_numeric_order() {
    let (state, _dir) = setup();
    exec(
        &state,
        &format!(
            "CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = \
             {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;

    let mut wrong = Vec::new();
    for case in CASES {
        for order in ["ASC", "DESC"] {
            let (got, expected) = round_trip(&state, case, order).await;
            if got != expected {
                wrong.push(format!(
                    "{} {order}: got {got:?}, expected {expected:?}",
                    case.cql_type
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "clustering keys not in numeric order:\n{}",
        wrong.join("\n")
    );
}

/// One returned cell as text, for comparing whole rows in order.
fn cell_text(cell: &Option<CqlValue>) -> String {
    match cell {
        Some(CqlValue::Int(v)) => v.to_string(),
        Some(CqlValue::Text(s)) => s.as_str().to_string(),
        Some(CqlValue::Timeuuid(u)) | Some(CqlValue::Uuid(u)) => u.to_string(),
        other => panic!("unexpected cell {other:?}"),
    }
}

async fn query_rows(state: &SharedState, cql: &str) -> Vec<String> {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    let ctx = paging_ctx(&auth, &ks, None, None);
    let res = route_select_raw(state, &ctx, &select(cql))
        .await
        .unwrap_or_else(|e| panic!("SELECT failed [{cql}]: {e}"));
    res.rows
        .iter()
        .map(|row| row.iter().map(cell_text).collect::<Vec<_>>().join(","))
        .collect()
}

async fn create_keyspace(state: &SharedState) {
    exec(
        state,
        &format!(
            "CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = \
             {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;
}

/// Insert `values` (each a VALUES tuple body after `pk`), flushing after the
/// first half so the read merges an SSTable with the memtable.
async fn insert_flushing_half(state: &SharedState, table: &str, columns: &str, values: &[&str]) {
    let half = values.len() / 2;
    for (i, v) in values.iter().enumerate() {
        exec(
            state,
            &format!("INSERT INTO {KS}.{table} (pk, {columns}) VALUES (0, {v})"),
        )
        .await;
        if i + 1 == half {
            state
                .engine
                .flush(&ferrosa_storage::TableId::new(KS, table))
                .unwrap_or_else(|e| panic!("flush {KS}.{table}: {e}"));
        }
    }
}

/// Multi-column keys compare component VALUES, never the `[u16 len]` prefix
/// of the composite encoding: `'b'` sorts after `'aa'` (t_53d478b4), and an
/// int component after a text one is still signed.
#[tokio::test]
async fn composite_text_and_int_keys_order_by_component_value() {
    let (state, _dir) = setup();
    create_keyspace(&state).await;
    let mut wrong = Vec::new();
    for order in ["ASC", "DESC"] {
        let table = format!("comp_{}", order.to_ascii_lowercase());
        exec(
            &state,
            &format!(
                "CREATE TABLE {KS}.{table} (pk int, a text, b int, v int, \
                 PRIMARY KEY (pk, a, b)) WITH CLUSTERING ORDER BY (a {order}, b ASC)"
            ),
        )
        .await;
        insert_flushing_half(
            &state,
            &table,
            "a, b, v",
            &[
                "'b', 1, 0",
                "'aa', 1, 0",
                "'a', 2, 0",
                "'a', -1, 0",
                "'ab', 0, 0",
            ],
        )
        .await;
        let mut expected = vec!["a,-1", "a,2", "aa,1", "ab,0", "b,1"];
        if order == "DESC" {
            // `a` reversed, `b` still ascending within one `a`.
            expected = vec!["b,1", "ab,0", "aa,1", "a,-1", "a,2"];
        }
        let got = query_rows(
            &state,
            &format!("SELECT a, b FROM {KS}.{table} WHERE pk = 0"),
        )
        .await;
        if got != expected {
            wrong.push(format!("{order}: got {got:?}, expected {expected:?}"));
        }
        // Range predicates on the composite key select by value (t_53d478b4).
        let ranged = query_rows(
            &state,
            &format!("SELECT a, b FROM {KS}.{table} WHERE pk = 0 AND a > 'a' AND a < 'b'"),
        )
        .await;
        let mut want: Vec<&str> = vec!["aa,1", "ab,0"];
        if order == "DESC" {
            want.reverse();
        }
        if ranged != want {
            wrong.push(format!(
                "{order} a in ('a','b'): got {ranged:?}, expected {want:?}"
            ));
        }
        let within = query_rows(
            &state,
            &format!(
                "SELECT a, b FROM {KS}.{table} WHERE pk = 0 AND a = 'a' AND b >= -1 AND b < 2"
            ),
        )
        .await;
        if within != ["a,-1"] {
            wrong.push(format!(
                "{order} a='a', b in [-1,2): got {within:?}, expected [\"a,-1\"]"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "composite clustering order wrong:\n{}",
        wrong.join("\n")
    );
}

/// Range predicates and LIMIT on a signed clustering column select and cut by
/// numeric value (t_53d478b4): `ck > -2 AND ck < 2` is `-1, 0, 1`, and the
/// first three rows are the three smallest numbers.
#[tokio::test]
async fn signed_range_predicates_and_limit_select_by_value() {
    let (state, _dir) = setup();
    create_keyspace(&state).await;
    let mut wrong = Vec::new();
    for order in ["ASC", "DESC"] {
        let table = format!("rng_{}", order.to_ascii_lowercase());
        exec(
            &state,
            &format!(
                "CREATE TABLE {KS}.{table} (pk int, ck int, v int, PRIMARY KEY (pk, ck)) \
                 WITH CLUSTERING ORDER BY (ck {order})"
            ),
        )
        .await;
        insert_flushing_half(
            &state,
            &table,
            "ck, v",
            &[
                "300, 0", "-1, 0", "1, 0", "-300, 0", "0, 0", "-2, 0", "2, 0",
            ],
        )
        .await;
        let cases: [(&str, Vec<&str>); 4] = [
            ("ck > -2 AND ck < 2", vec!["-1", "0", "1"]),
            ("ck >= -300 AND ck <= -1", vec!["-300", "-2", "-1"]),
            ("ck > 0", vec!["1", "2", "300"]),
            ("ck < 0", vec!["-300", "-2", "-1"]),
        ];
        for (predicate, mut want) in cases {
            if order == "DESC" {
                want.reverse();
            }
            let got = query_rows(
                &state,
                &format!("SELECT ck FROM {KS}.{table} WHERE pk = 0 AND {predicate}"),
            )
            .await;
            if got != want {
                wrong.push(format!(
                    "{order} [{predicate}]: got {got:?}, expected {want:?}"
                ));
            }
        }
        let limited = query_rows(
            &state,
            &format!("SELECT ck FROM {KS}.{table} WHERE pk = 0 LIMIT 3"),
        )
        .await;
        let want: Vec<&str> = if order == "ASC" {
            vec!["-300", "-2", "-1"]
        } else {
            vec!["300", "2", "1"]
        };
        if limited != want {
            wrong.push(format!(
                "{order} LIMIT 3: got {limited:?}, expected {want:?}"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "range/limit by value wrong:\n{}",
        wrong.join("\n")
    );
}

/// timeuuid orders by its embedded v1 timestamp, not by bytes: `a`'s
/// time_low is `ffffffff` but its timestamp is the smallest.
#[tokio::test]
async fn timeuuid_clustering_orders_by_timestamp() {
    let (state, _dir) = setup();
    create_keyspace(&state).await;
    exec(
        &state,
        &format!("CREATE TABLE {KS}.tu (pk int, ck timeuuid, v int, PRIMARY KEY (pk, ck))"),
    )
    .await;
    // Timestamps: a = 0x0_0000_ffffffff < b = 0x0_0001_00000000 < c = 0x1_0000_00000000.
    let a = "ffffffff-0000-1000-8000-000000000000";
    let b = "00000000-0001-1000-8000-000000000000";
    let c = "00000000-0000-1001-8000-000000000000";
    insert_flushing_half(
        &state,
        "tu",
        "ck, v",
        &[&format!("{c}, 0"), &format!("{a}, 0"), &format!("{b}, 0")],
    )
    .await;
    let got = query_rows(&state, &format!("SELECT ck FROM {KS}.tu WHERE pk = 0")).await;
    assert_eq!(got, [a, b, c], "timeuuid must order by timestamp");
}
