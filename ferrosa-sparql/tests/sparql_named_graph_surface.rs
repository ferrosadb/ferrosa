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

//! The named-graph SPARQL surface the bench workload drives.
//!
//! The bench (`ferrosa-bench`, `urn:ferrosa-bench:RUNID`) issues, over the
//! deployed keyspace `"rdf"`:
//!
//!   1. `INSERT DATA { GRAPH <g> { <s> <urn:bench:label> "value-N" } }`
//!   2. `DELETE WHERE { GRAPH <g> { ?s ?p ?o } }`
//!   3. `SELECT ?o WHERE { GRAPH <g> { <s> <urn:bench:label> ?o } }`
//!
//! These tests pin the three invariants the workload depends on:
//!
//! - **Named-graph scoping** — a triple inserted into `GRAPH <g>` is visible to
//!   a SELECT over `<g>` and to neither a different named graph nor the default
//!   graph.
//! - **Delete is exact** — `DELETE WHERE { GRAPH <g> { ?s ?p ?o } }` removes
//!   every triple of `<g>` and nothing from any other graph.
//! - **Lookup completeness** — the bounded point lookup returns the inserted
//!   binding, not an empty result.
//!
//! The keyspace is `"rdf"` and the config is the shipped default, exactly as
//! `main.rs` and the HTTP surface build the engine — not a workaround keyspace.

use std::sync::Arc;

use ferrosa_cluster::write_path::WritePath;
use ferrosa_sparql::engine::{SparqlConfig, SparqlEngine, SparqlResult};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
};
use tempfile::TempDir;

const KS: &str = "rdf";

/// A named graph IRI in the shape the bench uses.
const G: &str = "urn:ferrosa-bench:RUNID";
/// A second named graph, to prove scoping isolates graphs from each other.
const G2: &str = "urn:ferrosa-bench:OTHER";

fn setup() -> (Arc<StorageEngine>, Arc<WritePath>, TempDir) {
    let dir = TempDir::new().unwrap();
    let config = StorageEngineConfig {
        commit_log: CommitLogConfig {
            segment_size: 4096,
            max_segment_age: std::time::Duration::from_secs(60),
            sync_strategy: SyncStrategyConfig::Batch,
            batch: Default::default(),
            log_dir: dir.path().join("commitlog"),
            checkpoint_dir: dir.path().join("commitlog"),
            archive: None,
        },
        compaction: CompactionConfig::from_env(dir.path().join("compaction")),
        object_store: None,
        local_cache_max_bytes: 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: 4096,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 5,
        data_dir: dir.path().to_path_buf(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        write_verify: true,
        auth_enabled: false,
        auth_warn: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
    };
    let storage = Arc::new(StorageEngine::new(config, None).unwrap());
    let write_path = Arc::new(WritePath::direct(Arc::clone(&storage)));
    (storage, write_path, dir)
}

fn engine(storage: Arc<StorageEngine>, write_path: Arc<WritePath>) -> SparqlEngine {
    // The shipped config, addressed with the HTTP surface's default keyspace.
    SparqlEngine::new(storage, write_path, SparqlConfig::default())
}

/// Collect the bound values of `var` for a SELECT.
async fn select_values(eng: &SparqlEngine, query: &str, var: &str) -> Vec<String> {
    match eng.execute(query, KS).await.expect("select must succeed") {
        SparqlResult::Select(r) => r
            .results
            .bindings
            .iter()
            .filter_map(|row| row.get(var).map(|b| b.scalar_value().unwrap().to_owned()))
            .collect(),
        other => panic!("expected SELECT result, got {other:?}"),
    }
}

/// Invariant: named-graph scoping + lookup completeness.
///
/// A triple inserted into `GRAPH <g>` is visible to the bounded point lookup
/// over `<g>` (the exact shape the bench issues), and to no other graph.
#[tokio::test]
async fn insert_into_a_named_graph_is_visible_to_its_point_lookup_and_nothing_else() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    let ins = format!(
        "INSERT DATA {{ GRAPH <{G}> {{ \
         <urn:bench:{G}:s:1> <urn:bench:label> \"value-1\" . \
         <urn:bench:{G}:s:2> <urn:bench:label> \"value-2\" }} }}"
    );
    let res = eng
        .execute_update(&ins, KS)
        .await
        .expect("INSERT DATA into a named graph must succeed");
    assert_eq!(
        res.triples_inserted, 2,
        "both inserted triples must be counted"
    );

    // 3. the bounded point lookup the bench issues, over the SAME graph.
    let in_g = select_values(
        &eng,
        &format!(
            "SELECT ?o WHERE {{ GRAPH <{G}> {{ <urn:bench:{G}:s:1> <urn:bench:label> ?o }} }}"
        ),
        "o",
    )
    .await;
    assert_eq!(
        in_g,
        vec!["value-1".to_string()],
        "the point lookup over the inserted named graph must return the inserted binding"
    );

    // The same subject/predicate in a DIFFERENT named graph must be invisible.
    let in_g2 = select_values(
        &eng,
        &format!(
            "SELECT ?o WHERE {{ GRAPH <{G2}> {{ <urn:bench:{G}:s:1> <urn:bench:label> ?o }} }}"
        ),
        "o",
    )
    .await;
    assert!(
        in_g2.is_empty(),
        "a triple in <{G}> must not be visible from <{G2}>, got {in_g2:?}"
    );

    // Nor in the default graph.
    let in_default = select_values(
        &eng,
        &format!("SELECT ?o WHERE {{ <urn:bench:{G}:s:1> <urn:bench:label> ?o }}"),
        "o",
    )
    .await;
    assert!(
        in_default.is_empty(),
        "a triple in <{G}> must not be visible from the default graph, got {in_default:?}"
    );

    // Nor to an UN-CLAUSED full scan, which reads the default graph only: a
    // named-graph triple must never leak into it.
    let unclaused = select_values(&eng, "SELECT ?s ?p ?o WHERE { ?s ?p ?o }", "s").await;
    assert!(
        unclaused.is_empty(),
        "an un-claused full scan must read the default graph only, got {unclaused:?}"
    );
}

/// Invariant: an un-claused `DELETE WHERE { ?s ?p ?o }` clears the DEFAULT graph
/// and leaves every named graph intact.
///
/// Named graphs are separate partitions, so the delete must not reach them —
/// otherwise enabling named graphs would turn a plain delete into a
/// whole-store wipe.
#[tokio::test]
async fn unclaused_delete_where_clears_only_the_default_graph() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    let seed = format!(
        "INSERT DATA {{ \
         GRAPH <{G}> {{ <urn:bench:{G}:a> <urn:bench:label> \"g\" }} \
         <urn:bench:default:1> <urn:bench:label> \"default\" }}"
    );
    eng.execute_update(&seed, KS).await.expect("seed");

    let res = eng
        .execute_update("DELETE WHERE { ?s ?p ?o }", KS)
        .await
        .expect("un-claused DELETE WHERE");
    assert_eq!(
        res.triples_deleted, 1,
        "only the default-graph triple must go"
    );

    let named_after = select_values(
        &eng,
        &format!("SELECT ?o WHERE {{ GRAPH <{G}> {{ ?s <urn:bench:label> ?o }} }}"),
        "o",
    )
    .await;
    assert_eq!(
        named_after,
        vec!["g".to_string()],
        "the named graph must survive an un-claused default-graph delete"
    );
}

/// Invariant: delete is exact.
///
/// `DELETE WHERE { GRAPH <g> { ?s ?p ?o } }` removes every triple of `<g>` and
/// leaves every other graph untouched.
#[tokio::test]
async fn delete_where_over_a_named_graph_removes_only_that_graph() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    let seed = format!(
        "INSERT DATA {{ \
         GRAPH <{G}> {{ <urn:bench:{G}:a> <urn:bench:label> \"g-a\" . <urn:bench:{G}:b> <urn:bench:label> \"g-b\" }} \
         GRAPH <{G2}> {{ <urn:bench:{G2}:a> <urn:bench:label> \"g2-a\" }} \
         <urn:bench:default:1> <urn:bench:label> \"default\" }}"
    );
    eng.execute_update(&seed, KS).await.expect("seed");

    let res = eng
        .execute_update(
            &format!("DELETE WHERE {{ GRAPH <{G}> {{ ?s ?p ?o }} }}"),
            KS,
        )
        .await
        .expect("DELETE WHERE over a named graph must succeed");
    assert_eq!(
        res.triples_deleted, 2,
        "exactly <{G}>'s two triples must be deleted"
    );

    // <g> is empty…
    let g_after = select_values(
        &eng,
        &format!("SELECT ?s WHERE {{ GRAPH <{G}> {{ ?s ?p ?o }} }}"),
        "s",
    )
    .await;
    assert!(
        g_after.is_empty(),
        "<{G}> must be empty after the delete, got {g_after:?}"
    );

    // …and <g2> and the default graph survive intact.
    let g2_after = select_values(
        &eng,
        &format!("SELECT ?s WHERE {{ GRAPH <{G2}> {{ ?s ?p ?o }} }}"),
        "s",
    )
    .await;
    assert_eq!(
        g2_after,
        vec![format!("urn:bench:{G2}:a")],
        "the other named graph must survive the delete"
    );
    // …and the default graph is untouched.
    let default_present = select_values(
        &eng,
        "SELECT ?o WHERE { <urn:bench:default:1> <urn:bench:label> ?o }",
        "o",
    )
    .await;
    assert_eq!(
        default_present,
        vec!["default".to_string()],
        "the default-graph triple must survive a named-graph delete"
    );
}

/// `DELETE DATA { GRAPH <g> { … } }` removes exactly the named ground triple.
#[tokio::test]
async fn delete_data_from_a_named_graph_removes_exactly_that_triple() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    let seed = format!(
        "INSERT DATA {{ GRAPH <{G}> {{ <urn:bench:{G}:a> <urn:bench:label> \"a\" . <urn:bench:{G}:b> <urn:bench:label> \"b\" }} }}"
    );
    eng.execute_update(&seed, KS).await.expect("seed");

    eng.execute_update(
        &format!("DELETE DATA {{ GRAPH <{G}> {{ <urn:bench:{G}:a> <urn:bench:label> \"a\" }} }}"),
        KS,
    )
    .await
    .expect("DELETE DATA from a named graph must succeed");

    let remaining = select_values(
        &eng,
        &format!("SELECT ?o WHERE {{ GRAPH <{G}> {{ ?s <urn:bench:label> ?o }} }}"),
        "o",
    )
    .await;
    assert_eq!(
        remaining,
        vec!["b".to_string()],
        "only the named ground triple must be removed"
    );
}

async fn algebra_values(body: &str, projection: &str, var: &str) -> Vec<String> {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);
    eng.execute_update("INSERT DATA { GRAPH <urn:g> { <urn:a> <urn:p> <urn:b> ; <urn:n> 27 . <urn:b> <urn:p> <urn:a> } }", KS).await.unwrap();
    let mut values = select_values(&eng, &format!("SELECT {projection} {body}"), var).await;
    values.sort();
    values
}

#[tokio::test]
async fn algebra_optional() {
    assert_eq!(
        algebra_values(
            "{ GRAPH <urn:g> { ?s <urn:p> ?o OPTIONAL { ?s <urn:n> ?v } } }",
            "?v",
            "v"
        )
        .await,
        ["27"]
    );
}

#[tokio::test]
async fn algebra_union() {
    assert_eq!(
        algebra_values(
            "{ GRAPH <urn:g> { { ?s <urn:n> 27 } UNION { ?s <urn:p> <urn:a> } } }",
            "?s",
            "s"
        )
        .await,
        ["urn:a", "urn:b"]
    );
}

#[tokio::test]
async fn algebra_filters() {
    for filter in [
        "MINUS { ?s <urn:n> ?v }",
        "FILTER NOT EXISTS { ?s <urn:n> ?v }",
        "FILTER (?s IN (<urn:b>))",
        "OPTIONAL { ?s <urn:n> ?v } FILTER (!BOUND(?v))",
    ] {
        assert_eq!(
            algebra_values(
                &format!("{{ GRAPH <urn:g> {{ ?s <urn:p> ?o {filter} }} }}"),
                "?s",
                "s"
            )
            .await,
            ["urn:b"]
        );
    }
}

#[tokio::test]
async fn algebra_dataset() {
    assert_eq!(
        algebra_values("FROM <urn:g> WHERE { ?s <urn:n> 27 }", "?s", "s").await,
        ["urn:a"]
    );
}

#[tokio::test]
async fn algebra_values_join() {
    assert_eq!(
        algebra_values(
            "{ VALUES ?s { <urn:a> <urn:c> } GRAPH <urn:g> { ?s <urn:p> ?o } }",
            "?o",
            "o"
        )
        .await,
        ["urn:b"]
    );
}

#[tokio::test]
async fn algebra_paths() {
    for (pattern, expected) in [
        ("<urn:a> <urn:p>+ ?o", vec!["urn:a", "urn:b"]),
        ("<urn:a> (<urn:p>|<urn:n>) ?o", vec!["27", "urn:b"]),
        ("<urn:a> !<urn:p> ?o", vec!["27"]),
        ("?o <urn:n>* <urn:b>", vec!["urn:b"]),
    ] {
        assert_eq!(
            algebra_values(&format!("{{ GRAPH <urn:g> {{ {pattern} }} }}"), "?o", "o").await,
            expected
        );
    }
}

#[tokio::test]
async fn algebra_expressions() {
    for (expr, expected) in [
        ("DATATYPE(?n)", "http://www.w3.org/2001/XMLSchema#integer"),
        ("IF(?n>20,COALESCE(?z,\"yes\"),\"no\")", "yes"),
        ("REPLACE(UCASE(\"abc\"),\"B\",\"d\")", "AdC"),
        (
            "MONTH(\"2024-03-01\"^^<http://www.w3.org/2001/XMLSchema#date>)",
            "3",
        ),
        ("isBlank(?s)", "false"),
        ("isIRI(?s)", "true"),
        ("isLiteral(?n)", "true"),
        ("ABS(-2)", "2"),
        ("CEIL(1.2)", "2"),
        ("ROUND(2.5)", "3"),
        ("STR(?s)", "urn:a"),
        ("STRLEN(\"éa\")", "2"),
        ("CONCAT(\"a\",\"b\")", "ab"),
        ("SUBSTR(\"été\",2,2)", "té"),
        ("CONTAINS(\"été\",\"t\")", "true"),
        ("STRSTARTS(\"été\",\"é\")", "true"),
        ("LANG(\"oui\"@fr)", "fr"),
        (
            "DATATYPE(\"oui\"@fr)",
            "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString",
        ),
    ] {
        assert_eq!(
            algebra_values(
                "{ GRAPH <urn:g> { ?s <urn:n> ?n } }",
                &format!("({expr} AS ?o)"),
                "o"
            )
            .await,
            [expected]
        );
    }
}

#[tokio::test]
async fn algebra_with() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);
    eng.execute_update("INSERT DATA { GRAPH <urn:g> { <urn:a> <urn:n> 27 } }", KS)
        .await
        .unwrap();
    eng.execute_update("WITH <urn:g> DELETE { ?s <urn:n> ?v } INSERT { ?s <urn:n> ?w } WHERE { ?s <urn:n> ?v BIND (?v+1 AS ?w) }", KS).await.unwrap();
    assert_eq!(
        select_values(&eng, "SELECT ?n { GRAPH <urn:g> { ?s <urn:n> ?n } }", "n").await,
        ["28"]
    );
}

#[tokio::test]
async fn oracle_sequence_joins_the_intermediate_class() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);
    eng.execute_update("INSERT DATA { GRAPH <urn:g> { <urn:a> a <urn:A> . <urn:b> a <urn:B> . <urn:c> a <urn:C> . <urn:B> <urn:sub> <urn:A> . <urn:D> <urn:sub> <urn:A> } }", KS).await.unwrap();
    let mut rows = select_values(
        &eng,
        "SELECT ?s WHERE { GRAPH <urn:g> { ?s a/<urn:sub>* <urn:A> } }",
        "s",
    )
    .await;
    rows.sort();
    assert_eq!(rows, ["urn:a", "urn:b"]);
}

#[tokio::test]
async fn oracle_graph_insert_where_filters_numeric_literals() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);
    eng.execute_update(
        "INSERT DATA { GRAPH <urn:g> { <urn:a> <urn:age> 34 . <urn:b> <urn:age> 27 } }",
        KS,
    )
    .await
    .unwrap();
    eng.execute_update("INSERT { GRAPH <urn:g> { ?s <urn:adult> true } } WHERE { GRAPH <urn:g> { ?s <urn:age> ?a FILTER (?a >= 30) } }",KS).await.unwrap();
    assert_eq!(
        select_values(
            &eng,
            "SELECT ?s WHERE { GRAPH <urn:g> { ?s <urn:adult> true } }",
            "s"
        )
        .await,
        ["urn:a"]
    );
}
