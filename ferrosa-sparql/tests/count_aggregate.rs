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

//! SPARQL COUNT semantics over the real typed RDF store.
//! Correctness: global/grouped counts, empty input, term identity, spilled groups.
//! Last revised: 2026-10-27
//! Last changed: Pin the live COUNT rejection before adding aggregation.

use std::sync::Arc;

use ferrosa_cluster::write_path::WritePath;
use ferrosa_sparql::engine::{SparqlConfig, SparqlEngine, SparqlResult};
use ferrosa_storage::{StorageEngine, StorageEngineConfig};

const KS: &str = "default";

/// Every fixture spills grouped partials and sort runs almost immediately, so
/// the counts below are produced by the spilled merge path, not a hash map.
const TINY_SPILL_THRESHOLD_BYTES: u64 = 64;

fn fixture() -> (SparqlEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = StorageEngineConfig::test_config(dir.path());
    config.commit_log.segment_size = 1024 * 1024;
    let storage = Arc::new(StorageEngine::new(config, None).unwrap());
    let path = Arc::new(WritePath::direct(Arc::clone(&storage)));
    (
        SparqlEngine::new(
            storage,
            path,
            SparqlConfig {
                default_graph: KS.into(),
                spill_threshold_bytes: TINY_SPILL_THRESHOLD_BYTES,
            },
        ),
        dir,
    )
}

async fn seed(engine: &SparqlEngine) {
    engine
        .execute_update(
            "INSERT DATA { <urn:a> <urn:p> 1 . <urn:b> <urn:p> 1 . <urn:c> <urn:p> 2 }",
            KS,
        )
        .await
        .unwrap();
}

async fn count(engine: &SparqlEngine, query: &str) -> u64 {
    let SparqlResult::Select(result) = engine.execute(query, KS).await.unwrap() else {
        panic!("COUNT must return a SELECT result");
    };
    assert_eq!(result.results.bindings.len(), 1);
    let value = &result.results.bindings[0]["c"];
    assert_eq!(value.kind(), "literal");
    assert_eq!(
        value.datatype(),
        Some("http://www.w3.org/2001/XMLSchema#integer")
    );
    value.scalar_value().unwrap().parse().unwrap()
}

#[tokio::test]
async fn count_star_and_bound_variable_preserve_bag_multiplicity() {
    let (engine, _dir) = fixture();
    seed(&engine).await;
    for aggregate in ["*", "?o"] {
        let query = format!("SELECT (COUNT({aggregate}) AS ?c) WHERE {{ ?s <urn:p> ?o }}");
        assert_eq!(count(&engine, &query).await, 3);
    }
    assert_eq!(
        count(
            &engine,
            "SELECT (COUNT(?missing) AS ?c) WHERE { ?s <urn:p> ?o }"
        )
        .await,
        0
    );
}

#[tokio::test]
async fn global_count_of_empty_input_is_one_zero_row() {
    let (engine, _dir) = fixture();
    assert_eq!(
        count(&engine, "SELECT (COUNT(*) AS ?c) WHERE { ?s <urn:p> ?o }").await,
        0
    );
}

#[tokio::test]
async fn distinct_count_preserves_rdf_term_identity() {
    let (engine, _dir) = fixture();
    engine
        .execute_update(
            "INSERT DATA { <urn:a> <urn:p> \"1\"^^<http://www.w3.org/2001/XMLSchema#integer> . \
         <urn:b> <urn:p> \"01\"^^<http://www.w3.org/2001/XMLSchema#integer> . \
         <urn:c> <urn:p> \"1\" }",
            KS,
        )
        .await
        .unwrap();
    assert_eq!(
        count(
            &engine,
            "SELECT (COUNT(DISTINCT ?o) AS ?c) WHERE { ?s <urn:p> ?o }"
        )
        .await,
        3
    );
}

#[tokio::test]
async fn grouped_count_emits_one_row_per_group() {
    let (engine, _dir) = fixture();
    seed(&engine).await;
    let SparqlResult::Select(result) = engine
        .execute(
            "SELECT ?o (COUNT(*) AS ?c) WHERE { ?s <urn:p> ?o } GROUP BY ?o ORDER BY ?o",
            KS,
        )
        .await
        .unwrap()
    else {
        panic!("expected SELECT");
    };
    let rows: Vec<_> = result
        .results
        .bindings
        .iter()
        .map(|row| {
            (
                row["o"].scalar_value().unwrap(),
                row["c"].scalar_value().unwrap(),
            )
        })
        .collect();
    assert_eq!(rows, [("1", "2"), ("2", "1")]);
}

#[tokio::test]
async fn count_named_graph_does_not_mix_default_graph_rows() {
    let (engine, _dir) = fixture();
    seed(&engine).await;
    engine
        .execute_update("INSERT DATA { GRAPH <urn:g> { <urn:n> <urn:p> 9 } }", KS)
        .await
        .unwrap();
    assert_eq!(
        count(
            &engine,
            "SELECT (COUNT(*) AS ?c) WHERE { GRAPH <urn:g> { ?s <urn:p> ?o } }"
        )
        .await,
        1
    );
    assert_eq!(
        count(&engine, "SELECT (COUNT(*) AS ?c) WHERE { ?s <urn:p> ?o }").await,
        3
    );
}

#[tokio::test]
async fn limit_applies_after_count_and_no_row_bound_refuses_it() {
    let (engine, _dir) = fixture();
    seed(&engine).await;
    assert_eq!(
        count(
            &engine,
            "SELECT (COUNT(*) AS ?c) WHERE { ?s <urn:p> ?o } LIMIT 1"
        )
        .await,
        3
    );
    // The executor used to refuse a COUNT whose input crossed `max_rows` (2
    // here). There is no row bound now: the count is complete.
    assert_eq!(
        count(&engine, "SELECT (COUNT(*) AS ?c) WHERE { ?s <urn:p> ?o }").await,
        3
    );
}

#[tokio::test]
async fn count_preserves_join_and_filter_multiplicity() {
    let (engine, _dir) = fixture();
    seed(&engine).await;
    assert_eq!(
        count(
            &engine,
            "SELECT (COUNT(*) AS ?c) WHERE { ?s <urn:p> ?o . ?t <urn:p> ?o FILTER(?o = 1) }"
        )
        .await,
        4
    );
    assert_eq!(
        count(
            &engine,
            "SELECT (COUNT(DISTINCT *) AS ?c) WHERE { ?s <urn:p> ?o }"
        )
        .await,
        3
    );
}
#[tokio::test]
async fn count_fails_loud_on_unimplemented_input_algebra() {
    let (engine, _dir) = fixture();
    seed(&engine).await;
    for query in [
        "SELECT (COUNT(*) AS ?c) WHERE { { ?s <urn:p> ?o } UNION { ?s <urn:p> ?o } }",
        "SELECT (COUNT(*) AS ?c) WHERE { ?s <urn:p> ?o OPTIONAL { ?s <urn:q> ?v } }",
        "SELECT (COUNT(*) AS ?c) WHERE { { SELECT ?s WHERE { ?s <urn:p> ?o } LIMIT 1 } }",
    ] {
        assert!(
            engine.execute(query, KS).await.is_err(),
            "must not publish an incorrect count for {query}"
        );
    }
}

#[tokio::test]
async fn streamed_count_obeys_bind_filter_and_constant_constraints() {
    let (engine, _dir) = fixture();
    seed(&engine).await;
    engine
        .execute_update("INSERT DATA { <urn:a> <urn:q> 2 }", KS)
        .await
        .unwrap();
    assert_eq!(
        count(
            &engine,
            "SELECT (COUNT(?x) AS ?c) WHERE { ?s <urn:p> ?o BIND(?o + 1 AS ?x) FILTER(?x > 2) }"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &engine,
            "SELECT (COUNT(?x) AS ?c) WHERE { ?s <urn:p> ?o BIND(?missing + 1 AS ?x) }"
        )
        .await,
        0
    );
    assert_eq!(
        count(&engine, "SELECT (COUNT(*) AS ?c) WHERE { <urn:a> ?p 1 }").await,
        1
    );
}

async fn aggregate_row(
    engine: &SparqlEngine,
    query: &str,
) -> std::collections::HashMap<String, ferrosa_sparql::results::Binding> {
    let SparqlResult::Select(mut result) = engine.execute(query, KS).await.unwrap() else {
        panic!()
    };
    assert_eq!(result.results.bindings.len(), 1);
    result.results.bindings.pop().unwrap()
}

#[tokio::test]
async fn numeric_aggregates_preserve_multiplicity_and_types() {
    let (engine, _dir) = fixture();
    engine.execute_update("INSERT DATA { GRAPH <urn:g> { <urn:a> <urn:p> 2 . <urn:b> <urn:p> 2 . <urn:c> <urn:p> 11 } }", KS).await.unwrap();
    let row = aggregate_row(
        &engine,
        "SELECT (COUNT(?x) AS ?n) (SUM(?x) AS ?sum) (AVG(?x) AS ?avg) (MIN(?x) AS ?min)
        (MAX(?x) AS ?max) (SUM(DISTINCT ?x) AS ?unique) (AVG(DISTINCT ?x) AS ?mean)
        WHERE { GRAPH <urn:g> { ?s <urn:p> ?x } }",
    )
    .await;
    for (name, value) in [
        ("n", "3"),
        ("sum", "15"),
        ("min", "2"),
        ("max", "11"),
        ("unique", "13"),
    ] {
        assert_eq!(row[name].scalar_value(), Some(value));
        assert_eq!(
            row[name].datatype(),
            Some("http://www.w3.org/2001/XMLSchema#integer")
        );
    }
    for (name, value) in [("avg", 5.0), ("mean", 6.5)] {
        assert_eq!(
            row[name].scalar_value().unwrap().parse::<f64>().unwrap(),
            value
        );
        assert_eq!(
            row[name].datatype(),
            Some("http://www.w3.org/2001/XMLSchema#decimal")
        );
    }
}

#[tokio::test]
async fn spilled_aggregate_partials_merge_before_having() {
    let (engine, _dir) = fixture();
    engine
        .execute_update(
            "INSERT DATA { <urn:a> <urn:p> 4, 8 . <urn:b> <urn:p> 5 }",
            KS,
        )
        .await
        .unwrap();
    let row = aggregate_row(
        &engine,
        "SELECT ?s (SUM(?x) AS ?sum) (AVG(?x) AS ?mean) (MIN(?x) AS ?lo) (MAX(?x) AS ?hi)
        WHERE { ?s <urn:p> ?x } GROUP BY ?s HAVING (SUM(?x) > 5) ORDER BY ?s",
    )
    .await;
    for (name, value) in [("s", "urn:a"), ("sum", "12"), ("lo", "4"), ("hi", "8")] {
        assert_eq!(row[name].scalar_value(), Some(value));
    }
    assert_eq!(
        row["mean"].scalar_value().unwrap().parse::<f64>().unwrap(),
        6.0
    );
}

#[tokio::test]
async fn empty_aggregate_results() {
    let (engine, _dir) = fixture();
    let row = aggregate_row(
        &engine,
        "SELECT (SUM(?x) AS ?sum) (AVG(?x) AS ?avg) (MIN(?x) AS ?lo) (MAX(?x) AS ?hi)
        (SAMPLE(?x) AS ?sample) (GROUP_CONCAT(?x) AS ?all) WHERE { ?s <urn:p> ?x }",
    )
    .await;
    assert_eq!(row["sum"].scalar_value(), Some("0"));
    assert_eq!(row["avg"].scalar_value(), Some("0"));
    assert_eq!(row["all"].scalar_value(), Some(""));
    for name in ["lo", "hi", "sample"] {
        assert!(!row.contains_key(name));
    }
}

#[tokio::test]
async fn concatenation_observes_subquery_order_and_projection() {
    let (engine, _dir) = fixture();
    engine
        .execute_update(
            r#"INSERT DATA { <urn:a> <urn:p> "z" . <urn:b> <urn:p> "a" . <urn:c> <urn:p> "a" }"#,
            KS,
        )
        .await
        .unwrap();
    let row = aggregate_row(&engine,
        r#"SELECT (GROUP_CONCAT(?x; SEPARATOR="|") AS ?all) (SAMPLE(?x) AS ?sample) (COUNT(DISTINCT ?x) AS ?n)
        (COUNT(?s) AS ?hidden) WHERE { SELECT ?x WHERE { ?s <urn:p> ?x } ORDER BY ?x }"#).await;
    assert_eq!(row["all"].scalar_value(), Some("a|a|z"));
    assert!(matches!(row["sample"].scalar_value(), Some("a" | "z")));
    assert_eq!(row["n"].scalar_value(), Some("2"));
    assert_eq!(row["hidden"].scalar_value(), Some("0"));
}

#[tokio::test]
async fn decimal_sums_are_exact_and_type_errors_do_not_discard_the_group() {
    let (engine, _dir) = fixture();
    engine
        .execute_update(
            r#"INSERT DATA { <urn:a> <urn:p> 0.1, 0.2 . <urn:b> <urn:p> "1", 2 }"#,
            KS,
        )
        .await
        .unwrap();
    let row = aggregate_row(
        &engine,
        "SELECT (SUM(?x) AS ?sum) (AVG(?x) AS ?avg) WHERE { <urn:a> <urn:p> ?x }",
    )
    .await;
    assert_eq!(row["sum"].scalar_value(), Some("0.3"));
    assert_eq!(row["avg"].scalar_value(), Some("0.15"));
    let mixed = aggregate_row(
        &engine,
        "SELECT (SUM(?x) AS ?sum) (AVG(?x) AS ?avg) (COUNT(?x) AS ?n) WHERE { <urn:b> <urn:p> ?x }",
    )
    .await;
    assert_eq!(mixed["n"].scalar_value(), Some("2"));
    assert!(!mixed.contains_key("sum") && !mixed.contains_key("avg"));
}

#[tokio::test]
async fn aggregate_subquery_joins_only_its_projected_result() {
    let (engine, _dir) = fixture();
    seed(&engine).await;
    let row = aggregate_row(
        &engine,
        "SELECT ?s ?a WHERE { ?s <urn:p> ?a { SELECT (MAX(?x) AS ?a) WHERE { ?y <urn:p> ?x } } }",
    )
    .await;
    assert_eq!(row["s"].scalar_value(), Some("urn:c"));
    assert_eq!(row["a"].scalar_value(), Some("2"));
    assert_eq!(row.len(), 2);
}

#[tokio::test]
async fn aggregate_precision_overflow_returns_a_query_error() {
    let (engine, _dir) = fixture();
    engine.execute_update(
        r#"INSERT DATA { <urn:a> <urn:p> "79228162514264337593543950335"^^<http://www.w3.org/2001/XMLSchema#decimal>, 0.1 }"#, KS).await.unwrap();
    let result = engine
        .execute("SELECT (SUM(?x) AS ?sum) WHERE { ?s <urn:p> ?x }", KS)
        .await;
    assert!(matches!(result,Err(e) if e.to_string().contains("precision or range")));
}
