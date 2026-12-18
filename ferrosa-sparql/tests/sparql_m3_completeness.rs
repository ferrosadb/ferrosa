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

//! M3 completeness tests — URS-QEC-S01/S02/S03/S04.
//!
//! RED tests (written before implementation); each must fail until the
//! corresponding implementation is in place.  Every test documents its
//! requirement ID and fail-loud expectation.
//!
//! ## Summary of requirements
//!
//! | ID | What | Fail-loud rule |
//! |---|---|---|
//! | URS-QEC-S01 | CONSTRUCT / DESCRIBE query forms | `plan_query` must return Ok for these forms; engine must produce graph output |
//! | URS-QEC-S02 | Full SPARQL UPDATE beyond M1: INSERT WHERE | INSERT WHERE must persist triples |
//! | URS-QEC-S03 | RDF* eval (silent → fail loud) + SPARQL XML results | annotated var must NOT silently be absent; XML serialization round-trip |
//! | URS-QEC-S04 | ORDER BY expressions | non-variable ORDER BY (e.g. `?a + ?b`, `STR(?x)`) must be evaluated per-solution and sort correctly (ASC/DESC), not be silently ignored |

use std::sync::Arc;

use ferrosa_cluster::write_path::WritePath;
use ferrosa_sparql::engine::{SparqlConfig, SparqlEngine, SparqlResult};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
};
use tempfile::TempDir;

const KS: &str = "default";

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
    let config = SparqlConfig {
        default_graph: KS.to_string(),
        ..Default::default()
    };
    SparqlEngine::new(storage, write_path, config)
}

async fn select_values(eng: &SparqlEngine, query: &str, var: &str) -> Vec<String> {
    match eng.execute(query, KS).await.expect("select must succeed") {
        SparqlResult::Select(r) => r
            .results
            .bindings
            .iter()
            .filter_map(|row| row.get(var).map(|b| b.scalar_value().unwrap().to_owned()))
            .collect(),
        SparqlResult::Ask(_) => panic!("expected SELECT, got ASK"),
        SparqlResult::Graph(_) => panic!("expected SELECT, got Graph"),
    }
}

// ---------------------------------------------------------------------------
// URS-QEC-S01 — CONSTRUCT and DESCRIBE query forms
// ---------------------------------------------------------------------------

/// S01-a: CONSTRUCT query must succeed and produce graph output (not a Plan error).
/// The result must serialize without error; the constructed triples must be
/// present in the serialized graph.
#[tokio::test]
async fn construct_query_produces_graph_result() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    // Seed some data.
    eng.execute_update(
        "INSERT DATA { \
            <http://ex/alice> <http://ex/name> \"Alice\" . \
            <http://ex/bob>   <http://ex/name> \"Bob\" }",
        KS,
    )
    .await
    .expect("insert data");

    // CONSTRUCT copies matched triples into a new graph template.
    let result = eng
        .execute(
            "CONSTRUCT { ?s <http://ex/name> ?name } \
             WHERE { ?s <http://ex/name> ?name }",
            KS,
        )
        .await
        .expect("CONSTRUCT must not return a plan error");

    // The result must be a Graph variant (not Select/Ask).
    match &result {
        SparqlResult::Graph(triples) => {
            assert_eq!(triples.len(), 2, "CONSTRUCT must produce 2 triples");
        }
        other => panic!("expected SparqlResult::Graph, got {other:?}"),
    }

    // Must serialize to N-Triples without error.
    let nt = String::from_utf8(result.to_ntriples().unwrap()).unwrap();
    assert!(
        nt.contains("Alice") || nt.contains("alice"),
        "serialized CONSTRUCT result must contain Alice: {nt}"
    );
}

/// S01-b: DESCRIBE query must succeed and produce graph output for the
/// described resource.
#[tokio::test]
async fn describe_query_produces_graph_result() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { \
            <http://ex/alice> <http://ex/name>  \"Alice\" . \
            <http://ex/alice> <http://ex/email> \"alice@ex.com\" }",
        KS,
    )
    .await
    .expect("insert data");

    let result = eng
        .execute("DESCRIBE <http://ex/alice>", KS)
        .await
        .expect("DESCRIBE must not return a plan error");

    match &result {
        SparqlResult::Graph(triples) => {
            assert_eq!(
                triples.len(),
                2,
                "DESCRIBE must return both triples about :alice"
            );
        }
        other => panic!("expected SparqlResult::Graph for DESCRIBE, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// URS-QEC-S02 — Full SPARQL UPDATE: INSERT … WHERE
// ---------------------------------------------------------------------------

/// S02: INSERT … WHERE must evaluate the WHERE clause, instantiate the INSERT
/// template per solution, and persist the resulting triples.  After the
/// operation a SELECT must return the newly inserted data.
#[tokio::test]
async fn insert_where_persists_new_triples() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    // Seed: alice is a Person.
    eng.execute_update(
        "INSERT DATA { <http://ex/alice> <http://ex/type> <http://ex/Person> }",
        KS,
    )
    .await
    .expect("insert data");

    // INSERT WHERE: for every Person, assert they are also a LegalEntity.
    let res = eng
        .execute_update(
            "INSERT { ?s <http://ex/type> <http://ex/LegalEntity> } \
             WHERE  { ?s <http://ex/type> <http://ex/Person> }",
            KS,
        )
        .await
        .expect("INSERT WHERE must succeed");

    assert_eq!(res.triples_inserted, 1, "one triple must be inserted");

    // The new triple must now be visible to SELECT.
    let types = select_values(
        &eng,
        "SELECT ?t WHERE { <http://ex/alice> <http://ex/type> ?t }",
        "t",
    )
    .await;
    assert!(
        types.iter().any(|t| t.contains("LegalEntity")),
        "LegalEntity triple must be visible after INSERT WHERE; got: {types:?}"
    );
}

// ---------------------------------------------------------------------------
// URS-QEC-S03a — RDF* must fail loud (not return inner bindings silently)
// ---------------------------------------------------------------------------

/// S03-a (URS-QEC-X01): A SPARQL query using RDF* annotation syntax must
/// return a clear SPARQL protocol error — NOT return inner bindings as if the
/// annotation variable is simply absent.
///
/// Current (broken) behaviour: `evaluate_rdf_star_pattern` logs a warning and
/// returns the inner bindings with the annotation variable unbound.  That is a
/// silent wrong result — the caller gets rows that look valid but are missing
/// the requested annotation data.
///
/// Required behaviour: the engine returns `Err(SparqlError::Plan(…))` so the
/// HTTP layer returns 400 Bad Request, not a silently incomplete 200.
#[tokio::test]
async fn rdf_star_annotation_fails_loud_not_silent_wrong_result() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    // We don't need stored data — the query itself must fail loud before
    // hitting storage.
    let err = eng
        .execute(
            "SELECT ?conf WHERE { \
                << <http://ex/a> <http://ex/link> <http://ex/b> >> \
                   <http://ex/confidence> ?conf }",
            KS,
        )
        .await
        .expect_err(
            "RDF* annotation query must return Err (fail loud), \
             not Ok with the annotation variable silently absent",
        );

    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("rdf*")
            || msg.contains("rdf-star")
            || msg.contains("annotation")
            || msg.contains("not implemented")
            || msg.contains("unsupported"),
        "error must explain that RDF* evaluation is not implemented: {msg}"
    );
}

// ---------------------------------------------------------------------------
// URS-QEC-S03b — SPARQL XML results serialization
// ---------------------------------------------------------------------------

/// S03-b: The engine must support `application/sparql-results+xml` as a
/// result format.  The serialized output must be well-formed XML containing
/// the standard `<sparql>` root and `<results>` element with correct bindings.
#[tokio::test]
async fn xml_results_serialization_roundtrip() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { <http://ex/alice> <http://ex/name> \"Alice\" }",
        KS,
    )
    .await
    .expect("insert");

    let result = eng
        .execute("SELECT ?s ?name WHERE { ?s <http://ex/name> ?name }", KS)
        .await
        .expect("select");

    // Serialize to XML.
    let xml_bytes = result.to_xml().expect("XML serialization must succeed");
    let xml = String::from_utf8(xml_bytes).expect("XML must be valid UTF-8");

    // Must be well-formed SPARQL Results XML per W3C.
    assert!(
        xml.contains("<sparql") || xml.contains("sparql-results"),
        "XML must contain <sparql> root element: {xml}"
    );
    assert!(
        xml.contains("<results"),
        "XML must contain <results>: {xml}"
    );
    assert!(
        xml.contains("Alice"),
        "XML must include the bound literal: {xml}"
    );
}

/// S03-b: `ResultFormat::from_accept` must recognise
/// `application/sparql-results+xml` and route to XML serialization.
#[test]
fn result_format_accepts_xml_content_type() {
    use ferrosa_sparql::results::ResultFormat;
    let fmt = ResultFormat::from_accept("application/sparql-results+xml");
    assert_eq!(
        fmt,
        ResultFormat::Xml,
        "Accept: application/sparql-results+xml must select Xml format"
    );
    assert_eq!(
        fmt.content_type(),
        "application/sparql-results+xml",
        "Xml format must advertise the correct Content-Type"
    );
}

// ---------------------------------------------------------------------------
// URS-QEC-S04 — ORDER BY on expressions (evaluated per-solution, ASC/DESC)
// ---------------------------------------------------------------------------

/// S04 (headline): `ORDER BY (?a + ?b) DESC` must evaluate the arithmetic
/// expression per solution and sort by the resulting sum, descending — not
/// silently ignore the clause and return rows in arbitrary order.
///
/// Data: three subjects with integer (?a, ?b) pairs whose sums are 5, 9, 7.
/// DESC ordering by (?a + ?b) must yield subjects in sum order 9, 7, 5.
#[tokio::test]
async fn order_by_arithmetic_expression_desc_orders_correctly() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { \
            <http://ex/x> <http://ex/a> 2 ; <http://ex/b> 3 . \
            <http://ex/y> <http://ex/a> 4 ; <http://ex/b> 5 . \
            <http://ex/z> <http://ex/a> 1 ; <http://ex/b> 6 }",
        KS,
    )
    .await
    .expect("insert data");

    let subjects = select_values(
        &eng,
        "SELECT ?s ?a ?b \
         WHERE { ?s <http://ex/a> ?a ; <http://ex/b> ?b } \
         ORDER BY DESC(?a + ?b)",
        "s",
    )
    .await;

    // y: 4+5=9, z: 1+6=7, x: 2+3=5
    assert_eq!(
        subjects,
        vec!["http://ex/y", "http://ex/z", "http://ex/x"],
        "ORDER BY (?a + ?b) DESC must sort by the evaluated sum, descending"
    );
}

/// S04 (function expression, ASC): `ORDER BY STR(?name)` must evaluate the
/// function per solution and sort by its string result ascending.
#[tokio::test]
async fn order_by_str_function_expression_orders_correctly() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { \
            <http://ex/b> <http://ex/name> \"Berta\" . \
            <http://ex/a> <http://ex/name> \"Anna\"  . \
            <http://ex/c> <http://ex/name> \"Carl\" }",
        KS,
    )
    .await
    .expect("insert data");

    let names = select_values(
        &eng,
        "SELECT ?name WHERE { ?s <http://ex/name> ?name } ORDER BY STR(?name)",
        "name",
    )
    .await;

    assert_eq!(
        names,
        vec!["Anna", "Berta", "Carl"],
        "ORDER BY STR(?name) must sort by the function result ascending"
    );
}

/// S04 (positive case): ORDER BY on a plain variable must still work correctly
/// — we must not regress the trivial variable-ordering path.
#[tokio::test]
async fn order_by_variable_still_works_after_fail_loud_change() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { \
            <http://ex/b> <http://ex/name> \"Berta\" . \
            <http://ex/a> <http://ex/name> \"Anna\"  . \
            <http://ex/c> <http://ex/name> \"Carl\" }",
        KS,
    )
    .await
    .expect("insert data");

    let names = select_values(
        &eng,
        "SELECT ?name WHERE { ?s <http://ex/name> ?name } ORDER BY ?name",
        "name",
    )
    .await;

    assert_eq!(
        names,
        vec!["Anna", "Berta", "Carl"],
        "ascending ORDER BY ?name must sort correctly"
    );
}

/// S04 (function expression, DESC): `ORDER BY DESC(STR(?name))` must evaluate
/// the function per solution and sort by its string result descending.
#[tokio::test]
async fn order_by_desc_function_expression_orders_correctly() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { \
            <http://ex/b> <http://ex/name> \"Berta\" . \
            <http://ex/a> <http://ex/name> \"Anna\"  . \
            <http://ex/c> <http://ex/name> \"Carl\" }",
        KS,
    )
    .await
    .expect("insert data");

    let names = select_values(
        &eng,
        "SELECT ?name WHERE { ?s <http://ex/name> ?name } ORDER BY DESC(STR(?name))",
        "name",
    )
    .await;

    assert_eq!(
        names,
        vec!["Carl", "Berta", "Anna"],
        "ORDER BY DESC(STR(?name)) must sort by the function result descending"
    );
}

/// S03-a (object position, URS-QEC-X01): an RDF* quoted triple in OBJECT
/// position (`?s :p << ?a :q ?b >>`) must also fail loud. The planner has a
/// distinct branch for this; without a test it could silently regress to a
/// FullScan that ignores the embedded triple and returns wrong rows.
#[tokio::test]
async fn rdf_star_object_quoted_triple_fails_loud() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    let err = eng
        .execute(
            "SELECT ?s WHERE { \
                ?s <http://ex/states> \
                   << <http://ex/a> <http://ex/link> <http://ex/b> >> }",
            KS,
        )
        .await
        .expect_err(
            "RDF* object-position quoted triple must return Err (fail loud), \
             not a silent scan that drops the embedded triple",
        );

    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("rdf*")
            || msg.contains("rdf-star")
            || msg.contains("quoted")
            || msg.contains("not implemented")
            || msg.contains("unsupported"),
        "error must explain the unimplemented RDF* object triple: {msg}"
    );
}

// ---------------------------------------------------------------------------
// URS-QEC-S03b — XML results for ASK + structural/escaping correctness
//
// Part (b) of S03 names BOTH "SELECT/ASK". ASK→XML was implemented but never
// tested, and the SELECT XML test only string-`contains`-checks the value. The
// W3C SPARQL 1.1 Query Results XML Format mandates a specific element shape and
// well-formedness (escaping). These RED tests pin that contract.
// ---------------------------------------------------------------------------

/// S03-b (ASK): An ASK query serialized to XML must produce the W3C
/// `<boolean>true</boolean>` form under the `<sparql>` root — not a SELECT-style
/// `<results>` body. The `false` case must likewise render `<boolean>false</boolean>`.
#[tokio::test]
async fn ask_query_xml_serialization_boolean_form() {
    use ferrosa_sparql::results::ResultFormat;
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { <http://ex/alice> <http://ex/name> \"Alice\" }",
        KS,
    )
    .await
    .expect("insert");

    // ASK that matches -> true.
    let yes = eng
        .execute("ASK { <http://ex/alice> <http://ex/name> ?n }", KS)
        .await
        .expect("ask true");
    assert!(
        matches!(yes, SparqlResult::Ask(_)),
        "ASK must produce an Ask result"
    );
    let xml = String::from_utf8(
        yes.serialize(ResultFormat::Xml)
            .expect("ASK XML serialization must succeed"),
    )
    .expect("XML must be valid UTF-8");
    assert!(
        xml.contains("<sparql"),
        "ASK XML must carry the <sparql> root: {xml}"
    );
    assert!(
        xml.contains("<boolean>true</boolean>"),
        "matching ASK must serialize <boolean>true</boolean>, not a SELECT body: {xml}"
    );
    assert!(
        !xml.contains("<results"),
        "ASK XML must NOT contain a <results> element: {xml}"
    );

    // ASK that does not match -> false.
    let no = eng
        .execute("ASK { <http://ex/nobody> <http://ex/name> ?n }", KS)
        .await
        .expect("ask false");
    let xml_no = String::from_utf8(
        no.serialize(ResultFormat::Xml)
            .expect("ASK XML serialization must succeed"),
    )
    .expect("XML must be valid UTF-8");
    assert!(
        xml_no.contains("<boolean>false</boolean>"),
        "non-matching ASK must serialize <boolean>false</boolean>: {xml_no}"
    );
}

/// S03-b (SELECT structure): The SELECT XML must use the W3C element shape —
/// each bound variable wrapped in `<binding name="...">` with a typed leaf
/// (`<uri>` for IRIs, `<literal>` for literals) — not just the raw value text.
#[tokio::test]
async fn select_xml_uses_w3c_binding_element_shape() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { <http://ex/alice> <http://ex/name> \"Alice\" }",
        KS,
    )
    .await
    .expect("insert");

    let result = eng
        .execute("SELECT ?s ?name WHERE { ?s <http://ex/name> ?name }", KS)
        .await
        .expect("select");
    let xml = String::from_utf8(result.to_xml().expect("XML serialization")).unwrap();

    // Head must declare the projected variables.
    assert!(
        xml.contains("<variable name=\"s\"") && xml.contains("<variable name=\"name\""),
        "XML <head> must declare each projected <variable>: {xml}"
    );
    // The IRI subject binding must be a <uri> leaf inside a named <binding>.
    assert!(
        xml.contains("<binding name=\"s\"><uri>http://ex/alice</uri></binding>"),
        "subject must serialize as <binding name=\"s\"><uri>…</uri></binding>: {xml}"
    );
    // The literal object binding must be a <literal> leaf inside a named <binding>.
    assert!(
        xml.contains("<binding name=\"name\">") && xml.contains("<literal"),
        "literal binding must use a <literal> leaf inside <binding name=\"name\">: {xml}"
    );
    // Result rows must be wrapped in <result> under <results>.
    assert!(
        xml.contains("<results") && xml.contains("<result>"),
        "rows must be wrapped in <results>/<result>: {xml}"
    );
}

/// S03-b (escaping / well-formedness): A literal value containing XML
/// metacharacters (`<`, `&`, `>`) must be entity-escaped so the output stays
/// well-formed XML. An unescaped `<` would corrupt the document and is also an
/// injection vector — the raw substring must NOT appear, but its escaped form must.
#[tokio::test]
async fn select_xml_escapes_special_characters_in_literals() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    // Literal value carries '<', '&', '>'.
    eng.execute_update(
        "INSERT DATA { <http://ex/a> <http://ex/note> \"a < b & c > d\" }",
        KS,
    )
    .await
    .expect("insert");

    let result = eng
        .execute("SELECT ?note WHERE { ?s <http://ex/note> ?note }", KS)
        .await
        .expect("select");
    let xml = String::from_utf8(result.to_xml().expect("XML serialization")).unwrap();

    // The escaped entities must be present.
    assert!(
        xml.contains("a &lt; b &amp; c &gt; d"),
        "literal metacharacters must be entity-escaped: {xml}"
    );
    // The raw, unescaped literal payload must NOT leak into the document body.
    assert!(
        !xml.contains("a < b & c > d"),
        "raw unescaped '<'/'&'/'>' must not appear in the XML body (well-formedness): {xml}"
    );
}

// ---------------------------------------------------------------------------
// t_fc78d8d5 — FILTER on lang() / langMatches()
// ---------------------------------------------------------------------------

/// `lang()` and `langMatches()` read a literal's language tag.
///
/// Both fell into `eval_function`'s catch-all and evaluated to `Value::Null`, so
/// `FILTER (lang(?l) = "es")` was false for every row and the query returned NOTHING
/// — no error, no rows. `rdfs:label "Alicia"@es` must match; a plain literal and an
/// `@en` literal must not.
///
/// RED as written: the first `assert_eq!` holds only once `F::Lang` returns the tag.
#[tokio::test]
async fn filter_on_lang_matches_language_tagged_literals() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { \
            <http://ex/alicia> <http://www.w3.org/2000/01/rdf-schema#label> \"Alicia\"@es . \
            <http://ex/alice>  <http://www.w3.org/2000/01/rdf-schema#label> \"Alice\"@en . \
            <http://ex/plain>  <http://www.w3.org/2000/01/rdf-schema#label> \"Plain\" }",
        KS,
    )
    .await
    .expect("seed labelled literals");

    let mut spanish = select_values(
        &eng,
        "SELECT ?s WHERE { ?s <http://www.w3.org/2000/01/rdf-schema#label> ?l \
         FILTER (lang(?l) = \"es\") }",
        "s",
    )
    .await;
    spanish.sort();
    assert_eq!(
        spanish,
        vec!["http://ex/alicia".to_string()],
        "only the @es literal matches lang() = \"es\""
    );

    // langMatches with a primary subtag also matches a regional tag.
    let mut english = select_values(
        &eng,
        "SELECT ?s WHERE { ?s <http://www.w3.org/2000/01/rdf-schema#label> ?l \
         FILTER (langMatches(lang(?l), \"en\")) }",
        "s",
    )
    .await;
    english.sort();
    assert_eq!(
        english,
        vec!["http://ex/alice".to_string()],
        "langMatches(lang(@en), en) selects the @en literal"
    );

    // A plain literal has the empty language tag, so `*` does not match it.
    let starred = select_values(
        &eng,
        "SELECT ?s WHERE { ?s <http://www.w3.org/2000/01/rdf-schema#label> ?l \
         FILTER (langMatches(lang(?l), \"*\")) }",
        "s",
    )
    .await;
    assert_eq!(
        starred.len(),
        2,
        "langMatches(lang(*)) matches every TAGGED literal and none untagged, got {starred:?}"
    );
}

// ---------------------------------------------------------------------------
// t_ccf9070b — FILTER (?x IN (...))
// ---------------------------------------------------------------------------

/// `FILTER (?p IN (a, b, c))` selects the terms it lists, inside a `GRAPH`.
///
/// `Expression::In` had no arm and evaluated to `Value::Null`, so the filter matched
/// nothing and the query returned no rows — silently, after the coverage updates.
///
/// RED as written: the first `assert_eq!` holds only once `In` is evaluated.
#[tokio::test]
async fn filter_in_selects_the_listed_terms() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    eng.execute_update(
        "INSERT DATA { \
            <http://ex/ann>  <http://ex/pred> <http://ex/adult> . \
            <http://ex/ann>  <http://ex/pred> <http://ex/other> . \
            <http://ex/ann>  <http://ex/pred> <http://ex/likes> }",
        KS,
    )
    .await
    .expect("seed predicates");

    let mut listed = select_values(
        &eng,
        "SELECT ?o WHERE { <http://ex/ann> <http://ex/pred> ?o \
         FILTER (?o IN (<http://ex/adult>, <http://ex/likes>)) }",
        "o",
    )
    .await;
    listed.sort();
    assert_eq!(
        listed,
        vec!["http://ex/adult".to_string(), "http://ex/likes".to_string()],
        "IN selects exactly the listed terms"
    );

    // The complement: a term not in the list is not selected.
    let mut not_listed = select_values(
        &eng,
        "SELECT ?o WHERE { <http://ex/ann> <http://ex/pred> ?o \
         FILTER (?o IN (<http://ex/adult>)) }",
        "o",
    )
    .await;
    not_listed.sort();
    assert_eq!(
        not_listed,
        vec!["http://ex/adult".to_string()],
        "IN selects only what it lists"
    );
}

// ---------------------------------------------------------------------------
// t_f893ca03 — a sequence path from a bound subject
// ---------------------------------------------------------------------------

/// `ex:alice ex:knows/ex:knows/foaf:name ?n` walks from the BOUND subject.
///
/// A sequence path is `a / b`: follow `a`, then `b` from each intermediate node. The
/// pattern has a bound start (`ex:alice`), so the walk begins there and only the
/// reachable terminal nodes come back. Ferrosa had no `Sequence` arm at all — the
/// path matched the catch-all and failed, and the coverage run recorded it as
/// "many rows" — so the bound subject was never applied.
///
/// RED as written: the query does not yield the one reachable name.
#[tokio::test]
async fn a_sequence_path_walks_from_the_bound_subject() {
    let (storage, wp, _dir) = setup();
    let eng = engine(storage, wp);

    // alice --knows--> bob --knows--> carol --name--> "Carol"
    // and an unrelated erin --name--> "Erin", reachable from nobody.
    eng.execute_update(
        "INSERT DATA { \
            <http://ex/alice> <http://ex/knows> <http://ex/bob> . \
            <http://ex/bob>   <http://ex/knows> <http://ex/carol> . \
            <http://ex/carol> <http://ex/name>  \"Carol\" . \
            <http://ex/erin>  <http://ex/name>  \"Erin\" }",
        KS,
    )
    .await
    .expect("seed the knows chain");

    let names = select_values(
        &eng,
        "SELECT ?n WHERE { <http://ex/alice> <http://ex/knows>/<http://ex/knows>/<http://ex/name> ?n }",
        "n",
    )
    .await;
    assert_eq!(
        names,
        vec!["Carol".to_string()],
        "a sequence path from the bound subject reaches only what is two knows away"
    );
}
