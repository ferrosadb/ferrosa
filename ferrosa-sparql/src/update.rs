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

//! SPARQL UPDATE operations.
//!
//! Implements the ground-data ops (`INSERT DATA`, `DELETE DATA`) and the
//! pattern-based ops (`DELETE WHERE`, `DELETE/INSERT … WHERE`, `CLEAR`, `DROP`)
//! over the `rdf_triples_v2` store (URS-QEC-D04). Pattern ops plan their WHERE
//! clause through the SELECT executor to bind solutions, then tombstone each
//! resulting ground triple via the same coordinated write path as
//! `DELETE DATA`. Genuinely unimplemented ops fail loud (URS-QEC-X01).
//! Correctness: legacy RDF identity tests and COUNT/JSON/protocol regressions.
//! Last revised: 2026-11-16
//! Last changed: Stream WHERE solutions into spilled update staging; drop the row bound.

use std::collections::HashMap;
use std::sync::Arc;

use ferrosa_cluster::write_path::WritePath;
use spargebra::algebra::GraphTarget;
use spargebra::term::{
    GroundQuad, GroundQuadPattern, GroundTermPattern, NamedNodePattern, Quad, QuadPattern,
    TermPattern,
};

use ferrosa_common::CellValue;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::column_layout::PlannedRow;
use ferrosa_storage::engine::StorageEngine;

use crate::error::SparqlError;
use crate::executor::ExecutionContext;
use crate::results::Binding;
use crate::triple_store;

/// Result of an UPDATE operation.
#[derive(Debug)]
pub struct UpdateResult {
    pub triples_inserted: usize,
    pub triples_deleted: usize,
}

/// Execute a SPARQL UPDATE statement.
///
/// `write_path` is required for the pattern-based ops, which evaluate their
/// WHERE clause through the SELECT executor and coordinates every mutation.
/// `storage` is used only for dataset compatibility validation.
pub async fn execute_update(
    update_str: &str,
    keyspace: &str,
    storage: &Arc<StorageEngine>,
    write_path: &Arc<WritePath>,
    cx: &ExecutionContext,
) -> Result<UpdateResult, SparqlError> {
    triple_store::refuse_legacy(storage, keyspace)?;
    // The parser recurses per nesting level without a limit.
    crate::nesting::check_nesting(update_str)?;
    let update = spargebra::SparqlParser::new()
        .parse_update(update_str)
        .map_err(|e| SparqlError::Parse(format!("{e}")))?;

    // SPARQL 1.1 update atomicity (URS-QEC-X01): an update request that errors
    // must NOT have partially mutated the store. The executor below applies
    // operations sequentially with no rollback, so we MUST reject the whole
    // request up-front if ANY operation is unaddressable in this
    // single-graph-per-keyspace engine. Without this, a desugared
    // `COPY/MOVE <g> TO DEFAULT` would run its leading `Drop(DEFAULT)` and wipe
    // the default graph before the later unaddressable named-graph read fails.
    validate_update(&update)?;

    let mut total_inserted = 0usize;
    let mut total_deleted = 0usize;

    for op in &update.operations {
        match op {
            spargebra::GraphUpdateOperation::InsertData { data } => {
                for quad in data {
                    insert_quad(quad, keyspace, write_path).await?;
                    total_inserted += 1;
                }
            }
            spargebra::GraphUpdateOperation::DeleteData { data } => {
                for quad in data {
                    delete_ground_quad(quad, keyspace, write_path).await?;
                    total_deleted += 1;
                }
            }
            spargebra::GraphUpdateOperation::DeleteInsert {
                delete,
                insert,
                using,
                pattern,
            } => {
                let (d, i) = exec_delete_insert(
                    delete,
                    insert,
                    pattern,
                    keyspace,
                    using.as_ref(),
                    write_path,
                    cx,
                )
                .await?;
                total_deleted += d;
                total_inserted += i;
            }
            spargebra::GraphUpdateOperation::Clear { graph, .. }
            | spargebra::GraphUpdateOperation::Drop { graph, .. } => {
                total_deleted += exec_clear(graph, keyspace, storage, write_path).await?;
            }
            spargebra::GraphUpdateOperation::Load { .. } => {
                // URS-QEC-X01: LOAD fetches and parses an external RDF document.
                // This engine has no HTTP fetch + RDF-document parser pipeline,
                // so it cannot honor LOAD. Fail loud rather than silently
                // succeed with zero triples.
                return Err(SparqlError::Plan(
                    "SPARQL LOAD is not implemented: this endpoint has no RDF \
                     document fetch/parse pipeline"
                        .into(),
                ));
            }
            spargebra::GraphUpdateOperation::Create { .. } => {
                // CREATE GRAPH is a success no-op in the single-graph-per-keyspace
                // model: graphs are implicit (materialized by the partition-key
                // graph component on first insert), so the named graph "exists"
                // after this call with nothing to allocate. Per SPARQL 1.1,
                // CREATE on a fresh graph succeeds; we cannot cheaply detect
                // pre-existence, so (with or without SILENT) we report success.
            }
        }
    }

    Ok(UpdateResult {
        triples_inserted: total_inserted,
        triples_deleted: total_deleted,
    })
}

/// Validate EVERY operation of a parsed update before any of them runs, so an
/// update request that contains an unaddressable operation fails loud with zero
/// mutations (SPARQL 1.1 atomicity / URS-QEC-X01).
///
/// This is the single chokepoint that makes the spargebra `COPY/MOVE/ADD`
/// desugaring safe: those rewrite into a leading `Drop` plus a `DeleteInsert`
/// that reads one graph and writes another. By rejecting the whole request here
/// — before the destructive `Drop` executes — we guarantee no partial side
/// effects.
fn validate_update(update: &spargebra::Update) -> Result<(), SparqlError> {
    for op in &update.operations {
        match op {
            spargebra::GraphUpdateOperation::InsertData { data } => {
                for quad in data {
                    let (value, kind, dt, lang) = term_to_rdf(&quad.object)?;
                    let term = triple_store::canonical_term(
                        &kind,
                        &value,
                        dt.as_deref(),
                        lang.as_deref(),
                    )?;
                    validate_key(
                        &graph_name_str(&quad.graph_name),
                        &named_node_or_var_str(&quad.subject)?,
                        quad.predicate.as_str(),
                        &term,
                    )?;
                }
            }
            spargebra::GraphUpdateOperation::DeleteData { data } => {
                for quad in data {
                    let triple = ground_quad_triple(quad)?;
                    validate_key(
                        &graph_name_str(&quad.graph_name),
                        &triple.subject,
                        &triple.predicate,
                        &triple.object,
                    )?;
                }
            }
            spargebra::GraphUpdateOperation::DeleteInsert {
                delete,
                insert,
                pattern,
                using,
            } => {
                // Every DELETE/INSERT template and the WHERE read must denote
                // ONE graph. A request that reads one graph and writes another
                // is the COPY/MOVE/ADD desugaring, which this engine does not
                // honor — reject it up front, before any (possibly destructive)
                // op runs, so the request is atomic.
                let target = resolve_delete_insert_graph(insert, delete, pattern, using.as_ref())?;
                // Validate constants even in templates whose variables are unbound.
                let empty = HashMap::new();
                for tmpl in insert {
                    let (kind, dt, lang) = object_metadata(&tmpl.object, &empty);
                    let term = triple_store::canonical_term(
                        &kind,
                        &resolve_term(&tmpl.object, &empty).unwrap_or_default(),
                        dt.as_deref(),
                        lang.as_deref(),
                    )?;
                    validate_key(
                        target.storage_graph(),
                        &resolve_term(&tmpl.subject, &empty).unwrap_or_default(),
                        &resolve_predicate(&tmpl.predicate, &empty).unwrap_or_default(),
                        &term,
                    )?;
                }
                for tmpl in delete {
                    let term = resolve_ground_object(&tmpl.object, &empty)
                        .unwrap_or(Binding::uri(String::new()));
                    validate_key(
                        target.storage_graph(),
                        &resolve_ground_term(&tmpl.subject, &empty).unwrap_or_default(),
                        &resolve_predicate(&tmpl.predicate, &empty).unwrap_or_default(),
                        &term,
                    )?;
                }
            }
            spargebra::GraphUpdateOperation::Clear { graph, silent }
            | spargebra::GraphUpdateOperation::Drop { graph, silent } => {
                check_graph_target(graph, *silent)?;
            }
            spargebra::GraphUpdateOperation::Load { .. } => {
                return Err(SparqlError::Plan(
                    "SPARQL LOAD is not implemented: this endpoint has no RDF \
                     document fetch/parse pipeline"
                        .into(),
                ));
            }
            spargebra::GraphUpdateOperation::Create { .. } => {
                // CREATE is a success no-op (graphs are implicit); nothing to
                // validate. See the execution loop for the rationale.
            }
        }
    }
    Ok(())
}

/// Validate a `CLEAR`/`DROP` target for the atomicity check.
///
/// Every `CLEAR`/`DROP` this validator sees is non-destructive to *other*
/// data, so none can violate atomicity and this always passes. It exists so the
/// up-front pass is exhaustive over operation kinds. (`exec_clear` still treats
/// a named `CLEAR`/`DROP` target as an empty no-op; see its note.)
fn check_graph_target(_target: &GraphTarget, _silent: bool) -> Result<(), SparqlError> {
    Ok(())
}

/// The graph a `DELETE … INSERT … WHERE` request reads and writes.
///
/// A request is honored only when every DELETE template, every INSERT template,
/// and the WHERE read denote the SAME graph. That is what separates a
/// `DELETE WHERE { GRAPH <g> { … } }` (delete and read `<g>`) from the
/// `COPY`/`MOVE`/`ADD` desugaring, which reads one graph and writes another.
#[derive(Debug, Clone, PartialEq, Eq)]
enum GraphDenotation {
    Default,
    Named(String),
}

impl GraphDenotation {
    /// The graph component the storage key uses for this graph.
    fn storage_graph(&self) -> &str {
        match self {
            Self::Default => "default",
            Self::Named(n) => n.as_str(),
        }
    }
}

/// Resolve the single graph a `DELETE … INSERT … WHERE` request operates on, or
/// fail loud if it mixes graphs (the COPY/MOVE/ADD desugaring).
///
/// Returning the resolved graph is what lets the executor read, delete, and
/// insert against the SAME graph, so a named-graph `DELETE WHERE` is exact.
fn resolve_delete_insert_graph(
    insert: &[QuadPattern],
    delete: &[GroundQuadPattern],
    pattern: &spargebra::algebra::GraphPattern,
    using: Option<&spargebra::algebra::QueryDataset>,
) -> Result<GraphDenotation, SparqlError> {
    let mut target: Option<GraphDenotation> = None;
    for tmpl in delete {
        let d = graph_denotation_pattern(&tmpl.graph_name, "DELETE")?;
        note_graph(&mut target, d)?;
    }
    for tmpl in insert {
        let d = graph_denotation_pattern(&tmpl.graph_name, "INSERT")?;
        note_graph(&mut target, d)?;
    }
    let mut where_graphs = Vec::new();
    collect_where_graphs(pattern, &mut where_graphs)?;
    if let Some(dataset) = using {
        // spargebra lowers WITH into a single default dataset and named templates.
        if dataset.default.len() != 1 || dataset.named.is_some() {
            return Err(SparqlError::Plan(
                "explicit USING datasets are unsupported".into(),
            ));
        }
        where_graphs.push(GraphDenotation::Named(
            dataset.default[0].as_str().to_owned(),
        ));
    }
    if where_graphs.is_empty() {
        // A WHERE clause with no `GRAPH` block reads the default graph.
        where_graphs.push(GraphDenotation::Default);
    }
    for d in where_graphs {
        note_graph(&mut target, d)?;
    }
    Ok(target.unwrap_or(GraphDenotation::Default))
}

/// Fold `d` into the request's single target graph, or fail loud on a mix.
fn note_graph(target: &mut Option<GraphDenotation>, d: GraphDenotation) -> Result<(), SparqlError> {
    match target {
        None => {
            *target = Some(d);
            Ok(())
        }
        Some(existing) if *existing == d => Ok(()),
        Some(existing) => Err(SparqlError::Plan(format!(
            "cross-graph SPARQL UPDATE is not supported: this endpoint reads and writes one \
             graph per request, but this request mixes {} and {} (the ADD/MOVE/COPY \
             desugaring). Split it into same-graph operations.",
            describe_graph(existing),
            describe_graph(&d),
        ))),
    }
}

fn describe_graph(g: &GraphDenotation) -> String {
    match g {
        GraphDenotation::Default => "the default graph".to_string(),
        GraphDenotation::Named(n) => format!("named graph <{n}>"),
    }
}

/// The graph a DELETE/INSERT template targets.
fn graph_denotation_pattern(
    graph: &spargebra::term::GraphNamePattern,
    op: &str,
) -> Result<GraphDenotation, SparqlError> {
    match graph {
        spargebra::term::GraphNamePattern::DefaultGraph => Ok(GraphDenotation::Default),
        spargebra::term::GraphNamePattern::NamedNode(n) => {
            Ok(GraphDenotation::Named(n.as_str().to_string()))
        }
        spargebra::term::GraphNamePattern::Variable(v) => Err(SparqlError::Plan(format!(
            "{op} into a variable-bound graph (?{}) is not supported: name the graph with an IRI",
            v.as_str()
        ))),
    }
}

/// Collect the graphs a WHERE clause reads. A `GRAPH <iri>` block contributes
/// its IRI; a variable graph fails loud. An empty result means the WHERE reads
/// the default graph.
fn collect_where_graphs(
    pattern: &spargebra::algebra::GraphPattern,
    out: &mut Vec<GraphDenotation>,
) -> Result<(), SparqlError> {
    use spargebra::algebra::GraphPattern as G;
    match pattern {
        G::Graph { name, inner } => {
            match name {
                NamedNodePattern::NamedNode(n) => {
                    out.push(GraphDenotation::Named(n.as_str().to_string()));
                }
                NamedNodePattern::Variable(v) => {
                    return Err(SparqlError::Plan(format!(
                        "GRAPH ?{} (variable-bound graph read) is not supported: name the \
                         graph with an IRI",
                        v.as_str()
                    )));
                }
            }
            collect_where_graphs(inner, out)
        }
        G::Bgp { .. } | G::Path { .. } | G::Values { .. } => Ok(()),
        G::Join { left, right } | G::Union { left, right } | G::Minus { left, right } => {
            collect_where_graphs(left, out)?;
            collect_where_graphs(right, out)
        }
        G::LeftJoin { left, right, .. } => {
            collect_where_graphs(left, out)?;
            collect_where_graphs(right, out)
        }
        G::Filter { inner, .. }
        | G::Extend { inner, .. }
        | G::OrderBy { inner, .. }
        | G::Project { inner, .. }
        | G::Distinct { inner }
        | G::Reduced { inner }
        | G::Slice { inner, .. }
        | G::Group { inner, .. }
        | G::Service { inner, .. } => collect_where_graphs(inner, out),
    }
}

/// Execute `DELETE … INSERT … WHERE` (covers `DELETE WHERE`, where `insert` is
/// empty and `pattern` is the delete BGP). Returns `(deleted, inserted)`.
///
/// Per SPARQL 1.1, the WHERE pattern is evaluated first to bind all solutions,
/// then deletes are applied, then inserts. Each delete template is instantiated
/// per solution into a ground triple and tombstoned via the shared
/// `delete_ground_triple` path; each insert template is instantiated and
/// written via `write_triple`.
async fn exec_delete_insert(
    delete: &[GroundQuadPattern],
    insert: &[QuadPattern],
    pattern: &spargebra::algebra::GraphPattern,
    keyspace: &str,
    using: Option<&spargebra::algebra::QueryDataset>,
    write_path: &Arc<WritePath>,
    cx: &ExecutionContext,
) -> Result<(usize, usize), SparqlError> {
    // Resolve the single graph this request reads and writes (already validated,
    // re-derived here so the executor keys its read, its deletes, and its
    // inserts against the SAME graph).
    let target = resolve_delete_insert_graph(insert, delete, pattern, using)?;
    let target_graph = target.storage_graph();

    // Same split as the read path: the keyspace names the table, the graph names
    // the partition. The scope is ISOLATED so the WHERE scan reads only the
    // target graph's partitions — `DELETE WHERE { GRAPH <g> { ?s ?p ?o } }` must
    // tombstone `<g>`'s triples and no other graph's, and an un-claused
    // `DELETE WHERE { ?s ?p ?o }` must clear the default graph only.
    let scope = crate::planner::TripleScope::isolated(keyspace, target_graph);
    let plan = crate::planner::plan_where(pattern, &scope)?;
    // SPARQL 1.1: the WHERE pattern is evaluated completely, and every
    // instantiated triple validated, before the first mutation. The solutions
    // stream; what they instantiate is staged in spilling bags, so a large
    // pattern-delete holds a bounded working set rather than every solution.
    use futures::TryStreamExt;
    let solutions =
        crate::executor::where_solutions(Arc::new(plan), Arc::clone(write_path), cx.clone());
    let mut deletes = cx.bag::<GroundTriple>("sparql-update-deletes");
    let mut inserts = cx.bag::<InsertTriple>("sparql-update-inserts");
    let mut deleted = 0usize;
    let mut inserted = 0usize;
    solutions
        .try_for_each(|solution| {
            let staged =
                stage_solution(&solution, delete, insert, target_graph).and_then(|(d, i)| {
                    deleted += d.len();
                    inserted += i.len();
                    d.into_iter().try_for_each(|t| deletes.push(t))?;
                    i.into_iter().try_for_each(|t| inserts.push(t))
                });
            std::future::ready(staged)
        })
        .await?;

    for triple in deletes.drain()? {
        delete_ground_triple(keyspace, target_graph, &triple?, write_path).await?;
    }
    for triple in inserts.drain()? {
        let triple = triple?;
        write_triple(
            keyspace,
            target_graph,
            &triple.subject,
            &triple.predicate,
            &triple.object,
            &triple.obj_type,
            &triple.datatype,
            &triple.language,
            write_path,
        )
        .await?;
    }

    Ok((deleted, inserted))
}

/// Execute `CLEAR`/`DROP` over the target graph: enumerate every triple in the
/// graph (full scan via the SELECT executor) and tombstone it. Returns the
/// number of triples deleted.
async fn exec_clear(
    target: &GraphTarget,
    keyspace: &str,
    _storage: &Arc<StorageEngine>,
    write_path: &Arc<WritePath>,
) -> Result<usize, SparqlError> {
    use futures::StreamExt;
    let table = triple_store::triples_table_id(keyspace);
    // Validate a complete first pass before issuing deletes, retaining no table
    // of triples. Like the existing update path, this is not a multi-statement
    // transaction: concurrent writers and storage failures require coordination.
    let mut deleted = 0usize;
    for apply in [false, true] {
        let mut partitions = write_path.range_read_stream_all(&table, 0).await?;
        while let Some(partition) = partitions.next().await {
            let partition = partition?;
            let (graph, subject) = triple_store::decode_partition(partition.key.key.as_bytes())?;
            let selected = match target {
                GraphTarget::NamedNode(n) => graph == n.as_str(),
                GraphTarget::DefaultGraph => graph == "default",
                GraphTarget::NamedGraphs => graph != "default",
                GraphTarget::AllGraphs => true,
            };
            if !selected {
                continue;
            }
            for row in &partition.rows {
                if let Some((predicate, object)) = triple_store::decode_v2_row(row)? {
                    validate_key(&graph, &subject, &predicate, &object)?;
                    if apply {
                        delete_ground_triple(
                            keyspace,
                            &graph,
                            &GroundTriple {
                                subject: subject.clone(),
                                predicate,
                                object,
                            },
                            write_path,
                        )
                        .await?;
                        deleted += 1;
                    }
                }
            }
        }
    }
    Ok(deleted)
}

/// Validate one WHERE solution against the templates and instantiate them.
///
/// Validates only terms actually referenced by a write template. RDF 1.2
/// results are valid in SELECT but not in the v2 codec.
fn stage_solution(
    solution: &HashMap<String, Binding>,
    delete: &[GroundQuadPattern],
    insert: &[QuadPattern],
    target_graph: &str,
) -> Result<(Vec<GroundTriple>, Vec<InsertTriple>), SparqlError> {
    for template in insert {
        match &template.object {
            TermPattern::Variable(v) => {
                if let Some(term) = solution.get(v.as_str()) {
                    term.storage_parts()?;
                }
            }
            TermPattern::Literal(l) => {
                Binding::from_literal(l).storage_parts()?;
            }
            TermPattern::Triple(_) => {
                return Err(SparqlError::Plan(
                    "stored RDF 1.2 triple terms are not implemented".into(),
                ))
            }
            _ => {}
        }
    }
    let deletes: Vec<_> = delete
        .iter()
        .filter_map(|tmpl| instantiate_ground_delete(tmpl, solution))
        .collect();
    let inserts: Vec<_> = insert
        .iter()
        .filter_map(|tmpl| instantiate_insert(tmpl, solution))
        .collect();
    for t in &deletes {
        validate_key(target_graph, &t.subject, &t.predicate, &t.object)?;
    }
    for t in &inserts {
        let term = triple_store::canonical_term(
            &t.obj_type,
            &t.object,
            t.datatype.as_deref(),
            t.language.as_deref(),
        )?;
        validate_key(target_graph, &t.subject, &t.predicate, &term)?;
    }
    Ok((deletes, inserts))
}

/// A ground triple to tombstone. The graph it lives in is supplied by the
/// caller (the request's resolved target graph).
struct GroundTriple {
    subject: String,
    predicate: String,
    object: Binding,
}

impl serde::Serialize for GroundTriple {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (
            &self.subject,
            &self.predicate,
            crate::spill::TermRef::from(&self.object),
        )
            .serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for GroundTriple {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (subject, predicate, object): (String, String, crate::spill::Term) =
            serde::Deserialize::deserialize(deserializer)?;
        Ok(Self {
            subject,
            predicate,
            object: object.into_binding(),
        })
    }
}

impl ferrosa_storage::external_sort::SpillRow for GroundTriple {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.subject.capacity()
            + self.predicate.capacity()
            + crate::spill::binding_heap_bytes(&self.object)
    }
}

/// A ground triple to insert, carrying object typing metadata.
#[derive(serde::Serialize, serde::Deserialize)]
struct InsertTriple {
    subject: String,
    predicate: String,
    object: String,
    obj_type: String,
    datatype: Option<String>,
    language: Option<String>,
}

impl ferrosa_storage::external_sort::SpillRow for InsertTriple {
    fn retained_bytes(&self) -> usize {
        let opt = |s: &Option<String>| s.as_ref().map_or(0, String::capacity);
        std::mem::size_of::<Self>()
            + self.subject.capacity()
            + self.predicate.capacity()
            + self.object.capacity()
            + self.obj_type.capacity()
            + opt(&self.datatype)
            + opt(&self.language)
    }
}

/// Resolve a `TermPattern` (subject/object position) against a solution into a
/// concrete string value, or `None` if a variable is unbound.
fn resolve_term(term: &TermPattern, sol: &HashMap<String, Binding>) -> Option<String> {
    match term {
        TermPattern::NamedNode(n) => Some(n.as_str().to_string()),
        TermPattern::Literal(l) => Some(l.value().to_string()),
        TermPattern::BlankNode(b) => Some(format!("_:{}", b.as_str())),
        TermPattern::Variable(v) => sol
            .get(v.as_str())
            .and_then(Binding::scalar_value)
            .map(str::to_owned),
        TermPattern::Triple(_) => None,
    }
}

/// Resolve a ground (no blank nodes) term pattern against a solution.
fn resolve_ground_term(term: &GroundTermPattern, sol: &HashMap<String, Binding>) -> Option<String> {
    match term {
        GroundTermPattern::NamedNode(n) => Some(n.as_str().to_string()),
        GroundTermPattern::Literal(l) => Some(l.value().to_string()),
        GroundTermPattern::Variable(v) => sol
            .get(v.as_str())
            .and_then(Binding::scalar_value)
            .map(str::to_owned),
        GroundTermPattern::Triple(_) => None,
    }
}

/// Preserve the complete term when substituting a DELETE object variable.
fn resolve_ground_object(
    term: &GroundTermPattern,
    sol: &HashMap<String, Binding>,
) -> Option<Binding> {
    match term {
        GroundTermPattern::NamedNode(n) => Some(Binding::uri(n.as_str())),
        GroundTermPattern::Literal(l) => Some(Binding::from_literal(l)),
        GroundTermPattern::Variable(v) => sol.get(v.as_str()).cloned(),
        GroundTermPattern::Triple(_) => None,
    }
}

/// Resolve a predicate pattern (named node or variable) against a solution.
fn resolve_predicate(pred: &NamedNodePattern, sol: &HashMap<String, Binding>) -> Option<String> {
    match pred {
        NamedNodePattern::NamedNode(n) => Some(n.as_str().to_string()),
        NamedNodePattern::Variable(v) => sol
            .get(v.as_str())
            .and_then(Binding::scalar_value)
            .map(str::to_owned),
    }
}

/// Instantiate a delete template against a solution into a ground triple.
/// Returns `None` (skipped, not an error) if any variable is unbound.
fn instantiate_ground_delete(
    tmpl: &GroundQuadPattern,
    sol: &HashMap<String, Binding>,
) -> Option<GroundTriple> {
    let subject = resolve_ground_term(&tmpl.subject, sol)?;
    let predicate = resolve_predicate(&tmpl.predicate, sol)?;
    let object = resolve_ground_object(&tmpl.object, sol)?;
    Some(GroundTriple {
        subject,
        predicate,
        object,
    })
}

/// Instantiate an insert template against a solution. Object typing follows the
/// template term (or the bound variable's type when the term is a variable).
fn instantiate_insert(tmpl: &QuadPattern, sol: &HashMap<String, Binding>) -> Option<InsertTriple> {
    let subject = resolve_term(&tmpl.subject, sol)?;
    let predicate = resolve_predicate(&tmpl.predicate, sol)?;
    let object = resolve_term(&tmpl.object, sol)?;
    let (obj_type, datatype, language) = object_metadata(&tmpl.object, sol);
    Some(InsertTriple {
        subject,
        predicate,
        object,
        obj_type,
        datatype,
        language,
    })
}

/// Determine `(object_type, datatype, language)` for an insert object term.
fn object_metadata(
    term: &TermPattern,
    sol: &HashMap<String, Binding>,
) -> (String, Option<String>, Option<String>) {
    match term {
        TermPattern::NamedNode(_) => ("uri".into(), None, None),
        TermPattern::BlankNode(_) => ("bnode".into(), None, None),
        TermPattern::Literal(l) => {
            let lang = l.language().map(|s| s.to_string());
            let dt = Some(l.datatype().as_str().to_string());
            ("literal".into(), dt, lang)
        }
        TermPattern::Variable(v) => match sol.get(v.as_str()) {
            Some(b) => (
                b.kind().to_owned(),
                b.datatype().map(str::to_owned),
                b.lang().map(str::to_owned),
            ),
            None => ("literal".into(), None, None),
        },
        TermPattern::Triple(_) => ("triple".into(), None, None),
    }
}

/// Tombstone a ground triple in `graph` (a `rdf_triples` partition component of
/// `keyspace`) via the shared coordinated write path (same path
/// `DELETE DATA` uses).
async fn delete_ground_triple(
    keyspace: &str,
    graph: &str,
    triple: &GroundTriple,
    write_path: &Arc<WritePath>,
) -> Result<(), SparqlError> {
    tombstone_triple(
        keyspace,
        graph,
        &triple.subject,
        &triple.predicate,
        &triple.object,
        write_path,
    )
    .await
}

/// Insert a single RDF quad into storage.
async fn insert_quad(
    quad: &Quad,
    keyspace: &str,
    write_path: &Arc<WritePath>,
) -> Result<(), SparqlError> {
    let graph = graph_name_str(&quad.graph_name);
    let subject = named_node_or_var_str(&quad.subject)?;
    let predicate = quad.predicate.as_str().to_string();
    let (object, obj_type, datatype, language) = term_to_rdf(&quad.object)?;

    write_triple(
        keyspace, &graph, &subject, &predicate, &object, &obj_type, &datatype, &language,
        write_path,
    )
    .await
}

/// Delete a single ground quad from storage by writing a tombstone row.
async fn delete_ground_quad(
    quad: &GroundQuad,
    keyspace: &str,
    write_path: &Arc<WritePath>,
) -> Result<(), SparqlError> {
    let triple = ground_quad_triple(quad)?;
    delete_ground_triple(
        keyspace,
        &graph_name_str(&quad.graph_name),
        &triple,
        write_path,
    )
    .await
}

fn ground_quad_triple(quad: &GroundQuad) -> Result<GroundTriple, SparqlError> {
    let object = match &quad.object {
        spargebra::term::GroundTerm::NamedNode(n) => {
            triple_store::canonical_term("uri", n.as_str(), None, None)?
        }
        spargebra::term::GroundTerm::Literal(l) => triple_store::canonical_term(
            "literal",
            l.value(),
            Some(l.datatype().as_str()),
            l.language(),
        )?,
        spargebra::term::GroundTerm::Triple(_) => {
            return Err(SparqlError::Plan(
                "quoted triple identity is not supported".into(),
            ));
        }
    };
    Ok(GroundTriple {
        subject: quad.subject.as_str().into(),
        predicate: quad.predicate.as_str().into(),
        object,
    })
}

fn validate_key(
    graph: &str,
    subject: &str,
    predicate: &str,
    term: &Binding,
) -> Result<(), SparqlError> {
    triple_store::checked_partition_key(graph, subject)?;
    triple_store::encode_clustering(predicate, term)?;
    Ok(())
}

/// Shared low-level tombstone primitive: write a deletion-marker row for the
/// triple `(graph, subject, predicate, object)` in `keyspace.rdf_triples_v2`.
///
/// This is the ONE path every SPARQL delete (`DELETE DATA`, `DELETE WHERE`,
/// `DELETE/INSERT … WHERE`, `CLEAR`, `DROP`) funnels through, so the tombstone
/// encoding cannot drift across ops (URS-QEC-D07/X02).
async fn tombstone_triple(
    keyspace: &str,
    graph: &str,
    subject: &str,
    predicate: &str,
    object: &Binding,
    write_path: &Arc<WritePath>,
) -> Result<(), SparqlError> {
    let table_id = triple_store::triples_table_id(keyspace);
    let key = triple_store::checked_partition_key(graph, subject)?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let timestamp = now.as_micros() as i64;

    // Build clustering key matching the triple to delete.
    let clustering = triple_store::encode_clustering(predicate, object)?;

    // Write a pure row tombstone (deletion marker). The primary-key liveness
    // MUST be NONE — a LIVE liveness would resurrect the row as an empty live
    // row and the delete would be invisible to the read path (URS-QEC-D05).
    let row = Row {
        clustering,
        cells: vec![],
        deletion: DeletionTime {
            marked_for_delete_at: timestamp,
            local_deletion_time: now.as_secs() as u32,
        },
        primary_key_liveness: LivenessInfo::NONE,
    };

    write_row(write_path, &table_id, &key, row, timestamp).await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn write_triple(
    keyspace: &str,
    graph: &str,
    subject: &str,
    predicate: &str,
    object: &str,
    obj_type: &str,
    datatype: &Option<String>,
    language: &Option<String>,
    write_path: &Arc<WritePath>,
) -> Result<(), SparqlError> {
    let term =
        triple_store::canonical_term(obj_type, object, datatype.as_deref(), language.as_deref())?;
    let datatype = term.datatype();
    let language = term.lang();
    let table_id = triple_store::triples_table_id(keyspace);
    let key = triple_store::checked_partition_key(graph, subject)?;
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64;

    let clustering = triple_store::encode_clustering(predicate, &term)?;

    let mut cells = Vec::new();
    cells.push((
        triple_store::COL_OBJECT_TYPE,
        CellValue::live(obj_type.as_bytes().to_vec(), timestamp),
    ));
    if let Some(dt) = datatype {
        cells.push((
            triple_store::COL_DATATYPE,
            CellValue::live(dt.as_bytes().to_vec(), timestamp),
        ));
    }
    if let Some(lang) = language {
        cells.push((
            triple_store::COL_LANGUAGE,
            CellValue::live(lang.as_bytes().to_vec(), timestamp),
        ));
    }

    cells.sort_by_key(|(ordinal, _)| *ordinal);
    let row = Row {
        clustering,
        cells,
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
    };

    write_row(write_path, &table_id, &key, row, timestamp).await?;
    Ok(())
}

/// Use the deployment coordinator's established defaults in cluster mode and
/// RF2 QUORUM in pair mode, including the singleton archive barrier.
async fn write_row(
    path: &WritePath,
    table: &ferrosa_storage::TableId,
    key: &ferrosa_common::key::DecoratedKey,
    row: Row,
    timestamp: i64,
) -> Result<(), SparqlError> {
    let row = PlannedRow::new(Arc::new(row), triple_store::triple_columns());
    match path {
        WritePath::Cluster(coordinator) => {
            coordinator
                .coordinate_write(table, key, row, timestamp)
                .await?;
        }
        _ => {
            path.write(
                table,
                key,
                row,
                timestamp,
                ferrosa_cluster::consistency::ConsistencyLevel::Quorum,
                &ferrosa_cluster::ring::strategy::ReplicationStrategy::Simple {
                    replication_factor: 2,
                },
            )
            .await?;
        }
    }
    Ok(())
}

fn graph_name_str(gn: &spargebra::term::GraphName) -> String {
    match gn {
        spargebra::term::GraphName::NamedNode(n) => n.as_str().to_string(),
        spargebra::term::GraphName::DefaultGraph => "default".to_string(),
    }
}

fn named_node_or_var_str(
    subject: &spargebra::term::NamedOrBlankNode,
) -> Result<String, SparqlError> {
    match subject {
        spargebra::term::NamedOrBlankNode::NamedNode(n) => Ok(n.as_str().to_string()),
        spargebra::term::NamedOrBlankNode::BlankNode(b) => Ok(format!("_:{}", b.as_str())),
    }
}

fn term_to_rdf(
    term: &spargebra::term::Term,
) -> Result<(String, String, Option<String>, Option<String>), SparqlError> {
    match term {
        spargebra::term::Term::NamedNode(n) => {
            Ok((n.as_str().to_string(), "uri".into(), None, None))
        }
        spargebra::term::Term::Literal(lit) => {
            let lang = lit.language().map(|l| l.to_string());
            let dt = Some(lit.datatype().as_str().to_string());
            Ok((lit.value().to_string(), "literal".into(), dt, lang))
        }
        spargebra::term::Term::BlankNode(b) => {
            Ok((format!("_:{}", b.as_str()), "bnode".into(), None, None))
        }
        spargebra::term::Term::Triple(t) => Ok((format!("<<{t}>>"), "triple".into(), None, None)),
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn parse_insert_data() {
        let update = spargebra::SparqlParser::new()
            .parse_update("INSERT DATA { <http://ex/alice> <http://ex/name> \"Alice\" }");
        assert!(update.is_ok());
    }

    #[test]
    fn parse_delete_data() {
        let update = spargebra::SparqlParser::new()
            .parse_update("DELETE DATA { <http://ex/alice> <http://ex/name> \"Alice\" }");
        assert!(update.is_ok());
    }
}
