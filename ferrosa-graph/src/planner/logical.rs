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

//! Logical planner: label resolution and validation.
//!
//! Resolves Cypher labels to tables using schema extensions and validates
//! property references. Performs per-hop authorization checks (T3).

use std::collections::{HashMap, HashSet};

use ferrosa_schema::auth::permission::{check_permission, Permission, Resource};
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_schema::registry::SchemaSnapshot;

use crate::error::{GraphError, Result};
use crate::parser::{Pattern, Statement};

/// A table resolved from a graph label.
#[derive(Debug, Clone)]
pub struct ResolvedTable {
    /// Keyspace the table belongs to.
    pub keyspace: String,
    /// Table name.
    pub table: String,
    /// Graph type: "vertex" or "edge".
    pub graph_type: String,
    /// The graph label (from extensions).
    pub label: String,
}

/// A logical plan: resolved bindings plus the original statement.
#[derive(Debug)]
pub struct LogicalPlan {
    /// Variable bindings: variable name -> resolved table.
    pub bindings: HashMap<String, ResolvedTable>,
    /// Per-arm resolved bindings for `Statement::Union`, one entry per arm in
    /// arm order. Empty for all other statements. UNION arms have *independent*
    /// variable scope, so each arm keeps its own resolution map — the same
    /// variable name may resolve to a different table in different arms. The
    /// physical planner plans each arm against its own entry here, never the
    /// flat `bindings` map.
    pub arm_bindings: Vec<HashMap<String, ResolvedTable>>,
    /// The original parsed statement.
    pub statement: Statement,
    /// The keyspace context for this query.
    pub keyspace: String,
}

impl LogicalPlan {
    /// Returns the set of (keyspace, table) pairs this query depends on.
    /// Used by SUBSCRIBE to know which tables to watch for changes.
    pub fn table_dependencies(&self) -> Vec<(String, String)> {
        let mut seen = HashSet::new();
        let mut deps = Vec::new();
        for resolved in self.bindings.values() {
            let key = (resolved.keyspace.clone(), resolved.table.clone());
            if seen.insert(key.clone()) {
                deps.push(key);
            }
        }
        deps
    }
}

/// Return only vertex tables for which every requested label is present.
pub(crate) fn matching_vertices<'a>(
    snap: &'a SchemaSnapshot,
    keyspace: &str,
    wanted: &str,
) -> Vec<&'a str> {
    snap.tables
        .values()
        .filter(|m| {
            m.keyspace == keyspace
                && m.extensions
                    .get("graph.type")
                    .is_some_and(|t| t == "vertex")
        })
        .filter_map(|m| m.extensions.get("graph.label").map(String::as_str))
        .filter(|set| {
            wanted
                .split(':')
                .all(|w| set.split(':').any(|l| l.eq_ignore_ascii_case(w)))
        })
        .collect()
}

/// Resolve a graph label to a table in the schema snapshot.
///
/// Scans `snap.tables` for a table in the given keyspace whose
/// `graph.label` extension matches `label` (case-insensitive).
pub fn resolve_label(snap: &SchemaSnapshot, keyspace: &str, label: &str) -> Result<ResolvedTable> {
    let label_lower = label.to_lowercase();

    for ((_ks, _tbl), meta) in &snap.tables {
        if meta.keyspace != keyspace {
            continue;
        }
        if let Some(graph_label) = meta.extensions.get("graph.label") {
            if graph_label.to_lowercase() == label_lower {
                let graph_type = meta
                    .extensions
                    .get("graph.type")
                    .cloned()
                    .unwrap_or_default();
                return Ok(ResolvedTable {
                    keyspace: meta.keyspace.clone(),
                    table: meta.name.clone(),
                    graph_type,
                    label: graph_label.clone(),
                });
            }
        }
    }

    // Actionable remediation (t_2dd438d2): the bare "no table" message read like
    // missing DDL and hid the two real causes — (a) the graph engine is disabled,
    // or (b) the labelled table was never created.
    Err(GraphError::Validation(format!(
        "no table with graph.label '{label}' found in keyspace '{keyspace}' — \
         create it with CREATE TABLE {keyspace}.<name> (...) WITH extensions = \
         {{'graph.type': 'vertex' or 'edge', 'graph.label': '{label}'}}; if you \
         intended to use graph features, also ensure the graph engine is enabled \
         ([graph] enabled = true)"
    )))
}

/// Check that `auth` has the required permission on a resolved table.
fn check_table_permission(
    snap: &SchemaSnapshot,
    auth: &AuthContext,
    perm: Permission,
    resolved: &ResolvedTable,
) -> Result<()> {
    let resource = Resource::Table(resolved.keyspace.clone(), resolved.table.clone());
    check_permission(snap, auth, perm, &resource).map_err(|e| {
        GraphError::PermissionDenied(format!(
            "permission {perm} denied on {}.{}: {e}",
            resolved.keyspace, resolved.table
        ))
    })
}

/// Determine the permission needed for a statement.
fn permission_for_statement(stmt: &Statement) -> Permission {
    match stmt {
        // An UNWIND that drives an update clause writes; its inner clause is also
        // validated separately (the engine orchestrates it one element at a
        // time), so this is a conservative safety net for a direct check.
        Statement::Unwind { write: Some(_), .. } => Permission::Modify,
        Statement::Match { .. }
        | Statement::WithChain { .. }
        | Statement::MatchWith { .. }
        | Statement::MatchWithOptional { .. }
        | Statement::Unwind { .. }
        | Statement::Return { .. }
        | Statement::Union { .. } => Permission::Select,
        Statement::Create { .. } | Statement::MatchCreate { .. } => Permission::Modify,
        Statement::Set { .. } => Permission::Modify,
        Statement::Remove { .. } => Permission::Modify,
        Statement::Delete { .. } => Permission::Modify,
        Statement::Subscribe { .. } => Permission::Select,
        Statement::Unsubscribe { .. } => Permission::Select,
        Statement::Merge { .. } => Permission::Modify,
        Statement::Foreach { .. } => Permission::Modify,
        // A CALL {} subquery may contain writes; require Modify conservatively.
        // (In practice the engine orchestrates it and validates inner/outer
        // separately, so this is a safety net for any direct validation path.)
        Statement::CallSubquery { .. } => Permission::Modify,
    }
}

/// When all directed alternatives have a common starting label, use
/// that vertex table as the anchor even if the query omits both labels.
/// Normal resolution below checks the inferred table and every edge.
fn infer_start_label(
    snap: &SchemaSnapshot,
    keyspace: &str,
    statement: &mut Statement,
) -> Result<()> {
    let Statement::Match { pattern, .. } = statement else {
        return Ok(());
    };
    let [Pattern::Path(elements)] = pattern.as_mut_slice() else {
        return Ok(());
    };
    let [Pattern::Node { label, .. }, Pattern::Rel {
        rel_type: Some(types),
        direction,
        length_range: None,
        ..
    }, Pattern::Node { label: None, .. }] = elements.as_mut_slice()
    else {
        return Ok(());
    };
    if label.is_some() {
        return Ok(());
    }
    let key = match direction {
        crate::parser::Direction::Out => "graph.source_label",
        crate::parser::Direction::In => "graph.target_label",
        crate::parser::Direction::Both => return Ok(()),
    };
    let mut inferred = None;
    for kind in types.split('|') {
        let edge = resolve_label(snap, keyspace, kind)?;
        let Some(name) = snap
            .tables
            .get(&(edge.keyspace, edge.table))
            .and_then(|m| m.extensions.get(key))
        else {
            return Ok(());
        };
        if inferred.as_ref().is_some_and(|prev| prev != name) {
            return Ok(());
        }
        inferred = Some(name.clone());
    }
    *label = inferred;
    Ok(())
}

/// Validate a Cypher statement: resolve labels and check permissions.
///
/// Returns a `LogicalPlan` with all bindings resolved.
pub fn validate(
    snap: &SchemaSnapshot,
    auth: &AuthContext,
    keyspace: &str,
    statement: Statement,
) -> Result<LogicalPlan> {
    let mut statement = statement;
    infer_start_label(snap, keyspace, &mut statement)?;
    let statement = super::anonymous::name_anonymous_nodes(statement);
    let perm = permission_for_statement(&statement);
    let mut bindings = HashMap::new();

    // UNION / UNION ALL: each arm is an independent single query with its OWN
    // variable scope. Resolve every arm separately and keep each arm's bindings
    // in `arm_bindings` (arm order). The same variable name (e.g. `n`) may bind
    // to a different table in different arms — `MATCH (n:Person) ... UNION
    // MATCH (n:Company) ...` is legal openCypher — so we must NOT flatten arm
    // maps into one last-write-wins map and share it across arms (that would
    // make every arm scan whichever table won the merge, silently dropping the
    // other arms' rows). The flat `bindings` map is still populated (merged) so
    // `table_dependencies()`/SUBSCRIBE see every table the query touches, but
    // the physical planner plans each arm against its own `arm_bindings` entry.
    if let Statement::Union { arms, .. } = &statement {
        let mut arm_bindings = Vec::with_capacity(arms.len());
        for arm in arms {
            let arm_plan = validate(snap, auth, keyspace, arm.clone())?;
            bindings.extend(arm_plan.bindings.clone());
            arm_bindings.push(arm_plan.bindings);
        }
        return Ok(LogicalPlan {
            bindings,
            arm_bindings,
            statement,
            keyspace: keyspace.to_string(),
        });
    }

    // Collect patterns from the statement.
    let patterns: &[Pattern] = match &statement {
        Statement::Unwind { .. } | Statement::Return { .. } | Statement::Union { .. } => &[],
        Statement::Match { pattern, .. } => pattern,
        Statement::MatchWith { pattern, .. } => pattern,
        Statement::MatchWithOptional {
            pattern,
            optional_pattern,
            ..
        } => {
            for pat in optional_pattern {
                resolve_pattern_labels(snap, auth, keyspace, perm, pat, &mut bindings)?;
            }
            pattern
        }
        Statement::Create { patterns, .. } => patterns,
        Statement::MatchCreate {
            pattern, create, ..
        } => {
            for pat in create {
                resolve_pattern_labels(snap, auth, keyspace, perm, pat, &mut bindings)?;
            }
            pattern
        }
        Statement::Set { pattern, .. } => pattern,
        Statement::Remove { pattern, .. } => pattern,
        Statement::Delete { pattern, .. } => pattern,
        Statement::Subscribe { inner, .. } => match inner.as_ref() {
            Statement::Unwind { .. } | Statement::Return { .. } | Statement::Union { .. } => &[],
            Statement::Match { pattern, .. } => pattern,
            Statement::MatchWith { pattern, .. } => pattern,
            Statement::MatchWithOptional {
                pattern,
                optional_pattern,
                ..
            } => {
                for pat in optional_pattern {
                    resolve_pattern_labels(snap, auth, keyspace, perm, pat, &mut bindings)?;
                }
                pattern
            }
            _ => {
                return Err(GraphError::Validation(
                    "SUBSCRIBE requires a MATCH query".to_string(),
                ))
            }
        },
        Statement::Unsubscribe { .. } => {
            return Ok(LogicalPlan {
                bindings,
                arm_bindings: Vec::new(),
                statement,
                keyspace: keyspace.to_string(),
            });
        }
        Statement::Merge { patterns, .. } => patterns,
        // FOREACH is desugared into its per-element body statements by the engine
        // before validation; a `Foreach` reaching here is an internal invariant
        // violation, so fail loud rather than silently no-op.
        Statement::Foreach { .. } => {
            return Err(GraphError::Validation(
                "FOREACH must be expanded into its body clauses before validation".to_string(),
            ));
        }
        // CALL {} subqueries are orchestrated by the engine (outer rows drive the
        // inner subquery), which validates the outer and inner statements
        // separately. A `CallSubquery` reaching whole-statement validation is an
        // internal invariant violation — fail loud.
        Statement::WithChain { .. } => {
            return Err(GraphError::Validation(
                "WITH chain requires engine orchestration".into(),
            ))
        }
        Statement::CallSubquery { .. } => {
            return Err(GraphError::Validation(
                "CALL {} subquery must be orchestrated by the engine before validation".to_string(),
            ));
        }
    };

    for pat in patterns {
        resolve_pattern_labels(snap, auth, keyspace, perm, pat, &mut bindings)?;
    }

    // Every variable a RETURN names must be bound by the pattern. Answering an
    // unbound one returns made-up data — `MATCH (m:Movie) RETURN x` produced a column
    // of nulls — where Neo4j refuses it (`Variable x not defined`) (t_0d25fb0d). This
    // runs after the bindings are collected, so it judges the real scope.
    let mut declared = std::collections::HashSet::new();
    for pat in patterns {
        collect_pattern_vars(pat, &mut declared);
    }
    // `OPTIONAL MATCH` binds its own variables in a separate pattern set.
    if let Statement::MatchWithOptional {
        optional_pattern, ..
    } = &statement
    {
        for pat in optional_pattern {
            collect_pattern_vars(pat, &mut declared);
        }
    }
    // `UNWIND ... AS var` binds `var`.
    if let Statement::Unwind { var, .. } = &statement {
        declared.insert(var.clone());
    }
    // `WITH <item> AS alias` declares the alias for everything after it, so a RETURN
    // may name a variable no pattern binds.
    let with_pipeline = match &statement {
        Statement::MatchWith { with_pipeline, .. } => Some(with_pipeline),
        Statement::Unwind {
            with_pipeline: Some(p),
            ..
        } => Some(p),
        _ => None,
    };
    if let Some(pipeline) = with_pipeline {
        for item in &pipeline.clause.items {
            if let Some(alias) = &item.alias {
                declared.insert(alias.clone());
            }
        }
    }
    // `MATCH ... CREATE (a)-[:R]->(b)` binds the CREATE's own elements too.
    if let Statement::MatchCreate { create, .. } = &statement {
        for pat in create {
            collect_pattern_vars(pat, &mut declared);
        }
    }
    check_return_variables(&statement, &declared)?;

    Ok(LogicalPlan {
        bindings,
        arm_bindings: Vec::new(),
        statement,
        keyspace: keyspace.to_string(),
    })
}

/// Refuse a `RETURN` that names a variable the pattern never binds.
///
/// Only the variables a RETURN *reads* are checked: a computed expression's own
/// internals are the executor's business, but a bare variable or the `var` of a
/// property access must resolve to something or the result is fabricated.
/// Every variable a pattern declares, whether or not its label resolved to a table.
///
/// `bindings` maps a variable to the TABLE its label names, so it holds nothing for an
/// unlabelled element or a label-agnostic relationship — `MATCH (b)<-[r]-(n) RETURN r`
/// binds `r` and `n` with no table between them. The unbound-variable check needs the
/// declared set, not the resolved one, or it refuses legal queries.
fn collect_pattern_vars(pattern: &Pattern, out: &mut std::collections::HashSet<String>) {
    match pattern {
        Pattern::Node { var, .. } => {
            if let Some(name) = var {
                out.insert(name.clone());
            }
        }
        Pattern::Rel { var, .. } => {
            if let Some(name) = var {
                out.insert(name.clone());
            }
        }
        Pattern::Path(elements) => {
            for elem in elements {
                collect_pattern_vars(elem, out);
            }
        }
    }
}

fn check_return_variables(
    statement: &Statement,
    declared: &std::collections::HashSet<String>,
) -> Result<()> {
    use crate::parser::Expr;
    // The clauses that carry a RETURN. Some variants require one and some make it
    // optional; both are checked when present.
    let return_clause = match statement {
        Statement::Match { return_clause, .. }
        | Statement::MatchWith { return_clause, .. }
        | Statement::MatchWithOptional { return_clause, .. }
        | Statement::Unwind { return_clause, .. }
        | Statement::Return { return_clause } => Some(return_clause),
        Statement::Create { return_clause, .. }
        | Statement::Remove { return_clause, .. }
        | Statement::Delete { return_clause, .. }
        | Statement::MatchCreate { return_clause, .. }
        | Statement::Merge { return_clause, .. }
        | Statement::Set { return_clause, .. } => return_clause.as_ref(),
        _ => None,
    };
    let Some(return_clause) = return_clause else {
        return Ok(());
    };
    // A `RETURN` with no pattern in scope (`RETURN 1 + 1`) declares nothing and is
    // legal, so only check when the statement actually binds something.
    if declared.is_empty() {
        return Ok(());
    }
    for item in &return_clause.items {
        let unbound = match &item.expr {
            Expr::Var(name) if !declared.contains(name.as_str()) => Some(name.clone()),
            Expr::Property { var, .. } if !declared.contains(var.as_str()) => Some(var.clone()),
            _ => None,
        };
        if let Some(name) = unbound {
            return Err(GraphError::Validation(format!(
                "Variable `{name}` not defined"
            )));
        }
    }
    Ok(())
}

/// Walk a pattern, resolving labels and checking permissions for each element.
fn resolve_pattern_labels(
    snap: &SchemaSnapshot,
    auth: &AuthContext,
    keyspace: &str,
    perm: Permission,
    pattern: &Pattern,
    bindings: &mut HashMap<String, ResolvedTable>,
) -> Result<()> {
    match pattern {
        Pattern::Node { var, label, .. } => {
            if let Some(label_str) = label {
                let resolved = resolve_label(snap, keyspace, label_str)?;
                check_table_permission(snap, auth, perm, &resolved)?;
                if let Some(var_name) = var {
                    bindings.insert(var_name.clone(), resolved);
                }
            }
        }
        Pattern::Rel { var, rel_type, .. } => {
            if let Some(rel_type_str) = rel_type {
                let labels: Vec<&str> = rel_type_str.split('|').collect();
                let mut resolved_labels = Vec::new();
                for label in &labels {
                    let resolved = resolve_label(snap, keyspace, label)?;
                    check_table_permission(snap, auth, perm, &resolved)?;
                    resolved_labels.push(resolved);
                }
                if let Some(var_name) = var {
                    if labels.len() == 1 {
                        if let Some(resolved) = resolved_labels.into_iter().next() {
                            bindings.insert(var_name.clone(), resolved);
                        }
                    } else if perm != Permission::Select {
                        return Err(GraphError::Validation(
                            "writes over relationship type alternatives are not supported".into(),
                        ));
                    }
                    // The read executor resolves the actual relationship table per adjacency row.
                    // Every candidate has already passed its own permission check.
                } else if labels.len() == 1 {
                    // An ANONYMOUS relationship still needs its edge table reachable.
                    // The write planner resolves a MERGE relationship BY LABEL among
                    // `bindings` VALUES, so dropping the resolved table here is what
                    // made `MATCH (a:L {..}), (b:L {..}) MERGE (a)-[:R {..}]->(b)` fail
                    // with "MERGE relationship with type 'R' has no resolved binding".
                    // A NAMED variable always worked, which is why the defect read as a
                    // MATCH/MERGE interaction rather than a binding gap. The key is
                    // ':'-prefixed because a colon is not a valid variable name, so it
                    // cannot shadow one; the lookup matches the table's LABEL, not key.
                    bindings.insert(format!(":{rel_type_str}"), resolved_labels.remove(0));
                }
            }
        }
        Pattern::Path(elements) => {
            for elem in elements {
                resolve_pattern_labels(snap, auth, keyspace, perm, elem, bindings)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use indexmap::IndexMap;
    use uuid::Uuid;

    use ferrosa_schema::metadata::table::{TableMetadata, TableParams};

    fn make_snap_with_vertex_table(keyspace: &str, table: &str, label: &str) -> SchemaSnapshot {
        let mut snap = SchemaSnapshot::new();
        let mut extensions = HashMap::new();
        extensions.insert("graph.type".to_string(), "vertex".to_string());
        extensions.insert("graph.label".to_string(), label.to_string());

        let meta = TableMetadata {
            keyspace: keyspace.to_string(),
            name: table.to_string(),
            id: Uuid::new_v4(),
            columns: IndexMap::new(),
            partition_key: vec![],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: HashSet::new(),
            extensions,
            is_system: false,
        };
        snap.tables
            .insert((keyspace.to_string(), table.to_string()), meta);
        snap
    }

    fn superuser_auth() -> AuthContext {
        AuthContext {
            role: "admin".to_string(),
            is_superuser: true,
            must_change_password: false,
        }
    }

    #[test]
    fn resolve_label_finds_vertex_table() {
        let snap = make_snap_with_vertex_table("social", "person_v", "Person");
        let resolved = resolve_label(&snap, "social", "Person").unwrap();
        assert_eq!(resolved.keyspace, "social");
        assert_eq!(resolved.table, "person_v");
        assert_eq!(resolved.graph_type, "vertex");
        assert_eq!(resolved.label, "Person");
    }

    #[test]
    fn resolve_label_case_insensitive() {
        let snap = make_snap_with_vertex_table("social", "person_v", "Person");
        let resolved = resolve_label(&snap, "social", "person").unwrap();
        assert_eq!(resolved.table, "person_v");
    }

    #[test]
    fn resolve_label_missing_returns_error() {
        let snap = SchemaSnapshot::new();
        let result = resolve_label(&snap, "social", "Person");
        assert!(result.is_err());
        match result.unwrap_err() {
            GraphError::Validation(msg) => {
                assert!(msg.contains("Person"));
                assert!(msg.contains("social"));
                // t_2dd438d2: the error must be actionable, not a bare "no table".
                assert!(
                    msg.contains("graph.label") && msg.contains("extensions"),
                    "error should explain how to create the labelled table: {msg}"
                );
                assert!(
                    msg.contains("enabled = true"),
                    "error should point at the disabled-engine cause: {msg}"
                );
            }
            other => panic!("expected Validation error, got: {other:?}"),
        }
    }

    #[test]
    fn resolve_label_wrong_keyspace_not_found() {
        let snap = make_snap_with_vertex_table("social", "person_v", "Person");
        let result = resolve_label(&snap, "other_ks", "Person");
        assert!(result.is_err());
    }

    #[test]
    fn validate_match_resolves_bindings() {
        let snap = make_snap_with_vertex_table("social", "person_v", "Person");
        let auth = superuser_auth();

        let stmt = Statement::Match {
            pattern: vec![Pattern::Node {
                var: Some("n".into()),
                label: Some("Person".into()),
                props: vec![],
            }],
            where_clause: None,
            return_clause: crate::parser::ReturnClause {
                distinct: false,
                items: vec![crate::parser::ReturnItem {
                    expr: crate::parser::Expr::Var("n".into()),
                    alias: None,
                }],
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        };

        let plan = validate(&snap, &auth, "social", stmt).unwrap();
        assert!(plan.bindings.contains_key("n"));
        assert_eq!(plan.bindings["n"].table, "person_v");
        assert_eq!(plan.keyspace, "social");
    }

    #[test]
    fn validate_permission_denied_for_non_superuser() {
        let snap = make_snap_with_vertex_table("social", "person_v", "Person");
        // No grants for this role
        let auth = AuthContext {
            role: "nobody".to_string(),
            is_superuser: false,
            must_change_password: false,
        };

        let stmt = Statement::Match {
            pattern: vec![Pattern::Node {
                var: Some("n".into()),
                label: Some("Person".into()),
                props: vec![],
            }],
            where_clause: None,
            return_clause: crate::parser::ReturnClause {
                distinct: false,
                items: vec![],
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        };

        let result = validate(&snap, &auth, "social", stmt);
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            GraphError::PermissionDenied(_)
        ));
    }

    /// Insert a graph-labeled table into an existing snapshot.
    fn add_graph_table(
        snap: &mut SchemaSnapshot,
        keyspace: &str,
        table: &str,
        label: &str,
        graph_type: &str,
    ) {
        let mut extensions = HashMap::new();
        extensions.insert("graph.type".to_string(), graph_type.to_string());
        extensions.insert("graph.label".to_string(), label.to_string());

        let meta = TableMetadata {
            keyspace: keyspace.to_string(),
            name: table.to_string(),
            id: Uuid::new_v4(),
            columns: IndexMap::new(),
            partition_key: vec![],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: HashSet::new(),
            extensions,
            is_system: false,
        };
        snap.tables
            .insert((keyspace.to_string(), table.to_string()), meta);
    }

    #[test]
    fn validate_merge_requires_modify_permission() {
        let snap = make_snap_with_vertex_table("social", "entity_v", "Entity");
        // Non-superuser with no grants — SELECT only.
        let auth = AuthContext {
            role: "reader".to_string(),
            is_superuser: false,
            must_change_password: false,
        };

        let stmt = Statement::Merge {
            patterns: vec![Pattern::Node {
                var: Some("n".into()),
                label: Some("Entity".into()),
                props: vec![],
            }],
            set_clause: vec![],
            return_clause: None,
        };

        let result = validate(&snap, &auth, "social", stmt);
        assert!(
            result.is_err(),
            "non-superuser without grants must be denied"
        );
        assert!(matches!(
            result.unwrap_err(),
            GraphError::PermissionDenied(_)
        ));
    }

    #[test]
    fn validate_merge_resolves_bindings() {
        let snap = make_snap_with_vertex_table("social", "entity_v", "Entity");
        let auth = superuser_auth();

        let stmt = Statement::Merge {
            patterns: vec![Pattern::Node {
                var: Some("n".into()),
                label: Some("Entity".into()),
                props: vec![],
            }],
            set_clause: vec![],
            return_clause: None,
        };

        let plan = validate(&snap, &auth, "social", stmt).unwrap();
        assert!(
            plan.bindings.contains_key("n"),
            "binding 'n' must be resolved"
        );
        assert_eq!(plan.bindings["n"].table, "entity_v");
        assert_eq!(plan.keyspace, "social");
    }

    #[test]
    fn planner_returns_table_dependencies() {
        // Build a schema with a vertex table (User) and an edge table (FOLLOWS).
        let mut snap = SchemaSnapshot::new();
        add_graph_table(&mut snap, "social", "user_v", "User", "vertex");
        add_graph_table(&mut snap, "social", "follows_e", "FOLLOWS", "edge");

        let auth = superuser_auth();

        // MATCH (u:User)-[r:FOLLOWS]->(f:User) RETURN u, f
        let stmt = Statement::Match {
            pattern: vec![Pattern::Path(vec![
                Pattern::Node {
                    var: Some("u".into()),
                    label: Some("User".into()),
                    props: vec![],
                },
                Pattern::Rel {
                    var: Some("r".into()),
                    rel_type: Some("FOLLOWS".into()),
                    direction: crate::parser::Direction::Out,
                    props: vec![],
                    length_range: None,
                },
                Pattern::Node {
                    var: Some("f".into()),
                    label: Some("User".into()),
                    props: vec![],
                },
            ])],
            where_clause: None,
            return_clause: crate::parser::ReturnClause {
                distinct: false,
                items: vec![
                    crate::parser::ReturnItem {
                        expr: crate::parser::Expr::Var("u".into()),
                        alias: None,
                    },
                    crate::parser::ReturnItem {
                        expr: crate::parser::Expr::Var("f".into()),
                        alias: None,
                    },
                ],
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        };

        let plan = validate(&snap, &auth, "social", stmt).unwrap();
        let deps = plan.table_dependencies();

        // Should have at least 2 entries: user_v (vertex) and follows_e (edge).
        // Note: u and f both resolve to user_v, so de-duplication yields 2 unique tables.
        assert!(
            deps.len() >= 2,
            "expected at least 2 table deps, got {}",
            deps.len()
        );

        // Verify the expected tables are present.
        let dep_set: HashSet<_> = deps.into_iter().collect();
        assert!(
            dep_set.contains(&("social".to_string(), "user_v".to_string())),
            "missing user_v dependency"
        );
        assert!(
            dep_set.contains(&("social".to_string(), "follows_e".to_string())),
            "missing follows_e dependency"
        );
    }
}
