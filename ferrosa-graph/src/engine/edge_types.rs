//! An inferred edge table stores one ordered pair of vertex tables. A second
//! pair needs its own table and adjacency discriminator, even for the same
//! Cypher type. Explicit CQL declarations retain their endpoint constraints.
use crate::parser::{Direction, Pattern, Statement};
use ferrosa_schema::SchemaSnapshot;

fn endpoint<'a>(node: &'a Pattern, bindings: &'a [Pattern]) -> Option<&'a str> {
    let Pattern::Node { label, var, .. } = node else {
        return None;
    };
    label.as_deref().or_else(|| {
        let name = var.as_ref()?;
        bindings.iter().find_map(|p| match p {
            Pattern::Node {
                var: Some(v),
                label,
                ..
            } if v == name => label.as_deref(),
            _ => None,
        })
    })
}

pub(super) fn specialize(snap: &SchemaSnapshot, ks: &str, statement: &mut Statement) {
    let (paths, bindings): (_, &[Pattern]) = match statement {
        Statement::MatchCreate {
            pattern, create, ..
        } => (create, pattern),
        Statement::Match { pattern, .. } => (pattern, &[]),
        _ => return,
    };
    for path in paths {
        let Pattern::Path(parts) = path else { continue };
        let [left, Pattern::Rel {
            rel_type: Some(kind),
            direction,
            length_range: None,
            ..
        }, right] = parts.as_mut_slice()
        else {
            continue;
        };
        let (Some(a), Some(b)) = (endpoint(left, bindings), endpoint(right, bindings)) else {
            continue;
        };
        let (src, dst) = match direction {
            Direction::Out => (a, b),
            Direction::In => (b, a),
            Direction::Both => continue,
        };
        let Some(table) = snap.tables.values().find(|m| {
            m.keyspace == ks
                && m.extensions
                    .get("graph.label")
                    .is_some_and(|l| l.eq_ignore_ascii_case(kind))
                && m.extensions
                    .get("graph.inferred_edge")
                    .is_some_and(|s| s == "true")
        }) else {
            continue;
        };
        let same = |key: &str, value: &str| {
            table
                .extensions
                .get(key)
                .is_some_and(|l| l.eq_ignore_ascii_case(value))
        };
        if !same("graph.source_label", src) || !same("graph.target_label", dst) {
            // '#' cannot occur in a parsed identifier. Keep the full pair in
            // graph.label so resolution also checks the unhashed identity.
            *kind = format!("{kind}#{src}#{dst}");
        }
    }
}
