//! An inferred edge table stores one ordered pair of vertex tables. A second
//! pair needs its own table and adjacency discriminator, even for the same
//! Cypher type. Explicit CQL declarations retain their endpoint constraints.
use crate::parser::{Direction, Expr, Pattern, ReturnClause, ReturnItem, Statement};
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

/// Enumerate actual edge tables rather than multiplying all possible label sets.
/// Only one directed hop can be resolved this way. Variable-length paths need
/// a choice of physical type at each step.
pub(super) fn shared_label_hops(
    snap: &SchemaSnapshot,
    ks: &str,
    parts: &[Pattern],
) -> Option<Vec<Pattern>> {
    let [Pattern::Node { label: Some(a), .. }, Pattern::Rel {
        rel_type: Some(kind),
        direction,
        length_range: None,
        ..
    }, Pattern::Node { label: Some(b), .. }] = parts
    else {
        return None;
    };
    if kind.contains('|') || matches!(direction, Direction::Both) {
        return None;
    }
    if !parts.iter().any(|p| {
        matches!(
            p,
            Pattern::Node { var: Some(_), .. } | Pattern::Rel { var: Some(_), .. }
        )
    }) {
        return None;
    }
    let left = crate::planner::logical::matching_vertices(snap, ks, a);
    let right = crate::planner::logical::matching_vertices(snap, ks, b);
    if left.len() < 2 && right.len() < 2 {
        return None;
    }
    let mut paths = Vec::new();
    for m in snap.tables.values().filter(|m| m.keyspace == ks) {
        let ext = &m.extensions;
        let Some(label) = ext.get("graph.label") else {
            continue;
        };
        if !label.split('#').next()?.eq_ignore_ascii_case(kind)
            || !ext.get("graph.inferred_edge").is_some_and(|v| v == "true")
        {
            continue;
        }
        let src = ext.get("graph.source_label")?;
        let dst = ext.get("graph.target_label")?;
        let (l, r) = if matches!(direction, Direction::Out) {
            (src, dst)
        } else {
            (dst, src)
        };
        if !left.contains(&l.as_str()) || !right.contains(&r.as_str()) {
            continue;
        }
        let mut concrete = parts.to_vec();
        if let [Pattern::Node { label: x, .. }, Pattern::Rel { rel_type: y, .. }, Pattern::Node { label: z, .. }] =
            concrete.as_mut_slice()
        {
            *x = Some(l.clone());
            *y = Some(label.clone());
            *z = Some(r.clone());
        }
        paths.push(Pattern::Path(concrete));
    }
    (!paths.is_empty()).then_some(paths)
}

/// Project the named bindings only. The caller validates every physical arm
/// before execution and applies the original RETURN once to the combined rows.
pub(super) fn binding_queries<'a>(
    parts: &[Pattern],
    paths: Vec<Pattern>,
    where_clause: &'a Option<Expr>,
) -> impl Iterator<Item = Statement> + 'a {
    let items = parts
        .iter()
        .filter_map(|p| match p {
            Pattern::Node {
                var: Some(name), ..
            }
            | Pattern::Rel {
                var: Some(name), ..
            } => Some(ReturnItem {
                expr: Expr::Var(name.clone()),
                alias: None,
            }),
            _ => None,
        })
        .collect::<Vec<_>>();

    paths.into_iter().map(move |path| Statement::Match {
        pattern: vec![path],
        where_clause: where_clause.clone(),
        return_clause: ReturnClause {
            items: items.clone(),
            distinct: false,
            order_by: vec![],
            skip: 0,
            limit: None,
        },
    })
}
