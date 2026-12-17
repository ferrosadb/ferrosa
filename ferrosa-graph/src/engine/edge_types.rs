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
        specialize_path(snap, ks, parts, bindings);
    }
}

pub(super) fn specialize_path(
    snap: &SchemaSnapshot,
    ks: &str,
    parts: &mut [Pattern],
    bindings: &[Pattern],
) {
    for i in (0..parts.len().saturating_sub(2)).step_by(2) {
        let [left, Pattern::Rel {
            rel_type: Some(kind),
            direction,
            length_range: None,
            ..
        }, right] = &mut parts[i..i + 3]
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
/// Follow concrete endpoints through fixed hops. A shared intermediate
/// vertex must resolve to the same table on both sides of the join.
pub(super) fn shared_label_hops(
    snap: &SchemaSnapshot,
    ks: &str,
    parts: &[Pattern],
    max_arms: usize,
) -> crate::error::Result<Option<Vec<Pattern>>> {
    if !parts.iter().any(|p| {
        matches!(
            p,
            Pattern::Node { var: Some(_), .. } | Pattern::Rel { var: Some(_), .. }
        )
    }) {
        return Ok(None);
    }
    if parts.len() < 3 || parts.len().is_multiple_of(2) {
        return Ok(None);
    }
    let Some(labels) = parts
        .iter()
        .step_by(2)
        .map(|node| {
            let Pattern::Node {
                label: Some(name), ..
            } = node
            else {
                return None;
            };
            Some(crate::planner::logical::matching_vertices(snap, ks, name))
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    if !labels.iter().any(|sets| sets.len() > 1) {
        return Ok(None);
    }
    let mut paths: Vec<Pattern> = Vec::new();
    for (i, pair) in labels.windows(2).enumerate() {
        let Some(steps) = concrete_steps(
            snap,
            ks,
            &parts[2 * i..2 * i + 3],
            &pair[0],
            &pair[1],
            max_arms,
        )?
        else {
            return Ok(None);
        };
        if i == 0 {
            paths = steps;
            continue;
        }
        let mut extended = Vec::new();
        for path in &paths {
            let Pattern::Path(prefix) = path else {
                return Ok(None);
            };
            for step in &steps {
                let Pattern::Path(suffix) = step else {
                    return Ok(None);
                };
                if prefix.last().and_then(|p| endpoint(p, &[])) == endpoint(&suffix[0], &[]) {
                    check_arm_budget(extended.len(), max_arms)?;
                    let mut joined = prefix.clone();
                    joined.extend_from_slice(&suffix[1..]);
                    extended.push(Pattern::Path(joined));
                }
            }
        }
        paths = extended;
    }
    Ok((!paths.is_empty()).then_some(paths))
}

fn concrete_steps(
    snap: &SchemaSnapshot,
    ks: &str,
    parts: &[Pattern],
    left: &[&str],
    right: &[&str],
    max_arms: usize,
) -> crate::error::Result<Option<Vec<Pattern>>> {
    let Pattern::Rel {
        rel_type: Some(kind),
        direction,
        length_range: None,
        ..
    } = &parts[1]
    else {
        return Ok(None);
    };
    if kind.contains('|') {
        return Ok(None);
    }
    let mut paths = Vec::new();
    for m in snap.tables.values().filter(|m| m.keyspace == ks) {
        let ext = &m.extensions;
        let Some(label) = ext.get("graph.label") else {
            continue;
        };
        if !label
            .split('#')
            .next()
            .unwrap_or_default()
            .eq_ignore_ascii_case(kind)
            || !ext.get("graph.inferred_edge").is_some_and(|v| v == "true")
        {
            continue;
        }
        let Some(src) = ext.get("graph.source_label") else {
            return Ok(None);
        };
        let Some(dst) = ext.get("graph.target_label") else {
            return Ok(None);
        };
        // A bidirectional hop over one physical vertex type uses both
        // adjacency directions without emitting a second identical arm.
        if matches!(direction, Direction::Both) && src != dst {
            return Ok(None);
        }
        let (l, r) = if !matches!(direction, Direction::In) {
            (src, dst)
        } else {
            (dst, src)
        };
        if !left.contains(&l.as_str()) || !right.contains(&r.as_str()) {
            continue;
        }
        check_arm_budget(paths.len(), max_arms)?;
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
    Ok((!paths.is_empty()).then_some(paths))
}

fn check_arm_budget(len: usize, limit: usize) -> crate::error::Result<()> {
    if len >= limit {
        return Err(crate::error::GraphError::ResourceLimit(format!(
            "shared label expansion exceeds {limit} physical paths"
        )));
    }
    Ok(())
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
