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
    distinct_filtered: bool,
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
        .map(|node| match node {
            Pattern::Node {
                label: Some(name), ..
            } => Some(crate::planner::logical::matching_vertices(snap, ks, name)),
            Pattern::Node { label: None, .. } => Some(vertex_labels(snap, ks)),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    // A predicate comparing both endpoints must see the original source
    // and the reached node together, before deduplication.
    let expand_filtered = distinct_filtered
        && parts.len() == 3
        && matches!(
            parts[1],
            Pattern::Rel {
                length_range: Some((1.., Some(_))),
                var: None,
                ..
            }
        );
    if !expand_filtered && !labels.iter().any(|sets| sets.len() > 1) {
        return Ok(None);
    }
    let labels: Vec<_> = labels.iter().map(Vec::as_slice).collect();
    if parts.len() > 3 || expand_filtered {
        if let Pattern::Rel {
            length_range: Some((min, limit)),
            var: None,
            ..
        } = parts[1]
        {
            let max = crate::planner::physical::MAX_VAR_HOPS;
            return variable_prefix(
                snap,
                ks,
                parts,
                &labels,
                min,
                limit.unwrap_or(max).min(max),
                max_arms,
            );
        }
    }
    fixed_paths(snap, ks, parts, &labels, max_arms)
}

fn vertex_labels<'a>(snap: &'a SchemaSnapshot, ks: &str) -> Vec<&'a str> {
    snap.tables
        .values()
        .filter(|m| {
            m.keyspace == ks
                && m.extensions
                    .get("graph.type")
                    .is_some_and(|s| s == "vertex")
        })
        .filter_map(|m| m.extensions.get("graph.label").map(String::as_str))
        .collect()
}

/// Each additional hop can switch physical edge tables. Expand the
/// prefix in increasing length and reuse the fixed path planner so trail
/// uniqueness, permissions and the suffix all apply to every arm.
fn variable_prefix(
    snap: &SchemaSnapshot,
    ks: &str,
    parts: &[Pattern],
    labels: &[&[&str]],
    min: u32,
    max: u32,
    max_arms: usize,
) -> crate::error::Result<Option<Vec<Pattern>>> {
    let mut arms = Vec::new();
    let vertices = vertex_labels(snap, ks);
    let mut step = parts[1].clone();
    if let Pattern::Rel { length_range, .. } = &mut step {
        *length_range = None;
    }
    for depth in min..=max {
        let mut path = vec![parts[0].clone()];
        let intersection: Vec<_>;
        let mut sets = vec![labels[0]];
        if depth == 0 {
            let Pattern::Node { props, .. } = &parts[2] else {
                return Ok(None);
            };
            let Pattern::Node { props: anchor, .. } = &mut path[0] else {
                return Ok(None);
            };
            anchor.extend_from_slice(props);
            intersection = labels[0]
                .iter()
                .copied()
                .filter(|set| labels[1].contains(set))
                .collect();
            sets[0] = &intersection;
        } else {
            for _ in 1..depth {
                path.push(step.clone());
                path.push(Pattern::Node {
                    var: None,
                    label: None,
                    props: vec![],
                });
                sets.push(vertices.as_slice());
            }
            path.push(step.clone());
            path.push(parts[2].clone());
            sets.push(labels[1]);
        }
        path.extend_from_slice(&parts[3..]);
        sets.extend_from_slice(&labels[2..]);
        if let Some(paths) = fixed_paths(snap, ks, &path, &sets, max_arms)? {
            for arm in paths {
                check_arm_budget(arms.len(), max_arms)?;
                arms.push(arm);
            }
        }
    }
    Ok((!arms.is_empty()).then_some(arms))
}

fn fixed_paths(
    snap: &SchemaSnapshot,
    ks: &str,
    parts: &[Pattern],
    labels: &[&[&str]],
    max_arms: usize,
) -> crate::error::Result<Option<Vec<Pattern>>> {
    let mut paths: Vec<Pattern> = Vec::new();
    for (i, pair) in labels.windows(2).enumerate() {
        let Some(steps) = concrete_steps(
            snap,
            ks,
            &parts[2 * i..2 * i + 3],
            pair[0],
            pair[1],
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

    // For zero hops both endpoint names denote the same vertex. Preserve
    // both projected names even though only one node is physically scanned.
    let alias = match parts {
        [Pattern::Node { var: Some(src), .. }, Pattern::Rel {
            length_range: Some((0, _)),
            ..
        }, Pattern::Node { var: Some(dst), .. }, ..] => {
            Some((parts.len() - 2, src.clone(), dst.clone()))
        }
        _ => None,
    };
    paths.into_iter().map(move |path| {
        let mut items = items.clone();
        if let (Some((len, src, dst)), Pattern::Path(nodes)) = (&alias, &path) {
            if nodes.len() == *len {
                for item in &mut items {
                    if item.expr == Expr::Var(dst.clone()) {
                        item.expr = Expr::Var(src.clone());
                        item.alias = Some(dst.clone());
                    }
                }
            }
        }
        Statement::Match {
            pattern: vec![path],
            where_clause: where_clause.clone(),
            return_clause: ReturnClause {
                items,
                distinct: false,
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        }
    })
}
