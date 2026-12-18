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

//! Give every anonymous labelled node pattern an internal variable.
//!
//! openCypher treats `(:L {k: 1})` exactly like `(n:L {k: 1})` with a variable
//! nobody can refer to. The planners resolve a node's table through its
//! variable (`LogicalPlan::bindings` is keyed by variable), so an anonymous
//! labelled node had no table: `CREATE (:L {..})` failed with "has no resolved
//! binding" (t_4fdfeb33), and `MATCH (:L {..})-[:R]->(m)` could not anchor on
//! it (t_4620c815). Naming the node before validation lets every later stage
//! treat it as the named form it is equivalent to.
//!
//! The internal name starts with a space, which no unquoted Cypher identifier
//! can contain, so it cannot collide with a variable the query declares. It is
//! never projected: RETURN items name their variables explicitly.
//!
//! Unlabelled anonymous nodes are left alone: with no label there is no table
//! to bind, and a hop to `()` must stay a hop to any neighbour.

use crate::parser::{Pattern, Statement};

/// Prefix of every internal node variable. Not a valid unquoted identifier.
pub const ANONYMOUS_PREFIX: &str = " anon";

/// Whether `var` is an internal name given by [`name_anonymous_nodes`].
pub fn is_anonymous(var: &str) -> bool {
    var.starts_with(ANONYMOUS_PREFIX)
}

/// Name every anonymous labelled node in `statement`, recursively.
pub fn name_anonymous_nodes(statement: Statement) -> Statement {
    Namer::default().statement(statement)
}

#[derive(Default)]
struct Namer {
    next: usize,
}

impl Namer {
    fn fresh(&mut self) -> String {
        let name = format!("{ANONYMOUS_PREFIX}{}", self.next);
        self.next += 1;
        name
    }

    fn pattern(&mut self, pattern: Pattern) -> Pattern {
        match pattern {
            Pattern::Node {
                var: None,
                label: Some(label),
                props,
            } => Pattern::Node {
                var: Some(self.fresh()),
                label: Some(label),
                props,
            },
            Pattern::Path(elements) => {
                Pattern::Path(elements.into_iter().map(|p| self.pattern(p)).collect())
            }
            other => other,
        }
    }

    fn patterns(&mut self, patterns: Vec<Pattern>) -> Vec<Pattern> {
        patterns.into_iter().map(|p| self.pattern(p)).collect()
    }

    fn boxed(&mut self, statement: Box<Statement>) -> Box<Statement> {
        Box::new(self.statement(*statement))
    }

    fn statement(&mut self, statement: Statement) -> Statement {
        match statement {
            Statement::Match {
                pattern,
                where_clause,
                return_clause,
            } => Statement::Match {
                pattern: self.patterns(pattern),
                where_clause,
                return_clause,
            },
            Statement::MatchWith {
                pattern,
                where_clause,
                with_pipeline,
                return_clause,
            } => Statement::MatchWith {
                pattern: self.patterns(pattern),
                where_clause,
                with_pipeline,
                return_clause,
            },
            Statement::MatchWithOptional {
                pattern,
                where_clause,
                optional_pattern,
                optional_where_clause,
                return_clause,
            } => Statement::MatchWithOptional {
                pattern: self.patterns(pattern),
                where_clause,
                optional_pattern: self.patterns(optional_pattern),
                optional_where_clause,
                return_clause,
            },
            other => self.update_statement(other),
        }
    }

    /// The update and compound statements.
    fn update_statement(&mut self, statement: Statement) -> Statement {
        match statement {
            Statement::Create {
                patterns,
                return_clause,
            } => Statement::Create {
                patterns: self.patterns(patterns),
                return_clause,
            },
            Statement::Merge {
                patterns,
                set_clause,
                return_clause,
            } => Statement::Merge {
                patterns: self.patterns(patterns),
                set_clause,
                return_clause,
            },
            Statement::Set {
                pattern,
                where_clause,
                assignments,
                return_clause,
            } => Statement::Set {
                pattern: self.patterns(pattern),
                where_clause,
                assignments,
                return_clause,
            },
            Statement::Remove {
                return_clause,
                pattern,
                where_clause,
                items,
            } => Statement::Remove {
                return_clause,
                pattern: self.patterns(pattern),
                where_clause,
                items,
            },
            Statement::Delete {
                return_clause,
                pattern,
                where_clause,
                detach,
                variables,
            } => Statement::Delete {
                return_clause,
                pattern: self.patterns(pattern),
                where_clause,
                detach,
                variables,
            },
            Statement::MatchCreate {
                return_clause,
                pattern,
                where_clause,
                create,
            } => Statement::MatchCreate {
                return_clause,
                pattern: self.patterns(pattern),
                where_clause,
                create: self.patterns(create),
            },
            other => self.compound_statement(other),
        }
    }

    /// Statements that only contain other statements.
    fn compound_statement(&mut self, statement: Statement) -> Statement {
        match statement {
            Statement::Subscribe {
                inner,
                interval,
                delta,
            } => Statement::Subscribe {
                inner: self.boxed(inner),
                interval,
                delta,
            },
            Statement::Union { arms, all } => Statement::Union {
                arms: arms.into_iter().map(|arm| self.statement(arm)).collect(),
                all,
            },
            Statement::Unwind {
                expr,
                var,
                with_pipeline,
                write,
                return_clause,
            } => Statement::Unwind {
                expr,
                var,
                with_pipeline,
                write: write.map(|inner| self.boxed(inner)),
                return_clause,
            },
            Statement::Foreach { var, list, body } => Statement::Foreach {
                var,
                list,
                body: body.into_iter().map(|s| self.statement(s)).collect(),
            },
            Statement::WithChain {
                source,
                stages,
                return_clause,
            } => Statement::WithChain {
                source: self.boxed(source),
                stages,
                return_clause,
            },
            Statement::CallSubquery {
                outer,
                imports,
                inner,
                return_clause,
            } => Statement::CallSubquery {
                outer: self.boxed(outer),
                imports,
                inner: self.boxed(inner),
                return_clause,
            },
            leaf @ (Statement::Return { .. } | Statement::Unsubscribe { .. }) => leaf,
            // Named by `statement` / `update_statement` before reaching here.
            // Listed, not wildcarded, so a new variant has to be classified.
            named @ (Statement::Match { .. }
            | Statement::MatchWith { .. }
            | Statement::MatchWithOptional { .. }
            | Statement::Create { .. }
            | Statement::Merge { .. }
            | Statement::Set { .. }
            | Statement::Remove { .. }
            | Statement::Delete { .. }
            | Statement::MatchCreate { .. }) => named,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse;

    fn node_vars(pattern: &Pattern, out: &mut Vec<Option<String>>) {
        match pattern {
            Pattern::Node { var, .. } => out.push(var.clone()),
            Pattern::Rel { .. } => {}
            Pattern::Path(elements) => elements.iter().for_each(|p| node_vars(p, out)),
        }
    }

    #[test]
    fn anonymous_labelled_nodes_get_distinct_internal_names() {
        let Statement::Match { pattern, .. } =
            name_anonymous_nodes(parse("MATCH (:L {k: 1})-[:R]->(m)-[:R]->(:L) RETURN m").unwrap())
        else {
            panic!("MATCH")
        };
        let mut vars = Vec::new();
        pattern.iter().for_each(|p| node_vars(p, &mut vars));
        assert_eq!(
            vars,
            vec![
                Some(" anon0".to_string()),
                Some("m".to_string()),
                Some(" anon1".to_string())
            ]
        );
        assert!(vars.iter().flatten().filter(|v| is_anonymous(v)).count() == 2);
    }

    #[test]
    fn unlabelled_anonymous_nodes_and_named_nodes_are_untouched() {
        let original = parse("MATCH (a:L)-[:R]->() RETURN a").unwrap();
        assert_eq!(name_anonymous_nodes(original.clone()), original);
    }

    #[test]
    fn nested_statements_are_named() {
        let Statement::Foreach { body, .. } =
            name_anonymous_nodes(parse("FOREACH (x IN [1] | CREATE (:L {k: x}))").unwrap())
        else {
            panic!("FOREACH")
        };
        let Statement::Create { patterns, .. } = &body[0] else {
            panic!("CREATE body")
        };
        let mut vars = Vec::new();
        node_vars(&patterns[0], &mut vars);
        assert_eq!(vars, vec![Some(" anon0".to_string())]);
    }
}
