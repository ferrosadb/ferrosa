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

//! Recursive-descent Cypher parser.
//!
//! One function per grammar rule. LL(2) — at most two-token lookahead.
//! Produces an AST from the token stream.
//!
//! Expression nesting is capped at [`MAX_EXPR_DEPTH`] (64) to prevent
//! stack overflow from adversarial input (threat model T1).

use std::time::Duration;

use crate::parser::ast::*;
use crate::parser::error::{ParseError, ParseResult, Span};
use crate::parser::lexer::Lexer;
use crate::parser::token::{Keyword, TokenKind};

/// Maximum expression nesting depth before the parser returns an error.
/// Prevents stack overflow from deeply nested parentheses or chained
/// NOT/unary operators. (Threat model T1 mitigation.)
const MAX_EXPR_DEPTH: usize = 64;

/// Result of parsing the inside of a relationship bracket.
/// `(var, rel_type, props, length_range)`
type RelDetail = (
    Option<String>,
    Option<String>,
    PropMap,
    Option<(u32, Option<u32>)>,
);

/// Parser state wrapping a [`Lexer`] and tracking expression nesting depth.
struct Parser<'input> {
    lexer: Lexer<'input>,
    /// Current expression nesting depth (incremented on recursive entry).
    expr_depth: usize,
}

impl<'input> Parser<'input> {
    fn new(input: &'input str) -> Self {
        Self {
            lexer: Lexer::new(input),
            expr_depth: 0,
        }
    }

    /// Increment expression depth, returning an error if the limit is exceeded.
    fn enter_expr(&mut self) -> ParseResult<()> {
        self.expr_depth += 1;
        if self.expr_depth > MAX_EXPR_DEPTH {
            let pos = self.lexer.pos();
            Err(ParseError::new(
                format!(
                    "expression nesting depth exceeds maximum of {}",
                    MAX_EXPR_DEPTH
                ),
                Span {
                    start: pos,
                    end: pos,
                },
            ))
        } else {
            Ok(())
        }
    }

    fn exit_expr(&mut self) {
        self.expr_depth -= 1;
    }

    fn parse_statement(&mut self) -> ParseResult<Statement> {
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Match) => self.parse_match(),
            TokenKind::Keyword(Keyword::Create) => self.parse_create(),
            TokenKind::Keyword(Keyword::Subscribe) => {
                self.lexer.next_token()?; // consume SUBSCRIBE
                                          // Inner must be a MATCH statement
                let tok = self.lexer.peek()?;
                if !matches!(tok.kind, TokenKind::Keyword(Keyword::Match)) {
                    return Err(ParseError::new(
                        "SUBSCRIBE requires a MATCH query".to_string(),
                        tok.span,
                    ));
                }
                let inner = self.parse_match()?;

                // Optional EVERY <duration>
                let interval = if self.lexer.eat(&TokenKind::Keyword(Keyword::Every))? {
                    Some(self.parse_duration()?)
                } else {
                    None
                };

                // Optional DELTA
                let delta = self.lexer.eat(&TokenKind::Keyword(Keyword::Delta))?;

                Ok(Statement::Subscribe {
                    inner: Box::new(inner),
                    interval,
                    delta,
                })
            }
            TokenKind::Keyword(Keyword::Unwind) => self.parse_unwind_statement(),
            TokenKind::Keyword(Keyword::Return) => Ok(Statement::Return {
                return_clause: self.parse_return_clause()?,
            }),
            TokenKind::Keyword(Keyword::Foreach) => self.parse_foreach(),
            TokenKind::Keyword(Keyword::With)
            | TokenKind::Keyword(Keyword::Union)
            | TokenKind::Keyword(Keyword::Call)
            | TokenKind::Keyword(Keyword::Load) => Err(ParseError::new(
                format!("unsupported Cypher clause: {:?}", tok.kind),
                tok.span,
            )),
            TokenKind::Keyword(Keyword::Merge) => self.parse_merge(),
            TokenKind::Keyword(Keyword::Unsubscribe) => {
                self.lexer.next_token()?; // consume UNSUBSCRIBE
                let tok = self.lexer.peek()?;
                let stream_id = if matches!(tok.kind, TokenKind::Integer(_)) {
                    let tok = self.lexer.next_token()?;
                    if let TokenKind::Integer(n) = tok.kind {
                        Some(n as u16)
                    } else {
                        None
                    }
                } else {
                    None
                };
                Ok(Statement::Unsubscribe { stream_id })
            }
            _ => Err(ParseError::new(
                format!(
                    "unsupported statement keyword: {:?}; expected MATCH, CREATE, MERGE, \
                     SUBSCRIBE, or UNSUBSCRIBE",
                    tok.kind
                ),
                tok.span,
            )),
        }
    }

    /// Elide the list only if UNWIND immediately restores the same distinct
    /// vertex stream. Leave the lexer untouched for all other pipelines.
    fn unwind_distinct_vertices(
        &mut self,
        item: &mut ReturnItem,
        alias: &str,
    ) -> ParseResult<bool> {
        let Expr::Function { name, args } = &item.expr else {
            return Ok(false);
        };
        let [Expr::Distinct(expr)] = args.as_slice() else {
            return Ok(false);
        };
        if !name.eq_ignore_ascii_case("collect") || !matches!(&**expr, Expr::Var(_)) {
            return Ok(false);
        }
        let mut probe = self.lexer.clone();
        probe.next_token()?;
        if !matches!(probe.next_token()?.kind,TokenKind::Ident(v) if v==alias)
            || !probe.eat(&TokenKind::Keyword(Keyword::As))?
        {
            return Ok(false);
        }
        let TokenKind::Ident(var) = probe.next_token()?.kind else {
            return Ok(false);
        };
        if probe.peek()?.kind != TokenKind::Keyword(Keyword::Match) {
            return Ok(false);
        }
        self.lexer = probe;
        item.expr = (**expr).clone();
        item.alias = Some(var.to_string());
        Ok(true)
    }

    /// A single grouped list drives an UNWIND just as an imported
    /// variable drives a correlated subquery. Slice after the collection.
    fn parse_grouped_unwind(
        &mut self,
        pattern: Vec<Pattern>,
        where_clause: Option<Expr>,
        pipeline: WithPipeline,
    ) -> ParseResult<Statement> {
        let mut clause = pipeline.clause;
        let [item] = clause.items.as_mut_slice() else {
            return Err(ParseError::new(
                "WITH UNWIND needs a single collection",
                self.lexer.peek()?.span,
            ));
        };
        let alias = item.alias.clone().ok_or_else(|| {
            ParseError::new("WITH UNWIND needs an alias", Span { start: 0, end: 0 })
        })?;
        if pipeline.where_clause.is_none()
            && clause.order_by.is_empty()
            && clause.skip == 0
            && clause.limit.is_none()
            && self.unwind_distinct_vertices(item, &alias)?
        {
            clause.distinct = true;
            return self.parse_following_match(
                pattern,
                where_clause,
                WithPipeline {
                    clause,
                    where_clause: None,
                },
            );
        }
        let mut inner = self.parse_unwind_statement()?;
        let Statement::Unwind {
            expr, write: None, ..
        } = &mut inner
        else {
            return Err(ParseError::new(
                "expected read-only UNWIND",
                self.lexer.peek()?.span,
            ));
        };
        if pipeline.where_clause.is_some() || !matches!(expr,Expr::Var(v) if v==&alias) {
            return Err(ParseError::new(
                "expected UNWIND over WITH alias",
                self.lexer.peek()?.span,
            ));
        }
        if let Expr::Slice { target, start, end } = &item.expr {
            *expr = Expr::Slice {
                target: Box::new(Expr::Var(alias.clone())),
                start: start.clone(),
                end: end.clone(),
            };
            item.expr = *target.clone();
        }
        let outer = Statement::Match {
            pattern,
            where_clause,
            return_clause: clause,
        };
        Ok(Statement::CallSubquery {
            outer: Box::new(outer),
            inner: Box::new(inner),
            imports: vec![alias],
            return_clause: None,
        })
    }

    /// A checked import aggregates successful writes, not the input list.
    fn parse_write_count(
        &mut self,
        write: Option<&mut Statement>,
        with_pipeline: &mut Option<WithPipeline>,
    ) -> ParseResult<()> {
        let span = self.lexer.peek()?.span;
        let pipeline = self.parse_with_pipeline()?;
        let [ReturnItem {
            expr: Expr::Function { name, args },
            alias: Some(_),
        }] = pipeline.clause.items.as_slice()
        else {
            return Err(ParseError::new(
                "expected WITH count(*) AS name after write",
                span,
            ));
        };
        if with_pipeline.is_some()
            || !name.eq_ignore_ascii_case("count")
            || !(args.is_empty() || matches!(args.as_slice(),[Expr::Var(v)] if v=="*"))
        {
            return Err(ParseError::new(
                "expected WITH count(*) AS name after write",
                span,
            ));
        }
        // One unit per successful input row, including zero for unmatched endpoints.
        let Some(
            Statement::Create {
                return_clause: rc, ..
            }
            | Statement::MatchCreate {
                return_clause: rc, ..
            },
        ) = write
        else {
            return Err(ParseError::new("expected CREATE before WITH", span));
        };
        if rc.is_some() {
            return Err(ParseError::new("unexpected WITH after RETURN", span));
        }
        *rc = Some(ReturnClause {
            distinct: false,
            items: vec![ReturnItem {
                expr: Expr::Literal(Literal::Integer(1)),
                alias: None,
            }],
            order_by: vec![],
            skip: 0,
            limit: None,
        });
        *with_pipeline = Some(pipeline);
        Ok(())
    }

    fn parse_unwind_statement(&mut self) -> ParseResult<Statement> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Unwind))?;
        let expr = self.parse_expr()?;
        self.lexer.expect(&TokenKind::Keyword(Keyword::As))?;
        let tok = self.lexer.next_token()?;
        let var = match tok.kind {
            TokenKind::Ident(name) => name.to_string(),
            _ => {
                return Err(ParseError::new(
                    format!("expected variable after AS, got {:?}", tok.kind),
                    tok.span,
                ));
            }
        };
        let mut with_pipeline =
            if matches!(self.lexer.peek()?.kind, TokenKind::Keyword(Keyword::With)) {
                Some(self.parse_with_pipeline()?)
            } else {
                None
            };
        // Optional update clause: the write-side counterpart of UNWIND. Each list
        // element is bound to `var` and the clause runs once per element, in list
        // order, uniting the rows every iteration projects (each inner clause
        // carries its own optional trailing RETURN). This is the batch-load
        // shape: `UNWIND $rows AS row CREATE (n:Person {name: row.name})`.
        let starts_match = self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::Match);
        let mut write = if matches!(
            self.lexer.peek()?.kind,
            TokenKind::Keyword(Keyword::Match)
                | TokenKind::Keyword(Keyword::Create)
                | TokenKind::Keyword(Keyword::Merge)
                | TokenKind::Keyword(Keyword::Set)
                | TokenKind::Keyword(Keyword::Remove)
                | TokenKind::Keyword(Keyword::Delete)
                | TokenKind::Keyword(Keyword::Detach)
        ) {
            Some(Box::new(self.parse_statement()?))
        } else {
            None
        };
        // A writing UNWIND takes its projection from the inner clause, so the
        // trailing RETURN here belongs to that clause, not to the UNWIND.
        if starts_match && !matches!(write.as_deref(), Some(Statement::MatchCreate { .. })) {
            return Err(ParseError::new(
                "UNWIND MATCH requires an update clause",
                tok.span,
            ));
        }
        let return_clause =
            if write.is_some() && self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::With) {
                self.parse_write_count(write.as_deref_mut(), &mut with_pipeline)?;
                self.parse_return_clause()?
            } else if write.is_some() {
                ReturnClause {
                    distinct: false,
                    items: vec![],
                    order_by: vec![],
                    skip: 0,
                    limit: None,
                }
            } else {
                self.parse_return_clause()?
            };
        Ok(Statement::Unwind {
            expr,
            var,
            with_pipeline,
            write,
            return_clause,
        })
    }

    /// Parse one or more consecutive MERGE clauses with an optional trailing SET and RETURN.
    ///
    /// Grammar:
    ///   merge_stmt := MERGE pattern (MERGE pattern)* [SET assignment_list] [RETURN return_clause]
    ///
    /// All patterns are accumulated into a single `Statement::Merge`. This supports the
    /// canonical ferrosa-memory edge-upsert shape:
    ///   MERGE (a:Entity {entity_id: $src})
    ///   MERGE (b:Entity {entity_id: $dst})
    ///   MERGE (a)-[r:TYPED_EDGE {edge_type: $t}]->(b)
    ///   SET r.weight = $w
    ///   RETURN r
    fn parse_merge(&mut self) -> ParseResult<Statement> {
        let mut patterns = Vec::new();

        // Consume the first MERGE keyword (already peeked in parse_statement).
        self.lexer.expect(&TokenKind::Keyword(Keyword::Merge))?;
        patterns.push(self.parse_pattern()?);

        // Consume any additional consecutive MERGE clauses.
        while self.lexer.eat(&TokenKind::Keyword(Keyword::Merge))? {
            patterns.push(self.parse_pattern()?);
        }

        let (set_clause, return_clause) = self.parse_merge_tail()?;

        Ok(Statement::Merge {
            patterns,
            set_clause,
            return_clause,
        })
    }

    /// The tail shared by every MERGE form: `[SET assignment_list] [RETURN ...]`.
    fn parse_merge_tail(&mut self) -> ParseResult<(Vec<Assignment>, Option<ReturnClause>)> {
        let mut conditional = Vec::new();
        while matches!(&self.lexer.peek()?.kind,TokenKind::Ident(name) if name.eq_ignore_ascii_case("ON"))
        {
            self.lexer.next_token()?;
            let create = self.lexer.eat(&TokenKind::Keyword(Keyword::Create))?;
            if !create {
                self.lexer.expect(&TokenKind::Keyword(Keyword::Match))?;
            }
            self.lexer.expect(&TokenKind::Keyword(Keyword::Set))?;
            for mut item in self.parse_assignment_list()? {
                item.on_create = Some(create);
                conditional.push(item);
            }
        }
        let mut set_clause = if self.lexer.eat(&TokenKind::Keyword(Keyword::Set))? {
            self.parse_assignment_list()?
        } else {
            vec![]
        };

        let return_clause = if self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::Return) {
            Some(self.parse_return_clause()?)
        } else {
            None
        };

        conditional.append(&mut set_clause);
        Ok((conditional, return_clause))
    }

    /// Parse `MATCH <pattern-list> MERGE <pattern> [MERGE <pattern>] [SET ...] [RETURN ...]`,
    /// a read-then-upsert: the MERGE clauses run against the rows the MATCH selected.
    ///
    /// The MATCH's node patterns are folded into the MERGE pattern list, which is
    /// exactly the chained-MERGE upsert shape the planner already executes:
    ///
    /// ```text
    /// MATCH (a:Person {id: $x}), (b:Person {id: $y}) MERGE (a)-[:KNOWS {since: $t}]->(b)
    /// ```
    ///
    /// is planned as
    ///
    /// ```text
    /// MERGE (a:Person {id: $x}) MERGE (b:Person {id: $y}) MERGE (a)-[:KNOWS {since: $t}]->(b)
    /// ```
    ///
    /// Each folded pattern carries the properties that identify its node, so the
    /// MERGE neither creates a node the MATCH did not select nor needs a second
    /// lookup. Three shapes cannot be represented this way and fail loud instead of
    /// being silently reinterpreted:
    ///
    /// - a `WHERE` on the MATCH (a `Statement::Merge` has nowhere to carry it),
    /// - a relationship inside the MATCH patterns (folding it would MERGE that
    ///   relationship as well, which the query never asked for),
    /// - an endpoint node that no property-identified pattern pins down — a bare
    ///   `(a)` has no storage key to derive, so `MATCH (a:L), (b:L) MERGE
    ///   (a)-[:R]->(b)` cannot select which of the matched `L` rows the MERGE
    ///   refers to.
    fn parse_match_then_merge(
        &mut self,
        match_pattern: Vec<Pattern>,
        where_clause: Option<Expr>,
        span: Span,
    ) -> ParseResult<Statement> {
        if where_clause.is_some() {
            return Err(ParseError::new(
                "MERGE after MATCH does not support a WHERE clause on the MATCH: filter the \
                 merged endpoints by their properties instead, e.g. `MATCH (a:Person {id: $x}) \
                 MERGE (a)-[:KNOWS]->(b:Person {id: $y})`"
                    .to_string(),
                span,
            ));
        }
        if match_pattern.iter().any(pattern_contains_relationship) {
            return Err(ParseError::new(
                "MERGE after MATCH supports node-only MATCH patterns: folding a relationship \
                 from the MATCH into the MERGE would upsert that relationship too"
                    .to_string(),
                span,
            ));
        }

        self.lexer.expect(&TokenKind::Keyword(Keyword::Merge))?;
        let mut patterns = match_pattern;
        patterns.push(self.parse_pattern()?);
        while self.lexer.eat(&TokenKind::Keyword(Keyword::Merge))? {
            patterns.push(self.parse_pattern()?);
        }
        ensure_merge_endpoints_identified(&patterns, span)?;
        let (set_clause, return_clause) = self.parse_merge_tail()?;

        Ok(Statement::Merge {
            patterns,
            set_clause,
            return_clause,
        })
    }

    fn connected_path(paths: Vec<Pattern>, span: Span) -> ParseResult<Vec<Pattern>> {
        let unsupported = || ParseError::new("expected consecutive connected path segments", span);
        let mut segments = paths.into_iter();
        let Some(Pattern::Path(mut parts)) = segments.next() else {
            return Err(unsupported());
        };
        for segment in segments {
            let Pattern::Path(tail) = segment else {
                return Err(unsupported());
            };
            if !matches!((parts.last(),tail.first()),(Some(Pattern::Node{var:Some(a),..}),Some(Pattern::Node{var:Some(b),label:None,props})) if a==b && props.is_empty())
            {
                return Err(unsupported());
            }
            parts.extend(tail.into_iter().skip(1));
        }
        Ok(parts)
    }

    // Preserve the WITH projection (including its global ordering and limit)
    // as the driving input to a correlated read. The final RETURN belongs
    // outside that loop, just like a trailing RETURN after CALL.
    fn parse_following_match(
        &mut self,
        pattern: Vec<Pattern>,
        where_clause: Option<Expr>,
        pipeline: WithPipeline,
    ) -> ParseResult<Statement> {
        let span = self.lexer.next_token()?.span;
        let unsupported =
            || ParseError::new("expected a connected path rooted at a WITH vertex", span);
        if pipeline.where_clause.is_some() {
            return Err(unsupported());
        }
        let parts = Self::connected_path(self.parse_pattern_list()?, span)?;
        let Some(Pattern::Node {
            var: Some(root),
            label: None,
            props,
        }) = parts.first()
        else {
            return Err(unsupported());
        };
        if !props.is_empty()
            || !pipeline.clause.items.iter().any(
                |item| matches!(&item.expr,Expr::Var(v) if item.alias.as_ref().unwrap_or(v)==root),
            )
        {
            return Err(unsupported());
        }
        let mut items = vec![];
        for part in &parts[1..] {
            if let Pattern::Node {
                var: Some(name), ..
            }
            | Pattern::Rel {
                var: Some(name), ..
            } = part
            {
                if pipeline.clause.items.iter().any(|i| {
                    i.alias.as_ref() == Some(name) || matches!(&i.expr,Expr::Var(v) if v==name)
                }) {
                    return Err(unsupported());
                }
                items.push(ReturnItem {
                    expr: Expr::Var(name.clone()),
                    alias: None,
                });
            }
        }
        if items.is_empty() {
            return Err(unsupported());
        }
        Ok(Statement::CallSubquery {
            imports: vec![root.clone()],
            outer: Box::new(Statement::Match {
                pattern,
                where_clause,
                return_clause: pipeline.clause,
            }),
            inner: Box::new(Statement::Match {
                pattern: vec![Pattern::Path(parts)],
                where_clause: if self.lexer.eat(&TokenKind::Keyword(Keyword::Where))? {
                    Some(self.parse_expr()?)
                } else {
                    None
                },
                return_clause: ReturnClause {
                    items,
                    distinct: false,
                    order_by: vec![],
                    limit: None,
                    skip: 0,
                },
            }),
            return_clause: Some(self.parse_return_clause()?),
        })
    }

    fn parse_match(&mut self) -> ParseResult<Statement> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Match))?;
        let mut pattern = Vec::new();
        let mut path = None;
        loop {
            let mut probe = self.lexer.clone();
            if let TokenKind::Ident(name) = probe.next_token()?.kind {
                probe.expect(&TokenKind::Eq)?;
                let shortest = matches!(probe.peek()?.kind,TokenKind::Ident(w) if w.eq_ignore_ascii_case("shortestPath"));
                path = Some((name, shortest));
            }
            pattern.push(self.parse_pattern()?);
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        if matches!(path, Some((_, true))) {
            fold_path_endpoints(&mut pattern);
        }

        // Optional WHERE.
        let where_clause = if self.lexer.eat(&TokenKind::Keyword(Keyword::Where))? {
            Some(self.parse_expr()?)
        } else {
            None
        };

        // Check what follows: RETURN, OPTIONAL MATCH, SET, DELETE, DETACH DELETE.
        // The token is CLONED rather than borrowed: `peek` takes `&mut self` and
        // returns a reference tied to that borrow, so holding it across this match
        // would make the `MATCH ... MERGE` arm below (which needs `&mut self`) a
        // second mutable borrow of `self` (E0499).
        let tok = self.lexer.peek()?.clone();
        match &tok.kind {
            TokenKind::Keyword(Keyword::Return) => {
                let mut return_clause = self.parse_return_clause()?;
                if let (Some((name, shortest)), [Pattern::Path(elements)]) =
                    (path, pattern.as_mut_slice())
                {
                    project_path(elements, name, shortest, &mut return_clause);
                }
                Ok(Statement::Match {
                    pattern,
                    where_clause,
                    return_clause,
                })
            }
            TokenKind::Keyword(Keyword::With) => {
                let with_pipeline = self.parse_with_pipeline()?;
                if self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::With) && path.is_none() {
                    let mut stages = vec![with_pipeline];
                    while self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::With) {
                        stages.push(self.parse_with_pipeline()?);
                    }
                    if pattern.len() > 1 {
                        pattern = vec![Pattern::Path(Self::connected_path(pattern, tok.span)?)];
                    }
                    let source = Statement::Match {
                        pattern,
                        where_clause,
                        return_clause: stages[0].clause.clone(),
                    };
                    return Ok(Statement::WithChain {
                        source: Box::new(source),
                        stages,
                        return_clause: self.parse_return_clause()?,
                    });
                }
                if self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::Match) && path.is_none() {
                    return self.parse_following_match(pattern, where_clause, with_pipeline);
                }
                if self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::Unwind) {
                    return self.parse_grouped_unwind(pattern, where_clause, with_pipeline);
                }
                let return_clause = self.parse_return_clause()?;
                Ok(Statement::MatchWith {
                    pattern,
                    where_clause,
                    with_pipeline,
                    return_clause,
                })
            }
            TokenKind::Keyword(Keyword::Optional) => {
                self.lexer.next_token()?;
                self.lexer.expect(&TokenKind::Keyword(Keyword::Match))?;
                let optional_pattern = self.parse_pattern_list()?;
                let optional_where_clause =
                    if self.lexer.eat(&TokenKind::Keyword(Keyword::Where))? {
                        Some(self.parse_expr()?)
                    } else {
                        None
                    };
                let return_clause = self.parse_return_clause()?;
                Ok(Statement::MatchWithOptional {
                    pattern,
                    where_clause,
                    optional_pattern,
                    optional_where_clause,
                    return_clause,
                })
            }
            TokenKind::Keyword(Keyword::Set) => {
                self.lexer.next_token()?;
                let assignments = self.parse_assignment_list()?;
                // Optional trailing RETURN: projects the selected rows with the
                // assignments already applied.
                let return_clause =
                    if self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::Return) {
                        Some(self.parse_return_clause()?)
                    } else {
                        None
                    };
                Ok(Statement::Set {
                    pattern,
                    where_clause,
                    assignments,
                    return_clause,
                })
            }
            TokenKind::Keyword(Keyword::Remove) => {
                self.lexer.next_token()?;
                let items = self.parse_remove_items()?;
                Ok(Statement::Remove {
                    return_clause: self.optional_return()?,
                    pattern,
                    where_clause,
                    items,
                })
            }
            TokenKind::Keyword(Keyword::Delete) => {
                self.lexer.next_token()?;
                let variables = self.parse_var_list()?;
                Ok(Statement::Delete {
                    return_clause: self.optional_return()?,
                    pattern,
                    where_clause,
                    detach: false,
                    variables,
                })
            }
            TokenKind::Keyword(Keyword::Detach) => {
                self.lexer.next_token()?;
                self.lexer.expect(&TokenKind::Keyword(Keyword::Delete))?;
                let variables = self.parse_var_list()?;
                Ok(Statement::Delete {
                    return_clause: self.optional_return()?,
                    pattern,
                    where_clause,
                    detach: true,
                    variables,
                })
            }
            TokenKind::Keyword(Keyword::Call) => {
                let outer = Statement::Match {
                    pattern,
                    where_clause,
                    return_clause: ReturnClause {
                        distinct: false,
                        items: vec![],
                        order_by: vec![],
                        skip: 0,
                        limit: None,
                    },
                };
                self.parse_call_subquery(outer)
            }
            TokenKind::Keyword(Keyword::Foreach) | TokenKind::Keyword(Keyword::Load) => {
                Err(ParseError::new(
                    format!("unsupported Cypher clause: {:?}", tok.kind),
                    tok.span,
                ))
            }
            // `MATCH ... MERGE ...` — a read-then-upsert: the MERGE clauses run
            // against the rows the MATCH selected.
            TokenKind::Keyword(Keyword::Merge) => {
                self.parse_match_then_merge(pattern, where_clause, tok.span)
            }
            // `MATCH ... CREATE ...` — write relationships between matched nodes.
            TokenKind::Keyword(Keyword::Create) => {
                self.lexer.next_token()?;
                let create = self.parse_pattern_list()?;
                Ok(Statement::MatchCreate {
                    return_clause: self.optional_return()?,
                    pattern,
                    where_clause,
                    create,
                })
            }
            _ => Err(ParseError::new(
                format!(
                    "expected RETURN, OPTIONAL MATCH, WITH, SET, MERGE, CREATE, REMOVE, \
                     DELETE, DETACH DELETE, or CALL after MATCH, got {:?}",
                    tok.kind
                ),
                tok.span,
            )),
        }
    }

    /// Parse a `CALL { WITH <imports> <inner> } [RETURN ...]` block following an
    /// already-parsed `outer` driving statement (typically a MATCH).
    ///
    /// Grammar:
    ///   call := CALL `{` WITH var (`,` var)* inner_statement `}` [RETURN ...]
    ///
    /// The leading `WITH <imports>` declares which outer variables are correlated
    /// into the subquery. Only bare variable imports are supported (no aliasing /
    /// projection in the import WITH); anything else fails loud. The inner body is
    /// a full statement — either returning (projects rows) or a unit update.
    fn parse_call_subquery(&mut self, outer: Statement) -> ParseResult<Statement> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Call))?;
        self.lexer.expect(&TokenKind::LBrace)?;

        // The subquery must begin with `WITH <imports>` for correlation. We only
        // accept bare variable names here; an aliased/expression WITH is rejected
        // loudly rather than silently importing the wrong thing.
        if !matches!(self.lexer.peek()?.kind, TokenKind::Keyword(Keyword::With)) {
            let tok = self.lexer.peek()?;
            return Err(ParseError::new(
                format!(
                    "CALL {{}} subquery must begin with `WITH <vars>` to import correlated \
                     variables, got {:?}",
                    tok.kind
                ),
                tok.span,
            ));
        }
        self.lexer.expect(&TokenKind::Keyword(Keyword::With))?;
        let imports = self.parse_var_list()?;
        if imports.is_empty() {
            let tok = self.lexer.peek()?;
            return Err(ParseError::new(
                "CALL {} subquery `WITH` must import at least one variable".to_string(),
                tok.span,
            ));
        }

        // Parse the inner subquery body. A nested CALL inside the body must fail
        // loud (handled by parse_statement returning an unsupported-clause error).
        let inner = self.parse_statement()?;

        self.lexer.expect(&TokenKind::RBrace)?;

        // Optional trailing RETURN after the CALL {} block.
        let return_clause =
            if matches!(self.lexer.peek()?.kind, TokenKind::Keyword(Keyword::Return)) {
                Some(self.parse_return_clause()?)
            } else {
                None
            };

        Ok(Statement::CallSubquery {
            outer: Box::new(outer),
            imports,
            inner: Box::new(inner),
            return_clause,
        })
    }

    fn parse_create(&mut self) -> ParseResult<Statement> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Create))?;
        let patterns = self.parse_pattern_list()?;

        // Optional RETURN clause — mirrors the MERGE RETURN pattern.
        let return_clause = if self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::Return) {
            Some(self.parse_return_clause()?)
        } else {
            None
        };

        Ok(Statement::Create {
            patterns,
            return_clause,
        })
    }

    /// Parse `FOREACH (var IN list_expr | clause [clause ...])`.
    ///
    /// The body is a sequence of update clauses executed once per list element
    /// with `var` bound to the element. Grammar (openCypher):
    ///   FOREACH '(' Variable IN Expression '|' UpdatingClause+ ')'
    fn parse_foreach(&mut self) -> ParseResult<Statement> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Foreach))?;
        self.lexer.expect(&TokenKind::LParen)?;

        // Loop variable.
        let tok = self.lexer.next_token()?;
        let var = match tok.kind {
            TokenKind::Ident(name) => name.to_string(),
            _ => {
                return Err(ParseError::new(
                    format!("expected loop variable after FOREACH (, got {:?}", tok.kind),
                    tok.span,
                ));
            }
        };

        self.lexer.expect(&TokenKind::Keyword(Keyword::In))?;
        let list = self.parse_expr()?;
        self.lexer.expect(&TokenKind::Pipe)?;

        // One or more update clauses until the closing ')'.
        let mut body = vec![self.parse_foreach_body_clause()?];
        while self.lexer.peek()?.kind != TokenKind::RParen {
            body.push(self.parse_foreach_body_clause()?);
        }
        self.lexer.expect(&TokenKind::RParen)?;

        Ok(Statement::Foreach { var, list, body })
    }

    /// Parse a single update clause permitted inside a FOREACH body.
    ///
    /// openCypher allows the body to contain CREATE, MERGE, SET, REMOVE,
    /// DELETE/DETACH DELETE, and nested FOREACH. Ferrosa currently supports a
    /// **top-level** FOREACH only — there is no enclosing MATCH/WITH to bind
    /// variables. CREATE/MERGE (and nested FOREACH thereof) are fully expressible
    /// because the loop element materializes into literal properties. SET, REMOVE,
    /// and DELETE necessarily target a variable bound by a preceding MATCH/WITH,
    /// which a top-level FOREACH cannot provide, so they are rejected here with a
    /// clear fail-loud error rather than silently building an unusable clause.
    /// Anything else (MATCH, RETURN, WITH, ...) is likewise a parse error.
    fn parse_foreach_body_clause(&mut self) -> ParseResult<Statement> {
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Create) => self.parse_create(),
            TokenKind::Keyword(Keyword::Merge) => self.parse_merge(),
            TokenKind::Keyword(Keyword::Foreach) => self.parse_foreach(),
            TokenKind::Keyword(Keyword::Set)
            | TokenKind::Keyword(Keyword::Remove)
            | TokenKind::Keyword(Keyword::Delete)
            | TokenKind::Keyword(Keyword::Detach) => Err(ParseError::new(
                format!(
                    "FOREACH body clause {:?} requires a variable bound by an enclosing \
                     MATCH/WITH; only top-level FOREACH (CREATE/MERGE/FOREACH over a list) \
                     is supported",
                    tok.kind
                ),
                tok.span,
            )),
            _ => Err(ParseError::new(
                format!(
                    "FOREACH body may only contain update clauses \
                     (CREATE, MERGE, FOREACH), got {:?}",
                    tok.kind
                ),
                tok.span,
            )),
        }
    }

    // --- Pattern parsing ---

    fn parse_pattern_list(&mut self) -> ParseResult<Vec<Pattern>> {
        let mut patterns = vec![self.parse_pattern()?];
        while self.lexer.eat(&TokenKind::Comma)? {
            patterns.push(self.parse_pattern()?);
        }
        Ok(patterns)
    }

    fn parse_pattern(&mut self) -> ParseResult<Pattern> {
        // Handle path assignment: `path = (...)` or `p = shortestPath(...)`
        // If we see an Ident followed by `=`, consume both and ignore the
        // path variable (it's stored nowhere for now).
        let tok = self.lexer.peek()?;
        if matches!(tok.kind, TokenKind::Ident(_)) {
            // Speculatively consume the identifier.
            let ident_tok = self.lexer.next_token()?;
            let next = self.lexer.peek()?;
            if next.kind == TokenKind::Eq {
                // Path assignment confirmed — consume `=`.
                self.lexer.next_token()?;
                // Check for shortestPath( wrapper — consume and ignore it.
                let after_eq = self.lexer.peek()?;
                let shortest = if let TokenKind::Ident(name) = &after_eq.kind {
                    name.eq_ignore_ascii_case("shortestPath")
                } else {
                    false
                };
                if shortest {
                    self.lexer.next_token()?; // consume "shortestPath"
                    self.lexer.expect(&TokenKind::LParen)?; // consume "("
                }
                let pattern = self.parse_pattern_inner()?;
                if shortest {
                    self.lexer.expect(&TokenKind::RParen)?; // consume closing ")"
                }
                return Ok(pattern);
            }
            // Not a path assignment — the Ident we consumed must be
            // the start of a node pattern `(ident ...)`, but node patterns
            // start with `(`. This is a parse error — produce a clear message.
            return Err(ParseError::new(
                format!(
                    "expected '(' to start node pattern, got {:?}",
                    ident_tok.kind
                ),
                ident_tok.span,
            ));
        }

        self.parse_pattern_inner()
    }

    /// Inner pattern parse: node followed by optional relationship chains.
    fn parse_pattern_inner(&mut self) -> ParseResult<Pattern> {
        let first = self.parse_node_pattern()?;
        let mut elements = vec![first];

        // Check for relationship continuation: -[ or <- or ->
        loop {
            let tok = self.lexer.peek()?;
            match &tok.kind {
                TokenKind::DashBracket | TokenKind::ArrowLeft | TokenKind::Minus => {
                    let rel = self.parse_rel_pattern()?;
                    elements.push(rel);
                    let node = self.parse_node_pattern()?;
                    elements.push(node);
                }
                _ => break,
            }
        }

        if elements.len() == 1 {
            Ok(elements.into_iter().next().unwrap())
        } else {
            Ok(Pattern::Path(elements))
        }
    }

    fn parse_node_pattern(&mut self) -> ParseResult<Pattern> {
        self.lexer.expect(&TokenKind::LParen)?;

        let mut var = None;
        let mut label = None;
        let mut props = vec![];

        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::RParen => {
                // Empty node: ()
            }
            TokenKind::Colon => {
                // Label only: (:Person)
                label = Some(self.parse_node_labels()?);
                if self.lexer.peek()?.kind == TokenKind::LBrace {
                    props = self.parse_prop_map()?;
                }
            }
            TokenKind::Ident(_) => {
                // Variable, possibly followed by label and props.
                let name_tok = self.lexer.next_token()?;
                if let TokenKind::Ident(name) = name_tok.kind {
                    var = Some(name.to_string());
                }
                if self.lexer.peek()?.kind == TokenKind::Colon {
                    label = Some(self.parse_node_labels()?);
                }
                if self.lexer.peek()?.kind == TokenKind::LBrace {
                    props = self.parse_prop_map()?;
                }
            }
            TokenKind::LBrace => {
                props = self.parse_prop_map()?;
            }
            _ => {
                return Err(ParseError::new(
                    format!(
                        "expected variable, label, or ')' in node pattern, got {:?}",
                        tok.kind
                    ),
                    tok.span,
                ));
            }
        }

        self.lexer.expect(&TokenKind::RParen)?;

        Ok(Pattern::Node { var, label, props })
    }

    fn parse_rel_pattern(&mut self) -> ParseResult<Pattern> {
        let tok = self.lexer.peek()?;
        match &tok.kind {
            // -[:TYPE]-> or -[:TYPE]- or -[var:TYPE {props}]->
            TokenKind::DashBracket => {
                self.lexer.next_token()?;
                let (var, rel_type, props, length_range) = self.parse_rel_detail()?;

                // Expect ]-> or ]- or ]
                let close = self.lexer.peek()?;
                let direction = match &close.kind {
                    TokenKind::BracketArrow => {
                        self.lexer.next_token()?;
                        Direction::Out
                    }
                    TokenKind::BracketDash => {
                        self.lexer.next_token()?;
                        Direction::Both
                    }
                    TokenKind::RBracket => {
                        self.lexer.next_token()?;
                        // Check for trailing ->; otherwise treat as undirected.
                        if self.lexer.eat(&TokenKind::ArrowRight)? {
                            Direction::Out
                        } else {
                            // Consume optional trailing dash for ]-
                            let _ = self.lexer.eat(&TokenKind::Minus)?;
                            Direction::Both
                        }
                    }
                    _ => {
                        return Err(ParseError::new(
                            format!(
                                "expected ]->, ]-, or ] in relationship, got {:?}",
                                close.kind
                            ),
                            close.span,
                        ));
                    }
                };

                Ok(Pattern::Rel {
                    var,
                    rel_type,
                    direction,
                    props,
                    length_range,
                })
            }
            // <-[:TYPE]- or <-[var:TYPE]-
            TokenKind::ArrowLeft => {
                self.lexer.next_token()?;
                self.lexer.expect(&TokenKind::LBracket)?;
                let (var, rel_type, props, length_range) = self.parse_rel_detail()?;
                // Expect ]- or ]
                let close = self.lexer.peek()?;
                match &close.kind {
                    TokenKind::BracketDash => {
                        self.lexer.next_token()?;
                    }
                    TokenKind::RBracket => {
                        self.lexer.next_token()?;
                        self.lexer.expect(&TokenKind::Minus)?;
                    }
                    _ => {
                        return Err(ParseError::new(
                            format!("expected ]- in incoming relationship, got {:?}", close.kind),
                            close.span,
                        ));
                    }
                }
                Ok(Pattern::Rel {
                    var,
                    rel_type,
                    direction: Direction::In,
                    props,
                    length_range,
                })
            }
            // Bare - used in undirected: (a)-(b) — treated as Both
            TokenKind::Minus => {
                self.lexer.next_token()?;
                Ok(Pattern::Rel {
                    var: None,
                    rel_type: None,
                    direction: Direction::Both,
                    props: vec![],
                    length_range: None,
                })
            }
            _ => Err(ParseError::new(
                format!(
                    "expected -[, <-, or - in relationship pattern, got {:?}",
                    tok.kind
                ),
                tok.span,
            )),
        }
    }

    /// Parse the inside of `[ ... ]` in a relationship: `var:TYPE*min..max {props}`
    ///
    /// Returns `(var, rel_type, props, length_range)`.
    fn parse_rel_detail(&mut self) -> ParseResult<RelDetail> {
        let mut var = None;
        let mut rel_type = None;
        let mut props = vec![];
        let mut length_range = None;

        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Colon => {
                rel_type = Some(self.parse_label_alternatives()?);
            }
            TokenKind::Ident(_) => {
                let name_tok = self.lexer.next_token()?;
                if let TokenKind::Ident(name) = name_tok.kind {
                    var = Some(name.to_string());
                }
                if self.lexer.peek()?.kind == TokenKind::Colon {
                    rel_type = Some(self.parse_label_alternatives()?);
                }
            }
            TokenKind::Star => {
                // Bare star without label: -[*]-> or -[*1..5]->
            }
            _ => {
                // Empty brackets: -[]-
            }
        }

        // Parse optional variable-length `*` syntax:
        // `*` → (1, None), `*3` → (3, Some(3)), `*1..5` → (1, Some(5))
        if self.lexer.eat(&TokenKind::Star)? {
            let tok = self.lexer.peek()?;
            match &tok.kind {
                TokenKind::Dot => {
                    self.lexer.next_token()?;
                    self.lexer.expect(&TokenKind::Dot)?;
                    let tok = self.lexer.next_token()?;
                    let TokenKind::Integer(max) = tok.kind else {
                        return Err(ParseError::new("expected maximum length", tok.span));
                    };
                    length_range = Some((
                        1,
                        Some(
                            u32::try_from(max)
                                .map_err(|_| ParseError::new("invalid maximum length", tok.span))?,
                        ),
                    ));
                }
                TokenKind::Integer(_) => {
                    let num_tok = self.lexer.next_token()?;
                    let TokenKind::Integer(min) = num_tok.kind else {
                        unreachable!()
                    };
                    let min = u32::try_from(min)
                        .map_err(|_| ParseError::new("invalid minimum length", num_tok.span))?;
                    if self.lexer.eat(&TokenKind::Dot)? {
                        self.lexer.expect(&TokenKind::Dot)?;
                        let max = match self.lexer.peek()?.kind {
                            TokenKind::Integer(n) => {
                                let end = self.lexer.next_token()?;
                                Some(u32::try_from(n).map_err(|_| {
                                    ParseError::new("invalid maximum length", end.span)
                                })?)
                            }
                            TokenKind::BracketArrow
                            | TokenKind::BracketDash
                            | TokenKind::RBracket
                            | TokenKind::LBrace => None,
                            _ => {
                                return Err(ParseError::new(
                                    "expected maximum length or end of relationship",
                                    self.lexer.peek()?.span,
                                ))
                            }
                        };
                        length_range = Some((min, max));
                    } else {
                        // Exact hop count: *3 means exactly 3 hops.
                        length_range = Some((min, Some(min)));
                    }
                }
                _ => {
                    // Bare `*` — unbounded: 1 to unlimited.
                    length_range = Some((1, None));
                }
            }
        }

        if self.lexer.peek()?.kind == TokenKind::LBrace {
            props = self.parse_prop_map()?;
        }

        Ok((var, rel_type, props, length_range))
    }

    /// Canonicalize the conjunction once. Colons are not legal in a label name.
    fn parse_node_labels(&mut self) -> ParseResult<String> {
        let first = self.parse_label()?;
        if self.lexer.peek()?.kind != TokenKind::Colon {
            return Ok(first);
        }
        let mut labels = vec![first];
        while self.lexer.peek()?.kind == TokenKind::Colon {
            labels.push(self.parse_label()?);
        }
        labels.sort_by_cached_key(|s| s.to_ascii_lowercase());
        labels.dedup_by(|a, b| a.eq_ignore_ascii_case(b));
        Ok(labels.join(":"))
    }

    /// Parse `:Label` — consume colon and return the label name.
    fn parse_label(&mut self) -> ParseResult<String> {
        self.lexer.expect(&TokenKind::Colon)?;
        self.parse_label_name()
    }

    /// Parse a label/type name after ':' or '|'. Keywords can be labels too.
    fn parse_label_name(&mut self) -> ParseResult<String> {
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::Ident(name) => Ok(name.to_string()),
            // Keywords can be labels too (e.g., :Order, :Set).
            TokenKind::Keyword(_) => {
                let text = &self.lexer.input[tok.span.start..tok.span.end];
                Ok(text.to_string())
            }
            _ => Err(ParseError::new(
                format!("expected label name, got {:?}", tok.kind),
                tok.span,
            )),
        }
    }

    /// Parse relationship type alternatives: `:KNOWS|LIKES`.
    ///
    /// Stored as a `|`-joined string for this correctness-first slice so older
    /// single-label fields keep their shape; downstream label matching splits it
    /// back into a bounded alternatives list.
    fn parse_label_alternatives(&mut self) -> ParseResult<String> {
        self.lexer.expect(&TokenKind::Colon)?;
        let mut labels = vec![self.parse_label_name()?];
        while self.lexer.eat(&TokenKind::Pipe)? {
            labels.push(self.parse_label_name()?);
        }
        Ok(labels.join("|"))
    }

    /// Parse `{key: value, ...}`.
    fn parse_prop_map(&mut self) -> ParseResult<PropMap> {
        self.lexer.expect(&TokenKind::LBrace)?;
        let mut props = vec![];

        if self.lexer.peek()?.kind != TokenKind::RBrace {
            loop {
                let key_tok = self.lexer.next_token()?;
                let key = match key_tok.kind {
                    TokenKind::Ident(name) => name.to_string(),
                    _ => {
                        return Err(ParseError::new(
                            format!("expected property name, got {:?}", key_tok.kind),
                            key_tok.span,
                        ));
                    }
                };
                self.lexer.expect(&TokenKind::Colon)?;
                let value = self.parse_expr()?;
                props.push((key, value));

                if !self.lexer.eat(&TokenKind::Comma)? {
                    break;
                }
            }
        }

        self.lexer.expect(&TokenKind::RBrace)?;
        Ok(props)
    }

    /// Parse a map projection body `{ .prop, key: expr, .* }` for base `var`.
    fn parse_map_projection(&mut self, var: String) -> ParseResult<Expr> {
        self.lexer.expect(&TokenKind::LBrace)?;
        let mut selectors = Vec::new();

        if self.lexer.peek()?.kind != TokenKind::RBrace {
            loop {
                selectors.push(self.parse_map_projection_selector()?);
                if !self.lexer.eat(&TokenKind::Comma)? {
                    break;
                }
            }
        }

        self.lexer.expect(&TokenKind::RBrace)?;
        Ok(Expr::MapProjection { var, selectors })
    }

    /// Parse one selector inside a map projection: `.prop`, `.*`, or
    /// `key: expr`.
    fn parse_map_projection_selector(&mut self) -> ParseResult<MapProjectionSelector> {
        if self.lexer.eat(&TokenKind::Dot)? {
            // `.*` (all) or `.prop` (single property).
            if self.lexer.eat(&TokenKind::Star)? {
                return Ok(MapProjectionSelector::All);
            }
            let tok = self.lexer.next_token()?;
            let name = match tok.kind {
                TokenKind::Ident(name) => name.to_string(),
                _ => {
                    return Err(ParseError::new(
                        format!("expected property name after '.', got {:?}", tok.kind),
                        tok.span,
                    ));
                }
            };
            return Ok(MapProjectionSelector::Property(name));
        }

        // `key: expr` computed entry.
        let key_tok = self.lexer.next_token()?;
        let key = match key_tok.kind {
            TokenKind::Ident(name) => name.to_string(),
            _ => {
                return Err(ParseError::new(
                    format!(
                        "expected '.property', '.*', or 'key: expr' in map projection, got {:?}",
                        key_tok.kind
                    ),
                    key_tok.span,
                ));
            }
        };
        self.lexer.expect(&TokenKind::Colon)?;
        let value = self.parse_expr()?;
        Ok(MapProjectionSelector::Literal { key, value })
    }

    // --- Expression parsing (precedence climbing) ---
    // Depth is checked at the entry point to catch all recursive paths.

    fn parse_expr(&mut self) -> ParseResult<Expr> {
        self.enter_expr()?;
        let result = self.parse_or_expr();
        self.exit_expr();
        result
    }

    fn parse_or_expr(&mut self) -> ParseResult<Expr> {
        let mut left = self.parse_and_expr()?;
        while self.lexer.eat(&TokenKind::Keyword(Keyword::Or))? {
            let right = self.parse_and_expr()?;
            left = Expr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and_expr(&mut self) -> ParseResult<Expr> {
        let mut left = self.parse_not_expr()?;
        while self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
            let right = self.parse_not_expr()?;
            left = Expr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_not_expr(&mut self) -> ParseResult<Expr> {
        if self.lexer.eat(&TokenKind::Keyword(Keyword::Not))? {
            // Check for negative pattern expression: NOT (a)-[:REL]->(b)
            // After parsing `NOT (a)`, if a relationship token follows,
            // consume the entire pattern and return a true placeholder.
            let peek = self.lexer.peek()?;
            if peek.kind == TokenKind::LParen {
                // NOT recurses — check depth.
                self.enter_expr()?;
                let inner = self.parse_not_expr()?;
                self.exit_expr();

                // If a relationship follows, this is a negative pattern predicate.
                let next = self.lexer.peek()?;
                let next_kind = next.kind.clone();
                let next_span = next.span;
                if matches!(
                    next_kind,
                    TokenKind::DashBracket | TokenKind::ArrowLeft | TokenKind::Minus
                ) {
                    let start_var = match inner {
                        Expr::Var(v) => v,
                        _ => {
                            return Err(ParseError::new(
                                "negative pattern predicate must start with a bound variable, e.g. NOT (a)-[:REL]->(b)",
                                next_span,
                            ));
                        }
                    };
                    return self.parse_pattern_predicate_from_start(start_var, next_span, true);
                }

                if let Expr::PatternPredicate {
                    start_var,
                    hops,
                    negated,
                } = inner
                {
                    return Ok(Expr::PatternPredicate {
                        start_var,
                        hops,
                        negated: !negated,
                    });
                }
                return Ok(Expr::Not(Box::new(inner)));
            }

            // NOT recurses — check depth.
            self.enter_expr()?;
            let inner = self.parse_not_expr();
            self.exit_expr();
            Ok(Expr::Not(Box::new(inner?)))
        } else {
            self.parse_comparison()
        }
    }

    fn parse_pattern_predicate_from_start(
        &mut self,
        start_var: String,
        span: crate::parser::error::Span,
        negated: bool,
    ) -> ParseResult<Expr> {
        let mut hops = Vec::new();
        loop {
            let rel = self.parse_rel_pattern()?;
            let target = self.parse_node_pattern()?;
            let Pattern::Rel {
                rel_type,
                direction,
                props,
                length_range,
                ..
            } = rel
            else {
                unreachable!("parse_rel_pattern returns Pattern::Rel")
            };
            if length_range.is_some() {
                return Err(ParseError::new(
                    "variable-length pattern predicates are not yet supported",
                    span,
                ));
            }
            if !props.is_empty() {
                return Err(ParseError::new(
                    "relationship property filters in pattern predicates are not yet supported",
                    span,
                ));
            }
            let Pattern::Node {
                var: target_var,
                label: target_label,
                props: target_props,
                ..
            } = target
            else {
                unreachable!("parse_node_pattern returns Pattern::Node")
            };
            hops.push(PatternPredicateHop {
                target_var,
                rel_type,
                direction,
                target_label,
                target_props,
            });
            let tok = self.lexer.peek()?;
            if !matches!(
                tok.kind,
                TokenKind::DashBracket | TokenKind::ArrowLeft | TokenKind::Minus
            ) {
                break;
            }
        }
        Ok(Expr::PatternPredicate {
            start_var,
            hops,
            negated,
        })
    }

    fn parse_comparison(&mut self) -> ParseResult<Expr> {
        let left = self.parse_addition()?;

        if let TokenKind::Ident(word) = self.lexer.peek()?.kind {
            let name = word.to_ascii_lowercase();
            if matches!(name.as_str(), "starts" | "ends" | "contains") {
                self.lexer.next_token()?;
                if name != "contains" {
                    self.lexer.expect(&TokenKind::Keyword(Keyword::With))?;
                }
                return Ok(Expr::Function {
                    name,
                    args: vec![left, self.parse_addition()?],
                });
            }
        }
        // Check for IS NULL / IS NOT NULL.
        if self.lexer.eat(&TokenKind::Keyword(Keyword::Is))? {
            if self.lexer.eat(&TokenKind::Keyword(Keyword::Not))? {
                self.lexer.expect(&TokenKind::Keyword(Keyword::Null))?;
                return Ok(Expr::IsNotNull(Box::new(left)));
            } else {
                self.lexer.expect(&TokenKind::Keyword(Keyword::Null))?;
                return Ok(Expr::IsNull(Box::new(left)));
            }
        }

        if self.lexer.eat(&TokenKind::Keyword(Keyword::In))? {
            let list = self.parse_addition()?;
            return Ok(Expr::In {
                value: Box::new(left),
                list: Box::new(list),
            });
        }

        if self.lexer.eat(&TokenKind::Regex)? {
            return Ok(Expr::Function {
                name: "regex".into(),
                args: vec![left, self.parse_addition()?],
            });
        }
        let Some(op) = self.comparison_operator()? else {
            return Ok(left);
        };
        let right = self.parse_addition()?;
        let Some(next) = self.comparison_operator()? else {
            return Ok(Expr::Comparison {
                left: Box::new(left),
                op,
                right: Box::new(right),
            });
        };
        // Reuse only a direct binding or property. Re-evaluating a volatile
        // expression twice would change its meaning.
        if !matches!(right, Expr::Property { .. } | Expr::Var(_)) {
            return Err(ParseError::new(
                "expected a variable or property between comparisons",
                self.lexer.peek()?.span,
            ));
        }
        let last = self.parse_addition()?;
        Ok(Expr::And(
            Box::new(Expr::Comparison {
                left: Box::new(left),
                op,
                right: Box::new(right.clone()),
            }),
            Box::new(Expr::Comparison {
                left: Box::new(right),
                op: next,
                right: Box::new(last),
            }),
        ))
    }

    fn comparison_operator(&mut self) -> ParseResult<Option<CompareOp>> {
        let op = match self.lexer.peek()?.kind {
            TokenKind::Eq => CompareOp::Eq,
            TokenKind::Neq => CompareOp::Neq,
            TokenKind::Lt => CompareOp::Lt,
            TokenKind::Gt => CompareOp::Gt,
            TokenKind::LtEq => CompareOp::LtEq,
            TokenKind::GtEq => CompareOp::GtEq,
            _ => return Ok(None),
        };
        self.lexer.next_token()?;
        Ok(Some(op))
    }

    fn parse_addition(&mut self) -> ParseResult<Expr> {
        let mut left = self.parse_multiplication()?;
        loop {
            let tok = self.lexer.peek()?;
            let op = match &tok.kind {
                TokenKind::Plus => Some(ArithOp::Add),
                TokenKind::Minus => Some(ArithOp::Sub),
                _ => None,
            };
            if let Some(op) = op {
                self.lexer.next_token()?;
                let right = self.parse_multiplication()?;
                left = Expr::Arithmetic {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_multiplication(&mut self) -> ParseResult<Expr> {
        let mut left = self.parse_power()?;
        loop {
            let tok = self.lexer.peek()?;
            let op = match &tok.kind {
                TokenKind::Star => Some(ArithOp::Mul),
                TokenKind::Slash => Some(ArithOp::Div),
                TokenKind::Percent => Some(ArithOp::Mod),
                _ => None,
            };
            if let Some(op) = op {
                self.lexer.next_token()?;
                let right = self.parse_power()?;
                left = Expr::Arithmetic {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_power(&mut self) -> ParseResult<Expr> {
        let mut left = self.parse_unary()?;
        while self.lexer.eat(&TokenKind::Caret)? {
            left = Expr::Arithmetic {
                left: Box::new(left),
                op: ArithOp::Pow,
                right: Box::new(self.parse_unary()?),
            };
        }
        Ok(left)
    }
    fn parse_unary(&mut self) -> ParseResult<Expr> {
        if self.lexer.eat(&TokenKind::Minus)? {
            // Unary minus recurses — check depth.
            self.enter_expr()?;
            let inner = self.parse_unary();
            self.exit_expr();
            // Keep signed constants literal for schema inference, byte encoding
            // and index anchoring; only computed expressions need 0 - inner.
            let inner = inner?;
            match &inner {
                Expr::Literal(Literal::Integer(value)) => {
                    if let Some(negated) = value.checked_neg() {
                        return Ok(Expr::Literal(Literal::Integer(negated)));
                    }
                }
                Expr::Literal(Literal::Float(value)) => {
                    return Ok(Expr::Literal(Literal::Float(-value)))
                }
                _ => {}
            }
            Ok(Expr::Arithmetic {
                left: Box::new(Expr::Literal(Literal::Integer(0))),
                op: ArithOp::Sub,
                right: Box::new(inner),
            })
        } else {
            self.parse_postfix()
        }
    }

    fn parse_postfix(&mut self) -> ParseResult<Expr> {
        let mut expr = self.parse_primary()?;
        // Map projection: `var { ... }`. Only a bare variable can be the base
        // of a projection, so this never conflicts with a `{ }` map literal.
        if let Expr::Var(var) = &expr {
            if self.lexer.peek()?.kind == TokenKind::LBrace {
                let var = var.clone();
                expr = self.parse_map_projection(var)?;
            }
        }
        loop {
            if self.lexer.eat(&TokenKind::LBracket)? {
                let start = if self.lexer.peek()?.kind == TokenKind::Dot {
                    None
                } else {
                    Some(self.parse_expr()?)
                };
                if self.lexer.eat(&TokenKind::Dot)? {
                    self.lexer.expect(&TokenKind::Dot)?;
                    let end = if self.lexer.peek()?.kind == TokenKind::RBracket {
                        None
                    } else {
                        Some(self.parse_expr()?)
                    };
                    self.lexer.expect(&TokenKind::RBracket)?;
                    expr = Expr::Slice {
                        target: Box::new(expr),
                        start: start.map(Box::new),
                        end: end.map(Box::new),
                    };
                } else {
                    let Some(index) = start else {
                        return Err(ParseError::new(
                            "expected list index or slice bound",
                            self.lexer.peek()?.span,
                        ));
                    };
                    self.lexer.expect(&TokenKind::RBracket)?;
                    expr = Expr::Index {
                        target: Box::new(expr),
                        index: Box::new(index),
                    };
                }
            } else if matches!(
                expr,
                Expr::Function { .. } | Expr::Index { .. } | Expr::Property { .. }
            ) && self.lexer.eat(&TokenKind::Dot)?
            {
                let name = self.parse_label_name()?;
                expr = Expr::Index {
                    target: Box::new(expr),
                    index: Box::new(Expr::Literal(Literal::String(name))),
                };
            } else {
                break;
            }
        }
        Ok(expr)
    }

    fn parse_list_predicate_call(&mut self, kind: ListPredicateKind) -> ParseResult<Expr> {
        self.lexer.expect(&TokenKind::LParen)?;
        let var_tok = self.lexer.next_token()?;
        let var = match var_tok.kind {
            TokenKind::Ident(name) => name.to_string(),
            _ => {
                return Err(ParseError::new(
                    format!("expected list predicate variable, got {:?}", var_tok.kind),
                    var_tok.span,
                ));
            }
        };
        self.lexer.expect(&TokenKind::Keyword(Keyword::In))?;
        let list = self.parse_expr()?;
        self.lexer.expect(&TokenKind::Keyword(Keyword::Where))?;
        let predicate = self.parse_expr()?;
        self.lexer.expect(&TokenKind::RParen)?;
        Ok(Expr::ListPredicate {
            kind,
            var,
            list: Box::new(list),
            predicate: Box::new(predicate),
        })
    }

    /// Parse a `[ ... ]` expression: list literal, list comprehension, or
    /// pattern comprehension. Disambiguated by bounded lookahead after `[`:
    ///   - `[(...` → pattern comprehension
    ///   - `[ident IN ...` → list comprehension
    ///   - otherwise → list literal
    fn parse_bracket_expr(&mut self) -> ParseResult<Expr> {
        self.lexer.expect(&TokenKind::LBracket)?;

        // Pattern comprehension begins with a node pattern `(`.
        if self.lexer.peek()?.kind == TokenKind::LParen {
            return self.parse_pattern_comprehension(false);
        }

        // List comprehension begins with `ident IN`. Snapshot the lexer so a
        // bare list literal that happens to start with an identifier still
        // parses correctly.
        if matches!(self.lexer.peek()?.kind, TokenKind::Ident(_)) {
            let snapshot = self.lexer.clone();
            let var_tok = self.lexer.next_token()?;
            if self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::In) {
                let var = match var_tok.kind {
                    TokenKind::Ident(name) => name.to_string(),
                    _ => unreachable!("guarded by matches! above"),
                };
                self.lexer.expect(&TokenKind::Keyword(Keyword::In))?;
                return self.parse_list_comprehension_tail(var);
            }
            // Not a comprehension — rewind and fall through to list literal.
            self.lexer = snapshot;
        }

        // Plain list literal: `[e1, e2, ...]`.
        let mut items = Vec::new();
        if !self.lexer.eat(&TokenKind::RBracket)? {
            items.push(self.parse_expr()?);
            while self.lexer.eat(&TokenKind::Comma)? {
                items.push(self.parse_expr()?);
            }
            self.lexer.expect(&TokenKind::RBracket)?;
        }
        Ok(Expr::List(items))
    }

    /// Parse the tail of a list comprehension after `[var IN`:
    /// `list [WHERE pred] [| expr] ]`.
    fn parse_list_comprehension_tail(&mut self, var: String) -> ParseResult<Expr> {
        let list = self.parse_expr()?;
        let filter = if self.lexer.eat(&TokenKind::Keyword(Keyword::Where))? {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        let projection = if self.lexer.eat(&TokenKind::Pipe)? {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        self.lexer.expect(&TokenKind::RBracket)?;
        Ok(Expr::ListComprehension {
            var,
            list: Box::new(list),
            filter,
            projection,
        })
    }

    /// Parse a pattern comprehension `[ (start)-[...]->(...) [WHERE p] | proj ]`.
    /// The leading `[` has already been consumed.
    fn parse_pattern_comprehension(&mut self, count: bool) -> ParseResult<Expr> {
        let span = self.lexer.peek()?.span;
        let start = self.parse_node_pattern()?;
        let Pattern::Node {
            var: Some(start_var),
            ..
        } = start
        else {
            return Err(ParseError::new(
                "pattern comprehension must start with a bound variable, e.g. [ (a)-[:R]->(b) | b ]",
                span,
            ));
        };

        // Parse one or more relationship+target hops, preserving target vars.
        let mut hops = Vec::new();
        loop {
            let rel = self.parse_rel_pattern()?;
            let target = self.parse_node_pattern()?;
            let Pattern::Rel {
                rel_type,
                direction,
                props,
                length_range,
                ..
            } = rel
            else {
                unreachable!("parse_rel_pattern returns Pattern::Rel")
            };
            if length_range.is_some() {
                return Err(ParseError::new(
                    "variable-length pattern comprehensions are not yet supported",
                    span,
                ));
            }
            if !props.is_empty() {
                return Err(ParseError::new(
                    "relationship property filters in pattern comprehensions are not yet supported",
                    span,
                ));
            }
            let Pattern::Node {
                var: target_var,
                label: target_label,
                props: target_props,
            } = target
            else {
                unreachable!("parse_node_pattern returns Pattern::Node")
            };
            hops.push(PatternComprehensionHop {
                rel_type,
                direction,
                target_var,
                target_label,
                target_props,
            });
            let tok = self.lexer.peek()?;
            if !matches!(
                tok.kind,
                TokenKind::DashBracket | TokenKind::ArrowLeft | TokenKind::Minus
            ) {
                break;
            }
        }

        let filter = if self.lexer.eat(&TokenKind::Keyword(Keyword::Where))? {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        if count {
            self.lexer.expect(&TokenKind::RBrace)?;
            return Ok(Expr::Function {
                name: "size".into(),
                args: vec![Expr::PatternComprehension {
                    start_var,
                    hops,
                    filter,
                    projection: Box::new(Expr::Literal(Literal::Integer(1))),
                }],
            });
        }
        // The projection `| expr` is mandatory for pattern comprehensions.
        self.lexer.expect(&TokenKind::Pipe)?;
        let projection = Box::new(self.parse_expr()?);
        self.lexer.expect(&TokenKind::RBracket)?;

        Ok(Expr::PatternComprehension {
            start_var,
            hops,
            filter,
            projection,
        })
    }

    fn eat_word(&mut self, expected: &str) -> ParseResult<bool> {
        if matches!(self.lexer.peek()?.kind,TokenKind::Ident(word) if word.eq_ignore_ascii_case(expected))
        {
            self.lexer.next_token()?;
            return Ok(true);
        }
        Ok(false)
    }

    fn parse_case(&mut self) -> ParseResult<Expr> {
        let mut args = Vec::new();
        let selector = if matches!(self.lexer.peek()?.kind,TokenKind::Ident(w) if w.eq_ignore_ascii_case("when"))
        {
            None
        } else {
            Some(self.parse_expr()?)
        };
        while self.eat_word("WHEN")? {
            let condition = self.parse_expr()?;
            args.push(if let Some(value) = &selector {
                Expr::Comparison {
                    left: Box::new(value.clone()),
                    op: CompareOp::Eq,
                    right: Box::new(condition),
                }
            } else {
                condition
            });
            if !self.eat_word("THEN")? {
                return Err(ParseError::new("expected THEN", self.lexer.peek()?.span));
            }
            args.push(self.parse_expr()?);
        }
        if args.is_empty() {
            return Err(ParseError::new("expected WHEN", self.lexer.peek()?.span));
        }
        args.push(if self.eat_word("ELSE")? {
            self.parse_expr()?
        } else {
            Expr::Literal(Literal::Null)
        });
        if !self.eat_word("END")? {
            return Err(ParseError::new("expected END", self.lexer.peek()?.span));
        }
        Ok(Expr::Function {
            name: "CASE".into(),
            args,
        })
    }

    fn parse_reduce(&mut self) -> ParseResult<Expr> {
        self.lexer.expect(&TokenKind::LParen)?;
        let acc = self.parse_label_name()?;
        self.lexer.expect(&TokenKind::Eq)?;
        let initial = self.parse_expr()?;
        self.lexer.expect(&TokenKind::Comma)?;
        let var = self.parse_label_name()?;
        self.lexer.expect(&TokenKind::Keyword(Keyword::In))?;
        let list = self.parse_expr()?;
        self.lexer.expect(&TokenKind::Pipe)?;
        let body = self.parse_expr()?;
        self.lexer.expect(&TokenKind::RParen)?;
        Ok(Expr::Function {
            name: "reduce".into(),
            args: vec![
                Expr::Literal(Literal::String(acc)),
                initial,
                Expr::Literal(Literal::String(var)),
                list,
                body,
            ],
        })
    }

    // Keep non-recursive token handling off the recursive parenthesis stack.
    fn parse_primary(&mut self) -> ParseResult<Expr> {
        if self.lexer.peek()?.kind != TokenKind::LParen {
            return self.parse_atom();
        }
        // Parenthesized expression — recursion depth is tracked
        // via parse_expr's enter_expr/exit_expr.
        self.lexer.next_token()?;
        let expr = self.parse_expr()?;
        self.lexer.expect(&TokenKind::RParen)?;
        if let Expr::Var(ref var) = expr {
            let next = self.lexer.peek()?;
            if matches!(next.kind, TokenKind::DashBracket | TokenKind::ArrowLeft) {
                let span = next.span;
                return self.parse_pattern_predicate_from_start(var.clone(), span, false);
            }
        }
        Ok(expr)
    }

    fn parse_atom(&mut self) -> ParseResult<Expr> {
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Integer(_) => {
                let tok = self.lexer.next_token()?;
                if let TokenKind::Integer(v) = tok.kind {
                    Ok(Expr::Literal(Literal::Integer(v)))
                } else {
                    unreachable!()
                }
            }
            TokenKind::Float(_) => {
                let tok = self.lexer.next_token()?;
                if let TokenKind::Float(v) = tok.kind {
                    Ok(Expr::Literal(Literal::Float(v)))
                } else {
                    unreachable!()
                }
            }
            TokenKind::StringLit(_) => {
                let tok = self.lexer.next_token()?;
                if let TokenKind::StringLit(s) = tok.kind {
                    Ok(Expr::Literal(Literal::String(s)))
                } else {
                    unreachable!()
                }
            }
            TokenKind::Parameter(_) => {
                let tok = self.lexer.next_token()?;
                if let TokenKind::Parameter(name) = tok.kind {
                    Ok(Expr::Parameter(name.to_string()))
                } else {
                    unreachable!()
                }
            }
            TokenKind::Keyword(Keyword::All) => {
                self.lexer.next_token()?;
                self.parse_list_predicate_call(ListPredicateKind::All)
            }
            TokenKind::Keyword(Keyword::Exists) => {
                let exists_tok = self.lexer.next_token()?;
                self.lexer.expect(&TokenKind::LBrace)?;
                let start = self.parse_node_pattern()?;
                let Pattern::Node {
                    var: Some(start_var),
                    ..
                } = start
                else {
                    return Err(ParseError::new(
                        "EXISTS pattern predicate must start with a bound variable, e.g. EXISTS { (a)-[:REL]->(b) }",
                        exists_tok.span,
                    ));
                };
                let expr =
                    self.parse_pattern_predicate_from_start(start_var, exists_tok.span, false)?;
                self.lexer.expect(&TokenKind::RBrace)?;
                Ok(expr)
            }
            TokenKind::Keyword(Keyword::True) => {
                self.lexer.next_token()?;
                Ok(Expr::Literal(Literal::Bool(true)))
            }
            TokenKind::Keyword(Keyword::False) => {
                self.lexer.next_token()?;
                Ok(Expr::Literal(Literal::Bool(false)))
            }
            TokenKind::Keyword(Keyword::Null) => {
                self.lexer.next_token()?;
                Ok(Expr::Literal(Literal::Null))
            }
            TokenKind::LBracket => self.parse_bracket_expr(),
            TokenKind::LBrace => Ok(Expr::Map(self.parse_prop_map()?)),
            TokenKind::Ident(_) => {
                let tok = self.lexer.next_token()?;
                let name = if let TokenKind::Ident(s) = tok.kind {
                    s.to_string()
                } else {
                    unreachable!()
                };

                self.parse_identifier(name)
            }
            _ => Err(ParseError::new(
                format!("expected expression, got {:?}", tok.kind),
                tok.span,
            )),
        }
    }

    // Keep identifier dispatch out of the recursive parenthesis frame.
    fn parse_identifier(&mut self, mut name: String) -> ParseResult<Expr> {
        if matches!(name.to_ascii_lowercase().as_str(), "point" | "duration") {
            let mut probe = self.lexer.clone();
            if probe.eat(&TokenKind::Dot)? {
                let token = probe.next_token()?;
                if let TokenKind::Ident(part) = token.kind {
                    if probe.peek()?.kind == TokenKind::LParen {
                        name.push('.');
                        name.push_str(part);
                        self.lexer = probe;
                    }
                }
            }
        }
        if name.eq_ignore_ascii_case("case")
            && matches!(self.lexer.peek()?.kind, TokenKind::Ident(_))
        {
            return self.parse_case();
        }
        if name.eq_ignore_ascii_case("reduce") && self.lexer.peek()?.kind == TokenKind::LParen {
            return self.parse_reduce();
        }
        if name.eq_ignore_ascii_case("count") && self.lexer.eat(&TokenKind::LBrace)? {
            return self.parse_pattern_comprehension(true);
        }
        // Common list predicates use scoped syntax: any(x IN list WHERE pred).
        if name.eq_ignore_ascii_case("any") && self.lexer.peek()?.kind == TokenKind::LParen {
            return self.parse_list_predicate_call(ListPredicateKind::Any);
        }

        // Check for property access (var.prop) or function call (fn(...)).
        let next = self.lexer.peek()?.clone();
        match &next.kind {
            TokenKind::Dot => {
                self.lexer.next_token()?;
                let prop_tok = self.lexer.next_token()?;
                let prop = match prop_tok.kind {
                    TokenKind::Ident(p) => p.to_string(),
                    _ => {
                        return Err(ParseError::new(
                            format!("expected property name after '.', got {:?}", prop_tok.kind),
                            prop_tok.span,
                        ));
                    }
                };
                Ok(Expr::Property {
                    var: name,
                    name: prop,
                })
            }
            TokenKind::LParen => {
                self.lexer.next_token()?;
                let mut args = vec![];
                if self.lexer.peek()?.kind != TokenKind::RParen {
                    loop {
                        let distinct_arg =
                            self.lexer.eat(&TokenKind::Keyword(Keyword::Distinct))?;
                        let arg = if self.lexer.eat(&TokenKind::Star)? {
                            Expr::Var("*".to_string())
                        } else {
                            self.parse_expr()?
                        };
                        args.push(if distinct_arg {
                            Expr::Distinct(Box::new(arg))
                        } else {
                            arg
                        });
                        if !self.lexer.eat(&TokenKind::Comma)? {
                            break;
                        }
                    }
                }
                self.lexer.expect(&TokenKind::RParen)?;
                Ok(Expr::Function { name, args })
            }
            _ => Ok(Expr::Var(name)),
        }
    }

    // --- RETURN clause ---

    fn parse_with_pipeline(&mut self) -> ParseResult<WithPipeline> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::With))?;
        let distinct = self.lexer.eat(&TokenKind::Keyword(Keyword::Distinct))?;
        let mut items = vec![self.parse_return_item()?];
        while self.lexer.eat(&TokenKind::Comma)? {
            items.push(self.parse_return_item()?);
        }
        let where_clause = if self.lexer.eat(&TokenKind::Keyword(Keyword::Where))? {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let order_by = if self.lexer.eat(&TokenKind::Keyword(Keyword::Order))? {
            self.lexer.expect(&TokenKind::Keyword(Keyword::By))?;
            let mut orders = vec![self.parse_order_item()?];
            while self.lexer.eat(&TokenKind::Comma)? {
                orders.push(self.parse_order_item()?);
            }
            orders
        } else {
            vec![]
        };
        let limit = if self.lexer.eat(&TokenKind::Keyword(Keyword::Limit))? {
            let tok = self.lexer.next_token()?;
            match tok.kind {
                TokenKind::Integer(v) => Some(v),
                _ => {
                    return Err(ParseError::new(
                        format!("expected integer after LIMIT, got {:?}", tok.kind),
                        tok.span,
                    ));
                }
            }
        } else {
            None
        };
        Ok(WithPipeline {
            clause: ReturnClause {
                distinct,
                items,
                order_by,
                skip: 0,
                limit,
            },
            where_clause,
        })
    }

    fn optional_return(&mut self) -> ParseResult<Option<ReturnClause>> {
        if self.lexer.peek()?.kind == TokenKind::Keyword(Keyword::Return) {
            Ok(Some(self.parse_return_clause()?))
        } else {
            Ok(None)
        }
    }

    fn parse_return_clause(&mut self) -> ParseResult<ReturnClause> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Return))?;

        let distinct = self.lexer.eat(&TokenKind::Keyword(Keyword::Distinct))?;

        let mut items = vec![self.parse_return_item()?];
        while self.lexer.eat(&TokenKind::Comma)? {
            items.push(self.parse_return_item()?);
        }

        let order_by = if self.lexer.eat(&TokenKind::Keyword(Keyword::Order))? {
            self.lexer.expect(&TokenKind::Keyword(Keyword::By))?;
            let mut orders = vec![self.parse_order_item()?];
            while self.lexer.eat(&TokenKind::Comma)? {
                orders.push(self.parse_order_item()?);
            }
            orders
        } else {
            vec![]
        };

        let skip = if self.eat_word("SKIP")? {
            let tok = self.lexer.next_token()?;
            match tok.kind {
                TokenKind::Integer(v) if v >= 0 => v as usize,
                _ => {
                    return Err(ParseError::new(
                        "expected nonnegative integer after SKIP",
                        tok.span,
                    ))
                }
            }
        } else {
            0
        };
        let limit = if self.lexer.eat(&TokenKind::Keyword(Keyword::Limit))? {
            let tok = self.lexer.next_token()?;
            match tok.kind {
                TokenKind::Integer(v) => Some(v),
                _ => {
                    return Err(ParseError::new(
                        format!("expected integer after LIMIT, got {:?}", tok.kind),
                        tok.span,
                    ));
                }
            }
        } else {
            None
        };

        Ok(ReturnClause {
            distinct,
            items,
            order_by,
            skip,
            limit,
        })
    }

    fn parse_return_item(&mut self) -> ParseResult<ReturnItem> {
        let start = self.lexer.peek()?.span.start;
        let expr = self.parse_expr()?;
        let alias = if self.lexer.eat(&TokenKind::Keyword(Keyword::As))? {
            let tok = self.lexer.next_token()?;
            match tok.kind {
                TokenKind::Ident(name) => Some(name.to_string()),
                _ => {
                    return Err(ParseError::new(
                        format!("expected alias name after AS, got {:?}", tok.kind),
                        tok.span,
                    ));
                }
            }
        } else if matches!(&expr, Expr::Function{name,..} if name=="CASE")
            || matches!(
                &expr,
                Expr::PatternComprehension { .. } | Expr::ListComprehension { .. }
            )
            || matches!(&expr,Expr::Function{args,..} if args.iter().any(|a|matches!(a,Expr::Literal(_)|Expr::List(_))))
        {
            let end = self.lexer.peek()?.span.start;
            Some(self.lexer.input[start..end].trim_end().to_owned())
        } else {
            None
        };
        Ok(ReturnItem { expr, alias })
    }

    fn parse_order_item(&mut self) -> ParseResult<OrderItem> {
        let expr = self.parse_expr()?;
        let direction = if self.lexer.eat(&TokenKind::Keyword(Keyword::Desc))? {
            SortDir::Desc
        } else {
            self.lexer.eat(&TokenKind::Keyword(Keyword::Asc))?;
            SortDir::Asc
        };
        Ok(OrderItem { expr, direction })
    }

    // --- SET and DELETE helpers ---

    fn parse_assignment_list(&mut self) -> ParseResult<Vec<Assignment>> {
        let mut assignments = self.parse_assignment()?;
        while self.lexer.eat(&TokenKind::Comma)? {
            assignments.extend(self.parse_assignment()?);
        }
        Ok(assignments)
    }

    fn parse_assignment(&mut self) -> ParseResult<Vec<Assignment>> {
        let tok = self.lexer.next_token()?;
        let var = match tok.kind {
            TokenKind::Ident(name) => name.to_string(),
            _ => {
                return Err(ParseError::new(
                    format!("expected variable name in SET, got {:?}", tok.kind),
                    tok.span,
                ));
            }
        };
        if self.lexer.eat(&TokenKind::Plus)? {
            self.lexer.expect(&TokenKind::Eq)?;
            return Ok(self
                .parse_prop_map()?
                .into_iter()
                .map(|(property, value)| Assignment {
                    var: var.clone(),
                    property,
                    value,
                    on_create: None,
                })
                .collect());
        }
        self.lexer.expect(&TokenKind::Dot)?;
        let prop_tok = self.lexer.next_token()?;
        let property = match prop_tok.kind {
            TokenKind::Ident(name) => name.to_string(),
            _ => {
                return Err(ParseError::new(
                    format!("expected property name after '.', got {:?}", prop_tok.kind),
                    prop_tok.span,
                ));
            }
        };
        self.lexer.expect(&TokenKind::Eq)?;
        let value = self.parse_expr()?;
        Ok(vec![Assignment {
            on_create: None,
            var,
            property,
            value,
        }])
    }

    fn parse_remove_items(&mut self) -> ParseResult<Vec<RemoveItem>> {
        let mut items = vec![self.parse_remove_item()?];
        while self.lexer.eat(&TokenKind::Comma)? {
            items.push(self.parse_remove_item()?);
        }
        Ok(items)
    }

    fn parse_remove_item(&mut self) -> ParseResult<RemoveItem> {
        let tok = self.lexer.next_token()?;
        let var = match tok.kind {
            TokenKind::Ident(name) => name.to_string(),
            _ => {
                return Err(ParseError::new(
                    format!("expected variable name in REMOVE, got {:?}", tok.kind),
                    tok.span,
                ));
            }
        };
        let sep = self.lexer.next_token()?;
        match sep.kind {
            TokenKind::Dot => {
                let prop_tok = self.lexer.next_token()?;
                match prop_tok.kind {
                    TokenKind::Ident(name) => Ok(RemoveItem::Property {
                        var,
                        property: name.to_string(),
                    }),
                    _ => Err(ParseError::new(
                        format!("expected property name after '.', got {:?}", prop_tok.kind),
                        prop_tok.span,
                    )),
                }
            }
            TokenKind::Colon => {
                let label_tok = self.lexer.next_token()?;
                match label_tok.kind {
                    TokenKind::Ident(name) => Ok(RemoveItem::Label {
                        var,
                        label: name.to_string(),
                    }),
                    _ => Err(ParseError::new(
                        format!("expected label name after ':', got {:?}", label_tok.kind),
                        label_tok.span,
                    )),
                }
            }
            _ => Err(ParseError::new(
                format!(
                    "expected '.' (property) or ':' (label) in REMOVE, got {:?}",
                    sep.kind
                ),
                sep.span,
            )),
        }
    }

    fn parse_var_list(&mut self) -> ParseResult<Vec<String>> {
        let mut vars = vec![];
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::Ident(name) => vars.push(name.to_string()),
            _ => {
                return Err(ParseError::new(
                    format!("expected variable name in DELETE, got {:?}", tok.kind),
                    tok.span,
                ));
            }
        }
        while self.lexer.eat(&TokenKind::Comma)? {
            let tok = self.lexer.next_token()?;
            match tok.kind {
                TokenKind::Ident(name) => vars.push(name.to_string()),
                _ => {
                    return Err(ParseError::new(
                        format!("expected variable name in DELETE, got {:?}", tok.kind),
                        tok.span,
                    ));
                }
            }
        }
        Ok(vars)
    }

    fn parse_duration(&mut self) -> ParseResult<Duration> {
        let tok = self.lexer.next_token()?;
        let value = match tok.kind {
            TokenKind::Integer(n) => n,
            _ => {
                return Err(ParseError::new(
                    format!("expected integer for duration, got {:?}", tok.kind),
                    tok.span,
                ));
            }
        };

        let unit_tok = self.lexer.next_token()?;
        let unit = match &unit_tok.kind {
            TokenKind::Ident(s) => *s,
            TokenKind::Keyword(_) => {
                return Err(ParseError::new(
                    format!("expected duration unit (s, ms, m), got {:?}", unit_tok.kind),
                    unit_tok.span,
                ));
            }
            _ => {
                return Err(ParseError::new(
                    format!("expected duration unit (s, ms, m), got {:?}", unit_tok.kind),
                    unit_tok.span,
                ));
            }
        };

        let duration = match unit {
            "s" => Duration::from_secs(value as u64),
            "ms" => Duration::from_millis(value as u64),
            "m" => Duration::from_secs(value as u64 * 60),
            _ => {
                return Err(ParseError::new(
                    format!("unknown duration unit: '{unit}', expected s, ms, or m"),
                    unit_tok.span,
                ));
            }
        };

        // Enforce minimum 500ms
        if duration < Duration::from_millis(500) {
            return Err(ParseError::new(
                format!(
                    "subscription interval must be at least 500ms, got {}ms",
                    duration.as_millis()
                ),
                tok.span,
            ));
        }

        Ok(duration)
    }
}

/// Whether `pattern` contains a relationship (directly or inside a path).
///
/// Used to reject `MATCH` patterns containing a relationship from the
/// `MATCH ... MERGE ...` fold (see [`Parser::parse_match_then_merge`]).
fn pattern_contains_relationship(pattern: &Pattern) -> bool {
    match pattern {
        Pattern::Rel { .. } => true,
        Pattern::Path(elements) => elements.iter().any(pattern_contains_relationship),
        Pattern::Node { .. } => false,
    }
}

/// Collect the variables that some node pattern in `patterns` pins down with at
/// least one property — the variables whose storage key a MERGE can derive.
fn property_identified_vars(patterns: &[Pattern], identified: &mut Vec<String>) {
    for pattern in patterns {
        match pattern {
            Pattern::Node {
                var: Some(var),
                props,
                ..
            } if !props.is_empty() => {
                if !identified.iter().any(|v| v == var) {
                    identified.push(var.clone());
                }
            }
            Pattern::Path(elements) => property_identified_vars(elements, identified),
            Pattern::Node { .. } | Pattern::Rel { .. } => {}
        }
    }
}

/// Walk `pattern` and record, in `missing`, the first node it contains that no
/// property-identified node pattern pins down.
fn find_unidentified_node(pattern: &Pattern, identified: &[String], missing: &mut Option<String>) {
    match pattern {
        Pattern::Node { var, props, .. } => {
            if !props.is_empty() || missing.is_some() {
                return;
            }
            match var {
                Some(var) if identified.iter().any(|v| v == var) => {}
                Some(var) => *missing = Some(format!("`{var}`")),
                None => *missing = Some("an endpoint without a variable".to_string()),
            }
        }
        Pattern::Path(elements) => {
            for element in elements {
                find_unidentified_node(element, identified, missing);
            }
        }
        Pattern::Rel { .. } => {}
    }
}

/// Require every node pattern in a folded `MATCH ... MERGE ...` pattern list to be
/// property-identified.
///
/// A MERGE derives a row's storage key from the pattern's properties; a bare
/// `(a)` therefore has no key to derive, and the MERGE would be unable to refer
/// to the row the MATCH selected. Fail loud with the shape that works instead of
/// planning an upsert against an arbitrary row.
fn ensure_merge_endpoints_identified(patterns: &[Pattern], span: Span) -> ParseResult<()> {
    let mut identified = Vec::new();
    property_identified_vars(patterns, &mut identified);
    let mut missing = None;
    for pattern in patterns {
        find_unidentified_node(pattern, &identified, &mut missing);
    }
    match missing {
        None => Ok(()),
        Some(what) => Err(ParseError::new(
            format!(
                "MERGE after MATCH: {what} has no properties to identify it, so the merged \
                 endpoint cannot be bound to a row the MATCH selected. Give every merged \
                 endpoint the properties that select it, e.g. `MATCH (a:Person {{id: $x}}), \
                 (b:Person {{id: $y}}) MERGE (a)-[:KNOWS {{since: $t}}]->(b)`"
            ),
            span,
        )),
    }
}

/// Fold two prebound nodes into their named path without dropping either predicate.
fn fold_path_endpoints(pattern: &mut Vec<Pattern>) {
    let [first @ Pattern::Node { var: Some(a), .. }, second @ Pattern::Node { var: Some(b), .. }, Pattern::Path(parts)] =
        pattern.as_slice()
    else {
        return;
    };
    let [Pattern::Node {
        var: Some(x),
        label: None,
        props: px,
    }, rel, Pattern::Node {
        var: Some(y),
        label: None,
        props: py,
    }] = parts.as_slice()
    else {
        return;
    };
    if !px.is_empty() || !py.is_empty() || a == b {
        return;
    }
    let (src, dst) = if a == x && b == y {
        (first, second)
    } else if a == y && b == x {
        (second, first)
    } else {
        return;
    };
    *pattern = vec![Pattern::Path(vec![src.clone(), rel.clone(), dst.clone()])];
}

// The BFS projects only reachable endpoints. A matched path is non-null
// even when its length is zero. Keep the depth private to projection.
fn project_depth(expr: &mut Expr, path: &str) -> bool {
    match expr {
        Expr::Function { name, args }
            if name.eq_ignore_ascii_case("length")
                && matches!(args.as_slice(),[Expr::Var(v)] if v==path) =>
        {
            *expr = Expr::Function {
                name: " path_depth".into(),
                args: vec![],
            };
            true
        }
        Expr::IsNull(v) | Expr::IsNotNull(v) if matches!(v.as_ref(),Expr::Var(n) if n==path) => {
            *expr = Expr::Literal(Literal::Bool(matches!(expr, Expr::IsNotNull(_))));
            true
        }
        Expr::Comparison { left, right, .. } | Expr::Arithmetic { left, right, .. } => {
            project_depth(left, path) | project_depth(right, path)
        }
        Expr::Function { args, .. } => args
            .iter_mut()
            .fold(false, |seen, e| project_depth(e, path) | seen),
        _ => false,
    }
}

/// A fixed-length named path is a projection of its alternating node and
/// relationship bindings. Expand a bounded exact repetition before planning.
fn project_path(
    elements: &mut Vec<Pattern>,
    name: &str,
    shortest: bool,
    clause: &mut ReturnClause,
) {
    if shortest {
        for item in &mut clause.items {
            let original = item.expr.clone();
            if project_depth(&mut item.expr, name) {
                item.alias
                    .get_or_insert_with(|| crate::executor::expand::expr_to_column_name(&original));
                item.expr = Expr::Function {
                    name: " shortest_length".into(),
                    args: vec![item.expr.clone()],
                };
            }
        }
        return;
    }
    if let [_, Pattern::Rel {
        length_range: Some((min, Some(max))),
        var: None,
        ..
    }, _] = elements.as_slice()
    {
        if min == max && (1..=crate::planner::physical::MAX_VAR_HOPS).contains(min) {
            let n = *min;
            let mut rel = elements[1].clone();
            if let Pattern::Rel { length_range, .. } = &mut rel {
                *length_range = None;
            }
            let last = elements[2].clone();
            elements.truncate(1);
            for index in 0..n {
                elements.push(rel.clone());
                elements.push(if index + 1 == n {
                    last.clone()
                } else {
                    Pattern::Node {
                        var: None,
                        label: None,
                        props: vec![],
                    }
                });
            }
        }
    }
    let mut args = vec![];
    for (i, part) in elements.iter_mut().enumerate() {
        let var = match part {
            Pattern::Node { var, .. }
            | Pattern::Rel {
                var,
                length_range: None,
                ..
            } => var,
            _ => return,
        };
        args.push(Expr::Var(
            var.get_or_insert_with(|| format!(" path{i}")).clone(),
        ));
    }
    let path = Expr::Function {
        name: " path".into(),
        args,
    };
    for item in &mut clause.items {
        let original = item.expr.clone();
        item.expr = crate::engine::subst_var_expr(original.clone(), name, &path);
        if original != item.expr && item.alias.is_none() {
            item.alias = Some(crate::executor::expand::expr_to_column_name(&original));
        }
    }
}

/// Parse a complete Cypher statement from source text.
pub fn parse(input: &str) -> ParseResult<Statement> {
    let mut parser = Parser::new(input);
    let statement = if parser.lexer.peek()?.kind == TokenKind::Keyword(Keyword::With) {
        let with_pipeline = Some(parser.parse_with_pipeline()?);
        Statement::Unwind {
            expr: Expr::List(vec![Expr::Literal(Literal::Integer(1))]),
            var: ":seed".into(),
            with_pipeline,
            write: None,
            return_clause: parser.parse_return_clause()?,
        }
    } else if parser.lexer.eat(&TokenKind::Keyword(Keyword::Call))? {
        if !parser.lexer.eat(&TokenKind::LBrace)? {
            let namespace = parser.parse_label_name()?;
            parser.lexer.expect(&TokenKind::Dot)?;
            let proc = parser.parse_label_name()?;
            parser.lexer.expect(&TokenKind::LParen)?;
            parser.lexer.expect(&TokenKind::RParen)?;
            let expected = match (namespace.as_str(), proc.as_str()) {
                ("db", "labels") => "label",
                ("db", "relationshipTypes") => "relationshipType",
                _ => {
                    return Err(ParseError::new(
                        "unknown procedure",
                        parser.lexer.peek()?.span,
                    ))
                }
            };
            if !parser.eat_word("YIELD")? {
                return Err(ParseError::new(
                    "unsupported Cypher clause: Keyword(Call)",
                    parser.lexer.peek()?.span,
                ));
            }
            let var = parser.parse_label_name()?;
            if var != expected {
                return Err(ParseError::new(
                    "invalid procedure yield column",
                    parser.lexer.peek()?.span,
                ));
            }
            Statement::Unwind {
                expr: Expr::Function {
                    name: format!("{namespace}.{proc}"),
                    args: vec![],
                },
                var,
                with_pipeline: None,
                write: None,
                return_clause: parser.parse_return_clause()?,
            }
        } else {
            let inner = parse_union(&mut parser)?;
            parser.lexer.expect(&TokenKind::RBrace)?;
            // An uncorrelated subquery runs once against a single empty binding.
            let outer = Statement::Return {
                return_clause: ReturnClause {
                    items: vec![],
                    distinct: false,
                    order_by: vec![],
                    skip: 0,
                    limit: None,
                },
            };
            Statement::CallSubquery {
                outer: Box::new(outer),
                imports: vec![],
                inner: Box::new(inner),
                return_clause: parser.optional_return()?,
            }
        }
    } else {
        parse_union(&mut parser)?
    };
    let tok = parser.lexer.next_token()?;
    if tok.kind != TokenKind::Eof {
        let message = match &tok.kind {
            TokenKind::Keyword(Keyword::With) | TokenKind::Keyword(Keyword::Unwind) => {
                format!("unsupported Cypher clause: {:?}", tok.kind)
            }
            _ => format!("unexpected token after statement: {:?}", tok.kind),
        };
        return Err(ParseError::new(message, tok.span));
    }
    Ok(statement)
}

fn parse_union(parser: &mut Parser<'_>) -> ParseResult<Statement> {
    let first = parser.parse_statement()?;
    let mut arms = vec![first];
    let mut union_all = false;
    while parser.lexer.peek()?.kind == TokenKind::Keyword(Keyword::Union) {
        parser.lexer.next_token()?;
        let this_all = parser.lexer.eat(&TokenKind::Keyword(Keyword::All))?;
        if arms.len() > 1 && this_all != union_all {
            let pos = parser.lexer.pos();
            return Err(ParseError::new(
                "cannot mix UNION and UNION ALL in one query".to_string(),
                Span {
                    start: pos,
                    end: pos,
                },
            ));
        }
        union_all = this_all;
        arms.push(parser.parse_statement()?);
    }
    if arms.len() == 1 {
        Ok(arms.pop().expect("one arm"))
    } else {
        Ok(Statement::Union {
            arms,
            all: union_all,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- Node patterns ---

    #[test]
    fn parse_empty_node() {
        let stmt = parse("CREATE ()").unwrap();
        if let Statement::Create { patterns, .. } = stmt {
            assert_eq!(
                patterns[0],
                Pattern::Node {
                    var: None,
                    label: None,
                    props: vec![]
                }
            );
        } else {
            panic!("expected Create");
        }
    }

    #[test]
    fn parse_node_with_var() {
        let stmt = parse("CREATE (n)").unwrap();
        if let Statement::Create { patterns, .. } = stmt {
            assert_eq!(
                patterns[0],
                Pattern::Node {
                    var: Some("n".into()),
                    label: None,
                    props: vec![]
                }
            );
        } else {
            panic!("expected Create");
        }
    }

    #[test]
    fn parse_node_with_label() {
        let stmt = parse("CREATE (n:Person)").unwrap();
        if let Statement::Create { patterns, .. } = stmt {
            assert_eq!(
                patterns[0],
                Pattern::Node {
                    var: Some("n".into()),
                    label: Some("Person".into()),
                    props: vec![],
                }
            );
        } else {
            panic!("expected Create");
        }
    }

    #[test]
    fn parse_node_with_props() {
        let stmt = parse("CREATE (n:Person {name: 'Alice', age: 30})").unwrap();
        if let Statement::Create { patterns, .. } = stmt {
            assert_eq!(
                patterns[0],
                Pattern::Node {
                    var: Some("n".into()),
                    label: Some("Person".into()),
                    props: vec![
                        (
                            "name".into(),
                            Expr::Literal(Literal::String("Alice".into()))
                        ),
                        ("age".into(), Expr::Literal(Literal::Integer(30))),
                    ],
                }
            );
        } else {
            panic!("expected Create");
        }
    }

    // --- Relationship patterns ---

    #[test]
    fn parse_outgoing_rel() {
        let stmt = parse("MATCH (a)-[:KNOWS]->(b) RETURN b").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            assert_eq!(pattern.len(), 1);
            if let Pattern::Path(elements) = &pattern[0] {
                assert_eq!(elements.len(), 3); // Node, Rel, Node
                assert!(matches!(
                    &elements[1],
                    Pattern::Rel {
                        direction: Direction::Out,
                        ..
                    }
                ));
            } else {
                panic!("expected Path");
            }
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_incoming_rel() {
        let stmt = parse("MATCH (a)<-[:KNOWS]-(b) RETURN a").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            if let Pattern::Path(elements) = &pattern[0] {
                assert!(matches!(
                    &elements[1],
                    Pattern::Rel {
                        direction: Direction::In,
                        ..
                    }
                ));
            } else {
                panic!("expected Path");
            }
        } else {
            panic!("expected Match");
        }
    }

    // --- Full MATCH statements ---

    #[test]
    fn parse_match_with_where() {
        let stmt = parse("MATCH (a:Person) WHERE a.age > 30 RETURN a.name").unwrap();
        if let Statement::Match { where_clause, .. } = stmt {
            assert!(where_clause.is_some());
            let wc = where_clause.unwrap();
            assert!(matches!(
                wc,
                Expr::Comparison {
                    op: CompareOp::Gt,
                    ..
                }
            ));
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_match_with_order_limit() {
        let stmt = parse("MATCH (a:Person) RETURN a.name ORDER BY a.age DESC LIMIT 10").unwrap();
        if let Statement::Match { return_clause, .. } = stmt {
            assert_eq!(return_clause.order_by.len(), 1);
            assert_eq!(return_clause.order_by[0].direction, SortDir::Desc);
            assert_eq!(return_clause.limit, Some(10));
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_match_return_distinct() {
        let stmt = parse("MATCH (a) RETURN DISTINCT a.name").unwrap();
        if let Statement::Match { return_clause, .. } = stmt {
            assert!(return_clause.distinct);
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_match_return_alias() {
        let stmt = parse("MATCH (a) RETURN a.name AS person_name").unwrap();
        if let Statement::Match { return_clause, .. } = stmt {
            assert_eq!(return_clause.items[0].alias, Some("person_name".into()));
        } else {
            panic!("expected Match");
        }
    }

    // --- CREATE ---

    #[test]
    fn parse_create_node() {
        let stmt = parse("CREATE (n:Person {name: 'Alice'})").unwrap();
        assert!(matches!(stmt, Statement::Create { .. }));
    }

    #[test]
    fn parse_create_edge() {
        let stmt = parse("CREATE (a)-[:KNOWS {since: 2020}]->(b)").unwrap();
        if let Statement::Create { patterns, .. } = stmt {
            assert!(matches!(&patterns[0], Pattern::Path(_)));
        } else {
            panic!("expected Create");
        }
    }

    #[test]
    fn parse_create_with_return_succeeds() {
        let stmt = parse("CREATE (n:Entity {entity_id: 'x'}) RETURN n").unwrap();
        if let Statement::Create {
            patterns,
            return_clause,
        } = stmt
        {
            assert_eq!(patterns.len(), 1, "expected one CREATE pattern");
            let rc = return_clause.expect("return_clause must be Some(_)");
            assert_eq!(rc.items.len(), 1, "expected one RETURN item");
            assert!(
                matches!(&rc.items[0].expr, crate::parser::Expr::Var(v) if v == "n"),
                "RETURN item must be variable 'n'"
            );
        } else {
            panic!("expected Create statement");
        }
    }

    // --- SET ---

    #[test]
    fn parse_set() {
        let stmt = parse("MATCH (n:Person) WHERE n.name = 'Alice' SET n.age = 31").unwrap();
        if let Statement::Set { assignments, .. } = stmt {
            assert_eq!(assignments.len(), 1);
            assert_eq!(assignments[0].var, "n");
            assert_eq!(assignments[0].property, "age");
        } else {
            panic!("expected Set");
        }
    }

    #[test]
    fn parse_set_with_trailing_return() {
        let stmt = parse("MATCH (n:Person) SET n.age = n.age + 1 RETURN n.age AS v").unwrap();
        match stmt {
            Statement::Set {
                assignments,
                return_clause,
                ..
            } => {
                assert_eq!(assignments.len(), 1);
                let return_clause = return_clause.expect("SET must carry its trailing RETURN");
                assert_eq!(return_clause.items.len(), 1);
                assert_eq!(return_clause.items[0].alias.as_deref(), Some("v"));
                assert!(
                    matches!(return_clause.items[0].expr, Expr::Property { ref var, .. } if var == "n")
                );
            }
            other => panic!("expected Set, got {other:?}"),
        }
    }

    #[test]
    fn parse_unwind_with_create_clause() {
        let stmt =
            parse("UNWIND $rows AS row CREATE (n:Person {name: row.name}) RETURN 1 AS v").unwrap();
        match stmt {
            Statement::Unwind {
                var,
                write: Some(inner),
                ..
            } => {
                assert_eq!(var, "row");
                assert!(
                    matches!(
                        *inner,
                        Statement::Create {
                            return_clause: Some(_),
                            ..
                        }
                    ),
                    "the update clause keeps its own trailing RETURN, got {inner:?}"
                );
            }
            other => panic!("expected a writing Unwind, got {other:?}"),
        }
    }

    #[test]
    fn parse_unwind_with_merge_clause() {
        let stmt = parse("UNWIND $rows AS row MERGE (n:Person {name: row.name})").unwrap();
        match stmt {
            Statement::Unwind {
                write: Some(inner), ..
            } => assert!(matches!(*inner, Statement::Merge { .. })),
            other => panic!("expected a writing Unwind, got {other:?}"),
        }
    }

    #[test]
    fn parse_match_then_merge_folds_the_match_nodes_into_the_merge() {
        let stmt = parse(
            "MATCH (a:Person {id: 1}), (b:Person {id: 2}) \
             MERGE (a)-[:KNOWS {since: 2024}]->(b) RETURN 1 AS v",
        )
        .unwrap();
        match stmt {
            Statement::Merge {
                patterns,
                return_clause,
                ..
            } => {
                assert_eq!(
                    patterns.len(),
                    3,
                    "the two matched nodes fold in ahead of the merged path"
                );
                assert!(matches!(patterns[2], Pattern::Path(_)));
                assert!(return_clause.is_some());
            }
            other => panic!("expected Merge, got {other:?}"),
        }
    }

    #[test]
    fn parse_match_then_merge_requires_identifying_properties() {
        let err = parse("MATCH (a:Person), (b:Person) MERGE (a)-[:KNOWS]->(b)").unwrap_err();
        assert!(
            err.message.contains("has no properties to identify it"),
            "expected the boundary explained, got: {}",
            err.message
        );
    }

    #[test]
    fn parse_match_then_merge_rejects_a_match_relationship() {
        let err =
            parse("MATCH (a:Person {id: 1})-[:KNOWS]->(b:Person {id: 2}) MERGE (a)-[:LIKES]->(b)")
                .unwrap_err();
        assert!(
            err.message.contains("node-only MATCH patterns"),
            "expected a loud rejection, got: {}",
            err.message
        );
    }

    #[test]
    fn parse_match_then_merge_rejects_a_match_where_clause() {
        let err =
            parse("MATCH (a:Person {id: 1}) WHERE a.age > 30 MERGE (a)-[:KNOWS]->(a)").unwrap_err();
        assert!(
            err.message.contains("does not support a WHERE clause"),
            "expected a loud rejection, got: {}",
            err.message
        );
    }

    // --- REMOVE ---

    #[test]
    fn parse_remove_property() {
        let stmt = parse("MATCH (n:Person) WHERE n.name = 'Alice' REMOVE n.age").unwrap();
        if let Statement::Remove { items, .. } = stmt {
            assert_eq!(items.len(), 1);
            match &items[0] {
                RemoveItem::Property { var, property } => {
                    assert_eq!(var, "n");
                    assert_eq!(property, "age");
                }
                other => panic!("expected Property remove item, got {other:?}"),
            }
        } else {
            panic!("expected Remove");
        }
    }

    #[test]
    fn parse_remove_label() {
        let stmt = parse("MATCH (n:Person) REMOVE n:Person").unwrap();
        if let Statement::Remove { items, .. } = stmt {
            assert_eq!(items.len(), 1);
            match &items[0] {
                RemoveItem::Label { var, label } => {
                    assert_eq!(var, "n");
                    assert_eq!(label, "Person");
                }
                other => panic!("expected Label remove item, got {other:?}"),
            }
        } else {
            panic!("expected Remove");
        }
    }

    // --- DELETE ---

    #[test]
    fn parse_delete() {
        let stmt = parse("MATCH (n:Person) WHERE n.name = 'Alice' DELETE n").unwrap();
        if let Statement::Delete {
            detach, variables, ..
        } = stmt
        {
            assert!(!detach);
            assert_eq!(variables, vec!["n"]);
        } else {
            panic!("expected Delete");
        }
    }

    #[test]
    fn parse_detach_delete() {
        let stmt = parse("MATCH (n:Person) DETACH DELETE n").unwrap();
        if let Statement::Delete { detach, .. } = stmt {
            assert!(detach);
        } else {
            panic!("expected Delete");
        }
    }

    // --- Expressions ---

    #[test]
    fn parse_boolean_logic() {
        let stmt = parse("MATCH (a) WHERE a.x = 1 AND a.y = 2 OR a.z = 3 RETURN a").unwrap();
        if let Statement::Match {
            where_clause: Some(expr),
            ..
        } = stmt
        {
            // OR has lower precedence, so top-level is Or.
            assert!(matches!(expr, Expr::Or(_, _)));
        } else {
            panic!("expected Match with where");
        }
    }

    #[test]
    fn parse_function_call() {
        let stmt = parse("MATCH (a) RETURN count(a)").unwrap();
        if let Statement::Match { return_clause, .. } = stmt {
            assert!(matches!(
                &return_clause.items[0].expr,
                Expr::Function { name, .. } if name == "count"
            ));
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_is_null() {
        let stmt = parse("MATCH (a) WHERE a.name IS NULL RETURN a").unwrap();
        if let Statement::Match {
            where_clause: Some(expr),
            ..
        } = stmt
        {
            assert!(matches!(expr, Expr::IsNull(_)));
        } else {
            panic!("expected Match with IS NULL");
        }
    }

    #[test]
    fn parse_is_not_null() {
        let stmt = parse("MATCH (a) WHERE a.name IS NOT NULL RETURN a").unwrap();
        if let Statement::Match {
            where_clause: Some(expr),
            ..
        } = stmt
        {
            assert!(matches!(expr, Expr::IsNotNull(_)));
        } else {
            panic!("expected Match with IS NOT NULL");
        }
    }

    // --- Multi-hop path ---

    #[test]
    fn parse_multi_hop_path() {
        let stmt = parse("MATCH (a)-[:KNOWS]->(b)-[:WORKS_AT]->(c) RETURN c.name").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            if let Pattern::Path(elems) = &pattern[0] {
                assert_eq!(elems.len(), 5); // Node, Rel, Node, Rel, Node
            } else {
                panic!("expected Path");
            }
        } else {
            panic!("expected Match");
        }
    }

    // --- Error cases ---

    #[test]
    fn parse_error_missing_return() {
        let err = parse("MATCH (a)").unwrap_err();
        assert!(err.message.contains("expected"));
    }

    #[test]
    fn parse_error_unclosed_node() {
        let err = parse("MATCH (a RETURN a").unwrap_err();
        assert!(err.message.contains("expected"));
    }

    // --- Additional coverage ---

    #[test]
    fn parse_multiple_patterns() {
        let stmt = parse("MATCH (a:Person), (b:Company) RETURN a, b").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            assert_eq!(pattern.len(), 2);
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_multiple_set_assignments() {
        let stmt = parse("MATCH (n) SET n.x = 1, n.y = 2").unwrap();
        if let Statement::Set { assignments, .. } = stmt {
            assert_eq!(assignments.len(), 2);
        } else {
            panic!("expected Set");
        }
    }

    #[test]
    fn parse_multiple_delete_vars() {
        let stmt = parse("MATCH (a)-[r]->(b) DELETE a, r, b").unwrap();
        if let Statement::Delete { variables, .. } = stmt {
            assert_eq!(variables, vec!["a", "r", "b"]);
        } else {
            panic!("expected Delete");
        }
    }

    #[test]
    fn parse_undirected_relationship() {
        let stmt = parse("MATCH (a)-[:KNOWS]-(b) RETURN b").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            if let Pattern::Path(elems) = &pattern[0] {
                assert!(matches!(
                    &elems[1],
                    Pattern::Rel {
                        direction: Direction::Both,
                        ..
                    }
                ));
            } else {
                panic!("expected Path");
            }
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_named_relationship() {
        let stmt = parse("MATCH (a)-[r:KNOWS]->(b) RETURN r").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            if let Pattern::Path(elems) = &pattern[0] {
                if let Pattern::Rel { var, rel_type, .. } = &elems[1] {
                    assert_eq!(var, &Some("r".into()));
                    assert_eq!(rel_type, &Some("KNOWS".into()));
                } else {
                    panic!("expected Rel");
                }
            } else {
                panic!("expected Path");
            }
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_incoming_relationship_full() {
        // <-[:KNOWS]- requires standalone [ after <-
        let stmt = parse("MATCH (a)<-[:KNOWS]-(b) RETURN a").unwrap();
        assert!(matches!(stmt, Statement::Match { .. }));
    }

    #[test]
    fn parse_empty_prop_map() {
        let stmt = parse("CREATE (n:Person {})").unwrap();
        if let Statement::Create { patterns, .. } = stmt {
            if let Pattern::Node { props, .. } = &patterns[0] {
                assert!(props.is_empty());
            } else {
                panic!("expected Node");
            }
        } else {
            panic!("expected Create");
        }
    }

    #[test]
    fn parse_multiple_return_items() {
        let stmt = parse("MATCH (a)-[:KNOWS]->(b) RETURN a.name, b.name, a.age").unwrap();
        if let Statement::Match { return_clause, .. } = stmt {
            assert_eq!(return_clause.items.len(), 3);
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_nested_parens_in_expr() {
        let stmt = parse("MATCH (a) WHERE (a.x + 1) * 2 > 10 RETURN a").unwrap();
        assert!(matches!(
            stmt,
            Statement::Match {
                where_clause: Some(_),
                ..
            }
        ));
    }

    #[test]
    fn parse_float_in_where() {
        let stmt = parse("MATCH (a) WHERE a.score > 3.25 RETURN a").unwrap();
        assert!(matches!(
            stmt,
            Statement::Match {
                where_clause: Some(_),
                ..
            }
        ));
    }

    // --- T1 mitigation: expression depth limit ---

    #[test]
    fn parse_deeply_nested_parens_errors() {
        // Build ((((...))))-deep nesting past the limit.
        let depth = MAX_EXPR_DEPTH + 1;
        let opens: String = "(".repeat(depth);
        let closes: String = ")".repeat(depth);
        let query = format!("MATCH (a) WHERE {}a.x{} > 1 RETURN a", opens, closes);
        let err = parse(&query).unwrap_err();
        assert!(
            err.message.contains("nesting depth"),
            "expected depth error, got: {}",
            err.message
        );
    }

    #[test]
    fn parse_at_max_depth_succeeds() {
        // Exactly at the limit should still work.
        // Use fewer parens since each parse_expr call counts as one depth.
        let depth = 30; // Well under 64
        let opens: String = "(".repeat(depth);
        let closes: String = ")".repeat(depth);
        let query = format!("MATCH (a) WHERE {}1{} > 0 RETURN a", opens, closes);
        assert!(parse(&query).is_ok(), "should succeed at depth {}", depth);
    }

    #[test]
    fn parse_chained_not_depth_limit() {
        // Chain NOT operators past the limit.
        let nots = "NOT ".repeat(MAX_EXPR_DEPTH + 1);
        let query = format!("MATCH (a) WHERE {}a.x = 1 RETURN a", nots);
        let err = parse(&query).unwrap_err();
        assert!(
            err.message.contains("nesting depth"),
            "expected depth error, got: {}",
            err.message
        );
    }

    // --- SUBSCRIBE / UNSUBSCRIBE ---

    #[test]
    fn parse_graph_subscribe_match() {
        let stmt = parse("SUBSCRIBE MATCH (u:User)-[:FOLLOWS]->(f) RETURN u, f").unwrap();
        match stmt {
            Statement::Subscribe {
                interval, delta, ..
            } => {
                assert!(interval.is_none());
                assert!(!delta);
            }
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_graph_subscribe_every_delta() {
        let stmt = parse("SUBSCRIBE MATCH (u:User) RETURN u EVERY 5 s DELTA").unwrap();
        match stmt {
            Statement::Subscribe {
                interval, delta, ..
            } => {
                assert_eq!(interval, Some(Duration::from_secs(5)));
                assert!(delta);
            }
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_graph_subscribe_rejects_create() {
        assert!(parse("SUBSCRIBE CREATE (u:User {name: 'test'})").is_err());
    }

    #[test]
    fn existing_match_still_parses() {
        let stmt = parse("MATCH (u:User) RETURN u").unwrap();
        assert!(matches!(stmt, Statement::Match { .. }));
    }

    #[test]
    fn parse_unsubscribe_bare() {
        let stmt = parse("UNSUBSCRIBE").unwrap();
        assert!(matches!(stmt, Statement::Unsubscribe { stream_id: None }));
    }

    #[test]
    fn parse_unsubscribe_with_id() {
        let stmt = parse("UNSUBSCRIBE 42").unwrap();
        match stmt {
            Statement::Unsubscribe { stream_id } => {
                assert_eq!(stream_id, Some(42));
            }
            _ => panic!("expected Unsubscribe"),
        }
    }

    #[test]
    fn parse_subscribe_every_ms() {
        let stmt = parse("SUBSCRIBE MATCH (n) RETURN n EVERY 500 ms").unwrap();
        match stmt {
            Statement::Subscribe { interval, .. } => {
                assert_eq!(interval, Some(Duration::from_millis(500)));
            }
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_subscribe_every_minutes() {
        let stmt = parse("SUBSCRIBE MATCH (n) RETURN n EVERY 2 m").unwrap();
        match stmt {
            Statement::Subscribe { interval, .. } => {
                assert_eq!(interval, Some(Duration::from_secs(120)));
            }
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_subscribe_rejects_short_interval() {
        let err = parse("SUBSCRIBE MATCH (n) RETURN n EVERY 100 ms").unwrap_err();
        assert!(
            err.message.contains("at least 500ms"),
            "expected minimum interval error, got: {}",
            err.message
        );
    }

    // --- Variable-length path parsing ---

    #[test]
    fn ldbc_minimum_hops_and_quoted_names() {
        let stmt = parse("MATCH (a)-[:REPLY_OF*0..]->(b) RETURN b").unwrap();
        let Statement::Match { pattern, .. } = stmt else {
            panic!()
        };
        let Pattern::Path(path) = &pattern[0] else {
            panic!()
        };
        assert!(matches!(
            path[1],
            Pattern::Rel {
                length_range: Some((0, None)),
                ..
            }
        ));
        let stmt = parse("MATCH (a)-[`predicate`]-(b) RETURN `predicate`").unwrap();
        assert_eq!(
            stmt,
            parse("MATCH (a)-[predicate]-(b) RETURN predicate").unwrap()
        );
        assert!(parse("MATCH (a)-[:REL*1..oops]->(b) RETURN b").is_err());
        assert!(parse("MATCH (a)-[:REL*4294967296..]->(b) RETURN b").is_err());
        assert!(parse("MATCH (a:`Bad:Label`) RETURN a").is_err());
    }

    #[test]
    fn parse_varpath_unbounded() {
        let stmt = parse("MATCH (a)-[*]->(b) RETURN b").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            if let Pattern::Path(elems) = &pattern[0] {
                if let Pattern::Rel { length_range, .. } = &elems[1] {
                    assert_eq!(*length_range, Some((1, None)));
                } else {
                    panic!("expected Rel");
                }
            } else {
                panic!("expected Path");
            }
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_varpath_exact() {
        let stmt = parse("MATCH (a)-[*3]->(b) RETURN b").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            if let Pattern::Path(elems) = &pattern[0] {
                if let Pattern::Rel { length_range, .. } = &elems[1] {
                    assert_eq!(*length_range, Some((3, Some(3))));
                } else {
                    panic!("expected Rel");
                }
            } else {
                panic!("expected Path");
            }
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_varpath_range() {
        let stmt = parse("MATCH (a)-[:KNOWS*1..5]->(b) RETURN b").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            if let Pattern::Path(elems) = &pattern[0] {
                if let Pattern::Rel {
                    rel_type,
                    length_range,
                    ..
                } = &elems[1]
                {
                    assert_eq!(rel_type, &Some("KNOWS".to_string()));
                    assert_eq!(*length_range, Some((1, Some(5))));
                } else {
                    panic!("expected Rel");
                }
            } else {
                panic!("expected Path");
            }
        } else {
            panic!("expected Match");
        }
    }

    // --- Path assignment ---

    #[test]
    fn parse_path_assignment() {
        let stmt = parse("MATCH path = (a:Person)-[:KNOWS]->(b) RETURN b.name").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            assert_eq!(pattern.len(), 1);
            assert!(matches!(&pattern[0], Pattern::Path(_)));
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn parse_shortest_path() {
        let stmt = parse("MATCH p = shortestPath((a)-[:KNOWS*1..5]->(b)) RETURN b").unwrap();
        if let Statement::Match { pattern, .. } = stmt {
            assert_eq!(pattern.len(), 1);
            if let Pattern::Path(elems) = &pattern[0] {
                assert_eq!(elems.len(), 3);
                if let Pattern::Rel { length_range, .. } = &elems[1] {
                    assert_eq!(*length_range, Some((1, Some(5))));
                } else {
                    panic!("expected Rel");
                }
            } else {
                panic!("expected Path");
            }
        } else {
            panic!("expected Match");
        }
    }

    // --- DISTINCT in function calls ---

    #[test]
    fn parse_collect_distinct_marks_aggregate_argument() {
        let stmt = parse("MATCH (a)-[:KNOWS]->(b) RETURN collect(DISTINCT b.name)").unwrap();
        let Statement::Match { return_clause, .. } = stmt else {
            panic!("expected MATCH statement");
        };
        let Expr::Function { name, args } = &return_clause.items[0].expr else {
            panic!("expected collect function");
        };
        assert_eq!(name, "collect");
        assert!(matches!(args.first(), Some(Expr::Distinct(_))));
    }

    // --- Negative pattern in WHERE ---

    #[test]
    fn parse_not_pattern_in_where() {
        let stmt = parse(
            "MATCH (a:Person), (b:Person) \
             WHERE NOT (a)-[:FOLLOWS]->(b) AND b.name <> 'Alice' \
             RETURN b.name",
        )
        .unwrap();

        let Statement::Match {
            where_clause: Some(where_clause),
            ..
        } = stmt
        else {
            panic!("expected MATCH with WHERE clause");
        };

        let Expr::And(left, right) = where_clause else {
            panic!("expected conjunction in WHERE clause");
        };
        match *left {
            Expr::PatternPredicate {
                start_var,
                hops,
                negated,
            } => {
                assert_eq!(start_var, "a");
                assert!(negated);
                assert_eq!(hops.len(), 1);
                assert_eq!(hops[0].rel_type.as_deref(), Some("FOLLOWS"));
            }
            other => panic!("expected NOT pattern predicate, got {other:?}"),
        }
        assert!(matches!(*right, Expr::Comparison { .. }));
    }

    // --- MERGE: node patterns ---

    #[test]
    fn parse_merge_node_succeeds() {
        let stmt = parse("MERGE (n:Entity {entity_id: 'x'}) RETURN n").unwrap();
        match stmt {
            Statement::Merge {
                patterns,
                set_clause,
                return_clause,
            } => {
                assert_eq!(patterns.len(), 1);
                assert!(matches!(
                    &patterns[0],
                    Pattern::Node {
                        label: Some(l),
                        ..
                    } if l == "Entity"
                ));
                assert!(set_clause.is_empty());
                assert!(return_clause.is_some());
            }
            _ => panic!("expected Merge"),
        }
    }

    #[test]
    fn parse_merge_node_unlabeled_succeeds() {
        let stmt = parse("MERGE (n) RETURN n").unwrap();
        assert!(matches!(stmt, Statement::Merge { .. }));
    }

    #[test]
    fn parse_unsupported_keyword_errors() {
        let err = parse("UPSERT (n:Entity)").unwrap_err();
        assert!(
            err.message.contains("unsupported statement keyword"),
            "expected 'unsupported statement keyword', got: {}",
            err.message
        );
    }

    #[test]
    fn parse_parameters_as_explicit_parameter_exprs() {
        let stmt = parse("MATCH (n:Person {name: $name}) WHERE n.age >= $age RETURN n").unwrap();
        if let Statement::Match {
            pattern,
            where_clause,
            ..
        } = stmt
        {
            let Pattern::Node { props, .. } = &pattern[0] else {
                panic!("expected node pattern")
            };
            assert!(matches!(&props[0].1, Expr::Parameter(name) if name == "name"));
            assert!(
                matches!(where_clause.unwrap(), Expr::Comparison { right, .. } if matches!(*right, Expr::Parameter(ref name) if name == "age"))
            );
        } else {
            panic!("expected Match");
        }
    }

    #[test]
    fn unsupported_clauses_return_explicit_errors() {
        for (query, expected) in [
            (
                "OPTIONAL MATCH (n) RETURN n",
                "unsupported statement keyword: Keyword(Optional)",
            ),
            (
                "MATCH (n) RETURN n WITH n RETURN n",
                "unsupported Cypher clause: Keyword(With)",
            ),
            (
                // Bare top-level CALL (a stored-procedure call, not a `CALL {}`
                // subquery) is still unsupported.
                "CALL db.labels()",
                "unsupported Cypher clause: Keyword(Call)",
            ),
            (
                "LOAD CSV FROM 'file:///people.csv' AS row RETURN row",
                "unsupported Cypher clause: Keyword(Load)",
            ),
        ] {
            let err = parse(query).unwrap_err();
            assert!(
                err.message.contains(expected),
                "{query} should mention {expected}, got: {}",
                err.message
            );
        }
    }

    #[test]
    fn parse_call_subquery_correlated_returning() {
        let stmt =
            parse("MATCH (p:Person) CALL { WITH p RETURN p.age AS a } RETURN p.name, a").unwrap();
        match stmt {
            Statement::CallSubquery {
                outer,
                imports,
                inner,
                return_clause,
            } => {
                assert!(matches!(*outer, Statement::Match { .. }));
                assert_eq!(imports, vec!["p".to_string()]);
                assert!(matches!(*inner, Statement::Return { .. }));
                assert!(return_clause.is_some(), "trailing RETURN must be captured");
            }
            other => panic!("expected CallSubquery, got {other:?}"),
        }
    }

    #[test]
    fn parse_call_subquery_unit_no_inner_return() {
        // A unit subquery: the inner body only performs updates (no RETURN), and
        // there is no trailing RETURN.
        let stmt =
            parse("MATCH (p:Person) CALL { WITH p CREATE (:Person {name: p.name}) }").unwrap();
        match stmt {
            Statement::CallSubquery {
                inner,
                return_clause,
                ..
            } => {
                assert!(matches!(*inner, Statement::Create { .. }));
                assert!(return_clause.is_none());
            }
            other => panic!("expected CallSubquery, got {other:?}"),
        }
    }

    #[test]
    fn parse_call_subquery_requires_leading_with() {
        // Without a leading WITH the correlation is ambiguous; fail loud.
        let err = parse("MATCH (p:Person) CALL { RETURN 1 AS x } RETURN p.name, x").unwrap_err();
        assert!(
            err.message.contains("must begin with `WITH"),
            "expected leading-WITH requirement, got: {}",
            err.message
        );
    }

    #[test]
    fn parse_call_subquery_nested_call_fails_loud() {
        // A CALL {} nested directly inside another CALL {} is unsupported and must
        // fail loud at parse time, never silently no-op.
        let err = parse(
            "MATCH (p:Person) CALL { WITH p CALL { WITH p RETURN p.age AS a } RETURN a } RETURN a",
        )
        .unwrap_err();
        assert!(
            err.message
                .contains("unsupported Cypher clause: Keyword(Call)"),
            "nested CALL must fail loud, got: {}",
            err.message
        );
    }

    #[test]
    fn parse_foreach_create_body_succeeds() {
        let stmt = parse("FOREACH (x IN [1, 2, 3] | CREATE (:Person {name: x}))").unwrap();
        match stmt {
            Statement::Foreach { var, list, body } => {
                assert_eq!(var, "x");
                assert!(matches!(list, Expr::List(_)));
                assert_eq!(body.len(), 1);
                assert!(matches!(body[0], Statement::Create { .. }));
            }
            other => panic!("expected Foreach, got {other:?}"),
        }
    }

    #[test]
    fn parse_foreach_rejects_non_update_body() {
        // RETURN is not an update clause; FOREACH never projects rows.
        let err = parse("FOREACH (x IN [1] | RETURN x)").unwrap_err();
        assert!(
            err.message
                .contains("FOREACH body may only contain update clauses"),
            "got: {}",
            err.message
        );
    }

    #[test]
    fn parse_foreach_nested_create_body_succeeds() {
        let stmt =
            parse("FOREACH (x IN [1] | CREATE (:Person {n: x}) FOREACH (y IN [2] | CREATE (:Person {n: y})))")
                .unwrap();
        match stmt {
            Statement::Foreach { body, .. } => {
                assert_eq!(body.len(), 2);
                assert!(matches!(body[0], Statement::Create { .. }));
                assert!(matches!(body[1], Statement::Foreach { .. }));
            }
            other => panic!("expected Foreach, got {other:?}"),
        }
    }

    #[test]
    fn parse_foreach_rejects_set_remove_delete_body() {
        // SET/REMOVE/DELETE operate on variables bound by an enclosing MATCH/WITH.
        // A top-level FOREACH has no such binding, so these must fail loud at parse
        // time rather than building unusable clauses that reference no variable.
        for q in [
            "FOREACH (x IN [1] | SET x.flag = true)",
            "FOREACH (x IN [1] | REMOVE x.flag)",
            "FOREACH (x IN [1] | DELETE x)",
            "FOREACH (x IN [1] | DETACH DELETE x)",
        ] {
            let err = parse(q).unwrap_err();
            assert!(
                err.message
                    .contains("requires a variable bound by an enclosing")
                    || err
                        .message
                        .contains("FOREACH body may only contain update clauses"),
                "query {q:?} should fail loud, got: {}",
                err.message
            );
        }
    }

    // --- MERGE: relationship patterns and multi-clause ---

    #[test]
    fn parse_merge_relationship_succeeds() {
        // Canonical ferrosa-memory edge-upsert shape (from the spec).
        let stmt = parse(
            "MERGE (a:Entity {entity_id: 'src'}) \
             MERGE (b:Entity {entity_id: 'dst'}) \
             MERGE (a)-[r:TYPED_EDGE {edge_type: 'links'}]->(b) \
             SET r.weight = 1 \
             RETURN r",
        )
        .unwrap();
        match stmt {
            Statement::Merge {
                patterns,
                set_clause,
                return_clause,
            } => {
                assert_eq!(patterns.len(), 3, "expected 3 patterns");
                assert_eq!(set_clause.len(), 1, "expected 1 SET assignment");
                assert!(return_clause.is_some(), "expected RETURN clause");
            }
            _ => panic!("expected Merge"),
        }
    }

    #[test]
    fn parse_merge_rel_missing_endpoints_errors() {
        // A bare relationship pattern without surrounding nodes is invalid.
        let err = parse("MERGE -[r:TYPED_EDGE]->(b) RETURN r").unwrap_err();
        assert!(
            !err.message.is_empty(),
            "expected a parse error, got empty message"
        );
    }

    #[test]
    fn parse_not_expr_still_works() {
        // Ensure regular NOT expressions are unaffected.
        let stmt = parse("MATCH (a) WHERE NOT a.active = true RETURN a").unwrap();
        if let Statement::Match {
            where_clause: Some(expr),
            ..
        } = stmt
        {
            assert!(matches!(expr, Expr::Not(_)));
        } else {
            panic!("expected Match with NOT");
        }
    }

    // --- List comprehensions ---

    /// Extract the single RETURN-item expression from a `MATCH ... RETURN <e>`.
    fn only_return_expr(query: &str) -> Expr {
        let stmt = parse(query).unwrap();
        match stmt {
            Statement::Match { return_clause, .. } | Statement::Return { return_clause } => {
                assert_eq!(return_clause.items.len(), 1, "expected one RETURN item");
                return_clause.items.into_iter().next().unwrap().expr
            }
            other => panic!("expected Match/Return, got {other:?}"),
        }
    }

    #[test]
    fn parse_list_comprehension_full() {
        // [x IN list WHERE pred | expr]
        let expr = only_return_expr("MATCH (n) RETURN [x IN n.nums WHERE x > 2 | x + 10]");
        match expr {
            Expr::ListComprehension {
                var,
                list,
                filter,
                projection,
            } => {
                assert_eq!(var, "x");
                assert!(matches!(*list, Expr::Property { ref name, .. } if name == "nums"));
                assert!(filter.is_some(), "expected WHERE filter");
                assert!(matches!(*filter.unwrap(), Expr::Comparison { .. }));
                assert!(matches!(*projection.unwrap(), Expr::Arithmetic { .. }));
            }
            other => panic!("expected ListComprehension, got {other:?}"),
        }
    }

    #[test]
    fn parse_list_comprehension_filter_only() {
        // [x IN list WHERE pred]
        let expr = only_return_expr("RETURN [x IN [1, 2, 3] WHERE x > 1]");
        match expr {
            Expr::ListComprehension {
                filter, projection, ..
            } => {
                assert!(filter.is_some());
                assert!(projection.is_none(), "no projection expected");
            }
            other => panic!("expected ListComprehension, got {other:?}"),
        }
    }

    #[test]
    fn parse_list_comprehension_projection_only() {
        // [x IN list | expr]
        let expr = only_return_expr("RETURN [x IN [1, 2, 3] | x * 2]");
        match expr {
            Expr::ListComprehension {
                filter, projection, ..
            } => {
                assert!(filter.is_none(), "no filter expected");
                assert!(projection.is_some());
            }
            other => panic!("expected ListComprehension, got {other:?}"),
        }
    }

    #[test]
    fn parse_list_comprehension_no_filter_no_projection() {
        // [x IN list] — equivalent to the list itself.
        let expr = only_return_expr("RETURN [x IN [1, 2, 3]]");
        match expr {
            Expr::ListComprehension {
                filter, projection, ..
            } => {
                assert!(filter.is_none());
                assert!(projection.is_none());
            }
            other => panic!("expected ListComprehension, got {other:?}"),
        }
    }

    #[test]
    fn parse_plain_list_literal_unaffected() {
        // A list literal without `x IN` must remain a List, not a comprehension.
        let expr = only_return_expr("RETURN [1, 2, 3]");
        assert!(matches!(expr, Expr::List(_)), "got {expr:?}");
    }

    // --- Map projections ---

    #[test]
    fn parse_map_projection_properties() {
        // n {.name, .age}
        let expr = only_return_expr("MATCH (n) RETURN n {.name, .age}");
        match expr {
            Expr::MapProjection { var, selectors } => {
                assert_eq!(var, "n");
                assert_eq!(selectors.len(), 2);
                assert_eq!(selectors[0], MapProjectionSelector::Property("name".into()));
                assert_eq!(selectors[1], MapProjectionSelector::Property("age".into()));
            }
            other => panic!("expected MapProjection, got {other:?}"),
        }
    }

    #[test]
    fn parse_map_projection_literal_and_all() {
        // n {.name, total: n.a + n.b, .*}
        let expr = only_return_expr("MATCH (n) RETURN n {.name, total: n.a + n.b, .*}");
        match expr {
            Expr::MapProjection { var, selectors } => {
                assert_eq!(var, "n");
                assert_eq!(selectors.len(), 3);
                assert_eq!(selectors[0], MapProjectionSelector::Property("name".into()));
                assert!(matches!(
                    &selectors[1],
                    MapProjectionSelector::Literal { key, .. } if key == "total"
                ));
                assert_eq!(selectors[2], MapProjectionSelector::All);
            }
            other => panic!("expected MapProjection, got {other:?}"),
        }
    }

    #[test]
    fn parse_map_literal_still_works() {
        // A bare `{k: v}` (no leading variable) is a Map literal, not a projection.
        let expr = only_return_expr("RETURN {name: 'Alice', age: 30}");
        assert!(matches!(expr, Expr::Map(_)), "got {expr:?}");
    }

    // --- Pattern comprehensions ---

    #[test]
    fn parse_pattern_comprehension_basic() {
        // [ (n)-[:KNOWS]->(m) | m.name ]
        let expr = only_return_expr("MATCH (n) RETURN [ (n)-[:KNOWS]->(m) | m.name ]");
        match expr {
            Expr::PatternComprehension {
                start_var,
                hops,
                filter,
                projection,
            } => {
                assert_eq!(start_var, "n");
                assert_eq!(hops.len(), 1);
                assert_eq!(hops[0].rel_type.as_deref(), Some("KNOWS"));
                assert!(filter.is_none());
                assert!(matches!(*projection, Expr::Property { ref name, .. } if name == "name"));
            }
            other => panic!("expected PatternComprehension, got {other:?}"),
        }
    }

    #[test]
    fn parse_pattern_comprehension_with_where() {
        // [ (n)-[:KNOWS]->(m) WHERE m.age > 30 | m.name ]
        let expr =
            only_return_expr("MATCH (n) RETURN [ (n)-[:KNOWS]->(m) WHERE m.age > 30 | m.name ]");
        match expr {
            Expr::PatternComprehension {
                filter, projection, ..
            } => {
                assert!(filter.is_some(), "expected WHERE filter");
                assert!(matches!(*filter.unwrap(), Expr::Comparison { .. }));
                assert!(matches!(*projection, Expr::Property { .. }));
            }
            other => panic!("expected PatternComprehension, got {other:?}"),
        }
    }

    #[test]
    fn parse_pattern_comprehension_requires_projection() {
        // Pattern comprehensions must always supply a `| expr`. Without it the
        // parser must error loudly, never silently accept.
        let err = parse("MATCH (n) RETURN [ (n)-[:KNOWS]->(m) ]").unwrap_err();
        assert!(
            !err.message.is_empty(),
            "expected a parse error for missing projection"
        );
    }
}
