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

//! Recursive-descent CQL parser.
//!
//! One function per grammar rule. Produces AST `Statement` values from
//! the token stream produced by `Lexer`.
//!
//! Security mitigations:
//! - **M2**: Nesting depth capped at `MAX_NESTING_DEPTH` (32).
//! - **M4**: No `unwrap()` on user-derived data — all fallible paths return `Result`.
//! - **M6**: Collection element count capped at `MAX_COLLECTION_ELEMENTS` (65,536).
//!
//! Correctness: WHERE tuple restrictions preserve clustering order, and LIMIT
//! literals are strictly positive so zero never aliases the router's unbounded sentinel.
//! Last revised: 2026-08-27.
//! Last changed: reject non-positive literal LIMIT values before routing.

use std::time::Duration;

use crate::ast::*;
use crate::error::CqlError;
use crate::lexer::{Keyword, Lexer, TokenKind};

/// The flag spelling of `COUNT(ESTIMATE_DISTINCT c)`.
///
/// Deliberately NOT a lexer keyword: a column may be named `estimate_distinct`,
/// and reserving the word would break `SELECT estimate_distinct FROM t`. The
/// parser therefore treats the identifier as a flag only where an aggregate
/// argument can appear and only when a term follows it.
const ESTIMATE_DISTINCT_FLAG: &str = "estimate_distinct";

/// Maximum nesting depth for collection/tuple literals and parameterized types.
/// Security mitigation M2.
const MAX_NESTING_DEPTH: usize = 32;

/// Return type for ORDER BY parsing: standard ordering clauses, an optional
/// ANN OF (Approximate Nearest Neighbor) clause, and an optional GEO_NEAREST OF
/// (geospatial k-NN) clause.
type OrderByResult = (
    Vec<(String, OrderDirection)>,
    Option<(String, Term)>,
    Option<GeoNearest>,
);

/// Return type for WHERE parsing: scalar comparison clauses plus any
/// geospatial function predicates (`GEO_WITHIN_RADIUS` / `GEO_WITHIN_BBOX`).
type WhereResult = (Vec<WhereClause>, Vec<GeoPredicate>);

/// Maximum number of elements in a collection literal.
/// Security mitigation M6.
const MAX_COLLECTION_ELEMENTS: usize = 65_536;

/// Options parsed from a CREATE/ALTER ROLE `WITH …` clause. Shared by the
/// CREATE and ALTER role parsers (identical grammar).
#[derive(Default)]
struct RoleOptionSet {
    password: Option<String>,
    hashed_password: Option<String>,
    superuser: Option<bool>,
    login: Option<bool>,
    options: Vec<(String, String)>,
    access: Vec<RoleAccess>,
}

/// Parse a CQL statement from the given input string.
pub fn parse(input: &str) -> Result<Statement, CqlError> {
    let span = tracing::info_span!("cql.parse", cql.statement_type = tracing::field::Empty,);
    let _entered = span.enter();
    let lexer = Lexer::new(input)?;
    let mut parser = Parser::new(lexer);
    let mut stmt = parser.parse_statement()?;
    // Consume optional trailing semicolon
    parser.lexer.eat(&TokenKind::Semicolon)?;
    // The documented block form is one CQL request containing BEGIN, a body,
    // and COMMIT/ROLLBACK. A standalone BEGIN still returns immediately when
    // the first semicolon (or whitespace) is followed by EOF.
    if let Statement::BeginTransaction { timeout_ms } = stmt {
        if parser.lexer.peek()?.kind != TokenKind::Eof {
            stmt = parser.parse_transaction_block(timeout_ms)?;
            parser.lexer.eat(&TokenKind::Semicolon)?;
        } else {
            stmt = Statement::BeginTransaction { timeout_ms };
        }
    }
    // Verify we consumed everything
    let tok = parser.lexer.peek()?;
    if tok.kind != TokenKind::Eof {
        return Err(CqlError::SyntaxError(format!(
            "unexpected token {:?} after statement at position {}",
            tok.kind, tok.pos
        )));
    }
    // Record the statement type now that parsing succeeded.
    span.record("cql.statement_type", statement_type_name(&stmt));
    Ok(stmt)
}

/// Parse a single CQL term (a literal, collection, function call, or bind
/// marker) from `input`, requiring `input` to be exactly one term with nothing
/// trailing. Used by transparent auto-parameterization ([`crate::param_cache`])
/// to reconstruct the typed value of one extracted literal span on a cache hit
/// WITHOUT re-parsing the whole statement — reusing the parser's exact literal
/// handling (string `''`-unescape, hex/UUID decode, signed numbers) so the
/// fast-path value is byte-for-byte identical to what a full parse would yield.
pub fn parse_term(input: &str) -> Result<Term, CqlError> {
    let lexer = Lexer::new(input)?;
    let mut parser = Parser::new(lexer);
    let term = parser.parse_term()?;
    let tok = parser.lexer.peek()?;
    if tok.kind != TokenKind::Eof {
        return Err(CqlError::SyntaxError(format!(
            "unexpected token {:?} after term at position {}",
            tok.kind, tok.pos
        )));
    }
    Ok(term)
}

/// Returns a short name for the statement variant (e.g. "SELECT", "INSERT").
fn statement_type_name(stmt: &Statement) -> &'static str {
    match stmt {
        Statement::Select(_) => "SELECT",
        Statement::Insert(_) => "INSERT",
        Statement::Update(_) => "UPDATE",
        Statement::Delete(_) => "DELETE",
        Statement::Batch(_) => "BATCH",
        Statement::CreateKeyspace(_) => "CREATE_KEYSPACE",
        Statement::AlterKeyspace(_) => "ALTER_KEYSPACE",
        Statement::DropKeyspace(_) => "DROP_KEYSPACE",
        Statement::CreateTable(_) => "CREATE_TABLE",
        Statement::AlterTable(_) => "ALTER_TABLE",
        Statement::DropTable(_) => "DROP_TABLE",
        Statement::CreateRole(_) => "CREATE_ROLE",
        Statement::AlterRole(_) => "ALTER_ROLE",
        Statement::DropRole(_) => "DROP_ROLE",
        Statement::Grant(_) => "GRANT",
        Statement::Revoke(_) => "REVOKE",
        Statement::Use(_) => "USE",
        Statement::Truncate(_) => "TRUNCATE",
        Statement::Compact(_) => "COMPACT",
        Statement::CreateIndex(_) => "CREATE_INDEX",
        Statement::DropIndex(_) => "DROP_INDEX",
        _ => "OTHER",
    }
}

/// The options of one `USING` clause.
#[derive(Debug, Default, PartialEq)]
struct UsingClause {
    timestamp: Option<Term>,
    ttl: Option<Term>,
    deadline: Option<Term>,
}

/// Parser state wrapping a [`Lexer`] and tracking nesting depth.
struct Parser<'input> {
    lexer: Lexer<'input>,
    /// Current nesting depth (incremented for collection/tuple/type parsing).
    depth: usize,
}

impl<'input> Parser<'input> {
    fn new(lexer: Lexer<'input>) -> Self {
        Self { lexer, depth: 0 }
    }

    /// Increment nesting depth, returning an error if the limit is exceeded.
    fn enter_nesting(&mut self) -> Result<(), CqlError> {
        self.depth += 1;
        if self.depth > MAX_NESTING_DEPTH {
            Err(CqlError::SyntaxError(
                "maximum nesting depth exceeded".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    /// Decrement nesting depth.
    fn exit_nesting(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    // ---------------------------------------------------------------
    // Statement dispatch
    // ---------------------------------------------------------------

    fn parse_statement(&mut self) -> Result<Statement, CqlError> {
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Select) => {
                let s = self.parse_select().map(Statement::Select)?;
                self.maybe_wrap_in_transaction(s)
            }
            TokenKind::Keyword(Keyword::Insert) => {
                let s = self.parse_insert().map(Statement::Insert)?;
                self.maybe_wrap_in_transaction(s)
            }
            TokenKind::Keyword(Keyword::Update) => {
                let s = self.parse_update().map(Statement::Update)?;
                self.maybe_wrap_in_transaction(s)
            }
            TokenKind::Keyword(Keyword::Delete) => {
                let s = self.parse_delete().map(Statement::Delete)?;
                self.maybe_wrap_in_transaction(s)
            }
            TokenKind::Keyword(Keyword::Create) => self.parse_create(),
            TokenKind::Keyword(Keyword::Alter) => self.parse_alter(),
            TokenKind::Keyword(Keyword::Drop) => self.parse_drop(),
            TokenKind::Keyword(Keyword::Use) => self.parse_use().map(Statement::Use),
            TokenKind::Keyword(Keyword::Begin) => self.parse_begin(),
            TokenKind::Keyword(Keyword::Commit) => self.parse_commit(),
            TokenKind::Keyword(Keyword::Rollback) => self.parse_rollback(),
            TokenKind::Keyword(Keyword::Truncate) => self.parse_truncate().map(Statement::Truncate),
            TokenKind::Keyword(Keyword::Compact) => self.parse_compact().map(Statement::Compact),
            TokenKind::Keyword(Keyword::Grant) => self.parse_grant(),
            TokenKind::Keyword(Keyword::Revoke) => self.parse_revoke(),
            TokenKind::Keyword(Keyword::Subscribe) => self.parse_subscribe(),
            TokenKind::Keyword(Keyword::Unsubscribe) => self.parse_unsubscribe(),
            TokenKind::Keyword(Keyword::List) => self.parse_list(),
            TokenKind::Keyword(Keyword::Explain) => self.parse_explain(),
            TokenKind::Eof => Err(CqlError::SyntaxError("empty query".to_string())),
            _ => Err(CqlError::SyntaxError(format!(
                "unexpected token {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    // ---------------------------------------------------------------
    // SELECT
    // ---------------------------------------------------------------

    fn parse_select(&mut self) -> Result<SelectStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Select))?;

        // JSON is contextual. Preserve SELECT json FROM ... and quoted names.
        let json = if matches!(&self.lexer.peek()?.kind, TokenKind::Ident(word) if word.eq_ignore_ascii_case("json"))
        {
            let mut lookahead = self.lexer.clone();
            lookahead.next_token()?;
            if matches!(
                lookahead.peek()?.kind,
                TokenKind::Keyword(Keyword::From | Keyword::As)
                    | TokenKind::Comma
                    | TokenKind::Dot
                    | TokenKind::LParen
            ) {
                false
            } else {
                self.lexer.next_token()?;
                true
            }
        } else {
            false
        };
        let distinct = self.lexer.eat(&TokenKind::Keyword(Keyword::Distinct))?;

        // Columns: * or comma-separated identifiers
        let columns = self.parse_select_columns()?;

        self.lexer.expect(&TokenKind::Keyword(Keyword::From))?;
        let (keyspace, table) = self.parse_table_ref()?;

        // Optional WHERE (scalar clauses plus geospatial function predicates)
        let (where_clauses, geo_predicates) =
            if self.lexer.eat(&TokenKind::Keyword(Keyword::Where))? {
                self.parse_where_clauses()?
            } else {
                (vec![], vec![])
            };

        let mut partition_selection = if self.eat_ident_ci("group")? {
            self.lexer.expect(&TokenKind::Keyword(Keyword::By))?;
            Some(PartitionSelection::GroupBy(self.parse_ident_list()?))
        } else {
            None
        };

        // Optional ORDER BY (including ANN OF vector and GEO_NEAREST OF geo k-NN)
        let (order_by, ann_of, geo_nearest) =
            if self.lexer.eat(&TokenKind::Keyword(Keyword::Order))? {
                self.lexer.expect(&TokenKind::Keyword(Keyword::By))?;
                self.parse_order_by_with_ann()?
            } else {
                (vec![], None, None)
            };

        if self.eat_ident_ci("per")? {
            if !self.eat_ident_ci("partition")? || partition_selection.is_some() {
                return Err(CqlError::SyntaxError(
                    "expected PER PARTITION LIMIT without GROUP BY".into(),
                ));
            }
            self.lexer.expect(&TokenKind::Keyword(Keyword::Limit))?;
            let TokenKind::IntegerLiteral(n @ 1..=2147483647) = self.lexer.next_token()?.kind
            else {
                return Err(CqlError::SyntaxError(
                    "PER PARTITION LIMIT requires a positive integer literal".into(),
                ));
            };
            partition_selection = Some(PartitionSelection::Limit(n as usize));
        }

        // Optional LIMIT
        let limit = if self.lexer.eat(&TokenKind::Keyword(Keyword::Limit))? {
            let tok = self.lexer.next_token()?;
            match tok.kind {
                TokenKind::IntegerLiteral(n) => {
                    let n = i32::try_from(n).map_err(|_| {
                        CqlError::SyntaxError(format!("LIMIT value out of range: {n}"))
                    })?;
                    if n <= 0 {
                        return Err(CqlError::SyntaxError(format!(
                            "LIMIT value must be positive, got {n}"
                        )));
                    }
                    Some(crate::ast::Limit::Literal(n))
                }
                TokenKind::QuestionMark => Some(crate::ast::Limit::BindMarker),
                TokenKind::NamedBind(name) => Some(crate::ast::Limit::NamedBindMarker(name)),
                _ => {
                    return Err(CqlError::SyntaxError(format!(
                        "expected integer or bind marker after LIMIT, got {:?}",
                        tok.kind
                    )))
                }
            }
        } else {
            None
        };

        // Optional ALLOW FILTERING
        let allow_filtering = if self.lexer.eat(&TokenKind::Keyword(Keyword::Allow))? {
            self.lexer.expect(&TokenKind::Keyword(Keyword::Filtering))?;
            true
        } else {
            false
        };

        Ok(SelectStatement {
            partition_selection,
            json,
            keyspace,
            table,
            columns,
            distinct,
            where_clauses,
            order_by,
            limit,
            allow_filtering,
            ann_of,
            geo_nearest,
            geo_predicates,
        })
    }

    /// Parse the interior of an aggregate call — just after `(` — plus its
    /// optional `AS alias`.
    ///
    /// `COUNT(DISTINCT c)` is an exact distinct count; `COUNT(ESTIMATE_DISTINCT c)`
    /// is the bounded-memory **lower bound** (`Ferrosa/Cql/Aggregate.lean`,
    /// `ferrosa-storage/src/count.rs`). They are two different functions, so each
    /// gets its own flag and neither is spelled as the other.
    fn parse_aggregate_call(&mut self, kind: AggregateKind) -> Result<AggregateCall, CqlError> {
        let name = kind.as_str().to_uppercase();
        let mut distinct = false;
        let mut estimate_distinct = false;
        // `COUNT(estimate_distinct)` — the identifier was the argument itself.
        let mut argument_from_flag = None;

        if self.lexer.eat(&TokenKind::Keyword(Keyword::Distinct))? {
            distinct = true;
        } else if matches!(
            self.lexer.peek()?.kind,
            TokenKind::Ident(ident) if ident.eq_ignore_ascii_case(ESTIMATE_DISTINCT_FLAG)
        ) {
            // `ESTIMATE_DISTINCT` is not a reserved word — a column may legitimately
            // be called that — so it is a flag only when a term follows it.
            self.lexer.next_token()?;
            if matches!(
                self.lexer.peek()?.kind,
                TokenKind::RParen | TokenKind::Comma
            ) {
                argument_from_flag = Some(AggregateArgument::Column(
                    ESTIMATE_DISTINCT_FLAG.to_string(),
                ));
            } else {
                estimate_distinct = true;
            }
        }

        let argument = if let Some(argument) = argument_from_flag {
            argument
        } else if self.lexer.eat(&TokenKind::Star)? {
            AggregateArgument::Star
        } else if matches!(self.lexer.peek()?.kind, TokenKind::RParen) {
            return Err(CqlError::SyntaxError(format!(
                "{name}() requires an argument"
            )));
        } else {
            AggregateArgument::from_term(self.parse_term()?)
        };

        // One argument: `COUNT(c, d)` is not CQL.
        if self.lexer.eat(&TokenKind::Comma)? {
            return Err(CqlError::SyntaxError(if distinct || estimate_distinct {
                format!("{name}(DISTINCT ...) takes exactly one column")
            } else {
                format!("{name}() takes exactly one argument")
            }));
        }
        self.lexer.expect(&TokenKind::RParen)?;

        if (distinct || estimate_distinct) && kind != AggregateKind::Count {
            return Err(CqlError::SyntaxError(format!(
                "{name} does not accept DISTINCT: only COUNT counts distinct values"
            )));
        }
        if (distinct || estimate_distinct) && argument == AggregateArgument::Star {
            return Err(CqlError::SyntaxError(
                "COUNT(DISTINCT ...) requires a column, not *".to_string(),
            ));
        }

        // Optional AS alias
        let alias = if self.lexer.eat(&TokenKind::Keyword(Keyword::As))? {
            Some(self.parse_ident()?)
        } else {
            None
        };

        Ok(AggregateCall {
            kind,
            argument,
            distinct,
            estimate_distinct,
            alias,
        })
    }

    fn parse_select_columns(&mut self) -> Result<Vec<SelectColumn>, CqlError> {
        if self.lexer.eat(&TokenKind::Star)? {
            return Ok(vec![SelectColumn::Star]);
        }

        let mut cols = vec![];
        loop {
            // Check if this is a function call: ident(...) or a keyspace-
            // qualified function: keyspace.function(...) (e.g. a UDF/UDA).
            let first = self.parse_ident()?;
            let (keyspace, name) = if self.lexer.eat(&TokenKind::Dot)? {
                (Some(first), self.parse_ident()?)
            } else {
                (None, first)
            };
            if self.lexer.eat(&TokenKind::LParen)? {
                // A builtin aggregate becomes its own AST node: no downstream
                // layer re-derives "is this an aggregate?" from the name, and
                // DISTINCT / ESTIMATE_DISTINCT get a place to live that a name
                // string cannot carry. A keyspace-qualified call is a UDA.
                if let (None, Some(kind)) = (&keyspace, AggregateKind::from_name(&name)) {
                    self.enter_nesting()?;
                    let call = self.parse_aggregate_call(kind)?;
                    self.exit_nesting();
                    cols.push(SelectColumn::Aggregate(call));
                    if !self.lexer.eat(&TokenKind::Comma)? {
                        break;
                    }
                    continue;
                }
                // Function call: WRITETIME(col), TTL(col), ks.udf(col).
                let mut args = vec![];
                if keyspace.is_none() && name == "cast" {
                    args.push(self.parse_term()?);
                    self.lexer.expect(&TokenKind::Keyword(Keyword::As))?;
                    args.push(Term::StringLiteral(self.parse_ident()?));
                } else if self.lexer.eat(&TokenKind::Star)? {
                    // COUNT(*) — represent * as a special term
                    args.push(Term::StringLiteral("*".to_string()));
                } else if !matches!(self.lexer.peek()?.kind, TokenKind::RParen) {
                    args.push(self.parse_term()?);
                    while self.lexer.eat(&TokenKind::Comma)? {
                        args.push(self.parse_term()?);
                    }
                }
                self.lexer.expect(&TokenKind::RParen)?;

                // Optional AS alias
                let alias = if self.lexer.eat(&TokenKind::Keyword(Keyword::As))? {
                    Some(self.parse_ident()?)
                } else {
                    None
                };

                cols.push(SelectColumn::FunctionCall {
                    keyspace,
                    name,
                    args,
                    alias,
                });
            } else if keyspace.is_some() {
                // `keyspace.name` without `(` — a qualified column is not valid
                // in a SELECT list (only qualified function calls are).
                return Err(CqlError::SyntaxError(format!(
                    "expected a function call after '{}.{name}' in the SELECT list",
                    keyspace.unwrap()
                )));
            } else if self.lexer.eat(&TokenKind::LBracket)? {
                let key = self.parse_term()?;
                self.lexer.expect(&TokenKind::RBracket)?;
                let alias = if self.lexer.eat(&TokenKind::Keyword(Keyword::As))? {
                    Some(self.parse_ident()?)
                } else {
                    None
                };
                cols.push(SelectColumn::FunctionCall {
                    keyspace: None,
                    name: "$element".into(),
                    args: vec![
                        Term::FunctionCall {
                            keyspace: None,
                            name,
                            args: vec![],
                        },
                        key,
                    ],
                    alias,
                });
            } else if self.lexer.eat(&TokenKind::Keyword(Keyword::As))? {
                // Column with alias: col AS alias
                let alias = self.parse_ident()?;
                cols.push(SelectColumn::FunctionCall {
                    keyspace: None,
                    name,
                    args: vec![],
                    alias: Some(alias),
                });
            } else {
                cols.push(SelectColumn::Column(name));
            }

            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        Ok(cols)
    }

    /// Parse ORDER BY clause, handling standard `col ASC|DESC`, vector
    /// `col ANN OF <term>`, and geospatial `col GEO_NEAREST OF (lat, lon)`.
    fn parse_order_by_with_ann(&mut self) -> Result<OrderByResult, CqlError> {
        let mut items = vec![];
        let mut ann_of = None;
        let mut geo_nearest = None;
        loop {
            let col = self.parse_ident()?;

            // ANN / GEO_NEAREST are not reserved keywords — they arrive as
            // Ident tokens we peek at directly and compare case-insensitively.
            let peek = self.lexer.peek()?;
            let is_ann = matches!(&peek.kind, TokenKind::Ident(s) if s.eq_ignore_ascii_case("ann"));
            let is_geo_nearest = matches!(
                &peek.kind,
                TokenKind::Ident(s) if s.eq_ignore_ascii_case("geo_nearest")
            );
            if is_ann {
                // Consume "ANN"
                self.lexer.next_token()?;
                // Expect "OF"
                self.lexer.expect(&TokenKind::Keyword(Keyword::Of))?;
                // Parse the vector term (bind marker, list literal, etc.)
                let term = self.parse_term()?;
                ann_of = Some((col, term));
                // ANN OF is always the sole ordering clause — break out.
                break;
            }
            if is_geo_nearest {
                // Consume "GEO_NEAREST"
                self.lexer.next_token()?;
                // Expect "OF"
                self.lexer.expect(&TokenKind::Keyword(Keyword::Of))?;
                // Parse the query point `(lat, lon)`.
                let (lat, lon) = self.parse_lat_lon_tuple()?;
                geo_nearest = Some(GeoNearest {
                    column: col,
                    lat,
                    lon,
                });
                // GEO_NEAREST OF is always the sole ordering clause.
                break;
            }

            let dir = if self.lexer.eat(&TokenKind::Keyword(Keyword::Desc))? {
                OrderDirection::Desc
            } else {
                // ASC is default; also accept explicit ASC keyword
                self.lexer.eat(&TokenKind::Keyword(Keyword::Asc))?;
                OrderDirection::Asc
            };
            items.push((col, dir));
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        Ok((items, ann_of, geo_nearest))
    }

    /// Parse a parenthesised `(lat, lon)` pair of signed floating-point
    /// literals. Used by `GEO_NEAREST OF` and the geo WHERE predicates.
    fn parse_lat_lon_tuple(&mut self) -> Result<(f64, f64), CqlError> {
        self.lexer.expect(&TokenKind::LParen)?;
        let lat = self.parse_signed_float()?;
        self.lexer.expect(&TokenKind::Comma)?;
        let lon = self.parse_signed_float()?;
        self.lexer.expect(&TokenKind::RParen)?;
        Ok((lat, lon))
    }

    /// Parse a signed numeric literal as `f64`. Accepts both integer and float
    /// literals (CQL writes `3000` and `37.7` interchangeably for coordinates
    /// and metres) and a leading unary minus.
    fn parse_signed_float(&mut self) -> Result<f64, CqlError> {
        let negate = self.lexer.eat(&TokenKind::Minus)?;
        let tok = self.lexer.next_token()?;
        let value = match tok.kind {
            TokenKind::FloatLiteral(f) => f,
            TokenKind::IntegerLiteral(n) => n as f64,
            other => {
                return Err(CqlError::SyntaxError(format!(
                    "expected a numeric coordinate, got {other:?} at position {}",
                    tok.pos
                )))
            }
        };
        Ok(if negate { -value } else { value })
    }

    // ---------------------------------------------------------------
    // INSERT
    // ---------------------------------------------------------------

    fn parse_insert(&mut self) -> Result<InsertStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Insert))?;
        self.lexer.expect(&TokenKind::Keyword(Keyword::Into))?;

        let (keyspace, table) = self.parse_table_ref()?;

        let (columns, values, json_default) = if self.eat_ident_ci("json")? {
            let (columns, values) = crate::json_dml::columns(&self.expect_string_literal()?)?;
            let default = if self.eat_ident_ci("default")? {
                if self.eat_ident_ci("unset")? {
                    JsonDefault::Unset
                } else {
                    self.lexer.expect(&TokenKind::Keyword(Keyword::Null))?;
                    JsonDefault::Null
                }
            } else {
                JsonDefault::Null
            };
            (columns, values, Some(default))
        } else {
            // (column, column, ...)
            self.lexer.expect(&TokenKind::LParen)?;
            let columns = self.parse_ident_list()?;
            self.lexer.expect(&TokenKind::RParen)?;

            self.lexer.expect(&TokenKind::Keyword(Keyword::Values))?;

            // (term, term, ...)
            self.lexer.expect(&TokenKind::LParen)?;
            let values = self.parse_term_list()?;
            self.lexer.expect(&TokenKind::RParen)?;

            (columns, values, None)
        };

        // Optional IF NOT EXISTS
        let if_not_exists = self.parse_if_not_exists()?;

        // Optional USING
        let using = self.parse_using_clause()?;

        Ok(InsertStatement {
            json_default,
            keyspace,
            table,
            columns,
            values,
            if_not_exists,
            using_timestamp: using.timestamp,
            using_ttl: using.ttl,
            using_deadline: using.deadline,
        })
    }

    // ---------------------------------------------------------------
    // UPDATE
    // ---------------------------------------------------------------

    fn parse_update(&mut self) -> Result<UpdateStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Update))?;
        let (keyspace, table) = self.parse_table_ref()?;

        // Optional USING before SET
        let mut using = self.parse_using_clause()?;

        self.lexer.expect(&TokenKind::Keyword(Keyword::Set))?;
        let assignments = self.parse_assignments()?;

        self.lexer.expect(&TokenKind::Keyword(Keyword::Where))?;
        let where_clauses = self.parse_scalar_where_clauses()?;

        // Optional IF EXISTS / IF <conditions>
        let (if_exists, if_conditions) = self.parse_if_clause()?;

        // Optional USING after WHERE (some syntaxes allow it here too)
        if using == UsingClause::default() {
            using = self.parse_using_clause()?;
            if using.deadline.is_some() {
                return Err(CqlError::SyntaxError(
                    "USING DEADLINE goes before SET in an UPDATE".into(),
                ));
            }
        }

        Ok(UpdateStatement {
            keyspace,
            table,
            assignments,
            where_clauses,
            if_exists,
            if_conditions,
            using_timestamp: using.timestamp,
            using_ttl: using.ttl,
            using_deadline: using.deadline,
        })
    }

    fn parse_assignments(&mut self) -> Result<Vec<Assignment>, CqlError> {
        let mut assignments = vec![];
        loop {
            let col = self.parse_ident()?;

            if self.lexer.eat(&TokenKind::Dot)? {
                let field = self.parse_ident()?;
                self.lexer.expect(&TokenKind::Eq)?;
                assignments.push(Assignment::Field {
                    column: col,
                    field,
                    value: self.parse_term()?,
                });
            } else if self.lexer.eat(&TokenKind::LBracket)? {
                let key = self.parse_term()?;
                self.lexer.expect(&TokenKind::RBracket)?;
                self.lexer.expect(&TokenKind::Eq)?;
                let value = self.parse_term()?;
                assignments.push(Assignment::Element {
                    column: col,
                    key,
                    value,
                });
            } else {
                self.lexer.expect(&TokenKind::Eq)?;
                // Keep the name on the LEFT of the operator. `v = v + 1` names the column itself;
                // `v = cur + 1` names a value a LET block bound. Dropping it (as this did) makes the
                // two forms indistinguishable, and a transaction can then no longer resolve the read
                // it must carry into the write.
                let lhs = match &self.lexer.peek()?.kind {
                    TokenKind::Ident(name) => Some((*name).to_string()),
                    TokenKind::QuotedIdent(name) => Some(name.clone()),
                    _ => None,
                };
                let value = self.parse_term()?;

                // Check for: col = col + term  or  col = col - term
                if self.lexer.eat(&TokenKind::Plus)? {
                    let rhs = self.parse_term()?;
                    if matches!(value, Term::ListLiteral(_) | Term::BindMarker(_)) {
                        if !matches!(rhs,Term::FunctionCall{keyspace:None,ref name,ref args} if name==&col && args.is_empty())
                        {
                            return Err(CqlError::Invalid(
                                "prepend must reference its destination list".into(),
                            ));
                        }
                        assignments.push(Assignment::Prepend { column: col, value });
                    } else {
                        assignments.push(Assignment::Add {
                            column: col,
                            value: rhs,
                            lhs,
                        });
                    }
                } else if self.lexer.eat(&TokenKind::Minus)? {
                    let rhs = self.parse_term()?;
                    assignments.push(Assignment::Sub {
                        column: col,
                        value: rhs,
                        lhs,
                    });
                } else {
                    assignments.push(Assignment::Simple { column: col, value });
                }
            }

            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        Ok(assignments)
    }

    // ---------------------------------------------------------------
    // DELETE
    // ---------------------------------------------------------------

    fn parse_delete(&mut self) -> Result<DeleteStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Delete))?;

        // Optional column list (if next token is not FROM)
        let columns = {
            let tok = self.lexer.peek()?;
            if tok.kind == TokenKind::Keyword(Keyword::From) {
                vec![]
            } else {
                self.parse_delete_columns()?
            }
        };

        self.lexer.expect(&TokenKind::Keyword(Keyword::From))?;
        let (keyspace, table) = self.parse_table_ref()?;

        // Optional USING TIMESTAMP / DEADLINE
        let using = self.parse_using_clause()?;

        self.lexer.expect(&TokenKind::Keyword(Keyword::Where))?;
        let where_clauses = self.parse_scalar_where_clauses()?;

        let (if_exists, if_conditions) = self.parse_if_clause()?;

        Ok(DeleteStatement {
            keyspace,
            table,
            columns,
            where_clauses,
            if_exists,
            if_conditions,
            using_timestamp: using.timestamp,
            using_deadline: using.deadline,
        })
    }

    fn parse_delete_columns(&mut self) -> Result<Vec<DeleteTarget>, CqlError> {
        let mut cols = vec![self.parse_delete_target()?];
        while self.lexer.eat(&TokenKind::Comma)? {
            cols.push(self.parse_delete_target()?);
        }
        Ok(cols)
    }

    /// Parse a single delete target: either `col` or `col[key]`.
    fn parse_delete_target(&mut self) -> Result<DeleteTarget, CqlError> {
        let col = self.parse_ident()?;
        if self.lexer.eat(&TokenKind::LBracket)? {
            let key = self.parse_term()?;
            self.lexer.expect(&TokenKind::RBracket)?;
            Ok(DeleteTarget::MapElement { column: col, key })
        } else {
            Ok(DeleteTarget::Column(col))
        }
    }

    // ---------------------------------------------------------------
    // BEGIN — disambiguate BATCH vs TRANSACTION
    // ---------------------------------------------------------------

    fn parse_begin(&mut self) -> Result<Statement, CqlError> {
        // Consume BEGIN, then peek to decide: TRANSACTION or BATCH
        self.lexer.expect(&TokenKind::Keyword(Keyword::Begin))?;

        if self.lexer.eat(&TokenKind::Keyword(Keyword::Transaction))? {
            // Optional `USING TIMEOUT <ms>` open-transaction budget (A1b).
            let timeout_ms = if self.lexer.eat(&TokenKind::Keyword(Keyword::Using))? {
                Some(self.parse_transaction_timeout_ms()?)
            } else {
                None
            };
            return Ok(Statement::BeginTransaction { timeout_ms });
        }

        // Otherwise it's a BATCH statement — delegate to parse_batch_body
        // (BEGIN already consumed)
        self.parse_batch_body().map(Statement::Batch)
    }

    fn parse_transaction_block(&mut self, timeout_ms: Option<u64>) -> Result<Statement, CqlError> {
        let mut statements = Vec::new();
        let mut bindings: Vec<crate::ast::LetBinding> = Vec::new();
        loop {
            // The parse-time form of a transactional read: the read is explicit in the
            // statement rather than inferred from the open transaction.
            if self.peek_is_soft_keyword("let")? {
                let name = self.parse_let_binding(&mut statements)?;
                bindings.push(crate::ast::LetBinding {
                    name,
                    stmt_index: statements.len() - 1,
                });
                self.lexer.expect(&TokenKind::Semicolon)?;
                continue;
            }
            let statement = self.parse_statement()?;
            match statement {
                Statement::Commit { txn_id: None } => {
                    return Ok(Statement::TransactionBlock {
                        timeout_ms,
                        statements,
                        rollback: false,
                        bindings,
                    });
                }
                Statement::Rollback { txn_id: None } => {
                    return Ok(Statement::TransactionBlock {
                        timeout_ms,
                        statements,
                        rollback: true,
                        bindings,
                    });
                }
                Statement::BeginTransaction { .. } | Statement::TransactionBlock { .. } => {
                    return Err(CqlError::SyntaxError(
                        "nested transactions are not supported".to_string(),
                    ));
                }
                Statement::Select(_)
                | Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_) => statements.push(statement),
                Statement::Commit { txn_id: Some(_) }
                | Statement::Rollback { txn_id: Some(_) }
                | Statement::InTransaction { .. } => {
                    return Err(CqlError::SyntaxError(
                        "transaction blocks cannot target an explicit transaction id".to_string(),
                    ));
                }
                _ => {
                    return Err(CqlError::SyntaxError(
                        "only SELECT, INSERT, UPDATE, and DELETE are allowed in a transaction block"
                            .to_string(),
                    ));
                }
            }
            self.lexer.expect(&TokenKind::Semicolon)?;
        }
    }

    /// Whether the next token is the given SOFT keyword — a bare or quoted identifier, matched
    /// case-insensitively — WITHOUT consuming it. Soft keywords stay usable as table or column
    /// names, the same contract `TIMEOUT` has in `parse_transaction_timeout_ms`.
    fn peek_is_soft_keyword(&mut self, word: &str) -> Result<bool, CqlError> {
        let tok = self.lexer.peek()?;
        Ok(match &tok.kind {
            TokenKind::Ident(s) => s.eq_ignore_ascii_case(word),
            TokenKind::QuotedIdent(s) => s.eq_ignore_ascii_case(word),
            _ => false,
        })
    }

    /// Parse `<name> = <statement>` after `LET` has been recognised, push the read into the
    /// block's statements, and return the bound name. The read becomes an explicit,
    /// parse-time binding rather than something inferred from an open transaction.
    fn parse_let_binding(&mut self, statements: &mut Vec<Statement>) -> Result<String, CqlError> {
        self.lexer.next_token()?; // consume LET
        let name = match self.lexer.next_token()?.kind {
            TokenKind::Ident(s) => s.to_string(),
            TokenKind::QuotedIdent(s) => s,
            other => {
                return Err(CqlError::SyntaxError(format!(
                    "expected a variable name after LET, got {other:?}"
                )))
            }
        };
        if !self.lexer.eat(&TokenKind::Eq)? {
            return Err(CqlError::SyntaxError(
                "expected an equals sign after the LET variable name".to_string(),
            ));
        }
        let read = self.parse_statement()?;
        if !matches!(read, Statement::Select(_)) {
            return Err(CqlError::SyntaxError(
                "LET may only bind a SELECT: a transactional read is declared at parse time"
                    .to_string(),
            ));
        }
        statements.push(read);
        Ok(name)
    }

    fn parse_commit(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Commit))?;
        let txn_id = self.parse_optional_transaction_target()?;
        Ok(Statement::Commit { txn_id })
    }

    fn parse_rollback(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Rollback))?;
        let txn_id = self.parse_optional_transaction_target()?;
        Ok(Statement::Rollback { txn_id })
    }

    /// After `USING`, parse `TIMEOUT <ms>` (an integer literal, milliseconds).
    /// `TIMEOUT` is a soft keyword (a bare identifier) so it does not become a
    /// reserved word that would break tables/columns named `timeout`.
    fn parse_transaction_timeout_ms(&mut self) -> Result<u64, CqlError> {
        let tok = self.lexer.next_token()?;
        let is_timeout = match &tok.kind {
            TokenKind::Ident(s) => s.eq_ignore_ascii_case("timeout"),
            TokenKind::QuotedIdent(s) => s.eq_ignore_ascii_case("timeout"),
            _ => false,
        };
        if !is_timeout {
            return Err(CqlError::SyntaxError(format!(
                "expected TIMEOUT after USING in BEGIN TRANSACTION, got {:?}",
                tok.kind
            )));
        }
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::IntegerLiteral(n) if n >= 0 => Ok(n as u64),
            other => Err(CqlError::SyntaxError(format!(
                "expected a non-negative millisecond timeout, got {other:?}"
            ))),
        }
    }

    /// Wrap a just-parsed DML/SELECT in `Statement::InTransaction` if a trailing
    /// `IN TRANSACTION <id>` suffix follows. At the end of a fully-parsed DML
    /// statement a leading `IN` is unambiguously this suffix (a `WHERE ... IN
    /// (...)` list was already consumed inside the DML parse), so a single-token
    /// lookahead suffices.
    fn maybe_wrap_in_transaction(&mut self, inner: Statement) -> Result<Statement, CqlError> {
        if !self.lexer.eat(&TokenKind::Keyword(Keyword::In))? {
            return Ok(inner);
        }
        self.lexer
            .expect(&TokenKind::Keyword(Keyword::Transaction))?;
        // The id names the transaction the statement joins; it is part of the
        // statement's identity, not a value, and no grammar documents a bound
        // id. Say so by name rather than "expected a transaction id", which
        // reads as a typo to a driver author who wrote `?` (t_3560e6bf).
        if matches!(
            self.lexer.peek()?.kind,
            TokenKind::QuestionMark | TokenKind::NamedBind(_)
        ) {
            return Err(CqlError::SyntaxError(
                "IN TRANSACTION takes a literal transaction id (a quoted string or uuid); \
                 a bind marker cannot supply it. Bind the statement's values and write \
                 the id from BEGIN TRANSACTION into the statement text"
                    .to_string(),
            ));
        }
        let txn_id = self.parse_optional_txn_id_literal()?.ok_or_else(|| {
            CqlError::SyntaxError("expected a transaction id after IN TRANSACTION".to_string())
        })?;
        Ok(Statement::InTransaction {
            txn_id,
            inner: Box::new(inner),
        })
    }

    /// Parse the optional `TRANSACTION [<id>]` target that may follow `COMMIT` or
    /// `ROLLBACK`. `Some(id)` when an explicit id is given (connection-independent);
    /// `None` for bare `COMMIT`/`ROLLBACK` or `COMMIT TRANSACTION` without an id
    /// (both resolve via the connection's compat-shim binding).
    fn parse_optional_transaction_target(&mut self) -> Result<Option<String>, CqlError> {
        if !self.lexer.eat(&TokenKind::Keyword(Keyword::Transaction))? {
            return Ok(None);
        }
        self.parse_optional_txn_id_literal()
    }

    /// Parse an optional transaction-id literal (a bare `UuidLiteral` or a quoted
    /// `StringLiteral`). Returns `None` if the next token is not an id literal, so
    /// `COMMIT TRANSACTION` (no id) is accepted for the shim.
    fn parse_optional_txn_id_literal(&mut self) -> Result<Option<String>, CqlError> {
        match &self.lexer.peek()?.kind {
            TokenKind::UuidLiteral(u) => {
                let s = u.to_string();
                self.lexer.next_token()?;
                Ok(Some(s))
            }
            TokenKind::StringLiteral(s) => {
                let s = s.clone();
                self.lexer.next_token()?;
                Ok(Some(s))
            }
            _ => Ok(None),
        }
    }

    // ---------------------------------------------------------------
    // BATCH
    // ---------------------------------------------------------------

    /// Parse the body of a BATCH statement (after BEGIN has already been consumed).
    fn parse_batch_body(&mut self) -> Result<BatchStatement, CqlError> {
        // Optional batch type
        let batch_type = if self.lexer.eat(&TokenKind::Keyword(Keyword::Unlogged))? {
            BatchType::Unlogged
        } else if self.lexer.eat(&TokenKind::Keyword(Keyword::Counter))? {
            BatchType::Counter
        } else {
            // LOGGED is default; also accept explicit LOGGED keyword
            self.lexer.eat(&TokenKind::Keyword(Keyword::Logged))?;
            BatchType::Logged
        };

        self.lexer.expect(&TokenKind::Keyword(Keyword::Batch))?;

        // Optional USING TIMESTAMP / DEADLINE
        let using = self.parse_using_clause()?;

        // Statements (only INSERT/UPDATE/DELETE)
        let mut statements = vec![];
        loop {
            let tok = self.lexer.peek()?;
            if tok.kind == TokenKind::Keyword(Keyword::Apply) {
                break;
            }
            let stmt = self.parse_batch_inner_statement()?;
            statements.push(stmt);
            // Consume optional semicolons between statements
            while self.lexer.eat(&TokenKind::Semicolon)? {}
        }

        self.lexer.expect(&TokenKind::Keyword(Keyword::Apply))?;
        self.lexer.expect(&TokenKind::Keyword(Keyword::Batch))?;

        Ok(BatchStatement {
            batch_type,
            statements,
            using_timestamp: using.timestamp,
            using_deadline: using.deadline,
        })
    }

    fn parse_batch_inner_statement(&mut self) -> Result<Statement, CqlError> {
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Insert) => self.parse_insert().map(Statement::Insert),
            TokenKind::Keyword(Keyword::Update) => self.parse_update().map(Statement::Update),
            TokenKind::Keyword(Keyword::Delete) => self.parse_delete().map(Statement::Delete),
            _ => Err(CqlError::SyntaxError(format!(
                "only INSERT, UPDATE, DELETE allowed in BATCH, got {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    // ---------------------------------------------------------------
    // CREATE
    // ---------------------------------------------------------------

    fn parse_create(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Create))?;
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Table) => {
                self.parse_create_table().map(Statement::CreateTable)
            }
            TokenKind::Keyword(Keyword::Keyspace) => {
                self.parse_create_keyspace().map(Statement::CreateKeyspace)
            }
            TokenKind::Keyword(Keyword::Role) => {
                self.parse_create_role().map(Statement::CreateRole)
            }
            // CREATE USER is a deprecated alias for
            // `CREATE ROLE WITH LOGIN = true`.  Same syntax body
            // as CREATE ROLE; we just default `login` to true.
            TokenKind::Keyword(Keyword::User) => {
                self.parse_create_user_as_role().map(Statement::CreateRole)
            }
            TokenKind::Keyword(Keyword::Index) => {
                self.parse_create_index().map(Statement::CreateIndex)
            }
            TokenKind::Keyword(Keyword::Type) => self.parse_create_type(),
            TokenKind::Keyword(Keyword::Function) => self.parse_create_function(false),
            TokenKind::Keyword(Keyword::Aggregate) => self.parse_create_aggregate(false),
            TokenKind::Keyword(Keyword::Or) => {
                // CREATE OR REPLACE FUNCTION/AGGREGATE
                self.lexer.next_token()?; // consume OR
                self.lexer.expect(&TokenKind::Keyword(Keyword::Replace))?;
                let tok = self.lexer.peek()?;
                match &tok.kind {
                    TokenKind::Keyword(Keyword::Function) => self.parse_create_function(true),
                    TokenKind::Keyword(Keyword::Aggregate) => self.parse_create_aggregate(true),
                    _ => Err(CqlError::SyntaxError(format!(
                        "expected FUNCTION or AGGREGATE after CREATE OR REPLACE, got {:?} at position {}",
                        tok.kind, tok.pos
                    ))),
                }
            }
            _ => Err(CqlError::SyntaxError(format!(
                "CREATE {:?} not yet supported at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    fn parse_create_table(&mut self) -> Result<CreateTableStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Table))?;

        let if_not_exists = self.parse_if_not_exists()?;
        let (keyspace, name) = self.parse_table_ref()?;

        self.lexer.expect(&TokenKind::LParen)?;

        // Column definitions and PRIMARY KEY
        let mut columns: Vec<(String, CqlTypeName)> = vec![];
        let mut static_columns = Vec::new();
        let mut partition_key: Vec<String> = vec![];
        let mut clustering_key: Vec<String> = vec![];

        loop {
            let tok = self.lexer.peek()?;
            if tok.kind == TokenKind::RParen {
                break;
            }

            // Check for PRIMARY KEY inline
            if tok.kind == TokenKind::Keyword(Keyword::Primary) {
                self.lexer.next_token()?;
                self.lexer.expect(&TokenKind::Keyword(Keyword::Key))?;
                self.lexer.expect(&TokenKind::LParen)?;

                let tok = self.lexer.peek()?;
                if tok.kind == TokenKind::LParen {
                    // Composite partition key: ((pk1, pk2), ck1, ck2)
                    self.lexer.next_token()?;
                    partition_key = self.parse_ident_list()?;
                    self.lexer.expect(&TokenKind::RParen)?;
                    // Clustering columns
                    while self.lexer.eat(&TokenKind::Comma)? {
                        clustering_key.push(self.parse_ident()?);
                    }
                } else {
                    // Simple or compound key: (pk) or (pk, ck1, ck2)
                    let first = self.parse_ident()?;
                    if self.lexer.eat(&TokenKind::Comma)? {
                        // pk, ck1, ck2...
                        partition_key.push(first);
                        loop {
                            clustering_key.push(self.parse_ident()?);
                            if !self.lexer.eat(&TokenKind::Comma)? {
                                break;
                            }
                        }
                    } else {
                        partition_key.push(first);
                    }
                }

                self.lexer.expect(&TokenKind::RParen)?;
            } else {
                // Column definition: name type [STATIC]
                let col_name = self.parse_ident()?;
                let col_type = self.parse_cql_type_name()?;
                if self.lexer.eat(&TokenKind::Keyword(Keyword::Static))? {
                    static_columns.push(col_name.clone());
                }
                // Check for PRIMARY KEY after column def
                if self.lexer.eat(&TokenKind::Keyword(Keyword::Primary))? {
                    self.lexer.expect(&TokenKind::Keyword(Keyword::Key))?;
                    partition_key.push(col_name.clone());
                }
                columns.push((col_name, col_type));
            }

            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }

        self.lexer.expect(&TokenKind::RParen)?;

        // WITH options
        let mut table_options: Vec<(String, String)> = vec![];
        let mut clustering_order: Vec<(String, ClusteringOrder)> = vec![];
        let mut extensions: Option<Vec<(String, String)>> = None;

        if self.lexer.eat(&TokenKind::Keyword(Keyword::With))? {
            loop {
                if self.lexer.eat(&TokenKind::Keyword(Keyword::Clustering))? {
                    // CLUSTERING ORDER BY (col DESC, ...)
                    self.lexer.expect(&TokenKind::Keyword(Keyword::Order))?;
                    self.lexer.expect(&TokenKind::Keyword(Keyword::By))?;
                    self.lexer.expect(&TokenKind::LParen)?;
                    loop {
                        let col = self.parse_ident()?;
                        let order = if self.lexer.eat(&TokenKind::Keyword(Keyword::Desc))? {
                            ClusteringOrder::Desc
                        } else {
                            self.lexer.eat(&TokenKind::Keyword(Keyword::Asc))?;
                            ClusteringOrder::Asc
                        };
                        clustering_order.push((col, order));
                        if !self.lexer.eat(&TokenKind::Comma)? {
                            break;
                        }
                    }
                    self.lexer.expect(&TokenKind::RParen)?;
                } else if self.lexer.eat(&TokenKind::Keyword(Keyword::Compact))? {
                    // COMPACT STORAGE — accept but ignore
                    self.lexer.expect(&TokenKind::Keyword(Keyword::Storage))?;
                    table_options.push(("compact_storage".to_string(), "true".to_string()));
                } else {
                    // Generic option: name = value
                    let opt_name = self.parse_ident()?;
                    self.lexer.expect(&TokenKind::Eq)?;
                    if opt_name == "extensions" {
                        // extensions takes a map literal: {'key': 'value', ...}
                        extensions = Some(self.parse_string_map()?);
                    } else {
                        let opt_val = self.parse_option_value()?;
                        table_options.push((opt_name, opt_val));
                    }
                }
                if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                    break;
                }
            }
        }

        // Merge clustering order into clustering_key
        let final_clustering_key: Vec<(String, ClusteringOrder)> = if clustering_order.is_empty() {
            clustering_key
                .into_iter()
                .map(|c| (c, ClusteringOrder::Asc))
                .collect()
        } else {
            // Use the explicit clustering order; must match clustering_key names
            clustering_order
        };

        Ok(CreateTableStatement {
            static_columns,
            keyspace,
            name,
            columns,
            partition_key,
            clustering_key: final_clustering_key,
            if_not_exists,
            table_options,
            extensions,
        })
    }

    fn parse_option_value(&mut self) -> Result<String, CqlError> {
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::StringLiteral(s) => Ok(s),
            TokenKind::IntegerLiteral(n) => Ok(n.to_string()),
            TokenKind::FloatLiteral(f) => Ok(f.to_string()),
            TokenKind::Keyword(Keyword::True) => Ok("true".to_string()),
            TokenKind::Keyword(Keyword::False) => Ok("false".to_string()),
            TokenKind::LBrace => {
                // Map literal: { 'key': 'value', ... }
                // Consume and stringify — these are table property maps
                // (COMPACTION, COMPRESSION, etc.) that ferrosa stores but
                // doesn't interpret.
                let pairs = self.parse_string_map_inner()?;
                let inner: Vec<String> = pairs
                    .iter()
                    .map(|(k, v)| format!("'{}': '{}'", k, v))
                    .collect();
                Ok(format!("{{{}}}", inner.join(", ")))
            }
            _ => Err(CqlError::SyntaxError(format!(
                "expected option value, got {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    fn parse_create_keyspace(&mut self) -> Result<CreateKeyspaceStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Keyspace))?;

        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_ident()?;

        self.lexer.expect(&TokenKind::Keyword(Keyword::With))?;
        self.lexer
            .expect(&TokenKind::Keyword(Keyword::Replication))?;
        self.lexer.expect(&TokenKind::Eq)?;

        // Parse map literal for replication
        let replication = self.parse_string_map()?;

        // Optional AND DURABLE_WRITES = bool
        let durable_writes = if self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
            self.lexer
                .expect(&TokenKind::Keyword(Keyword::DurableWrites))?;
            self.lexer.expect(&TokenKind::Eq)?;
            let tok = self.lexer.next_token()?;
            match tok.kind {
                TokenKind::Keyword(Keyword::True) => Some(true),
                TokenKind::Keyword(Keyword::False) => Some(false),
                _ => {
                    return Err(CqlError::SyntaxError(format!(
                        "expected true or false for DURABLE_WRITES, got {:?} at position {}",
                        tok.kind, tok.pos
                    )))
                }
            }
        } else {
            None
        };

        Ok(CreateKeyspaceStatement {
            name,
            if_not_exists,
            replication,
            durable_writes,
        })
    }

    /// Parse a map literal of string keys and string/integer values: {'key': 'value', 'key2': 1, ...}
    fn parse_string_map(&mut self) -> Result<Vec<(String, String)>, CqlError> {
        self.lexer.expect(&TokenKind::LBrace)?;
        self.parse_string_map_inner()
    }

    /// Parse the inside of a `{ 'k': 'v', ... }` map literal after the
    /// opening brace has already been consumed.
    fn parse_string_map_inner(&mut self) -> Result<Vec<(String, String)>, CqlError> {
        let mut entries = vec![];

        if self.lexer.eat(&TokenKind::RBrace)? {
            return Ok(entries);
        }

        loop {
            let key = self.expect_string_literal()?;
            self.lexer.expect(&TokenKind::Colon)?;
            // Accept both string literals and integer literals as values
            // (Cassandra allows e.g. 'replication_factor': 1)
            let tok = self.lexer.peek()?;
            let value = match tok.kind {
                TokenKind::IntegerLiteral(_) => {
                    let t = self.lexer.next_token()?;
                    if let TokenKind::IntegerLiteral(n) = t.kind {
                        n.to_string()
                    } else {
                        unreachable!()
                    }
                }
                _ => self.expect_string_literal()?,
            };
            entries.push((key, value));
            if entries.len() > MAX_COLLECTION_ELEMENTS {
                return Err(CqlError::SyntaxError("collection too large".to_string()));
            }
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }

        self.lexer.expect(&TokenKind::RBrace)?;
        Ok(entries)
    }

    fn expect_string_literal(&mut self) -> Result<String, CqlError> {
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::StringLiteral(s) => Ok(s),
            _ => Err(CqlError::SyntaxError(format!(
                "expected string literal, got {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    /// Parse `CREATE USER <name> WITH PASSWORD = '...' [SUPERUSER]` —
    /// the legacy alias for `CREATE ROLE ... WITH LOGIN = true`.
    /// Cassandra's grammar is permissive about ordering; we accept a
    /// trailing `SUPERUSER`/`NOSUPERUSER` keyword as a shorthand for
    /// `WITH SUPERUSER = true/false`.
    /// Parsed `WITH option (AND option)*` set for CREATE/ALTER ROLE.
    fn parse_role_option_set(&mut self) -> Result<RoleOptionSet, CqlError> {
        let mut o = RoleOptionSet::default();
        if self.lexer.eat(&TokenKind::Keyword(Keyword::With))? {
            self.parse_with_role_options(&mut o)?;
        }
        // Legacy USER syntax allows a trailing bare SUPERUSER / NOSUPERUSER flag
        // (no `WITH`, no `=`), e.g. `ALTER USER bob SUPERUSER` or
        // `CREATE USER ops WITH PASSWORD 'p' NOSUPERUSER`. Setting the flag is
        // still authorized downstream exactly as `SUPERUSER = <bool>` is.
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Superuser) => {
                self.lexer.next_token()?;
                o.superuser = Some(true);
            }
            TokenKind::Keyword(Keyword::Nosuperuser) => {
                self.lexer.next_token()?;
                o.superuser = Some(false);
            }
            _ => {}
        }
        Ok(o)
    }

    /// Parse the `WITH <option> [AND <option> ...]` role-option list (the caller
    /// has already consumed `WITH`).
    fn parse_with_role_options(&mut self, o: &mut RoleOptionSet) -> Result<(), CqlError> {
        loop {
            let tok = self.lexer.peek()?;
            match &tok.kind {
                TokenKind::Keyword(Keyword::Password) => {
                    self.lexer.next_token()?;
                    // `=` is optional: ROLE syntax uses `PASSWORD = 'x'`, the
                    // legacy USER syntax uses `PASSWORD 'x'`.
                    self.lexer.eat(&TokenKind::Eq)?;
                    o.password = Some(self.expect_string_literal()?);
                }
                TokenKind::Keyword(Keyword::Superuser) => {
                    self.lexer.next_token()?;
                    self.lexer.expect(&TokenKind::Eq)?;
                    o.superuser = Some(self.parse_bool()?);
                }
                TokenKind::Keyword(Keyword::Login) => {
                    self.lexer.next_token()?;
                    self.lexer.expect(&TokenKind::Eq)?;
                    o.login = Some(self.parse_bool()?);
                }
                TokenKind::Keyword(Keyword::Options) => {
                    self.lexer.next_token()?;
                    self.lexer.expect(&TokenKind::Eq)?;
                    // parse_string_map enforces MAX_COLLECTION_ELEMENTS (T8/DoS).
                    o.options = self.parse_string_map()?;
                }
                // `HASHED` and `ACCESS` are not reserved keywords — they lex as
                // identifiers. Match case-insensitively.
                TokenKind::Ident(s) if s.eq_ignore_ascii_case("hashed") => {
                    self.lexer.next_token()?;
                    self.lexer.expect(&TokenKind::Keyword(Keyword::Password))?;
                    // `=` is optional (see PASSWORD above).
                    self.lexer.eat(&TokenKind::Eq)?;
                    o.hashed_password = Some(self.expect_string_literal()?);
                }
                TokenKind::Ident(s) if s.eq_ignore_ascii_case("access") => {
                    self.lexer.next_token()?;
                    o.access.push(self.parse_role_access()?);
                }
                _ => {
                    return Err(CqlError::SyntaxError(format!(
                        "unexpected token {:?} in role options at position {}",
                        tok.kind, tok.pos
                    )))
                }
            }
            if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                break;
            }
        }
        Ok(())
    }

    /// Parse one `ACCESS TO/FROM …` clause (the `ACCESS` token is already consumed).
    fn parse_role_access(&mut self) -> Result<RoleAccess, CqlError> {
        let tok = self.lexer.next_token()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::To) => {
                if self.lexer.eat(&TokenKind::Keyword(Keyword::All))? {
                    self.expect_ident_ci("DATACENTERS")?;
                    Ok(RoleAccess::ToAllDatacenters)
                } else {
                    self.expect_ident_ci("DATACENTERS")?;
                    Ok(RoleAccess::ToDatacenters(self.parse_string_set()?))
                }
            }
            TokenKind::Keyword(Keyword::From) => {
                if self.lexer.eat(&TokenKind::Keyword(Keyword::All))? {
                    self.expect_ident_ci("CIDRS")?;
                    Ok(RoleAccess::FromAllCidrs)
                } else {
                    self.expect_ident_ci("CIDRS")?;
                    Ok(RoleAccess::FromCidrs(self.parse_string_set()?))
                }
            }
            other => Err(CqlError::SyntaxError(format!(
                "expected TO or FROM after ACCESS, got {:?} at position {}",
                other, tok.pos
            ))),
        }
    }

    /// Expect a (non-keyword) identifier matching `name`, case-insensitively.
    fn expect_ident_ci(&mut self, name: &str) -> Result<(), CqlError> {
        let tok = self.lexer.next_token()?;
        match &tok.kind {
            TokenKind::Ident(s) if s.eq_ignore_ascii_case(name) => Ok(()),
            other => Err(CqlError::SyntaxError(format!(
                "expected {name}, got {:?} at position {}",
                other, tok.pos
            ))),
        }
    }

    /// Parse `{ 'a', 'b', ... }` — a set of string literals (bounded).
    fn parse_string_set(&mut self) -> Result<Vec<String>, CqlError> {
        self.lexer.expect(&TokenKind::LBrace)?;
        let mut items = Vec::new();
        if self.lexer.eat(&TokenKind::RBrace)? {
            return Ok(items);
        }
        loop {
            items.push(self.expect_string_literal()?);
            if items.len() > MAX_COLLECTION_ELEMENTS {
                return Err(CqlError::SyntaxError("collection too large".to_string()));
            }
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        self.lexer.expect(&TokenKind::RBrace)?;
        Ok(items)
    }

    fn parse_create_user_as_role(&mut self) -> Result<CreateRoleStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::User))?;

        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_ident()?;

        let mut password = None;
        let mut hashed_password = None;
        let mut superuser = None;

        if self.lexer.eat(&TokenKind::Keyword(Keyword::With))? {
            // Legacy USER grammar: `WITH [HASHED] PASSWORD '...'` (no `=`; we
            // also tolerate `=` for forgiving compatibility).
            let tok = self.lexer.peek()?;
            if matches!(&tok.kind, TokenKind::Ident(s) if s.eq_ignore_ascii_case("hashed")) {
                self.lexer.next_token()?;
                self.lexer.expect(&TokenKind::Keyword(Keyword::Password))?;
                let _ = self.lexer.eat(&TokenKind::Eq)?;
                hashed_password = Some(self.expect_string_literal()?);
            } else if matches!(&tok.kind, TokenKind::Keyword(Keyword::Password)) {
                self.lexer.next_token()?;
                let _ = self.lexer.eat(&TokenKind::Eq)?;
                password = Some(self.expect_string_literal()?);
            }
        }

        // Trailing SUPERUSER / NOSUPERUSER shorthand.
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Superuser) => {
                self.lexer.next_token()?;
                superuser = Some(true);
            }
            TokenKind::Keyword(Keyword::Nosuperuser) => {
                self.lexer.next_token()?;
                superuser = Some(false);
            }
            _ => {}
        }

        Ok(CreateRoleStatement {
            name,
            if_not_exists,
            password,
            hashed_password,
            superuser,
            // CREATE USER is the alias that defaults LOGIN = true.
            login: Some(true),
            options: Vec::new(),
            access: Vec::new(),
        })
    }

    fn parse_create_role(&mut self) -> Result<CreateRoleStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Role))?;

        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_ident()?;
        let opts = self.parse_role_option_set()?;

        Ok(CreateRoleStatement {
            name,
            if_not_exists,
            password: opts.password,
            hashed_password: opts.hashed_password,
            superuser: opts.superuser,
            login: opts.login,
            options: opts.options,
            access: opts.access,
        })
    }

    // ---------------------------------------------------------------
    // ALTER
    // ---------------------------------------------------------------

    /// Parse `LIST ROLES [OF role] [NORECURSIVE]` and the `LIST USERS`
    /// alias. Cassandra also has `LIST PERMISSIONS`, `LIST ALL
    /// PERMISSIONS` — those are deferred (return SyntaxError) until
    /// the permissions reporting pipeline catches up.
    fn parse_list(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::List))?;
        let tok = self.lexer.peek()?;

        // LIST ALL PERMISSIONS ...
        if matches!(tok.kind, TokenKind::Keyword(Keyword::All)) {
            self.lexer.next_token()?;
            self.expect_permissions_keyword()?;
            return self.parse_list_permissions_tail(None);
        }

        // LIST ROLES / USERS — matched as case-insensitive identifiers rather
        // than reserved keywords so user tables named `users` keep lexing as
        // `Ident("users")` elsewhere.
        if let TokenKind::Ident(name) = &tok.kind {
            if name.eq_ignore_ascii_case("roles") || name.eq_ignore_ascii_case("users") {
                let users_alias = name.eq_ignore_ascii_case("users");
                self.lexer.next_token()?;
                let of = if self.lexer.eat(&TokenKind::Keyword(Keyword::Of))? {
                    Some(self.parse_ident()?)
                } else {
                    None
                };
                let no_recursive = self.eat_norecursive()?;
                return Ok(Statement::ListRoles {
                    of,
                    no_recursive,
                    users_alias,
                });
            }
        }

        // Otherwise: LIST <permission> PERMISSIONS ... (e.g. LIST SELECT PERMISSIONS).
        let permission = self.parse_ident()?.to_uppercase();
        self.expect_permissions_keyword()?;
        self.parse_list_permissions_tail(Some(permission))
    }

    /// Expect the `PERMISSIONS` keyword.
    fn expect_permissions_keyword(&mut self) -> Result<(), CqlError> {
        self.lexer
            .expect(&TokenKind::Keyword(Keyword::Permissions))?;
        Ok(())
    }

    /// Cassandra spells the recursion suppressor `NORECURSIVE` as one token; we
    /// accept the bare ident form.
    fn eat_norecursive(&mut self) -> Result<bool, CqlError> {
        let tok = self.lexer.peek()?;
        if let TokenKind::Ident(name) = &tok.kind {
            if name.eq_ignore_ascii_case("norecursive") {
                self.lexer.next_token()?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Parse the tail of a `LIST … PERMISSIONS` statement: optional
    /// `ON <resource>`, `OF <role>`, and `NORECURSIVE`.
    fn parse_list_permissions_tail(
        &mut self,
        permission: Option<String>,
    ) -> Result<Statement, CqlError> {
        let resource = if self.lexer.eat(&TokenKind::Keyword(Keyword::On))? {
            Some(self.parse_resource()?)
        } else {
            None
        };
        let of = if self.lexer.eat(&TokenKind::Keyword(Keyword::Of))? {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let no_recursive = self.eat_norecursive()?;
        Ok(Statement::ListPermissions {
            permission,
            resource,
            of,
            no_recursive,
        })
    }

    fn parse_alter(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Alter))?;
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Table) => {
                self.parse_alter_table().map(Statement::AlterTable)
            }
            TokenKind::Keyword(Keyword::Keyspace) => {
                self.parse_alter_keyspace().map(Statement::AlterKeyspace)
            }
            TokenKind::Keyword(Keyword::Type) => self.parse_alter_type(),
            // ALTER ROLE / ALTER USER share the same options as CREATE.
            // Both forms accepted — `USER` is the deprecated alias.
            TokenKind::Keyword(Keyword::Role) | TokenKind::Keyword(Keyword::User) => {
                self.parse_alter_role().map(Statement::AlterRole)
            }
            _ => Err(CqlError::SyntaxError(format!(
                "ALTER {:?} not yet supported at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    fn parse_alter_role(&mut self) -> Result<AlterRoleStatement, CqlError> {
        // Caller has already peeked Keyword::Role or Keyword::User; consume it.
        let kw = self.lexer.next_token()?;
        debug_assert!(matches!(
            &kw.kind,
            TokenKind::Keyword(Keyword::Role) | TokenKind::Keyword(Keyword::User)
        ));

        let name = self.parse_ident()?;
        let opts = self.parse_role_option_set()?;

        Ok(AlterRoleStatement {
            name,
            password: opts.password,
            hashed_password: opts.hashed_password,
            superuser: opts.superuser,
            login: opts.login,
            options: opts.options,
            access: opts.access,
        })
    }

    fn parse_alter_keyspace(&mut self) -> Result<AlterKeyspaceStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Keyspace))?;
        let name = self.parse_ident()?;
        self.lexer.expect(&TokenKind::Keyword(Keyword::With))?;

        let mut replication = None;
        let mut durable_writes = None;
        loop {
            let tok = self.lexer.peek()?;
            match &tok.kind {
                TokenKind::Keyword(Keyword::Replication) => {
                    self.lexer.next_token()?;
                    self.lexer.expect(&TokenKind::Eq)?;
                    replication = Some(self.parse_string_map()?);
                }
                TokenKind::Keyword(Keyword::DurableWrites) => {
                    self.lexer.next_token()?;
                    self.lexer.expect(&TokenKind::Eq)?;
                    let t = self.lexer.next_token()?;
                    durable_writes = match t.kind {
                        TokenKind::Keyword(Keyword::True) => Some(true),
                        TokenKind::Keyword(Keyword::False) => Some(false),
                        _ => {
                            return Err(CqlError::SyntaxError(format!(
                            "expected true or false for DURABLE_WRITES, got {:?} at position {}",
                            t.kind, t.pos
                        )))
                        }
                    };
                }
                _ => {
                    let kind = tok.kind.clone();
                    let pos = tok.pos;
                    return Err(CqlError::SyntaxError(format!(
                        "expected REPLICATION or DURABLE_WRITES after ALTER KEYSPACE ... WITH, \
                         got {:?} at position {}",
                        kind, pos
                    )));
                }
            }
            if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                break;
            }
        }

        if replication.is_none() && durable_writes.is_none() {
            return Err(CqlError::SyntaxError(
                "ALTER KEYSPACE requires REPLICATION or DURABLE_WRITES".to_string(),
            ));
        }

        Ok(AlterKeyspaceStatement {
            name,
            replication,
            durable_writes,
        })
    }

    fn parse_alter_table(&mut self) -> Result<AlterTableStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Table))?;
        let (keyspace, table) = self.parse_table_ref()?;

        let mut add_columns = vec![];
        let mut drop_columns = vec![];
        let mut rename_columns: Vec<(String, String)> = vec![];
        let mut alter_column_types = vec![];
        let mut extensions = None;
        let mut table_options = vec![];

        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Add) => {
                self.lexer.next_token()?;
                let col_name = self.parse_ident()?;
                let col_type = self.parse_cql_type_name()?;
                add_columns.push((col_name, col_type));
            }
            TokenKind::Keyword(Keyword::Drop) => {
                self.lexer.next_token()?;
                let col_name = self.parse_ident()?;
                drop_columns.push(col_name);
            }
            TokenKind::Keyword(Keyword::Rename) => {
                // RENAME <from> TO <to> [AND <from> TO <to> ...]
                self.lexer.next_token()?;
                loop {
                    let from = self.parse_ident()?;
                    self.lexer.expect(&TokenKind::Keyword(Keyword::To))?;
                    let to = self.parse_ident()?;
                    rename_columns.push((from, to));
                    if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                        break;
                    }
                }
            }
            TokenKind::Keyword(Keyword::Alter) => {
                // ALTER <column> TYPE <new_type>
                self.lexer.next_token()?;
                let col_name = self.parse_ident()?;
                self.lexer.expect(&TokenKind::Keyword(Keyword::Type))?;
                let new_type = self.parse_cql_type_name()?;
                alter_column_types.push((col_name, new_type));
            }
            TokenKind::Keyword(Keyword::With) => {
                self.lexer.next_token()?;
                loop {
                    let prop_name = self.parse_ident()?;
                    self.lexer.expect(&TokenKind::Eq)?;
                    if prop_name == "extensions" {
                        extensions = Some(self.parse_string_map()?);
                    } else {
                        let val = self.parse_option_value()?;
                        table_options.push((prop_name, val));
                    }
                    if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                        break;
                    }
                }
            }
            _ => {
                let kind = tok.kind.clone();
                let pos = tok.pos;
                return Err(CqlError::SyntaxError(format!(
                    "expected ADD, DROP, ALTER, RENAME, or WITH after ALTER TABLE, \
                     got {:?} at position {}",
                    kind, pos
                )));
            }
        }

        Ok(AlterTableStatement {
            keyspace,
            table,
            add_columns,
            drop_columns,
            rename_columns,
            alter_column_types,
            extensions,
            table_options,
        })
    }

    // ---------------------------------------------------------------
    // DROP
    // ---------------------------------------------------------------

    fn parse_drop(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Drop))?;
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Table) => self.parse_drop_table().map(Statement::DropTable),
            TokenKind::Keyword(Keyword::Keyspace) => {
                self.parse_drop_keyspace().map(Statement::DropKeyspace)
            }
            TokenKind::Keyword(Keyword::Index) => self.parse_drop_index().map(Statement::DropIndex),
            TokenKind::Keyword(Keyword::Type) => self.parse_drop_type(),
            TokenKind::Keyword(Keyword::Function) => self.parse_drop_function(),
            TokenKind::Keyword(Keyword::Aggregate) => self.parse_drop_aggregate(),
            TokenKind::Keyword(Keyword::Role) => self.parse_drop_role().map(Statement::DropRole),
            // Bare identifier after DROP: treat as DROP TABLE (Cassandra shorthand).
            // e.g., "DROP cycling.race_winners" → DROP TABLE cycling.race_winners
            TokenKind::Ident(_) => self.parse_drop_table().map(Statement::DropTable),
            _ => Err(CqlError::SyntaxError(format!(
                "DROP {:?} not yet supported at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    fn parse_drop_keyspace(&mut self) -> Result<DropKeyspaceStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Keyspace))?;
        let if_exists = self.parse_if_exists()?;
        let name = self.parse_ident()?;

        Ok(DropKeyspaceStatement { name, if_exists })
    }

    fn parse_drop_role(&mut self) -> Result<DropRoleStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Role))?;
        let if_exists = self.parse_if_exists()?;
        let name = self.parse_ident()?;

        Ok(DropRoleStatement { name, if_exists })
    }

    fn parse_drop_table(&mut self) -> Result<DropTableStatement, CqlError> {
        // TABLE keyword is optional (Cassandra accepts "DROP ks.tbl" shorthand)
        let _ = self.lexer.eat(&TokenKind::Keyword(Keyword::Table))?;
        let if_exists = self.parse_if_exists()?;
        let (keyspace, table) = self.parse_table_ref()?;

        Ok(DropTableStatement {
            keyspace,
            table,
            if_exists,
        })
    }

    // ---------------------------------------------------------------
    // CREATE/ALTER/DROP TYPE (UDT)
    // ---------------------------------------------------------------

    fn parse_create_type(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Type))?;

        let if_not_exists = self.parse_if_not_exists()?;
        let (keyspace, name) = self.parse_table_ref()?;

        self.lexer.expect(&TokenKind::LParen)?;

        let mut fields: Vec<(String, CqlTypeName)> = vec![];
        loop {
            let tok = self.lexer.peek()?;
            if tok.kind == TokenKind::RParen {
                break;
            }
            let field_name = self.parse_ident()?;
            let field_type = self.parse_cql_type_name()?;
            fields.push((field_name, field_type));
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }

        self.lexer.expect(&TokenKind::RParen)?;

        Ok(Statement::CreateType {
            keyspace,
            name,
            if_not_exists,
            fields,
        })
    }

    fn parse_alter_type(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Type))?;

        let (keyspace, name) = self.parse_table_ref()?;

        let mut alterations = vec![];
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::Add) => {
                self.lexer.next_token()?;
                let field_name = self.parse_ident()?;
                let field_type = self.parse_cql_type_name()?;
                alterations.push(TypeAlteration::AddField {
                    name: field_name,
                    field_type,
                });
            }
            TokenKind::Keyword(Keyword::Rename) => {
                self.lexer.next_token()?;
                let from = self.parse_ident()?;
                self.lexer.expect(&TokenKind::Keyword(Keyword::To))?;
                let to = self.parse_ident()?;
                alterations.push(TypeAlteration::RenameField { from, to });
            }
            _ => {
                return Err(CqlError::SyntaxError(format!(
                    "expected ADD or RENAME after ALTER TYPE, got {:?} at position {}",
                    tok.kind, tok.pos
                )))
            }
        }

        Ok(Statement::AlterType {
            keyspace,
            name,
            alterations,
        })
    }

    fn parse_drop_type(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Type))?;
        let if_exists = self.parse_if_exists()?;
        let (keyspace, name) = self.parse_table_ref()?;

        Ok(Statement::DropType {
            keyspace,
            name,
            if_exists,
        })
    }

    // ---------------------------------------------------------------
    // CREATE/DROP FUNCTION and AGGREGATE (UDF/UDA)
    // ---------------------------------------------------------------

    fn parse_create_function(&mut self, or_replace: bool) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Function))?;

        let if_not_exists = self.parse_if_not_exists()?;
        if or_replace && if_not_exists {
            return Err(CqlError::SyntaxError(
                "cannot combine OR REPLACE with IF NOT EXISTS".to_string(),
            ));
        }

        let (keyspace, name) = self.parse_table_ref()?;

        // Parameter list: ( param_name type [, param_name type ]* )
        self.lexer.expect(&TokenKind::LParen)?;
        let mut params: Vec<(String, CqlTypeName)> = vec![];
        loop {
            let tok = self.lexer.peek()?;
            if tok.kind == TokenKind::RParen {
                break;
            }
            let param_name = self.parse_ident()?;
            let param_type = self.parse_cql_type_name()?;
            params.push((param_name, param_type));
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        self.lexer.expect(&TokenKind::RParen)?;

        // Null-input behavior:
        //   CALLED ON NULL INPUT
        //   RETURNS NULL ON NULL INPUT
        let called_on_null = if self.lexer.eat(&TokenKind::Keyword(Keyword::Called))? {
            self.lexer.expect(&TokenKind::Keyword(Keyword::On))?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::Null))?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::Input))?;
            true
        } else {
            self.lexer.expect(&TokenKind::Keyword(Keyword::Returns))?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::Null))?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::On))?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::Null))?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::Input))?;
            false
        };

        // RETURNS return_type
        self.lexer.expect(&TokenKind::Keyword(Keyword::Returns))?;
        let return_type = self.parse_cql_type_name()?;

        // LANGUAGE language_name
        self.lexer.expect(&TokenKind::Keyword(Keyword::Language))?;
        let language = self.parse_ident()?;

        // AS 'body' | AS FILE 'path' | AS URL 'url' WITH SHA256 'hex'
        self.lexer.expect(&TokenKind::Keyword(Keyword::As))?;
        let body = if self.eat_ident_ci("file")? {
            FunctionBodySource::File(self.expect_string_literal()?)
        } else if self.eat_ident_ci("url")? {
            let url = self.expect_string_literal()?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::With))?;
            if !self.eat_ident_ci("sha256")? {
                let tok = self.lexer.peek()?;
                return Err(CqlError::SyntaxError(format!(
                    "expected SHA256 after WITH, got {:?} at position {}",
                    tok.kind, tok.pos
                )));
            }
            self.lexer.eat(&TokenKind::Eq)?;
            FunctionBodySource::Url {
                url,
                sha256: self.expect_string_literal()?,
            }
        } else {
            FunctionBodySource::InlineHex(self.expect_string_literal()?)
        };

        Ok(Statement::CreateFunction {
            keyspace,
            name,
            or_replace,
            if_not_exists,
            params,
            called_on_null,
            return_type,
            language,
            body,
        })
    }

    fn parse_drop_function(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Function))?;
        let if_exists = self.parse_if_exists()?;
        let (keyspace, name) = self.parse_table_ref()?;

        // Optional argument type list: ( type [, type ]* )
        let arg_types = if self.lexer.eat(&TokenKind::LParen)? {
            let mut types = vec![];
            loop {
                let tok = self.lexer.peek()?;
                if tok.kind == TokenKind::RParen {
                    break;
                }
                types.push(self.parse_cql_type_name()?);
                if !self.lexer.eat(&TokenKind::Comma)? {
                    break;
                }
            }
            self.lexer.expect(&TokenKind::RParen)?;
            Some(types)
        } else {
            None
        };

        Ok(Statement::DropFunction {
            keyspace,
            name,
            arg_types,
            if_exists,
        })
    }

    fn parse_create_aggregate(&mut self, or_replace: bool) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Aggregate))?;

        let if_not_exists = self.parse_if_not_exists()?;
        if or_replace && if_not_exists {
            return Err(CqlError::SyntaxError(
                "cannot combine OR REPLACE with IF NOT EXISTS".to_string(),
            ));
        }

        let (keyspace, name) = self.parse_table_ref()?;

        // Argument type list: ( type [, type ]* )
        self.lexer.expect(&TokenKind::LParen)?;
        let mut arg_types = vec![];
        loop {
            let tok = self.lexer.peek()?;
            if tok.kind == TokenKind::RParen {
                break;
            }
            arg_types.push(self.parse_cql_type_name()?);
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        self.lexer.expect(&TokenKind::RParen)?;

        // SFUNC sfunc_name
        self.lexer.expect(&TokenKind::Keyword(Keyword::Sfunc))?;
        let state_func = self.parse_ident()?;

        // STYPE state_type
        self.lexer.expect(&TokenKind::Keyword(Keyword::Stype))?;
        let state_type = self.parse_cql_type_name()?;

        // Optional: FINALFUNC finalfunc_name
        let final_func = if self.lexer.eat(&TokenKind::Keyword(Keyword::Finalfunc))? {
            Some(self.parse_ident()?)
        } else {
            None
        };

        // Optional: INITCOND init_value
        let init_cond = if self.lexer.eat(&TokenKind::Keyword(Keyword::Initcond))? {
            Some(self.parse_term()?)
        } else {
            None
        };

        Ok(Statement::CreateAggregate {
            keyspace,
            name,
            or_replace,
            if_not_exists,
            arg_types,
            state_func,
            state_type,
            final_func,
            init_cond,
        })
    }

    fn parse_drop_aggregate(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Aggregate))?;
        let if_exists = self.parse_if_exists()?;
        let (keyspace, name) = self.parse_table_ref()?;

        // Optional argument type list: ( type [, type ]* )
        let arg_types = if self.lexer.eat(&TokenKind::LParen)? {
            let mut types = vec![];
            loop {
                let tok = self.lexer.peek()?;
                if tok.kind == TokenKind::RParen {
                    break;
                }
                types.push(self.parse_cql_type_name()?);
                if !self.lexer.eat(&TokenKind::Comma)? {
                    break;
                }
            }
            self.lexer.expect(&TokenKind::RParen)?;
            Some(types)
        } else {
            None
        };

        Ok(Statement::DropAggregate {
            keyspace,
            name,
            arg_types,
            if_exists,
        })
    }

    // ---------------------------------------------------------------
    // CREATE INDEX / DROP INDEX
    // ---------------------------------------------------------------

    fn parse_create_index(&mut self) -> Result<CreateIndexStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Index))?;

        let if_not_exists = self.parse_if_not_exists()?;

        // Optional index name — peek to see if next token is ON (no name) or an identifier (name)
        let name = {
            let tok = self.lexer.peek()?;
            if tok.kind == TokenKind::Keyword(Keyword::On) {
                None
            } else {
                Some(self.parse_ident()?)
            }
        };

        // ON
        self.lexer.expect(&TokenKind::Keyword(Keyword::On))?;

        // Optional keyspace.table
        let (keyspace, table) = self.parse_table_ref()?;

        // (column, column, ...)
        self.lexer.expect(&TokenKind::LParen)?;
        let columns = self.parse_ident_list()?;
        self.lexer.expect(&TokenKind::RParen)?;

        // Optional USING 'type'
        let using = if self.lexer.eat(&TokenKind::Keyword(Keyword::Using))? {
            let tok = self.lexer.next_token()?;
            match tok.kind {
                TokenKind::StringLiteral(s) => Some(s),
                _ => {
                    return Err(CqlError::SyntaxError(format!(
                        "expected string literal after USING, got {:?} at position {}",
                        tok.kind, tok.pos
                    )))
                }
            }
        } else {
            None
        };

        // Optional WITH OPTIONS = { map }
        let options = if self.lexer.eat(&TokenKind::Keyword(Keyword::With))? {
            self.lexer.expect(&TokenKind::Keyword(Keyword::Options))?;
            self.lexer.expect(&TokenKind::Eq)?;
            self.parse_string_map()?
        } else {
            vec![]
        };

        Ok(CreateIndexStatement {
            name,
            keyspace,
            table,
            columns,
            using,
            filter: None,
            options,
            if_not_exists,
        })
    }

    fn parse_drop_index(&mut self) -> Result<DropIndexStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Index))?;
        let if_exists = self.parse_if_exists()?;

        // Optional keyspace.index_name
        let first = self.parse_ident()?;
        if self.lexer.eat(&TokenKind::Dot)? {
            let second = self.parse_ident()?;
            Ok(DropIndexStatement {
                keyspace: Some(first),
                name: second,
                if_exists,
            })
        } else {
            Ok(DropIndexStatement {
                keyspace: None,
                name: first,
                if_exists,
            })
        }
    }

    // ---------------------------------------------------------------
    // USE
    // ---------------------------------------------------------------

    fn parse_use(&mut self) -> Result<UseStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Use))?;
        let keyspace = self.parse_ident()?;
        Ok(UseStatement { keyspace })
    }

    // ---------------------------------------------------------------
    // TRUNCATE
    // ---------------------------------------------------------------

    fn parse_truncate(&mut self) -> Result<TruncateStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Truncate))?;
        // Optional TABLE keyword
        self.lexer.eat(&TokenKind::Keyword(Keyword::Table))?;
        let (keyspace, table) = self.parse_table_ref()?;
        Ok(TruncateStatement { keyspace, table })
    }

    // ---------------------------------------------------------------
    // COMPACT
    // ---------------------------------------------------------------

    fn parse_compact(&mut self) -> Result<CompactStatement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Compact))?;
        self.lexer.eat(&TokenKind::Keyword(Keyword::Table))?;
        let (keyspace, table) = self.parse_table_ref()?;
        Ok(CompactStatement { keyspace, table })
    }

    // ---------------------------------------------------------------
    // GRANT / REVOKE
    // ---------------------------------------------------------------

    fn parse_grant(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Grant))?;
        // `GRANT ALL ...` is always a permission grant.
        if matches!(self.lexer.peek()?.kind, TokenKind::Keyword(Keyword::All)) {
            let permissions = self.parse_permissions()?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::On))?;
            let resource = self.parse_resource()?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::To))?;
            let role = self.parse_ident()?;
            return Ok(Statement::Grant(GrantStatement {
                permissions,
                resource,
                role,
            }));
        }

        let first = self.parse_ident()?;
        // `GRANT <role> TO <member>` — role membership (no ON / resource).
        if self.lexer.eat(&TokenKind::Keyword(Keyword::To))? {
            let member = self.parse_ident()?;
            return Ok(Statement::GrantRole {
                role: first,
                member,
            });
        }

        // Otherwise `first` is the first permission of a permission grant.
        let mut permissions = vec![first.to_uppercase()];
        while self.lexer.eat(&TokenKind::Comma)? {
            permissions.push(self.parse_ident()?.to_uppercase());
        }
        self.lexer.expect(&TokenKind::Keyword(Keyword::On))?;
        let resource = self.parse_resource()?;
        self.lexer.expect(&TokenKind::Keyword(Keyword::To))?;
        let role = self.parse_ident()?;
        Ok(Statement::Grant(GrantStatement {
            permissions,
            resource,
            role,
        }))
    }

    fn parse_revoke(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Revoke))?;
        if matches!(self.lexer.peek()?.kind, TokenKind::Keyword(Keyword::All)) {
            let permissions = self.parse_permissions()?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::On))?;
            let resource = self.parse_resource()?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::From))?;
            let role = self.parse_ident()?;
            return Ok(Statement::Revoke(RevokeStatement {
                permissions,
                resource,
                role,
            }));
        }

        let first = self.parse_ident()?;
        // `REVOKE <role> FROM <member>` — role membership.
        if self.lexer.eat(&TokenKind::Keyword(Keyword::From))? {
            let member = self.parse_ident()?;
            return Ok(Statement::RevokeRole {
                role: first,
                member,
            });
        }

        let mut permissions = vec![first.to_uppercase()];
        while self.lexer.eat(&TokenKind::Comma)? {
            permissions.push(self.parse_ident()?.to_uppercase());
        }
        self.lexer.expect(&TokenKind::Keyword(Keyword::On))?;
        let resource = self.parse_resource()?;
        self.lexer.expect(&TokenKind::Keyword(Keyword::From))?;
        let role = self.parse_ident()?;
        Ok(Statement::Revoke(RevokeStatement {
            permissions,
            resource,
            role,
        }))
    }

    fn parse_permissions(&mut self) -> Result<Vec<String>, CqlError> {
        // ALL [PERMISSIONS] or a comma-separated permission list
        // (SELECT, MODIFY, UNMASK, SELECT_MASKED, ...).
        if self.lexer.eat(&TokenKind::Keyword(Keyword::All))? {
            self.lexer.eat(&TokenKind::Keyword(Keyword::Permissions))?;
            Ok(vec!["ALL".to_string()])
        } else {
            let mut perms = vec![self.parse_ident()?.to_uppercase()];
            while self.lexer.eat(&TokenKind::Comma)? {
                perms.push(self.parse_ident()?.to_uppercase());
            }
            Ok(perms)
        }
    }

    fn parse_resource(&mut self) -> Result<GrantResource, CqlError> {
        let tok = self.lexer.peek()?;
        match &tok.kind {
            TokenKind::Keyword(Keyword::All) => {
                self.lexer.next_token()?;
                let tok2 = self.lexer.peek()?;
                match &tok2.kind {
                    TokenKind::Keyword(Keyword::Keyspace) => {
                        // Not a real keyword combo in CQL, but ALL KEYSPACES
                        self.lexer.next_token()?;
                        // Handle plural
                        Ok(GrantResource::AllKeyspaces)
                    }
                    TokenKind::Keyword(Keyword::Role) => {
                        self.lexer.next_token()?;
                        Ok(GrantResource::AllRoles)
                    }
                    _ => {
                        // "ALL KEYSPACES" — the word "keyspaces" is an ident, not a keyword
                        let ident = self.parse_ident()?;
                        if ident.eq_ignore_ascii_case("keyspaces") {
                            Ok(GrantResource::AllKeyspaces)
                        } else if ident.eq_ignore_ascii_case("roles") {
                            Ok(GrantResource::AllRoles)
                        } else if ident.eq_ignore_ascii_case("functions") {
                            // ALL FUNCTIONS IN KEYSPACE ks
                            self.lexer.expect(&TokenKind::Keyword(Keyword::In))?;
                            self.lexer.expect(&TokenKind::Keyword(Keyword::Keyspace))?;
                            let ks = self.parse_ident()?;
                            Ok(GrantResource::AllFunctions { keyspace: Some(ks) })
                        } else {
                            Err(CqlError::SyntaxError(format!(
                                "expected KEYSPACES, ROLES, or FUNCTIONS after ALL, got '{}'",
                                ident
                            )))
                        }
                    }
                }
            }
            TokenKind::Keyword(Keyword::Keyspace) => {
                self.lexer.next_token()?;
                let ks = self.parse_ident()?;
                Ok(GrantResource::Keyspace(ks))
            }
            TokenKind::Keyword(Keyword::Table) => {
                // Explicit `TABLE [ks.]table` resource form. Resolves to the
                // same Table resource as the bare `[ks.]table` form below —
                // the keyword does not widen the grant's scope.
                self.lexer.next_token()?;
                let (ks, table) = self.parse_table_ref()?;
                Ok(GrantResource::Table(ks, table))
            }
            TokenKind::Keyword(Keyword::Role) => {
                self.lexer.next_token()?;
                let role = self.parse_ident()?;
                Ok(GrantResource::Role(role))
            }
            TokenKind::Keyword(Keyword::Function) => {
                self.lexer.next_token()?;
                // FUNCTION [ks.]name(arg_type, ...)
                let (ks, name) = self.parse_table_ref()?;
                // Parse argument types in parentheses
                let arg_types = if self.lexer.eat(&TokenKind::LParen)? {
                    if self.lexer.eat(&TokenKind::RParen)? {
                        vec![]
                    } else {
                        let mut types = vec![self.parse_cql_type_name()?];
                        while self.lexer.eat(&TokenKind::Comma)? {
                            types.push(self.parse_cql_type_name()?);
                        }
                        self.lexer.expect(&TokenKind::RParen)?;
                        types
                    }
                } else {
                    vec![]
                };
                Ok(GrantResource::Function {
                    keyspace: ks,
                    name,
                    arg_types,
                })
            }
            _ => {
                // Table resource: [ks.]table
                let (ks, table) = self.parse_table_ref()?;
                Ok(GrantResource::Table(ks, table))
            }
        }
    }

    // ---------------------------------------------------------------
    // SUBSCRIBE / UNSUBSCRIBE
    // ---------------------------------------------------------------

    fn parse_subscribe(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Subscribe))?;

        // The inner statement must be a SELECT
        let tok = self.lexer.peek()?;
        if !matches!(tok.kind, TokenKind::Keyword(Keyword::Select)) {
            return Err(CqlError::SyntaxError(
                "SUBSCRIBE requires a SELECT statement".to_string(),
            ));
        }
        let inner = self.parse_select().map(Statement::Select)?;

        // Optional `ON LOCAL | COMMITTED | LOCAL, COMMITTED` — selects the
        // event-driven change-data-capture stream(s). Absent => snapshot mode.
        let streams = if self.lexer.eat(&TokenKind::Keyword(Keyword::On))? {
            let mut local = false;
            let mut committed = false;
            loop {
                // Scope the peek borrow so we can advance the lexer afterwards.
                let which = {
                    let tok = self.lexer.peek()?;
                    match &tok.kind {
                        TokenKind::Ident(s) if s.eq_ignore_ascii_case("local") => 0u8,
                        TokenKind::Ident(s) if s.eq_ignore_ascii_case("committed") => 1u8,
                        _ => {
                            return Err(CqlError::SyntaxError(
                                "SUBSCRIBE ... ON expects LOCAL and/or COMMITTED".to_string(),
                            ))
                        }
                    }
                };
                self.lexer.next_token()?;
                if which == 0 {
                    local = true;
                } else {
                    committed = true;
                }
                if !self.lexer.eat(&TokenKind::Comma)? {
                    break;
                }
            }
            SubscribeStreams::Cdc { local, committed }
        } else {
            SubscribeStreams::Snapshot
        };

        // Optional EVERY <duration>
        let interval = if self.lexer.eat(&TokenKind::Keyword(Keyword::Every))? {
            let dur = self.parse_duration()?;
            if dur < Duration::from_millis(500) {
                return Err(CqlError::SyntaxError(format!(
                    "SUBSCRIBE interval must be at least 500ms, got {}ms",
                    dur.as_millis()
                )));
            }
            Some(dur)
        } else {
            None
        };

        // Optional DELTA
        let delta = self.lexer.eat(&TokenKind::Keyword(Keyword::Delta))?;

        Ok(Statement::Subscribe(SubscribeSpec {
            inner: Box::new(inner),
            interval,
            delta,
            streams,
        }))
    }

    fn parse_unsubscribe(&mut self) -> Result<Statement, CqlError> {
        self.lexer
            .expect(&TokenKind::Keyword(Keyword::Unsubscribe))?;

        // Optional integer stream_id
        let tok = self.lexer.peek()?;
        let stream_id = if let TokenKind::IntegerLiteral(n) = tok.kind {
            self.lexer.next_token()?;
            let id = u16::try_from(n)
                .map_err(|_| CqlError::SyntaxError(format!("stream_id out of u16 range: {n}")))?;
            Some(id)
        } else {
            None
        };

        Ok(Statement::Unsubscribe { stream_id })
    }

    fn parse_explain(&mut self) -> Result<Statement, CqlError> {
        self.lexer.expect(&TokenKind::Keyword(Keyword::Explain))?;

        // EXPLAIN requires a SELECT statement
        let tok = self.lexer.peek()?;
        if !matches!(tok.kind, TokenKind::Keyword(Keyword::Select)) {
            return Err(CqlError::SyntaxError(
                "EXPLAIN requires a SELECT statement".to_string(),
            ));
        }
        let select = self.parse_select()?;
        Ok(Statement::Explain(Box::new(select)))
    }

    /// Parse a duration string like `5s`, `500ms`, `1m`.
    ///
    /// The lexer produces these as a single `Ident` token (e.g. `"5s"`)
    /// because a digit run followed by letters is read as one alphanumeric word.
    fn parse_duration(&mut self) -> Result<Duration, CqlError> {
        let tok = self.lexer.next_token()?;
        let text = match &tok.kind {
            TokenKind::Ident(s) => s.to_string(),
            TokenKind::StringLiteral(s) => s.to_string(),
            _ => {
                return Err(CqlError::SyntaxError(format!(
                    "expected duration (e.g. 5s, 500ms, 1m), got {:?} at position {}",
                    tok.kind, tok.pos
                )))
            }
        };

        // Split into numeric prefix and unit suffix
        let split_pos = text.find(|c: char| !c.is_ascii_digit()).ok_or_else(|| {
            CqlError::SyntaxError(format!(
                "expected duration with unit suffix (s, ms, m), got {:?}",
                text
            ))
        })?;

        let (num_str, unit) = text.split_at(split_pos);
        let value: u64 = num_str.parse().map_err(|_| {
            CqlError::SyntaxError(format!("invalid duration number: {:?}", num_str))
        })?;

        match unit {
            "s" => Ok(Duration::from_secs(value)),
            "ms" => Ok(Duration::from_millis(value)),
            "m" => Ok(Duration::from_secs(value * 60)),
            _ => Err(CqlError::SyntaxError(format!(
                "unknown duration unit {:?}, expected s, ms, or m",
                unit
            ))),
        }
    }

    // ---------------------------------------------------------------
    // WHERE clauses
    // ---------------------------------------------------------------

    fn parse_where_clauses(&mut self) -> Result<WhereResult, CqlError> {
        let mut clauses = vec![];
        let mut geo_predicates = vec![];
        loop {
            let tuple_columns = if self.lexer.eat(&TokenKind::LParen)? {
                let columns = self.parse_ident_list()?;
                self.lexer.expect(&TokenKind::RParen)?;
                if columns.len() < 2 {
                    return Err(CqlError::SyntaxError(
                        "a tuple WHERE restriction requires at least two columns".to_string(),
                    ));
                }
                Some(columns)
            } else {
                None
            };
            let column = if tuple_columns.is_some() {
                String::new()
            } else {
                self.parse_ident()?
            };

            // Check for token(column) pattern: `token` followed by `(`.
            let has_lparen = tuple_columns.is_none() && self.lexer.eat(&TokenKind::LParen)?;
            let is_token_fn = column.eq_ignore_ascii_case("token") && has_lparen;
            // Geospatial function predicates: GEO_WITHIN_RADIUS / GEO_WITHIN_BBOX.
            // They appear in predicate position as a function call over a geo
            // column, not as a scalar `col op value` comparison.
            if has_lparen && column.eq_ignore_ascii_case("geo_within_radius") {
                geo_predicates.push(self.parse_geo_within_radius()?);
                if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                    break;
                }
                continue;
            }
            if has_lparen && column.eq_ignore_ascii_case("geo_within_bbox") {
                geo_predicates.push(self.parse_geo_within_bbox()?);
                if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                    break;
                }
                continue;
            }
            if has_lparen && column.eq_ignore_ascii_case("st_within") {
                geo_predicates.push(self.parse_st_within()?);
                if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                    break;
                }
                continue;
            }
            let actual_column = if is_token_fn {
                let col = self.parse_ident()?;
                self.lexer.expect(&TokenKind::RParen)?;
                col
            } else if has_lparen {
                // An aggregate over the rows a predicate selects is not a
                // predicate: reject it here, by name, instead of reporting it as
                // an unsupported UDF call.
                if let Some(kind) = AggregateKind::from_name(&column) {
                    return Err(CqlError::SyntaxError(format!(
                        "aggregate function {}() is not allowed in a WHERE clause: aggregates \
                         are SELECT projections over the rows the predicate selected",
                        kind.as_str()
                    )));
                }
                return Err(CqlError::SyntaxError(
                    "UDF calls on the left-hand side of WHERE predicates are not supported; place scalar UDF calls on the right-hand side with ALLOW FILTERING"
                        .to_string(),
                ));
            } else {
                column
            };

            let op = self.parse_comparison_op()?;
            let mut value = if op == ComparisonOp::In {
                // IN (term, term, ...)
                self.lexer.expect(&TokenKind::LParen)?;
                let terms = self.parse_term_list()?;
                self.lexer.expect(&TokenKind::RParen)?;
                Term::InList(terms)
            } else {
                self.parse_where_value()?
            };
            if let Some(columns) = tuple_columns.as_ref() {
                if !matches!(
                    op,
                    ComparisonOp::Eq
                        | ComparisonOp::Lt
                        | ComparisonOp::Le
                        | ComparisonOp::Gt
                        | ComparisonOp::Ge
                ) {
                    return Err(CqlError::SyntaxError(
                        "tuple WHERE restrictions support only =, <, <=, >, and >=".to_string(),
                    ));
                }
                let Term::TupleLiteral(values) = &value else {
                    return Err(CqlError::SyntaxError(
                        "a tuple WHERE restriction requires a tuple value".to_string(),
                    ));
                };
                if values.len() != columns.len() {
                    return Err(CqlError::SyntaxError(format!(
                        "tuple WHERE restriction has {} columns but {} values",
                        columns.len(),
                        values.len()
                    )));
                }
                value = Term::TupleRestriction {
                    columns: columns.clone(),
                    values: values.clone(),
                };
            }
            clauses.push(WhereClause {
                column: actual_column,
                op,
                value,
                token_fn: is_token_fn,
            });
            if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                break;
            }
        }
        Ok((clauses, geo_predicates))
    }

    /// Parse WHERE clauses in a context (UPDATE/DELETE) that does not support
    /// geospatial function predicates. Rejects them with a clear error rather
    /// than silently dropping them.
    fn parse_scalar_where_clauses(&mut self) -> Result<Vec<WhereClause>, CqlError> {
        let (clauses, geo_predicates) = self.parse_where_clauses()?;
        if !geo_predicates.is_empty() {
            return Err(CqlError::SyntaxError(
                "geospatial WHERE predicates (GEO_WITHIN_RADIUS / GEO_WITHIN_BBOX / ST_WITHIN) \
                 are only supported in SELECT statements"
                    .to_string(),
            ));
        }
        if clauses
            .iter()
            .any(|clause| clause.tuple_column_names().is_some())
        {
            return Err(CqlError::SyntaxError(
                "tuple WHERE restrictions are supported only in SELECT statements".to_string(),
            ));
        }
        Ok(clauses)
    }

    /// Parse the body of `GEO_WITHIN_RADIUS(col, (lat, lon), radius_m)` after
    /// the function name and opening `(` have been consumed.
    fn parse_geo_within_radius(&mut self) -> Result<GeoPredicate, CqlError> {
        let column = self.parse_ident()?;
        self.lexer.expect(&TokenKind::Comma)?;
        let (lat, lon) = self.parse_lat_lon_tuple()?;
        self.lexer.expect(&TokenKind::Comma)?;
        let radius_m = self.parse_signed_float()?;
        self.lexer.expect(&TokenKind::RParen)?;
        Ok(GeoPredicate::WithinRadius {
            column,
            lat,
            lon,
            radius_m,
        })
    }

    /// Parse the body of `GEO_WITHIN_BBOX(col, (sw_lat, sw_lon), (ne_lat, ne_lon))`
    /// after the function name and opening `(` have been consumed.
    fn parse_geo_within_bbox(&mut self) -> Result<GeoPredicate, CqlError> {
        let column = self.parse_ident()?;
        self.lexer.expect(&TokenKind::Comma)?;
        let sw = self.parse_lat_lon_tuple()?;
        self.lexer.expect(&TokenKind::Comma)?;
        let ne = self.parse_lat_lon_tuple()?;
        self.lexer.expect(&TokenKind::RParen)?;
        Ok(GeoPredicate::WithinBbox { column, sw, ne })
    }

    /// Parse the body of `ST_WITHIN(col, ((lat1, lon1), (lat2, lon2), ...))`
    /// after the function name and opening `(` have been consumed. The polygon
    /// is the outer ring of `(lat, lon)` vertices; an explicit closing vertex is
    /// permitted (the executor closes the ring regardless). A ring with fewer
    /// than three vertices cannot enclose any area and is rejected here rather
    /// than silently matching nothing.
    fn parse_st_within(&mut self) -> Result<GeoPredicate, CqlError> {
        let column = self.parse_ident()?;
        self.lexer.expect(&TokenKind::Comma)?;
        // Outer `(` of the vertex list.
        self.lexer.expect(&TokenKind::LParen)?;
        let mut vertices = vec![self.parse_lat_lon_tuple()?];
        while self.lexer.eat(&TokenKind::Comma)? {
            vertices.push(self.parse_lat_lon_tuple()?);
        }
        self.lexer.expect(&TokenKind::RParen)?;
        self.lexer.expect(&TokenKind::RParen)?;

        // A closing vertex equal to the first is allowed; count distinct ring
        // vertices for the minimum-3 check.
        let effective = if vertices.len() >= 2 && vertices.first() == vertices.last() {
            vertices.len() - 1
        } else {
            vertices.len()
        };
        if effective < 3 {
            return Err(CqlError::SyntaxError(format!(
                "ST_WITHIN polygon needs at least 3 distinct vertices, got {effective}"
            )));
        }
        Ok(GeoPredicate::WithinPolygon { column, vertices })
    }

    fn parse_comparison_op(&mut self) -> Result<ComparisonOp, CqlError> {
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::Eq => Ok(ComparisonOp::Eq),
            TokenKind::Lt => Ok(ComparisonOp::Lt),
            TokenKind::Gt => Ok(ComparisonOp::Gt),
            TokenKind::LtEq => Ok(ComparisonOp::Le),
            TokenKind::GtEq => Ok(ComparisonOp::Ge),
            TokenKind::NotEq => Ok(ComparisonOp::Ne),
            TokenKind::Keyword(Keyword::In) => Ok(ComparisonOp::In),
            TokenKind::Keyword(Keyword::Contains) => {
                // Check for CONTAINS KEY
                if self.lexer.eat(&TokenKind::Keyword(Keyword::Key))? {
                    Ok(ComparisonOp::ContainsKey)
                } else {
                    Ok(ComparisonOp::Contains)
                }
            }
            TokenKind::Keyword(Keyword::Sounds) => {
                // SOUNDS LIKE — phonetic comparison operator
                self.lexer.expect(&TokenKind::Keyword(Keyword::Like))?;
                Ok(ComparisonOp::SoundsLike)
            }
            TokenKind::Keyword(Keyword::Like) => Ok(ComparisonOp::Like),
            _ => Err(CqlError::SyntaxError(format!(
                "expected comparison operator, got {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    // ---------------------------------------------------------------
    // Term parsing (with nesting depth tracking — M2)
    // ---------------------------------------------------------------

    fn parse_term(&mut self) -> Result<Term, CqlError> {
        self.parse_primary_term()
    }

    /// Parse a value in WHERE-predicate position, allowing trailing temporal
    /// arithmetic `base ± <duration>` (the only place CQL permits `±` after a
    /// value — elsewhere `+`/`-` are UPDATE SET collection/counter operators).
    fn parse_where_value(&mut self) -> Result<Term, CqlError> {
        let base = self.parse_term()?;
        if matches!(self.lexer.peek()?.kind, TokenKind::Plus | TokenKind::Minus) {
            let subtract = matches!(self.lexer.next_token()?.kind, TokenKind::Minus);
            let offset = self.parse_duration_term()?;
            return Ok(Term::TemporalArithmetic {
                base: Box::new(base),
                subtract,
                offset: Box::new(offset),
            });
        }
        Ok(base)
    }

    /// Parse a duration literal: ISO-8601 (`P1Y2M3D`) or compact (`2d`,
    /// `1mo3d`). The lexer emits both forms as a single identifier token.
    fn parse_duration_term(&mut self) -> Result<Term, CqlError> {
        let tok = self.lexer.peek()?;
        if let TokenKind::Ident(s) = &tok.kind {
            let components = if crate::duration::is_iso_duration(s) {
                crate::duration::parse_iso_duration(s)
            } else if crate::duration::is_compact_duration(s) {
                crate::duration::parse_compact_duration(s)
            } else {
                return Err(CqlError::SyntaxError(format!(
                    "expected a duration, got {:?} at position {}",
                    tok.kind, tok.pos
                )));
            }
            .map_err(CqlError::SyntaxError)?;
            self.lexer.next_token()?;
            return Ok(Term::Duration {
                months: components.months,
                days: components.days,
                nanos: components.nanos,
            });
        }
        Err(CqlError::SyntaxError(format!(
            "expected a duration, got {:?} at position {}",
            tok.kind, tok.pos
        )))
    }

    fn parse_primary_term(&mut self) -> Result<Term, CqlError> {
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::StringLiteral(s) => Ok(Term::StringLiteral(s)),
            TokenKind::IntegerLiteral(n) => Ok(Term::IntegerLiteral(n)),
            TokenKind::LargeInteger(s) => Ok(Term::LargeInteger(s.into())),
            TokenKind::FloatLiteral(f) => Ok(self.lexer.float_term(tok.pos, f, false)),
            TokenKind::UuidLiteral(u) => Ok(Term::UuidLiteral(u)),
            TokenKind::BlobLiteral(b) => Ok(Term::BlobLiteral(b)),
            TokenKind::Keyword(Keyword::True) => Ok(Term::BoolLiteral(true)),
            TokenKind::Keyword(Keyword::False) => Ok(Term::BoolLiteral(false)),
            TokenKind::Keyword(Keyword::Null) => Ok(Term::Null),
            TokenKind::QuestionMark => Ok(Term::BindMarker(None)),
            TokenKind::NamedBind(name) => Ok(Term::BindMarker(Some(name))),
            TokenKind::Minus => {
                // Negative number
                let next = self.lexer.next_token()?;
                match next.kind {
                    TokenKind::IntegerLiteral(n) => {
                        let neg = n.checked_neg().ok_or_else(|| {
                            CqlError::SyntaxError(format!("integer overflow negating {n}"))
                        })?;
                        Ok(Term::IntegerLiteral(neg))
                    }
                    TokenKind::LargeInteger(s) => Ok(Term::LargeInteger(format!("-{s}"))),
                    TokenKind::FloatLiteral(f) => Ok(self.lexer.float_term(next.pos, f, true)),
                    _ => Err(CqlError::SyntaxError(format!(
                        "expected number after '-', got {:?} at position {}",
                        next.kind, next.pos
                    ))),
                }
            }
            TokenKind::LBracket => {
                // List literal: [a, b, c]
                self.enter_nesting()?;
                let result = self.parse_list_literal();
                self.exit_nesting();
                result
            }
            TokenKind::LBrace => {
                // Map or set literal: {k:v, ...} or {a, b, ...}
                self.enter_nesting()?;
                let result = self.parse_map_or_set_literal();
                self.exit_nesting();
                result
            }
            TokenKind::LParen => {
                // Tuple literal: (a, b, ...)
                self.enter_nesting()?;
                let result = self.parse_tuple_literal();
                self.exit_nesting();
                result
            }
            // Identifiers and function calls
            TokenKind::Ident(name) => {
                let name = name.to_string();
                // A standalone duration literal in value position — ISO-8601
                // (`P1Y2M3D`) or compact (`2d`, `1mo3d`) — both lex as a single
                // identifier. Not when followed by `(` (which makes it a call).
                if self.lexer.peek()?.kind != TokenKind::LParen {
                    let dur = if crate::duration::is_iso_duration(&name) {
                        Some(crate::duration::parse_iso_duration(&name))
                    } else if crate::duration::is_compact_duration(&name) {
                        Some(crate::duration::parse_compact_duration(&name))
                    } else {
                        None
                    };
                    if let Some(d) = dur {
                        let d = d.map_err(CqlError::SyntaxError)?;
                        return Ok(Term::Duration {
                            months: d.months,
                            days: d.days,
                            nanos: d.nanos,
                        });
                    }
                }
                if self.lexer.eat(&TokenKind::LParen)? {
                    // An aggregate is a SELECT projection, never an expression:
                    // `COUNT(SUM(c))` and `WHERE COUNT(c) > 1` are rejected here,
                    // as a syntax error, rather than reaching execution as a
                    // function call that no layer knows how to evaluate.
                    if let Some(kind) = AggregateKind::from_name(&name) {
                        return Err(CqlError::SyntaxError(format!(
                            "aggregate function {}() is not allowed here: aggregates are \
                             SELECT projections, never nested inside another aggregate and \
                             never part of a WHERE clause",
                            kind.as_str()
                        )));
                    }
                    // Function call: name(args...)
                    self.enter_nesting()?;
                    let mut args = vec![];
                    if self.lexer.peek()?.kind != TokenKind::RParen {
                        args.push(self.parse_term()?);
                        while self.lexer.eat(&TokenKind::Comma)? {
                            args.push(self.parse_term()?);
                        }
                    }
                    self.lexer.expect(&TokenKind::RParen)?;
                    self.exit_nesting();
                    Ok(Term::FunctionCall {
                        keyspace: None,
                        name,
                        args,
                    })
                } else {
                    // Bare identifier in term position (column reference)
                    Ok(Term::FunctionCall {
                        keyspace: None,
                        name,
                        args: vec![],
                    })
                }
            }
            // Keywords that can be used as function names (uuid, now, toDate, etc.)
            TokenKind::Keyword(kw) => {
                let name = Self::keyword_as_ident(kw);
                if self.lexer.eat(&TokenKind::LParen)? {
                    self.enter_nesting()?;
                    let mut args = vec![];
                    if self.lexer.peek()?.kind != TokenKind::RParen {
                        args.push(self.parse_term()?);
                        while self.lexer.eat(&TokenKind::Comma)? {
                            args.push(self.parse_term()?);
                        }
                    }
                    self.lexer.expect(&TokenKind::RParen)?;
                    self.exit_nesting();
                    Ok(Term::FunctionCall {
                        keyspace: None,
                        name,
                        args,
                    })
                } else {
                    // Keyword used as bare identifier — this is likely a syntax error
                    // in most contexts, but we let the caller decide.
                    Ok(Term::FunctionCall {
                        keyspace: None,
                        name,
                        args: vec![],
                    })
                }
            }
            _ => Err(CqlError::SyntaxError(format!(
                "expected term, got {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    fn parse_list_literal(&mut self) -> Result<Term, CqlError> {
        let mut elements = vec![];
        if self.lexer.eat(&TokenKind::RBracket)? {
            return Ok(Term::ListLiteral(elements));
        }
        loop {
            if elements.len() >= MAX_COLLECTION_ELEMENTS {
                return Err(CqlError::SyntaxError("collection too large".to_string()));
            }
            elements.push(self.parse_term()?);
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        self.lexer.expect(&TokenKind::RBracket)?;
        Ok(Term::ListLiteral(elements))
    }

    fn parse_map_or_set_literal(&mut self) -> Result<Term, CqlError> {
        // Empty braces → empty map (we choose map; empty set and empty map look the same)
        if self.lexer.eat(&TokenKind::RBrace)? {
            return Ok(Term::MapLiteral(vec![]));
        }

        // Parse first term, then disambiguate
        let first = self.parse_term()?;

        if self.lexer.eat(&TokenKind::Colon)? {
            // Map literal
            let first_val = self.parse_term()?;
            let mut entries = vec![(first, first_val)];
            while self.lexer.eat(&TokenKind::Comma)? {
                if entries.len() >= MAX_COLLECTION_ELEMENTS {
                    return Err(CqlError::SyntaxError("collection too large".to_string()));
                }
                let k = self.parse_term()?;
                self.lexer.expect(&TokenKind::Colon)?;
                let v = self.parse_term()?;
                entries.push((k, v));
            }
            self.lexer.expect(&TokenKind::RBrace)?;
            Ok(Term::MapLiteral(entries))
        } else {
            // Set literal
            let mut elements = vec![first];
            while self.lexer.eat(&TokenKind::Comma)? {
                if elements.len() >= MAX_COLLECTION_ELEMENTS {
                    return Err(CqlError::SyntaxError("collection too large".to_string()));
                }
                elements.push(self.parse_term()?);
            }
            self.lexer.expect(&TokenKind::RBrace)?;
            Ok(Term::SetLiteral(elements))
        }
    }

    fn parse_tuple_literal(&mut self) -> Result<Term, CqlError> {
        let mut elements = vec![];
        if self.lexer.eat(&TokenKind::RParen)? {
            return Ok(Term::TupleLiteral(elements));
        }
        loop {
            if elements.len() >= MAX_COLLECTION_ELEMENTS {
                return Err(CqlError::SyntaxError("collection too large".to_string()));
            }
            elements.push(self.parse_term()?);
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        self.lexer.expect(&TokenKind::RParen)?;
        Ok(Term::TupleLiteral(elements))
    }

    // ---------------------------------------------------------------
    // CQL type name parsing (with nesting depth — M2)
    // ---------------------------------------------------------------

    fn parse_cql_type_name(&mut self) -> Result<CqlTypeName, CqlError> {
        let tok = self.lexer.next_token()?;
        let type_name = match &tok.kind {
            TokenKind::Keyword(kw) => Self::keyword_to_type_string(kw),
            TokenKind::Ident(s) => Some(s.to_lowercase()),
            _ => None,
        };

        let type_name = type_name.ok_or_else(|| {
            CqlError::SyntaxError(format!(
                "expected type name, got {:?} at position {}",
                tok.kind, tok.pos
            ))
        })?;

        match type_name.as_str() {
            "list" => {
                self.enter_nesting()?;
                self.lexer.expect(&TokenKind::Lt)?;
                let inner = self.parse_cql_type_name()?;
                self.lexer.expect(&TokenKind::Gt)?;
                self.exit_nesting();
                Ok(CqlTypeName::List(Box::new(inner)))
            }
            "set" => {
                self.enter_nesting()?;
                self.lexer.expect(&TokenKind::Lt)?;
                let inner = self.parse_cql_type_name()?;
                self.lexer.expect(&TokenKind::Gt)?;
                self.exit_nesting();
                Ok(CqlTypeName::Set(Box::new(inner)))
            }
            "map" => {
                self.enter_nesting()?;
                self.lexer.expect(&TokenKind::Lt)?;
                let key_type = self.parse_cql_type_name()?;
                self.lexer.expect(&TokenKind::Comma)?;
                let val_type = self.parse_cql_type_name()?;
                self.lexer.expect(&TokenKind::Gt)?;
                self.exit_nesting();
                Ok(CqlTypeName::Map(Box::new(key_type), Box::new(val_type)))
            }
            "tuple" => {
                self.enter_nesting()?;
                self.lexer.expect(&TokenKind::Lt)?;
                let mut types = vec![self.parse_cql_type_name()?];
                while self.lexer.eat(&TokenKind::Comma)? {
                    types.push(self.parse_cql_type_name()?);
                }
                self.lexer.expect(&TokenKind::Gt)?;
                self.exit_nesting();
                Ok(CqlTypeName::Tuple(types))
            }
            "frozen" => {
                self.enter_nesting()?;
                self.lexer.expect(&TokenKind::Lt)?;
                let inner = self.parse_cql_type_name()?;
                self.lexer.expect(&TokenKind::Gt)?;
                self.exit_nesting();
                Ok(CqlTypeName::Frozen(Box::new(inner)))
            }
            "vector" => {
                self.enter_nesting()?;
                self.lexer.expect(&TokenKind::Lt)?;
                let elem_type = self.parse_cql_type_name()?;
                self.lexer.expect(&TokenKind::Comma)?;
                // Dimension is an integer literal inside the angle brackets
                let dim_tok = self.lexer.next_token()?;
                let dimension = match &dim_tok.kind {
                    TokenKind::IntegerLiteral(n) => {
                        if *n <= 0 {
                            return Err(CqlError::SyntaxError(
                                "vector dimension must be a positive integer".into(),
                            ));
                        }
                        *n as usize
                    }
                    _ => {
                        return Err(CqlError::SyntaxError(format!(
                            "expected integer dimension for vector type, got {:?}",
                            dim_tok.kind
                        )));
                    }
                };
                self.lexer.expect(&TokenKind::Gt)?;
                self.exit_nesting();
                Ok(CqlTypeName::Vector(Box::new(elem_type), dimension))
            }
            _ => Ok(CqlTypeName::Simple(type_name)),
        }
    }

    /// Map keywords to their type name strings for CQL column types.
    fn keyword_to_type_string(kw: &Keyword) -> Option<String> {
        let s = match kw {
            Keyword::Int => "int",
            Keyword::Bigint => "bigint",
            Keyword::Text => "text",
            Keyword::Varchar => "varchar",
            Keyword::Blob => "blob",
            Keyword::Boolean => "boolean",
            Keyword::Float => "float",
            Keyword::Double => "double",
            Keyword::Uuid => "uuid",
            Keyword::Timeuuid => "timeuuid",
            Keyword::Inet => "inet",
            Keyword::Varint => "varint",
            Keyword::Decimal => "decimal",
            Keyword::Date => "date",
            Keyword::Time => "time",
            Keyword::Timestamp => "timestamp",
            Keyword::Smallint => "smallint",
            Keyword::Tinyint => "tinyint",
            Keyword::Ascii => "ascii",
            Keyword::Counter => "counter",
            Keyword::List => "list",
            Keyword::Set => "set",
            Keyword::Map => "map",
            Keyword::Tuple => "tuple",
            Keyword::Frozen => "frozen",
            _ => return None,
        };
        Some(s.to_string())
    }

    // ---------------------------------------------------------------
    // USING clause
    // ---------------------------------------------------------------

    fn parse_using_clause(&mut self) -> Result<UsingClause, CqlError> {
        if self.lexer.eat(&TokenKind::Keyword(Keyword::Using))? {
            self.parse_using_clause_body()
        } else {
            Ok(UsingClause::default())
        }
    }

    /// Parse the body of a `USING` clause. Each value is captured as a
    /// `Term` (literal or bind marker) so the prepare path can register
    /// `USING TIMESTAMP ?` / `USING TTL ?` placeholders correctly
    /// (Gap 10 in `ferrosa-nosqlbench/docs/initial-gaps-found.md`).
    ///
    /// `DEADLINE` is the last option: its marker then always binds after those
    /// of `TIMESTAMP` and `TTL`. It is not a reserved word, so a column may
    /// still be named `deadline`.
    fn parse_using_clause_body(&mut self) -> Result<UsingClause, CqlError> {
        let mut using = UsingClause::default();
        loop {
            let tok = self.lexer.peek()?;
            match &tok.kind {
                TokenKind::Keyword(Keyword::Timestamp) => {
                    self.lexer.next_token()?;
                    using.timestamp = Some(self.parse_using_value("TIMESTAMP")?);
                }
                TokenKind::Keyword(Keyword::Ttl) => {
                    self.lexer.next_token()?;
                    using.ttl = Some(self.parse_using_value("TTL")?);
                }
                TokenKind::Ident(name) if name.eq_ignore_ascii_case("deadline") => {
                    self.lexer.next_token()?;
                    using.deadline = Some(self.parse_using_value("DEADLINE")?);
                }
                _ => {
                    return Err(CqlError::SyntaxError(format!(
                        "expected TIMESTAMP, TTL or DEADLINE in USING clause, \
                         got {:?} at position {}",
                        tok.kind, tok.pos
                    )))
                }
            }
            if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                break;
            }
            if using.deadline.is_some() {
                return Err(CqlError::SyntaxError(
                    "DEADLINE must be the last option of a USING clause".into(),
                ));
            }
        }
        Ok(using)
    }

    /// The value of one `USING` option: an integer or a bind marker.
    fn parse_using_value(&mut self, option: &str) -> Result<Term, CqlError> {
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::IntegerLiteral(n) => Ok(Term::IntegerLiteral(n)),
            TokenKind::QuestionMark => Ok(Term::BindMarker(None)),
            TokenKind::NamedBind(name) => Ok(Term::BindMarker(Some(name))),
            _ => Err(CqlError::SyntaxError(format!(
                "expected integer or bind marker after {option}, got {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    // ---------------------------------------------------------------
    // Shared helpers
    // ---------------------------------------------------------------

    /// Parse a table reference: `ident` or `ident.ident` → (keyspace, table).
    fn parse_table_ref(&mut self) -> Result<(Option<String>, String), CqlError> {
        let first = self.parse_ident()?;
        if self.lexer.eat(&TokenKind::Dot)? {
            let second = self.parse_ident()?;
            Ok((Some(first), second))
        } else {
            Ok((None, first))
        }
    }

    /// Parse an identifier from the next token.
    ///
    /// Accepts unquoted identifiers (lowercased), quoted identifiers
    /// (case-preserved), and keywords used as identifiers.
    fn parse_ident(&mut self) -> Result<String, CqlError> {
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::Ident(s) => Ok(s.to_lowercase()),
            TokenKind::QuotedIdent(s) => Ok(s), // preserve case for quoted
            TokenKind::Keyword(kw) => Ok(Self::keyword_as_ident(kw)),
            _ => Err(CqlError::SyntaxError(format!(
                "expected identifier, got {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    fn eat_ident_ci(&mut self, expected: &str) -> Result<bool, CqlError> {
        let tok = self.lexer.peek()?;
        let matches = match &tok.kind {
            TokenKind::Ident(s) => s.eq_ignore_ascii_case(expected),
            TokenKind::QuotedIdent(s) => s.eq_ignore_ascii_case(expected),
            TokenKind::Keyword(kw) => Self::keyword_as_ident(*kw).eq_ignore_ascii_case(expected),
            _ => false,
        };
        if matches {
            self.lexer.next_token()?;
        }
        Ok(matches)
    }

    /// Convert a keyword to its lowercase string form for use as an identifier.
    fn keyword_as_ident(kw: Keyword) -> String {
        match kw {
            Keyword::Select => "select",
            Keyword::Insert => "insert",
            Keyword::Update => "update",
            Keyword::Delete => "delete",
            Keyword::Create => "create",
            Keyword::Alter => "alter",
            Keyword::Drop => "drop",
            Keyword::From => "from",
            Keyword::Where => "where",
            Keyword::And => "and",
            Keyword::Or => "or",
            Keyword::In => "in",
            Keyword::Set => "set",
            Keyword::Into => "into",
            Keyword::Values => "values",
            Keyword::If => "if",
            Keyword::Exists => "exists",
            Keyword::Not => "not",
            Keyword::Primary => "primary",
            Keyword::Key => "key",
            Keyword::Table => "table",
            Keyword::Keyspace => "keyspace",
            Keyword::Role => "role",
            Keyword::Grant => "grant",
            Keyword::Revoke => "revoke",
            Keyword::On => "on",
            Keyword::To => "to",
            Keyword::Of => "of",
            Keyword::Use => "use",
            Keyword::Batch => "batch",
            Keyword::Begin => "begin",
            Keyword::Apply => "apply",
            Keyword::Unlogged => "unlogged",
            Keyword::Counter => "counter",
            Keyword::Logged => "logged",
            Keyword::Truncate => "truncate",
            Keyword::Order => "order",
            Keyword::By => "by",
            Keyword::Asc => "asc",
            Keyword::Desc => "desc",
            Keyword::Limit => "limit",
            Keyword::Allow => "allow",
            Keyword::Filtering => "filtering",
            Keyword::With => "with",
            Keyword::Replication => "replication",
            Keyword::DurableWrites => "durable_writes",
            Keyword::Password => "password", // pragma: allowlist secret
            Keyword::Superuser => "superuser",
            Keyword::Login => "login",
            Keyword::Nosuperuser => "nosuperuser",
            Keyword::Nologin => "nologin",
            Keyword::True => "true",
            Keyword::False => "false",
            Keyword::Null => "null",
            Keyword::Using => "using",
            Keyword::Timestamp => "timestamp",
            Keyword::Ttl => "ttl",
            Keyword::Int => "int",
            Keyword::Bigint => "bigint",
            Keyword::Text => "text",
            Keyword::Varchar => "varchar",
            Keyword::Blob => "blob",
            Keyword::Boolean => "boolean",
            Keyword::Float => "float",
            Keyword::Double => "double",
            Keyword::Uuid => "uuid",
            Keyword::Timeuuid => "timeuuid",
            Keyword::Inet => "inet",
            Keyword::Varint => "varint",
            Keyword::Decimal => "decimal",
            Keyword::Date => "date",
            Keyword::Time => "time",
            Keyword::Smallint => "smallint",
            Keyword::Tinyint => "tinyint",
            Keyword::Ascii => "ascii",
            Keyword::List => "list",
            Keyword::Map => "map",
            Keyword::Tuple => "tuple",
            Keyword::Frozen => "frozen",
            Keyword::Static => "static",
            Keyword::Clustering => "clustering",
            Keyword::Compact => "compact",
            Keyword::Storage => "storage",
            Keyword::Token => "token",
            Keyword::Writetime => "writetime",
            Keyword::All => "all",
            Keyword::Permissions => "permissions",
            Keyword::Index => "index",
            Keyword::Options => "options",
            Keyword::Subscribe => "subscribe",
            Keyword::Unsubscribe => "unsubscribe",
            Keyword::Every => "every",
            Keyword::Delta => "delta",
            Keyword::Type => "type",
            Keyword::Rename => "rename",
            Keyword::Add => "add",
            Keyword::Function => "function",
            Keyword::Returns => "returns",
            Keyword::Language => "language",
            Keyword::Called => "called",
            Keyword::Input => "input",
            Keyword::Replace => "replace",
            Keyword::Aggregate => "aggregate",
            Keyword::Sfunc => "sfunc",
            Keyword::Stype => "stype",
            Keyword::Finalfunc => "finalfunc",
            Keyword::Initcond => "initcond",
            Keyword::As => "as",
            Keyword::Contains => "contains",
            Keyword::Explain => "explain",
            Keyword::Distinct => "distinct",
            Keyword::Transaction => "transaction",
            Keyword::Commit => "commit",
            Keyword::Rollback => "rollback",
            Keyword::Sounds => "sounds",
            Keyword::Like => "like",
            Keyword::User => "user",
        }
        .to_string()
    }

    /// Parse a comma-separated list of identifiers.
    fn parse_ident_list(&mut self) -> Result<Vec<String>, CqlError> {
        let mut idents = vec![self.parse_ident()?];
        while self.lexer.eat(&TokenKind::Comma)? {
            idents.push(self.parse_ident()?);
        }
        Ok(idents)
    }

    /// Parse a comma-separated list of terms.
    fn parse_term_list(&mut self) -> Result<Vec<Term>, CqlError> {
        let mut terms = vec![];
        loop {
            if terms.len() >= MAX_COLLECTION_ELEMENTS {
                return Err(CqlError::SyntaxError("collection too large".to_string()));
            }
            terms.push(self.parse_term()?);
            if !self.lexer.eat(&TokenKind::Comma)? {
                break;
            }
        }
        Ok(terms)
    }

    /// Parse IF NOT EXISTS, returning true if present.
    fn parse_if_not_exists(&mut self) -> Result<bool, CqlError> {
        if self.lexer.eat(&TokenKind::Keyword(Keyword::If))? {
            self.lexer.expect(&TokenKind::Keyword(Keyword::Not))?;
            self.lexer.expect(&TokenKind::Keyword(Keyword::Exists))?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Parse IF EXISTS, returning true if present.
    ///
    /// Used by DDL statements (DROP TABLE, etc.) that only support IF EXISTS.
    fn parse_if_exists(&mut self) -> Result<bool, CqlError> {
        if self.lexer.eat(&TokenKind::Keyword(Keyword::If))? {
            self.lexer.expect(&TokenKind::Keyword(Keyword::Exists))?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Parse an IF clause on UPDATE/DELETE: either `IF EXISTS` or
    /// `IF col op value [AND col op value ...]`.
    ///
    /// Returns `(if_exists, if_conditions)`.
    fn parse_if_clause(&mut self) -> Result<(bool, Vec<IfCondition>), CqlError> {
        if !self.lexer.eat(&TokenKind::Keyword(Keyword::If))? {
            return Ok((false, vec![]));
        }
        if self.lexer.eat(&TokenKind::Keyword(Keyword::Exists))? {
            return Ok((true, vec![]));
        }
        let conditions = self.parse_if_conditions()?;
        Ok((false, conditions))
    }

    /// Parse one or more IF conditions: `col op value [AND col op value ...]`.
    fn parse_if_conditions(&mut self) -> Result<Vec<IfCondition>, CqlError> {
        let mut conditions = Vec::new();
        loop {
            let column = self.parse_ident()?;
            let operator = self.parse_if_operator()?;
            let value = if operator == IfOperator::In {
                self.lexer.expect(&TokenKind::LParen)?;
                let terms = self.parse_term_list()?;
                self.lexer.expect(&TokenKind::RParen)?;
                Term::InList(terms)
            } else {
                self.parse_term()?
            };
            conditions.push(IfCondition {
                column,
                operator,
                value,
            });
            if !self.lexer.eat(&TokenKind::Keyword(Keyword::And))? {
                break;
            }
        }
        Ok(conditions)
    }

    /// Parse a comparison operator in an IF condition.
    fn parse_if_operator(&mut self) -> Result<IfOperator, CqlError> {
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::Eq => Ok(IfOperator::Eq),
            TokenKind::NotEq => Ok(IfOperator::NotEq),
            TokenKind::Lt => Ok(IfOperator::Lt),
            TokenKind::Gt => Ok(IfOperator::Gt),
            TokenKind::LtEq => Ok(IfOperator::LtEq),
            TokenKind::GtEq => Ok(IfOperator::GtEq),
            TokenKind::Keyword(Keyword::In) => Ok(IfOperator::In),
            _ => Err(CqlError::SyntaxError(format!(
                "expected IF condition operator, got {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }

    /// Parse a boolean value (true/false).
    fn parse_bool(&mut self) -> Result<bool, CqlError> {
        let tok = self.lexer.next_token()?;
        match tok.kind {
            TokenKind::Keyword(Keyword::True) => Ok(true),
            TokenKind::Keyword(Keyword::False) => Ok(false),
            _ => Err(CqlError::SyntaxError(format!(
                "expected true or false, got {:?} at position {}",
                tok.kind, tok.pos
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---------------------------------------------------------------
    // DML tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_select_star() {
        let stmt = parse("SELECT * FROM users").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.columns, vec![SelectColumn::Star]);
                assert_eq!(s.table, "users");
                assert!(s.keyspace.is_none());
                assert!(s.where_clauses.is_empty());
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_select_with_keyspace() {
        let stmt = parse("SELECT id, name FROM ks.users WHERE id = 42").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert!(!s.distinct);
                assert_eq!(
                    s.columns,
                    vec![
                        SelectColumn::Column("id".into()),
                        SelectColumn::Column("name".into()),
                    ]
                );
                assert_eq!(s.keyspace, Some("ks".into()));
                assert_eq!(s.table, "users");
                assert_eq!(s.where_clauses.len(), 1);
                assert_eq!(s.where_clauses[0].column, "id");
                assert_eq!(s.where_clauses[0].op, ComparisonOp::Eq);
                assert_eq!(s.where_clauses[0].value, Term::IntegerLiteral(42));
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_select_where_like() {
        let stmt =
            parse("SELECT * FROM cycling.cyclist_name WHERE firstname LIKE 'm%' ALLOW FILTERING")
                .unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.where_clauses.len(), 1);
                assert_eq!(s.where_clauses[0].column, "firstname");
                assert_eq!(s.where_clauses[0].op, ComparisonOp::Like);
                assert_eq!(s.where_clauses[0].value, Term::StringLiteral("m%".into()));
                assert!(s.allow_filtering);
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_select_keyspace_qualified_function() {
        let stmt = parse("SELECT test.average(val) FROM atable").unwrap();
        match stmt {
            Statement::Select(s) => match &s.columns[0] {
                SelectColumn::FunctionCall {
                    keyspace,
                    name,
                    args,
                    ..
                } => {
                    assert_eq!(keyspace.as_deref(), Some("test"));
                    assert_eq!(name, "average");
                    assert_eq!(args.len(), 1);
                }
                other => panic!("expected qualified FunctionCall, got {:?}", other),
            },
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_where_temporal_arithmetic() {
        let stmt =
            parse("SELECT * FROM mytable WHERE d >= current_date() - 2d ALLOW FILTERING").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.where_clauses.len(), 1);
                match &s.where_clauses[0].value {
                    Term::TemporalArithmetic {
                        base,
                        subtract,
                        offset,
                    } => {
                        assert!(*subtract);
                        assert!(
                            matches!(base.as_ref(), Term::FunctionCall { name, .. } if name == "current_date")
                        );
                        assert_eq!(
                            offset.as_ref(),
                            &Term::Duration {
                                months: 0,
                                days: 2,
                                nanos: 0
                            }
                        );
                    }
                    other => panic!("expected TemporalArithmetic, got {:?}", other),
                }
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_duration_literals() {
        // Compact form as a standalone value.
        let stmt = parse("SELECT * FROM t WHERE x = 1mo3d ALLOW FILTERING").unwrap();
        match stmt {
            Statement::Select(s) => assert_eq!(
                s.where_clauses[0].value,
                Term::Duration {
                    months: 1,
                    days: 3,
                    nanos: 0
                }
            ),
            other => panic!("expected Select, got {:?}", other),
        }
        // ISO-8601 form, and the subtraction operator still untouched for non-WHERE.
        let stmt = parse("SELECT * FROM t WHERE x = P1Y2M3D ALLOW FILTERING").unwrap();
        match stmt {
            Statement::Select(s) => assert_eq!(
                s.where_clauses[0].value,
                Term::Duration {
                    months: 14,
                    days: 3,
                    nanos: 0
                }
            ),
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn counter_and_collection_update_not_treated_as_duration() {
        // Regression: `+`/`-` in UPDATE SET must stay collection/counter ops.
        assert!(parse("UPDATE t SET n = n + 1 WHERE k = 1").is_ok());
        assert!(parse("UPDATE t SET tags = tags + {'a'} WHERE k = 1").is_ok());
        assert!(parse("UPDATE t SET items = items - [1] WHERE k = 1").is_ok());
    }

    #[test]
    fn parse_select_with_order_limit() {
        let stmt = parse("SELECT * FROM events WHERE pk = 1 ORDER BY ts DESC LIMIT 10").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.order_by, vec![("ts".into(), OrderDirection::Desc)]);
                assert_eq!(s.limit, Some(crate::ast::Limit::Literal(10)));
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_select_with_parameterized_limit() {
        // Positional bind marker
        let stmt = parse("SELECT * FROM t WHERE pk = 1 LIMIT ?").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.limit, Some(crate::ast::Limit::BindMarker));
            }
            other => panic!("expected Select, got {:?}", other),
        }

        // Named bind marker
        let stmt = parse("SELECT * FROM t WHERE pk = 1 LIMIT :page_size").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(
                    s.limit,
                    Some(crate::ast::Limit::NamedBindMarker("page_size".into()))
                );
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_select_rejects_zero_limit_before_unbounded_routing() {
        let error = parse("SELECT * FROM t WHERE pk = 1 LIMIT 0").unwrap_err();
        assert!(
            matches!(error.kind(), crate::error::CqlErrorKind::SyntaxError(ref message) if message.contains("must be positive")),
            "zero LIMIT must fail loudly instead of aliasing the unbounded sentinel: {error:?}"
        );
    }

    #[test]
    fn parse_insert() {
        let stmt = parse("INSERT INTO users (id, name) VALUES (1, 'alice')").unwrap();
        match stmt {
            Statement::Insert(s) => {
                assert_eq!(s.table, "users");
                assert_eq!(s.columns, vec!["id".to_string(), "name".to_string()]);
                assert_eq!(
                    s.values,
                    vec![Term::IntegerLiteral(1), Term::StringLiteral("alice".into()),]
                );
                assert!(!s.if_not_exists);
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_insert_if_not_exists() {
        let stmt = parse("INSERT INTO t (k) VALUES (1) IF NOT EXISTS").unwrap();
        match stmt {
            Statement::Insert(s) => {
                assert!(s.if_not_exists);
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_insert_using_timestamp_ttl() {
        let stmt = parse("INSERT INTO t (k, v) VALUES (1, 'x') USING TIMESTAMP 12345 AND TTL 3600")
            .unwrap();
        match stmt {
            Statement::Insert(s) => {
                assert_eq!(s.using_timestamp, Some(Term::IntegerLiteral(12345)));
                assert_eq!(s.using_ttl, Some(Term::IntegerLiteral(3600)));
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_update() {
        let stmt = parse("UPDATE users SET name = 'bob' WHERE id = 1").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert_eq!(s.table, "users");
                assert_eq!(
                    s.assignments,
                    vec![Assignment::Simple {
                        column: "name".into(),
                        value: Term::StringLiteral("bob".into()),
                    }]
                );
                assert_eq!(s.where_clauses.len(), 1);
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_update_collection_add() {
        let stmt = parse("UPDATE t SET tags = tags + {'new_tag'} WHERE id = 1").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert_eq!(s.table, "t");
                assert_eq!(s.assignments.len(), 1);
                match &s.assignments[0] {
                    Assignment::Add { column, value, .. } => {
                        assert_eq!(column, "tags");
                        assert!(
                            matches!(value, Term::SetLiteral(elems) if elems.len() == 1),
                            "expected SetLiteral, got {:?}",
                            value
                        );
                    }
                    other => panic!("expected Add assignment, got {:?}", other),
                }
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_update_collection_sub() {
        let stmt = parse("UPDATE t SET items = items - ['old'] WHERE id = 1").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert_eq!(s.assignments.len(), 1);
                match &s.assignments[0] {
                    Assignment::Sub { column, value, .. } => {
                        assert_eq!(column, "items");
                        assert!(
                            matches!(value, Term::ListLiteral(elems) if elems.len() == 1),
                            "expected ListLiteral, got {:?}",
                            value
                        );
                    }
                    other => panic!("expected Sub assignment, got {:?}", other),
                }
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_delete() {
        let stmt = parse("DELETE FROM users WHERE id = 1").unwrap();
        match stmt {
            Statement::Delete(s) => {
                assert_eq!(s.table, "users");
                assert!(s.columns.is_empty());
                assert_eq!(s.where_clauses.len(), 1);
            }
            other => panic!("expected Delete, got {:?}", other),
        }
    }

    #[test]
    fn parse_delete_columns() {
        let stmt = parse("DELETE name, email FROM users WHERE id = 1").unwrap();
        match stmt {
            Statement::Delete(s) => {
                assert_eq!(
                    s.columns,
                    vec![
                        DeleteTarget::Column("name".into()),
                        DeleteTarget::Column("email".into()),
                    ]
                );
            }
            other => panic!("expected Delete, got {:?}", other),
        }
    }

    #[test]
    fn parse_delete_map_element() {
        let stmt = parse("DELETE social_links['twitter'] FROM users WHERE id = 1").unwrap();
        match stmt {
            Statement::Delete(s) => {
                assert_eq!(
                    s.columns,
                    vec![DeleteTarget::MapElement {
                        column: "social_links".into(),
                        key: Term::StringLiteral("twitter".into()),
                    }]
                );
                assert_eq!(s.table, "users");
                assert_eq!(s.where_clauses.len(), 1);
            }
            other => panic!("expected Delete, got {:?}", other),
        }
    }

    #[test]
    fn parse_batch() {
        let stmt = parse(
            "BEGIN BATCH INSERT INTO t (k) VALUES (1); INSERT INTO t (k) VALUES (2); APPLY BATCH",
        )
        .unwrap();
        match stmt {
            Statement::Batch(s) => {
                assert_eq!(s.batch_type, BatchType::Logged);
                assert_eq!(s.statements.len(), 2);
                assert!(matches!(s.statements[0], Statement::Insert(_)));
                assert!(matches!(s.statements[1], Statement::Insert(_)));
            }
            other => panic!("expected Batch, got {:?}", other),
        }
    }

    #[test]
    fn parse_bind_markers() {
        let stmt = parse("INSERT INTO t (k, v) VALUES (?, :val)").unwrap();
        match stmt {
            Statement::Insert(s) => {
                assert_eq!(
                    s.values,
                    vec![Term::BindMarker(None), Term::BindMarker(Some("val".into())),]
                );
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_collection_literals() {
        let stmt = parse("INSERT INTO t (k, tags) VALUES (1, ['a', 'b'])").unwrap();
        match stmt {
            Statement::Insert(s) => {
                assert_eq!(
                    s.values,
                    vec![
                        Term::IntegerLiteral(1),
                        Term::ListLiteral(vec![
                            Term::StringLiteral("a".into()),
                            Term::StringLiteral("b".into()),
                        ]),
                    ]
                );
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_scientific_float_values_in_list_literal() {
        let stmt = parse(
            "INSERT INTO entity_embeddings (tenant_id, entity_id, embedding) \
             VALUES (11111111-1111-1111-1111-111111111111, \
                     22222222-2222-2222-2222-222222222222, \
                     [1.23456789e-05, 9.87654321e-01])",
        )
        .unwrap();

        match stmt {
            Statement::Insert(s) => {
                assert_eq!(
                    s.values[2],
                    Term::ListLiteral(vec![
                        Term::ExactFloat("1.23456789e-05".into()),
                        Term::ExactFloat("9.87654321e-01".into()),
                    ])
                );
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // DDL tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_alter_keyspace_replication() {
        let stmt = parse(
            "ALTER KEYSPACE excelsior WITH replication = \
             {'class': 'SimpleStrategy', 'replication_factor' : '4'}",
        )
        .unwrap();
        match stmt {
            Statement::AlterKeyspace(s) => {
                assert_eq!(s.name, "excelsior");
                assert_eq!(
                    s.replication,
                    Some(vec![
                        ("class".into(), "SimpleStrategy".into()),
                        ("replication_factor".into(), "4".into()),
                    ])
                );
                assert_eq!(s.durable_writes, None);
            }
            other => panic!("expected AlterKeyspace, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_keyspace_durable_writes_only() {
        let stmt = parse("ALTER KEYSPACE ks WITH DURABLE_WRITES = false").unwrap();
        match stmt {
            Statement::AlterKeyspace(s) => {
                assert_eq!(s.name, "ks");
                assert_eq!(s.replication, None);
                assert_eq!(s.durable_writes, Some(false));
            }
            other => panic!("expected AlterKeyspace, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_keyspace() {
        let stmt = parse(
            "CREATE KEYSPACE ks WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': '1'}",
        )
        .unwrap();
        match stmt {
            Statement::CreateKeyspace(s) => {
                assert_eq!(s.name, "ks");
                assert!(!s.if_not_exists);
                assert_eq!(
                    s.replication,
                    vec![
                        ("class".into(), "SimpleStrategy".into()),
                        ("replication_factor".into(), "1".into()),
                    ]
                );
            }
            other => panic!("expected CreateKeyspace, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_table() {
        let stmt =
            parse("CREATE TABLE ks.users (id uuid, name text, age int, PRIMARY KEY (id))").unwrap();
        match stmt {
            Statement::CreateTable(s) => {
                assert_eq!(s.keyspace, Some("ks".into()));
                assert_eq!(s.name, "users");
                assert_eq!(s.columns.len(), 3);
                assert_eq!(s.partition_key, vec!["id".to_string()]);
                assert!(s.clustering_key.is_empty());
            }
            other => panic!("expected CreateTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_table_composite_key() {
        let stmt = parse(
            "CREATE TABLE t (pk1 text, pk2 int, ck timestamp, v text, PRIMARY KEY ((pk1, pk2), ck)) WITH CLUSTERING ORDER BY (ck DESC)",
        )
        .unwrap();
        match stmt {
            Statement::CreateTable(s) => {
                assert_eq!(s.partition_key, vec!["pk1".to_string(), "pk2".to_string()]);
                assert_eq!(
                    s.clustering_key,
                    vec![("ck".to_string(), ClusteringOrder::Desc)]
                );
            }
            other => panic!("expected CreateTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_table_add() {
        let stmt = parse("ALTER TABLE users ADD email text").unwrap();
        match stmt {
            Statement::AlterTable(s) => {
                assert_eq!(s.table, "users");
                assert_eq!(
                    s.add_columns,
                    vec![("email".into(), CqlTypeName::Simple("text".into()))]
                );
                assert!(s.drop_columns.is_empty());
            }
            other => panic!("expected AlterTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_table_rename() {
        let stmt = parse("ALTER TABLE cycling.cyclist_name RENAME id TO cyclist_id").unwrap();
        match stmt {
            Statement::AlterTable(s) => {
                assert_eq!(s.table, "cyclist_name");
                assert_eq!(s.rename_columns, vec![("id".into(), "cyclist_id".into())]);
                assert!(s.alter_column_types.is_empty());
            }
            other => panic!("expected AlterTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_table_rename_multiple() {
        let stmt = parse("ALTER TABLE t RENAME a TO b AND c TO d").unwrap();
        match stmt {
            Statement::AlterTable(s) => {
                assert_eq!(
                    s.rename_columns,
                    vec![("a".into(), "b".into()), ("c".into(), "d".into())]
                );
            }
            other => panic!("expected AlterTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_table_alter_type() {
        let stmt =
            parse("ALTER TABLE cycling.cyclist_alt_stats ALTER favorite_color TYPE text").unwrap();
        match stmt {
            Statement::AlterTable(s) => {
                assert_eq!(
                    s.alter_column_types,
                    vec![("favorite_color".into(), CqlTypeName::Simple("text".into()))]
                );
                assert!(s.rename_columns.is_empty());
            }
            other => panic!("expected AlterTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_table_with_extensions() {
        let stmt =
            parse("ALTER TABLE ks.tbl WITH extensions = {'vertex_label': 'Person'}").unwrap();
        match stmt {
            Statement::AlterTable(s) => {
                assert_eq!(s.keyspace, Some("ks".into()));
                assert_eq!(s.table, "tbl");
                assert!(s.add_columns.is_empty());
                assert!(s.drop_columns.is_empty());
                let ext = s.extensions.expect("extensions should be Some");
                assert_eq!(ext.len(), 1);
                assert_eq!(ext[0], ("vertex_label".into(), "Person".into()));
            }
            other => panic!("expected AlterTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_table_with_extensions_multi() {
        let stmt = parse(
            "ALTER TABLE social.users WITH extensions = {'graph.type': 'vertex', 'graph.label': 'Person'}"
        ).unwrap();
        match stmt {
            Statement::AlterTable(s) => {
                assert_eq!(s.keyspace, Some("social".into()));
                assert_eq!(s.table, "users");
                let ext = s.extensions.expect("extensions should be Some");
                assert_eq!(ext.len(), 2);
                assert_eq!(ext[0], ("graph.type".into(), "vertex".into()));
                assert_eq!(ext[1], ("graph.label".into(), "Person".into()));
            }
            other => panic!("expected AlterTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_table_with_extensions_map() {
        let stmt = parse(
            "CREATE TABLE ks.t (id uuid PRIMARY KEY) WITH extensions = {'graph.type': 'vertex', 'graph.label': 'Person'}"
        ).unwrap();
        match stmt {
            Statement::CreateTable(s) => {
                assert_eq!(s.keyspace, Some("ks".into()));
                assert_eq!(s.name, "t");
                let ext = s.extensions.expect("extensions should be Some");
                assert_eq!(ext.len(), 2);
                assert_eq!(ext[0], ("graph.type".into(), "vertex".into()));
                assert_eq!(ext[1], ("graph.label".into(), "Person".into()));
                // table_options should not contain extensions
                assert!(s.table_options.is_empty());
            }
            other => panic!("expected CreateTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_table_with_simple_option_still_works() {
        let stmt =
            parse("CREATE TABLE t (id int PRIMARY KEY, v text) WITH comment = 'hello'").unwrap();
        match stmt {
            Statement::CreateTable(s) => {
                assert_eq!(s.name, "t");
                assert_eq!(s.table_options, vec![("comment".into(), "hello".into())]);
                assert!(s.extensions.is_none());
            }
            other => panic!("expected CreateTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_table_with_extensions_and_other_options() {
        let stmt = parse(
            "CREATE TABLE ks.t (id uuid PRIMARY KEY) WITH gc_grace_seconds = 86400 AND extensions = {'graph.type': 'vertex'} AND comment = 'test'"
        ).unwrap();
        match stmt {
            Statement::CreateTable(s) => {
                let ext = s.extensions.expect("extensions should be Some");
                assert_eq!(ext.len(), 1);
                assert_eq!(ext[0], ("graph.type".into(), "vertex".into()));
                assert_eq!(s.table_options.len(), 2);
                assert_eq!(
                    s.table_options[0],
                    ("gc_grace_seconds".into(), "86400".into())
                );
                assert_eq!(s.table_options[1], ("comment".into(), "test".into()));
            }
            other => panic!("expected CreateTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_drop_table() {
        let stmt = parse("DROP TABLE IF EXISTS ks.users").unwrap();
        match stmt {
            Statement::DropTable(s) => {
                assert!(s.if_exists);
                assert_eq!(s.keyspace, Some("ks".into()));
                assert_eq!(s.table, "users");
            }
            other => panic!("expected DropTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_drop_keyspace() {
        let stmt = parse("DROP KEYSPACE my_ks").unwrap();
        match stmt {
            Statement::DropKeyspace(s) => {
                assert_eq!(s.name, "my_ks");
                assert!(!s.if_exists);
            }
            other => panic!("expected DropKeyspace, got {:?}", other),
        }
    }

    #[test]
    fn parse_drop_keyspace_if_exists() {
        let stmt = parse("DROP KEYSPACE IF EXISTS my_ks").unwrap();
        match stmt {
            Statement::DropKeyspace(s) => {
                assert_eq!(s.name, "my_ks");
                assert!(s.if_exists);
            }
            other => panic!("expected DropKeyspace, got {:?}", other),
        }
    }

    #[test]
    fn parse_drop_role() {
        let stmt = parse("DROP ROLE admin").unwrap();
        match stmt {
            Statement::DropRole(s) => {
                assert_eq!(s.name, "admin");
                assert!(!s.if_exists);
            }
            other => panic!("expected DropRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_drop_role_if_exists() {
        let stmt = parse("DROP ROLE IF EXISTS reader").unwrap();
        match stmt {
            Statement::DropRole(s) => {
                assert_eq!(s.name, "reader");
                assert!(s.if_exists);
            }
            other => panic!("expected DropRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_use() {
        let stmt = parse("USE my_keyspace").unwrap();
        match stmt {
            Statement::Use(s) => {
                assert_eq!(s.keyspace, "my_keyspace");
            }
            other => panic!("expected Use, got {:?}", other),
        }
    }

    #[test]
    fn parse_truncate() {
        let stmt = parse("TRUNCATE users").unwrap();
        match stmt {
            Statement::Truncate(s) => {
                assert_eq!(s.table, "users");
                assert!(s.keyspace.is_none());
            }
            other => panic!("expected Truncate, got {:?}", other),
        }
    }

    #[test]
    fn parse_compact_table_statement() {
        let stmt = parse("COMPACT agent_memory.entity_store").unwrap();
        match stmt {
            Statement::Compact(s) => {
                assert_eq!(s.keyspace.as_deref(), Some("agent_memory"));
                assert_eq!(s.table, "entity_store");
            }
            other => panic!("expected Compact, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_role_with_hashed_password() {
        // HASHED PASSWORD stores a pre-computed hash; password stays None.
        let stmt = parse(
            "CREATE ROLE alice WITH HASHED PASSWORD = '$2a$10$abcdefghijklmnopqrstuv' AND LOGIN = true", // pragma: allowlist secret
        )
        .unwrap();
        match stmt {
            Statement::CreateRole(s) => {
                assert_eq!(s.name, "alice");
                assert_eq!(s.password, None);
                assert_eq!(
                    s.hashed_password.as_deref(),
                    Some("$2a$10$abcdefghijklmnopqrstuv")
                );
                assert_eq!(s.login, Some(true));
            }
            other => panic!("expected CreateRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_role_with_options_and_access() {
        let stmt = parse(
            "CREATE ROLE carlos WITH OPTIONS = { 'opt1' : 'v1', 'opt2' : 99 } \
             AND ACCESS TO DATACENTERS {'DC1', 'DC3'}",
        )
        .unwrap();
        match stmt {
            Statement::CreateRole(s) => {
                assert_eq!(s.options.len(), 2);
                assert_eq!(s.options[0], ("opt1".into(), "v1".into()));
                assert_eq!(s.options[1], ("opt2".into(), "99".into()));
                assert_eq!(
                    s.access,
                    vec![RoleAccess::ToDatacenters(vec!["DC1".into(), "DC3".into()])]
                );
            }
            other => panic!("expected CreateRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_role_with_access_from_all_cidrs() {
        let stmt = parse(
            "CREATE ROLE hob WITH LOGIN = true AND PASSWORD = 'p' AND ACCESS FROM ALL CIDRS", // pragma: allowlist secret
        )
        .unwrap();
        match stmt {
            Statement::CreateRole(s) => {
                assert_eq!(s.access, vec![RoleAccess::FromAllCidrs]);
            }
            other => panic!("expected CreateRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_role_with_hashed_password() {
        let stmt = parse(
            "ALTER ROLE bob WITH HASHED PASSWORD = '$argon2id$v=19$m=1' AND SUPERUSER = false",
        ) // pragma: allowlist secret
        .unwrap();
        match stmt {
            Statement::AlterRole(s) => {
                assert_eq!(s.hashed_password.as_deref(), Some("$argon2id$v=19$m=1"));
                assert_eq!(s.password, None);
                assert_eq!(s.superuser, Some(false));
            }
            other => panic!("expected AlterRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_user_with_hashed_password() {
        // Legacy USER grammar: no `=`, trailing NOSUPERUSER.
        let stmt = parse(
            "CREATE USER bob WITH HASHED PASSWORD '$2a$10$abcdefghijklmnopqrstuv' NOSUPERUSER",
        ) // pragma: allowlist secret
        .unwrap();
        match stmt {
            Statement::CreateRole(s) => {
                assert_eq!(
                    s.hashed_password.as_deref(),
                    Some("$2a$10$abcdefghijklmnopqrstuv")
                );
                assert_eq!(s.password, None);
                assert_eq!(s.superuser, Some(false));
                assert_eq!(s.login, Some(true));
            }
            other => panic!("expected CreateRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_role() {
        let stmt = parse(
            "CREATE ROLE admin WITH PASSWORD = 'secret' AND SUPERUSER = true AND LOGIN = true", // pragma: allowlist secret
        )
        .unwrap();
        match stmt {
            Statement::CreateRole(s) => {
                assert_eq!(s.name, "admin");
                assert_eq!(s.password, Some("secret".into()));
                assert_eq!(s.superuser, Some(true));
                assert_eq!(s.login, Some(true));
            }
            other => panic!("expected CreateRole, got {:?}", other),
        }
    }

    /// Regression: `LIST ROLES` was rejected with
    /// `SyntaxException: unexpected token Keyword(List) at position 0`.
    #[test]
    fn parse_list_roles_bare() {
        let stmt = parse("LIST ROLES").unwrap();
        match stmt {
            Statement::ListRoles {
                of,
                no_recursive,
                users_alias,
            } => {
                assert_eq!(of, None);
                assert!(!no_recursive);
                assert!(!users_alias);
            }
            other => panic!("expected ListRoles, got {:?}", other),
        }
    }

    #[test]
    fn parse_list_roles_of_role() {
        let stmt = parse("LIST ROLES OF admin").unwrap();
        match stmt {
            Statement::ListRoles {
                of,
                no_recursive,
                users_alias,
            } => {
                assert_eq!(of.as_deref(), Some("admin"));
                assert!(!no_recursive);
                assert!(!users_alias);
            }
            other => panic!("expected ListRoles, got {:?}", other),
        }
    }

    #[test]
    fn parse_list_roles_norecursive() {
        let stmt = parse("LIST ROLES OF admin NORECURSIVE").unwrap();
        match stmt {
            Statement::ListRoles {
                of, no_recursive, ..
            } => {
                assert_eq!(of.as_deref(), Some("admin"));
                assert!(no_recursive);
            }
            other => panic!("expected ListRoles, got {:?}", other),
        }
    }

    #[test]
    fn parse_list_users_alias() {
        let stmt = parse("LIST USERS").unwrap();
        match stmt {
            Statement::ListRoles { users_alias, .. } => {
                assert!(users_alias, "USERS variant must be flagged for the alias");
            }
            other => panic!("expected ListRoles, got {:?}", other),
        }
    }

    #[test]
    fn parse_list_all_permissions() {
        let stmt = parse("LIST ALL PERMISSIONS").unwrap();
        match stmt {
            Statement::ListPermissions {
                permission,
                resource,
                of,
                ..
            } => {
                assert_eq!(permission, None);
                assert!(resource.is_none());
                assert_eq!(of, None);
            }
            other => panic!("expected ListPermissions, got {:?}", other),
        }
    }

    #[test]
    fn parse_list_specific_permission_of_role() {
        let stmt = parse("LIST SELECT PERMISSIONS OF carlos").unwrap();
        match stmt {
            Statement::ListPermissions { permission, of, .. } => {
                assert_eq!(permission.as_deref(), Some("SELECT"));
                assert_eq!(of.as_deref(), Some("carlos"));
            }
            other => panic!("expected ListPermissions, got {:?}", other),
        }
    }

    #[test]
    fn parse_list_all_permissions_on_resource_of_role() {
        let stmt = parse("LIST ALL PERMISSIONS ON keyspace1.table1 OF bob").unwrap();
        match stmt {
            Statement::ListPermissions {
                permission,
                resource,
                of,
                ..
            } => {
                assert_eq!(permission, None);
                assert_eq!(
                    resource,
                    Some(GrantResource::Table(
                        Some("keyspace1".into()),
                        "table1".into()
                    ))
                );
                assert_eq!(of.as_deref(), Some("bob"));
            }
            other => panic!("expected ListPermissions, got {:?}", other),
        }
    }

    /// `CREATE USER` is a deprecated alias for
    /// `CREATE ROLE WITH LOGIN = true`. Reported as failing alongside
    /// CREATE ROLE in the auth-defects bug list.
    #[test]
    fn parse_create_user_with_password() {
        let stmt = parse("CREATE USER alice WITH PASSWORD = 'secret'").unwrap(); // pragma: allowlist secret
        match stmt {
            Statement::CreateRole(s) => {
                assert_eq!(s.name, "alice");
                assert_eq!(s.password, Some("secret".into()));
                assert_eq!(s.login, Some(true), "USER implies LOGIN = true");
                assert_eq!(s.superuser, None);
            }
            other => panic!("expected CreateRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_user_superuser() {
        let stmt = parse("CREATE USER bob WITH PASSWORD = 'p' SUPERUSER").unwrap(); // pragma: allowlist secret
        match stmt {
            Statement::CreateRole(s) => {
                assert_eq!(s.name, "bob");
                assert_eq!(s.superuser, Some(true));
                assert_eq!(s.login, Some(true));
            }
            other => panic!("expected CreateRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_user_if_not_exists() {
        let stmt = parse("CREATE USER IF NOT EXISTS carol WITH PASSWORD = 'p'").unwrap(); // pragma: allowlist secret
        match stmt {
            Statement::CreateRole(s) => {
                assert_eq!(s.name, "carol");
                assert!(s.if_not_exists);
                assert_eq!(s.login, Some(true));
            }
            other => panic!("expected CreateRole, got {:?}", other),
        }
    }

    /// Regression: `ALTER ROLE x WITH PASSWORD = '...'` was rejected
    /// with `SyntaxException: ALTER Keyword(Role) not yet supported`,
    /// leaving roles whose password never persisted (see CREATE ROLE
    /// password-not-stored bug) with no recovery path. Test reported
    /// by the auth-defects bug list.
    #[test]
    fn parse_alter_role_with_password() {
        let stmt = parse("ALTER ROLE admin WITH PASSWORD = 'newsecret'").unwrap(); // pragma: allowlist secret
        match stmt {
            Statement::AlterRole(s) => {
                assert_eq!(s.name, "admin");
                assert_eq!(s.password, Some("newsecret".into()));
                assert_eq!(s.superuser, None);
                assert_eq!(s.login, None);
            }
            other => panic!("expected AlterRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_user_with_password_no_equals() {
        // Legacy USER syntax omits the '=' after PASSWORD.
        let stmt = parse("ALTER USER alice WITH PASSWORD 'PASSWORD_A'").unwrap(); // pragma: allowlist secret
        match stmt {
            Statement::AlterRole(s) => {
                assert_eq!(s.name, "alice");
                assert_eq!(s.password, Some("PASSWORD_A".into()));
            }
            other => panic!("expected AlterRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_user_with_hashed_password_no_equals() {
        let stmt =
            parse("ALTER USER alice WITH HASHED PASSWORD '$2a$10$abcdefghijklmnopqrstuv'").unwrap(); // pragma: allowlist secret
        match stmt {
            Statement::AlterRole(s) => {
                assert_eq!(s.name, "alice");
                assert_eq!(
                    s.hashed_password,
                    Some("$2a$10$abcdefghijklmnopqrstuv".into())
                );
            }
            other => panic!("expected AlterRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_user_bare_superuser() {
        // Legacy USER syntax: no WITH, trailing bare SUPERUSER flag.
        let stmt = parse("ALTER USER bob SUPERUSER").unwrap();
        match stmt {
            Statement::AlterRole(s) => {
                assert_eq!(s.name, "bob");
                assert_eq!(s.superuser, Some(true));
                assert_eq!(s.password, None);
            }
            other => panic!("expected AlterRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_user_trailing_nosuperuser() {
        let stmt = parse("CREATE USER ops WITH PASSWORD 'p' NOSUPERUSER").unwrap(); // pragma: allowlist secret
        match stmt {
            Statement::CreateRole(s) => {
                assert_eq!(s.name, "ops");
                assert_eq!(s.password, Some("p".into()));
                assert_eq!(s.superuser, Some(false));
            }
            other => panic!("expected CreateRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_role_with_login() {
        let stmt = parse("ALTER ROLE admin WITH LOGIN = false").unwrap();
        match stmt {
            Statement::AlterRole(s) => {
                assert_eq!(s.name, "admin");
                assert_eq!(s.login, Some(false));
                assert_eq!(s.password, None);
            }
            other => panic!("expected AlterRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_alter_role_combined_options() {
        let stmt = parse(
            "ALTER ROLE admin WITH PASSWORD = 'p' AND SUPERUSER = true AND LOGIN = true", // pragma: allowlist secret
        )
        .unwrap();
        match stmt {
            Statement::AlterRole(s) => {
                assert_eq!(s.name, "admin");
                assert_eq!(s.password, Some("p".into()));
                assert_eq!(s.superuser, Some(true));
                assert_eq!(s.login, Some(true));
            }
            other => panic!("expected AlterRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_grant() {
        let stmt = parse("GRANT SELECT ON ks.users TO reader").unwrap();
        match stmt {
            Statement::Grant(s) => {
                assert_eq!(s.permissions, vec!["SELECT".to_string()]);
                assert_eq!(
                    s.resource,
                    GrantResource::Table(Some("ks".into()), "users".into())
                );
                assert_eq!(s.role, "reader");
            }
            other => panic!("expected Grant, got {:?}", other),
        }
    }

    #[test]
    fn parse_grant_on_table_keyword() {
        // Cassandra accepts the explicit `ON TABLE <name>` resource form.
        let stmt = parse("GRANT SELECT ON TABLE patients TO privileged").unwrap();
        match stmt {
            Statement::Grant(s) => {
                assert_eq!(s.permissions, vec!["SELECT".to_string()]);
                assert_eq!(s.resource, GrantResource::Table(None, "patients".into()));
                assert_eq!(s.role, "privileged");
            }
            other => panic!("expected Grant, got {:?}", other),
        }
    }

    #[test]
    fn parse_grant_multiple_permissions() {
        let stmt = parse("GRANT SELECT, MODIFY ON TABLE patients TO trusted_user").unwrap();
        match stmt {
            Statement::Grant(s) => {
                assert_eq!(
                    s.permissions,
                    vec!["SELECT".to_string(), "MODIFY".to_string()]
                );
                assert_eq!(s.resource, GrantResource::Table(None, "patients".into()));
                assert_eq!(s.role, "trusted_user");
            }
            other => panic!("expected Grant, got {:?}", other),
        }
    }

    #[test]
    fn parse_grant_role_to_member() {
        let stmt = parse("GRANT report_writer TO alice").unwrap();
        match stmt {
            Statement::GrantRole { role, member } => {
                assert_eq!(role, "report_writer");
                assert_eq!(member, "alice");
            }
            other => panic!("expected GrantRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_revoke_role_from_member() {
        let stmt = parse("REVOKE role_a FROM role_b").unwrap();
        match stmt {
            Statement::RevokeRole { role, member } => {
                assert_eq!(role, "role_a");
                assert_eq!(member, "role_b");
            }
            other => panic!("expected RevokeRole, got {:?}", other),
        }
    }

    #[test]
    fn parse_revoke_on_table_keyword() {
        let stmt = parse("REVOKE UNMASK ON TABLE patients FROM privileged").unwrap();
        match stmt {
            Statement::Revoke(s) => {
                assert_eq!(s.permissions, vec!["UNMASK".to_string()]);
                assert_eq!(s.resource, GrantResource::Table(None, "patients".into()));
                assert_eq!(s.role, "privileged");
            }
            other => panic!("expected Revoke, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // Error tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_unsupported_returns_error() {
        // CREATE MATERIALIZED VIEW is not yet supported
        let err = parse("CREATE MATERIALIZED VIEW mv AS SELECT * FROM t").unwrap_err();
        match err.into_kind() {
            crate::error::CqlErrorKind::SyntaxError(msg) => assert!(
                msg.contains("not yet supported"),
                "expected 'not yet supported' in error, got: {}",
                msg
            ),
            other => panic!("expected SyntaxError, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // CREATE INDEX / DROP INDEX tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_create_btree_index() {
        let stmt = parse("CREATE INDEX idx_email ON users (email) USING 'btree'").unwrap();
        match stmt {
            Statement::CreateIndex(s) => {
                assert_eq!(s.name, Some("idx_email".into()));
                assert_eq!(s.table, "users");
                assert_eq!(s.columns, vec!["email"]);
                assert_eq!(s.using, Some("btree".into()));
                assert!(!s.if_not_exists);
            }
            _ => panic!("expected CreateIndex"),
        }
    }

    #[test]
    fn parse_create_index_default_type() {
        let stmt = parse("CREATE INDEX idx_email ON users (email)").unwrap();
        match stmt {
            Statement::CreateIndex(s) => {
                assert_eq!(s.using, None);
            }
            _ => panic!("expected CreateIndex"),
        }
    }

    #[test]
    fn parse_create_vector_index_with_options() {
        let stmt = parse(
            "CREATE INDEX idx_embed ON docs (embedding) USING 'vector' WITH OPTIONS = {'method': 'hnsw', 'metric': 'cosine', 'dimensions': '768'}",
        )
        .unwrap();
        match stmt {
            Statement::CreateIndex(s) => {
                assert_eq!(s.using, Some("vector".into()));
                assert_eq!(s.options.len(), 3);
            }
            _ => panic!("expected CreateIndex"),
        }
    }

    #[test]
    fn parse_create_composite_index() {
        let stmt =
            parse("CREATE INDEX idx_name ON users (last_name, first_name) USING 'composite'")
                .unwrap();
        match stmt {
            Statement::CreateIndex(s) => {
                assert_eq!(s.columns, vec!["last_name", "first_name"]);
                assert_eq!(s.using, Some("composite".into()));
            }
            _ => panic!("expected CreateIndex"),
        }
    }

    #[test]
    fn parse_create_index_if_not_exists() {
        let stmt = parse("CREATE INDEX IF NOT EXISTS idx ON t (c) USING 'hash'").unwrap();
        match stmt {
            Statement::CreateIndex(s) => assert!(s.if_not_exists),
            _ => panic!("expected CreateIndex"),
        }
    }

    #[test]
    fn parse_drop_index() {
        let stmt = parse("DROP INDEX idx_email").unwrap();
        match stmt {
            Statement::DropIndex(s) => {
                assert_eq!(s.name, "idx_email");
                assert!(!s.if_exists);
            }
            _ => panic!("expected DropIndex"),
        }
    }

    #[test]
    fn parse_drop_index_if_exists() {
        let stmt = parse("DROP INDEX IF EXISTS ks.idx_email").unwrap();
        match stmt {
            Statement::DropIndex(s) => {
                assert_eq!(s.keyspace, Some("ks".into()));
                assert_eq!(s.name, "idx_email");
                assert!(s.if_exists);
            }
            _ => panic!("expected DropIndex"),
        }
    }

    #[test]
    fn parse_syntax_error() {
        let err = parse("SELECTT * FROM t").unwrap_err();
        assert!(matches!(
            err.kind(),
            crate::error::CqlErrorKind::SyntaxError(_)
        ));

        let err = parse("").unwrap_err();
        assert!(matches!(
            err.kind(),
            crate::error::CqlErrorKind::SyntaxError(_)
        ));
    }

    #[test]
    fn parse_nesting_depth_exceeded() {
        // Build a deeply nested type: list<list<list<...>>>  (33 levels)
        let mut input = "CREATE TABLE t (v ".to_string();
        for _ in 0..33 {
            input.push_str("list<");
        }
        input.push_str("int");
        for _ in 0..33 {
            input.push('>');
        }
        input.push_str(", PRIMARY KEY (v))");

        let err = parse(&input).unwrap_err();
        match err.into_kind() {
            crate::error::CqlErrorKind::SyntaxError(msg) => assert!(
                msg.contains("nesting depth"),
                "expected 'nesting depth' in error, got: {}",
                msg
            ),
            other => panic!("expected SyntaxError, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // Additional edge case tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_select_allow_filtering() {
        let stmt = parse("SELECT * FROM t WHERE x = 1 ALLOW FILTERING").unwrap();
        match stmt {
            Statement::Select(s) => assert!(s.allow_filtering),
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_token_range_where() {
        let stmt = parse("SELECT * FROM t WHERE token(id) > token(3)").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.where_clauses.len(), 1);
                let wc = &s.where_clauses[0];
                assert!(wc.token_fn, "WHERE clause should be marked as token_fn");
                assert_eq!(wc.column, "id");
                assert_eq!(wc.op, ComparisonOp::Gt);
                // RHS is token(3) parsed as FunctionCall
                match &wc.value {
                    Term::FunctionCall { name, args, .. } => {
                        assert_eq!(name, "token");
                        assert_eq!(args.len(), 1);
                    }
                    other => panic!("expected FunctionCall, got {:?}", other),
                }
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_geo_nearest_order_by() {
        let stmt = parse(
            "SELECT id, name FROM places \
             ORDER BY location GEO_NEAREST OF (37.7880, -122.4074) LIMIT 3",
        )
        .unwrap();
        match stmt {
            Statement::Select(s) => {
                let gn = s.geo_nearest.expect("geo_nearest should be set");
                assert_eq!(gn.column, "location");
                assert!((gn.lat - 37.7880).abs() < 1e-9);
                assert!((gn.lon - (-122.4074)).abs() < 1e-9);
                assert_eq!(s.limit.and_then(|l| l.as_literal()), Some(3));
                // GEO_NEAREST is the sole ordering; no plain ORDER BY items.
                assert!(s.order_by.is_empty());
                assert!(s.ann_of.is_none());
            }
            other => panic!("expected Select, got {other:?}"),
        }
    }

    #[test]
    fn parse_geo_within_radius_where() {
        let stmt = parse(
            "SELECT id, name FROM places \
             WHERE GEO_WITHIN_RADIUS(location, (37.7955, -122.3937), 3000)",
        )
        .unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.geo_predicates.len(), 1);
                match &s.geo_predicates[0] {
                    crate::ast::GeoPredicate::WithinRadius {
                        column,
                        lat,
                        lon,
                        radius_m,
                    } => {
                        assert_eq!(column, "location");
                        assert!((lat - 37.7955).abs() < 1e-9);
                        assert!((lon - (-122.3937)).abs() < 1e-9);
                        assert!((radius_m - 3000.0).abs() < 1e-9);
                    }
                    other => panic!("expected WithinRadius, got {other:?}"),
                }
                // The geo predicate is not also a scalar WHERE clause.
                assert!(s.where_clauses.is_empty());
            }
            other => panic!("expected Select, got {other:?}"),
        }
    }

    #[test]
    fn parse_geo_within_bbox_where() {
        let stmt = parse(
            "SELECT id, name FROM places \
             WHERE GEO_WITHIN_BBOX(location, (37.70, -122.52), (37.83, -122.35))",
        )
        .unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.geo_predicates.len(), 1);
                match &s.geo_predicates[0] {
                    crate::ast::GeoPredicate::WithinBbox { column, sw, ne } => {
                        assert_eq!(column, "location");
                        assert!((sw.0 - 37.70).abs() < 1e-9 && (sw.1 - (-122.52)).abs() < 1e-9);
                        assert!((ne.0 - 37.83).abs() < 1e-9 && (ne.1 - (-122.35)).abs() < 1e-9);
                    }
                    other => panic!("expected WithinBbox, got {other:?}"),
                }
                assert!(s.where_clauses.is_empty());
            }
            other => panic!("expected Select, got {other:?}"),
        }
    }

    #[test]
    fn parse_st_within_polygon_where() {
        let stmt = parse(
            "SELECT id, name FROM places \
             WHERE ST_WITHIN(location, ((37.70, -122.52), (37.83, -122.52), (37.83, -122.35), (37.70, -122.35)))",
        )
        .unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.geo_predicates.len(), 1);
                match &s.geo_predicates[0] {
                    crate::ast::GeoPredicate::WithinPolygon { column, vertices } => {
                        assert_eq!(column, "location");
                        assert_eq!(vertices.len(), 4);
                        assert!((vertices[0].0 - 37.70).abs() < 1e-9);
                        assert!((vertices[0].1 - (-122.52)).abs() < 1e-9);
                        assert!((vertices[2].0 - 37.83).abs() < 1e-9);
                        assert!((vertices[2].1 - (-122.35)).abs() < 1e-9);
                    }
                    other => panic!("expected WithinPolygon, got {other:?}"),
                }
                assert!(s.where_clauses.is_empty());
            }
            other => panic!("expected Select, got {other:?}"),
        }
    }

    #[test]
    fn parse_st_within_requires_at_least_three_vertices() {
        let err = parse(
            "SELECT id FROM places \
             WHERE ST_WITHIN(location, ((0.0, 0.0), (1.0, 1.0)))",
        );
        assert!(err.is_err(), "a 2-vertex polygon must be rejected");
    }

    #[test]
    fn parse_geo_within_bbox_antimeridian() {
        // SW lon 179, NE lon -179 crosses the dateline; the parser must preserve
        // the corners verbatim so the executor can detect the crossing.
        let stmt = parse(
            "SELECT id, name FROM places \
             WHERE GEO_WITHIN_BBOX(location, (-1.0, 179.0), (1.0, -179.0))",
        )
        .unwrap();
        match stmt {
            Statement::Select(s) => match &s.geo_predicates[0] {
                crate::ast::GeoPredicate::WithinBbox { sw, ne, .. } => {
                    assert!((sw.1 - 179.0).abs() < 1e-9);
                    assert!((ne.1 - (-179.0)).abs() < 1e-9);
                }
                other => panic!("expected WithinBbox, got {other:?}"),
            },
            other => panic!("expected Select, got {other:?}"),
        }
    }

    #[test]
    fn parse_map_literal() {
        let stmt = parse("INSERT INTO t (k, m) VALUES (1, {'a': 'b', 'c': 'd'})").unwrap();
        match stmt {
            Statement::Insert(s) => {
                assert_eq!(
                    s.values[1],
                    Term::MapLiteral(vec![
                        (
                            Term::StringLiteral("a".into()),
                            Term::StringLiteral("b".into()),
                        ),
                        (
                            Term::StringLiteral("c".into()),
                            Term::StringLiteral("d".into()),
                        ),
                    ])
                );
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_set_literal() {
        let stmt = parse("INSERT INTO t (k, s) VALUES (1, {'a', 'b'})").unwrap();
        match stmt {
            Statement::Insert(s) => {
                assert_eq!(
                    s.values[1],
                    Term::SetLiteral(vec![
                        Term::StringLiteral("a".into()),
                        Term::StringLiteral("b".into()),
                    ])
                );
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_tuple_literal() {
        let stmt = parse("INSERT INTO t (k, tp) VALUES (1, (10, 'hello'))").unwrap();
        match stmt {
            Statement::Insert(s) => {
                assert_eq!(
                    s.values[1],
                    Term::TupleLiteral(vec![
                        Term::IntegerLiteral(10),
                        Term::StringLiteral("hello".into()),
                    ])
                );
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_negative_numbers() {
        let stmt = parse("INSERT INTO t (k, v) VALUES (-42, -1.5)").unwrap();
        match stmt {
            Statement::Insert(s) => {
                assert_eq!(s.values[0], Term::IntegerLiteral(-42));
                assert_eq!(s.values[1], Term::FloatLiteral(-1.5));
            }
            other => panic!("expected Insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_where_in() {
        let stmt = parse("SELECT * FROM t WHERE id IN (1, 2, 3)").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.where_clauses[0].op, ComparisonOp::In);
                assert_eq!(
                    s.where_clauses[0].value,
                    Term::InList(vec![
                        Term::IntegerLiteral(1),
                        Term::IntegerLiteral(2),
                        Term::IntegerLiteral(3),
                    ])
                );
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_select_distinct() {
        let stmt = parse("SELECT DISTINCT group_id, group_name FROM static_cols").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert!(s.distinct, "SELECT DISTINCT must be preserved in the AST");
                assert_eq!(
                    s.columns,
                    vec![
                        SelectColumn::Column("group_id".into()),
                        SelectColumn::Column("group_name".into()),
                    ]
                );
                assert_eq!(s.table, "static_cols");
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_trailing_semicolon() {
        let stmt = parse("SELECT * FROM t;").unwrap();
        assert!(matches!(stmt, Statement::Select(_)));
    }

    #[test]
    fn parse_keyword_as_column_name() {
        // CQL allows keywords like 'key', 'token', 'type' as identifiers
        let stmt = parse("SELECT key, token FROM t WHERE key = 1").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(
                    s.columns,
                    vec![
                        SelectColumn::Column("key".into()),
                        SelectColumn::Column("token".into()),
                    ]
                );
                assert_eq!(s.where_clauses[0].column, "key");
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_table_frozen_collection() {
        let stmt = parse("CREATE TABLE t (k int, v frozen<map<text, list<int>>>, PRIMARY KEY (k))")
            .unwrap();
        match stmt {
            Statement::CreateTable(s) => {
                assert_eq!(
                    s.columns[1].1,
                    CqlTypeName::Frozen(Box::new(CqlTypeName::Map(
                        Box::new(CqlTypeName::Simple("text".into())),
                        Box::new(CqlTypeName::List(Box::new(CqlTypeName::Simple(
                            "int".into()
                        )))),
                    )))
                );
            }
            other => panic!("expected CreateTable, got {:?}", other),
        }
    }

    #[test]
    fn parse_update_using_timestamp() {
        let stmt =
            parse("UPDATE t USING TIMESTAMP 1234 AND TTL 60 SET v = 'x' WHERE k = 1").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert_eq!(s.using_timestamp, Some(Term::IntegerLiteral(1234)));
                assert_eq!(s.using_ttl, Some(Term::IntegerLiteral(60)));
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_using_deadline_on_every_conditional_statement() {
        let want = Some(Term::IntegerLiteral(99));
        let deadline = |cql: &str| match parse(cql).unwrap_or_else(|e| panic!("{cql}: {e}")) {
            Statement::Insert(s) => s.using_deadline,
            Statement::Update(s) => s.using_deadline,
            Statement::Delete(s) => s.using_deadline,
            Statement::Batch(s) => s.using_deadline,
            other => panic!("unexpected {other:?}"),
        };
        for cql in [
            "INSERT INTO t (k) VALUES (1) IF NOT EXISTS USING DEADLINE 99",
            "INSERT INTO t (k) VALUES (1) IF NOT EXISTS USING TTL 5 AND DEADLINE 99",
            "UPDATE t USING DEADLINE 99 SET v = 1 WHERE k = 1 IF v = 0",
            "update t using ttl 5 and deadline 99 set v = 1 where k = 1 if exists",
            "DELETE FROM t USING DEADLINE 99 WHERE k = 1 IF EXISTS",
            "BEGIN BATCH USING DEADLINE 99 DELETE FROM t WHERE k = 1 IF EXISTS; APPLY BATCH",
        ] {
            assert_eq!(deadline(cql), want, "{cql}");
        }
        assert_eq!(
            deadline("UPDATE t USING DEADLINE ? SET v = 1 WHERE k = 1 IF v = 0"),
            Some(Term::BindMarker(None))
        );
        assert_eq!(deadline("UPDATE t SET v = 1 WHERE k = 1 IF v = 0"), None);
    }

    /// Markers bind in text order, so the one order that can be bound is the
    /// one that parses.
    #[test]
    fn parse_using_deadline_must_be_last_and_have_a_value() {
        for cql in [
            "UPDATE t USING DEADLINE 99 AND TTL 5 SET v = 1 WHERE k = 1 IF v = 0",
            "UPDATE t USING DEADLINE SET v = 1 WHERE k = 1 IF v = 0",
            "UPDATE t USING DEADLINE 'soon' SET v = 1 WHERE k = 1 IF v = 0",
            "UPDATE t USING EXPIRY 99 SET v = 1 WHERE k = 1 IF v = 0",
        ] {
            assert!(parse(cql).is_err(), "{cql}");
        }
    }

    #[test]
    fn deadline_is_still_a_column_name() {
        for cql in [
            "CREATE TABLE ks.t (k int PRIMARY KEY, deadline bigint)",
            "INSERT INTO t (k, deadline) VALUES (1, 2)",
            "UPDATE t SET deadline = 3 WHERE k = 1 IF deadline = 2",
            "SELECT deadline FROM t WHERE k = 1",
        ] {
            parse(cql).unwrap_or_else(|e| panic!("{cql}: {e}"));
        }
    }

    #[test]
    fn parse_unlogged_batch() {
        let stmt = parse("BEGIN UNLOGGED BATCH INSERT INTO t (k) VALUES (1); APPLY BATCH").unwrap();
        match stmt {
            Statement::Batch(s) => {
                assert_eq!(s.batch_type, BatchType::Unlogged);
            }
            other => panic!("expected Batch, got {:?}", other),
        }
    }

    #[test]
    fn parse_create_keyspace_if_not_exists() {
        let stmt = parse(
            "CREATE KEYSPACE IF NOT EXISTS ks WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': '1'} AND DURABLE_WRITES = false",
        )
        .unwrap();
        match stmt {
            Statement::CreateKeyspace(s) => {
                assert!(s.if_not_exists);
                assert_eq!(s.durable_writes, Some(false));
            }
            other => panic!("expected CreateKeyspace, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // SUBSCRIBE / UNSUBSCRIBE tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_subscribe_select() {
        let stmt = parse("SUBSCRIBE SELECT * FROM users WHERE active = true").unwrap();
        match stmt {
            Statement::Subscribe(spec) => {
                assert!(spec.interval.is_none());
                assert!(!spec.delta);
                assert!(matches!(*spec.inner, Statement::Select { .. }));
                // No ON clause => legacy snapshot mode.
                assert_eq!(spec.streams, SubscribeStreams::Snapshot);
            }
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_subscribe_with_every() {
        let stmt = parse("SUBSCRIBE SELECT * FROM t EVERY 5s").unwrap();
        match stmt {
            Statement::Subscribe(spec) => {
                assert_eq!(spec.interval, Some(Duration::from_secs(5)));
            }
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_subscribe_with_delta() {
        let stmt = parse("SUBSCRIBE SELECT * FROM t DELTA").unwrap();
        match stmt {
            Statement::Subscribe(spec) => assert!(spec.delta),
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_subscribe_on_committed() {
        let stmt = parse("SUBSCRIBE SELECT * FROM t ON COMMITTED").unwrap();
        match stmt {
            Statement::Subscribe(spec) => assert_eq!(
                spec.streams,
                SubscribeStreams::Cdc {
                    local: false,
                    committed: true
                }
            ),
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_subscribe_on_local() {
        let stmt = parse("SUBSCRIBE SELECT * FROM t ON LOCAL").unwrap();
        match stmt {
            Statement::Subscribe(spec) => assert_eq!(
                spec.streams,
                SubscribeStreams::Cdc {
                    local: true,
                    committed: false
                }
            ),
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_subscribe_on_local_and_committed() {
        // Case-insensitive, comma-separated, order-independent.
        let stmt = parse("SUBSCRIBE SELECT * FROM t on local, Committed").unwrap();
        match stmt {
            Statement::Subscribe(spec) => assert_eq!(
                spec.streams,
                SubscribeStreams::Cdc {
                    local: true,
                    committed: true
                }
            ),
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_subscribe_on_rejects_unknown_stream() {
        assert!(parse("SUBSCRIBE SELECT * FROM t ON BOGUS").is_err());
    }

    #[test]
    fn parse_subscribe_every_and_delta() {
        let stmt = parse("SUBSCRIBE SELECT * FROM t EVERY 1s DELTA").unwrap();
        match stmt {
            Statement::Subscribe(spec) => {
                assert_eq!(spec.interval, Some(Duration::from_secs(1)));
                assert!(spec.delta);
            }
            _ => panic!("expected Subscribe"),
        }
    }

    #[test]
    fn parse_unsubscribe_all() {
        let stmt = parse("UNSUBSCRIBE").unwrap();
        assert!(matches!(stmt, Statement::Unsubscribe { stream_id: None }));
    }

    #[test]
    fn parse_subscribe_rejects_non_select() {
        assert!(parse("SUBSCRIBE INSERT INTO t (a) VALUES (1)").is_err());
    }

    #[test]
    fn parse_subscribe_enforces_min_interval() {
        assert!(parse("SUBSCRIBE SELECT * FROM t EVERY 100ms").is_err());
    }

    // ---------------------------------------------------------------
    // CREATE/ALTER/DROP TYPE tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_create_type_basic() {
        let stmt = parse("CREATE TYPE ks.address (street text, city text, zip int)").unwrap();
        match stmt {
            Statement::CreateType {
                keyspace,
                name,
                fields,
                if_not_exists,
            } => {
                assert_eq!(keyspace, Some("ks".to_string()));
                assert_eq!(name, "address");
                assert_eq!(fields.len(), 3);
                assert!(!if_not_exists);
            }
            _ => panic!("expected CreateType"),
        }
    }

    #[test]
    fn parse_create_type_if_not_exists() {
        let stmt = parse("CREATE TYPE IF NOT EXISTS ks.address (street text)").unwrap();
        match stmt {
            Statement::CreateType { if_not_exists, .. } => assert!(if_not_exists),
            _ => panic!("expected CreateType"),
        }
    }

    #[test]
    fn parse_create_type_no_keyspace() {
        let stmt = parse("CREATE TYPE address (street text, city text)").unwrap();
        match stmt {
            Statement::CreateType { keyspace, name, .. } => {
                assert_eq!(keyspace, None);
                assert_eq!(name, "address");
            }
            _ => panic!("expected CreateType"),
        }
    }

    #[test]
    fn parse_create_type_frozen_field() {
        let stmt = parse("CREATE TYPE ks.contact (addr frozen<text>, phone text)").unwrap();
        match stmt {
            Statement::CreateType { fields, .. } => {
                assert_eq!(fields.len(), 2);
                match &fields[0].1 {
                    CqlTypeName::Frozen(_) => {}
                    _ => panic!("expected Frozen type for first field"),
                }
            }
            _ => panic!("expected CreateType"),
        }
    }

    #[test]
    fn parse_alter_type_add() {
        let stmt = parse("ALTER TYPE ks.address ADD country text").unwrap();
        match stmt {
            Statement::AlterType {
                keyspace,
                name,
                alterations,
            } => {
                assert_eq!(keyspace, Some("ks".to_string()));
                assert_eq!(name, "address");
                assert_eq!(alterations.len(), 1);
                match &alterations[0] {
                    TypeAlteration::AddField { name, .. } => assert_eq!(name, "country"),
                    _ => panic!("expected AddField"),
                }
            }
            _ => panic!("expected AlterType"),
        }
    }

    #[test]
    fn parse_alter_type_rename() {
        let stmt = parse("ALTER TYPE ks.address RENAME street TO street_name").unwrap();
        match stmt {
            Statement::AlterType { alterations, .. } => match &alterations[0] {
                TypeAlteration::RenameField { from, to } => {
                    assert_eq!(from, "street");
                    assert_eq!(to, "street_name");
                }
                _ => panic!("expected RenameField"),
            },
            _ => panic!("expected AlterType"),
        }
    }

    #[test]
    fn parse_drop_type() {
        let stmt = parse("DROP TYPE ks.address").unwrap();
        match stmt {
            Statement::DropType {
                keyspace,
                name,
                if_exists,
            } => {
                assert_eq!(keyspace, Some("ks".to_string()));
                assert_eq!(name, "address");
                assert!(!if_exists);
            }
            _ => panic!("expected DropType"),
        }
    }

    #[test]
    fn parse_drop_type_if_exists() {
        let stmt = parse("DROP TYPE IF EXISTS ks.address").unwrap();
        match stmt {
            Statement::DropType { if_exists, .. } => assert!(if_exists),
            _ => panic!("expected DropType"),
        }
    }

    // ---------------------------------------------------------------
    // CREATE/DROP FUNCTION and AGGREGATE tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_create_function() {
        let stmt = parse(
            "CREATE FUNCTION ks.double_it (val int) \
             CALLED ON NULL INPUT \
             RETURNS int LANGUAGE wasm AS 'deadbeef'",
        )
        .unwrap();
        match stmt {
            Statement::CreateFunction {
                keyspace,
                name,
                params,
                called_on_null,
                language,
                body,
                or_replace,
                if_not_exists,
                ..
            } => {
                assert_eq!(keyspace, Some("ks".to_string()));
                assert_eq!(name, "double_it");
                assert_eq!(params.len(), 1);
                assert_eq!(params[0].0, "val");
                assert!(called_on_null);
                assert_eq!(language, "wasm");
                assert_eq!(body, FunctionBodySource::InlineHex("deadbeef".into()));
                assert!(!or_replace);
                assert!(!if_not_exists);
            }
            _ => panic!("expected CreateFunction"),
        }
    }

    #[test]
    fn parse_create_or_replace_function() {
        let stmt = parse(
            "CREATE OR REPLACE FUNCTION ks.f (a int) \
             RETURNS NULL ON NULL INPUT \
             RETURNS text LANGUAGE wasm AS 'cafe'",
        )
        .unwrap();
        match stmt {
            Statement::CreateFunction {
                or_replace,
                called_on_null,
                ..
            } => {
                assert!(or_replace);
                assert!(!called_on_null);
            }
            _ => panic!("expected CreateFunction"),
        }
    }

    #[test]
    fn parse_create_function_if_not_exists() {
        let stmt = parse(
            "CREATE FUNCTION IF NOT EXISTS ks.f (a int) \
             CALLED ON NULL INPUT \
             RETURNS int LANGUAGE wasm AS 'body'",
        )
        .unwrap();
        match stmt {
            Statement::CreateFunction { if_not_exists, .. } => {
                assert!(if_not_exists);
            }
            _ => panic!("expected CreateFunction"),
        }
    }

    #[test]
    fn parse_create_function_as_file() {
        let stmt = parse(
            "CREATE FUNCTION ks.f (a int) \
             CALLED ON NULL INPUT \
             RETURNS int LANGUAGE wasm AS FILE '/tmp/f.wasm'",
        )
        .unwrap();
        match stmt {
            Statement::CreateFunction { body, .. } => {
                assert_eq!(body, FunctionBodySource::File("/tmp/f.wasm".into()));
            }
            _ => panic!("expected CreateFunction"),
        }
    }

    #[test]
    fn parse_create_function_as_url_with_sha256() {
        let stmt = parse(
            "CREATE FUNCTION ks.f (a int) \
             CALLED ON NULL INPUT \
             RETURNS int LANGUAGE wasm AS URL 'https://example.invalid/f.wasm' \
             WITH SHA256 = '0123456789abcdef'",
        )
        .unwrap();
        match stmt {
            Statement::CreateFunction { body, .. } => {
                assert_eq!(
                    body,
                    FunctionBodySource::Url {
                        url: "https://example.invalid/f.wasm".into(),
                        sha256: "0123456789abcdef".into(),
                    }
                );
            }
            _ => panic!("expected CreateFunction"),
        }
    }

    #[test]
    fn parse_create_function_or_replace_and_if_not_exists_fails() {
        let result = parse(
            "CREATE OR REPLACE FUNCTION IF NOT EXISTS ks.f (a int) \
             CALLED ON NULL INPUT \
             RETURNS int LANGUAGE wasm AS 'body'",
        );
        assert!(result.is_err());
    }

    #[test]
    fn parse_drop_function_with_arg_types() {
        let stmt = parse("DROP FUNCTION IF EXISTS ks.double_it (int)").unwrap();
        match stmt {
            Statement::DropFunction {
                name,
                arg_types,
                if_exists,
                keyspace,
            } => {
                assert_eq!(keyspace, Some("ks".to_string()));
                assert_eq!(name, "double_it");
                assert!(if_exists);
                assert!(arg_types.is_some());
                assert_eq!(arg_types.unwrap().len(), 1);
            }
            _ => panic!("expected DropFunction"),
        }
    }

    #[test]
    fn parse_drop_function_without_arg_types() {
        let stmt = parse("DROP FUNCTION ks.double_it").unwrap();
        match stmt {
            Statement::DropFunction { arg_types, .. } => {
                assert!(arg_types.is_none());
            }
            _ => panic!("expected DropFunction"),
        }
    }

    #[test]
    fn parse_create_aggregate() {
        let stmt = parse(
            "CREATE AGGREGATE ks.my_avg (int) \
             SFUNC avg_state STYPE bigint \
             FINALFUNC avg_final INITCOND 0",
        )
        .unwrap();
        match stmt {
            Statement::CreateAggregate {
                keyspace,
                name,
                state_func,
                final_func,
                init_cond,
                arg_types,
                ..
            } => {
                assert_eq!(keyspace, Some("ks".to_string()));
                assert_eq!(name, "my_avg");
                assert_eq!(state_func, "avg_state");
                assert_eq!(final_func, Some("avg_final".to_string()));
                assert!(init_cond.is_some());
                assert_eq!(arg_types.len(), 1);
            }
            _ => panic!("expected CreateAggregate"),
        }
    }

    #[test]
    fn parse_create_aggregate_minimal() {
        let stmt = parse(
            "CREATE AGGREGATE ks.my_sum (int) \
             SFUNC sum_state STYPE bigint",
        )
        .unwrap();
        match stmt {
            Statement::CreateAggregate {
                final_func,
                init_cond,
                ..
            } => {
                assert_eq!(final_func, None);
                assert_eq!(init_cond, None);
            }
            _ => panic!("expected CreateAggregate"),
        }
    }

    #[test]
    fn parse_create_or_replace_aggregate() {
        let stmt = parse(
            "CREATE OR REPLACE AGGREGATE ks.my_avg (int) \
             SFUNC avg_state STYPE bigint",
        )
        .unwrap();
        match stmt {
            Statement::CreateAggregate { or_replace, .. } => {
                assert!(or_replace);
            }
            _ => panic!("expected CreateAggregate"),
        }
    }

    #[test]
    fn parse_drop_aggregate() {
        let stmt = parse("DROP AGGREGATE IF EXISTS ks.my_avg (int)").unwrap();
        match stmt {
            Statement::DropAggregate {
                name,
                if_exists,
                keyspace,
                arg_types,
            } => {
                assert_eq!(keyspace, Some("ks".to_string()));
                assert_eq!(name, "my_avg");
                assert!(if_exists);
                assert!(arg_types.is_some());
            }
            _ => panic!("expected DropAggregate"),
        }
    }

    #[test]
    fn parse_drop_aggregate_without_arg_types() {
        let stmt = parse("DROP AGGREGATE ks.my_avg").unwrap();
        match stmt {
            Statement::DropAggregate { arg_types, .. } => {
                assert!(arg_types.is_none());
            }
            _ => panic!("expected DropAggregate"),
        }
    }

    #[test]
    fn parse_create_function_no_params() {
        let stmt = parse(
            "CREATE FUNCTION ks.get_time () \
             CALLED ON NULL INPUT \
             RETURNS timestamp LANGUAGE wasm AS 'aabb'",
        )
        .unwrap();
        match stmt {
            Statement::CreateFunction { params, .. } => {
                assert_eq!(params.len(), 0);
            }
            _ => panic!("expected CreateFunction"),
        }
    }

    // ---------------------------------------------------------------
    // EXPLAIN tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_explain_select() {
        let stmt = parse("EXPLAIN SELECT * FROM ks.users WHERE email = 'alice'").unwrap();
        match stmt {
            Statement::Explain(s) => {
                assert_eq!(s.keyspace.as_deref(), Some("ks"));
                assert_eq!(s.table, "users");
                assert_eq!(s.where_clauses.len(), 1);
            }
            other => panic!("expected Explain, got {other:?}"),
        }
    }

    #[test]
    fn parse_explain_select_with_allow_filtering() {
        let stmt = parse("EXPLAIN SELECT * FROM t WHERE x = 1 ALLOW FILTERING").unwrap();
        match stmt {
            Statement::Explain(s) => assert!(s.allow_filtering),
            other => panic!("expected Explain, got {other:?}"),
        }
    }

    #[test]
    fn parse_explain_rejects_non_select() {
        assert!(parse("EXPLAIN INSERT INTO t (a) VALUES (1)").is_err());
    }

    #[test]
    fn parse_tojson_with_alias() {
        let stmt = parse(
            "SELECT keyspace_name, toJson(replication) AS replication FROM system_schema.keyspaces",
        )
        .unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.keyspace, Some("system_schema".into()));
                assert_eq!(s.table, "keyspaces");
                assert_eq!(s.columns.len(), 2);
                assert_eq!(s.columns[0], SelectColumn::Column("keyspace_name".into()));
                match &s.columns[1] {
                    SelectColumn::FunctionCall {
                        name, args, alias, ..
                    } => {
                        assert_eq!(name, "tojson");
                        assert_eq!(args.len(), 1);
                        // replication is a keyword, parsed as Term::FunctionCall with empty args
                        match &args[0] {
                            Term::FunctionCall { name, args, .. } => {
                                assert_eq!(name, "replication");
                                assert!(args.is_empty());
                            }
                            other => panic!("expected FunctionCall(replication), got {:?}", other),
                        }
                        assert_eq!(alias, &Some("replication".into()));
                    }
                    other => panic!("expected FunctionCall, got {:?}", other),
                }
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    #[test]
    fn parse_tojson_without_alias() {
        let stmt = parse("SELECT toJson(name) FROM users").unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.columns.len(), 1);
                match &s.columns[0] {
                    SelectColumn::FunctionCall { name, alias, .. } => {
                        assert_eq!(name, "tojson");
                        assert_eq!(alias, &None);
                    }
                    other => panic!("expected FunctionCall, got {:?}", other),
                }
            }
            other => panic!("expected Select, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // IF condition tests (LWT conditional UPDATE/DELETE)
    // ---------------------------------------------------------------

    #[test]
    fn parse_update_if_single_condition() {
        let stmt = parse("UPDATE t SET v = 1 WHERE id = 1 IF v = 0").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert!(!s.if_exists);
                assert_eq!(s.if_conditions.len(), 1);
                assert_eq!(s.if_conditions[0].column, "v");
                assert_eq!(s.if_conditions[0].operator, IfOperator::Eq);
                assert_eq!(s.if_conditions[0].value, Term::IntegerLiteral(0));
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_update_if_multi_condition() {
        let stmt = parse("UPDATE t SET v = 1 WHERE id = 1 IF v = 0 AND status = 'active'").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert!(!s.if_exists);
                assert_eq!(s.if_conditions.len(), 2);
                assert_eq!(s.if_conditions[0].column, "v");
                assert_eq!(s.if_conditions[0].operator, IfOperator::Eq);
                assert_eq!(s.if_conditions[0].value, Term::IntegerLiteral(0));
                assert_eq!(s.if_conditions[1].column, "status");
                assert_eq!(s.if_conditions[1].operator, IfOperator::Eq);
                assert_eq!(
                    s.if_conditions[1].value,
                    Term::StringLiteral("active".into())
                );
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_update_if_not_eq() {
        let stmt = parse("UPDATE t SET v = 1 WHERE id = 1 IF v != 0").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert_eq!(s.if_conditions.len(), 1);
                assert_eq!(s.if_conditions[0].column, "v");
                assert_eq!(s.if_conditions[0].operator, IfOperator::NotEq);
                assert_eq!(s.if_conditions[0].value, Term::IntegerLiteral(0));
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_update_if_comparison_operators() {
        let cases = [
            ("IF v < 10", IfOperator::Lt),
            ("IF v > 10", IfOperator::Gt),
            ("IF v <= 10", IfOperator::LtEq),
            ("IF v >= 10", IfOperator::GtEq),
        ];
        for (clause, expected_op) in &cases {
            let sql = format!("UPDATE t SET v = 1 WHERE id = 1 {}", clause);
            let stmt = parse(&sql).unwrap();
            match stmt {
                Statement::Update(s) => {
                    assert_eq!(s.if_conditions.len(), 1, "clause: {}", clause);
                    assert_eq!(
                        s.if_conditions[0].operator, *expected_op,
                        "clause: {}",
                        clause
                    );
                    assert_eq!(
                        s.if_conditions[0].value,
                        Term::IntegerLiteral(10),
                        "clause: {}",
                        clause
                    );
                }
                other => panic!("expected Update for {}, got {:?}", clause, other),
            }
        }
    }

    #[test]
    fn parse_update_if_in() {
        let stmt = parse("UPDATE t SET v = 1 WHERE id = 1 IF status IN ('a', 'b')").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert_eq!(s.if_conditions.len(), 1);
                assert_eq!(s.if_conditions[0].column, "status");
                assert_eq!(s.if_conditions[0].operator, IfOperator::In);
                assert_eq!(
                    s.if_conditions[0].value,
                    Term::InList(vec![
                        Term::StringLiteral("a".into()),
                        Term::StringLiteral("b".into()),
                    ])
                );
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_update_if_exists_unchanged() {
        let stmt = parse("UPDATE t SET v = 1 WHERE id = 1 IF EXISTS").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert!(s.if_exists);
                assert!(s.if_conditions.is_empty());
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_update_if_bind_marker() {
        let stmt = parse("UPDATE t SET v = 1 WHERE id = 1 IF v = ?").unwrap();
        match stmt {
            Statement::Update(s) => {
                assert_eq!(s.if_conditions.len(), 1);
                assert_eq!(s.if_conditions[0].column, "v");
                assert_eq!(s.if_conditions[0].operator, IfOperator::Eq);
                assert_eq!(s.if_conditions[0].value, Term::BindMarker(None));
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[test]
    fn parse_delete_if_condition() {
        let stmt = parse("DELETE FROM t WHERE id = 1 IF v = 'old'").unwrap();
        match stmt {
            Statement::Delete(s) => {
                assert!(!s.if_exists);
                assert_eq!(s.if_conditions.len(), 1);
                assert_eq!(s.if_conditions[0].column, "v");
                assert_eq!(s.if_conditions[0].operator, IfOperator::Eq);
                assert_eq!(s.if_conditions[0].value, Term::StringLiteral("old".into()));
            }
            other => panic!("expected Delete, got {:?}", other),
        }
    }

    #[test]
    fn parse_delete_if_multi_condition() {
        let stmt = parse("DELETE FROM t WHERE id = 1 IF v = 'old' AND status = 1").unwrap();
        match stmt {
            Statement::Delete(s) => {
                assert!(!s.if_exists);
                assert_eq!(s.if_conditions.len(), 2);
                assert_eq!(s.if_conditions[0].column, "v");
                assert_eq!(s.if_conditions[0].operator, IfOperator::Eq);
                assert_eq!(s.if_conditions[0].value, Term::StringLiteral("old".into()));
                assert_eq!(s.if_conditions[1].column, "status");
                assert_eq!(s.if_conditions[1].operator, IfOperator::Eq);
                assert_eq!(s.if_conditions[1].value, Term::IntegerLiteral(1));
            }
            other => panic!("expected Delete, got {:?}", other),
        }
    }

    #[test]
    fn parse_delete_if_exists_unchanged() {
        let stmt = parse("DELETE FROM t WHERE id = 1 IF EXISTS").unwrap();
        match stmt {
            Statement::Delete(s) => {
                assert!(s.if_exists);
                assert!(s.if_conditions.is_empty());
            }
            other => panic!("expected Delete, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // Accord transaction tests
    // ---------------------------------------------------------------

    #[test]
    fn parse_begin_commit_rollback() {
        // BEGIN TRANSACTION — no explicit timeout.
        let stmt = parse("BEGIN TRANSACTION").unwrap();
        assert!(
            matches!(stmt, Statement::BeginTransaction { timeout_ms: None }),
            "expected BeginTransaction, got {stmt:?}"
        );

        // COMMIT — bare (shim), no explicit id.
        let stmt = parse("COMMIT").unwrap();
        assert!(
            matches!(stmt, Statement::Commit { txn_id: None }),
            "expected Commit, got {stmt:?}"
        );

        // ROLLBACK — bare (shim), no explicit id.
        let stmt = parse("ROLLBACK").unwrap();
        assert!(
            matches!(stmt, Statement::Rollback { txn_id: None }),
            "expected Rollback, got {stmt:?}"
        );
    }

    #[test]
    fn parse_documented_transaction_block() {
        let statement = parse(
            "BEGIN TRANSACTION;\
             SELECT balance FROM accounts WHERE id = 1;\
             UPDATE accounts SET balance = balance - 100 WHERE id = 1;\
             UPDATE accounts SET balance = balance + 100 WHERE id = 2;\
             COMMIT TRANSACTION;",
        )
        .expect("documented transaction block");
        let Statement::TransactionBlock {
            timeout_ms,
            statements,
            rollback,
            bindings: _,
        } = statement
        else {
            panic!("expected transaction block, got {statement:?}");
        };
        assert_eq!(timeout_ms, None);
        assert!(!rollback);
        assert_eq!(statements.len(), 3);
        assert!(matches!(statements[0], Statement::Select(_)));
        assert!(matches!(statements[1], Statement::Update(_)));
        assert!(matches!(statements[2], Statement::Update(_)));
    }

    #[test]
    fn transaction_block_rejects_nested_transactions_and_ddl() {
        let nested =
            parse("BEGIN TRANSACTION; BEGIN TRANSACTION; COMMIT TRANSACTION; COMMIT TRANSACTION;")
                .unwrap_err();
        assert!(nested.to_string().contains("nested transactions"));

        let ddl = parse(
            "BEGIN TRANSACTION; CREATE TABLE forbidden (id int PRIMARY KEY); COMMIT TRANSACTION;",
        )
        .unwrap_err();
        assert!(ddl
            .to_string()
            .contains("only SELECT, INSERT, UPDATE, and DELETE"));
    }

    #[test]
    fn parse_empty_rollback_transaction_block() {
        let statement = parse("BEGIN TRANSACTION ROLLBACK TRANSACTION").unwrap();
        assert!(matches!(
            statement,
            Statement::TransactionBlock {
                statements,
                rollback: true,
                ..
            } if statements.is_empty()
        ));
    }

    #[test]
    fn parse_begin_transaction_case_insensitive() {
        let stmt = parse("begin transaction").unwrap();
        assert!(matches!(
            stmt,
            Statement::BeginTransaction { timeout_ms: None }
        ));

        let stmt = parse("Begin Transaction").unwrap();
        assert!(matches!(
            stmt,
            Statement::BeginTransaction { timeout_ms: None }
        ));
    }

    #[test]
    fn parse_begin_transaction_using_timeout() {
        let stmt = parse("BEGIN TRANSACTION USING TIMEOUT 5000").unwrap();
        assert!(
            matches!(
                stmt,
                Statement::BeginTransaction {
                    timeout_ms: Some(5000)
                }
            ),
            "expected a 5000ms timeout, got {stmt:?}"
        );
        // TIMEOUT is a soft keyword — lowercase form parses too.
        let stmt = parse("begin transaction using timeout 250").unwrap();
        assert!(matches!(
            stmt,
            Statement::BeginTransaction {
                timeout_ms: Some(250)
            }
        ));
    }

    #[test]
    fn parse_commit_rollback_with_explicit_id() {
        let id = "550e8400-e29b-41d4-a716-446655440000";
        let stmt = parse(&format!("COMMIT TRANSACTION {id}")).unwrap();
        assert!(
            matches!(stmt, Statement::Commit { txn_id: Some(ref t) } if t == id),
            "expected Commit with explicit id, got {stmt:?}"
        );
        let stmt = parse(&format!("ROLLBACK TRANSACTION {id}")).unwrap();
        assert!(
            matches!(stmt, Statement::Rollback { txn_id: Some(ref t) } if t == id),
            "expected Rollback with explicit id, got {stmt:?}"
        );
        // A quoted-string id form is also accepted.
        let stmt = parse(&format!("COMMIT TRANSACTION '{id}'")).unwrap();
        assert!(matches!(stmt, Statement::Commit { txn_id: Some(ref t) } if t == id));
    }

    #[test]
    fn parse_dml_in_transaction_suffix() {
        let id = "550e8400-e29b-41d4-a716-446655440000";
        // UPDATE ... IN TRANSACTION <id> wraps the DML in InTransaction.
        let stmt = parse(&format!(
            "UPDATE elle.la SET v = v + [7] WHERE k = 1 IN TRANSACTION {id}"
        ))
        .unwrap();
        match stmt {
            Statement::InTransaction { txn_id, inner } => {
                assert_eq!(txn_id, id);
                assert!(
                    matches!(*inner, Statement::Update(_)),
                    "inner must be the UPDATE, got {inner:?}"
                );
            }
            other => panic!("expected InTransaction wrapper, got {other:?}"),
        }
    }

    #[test]
    fn parse_select_in_transaction_suffix() {
        let id = "550e8400-e29b-41d4-a716-446655440000";
        let stmt = parse(&format!(
            "SELECT v FROM elle.la WHERE k = 1 IN TRANSACTION {id}"
        ))
        .unwrap();
        match stmt {
            Statement::InTransaction { txn_id, inner } => {
                assert_eq!(txn_id, id);
                assert!(matches!(*inner, Statement::Select(_)));
            }
            other => panic!("expected InTransaction wrapper, got {other:?}"),
        }
    }

    #[test]
    fn parse_where_in_list_is_not_a_transaction_suffix() {
        // A WHERE `... IN (...)` list must NOT be mistaken for the IN TRANSACTION
        // suffix — it is consumed inside the DML parse.
        let stmt = parse("SELECT v FROM elle.la WHERE k IN (1, 2, 3)").unwrap();
        assert!(
            matches!(stmt, Statement::Select(_)),
            "WHERE ... IN (...) stays a plain SELECT, got {stmt:?}"
        );
    }

    #[test]
    fn parse_compound_clustering_tuple_slice() {
        let stmt = parse(
            "SELECT * FROM ks.events WHERE tenant_id = ? \
             AND (recorded_at, entity_id) < (?, ?)",
        )
        .unwrap();
        let Statement::Select(select) = stmt else {
            panic!("expected SELECT");
        };
        let tuple = &select.where_clauses[1];
        assert_eq!(
            tuple.tuple_column_names(),
            Some(["recorded_at".to_string(), "entity_id".to_string()].as_slice())
        );
        assert_eq!(tuple.op, ComparisonOp::Lt);
        assert!(matches!(
            &tuple.value,
            Term::TupleRestriction { values, .. }
                if values.len() == 2
                    && values.iter().all(|value| matches!(value, Term::BindMarker(_)))
        ));
    }

    #[test]
    fn compound_clustering_tuple_arity_mismatch_fails_loud() {
        let err = parse(
            "SELECT * FROM ks.events WHERE tenant_id = ? \
             AND (recorded_at, entity_id) < (?)",
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("2 columns but 1 values"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn quoted_scalar_identifier_is_not_a_tuple_restriction() {
        let stmt =
            parse("SELECT * FROM ks.events WHERE \"(recorded_at,entity_id)\" = 'scalar'").unwrap();
        let Statement::Select(select) = stmt else {
            panic!("expected SELECT");
        };
        let scalar = &select.where_clauses[0];
        assert_eq!(scalar.column, "(recorded_at,entity_id)");
        assert!(scalar.tuple_column_names().is_none());
    }
}

#[cfg(test)]
mod proptests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn parser_never_panics(input in "\\PC{0,200}") {
            let _ = super::parse(&input);
        }
    }
}

#[cfg(test)]
mod tracing_tests {
    use super::*;

    #[test]
    fn parse_creates_cql_parse_span_with_statement_type() {
        // Verify that parse() successfully produces a statement and that
        // statement_type_name returns the expected label.
        let stmt = parse("SELECT * FROM ks.t").unwrap();
        assert_eq!(statement_type_name(&stmt), "SELECT");

        let stmt = parse("INSERT INTO ks.t (a) VALUES (1)").unwrap();
        assert_eq!(statement_type_name(&stmt), "INSERT");

        let stmt = parse("DELETE FROM ks.t WHERE a = 1").unwrap();
        assert_eq!(statement_type_name(&stmt), "DELETE");

        let stmt = parse("UPDATE ks.t SET b = 2 WHERE a = 1").unwrap();
        assert_eq!(statement_type_name(&stmt), "UPDATE");
    }
}

/// Structural-aggregate tests: `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` (and the two
/// distinct-flavoured counts) must land in the AST as an
/// [`crate::ast::AggregateCall`], not as a `FunctionCall` whose name a
/// downstream layer compares against a string. `COUNT(DISTINCT c)` and
/// `COUNT(ESTIMATE_DISTINCT c)` are the two queries the surface used to reject.
#[cfg(test)]
mod aggregate_node_tests {
    use super::*;
    use crate::ast::{AggregateArgument, AggregateKind};

    fn select_columns(cql: &str) -> Vec<SelectColumn> {
        match parse(cql).unwrap_or_else(|e| panic!("{cql:?} must parse, got {e:?}")) {
            Statement::Select(s) => s.columns,
            other => panic!("expected SELECT, got {other:?}"),
        }
    }

    #[test]
    fn oracle_aggregate_labels_preserve_aliases() {
        for op in ["min", "max", "sum", "avg"] {
            let call = single_aggregate(&format!("SELECT {op}(age) FROM people"));
            assert_eq!(call.result_name(), format!("system.{op}(age)"));
        }
        assert_eq!(
            single_aggregate("SELECT MAX(age) AS oldest FROM people").result_name(),
            "oldest"
        );
    }

    fn single_aggregate(cql: &str) -> AggregateCall {
        let mut cols = select_columns(cql);
        assert_eq!(cols.len(), 1, "{cql:?} must project exactly one column");
        match cols.pop().expect("one column") {
            SelectColumn::Aggregate(call) => call,
            other => panic!("{cql:?} must produce an aggregate node, got {other:?}"),
        }
    }

    fn syntax_error(cql: &str) -> String {
        match (parse(cql)).map_err(CqlError::into_kind) {
            Ok(stmt) => panic!("{cql:?} must be rejected, parsed as {stmt:?}"),
            Err(crate::error::CqlErrorKind::SyntaxError(msg)) => msg,
            Err(other) => panic!("{cql:?} must be a syntax error, got {other:?}"),
        }
    }

    /// Characterisation across the change: `COUNT(*)` used to arrive as
    /// `FunctionCall { name: "COUNT", args: [StringLiteral("*")] }`. It must
    /// still be the single count-only projection the router's metadata fast path
    /// and bounded streaming fold gate on — see the router parity test
    /// `count_star_still_reaches_the_metadata_count_and_streaming_fold_shapes`.
    #[test]
    fn count_star_is_a_count_over_the_star_argument() {
        assert_eq!(
            single_aggregate("SELECT COUNT(*) FROM ks.t"),
            AggregateCall {
                kind: AggregateKind::Count,
                argument: AggregateArgument::Star,
                distinct: false,
                estimate_distinct: false,
                alias: None,
            }
        );
    }

    #[test]
    fn builtin_aggregates_carry_kind_and_column_structurally() {
        for (cql, kind) in [
            ("SELECT COUNT(c) FROM ks.t", AggregateKind::Count),
            ("SELECT SUM(c) FROM ks.t", AggregateKind::Sum),
            ("SELECT AVG(c) FROM ks.t", AggregateKind::Avg),
            ("SELECT MIN(c) FROM ks.t", AggregateKind::Min),
            ("SELECT MAX(c) FROM ks.t", AggregateKind::Max),
        ] {
            let call = single_aggregate(cql);
            assert_eq!(call.kind, kind, "{cql:?}");
            assert_eq!(
                call.argument,
                AggregateArgument::Column("c".to_string()),
                "{cql:?} must carry its argument column in the node"
            );
            assert!(!call.distinct, "{cql:?}");
            assert!(!call.estimate_distinct, "{cql:?}");
        }
    }

    #[test]
    fn aggregate_kind_is_matched_case_insensitively() {
        let call = single_aggregate("SELECT count(*) FROM ks.t");
        assert_eq!(call.kind, AggregateKind::Count);
        assert_eq!(call.result_name(), "count");
    }

    #[test]
    fn count_distinct_carries_the_distinct_flag() {
        let call = single_aggregate("SELECT COUNT(DISTINCT c) FROM ks.t");
        assert_eq!(call.kind, AggregateKind::Count);
        assert!(
            call.distinct,
            "COUNT(DISTINCT c) must set the distinct flag"
        );
        assert!(!call.estimate_distinct);
        assert_eq!(
            call.argument,
            AggregateArgument::Column("c".to_string()),
            "the distinct flag must not swallow the column"
        );
    }

    #[test]
    fn count_estimate_distinct_carries_the_estimate_flag() {
        let call = single_aggregate("SELECT COUNT(ESTIMATE_DISTINCT c) FROM ks.t");
        assert_eq!(call.kind, AggregateKind::Count);
        assert!(
            call.estimate_distinct,
            "COUNT(ESTIMATE_DISTINCT c) must set the estimate flag: it is the \
             bounded-memory lower bound, not the exact distinct count"
        );
        assert!(
            !call.distinct,
            "the estimate must not be recorded as an exact distinct count"
        );
        assert_eq!(call.argument, AggregateArgument::Column("c".to_string()));
    }

    #[test]
    fn aggregate_alias_is_preserved() {
        let call = single_aggregate("SELECT COUNT(*) AS n FROM ks.t");
        assert_eq!(call.alias.as_deref(), Some("n"));
        assert_eq!(call.result_name(), "n");
    }

    #[test]
    fn a_column_named_estimate_distinct_is_still_a_column() {
        // `ESTIMATE_DISTINCT` is not a reserved word: `COUNT(estimate_distinct)`
        // folds a column of that name.
        let call = single_aggregate("SELECT COUNT(estimate_distinct) FROM ks.t");
        assert!(!call.estimate_distinct);
        assert_eq!(
            call.argument,
            AggregateArgument::Column("estimate_distinct".to_string())
        );
    }

    #[test]
    fn aggregate_nested_in_aggregate_is_a_parse_error() {
        for cql in [
            "SELECT SUM(COUNT(c)) FROM ks.t",
            "SELECT COUNT(MAX(c)) FROM ks.t",
            "SELECT COUNT(count(*)) FROM ks.t",
        ] {
            let msg = syntax_error(cql);
            assert!(
                msg.contains("aggregate"),
                "nested aggregate error must say so, got {msg:?}"
            );
        }
    }

    #[test]
    fn aggregate_in_where_is_a_parse_error() {
        for cql in [
            "SELECT c FROM ks.t WHERE COUNT(c) > 1",
            "SELECT c FROM ks.t WHERE sum(c) = 3",
        ] {
            let msg = syntax_error(cql);
            assert!(
                msg.contains("aggregate"),
                "WHERE-clause aggregate error must say so, got {msg:?}"
            );
        }
    }

    #[test]
    fn distinct_on_a_non_count_aggregate_is_a_parse_error() {
        for cql in [
            "SELECT SUM(DISTINCT c) FROM ks.t",
            "SELECT AVG(ESTIMATE_DISTINCT c) FROM ks.t",
            "SELECT MAX(DISTINCT c) FROM ks.t",
        ] {
            let msg = syntax_error(cql);
            assert!(
                msg.contains("COUNT"),
                "only COUNT counts distinct values, got {msg:?}"
            );
        }
    }

    #[test]
    fn count_distinct_requires_one_column() {
        assert!(syntax_error("SELECT COUNT(DISTINCT *) FROM ks.t").contains("DISTINCT"));
        assert!(syntax_error("SELECT COUNT(DISTINCT c, d) FROM ks.t").contains("DISTINCT"));
        assert!(syntax_error("SELECT COUNT() FROM ks.t").contains("COUNT"));
        assert!(syntax_error("SELECT COUNT(c, d) FROM ks.t").contains("COUNT"));
    }

    #[test]
    fn unknown_function_is_still_a_function_call() {
        let cols = select_columns("SELECT frobnicate(c) FROM ks.t");
        match &cols[0] {
            SelectColumn::FunctionCall { name, .. } => assert_eq!(name, "frobnicate"),
            other => panic!("an unknown function must stay a FunctionCall, got {other:?}"),
        }
        // A UDF/UDA spelled with a keyspace qualifier is not a builtin either.
        let cols = select_columns("SELECT ks.count(c) FROM ks.t");
        match &cols[0] {
            SelectColumn::FunctionCall { keyspace, name, .. } => {
                assert_eq!(keyspace.as_deref(), Some("ks"));
                assert_eq!(name, "count");
            }
            other => panic!("a qualified count() is a UDA call, got {other:?}"),
        }
    }

    #[test]
    fn several_aggregates_in_one_projection_stay_ordered() {
        let cols = select_columns("SELECT COUNT(*), SUM(v), MAX(v) FROM ks.t");
        let kinds: Vec<AggregateKind> = cols
            .iter()
            .map(|c| c.builtin_aggregate().expect("aggregate node").kind)
            .collect();
        assert_eq!(
            kinds,
            vec![AggregateKind::Count, AggregateKind::Sum, AggregateKind::Max]
        );
    }

    #[test]
    fn a_plain_column_is_not_an_aggregate() {
        let cols = select_columns("SELECT c, count FROM ks.t");
        assert_eq!(
            cols,
            vec![
                SelectColumn::Column("c".to_string()),
                SelectColumn::Column("count".to_string())
            ],
            "a column that spells an aggregate name is still a column"
        );
    }
}
