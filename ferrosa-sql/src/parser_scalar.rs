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

//! General scalar expressions: the grammar behind [`ScalarExpr`], and the
//! lowering that keeps legacy shapes on their fast paths.
//!
//! Precedence, loosest first (PostgreSQL's): `OR`, `AND`, `NOT`, comparison /
//! `IS [NOT] NULL` / `[NOT] IN` / `[NOT] BETWEEN` / `op ANY(...)`, `||`, `+ -`,
//! `* / %`, unary `-`, `::` cast and `AT TIME ZONE`, then primaries.
//!
//! **Lowering.** A condition the legacy AST can represent (`column <op> literal |
//! $n [::cast]`, combined with AND/OR/NOT) is lowered back to [`Expr::Compare`]
//! and friends, so point reads, Accord read sets and every other fast path that
//! pattern-matches `Compare` see exactly what they saw before. Only conditions
//! outside those shapes become [`Expr::Scalar`]. `Ferrosa/Sql/Expr.lean`'s
//! `legacy_compare_agrees` is why this is sound: both evaluate the same.

use crate::ast::{
    AggArg, BinOp, CastTarget, ColumnRef, Expr, Operand, ScalarExpr, SelectItem, Term, TypeName,
    UnaryOp,
};
use crate::exec::CmpOp;
use crate::parser::{aggregate_func, is_aggregate_name, ParseError, Parser, Tok};
use crate::types::Value;

impl Parser {
    /// Parse a scalar expression nested inside another (a parenthesis, an
    /// argument, a CASE arm): one level deeper.
    pub(crate) fn parse_scalar_expr(&mut self) -> Result<ScalarExpr, ParseError> {
        self.nested(Self::scalar_or)
    }

    /// Parse a clause-level expression (`WHERE`, `ON`, a select item). It starts at
    /// the statement's own level, so the full [`crate::MAX_EXPR_DEPTH`] is
    /// available to its nesting.
    pub(crate) fn parse_top_scalar_expr(&mut self) -> Result<ScalarExpr, ParseError> {
        self.scalar_or()
    }

    /// Parse a condition and lower it to the legacy shapes where it fits.
    pub(crate) fn parse_condition(&mut self) -> Result<Expr, ParseError> {
        Ok(lower_condition(self.parse_top_scalar_expr()?))
    }

    /// A select-list item: legacy `Column`/`Aggregate` where it is one, else `Expr`.
    pub(crate) fn parse_general_select_item(&mut self) -> Result<SelectItem, ParseError> {
        let expr = self.parse_top_scalar_expr()?;
        let alias = self.parse_optional_alias()?;
        Ok(match expr {
            ScalarExpr::Column(col) => SelectItem::Column { col, alias },
            ScalarExpr::Aggregate { func, arg } => SelectItem::Aggregate { func, arg, alias },
            expr => SelectItem::Expr { expr, alias },
        })
    }

    fn scalar_or(&mut self) -> Result<ScalarExpr, ParseError> {
        let mut left = self.scalar_and()?;
        let base = self.depth;
        while matches!(self.peek(), Some(Tok::Or)) {
            self.deepen()?;
            self.next();
            let right = self.scalar_and()?;
            left = binary(BinOp::Or, left, right);
        }
        self.depth = base;
        Ok(left)
    }

    fn scalar_and(&mut self) -> Result<ScalarExpr, ParseError> {
        let mut left = self.scalar_not()?;
        let base = self.depth;
        while matches!(self.peek(), Some(Tok::And)) {
            self.deepen()?;
            self.next();
            let right = self.scalar_not()?;
            left = binary(BinOp::And, left, right);
        }
        self.depth = base;
        Ok(left)
    }

    fn scalar_not(&mut self) -> Result<ScalarExpr, ParseError> {
        if matches!(self.peek(), Some(Tok::Not)) && !self.peek_word_at(1, "EXISTS") {
            self.next();
            let expr = self.nested(Self::scalar_not)?;
            return Ok(ScalarExpr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(expr),
            });
        }
        self.scalar_predicate()
    }

    /// Comparison, `IS [NOT] NULL`, `[NOT] IN (...)`, `[NOT] BETWEEN`, `op ANY(...)`.
    fn scalar_predicate(&mut self) -> Result<ScalarExpr, ParseError> {
        let left = self.scalar_concat()?;
        if let Some(op) = self.peek_cmp_op() {
            self.next();
            // ALL is the three-valued negation of ANY with the inverse
            // comparison. This also preserves TRUE for an empty subquery.
            if self.peek_word("ALL") {
                self.next();
                let inverse = match op {
                    CmpOp::Eq => CmpOp::Ne,
                    CmpOp::Ne => CmpOp::Eq,
                    CmpOp::Lt => CmpOp::Ge,
                    CmpOp::Le => CmpOp::Gt,
                    CmpOp::Gt => CmpOp::Le,
                    CmpOp::Ge => CmpOp::Lt,
                };
                let query = self.parenthesised_select()?;
                return Ok(ScalarExpr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(any_of_subquery(left, inverse, query)),
                });
            }
            if self.peek_word("ANY") || self.peek_word("SOME") {
                self.next();
                // `op ANY (SELECT …)` compares against the subquery's rows.
                if self.starts_subquery() {
                    let query = self.parenthesised_select()?;
                    return Ok(any_of_subquery(left, op, query));
                }
                self.expect(&Tok::LParen, "(")?;
                let right = self.parse_scalar_expr()?;
                self.expect(&Tok::RParen, ")")?;
                return Ok(ScalarExpr::Any {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                });
            }
            let right = self.scalar_concat()?;
            return Ok(binary(BinOp::Cmp(op), left, right));
        }
        if self.peek_word("IS") {
            self.next();
            let negated = self.eat(&Tok::Not);
            self.expect_word("NULL")?;
            return Ok(ScalarExpr::IsNull {
                expr: Box::new(left),
                negated,
            });
        }
        let negated = matches!(self.peek(), Some(Tok::Not))
            && (self.peek_word_at(1, "IN")
                || self.peek_word_at(1, "BETWEEN")
                || self.peek_word_at(1, "LIKE"));
        if negated {
            self.next();
        }
        if self.peek_word("LIKE") {
            self.next();
            let pattern = self.scalar_concat()?;
            let predicate = if self.peek_word("ESCAPE") {
                self.next();
                ScalarExpr::Func {
                    name: "\0like_escape_match".into(),
                    args: vec![left, pattern, self.scalar_concat()?],
                }
            } else {
                binary(BinOp::Like, left, pattern)
            };
            return Ok(if negated {
                ScalarExpr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(predicate),
                }
            } else {
                predicate
            });
        }
        if self.peek_word("IN") {
            self.next();
            // PostgreSQL defines `x IN (subquery)` as `x = ANY (subquery)`, and
            // `NOT IN` as its negation; the same three-valued rules follow.
            if self.starts_subquery() {
                let query = self.parenthesised_select()?;
                let any = any_of_subquery(left, CmpOp::Eq, query);
                return Ok(if negated {
                    ScalarExpr::Unary {
                        op: UnaryOp::Not,
                        expr: Box::new(any),
                    }
                } else {
                    any
                });
            }
            self.expect(&Tok::LParen, "(")?;
            let list = self.scalar_list(&Tok::RParen)?;
            return Ok(ScalarExpr::InList {
                expr: Box::new(left),
                list,
                negated,
            });
        }
        if self.peek_word("BETWEEN") {
            self.next();
            let symmetric = self.peek_word("SYMMETRIC");
            if symmetric || self.peek_word("ASYMMETRIC") {
                self.next();
            }
            let low = self.scalar_concat()?;
            self.expect(&Tok::And, "AND")?;
            let high = self.scalar_concat()?;
            return Ok(ScalarExpr::Between {
                expr: Box::new(left),
                low: Box::new(low),
                high: Box::new(high),
                symmetric,
                negated,
            });
        }
        Ok(left)
    }

    pub(super) fn vector_distance(&mut self, left: ScalarExpr) -> Result<ScalarExpr, ParseError> {
        let name = match self.next() {
            Some(Tok::VectorDistance('-')) => "l2_distance",
            Some(Tok::VectorDistance('=')) => "cosine_distance",
            Some(Tok::VectorDistance('#')) => "vector_negative_inner_product",
            _ => return Err(ParseError::BadToken("expected vector operator".into())),
        };
        let right = self.scalar_additive()?;
        Ok(ScalarExpr::Func {
            name: name.into(),
            args: vec![left, right],
        })
    }

    fn scalar_concat(&mut self) -> Result<ScalarExpr, ParseError> {
        let mut left = self.scalar_additive()?;
        let base = self.depth;
        // PostgreSQL's "any other operator" level: `||`, `->`, `->>`, `?`, all
        // left-associative, between additive and comparison.
        loop {
            let op = match self.peek() {
                Some(Tok::VectorDistance(_)) => {
                    self.deepen()?;
                    left = self.vector_distance(left)?;
                    continue;
                }
                Some(Tok::Contains) => {
                    self.deepen()?;
                    self.next();
                    left = ScalarExpr::Func {
                        name: "jsonb_contains".into(),
                        args: vec![left, self.scalar_additive()?],
                    };
                    continue;
                }
                Some(Tok::Concat) => BinOp::Concat,
                Some(Tok::Arrow) => BinOp::JsonGet,
                Some(Tok::ArrowText) => BinOp::JsonGetText,
                Some(Tok::Question) => BinOp::JsonHasKey,
                _ => break,
            };
            self.deepen()?;
            self.next();
            let right = self.scalar_additive()?;
            left = binary(op, left, right);
        }
        self.depth = base;
        Ok(left)
    }

    fn scalar_additive(&mut self) -> Result<ScalarExpr, ParseError> {
        let mut left = self.scalar_multiplicative()?;
        let base = self.depth;
        loop {
            let op = match self.peek() {
                Some(Tok::Plus) => BinOp::Add,
                Some(Tok::Minus) => BinOp::Sub,
                // `a -1`: the lexer folds a minus before a digit into the
                // literal; after an operand it is a subtraction.
                Some(Tok::Int(n)) if *n < 0 => {
                    let n = *n;
                    self.deepen()?;
                    self.next();
                    left = binary(BinOp::Sub, left, ScalarExpr::Literal(Value::Int(-n)));
                    continue;
                }
                _ => {
                    self.depth = base;
                    return Ok(left);
                }
            };
            self.deepen()?;
            self.next();
            let right = self.scalar_multiplicative()?;
            left = binary(op, left, right);
        }
    }

    fn scalar_multiplicative(&mut self) -> Result<ScalarExpr, ParseError> {
        let mut left = self.scalar_unary()?;
        let base = self.depth;
        loop {
            let op = match self.peek() {
                Some(Tok::Star) => BinOp::Mul,
                Some(Tok::Slash) => BinOp::Div,
                Some(Tok::Percent) => BinOp::Mod,
                _ => {
                    self.depth = base;
                    return Ok(left);
                }
            };
            self.deepen()?;
            self.next();
            let right = self.scalar_unary()?;
            left = binary(op, left, right);
        }
    }

    fn scalar_unary(&mut self) -> Result<ScalarExpr, ParseError> {
        if matches!(self.peek(), Some(Tok::Plus))
            && matches!(
                self.toks.get(self.pos + 1),
                Some(Tok::Int(_) | Tok::Float(_))
            )
            && !matches!(self.toks.get(self.pos + 2), Some(Tok::Cast))
        {
            self.next();
        }
        if matches!(self.peek(), Some(Tok::Minus)) {
            self.next();
            let expr = self.nested(Self::scalar_unary)?;
            return Ok(ScalarExpr::Unary {
                op: UnaryOp::Neg,
                expr: Box::new(expr),
            });
        }
        self.scalar_postfix()
    }

    /// `::type` casts and `AT TIME ZONE zone`, left-associative.
    fn scalar_postfix(&mut self) -> Result<ScalarExpr, ParseError> {
        let mut expr = self.scalar_primary()?;
        let base = self.depth;
        loop {
            if matches!(self.peek(), Some(Tok::Cast)) {
                self.next();
                let ty = self.parse_type_name()?;
                expr = ScalarExpr::Cast {
                    expr: Box::new(expr),
                    ty,
                };
            } else if self.eat(&Tok::LBracket) {
                let index = self.parse_scalar_expr()?;
                self.expect(&Tok::RBracket, "]")?;
                self.deepen()?;
                expr = ScalarExpr::Func {
                    name: "array_element".into(),
                    args: vec![expr, index],
                };
            } else if self.peek_word("AT") && self.peek_word_at(1, "TIME") {
                self.next();
                self.next();
                self.expect_word("ZONE")?;
                let zone = self.scalar_primary()?;
                expr = ScalarExpr::AtTimeZone {
                    expr: Box::new(expr),
                    zone: Box::new(zone),
                };
            } else {
                self.depth = base;
                return Ok(expr);
            }
        }
    }

    fn scalar_primary(&mut self) -> Result<ScalarExpr, ParseError> {
        match self.peek() {
            Some(Tok::Param(n)) => {
                let n = *n;
                self.next();
                Ok(ScalarExpr::Param(n))
            }
            Some(Tok::LParen) => self.scalar_parenthesised(),
            Some(Tok::Not) if self.peek_word_at(1, "EXISTS") => {
                self.next();
                self.next();
                Ok(ScalarExpr::Exists {
                    query: Box::new(self.parenthesised_select()?),
                    negated: true,
                })
            }
            Some(Tok::Int(_) | Tok::Float(_) | Tok::Str(_)) => {
                Ok(ScalarExpr::Literal(self.parse_value()?))
            }
            Some(Tok::Ident(_) | Tok::QuotedIdent(_)) => self.scalar_word(),
            Some(t) => Err(ParseError::Unexpected {
                expected: "expression",
                found: format!("{t:?}"),
            }),
            None => Err(ParseError::UnexpectedEnd),
        }
    }

    /// `( expr )` or `( SELECT ... )`.
    fn scalar_parenthesised(&mut self) -> Result<ScalarExpr, ParseError> {
        if matches!(self.toks.get(self.pos + 1), Some(Tok::Select)) {
            return Ok(ScalarExpr::Subquery(Box::new(self.parenthesised_select()?)));
        }
        self.next();
        let inner = self.parse_scalar_expr()?;
        self.expect(&Tok::RParen, ")")?;
        Ok(inner)
    }

    /// Whether the next tokens are `( SELECT` (or `( WITH`).
    fn starts_subquery(&self) -> bool {
        matches!(self.peek(), Some(Tok::LParen))
            && matches!(self.toks.get(self.pos + 1), Some(Tok::Select))
    }

    pub(crate) fn parenthesised_select(&mut self) -> Result<crate::ast::SelectStmt, ParseError> {
        self.expect(&Tok::LParen, "(")?;
        let stmt = self.nested(Self::parse_select_stmt)?;
        self.expect(&Tok::RParen, ")")?;
        Ok(stmt)
    }

    fn scalar_trim(&mut self) -> Result<ScalarExpr, ParseError> {
        self.next();
        self.expect(&Tok::LParen, "(")?;
        let name = if self.peek_word("LEADING") {
            self.next();
            "ltrim"
        } else if self.peek_word("TRAILING") {
            self.next();
            "rtrim"
        } else {
            if self.peek_word("BOTH") {
                self.next();
            }
            "btrim"
        };
        let args = if self.eat(&Tok::From) {
            vec![self.parse_scalar_expr()?]
        } else {
            let first = self.parse_scalar_expr()?;
            if self.eat(&Tok::From) {
                vec![self.parse_scalar_expr()?, first]
            } else if self.eat(&Tok::Comma) {
                vec![first, self.parse_scalar_expr()?]
            } else {
                vec![first]
            }
        };
        self.expect(&Tok::RParen, ")")?;
        Ok(ScalarExpr::Func {
            name: name.into(),
            args,
        })
    }

    /// A primary that starts with a word: keyword forms, a typed literal, a
    /// function or aggregate call, or a (possibly qualified) column.
    fn scalar_word(&mut self) -> Result<ScalarExpr, ParseError> {
        if let Some(Tok::Ident(word)) = self.peek() {
            let upper = word.to_ascii_uppercase();
            match upper.as_str() {
                "TRUE" | "FALSE" | "NULL" => return Ok(ScalarExpr::Literal(self.parse_value()?)),
                "CASE" => return self.scalar_case(),
                "EXISTS" if matches!(self.toks.get(self.pos + 1), Some(Tok::LParen)) => {
                    self.next();
                    return Ok(ScalarExpr::Exists {
                        query: Box::new(self.parenthesised_select()?),
                        negated: false,
                    });
                }
                "TRIM" if matches!(self.toks.get(self.pos + 1), Some(Tok::LParen)) => {
                    return self.scalar_trim()
                }
                "ARRAY" => return self.scalar_array(),
                "CAST" if matches!(self.toks.get(self.pos + 1), Some(Tok::LParen)) => {
                    return self.scalar_cast_call()
                }
                "EXTRACT"
                    if matches!(self.toks.get(self.pos + 1), Some(Tok::LParen))
                        && matches!(self.toks.get(self.pos + 3), Some(Tok::From)) =>
                {
                    return self.scalar_extract()
                }
                _ => {}
            }
            if crate::parser::typed_literal_kind(word).is_some()
                && matches!(self.toks.get(self.pos + 1), Some(Tok::Str(_)))
            {
                return Ok(ScalarExpr::Literal(self.parse_value()?));
            }
            // `INTERVAL '3 days'`: PostgreSQL's typed literal is the cast
            // `'3 days'::interval`, so it reuses the cast's text input (and its 22007
            // on a malformed body). Only the general grammar knows it: the legacy
            // SET grammar has no interval arithmetic, so there it stays a parse
            // failure and the statement falls through to this grammar.
            if upper == "INTERVAL" {
                if let Some(Tok::Str(body)) = self.toks.get(self.pos + 1) {
                    let body = body.clone();
                    self.next(); // INTERVAL
                    self.next(); // the string
                    return Ok(ScalarExpr::Cast {
                        expr: Box::new(ScalarExpr::Literal(Value::Text(body.into()))),
                        ty: TypeName {
                            schema: None,
                            name: "interval".to_string(),
                            array: false,
                        },
                    });
                }
            }
        }
        let first = self.ident()?;
        let qualified = if matches!(self.peek(), Some(Tok::Dot)) {
            self.next();
            Some(self.ident()?)
        } else {
            None
        };
        if matches!(self.peek(), Some(Tok::LParen)) {
            let name = match &qualified {
                Some(second) => format!(
                    "{}.{}",
                    first.to_ascii_lowercase(),
                    second.to_ascii_lowercase()
                ),
                None => first.to_ascii_lowercase(),
            };
            return self.scalar_call(name);
        }
        Ok(ScalarExpr::Column(match qualified {
            Some(name) => ColumnRef {
                qualifier: Some(first),
                name,
            },
            None => ColumnRef {
                qualifier: None,
                name: first,
            },
        }))
    }

    /// `EXTRACT(field FROM source)`: the call `extract('field', source)`, so it shares
    /// `date_part`'s field table (an unknown field is refused at evaluation, 22023).
    fn scalar_extract(&mut self) -> Result<ScalarExpr, ParseError> {
        self.next(); // EXTRACT
        self.expect(&Tok::LParen, "(")?;
        let field = match self.next() {
            Some(Tok::Ident(word) | Tok::Str(word) | Tok::QuotedIdent(word)) => {
                word.to_ascii_lowercase()
            }
            other => {
                return Err(ParseError::Unexpected {
                    expected: "an EXTRACT field",
                    found: format!("{other:?}"),
                })
            }
        };
        self.expect(&Tok::From, "FROM")?;
        let source = self.parse_scalar_expr()?;
        self.expect(&Tok::RParen, ")")?;
        Ok(ScalarExpr::Func {
            name: "extract".to_string(),
            args: vec![ScalarExpr::Literal(Value::Text(field.into())), source],
        })
    }

    fn window(&mut self, function: crate::ast::WindowFunction) -> Result<ScalarExpr, ParseError> {
        self.expect_word("OVER")?;
        self.expect(&Tok::LParen, "(")?;
        let partition = if self.peek_word("PARTITION") {
            self.next();
            self.expect_word("BY")?;
            self.parse_column_list()?
        } else {
            Vec::new()
        };
        let mut order = Vec::new();
        if self.eat(&Tok::Order) {
            self.expect_word("BY")?;
            for item in self.parse_order_by()? {
                if item.distance.is_some() {
                    return Err(ParseError::Unsupported("window distance ordering".into()));
                }
                order.push((item.column, item.dir));
            }
        }
        self.expect(&Tok::RParen, ")")?;
        Ok(ScalarExpr::Window {
            function,
            partition,
            order,
        })
    }

    fn fold_call(&mut self, name: String) -> Result<ScalarExpr, ParseError> {
        use crate::ast::FoldFunction;
        let arg = Box::new(self.parse_scalar_expr()?);
        let function = if name.eq_ignore_ascii_case("string_agg") {
            if !self.eat(&Tok::Comma) {
                return Err(ParseError::UnsupportedAggregate(name));
            }
            let Some(Tok::Str(delimiter)) = self.next() else {
                return Err(ParseError::Unsupported(
                    "string_agg requires literal delimiter".into(),
                ));
            };
            let mut order = Vec::new();
            if self.eat(&Tok::Order) {
                self.expect_word("BY")?;
                for key in self.parse_order_by()? {
                    if key.distance.is_some() {
                        return Err(ParseError::Unsupported("ordered aggregate distance".into()));
                    }
                    order.push((key.column, key.dir));
                }
            }
            FoldFunction::StringAgg { delimiter, order }
        } else if name.eq_ignore_ascii_case("bool_and") {
            FoldFunction::BoolAnd
        } else {
            FoldFunction::BoolOr
        };
        self.expect(&Tok::RParen, ")")?;
        Ok(ScalarExpr::Fold { function, arg })
    }

    /// `name(args)` after the name; aggregates become [`ScalarExpr::Aggregate`].
    fn scalar_call(&mut self, name: String) -> Result<ScalarExpr, ParseError> {
        self.expect(&Tok::LParen, "(")?;
        use crate::ast::WindowFunction;
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "string_agg" | "bool_and" | "bool_or"
        ) {
            return self.fold_call(name);
        }
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "row_number" | "rank" | "lag"
        ) {
            let function = if name.eq_ignore_ascii_case("lag") {
                WindowFunction::Lag(self.parse_column_ref()?)
            } else if name.eq_ignore_ascii_case("rank") {
                WindowFunction::Rank
            } else {
                WindowFunction::RowNumber
            };
            self.expect(&Tok::RParen, ")")?;
            return self.window(function);
        }
        if !name.contains('.') && is_aggregate_name(&name.to_ascii_uppercase()) {
            let func = aggregate_func(&name.to_ascii_uppercase())
                .ok_or_else(|| ParseError::UnsupportedAggregate(name.clone()))?;
            let arg = if self.eat(&Tok::Star) {
                AggArg::Star
            } else {
                AggArg::Column(self.parse_column_ref()?)
            };
            self.expect(&Tok::RParen, ")")?;
            if self.peek_word("OVER") {
                if let (crate::exec::AggFunc::Sum, AggArg::Column(c)) = (func, arg) {
                    return self.window(WindowFunction::Sum(c));
                }
                return Err(ParseError::Unsupported("window aggregate".into()));
            }
            return Ok(ScalarExpr::Aggregate { func, arg });
        }
        if name.eq_ignore_ascii_case("position") {
            let needle = self.nested(Self::scalar_concat)?;
            self.expect_word("IN")?;
            let haystack = self.parse_scalar_expr()?;
            self.expect(&Tok::RParen, ")")?;
            return Ok(ScalarExpr::Func {
                name,
                args: vec![needle, haystack],
            });
        }
        if name.eq_ignore_ascii_case("substring") {
            let mut args = vec![self.parse_scalar_expr()?];
            if self.eat(&Tok::From) {
                args.push(self.parse_scalar_expr()?);
                if self.peek_word("FOR") {
                    self.next();
                    args.push(self.parse_scalar_expr()?);
                }
            } else {
                while self.eat(&Tok::Comma) {
                    args.push(self.parse_scalar_expr()?);
                }
            }
            self.expect(&Tok::RParen, ")")?;
            return Ok(ScalarExpr::Func { name, args });
        }
        let name = if name.eq_ignore_ascii_case("trim") {
            "btrim".into()
        } else {
            name
        };
        let args = self.scalar_list(&Tok::RParen)?;
        Ok(ScalarExpr::Func { name, args })
    }

    /// Comma-separated expressions up to and including `close`.
    fn scalar_list(&mut self, close: &Tok) -> Result<Vec<ScalarExpr>, ParseError> {
        let mut items = Vec::new();
        if self.eat(close) {
            return Ok(items);
        }
        loop {
            items.push(self.parse_scalar_expr()?);
            if self.eat(&Tok::Comma) {
                continue;
            }
            self.expect(close, "closing bracket")?;
            return Ok(items);
        }
    }

    fn scalar_case(&mut self) -> Result<ScalarExpr, ParseError> {
        self.next(); // CASE
        let operand = if self.peek_word("WHEN") {
            None
        } else {
            Some(Box::new(self.parse_scalar_expr()?))
        };
        let mut whens = Vec::new();
        while self.peek_word("WHEN") {
            self.next();
            let when = self.parse_scalar_expr()?;
            self.expect_word("THEN")?;
            let then = self.parse_scalar_expr()?;
            whens.push((when, then));
        }
        if whens.is_empty() {
            return Err(ParseError::Unexpected {
                expected: "WHEN",
                found: format!("{:?}", self.peek()),
            });
        }
        let otherwise = if self.peek_word("ELSE") {
            self.next();
            Some(Box::new(self.parse_scalar_expr()?))
        } else {
            None
        };
        self.expect_word("END")?;
        Ok(ScalarExpr::Case {
            operand,
            whens,
            otherwise,
        })
    }

    /// `ARRAY[a, b]` or `ARRAY(SELECT ...)`.
    fn scalar_array(&mut self) -> Result<ScalarExpr, ParseError> {
        self.next(); // ARRAY
        match self.peek() {
            Some(Tok::LBracket) => {
                self.next();
                Ok(ScalarExpr::Array(self.scalar_list(&Tok::RBracket)?))
            }
            Some(Tok::LParen) => Ok(ScalarExpr::ArraySubquery(Box::new(
                self.parenthesised_select()?,
            ))),
            other => Err(ParseError::Unexpected {
                expected: "[ or ( after ARRAY",
                found: format!("{other:?}"),
            }),
        }
    }

    /// `CAST(expr AS type)`.
    fn scalar_cast_call(&mut self) -> Result<ScalarExpr, ParseError> {
        self.next(); // CAST
        self.expect(&Tok::LParen, "(")?;
        let expr = self.parse_scalar_expr()?;
        self.expect(&Tok::As, "AS")?;
        let ty = self.parse_type_name()?;
        self.expect(&Tok::RParen, ")")?;
        Ok(ScalarExpr::Cast {
            expr: Box::new(expr),
            ty,
        })
    }

    /// A type name: `[schema.]name` (two-word `double precision`, `timestamp
    /// with[out] time zone`, `character varying`), an optional `(n[, m])`
    /// modifier (accepted and recorded nowhere: PostgreSQL ignores it for casts
    /// to unbounded types, and the binder refuses the bounded ones it cannot
    /// honour), and an optional `[]`.
    pub(crate) fn parse_type_name(&mut self) -> Result<TypeName, ParseError> {
        let first = self.ident()?;
        let (schema, mut name) = if matches!(self.peek(), Some(Tok::Dot)) {
            self.next();
            (Some(first), self.ident()?)
        } else {
            (None, first)
        };
        name = name.to_ascii_lowercase();
        if name == "double" && self.peek_word("PRECISION") {
            self.next();
            name = "double precision".into();
        } else if name == "character" && self.peek_word("VARYING") {
            self.next();
            name = "varchar".into();
        } else if matches!(name.as_str(), "timestamp" | "time")
            && (self.peek_word("WITH") || self.peek_word("WITHOUT"))
        {
            let with = self.peek_word("WITH");
            self.next();
            self.expect_word("TIME")?;
            self.expect_word("ZONE")?;
            if with {
                name = format!("{name}tz");
            }
        }
        if matches!(self.peek(), Some(Tok::LParen)) {
            self.next();
            while !matches!(self.peek(), Some(Tok::RParen) | None) {
                self.next();
            }
            self.expect(&Tok::RParen, ")")?;
        }
        let array = if matches!(self.peek(), Some(Tok::LBracket)) {
            self.next();
            self.expect(&Tok::RBracket, "]")?;
            true
        } else {
            false
        };
        Ok(TypeName {
            schema,
            name,
            array,
        })
    }

    // -- small token helpers ------------------------------------------------------

    pub(crate) fn peek_word(&self, word: &str) -> bool {
        self.peek_word_at(0, word)
    }

    pub(crate) fn peek_word_at(&self, offset: usize, word: &str) -> bool {
        matches!(self.toks.get(self.pos + offset), Some(Tok::Ident(w)) if w.eq_ignore_ascii_case(word))
    }

    pub(crate) fn expect_word(&mut self, word: &'static str) -> Result<(), ParseError> {
        if self.peek_word(word) {
            self.next();
            Ok(())
        } else {
            Err(ParseError::Unexpected {
                expected: word,
                found: format!("{:?}", self.peek()),
            })
        }
    }

    pub(crate) fn eat(&mut self, tok: &Tok) -> bool {
        if self.peek() == Some(tok) {
            self.next();
            true
        } else {
            false
        }
    }

    fn peek_cmp_op(&self) -> Option<CmpOp> {
        match self.peek()? {
            Tok::Eq => Some(CmpOp::Eq),
            Tok::Ne => Some(CmpOp::Ne),
            Tok::Lt => Some(CmpOp::Lt),
            Tok::Le => Some(CmpOp::Le),
            Tok::Gt => Some(CmpOp::Gt),
            Tok::Ge => Some(CmpOp::Ge),
            _ => None,
        }
    }
}

/// `left <op> ANY (query)`: the subquery's single column as an array.
fn any_of_subquery(left: ScalarExpr, op: CmpOp, query: crate::ast::SelectStmt) -> ScalarExpr {
    ScalarExpr::Any {
        left: Box::new(left),
        op,
        right: Box::new(ScalarExpr::ArraySubquery(Box::new(query))),
    }
}

fn binary(op: BinOp, left: ScalarExpr, right: ScalarExpr) -> ScalarExpr {
    ScalarExpr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}

// -- lowering -----------------------------------------------------------------------

/// Lower a condition to the legacy [`Expr`] shapes where it fits; anything else is
/// [`Expr::Scalar`]. Moves the expression; nothing is copied.
pub(crate) fn lower_condition(expr: ScalarExpr) -> Expr {
    match expr {
        ScalarExpr::Binary {
            op: BinOp::And,
            left,
            right,
        } => Expr::And(
            Box::new(lower_condition(*left)),
            Box::new(lower_condition(*right)),
        ),
        ScalarExpr::Binary {
            op: BinOp::Or,
            left,
            right,
        } => Expr::Or(
            Box::new(lower_condition(*left)),
            Box::new(lower_condition(*right)),
        ),
        ScalarExpr::Unary {
            op: UnaryOp::Not,
            expr,
        } => Expr::Not(Box::new(lower_condition(*expr))),
        ScalarExpr::Binary {
            op: BinOp::Cmp(op),
            left,
            right,
        } => lower_compare(op, *left, *right),
        other => Expr::Scalar(Box::new(other)),
    }
}

fn lower_compare(op: CmpOp, left: ScalarExpr, right: ScalarExpr) -> Expr {
    let operand = match left {
        ScalarExpr::Column(col) => Ok(Operand::Column(col)),
        ScalarExpr::Aggregate { func, arg } => Ok(Operand::Aggregate { func, arg }),
        other => Err(other),
    };
    match (operand, legacy_term(right)) {
        (Ok(left), Ok(value)) => Expr::Compare { left, op, value },
        (left, right) => {
            let left = match left {
                Ok(Operand::Column(col)) => ScalarExpr::Column(col),
                Ok(Operand::Aggregate { func, arg }) => ScalarExpr::Aggregate { func, arg },
                Err(expr) => expr,
            };
            let right = match right {
                Ok(term) => term_to_scalar(term),
                Err(expr) => expr,
            };
            Expr::Scalar(Box::new(binary(BinOp::Cmp(op), left, right)))
        }
    }
}

/// A right-hand side the legacy [`Term`] can carry: a literal, a `$n`, or a
/// chain of `::regclass` casts of those. Gives the expression back otherwise.
fn legacy_term(expr: ScalarExpr) -> Result<Term, ScalarExpr> {
    match expr {
        ScalarExpr::Literal(v) => Ok(Term::Literal(v)),
        ScalarExpr::Param(n) => Ok(Term::Param(n)),
        ScalarExpr::Cast { expr, ty } if is_regclass(&ty) => match legacy_term(*expr) {
            Ok(term) => Ok(Term::Cast {
                value: Box::new(term),
                ty: CastTarget::Regclass,
            }),
            Err(inner) => Err(ScalarExpr::Cast {
                expr: Box::new(inner),
                ty,
            }),
        },
        other => Err(other),
    }
}

/// The inverse of [`legacy_term`]: rebuilds the expression a term was lowered from,
/// for a comparison whose other side did not fit the legacy shape.
fn term_to_scalar(term: Term) -> ScalarExpr {
    match term {
        Term::Literal(v) => ScalarExpr::Literal(v),
        Term::Param(n) => ScalarExpr::Param(n),
        Term::Cast { value, ty } => ScalarExpr::Cast {
            expr: Box::new(term_to_scalar(*value)),
            ty: TypeName {
                schema: None,
                name: ty.name().to_string(),
                array: false,
            },
        },
    }
}

fn is_regclass(ty: &TypeName) -> bool {
    !ty.array
        && ty.name == "regclass"
        && ty
            .schema
            .as_deref()
            .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog"))
}
