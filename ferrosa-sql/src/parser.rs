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

//! Hand-written lexer + recursive-descent parser for the M1 SQL subset.

use std::fmt;

use crate::ast::{
    AggArg, ArithOp, BinOp, CastTarget, ColumnRef, ConflictAction, Cte, DeleteStmt, Expr,
    InsertStmt, IsolationLevel, Join, JoinClause, JoinKind, OnConflict, Operand, OrderItem,
    Projection, Returning, RowSource, ScalarExpr, ScalarItem, ScalarValue, SelectItem, SelectStmt,
    SetExpr, Statement, TableRef, Term, TypeName, UnsupportedClause, UpdateStmt,
};
use crate::exec::{AggFunc, CmpOp, SortDir};
use crate::types::Value;
use ferrosa_common::temporal::{
    self,
    parse::{formats, SQL_TIMESTAMP},
};

#[path = "parser_ddl.rs"]
mod ddl;
#[path = "parser_ddl_ext.rs"]
mod ddl_ext;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// Found a token where something else was expected.
    Unexpected {
        expected: &'static str,
        found: String,
    },
    /// Ran out of input mid-statement.
    UnexpectedEnd,
    /// A lexing error (bad character, unterminated string).
    BadToken(String),
    /// A DDL clause outside the supported subset (D10), named.
    UnsupportedClause(UnsupportedClause),
    /// A column type name that is not in the PG type map.
    UnknownType(String),
    /// `CREATE TABLE` declares the same column twice.
    DuplicateColumn(String),
    /// An `ALTER TABLE` form outside the supported subset, described by the caller.
    UnsupportedAlter(String),
    /// A `COPY ... FROM STDIN` form or option outside the supported subset, described by the
    /// caller with the option/form named. COPY refusals are reported as COPY — never as an
    /// `ALTER TABLE` form, which is what [`ParseError::UnsupportedAlter`] means — so the two
    /// variants stay honest about what was refused. See `parser_ddl::parse_copy` /
    /// `parse_copy_options`.
    UnsupportedCopy(String),
    /// A `CREATE TABLE ... WITH (key = value)` storage parameter outside the
    /// accepted set, named. See `parser_ddl::ACCEPTED_STORAGE_PARAMETERS`.
    UnsupportedStorageParameter(String),
    /// A select-list expression form outside the supported subset, named. `||`
    /// is supported only in a no-`FROM` expression select; any other use is
    /// refused by name rather than mis-parsed.
    UnsupportedSelectExpr(&'static str),
    /// A `::type_name` cast to a target ferrosa does not implement, naming the
    /// type exactly as written (schema-qualified when so). A cast that were
    /// accepted and ignored would let a client's query return a wrong answer
    /// while looking like it worked, so an unknown target fails loud.
    UnsupportedCast(String),
    /// A `CAST(x AS t)` call, which ferrosa does not implement. Refused by name
    /// rather than mis-parsed as a column named `CAST`. (Use the `::` form.)
    UnsupportedCastExpr,
    /// An aggregate function the parser RECOGNISES but does not implement,
    /// named (I-MAPPABLE). ferrosa implements only the aggregates whose
    /// semantics map exactly onto a constant-space streaming accumulator
    /// (`count`, `sum`, `avg`, `min`, `max`); every other PostgreSQL aggregate
    /// is refused by name here rather than mis-parsed as a column or silently
    /// approximated with an accumulator that cannot be exact.
    UnsupportedAggregate(String),
    /// `CREATE TABLE` declares more than one primary key.
    MultiplePrimaryKeys,
    /// `CREATE TABLE` declares no primary key.
    MissingPrimaryKey,
    /// The primary key names a column the table does not define.
    UnknownPrimaryKeyColumn(String),
    /// A statement form outside the supported subset, named by the caller (`0A000`).
    Unsupported(String),
    /// An expression nests (parentheses, `NOT`) deeper than
    /// [`MAX_EXPR_DEPTH`]. The parser recurses per level, so without this
    /// bound a client-chosen depth overflows the parsing thread's stack and
    /// aborts the process.
    TooDeep,
    /// An `UPDATE`/`DELETE` form outside the supported subset, named.
    UnsupportedDml(&'static str),
}

/// Deepest expression nesting the parser accepts: far beyond any real
/// predicate, far below what a 2 MiB worker stack can recurse.
pub const MAX_EXPR_DEPTH: usize = 256;

/// Stack left before [`Parser::nested`] switches to a fresh segment.
const STACK_RED_ZONE: usize = 64 * 1024;
/// Size of each fresh stack segment.
const STACK_GROWTH: usize = 1024 * 1024;

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Unexpected { expected, found } => {
                write!(f, "expected {expected}, found `{found}`")
            }
            ParseError::UnexpectedEnd => write!(f, "unexpected end of statement"),
            ParseError::BadToken(t) => write!(f, "bad token: {t}"),
            ParseError::UnsupportedClause(c) => {
                write!(f, "{} is not supported in CREATE TABLE (D10)", c.name())
            }
            ParseError::UnknownType(t) => write!(f, "unknown column type `{t}`"),
            ParseError::DuplicateColumn(c) => write!(f, "column `{c}` is declared twice"),
            ParseError::UnsupportedAlter(form) => {
                write!(f, "ALTER TABLE form is not supported: {form}")
            }
            ParseError::UnsupportedCopy(detail) => {
                write!(f, "COPY is not supported: {detail}")
            }
            ParseError::UnsupportedStorageParameter(name) => {
                write!(f, "table storage parameter `{name}` is not supported")
            }
            ParseError::UnsupportedSelectExpr(form) => {
                write!(f, "{form} is not supported in a select list")
            }
            ParseError::UnsupportedCast(t) => {
                write!(f, "cast to type `{t}` is not supported")
            }
            ParseError::UnsupportedCastExpr => {
                write!(f, "CAST(x AS t) is not supported; use the `::` form")
            }
            ParseError::UnsupportedAggregate(name) => {
                write!(f, "aggregate function `{name}` is not supported")
            }
            ParseError::MultiplePrimaryKeys => write!(f, "multiple primary keys defined"),
            ParseError::MissingPrimaryKey => write!(f, "table has no PRIMARY KEY"),
            ParseError::UnknownPrimaryKeyColumn(c) => {
                write!(f, "primary key column `{c}` is not defined")
            }
            ParseError::Unsupported(form) => write!(f, "{form} is not supported"),
            ParseError::TooDeep => {
                write!(f, "expression nests deeper than {MAX_EXPR_DEPTH} levels")
            }
            ParseError::UnsupportedDml(form) => {
                write!(f, "{form} is not supported in UPDATE/DELETE")
            }
        }
    }
}

impl std::error::Error for ParseError {}

/// Parse a single `SELECT` statement of the M1 subset.
pub fn parse(sql: &str) -> Result<SelectStmt, ParseError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let toks = lex(trimmed)?;
    let mut p = Parser::new(toks);
    let stmt = p.parse_select_stmt()?;
    p.expect_end()?;
    Ok(stmt)
}

/// Parse one scalar expression, alone (a column DEFAULT's recorded text).
pub(crate) fn parse_scalar_expression(sql: &str) -> Result<crate::ast::ScalarExpr, ParseError> {
    let toks = lex(sql.trim())?;
    let mut p = Parser::new(toks);
    let expr = p.parse_top_scalar_expr()?;
    p.expect_end()?;
    Ok(expr)
}

/// Parse a top-level statement off the Postgres wire: a table `SELECT`, a
/// no-`FROM` expression `SELECT` (`SELECT 1`, `SELECT version()`), transaction
/// control (`BEGIN`/`COMMIT`/`ROLLBACK`), or a session statement (`SET`/`RESET`/`SHOW`).
///
/// Transaction-control and session statements are recognized here so the
/// front-end can give them real semantics — they are not silently accepted.
pub fn parse_statement(sql: &str) -> Result<Statement, ParseError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let toks = lex_statement(trimmed)?;
    if let Some(call) = crate::parser_advisory::match_advisory(&toks) {
        return Ok(call);
    }
    let mut p = Parser::new(toks);
    match p.peek() {
        Some(Tok::LParen) => Ok(Statement::Select(Box::new(parse(trimmed)?))),
        Some(Tok::Select) => {
            if p.is_expr_select() {
                // The scalar path first: it owns the session functions (`version()`,
                // `current_setting(..)`) the front end evaluates. Anything it cannot
                // read is a general expression select over one empty row.
                let start = p.pos;
                let scalar = p.parse_scalar_select().and_then(|items| {
                    p.expect_end()?;
                    Ok(items)
                });
                if scalar.is_err() {
                    p.pos = start;
                    if let Ok(stmt) = parse(trimmed) {
                        return Ok(Statement::Select(Box::new(stmt)));
                    }
                }
                let items = scalar?;
                Ok(Statement::SelectExprs(items))
            } else {
                // Table query: reuse the full SELECT grammar on the same SQL.
                Ok(Statement::Select(Box::new(parse(trimmed)?)))
            }
        }
        Some(Tok::Ident(w)) => match w.to_ascii_uppercase().as_str() {
            "WITH" => p.parse_with_statement(),
            // Transaction control: `BEGIN` / `START TRANSACTION` preserve an
            // explicit isolation level for the session layer.
            "BEGIN" | "START" => p.parse_begin(),
            "COMMIT" | "END" => Ok(Statement::Commit),
            "ROLLBACK" | "ABORT" => Ok(Statement::Rollback),
            "SET" => p.parse_set(),
            "SHOW" => {
                p.next();
                let name = p.ident()?;
                p.expect_end()?;
                Ok(Statement::Show { name })
            }
            "RESET" => p.parse_reset(),
            "DEALLOCATE" => p.parse_deallocate(),
            "INSERT" => p.parse_insert(),
            "UPDATE" => p.parse_update_statement(Vec::new()),
            "DELETE" => p.parse_delete_statement(Vec::new()),
            "CREATE" => p.parse_create_any(),
            "COPY" => p.parse_copy(),
            "ALTER" => p.parse_alter_any(),
            "DROP" => p.parse_drop_any(),
            "TRUNCATE" => p.parse_truncate(),
            "VACUUM" => p.parse_vacuum(),
            "ANALYZE" | "ANALYSE" => p.parse_analyze(),
            "LOCK" => p.parse_lock(),
            "COMMENT" => p.parse_comment(),
            other => Err(ParseError::Unexpected {
                expected: "a statement",
                found: other.to_string(),
            }),
        },
        Some(t) => Err(ParseError::Unexpected {
            expected: "a statement",
            found: format!("{t:?}"),
        }),
        None => Err(ParseError::UnexpectedEnd),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Tok {
    Select,
    From,
    Join,
    Inner,
    On,
    Where,
    As,
    Group,
    Having,
    Order,
    Asc,
    Desc,
    Limit,
    Offset,
    And,
    Or,
    Not,
    Distinct,
    Ident(String),
    /// A `"double quoted"` identifier: never a keyword, case preserved.
    QuotedIdent(String),
    /// A character the lexer has no token for; produced only by the lenient
    /// `CREATE` lexing pass (see `lex_statement`).
    Other(char),
    Int(i64),
    Float(f64),
    Str(String),
    /// A `$N` parameter placeholder, carrying the 1-based index `N`.
    Param(usize),
    Star,
    Comma,
    Dot,
    LParen,
    RParen,
    /// The `||` string-concatenation operator (one token, not two pipes).
    Concat,
    VectorDistance(char),
    /// `->`: jsonb member or element.
    Arrow,
    /// `->>`: jsonb member or element as text.
    ArrowText,
    /// `?`: jsonb top-level key exists.
    Question,
    Contains,
    /// The `::` cast operator (one token, not two colons).
    Cast,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    /// The `+` arithmetic operator (only meaningful in a DML `SET` expression).
    Plus,
    /// The `-` arithmetic operator. A leading `-` immediately before a digit is
    /// part of a NUMERIC LITERAL (see the lexer), never this token.
    Minus,
    /// `/` division.
    Slash,
    /// `%` modulo.
    Percent,
    /// `[` opening an `ARRAY[...]` constructor.
    LBracket,
    /// `]` closing an `ARRAY[...]` constructor.
    RBracket,
}

/// Lex a top-level statement. A `CREATE` statement is lexed leniently on a
/// second attempt: an expression operator (`DEFAULT 1 + 1`) is not a token
/// this lexer knows, and failing on it would hide the clause the parser refuses
/// by name (D10). The lenient tokens (`Tok::Other`) never parse as anything, so
/// they can only surface as a named refusal or an `Unexpected` error.
fn lex_statement(sql: &str) -> Result<Vec<Tok>, ParseError> {
    match lex_mode(sql, false) {
        // `trim`, not `trim_start`: trailing space cannot change a prefix test.
        Err(first) if sql.trim().to_ascii_uppercase().starts_with("CREATE") => {
            lex_mode(sql, true).map_err(|_| first)
        }
        result => result,
    }
}

fn lex(sql: &str) -> Result<Vec<Tok>, ParseError> {
    lex_mode(sql, false)
}

fn lex_mode(sql: &str, lenient: bool) -> Result<Vec<Tok>, ParseError> {
    let chars: Vec<char> = sql.chars().collect();
    let mut toks = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match c {
            c if c.is_whitespace() => i += 1,
            '*' => {
                toks.push(Tok::Star);
                i += 1;
            }
            ',' => {
                toks.push(Tok::Comma);
                i += 1;
            }
            '.' if !chars.get(i + 1).is_some_and(char::is_ascii_digit) => {
                toks.push(Tok::Dot);
                i += 1;
            }
            '(' => {
                toks.push(Tok::LParen);
                i += 1;
            }
            ')' => {
                toks.push(Tok::RParen);
                i += 1;
            }
            '|' if chars.get(i + 1) == Some(&'|') => {
                // `||`: the string-concatenation operator, one token. A lone `|`
                // falls through to the `other` arm below and stays a loud
                // `bad token: |` — never silently accepted.
                toks.push(Tok::Concat);
                i += 2;
            }
            ':' if chars.get(i + 1) == Some(&':') => {
                // `::`: the cast operator, one token. A lone `:` falls through to
                // the `other` arm below and stays a loud `bad token: :` — never
                // silently accepted.
                toks.push(Tok::Cast);
                i += 2;
            }
            '=' => {
                toks.push(Tok::Eq);
                i += 1;
            }
            '<' if matches!(chars.get(i + 1), Some('-' | '=' | '#'))
                && chars.get(i + 2) == Some(&'>') =>
            {
                toks.push(Tok::VectorDistance(chars[i + 1]));
                i += 3;
            }
            '<' => {
                if chars.get(i + 1) == Some(&'=') {
                    toks.push(Tok::Le);
                    i += 2;
                } else if chars.get(i + 1) == Some(&'>') {
                    toks.push(Tok::Ne);
                    i += 2;
                } else {
                    toks.push(Tok::Lt);
                    i += 1;
                }
            }
            '>' => {
                if chars.get(i + 1) == Some(&'=') {
                    toks.push(Tok::Ge);
                    i += 2;
                } else {
                    toks.push(Tok::Gt);
                    i += 1;
                }
            }
            '!' if chars.get(i + 1) == Some(&'=') => {
                toks.push(Tok::Ne);
                i += 2;
            }
            '$' if chars.get(i + 1).is_some_and(|d| d.is_ascii_digit()) => {
                // A `$N` bound-parameter placeholder: `$` followed by one or
                // more digits, yielding the 1-based parameter index N.
                i += 1; // consume '$'
                let start = i;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                let digits: String = chars[start..i].iter().collect();
                let n = digits
                    .parse::<usize>()
                    .map_err(|_| ParseError::BadToken(format!("${digits}")))?;
                toks.push(Tok::Param(n));
            }
            '"' => {
                let (name, next) = lex_quoted_ident(&chars, i)?;
                toks.push(Tok::QuotedIdent(name));
                i = next;
            }
            '\'' => {
                let mut s = String::new();
                i += 1;
                loop {
                    match chars.get(i) {
                        None => return Err(ParseError::BadToken("unterminated string".into())),
                        Some('\'') if chars.get(i + 1) == Some(&'\'') => {
                            s.push('\''); // doubled quote escape
                            i += 2;
                        }
                        Some('\'') => {
                            i += 1;
                            break;
                        }
                        Some(&ch) => {
                            s.push(ch);
                            i += 1;
                        }
                    }
                }
                toks.push(Tok::Str(s));
            }
            '-' if chars.get(i + 1) == Some(&'-') => {
                while i < chars.len() && !matches!(chars[i], '\r' | '\n') {
                    i += 1;
                }
            }
            c if c.is_ascii_digit()
                || c == '.'
                || (c == '-' && chars.get(i + 1).is_some_and(|d| d.is_ascii_digit())) =>
            {
                let start = i;
                if chars[i] == '-' {
                    i += 1;
                }
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                // A single '.' makes this a float literal (e.g. `1.5`, `10.`,
                // `-0.25`). Consume the dot and any trailing fractional digits.
                let mut is_float = i < chars.len() && chars[i] == '.';
                if is_float {
                    i += 1;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                if matches!(chars.get(i), Some('e' | 'E')) {
                    is_float = true;
                    i += 1;
                    if matches!(chars.get(i), Some('+' | '-')) {
                        i += 1;
                    }
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                let text: String = chars[start..i].iter().collect();
                if is_float {
                    let f = text
                        .parse::<f64>()
                        .map_err(|_| ParseError::BadToken(text))?;
                    toks.push(Tok::Float(f));
                } else {
                    let n = text
                        .parse::<i64>()
                        .map_err(|_| ParseError::BadToken(text))?;
                    toks.push(Tok::Int(n));
                }
            }
            // Arithmetic operators for a DML `SET` value. `+` and `-` are lexed
            // here; `*` is already `Tok::Star` (above). The `-` arm is placed
            // AFTER the numeric-literal arm so `-123` stays ONE `Int`/`Float`
            // token — a leading minus binds to a number, never to a subtraction.
            '+' => {
                toks.push(Tok::Plus);
                i += 1;
            }
            // `->` / `->>` before the lone minus. (`-1` never reaches here: the
            // numeric arm above takes a minus followed by a digit.)
            '-' if chars.get(i + 1) == Some(&'>') => {
                if chars.get(i + 2) == Some(&'>') {
                    toks.push(Tok::ArrowText);
                    i += 3;
                } else {
                    toks.push(Tok::Arrow);
                    i += 2;
                }
            }
            '-' => {
                toks.push(Tok::Minus);
                i += 1;
            }
            '@' if chars.get(i + 1) == Some(&'>') => {
                toks.push(Tok::Contains);
                i += 2;
            }
            '?' => {
                toks.push(Tok::Question);
                i += 1;
            }
            // General scalar expressions (`parser_scalar`): division, modulo and
            // `ARRAY[...]` constructor brackets.
            '/' => {
                toks.push(Tok::Slash);
                i += 1;
            }
            '%' => {
                toks.push(Tok::Percent);
                i += 1;
            }
            '[' => {
                toks.push(Tok::LBracket);
                i += 1;
            }
            ']' => {
                toks.push(Tok::RBracket);
                i += 1;
            }
            c if c.is_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                toks.push(match word.to_ascii_uppercase().as_str() {
                    "SELECT" => Tok::Select,
                    "FROM" => Tok::From,
                    "JOIN" => Tok::Join,
                    "INNER" => Tok::Inner,
                    "ON" => Tok::On,
                    "WHERE" => Tok::Where,
                    "AS" => Tok::As,
                    "GROUP" => Tok::Group,
                    "HAVING" => Tok::Having,
                    "ORDER" => Tok::Order,
                    "ASC" => Tok::Asc,
                    "DESC" => Tok::Desc,
                    "LIMIT" => Tok::Limit,
                    "OFFSET" => Tok::Offset,
                    "AND" => Tok::And,
                    "OR" => Tok::Or,
                    "NOT" => Tok::Not,
                    "DISTINCT" => Tok::Distinct,
                    _ => Tok::Ident(word),
                });
            }
            other if lenient => {
                toks.push(Tok::Other(other));
                i += 1;
            }
            other => return Err(ParseError::BadToken(other.to_string())),
        }
    }
    Ok(toks)
}

/// Lex a `"quoted identifier"` starting at the opening quote `start`; `""` is
/// an escaped quote. Returns the name and the index after the closing quote.
fn lex_quoted_ident(chars: &[char], start: usize) -> Result<(String, usize), ParseError> {
    let mut name = String::new();
    let mut i = start + 1;
    loop {
        match chars.get(i) {
            None => {
                return Err(ParseError::BadToken(
                    "unterminated quoted identifier".into(),
                ))
            }
            Some('"') if chars.get(i + 1) == Some(&'"') => {
                name.push('"');
                i += 2;
            }
            Some('"') if name.is_empty() => {
                return Err(ParseError::BadToken("zero-length quoted identifier".into()))
            }
            Some('"') => return Ok((name, i + 1)),
            Some(&ch) => {
                name.push(ch);
                i += 1;
            }
        }
    }
}

/// PostgreSQL aggregate function names the parser RECOGNISES but does not
/// implement (I-MAPPABLE). ferrosa implements only the aggregates whose
/// semantics map exactly onto a constant-space streaming accumulator:
/// `count`, `sum`, `avg`, `min`, `max`. Everything here is refused BY NAME
/// (`0A000`), because the alternative — parsing it as an ordinary column or
/// approximating it — would return a wrong or unbounded-memory answer for a
/// query PostgreSQL answers exactly.
///
/// The list covers two kinds of refusal, and both are correct:
///   * INHERENTLY ACCUMULATING (`array_agg`, `json_agg`, …):
///     these collect every value into one result, so a constant-space
///     accumulator for them is impossible by definition.
///   * NOT MAPPED YET (`stddev`, `variance`, `percentile_*`, …):
///     mappable in principle but not implemented; refusing is honest, whereas
///     a silently-wrong implementation is not.
const UNSUPPORTED_AGGREGATES: &[&str] = &[
    // Inherently accumulating (unbounded result).
    // These three have dedicated projection syntax. Other uses are refused.
    "STRING_AGG",
    "ARRAY_AGG",
    "JSON_AGG",
    "JSONB_AGG",
    "JSON_OBJECT_AGG",
    "JSONB_OBJECT_AGG",
    "XMLAGG",
    // Ordering-sensitive (need the whole ordered input, not a running fold).
    "MODE",
    "PERCENTILE_CONT",
    "PERCENTILE_DISC",
    // Statistical / distinct-accumulating: not mapped yet.
    "STDDEV",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "VARIANCE",
    "VAR_POP",
    "VAR_SAMP",
    "CORR",
    "COVAR_POP",
    "COVAR_SAMP",
    "REGR_SLOPE",
    "REGR_INTERCEPT",
    "REGR_COUNT",
    "REGR_R2",
    // Boolean / bitwise folds: not mapped yet.
    "BOOL_AND",
    "BOOL_OR",
    "EVERY",
    "BIT_AND",
    "BIT_OR",
    "BIT_XOR",
    // Other built-ins with no exact constant-space mapping here.
    "ANY_VALUE",
    "GROUPING",
    "RANGE_AGG",
    "RANGE_INTERSECT_AGG",
    // Window-style / ordered-set names, refused rather than mis-parsed.
    "RANK",
    "DENSE_RANK",
    "ROW_NUMBER",
    "NTILE",
    "LAG",
    "LEAD",
    "FIRST_VALUE",
    "LAST_VALUE",
    "NTH_VALUE",
];

/// Whether an identifier names an aggregate function the parser recognises —
/// implemented OR refused-by-name. Used to decide whether `FUNC(` is an
/// aggregate call rather than a column reference followed by a stray `(`.
/// Words that end a select item or table reference rather than naming it, so a
/// bare alias is never taken from them (`FROM t LEFT JOIN u`, `... FOR UPDATE`).
fn is_reserved_after_item(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "LEFT"
            | "RIGHT"
            | "FULL"
            | "OUTER"
            | "CROSS"
            | "NATURAL"
            | "USING"
            | "FOR"
            | "FILTER"
            | "UNION"
            | "EXCEPT"
            | "INTERSECT"
            | "RETURNING"
            | "WINDOW"
            | "FETCH"
            | "SET"
    )
}

pub(crate) fn is_aggregate_name(word: &str) -> bool {
    let up = word.to_ascii_uppercase();
    matches!(up.as_str(), "COUNT" | "SUM" | "MIN" | "MAX" | "AVG")
        || UNSUPPORTED_AGGREGATES.contains(&up.as_str())
}

/// Map an aggregate identifier to its [`AggFunc`]; `None` for a recognised but
/// unimplemented aggregate (the caller refuses it by name).
pub(crate) fn aggregate_func(word: &str) -> Option<AggFunc> {
    match word.to_ascii_uppercase().as_str() {
        "COUNT" => Some(AggFunc::Count),
        "SUM" => Some(AggFunc::Sum),
        "MIN" => Some(AggFunc::Min),
        "MAX" => Some(AggFunc::Max),
        "AVG" => Some(AggFunc::Avg),
        _ => None,
    }
}

pub(crate) struct Parser {
    pub(crate) toks: Vec<Tok>,
    pub(crate) pos: usize,
    /// Current expression nesting (see [`ParseError::TooDeep`]).
    pub(crate) depth: usize,
}

impl Parser {
    fn new(toks: Vec<Tok>) -> Self {
        Self {
            toks,
            pos: 0,
            depth: 0,
        }
    }

    /// Run `f` one nesting level deeper, refusing past [`MAX_EXPR_DEPTH`].
    pub(crate) fn nested<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, ParseError>,
    ) -> Result<T, ParseError> {
        if self.depth >= MAX_EXPR_DEPTH {
            return Err(ParseError::TooDeep);
        }
        self.depth += 1;
        // The depth limit bounds the recursion; growing the stack on demand keeps
        // a debug build's large frames from overflowing a 2 MiB worker stack
        // before the limit is reached.
        let out = stacker::maybe_grow(STACK_RED_ZONE, STACK_GROWTH, || f(self));
        self.depth -= 1;
        out
    }

    /// Count one more link of a left-deep operator chain (`a + b + c`, `x AND y
    /// AND z`) against [`MAX_EXPR_DEPTH`]. A chain builds a tree as deep as it is
    /// long without recursing here, and every later walk of that tree (lowering,
    /// planning, evaluation, drop) does recurse, so its length is bounded too.
    pub(crate) fn deepen(&mut self) -> Result<(), ParseError> {
        if self.depth >= MAX_EXPR_DEPTH {
            return Err(ParseError::TooDeep);
        }
        self.depth += 1;
        Ok(())
    }

    pub(crate) fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    pub(crate) fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.pos).cloned();
        if t.is_some() {
            self.pos += 1;
        }
        t
    }

    pub(crate) fn expect(&mut self, want: &Tok, name: &'static str) -> Result<(), ParseError> {
        match self.next() {
            Some(ref t) if t == want => Ok(()),
            Some(t) => Err(ParseError::Unexpected {
                expected: name,
                found: format!("{t:?}"),
            }),
            None => Err(ParseError::UnexpectedEnd),
        }
    }

    pub(crate) fn ident(&mut self) -> Result<String, ParseError> {
        match self.next() {
            Some(Tok::Ident(mut s)) => {
                s.make_ascii_lowercase();
                Ok(s)
            }
            Some(Tok::QuotedIdent(s)) => Ok(s),
            Some(t) => Err(ParseError::Unexpected {
                expected: "identifier",
                found: format!("{t:?}"),
            }),
            None => Err(ParseError::UnexpectedEnd),
        }
    }

    /// Parse a full table `SELECT` (`SELECT ... FROM ...`) starting at the
    /// `SELECT` token, stopping after its last clause. Does NOT require the
    /// statement to end there: a scalar subquery's inner select is followed by
    /// the `)` that closes it and possibly a `||`. The public [`parse`] adds the
    /// end-of-statement check for a top-level statement.
    pub(crate) fn parse_select_stmt(&mut self) -> Result<SelectStmt, ParseError> {
        let depth = self.depth;
        let mut query = self.parse_set_branch()?;
        while self.peek_word("UNION") || self.peek_word("EXCEPT") {
            self.deepen()?;
            let union = self.peek_word("UNION");
            self.next();
            let op = if self.peek_word("ALL") {
                self.next();
                if !union {
                    return Err(ParseError::Unsupported("EXCEPT ALL".into()));
                }
                crate::ast::SetOperation::UnionAll
            } else {
                self.eat(&Tok::Distinct);
                if union {
                    crate::ast::SetOperation::Union
                } else {
                    crate::ast::SetOperation::Except
                }
            };
            let rhs = self.parse_set_branch()?;
            query = self.combine_set(query, rhs, op)?;
        }
        self.depth = depth;
        Ok(query)
    }

    fn parse_set_branch(&mut self) -> Result<SelectStmt, ParseError> {
        let mut query = self.parse_set_operand()?;
        while self.peek_word("INTERSECT") {
            self.deepen()?;
            self.next();
            self.eat(&Tok::Distinct);
            let rhs = self.parse_set_operand()?;
            query = self.combine_set(query, rhs, crate::ast::SetOperation::Intersect)?;
        }
        Ok(query)
    }

    fn parse_set_operand(&mut self) -> Result<SelectStmt, ParseError> {
        if matches!(self.peek(), Some(Tok::LParen)) {
            self.parenthesised_select()
        } else {
            self.parse_select_core()
        }
    }

    fn combine_set(
        &self,
        lhs: SelectStmt,
        mut rhs: SelectStmt,
        op: crate::ast::SetOperation,
    ) -> Result<SelectStmt, ParseError> {
        if lhs.lock.is_some()
            || rhs.lock.is_some()
            || !lhs.order_by.is_empty()
            || lhs.limit.is_some()
            || lhs.offset.is_some()
            || lhs.limit_param.is_some()
            || lhs.offset_param.is_some()
        {
            return Err(ParseError::Unsupported(
                "set operand with locking or local ordering/limit".into(),
            ));
        }
        let left = format!("\0left{}", self.pos);
        let right = format!("\0right{}", self.pos);
        Ok(SelectStmt {
            order_by: std::mem::take(&mut rhs.order_by),
            limit: rhs.limit.take(),
            offset: rhs.offset.take(),
            limit_param: rhs.limit_param.take(),
            offset_param: rhs.offset_param.take(),
            ctes: vec![
                Cte {
                    name: left.clone(),
                    query: Box::new(lhs),
                },
                Cte {
                    name: right.clone(),
                    query: Box::new(rhs),
                },
            ],
            projection: Projection::Star,
            from: TableRef {
                column_aliases: Box::default(),
                schema: None,
                table: "\0set".into(),
                alias: None,
                rows: Some(Box::new(RowSource::Set { left, right, op })),
            },
            distinct: false,
            join: None,
            joins: vec![],
            filter: None,
            group_by: vec![],
            having: None,
            lock: None,
        })
    }

    fn parse_select_core(&mut self) -> Result<SelectStmt, ParseError> {
        self.expect(&Tok::Select, "SELECT")?;
        let distinct = if matches!(self.peek(), Some(Tok::Distinct)) {
            self.next();
            true
        } else {
            false
        };
        if !distinct && self.peek_word("ALL") {
            self.next();
        }
        // A lone qualified wildcard over one source is a regular star.
        let star_table = match self.toks.get(self.pos..) {
            Some([Tok::Ident(_) | Tok::QuotedIdent(_), Tok::Dot, Tok::Star, Tok::From, ..]) => {
                let name = self.ident()?;
                self.next();
                Some(name)
            }
            _ => None,
        };
        let mut projection = self.parse_projection()?;
        // A single global aggregate can filter its input stream directly.
        let mut aggregate_filter = None;
        if self.peek_word("FILTER") {
            let Projection::Items(items) = &mut projection else {
                return Err(ParseError::Unsupported("FILTER on star".into()));
            };
            let [SelectItem::Aggregate {
                alias: alias @ None,
                ..
            }] = items.as_mut_slice()
            else {
                return Err(ParseError::Unsupported(
                    "FILTER requires a sole aggregate".into(),
                ));
            };
            self.next();
            self.expect(&Tok::LParen, "(")?;
            self.expect(&Tok::Where, "WHERE")?;
            aggregate_filter = Some(self.parse_condition()?);
            self.expect(&Tok::RParen, ")")?;
            *alias = self.parse_optional_alias()?;
        }
        let mut ctes = Vec::new();
        // No FROM: the general planner evaluates the items over one empty row.
        let (mut from, join, joins) = if matches!(self.peek(), Some(Tok::From)) {
            self.next();
            let from = if matches!(self.peek(), Some(Tok::LParen))
                && matches!(self.toks.get(self.pos + 1), Some(Tok::Select))
            {
                // Reuse the non-correlated CTE executor without shadowing a real table.
                let query = Box::new(self.parenthesised_select()?);
                let alias =
                    self.parse_optional_alias()?
                        .ok_or(ParseError::UnsupportedSelectExpr(
                            "derived table without alias",
                        ))?;
                let table = format!("\0derived{}", self.pos);
                ctes.push(Cte {
                    name: table.clone(),
                    query,
                });
                TableRef {
                    column_aliases: Box::default(),
                    schema: None,
                    table,
                    alias: Some(alias),
                    rows: None,
                }
            } else {
                self.parse_from_item()?
            };
            let (join, joins) = self.parse_joins(&from, &projection)?;
            (from, join, joins)
        } else {
            (TableRef::no_relation(), None, Vec::new())
        };
        if let Some(name) = star_table {
            if name != from.binding_name() || join.is_some() || !joins.is_empty() {
                return Err(ParseError::Unsupported(
                    "wildcard outside a single matching source".into(),
                ));
            }
        }
        let filter = if matches!(self.peek(), Some(Tok::Where)) {
            self.next();
            Some(self.parse_condition()?)
        } else {
            None
        };
        let group_by = if matches!(self.peek(), Some(Tok::Group)) {
            self.next();
            self.expect_word("BY")?;
            self.parse_column_list()?
        } else {
            Vec::new()
        };
        let having = if matches!(self.peek(), Some(Tok::Having)) {
            self.next();
            Some(self.parse_expr()?)
        } else {
            None
        };
        let filter = if let Some(predicate) = aggregate_filter {
            if !group_by.is_empty() || having.is_some() {
                return Err(ParseError::Unsupported("grouped FILTER".into()));
            }
            Some(match filter {
                Some(f) => Expr::And(Box::new(f), Box::new(predicate)),
                None => predicate,
            })
        } else {
            filter
        };
        // A lone set-returning projection over the implicit singleton is a FROM source.
        if from.is_no_relation() && filter.is_none() && group_by.is_empty() && having.is_none() {
            if let Projection::Items(items) = &mut projection {
                if let [SelectItem::Expr {
                    expr: ScalarExpr::Func { name, args },
                    alias,
                }] = items.as_mut_slice()
                {
                    if name.eq_ignore_ascii_case("unnest") && args.len() == 1 {
                        let column = alias.take().unwrap_or_else(|| "unnest".into());
                        from = TableRef {
                            column_aliases: Box::default(),
                            schema: None,
                            table: "unnest".into(),
                            alias: None,
                            rows: Some(Box::new(RowSource::Unnest {
                                args: std::mem::take(args),
                                ordinality: false,
                                columns: vec![column],
                            })),
                        };
                        projection = Projection::Star;
                    }
                }
            }
        }
        let order_by = if matches!(self.peek(), Some(Tok::Order)) {
            self.next();
            self.expect_word("BY")?;
            self.parse_order_by()?
        } else {
            Vec::new()
        };
        // LIMIT and OFFSET in either order, both optional.
        // Each may be a literal count, a `$n` parameter, or (LIMIT) `ALL`.
        let (mut limit, mut limit_param, mut seen_limit) = (None, None, false);
        let (mut offset, mut offset_param, mut seen_offset) = (None, None, false);
        let mut lock = None;
        loop {
            match self.peek() {
                Some(Tok::Ident(w)) if lock.is_none() && w.eq_ignore_ascii_case("FOR") => {
                    lock = Some(self.parse_row_lock()?);
                }
                Some(Tok::Limit) if !seen_limit => {
                    self.next();
                    seen_limit = true;
                    if self.peek_word("ALL") {
                        self.next();
                    } else if let Some(Tok::Param(n)) = self.peek() {
                        limit_param = Some(*n);
                        self.next();
                    } else {
                        limit = Some(self.parse_u64()?);
                    }
                }
                Some(Tok::Offset) if !seen_offset => {
                    self.next();
                    seen_offset = true;
                    if let Some(Tok::Param(n)) = self.peek() {
                        offset_param = Some(*n);
                        self.next();
                    } else {
                        offset = Some(self.parse_u64()?);
                    }
                }
                _ => break,
            }
        }
        Ok(SelectStmt {
            ctes,
            distinct,
            projection,
            from,
            join,
            joins,
            filter,
            group_by,
            having,
            order_by,
            limit,
            offset,
            limit_param,
            offset_param,
            lock,
        })
    }

    fn parse_projection(&mut self) -> Result<Projection, ParseError> {
        // A single bare `*` is `SELECT *`.
        if matches!(self.peek(), Some(Tok::Star))
            && matches!(self.toks.get(self.pos + 1), Some(Tok::From))
        {
            self.next();
            return Ok(Projection::Star);
        }
        let mut items = vec![self.parse_select_item()?];
        while matches!(self.peek(), Some(Tok::Comma)) {
            self.next();
            items.push(self.parse_select_item()?);
        }
        Ok(Projection::Items(items))
    }

    /// After a leading `SELECT`, decide whether this is a no-`FROM` expression
    /// select (`SELECT 1`, `SELECT version()`, `SELECT $1`, `SELECT TRUE`) vs a
    /// table select. `self.pos` is at the `SELECT` token.
    fn is_expr_select(&self) -> bool {
        // A `FROM` outside any parentheses makes it a table query, whatever its
        // select list starts with (`SELECT coalesce(n, 0) FROM t`).
        if self.has_top_level_from() {
            return false;
        }
        match self.toks.get(self.pos + 1) {
            Some(Tok::Int(_) | Tok::Float(_) | Tok::Str(_) | Tok::Param(_)) => true,
            // A leading `( SELECT ...` begins a scalar subquery operand, so this
            // is an expression select. An LParen not followed by SELECT stays a
            // table select (whose projection then refuses the LParen loudly);
            // no table select's projection can start with `(`, so this is safe.
            Some(Tok::LParen) => matches!(self.toks.get(self.pos + 2), Some(Tok::Select)),
            Some(Tok::Ident(w)) => {
                let up = w.to_ascii_uppercase();
                matches!(up.as_str(), "TRUE" | "FALSE" | "NULL")
                    || bare_value_function(&up)
                    || (!is_aggregate_name(w)
                        && matches!(self.toks.get(self.pos + 2), Some(Tok::LParen)))
            }
            _ => false,
        }
    }

    /// Whether a `FROM` appears at parenthesis depth 0 after this `SELECT`.
    fn has_top_level_from(&self) -> bool {
        let mut depth = 0usize;
        for tok in &self.toks[self.pos..] {
            match tok {
                Tok::LParen => depth += 1,
                Tok::RParen => depth = depth.saturating_sub(1),
                Tok::From if depth == 0 => return true,
                _ => {}
            }
        }
        false
    }

    /// Parse `SELECT <scalar> [, <scalar>]*` with no `FROM`. Assumes `self.pos`
    /// is at the `SELECT` token.
    fn parse_scalar_select(&mut self) -> Result<Vec<ScalarItem>, ParseError> {
        self.expect(&Tok::Select, "SELECT")?;
        let mut items = vec![self.parse_scalar_item()?];
        while matches!(self.peek(), Some(Tok::Comma)) {
            self.next();
            items.push(self.parse_scalar_item()?);
        }
        Ok(items)
    }

    /// One scalar select item: a `$N` param, a zero-arg function call, or a
    /// literal — optionally concatenated with `||` — with an optional `AS`/bare
    /// alias. `a || b || c` nests left-associatively: `(a || b) || c`.
    fn parse_scalar_item(&mut self) -> Result<ScalarItem, ParseError> {
        let mut value = self.parse_scalar_primary()?;
        while matches!(self.peek(), Some(Tok::Concat)) {
            self.next(); // `||`
            let right = self.parse_scalar_primary()?;
            value = ScalarValue::Concat {
                left: Box::new(value),
                right: Box::new(right),
            };
        }
        let alias = self.parse_optional_alias()?;
        Ok(ScalarItem { value, alias })
    }

    /// The operand of a `||` (or a lone select item): a `$N` param, a scalar
    /// subquery `( SELECT ... )`, a zero-arg function call, or a literal —
    /// optionally followed by a postfix `::type_name` cast.
    fn parse_scalar_primary(&mut self) -> Result<ScalarValue, ParseError> {
        self.reject_cast_call()?;
        let mut value = if let Some(Tok::Param(n)) = self.peek() {
            let n = *n;
            self.next();
            ScalarValue::Param(n)
        } else if matches!(self.peek(), Some(Tok::LParen))
            && matches!(self.toks.get(self.pos + 1), Some(Tok::Select))
        {
            // `( SELECT ... )` — a scalar subquery operand. Consume the `(`, read
            // the inner table select (`parse_select_stmt` stops at its last
            // clause), then require the matching `)`. An LParen NOT followed by
            // SELECT falls through to the literal path below and stays as refused
            // as it was: an ordinary parenthesised scalar (`(1)`) is still
            // unsupported, never silently accepted.
            self.next(); // `(`
            let inner = self.parse_select_stmt()?;
            self.expect(&Tok::RParen, ")")?;
            ScalarValue::Subquery(Box::new(inner))
        } else if matches!(self.peek(), Some(Tok::Ident(_)))
            && matches!(self.toks.get(self.pos + 1), Some(Tok::LParen))
        {
            let Some(Tok::Ident(w)) = self.next() else {
                unreachable!("peeked an Ident above");
            };
            self.expect(&Tok::LParen, "(")?;
            self.expect(&Tok::RParen, ")")?;
            ScalarValue::Func(w.to_ascii_uppercase())
        } else if matches!(self.peek(), Some(Tok::Ident(w)) if bare_value_function(&w.to_ascii_uppercase()))
        {
            let Some(Tok::Ident(w)) = self.next() else {
                unreachable!("peeked a bare value function above");
            };
            ScalarValue::Func(w.to_ascii_uppercase())
        } else {
            ScalarValue::Literal(self.parse_value()?)
        };
        // `::type_name` — a POSTFIX cast, binding tighter than `||`
        // (`'a' || 'b'::regclass` is `'a' || ('b'::regclass)`).
        while matches!(self.peek(), Some(Tok::Cast)) {
            self.next();
            let ty = self.parse_cast_target()?;
            value = ScalarValue::Cast {
                value: Box::new(value),
                ty,
            };
        }
        Ok(value)
    }

    /// An optional output alias: `AS name` or a bare `name`.
    pub(crate) fn parse_optional_alias(&mut self) -> Result<Option<String>, ParseError> {
        if matches!(self.peek(), Some(Tok::Ident(w)) if is_reserved_after_item(w)) {
            return Ok(None);
        }
        if matches!(self.peek(), Some(Tok::As | Tok::Ident(_))) {
            if matches!(self.peek(), Some(Tok::As)) {
                self.next();
            }
            Ok(Some(self.ident()?))
        } else {
            Ok(None)
        }
    }

    /// `SET <name> [=|TO] <value>`. Assumes `self.pos` is at the `SET` ident.
    fn parse_set(&mut self) -> Result<Statement, ParseError> {
        self.next(); // SET
        let name = self.ident()?;
        match self.peek() {
            Some(Tok::Eq) => {
                self.next();
            }
            Some(Tok::Ident(w)) if w.eq_ignore_ascii_case("TO") => {
                self.next();
            }
            _ => {}
        }
        let value = match self.next() {
            Some(Tok::Str(s)) => s,
            Some(Tok::Int(n)) => n.to_string(),
            Some(Tok::Ident(w)) => w,
            Some(t) => {
                return Err(ParseError::Unexpected {
                    expected: "SET value",
                    found: format!("{t:?}"),
                })
            }
            None => return Err(ParseError::UnexpectedEnd),
        };
        self.expect_end()?;
        Ok(Statement::Set { name, value })
    }

    /// `RESET <name>` (`RESET ALL` → name `ALL`). Assumes `self.pos` is at `RESET`.
    fn parse_reset(&mut self) -> Result<Statement, ParseError> {
        self.next(); // RESET
        let name = if self.peek_word("ALL") {
            self.next();
            "ALL".to_owned()
        } else {
            self.ident()?
        };
        self.expect_end()?;
        Ok(Statement::Reset { name })
    }

    /// `DEALLOCATE [PREPARE] { <name> | ALL }`. Assumes `self.pos` is at
    /// `DEALLOCATE`.
    ///
    /// The identifier rules are PostgreSQL's: an UNQUOTED name folds to lower
    /// case, a `"quoted"` one is exact, and the reserved `ALL` is the keyword
    /// form — so only a quoted `"all"` names a statement called `all`.
    fn parse_deallocate(&mut self) -> Result<Statement, ParseError> {
        self.next(); // DEALLOCATE
                     // `PREPARE` is an optional noise word — but only when a name or `ALL`
                     // follows it. `PREPARE` is an unreserved keyword in PostgreSQL, so a
                     // trailing `prepare` is a statement NAME (`DEALLOCATE prepare` names a
                     // statement called `prepare`), not the noise word.
        if matches!(self.peek(), Some(Tok::Ident(word)) if word.eq_ignore_ascii_case("PREPARE"))
            && matches!(
                self.toks.get(self.pos + 1),
                Some(Tok::Ident(_) | Tok::QuotedIdent(_))
            )
        {
            self.next();
        }
        let name = match self.next() {
            // The keyword form deallocates EVERY statement; it is checked before
            // the name form because `ALL` is reserved.
            Some(Tok::Ident(word)) if word.eq_ignore_ascii_case("ALL") => None,
            Some(Tok::Ident(word)) => Some(word.to_ascii_lowercase()),
            Some(Tok::QuotedIdent(word)) => Some(word),
            Some(t) => {
                return Err(ParseError::Unexpected {
                    expected: "a prepared statement name or ALL",
                    found: format!("{t:?}"),
                })
            }
            None => return Err(ParseError::UnexpectedEnd),
        };
        self.expect_end()?;
        Ok(Statement::Deallocate { name })
    }

    /// Error unless all tokens are consumed (statement fully parsed).
    pub(crate) fn expect_end(&self) -> Result<(), ParseError> {
        match self.peek() {
            None => Ok(()),
            Some(t) => Err(ParseError::Unexpected {
                expected: "end of statement",
                found: format!("{t:?}"),
            }),
        }
    }

    /// Consume an identifier that case-insensitively equals `kw` (for the
    /// keyword-like idents the lexer leaves as `Ident`: `INTO`, `VALUES`).
    fn expect_ident_kw(&mut self, kw: &'static str) -> Result<(), ParseError> {
        match self.next() {
            Some(Tok::Ident(w)) if w.eq_ignore_ascii_case(kw) => Ok(()),
            Some(t) => Err(ParseError::Unexpected {
                expected: kw,
                found: format!("{t:?}"),
            }),
            None => Err(ParseError::UnexpectedEnd),
        }
    }

    fn parse_begin(&mut self) -> Result<Statement, ParseError> {
        let command = self.ident()?.to_ascii_uppercase();
        if matches!(
            self.peek(),
            Some(Tok::Ident(word))
                if word.eq_ignore_ascii_case("TRANSACTION")
                    || (command == "BEGIN" && word.eq_ignore_ascii_case("WORK"))
        ) {
            self.next();
        }

        let isolation = if matches!(
            self.peek(),
            Some(Tok::Ident(word)) if word.eq_ignore_ascii_case("ISOLATION")
        ) {
            self.expect_ident_kw("ISOLATION")?;
            self.expect_ident_kw("LEVEL")?;
            let first = self.ident()?.to_ascii_uppercase();
            let level = match first.as_str() {
                "SERIALIZABLE" => IsolationLevel::Serializable,
                "READ" => {
                    self.expect_ident_kw("COMMITTED")?;
                    IsolationLevel::ReadCommitted
                }
                "REPEATABLE" => {
                    self.expect_ident_kw("READ")?;
                    IsolationLevel::RepeatableRead
                }
                _ => {
                    return Err(ParseError::Unexpected {
                        expected: "SERIALIZABLE, REPEATABLE READ, or READ COMMITTED",
                        found: first,
                    });
                }
            };
            Some(level)
        } else {
            None
        };

        self.expect_end()?;
        Ok(Statement::Begin { isolation })
    }

    /// A scalar value in a `VALUES` list: a `$N` parameter, a literal, or a
    /// zero-arg value function (`now()`). A bare keyword with no parentheses
    /// (`CURRENT_TIMESTAMP`, `CURRENT_DATE`, `CURRENT_TIME`, `CURRENT_USER`, …)
    /// is also a function value — pg_dump emits these unparenthesized.
    fn parse_scalar_value(&mut self) -> Result<ScalarValue, ParseError> {
        if let Some(Tok::Param(n)) = self.peek() {
            let n = *n;
            self.next();
            return Ok(ScalarValue::Param(n));
        }
        // `ident (...)` → a zero-arg function value. `now()` is the one pgbench
        // uses for pgbench_history.mtime.
        if let Some(Tok::Ident(w)) = self.peek() {
            if matches!(self.toks.get(self.pos + 1), Some(Tok::LParen))
                && matches!(self.toks.get(self.pos + 2), Some(Tok::RParen))
            {
                let name = w.to_ascii_uppercase();
                self.next(); // ident
                self.next(); // (
                self.next(); // )
                return Ok(ScalarValue::Func(name));
            }
        }
        // A bare value keyword: a literal, or a paren-less function like
        // CURRENT_TIMESTAMP. Anything else falls through to `parse_value`,
        // which fails loud on an unknown identifier.
        if let Some(Tok::Ident(w)) = self.peek() {
            let upper = w.to_ascii_uppercase();
            match upper.as_str() {
                "TRUE" | "FALSE" | "NULL" => {}
                _ if bare_value_function(&upper) => {
                    self.next();
                    return Ok(ScalarValue::Func(upper));
                }
                _ => {}
            }
        }
        Ok(ScalarValue::Literal(self.parse_value()?))
    }

    /// `INSERT INTO [schema.]table [(col, ...)] VALUES (val, ...) [, (val, ...)]*`.
    /// Assumes `self.pos` is at the `INSERT` ident. Multi-row (one entry per
    /// parenthesised tuple) — pgbench and pg_dump both batch rows this way.
    /// Values are literals, `$N` parameters, or zero-arg value functions, one
    /// per named column in every row.
    fn parse_insert(&mut self) -> Result<Statement, ParseError> {
        self.next(); // INSERT
        self.expect_ident_kw("INTO")?;
        let table = self.parse_table_ref_with_alias(true)?;

        let columns = if matches!(self.peek(), Some(Tok::LParen)) {
            self.parse_paren_ident_list()?
        } else {
            Vec::new()
        };

        self.expect_ident_kw("VALUES")?;
        let first = self.parse_values_row((!columns.is_empty()).then_some(columns.len()))?;
        let width = first.len();
        let mut rows = vec![first];
        while matches!(self.peek(), Some(Tok::Comma)) {
            self.next();
            rows.push(self.parse_values_row(Some(width))?);
        }

        let on_conflict = self.parse_on_conflict()?;
        let returning = self.parse_returning()?;
        self.expect_end()?;

        Ok(Statement::Insert(Box::new(InsertStmt {
            table,
            columns,
            rows,
            on_conflict,
            returning,
        })))
    }

    /// One `(val, ...)` tuple of an INSERT `VALUES` list. Every row must supply
    /// exactly one value per named column; a short or long row fails loud.
    fn parse_values_row(&mut self, width: Option<usize>) -> Result<Vec<ScalarValue>, ParseError> {
        self.expect(&Tok::LParen, "(")?;
        let mut values = vec![self.parse_values_item()?];
        while matches!(self.peek(), Some(Tok::Comma)) {
            self.next();
            values.push(self.parse_values_item()?);
        }
        self.expect(&Tok::RParen, ")")?;
        if let Some(expected) = width.filter(|n| *n != values.len()) {
            return Err(ParseError::Unexpected {
                expected: "matching column and value counts",
                found: format!("{expected} columns, {} values", values.len()),
            });
        }
        Ok(values)
    }

    /// One value of an INSERT `VALUES` tuple: a [`Self::parse_scalar_value`] followed by
    /// any number of postfix `::type` casts (`$4::timestamp`, `'x'::date::timestamptz`).
    ///
    /// `::regclass` keeps its front-end meaning ([`ScalarValue::Cast`]); any other name
    /// must be a cast the engine implements ([`crate::cast_target_type`]) and becomes a
    /// [`ScalarValue::TypeCast`]. An unknown name is refused by name here, never parsed
    /// and then ignored.
    fn parse_values_item(&mut self) -> Result<ScalarValue, ParseError> {
        let mut value = self.parse_scalar_value()?;
        while matches!(self.peek(), Some(Tok::Cast)) {
            self.next();
            let ty = self.parse_type_name()?;
            value = values_cast(value, ty)?;
        }
        Ok(value)
    }

    /// `UPDATE [schema.]table SET col = <expr>, ... WHERE col = val [AND ...]`.
    /// Assumes `self.pos` is at the `UPDATE` ident. Each SET right-hand side is a
    /// [`SetExpr`] — a constant, or an arithmetic read-modify-write
    /// (`c = c + 1`, `c = (c + 1) * 2`). `WHERE` stays equality-only
    /// (the key columns identify the row, Cassandra-style upsert).
    pub(crate) fn parse_update(&mut self) -> Result<Statement, ParseError> {
        self.next(); // UPDATE
        let table = self.parse_qualified_table()?;

        self.expect_ident_kw("SET")?;
        let mut assignments = vec![self.parse_set_assignment()?];
        while matches!(self.peek(), Some(Tok::Comma)) {
            self.next();
            assignments.push(self.parse_set_assignment()?);
        }

        self.expect(&Tok::Where, "WHERE")?;
        let mut where_eq = vec![self.parse_assignment()?];
        while matches!(self.peek(), Some(Tok::And)) {
            self.next();
            where_eq.push(self.parse_assignment()?);
        }
        let returning = self.parse_returning()?;
        self.expect_end()?;

        Ok(Statement::Update(Box::new(UpdateStmt {
            table,
            assignments,
            where_eq,
            returning,
        })))
    }

    /// `DELETE FROM [schema.]table WHERE col = val [AND ...]`. Assumes `self.pos`
    /// is at the `DELETE` ident. `WHERE` is equality-only on key columns.
    pub(crate) fn parse_delete(&mut self) -> Result<Statement, ParseError> {
        self.next(); // DELETE
        self.expect(&Tok::From, "FROM")?;
        let table = self.parse_qualified_table()?;

        self.expect(&Tok::Where, "WHERE")?;
        let mut where_eq = vec![self.parse_assignment()?];
        while matches!(self.peek(), Some(Tok::And)) {
            self.next();
            where_eq.push(self.parse_assignment()?);
        }
        let returning = self.parse_returning()?;
        self.expect_end()?;

        Ok(Statement::Delete(Box::new(DeleteStmt {
            table,
            where_eq,
            returning,
        })))
    }

    /// Parse an optional `RETURNING * | col, col, ...` clause. Returns `None`
    /// when the next token is not the `RETURNING` keyword (it is lexed as a bare
    /// identifier). `RETURNING *` yields [`Returning::Star`].
    fn parse_returning(&mut self) -> Result<Option<Returning>, ParseError> {
        match self.peek() {
            Some(Tok::Ident(w)) if w.eq_ignore_ascii_case("RETURNING") => {
                self.next(); // RETURNING
            }
            _ => return Ok(None),
        }
        if matches!(self.peek(), Some(Tok::Star)) {
            self.next();
            return Ok(Some(Returning::Star));
        }
        let mut cols = vec![self.ident()?];
        while matches!(self.peek(), Some(Tok::Comma)) {
            self.next();
            cols.push(self.ident()?);
        }
        Ok(Some(Returning::Columns(cols)))
    }

    /// `ON CONFLICT [(col, ...)] DO NOTHING | DO UPDATE SET col = <expr>, ...`.
    /// `ON CONSTRAINT name` and a `WHERE` on either the target or the update are
    /// refused by name rather than ignored. A bare `ON` not followed by `CONFLICT` is
    /// left for the caller's `expect_end`/`parse_returning` to reject in context.
    fn parse_on_conflict(&mut self) -> Result<Option<OnConflict>, ParseError> {
        let is_conflict = matches!(self.peek(), Some(Tok::On))
            && matches!(self.toks.get(self.pos + 1), Some(Tok::Ident(w)) if w.eq_ignore_ascii_case("CONFLICT"));
        if !is_conflict {
            return Ok(None);
        }
        self.next(); // ON
        self.next(); // CONFLICT
        let target = if matches!(self.peek(), Some(Tok::LParen)) {
            self.parse_paren_ident_list()?
        } else if matches!(self.peek(), Some(Tok::On)) {
            return Err(ParseError::UnsupportedAlter(
                "ON CONFLICT ON CONSTRAINT (name the key columns instead)".into(),
            ));
        } else {
            Vec::new()
        };
        if matches!(self.peek(), Some(Tok::Where)) {
            return Err(ParseError::UnsupportedAlter(
                "a WHERE on an ON CONFLICT target".into(),
            ));
        }
        self.expect_ident_kw("DO")?;
        let action = if self.peek_is_kw("NOTHING") {
            self.next();
            ConflictAction::Nothing
        } else {
            self.expect_ident_kw("UPDATE")?;
            self.expect_ident_kw("SET")?;
            // The general `UPDATE`'s SET grammar: each value is a scalar expression.
            let mut assignments = vec![self.parse_dml_assignment()?];
            while matches!(self.peek(), Some(Tok::Comma)) {
                self.next();
                assignments.push(self.parse_dml_assignment()?);
            }
            if matches!(self.peek(), Some(Tok::Where)) {
                return Err(ParseError::UnsupportedAlter(
                    "a WHERE on ON CONFLICT DO UPDATE".into(),
                ));
            }
            ConflictAction::Update(assignments)
        };
        Ok(Some(OnConflict { target, action }))
    }

    /// Parse `[schema.]table` with NO trailing alias — for DML targets, where a
    /// following ident (`SET`, `WHERE`) is a keyword, not an alias.
    fn parse_qualified_table(&mut self) -> Result<TableRef, ParseError> {
        let first = self.ident()?;
        let (schema, table) = if matches!(self.peek(), Some(Tok::Dot)) {
            self.next();
            (Some(first), self.ident()?)
        } else {
            (None, first)
        };
        Ok(TableRef {
            column_aliases: Box::default(),
            schema,
            table,
            alias: None,
            rows: None,
        })
    }

    /// A `col = <scalar>` pair for an equality `WHERE` (key columns identify the
    /// row). The SET list uses [`Self::parse_set_assignment`], whose right-hand
    /// side is the arithmetic [`SetExpr`] grammar.
    fn parse_assignment(&mut self) -> Result<(String, ScalarValue), ParseError> {
        let col = self.ident()?;
        self.expect(&Tok::Eq, "=")?;
        let value = self.parse_scalar_value()?;
        Ok((col, value))
    }

    /// One `col = <set-expr>` pair of an `UPDATE`'s SET list.
    fn parse_set_assignment(&mut self) -> Result<(String, SetExpr), ParseError> {
        let col = self.ident()?;
        self.expect(&Tok::Eq, "=")?;
        let value = self.parse_set_value()?;
        Ok((col, value))
    }

    /// The full `SET` right-hand side grammar. Precedence, lowest first:
    ///
    /// ```text
    /// set_value := add_expr
    /// add_expr  := mul_expr ( ('+' | '-') mul_expr )*
    /// mul_expr  := primary  ( '*' primary )*
    /// primary   := '(' add_expr ')' | const | column
    /// ```
    ///
    /// `+`/`-` are left-associative and looser than `*`, matching SQL. The
    /// grammar is deliberately small: no division, no modulo, no unary `+`/`-`
    /// (a leading minus is part of a numeric literal). Anything it does not
    /// recognize fails loud at the token it could not consume — never silently.
    fn parse_set_value(&mut self) -> Result<SetExpr, ParseError> {
        self.nested(Self::parse_set_add)
    }

    fn parse_set_add(&mut self) -> Result<SetExpr, ParseError> {
        let mut left = self.parse_set_mul()?;
        loop {
            let op = match self.peek() {
                Some(Tok::Plus) => ArithOp::Add,
                Some(Tok::Minus) => ArithOp::Sub,
                _ => break,
            };
            self.next();
            let right = self.parse_set_mul()?;
            left = SetExpr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_set_mul(&mut self) -> Result<SetExpr, ParseError> {
        let mut left = self.parse_set_primary()?;
        while matches!(self.peek(), Some(Tok::Star)) {
            self.next(); // `*`
            let right = self.parse_set_primary()?;
            left = SetExpr::Binary {
                op: ArithOp::Mul,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    /// One SET operand: a parenthesised sub-expression, a constant (literal,
    /// `$N`, or zero-arg value function), or a read of a COLUMN of the row being
    /// updated. A bare identifier is a column read *unless* it is a value keyword
    /// (`TRUE`/`FALSE`/`NULL`/`CURRENT_TIMESTAMP`/…) or a typed-literal keyword
    /// followed by a string (`TIMESTAMP '…'`) — those stay constants, exactly as
    /// [`Self::parse_scalar_value`] builds them.
    fn parse_set_primary(&mut self) -> Result<SetExpr, ParseError> {
        if matches!(self.peek(), Some(Tok::LParen)) {
            self.next(); // `(`
            let inner = self.nested(Self::parse_set_add)?;
            self.expect(&Tok::RParen, ")")?;
            return Ok(inner);
        }
        if let Some(Tok::Ident(w)) = self.peek() {
            if self.ident_starts_a_column(w) {
                return Ok(SetExpr::Column(self.parse_column_ref()?));
            }
        }
        Ok(SetExpr::Value(self.parse_scalar_value()?))
    }

    /// Whether the identifier at the cursor begins a COLUMN reference (rather
    /// than a constant) in a SET value. It is a column when it is not:
    ///
    /// - a zero-arg function call — `now()` / `func(` — (`(` immediately follows),
    /// - a typed-literal keyword followed by a string — `TIMESTAMP '…'`,
    /// - a bare value keyword — `TRUE` / `FALSE` / `NULL`,
    /// - a bare zero-arg value function — `CURRENT_TIMESTAMP` / `CURRENT_DATE` /
    ///   `CURRENT_TIME`.
    fn ident_starts_a_column(&self, word: &str) -> bool {
        let upper = word.to_ascii_uppercase();
        if matches!(self.toks.get(self.pos + 1), Some(Tok::LParen)) {
            return false; // a function call, not a column
        }
        if typed_literal_kind(&upper).is_some()
            && matches!(self.toks.get(self.pos + 1), Some(Tok::Str(_)))
        {
            return false; // a typed literal `TIMESTAMP '…'`
        }
        !matches!(upper.as_str(), "TRUE" | "FALSE" | "NULL") && !bare_value_function(&upper)
    }

    /// A single SELECT-list entry: a bare column or aggregate keeps its legacy
    /// item, any other expression is [`SelectItem::Expr`].
    fn parse_select_item(&mut self) -> Result<SelectItem, ParseError> {
        // The general grammar (`parser_scalar`): a bare column or aggregate keeps
        // its legacy item; anything else is `SelectItem::Expr`.
        self.parse_general_select_item()
    }

    pub(crate) fn parse_column_list(&mut self) -> Result<Vec<ColumnRef>, ParseError> {
        let mut cols = vec![self.parse_column_ref()?];
        while matches!(self.peek(), Some(Tok::Comma)) {
            self.next();
            cols.push(self.parse_column_ref()?);
        }
        Ok(cols)
    }

    pub(crate) fn parse_order_by(&mut self) -> Result<Vec<OrderItem>, ParseError> {
        let mut items = vec![self.parse_order_item()?];
        while matches!(self.peek(), Some(Tok::Comma)) {
            self.next();
            items.push(self.parse_order_item()?);
        }
        Ok(items)
    }

    fn parse_order_item(&mut self) -> Result<OrderItem, ParseError> {
        // An integer is an output-ordinal (aggregate mode); carry it as the
        // column name so the planner can interpret it.
        let column = if let Some(Tok::Int(n)) = self.peek() {
            let n = *n;
            self.next();
            ColumnRef {
                qualifier: None,
                name: n.to_string(),
            }
        } else {
            self.parse_column_ref()?
        };
        let distance = if matches!(self.peek(), Some(Tok::VectorDistance(_))) {
            let expr = self.vector_distance(ScalarExpr::Column(column.clone()))?;
            if !matches!(&expr, ScalarExpr::Func {args,..} if matches!(args.get(1),Some(ScalarExpr::Literal(Value::Text(_)))))
            {
                return Err(ParseError::BadToken(
                    "ORDER BY vector distance requires a vector literal".into(),
                ));
            }
            Some(expr)
        } else {
            None
        };
        let dir = match self.peek() {
            Some(Tok::Asc) => {
                self.next();
                SortDir::Asc
            }
            Some(Tok::Desc) => {
                self.next();
                SortDir::Desc
            }
            _ => SortDir::Asc,
        };
        let dir = if self.peek_word("NULLS") {
            self.next();
            let first = self.peek_word("FIRST");
            self.expect_word(if first { "FIRST" } else { "LAST" })?;
            match (dir, first) {
                (SortDir::Asc, true) => SortDir::AscNullsFirst,
                (SortDir::Desc, false) => SortDir::DescNullsLast,
                _ => dir,
            }
        } else {
            dir
        };
        Ok(OrderItem {
            column,
            dir,
            distance,
        })
    }

    fn parse_u64(&mut self) -> Result<u64, ParseError> {
        match self.next() {
            Some(Tok::Int(n)) if n >= 0 => Ok(n as u64),
            Some(t) => Err(ParseError::Unexpected {
                expected: "non-negative integer",
                found: format!("{t:?}"),
            }),
            None => Err(ParseError::UnexpectedEnd),
        }
    }

    pub(crate) fn parse_column_ref(&mut self) -> Result<ColumnRef, ParseError> {
        let first = self.ident()?;
        if matches!(self.peek(), Some(Tok::Dot)) {
            self.next();
            let name = self.ident()?;
            Ok(ColumnRef {
                qualifier: Some(first),
                name,
            })
        } else {
            Ok(ColumnRef {
                qualifier: None,
                name: first,
            })
        }
    }

    pub(crate) fn parse_table_ref(&mut self) -> Result<TableRef, ParseError> {
        self.parse_table_ref_with_alias(false)
    }

    fn parse_table_ref_with_alias(&mut self, insert_target: bool) -> Result<TableRef, ParseError> {
        let mut table = self.parse_qualified_table()?;
        table.alias = if matches!(self.peek(), Some(Tok::As)) {
            self.next();
            Some(self.ident()?)
        } else if matches!(self.peek(), Some(Tok::Ident(w)) if !(is_reserved_after_item(w)
            || insert_target && w.eq_ignore_ascii_case("VALUES")))
        {
            Some(self.ident()?)
        } else {
            None
        };
        Ok(table)
    }

    /// A FROM / JOIN / `UPDATE … FROM` item: a table, `(VALUES …) AS v(cols)`, or
    /// `UNNEST(…) [WITH ORDINALITY] AS r(cols)`.
    pub(crate) fn parse_from_item(&mut self) -> Result<TableRef, ParseError> {
        let values = matches!(self.peek(), Some(Tok::LParen)) && self.peek_word_at(1, "VALUES");
        let unnest =
            self.peek_word("UNNEST") && matches!(self.toks.get(self.pos + 1), Some(Tok::LParen));
        // `generate_series(start, stop)` is a set-returning function in FROM, like
        // UNNEST: one row per integer in the inclusive range (t_07aa234b).
        let series = self.peek_word("GENERATE_SERIES")
            && matches!(self.toks.get(self.pos + 1), Some(Tok::LParen));
        if !values && !unnest && !series {
            let mut table = self.parse_table_ref()?;
            if table.alias.is_some() && matches!(self.peek(), Some(Tok::LParen)) {
                table.column_aliases = self.parse_paren_ident_list()?.into_boxed_slice();
            }
            return Ok(table);
        }
        let source = if values {
            self.next(); // (
            self.next(); // VALUES
            let rows = self.parse_values_rows()?;
            self.expect(&Tok::RParen, ")")?;
            RowSource::Values {
                rows,
                columns: Vec::new(),
            }
        } else if series {
            self.next(); // generate_series
            self.expect(&Tok::LParen, "(")?;
            let start = Box::new(self.parse_scalar_expr()?);
            self.expect(&Tok::Comma, ",")?;
            let stop = Box::new(self.parse_scalar_expr()?);
            self.expect(&Tok::RParen, ")")?;
            RowSource::GenerateSeries {
                start,
                stop,
                columns: Vec::new(),
            }
        } else {
            self.next(); // UNNEST
            self.expect(&Tok::LParen, "(")?;
            let mut args = vec![self.parse_scalar_expr()?];
            while matches!(self.peek(), Some(Tok::Comma)) {
                self.next();
                args.push(self.parse_scalar_expr()?);
            }
            self.expect(&Tok::RParen, ")")?;
            let ordinality = if self.peek_word("WITH") && self.peek_word_at(1, "ORDINALITY") {
                self.next();
                self.next();
                true
            } else {
                false
            };
            RowSource::Unnest {
                args,
                ordinality,
                columns: Vec::new(),
            }
        };
        let explicit_as = matches!(self.peek(), Some(Tok::As));
        if explicit_as {
            self.next();
        }
        // An alias is optional on a row source in PostgreSQL: `FROM generate_series(1,3)`
        // names the column after the function. Only an explicit `AS` forces a name.
        let alias = if !explicit_as && !matches!(self.peek(), Some(Tok::Ident(_))) {
            match &source {
                RowSource::GenerateSeries { .. } => "generate_series".to_string(),
                RowSource::Unnest { .. } => "unnest".to_string(),
                RowSource::Set { .. } => unreachable!(),
                RowSource::Values { .. } => "values".to_string(),
            }
        } else {
            self.ident()?
        };
        let names = if matches!(self.peek(), Some(Tok::LParen)) {
            self.parse_paren_ident_list()?
        } else {
            Vec::new()
        };
        let source = match source {
            RowSource::Set { .. } => unreachable!(),
            RowSource::Values { rows, .. } => RowSource::Values {
                rows,
                columns: names,
            },
            RowSource::Unnest {
                args, ordinality, ..
            } => RowSource::Unnest {
                args,
                ordinality,
                columns: names,
            },
            RowSource::GenerateSeries { start, stop, .. } => RowSource::GenerateSeries {
                start,
                stop,
                columns: names,
            },
        };
        Ok(TableRef {
            column_aliases: Box::default(),
            schema: None,
            table: alias.clone(),
            alias: Some(alias),
            rows: Some(Box::new(source)),
        })
    }

    /// `(e, …), (e, …)` after `VALUES`, each a general scalar expression.
    fn parse_values_rows(&mut self) -> Result<Vec<Vec<ScalarExpr>>, ParseError> {
        let mut rows = Vec::new();
        loop {
            self.expect(&Tok::LParen, "(")?;
            let mut row = vec![self.parse_scalar_expr()?];
            while matches!(self.peek(), Some(Tok::Comma)) {
                self.next();
                row.push(self.parse_scalar_expr()?);
            }
            self.expect(&Tok::RParen, ")")?;
            rows.push(row);
            if !matches!(self.peek(), Some(Tok::Comma)) {
                return Ok(rows);
            }
            self.next();
        }
    }

    /// Zero or more `[INNER | LEFT [OUTER]] JOIN table ON condition`. A single inner
    /// join on `column = column` stays the legacy [`Join`] (hash-join fast path);
    /// any other shape, or more than one join, is a list of [`JoinClause`]s.
    fn parse_joins(
        &mut self,
        from: &TableRef,
        projection: &Projection,
    ) -> Result<(Option<Join>, Vec<JoinClause>), ParseError> {
        let mut joins = Vec::new();
        // `FROM a, b` and `FROM a CROSS JOIN b` are the same thing in PostgreSQL: an
        // inner join with no qualifying predicate, i.e. the full cross product. Both
        // used to stop the parser (`expected end of statement, found Comma`), so no
        // query using them ran at all (t_07aa234b). The condition is a constant TRUE,
        // which an inner join already admits — there is no new join kind.
        let cross = ScalarExpr::Literal(Value::Bool(true));
        loop {
            // A comma continues the FROM list: another cross-product input.
            if matches!(self.peek(), Some(Tok::Comma)) {
                self.next();
                let table = self.parse_from_item()?;
                joins.push(JoinClause {
                    kind: JoinKind::Inner,
                    table,
                    on: cross.clone(),
                });
                continue;
            }
            let kind = if matches!(self.peek(), Some(Tok::Join)) {
                JoinKind::Inner
            } else if matches!(self.peek(), Some(Tok::Inner)) {
                self.next();
                JoinKind::Inner
            } else if self.peek_word("LEFT") || self.peek_word("FULL") || self.peek_word("RIGHT") {
                let kind = if self.peek_word("FULL") {
                    JoinKind::Full
                } else if self.peek_word("RIGHT") {
                    JoinKind::Right
                } else {
                    JoinKind::Left
                };
                self.next();
                if self.peek_word("OUTER") {
                    self.next();
                }
                kind
            } else if self.peek_word("CROSS") {
                // `CROSS JOIN t` — no ON condition; the product is the whole point.
                self.next();
                self.expect(&Tok::Join, "JOIN")?;
                let table = self.parse_from_item()?;
                joins.push(JoinClause {
                    kind: JoinKind::Inner,
                    table,
                    on: cross.clone(),
                });
                continue;
            } else {
                break;
            };
            self.expect(&Tok::Join, "JOIN")?;
            let table = self.parse_from_item()?;
            let on = if self.peek_word("USING") {
                // Qualified projections retain the two original slots, including
                // the null-padded side of an outer join. A merged star or a chain
                // of USING joins would need a different output layout.
                if !joins.is_empty() || matches!(projection, Projection::Star) {
                    return Err(ParseError::Unsupported("merged USING projection".into()));
                }
                self.next();
                let keys = self.parse_paren_ident_list()?;
                if self.eat(&Tok::As) {
                    let alias = self.ident()?;
                    if alias == from.binding_name() || alias == table.binding_name() {
                        return Err(ParseError::BadToken(alias));
                    }
                }
                let mut predicate = None;
                for (i, key) in keys.iter().enumerate() {
                    if keys[..i].contains(key) {
                        return Err(ParseError::BadToken(key.clone()));
                    }
                    let col = |source: &TableRef| {
                        Box::new(ScalarExpr::Column(ColumnRef {
                            qualifier: Some(source.binding_name().into()),
                            name: key.clone(),
                        }))
                    };
                    let equality = ScalarExpr::Binary {
                        op: BinOp::Cmp(CmpOp::Eq),
                        left: col(from),
                        right: col(&table),
                    };
                    predicate = Some(match predicate {
                        None => equality,
                        Some(previous) => {
                            self.deepen()?;
                            ScalarExpr::Binary {
                                op: BinOp::And,
                                left: Box::new(previous),
                                right: Box::new(equality),
                            }
                        }
                    });
                }
                predicate.ok_or(ParseError::UnexpectedEnd)?
            } else {
                self.expect(&Tok::On, "ON")?;
                self.parse_top_scalar_expr()?
            };
            joins.push(JoinClause { kind, table, on });
        }
        if let [JoinClause {
            kind: JoinKind::Inner,
            on:
                ScalarExpr::Binary {
                    op: BinOp::Cmp(CmpOp::Eq),
                    left,
                    right,
                },
            ..
        }] = joins.as_slice()
        {
            if matches!(
                (&**left, &**right),
                (ScalarExpr::Column(_), ScalarExpr::Column(_))
            ) {
                let Some(JoinClause { table, on, .. }) = joins.pop() else {
                    unreachable!("matched one join above")
                };
                let ScalarExpr::Binary { left, right, .. } = on else {
                    unreachable!("matched a binary above")
                };
                let (ScalarExpr::Column(left), ScalarExpr::Column(right)) = (*left, *right) else {
                    unreachable!("matched two columns above")
                };
                return Ok((Some(Join { table, left, right }), joins));
            }
        }
        Ok((None, joins))
    }

    /// `WITH name AS (SELECT ...) [, ...]`: the CTE list, cursor after it.
    pub(crate) fn parse_ctes(&mut self) -> Result<Vec<Cte>, ParseError> {
        self.expect_word("WITH")?;
        let recursive = self.peek_word("RECURSIVE");
        if recursive {
            self.next();
        }
        let mut ctes = Vec::new();
        loop {
            let name = self.ident()?;
            let aliases = if recursive && matches!(self.peek(), Some(Tok::LParen)) {
                self.parse_paren_ident_list()?
            } else {
                vec![]
            };
            self.expect(&Tok::As, "AS")?;
            let mut query = Box::new(self.parenthesised_select()?);
            if recursive {
                Self::linear_cte(&name, &aliases, &mut query)?;
            }
            ctes.push(Cte { name, query });
            if !self.eat(&Tok::Comma) {
                return Ok(ctes);
            }
        }
    }

    /// A single seed followed by one SELECT over the previous row. Bind the step
    /// against the seed schema and substitute the working row during execution.
    fn linear_cte(
        name: &str,
        aliases: &[String],
        query: &mut SelectStmt,
    ) -> Result<(), ParseError> {
        let unsupported = || {
            ParseError::Unsupported(
                "recursive CTE requires one seed and a linear UNION ALL step".into(),
            )
        };
        // A linear step streams one row at a time. Silently ignoring a
        // modifier here can leave an unbounded producer behind the consumer.
        let modified = |q: &SelectStmt| {
            !q.order_by.is_empty()
                || q.limit.is_some()
                || q.offset.is_some()
                || q.limit_param.is_some()
                || q.offset_param.is_some()
                || q.lock.is_some()
        };
        if modified(query) {
            return Err(unsupported());
        }
        let Some(RowSource::Set { left, op, .. }) = query.from.rows.as_deref_mut() else {
            return Err(unsupported());
        };
        let [seed, step] = query.ctes.as_mut_slice() else {
            return Err(unsupported());
        };
        let seed_query = &mut seed.query;
        let step = &step.query;
        if *op != crate::ast::SetOperation::UnionAll
            || !seed_query.from.is_no_relation()
            || modified(step)
            || step.from.table != name
            || step.from.schema.is_some()
            || step.from.rows.is_some()
            || step.join.is_some()
            || !step.joins.is_empty()
        {
            return Err(unsupported());
        }
        let Projection::Items(items) = &mut seed_query.projection else {
            return Err(unsupported());
        };
        if aliases.len() > items.len() {
            return Err(unsupported());
        }
        for (item, col) in items.iter_mut().zip(aliases) {
            let (SelectItem::Column { alias, .. }
            | SelectItem::Expr { alias, .. }
            | SelectItem::Aggregate { alias, .. }) = item;
            *alias = Some(col.clone());
        }
        seed.name = name.into();
        *left = name.into();
        *op = crate::ast::SetOperation::RecursiveUnionAll;
        Ok(())
    }

    /// `WITH … SELECT …`, `WITH … UPDATE …` or `WITH … DELETE …`.
    fn parse_with_statement(&mut self) -> Result<Statement, ParseError> {
        let ctes = self.parse_ctes()?;
        if self.peek_word("UPDATE") {
            return self.parse_update_statement(ctes);
        }
        if self.peek_word("DELETE") {
            return self.parse_delete_statement(ctes);
        }
        let mut stmt = self.parse_select_stmt()?;
        stmt.ctes.splice(0..0, ctes);
        self.expect_end()?;
        Ok(Statement::Select(Box::new(stmt)))
    }

    /// Boolean expression grammar with precedence
    /// OR (lowest) < AND < NOT < primary.
    ///
    /// ```text
    /// or_expr   := and_expr ( OR and_expr )*
    /// and_expr  := not_expr ( AND not_expr )*
    /// not_expr  := NOT not_expr | primary
    /// primary   := '(' or_expr ')' | comparison
    /// ```
    fn parse_expr(&mut self) -> Result<Expr, ParseError> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Expr, ParseError> {
        let mut left = self.parse_and()?;
        while matches!(self.peek(), Some(Tok::Or)) {
            self.next();
            let right = self.parse_and()?;
            left = Expr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, ParseError> {
        let mut left = self.parse_not()?;
        while matches!(self.peek(), Some(Tok::And)) {
            self.next();
            let right = self.parse_not()?;
            left = Expr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<Expr, ParseError> {
        if matches!(self.peek(), Some(Tok::Not)) {
            self.next();
            let inner = self.nested(Self::parse_not)?;
            Ok(Expr::Not(Box::new(inner)))
        } else {
            self.parse_primary()
        }
    }

    fn parse_primary(&mut self) -> Result<Expr, ParseError> {
        if matches!(self.peek(), Some(Tok::LParen)) {
            self.next();
            let inner = self.nested(Self::parse_or)?;
            self.expect(&Tok::RParen, ")")?;
            Ok(inner)
        } else {
            self.parse_comparison()
        }
    }

    /// `comparison := operand op value`, where operand is a column ref or an
    /// aggregate call (`COUNT(*)` / `FUNC(col)`).
    fn parse_comparison(&mut self) -> Result<Expr, ParseError> {
        let left = self.parse_operand()?;
        let op = self.parse_cmp_op()?;
        let value = self.parse_term()?;
        Ok(Expr::Compare { left, op, value })
    }

    /// The right-hand side of a comparison: a `$N` parameter placeholder
    /// ([`Term::Param`]) or a literal value ([`Term::Literal`]), optionally
    /// followed by a postfix `::type_name` cast ([`Term::Cast`]).
    fn parse_term(&mut self) -> Result<Term, ParseError> {
        self.reject_cast_call()?;
        let mut term = if let Some(Tok::Param(n)) = self.peek() {
            let n = *n;
            self.next();
            Term::Param(n)
        } else {
            Term::Literal(self.parse_value()?)
        };
        // `::type_name` is a POSTFIX operator: it casts the term just parsed, so it
        // binds tighter than the comparison operator it sits beside (`oid =
        // $1::regclass` is `oid = ($1::regclass)`). A chain nests left-associatively.
        while matches!(self.peek(), Some(Tok::Cast)) {
            self.next();
            let ty = self.parse_cast_target()?;
            term = Term::Cast {
                value: Box::new(term),
                ty,
            };
        }
        Ok(term)
    }

    /// Parse a `::type_name` cast target. The name may be schema-qualified
    /// (`pg_catalog.regclass`) or bare (`regclass`). Only targets ferrosa
    /// implements are accepted; anything else is refused **by name** — a cast
    /// that were parsed and then ignored would return a wrong answer while
    /// looking like it worked.
    fn parse_cast_target(&mut self) -> Result<CastTarget, ParseError> {
        let first = self.ident()?;
        let written = if matches!(self.peek(), Some(Tok::Dot)) {
            self.next();
            format!("{first}.{}", self.ident()?)
        } else {
            first
        };
        match written.to_ascii_lowercase().as_str() {
            "regclass" | "pg_catalog.regclass" => Ok(CastTarget::Regclass),
            _ => Err(ParseError::UnsupportedCast(written)),
        }
    }

    /// Fail loud on a `CAST(x AS t)` call. ferrosa implements the `::` form only,
    /// and refusing it by name beats mis-parsing `CAST` as a column named `CAST`.
    fn reject_cast_call(&mut self) -> Result<(), ParseError> {
        if matches!(self.peek(), Some(Tok::Ident(w)) if w.eq_ignore_ascii_case("CAST"))
            && matches!(self.toks.get(self.pos + 1), Some(Tok::LParen))
        {
            return Err(ParseError::UnsupportedCastExpr);
        }
        Ok(())
    }

    /// An operand in a comparison: an aggregate `FUNC(...)` if an identifier
    /// whose uppercase name is a known aggregate is immediately followed by `(`,
    /// otherwise a plain column reference. (Mirrors `parse_select_item`.)
    fn parse_operand(&mut self) -> Result<Operand, ParseError> {
        self.reject_cast_call()?;
        if let Some(Tok::Ident(word)) = self.peek() {
            if is_aggregate_name(word) && matches!(self.toks.get(self.pos + 1), Some(Tok::LParen)) {
                let raw = word.clone();
                self.next(); // function name
                self.next(); // (
                let func = match aggregate_func(&raw) {
                    Some(f) => f,
                    // Recognised-but-unimplemented aggregate (I-MAPPABLE):
                    // refuse it BY NAME rather than mis-parse it as a column or
                    // approximate it.
                    None => return Err(ParseError::UnsupportedAggregate(raw)),
                };
                let arg = if matches!(self.peek(), Some(Tok::Star)) {
                    self.next();
                    AggArg::Star
                } else {
                    AggArg::Column(self.parse_column_ref()?)
                };
                self.expect(&Tok::RParen, ")")?;
                return Ok(Operand::Aggregate { func, arg });
            }
        }
        Ok(Operand::Column(self.parse_column_ref()?))
    }

    fn parse_cmp_op(&mut self) -> Result<CmpOp, ParseError> {
        match self.next() {
            Some(Tok::Eq) => Ok(CmpOp::Eq),
            Some(Tok::Ne) => Ok(CmpOp::Ne),
            Some(Tok::Lt) => Ok(CmpOp::Lt),
            Some(Tok::Le) => Ok(CmpOp::Le),
            Some(Tok::Gt) => Ok(CmpOp::Gt),
            Some(Tok::Ge) => Ok(CmpOp::Ge),
            Some(t) => Err(ParseError::Unexpected {
                expected: "comparison operator",
                found: format!("{t:?}"),
            }),
            None => Err(ParseError::UnexpectedEnd),
        }
    }

    pub(crate) fn parse_value(&mut self) -> Result<Value, ParseError> {
        // Typed literal: a type-keyword identifier immediately followed by a
        // string literal — `TIMESTAMP '2024-01-15 10:30:00'`, `DATE '2024-01-15'`,
        // `TIME '10:30:00'`, `INET '10.0.0.1'`, `NUMERIC '123.45'` (also `DECIMAL`).
        // This is how a typed value reaches a WHERE comparison against a
        // timestamp/date/time/inet/numeric column. We parse the string body into
        // the engine's value repr here so `sql_cmp` compares like-with-like.
        if let Some(Tok::Ident(w)) = self.peek() {
            if let Some(kind) = typed_literal_kind(w) {
                if let Some(Tok::Str(_)) = self.toks.get(self.pos + 1) {
                    self.next(); // type keyword
                    let Some(Tok::Str(body)) = self.next() else {
                        unreachable!("peeked a Str above");
                    };
                    return parse_typed_literal(kind, &body);
                }
            }
        }
        match self.next() {
            Some(Tok::Int(n)) => Ok(Value::Int(n)),
            Some(Tok::Float(f)) => Ok(Value::float(f)),
            Some(Tok::Str(s)) => Ok(Value::Text(s.into())),
            Some(Tok::Ident(w)) => match w.to_ascii_uppercase().as_str() {
                "TRUE" => Ok(Value::Bool(true)),
                "FALSE" => Ok(Value::Bool(false)),
                "NULL" => Ok(Value::Null),
                _ => Err(ParseError::Unexpected {
                    expected: "literal",
                    found: w,
                }),
            },
            Some(t) => Err(ParseError::Unexpected {
                expected: "literal",
                found: format!("{t:?}"),
            }),
            None => Err(ParseError::UnexpectedEnd),
        }
    }
}

/// A keyword that names a zero-argument value function which PostgreSQL accepts
/// **without** parentheses (`CURRENT_TIMESTAMP`, `CURRENT_DATE`, `CURRENT_TIME`).
/// pg_dump and pgbench emit these bare. `now()` is spelled with parentheses and
/// is handled separately; both map to the same function name here.
/// Wrap `value` in the cast `ty` names (see `Parser::parse_values_item`).
fn values_cast(value: ScalarValue, ty: TypeName) -> Result<ScalarValue, ParseError> {
    let regclass = !ty.array
        && ty.name == "regclass"
        && ty
            .schema
            .as_deref()
            .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog"));
    if regclass {
        return Ok(ScalarValue::Cast {
            value: Box::new(value),
            ty: CastTarget::Regclass,
        });
    }
    match crate::cast_target_type(&ty) {
        Some(column_type) => Ok(ScalarValue::TypeCast {
            value: Box::new(value),
            ty: column_type,
        }),
        None => Err(ParseError::UnsupportedCast(ty.name)),
    }
}

fn bare_value_function(upper: &str) -> bool {
    matches!(upper, "CURRENT_TIMESTAMP" | "CURRENT_DATE" | "CURRENT_TIME")
}

/// The kind of typed literal a leading keyword introduces (`TIMESTAMP '...'` etc).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TypedLiteral {
    Timestamp,
    Date,
    Time,
    Inet,
    Numeric,
}

/// Map an identifier to the typed-literal kind it introduces, if any
/// (case-insensitive). `DECIMAL` is an alias for `NUMERIC`.
pub(crate) fn typed_literal_kind(word: &str) -> Option<TypedLiteral> {
    match word.to_ascii_uppercase().as_str() {
        "TIMESTAMP" => Some(TypedLiteral::Timestamp),
        "DATE" => Some(TypedLiteral::Date),
        "TIME" => Some(TypedLiteral::Time),
        "INET" => Some(TypedLiteral::Inet),
        "NUMERIC" | "DECIMAL" => Some(TypedLiteral::Numeric),
        _ => None,
    }
}

/// Parse the string body of a typed literal into the engine's [`Value`] repr.
/// A malformed body is a parse error (fail loud — never silently a `Text`).
fn parse_typed_literal(kind: TypedLiteral, body: &str) -> Result<Value, ParseError> {
    let bad = || ParseError::Unexpected {
        expected: "valid typed literal body",
        found: body.to_string(),
    };
    match kind {
        TypedLiteral::Timestamp => {
            let s = body.trim();
            let naive = temporal::parse::first_naive_datetime(s, SQL_TIMESTAMP).ok_or_else(bad)?;
            Ok(Value::Timestamp(naive.timestamp_micros()))
        }
        TypedLiteral::Date => {
            let date = temporal::parse::date(body.trim(), formats::YMD).map_err(|_| bad())?;
            let days = date.days_since_epoch();
            Ok(Value::Date(i32::try_from(days).map_err(|_| bad())?))
        }
        TypedLiteral::Time => {
            let s = body.trim();
            let t = temporal::parse::time(s, formats::HMS_FRAC).map_err(|_| bad())?;
            let micros = t.nanos_since_midnight() / 1000;
            Ok(Value::Time(micros))
        }
        TypedLiteral::Inet => body
            .trim()
            .parse::<std::net::IpAddr>()
            .map(Value::Inet)
            .map_err(|_| bad()),
        TypedLiteral::Numeric => parse_numeric_literal(body.trim()),
    }
}

/// Parse a plain decimal string (`[+-]ddd[.ddd]`, no exponent) into a normalized
/// [`Value::Numeric`]. A malformed body is a parse error.
fn parse_numeric_literal(s: &str) -> Result<Value, ParseError> {
    use num_bigint::BigInt;
    let bad = || ParseError::Unexpected {
        expected: "decimal numeric literal",
        found: s.to_string(),
    };
    if s.is_empty() {
        return Err(bad());
    }
    let (sign, rest) = match s.strip_prefix('-') {
        Some(r) => (-1i8, r),
        None => (1i8, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_part, frac_part) = rest.split_once('.').unwrap_or((rest, ""));
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
        || (int_part.is_empty() && frac_part.is_empty())
    {
        return Err(bad());
    }
    let digits = format!("{int_part}{frac_part}");
    let magnitude = digits.parse::<BigInt>().map_err(|_| bad())?;
    let unscaled = if sign < 0 { -magnitude } else { magnitude };
    let scale = i32::try_from(frac_part.len()).map_err(|_| bad())?;
    Ok(Value::numeric(unscaled, scale))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recursive_union_rejects_unsupported_modifiers_before_streaming() {
        let prefix = "WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM x";
        for clause in [
            "ORDER BY 1",
            "LIMIT 10 OFFSET 1",
            "OFFSET 1",
            "LIMIT $1",
            "OFFSET $1",
            "FOR UPDATE",
        ] {
            let sql = format!("{prefix} {clause}) SELECT * FROM x");
            assert!(
                matches!(parse_statement(&sql), Err(ParseError::Unsupported(_))),
                "{clause}"
            );
        }
        parse_statement(&format!("{prefix}) SELECT * FROM x LIMIT 5")).unwrap();
    }

    #[test]
    fn parses_select_star_from_table() {
        let stmt = parse("SELECT * FROM users").unwrap();
        assert_eq!(stmt.projection, Projection::Star);
        assert_eq!(stmt.from.table, "users");
        assert!(stmt.from.schema.is_none() && stmt.join.is_none() && stmt.filter.is_none());
    }

    #[test]
    fn parses_schema_qualified_table_and_alias() {
        let stmt = parse("SELECT id FROM ks.users u").unwrap();
        assert_eq!(stmt.from.schema.as_deref(), Some("ks"));
        assert_eq!(stmt.from.table, "users");
        assert_eq!(stmt.from.alias.as_deref(), Some("u"));
        match stmt.projection {
            Projection::Items(items) => {
                assert_eq!(items.len(), 1);
                match &items[0] {
                    SelectItem::Column { col: c, .. } => {
                        assert_eq!(c.name, "id");
                        assert!(c.qualifier.is_none());
                    }
                    other => panic!("expected column, got {other:?}"),
                }
            }
            other => panic!("expected items, got {other:?}"),
        }
    }

    #[test]
    fn parses_qualified_projection_columns() {
        let stmt = parse("SELECT u.name, o.oid FROM users u").unwrap();
        match stmt.projection {
            Projection::Items(items) => {
                assert_eq!(
                    items[0],
                    SelectItem::Column {
                        col: ColumnRef {
                            qualifier: Some("u".into()),
                            name: "name".into()
                        },
                        alias: None
                    }
                );
                assert_eq!(
                    items[1],
                    SelectItem::Column {
                        col: ColumnRef {
                            qualifier: Some("o".into()),
                            name: "oid".into()
                        },
                        alias: None
                    }
                );
            }
            other => panic!("expected items, got {other:?}"),
        }
    }

    #[test]
    fn parses_inner_join_on_equality() {
        let stmt = parse("SELECT u.name FROM users u JOIN orders o ON u.id = o.uid").unwrap();
        let join = stmt.join.expect("join");
        assert_eq!(join.table.table, "orders");
        assert_eq!(join.table.alias.as_deref(), Some("o"));
        assert_eq!(
            join.left,
            ColumnRef {
                qualifier: Some("u".into()),
                name: "id".into()
            }
        );
        assert_eq!(
            join.right,
            ColumnRef {
                qualifier: Some("o".into()),
                name: "uid".into()
            }
        );
    }

    /// Unwrap a single `Compare` from a filter `Expr` for assertion ergonomics.
    fn as_compare(expr: &Expr) -> (&Operand, CmpOp, &Term) {
        match expr {
            Expr::Compare { left, op, value } => (left, *op, value),
            other => panic!("expected Compare, got {other:?}"),
        }
    }

    /// Unwrap the literal value of a comparison's term, panicking on a param.
    fn compare_literal(expr: &Expr) -> &Value {
        match as_compare(expr).2 {
            Term::Literal(v) => v,
            other => panic!("expected literal term, got {other:?}"),
        }
    }

    fn compare_column(expr: &Expr) -> &ColumnRef {
        match as_compare(expr).0 {
            Operand::Column(c) => c,
            other => panic!("expected column operand, got {other:?}"),
        }
    }

    #[test]
    fn parses_where_with_int_and_string_literals() {
        let int_stmt = parse("SELECT * FROM users u WHERE u.id = 1").unwrap();
        let f = int_stmt.filter.unwrap();
        assert_eq!(
            *compare_column(&f),
            ColumnRef {
                qualifier: Some("u".into()),
                name: "id".into()
            }
        );
        let (_, op, _) = as_compare(&f);
        assert_eq!(op, CmpOp::Eq);
        assert_eq!(*compare_literal(&f), Value::Int(1));

        let str_stmt = parse("SELECT * FROM users WHERE name = 'alice'").unwrap();
        let f = str_stmt.filter.unwrap();
        assert_eq!(*compare_literal(&f), Value::Text("alice".into()));
    }

    #[test]
    fn parses_typed_literals_in_where() {
        use num_bigint::BigInt;
        // TIMESTAMP literal.
        let ts =
            parse("SELECT id FROM events WHERE at >= TIMESTAMP '2024-01-15 10:30:00'").unwrap();
        match compare_literal(&ts.filter.unwrap()) {
            Value::Timestamp(_) => {}
            other => panic!("expected Timestamp literal, got {other:?}"),
        }
        // DATE literal resolves to the right day count (1970-01-02 == day 1).
        let d = parse("SELECT id FROM events WHERE on_day < DATE '1970-01-02'").unwrap();
        assert_eq!(*compare_literal(&d.filter.unwrap()), Value::Date(1));
        // TIME literal (1 second past midnight).
        let t = parse("SELECT id FROM events WHERE at_time > TIME '00:00:01'").unwrap();
        assert_eq!(*compare_literal(&t.filter.unwrap()), Value::Time(1_000_000));
        // INET literal.
        let inet = parse("SELECT id FROM events WHERE src = INET '10.0.0.1'").unwrap();
        assert_eq!(
            *compare_literal(&inet.filter.unwrap()),
            Value::Inet("10.0.0.1".parse().unwrap())
        );
        // NUMERIC literal (and DECIMAL alias).
        let n = parse("SELECT id FROM events WHERE amt > NUMERIC '1.5'").unwrap();
        assert_eq!(
            *compare_literal(&n.filter.unwrap()),
            Value::numeric(BigInt::from(15), 1)
        );
        let dec = parse("SELECT id FROM events WHERE amt > DECIMAL '2'").unwrap();
        assert_eq!(
            *compare_literal(&dec.filter.unwrap()),
            Value::numeric(BigInt::from(2), 0)
        );
    }

    #[test]
    fn malformed_typed_literal_is_a_parse_error() {
        assert!(parse("SELECT id FROM events WHERE at = TIMESTAMP 'not-a-time'").is_err());
        assert!(parse("SELECT id FROM events WHERE amt = NUMERIC '1.2.3'").is_err());
    }

    #[test]
    fn parses_parameter_placeholder_in_where() {
        let stmt = parse("SELECT * FROM users u WHERE u.id = $1").unwrap();
        let f = stmt.filter.unwrap();
        let (operand, op, term) = as_compare(&f);
        match operand {
            Operand::Column(c) => assert_eq!(c.name, "id"),
            other => panic!("expected column operand, got {other:?}"),
        }
        assert_eq!(op, CmpOp::Eq);
        assert_eq!(*term, Term::Param(1));
    }

    #[test]
    fn parses_multi_digit_and_distinct_parameter_indices() {
        let stmt = parse("SELECT * FROM t WHERE a = $1 AND b = $12").unwrap();
        match stmt.filter.unwrap() {
            Expr::And(l, r) => {
                assert_eq!(*as_compare(&l).2, Term::Param(1));
                assert_eq!(*as_compare(&r).2, Term::Param(12));
            }
            other => panic!("expected And, got {other:?}"),
        }
    }

    #[test]
    fn parameter_in_having_term() {
        let stmt =
            parse("SELECT region, COUNT(*) FROM t GROUP BY region HAVING COUNT(*) > $1").unwrap();
        let having = stmt.having.expect("having");
        assert_eq!(*as_compare(&having).2, Term::Param(1));
    }

    #[test]
    fn parses_full_m1_query() {
        let stmt =
            parse("SELECT u.name, o.oid FROM users u JOIN orders o ON u.id = o.uid WHERE u.id = 1")
                .unwrap();
        assert!(matches!(stmt.projection, Projection::Items(_)));
        assert!(stmt.join.is_some());
        assert!(stmt.filter.is_some());
    }

    #[test]
    fn parses_aggregates_in_select_list() {
        let stmt = parse("SELECT region, COUNT(*), SUM(amount) FROM sales").unwrap();
        match stmt.projection {
            Projection::Items(items) => {
                assert_eq!(items.len(), 3);
                assert_eq!(
                    items[0],
                    SelectItem::Column {
                        col: ColumnRef {
                            qualifier: None,
                            name: "region".into()
                        },
                        alias: None
                    }
                );
                assert_eq!(
                    items[1],
                    SelectItem::Aggregate {
                        func: AggFunc::Count,
                        arg: AggArg::Star,
                        alias: None
                    }
                );
                assert_eq!(
                    items[2],
                    SelectItem::Aggregate {
                        func: AggFunc::Sum,
                        arg: AggArg::Column(ColumnRef {
                            qualifier: None,
                            name: "amount".into()
                        }),
                        alias: None
                    }
                );
            }
            other => panic!("expected items, got {other:?}"),
        }
    }

    #[test]
    fn unsupported_aggregate_is_refused_by_name() {
        // I-MAPPABLE: an aggregate ferrosa does not implement is refused BY NAME
        // (0A000), never mis-parsed as a column or silently approximated. The
        // refusal fires during item parsing, before its argument is read, so the
        // argument's shape is irrelevant.
        let err = parse("SELECT string_agg(name) FROM users").unwrap_err();
        match err {
            ParseError::UnsupportedAggregate(name) => assert_eq!(name, "string_agg"),
            other => panic!("expected UnsupportedAggregate, got {other:?}"),
        }
        // An ordered-set / accumulating aggregate in HAVING is refused the same
        // way (the `parse_operand` path).
        let err =
            parse("SELECT count(*) FROM t GROUP BY k HAVING percentile_cont(0.5) > 1").unwrap_err();
        assert!(
            matches!(err, ParseError::UnsupportedAggregate(_)),
            "{err:?}"
        );

        // Positive control: a SUPPORTED aggregate still parses, proving the
        // refusal is not simply refusing every `FUNC(` in a select list.
        assert!(parse("SELECT sum(amount) FROM users").is_ok());
        assert!(parse("SELECT count(*) FROM users").is_ok());
    }

    #[test]
    fn column_named_like_aggregate_not_followed_by_paren_stays_column() {
        let stmt = parse("SELECT count FROM t").unwrap();
        match stmt.projection {
            Projection::Items(items) => assert_eq!(
                items[0],
                SelectItem::Column {
                    col: ColumnRef {
                        qualifier: None,
                        name: "count".into()
                    },
                    alias: None
                }
            ),
            other => panic!("expected items, got {other:?}"),
        }
    }

    #[test]
    fn parses_avg_aggregate() {
        let stmt = parse("SELECT AVG(amount) FROM t").unwrap();
        match stmt.projection {
            Projection::Items(items) => assert_eq!(
                items[0],
                SelectItem::Aggregate {
                    func: AggFunc::Avg,
                    arg: AggArg::Column(ColumnRef {
                        qualifier: None,
                        name: "amount".into()
                    }),
                    alias: None
                }
            ),
            other => panic!("expected items, got {other:?}"),
        }
    }

    #[test]
    fn parses_as_alias_on_an_aggregate_and_a_column() {
        // `AS n` names the output column of an aggregate; `AS label` of a plain
        // column. The alias attaches to the ITEM, not to the source column.
        let stmt = parse("SELECT count(*) AS n, pad AS label FROM t").unwrap();
        match stmt.projection {
            Projection::Items(items) => {
                assert_eq!(items.len(), 2);
                assert_eq!(
                    items[0],
                    SelectItem::Aggregate {
                        func: AggFunc::Count,
                        arg: AggArg::Star,
                        alias: Some("n".into())
                    }
                );
                assert_eq!(
                    items[1],
                    SelectItem::Column {
                        col: ColumnRef {
                            qualifier: None,
                            name: "pad".into()
                        },
                        alias: Some("label".into())
                    }
                );
                assert_eq!(items[0].alias(), Some("n"));
                assert_eq!(items[1].alias(), Some("label"));
            }
            other => panic!("expected items, got {other:?}"),
        }
    }

    #[test]
    fn parses_a_bare_alias_without_as_and_leaves_unaliased_items_none() {
        // PostgreSQL accepts `expr name` as well as `expr AS name`; an item with no
        // trailing identifier keeps `alias: None`.
        let stmt = parse("SELECT pad label, count(*) FROM t").unwrap();
        match stmt.projection {
            Projection::Items(items) => {
                assert_eq!(items.len(), 2);
                assert_eq!(items[0].alias(), Some("label"));
                assert_eq!(
                    items[0],
                    SelectItem::Column {
                        col: ColumnRef {
                            qualifier: None,
                            name: "pad".into()
                        },
                        alias: Some("label".into())
                    }
                );
                assert_eq!(items[1].alias(), None, "a bare `count(*)` is unaliased");
            }
            other => panic!("expected items, got {other:?}"),
        }
    }

    #[test]
    fn concatenation_is_an_expression_and_not_read_as_an_alias() {
        let stmt = parse("SELECT pad || 'x' FROM t").unwrap();
        let Projection::Items(items) = &stmt.projection else {
            panic!("expected items");
        };
        assert!(matches!(
            &items[0],
            SelectItem::Expr {
                expr: ScalarExpr::Binary {
                    op: BinOp::Concat,
                    ..
                },
                alias: None
            }
        ));
    }

    #[test]
    fn parses_float_literal_in_where() {
        let stmt = parse("SELECT * FROM t WHERE x = 1.5").unwrap();
        let f = stmt.filter.unwrap();
        assert_eq!(*compare_literal(&f), Value::float(1.5));
    }

    #[test]
    fn parses_float_literal_variants() {
        // Negative fractional.
        let a = parse("SELECT * FROM t WHERE x = -0.25").unwrap();
        assert_eq!(*compare_literal(&a.filter.unwrap()), Value::float(-0.25));
        // Trailing dot with no fractional digits.
        let b = parse("SELECT * FROM t WHERE x = 10.").unwrap();
        assert_eq!(*compare_literal(&b.filter.unwrap()), Value::float(10.0));
        // A plain integer (no dot) stays an Int.
        let c = parse("SELECT * FROM t WHERE x = 10").unwrap();
        assert_eq!(*compare_literal(&c.filter.unwrap()), Value::Int(10));
    }

    #[test]
    fn float_in_comparison_predicate() {
        let stmt = parse("SELECT * FROM t WHERE score > 3.5").unwrap();
        let f = stmt.filter.unwrap();
        let (_, op, _) = as_compare(&f);
        assert_eq!(op, CmpOp::Gt);
        assert_eq!(*compare_literal(&f), Value::float(3.5));
    }

    #[test]
    fn parses_where_and() {
        let stmt = parse("SELECT * FROM t WHERE a = 1 AND b = 2").unwrap();
        match stmt.filter.unwrap() {
            Expr::And(l, r) => {
                assert_eq!(compare_column(&l).name, "a");
                assert_eq!(compare_column(&r).name, "b");
            }
            other => panic!("expected And, got {other:?}"),
        }
    }

    #[test]
    fn parses_where_or() {
        let stmt = parse("SELECT * FROM t WHERE a = 1 OR b = 2").unwrap();
        assert!(matches!(stmt.filter.unwrap(), Expr::Or(_, _)));
    }

    #[test]
    fn parses_where_not() {
        let stmt = parse("SELECT * FROM t WHERE NOT a = 1").unwrap();
        match stmt.filter.unwrap() {
            Expr::Not(inner) => assert_eq!(compare_column(&inner).name, "a"),
            other => panic!("expected Not, got {other:?}"),
        }
    }

    #[test]
    fn and_binds_tighter_than_or() {
        // `a = 1 OR b = 2 AND c = 3` parses as `a OR (b AND c)`.
        let stmt = parse("SELECT * FROM t WHERE a = 1 OR b = 2 AND c = 3").unwrap();
        match stmt.filter.unwrap() {
            Expr::Or(l, r) => {
                assert_eq!(compare_column(&l).name, "a");
                assert!(matches!(*r, Expr::And(_, _)));
            }
            other => panic!("expected Or at top, got {other:?}"),
        }
    }

    #[test]
    fn parentheses_override_precedence() {
        // `(a = 1 OR b = 2) AND c = 3` parses as `(a OR b) AND c`.
        let stmt = parse("SELECT * FROM t WHERE (a = 1 OR b = 2) AND c = 3").unwrap();
        match stmt.filter.unwrap() {
            Expr::And(l, r) => {
                assert!(matches!(*l, Expr::Or(_, _)));
                assert_eq!(compare_column(&r).name, "c");
            }
            other => panic!("expected And at top, got {other:?}"),
        }
    }

    #[test]
    fn parses_distinct() {
        let stmt = parse("SELECT DISTINCT region FROM t").unwrap();
        assert!(stmt.distinct);
        let plain = parse("SELECT region FROM t").unwrap();
        assert!(!plain.distinct);
    }

    #[test]
    fn parses_having_with_aggregate_operand() {
        let stmt =
            parse("SELECT region, COUNT(*) FROM t GROUP BY region HAVING COUNT(*) > 1").unwrap();
        let having = stmt.having.expect("having");
        match having {
            Expr::Compare { left, op, value } => {
                assert_eq!(
                    left,
                    Operand::Aggregate {
                        func: AggFunc::Count,
                        arg: AggArg::Star
                    }
                );
                assert_eq!(op, CmpOp::Gt);
                assert_eq!(value, Term::Literal(Value::Int(1)));
            }
            other => panic!("expected Compare, got {other:?}"),
        }
    }

    #[test]
    fn having_after_group_by_before_order_by() {
        let stmt = parse(
            "SELECT region, SUM(amount) FROM t GROUP BY region \
             HAVING SUM(amount) > 100 ORDER BY 2 DESC",
        )
        .unwrap();
        assert!(stmt.having.is_some());
        assert_eq!(stmt.order_by.len(), 1);
    }

    #[test]
    fn parses_group_by() {
        let stmt = parse("SELECT region, COUNT(*) FROM sales GROUP BY region").unwrap();
        assert_eq!(stmt.group_by.len(), 1);
        assert_eq!(stmt.group_by[0].name, "region");
    }

    #[test]
    fn parses_order_by_default_and_explicit_dirs() {
        let stmt = parse("SELECT id FROM t ORDER BY id").unwrap();
        assert_eq!(stmt.order_by.len(), 1);
        assert_eq!(stmt.order_by[0].dir, SortDir::Asc);

        let stmt = parse("SELECT id FROM t ORDER BY a ASC, b DESC").unwrap();
        assert_eq!(stmt.order_by.len(), 2);
        assert_eq!(stmt.order_by[0].dir, SortDir::Asc);
        assert_eq!(stmt.order_by[1].dir, SortDir::Desc);
    }

    #[test]
    fn parses_order_by_ordinal() {
        let stmt = parse("SELECT region, COUNT(*) FROM t GROUP BY region ORDER BY 2 DESC").unwrap();
        assert_eq!(stmt.order_by[0].column.name, "2");
        assert_eq!(stmt.order_by[0].dir, SortDir::Desc);
    }

    #[test]
    fn parses_limit_and_offset_either_order() {
        let a = parse("SELECT id FROM t LIMIT 5 OFFSET 2").unwrap();
        assert_eq!(a.limit, Some(5));
        assert_eq!(a.offset, Some(2));

        let b = parse("SELECT id FROM t OFFSET 3 LIMIT 1").unwrap();
        assert_eq!(b.limit, Some(1));
        assert_eq!(b.offset, Some(3));

        let c = parse("SELECT id FROM t LIMIT 4").unwrap();
        assert_eq!(c.limit, Some(4));
        assert_eq!(c.offset, None);
    }

    #[test]
    fn parses_combined_full_query() {
        let stmt = parse(
            "SELECT region, COUNT(*) FROM sales WHERE amount > 0 \
             GROUP BY region ORDER BY 2 DESC LIMIT 10 OFFSET 1",
        )
        .unwrap();
        assert!(matches!(stmt.projection, Projection::Items(_)));
        assert!(stmt.filter.is_some());
        assert_eq!(stmt.group_by.len(), 1);
        assert_eq!(stmt.order_by.len(), 1);
        assert_eq!(stmt.limit, Some(10));
        assert_eq!(stmt.offset, Some(1));
    }

    #[test]
    fn keywords_are_case_insensitive() {
        let stmt = parse("select * from users").unwrap();
        assert_eq!(stmt.from.table, "users");
    }

    #[test]
    fn rejects_garbage() {
        assert!(parse("DELETE FROM users").is_err());
        assert!(parse("SELECT").is_err());
        assert!(parse("SELECT * FROM").is_err());
    }

    // ---- parse_statement: the Postgres-wire entry point ----

    #[test]
    fn parse_statement_routes_table_select() {
        assert!(matches!(
            parse_statement("SELECT id FROM users"),
            Ok(Statement::Select(_))
        ));
        assert!(matches!(
            parse_statement("SELECT * FROM users WHERE id = 1"),
            Ok(Statement::Select(_))
        ));
        assert!(matches!(
            parse_statement("SELECT COUNT(*) FROM users"),
            Ok(Statement::Select(_))
        ));
    }

    #[test]
    fn parse_statement_deallocate() {
        // The name form, the keyword form, and the noise word.
        assert_eq!(
            parse_statement("DEALLOCATE prep_1").unwrap(),
            Statement::Deallocate {
                name: Some("prep_1".into())
            }
        );
        assert_eq!(
            parse_statement("DEALLOCATE PREPARE prep_1").unwrap(),
            Statement::Deallocate {
                name: Some("prep_1".into())
            }
        );
        assert_eq!(
            parse_statement("deallocate all").unwrap(),
            Statement::Deallocate { name: None }
        );
        assert_eq!(
            parse_statement("DEALLOCATE PREPARE ALL").unwrap(),
            Statement::Deallocate { name: None }
        );
        // Unquoted identifiers fold to lower case (`ALL` is reserved, so it is
        // the keyword); a quoted one is taken literally.
        assert_eq!(
            parse_statement("DEALLOCATE Prep_1").unwrap(),
            Statement::Deallocate {
                name: Some("prep_1".into())
            }
        );
        assert_eq!(
            parse_statement("DEALLOCATE \"all\"").unwrap(),
            Statement::Deallocate {
                name: Some("all".into())
            }
        );
        assert_eq!(
            parse_statement("DEALLOCATE \"Mixed_Case\"").unwrap(),
            Statement::Deallocate {
                name: Some("Mixed_Case".into())
            }
        );
        // Junk after the target is a syntax error, as in PostgreSQL.
        assert!(parse_statement("DEALLOCATE ALL EXTRA").is_err());
        assert!(parse_statement("DEALLOCATE").is_err());
    }

    #[test]
    fn parse_statement_deallocate_prepare_is_a_statement_name() {
        // `PREPARE` is an unreserved keyword in PostgreSQL, so a trailing
        // `prepare` (with or without a semicolon) is the statement NAME, not
        // the optional noise word.
        assert_eq!(
            parse_statement("DEALLOCATE prepare").unwrap(),
            Statement::Deallocate {
                name: Some("prepare".into())
            }
        );
        assert_eq!(
            parse_statement("DEALLOCATE prepare;").unwrap(),
            Statement::Deallocate {
                name: Some("prepare".into())
            }
        );
        // `PREPARE prepare` is still the noise word followed by the name.
        assert_eq!(
            parse_statement("DEALLOCATE PREPARE prepare").unwrap(),
            Statement::Deallocate {
                name: Some("prepare".into())
            }
        );
        // `PREPARE ALL` still means "deallocate every statement".
        assert_eq!(
            parse_statement("DEALLOCATE PREPARE ALL;").unwrap(),
            Statement::Deallocate { name: None }
        );
        // A quoted `"prepare"` is still the exact name.
        assert_eq!(
            parse_statement("DEALLOCATE \"prepare\"").unwrap(),
            Statement::Deallocate {
                name: Some("prepare".into())
            }
        );
    }

    #[test]
    fn parse_statement_transaction_control() {
        assert_eq!(
            parse_statement("BEGIN").unwrap(),
            Statement::Begin { isolation: None }
        );
        assert_eq!(
            parse_statement("begin transaction").unwrap(),
            Statement::Begin { isolation: None }
        );
        assert_eq!(
            parse_statement("START TRANSACTION").unwrap(),
            Statement::Begin { isolation: None }
        );
        assert_eq!(parse_statement("COMMIT").unwrap(), Statement::Commit);
        assert_eq!(parse_statement("END").unwrap(), Statement::Commit);
        assert_eq!(parse_statement("ROLLBACK").unwrap(), Statement::Rollback);
        assert_eq!(parse_statement("ABORT").unwrap(), Statement::Rollback);
    }

    #[test]
    fn parse_statement_preserves_serializable_begin_mode() {
        assert_eq!(
            parse_statement("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap(),
            Statement::Begin {
                isolation: Some(IsolationLevel::Serializable)
            }
        );
        assert_eq!(
            parse_statement("START TRANSACTION ISOLATION LEVEL READ COMMITTED").unwrap(),
            Statement::Begin {
                isolation: Some(IsolationLevel::ReadCommitted)
            }
        );
        assert_eq!(
            parse_statement("BEGIN ISOLATION LEVEL REPEATABLE READ").unwrap(),
            Statement::Begin {
                isolation: Some(IsolationLevel::RepeatableRead)
            }
        );
        assert!(parse_statement("BEGIN ISOLATION LEVEL UNKNOWN").is_err());
    }

    #[test]
    fn parse_statement_literal_select() {
        assert_eq!(
            parse_statement("SELECT 1").unwrap(),
            Statement::SelectExprs(vec![ScalarItem {
                value: ScalarValue::Literal(Value::Int(1)),
                alias: None,
            }])
        );
        assert_eq!(
            parse_statement("SELECT 'hello'").unwrap(),
            Statement::SelectExprs(vec![ScalarItem {
                value: ScalarValue::Literal(Value::Text("hello".into())),
                alias: None,
            }])
        );
    }

    #[test]
    fn parse_statement_function_and_alias_select() {
        assert_eq!(
            parse_statement("SELECT version()").unwrap(),
            Statement::SelectExprs(vec![ScalarItem {
                value: ScalarValue::Func("VERSION".into()),
                alias: None,
            }])
        );
        assert_eq!(
            parse_statement("SELECT current_database() AS db, 1 AS one").unwrap(),
            Statement::SelectExprs(vec![
                ScalarItem {
                    value: ScalarValue::Func("CURRENT_DATABASE".into()),
                    alias: Some("db".into()),
                },
                ScalarItem {
                    value: ScalarValue::Literal(Value::Int(1)),
                    alias: Some("one".into()),
                },
            ])
        );
    }

    #[test]
    fn parse_statement_param_select() {
        assert_eq!(
            parse_statement("SELECT $1").unwrap(),
            Statement::SelectExprs(vec![ScalarItem {
                value: ScalarValue::Param(1),
                alias: None,
            }])
        );
    }

    #[test]
    fn parse_statement_insert() {
        let stmt = parse_statement("INSERT INTO demo.t (id, v) VALUES (1, 'x')").unwrap();
        match stmt {
            Statement::Insert(ins) => {
                assert_eq!(ins.table.schema.as_deref(), Some("demo"));
                assert_eq!(ins.table.table, "t");
                assert_eq!(ins.columns, vec!["id".to_string(), "v".to_string()]);
                assert_eq!(
                    ins.rows,
                    vec![vec![
                        ScalarValue::Literal(Value::Int(1)),
                        ScalarValue::Literal(Value::Text("x".into())),
                    ]]
                );
            }
            other => panic!("expected Insert, got {other:?}"),
        }
    }

    #[test]
    fn parse_statement_insert_with_params_and_unqualified_table() {
        let stmt = parse_statement("INSERT INTO t (a, b) VALUES ($1, $2)").unwrap();
        match stmt {
            Statement::Insert(ins) => {
                assert_eq!(ins.table.schema, None);
                assert_eq!(ins.table.table, "t");
                assert_eq!(
                    ins.rows,
                    vec![vec![ScalarValue::Param(1), ScalarValue::Param(2)]]
                );
            }
            other => panic!("expected Insert, got {other:?}"),
        }
    }

    #[test]
    fn insert_without_a_column_list_keeps_the_first_rows_width() {
        let Statement::Insert(ins) =
            parse_statement("INSERT INTO by_position VALUES ($1, $2), ($3, $4)").unwrap()
        else {
            panic!("expected INSERT")
        };
        assert!(ins.columns.is_empty());
        assert_eq!(ins.table.alias, None);
        assert_eq!(ins.rows.iter().map(Vec::len).collect::<Vec<_>>(), [2, 2]);
        assert!(parse_statement("INSERT INTO by_position VALUES ($1, $2), ($3)").is_err());
    }

    #[test]
    fn parse_statement_insert_rejects_arity_mismatch() {
        assert!(parse_statement("INSERT INTO t (a, b) VALUES (1)").is_err());
    }

    #[test]
    fn parse_statement_update() {
        let stmt =
            parse_statement("UPDATE demo.t SET v = 'x', n = 3 WHERE id = 1 AND ck = 2").unwrap();
        match stmt {
            Statement::Update(u) => {
                assert_eq!(u.table.schema.as_deref(), Some("demo"));
                assert_eq!(u.table.table, "t");
                assert_eq!(
                    u.assignments,
                    vec![
                        (
                            "v".to_string(),
                            SetExpr::Value(ScalarValue::Literal(Value::Text("x".into())))
                        ),
                        (
                            "n".to_string(),
                            SetExpr::Value(ScalarValue::Literal(Value::Int(3)))
                        ),
                    ]
                );
                assert_eq!(
                    u.where_eq,
                    vec![
                        ("id".to_string(), ScalarValue::Literal(Value::Int(1))),
                        ("ck".to_string(), ScalarValue::Literal(Value::Int(2))),
                    ]
                );
            }
            other => panic!("expected Update, got {other:?}"),
        }
    }

    #[test]
    fn parse_statement_update_with_params() {
        let stmt = parse_statement("UPDATE t SET v = $1 WHERE id = $2").unwrap();
        match stmt {
            Statement::Update(u) => {
                assert_eq!(
                    u.assignments,
                    vec![("v".to_string(), SetExpr::Value(ScalarValue::Param(1)))]
                );
                assert_eq!(u.where_eq, vec![("id".to_string(), ScalarValue::Param(2))]);
            }
            other => panic!("expected Update, got {other:?}"),
        }
    }

    /// A `SET c = c + 1` right-hand side is an arithmetic read-modify-write,
    /// `Binary{ Add, Column(c), Value(1) }`. Before this fix the statement died
    /// at LEX time with `bad token: +`, so the whole pgbench workload shape
    /// (`abalance = abalance + :delta`) was impossible.
    #[test]
    fn parse_update_set_column_plus_literal_is_arithmetic() {
        let stmt = parse_statement("UPDATE t SET c = c + 1 WHERE id = 1").unwrap();
        let Statement::Update(u) = stmt else {
            panic!("expected Update");
        };
        assert_eq!(
            u.assignments,
            vec![(
                "c".to_string(),
                SetExpr::Binary {
                    op: ArithOp::Add,
                    left: Box::new(SetExpr::Column(ColumnRef {
                        qualifier: None,
                        name: "c".into()
                    })),
                    right: Box::new(SetExpr::Value(ScalarValue::Literal(Value::Int(1)))),
                }
            )]
        );
        // The WHERE stays an equality pair on the key column.
        assert_eq!(
            u.where_eq,
            vec![("id".to_string(), ScalarValue::Literal(Value::Int(1)))]
        );
    }

    /// `*` binds tighter than `+`: `c + 2 * 3` is `c + (2 * 3)`, not `(c + 2) * 3`.
    /// The pgbench workloads use `+` (and custom ones use `*`), so precedence has
    /// to be the SQL one, not a right-fold.
    #[test]
    fn parse_update_set_arithmetic_precedence_and_parentheses() {
        let plus_mul = parse_statement("UPDATE t SET c = c + 2 * 3 WHERE id = 1").unwrap();
        let Statement::Update(u) = plus_mul else {
            panic!("expected Update");
        };
        assert_eq!(
            u.assignments[0].1,
            SetExpr::Binary {
                op: ArithOp::Add,
                left: Box::new(SetExpr::Column(ColumnRef {
                    qualifier: None,
                    name: "c".into()
                })),
                right: Box::new(SetExpr::Binary {
                    op: ArithOp::Mul,
                    left: Box::new(SetExpr::Value(ScalarValue::Literal(Value::Int(2)))),
                    right: Box::new(SetExpr::Value(ScalarValue::Literal(Value::Int(3)))),
                }),
            }
        );

        // Parentheses override precedence: `(c + 1) * 2`.
        let parens = parse_statement("UPDATE t SET c = (c + 1) * 2 WHERE id = 1").unwrap();
        let Statement::Update(u) = parens else {
            panic!("expected Update");
        };
        assert_eq!(
            u.assignments[0].1,
            SetExpr::Binary {
                op: ArithOp::Mul,
                left: Box::new(SetExpr::Binary {
                    op: ArithOp::Add,
                    left: Box::new(SetExpr::Column(ColumnRef {
                        qualifier: None,
                        name: "c".into()
                    })),
                    right: Box::new(SetExpr::Value(ScalarValue::Literal(Value::Int(1)))),
                }),
                right: Box::new(SetExpr::Value(ScalarValue::Literal(Value::Int(2)))),
            }
        );
    }

    /// `-` and `$N` in the SET expression: `c = c - $1`. A leading minus before a
    /// digit must still lex as ONE negative literal (`c = -5`), never as a
    /// subtraction from an implied zero.
    #[test]
    fn parse_update_set_minus_param_and_negative_literal() {
        let minus = parse_statement("UPDATE t SET c = c - $1 WHERE id = $2").unwrap();
        let Statement::Update(u) = minus else {
            panic!("expected Update");
        };
        assert_eq!(
            u.assignments[0].1,
            SetExpr::Binary {
                op: ArithOp::Sub,
                left: Box::new(SetExpr::Column(ColumnRef {
                    qualifier: None,
                    name: "c".into()
                })),
                right: Box::new(SetExpr::Value(ScalarValue::Param(1))),
            }
        );

        let negative = parse_statement("UPDATE t SET c = -5 WHERE id = 1").unwrap();
        let Statement::Update(u) = negative else {
            panic!("expected Update");
        };
        assert_eq!(
            u.assignments[0].1,
            SetExpr::Value(ScalarValue::Literal(Value::Int(-5))),
            "a leading minus binds to the number, not a subtraction"
        );
    }

    /// A plain constant SET is unchanged: it is still a `SetExpr::Value`, not an
    /// arithmetic node. This pins that the arithmetic grammar did not change the
    /// meaning of `SET b = 'yy'`.
    #[test]
    fn parse_update_set_plain_value_is_not_arithmetic() {
        let stmt = parse_statement("UPDATE t SET b = 'yy' WHERE id = 1").unwrap();
        let Statement::Update(u) = stmt else {
            panic!("expected Update");
        };
        assert_eq!(
            u.assignments[0].1,
            SetExpr::Value(ScalarValue::Literal(Value::Text("yy".into())))
        );
        assert!(!u.assignments[0].1.references_column());
    }

    #[test]
    fn parse_statement_delete() {
        let stmt = parse_statement("DELETE FROM demo.t WHERE id = 1 AND ck = 2").unwrap();
        match stmt {
            Statement::Delete(d) => {
                assert_eq!(d.table.schema.as_deref(), Some("demo"));
                assert_eq!(d.table.table, "t");
                assert_eq!(
                    d.where_eq,
                    vec![
                        ("id".to_string(), ScalarValue::Literal(Value::Int(1))),
                        ("ck".to_string(), ScalarValue::Literal(Value::Int(2))),
                    ]
                );
            }
            other => panic!("expected Delete, got {other:?}"),
        }
    }

    #[test]
    fn parse_statement_insert_returning_columns() {
        let stmt =
            parse_statement("INSERT INTO t (id, v) VALUES ($1, $2) RETURNING id, v").unwrap();
        match stmt {
            Statement::Insert(ins) => {
                assert_eq!(
                    ins.rows,
                    vec![vec![ScalarValue::Param(1), ScalarValue::Param(2)]]
                );
                assert_eq!(
                    ins.returning,
                    Some(Returning::Columns(vec!["id".to_string(), "v".to_string()]))
                );
            }
            other => panic!("expected Insert, got {other:?}"),
        }
    }

    #[test]
    fn parse_statement_insert_returning_star() {
        let stmt = parse_statement("INSERT INTO t (id) VALUES (1) RETURNING *").unwrap();
        match stmt {
            Statement::Insert(ins) => assert_eq!(ins.returning, Some(Returning::Star)),
            other => panic!("expected Insert, got {other:?}"),
        }
    }

    #[test]
    fn parse_statement_insert_no_returning_is_none() {
        let stmt = parse_statement("INSERT INTO t (id) VALUES (1)").unwrap();
        match stmt {
            Statement::Insert(ins) => assert_eq!(ins.returning, None),
            other => panic!("expected Insert, got {other:?}"),
        }
    }

    /// `RETURNING` on an UPDATE or DELETE is the general statement's: the
    /// keyed legacy executors cannot return rows.
    #[test]
    fn parse_statement_update_delete_returning() {
        use crate::ast::{DmlAction, Projection};
        let upd = parse_statement("UPDATE t SET v = $1 WHERE id = $2 RETURNING id").unwrap();
        match upd {
            Statement::Dml(d) => {
                assert!(matches!(&d.action, DmlAction::Update(sets) if sets.len() == 1));
                assert!(d.filter.is_some());
                assert!(matches!(&d.returning, Some(Projection::Items(items)) if items.len() == 1));
            }
            other => panic!("expected Dml, got {other:?}"),
        }
        let del = parse_statement("DELETE FROM t WHERE id = $1 RETURNING *").unwrap();
        match del {
            Statement::Dml(d) => {
                assert_eq!(d.action, DmlAction::Delete);
                assert_eq!(d.returning, Some(Projection::Star));
            }
            other => panic!("expected Dml, got {other:?}"),
        }
    }

    #[test]
    fn values_casts_resolve_to_engine_types_in_order() {
        use crate::types::ColumnType;
        let Statement::Insert(ins) = parse_statement(
            "INSERT INTO t (a, b, c, d) VALUES ($1, $4::timestamp, \
             '2024-01-01'::date::timestamp with time zone, 'x'::regclass)",
        )
        .unwrap() else {
            panic!("not an insert")
        };
        let row = &ins.rows[0];
        assert_eq!(row[0], ScalarValue::Param(1));
        assert_eq!(
            row[1],
            ScalarValue::TypeCast {
                value: Box::new(ScalarValue::Param(4)),
                ty: ColumnType::Timestamp,
            }
        );
        // Postfix casts apply left to right: the date cast first, then timestamptz.
        assert_eq!(
            row[2],
            ScalarValue::TypeCast {
                value: Box::new(ScalarValue::TypeCast {
                    value: Box::new(ScalarValue::Literal(Value::Text("2024-01-01".into()))),
                    ty: ColumnType::Date,
                }),
                ty: ColumnType::TimestampTz,
            }
        );
        assert_eq!(
            row[3],
            ScalarValue::Cast {
                value: Box::new(ScalarValue::Literal(Value::Text("x".into()))),
                ty: CastTarget::Regclass,
            }
        );
        assert!(row[1].references_param());
    }

    #[test]
    fn a_values_cast_to_an_unimplemented_type_is_refused_by_name() {
        let err = parse_statement("INSERT INTO t (a) VALUES ('1'::money)").unwrap_err();
        assert_eq!(err, ParseError::UnsupportedCast("money".to_string()));
    }

    #[test]
    fn insert_on_conflict_parses_both_actions() {
        let Statement::Insert(ins) =
            parse_statement("INSERT INTO t (id) VALUES (1) ON CONFLICT DO NOTHING").unwrap()
        else {
            panic!("not an insert")
        };
        assert_eq!(
            ins.on_conflict,
            Some(OnConflict {
                target: vec![],
                action: ConflictAction::Nothing
            })
        );
        let Statement::Insert(ins) = parse_statement(
            "INSERT INTO t (a, b, n) VALUES (1, 2, 3) ON CONFLICT (a, b) \
             DO UPDATE SET n = t.n + EXCLUDED.n RETURNING a",
        )
        .unwrap() else {
            panic!("not an insert")
        };
        let oc = ins.on_conflict.expect("ON CONFLICT recorded");
        assert_eq!(oc.target, vec!["a".to_string(), "b".to_string()]);
        let ConflictAction::Update(sets) = oc.action else {
            panic!("DO UPDATE")
        };
        assert_eq!(sets.len(), 1);
        assert_eq!(sets[0].0, "n");
        assert!(ins.returning.is_some());
    }

    /// `DO UPDATE SET` values use the general scalar grammar: mbx-cache's
    /// `register_blob` (a `CASE` on a bound boolean, `now()`) parses.
    #[test]
    fn on_conflict_do_update_set_takes_general_expressions() {
        let Statement::Insert(ins) = parse_statement(
            "INSERT INTO namespace_blobs (namespace, algorithm, hash, size) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (namespace, algorithm, hash, size) DO UPDATE SET \
             created_at = CASE WHEN $5 THEN now() ELSE namespace_blobs.created_at END, \
             last_accessed_at = now()",
        )
        .unwrap() else {
            panic!("not an insert")
        };
        let action = ins.on_conflict.expect("ON CONFLICT recorded").action;
        let ConflictAction::Update(sets) = action else {
            panic!("DO UPDATE")
        };
        assert_eq!(sets.len(), 2);
        assert_eq!(sets[0].0, "created_at");
        assert!(
            matches!(sets[0].1, ScalarExpr::Case { operand: None, .. }),
            "{:?}",
            sets[0].1
        );
        assert!(
            matches!(&sets[1].1, ScalarExpr::Func { name, .. } if name.eq_ignore_ascii_case("now")),
            "{:?}",
            sets[1].1
        );
    }

    #[test]
    fn on_conflict_forms_without_semantics_here_are_refused_by_name() {
        for (sql, named) in [
            (
                "INSERT INTO t (id) VALUES (1) ON CONFLICT ON CONSTRAINT t_pkey DO NOTHING",
                "ON CONSTRAINT",
            ),
            (
                "INSERT INTO t (id) VALUES (1) ON CONFLICT (id) WHERE id > 0 DO NOTHING",
                "WHERE",
            ),
            (
                "INSERT INTO t (id, n) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = 3 WHERE t.n < 9",
                "WHERE",
            ),
        ] {
            let err = parse_statement(sql).expect_err(sql);
            assert!(err.to_string().contains(named), "{sql}: {err}");
        }
    }

    #[test]
    fn parse_statement_set_and_reset() {
        assert_eq!(
            parse_statement("SET client_encoding = 'UTF8'").unwrap(),
            Statement::Set {
                name: "client_encoding".into(),
                value: "UTF8".into(),
            }
        );
        assert_eq!(
            parse_statement("SET search_path TO public").unwrap(),
            Statement::Set {
                name: "search_path".into(),
                value: "public".into(),
            }
        );
        assert_eq!(
            parse_statement("RESET ALL").unwrap(),
            Statement::Reset { name: "ALL".into() }
        );
    }

    // ---- T-130: PG CREATE TABLE subset -------------------------------------

    /// PostgreSQL allows a table with no PRIMARY KEY. The parser reports that as an
    /// empty key rather than refusing the statement: supplying a synthetic key is the
    /// Postgres front-end's job, and refusing here is what stops `pgbench -i`.
    #[test]
    fn create_table_without_a_primary_key_reports_none_declared() {
        let stmt = create("CREATE TABLE pgbench_accounts (aid int, bid int, filler char(84))");
        assert!(
            stmt.primary_key.is_empty(),
            "none declared must be reported as none, not silently invented: {:?}",
            stmt.primary_key
        );
        assert_eq!(stmt.columns.len(), 3, "the user's own columns, untouched");
        assert!(
            stmt.columns.iter().all(|c| !c.primary_key),
            "no column is marked as a key when none was declared"
        );
    }

    /// `ALTER TABLE ... ADD PRIMARY KEY (...)`: the one ALTER form ferrosa accepts, and the
    /// step `pgbench -i` runs right after creating its tables without a key.
    #[test]
    fn alter_table_add_primary_key_parses() {
        let apk = |sql: &str| match parse_statement(sql) {
            Ok(Statement::AlterTable(a)) => match a.operation {
                crate::ast::AlterOperation::AddPrimaryKey(cols) => (a.table, cols),
                other => panic!("expected AddPrimaryKey for `{sql}`, got {other:?}"),
            },
            other => panic!("expected AlterTable for `{sql}`, got {other:?}"),
        };

        let (table, columns) = apk("ALTER TABLE t ADD PRIMARY KEY (a)");
        assert_eq!(table.table, "t");
        assert_eq!(table.schema, None);
        assert_eq!(columns, vec!["a".to_string()]);

        // Schema-qualified, a constraint name, multiple key columns, and ONLY: all accepted,
        // because all are things a client actually writes.
        let (table, columns) = apk("ALTER TABLE public.t ADD CONSTRAINT t_pkey PRIMARY KEY (a, b)");
        assert_eq!(table.schema.as_deref(), Some("public"));
        assert_eq!(table.table, "t");
        assert_eq!(columns, vec!["a".to_string(), "b".to_string()]);

        let (_, columns) = apk("ALTER TABLE ONLY t ADD PRIMARY KEY (a)");
        assert_eq!(columns, vec!["a".to_string()]);
    }

    /// `COPY <t> [(cols)] FROM STDIN [(options)]`. The payload is not part of the statement: it
    /// arrives afterwards as `CopyData` frames, which is why the connection loop drives it.
    #[test]
    fn copy_from_stdin_parses() {
        let copy = |sql: &str| match parse_statement(sql) {
            Ok(Statement::CopyFromStdin(c)) => *c,
            other => panic!("expected CopyFromStdin for `{sql}`, got {other:?}"),
        };

        // The bare form pgbench emits: every column, text format.
        let bare = copy("COPY pgbench_accounts FROM STDIN");
        assert_eq!(bare.table.table, "pgbench_accounts");
        assert_eq!(bare.columns, None, "no list means every column, in order");
        assert_eq!(bare.format, crate::ast::CopyFormatKind::Text);
        assert_eq!(
            bare.delimiter, None,
            "defaulted per format, not baked in here"
        );
        assert!(!bare.header);

        // A column list, schema qualification, and the parenthesised options.
        let full = copy(
            "COPY public.t (a, b) FROM STDIN WITH (FORMAT csv, HEADER, DELIMITER ';', NULL '')",
        );
        assert_eq!(full.table.schema.as_deref(), Some("public"));
        assert_eq!(full.columns, Some(vec!["a".to_string(), "b".to_string()]));
        assert_eq!(full.format, crate::ast::CopyFormatKind::Csv);
        assert_eq!(full.delimiter, Some(';'));
        assert_eq!(full.null.as_deref(), Some(""));
        assert!(full.header);

        // `WITH` and the option list are both optional.
        assert_eq!(
            copy("COPY t FROM STDIN (FORMAT csv)").format,
            crate::ast::CopyFormatKind::Csv
        );
    }

    /// `COPY ... TO` and an unknown option are refused by name, as COPY refusals. A client that
    /// asked for csv and silently got text would store garbage, so the option is not ignored; and
    /// a COPY refusal is never reported as an ALTER TABLE form.
    #[test]
    fn unsupported_copy_forms_are_refused_by_name() {
        for sql in [
            "COPY t TO STDOUT",
            "COPY t FROM STDIN (FORMAT binary)",
            "COPY t FROM STDIN (NOSUCHOPT)",
            "COPY t FROM STDIN (DELIMITER 'too long')",
            "COPY t FROM STDIN WITH CSV",
        ] {
            match parse_statement(sql) {
                Err(ParseError::UnsupportedCopy(form)) => {
                    assert!(
                        !form.is_empty(),
                        "{sql}: the refusal must say what is unsupported"
                    );
                    assert!(
                        !form.contains("ALTER TABLE"),
                        "{sql}: a COPY refusal must not name an ALTER TABLE form"
                    );
                }
                other => panic!("{sql} must be refused by name, got {other:?}"),
            }
        }
    }

    /// pgbench (`pgbench -i`) sends `copy pgbench_accounts from stdin with (freeze on)` for
    /// every ordinary table on PostgreSQL v14+. ferrosa has no frozen-row concept (an LSM has no
    /// heap pages), so the option is accepted-and-recorded as a no-op — but it IS accepted, and
    /// the value is kept on the statement rather than silently swallowed.
    #[test]
    fn copy_freeze_option_is_accepted_and_recorded() {
        let copy = |sql: &str| match parse_statement(sql) {
            Ok(Statement::CopyFromStdin(c)) => *c,
            other => panic!("FREEZE must be accepted, got {other:?}"),
        };

        // The exact statement pgbench emits. `freeze on` is recorded, not applied.
        let on = copy("copy pgbench_accounts from stdin with (freeze on)");
        assert_eq!(on.table.table, "pgbench_accounts");
        assert_eq!(
            on.freeze,
            Some(true),
            "`freeze on` must be RECORDED on the statement, not silently dropped"
        );
        // `FREEZE` alongside the applied options: the rest still take effect.
        let mixed = copy("COPY t FROM STDIN WITH (FORMAT csv, HEADER, freeze off)");
        assert_eq!(mixed.freeze, Some(false), "`freeze off` is recorded too");
        assert_eq!(mixed.format, crate::ast::CopyFormatKind::Csv);
        assert!(mixed.header);
        // Absent ⇒ recorded as absent, so the field distinguishes "not asked" from "asked off".
        assert_eq!(copy("COPY t FROM STDIN").freeze, None);
    }

    /// The negative control for `FREEZE`: the accepted set is not widened. Any other COPY option
    /// is refused BY NAME, and the refusal is reported as a COPY option — never as an ALTER TABLE
    /// form (which is what `ParseError::UnsupportedAlter` means and still says).
    #[test]
    fn unknown_copy_option_is_refused_by_name_and_not_as_an_alter_table_form() {
        let err = parse_statement("COPY t FROM STDIN (NOSUCHOPT)").expect_err("must be refused");
        assert!(
            matches!(err, ParseError::UnsupportedCopy(_)),
            "an unknown COPY option must be a COPY refusal, got {err:?}"
        );
        let message = err.to_string();
        assert!(
            message.contains("NOSUCHOPT"),
            "the refusal must name the option: {message}"
        );
        assert!(
            message.contains("COPY option"),
            "the client must be told it was a COPY option: {message}"
        );
        assert!(
            !message.contains("ALTER TABLE"),
            "a COPY option must never be reported as an ALTER TABLE form: {message}"
        );

        // A bad option VALUE is likewise a COPY-option refusal, named.
        let bad_value = parse_statement("COPY t FROM STDIN (FORMAT binary)")
            .expect_err("must be refused")
            .to_string();
        assert!(
            bad_value.contains("FORMAT") && bad_value.to_ascii_lowercase().contains("binary"),
            "the FORMAT value refusal names both: {bad_value}"
        );
        assert!(
            !bad_value.contains("ALTER TABLE"),
            "not an ALTER TABLE form: {bad_value}"
        );
    }

    /// `ADD COLUMN` and `DROP COLUMN` map straight onto the schema layer's `TableUpdates`, so
    /// they are implemented rather than refused. `COLUMN` is optional, as in Postgres.
    #[test]
    fn alter_table_add_and_drop_column_parse() {
        let add = |sql: &str| match parse_statement(sql) {
            Ok(Statement::AlterTable(a)) => match a.operation {
                crate::ast::AlterOperation::AddColumn(def) => def,
                other => panic!("expected AddColumn for `{sql}`, got {other:?}"),
            },
            other => panic!("expected AlterTable for `{sql}`, got {other:?}"),
        };
        assert_eq!(add("ALTER TABLE t ADD COLUMN c int").name, "c");
        assert_eq!(add("ALTER TABLE t ADD c int").name, "c");
        assert!(add("ALTER TABLE t ADD COLUMN c int NOT NULL").not_null);

        let drop = |sql: &str| match parse_statement(sql) {
            Ok(Statement::AlterTable(a)) => match a.operation {
                crate::ast::AlterOperation::DropColumn(name) => name,
                other => panic!("expected DropColumn for `{sql}`, got {other:?}"),
            },
            other => panic!("expected AlterTable for `{sql}`, got {other:?}"),
        };
        assert_eq!(drop("ALTER TABLE t DROP COLUMN c"), "c");
        assert_eq!(drop("ALTER TABLE t DROP c"), "c");
    }

    /// Adding a PRIMARY KEY as a column constraint would be a second way to say
    /// `ADD PRIMARY KEY`, with its own idea of order and the storage key. Refused, not guessed.
    #[test]
    fn add_column_with_an_inline_primary_key_is_refused() {
        match parse_statement("ALTER TABLE t ADD COLUMN c int PRIMARY KEY") {
            Err(ParseError::UnsupportedAlter(form)) => assert!(form.contains("ADD PRIMARY KEY")),
            other => panic!("must be refused by name, got {other:?}"),
        }
    }

    /// Every other `ALTER TABLE` is refused BY NAME. Parsing one loosely would let a client
    /// believe a change took effect that never ran.
    #[test]
    fn other_alter_forms_are_refused_by_name() {
        for sql in [
            "ALTER TABLE t RENAME TO u",
            // `ALTER COLUMN c TYPE t` now parses; the front end applies a same-type no-op and
            // refuses a real type change by name (0A000).
            "ALTER TABLE t ALTER COLUMN c TYPE bigint USING c::bigint",
            "ALTER INDEX i RENAME TO j",
        ] {
            match parse_statement(sql) {
                Err(ParseError::UnsupportedAlter(form)) => {
                    assert!(
                        !form.is_empty(),
                        "{sql}: the refusal must say what is unsupported"
                    );
                }
                other => panic!("{sql} must be refused as an unsupported ALTER, got {other:?}"),
            }
        }
    }

    fn create(sql: &str) -> crate::ast::CreateTableStmt {
        match parse_statement(sql) {
            Ok(Statement::CreateTable(c)) => *c,
            other => panic!("expected CreateTable for `{sql}`, got {other:?}"),
        }
    }

    fn refused(sql: &str) -> UnsupportedClause {
        match parse_statement(sql) {
            Err(ParseError::UnsupportedClause(c)) => c,
            other => panic!("expected UnsupportedClause for `{sql}`, got {other:?}"),
        }
    }

    #[test]
    fn pg_ddl_parse_create_table_ecto_subset() {
        use crate::ast::PgType;
        let c = create(
            r#"CREATE TABLE IF NOT EXISTS "users" ("id" uuid, "name" varchar(255) NOT NULL, "doc" jsonb, "n" numeric(10,2), "at" timestamp(0) NOT NULL, "big" bigint, "f" double precision, PRIMARY KEY ("id"))"#,
        );
        assert!(c.if_not_exists);
        assert_eq!(c.name.table, "users");
        assert_eq!(c.name.schema, None);
        assert_eq!(c.primary_key, vec!["id".to_string()]);
        let cols: Vec<(&str, PgType, bool)> = c
            .columns
            .iter()
            .map(|d| (d.name.as_str(), d.ty, d.not_null))
            .collect();
        let numeric = PgType::Numeric {
            precision: Some(10),
            scale: Some(2),
        };
        assert_eq!(
            cols,
            vec![
                ("id", PgType::Uuid, true),
                ("name", PgType::Varchar(Some(255)), true),
                ("doc", PgType::Jsonb, false),
                ("n", numeric, false),
                ("at", PgType::Timestamp, true),
                ("big", PgType::BigInt, false),
                ("f", PgType::DoublePrecision, false),
            ]
        );
    }

    #[test]
    fn create_table_slice_statement_inline_pk() {
        let c = create("CREATE TABLE t (id int PRIMARY KEY, doc jsonb)");
        assert!(!c.if_not_exists);
        assert_eq!(c.primary_key, vec!["id".to_string()]);
        assert!(c.columns[0].primary_key && c.columns[0].not_null);
        assert!(!c.columns[1].primary_key);
    }

    #[test]
    fn create_table_composite_pk_keeps_declaration_order() {
        let c = create(
            "CREATE TABLE public.t (a int, b text, c int, CONSTRAINT t_pkey PRIMARY KEY (b, a))",
        );
        assert_eq!(c.primary_key, vec!["b".to_string(), "a".to_string()]);
        assert_eq!(c.name.schema.as_deref(), Some("public"));
        assert!(c.columns[0].primary_key && c.columns[1].primary_key && !c.columns[2].primary_key);
    }

    #[test]
    fn json_parses_and_is_stored_as_jsonb() {
        use crate::ast::PgType;
        let c = create("CREATE TABLE t (id int PRIMARY KEY, a json, b JSONB)");
        assert_eq!(c.columns[1].ty, PgType::Json);
        assert_eq!(c.columns[1].ty.storage(), PgType::Jsonb);
        assert_eq!(c.columns[2].ty, PgType::Jsonb);
    }

    #[test]
    fn numeric_type_aliases_resolve_to_existing_types() {
        use crate::ast::PgType;
        let c = create("CREATE TABLE t (a float, b float(1), c float(24), d float(25), e float(53), f dec(7,2))");
        assert_eq!(c.columns[0].ty, PgType::DoublePrecision);
        assert_eq!(c.columns[1].ty, PgType::Real);
        assert_eq!(c.columns[2].ty, PgType::Real);
        assert_eq!(c.columns[3].ty, PgType::DoublePrecision);
        assert_eq!(c.columns[4].ty, PgType::DoublePrecision);
        assert_eq!(
            c.columns[5].ty,
            PgType::Numeric {
                precision: Some(7),
                scale: Some(2),
            }
        );
        for invalid in ["float(0)", "float(54)", "float(5,2)"] {
            assert!(parse_statement(&format!("CREATE TABLE t (a {invalid})")).is_err());
        }
    }

    #[test]
    fn timestamp_and_alias_type_spellings() {
        use crate::ast::PgType;
        let c = create(
            "CREATE TABLE t (a timestamp with time zone, b timestamp without time zone, c timestamptz, d character varying(10), e int4, f bool, g time, h decimal, i real, k smallint, PRIMARY KEY (e))",
        );
        let tys: Vec<PgType> = c.columns.iter().map(|d| d.ty).collect();
        let bare_numeric = PgType::Numeric {
            precision: None,
            scale: None,
        };
        assert_eq!(
            tys,
            vec![
                PgType::TimestampTz,
                PgType::Timestamp,
                PgType::TimestampTz,
                PgType::Varchar(Some(10)),
                PgType::Integer,
                PgType::Boolean,
                PgType::Time,
                bare_numeric,
                PgType::Real,
                PgType::SmallInt,
            ]
        );
    }

    #[test]
    fn pg_ddl_out_of_scope_clause_named_in_error() {
        // Each clause fails with a typed error whose message names it (D10);
        // the per-clause tests below pin the exact variant. `FOREIGN KEY` is no
        // longer in this list — it parses and is enforced (see the foreign-key tests),
        // and neither is an inline CHECK (`inline_checks_are_recorded_with_their_columns`).
        let cases = [
            ("CREATE TABLE t (id smallserial PRIMARY KEY)", "SERIAL"),
            ("CREATE TABLE other.t (id int PRIMARY KEY)", "schema"),
        ];
        for (sql, clause) in cases {
            let err = parse_statement(sql).expect_err(sql);
            assert!(
                matches!(err, ParseError::UnsupportedClause(_)),
                "{sql}: {err:?}"
            );
            assert!(err.to_string().contains(clause), "{err}");
        }
    }

    /// Parse an `ALTER TABLE` statement, asserting it is one.
    fn alter(sql: &str) -> crate::ast::AlterTableStmt {
        match parse_statement(sql) {
            Ok(Statement::AlterTable(a)) => *a,
            other => panic!("expected AlterTable for `{sql}`, got {other:?}"),
        }
    }

    #[test]
    fn foreign_key_table_constraint_is_parsed() {
        let c = create(
            "CREATE TABLE t (id int, o int, PRIMARY KEY (id), FOREIGN KEY (o) REFERENCES p)",
        );
        assert_eq!(c.foreign_keys.len(), 1, "one FK clause");
        let fk = &c.foreign_keys[0];
        assert_eq!(fk.name, None, "an unnamed table constraint");
        assert_eq!(fk.columns, vec!["o".to_string()]);
        assert_eq!(fk.parent.table, "p");
        assert_eq!(
            fk.parent_columns, None,
            "no referenced column list: it defaults to the parent's primary key"
        );
    }

    #[test]
    fn foreign_key_named_table_constraint_keeps_its_name_and_parent_columns() {
        let c = create(
            "CREATE TABLE t (id int, o int, PRIMARY KEY (id), \
             CONSTRAINT t_o_fkey FOREIGN KEY (o) REFERENCES p (id))",
        );
        let fk = &c.foreign_keys[0];
        assert_eq!(fk.name.as_deref(), Some("t_o_fkey"));
        assert_eq!(fk.parent_columns, Some(vec!["id".to_string()]));
    }

    #[test]
    fn foreign_key_column_references_is_parsed() {
        let c = create("CREATE TABLE t (id int PRIMARY KEY, o int REFERENCES p (id))");
        assert_eq!(c.foreign_keys.len(), 1);
        let fk = &c.foreign_keys[0];
        assert_eq!(fk.name, None, "a column REFERENCES is auto-named");
        assert_eq!(fk.columns, vec!["o".to_string()]);
        assert_eq!(fk.parent.table, "p");
        assert_eq!(fk.parent_columns, Some(vec!["id".to_string()]));
    }

    #[test]
    fn add_constraint_foreign_key_parses_with_and_without_a_referenced_column() {
        use crate::ast::AlterOperation;
        for (sql, expect_parent_cols) in [
            (
                "ALTER TABLE h ADD CONSTRAINT h_bid_fkey FOREIGN KEY (bid) REFERENCES b",
                None,
            ),
            (
                "ALTER TABLE h ADD CONSTRAINT h_bid_fkey FOREIGN KEY (bid) REFERENCES b (bid)",
                Some(vec!["bid".to_string()]),
            ),
        ] {
            let a = alter(sql);
            let AlterOperation::AddForeignKey(fk) = a.operation else {
                panic!("expected AddForeignKey for `{sql}`");
            };
            assert_eq!(fk.name.as_deref(), Some("h_bid_fkey"));
            assert_eq!(fk.columns, vec!["bid".to_string()]);
            assert_eq!(fk.parent.table, "b");
            assert_eq!(fk.parent_columns, expect_parent_cols);
        }
        // Without `CONSTRAINT <name>`, PostgreSQL auto-names it.
        let a = alter("ALTER TABLE h ADD FOREIGN KEY (bid) REFERENCES b");
        let AlterOperation::AddForeignKey(fk) = a.operation else {
            panic!("expected AddForeignKey");
        };
        assert_eq!(fk.name, None);
    }

    /// The exact five `FOREIGN KEY` statements `pgbench -i --foreign-keys` emits. Each omits the
    /// referenced-column list, so the referenced column defaults to the parent's primary key. The
    /// parser must accept every one — this is the grammar half of the acceptance; `ferrosa-postgres`
    /// proves they APPLY and are enforced.
    #[test]
    fn the_five_pgbench_foreign_keys_parse() {
        use crate::ast::AlterOperation;
        for (sql, child, parent) in [
            (
                "alter table pgbench_tellers  add constraint pgbench_tellers_bid_fkey  foreign key (bid) references pgbench_branches",
                "pgbench_tellers",
                "pgbench_branches",
            ),
            (
                "alter table pgbench_accounts add constraint pgbench_accounts_bid_fkey foreign key (bid) references pgbench_branches",
                "pgbench_accounts",
                "pgbench_branches",
            ),
            (
                "alter table pgbench_history  add constraint pgbench_history_bid_fkey  foreign key (bid) references pgbench_branches",
                "pgbench_history",
                "pgbench_branches",
            ),
            (
                "alter table pgbench_history  add constraint pgbench_history_tid_fkey  foreign key (tid) references pgbench_tellers",
                "pgbench_history",
                "pgbench_tellers",
            ),
            (
                "alter table pgbench_history  add constraint pgbench_history_aid_fkey  foreign key (aid) references pgbench_accounts",
                "pgbench_history",
                "pgbench_accounts",
            ),
        ] {
            let a = alter(sql);
            assert_eq!(a.table.table, child, "{sql}");
            let AlterOperation::AddForeignKey(fk) = a.operation else {
                panic!("expected AddForeignKey for `{sql}`");
            };
            assert_eq!(fk.parent.table, parent, "{sql}");
            assert_eq!(
                fk.parent_columns, None,
                "{sql}: no referenced-column list -> the parent's primary key"
            );
        }
    }

    #[test]
    fn add_primary_key_is_unchanged_by_the_foreign_key_grammar() {
        use crate::ast::AlterOperation;
        let a = alter("ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (a, b)");
        assert_eq!(
            a.operation,
            AlterOperation::AddPrimaryKey(vec!["a".to_string(), "b".to_string()])
        );
    }

    #[test]
    fn no_action_and_restrict_are_accepted_and_cascade_is_refused_by_name() {
        // Accepted: the default NO ACTION and its immediate equivalent RESTRICT.
        for sql in [
            "ALTER TABLE h ADD CONSTRAINT fk FOREIGN KEY (bid) REFERENCES b ON DELETE NO ACTION",
            "ALTER TABLE h ADD CONSTRAINT fk FOREIGN KEY (bid) REFERENCES b ON UPDATE NO ACTION",
            "ALTER TABLE h ADD CONSTRAINT fk FOREIGN KEY (bid) REFERENCES b ON DELETE RESTRICT",
            "ALTER TABLE h ADD CONSTRAINT fk FOREIGN KEY (bid) REFERENCES b ON DELETE NO ACTION \
             ON UPDATE RESTRICT NOT DEFERRABLE",
        ] {
            alter(sql);
        }
        // Refused by name: a client that asked to cascade must never get a NO ACTION
        // constraint silently in its place.
        for (sql, named) in [
            (
                "ALTER TABLE h ADD CONSTRAINT fk FOREIGN KEY (bid) REFERENCES b ON DELETE CASCADE",
                "ON DELETE CASCADE",
            ),
            (
                "ALTER TABLE h ADD CONSTRAINT fk FOREIGN KEY (bid) REFERENCES b ON DELETE SET NULL",
                "ON DELETE SET NULL",
            ),
            (
                "ALTER TABLE h ADD CONSTRAINT fk FOREIGN KEY (bid) REFERENCES b ON UPDATE SET DEFAULT",
                "ON UPDATE SET DEFAULT",
            ),
            (
                "ALTER TABLE h ADD CONSTRAINT fk FOREIGN KEY (bid) REFERENCES b DEFERRABLE",
                "DEFERRABLE",
            ),
            (
                "ALTER TABLE h ADD CONSTRAINT fk FOREIGN KEY (bid) REFERENCES b NOT VALID",
                "NOT VALID",
            ),
            (
                "CREATE TABLE t (o int REFERENCES p MATCH FULL)",
                "MATCH",
            ),
        ] {
            let err = parse_statement(sql).expect_err(sql);
            assert!(
                matches!(err, ParseError::UnsupportedAlter(_)),
                "{sql}: {err:?}"
            );
            assert!(
                err.to_string().contains(named),
                "the refusal must name the action: {sql}: {err}"
            );
        }
    }

    #[test]
    fn inline_checks_are_recorded_with_their_columns() {
        let t = create(
            "CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0), m int, \
             CONSTRAINT c CHECK (n < m), CHECK (m > 0))",
        );
        let got: Vec<_> = t
            .checks
            .iter()
            .map(|c| (c.name.as_deref(), c.columns.join(","), c.sql.as_str()))
            .collect();
        assert_eq!(
            got,
            vec![
                (None, "n".to_string(), "n > 0"),
                (Some("c"), "n,m".to_string(), "n < m"),
                (None, "m".to_string(), "m > 0"),
            ]
        );
    }

    #[test]
    fn check_on_add_column_and_inherit_forms_are_refused_by_name() {
        assert_eq!(
            refused("ALTER TABLE t ADD COLUMN n int CHECK (n > 0)"),
            UnsupportedClause::Check
        );
        for sql in [
            "CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0) NO INHERIT)",
            "CREATE TABLE t (id int PRIMARY KEY, n int, CHECK (n > 0) NOT VALID)",
        ] {
            assert!(parse_statement(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn smallserial_types_are_refused_by_name() {
        for ty in ["smallserial", "serial2"] {
            assert_eq!(
                refused(&format!("CREATE TABLE t (id {ty} PRIMARY KEY)")),
                UnsupportedClause::Serial,
                "{ty}"
            );
        }
    }

    #[test]
    fn default_expression_is_recorded() {
        // DEFAULT used to be refused (D10); it is now parsed with the general scalar grammar
        // and recorded as canonical SQL for the INSERT path.
        let c = create("CREATE TABLE t (id int PRIMARY KEY, at timestamp DEFAULT now())");
        assert_eq!(c.columns[1].default.as_deref(), Some("now()"));
        let c = create("CREATE TABLE t (id int PRIMARY KEY, n int DEFAULT 0)");
        assert_eq!(c.columns[1].default.as_deref(), Some("0"));
    }

    #[test]
    fn foreign_schema_is_refused_by_name() {
        assert_eq!(
            refused("CREATE TABLE other.t (id int PRIMARY KEY)"),
            UnsupportedClause::ForeignSchema
        );
    }

    #[test]
    fn unique_is_refused_by_name() {
        assert_eq!(
            refused("CREATE TABLE t (id int PRIMARY KEY, u int UNIQUE)"),
            UnsupportedClause::Unique
        );
        assert_eq!(
            refused("CREATE TABLE t (id int PRIMARY KEY, u int, UNIQUE (u))"),
            UnsupportedClause::Unique
        );
    }

    #[test]
    fn create_table_structural_errors_are_typed() {
        // An unknown simple type name (`a wibble`) now parses as a user-defined type name,
        // which the front end resolves and refuses with the same SQLSTATE (42704).
        let cases: [(&str, ParseError); 5] = [
            (
                "CREATE TABLE t (a int PRIMARY KEY, b int PRIMARY KEY)",
                ParseError::MultiplePrimaryKeys,
            ),
            (
                "CREATE TABLE t (a int PRIMARY KEY, PRIMARY KEY (a))",
                ParseError::MultiplePrimaryKeys,
            ),
            (
                "CREATE TABLE t (a int, a text, PRIMARY KEY (a))",
                ParseError::DuplicateColumn("a".into()),
            ),
            (
                "CREATE TABLE t (a int, PRIMARY KEY (z))",
                ParseError::UnknownPrimaryKeyColumn("z".into()),
            ),
            (
                "CREATE TABLE t (a time with time zone PRIMARY KEY)",
                ParseError::UnknownType("time with time zone".into()),
            ),
        ];
        for (sql, want) in cases {
            assert_eq!(parse_statement(sql), Err(want), "{sql}");
        }
    }

    /// PostgreSQL's fixed-length `char[(n)]` / `character[(n)]` and
    /// `character varying[(n)]` must parse. pgbench's own schema uses
    /// `filler char(84)`, so without this `pgbench -i` cannot create its tables.
    ///
    /// ferrosa stores `char(n)` as `varchar(n)` — UTF-8 text, NO blank padding.
    /// That is a deliberate, documented deviation: the type is accepted and stored
    /// faithfully as text, but `bpchar` padding semantics are not implemented.
    #[test]
    fn create_table_accepts_char_and_character_varying() {
        for sql in [
            "CREATE TABLE t (k int PRIMARY KEY, filler char(84))",
            "CREATE TABLE t (k int PRIMARY KEY, filler char)",
            "CREATE TABLE t (k int PRIMARY KEY, filler character(10))",
            "CREATE TABLE t (k int PRIMARY KEY, filler character varying(10))",
            "CREATE TABLE t (k int PRIMARY KEY, filler character varying)",
        ] {
            let got = parse_statement(sql);
            assert!(got.is_ok(), "{sql} must parse: {got:?}");
        }
    }

    // ---- CREATE TABLE ... WITH (storage parameters) — pgbench -i ----

    /// pgbench -i emits `... with (fillfactor=100)` on several of its tables. Before
    /// this clause parsed, `pgbench -i` stopped dead at:
    /// `ERROR: expected end of statement, found Ident("with")`. The statement below is
    /// verbatim from that run.
    #[test]
    fn create_table_with_fillfactor_parses_pgbench_statement() {
        let c = create(
            "create table pgbench_tellers(tid int not null,bid int,tbalance int,filler char(84)) with (fillfactor=100)",
        );
        assert_eq!(c.name.table, "pgbench_tellers");
        assert_eq!(
            c.storage_parameters,
            vec![("fillfactor".to_string(), "100".to_string())]
        );
        // Nothing else about CREATE TABLE changed: four columns, tid NOT NULL, no key.
        assert_eq!(c.columns.len(), 4);
        assert!(c.columns[0].not_null);
        assert!(c.primary_key.is_empty());
    }

    /// A multi-option list parses every option, in declaration order.
    #[test]
    fn create_table_with_multiple_options_keeps_order() {
        let c = create(
            "CREATE TABLE t (k int PRIMARY KEY) WITH (fillfactor=100, autovacuum_enabled=false)",
        );
        assert_eq!(
            c.storage_parameters,
            vec![
                ("fillfactor".to_string(), "100".to_string()),
                ("autovacuum_enabled".to_string(), "false".to_string()),
            ]
        );
    }

    /// The clause is optional and accepts every spacing a client writes: `WITH(...)`
    /// with no space, spaces around `=`, mixed case, a quoted-string value, and no
    /// clause at all.
    #[test]
    fn create_table_with_clause_spacing_and_value_forms() {
        // The clause absent leaves the parameter list empty.
        assert!(create("CREATE TABLE t (k int PRIMARY KEY)")
            .storage_parameters
            .is_empty());

        let cases = [
            (
                "CREATE TABLE t (k int PRIMARY KEY) WITH (fillfactor=100)",
                "100",
            ),
            (
                "CREATE TABLE t (k int PRIMARY KEY) WITH(fillfactor=100)",
                "100",
            ),
            (
                "CREATE TABLE t (k int PRIMARY KEY) with ( fillfactor = 100 )",
                "100",
            ),
            (
                "CREATE TABLE t (k int PRIMARY KEY) WITH (fillfactor='70')",
                "70",
            ),
        ];
        for (sql, want) in cases {
            let c = create(sql);
            assert_eq!(
                c.storage_parameters,
                vec![("fillfactor".to_string(), want.to_string())],
                "{sql}"
            );
        }
    }

    /// A table created with the clause is identical in every other respect to one
    /// created without it — only `storage_parameters` differs.
    #[test]
    fn create_table_with_clause_is_otherwise_identical() {
        let with = create("CREATE TABLE t (k int PRIMARY KEY, v text) WITH (fillfactor=100)");
        let without = create("CREATE TABLE t (k int PRIMARY KEY, v text)");
        let mut with_cleared = with.clone();
        with_cleared.storage_parameters.clear();
        assert_eq!(with_cleared, without);
    }

    /// An option outside the accepted set is refused by NAME — never parsed and
    /// dropped, which would let a client believe it configured something.
    #[test]
    fn create_table_refuses_unknown_storage_parameter_by_name() {
        for option in ["toast_tuple_target", "oids", "user_catalog_table", "wibble"] {
            let sql = format!("CREATE TABLE t (k int PRIMARY KEY) WITH ({option}=1)");
            let err = parse_statement(&sql).expect_err(&sql);
            assert!(
                matches!(&err, ParseError::UnsupportedStorageParameter(name) if name == option),
                "{sql}: expected a named refusal, got {err:?}"
            );
            assert!(err.to_string().contains(option), "{err}");
        }
    }

    /// The clause must be parenthesised; a bare `WITH fillfactor=100` is refused,
    /// not silently accepted as if the option were applied.
    #[test]
    fn create_table_bare_with_without_parentheses_is_refused() {
        let sql = "CREATE TABLE t (k int PRIMARY KEY) WITH fillfactor=100";
        assert!(parse_statement(sql).is_err(), "{sql} must not parse");
    }

    #[test]
    fn create_table_malformed_input_fails_loud() {
        let bad = [
            "CREATE TABLE",
            "CREATE TABLE t",
            "CREATE TABLE t (",
            "CREATE TABLE t ()",
            "CREATE TABLE t (a int PRIMARY KEY",
            "CREATE TABLE t (a int PRIMARY KEY) extra",
            // `CREATE INDEX i ON t (a)` is no longer malformed: it parses (W3, `pg_index`).
            "CREATE INDEX i ON t",
            "CREATE TABLE t (a varchar(x) PRIMARY KEY)",
            "CREATE TABLE \"t (a int PRIMARY KEY)",
        ];
        for sql in bad {
            assert!(parse_statement(sql).is_err(), "should reject `{sql}`");
        }
    }

    #[test]
    fn quoted_identifiers_preserve_case_and_are_never_keywords() {
        let c = create(r#"CREATE TABLE "Users" ("Id" int, "primary" text, PRIMARY KEY ("Id"))"#);
        assert_eq!(c.name.table, "Users");
        assert_eq!(c.columns[1].name, "primary");
    }

    // ---- DROP TABLE (pgbench -i / client reset) ----

    fn drop_tables(sql: &str) -> (bool, Vec<String>) {
        match parse_statement(sql) {
            Ok(Statement::DropTable(d)) => (
                d.if_exists,
                d.tables.iter().map(|t| t.table.clone()).collect(),
            ),
            other => panic!("expected DROP TABLE, got {other:?}"),
        }
    }

    #[test]
    fn parses_drop_table_if_exists_single() {
        let (if_exists, tables) = drop_tables("DROP TABLE IF EXISTS fprobe");
        assert!(if_exists);
        assert_eq!(tables, ["fprobe"]);
    }

    #[test]
    fn parses_drop_table_lists_every_named_table() {
        // pgbench -i emits exactly this: drop all four tables in one statement.
        let (if_exists, tables) = drop_tables(
            "DROP TABLE IF EXISTS pgbench_accounts, pgbench_branches, \
             pgbench_history, pgbench_tellers",
        );
        assert!(if_exists);
        assert_eq!(
            tables,
            [
                "pgbench_accounts",
                "pgbench_branches",
                "pgbench_history",
                "pgbench_tellers"
            ]
        );
    }

    #[test]
    fn drop_table_without_if_exists_is_accepted_and_reports_it() {
        let (if_exists, tables) = drop_tables("drop table t");
        assert!(!if_exists, "IF EXISTS must not be assumed");
        assert_eq!(tables, ["t"]);
    }

    #[test]
    fn drop_table_preserves_schema_qualifier_when_present() {
        match parse_statement("DROP TABLE IF EXISTS public.t") {
            Ok(Statement::DropTable(d)) => {
                assert_eq!(d.tables[0].schema.as_deref(), Some("public"));
                assert_eq!(d.tables[0].table, "t");
            }
            other => panic!("expected DROP TABLE, got {other:?}"),
        }
    }

    #[test]
    fn drop_table_with_no_table_is_a_parse_error() {
        for sql in [
            "DROP TABLE",
            "DROP TABLE IF EXISTS",
            "DROP TABLE IF EXISTS a,",
        ] {
            assert!(
                parse_statement(sql).is_err(),
                "must reject `{sql}` rather than silently dropping nothing"
            );
        }
    }

    // ---- TRUNCATE / VACUUM / ANALYZE (pgbench reset + routine maintenance) ----

    /// The table names a `TRUNCATE` names, in order.
    fn truncate_tables(sql: &str) -> Vec<String> {
        match parse_statement(sql) {
            Ok(Statement::Truncate(t)) => t.tables.iter().map(|t| t.table.clone()).collect(),
            other => panic!("expected TRUNCATE, got {other:?}"),
        }
    }

    #[test]
    fn parses_truncate_with_and_without_the_table_keyword() {
        assert_eq!(
            truncate_tables("TRUNCATE pgbench_accounts"),
            ["pgbench_accounts"]
        );
        assert_eq!(truncate_tables("TRUNCATE TABLE t"), ["t"]);
    }

    #[test]
    fn parses_truncate_of_several_tables_and_keeps_the_schema_qualifier() {
        assert_eq!(truncate_tables("TRUNCATE TABLE public.a, b"), ["a", "b"]);
        match parse_statement("TRUNCATE public.t") {
            Ok(Statement::Truncate(t)) => {
                assert_eq!(t.tables[0].schema.as_deref(), Some("public"));
                assert_eq!(t.tables[0].table, "t");
            }
            other => panic!("expected TRUNCATE, got {other:?}"),
        }
    }

    #[test]
    fn truncate_with_no_table_is_a_parse_error() {
        for sql in ["TRUNCATE", "TRUNCATE TABLE", "TRUNCATE a,"] {
            assert!(
                parse_statement(sql).is_err(),
                "must reject `{sql}` rather than silently truncating nothing"
            );
        }
    }

    /// `TRUNCATE ... CASCADE` / `... RESTART IDENTITY` carry no meaning here
    /// (no foreign keys, no sequences), so a stray token is refused, not ignored.
    #[test]
    fn truncate_cascade_and_restart_identity_are_refused_by_name() {
        for sql in [
            "TRUNCATE t CASCADE",
            "TRUNCATE t RESTART IDENTITY",
            "TRUNCATE t CONTINUE IDENTITY",
            "TRUNCATE t RESTRICT",
        ] {
            assert!(
                parse_statement(sql).is_err(),
                "`{sql}` would silently ignore a modifier ferrosa cannot honour"
            );
        }
    }

    /// The `(full, analyze, table)` an accepted `VACUUM` parsed to.
    fn vacuum_parts(sql: &str) -> (bool, bool, Option<String>) {
        match parse_statement(sql) {
            Ok(Statement::Vacuum(v)) => (v.full, v.analyze, v.table.map(|t| t.table)),
            other => panic!("expected VACUUM, got {other:?}"),
        }
    }

    #[test]
    fn parses_vacuum_full_and_analyze_in_any_order() {
        assert_eq!(vacuum_parts("VACUUM"), (false, false, None));
        assert_eq!(vacuum_parts("VACUUM FULL"), (true, false, None));
        assert_eq!(vacuum_parts("VACUUM ANALYZE"), (false, true, None));
        assert_eq!(vacuum_parts("VACUUM FULL ANALYZE"), (true, true, None));
        assert_eq!(vacuum_parts("VACUUM ANALYZE FULL"), (true, true, None));
        assert_eq!(vacuum_parts("VACUUM ANALYSE"), (false, true, None));
        assert_eq!(
            vacuum_parts("VACUUM ANALYZE pgbench_accounts"),
            (false, true, Some("pgbench_accounts".into()))
        );
    }

    #[test]
    fn parses_standalone_analyze() {
        assert_eq!(
            parse_statement("ANALYZE").unwrap(),
            Statement::Analyze(crate::ast::AnalyzeStmt { table: None })
        );
        match parse_statement("ANALYSE t") {
            Ok(Statement::Analyze(a)) => {
                assert_eq!(a.table.as_ref().map(|t| t.table.as_str()), Some("t"));
            }
            other => panic!("expected ANALYZE, got {other:?}"),
        }
    }

    #[test]
    fn vacuum_parenthesised_option_list_is_refused() {
        // `VACUUM (VERBOSE) t` is out of the parsed subset: the `(` would be read
        // as a table name and the following ident is then a stray token.
        assert!(parse_statement("VACUUM (VERBOSE) t").is_err());
    }

    // ---- multi-row INSERT + value functions (pg_dump / pgbench history) ----

    fn insert_rows(sql: &str) -> Vec<Vec<ScalarValue>> {
        match parse_statement(sql) {
            Ok(Statement::Insert(i)) => i.rows,
            other => panic!("expected INSERT, got {other:?}"),
        }
    }

    #[test]
    fn single_row_insert_is_one_row() {
        let rows = insert_rows("INSERT INTO t (a, b) VALUES (1, 'x')");
        assert_eq!(
            rows,
            vec![vec![
                ScalarValue::Literal(Value::Int(1)),
                ScalarValue::Literal(Value::Text("x".into()))
            ]]
        );
    }

    #[test]
    fn multi_row_insert_yields_every_row() {
        // pgbench's history load batches many rows in one statement.
        let rows = insert_rows("INSERT INTO t (a, b) VALUES (1, 2), (3, 4), (5, 6)");
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[2],
            vec![
                ScalarValue::Literal(Value::Int(5)),
                ScalarValue::Literal(Value::Int(6))
            ]
        );
    }

    #[test]
    fn insert_values_accept_now_function() {
        // pgbench_history.mtime is populated with now().
        let rows = insert_rows("INSERT INTO h (t, m) VALUES (1, now())");
        assert_eq!(
            rows[0],
            vec![
                ScalarValue::Literal(Value::Int(1)),
                ScalarValue::Func("NOW".into())
            ]
        );
    }

    #[test]
    fn insert_values_accept_bare_current_timestamp() {
        // pg_dump writes CURRENT_TIMESTAMP with no parentheses.
        let rows = insert_rows("INSERT INTO h (m) VALUES (CURRENT_TIMESTAMP)");
        assert_eq!(rows[0], vec![ScalarValue::Func("CURRENT_TIMESTAMP".into())]);
    }

    #[test]
    fn multi_row_insert_with_mismatched_arity_fails_loud() {
        // Every row must supply one value per named column; a short row is an error.
        assert!(parse_statement("INSERT INTO t (a, b) VALUES (1, 2), (3)").is_err());
    }

    // ---- `||` string concatenation in the SELECT list (pgbench init / census) ----

    fn scalar_items(sql: &str) -> Vec<ScalarItem> {
        match parse_statement(sql) {
            Ok(Statement::SelectExprs(items)) => items,
            other => panic!("expected an expression select, got {other:?}"),
        }
    }

    #[test]
    fn a_double_pipe_concatenation_parses_in_an_expression_select() {
        // RED before the token existed: the lexer had no token for `|`, so this
        // died with `bad token: |` before the parser ever ran.
        let items = scalar_items("SELECT 'a' || 'b' AS greeting");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].alias.as_deref(), Some("greeting"));
        assert_eq!(
            items[0].value,
            ScalarValue::Concat {
                left: Box::new(ScalarValue::Literal(Value::Text("a".into()))),
                right: Box::new(ScalarValue::Literal(Value::Text("b".into()))),
            }
        );
    }

    #[test]
    fn concatenation_nests_left_associatively_and_mixes_operands() {
        // `a || b || c` is `(a || b) || c`; operands may be literals, `$N` params
        // and zero-arg function calls. No `FROM`, so no ambiguous alias.
        let items = scalar_items("SELECT 'a' || $1 || current_database()");
        let ScalarValue::Concat { left, right } = &items[0].value else {
            panic!("expected a top-level concat, got {:?}", items[0].value);
        };
        assert_eq!(
            **left,
            ScalarValue::Concat {
                left: Box::new(ScalarValue::Literal(Value::Text("a".into()))),
                right: Box::new(ScalarValue::Param(1)),
            }
        );
        assert_eq!(**right, ScalarValue::Func("CURRENT_DATABASE".into()));
    }

    #[test]
    fn a_lone_pipe_is_still_a_bad_token() {
        // Negative control: `||` becomes one token, but a single `|` is still a
        // character the lexer has no token for and must keep failing loudly.
        let error = parse_statement("SELECT 'a' | 'b'").expect_err("a lone `|` must be refused");
        assert_eq!(
            error.to_string(),
            "bad token: |",
            "a lone pipe must still be `bad token: |`, not silently accepted"
        );
    }

    #[test]
    fn concatenation_over_a_from_relation_is_a_table_select() {
        // `||` over a FROM relation is a projected expression the general planner
        // evaluates; it is no longer read as a no-FROM expression select.
        for sql in [
            "SELECT name || '!' FROM t",
            "SELECT 'a' || 'b' FROM t",
            "SELECT count(*) || 'x' FROM t",
        ] {
            match parse_statement(sql) {
                Ok(Statement::Select(stmt)) => assert!(stmt.is_general(), "{sql}"),
                other => panic!("`{sql}` must be a table select, got {other:?}"),
            }
        }
    }

    // ---- `::` cast (`expr::type_name`) — pgbench's `$1::pg_catalog.regclass` ----

    #[test]
    fn the_pgbench_object_existence_query_parses_a_regclass_cast() {
        // RED before the `::` token existed: the lexer had no token for `:`, so the
        // query died with `bad token: :` before the parser ever ran. This is the
        // exact statement pgbench -i issues to check whether a table already exists.
        let stmt =
            parse("SELECT relkind FROM pg_catalog.pg_class WHERE oid=$1::pg_catalog.regclass")
                .expect("the pgbench object-existence query must parse");
        assert_eq!(stmt.from.schema.as_deref(), Some("pg_catalog"));
        assert_eq!(stmt.from.table, "pg_class");
        let filter = stmt.filter.expect("WHERE");
        let (_, op, value) = as_compare(&filter);
        assert_eq!(op, CmpOp::Eq);
        assert_eq!(
            *compare_column(&filter),
            ColumnRef {
                qualifier: None,
                name: "oid".into()
            }
        );
        // The cast is on the RHS term — `oid = ($1::regclass)` — so `::` binds
        // tighter than the comparison operator, which is the specification.
        assert_eq!(
            *value,
            Term::Cast {
                value: Box::new(Term::Param(1)),
                ty: CastTarget::Regclass,
            }
        );
    }

    #[test]
    fn a_bare_regclass_cast_is_the_same_target_as_the_schema_qualified_spelling() {
        let bare = parse("SELECT relkind FROM t WHERE oid = $1::regclass").expect("must parse");
        let qualified =
            parse("SELECT relkind FROM t WHERE oid = $1::pg_catalog.regclass").expect("must parse");
        assert_eq!(bare.filter, qualified.filter);
    }

    #[test]
    fn a_cast_binds_tighter_than_string_concatenation() {
        // `'a' || 'b'::regclass` is `'a' || ('b'::regclass)`: the postfix `::`
        // applies to the primary on its left, not to the whole concatenation.
        let items = scalar_items("SELECT 'a' || 'b'::regclass");
        let ScalarValue::Concat { left, right } = &items[0].value else {
            panic!("expected a top-level concat, got {:?}", items[0].value);
        };
        assert_eq!(**left, ScalarValue::Literal(Value::Text("a".into())));
        assert_eq!(
            **right,
            ScalarValue::Cast {
                value: Box::new(ScalarValue::Literal(Value::Text("b".into()))),
                ty: CastTarget::Regclass,
            }
        );
    }

    #[test]
    fn a_cast_target_is_recorded_exactly_as_written() {
        // A cast outside the legacy `regclass` term is a general expression; its
        // target is kept as written (schema included) so the planner can refuse a
        // type it does not implement BY NAME (see tests/scalar_expr.rs).
        for (sql, schema, name) in [
            ("SELECT relkind FROM t WHERE oid = $1::text", None, "text"),
            ("SELECT relkind FROM t WHERE oid = $1::int4", None, "int4"),
            (
                "SELECT relkind FROM t WHERE oid = $1::pg_catalog.regtype",
                Some("pg_catalog"),
                "regtype",
            ),
            (
                "SELECT relkind FROM t WHERE oid = $1::nowhere",
                None,
                "nowhere",
            ),
        ] {
            let stmt = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let Some(Expr::Scalar(cmp)) = stmt.filter else {
                panic!("{sql}: expected a general comparison");
            };
            let ScalarExpr::Binary { right, .. } = *cmp else {
                panic!("{sql}: expected a binary comparison");
            };
            let ScalarExpr::Cast { ty, .. } = *right else {
                panic!("{sql}: expected a cast on the right");
            };
            assert_eq!(ty.schema.as_deref(), schema, "{sql}");
            assert_eq!(ty.name, name, "{sql}");
        }
    }

    #[test]
    fn cast_function_syntax_is_a_cast_and_a_bare_cast_column_is_a_column() {
        let Statement::Select(stmt) = parse_statement("SELECT CAST(k AS text) FROM t").unwrap()
        else {
            panic!("expected a table select");
        };
        assert!(matches!(
            &stmt.projection,
            Projection::Items(items)
                if matches!(&items[0], SelectItem::Expr { expr: ScalarExpr::Cast { .. }, .. })
        ));
        // `CAST($1 AS regclass)` keeps the legacy regclass term the front end resolves.
        let stmt = parse("SELECT relkind FROM t WHERE oid = CAST($1 AS regclass)").unwrap();
        assert!(matches!(
            stmt.filter,
            Some(Expr::Compare {
                value: Term::Cast {
                    ty: CastTarget::Regclass,
                    ..
                },
                ..
            })
        ));
        assert!(parse("SELECT cast FROM t").is_ok());
    }

    #[test]
    fn a_lone_colon_is_still_a_bad_token() {
        // Negative control: `::` becomes one token, but a single `:` is still a
        // character the lexer has no token for and must keep failing loudly.
        let error = parse_statement("SELECT 'a' : 'b'").expect_err("a lone `:` must be refused");
        assert_eq!(
            error.to_string(),
            "bad token: :",
            "a lone colon must still be `bad token: :`, not silently accepted"
        );
    }

    // ---- scalar subqueries `( SELECT ... )` in the SELECT list ----

    /// Flatten a left-associative `||` tree into its operands, left to right.
    fn concat_operands(value: &ScalarValue) -> Vec<&ScalarValue> {
        match value {
            ScalarValue::Concat { left, right } => {
                let mut parts = concat_operands(left);
                parts.push(right);
                parts
            }
            other => vec![other],
        }
    }

    /// The `count(*)`-over-`table` a scalar subquery must be, or a panic naming
    /// what was found instead.
    fn count_star_table(value: &ScalarValue) -> &str {
        let ScalarValue::Subquery(stmt) = value else {
            panic!("expected a scalar subquery, got {value:?}");
        };
        assert!(
            matches!(
                &stmt.projection,
                Projection::Items(items)
                    if items.len() == 1
                        && matches!(
                            &items[0],
                            SelectItem::Aggregate { func: AggFunc::Count, arg: AggArg::Star, alias: None }
                        )
            ),
            "expected `count(*)`, got {:?}",
            stmt.projection
        );
        assert!(stmt.filter.is_none(), "the probe subquery has no WHERE");
        stmt.from.table.as_str()
    }

    #[test]
    fn a_scalar_subquery_parses_as_a_concatenation_operand_in_order() {
        // RED before the change: a leading `(` made this a table select, which
        // died `expected identifier, found `LParen``. Afterwards the three
        // subqueries parse as `||` operands, left to right, each `count(*)` over
        // its own relation — the pgbench census line.
        let items = scalar_items(
            "select (select count(*) from pgbench_accounts)||'|'||\
             (select count(*) from pgbench_tellers)||'|'||\
             (select count(*) from pgbench_branches)",
        );
        assert_eq!(items.len(), 1);
        let parts = concat_operands(&items[0].value);
        assert_eq!(parts.len(), 5, "three subqueries and two `|` literals");
        assert_eq!(
            [0, 2, 4]
                .iter()
                .map(|&i| count_star_table(parts[i]))
                .collect::<Vec<_>>(),
            ["pgbench_accounts", "pgbench_tellers", "pgbench_branches"],
            "the subqueries keep their written order"
        );
        for i in [1, 3] {
            assert_eq!(
                *parts[i],
                ScalarValue::Literal(Value::Text("|".into())),
                "the separators are the `|` literals, in order"
            );
        }
    }

    #[test]
    fn a_scalar_subquery_may_be_the_whole_select_item() {
        let items = scalar_items("SELECT (SELECT count(*) FROM t) AS n");
        assert_eq!(items[0].alias.as_deref(), Some("n"));
        assert_eq!(count_star_table(&items[0].value), "t");
    }

    #[test]
    fn a_parenthesised_scalar_is_a_general_expression_select() {
        // `SELECT (1)` is valid PostgreSQL: the scalar path does not read it, so
        // the general planner does (over one empty row), never something else.
        for sql in ["SELECT (1)", "SELECT ('a')"] {
            assert!(
                matches!(parse_statement(sql), Ok(Statement::Select(_))),
                "`{sql}` is a general select"
            );
        }
    }

    #[test]
    fn a_malformed_scalar_subquery_is_refused() {
        // Negative control: a subquery that is not a well-formed `( SELECT ... )`
        // fails loud — an unclosed paren, an extra paren, a dangling operator.
        for sql in [
            "SELECT (SELECT count(*) FROM t",
            "SELECT (SELECT count(*) FROM t))",
            "SELECT (SELECT count(*) FROM t) || ",
        ] {
            assert!(
                parse_statement(sql).is_err(),
                "`{sql}` is malformed and must be refused"
            );
        }
        // A FROM-less inner query is valid SQL and parses.
        assert!(parse_statement("SELECT (SELECT 1)").is_ok());
    }

    #[test]
    fn a_scalar_subquery_in_where_is_a_general_condition() {
        let Ok(Statement::Select(stmt)) = parse_statement("SELECT a FROM t WHERE k = (SELECT 1)")
        else {
            panic!("a subquery in WHERE parses");
        };
        assert!(matches!(stmt.filter, Some(Expr::Scalar(_))));
    }
}

#[cfg(test)]
mod timestamp_regression {
    use super::*;

    #[test]
    fn bare_timestamp_and_now_are_scalar_expressions() {
        for sql in [
            "SELECT CURRENT_TIMESTAMP, now()",
            "SELECT now(), current_timestamp AS started",
        ] {
            let Statement::SelectExprs(items) = parse_statement(sql).unwrap() else {
                panic!("expected scalar SELECT");
            };
            assert_eq!(items.len(), 2);
            assert!(items.iter().all(|item| matches!(&item.value, ScalarValue::Func(name) if name == "CURRENT_TIMESTAMP" || name == "NOW")));
        }
    }
}
