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

//! Token types for the Cypher lexer.

use crate::parser::error::Span;

/// A keyword recognized by the lexer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keyword {
    Match,
    Return,
    Where,
    Create,
    Delete,
    Detach,
    Set,
    Remove,
    Order,
    By,
    Limit,
    And,
    Or,
    Not,
    As,
    Asc,
    Desc,
    Distinct,
    True,
    False,
    Null,
    Is,
    Subscribe,
    Unsubscribe,
    Every,
    Delta,
    Merge,
    Optional,
    With,
    Union,
    All,
    Unwind,
    Exists,
    In,
    Call,
    Foreach,
    Load,
    Csv,
}

/// A token produced by the lexer.
#[derive(Debug, Clone, PartialEq)]
pub enum TokenKind<'input> {
    /// A recognized keyword.
    Keyword(Keyword),
    /// An identifier (variable or label name).
    Ident(&'input str),
    /// A single-quoted string literal (unescaped content).
    StringLit(String),
    /// An integer literal.
    Integer(i64),
    /// A floating-point literal.
    Float(f64),
    /// Query parameter: `$name`.
    Parameter(&'input str),

    // Punctuation
    LParen,   // (
    RParen,   // )
    LBracket, // [
    RBracket, // ]
    LBrace,   // {
    RBrace,   // }
    Colon,    // :
    Dot,      // .
    Comma,    // ,
    Eq,       // =
    Neq,      // <>
    Lt,       // <
    Gt,       // >
    LtEq,     // <=
    GtEq,     // >=
    Plus,     // +
    Minus,    // -
    Star,     // *
    Regex,
    Percent,
    Caret,
    Slash, // /
    Pipe,  // |

    // Relationship arrows
    ArrowRight,   // ->
    ArrowLeft,    // <-
    DashBracket,  // -[
    BracketDash,  // ]-
    BracketArrow, // ]->

    /// End of input.
    Eof,
}

/// A token with its source span.
#[derive(Debug, Clone, PartialEq)]
pub struct Token<'input> {
    pub kind: TokenKind<'input>,
    pub span: Span,
}
