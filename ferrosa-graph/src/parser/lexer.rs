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

//! Zero-allocation Cypher lexer.
//!
//! Tokenizes a Cypher query string, yielding `Token<'input>` values that
//! borrow directly from the source. Keywords are recognized via a `phf`
//! perfect-hash map at compile time.

use phf::phf_map;

use crate::parser::error::{ParseError, ParseResult, Span};
use crate::parser::token::{Keyword, Token, TokenKind};

/// Compile-time keyword map. Case-insensitive lookup is done by
/// uppercasing the candidate before lookup.
static KEYWORDS: phf::Map<&'static str, Keyword> = phf_map! {
    "MATCH" => Keyword::Match,
    "RETURN" => Keyword::Return,
    "WHERE" => Keyword::Where,
    "CREATE" => Keyword::Create,
    "DELETE" => Keyword::Delete,
    "DETACH" => Keyword::Detach,
    "SET" => Keyword::Set,
    "REMOVE" => Keyword::Remove,
    "ORDER" => Keyword::Order,
    "BY" => Keyword::By,
    "LIMIT" => Keyword::Limit,
    "AND" => Keyword::And,
    "OR" => Keyword::Or,
    "NOT" => Keyword::Not,
    "AS" => Keyword::As,
    "ASC" => Keyword::Asc,
    "DESC" => Keyword::Desc,
    "DISTINCT" => Keyword::Distinct,
    "TRUE" => Keyword::True,
    "FALSE" => Keyword::False,
    "NULL" => Keyword::Null,
    "IS" => Keyword::Is,
    "SUBSCRIBE" => Keyword::Subscribe,
    "UNSUBSCRIBE" => Keyword::Unsubscribe,
    "EVERY" => Keyword::Every,
    "DELTA" => Keyword::Delta,
    "MERGE" => Keyword::Merge,
    "OPTIONAL" => Keyword::Optional,
    "WITH" => Keyword::With,
    "UNION" => Keyword::Union,
    "ALL" => Keyword::All,
    "UNWIND" => Keyword::Unwind,
    "EXISTS" => Keyword::Exists,
    "IN" => Keyword::In,
    "CSV" => Keyword::Csv,
    "LOAD" => Keyword::Load,
    "FOREACH" => Keyword::Foreach,
    "CALL" => Keyword::Call,
};

/// Check if two token kinds match. For keywords, this compares the
/// specific keyword variant. For other token kinds, uses discriminant.
fn kind_matches(actual: &TokenKind<'_>, expected: &TokenKind<'_>) -> bool {
    match (actual, expected) {
        (TokenKind::Keyword(a), TokenKind::Keyword(b)) => a == b,
        _ => std::mem::discriminant(actual) == std::mem::discriminant(expected),
    }
}

/// Zero-allocation lexer for Cypher queries.
///
/// Yields `Token<'input>` values that borrow from the source string.
/// Maintains a byte offset cursor and supports peek/next.
///
/// `Clone` is cheap (a borrowed `&str`/`&[u8]`, a `usize`, and an optional
/// peeked token) and is used by the parser to snapshot/restore for bounded
/// lookahead where single-token `peek` is insufficient.
#[derive(Clone)]
pub struct Lexer<'input> {
    pub(crate) input: &'input str,
    bytes: &'input [u8],
    pos: usize,
    /// Peeked token, if any.
    peeked: Option<Token<'input>>,
}
/// The byte length of the UTF-8 character that starts with `lead`.
fn utf8_char_len(lead: u8) -> usize {
    match lead {
        0x00..=0x7F => 1,
        0xC0..=0xDF => 2,
        0xE0..=0xEF => 3,
        _ => 4,
    }
}

impl<'input> Lexer<'input> {
    /// Create a new lexer over the given input.
    pub fn new(input: &'input str) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            peeked: None,
        }
    }

    /// Peek at the next token without consuming it.
    pub fn peek(&mut self) -> ParseResult<&Token<'input>> {
        if self.peeked.is_none() {
            self.peeked = Some(self.advance()?);
        }
        Ok(self.peeked.as_ref().unwrap())
    }

    /// Consume and return the next token.
    pub fn next_token(&mut self) -> ParseResult<Token<'input>> {
        if let Some(tok) = self.peeked.take() {
            return Ok(tok);
        }
        self.advance()
    }

    /// Consume the next token and assert its kind matches.
    pub fn expect(&mut self, expected: &TokenKind<'_>) -> ParseResult<Token<'input>> {
        let tok = self.next_token()?;
        if kind_matches(&tok.kind, expected) {
            Ok(tok)
        } else {
            Err(ParseError::new(
                format!("expected {:?}, got {:?}", expected, tok.kind),
                tok.span,
            ))
        }
    }

    /// Consume the next token if it matches the given kind. Returns true
    /// if consumed.
    pub fn eat(&mut self, expected: &TokenKind<'_>) -> ParseResult<bool> {
        let tok = self.peek()?;
        if kind_matches(&tok.kind, expected) {
            self.next_token()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Current byte offset.
    pub fn pos(&self) -> usize {
        self.pos
    }

    /// Skip whitespace and comments.
    fn skip_whitespace(&mut self) {
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' {
                self.pos += 1;
            } else if b == b'/'
                && self.pos + 1 < self.bytes.len()
                && self.bytes[self.pos + 1] == b'/'
            {
                // Line comment: skip to end of line.
                self.pos += 2;
                while self.pos < self.bytes.len() && self.bytes[self.pos] != b'\n' {
                    self.pos += 1;
                }
            } else {
                break;
            }
        }
    }

    /// Advance the cursor and produce the next token.
    fn advance(&mut self) -> ParseResult<Token<'input>> {
        self.skip_whitespace();

        if self.pos >= self.bytes.len() {
            return Ok(Token {
                kind: TokenKind::Eof,
                span: Span {
                    start: self.pos,
                    end: self.pos,
                },
            });
        }

        let start = self.pos;
        let b = self.bytes[self.pos];

        match b {
            // Single-character tokens.
            b'(' => self.single(TokenKind::LParen, start),
            b')' => self.single(TokenKind::RParen, start),
            b'[' => self.single(TokenKind::LBracket, start),
            b'{' => self.single(TokenKind::LBrace, start),
            b'}' => self.single(TokenKind::RBrace, start),
            b':' => self.single(TokenKind::Colon, start),
            b'.' => self.single(TokenKind::Dot, start),
            b',' => self.single(TokenKind::Comma, start),
            b'+' => self.single(TokenKind::Plus, start),
            b'*' => self.single(TokenKind::Star, start),
            b'%' => self.single(TokenKind::Percent, start),
            b'^' => self.single(TokenKind::Caret, start),
            b'/' => self.single(TokenKind::Slash, start),
            b'|' => self.single(TokenKind::Pipe, start),

            // = or potential compound.
            b'=' if self.bytes.get(start + 1) == Some(&b'~') => {
                self.pos += 1;
                self.single(TokenKind::Regex, start)
            }
            b'=' => self.single(TokenKind::Eq, start),

            // < or <= or <> or <-
            b'<' => {
                self.pos += 1;
                if self.pos < self.bytes.len() {
                    match self.bytes[self.pos] {
                        b'=' => {
                            self.pos += 1;
                            Ok(Token {
                                kind: TokenKind::LtEq,
                                span: Span {
                                    start,
                                    end: self.pos,
                                },
                            })
                        }
                        b'>' => {
                            self.pos += 1;
                            Ok(Token {
                                kind: TokenKind::Neq,
                                span: Span {
                                    start,
                                    end: self.pos,
                                },
                            })
                        }
                        b'-' => {
                            self.pos += 1;
                            Ok(Token {
                                kind: TokenKind::ArrowLeft,
                                span: Span {
                                    start,
                                    end: self.pos,
                                },
                            })
                        }
                        _ => Ok(Token {
                            kind: TokenKind::Lt,
                            span: Span {
                                start,
                                end: self.pos,
                            },
                        }),
                    }
                } else {
                    Ok(Token {
                        kind: TokenKind::Lt,
                        span: Span {
                            start,
                            end: self.pos,
                        },
                    })
                }
            }

            // > or >=
            b'>' => {
                self.pos += 1;
                if self.pos < self.bytes.len() && self.bytes[self.pos] == b'=' {
                    self.pos += 1;
                    Ok(Token {
                        kind: TokenKind::GtEq,
                        span: Span {
                            start,
                            end: self.pos,
                        },
                    })
                } else {
                    Ok(Token {
                        kind: TokenKind::Gt,
                        span: Span {
                            start,
                            end: self.pos,
                        },
                    })
                }
            }

            // - can be: minus, -[ (dash-bracket), -> (arrow-right)
            b'-' => {
                self.pos += 1;
                if self.pos < self.bytes.len() {
                    match self.bytes[self.pos] {
                        b'[' => {
                            self.pos += 1;
                            Ok(Token {
                                kind: TokenKind::DashBracket,
                                span: Span {
                                    start,
                                    end: self.pos,
                                },
                            })
                        }
                        b'>' => {
                            self.pos += 1;
                            Ok(Token {
                                kind: TokenKind::ArrowRight,
                                span: Span {
                                    start,
                                    end: self.pos,
                                },
                            })
                        }
                        _ => Ok(Token {
                            kind: TokenKind::Minus,
                            span: Span {
                                start,
                                end: self.pos,
                            },
                        }),
                    }
                } else {
                    Ok(Token {
                        kind: TokenKind::Minus,
                        span: Span {
                            start,
                            end: self.pos,
                        },
                    })
                }
            }

            // ] or ]-> or ]-
            b']' => {
                self.pos += 1;
                if self.pos < self.bytes.len() && self.bytes[self.pos] == b'-' {
                    self.pos += 1;
                    if self.pos < self.bytes.len() && self.bytes[self.pos] == b'>' {
                        self.pos += 1;
                        Ok(Token {
                            kind: TokenKind::BracketArrow,
                            span: Span {
                                start,
                                end: self.pos,
                            },
                        })
                    } else {
                        Ok(Token {
                            kind: TokenKind::BracketDash,
                            span: Span {
                                start,
                                end: self.pos,
                            },
                        })
                    }
                } else {
                    Ok(Token {
                        kind: TokenKind::RBracket,
                        span: Span {
                            start,
                            end: self.pos,
                        },
                    })
                }
            }

            // String literal: 'text' with '' escape, or "text" with "" escape.
            b'\'' => self.lex_string(start, b'\''),
            b'"' => self.lex_string(start, b'"'),

            // Number: integer or float.
            b'0'..=b'9' => self.lex_number(start),

            // Parameter: $name.
            b'$' => self.lex_parameter(start),

            // Quoted ordinary identifiers bypass keyword recognition. Keep
            // separators out of labels until the AST models escaped names.
            b'`' => {
                self.pos += 1;
                while self.pos < self.bytes.len()
                    && (self.bytes[self.pos].is_ascii_alphanumeric()
                        || self.bytes[self.pos] == b'_')
                {
                    self.pos += 1;
                }
                if self.bytes.get(self.pos) != Some(&b'`') || self.pos == start + 1 {
                    return Err(ParseError::new(
                        "invalid quoted identifier",
                        Span {
                            start,
                            end: self.pos,
                        },
                    ));
                }
                let text = &self.input[start + 1..self.pos];
                self.pos += 1;
                Ok(Token {
                    kind: TokenKind::Ident(text),
                    span: Span {
                        start,
                        end: self.pos,
                    },
                })
            }
            // Identifier or keyword.
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => self.lex_ident_or_keyword(start),

            other => Err(ParseError::new(
                format!("unexpected character: '{}'", other as char),
                Span {
                    start,
                    end: start + 1,
                },
            )),
        }
    }

    fn single(&mut self, kind: TokenKind<'input>, start: usize) -> ParseResult<Token<'input>> {
        self.pos += 1;
        Ok(Token {
            kind,
            span: Span {
                start,
                end: self.pos,
            },
        })
    }

    fn lex_parameter(&mut self, start: usize) -> ParseResult<Token<'input>> {
        self.pos += 1; // skip '$'
        let name_start = self.pos;
        if self.pos >= self.bytes.len()
            || !matches!(self.bytes[self.pos], b'a'..=b'z' | b'A'..=b'Z' | b'_')
        {
            return Err(ParseError::new(
                "expected parameter name after '$'",
                Span {
                    start,
                    end: self.pos,
                },
            ));
        }
        self.pos += 1;
        while self.pos < self.bytes.len() {
            match self.bytes[self.pos] {
                b'a'..=b'z' | b'A'..=b'Z' | b'_' | b'0'..=b'9' => self.pos += 1,
                _ => break,
            }
        }
        let name = &self.input[name_start..self.pos];
        Ok(Token {
            kind: TokenKind::Parameter(name),
            span: Span {
                start,
                end: self.pos,
            },
        })
    }

    fn lex_string(&mut self, start: usize, quote: u8) -> ParseResult<Token<'input>> {
        self.pos += 1; // skip opening quote
                       // The input is UTF-8, so the literal is decoded as UTF-8 from the original
                       // str rather than rebuilt byte by byte. Pushing `b as char` mapped each
                       // continuation byte to a Latin-1 code point, so a non-ASCII literal came back
                       // mojibake and a query matching on it silently matched nothing.
        let mut s = String::new();
        // Byte offset of the run of ASCII bytes already pushed to `s`, so a
        // multi-byte character is copied as the exact bytes that encode it.
        let mut run_start = self.pos;
        loop {
            if self.pos >= self.bytes.len() {
                return Err(ParseError::new(
                    "unterminated string literal",
                    Span {
                        start,
                        end: self.pos,
                    },
                ));
            }
            let b = self.bytes[self.pos];
            if b == quote {
                let after = self.pos + 1;
                // Check for escaped quote ('' or "").
                if after < self.bytes.len() && self.bytes[after] == quote {
                    // A doubled quote is one literal quote inside the string.
                    s.push_str(&self.input[run_start..self.pos]);
                    s.push(quote as char);
                    self.pos = after + 1;
                    run_start = self.pos;
                } else {
                    // The closing quote ends the literal; its run is flushed once,
                    // below, with the end of the string.
                    self.pos = after;
                    break;
                }
            } else {
                // A multi-byte character is copied whole by extending `self.pos` past
                // its lead byte; the run is flushed once, at the end or at an escaped
                // quote, so nothing is pushed twice.
                self.pos += utf8_char_len(b);
            }
        }
        s.push_str(&self.input[run_start..self.pos.saturating_sub(1)]);
        Ok(Token {
            kind: TokenKind::StringLit(s),
            span: Span {
                start,
                end: self.pos,
            },
        })
    }

    fn lex_number(&mut self, start: usize) -> ParseResult<Token<'input>> {
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        // Check for decimal point.
        if self.pos < self.bytes.len()
            && self.bytes[self.pos] == b'.'
            && self.pos + 1 < self.bytes.len()
            && self.bytes[self.pos + 1].is_ascii_digit()
        {
            self.pos += 1; // skip dot
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            let text = &self.input[start..self.pos];
            let value: f64 = text.parse().map_err(|_| {
                ParseError::new(
                    format!("invalid float literal: {}", text),
                    Span {
                        start,
                        end: self.pos,
                    },
                )
            })?;
            Ok(Token {
                kind: TokenKind::Float(value),
                span: Span {
                    start,
                    end: self.pos,
                },
            })
        } else {
            let text = &self.input[start..self.pos];
            let value: i64 = text.parse().map_err(|_| {
                ParseError::new(
                    format!("invalid integer literal: {}", text),
                    Span {
                        start,
                        end: self.pos,
                    },
                )
            })?;
            Ok(Token {
                kind: TokenKind::Integer(value),
                span: Span {
                    start,
                    end: self.pos,
                },
            })
        }
    }

    fn lex_ident_or_keyword(&mut self, start: usize) -> ParseResult<Token<'input>> {
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b.is_ascii_alphanumeric() || b == b'_' {
                self.pos += 1;
            } else {
                break;
            }
        }
        let text = &self.input[start..self.pos];
        // Case-insensitive keyword lookup.
        let upper = text.to_ascii_uppercase();
        if let Some(&kw) = KEYWORDS.get(upper.as_str()) {
            Ok(Token {
                kind: TokenKind::Keyword(kw),
                span: Span {
                    start,
                    end: self.pos,
                },
            })
        } else {
            Ok(Token {
                kind: TokenKind::Ident(text),
                span: Span {
                    start,
                    end: self.pos,
                },
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lex_all(input: &str) -> Vec<TokenKind<'_>> {
        let mut lexer = Lexer::new(input);
        let mut tokens = vec![];
        loop {
            let tok = lexer.next_token().unwrap();
            if tok.kind == TokenKind::Eof {
                break;
            }
            tokens.push(tok.kind);
        }
        tokens
    }

    #[test]
    fn lex_keywords_case_insensitive() {
        let tokens = lex_all("MATCH match Match");
        assert_eq!(
            tokens,
            vec![
                TokenKind::Keyword(Keyword::Match),
                TokenKind::Keyword(Keyword::Match),
                TokenKind::Keyword(Keyword::Match),
            ]
        );
    }

    #[test]
    fn lex_identifiers() {
        let tokens = lex_all("foo bar_baz x1");
        assert_eq!(
            tokens,
            vec![
                TokenKind::Ident("foo"),
                TokenKind::Ident("bar_baz"),
                TokenKind::Ident("x1"),
            ]
        );
    }

    #[test]
    fn lex_string_literal() {
        let tokens = lex_all("'hello' 'it''s'");
        assert_eq!(
            tokens,
            vec![
                TokenKind::StringLit("hello".into()),
                TokenKind::StringLit("it's".into()),
            ]
        );
    }

    #[test]
    fn lex_numbers() {
        let tokens = lex_all("42 3.25");
        assert_eq!(
            tokens,
            vec![TokenKind::Integer(42), TokenKind::Float(3.25),]
        );
    }

    #[test]
    fn lex_operators_and_punctuation() {
        let tokens = lex_all("( ) { } [ : . , = <> < > <= >=");
        assert_eq!(
            tokens,
            vec![
                TokenKind::LParen,
                TokenKind::RParen,
                TokenKind::LBrace,
                TokenKind::RBrace,
                TokenKind::LBracket,
                TokenKind::Colon,
                TokenKind::Dot,
                TokenKind::Comma,
                TokenKind::Eq,
                TokenKind::Neq,
                TokenKind::Lt,
                TokenKind::Gt,
                TokenKind::LtEq,
                TokenKind::GtEq,
            ]
        );
    }

    #[test]
    fn lex_relationship_arrows() {
        let tokens = lex_all("-[ ]-> <- ]-");
        assert_eq!(
            tokens,
            vec![
                TokenKind::DashBracket,
                TokenKind::BracketArrow,
                TokenKind::ArrowLeft,
                TokenKind::BracketDash,
            ]
        );
    }

    #[test]
    fn lex_node_edge_pattern() {
        // (a)-[:KNOWS]->(b)
        let tokens = lex_all("(a)-[:KNOWS]->(b)");
        assert_eq!(
            tokens,
            vec![
                TokenKind::LParen,
                TokenKind::Ident("a"),
                TokenKind::RParen,
                TokenKind::DashBracket,
                TokenKind::Colon,
                TokenKind::Ident("KNOWS"),
                TokenKind::BracketArrow,
                TokenKind::LParen,
                TokenKind::Ident("b"),
                TokenKind::RParen,
            ]
        );
    }

    #[test]
    fn lex_skips_line_comments() {
        let tokens = lex_all("MATCH // comment\nRETURN");
        assert_eq!(
            tokens,
            vec![
                TokenKind::Keyword(Keyword::Match),
                TokenKind::Keyword(Keyword::Return),
            ]
        );
    }

    #[test]
    fn keyword_merge_round_trips() {
        let tokens = lex_all("MERGE merge Merge");
        assert_eq!(
            tokens,
            vec![
                TokenKind::Keyword(Keyword::Merge),
                TokenKind::Keyword(Keyword::Merge),
                TokenKind::Keyword(Keyword::Merge),
            ]
        );
    }

    #[test]
    fn lex_unterminated_string_error() {
        let mut lexer = Lexer::new("'oops");
        let err = lexer.next_token().unwrap_err();
        assert!(err.message.contains("unterminated"));
    }

    /// A non-ASCII character in a Cypher string literal must survive lexing.
    ///
    /// The scanner walked `bytes` and pushed each one with `b as char`, which maps a
    /// UTF-8 continuation byte to a Latin-1 code point: `'Alicia'` with an accent came
    /// back mojibake, and any query matching on that label silently matched nothing.
    /// The bytes are UTF-8, so the scanner must decode them as UTF-8.
    ///
    /// RED as written: the decoded literal is not the one written.
    #[test]
    fn a_non_ascii_string_literal_survives_lexing() {
        let mut lexer = Lexer::new("'Alicía'");
        match lexer.next_token().expect("lex") {
            Token {
                kind: TokenKind::StringLit(s),
                ..
            } => {
                assert_eq!(
                    s, "Alicía",
                    "the literal decodes as the UTF-8 that was written"
                )
            }
            other => panic!("expected a string literal, got {other:?}"),
        }
        // A three-byte character too, so the fix is UTF-8 and not Latin-1.
        let mut lexer = Lexer::new("'日本語'");
        match lexer.next_token().expect("lex") {
            Token {
                kind: TokenKind::StringLit(s),
                ..
            } => assert_eq!(s, "日本語"),
            other => panic!("expected a string literal, got {other:?}"),
        }
    }
}
