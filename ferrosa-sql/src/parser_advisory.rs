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

//! Session-level advisory lock calls (`specs/lean4/Ferrosa/Sql/AdvisoryLock.lean`).
//!
//! `SELECT pg_advisory_lock(k)`, `pg_try_advisory_lock(k)` and `pg_advisory_unlock(k)`
//! act on the session, which the engine never sees, so they become their own
//! [`Statement::AdvisoryLock`] for the front end. Only exactly this shape is
//! recognized: one function, one `bigint` key (a literal or `$N`), an optional
//! alias, no `FROM`. Anything else (two-key or shared variants, extra select items)
//! is left to the general grammar, which refuses the function by name.

use crate::ast::{AdvisoryCall, AdvisoryKey, AdvisoryOp, Statement};
use crate::parser::Tok;

/// The advisory call `toks` spell, if they spell exactly one.
pub(crate) fn match_advisory(toks: &[Tok]) -> Option<Statement> {
    let [Tok::Select, Tok::Ident(name), Tok::LParen, rest @ ..] = toks else {
        return None;
    };
    let op = advisory_op(name)?;
    let (key, rest) = match rest {
        [Tok::Int(n), rest @ ..] => (AdvisoryKey::Literal(*n), rest),
        [Tok::Minus, Tok::Int(n), rest @ ..] => (AdvisoryKey::Literal(n.checked_neg()?), rest),
        [Tok::Param(n), rest @ ..] => (AdvisoryKey::Param(*n), rest),
        _ => return None,
    };
    let alias = match rest {
        [Tok::RParen] => None,
        [Tok::RParen, Tok::As, Tok::Ident(a) | Tok::QuotedIdent(a)] => Some(a.clone()),
        _ => return None,
    };
    Some(Statement::AdvisoryLock(AdvisoryCall { op, key, alias }))
}

fn advisory_op(name: &str) -> Option<AdvisoryOp> {
    match name.to_ascii_lowercase().as_str() {
        "pg_advisory_lock" => Some(AdvisoryOp::Lock),
        "pg_try_advisory_lock" => Some(AdvisoryOp::TryLock),
        "pg_advisory_unlock" => Some(AdvisoryOp::Unlock),
        _ => None,
    }
}
