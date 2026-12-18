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

//! Single-source SELECT expressions. The same plan supplies PREPARE and ROWS metadata.
use crate::{
    ast::Term,
    bridge,
    error::CqlError,
    types::{CqlType, CqlValue},
};

pub(crate) fn handles(namespace: Option<&str>, name: &str) -> bool {
    matches!(namespace, None | Some("system"))
        && matches!(
            name,
            "cast" | "textasblob" | "blobastext" | "tojson" | "$element"
        )
}

enum Step {
    Text,
    Blob,
    Utf8,
    Element(CqlValue),
    Json,
}

pub(crate) struct Projection {
    pub source: String,
    pub label: String,
    pub ty: CqlType,
    steps: Vec<Step>,
}

fn invalid(reason: &str) -> CqlError {
    CqlError::Invalid(reason.into())
}

pub(crate) fn resolve(
    name: &str,
    args: &[Term],
    lookup: &impl Fn(&str) -> Option<CqlType>,
) -> Result<Projection, CqlError> {
    let Some(Term::FunctionCall {
        name: arg,
        args: inner,
        ..
    }) = args.first()
    else {
        return Err(invalid("expected a column argument"));
    };
    let arg = arg.to_lowercase();
    let mut plan = if inner.is_empty() {
        Projection {
            ty: lookup(&arg).ok_or_else(|| CqlError::Invalid(format!("unknown column: {arg}")))?,
            label: arg.clone(),
            source: arg,
            steps: Vec::new(),
        }
    } else {
        resolve(&arg, inner, lookup)?
    };
    let label = &plan.label;
    let (step, ty, display) = match (name, &args[1..], &plan.ty) {
        (
            "cast",
            [Term::StringLiteral(target)],
            CqlType::Int
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Bigint
            | CqlType::Boolean
            | CqlType::Varchar
            | CqlType::Ascii,
        ) if matches!(target.as_str(), "text" | "varchar") => (
            Step::Text,
            CqlType::Varchar,
            format!("cast({label} as {target})"),
        ),
        ("textasblob", [], CqlType::Varchar) => (
            Step::Blob,
            CqlType::Blob,
            format!("system.textasblob({label})"),
        ),
        ("blobastext", [], CqlType::Blob) => (
            Step::Utf8,
            CqlType::Varchar,
            format!("system.blobastext({label})"),
        ),
        ("tojson", [], _) => (
            Step::Json,
            CqlType::Varchar,
            format!("system.tojson({label})"),
        ),
        ("$element", [key], CqlType::Map(k, v)) => {
            let literal = match key {
                Term::StringLiteral(s) => format!("'{}'", s.replace('\'', "''")),
                Term::IntegerLiteral(n) => n.to_string(),
                Term::BoolLiteral(b) => b.to_string(),
                Term::UuidLiteral(u) => u.to_string(),
                _ => return Err(invalid("expected a map key literal")),
            };
            (
                Step::Element(bridge::term_to_cql_value(key, k)?),
                (**v).clone(),
                format!("{label}[{literal}]"),
            )
        }
        _ => {
            return Err(CqlError::Invalid(format!(
                "invalid arguments to {name} for {:?}",
                plan.ty
            )))
        }
    };
    plan.label = display;
    plan.ty = ty;
    plan.steps.push(step);
    Ok(plan)
}

impl Projection {
    pub(crate) fn evaluate(&self, source: Option<&CqlValue>) -> Result<Option<CqlValue>, CqlError> {
        let mut value = source;
        let mut owned;
        for step in &self.steps {
            let next = match (step, value) {
                (Step::Json, cell) => CqlValue::Text(
                    bridge::cql_value_to_json(cell.unwrap_or(&CqlValue::Null)).into(),
                ),
                (_, None | Some(CqlValue::Null)) => return Ok(None),
                (Step::Element(key), Some(CqlValue::Map(entries))) => {
                    value = entries.iter().find(|(k, _)| k == key).map(|(_, v)| v);
                    continue;
                }
                (Step::Blob, Some(CqlValue::Text(t))) => {
                    CqlValue::Blob(t.as_bytes().to_vec().into())
                }
                (Step::Utf8, Some(CqlValue::Blob(bytes))) => CqlValue::Text(
                    std::str::from_utf8(bytes)
                        .map_err(|_| invalid("blob is not UTF-8"))?
                        .to_owned()
                        .into(),
                ),
                (Step::Text, Some(CqlValue::Text(t) | CqlValue::Ascii(t))) => {
                    CqlValue::Text(t.clone())
                }
                (Step::Text, Some(other)) => {
                    CqlValue::Text(bridge::cql_value_to_json(other).into())
                }
                _ => return Err(invalid("projection source type mismatch")),
            };
            owned = next;
            value = Some(&owned);
        }
        Ok(value.cloned())
    }
}
