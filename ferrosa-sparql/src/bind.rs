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

//! Term-preserving evaluation for the supported BIND expression subset.
//!
//! FILTER's value coercions are intentionally not used here: a BIND result is
//! an RDF term, including its datatype, language and exact integer value.
//! Correctness: legacy RDF identity tests and COUNT/JSON/protocol regressions.
//! Last revised: 2026-10-27
//! Last changed: Evaluate TRIPLE and directional constants as typed RDF terms.

use std::collections::HashMap;

use spargebra::algebra::{Expression, Function as F};

use crate::error::SparqlError;
use crate::results::Binding;

const XSD: &str = "http://www.w3.org/2001/XMLSchema#";

/// Reject unsupported forms before executing any part of the query.
pub(crate) fn validate(expr: &Expression) -> Result<(), SparqlError> {
    match expr {
        Expression::Variable(_) | Expression::Literal(_) | Expression::NamedNode(_) => Ok(()),
        Expression::Add(l, r)
        | Expression::Subtract(l, r)
        | Expression::Multiply(l, r)
        | Expression::Divide(l, r) => {
            validate(l)?;
            validate(r)
        }
        Expression::UnaryPlus(inner) | Expression::UnaryMinus(inner) => validate(inner),
        Expression::FunctionCall(spargebra::algebra::Function::Triple, arguments)
            if arguments.len() == 3 =>
        {
            for argument in arguments {
                validate(argument)?;
            }
            Ok(())
        }
        Expression::If(condition, yes, no) => {
            if let Some(reason) = crate::filter::unsupported_expr(condition) {
                return Err(SparqlError::Plan(reason));
            }
            validate(yes)?;
            validate(no)
        }
        Expression::Coalesce(args) => args.iter().try_for_each(validate),
        Expression::FunctionCall(
            F::Lang
            | F::Datatype
            | F::IsLiteral
            | F::IsBlank
            | F::IsIri
            | F::Str
            | F::UCase
            | F::LCase
            | F::StrLen
            | F::SubStr
            | F::Contains
            | F::StrStarts
            | F::Replace
            | F::Concat
            | F::Abs
            | F::Ceil
            | F::Round
            | F::Floor
            | F::Year
            | F::Month,
            args,
        ) => args.iter().try_for_each(validate),
        _ => Err(SparqlError::Plan(format!(
            "unsupported BIND expression: {expr:?}"
        ))),
    }
}

/// `None` is a per-solution expression error, not a reason to discard the row.
/// Unsupported numeric evaluation returns a loud query error instead.
pub(crate) fn evaluate(
    expr: &Expression,
    bindings: &HashMap<String, Binding>,
) -> Result<Option<Binding>, SparqlError> {
    let term = match expr {
        Expression::Variable(var) => bindings.get(var.as_str()).cloned(),
        Expression::Literal(lit) => Some(Binding::from_literal(lit)),
        Expression::NamedNode(iri) => Some(Binding::uri(iri.as_str())),
        Expression::FunctionCall(spargebra::algebra::Function::Triple, arguments)
            if arguments.len() == 3 =>
        {
            let Some(subject) = evaluate(&arguments[0], bindings)? else {
                return Ok(None);
            };
            let Some(predicate) = evaluate(&arguments[1], bindings)? else {
                return Ok(None);
            };
            let Some(object) = evaluate(&arguments[2], bindings)? else {
                return Ok(None);
            };
            Binding::triple(subject, predicate, object)
        }
        Expression::If(condition, yes, no) => evaluate(
            if crate::filter::eval_filter(condition, bindings) {
                yes
            } else {
                no
            },
            bindings,
        )?,
        Expression::Coalesce(args) => {
            for arg in args {
                if let Some(value) = evaluate(arg, bindings)? {
                    return Ok(Some(value));
                }
            }
            None
        }
        Expression::FunctionCall(func, args) => {
            let mut terms = Vec::with_capacity(args.len());
            for arg in args {
                let Some(value) = evaluate(arg, bindings)? else {
                    return Ok(None);
                };
                terms.push(value);
            }
            function(func, &terms)
        }
        Expression::UnaryPlus(inner) | Expression::UnaryMinus(inner) => {
            let Some(value) = integer_operand(inner, bindings)? else {
                return Ok(None);
            };
            let result = if matches!(expr, Expression::UnaryMinus(_)) {
                value.checked_neg()
            } else {
                Some(value)
            };
            result.map(|n| literal(n.to_string(), "integer"))
        }
        Expression::Add(left, right)
        | Expression::Subtract(left, right)
        | Expression::Multiply(left, right)
        | Expression::Divide(left, right) => {
            let Some(l) = integer_operand(left, bindings)? else {
                return Ok(None);
            };
            let Some(r) = integer_operand(right, bindings)? else {
                return Ok(None);
            };
            match expr {
                Expression::Add(_, _) => l.checked_add(r),
                Expression::Subtract(_, _) => l.checked_sub(r),
                Expression::Multiply(_, _) => l.checked_mul(r),
                Expression::Divide(_, _) => {
                    return Ok((r != 0).then(|| literal(integer_quotient(l, r), "decimal")));
                }
                _ => unreachable!("arithmetic expression matched above"),
            }
            .map(|n| literal(n.to_string(), "integer"))
        }
        _ => {
            return Err(SparqlError::Plan(format!(
                "unsupported BIND expression: {expr:?}"
            )));
        }
    };
    Ok(term)
}

fn literal(value: String, datatype: &str) -> Binding {
    Binding::literal(value, Some(format!("{XSD}{datatype}")), None)
}

fn integer_operand(
    expr: &Expression,
    bindings: &HashMap<String, Binding>,
) -> Result<Option<i64>, SparqlError> {
    let Some(term) = evaluate(expr, bindings)? else {
        return Ok(None);
    };
    if term.kind() != "literal" || term.lang().is_some() {
        return Ok(None);
    }
    match term.datatype().and_then(|dt| dt.strip_prefix(XSD)) {
        Some("integer" | "int" | "long") => {
            Ok(term.scalar_value().and_then(|value| value.parse().ok()))
        }
        Some("decimal" | "float" | "double") => Err(SparqlError::Execution(
            "BIND arithmetic on decimal/float/double operands is not supported".into(),
        )),
        _ => Ok(None),
    }
}

/// Integer division promotes to decimal, without an f64 round-trip. Use i128
/// for the absolute magnitude of i64::MIN and remainder * 10. Fractional output
/// is bounded to 18 digits, truncated toward zero. The caller rejects zero.
fn integer_quotient(numerator: i64, denominator: i64) -> String {
    let n = i128::from(numerator).abs();
    let d = i128::from(denominator).abs();
    let sign = if numerator != 0 && (numerator < 0) != (denominator < 0) {
        "-"
    } else {
        ""
    };
    let mut result = format!("{sign}{}.", n / d);
    let mut remainder = n % d;
    for _ in 0..18 {
        remainder *= 10;
        result.push(char::from(b'0' + (remainder / d) as u8));
        remainder %= d;
        if remainder == 0 {
            break;
        }
    }
    result
}

fn function(func: &F, args: &[Binding]) -> Option<Binding> {
    let string = |s: String| literal(s, "string");
    let boolean = |v: bool| literal(v.to_string(), "boolean");
    if matches!(func, F::Concat) {
        let mut result = String::new();
        for arg in args {
            result.push_str(string_value(arg)?);
        }
        return Some(string(result));
    }
    let first = args.first()?;
    let value = first.scalar_value()?;
    Some(match func {
        F::IsLiteral => boolean(matches!(first, Binding::Literal { .. })),
        F::IsBlank => boolean(matches!(first, Binding::BlankNode { .. })),
        F::IsIri => boolean(matches!(first, Binding::Uri { .. })),
        F::Datatype => Binding::uri(first.datatype()?),
        F::Lang if matches!(first, Binding::Literal { .. }) => {
            string(first.lang().unwrap_or("").to_owned())
        }
        F::Str if !matches!(first, Binding::BlankNode { .. }) => string(value.to_owned()),
        F::Year | F::Month => date_part(func, first, value)?,
        F::Abs | F::Round | F::Ceil | F::Floor => numeric_function(func, first, value)?,
        _ => string_function(func, first, args)?,
    })
}

fn date_part(func: &F, first: &Binding, value: &str) -> Option<Binding> {
    if !matches!(first.datatype()?.strip_prefix(XSD)?, "date" | "dateTime") {
        return None;
    }
    let (year, rest) = value.trim_start_matches('-').split_once('-')?;
    let month = rest.split_once('-')?.0.parse::<u8>().ok()?;
    if !(1..=12).contains(&month) {
        return None;
    }
    let year = year.parse::<i64>().ok()?;
    let number = if matches!(func, F::Month) {
        i64::from(month)
    } else if value.starts_with('-') {
        -year
    } else {
        year
    };
    Some(literal(number.to_string(), "integer"))
}

fn numeric_function(func: &F, first: &Binding, value: &str) -> Option<Binding> {
    use rust_decimal::{Decimal, RoundingStrategy};
    let kind = first.datatype()?.strip_prefix(XSD)?;
    if !matches!(kind, "decimal" | "integer") {
        return None;
    }
    let n = Decimal::from_str_exact(value).ok()?;
    let n = match func {
        F::Abs => n.abs(),
        F::Ceil => n.ceil(),
        F::Floor => n.floor(),
        _ => n.round_dp_with_strategy(
            0,
            if n.is_sign_negative() {
                RoundingStrategy::MidpointTowardZero
            } else {
                RoundingStrategy::MidpointAwayFromZero
            },
        ),
    };
    Some(literal(n.to_string(), kind))
}

fn string_function(func: &F, first: &Binding, args: &[Binding]) -> Option<Binding> {
    let boolean = |v: bool| literal(v.to_string(), "boolean");

    let text = string_value(first)?;
    let arg = |i| string_value(args.get(i)?);
    let result = match func {
        F::UCase => text.to_uppercase(),
        F::LCase => text.to_lowercase(),
        F::StrLen => return Some(literal(text.chars().count().to_string(), "integer")),
        F::Contains => return Some(boolean(text.contains(arg(1)?))),
        F::StrStarts => return Some(boolean(text.starts_with(arg(1)?))),
        F::SubStr => {
            let start = args.get(1)?.scalar_value()?.parse::<i64>().ok()?;
            let end = if let Some(length) = args.get(2) {
                start.saturating_add(length.scalar_value()?.parse().ok()?)
            } else {
                i64::MAX
            };
            text.chars()
                .skip((start.max(1) - 1) as usize)
                .take((end.max(1) - start.max(1)).max(0) as usize)
                .collect()
        }
        F::Replace => {
            let mut builder = regex::RegexBuilder::new(arg(1)?);
            if args.len() > 3 {
                for flag in arg(3)?.chars() {
                    match flag {
                        'i' => builder.case_insensitive(true),
                        'm' => builder.multi_line(true),
                        's' => builder.dot_matches_new_line(true),
                        'x' => builder.ignore_whitespace(true),
                        _ => return None,
                    };
                }
            }
            let regex = builder.build().ok()?;
            if regex.is_match("") {
                return None;
            }
            regex.replace_all(text, arg(2)?).into_owned()
        }
        _ => return None,
    };
    let mut out = first.clone();
    if let Binding::Literal { value, .. } = &mut out {
        *value = result;
    }

    Some(out)
}
fn string_value(term: &Binding) -> Option<&str> {
    if term.lang().is_some() || term.datatype() == Some("http://www.w3.org/2001/XMLSchema#string") {
        term.scalar_value()
    } else {
        None
    }
}
