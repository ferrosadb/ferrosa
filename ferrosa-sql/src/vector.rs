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

//! Fixed-width CQL float vectors. The PostgreSQL frontend carries the canonical
//! bracketed representation over its existing text codec.
use crate::{ColumnType, ExecError, Value};

/// PostgreSQL vector elements are finite single-precision numbers.
pub fn parse(text: &str) -> Result<Vec<f32>, &'static str> {
    let body = text
        .trim()
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or("expected a bracketed vector")?;
    let mut elements = Vec::new();
    for token in body.split(',') {
        if elements.len() == 16000 {
            return Err("vector exceeds 16000 dimensions");
        }
        let n = token
            .trim()
            .parse::<f32>()
            .map_err(|_| "invalid vector element")?;
        if !n.is_finite() {
            return Err("vector elements must be finite");
        }
        elements.push(n);
    }
    Ok(elements)
}

/// Render a vector without converting its components through double precision.
pub fn render(elements: impl IntoIterator<Item = f32>) -> String {
    use std::fmt::Write;
    let mut s = String::from("[");
    for x in elements {
        if s.len() > 1 {
            s.push(',');
        }
        write!(s, "{x}").expect("writing into String");
    }
    s.push(']');
    s
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Operation {
    Dims,
    Norm,
    L2,
    Inner,
    NegativeInner,
    Cosine,
    Add,
    Sub,
}

fn components(value: &Value) -> Result<Vec<f32>, ExecError> {
    let Value::Text(s) = value else {
        return Err(ExecError::eval("42883", "expected a vector"));
    };
    parse(s).map_err(|e| ExecError::eval("22P02", e))
}

fn norm(v: &[f32]) -> f64 {
    v.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>().sqrt()
}

impl Operation {
    pub(crate) fn result(self) -> ColumnType {
        match self {
            Self::Dims => ColumnType::Int,
            Self::Add | Self::Sub => ColumnType::Vector,
            _ => ColumnType::Float,
        }
    }

    pub(crate) fn apply(self, left: &Value, right: Option<&Value>) -> Result<Value, ExecError> {
        if matches!(left, Value::Null) || matches!(right, Some(Value::Null)) {
            return Ok(Value::Null);
        }
        let x = components(left)?;
        let Some(rhs) = right else {
            return Ok(match self {
                Self::Dims => Value::Int(x.len() as i64),
                Self::Norm => Value::float(norm(&x)),
                _ => return Err(ExecError::eval("42883", "missing second vector")),
            });
        };
        let y = components(rhs)?;
        if x.len() != y.len() {
            return Err(ExecError::eval("22000", "different vector dimensions"));
        }
        let pairs = x.iter().zip(&y);
        if matches!(self, Self::Add | Self::Sub) {
            let v = pairs
                .map(|(a, b)| if self == Self::Add { a + b } else { a - b })
                .collect::<Vec<_>>();
            if v.iter().any(|x| !x.is_finite()) {
                return Err(ExecError::eval("22003", "vector element overflow"));
            }
            return Ok(Value::Text(render(v).into()));
        }
        // pgvector accumulates the squared distance and dot products in float4.
        if self == Self::L2 {
            let squared = pairs.map(|(a, b)| (a - b) * (a - b)).sum::<f32>();
            return Ok(Value::float(f64::from(squared).sqrt()));
        }
        let dot = f64::from(pairs.map(|(a, b)| a * b).sum::<f32>());
        Ok(Value::float(match self {
            Self::Inner => dot,
            Self::NegativeInner => -dot,
            Self::Cosine => {
                let squared = |v: &[f32]| f64::from(v.iter().map(|a| a * a).sum::<f32>());
                1.0 - (dot / (squared(&x) * squared(&y)).sqrt()).clamp(-1., 1.)
            }
            _ => return Err(ExecError::eval("42883", "unexpected vector arguments")),
        }))
    }
}
