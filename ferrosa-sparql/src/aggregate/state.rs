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

//! Mergeable partial results. RDF terms use the spill format, preserving
//! blank-node identity, language, direction and nested triples.
use super::*;
use crate::spill::{binding_heap_bytes, Term};
use rust_decimal::Decimal;
use spargebra::algebra::AggregateFunction as Func;

const XSD: &str = "http://www.w3.org/2001/XMLSchema#";

#[derive(Serialize, Deserialize, Default)]
pub(super) enum State {
    #[default]
    Empty,
    Invalid,
    Count(u64),
    Numeric(Number, u64),
    Selected(#[serde(with = "selected")] Binding),
    Text(String),
}

mod selected {
    use super::*;
    pub(super) fn serialize<S: serde::Serializer>(
        value: &Binding,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        TermRef::from(value).serialize(s)
    }
    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Binding, D::Error> {
        Term::deserialize(d).map(Term::into_binding)
    }
}

impl State {
    pub(super) fn heap(&self) -> usize {
        match self {
            Self::Selected(v) => binding_heap_bytes(v),
            Self::Text(s) => s.capacity(),
            _ => 0,
        }
    }

    pub(super) fn one(f: &Func, value: Cow<'_, Binding>) -> Result<Self, SparqlError> {
        Ok(match f {
            Func::Count => Self::Count(1),
            Func::Sum | Func::Avg => match Number::parse(&value)? {
                Some(n) => Self::Numeric(n, 1),
                None => Self::Invalid,
            },
            Func::GroupConcat { .. } => value
                .scalar_value()
                .map_or(Self::Invalid, |s| Self::Text(s.to_owned())),
            Func::Min | Func::Max | Func::Sample => Self::Selected(value.into_owned()),
            Func::Custom(_) => return Err(SparqlError::Plan("custom aggregate".into())),
        })
    }

    pub(super) fn merge(&mut self, other: Self, f: &Func) -> Result<(), SparqlError> {
        use State::*;
        match (&mut *self, other) {
            (_, Empty) | (Invalid, _) => (),
            (_, Invalid) => *self = Invalid,
            (Empty, v) => *self = v,
            (Count(a), Count(b)) => *a = a.checked_add(b).ok_or_else(overflow)?,
            (Numeric(a, n), Numeric(b, m)) => {
                *a = a.add(b)?;
                *n = n.checked_add(m).ok_or_else(overflow)?;
            }
            (Selected(a), Selected(b)) => {
                if matches!(f, Func::Sample) {
                    return Ok(());
                }
                let ordering = compare(a, &b)?;
                if (matches!(f, Func::Min) && ordering.is_gt())
                    || (matches!(f, Func::Max) && ordering.is_lt())
                {
                    *a = b;
                }
            }
            (Text(a), Text(b)) => {
                let Func::GroupConcat { separator } = f else {
                    return Err(SparqlError::Execution("expected GROUP_CONCAT".into()));
                };
                a.push_str(separator.as_deref().unwrap_or(" "));
                a.push_str(&b);
            }
            _ => {
                return Err(SparqlError::Execution(
                    "incompatible aggregate partials".into(),
                ))
            }
        }
        Ok(())
    }

    pub(super) fn finish(self, f: &Func) -> Result<Option<Binding>, SparqlError> {
        Ok(match self {
            Self::Invalid => None,
            Self::Empty => match f {
                Func::Count | Func::Sum | Func::Avg => Some(literal("0", "integer")),
                Func::GroupConcat { .. } => Some(Binding::literal(String::new(), None, None)),
                _ => None,
            },
            Self::Count(n) => Some(literal(n, "integer")),
            Self::Numeric(n, count) => Some(n.finish(matches!(f, Func::Avg).then_some(count))?),
            Self::Selected(term) => Some(term),
            Self::Text(s) => Some(Binding::literal(s, None, None)),
        })
    }
}

fn literal(value: impl ToString, datatype: &str) -> Binding {
    Binding::literal(value.to_string(), Some(format!("{XSD}{datatype}")), None)
}

fn overflow() -> SparqlError {
    SparqlError::Execution("aggregate numeric result outside supported precision or range".into())
}

#[derive(Serialize, Deserialize, Clone, Copy)]
pub(super) enum Number {
    Exact {
        #[serde(with = "exact")]
        value: Decimal,
        integer: bool,
    },
    Binary {
        value: f64,
        double: bool,
    },
}

// Spill decimal mantissa, scale and sign exactly without enabling new
// feature flags on downstream users of the decimal crate.
mod exact {
    use super::*;
    pub(super) fn serialize<S: serde::Serializer>(
        value: &Decimal,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        value.serialize().serialize(s)
    }
    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
        <[u8; 16]>::deserialize(d).map(Decimal::deserialize)
    }
}

impl Number {
    fn parse(term: &Binding) -> Result<Option<Self>, SparqlError> {
        let (Some(s), Some(dt)) = (
            term.scalar_value(),
            term.datatype().and_then(|t| t.strip_prefix(XSD)),
        ) else {
            return Ok(None);
        };
        let s = s.trim();
        match dt {
            "integer" | "int" | "long" | "short" | "byte" | "positiveInteger"
            | "negativeInteger" | "nonNegativeInteger" | "nonPositiveInteger" | "unsignedLong"
            | "unsignedInt" | "unsignedShort" | "unsignedByte" | "decimal" => {
                let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
                if !digits.bytes().any(|c| c.is_ascii_digit())
                    || !digits
                        .bytes()
                        .all(|c| c.is_ascii_digit() || (dt == "decimal" && c == b'.'))
                    || digits.matches('.').count() > 1
                {
                    return Ok(None);
                }
                let value = Decimal::from_str_exact(s).map_err(|_| overflow())?;
                Ok(Some(Self::Exact {
                    value,
                    integer: dt != "decimal",
                }))
            }
            "float" | "double" => {
                let Ok(value) = s.parse::<f64>() else {
                    return Ok(None);
                };
                Self::binary(value, dt == "double").map(Some)
            }
            _ => Ok(None),
        }
    }

    fn binary(value: f64, double: bool) -> Result<Self, SparqlError> {
        let value = if double {
            value
        } else {
            f64::from(value as f32)
        };
        if !value.is_finite() {
            return Err(overflow());
        }
        Ok(Self::Binary { value, double })
    }

    fn float(self) -> f64 {
        match self {
            Self::Exact { value, .. } => {
                f64::try_from(value).expect("all decimal values fit finite f64")
            }
            Self::Binary { value, .. } => value,
        }
    }

    fn add(self, b: Self) -> Result<Self, SparqlError> {
        if let (
            Self::Exact {
                value: a,
                integer: i,
            },
            Self::Exact {
                value: b,
                integer: j,
            },
        ) = (self, b)
        {
            let value = a.checked_add(b).ok_or_else(overflow)?;
            // Decimal can silently rescale when aligning large operands.
            if value.scale() < a.normalize().scale().max(b.normalize().scale())
                && (value.checked_sub(a) != Some(b) || value.checked_sub(b) != Some(a))
            {
                return Err(overflow());
            }
            return Ok(Self::Exact {
                value,
                integer: i && j,
            });
        }
        let double = matches!(self, Self::Binary { double: true, .. })
            || matches!(b, Self::Binary { double: true, .. });
        Self::binary(self.float() + b.float(), double)
    }

    fn finish(self, average: Option<u64>) -> Result<Binding, SparqlError> {
        Ok(match self {
            Self::Exact {
                value,
                integer: true,
            } if average.is_none() => literal(value, "integer"),
            Self::Exact { value, .. } => {
                let result = if let Some(n) = average {
                    value.checked_div(Decimal::from(n)).ok_or_else(overflow)?
                } else {
                    value
                };
                if result.is_zero() && !value.is_zero() {
                    return Err(overflow());
                }
                literal(result.normalize(), "decimal")
            }
            Self::Binary { value, double } => {
                let value = average.map_or(value, |n| value / n as f64);
                if double {
                    literal(value, "double")
                } else {
                    literal(value as f32, "float")
                }
            }
        })
    }
}

fn compare(a: &Binding, b: &Binding) -> Result<std::cmp::Ordering, SparqlError> {
    match (Number::parse(a)?, Number::parse(b)?) {
        (Some(Number::Exact { value: x, .. }), Some(Number::Exact { value: y, .. })) => {
            Ok(x.cmp(&y))
        }
        (Some(x), Some(y)) => Ok(x.float().total_cmp(&y.float())),
        _ => Ok(crate::filter::compare_bindings(a, b)),
    }
}
