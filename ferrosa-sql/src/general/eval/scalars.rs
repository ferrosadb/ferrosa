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

//! Strict scalar functions and decimal division.
use super::*;

pub(super) fn strict(f: Func, args: &[CExpr], env: &Env<'_>) -> R<Value> {
    // All functions here take one to three arguments. Keep their values on
    // the stack, even when evaluating the expression for every scanned row.
    let mut slots = [Value::Null, Value::Null, Value::Null];
    let values = slots
        .get_mut(..args.len())
        .ok_or_else(|| internal("invalid scalar arity".into()))?;
    for (slot, arg) in values.iter_mut().zip(args) {
        *slot = eval(arg, env)?;
    }
    if values.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    match f {
        Func::OctetLength => match &values[0] {
            Value::Text(s) => Ok(Value::Int(s.as_str().len() as i64)),
            Value::Bytea(b) => Ok(Value::Int(b.len() as i64)),
            other => Err(no_function("octet_length", other)),
        },
        Func::LikeEscapeMatch => {
            let [Value::Text(s), Value::Text(pat), Value::Text(esc)] = values else {
                return Err(ExecError::eval("42883", "LIKE ESCAPE requires text"));
            };
            let mut chars = esc.as_str().chars();
            let escape = chars.next();
            if chars.next().is_some() {
                return Err(ExecError::eval("22025", "invalid escape string"));
            }
            like(s.as_str(), pat.as_str(), escape).map(Value::Bool)
        }
        Func::Substring
        | Func::Replace
        | Func::Position
        | Func::Btrim
        | Func::Ltrim
        | Func::Rtrim => string_function(f, values),
        Func::ArrayElement | Func::ArrayLength | Func::Cardinality => match values {
            [Value::Array(a)] => Ok(Value::Int(a.items.len() as i64)),
            [Value::Array(a), Value::Int(i)] if f == Func::ArrayElement => Ok(i
                .checked_sub(1)
                .and_then(|n| usize::try_from(n).ok())
                .and_then(|n| a.items.get(n))
                .cloned()
                .unwrap_or(Value::Null)),
            [Value::Array(a), Value::Int(i)] => Ok(if *i == 1 && !a.items.is_empty() {
                Value::Int(a.items.len() as i64)
            } else {
                Value::Null
            }),
            _ => Err(ExecError::eval("42883", "invalid array arguments")),
        },
        Func::SplitPart => split_part(values),
        Func::Sqrt | Func::Power => roots_and_powers(f, values),
        Func::Ceil | Func::Floor | Func::Round => rounding(f, values),
        _ => Err(internal("unexpected strict function".into())),
    }
}

fn string_function(f: Func, values: &[Value]) -> R<Value> {
    let s = match (f, values) {
        (Func::Btrim | Func::Ltrim | Func::Rtrim, [Value::Text(s), tail @ ..]) => {
            let set = match tail {
                [] => " ",
                [Value::Text(chars)] => chars.as_str(),
                _ => return Err(ExecError::eval("42883", "trim characters must be text")),
            };
            let trim = |c: char| set.contains(c);
            let out = match f {
                Func::Ltrim => s.as_str().trim_start_matches(trim),
                Func::Rtrim => s.as_str().trim_end_matches(trim),
                _ => s.as_str().trim_matches(trim),
            };
            return Ok(Value::Text(out.into()));
        }
        (Func::Replace, [Value::Text(s), Value::Text(pattern), Value::Text(replacement)]) => {
            if pattern.as_str().is_empty() {
                s.as_str().to_owned()
            } else {
                s.as_str().replace(pattern.as_str(), replacement.as_str())
            }
        }
        (Func::Position, [Value::Text(pattern), Value::Text(s)]) => {
            let s = s.as_str();
            return Ok(Value::Int(
                s.find(pattern.as_str())
                    .map_or(0, |i| s[..i].chars().count() as i64 + 1),
            ));
        }
        (Func::Substring, [Value::Text(s), Value::Int(start), rest @ ..]) => {
            let first = (*start).max(1);
            let count = match rest {
                [] => usize::MAX,
                [Value::Int(n)] if *n >= 0 => {
                    start.saturating_add(*n).saturating_sub(first).max(0) as usize
                }
                [Value::Int(_)] => {
                    return Err(ExecError::eval(
                        "22011",
                        "negative substring length not allowed",
                    ))
                }
                _ => return Err(ExecError::eval("42883", "substring length must be integer")),
            };
            s.as_str()
                .chars()
                .skip((first - 1) as usize)
                .take(count)
                .collect()
        }
        _ => {
            return Err(ExecError::eval(
                "42883",
                format!("invalid arguments to {f:?}"),
            ))
        }
    };
    Ok(Value::Text(s.into()))
}

fn split_part(values: &[Value]) -> R<Value> {
    let [Value::Text(s), Value::Text(delimiter), Value::Int(field)] = values else {
        return Err(ExecError::eval(
            "42883",
            "split_part expects text, text, integer",
        ));
    };
    if *field == 0 {
        return Err(ExecError::eval("22023", "field position must not be zero"));
    }
    let s = s.as_str();
    let d = delimiter.as_str();
    let part = if d.is_empty() {
        (field.unsigned_abs() == 1).then_some(s)
    } else {
        // Count left-to-right even for negative positions: separators can overlap.
        let index = if *field > 0 {
            Some((*field - 1) as usize)
        } else {
            s.split(d)
                .count()
                .checked_sub(field.unsigned_abs() as usize)
        };
        index.and_then(|i| s.split(d).nth(i))
    };
    Ok(Value::Text(part.unwrap_or_default().into()))
}

fn roots_and_powers(f: Func, values: &[Value]) -> R<Value> {
    let x = as_f64(&values[0])?;
    if f == Func::Sqrt {
        if x < 0.0 {
            return Err(ExecError::eval(
                "2201F",
                "cannot take square root of a negative number",
            ));
        }
        return Ok(Value::float(x.sqrt()));
    }
    let y = as_f64(&values[1])?;
    if x == 0.0 && y < 0.0 {
        return Err(ExecError::eval(
            "2201F",
            "zero raised to a negative power is undefined",
        ));
    }
    if x < 0.0 && y.is_finite() && y.fract() != 0.0 {
        return Err(ExecError::eval(
            "2201F",
            "a negative number raised to a non-integer power yields a complex result",
        ));
    }
    let z = x.powf(y);
    if x.is_finite() && y.is_finite() && (!z.is_finite() || (z == 0.0 && x != 0.0)) {
        return Err(out_of_range("double precision"));
    }
    Ok(Value::float(z))
}

fn rounding(f: Func, values: &[Value]) -> R<Value> {
    if let [Value::Float(x)] = values {
        return Ok(Value::float(match f {
            Func::Ceil => x.0.ceil(),
            Func::Floor => x.0.floor(),
            _ => x.0.round_ties_even(),
        }));
    }
    let places = match values.get(1) {
        None => 0,
        Some(Value::Int(n)) => i32::try_from(*n).map_err(|_| out_of_range("integer"))?,
        Some(other) => return Err(no_function("round", other)),
    };
    // Plain decimal literals currently arrive as float8. Recover their shortest
    // decimal form before applying numeric's half-away-from-zero rule.
    let v = cast(values[0].clone(), ColumnType::Numeric)?;
    let (u, scale) = as_numeric(&v)?;
    if places >= scale {
        return Ok(v);
    }
    if f == Func::Round {
        return Ok(round_to_places(&u, scale, places));
    }
    let divisor = BigInt::from(10).pow(scale as u32);
    let mut whole = &u / &divisor;
    if !(&u % divisor).is_zero() && u.is_positive() == (f == Func::Ceil) {
        whole += u.signum();
    }
    Ok(Value::numeric(whole, 0))
}

fn round_to_places(u: &BigInt, scale: i32, places: i32) -> Value {
    let shift = scale.saturating_sub(places);
    // A very negative requested scale must not allocate 10^abs(places).
    if i64::from(shift) > u.abs().to_string().len() as i64 {
        return Value::numeric(BigInt::zero(), 0);
    }
    let rounded = round_numeric(u, shift);
    if places < 0 {
        Value::numeric(rounded * BigInt::from(10).pow(places.unsigned_abs()), 0)
    } else {
        Value::numeric(rounded, places)
    }
}

// PostgreSQL estimates the quotient's weight from the leading base-10000
// groups, reserving at least 16 significant digits and both input scales.
fn leading_group(u: &BigInt, scale: i32) -> (i32, u32) {
    let digits = u.abs().to_string();
    let exponent = digits.len() as i32 - scale - 1;
    let width = exponent.rem_euclid(4) + 1;
    let first = digits
        .bytes()
        .chain(std::iter::repeat(b'0'))
        .take(width as usize)
        .fold(0, |n, d| n * 10 + u32::from(d - b'0'));
    (exponent.div_euclid(4), first)
}

pub(super) fn divide(a: BigInt, sa: i32, b: BigInt, sb: i32) -> R<Value> {
    if b.is_zero() {
        return Err(ExecError::eval("22012", "division by zero"));
    }
    let (wa, da) = leading_group(&a, sa);
    let (wb, db) = leading_group(&b, sb);
    let weight = wa - wb - i32::from(da <= db);
    let scale = (16 - 4 * weight).max(sa).max(sb).clamp(0, 1000);
    let shift = scale + sb - sa;
    let factor = BigInt::from(10).pow(shift.unsigned_abs());
    let (a, b) = if shift >= 0 {
        (a * factor, b)
    } else {
        (a, b * factor)
    };
    let mut q = &a / &b;
    if (&a % &b).abs() * 2 >= b.abs() {
        q += a.signum() * b.signum();
    }
    Ok(Value::numeric(q, scale))
}
