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

//! Expression evaluator for Cypher expressions.
//!
//! Operates on `serde_json::Value` bindings — each variable maps to a JSON
//! object representing a row's properties. Implements three-valued logic
//! (true / false / null) for boolean operations and NULL propagation for
//! arithmetic and comparisons.

use std::collections::HashMap;

use serde_json::Value;

use crate::error::{GraphError, Result};
use crate::parser::{ArithOp, CompareOp, Expr, ListPredicateKind, Literal};

/// Evaluate a Cypher expression against variable bindings.
///
/// Each binding maps a variable name to a JSON object representing a row.
pub fn eval_expr(expr: &Expr, bindings: &HashMap<String, Value>) -> Result<Value> {
    match expr {
        Expr::Literal(lit) => Ok(literal_to_json(lit)),

        Expr::Parameter(name) => Err(GraphError::Validation(format!(
            "unbound query parameter ${name} reached expression evaluator"
        ))),

        Expr::Var(name) => Ok(bindings.get(name.as_str()).cloned().unwrap_or(Value::Null)),

        Expr::Property { var, name } => match bindings.get(var.as_str()) {
            Some(Value::Object(map)) => Ok(map.get(name.as_str()).cloned().unwrap_or(Value::Null)),
            _ => Ok(Value::Null),
        },

        Expr::Comparison { left, op, right } => {
            let lv = eval_expr(left, bindings)?;
            let rv = eval_expr(right, bindings)?;
            Ok(eval_compare(&lv, op, &rv))
        }

        Expr::In { value, list } => {
            let value = eval_expr(value, bindings)?;
            let list = eval_expr(list, bindings)?;
            match list {
                Value::Array(items) => Ok(Value::Bool(items.iter().any(|item| item == &value))),
                Value::Null => Ok(Value::Null),
                other => Err(GraphError::Validation(format!(
                    "IN expects a list expression on the right-hand side, got {other:?}"
                ))),
            }
        }

        Expr::Arithmetic { left, op, right } => {
            let lv = eval_expr(left, bindings)?;
            let rv = eval_expr(right, bindings)?;
            if matches!(op, ArithOp::Add)
                && lv["__ferrosa_value"] == "date"
                && rv["__ferrosa_value"] == "duration"
            {
                return super::typed::add_days(&lv, &rv);
            }
            if !lv.is_null() && !rv.is_null() && (!lv.is_number() || !rv.is_number()) {
                if matches!(op, ArithOp::Add) && (lv.is_string() || rv.is_string()) {
                    let text = |v: &Value| {
                        v.as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| v.to_string())
                    };
                    return Ok(Value::String(text(&lv) + &text(&rv)));
                }
                return Err(GraphError::Validation(
                    "arithmetic requires numeric operands".into(),
                ));
            }
            Ok(eval_arithmetic(&lv, op, &rv))
        }

        Expr::And(a, b) => {
            let av = eval_expr(a, bindings)?;
            // Three-valued AND: false short-circuits regardless of the other side.
            let a_bool = as_bool(&av);
            if a_bool == Some(false) {
                return Ok(Value::Bool(false));
            }
            let bv = eval_expr(b, bindings)?;
            let b_bool = as_bool(&bv);
            if b_bool == Some(false) {
                return Ok(Value::Bool(false));
            }
            // Both true → true; either null → null.
            if a_bool == Some(true) && b_bool == Some(true) {
                Ok(Value::Bool(true))
            } else {
                Ok(Value::Null)
            }
        }

        Expr::Or(a, b) => {
            let av = eval_expr(a, bindings)?;
            // Three-valued OR: true short-circuits regardless of the other side.
            let a_bool = as_bool(&av);
            if a_bool == Some(true) {
                return Ok(Value::Bool(true));
            }
            let bv = eval_expr(b, bindings)?;
            let b_bool = as_bool(&bv);
            if b_bool == Some(true) {
                return Ok(Value::Bool(true));
            }
            // Both false → false; either null → null.
            if a_bool == Some(false) && b_bool == Some(false) {
                Ok(Value::Bool(false))
            } else {
                Ok(Value::Null)
            }
        }

        Expr::Not(e) => {
            let v = eval_expr(e, bindings)?;
            match as_bool(&v) {
                Some(b) => Ok(Value::Bool(!b)),
                None => Ok(Value::Null),
            }
        }

        Expr::PatternPredicate { .. } => Err(GraphError::Validation(
            "pattern predicates require graph-aware evaluation".into(),
        )),

        Expr::IsNull(e) => {
            let v = eval_expr(e, bindings)?;
            Ok(Value::Bool(v.is_null()))
        }

        Expr::IsNotNull(e) => {
            let v = eval_expr(e, bindings)?;
            Ok(Value::Bool(!v.is_null()))
        }

        Expr::Function { name, args } => eval_function(name, args, bindings),
        Expr::Distinct(inner) => eval_expr(inner, bindings),
        Expr::List(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(eval_expr(item, bindings)?);
            }
            Ok(Value::Array(values))
        }
        Expr::ListPredicate {
            kind,
            var,
            list,
            predicate,
        } => {
            let list = eval_expr(list, bindings)?;
            let Value::Array(items) = list else {
                return Ok(Value::Null);
            };
            let mut saw_null = false;
            match kind {
                ListPredicateKind::Any => {
                    for item in items {
                        let mut scoped = bindings.clone();
                        scoped.insert(var.clone(), item);
                        match as_bool(&eval_expr(predicate, &scoped)?) {
                            Some(true) => return Ok(Value::Bool(true)),
                            Some(false) => {}
                            None => saw_null = true,
                        }
                    }
                    Ok(if saw_null {
                        Value::Null
                    } else {
                        Value::Bool(false)
                    })
                }
                ListPredicateKind::All => {
                    for item in items {
                        let mut scoped = bindings.clone();
                        scoped.insert(var.clone(), item);
                        match as_bool(&eval_expr(predicate, &scoped)?) {
                            Some(true) => {}
                            Some(false) => return Ok(Value::Bool(false)),
                            None => saw_null = true,
                        }
                    }
                    Ok(if saw_null {
                        Value::Null
                    } else {
                        Value::Bool(true)
                    })
                }
            }
        }
        Expr::ListComprehension {
            var,
            list,
            filter,
            projection,
        } => eval_list_comprehension(
            var,
            list,
            filter.as_deref(),
            projection.as_deref(),
            bindings,
        ),
        Expr::MapProjection { var, selectors } => eval_map_projection(var, selectors, bindings),
        Expr::PatternComprehension { .. } => Err(GraphError::Validation(
            "pattern comprehension requires graph-aware evaluation".into(),
        )),
        Expr::Map(props) => {
            let mut map = serde_json::Map::new();
            for (name, expr) in props {
                map.insert(name.clone(), eval_expr(expr, bindings)?);
            }
            Ok(Value::Object(map))
        }
        Expr::Index { target, index } => {
            let target = eval_expr(target, bindings)?;
            let index = eval_expr(index, bindings)?;
            if let (Value::Object(map), Value::String(key)) = (&target, &index) {
                return Ok(map.get(key).cloned().unwrap_or_default());
            }
            let Some(index) = index.as_i64() else {
                return Ok(Value::Null);
            };
            if index < 0 {
                return Ok(Value::Null);
            }
            match target {
                Value::Array(items) => {
                    Ok(items.get(index as usize).cloned().unwrap_or(Value::Null))
                }
                Value::String(s) => Ok(s
                    .chars()
                    .nth(index as usize)
                    .map(|ch| Value::String(ch.to_string()))
                    .unwrap_or(Value::Null)),
                Value::Null => Ok(Value::Null),
                _ => Ok(Value::Null),
            }
        }
        Expr::Slice { target, start, end } => {
            let target = eval_expr(target, bindings)?;
            let start = match start {
                Some(expr) => eval_expr(expr, bindings)?.as_i64().unwrap_or(0).max(0) as usize,
                None => 0,
            };
            let end_value = match end {
                Some(expr) => {
                    Some(eval_expr(expr, bindings)?.as_i64().unwrap_or(0).max(0) as usize)
                }
                None => None,
            };
            match target {
                Value::Array(items) => {
                    let len = items.len();
                    let from = start.min(len);
                    let to = end_value.unwrap_or(len).min(len).max(from);
                    Ok(Value::Array(items[from..to].to_vec()))
                }
                Value::String(s) => {
                    let chars = s.chars().collect::<Vec<_>>();
                    let len = chars.len();
                    let from = start.min(len);
                    let to = end_value.unwrap_or(len).min(len).max(from);
                    Ok(Value::String(chars[from..to].iter().collect()))
                }
                Value::Null => Ok(Value::Null),
                _ => Ok(Value::Null),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Comprehensions and map projection
// ---------------------------------------------------------------------------

/// Evaluate a list comprehension `[var IN list WHERE filter | projection]`.
///
/// Iterates `list`, scoping `var` to each element (shadowing any outer
/// binding without mutating the caller's map). Elements failing `filter`
/// (false or null) are dropped; surviving elements are mapped through
/// `projection` (identity when absent). A null list yields null per
/// openCypher semantics.
fn eval_list_comprehension(
    var: &str,
    list: &Expr,
    filter: Option<&Expr>,
    projection: Option<&Expr>,
    bindings: &HashMap<String, Value>,
) -> Result<Value> {
    let list_val = eval_expr(list, bindings)?;
    let items = match list_val {
        Value::Array(items) => items,
        Value::Null => return Ok(Value::Null),
        other => {
            return Err(GraphError::Validation(format!(
                "list comprehension expects a list to iterate, got {other:?}"
            )));
        }
    };

    let mut scoped = bindings.clone();
    let mut out = Vec::new();
    for item in items {
        scoped.insert(var.to_string(), item.clone());
        if let Some(pred) = filter {
            if as_bool(&eval_expr(pred, &scoped)?) != Some(true) {
                continue;
            }
        }
        let value = match projection {
            Some(expr) => eval_expr(expr, &scoped)?,
            None => item,
        };
        out.push(value);
    }
    Ok(Value::Array(out))
}

/// Evaluate a map projection `var {.prop, key: expr, .*}`.
///
/// `var` must bind to an object (or null → null). Each selector copies a
/// named property, inserts a computed entry, or (for `.*`) copies every
/// property of the base object.
fn eval_map_projection(
    var: &str,
    selectors: &[crate::parser::MapProjectionSelector],
    bindings: &HashMap<String, Value>,
) -> Result<Value> {
    use crate::parser::MapProjectionSelector as Sel;

    let base = bindings.get(var).cloned().unwrap_or(Value::Null);
    let base_obj = match base {
        Value::Object(map) => map,
        Value::Null => return Ok(Value::Null),
        other => {
            return Err(GraphError::Validation(format!(
                "map projection base `{var}` must be a map, got {other:?}"
            )));
        }
    };

    let mut out = serde_json::Map::new();
    for selector in selectors {
        match selector {
            Sel::Property(name) => {
                out.insert(
                    name.clone(),
                    base_obj.get(name).cloned().unwrap_or(Value::Null),
                );
            }
            Sel::Literal { key, value } => {
                out.insert(key.clone(), eval_expr(value, bindings)?);
            }
            Sel::All => {
                for (k, v) in &base_obj {
                    out.insert(k.clone(), v.clone());
                }
            }
        }
    }
    Ok(Value::Object(out))
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Convert an AST `Literal` to a JSON `Value`.
fn literal_to_json(lit: &Literal) -> Value {
    match lit {
        Literal::Integer(i) => Value::Number((*i).into()),
        Literal::Float(f) => serde_json::Number::from_f64(*f).map_or(Value::Null, Value::Number),
        Literal::String(s) => Value::String(s.clone()),
        Literal::Bool(b) => Value::Bool(*b),
        Literal::Null => Value::Null,
    }
}

/// Extract a bool from a JSON value. Returns `None` for Null (three-valued logic).
fn as_bool(v: &Value) -> Option<bool> {
    match v {
        Value::Bool(b) => Some(*b),
        Value::Null => None,
        // Non-boolean, non-null values: treat as truthy (consistent with Cypher).
        _ => Some(true),
    }
}

/// Order integer JSON numbers without rounding either operand through f64.
/// A mixed signed/unsigned pair is comparable even outside the i64 domain;
/// floating-point numbers retain the evaluator's existing coercion rules.
fn integer_ordering(left: &Value, right: &Value) -> Option<std::cmp::Ordering> {
    let (Value::Number(left), Value::Number(right)) = (left, right) else {
        return None;
    };
    if let (Some(left), Some(right)) = (left.as_i64(), right.as_i64()) {
        return Some(left.cmp(&right));
    }
    if let (Some(left), Some(right)) = (left.as_u64(), right.as_u64()) {
        return Some(left.cmp(&right));
    }
    match (left.as_i64(), right.as_i64()) {
        (Some(signed), None) if signed < 0 && right.as_u64().is_some() => {
            Some(std::cmp::Ordering::Less)
        }
        (None, Some(signed)) if signed < 0 && left.as_u64().is_some() => {
            Some(std::cmp::Ordering::Greater)
        }
        _ => None,
    }
}

/// Evaluate a comparison, returning Bool or Null.
fn eval_compare(left: &Value, op: &CompareOp, right: &Value) -> Value {
    // NULL propagation: if either side is null, result is null.
    if left.is_null() || right.is_null() {
        return Value::Null;
    }

    if let Some(ordering) = integer_ordering(left, right) {
        // `==` on `Ordering`, not `is_eq`/`is_lt`/`is_gt`: the Lean extraction has no
        // model of those methods (`specs/lean/gaps/`).
        use std::cmp::Ordering;
        return Value::Bool(match op {
            CompareOp::Eq => ordering == Ordering::Equal,
            CompareOp::Neq => ordering != Ordering::Equal,
            CompareOp::Lt => ordering == Ordering::Less,
            CompareOp::Gt => ordering == Ordering::Greater,
            CompareOp::LtEq => ordering != Ordering::Greater,
            CompareOp::GtEq => ordering != Ordering::Less,
        });
    }

    // Try numeric comparison first.
    if let (Some(l), Some(r)) = (left.as_f64(), right.as_f64()) {
        let result = match op {
            CompareOp::Eq => (l - r).abs() < f64::EPSILON,
            CompareOp::Neq => (l - r).abs() >= f64::EPSILON,
            CompareOp::Lt => l < r,
            CompareOp::Gt => l > r,
            CompareOp::LtEq => l <= r,
            CompareOp::GtEq => l >= r,
        };
        return Value::Bool(result);
    }

    // String comparison.
    if let (Some(l), Some(r)) = (left.as_str(), right.as_str()) {
        let result = match op {
            CompareOp::Eq => l == r,
            CompareOp::Neq => l != r,
            CompareOp::Lt => l < r,
            CompareOp::Gt => l > r,
            CompareOp::LtEq => l <= r,
            CompareOp::GtEq => l >= r,
        };
        return Value::Bool(result);
    }

    // Boolean comparison: false < true.
    if let (Some(l), Some(r)) = (left.as_bool(), right.as_bool()) {
        let li = l as u8;
        let ri = r as u8;
        let result = match op {
            CompareOp::Eq => li == ri,
            CompareOp::Neq => li != ri,
            CompareOp::Lt => li < ri,
            CompareOp::Gt => li > ri,
            CompareOp::LtEq => li <= ri,
            CompareOp::GtEq => li >= ri,
        };
        return Value::Bool(result);
    }

    // Type mismatch → Null (FMEA F1).
    Value::Null
}

/// Evaluate arithmetic, returning a Number or Null.
fn eval_arithmetic(left: &Value, op: &ArithOp, right: &Value) -> Value {
    // NULL propagation.
    if left.is_null() || right.is_null() {
        return Value::Null;
    }

    let l = match left.as_f64() {
        Some(n) => n,
        None => return Value::Null,
    };
    let r = match right.as_f64() {
        Some(n) => n,
        None => return Value::Null,
    };

    if let (Some(a), Some(b)) = (left.as_i64(), right.as_i64()) {
        match op {
            ArithOp::Div => return a.checked_div(b).map(Value::from).unwrap_or(Value::Null),
            ArithOp::Mod => return a.checked_rem(b).map(Value::from).unwrap_or(Value::Null),
            _ => {}
        }
    }
    let result = match op {
        ArithOp::Pow => return Value::from(l.powf(r)),
        ArithOp::Mod => l % r,
        ArithOp::Add => l + r,
        ArithOp::Sub => l - r,
        ArithOp::Mul => l * r,
        ArithOp::Div => {
            if r == 0.0 {
                return Value::Null;
            }
            l / r
        }
    };

    // Preserve integer type when both operands are integers and result is exact.
    let is_int_left = left.as_i64().is_some() || left.as_u64().is_some();
    let is_int_right = right.as_i64().is_some() || right.as_u64().is_some();
    if is_int_left && is_int_right && result == result.trunc() {
        let i = result as i64;
        return Value::Number(i.into());
    }

    serde_json::Number::from_f64(result).map_or(Value::Null, Value::Number)
}

// ---------------------------------------------------------------------------
// Built-in scalar functions
// ---------------------------------------------------------------------------

/// Dispatch a function call to the appropriate built-in.
fn eval_function(name: &str, args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        " path_depth" => bindings
            .get(" path_depth")
            .cloned()
            .ok_or_else(|| GraphError::Validation("path depth outside shortest path".into())),
        "case" if args.len() >= 3 && args.len() % 2 == 1 => {
            for [condition, value] in args.as_chunks::<2>().0 {
                if eval_expr(condition, bindings)? == Value::Bool(true) {
                    return eval_expr(value, bindings);
                }
            }
            eval_expr(&args[args.len() - 1], bindings)
        }
        "reduce" => {
            let [Expr::Literal(Literal::String(acc)), initial, Expr::Literal(Literal::String(var)), list, body] =
                args
            else {
                return Err(GraphError::Validation("invalid reduce expression".into()));
            };
            let values = eval_expr(list, bindings)?;
            if values.is_null() {
                return Ok(Value::Null);
            }
            let Value::Array(values) = values else {
                return Err(GraphError::Validation("reduce requires a list".into()));
            };
            let mut result = eval_expr(initial, bindings)?;
            let mut local = bindings.clone();
            for v in values {
                local.insert(acc.clone(), result);
                local.insert(var.clone(), v);
                result = eval_expr(body, &local)?;
            }
            Ok(result)
        }
        " path" => {
            let values = args
                .iter()
                .map(|a| eval_expr(a, bindings))
                .collect::<Result<Vec<_>>>()?;
            Ok(
                serde_json::json!({"__ferrosa_value":"path","nodes":values.iter().step_by(2).collect::<Vec<_>>(),"relationships":values.iter().skip(1).step_by(2).collect::<Vec<_>>()}),
            )
        }
        "nodes" | "relationships" | "length" => {
            require_args(&lower, args, 1)?;
            let path = eval_expr(&args[0], bindings)?;
            if path.is_null() {
                return Ok(Value::Null);
            }
            if path["__ferrosa_value"] != "path" {
                return Err(GraphError::Validation("expected path".into()));
            }
            if lower == "length" {
                return Ok(serde_json::json!(path["relationships"]
                    .as_array()
                    .map(Vec::len)));
            }
            Ok(path[&lower].clone())
        }
        "id" => fn_id(args, bindings),
        "type" => fn_type(args, bindings),
        "tostring" => fn_to_string(args, bindings),
        "tointeger" => fn_to_integer(args, bindings),
        "tofloat" => fn_to_float(args, bindings),
        "coalesce" => fn_coalesce(args, bindings),
        "size" => fn_size(args, bindings),
        "keys" | "labels" | "properties" => entity_fields(&lower, args, bindings),
        "abs" => fn_abs(args, bindings),
        _ => {
            let values = args
                .iter()
                .map(|arg| eval_expr(arg, bindings))
                .collect::<Result<Vec<_>>>()?;
            if matches!(
                lower.as_str(),
                "point"
                    | "point.distance"
                    | "date"
                    | "datetime"
                    | "localtime"
                    | "duration"
                    | "duration.between"
            ) {
                return super::typed::scalar(&lower, &values);
            }
            scalar(&lower, &values)
        }
    }
}

fn scalar(name: &str, values: &[Value]) -> Result<Value> {
    use Value::{Array, String as Text};
    let arity = match name {
        "toboolean" | "ceil" | "floor" | "round" | "sign" | "sqrt" | "toupper" | "tolower"
        | "reverse" | "trim" | "head" | "last" | "tail" => 1,
        "regex" | "starts" | "ends" | "contains" | "split" => 2,
        "range" | "substring" if values.len() == 2 => 2,
        "range" | "substring" | "replace" => 3,
        _ => return Err(GraphError::Validation(format!("unknown function: {name}"))),
    };
    if values.len() != arity {
        return Err(GraphError::Validation(format!(
            "{name} expects {arity} arguments"
        )));
    }
    if values.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let result = match (name, values) {
        ("toboolean", [Text(s)]) => s
            .trim()
            .to_ascii_lowercase()
            .parse::<bool>()
            .map(Value::Bool)
            .unwrap_or(Value::Null),
        ("toboolean", [v @ Value::Bool(_)]) => v.clone(),
        ("toboolean", [v]) if v.is_i64() => Value::Bool(v.as_i64() != Some(0)),
        ("toupper", [Text(s)]) => Text(s.to_uppercase()),
        ("tolower", [Text(s)]) => Text(s.to_lowercase()),
        ("trim", [Text(s)]) => Text(s.trim().to_owned()),
        ("reverse", [Text(s)]) => Text(s.chars().rev().collect()),
        ("regex", [Text(s), Text(p)]) => {
            let regex = regex::Regex::new(&format!(r"\A(?:{p})\z"))
                .map_err(|e| GraphError::Validation(format!("invalid regular expression: {e}")))?;
            Value::Bool(regex.is_match(s))
        }
        ("starts", [Text(s), Text(p)]) => Value::Bool(s.starts_with(p)),
        ("ends", [Text(s), Text(p)]) => Value::Bool(s.ends_with(p)),
        ("contains", [Text(s), Text(p)]) => Value::Bool(s.contains(p)),
        ("split", [Text(s), Text(p)]) if p.is_empty() => {
            Array(s.chars().map(|c| Text(c.to_string())).collect())
        }
        ("split", [Text(s), Text(p)]) => Array(s.split(p).map(Value::from).collect()),
        ("replace", [Text(s), Text(p), Text(r)]) => Text(s.replace(p, r)),
        ("substring", [Text(s), start, ..]) => {
            let index = |v: &Value| {
                v.as_u64().map(|i| i as usize).ok_or_else(|| {
                    GraphError::Validation("substring requires non-negative indices".into())
                })
            };
            Text(
                s.chars()
                    .skip(index(start)?)
                    .take(values.get(2).map(index).transpose()?.unwrap_or(usize::MAX))
                    .collect(),
            )
        }
        ("head", [Array(a)]) => a.first().cloned().unwrap_or_default(),
        ("last", [Array(a)]) => a.last().cloned().unwrap_or_default(),
        ("tail", [Array(a)]) => Array(a.get(1..).unwrap_or_default().to_vec()),
        ("range", [a, b, ..]) => {
            let int = |v: &Value| {
                v.as_i64()
                    .ok_or_else(|| GraphError::Validation("range requires integers".into()))
            };
            let (mut x, end, step) = (
                int(a)?,
                int(b)?,
                values.get(2).map(int).transpose()?.unwrap_or(1),
            );
            if step == 0 {
                return Err(GraphError::Validation("range step must be nonzero".into()));
            }
            let mut out = vec![];
            while if step > 0 { x <= end } else { x >= end } {
                if out.len() >= 1_000_000 {
                    return Err(GraphError::Validation(
                        "range exceeds one million elements".into(),
                    ));
                }
                out.push(Value::from(x));
                let Some(next) = x.checked_add(step) else {
                    break;
                };
                x = next;
            }
            Array(out)
        }
        ("ceil" | "floor" | "round" | "sign" | "sqrt", [v]) if v.is_number() => {
            let x = v.as_f64().unwrap_or_default();
            match name {
                "ceil" => Value::from(x.ceil()),
                "floor" => Value::from(x.floor()),
                "round" => Value::from(x.round()),
                "sign" => Value::from(if x == 0.0 { 0 } else { x.signum() as i64 }),
                _ => Value::from(x.sqrt()),
            }
        }
        _ => {
            return Err(GraphError::Validation(format!(
                "invalid arguments for {name}"
            )))
        }
    };
    Ok(result)
}

/// `id(n)` — return the variable's `_id` property, or the hex key if the
/// binding is a string (hex-encoded partition key).
fn fn_id(args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    require_args("id", args, 1)?;
    let v = eval_expr(&args[0], bindings)?;
    match &v {
        Value::Object(map) => Ok(map.get("_id").cloned().unwrap_or(Value::Null)),
        Value::String(_) => Ok(v), // already a hex key
        Value::Null => Ok(Value::Null),
        _ => Ok(Value::Null),
    }
}

/// `type(r)` — return the variable's `_type` property.
fn fn_type(args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    require_args("type", args, 1)?;
    let v = eval_expr(&args[0], bindings)?;
    match &v {
        Value::Object(map) => Ok(map.get("_type").cloned().unwrap_or(Value::Null)),
        Value::Null => Ok(Value::Null),
        _ => Ok(Value::Null),
    }
}

/// `toString(expr)` — convert to string.
fn fn_to_string(args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    require_args("toString", args, 1)?;
    let v = eval_expr(&args[0], bindings)?;
    match &v {
        Value::Null => Ok(Value::Null),
        Value::String(_) => Ok(v),
        Value::Number(n) => Ok(Value::String(n.to_string())),
        Value::Bool(b) => Ok(Value::String(b.to_string())),
        _ => Ok(Value::String(v.to_string())),
    }
}

/// `toInteger(expr)` — convert to integer.
fn fn_to_integer(args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    require_args("toInteger", args, 1)?;
    let v = eval_expr(&args[0], bindings)?;
    match &v {
        Value::Null => Ok(Value::Null),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::Number(i.into()))
            } else if let Some(f) = n.as_f64() {
                Ok(Value::Number((f as i64).into()))
            } else {
                Ok(Value::Null)
            }
        }
        Value::String(s) => match s.parse::<i64>() {
            Ok(i) => Ok(Value::Number(i.into())),
            Err(_) => Ok(Value::Null),
        },
        Value::Bool(b) => Ok(Value::Number(if *b { 1 } else { 0 }.into())),
        _ => Ok(Value::Null),
    }
}

/// `toFloat(expr)` — convert to float.
fn fn_to_float(args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    require_args("toFloat", args, 1)?;
    let v = eval_expr(&args[0], bindings)?;
    match &v {
        Value::Null => Ok(Value::Null),
        Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                Ok(serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number))
            } else {
                Ok(Value::Null)
            }
        }
        Value::String(s) => match s.parse::<f64>() {
            Ok(f) => Ok(serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number)),
            Err(_) => Ok(Value::Null),
        },
        _ => Ok(Value::Null),
    }
}

/// `coalesce(a, b, ...)` — return first non-null argument.
fn fn_coalesce(args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    for arg in args {
        let v = eval_expr(arg, bindings)?;
        if !v.is_null() {
            return Ok(v);
        }
    }
    Ok(Value::Null)
}

/// `size(collection)` — return length of string or array.
fn fn_size(args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    require_args("size", args, 1)?;
    let v = eval_expr(&args[0], bindings)?;
    match &v {
        Value::String(s) => Ok(Value::Number((s.chars().count() as i64).into())),
        Value::Array(arr) => Ok(Value::Number((arr.len() as i64).into())),
        Value::Null => Ok(Value::Null),
        _ => Ok(Value::Null),
    }
}

fn entity_fields(name: &str, args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    require_args(name, args, 1)?;
    let Value::Object(mut map) = eval_expr(&args[0], bindings)? else {
        return Ok(Value::Null);
    };
    if name == "labels" {
        return Ok(map.remove("__ferrosa_labels").unwrap_or_default());
    }
    if map.contains_key("__ferrosa_labels") || map.contains_key("__ferrosa_endpoints") {
        if let Some(Value::Array(endpoints)) = map.remove("__ferrosa_endpoints") {
            for endpoint in endpoints {
                if let Some(key) = endpoint.as_str() {
                    map.remove(key);
                }
            }
        }
        map.retain(|key, _| {
            !key.starts_with("__ferrosa")
                && !matches!(key.as_str(), "_id" | "_type" | "_src" | "_dst")
        });
    }
    if name == "keys" {
        Ok(Value::Array(
            map.keys().cloned().map(Value::String).collect(),
        ))
    } else {
        Ok(Value::Object(map))
    }
}

/// `abs(n)` — absolute value.
fn fn_abs(args: &[Expr], bindings: &HashMap<String, Value>) -> Result<Value> {
    require_args("abs", args, 1)?;
    let v = eval_expr(&args[0], bindings)?;
    match &v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::Number(i.abs().into()))
            } else if let Some(f) = n.as_f64() {
                Ok(serde_json::Number::from_f64(f.abs()).map_or(Value::Null, Value::Number))
            } else {
                Ok(Value::Null)
            }
        }
        Value::Null => Ok(Value::Null),
        _ => Ok(Value::Null),
    }
}

/// Validate argument count.
fn require_args(name: &str, args: &[Expr], expected: usize) -> Result<()> {
    if args.len() != expected {
        return Err(GraphError::Validation(format!(
            "{name}() requires {expected} argument(s), got {}",
            args.len()
        )));
    }
    Ok(())
}

/// Evaluate a filter expression and return whether it passed (true).
/// Returns `true` only if the expression evaluates to `Bool(true)`.
/// Null and false both mean "filtered out".
pub fn filter_passes(expr: &Expr, bindings: &HashMap<String, Value>) -> Result<bool> {
    let v = eval_expr(expr, bindings)?;
    Ok(v == Value::Bool(true))
}

/// Convert a partition's cells to a JSON object suitable for bindings.
///
/// Uses `column_names` from schema metadata to map cell indices to real
/// property names (e.g., `name`, `age`). When a column name is not available
/// for a given index, falls back to `col_{idx}`.
pub fn partition_to_json(
    partition: &ferrosa_sstable::types::Partition,
    hex_id: &str,
    column_names: &[String],
) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("_id".to_string(), Value::String(hex_id.to_string()));

    // Collect cell values, keyed by column name from schema metadata; a
    // regular row's cell overwrites a static cell of the same column.
    if let Some(static_row) = &partition.static_row {
        insert_row_cells(&mut map, static_row, column_names);
    }
    for row in &partition.rows {
        insert_row_cells(&mut map, row, column_names);
    }

    Value::Object(map)
}

/// Insert one row's cells into a vertex's JSON map, keyed by column name
/// (`col_<n>` for a column the schema does not name).
fn insert_row_cells(
    map: &mut serde_json::Map<String, Value>,
    row: &ferrosa_sstable::types::Row,
    column_names: &[String],
) {
    for (col_idx, cell) in &row.cells {
        let key = match column_names.get(*col_idx as usize) {
            Some(name) => name.clone(),
            None => format!("col_{col_idx}"),
        };
        let val = match &cell.value {
            Some(bytes) => match std::str::from_utf8(bytes) {
                Ok(s) => Value::String(s.to_string()),
                Err(_) => Value::String(hex::encode(bytes)),
            },
            None => Value::Null,
        };
        map.insert(key, val);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::{ArithOp, CompareOp, Expr, Literal};
    use serde_json::json;

    #[test]
    fn scalar_property_lookup_does_not_copy_unselected_payload() {
        let bindings = HashMap::from([(
            "n".to_string(),
            json!({"age": 42, "payload": "x".repeat(1024 * 1024)}),
        )]);
        let property = Expr::Property {
            var: "n".to_string(),
            name: "age".to_string(),
        };
        let (result, bytes) =
            crate::allocation_test_support::allocated_bytes(|| eval_expr(&property, &bindings));
        assert_eq!(result.unwrap(), json!(42));
        assert_eq!(bytes, 0, "scalar lookup allocated {bytes} bytes");
    }

    #[test]
    fn property_lookup_retains_selected_value_and_null_semantics() {
        let property = Expr::Property {
            var: "n".to_string(),
            name: "name".to_string(),
        };
        for node in [Value::Null, json!(7), json!([]), json!({"other": 1})] {
            let bindings = HashMap::from([("n".to_string(), node)]);
            assert_eq!(eval_expr(&property, &bindings).unwrap(), Value::Null);
        }
        assert_eq!(eval_expr(&property, &HashMap::new()).unwrap(), Value::Null);
        let bindings = HashMap::from([("n".to_string(), json!({"name": "Alice"}))]);
        let selected = eval_expr(&property, &bindings).unwrap();
        drop(bindings);
        assert_eq!(selected, json!("Alice"));
    }

    fn empty_bindings() -> HashMap<String, Value> {
        HashMap::new()
    }

    fn sample_bindings() -> HashMap<String, Value> {
        let mut b = HashMap::new();
        b.insert(
            "n".to_string(),
            json!({"name": "Alice", "age": 30, "_id": "abc123", "_type": "KNOWS"}),
        );
        b.insert("m".to_string(), json!({"name": "Bob", "age": 25}));
        b
    }

    // -----------------------------------------------------------------------
    // Literal evaluation
    // -----------------------------------------------------------------------

    #[test]
    fn eval_literal_integer() {
        let expr = Expr::Literal(Literal::Integer(42));
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, json!(42));
    }

    #[test]
    fn eval_literal_string() {
        let expr = Expr::Literal(Literal::String("hello".into()));
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, json!("hello"));
    }

    #[test]
    fn eval_literal_null() {
        let expr = Expr::Literal(Literal::Null);
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn eval_literal_bool() {
        let expr = Expr::Literal(Literal::Bool(true));
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, json!(true));

        let expr = Expr::Literal(Literal::Bool(false));
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, json!(false));
    }

    // -----------------------------------------------------------------------
    // Variable and property lookup
    // -----------------------------------------------------------------------

    #[test]
    fn eval_property_lookup() {
        let expr = Expr::Property {
            var: "n".into(),
            name: "name".into(),
        };
        let result = eval_expr(&expr, &sample_bindings()).unwrap();
        assert_eq!(result, json!("Alice"));
    }

    #[test]
    fn eval_property_missing_returns_null() {
        let expr = Expr::Property {
            var: "n".into(),
            name: "nonexistent".into(),
        };
        let result = eval_expr(&expr, &sample_bindings()).unwrap();
        assert_eq!(result, Value::Null);

        // Missing variable entirely.
        let expr = Expr::Property {
            var: "z".into(),
            name: "name".into(),
        };
        let result = eval_expr(&expr, &sample_bindings()).unwrap();
        assert_eq!(result, Value::Null);
    }

    // -----------------------------------------------------------------------
    // Comparison
    // -----------------------------------------------------------------------

    #[test]
    fn integer_comparisons_are_exact_across_signed_and_unsigned_limits() {
        let a = serde_json::json!(i64::MAX - 1);
        let b = serde_json::json!(i64::MAX);
        assert_eq!(eval_compare(&a, &CompareOp::Eq, &b), Value::Bool(false));
        assert_eq!(eval_compare(&a, &CompareOp::Lt, &b), Value::Bool(true));
        let unsigned = serde_json::json!(u64::MAX);
        let negative = serde_json::json!(-1);
        assert_eq!(
            eval_compare(&b, &CompareOp::Lt, &unsigned),
            Value::Bool(true)
        );
        assert_eq!(
            eval_compare(&negative, &CompareOp::Lt, &unsigned),
            Value::Bool(true)
        );
        assert_eq!(
            eval_compare(&unsigned, &CompareOp::Gt, &negative),
            Value::Bool(true)
        );
    }

    #[test]
    fn eval_compare_eq() {
        let expr = Expr::Comparison {
            left: Box::new(Expr::Literal(Literal::Integer(10))),
            op: CompareOp::Eq,
            right: Box::new(Expr::Literal(Literal::Integer(10))),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(true));

        let expr = Expr::Comparison {
            left: Box::new(Expr::Literal(Literal::Integer(10))),
            op: CompareOp::Eq,
            right: Box::new(Expr::Literal(Literal::Integer(20))),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(false));
    }

    #[test]
    fn eval_compare_lt() {
        let expr = Expr::Comparison {
            left: Box::new(Expr::Literal(Literal::Integer(5))),
            op: CompareOp::Lt,
            right: Box::new(Expr::Literal(Literal::Integer(10))),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(true));

        let expr = Expr::Comparison {
            left: Box::new(Expr::Literal(Literal::Integer(10))),
            op: CompareOp::Lt,
            right: Box::new(Expr::Literal(Literal::Integer(5))),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(false));
    }

    #[test]
    fn eval_compare_null_propagation() {
        let expr = Expr::Comparison {
            left: Box::new(Expr::Literal(Literal::Null)),
            op: CompareOp::Eq,
            right: Box::new(Expr::Literal(Literal::Integer(10))),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);

        let expr = Expr::Comparison {
            left: Box::new(Expr::Literal(Literal::Integer(10))),
            op: CompareOp::Lt,
            right: Box::new(Expr::Literal(Literal::Null)),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    #[test]
    fn eval_compare_type_mismatch_returns_null() {
        // Comparing a string to an integer should return Null (FMEA F1).
        let expr = Expr::Comparison {
            left: Box::new(Expr::Literal(Literal::String("hello".into()))),
            op: CompareOp::Eq,
            right: Box::new(Expr::Literal(Literal::Integer(10))),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    // -----------------------------------------------------------------------
    // Arithmetic
    // -----------------------------------------------------------------------

    #[test]
    fn eval_arithmetic_add() {
        let expr = Expr::Arithmetic {
            left: Box::new(Expr::Literal(Literal::Integer(3))),
            op: ArithOp::Add,
            right: Box::new(Expr::Literal(Literal::Integer(4))),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(7));
    }

    #[test]
    fn eval_arithmetic_null_propagation() {
        let expr = Expr::Arithmetic {
            left: Box::new(Expr::Literal(Literal::Null)),
            op: ArithOp::Add,
            right: Box::new(Expr::Literal(Literal::Integer(4))),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);

        let expr = Expr::Arithmetic {
            left: Box::new(Expr::Literal(Literal::Integer(4))),
            op: ArithOp::Mul,
            right: Box::new(Expr::Literal(Literal::Null)),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    // -----------------------------------------------------------------------
    // Boolean logic (three-valued)
    // -----------------------------------------------------------------------

    #[test]
    fn eval_and_short_circuit() {
        // false AND true = false
        let expr = Expr::And(
            Box::new(Expr::Literal(Literal::Bool(false))),
            Box::new(Expr::Literal(Literal::Bool(true))),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(false));

        // true AND true = true
        let expr = Expr::And(
            Box::new(Expr::Literal(Literal::Bool(true))),
            Box::new(Expr::Literal(Literal::Bool(true))),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(true));
    }

    #[test]
    fn eval_or_short_circuit() {
        // true OR false = true
        let expr = Expr::Or(
            Box::new(Expr::Literal(Literal::Bool(true))),
            Box::new(Expr::Literal(Literal::Bool(false))),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(true));

        // false OR false = false
        let expr = Expr::Or(
            Box::new(Expr::Literal(Literal::Bool(false))),
            Box::new(Expr::Literal(Literal::Bool(false))),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(false));
    }

    #[test]
    fn eval_and_null_three_valued() {
        // Null AND false = false
        let expr = Expr::And(
            Box::new(Expr::Literal(Literal::Null)),
            Box::new(Expr::Literal(Literal::Bool(false))),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(false));

        // Null AND true = Null
        let expr = Expr::And(
            Box::new(Expr::Literal(Literal::Null)),
            Box::new(Expr::Literal(Literal::Bool(true))),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);

        // false AND Null = false
        let expr = Expr::And(
            Box::new(Expr::Literal(Literal::Bool(false))),
            Box::new(Expr::Literal(Literal::Null)),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(false));

        // true AND Null = Null
        let expr = Expr::And(
            Box::new(Expr::Literal(Literal::Bool(true))),
            Box::new(Expr::Literal(Literal::Null)),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    #[test]
    fn eval_or_null_three_valued() {
        // Null OR true = true
        let expr = Expr::Or(
            Box::new(Expr::Literal(Literal::Null)),
            Box::new(Expr::Literal(Literal::Bool(true))),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(true));

        // Null OR false = Null
        let expr = Expr::Or(
            Box::new(Expr::Literal(Literal::Null)),
            Box::new(Expr::Literal(Literal::Bool(false))),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);

        // true OR Null = true
        let expr = Expr::Or(
            Box::new(Expr::Literal(Literal::Bool(true))),
            Box::new(Expr::Literal(Literal::Null)),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(true));

        // false OR Null = Null
        let expr = Expr::Or(
            Box::new(Expr::Literal(Literal::Bool(false))),
            Box::new(Expr::Literal(Literal::Null)),
        );
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    #[test]
    fn eval_not_bool() {
        let expr = Expr::Not(Box::new(Expr::Literal(Literal::Bool(true))));
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(false));

        let expr = Expr::Not(Box::new(Expr::Literal(Literal::Bool(false))));
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(true));
    }

    #[test]
    fn eval_not_null() {
        let expr = Expr::Not(Box::new(Expr::Literal(Literal::Null)));
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    // -----------------------------------------------------------------------
    // IS NULL / IS NOT NULL
    // -----------------------------------------------------------------------

    #[test]
    fn eval_is_null() {
        let expr = Expr::IsNull(Box::new(Expr::Literal(Literal::Null)));
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(true));

        let expr = Expr::IsNull(Box::new(Expr::Literal(Literal::Integer(5))));
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(false));
    }

    #[test]
    fn eval_is_not_null() {
        let expr = Expr::IsNotNull(Box::new(Expr::Literal(Literal::Null)));
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(false));

        let expr = Expr::IsNotNull(Box::new(Expr::Literal(Literal::Integer(5))));
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(true));
    }

    // -----------------------------------------------------------------------
    // Built-in functions
    // -----------------------------------------------------------------------

    #[test]
    fn eval_function_coalesce() {
        let expr = Expr::Function {
            name: "coalesce".into(),
            args: vec![
                Expr::Literal(Literal::Null),
                Expr::Literal(Literal::Null),
                Expr::Literal(Literal::Integer(42)),
                Expr::Literal(Literal::Integer(99)),
            ],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(42));

        // All null → null.
        let expr = Expr::Function {
            name: "coalesce".into(),
            args: vec![Expr::Literal(Literal::Null), Expr::Literal(Literal::Null)],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    #[test]
    fn eval_function_to_string() {
        let expr = Expr::Function {
            name: "toString".into(),
            args: vec![Expr::Literal(Literal::Integer(42))],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!("42"));

        let expr = Expr::Function {
            name: "toString".into(),
            args: vec![Expr::Literal(Literal::Bool(true))],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!("true"));

        let expr = Expr::Function {
            name: "toString".into(),
            args: vec![Expr::Literal(Literal::Null)],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    #[test]
    fn eval_function_size() {
        let expr = Expr::Function {
            name: "size".into(),
            args: vec![Expr::Literal(Literal::String("hello".into()))],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(5));

        let expr = Expr::Function {
            name: "size".into(),
            args: vec![Expr::Literal(Literal::Null)],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    #[test]
    fn eval_function_id() {
        let bindings = sample_bindings();
        let expr = Expr::Function {
            name: "id".into(),
            args: vec![Expr::Var("n".into())],
        };
        assert_eq!(eval_expr(&expr, &bindings).unwrap(), json!("abc123"));
    }

    #[test]
    fn eval_function_type() {
        let bindings = sample_bindings();
        let expr = Expr::Function {
            name: "type".into(),
            args: vec![Expr::Var("n".into())],
        };
        assert_eq!(eval_expr(&expr, &bindings).unwrap(), json!("KNOWS"));
    }

    #[test]
    fn eval_function_abs() {
        let expr = Expr::Function {
            name: "abs".into(),
            args: vec![Expr::Literal(Literal::Integer(-7))],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(7));

        let expr = Expr::Function {
            name: "abs".into(),
            args: vec![Expr::Literal(Literal::Float(-3.25))],
        };
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result.as_f64().unwrap(), 3.25);
    }

    #[test]
    fn eval_function_to_integer() {
        let expr = Expr::Function {
            name: "toInteger".into(),
            args: vec![Expr::Literal(Literal::String("42".into()))],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(42));

        let expr = Expr::Function {
            name: "toInteger".into(),
            args: vec![Expr::Literal(Literal::Float(3.7))],
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), json!(3));
    }

    #[test]
    fn eval_function_to_float() {
        let expr = Expr::Function {
            name: "toFloat".into(),
            args: vec![Expr::Literal(Literal::String("3.25".into()))],
        };
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert!((result.as_f64().unwrap() - 3.25).abs() < f64::EPSILON);
    }

    #[test]
    fn eval_function_keys() {
        let bindings = sample_bindings();
        let expr = Expr::Function {
            name: "keys".into(),
            args: vec![Expr::Var("m".into())],
        };
        let result = eval_expr(&expr, &bindings).unwrap();
        let keys = result.as_array().unwrap();
        let key_strs: Vec<&str> = keys.iter().map(|v| v.as_str().unwrap()).collect();
        assert!(key_strs.contains(&"name"));
        assert!(key_strs.contains(&"age"));
    }

    #[test]
    fn eval_unknown_function_returns_error() {
        let expr = Expr::Function {
            name: "bogus".into(),
            args: vec![],
        };
        let result = eval_expr(&expr, &empty_bindings());
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("unknown function: bogus"),
            "unexpected error: {err}"
        );
    }

    // -----------------------------------------------------------------------
    // filter_passes helper
    // -----------------------------------------------------------------------

    #[test]
    fn filter_passes_true() {
        let expr = Expr::Literal(Literal::Bool(true));
        assert!(filter_passes(&expr, &empty_bindings()).unwrap());
    }

    #[test]
    fn filter_passes_false() {
        let expr = Expr::Literal(Literal::Bool(false));
        assert!(!filter_passes(&expr, &empty_bindings()).unwrap());
    }

    #[test]
    fn filter_passes_null() {
        let expr = Expr::Literal(Literal::Null);
        assert!(!filter_passes(&expr, &empty_bindings()).unwrap());
    }

    #[test]
    fn eval_property_from_bindings() {
        let bindings = sample_bindings();
        let expr = Expr::Comparison {
            left: Box::new(Expr::Property {
                var: "n".into(),
                name: "age".into(),
            }),
            op: CompareOp::Gt,
            right: Box::new(Expr::Literal(Literal::Integer(25))),
        };
        assert_eq!(eval_expr(&expr, &bindings).unwrap(), json!(true));
    }

    #[test]
    fn eval_arithmetic_with_properties() {
        let bindings = sample_bindings();
        let expr = Expr::Arithmetic {
            left: Box::new(Expr::Property {
                var: "n".into(),
                name: "age".into(),
            }),
            op: ArithOp::Add,
            right: Box::new(Expr::Literal(Literal::Integer(5))),
        };
        assert_eq!(eval_expr(&expr, &bindings).unwrap(), json!(35));
    }

    #[test]
    fn eval_division_by_zero_returns_null() {
        let expr = Expr::Arithmetic {
            left: Box::new(Expr::Literal(Literal::Integer(10))),
            op: ArithOp::Div,
            right: Box::new(Expr::Literal(Literal::Integer(0))),
        };
        assert_eq!(eval_expr(&expr, &empty_bindings()).unwrap(), Value::Null);
    }

    // -----------------------------------------------------------------------
    // List comprehensions
    // -----------------------------------------------------------------------

    fn parse_only_expr(query: &str) -> Expr {
        let stmt = crate::parser::parse(query).unwrap();
        match stmt {
            crate::parser::Statement::Match { return_clause, .. }
            | crate::parser::Statement::Return { return_clause } => {
                return_clause.items.into_iter().next().unwrap().expr
            }
            other => panic!("expected Match/Return, got {other:?}"),
        }
    }

    #[test]
    fn eval_list_comprehension_filter_and_project() {
        // [x IN [1,2,3,4] WHERE x > 2 | x * 10] = [30, 40]
        let expr = parse_only_expr("RETURN [x IN [1, 2, 3, 4] WHERE x > 2 | x * 10]");
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, json!([30, 40]));
    }

    #[test]
    fn eval_list_comprehension_filter_only() {
        // [x IN [1,2,3] WHERE x > 1] = [2, 3]
        let expr = parse_only_expr("RETURN [x IN [1, 2, 3] WHERE x > 1]");
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, json!([2, 3]));
    }

    #[test]
    fn eval_list_comprehension_project_only() {
        // [x IN [1,2,3] | x + 1] = [2, 3, 4]
        let expr = parse_only_expr("RETURN [x IN [1, 2, 3] | x + 1]");
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, json!([2, 3, 4]));
    }

    #[test]
    fn eval_list_comprehension_identity() {
        // [x IN [1,2,3]] = [1, 2, 3]
        let expr = parse_only_expr("RETURN [x IN [1, 2, 3]]");
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, json!([1, 2, 3]));
    }

    #[test]
    fn eval_list_comprehension_null_list_is_null() {
        // x IN null → null (per openCypher).
        let expr = parse_only_expr("RETURN [x IN null | x]");
        let result = eval_expr(&expr, &empty_bindings()).unwrap();
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn eval_list_comprehension_does_not_leak_scope_var() {
        // The comprehension variable `x` must be scoped — after evaluation it
        // must not appear in the outer bindings.
        let expr = parse_only_expr("RETURN [x IN [1, 2] | x]");
        let mut bindings = empty_bindings();
        let _ = eval_expr(&expr, &bindings).unwrap();
        assert!(!bindings.contains_key("x"));
        // Also ensure a pre-existing outer `x` is shadowed, not mutated.
        bindings.insert("x".into(), json!("outer"));
        let _ = eval_expr(&expr, &bindings).unwrap();
        assert_eq!(bindings.get("x"), Some(&json!("outer")));
    }

    // -----------------------------------------------------------------------
    // Map projections
    // -----------------------------------------------------------------------

    #[test]
    fn eval_map_projection_properties() {
        let expr = parse_only_expr("MATCH (n) RETURN n {.name, .age}");
        let result = eval_expr(&expr, &sample_bindings()).unwrap();
        assert_eq!(result, json!({"name": "Alice", "age": 30}));
    }

    #[test]
    fn eval_map_projection_literal_entry() {
        let expr = parse_only_expr("MATCH (n) RETURN n {.name, doubled: n.age + n.age}");
        let result = eval_expr(&expr, &sample_bindings()).unwrap();
        assert_eq!(result, json!({"name": "Alice", "doubled": 60}));
    }

    #[test]
    fn eval_map_projection_all() {
        // n {.*} copies every property of n.
        let expr = parse_only_expr("MATCH (n) RETURN n {.*}");
        let result = eval_expr(&expr, &sample_bindings()).unwrap();
        assert_eq!(
            result,
            json!({"name": "Alice", "age": 30, "_id": "abc123", "_type": "KNOWS"})
        );
    }

    #[test]
    fn eval_map_projection_missing_prop_is_null() {
        let expr = parse_only_expr("MATCH (n) RETURN n {.nope}");
        let result = eval_expr(&expr, &sample_bindings()).unwrap();
        assert_eq!(result, json!({"nope": Value::Null}));
    }

    // -----------------------------------------------------------------------
    // Pattern comprehensions require graph-aware evaluation
    // -----------------------------------------------------------------------

    #[test]
    fn eval_pattern_comprehension_requires_graph_context() {
        // The pure-binding evaluator cannot traverse edges; it must fail loud,
        // never silently return an empty/wrong list.
        let expr = parse_only_expr("MATCH (n) RETURN [ (n)-[:KNOWS]->(m) | m.name ]");
        let err = eval_expr(&expr, &empty_bindings()).unwrap_err();
        assert!(
            err.to_string().contains("pattern comprehension"),
            "unexpected error: {err}"
        );
    }
}
