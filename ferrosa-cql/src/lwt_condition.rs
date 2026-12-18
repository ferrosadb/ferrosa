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

//! Module: typed values and comparison for LWT `IF <column> <op> <value>`.
//! Correctness: a condition is compared in its column's CQL type, or refused;
//! it is never decided on a value that did not convert (t_d6aefdaa).
//!
//! A condition's value arrives as a parser [`Term`], which does not say what it
//! denotes: `1765000000000` is a `bigint` or a `timestamp`, and a bound `date`
//! is four raw bytes. [`ResolvedCondition::resolve`] converts it once, with the
//! conversion INSERT and WHERE use, before the row is read or any replica is
//! contacted. A value that does not convert is an error for the client: the
//! alternative, `[applied]=false`, is indistinguishable from a lost race and
//! makes a compare-and-set loop retry forever.

use std::cmp::Ordering;

use ferrosa_common::clustering_order::ColumnKind;

use crate::ast::{IfCondition, IfOperator, Statement, Term};
use crate::bridge;
use crate::error::CqlError;
use crate::types::{encode_value, CqlType, CqlValue};

/// The column an `IF` condition names.
#[derive(Debug, Clone)]
pub struct ConditionColumn {
    pub cql_type: CqlType,
    /// A non-frozen collection, for which empty and null are the same state.
    pub multicell: bool,
}

/// One `IF` condition with its value converted to the column's type.
#[derive(Debug, Clone)]
pub struct ResolvedCondition {
    column: String,
    cql_type: CqlType,
    test: Test,
}

#[derive(Debug, Clone)]
enum Test {
    /// `=`, `!=`, `<`, `<=`, `>`, `>=`; `None` is null.
    Compare(IfOperator, Option<CqlValue>),
    In(Vec<Option<CqlValue>>),
}

impl ResolvedCondition {
    /// Convert `condition`'s value to `column`'s type.
    pub fn resolve(condition: &IfCondition, column: ConditionColumn) -> Result<Self, CqlError> {
        let ConditionColumn {
            cql_type,
            multicell,
        } = column;
        let name = &condition.column;
        let convert = |term: &Term| {
            let value = bridge::term_to_cql_value(term, &cql_type)
                .map_err(|e| CqlError::Invalid(format!("IF condition on column '{name}': {e}")))?;
            Ok::<_, CqlError>(match value {
                CqlValue::Null => None,
                v if multicell && is_empty_collection(&v) => None,
                v => Some(v),
            })
        };
        let test = match (&condition.operator, &condition.value) {
            (IfOperator::In, Term::InList(items)) => {
                Test::In(items.iter().map(convert).collect::<Result<_, _>>()?)
            }
            (IfOperator::In, _) => {
                return Err(CqlError::Invalid(format!(
                    "IF condition on column '{name}': IN requires a list of values"
                )))
            }
            (op, term) => {
                let value = convert(term)?;
                if !matches!(op, IfOperator::Eq | IfOperator::NotEq) {
                    check_orderable(name, &cql_type, term)?;
                }
                Test::Compare(op.clone(), value)
            }
        };
        Ok(Self {
            column: name.clone(),
            cql_type,
            test,
        })
    }

    /// The column this condition reads.
    pub fn column(&self) -> &str {
        &self.column
    }

    /// Whether the condition holds for the column's `current` value.
    pub fn holds(&self, current: Option<&CqlValue>) -> bool {
        let current = non_null(current);
        let compare = |expected: &Option<CqlValue>| match (current, expected) {
            (Some(a), Some(b)) => Some(compare_values(&self.cql_type, a, b)),
            _ => None,
        };
        let equal = |expected: &Option<CqlValue>| match (current, expected) {
            (None, None) => true,
            _ => compare(expected) == Some(Ordering::Equal),
        };
        match &self.test {
            Test::In(values) => values.iter().any(equal),
            Test::Compare(op, expected) => match op {
                IfOperator::Eq => equal(expected),
                IfOperator::NotEq => !equal(expected),
                IfOperator::Lt => compare(expected).is_some_and(Ordering::is_lt),
                IfOperator::LtEq => compare(expected).is_some_and(Ordering::is_le),
                IfOperator::Gt => compare(expected).is_some_and(Ordering::is_gt),
                IfOperator::GtEq => compare(expected).is_some_and(Ordering::is_ge),
                IfOperator::In => unreachable!("resolve() builds Test::In for IN"),
            },
        }
    }
}

/// What an LWT statement's `IF` clause requires of the current row.
#[derive(Debug, Clone)]
pub enum LwtCheck {
    /// `INSERT ... IF NOT EXISTS`.
    NotExists,
    /// `UPDATE`/`DELETE ... IF EXISTS` or `IF <conditions>`.
    Conditions {
        if_exists: bool,
        conditions: Vec<ResolvedCondition>,
    },
}

impl LwtCheck {
    /// The check `stmt` carries, its values typed through `column`; `None` when
    /// the statement is not conditional.
    pub fn for_statement(
        stmt: &Statement,
        column: impl Fn(&str) -> Result<ConditionColumn, CqlError>,
    ) -> Result<Option<Self>, CqlError> {
        let (if_exists, conditions) = match stmt {
            Statement::Insert(s) if s.if_not_exists => return Ok(Some(Self::NotExists)),
            Statement::Update(s) => (s.if_exists, &s.if_conditions),
            Statement::Delete(s) => (s.if_exists, &s.if_conditions),
            _ => return Ok(None),
        };
        if !if_exists && conditions.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self::Conditions {
            if_exists,
            conditions: resolve_conditions(conditions, column)?,
        }))
    }
}

/// Resolve every condition, so a bad one is refused whatever the others decide.
pub fn resolve_conditions(
    conditions: &[IfCondition],
    column: impl Fn(&str) -> Result<ConditionColumn, CqlError>,
) -> Result<Vec<ResolvedCondition>, CqlError> {
    conditions
        .iter()
        .map(|c| ResolvedCondition::resolve(c, column(&c.column)?))
        .collect()
}

fn non_null(value: Option<&CqlValue>) -> Option<&CqlValue> {
    value.filter(|v| !matches!(v, CqlValue::Null))
}

fn is_empty_collection(value: &CqlValue) -> bool {
    match value {
        CqlValue::List(v) | CqlValue::Set(v) => v.is_empty(),
        CqlValue::Map(v) => v.is_empty(),
        _ => false,
    }
}

/// Refuse `<`, `<=`, `>`, `>=` where CQL defines no order.
fn check_orderable(column: &str, cql_type: &CqlType, value: &Term) -> Result<(), CqlError> {
    if matches!(value, Term::Null) {
        return Err(CqlError::Invalid(format!(
            "IF condition on column '{column}': only = and != can compare with null"
        )));
    }
    if contains_duration(cql_type) {
        return Err(CqlError::Invalid(format!(
            "IF condition on column '{column}': durations have no order, use = or !="
        )));
    }
    Ok(())
}

fn contains_duration(cql_type: &CqlType) -> bool {
    match cql_type {
        CqlType::Duration => true,
        CqlType::List(e) | CqlType::Set(e) | CqlType::Vector(e, _) => contains_duration(e),
        CqlType::Map(k, v) => contains_duration(k) || contains_duration(v),
        CqlType::Tuple(types) => types.iter().any(contains_duration),
        CqlType::Udt { fields, .. } => fields.iter().any(|(_, t)| contains_duration(t)),
        _ => false,
    }
}

/// Order two non-null values of `cql_type` as Cassandra does.
///
/// `CqlValue`'s own `Ord` is a total order for sorting, not the CQL one: it
/// orders `decimal` by scale first, `timeuuid` by bytes, `inet` by its text,
/// and a `set` by the order its elements were written in.
///
/// Recursion is bounded by the nesting depth of the column's declared type.
fn compare_values(cql_type: &CqlType, a: &CqlValue, b: &CqlValue) -> Ordering {
    match (cql_type, a, b) {
        (CqlType::Decimal, ..) => compare_encoded(ColumnKind::Decimal, a, b),
        (CqlType::Float, ..) => compare_encoded(ColumnKind::Float, a, b),
        (CqlType::Double, ..) => compare_encoded(ColumnKind::Double, a, b),
        (CqlType::Uuid, ..) => compare_encoded(ColumnKind::Uuid, a, b),
        (CqlType::Timeuuid, ..) => compare_encoded(ColumnKind::TimeUuid, a, b),
        (CqlType::Inet | CqlType::Ascii | CqlType::Varchar, ..) => {
            compare_encoded(ColumnKind::Bytes { fixed: None }, a, b)
        }
        (CqlType::List(e), CqlValue::List(a), CqlValue::List(b)) => a
            .iter()
            .zip(b)
            .map(|(x, y)| compare_values(e, x, y))
            .find(|o| o.is_ne())
            .unwrap_or_else(|| a.len().cmp(&b.len())),
        (CqlType::Set(e), CqlValue::Set(a), CqlValue::Set(b)) => {
            let (a, b) = (sorted_elements(e, a), sorted_elements(e, b));
            a.iter()
                .zip(&b)
                .map(|(x, y)| compare_values(e, x, y))
                .find(|o| o.is_ne())
                .unwrap_or_else(|| a.len().cmp(&b.len()))
        }
        (CqlType::Map(k, v), CqlValue::Map(a), CqlValue::Map(b)) => {
            let (a, b) = (sorted_entries(k, a), sorted_entries(k, b));
            a.iter()
                .zip(&b)
                .map(|(x, y)| {
                    compare_values(k, &x.0, &y.0).then_with(|| compare_values(v, &x.1, &y.1))
                })
                .find(|o| o.is_ne())
                .unwrap_or_else(|| a.len().cmp(&b.len()))
        }
        (CqlType::Tuple(types), CqlValue::Tuple(a), CqlValue::Tuple(b)) => {
            compare_fields(types.iter(), |i| a.get(i)?.as_ref(), |i| b.get(i)?.as_ref())
        }
        (CqlType::Udt { fields, .. }, CqlValue::Udt(a), CqlValue::Udt(b)) => compare_fields(
            fields.iter().map(|(_, t)| t),
            |i| a.get(i)?.1.as_ref(),
            |i| b.get(i)?.1.as_ref(),
        ),
        // Every other type has one variant whose order is the CQL order.
        _ => a.cmp(b),
    }
}

/// Compare through the storage engine's typed order for one CQL type.
fn compare_encoded(kind: ColumnKind, a: &CqlValue, b: &CqlValue) -> Ordering {
    kind.compare_values(&encode_value(a), &encode_value(b))
}

/// A set literal may list its elements in any order, and more than once.
fn sorted_elements<'a>(element: &CqlType, values: &'a [CqlValue]) -> Vec<&'a CqlValue> {
    let mut sorted: Vec<&CqlValue> = values.iter().collect();
    sorted.sort_by(|a, b| compare_values(element, a, b));
    sorted.dedup_by(|a, b| compare_values(element, a, b).is_eq());
    sorted
}

fn sorted_entries<'a>(
    key: &CqlType,
    entries: &'a [(CqlValue, CqlValue)],
) -> Vec<&'a (CqlValue, CqlValue)> {
    let mut sorted: Vec<&(CqlValue, CqlValue)> = entries.iter().collect();
    sorted.sort_by(|a, b| compare_values(key, &a.0, &b.0));
    sorted
}

/// Field by field; a null or missing field sorts before a value.
fn compare_fields<'t, 'v>(
    types: impl Iterator<Item = &'t CqlType>,
    a: impl Fn(usize) -> Option<&'v CqlValue>,
    b: impl Fn(usize) -> Option<&'v CqlValue>,
) -> Ordering {
    types
        .enumerate()
        .map(|(i, t)| match (non_null(a(i)), non_null(b(i))) {
            (Some(x), Some(y)) => compare_values(t, x, y),
            (x, y) => x.is_some().cmp(&y.is_some()),
        })
        .find(|o| o.is_ne())
        .unwrap_or(Ordering::Equal)
}
