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

//! `INSERT … ON CONFLICT DO UPDATE SET` values (lane W2).
//!
//! Each `SET` value is a general scalar expression (`CASE`, function calls,
//! parameters, arithmetic), compiled once per statement by the general planner's
//! compiler and evaluated once per conflicting row. Two rows are in scope:
//!
//! * the **existing** row, bound under the target table's name. It is the inner
//!   scope (depth 0), so an unqualified column reads it, as `UPDATE` does;
//! * the **proposed** row, bound as `excluded` (any ASCII case, as an unquoted
//!   identifier folds). It is the enclosing scope (depth 1).
//!
//! Each value is assignment-cast to its column's type, as a general `UPDATE`'s
//! `SET` is. A subquery is refused (`0A000`), a qualifier naming neither row is
//! `42P01`, and every other unsupported form fails when it is compiled, with the
//! compiler's own SQLSTATE. Nothing is evaluated loosely or skipped.

use std::sync::{Arc, Mutex};

use super::dml::assign;
use super::eval::{eval, Env};
use super::run::{Fence, Frame, Rt};
use super::{has_subquery, Binding, CExpr, Compiler, Ctx, Scope};
use crate::ast::ScalarExpr;
use crate::catalog::MapCatalog;
use crate::plan::ExecError;
use crate::spill::SpillCtx;
use crate::types::{ColumnType, RelSchema, Row, Value};

/// The name the proposed row is bound under.
const EXCLUDED: &str = "excluded";

/// A compiled `ON CONFLICT DO UPDATE SET` list.
#[derive(Debug)]
pub struct ConflictUpdate {
    sets: Vec<(String, CExpr)>,
    width: usize,
    /// Each `$n`'s type as the expressions decide it (`None`: untyped).
    params: Vec<Option<ColumnType>>,
}

/// Compile `assignments` over `columns`, the target table's columns in the order
/// [`ConflictUpdate::eval`]'s rows use. `table` is the name the existing row is
/// bound under.
///
/// # Errors
///
/// `0A000` for a subquery; `42P01` for a qualifier that is neither `table` nor
/// `excluded`; `42703` for an unknown column; `42601` for a column assigned twice;
/// any compile error of an expression (an unknown function, an aggregate).
pub fn compile_conflict_update(
    assignments: &[(String, ScalarExpr)],
    table: &str,
    columns: &RelSchema,
) -> Result<ConflictUpdate, ExecError> {
    let mut qualifiers: Vec<String> = Vec::new();
    for (_, expr) in assignments {
        if has_subquery(expr) {
            return Err(ExecError::Unsupported(
                "a subquery in ON CONFLICT DO UPDATE SET".into(),
            ));
        }
        collect_qualifiers(expr, &mut qualifiers);
    }
    let (targets, excluded) = split_qualifiers(&qualifiers, table)?;
    let outer = Scope {
        bindings: bindings(&excluded, columns),
        parent: None,
    };
    let inner = Scope {
        bindings: bindings(&targets, columns),
        parent: Some(&outer),
    };
    let catalog = MapCatalog::new();
    let compiler = Compiler::new(&catalog, "public");
    // Two query levels: the existing row (inner) and `excluded` (outer).
    compiler.refs.borrow_mut().push(usize::MAX);
    compiler.refs.borrow_mut().push(usize::MAX);
    let compiled = compile_sets(&compiler, assignments, &inner, columns);
    compiler.refs.borrow_mut().pop();
    compiler.refs.borrow_mut().pop();
    let sets = compiled?;
    let mut params = compiler.params.borrow().clone();
    if params.len() < compiler.max_param.get() {
        params.resize(compiler.max_param.get(), None);
    }
    Ok(ConflictUpdate {
        sets,
        width: columns.columns.len(),
        params,
    })
}

/// The spellings the existing row and `excluded` are bound under: every spelling the
/// statement uses (so `EXCLUDED.c` resolves), and the canonical one when none is used.
fn split_qualifiers(
    qualifiers: &[String],
    table: &str,
) -> Result<(Vec<String>, Vec<String>), ExecError> {
    let mut variants: Vec<String> = Vec::new();
    let mut canonical = false;
    let mut excluded: Vec<String> = vec![EXCLUDED.to_string()];
    let mut unknown: Option<&String> = None;
    for q in qualifiers {
        if q.as_str() == table {
            canonical = true;
        } else if q.as_str() == EXCLUDED {
            // Always bound.
        } else if q.eq_ignore_ascii_case(table) {
            variants.push(q.clone());
        } else if q.eq_ignore_ascii_case(EXCLUDED) {
            excluded.push(q.clone());
        } else if unknown.is_none() {
            unknown = Some(q);
        }
    }
    if let Some(q) = unknown {
        return Err(ExecError::eval(
            "42P01",
            format!("missing FROM-clause entry for table \"{q}\""),
        ));
    }
    // The table's own spelling binds first; a second spelling of it makes an
    // unqualified column ambiguous (42702), never silently one of them.
    let mut targets: Vec<String> = Vec::with_capacity(variants.len() + 1);
    if canonical || variants.is_empty() {
        targets.push(table.to_string());
    }
    for v in variants {
        targets.push(v);
    }
    Ok((targets, excluded))
}

/// One binding per name, each over the whole row (slot `i` is column `i`).
fn bindings(names: &[String], columns: &RelSchema) -> Vec<Binding> {
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        out.push(Binding {
            name: name.clone(),
            schema: columns.clone(),
            base: 0,
            remap: Vec::new(),
        });
    }
    out
}

/// The distinct qualifiers of the column references in `expr`, first use first.
fn collect_qualifiers(expr: &ScalarExpr, out: &mut Vec<String>) {
    if let ScalarExpr::Column(c) = expr {
        if let Some(q) = &c.qualifier {
            if !out.contains(q) {
                out.push(q.clone());
            }
        }
    }
    expr.for_each_child(|child| collect_qualifiers(child, out));
}

/// Compile each `col = expr`, assignment-cast to `col`'s type.
fn compile_sets(
    compiler: &Compiler<'_>,
    assignments: &[(String, ScalarExpr)],
    scope: &Scope<'_>,
    columns: &RelSchema,
) -> Result<Vec<(String, CExpr)>, ExecError> {
    let mut out: Vec<(String, CExpr)> = Vec::with_capacity(assignments.len());
    for (name, expr) in assignments {
        let local = columns
            .index_of(name)
            .ok_or_else(|| ExecError::NoSuchColumn(name.clone()))?;
        if out.iter().any(|(n, _)| n == name) {
            return Err(ExecError::eval(
                "42601",
                format!("multiple assignments to same column \"{name}\""),
            ));
        }
        let ty = columns.columns[local].ty;
        let (c, et) = compiler.expr(expr, scope, &[], &mut Ctx::Row { clause: "SET" })?;
        compiler.record(&c, Some(ty));
        out.push((name.clone(), assign(c, et, ty)));
    }
    Ok(out)
}

impl ConflictUpdate {
    /// Each `$n`'s type as the expressions decide it, `$1` first; `None` where no
    /// expression types it (or it does not appear).
    pub fn param_types(&self) -> &[Option<ColumnType>] {
        &self.params
    }

    /// Evaluate every assignment for one conflicting row: `existing` is the stored
    /// row and `proposed` the `excluded` row, both in the compiled column order.
    /// `now_micros` is the statement's `now()`.
    ///
    /// # Errors
    ///
    /// `XX000` for a row of the wrong width; an evaluation error (22012, 22003, a
    /// missing parameter, …), never a NULL in its place.
    pub fn eval(
        &self,
        existing: Vec<Value>,
        proposed: Vec<Value>,
        params: &[Value],
        now_micros: i64,
    ) -> Result<Vec<(String, Value)>, ExecError> {
        if existing.len() != self.width || proposed.len() != self.width {
            return Err(ExecError::eval(
                "XX000",
                format!(
                    "ON CONFLICT rows have {} and {} values, the table has {}",
                    existing.len(),
                    proposed.len(),
                    self.width
                ),
            ));
        }
        let rt = Arc::new(Rt {
            params: Arc::from(params.to_vec()),
            ctx: SpillCtx::default(),
            fence: Arc::new(Fence::default()),
            now_micros,
            memo: Mutex::new(std::collections::HashMap::new()),
        });
        let outer = Arc::new(Frame {
            row: Row(proposed),
            parent: None,
        });
        let row = Row(existing);
        let env = Env {
            row: &row,
            frame: None,
            outer: Some(&outer),
            rt: &rt,
        };
        let mut out = Vec::with_capacity(self.sets.len());
        for (name, expr) in &self.sets {
            out.push((name.clone(), eval(expr, &env)?));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::ConflictAction;
    use crate::types::Column;

    fn columns() -> RelSchema {
        RelSchema::new(vec![
            Column::new("id", ColumnType::BigInt),
            Column::new("n", ColumnType::BigInt),
            Column::new("at", ColumnType::Timestamp),
        ])
    }

    fn compile(set: &str) -> Result<ConflictUpdate, ExecError> {
        let sql = format!("INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET {set}");
        let crate::ast::Statement::Insert(ins) = crate::parse_statement(&sql).expect(&sql) else {
            panic!("not an insert: {sql}")
        };
        let ConflictAction::Update(sets) = ins.on_conflict.expect("ON CONFLICT").action else {
            panic!("not DO UPDATE: {sql}")
        };
        compile_conflict_update(&sets, "t", &columns())
    }

    fn row(id: i64, n: i64, at: i64) -> Vec<Value> {
        vec![Value::Int(id), Value::Int(n), Value::Timestamp(at)]
    }

    #[test]
    fn case_on_a_bound_boolean_keeps_or_resets_from_the_existing_row() {
        let set = compile("at = CASE WHEN $1 THEN now() ELSE t.at END, n = n + excluded.n")
            .expect("compile");
        assert_eq!(set.param_types(), &[Some(ColumnType::Bool)]);
        let keep = set
            .eval(row(1, 2, 100), row(1, 5, 300), &[Value::Bool(false)], 900)
            .expect("eval");
        assert_eq!(
            keep,
            vec![
                ("at".to_string(), Value::Timestamp(100)),
                ("n".to_string(), Value::Int(7)),
            ]
        );
        let reset = set
            .eval(row(1, 2, 100), row(1, 5, 300), &[Value::Bool(true)], 900)
            .expect("eval");
        assert_eq!(reset[0], ("at".to_string(), Value::Timestamp(900)));
    }

    #[test]
    fn excluded_folds_case_and_simple_case_compares_with_its_operand() {
        let set = compile("n = CASE n WHEN 2 THEN EXCLUDED.n * 10 ELSE 0 END").expect("compile");
        let got = set.eval(row(1, 2, 0), row(1, 3, 0), &[], 0).expect("eval");
        assert_eq!(got, vec![("n".to_string(), Value::Int(30))]);
    }

    #[test]
    fn what_cannot_be_evaluated_is_refused_with_a_sqlstate() {
        for (set, want) in [
            ("n = (SELECT 1)", "0A000"),
            ("n = other.n", "42P01"),
            ("n = 1, n = 2", "42601"),
        ] {
            match compile(set) {
                Err(ExecError::Unsupported(_)) => assert_eq!(want, "0A000", "{set}"),
                Err(ExecError::Eval { sqlstate, .. }) => assert_eq!(sqlstate, want, "{set}"),
                other => panic!("{set}: expected {want}, got {other:?}"),
            }
        }
        assert!(matches!(
            compile("nope = 1"),
            Err(ExecError::NoSuchColumn(_))
        ));
        // The inner scope reports the qualifier it lacks first; both are 42703.
        assert!(matches!(
            compile("n = excluded.nope"),
            Err(ExecError::NoSuchColumn(_) | ExecError::UnknownQualifier(_))
        ));
    }
}
