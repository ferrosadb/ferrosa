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

//! The general planner: statements the legacy plan cannot carry.
//!
//! A statement goes here when [`SelectStmt::is_general`] says so: a projected
//! expression, a join on an arbitrary condition (or a LEFT join, or more than one
//! join), a CTE, or a `WHERE`/`HAVING` holding a node the legacy `Expr::Compare`
//! cannot express. The semantics are the ones `specs/lean4/Ferrosa/Sql/Expr.lean`
//! pins: three-valued logic, `WHERE` keeping only TRUE rows, `= ANY` and `NOT IN`
//! over NULLs, `coalesce`.
//!
//! The statement is first *compiled* ([`compile`]): every name resolves against
//! the catalog once, every column reference becomes a `(depth, index)` slot (depth
//! 0 is the query's own row, depth `d` the `d`-th enclosing query's row, which is
//! how a correlated subquery reads its outer row), and every expression gets its
//! static type, so `describe` and execution agree on the output columns.
//!
//! The compiled [`Query`] owns its tables (`Arc`) and its subqueries (`Arc`), so
//! the row stream [`run::open`] builds is `'static` and a suspended portal can
//! hold it. Rows move through the pipeline; nothing is copied except where a row
//! is genuinely duplicated (a join emitting one left row against several right
//! rows).

mod constant;
mod dml;
mod eval;
mod extract;
mod interval;
pub(crate) mod run;
mod upsert;
mod window;

pub use constant::{compile_default, DefaultExpr};
pub(crate) use dml::{compile_dml, infer_dml_params};
pub use upsert::{compile_conflict_update, ConflictUpdate};

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use crate::ast::{
    AggArg, BinOp, ColumnRef, Expr, JoinKind, Operand, Projection, RowSource, ScalarExpr,
    SelectItem, SelectStmt, TableRef, Term, TypeName, UnaryOp,
};
use crate::catalog::{Catalog, SharedTable};
use crate::exec::{AggFunc, AggSpec, CmpOp, SortKey};
use crate::plan::ExecError;
use crate::types::{ArrayElem, Column, ColumnType, RelSchema, Value};

pub(crate) use run::Fence;

/// A compiled `SELECT`.
#[derive(Debug)]
pub(crate) struct Query {
    /// `FROM` first, then each join in order.
    sources: Vec<Source>,
    filter: Option<CExpr>,
    mode: Mode,
    windows: Vec<window::Window>,
    /// The visible output columns.
    columns: Vec<Column>,
    /// Trailing projected values that exist only to sort on; stripped after the sort.
    hidden: usize,
    order: Vec<SortKey>,
    distinct: bool,
    limit: Option<u64>,
    offset: Option<u64>,
    /// `LIMIT $n` / `OFFSET $n`, resolved when the query opens (`Limit.lean`).
    limit_param: Option<usize>,
    offset_param: Option<usize>,
    /// Whether any expression evaluated over this query's rows holds a subquery,
    /// so each row must be lent to it as an outer frame.
    needs_frame: bool,
    /// The highest `$n` the statement references (top level only).
    params_needed: usize,
    /// Whether this query (or a subquery inside it) reads an enclosing query's
    /// row. An uncorrelated subquery has one value per statement and is run once.
    correlated: bool,
    /// When non-zero, the output is sorted on its first `first_per_key` columns
    /// and only the first row of each run of equal values is kept: a DML read
    /// over `UPDATE … FROM` writes each target row once, with its first match
    /// (`Dml.lean`, `firstPerRun_*`).
    first_per_key: usize,
}

#[derive(Debug)]
struct Source {
    kind: JoinKind,
    table: SourceTable,
    /// The join condition, over the combined row of every source up to this one.
    on: Option<CExpr>,
    width: usize,
}

enum SourceTable {
    Table(SharedTable),
    Cte(Arc<Query>),
    Set(Arc<Query>, Arc<Query>, crate::ast::SetOperation),
    /// A select with no FROM: exactly one row with no columns.
    OneRow,
    /// `(VALUES …)`: each row's expressions, evaluated against the enclosing
    /// query's row when the source is scanned.
    Values(Vec<Vec<CExpr>>),
    /// `UNNEST(a, …) [WITH ORDINALITY]`: the array expressions, zipped longest.
    Unnest {
        args: Vec<CExpr>,
        ordinality: bool,
    },
    /// `generate_series(start, stop)` in FROM: one row per integer in the inclusive
    /// range, ascending (t_07aa234b).
    GenerateSeries {
        start: CExpr,
        stop: CExpr,
    },
}

impl std::fmt::Debug for SourceTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SourceTable::Table(t) => f.debug_tuple("Table").field(t.schema()).finish(),
            SourceTable::Cte(q) => f.debug_tuple("Cte").field(q).finish(),
            SourceTable::Set(_, _, op) => f.debug_tuple("Set").field(op).finish(),
            SourceTable::OneRow => f.write_str("OneRow"),
            SourceTable::Values(rows) => f.debug_tuple("Values").field(&rows.len()).finish(),
            SourceTable::Unnest { args, ordinality } => f
                .debug_struct("Unnest")
                .field("args", &args.len())
                .field("ordinality", ordinality)
                .finish(),
            SourceTable::GenerateSeries { .. } => f.write_str("GenerateSeries"),
        }
    }
}

#[derive(Debug)]
enum Mode {
    Fold {
        project: Vec<CExpr>,
        functions: Vec<crate::ast::FoldFunction>,
        order: Vec<SortKey>,
    },
    /// One output row per source row: `project` over the source row.
    Plain { project: Vec<CExpr> },
    /// `pre` (group keys, then aggregate arguments) over the source row feeds the
    /// hash aggregate, whose rows are `[group keys…, aggregate results…]`;
    /// `having` and `project` run over those.
    Aggregate {
        pre: Vec<CExpr>,
        groups: usize,
        aggs: Vec<AggSpec>,
        having: Option<CExpr>,
        project: Vec<CExpr>,
    },
}

/// A compiled scalar expression.
#[derive(Debug)]
pub(crate) enum CExpr {
    Col {
        depth: usize,
        idx: usize,
    },
    Lit(Value),
    /// `$n`, 1-based.
    Param(usize),
    Cast(Box<CExpr>, ColumnType),
    Neg(Box<CExpr>, ColumnType),
    Not(Box<CExpr>),
    /// Arithmetic and `||`; `ty` is the result type (range checks use it).
    Arith {
        op: BinOp,
        left: Box<CExpr>,
        right: Box<CExpr>,
        ty: ColumnType,
    },
    Cmp(CmpOp, Box<CExpr>, Box<CExpr>),
    And(Box<CExpr>, Box<CExpr>),
    Or(Box<CExpr>, Box<CExpr>),
    IsNull(Box<CExpr>, bool),
    InList {
        expr: Box<CExpr>,
        list: Vec<CExpr>,
        negated: bool,
    },
    Between {
        expr: Box<CExpr>,
        low: Box<CExpr>,
        high: Box<CExpr>,
        symmetric: bool,
        negated: bool,
    },
    Any {
        left: Box<CExpr>,
        op: CmpOp,
        right: Box<CExpr>,
    },
    Func(Func, Vec<CExpr>),
    Case {
        operand: Option<Box<CExpr>>,
        whens: Vec<(CExpr, CExpr)>,
        otherwise: Option<Box<CExpr>>,
    },
    Exists(Arc<Query>, bool),
    Subquery(Arc<Query>),
    ArraySubquery(Arc<Query>, ArrayElem),
    Array(Vec<CExpr>, ArrayElem),
    /// A cast whose meaning lives in the catalog (`::regclass`, `::regnamespace`, an
    /// enum type). The PostgreSQL front end rewrites it to a literal before
    /// execution; evaluating one means it was not, and is refused.
    CatalogCast(String),
    /// `x AT TIME ZONE 'UTC'` either way round: the instant's microseconds are
    /// unchanged, only the static type flips between timestamp and timestamptz.
    AtUtc(Box<CExpr>),
    /// A timestamp as a millisecond-precision column stores it (a DML `SET` into
    /// one; see `DmlSpec::store_millis`).
    StoreMillis(Box<CExpr>),
}

/// The functions the engine evaluates. Anything else is refused by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Func {
    Vector(crate::vector::Operation),
    Coalesce,
    NullIf,
    CharLength,
    Lower,
    Upper,
    Mod,
    Abs,
    Ceil,
    Floor,
    Round,
    Power,
    Sqrt,
    Version,
    SplitPart,
    Substring,
    Replace,
    Btrim,
    Ltrim,
    Rtrim,
    OctetLength,
    LikeEscapeMatch,
    Position,
    Concat,
    ToJsonb,
    Greatest,
    Least,
    Now,
    /// `timezone(zone, ts)`, UTC only: flips timestamp ⇄ timestamptz.
    Timezone,
    /// `array_append(array, elem)`; the element type of the result.
    ArrayAppend(ArrayElem),
    ArrayElement,
    ArrayLength,
    Cardinality,
    /// Both JSON object constructors accept scalar and array values.
    JsonBuildObject,
    /// `jsonb_typeof(jsonb)`: the top-level kind's name.
    JsonbTypeof,
    JsonbContains,
    /// `EXTRACT(field FROM source)` (parsed as `extract('field', source)`): numeric.
    Extract,
    /// `date_part('field', source)`: double precision.
    DatePart,
    /// `date_trunc('unit', ts)`: the timestamp truncated to the start of the unit.
    DateTrunc,
    /// `pg_sleep(seconds)`: sleeps, returns `void`.
    PgSleep,
}

/// Plan-time type of an expression. `None` is an untyped NULL or parameter,
/// which takes its type from context.
type Ty = Option<ColumnType>;

/// A compiled expression with its plan-time type.
type Typed = (CExpr, Ty);

/// Compile `stmt` against `catalog`.
pub(crate) fn compile(
    stmt: &SelectStmt,
    catalog: &dyn Catalog,
    default_schema: &str,
) -> Result<Arc<Query>, ExecError> {
    let compiler = Compiler::new(catalog, default_schema);
    let mut q = compiler.query(stmt, None, &[])?;
    q.params_needed = compiler.max_param.get();
    Ok(Arc::new(q))
}

/// The output columns of a compiled query.
pub(crate) fn columns(query: &Query) -> &[Column] {
    &query.columns
}

/// Infer each `$n`'s type from what it is compared, combined or cast with.
pub(crate) fn infer_params(
    stmt: &SelectStmt,
    catalog: &dyn Catalog,
    default_schema: &str,
) -> Result<Vec<ColumnType>, ExecError> {
    let compiler = Compiler::new(catalog, default_schema);
    compiler.query(stmt, None, &[])?;
    Ok(compiler.inferred_params())
}

struct Compiler<'c> {
    catalog: &'c dyn Catalog,
    default_schema: &'c str,
    /// Each `$n`'s type, as the first typed context it meets decides it.
    params: RefCell<Vec<Option<ColumnType>>>,
    max_param: Cell<usize>,
    /// One entry per query being compiled (outermost first): the lowest query
    /// level any column inside it reads. Below its own level means correlated.
    refs: RefCell<Vec<usize>>,
}

impl<'c> Compiler<'c> {
    fn new(catalog: &'c dyn Catalog, default_schema: &'c str) -> Self {
        Compiler {
            catalog,
            default_schema,
            params: RefCell::new(Vec::new()),
            max_param: Cell::new(0),
            refs: RefCell::new(Vec::new()),
        }
    }

    /// Each `$n`'s inferred type, `$1` first; a parameter no context typed is
    /// `text`, as PostgreSQL treats an unknown.
    fn inferred_params(&self) -> Vec<ColumnType> {
        let mut types: Vec<ColumnType> = self
            .params
            .borrow()
            .iter()
            .map(|t| t.unwrap_or(ColumnType::Text))
            .collect();
        if types.len() < self.max_param.get() {
            types.resize(self.max_param.get(), ColumnType::Text);
        }
        types
    }
}

/// One relation visible to column references.
struct Binding {
    name: String,
    schema: RelSchema,
    base: usize,
    /// Per-column slot overrides; empty means column `i` is slot `base + i`. A
    /// DML read routes an assigned target column to its `SET` value this way, so
    /// `RETURNING` reads the new row (`Dml.lean`, `returning_sees_new_row`).
    remap: Vec<Option<usize>>,
}

impl Binding {
    /// The row slot of local column `local`.
    fn slot(&self, local: usize) -> usize {
        self.remap
            .get(local)
            .copied()
            .flatten()
            .unwrap_or(self.base + local)
    }
}

/// The names a query's expressions resolve against, and the enclosing query's.
struct Scope<'p> {
    bindings: Vec<Binding>,
    parent: Option<&'p Scope<'p>>,
}

/// How an expression's column references and aggregates resolve.
enum Ctx<'a> {
    /// Over the source row; aggregates refused (`WHERE`, `ON`, plain projection).
    Row { clause: &'static str },
    /// Over the aggregate's output row.
    Post(&'a mut AggPlan),
}

/// What an aggregate query collects while its post-aggregate expressions compile.
struct AggPlan {
    /// Group keys as source-row slots (`GROUP BY` names columns only).
    groups: Vec<usize>,
    group_types: Vec<ColumnType>,
    /// Interned aggregates: function, argument slot in the source row, its type.
    aggs: Vec<(AggFunc, Option<usize>, Option<ColumnType>)>,
}

impl AggPlan {
    fn slot_of_group(&self, idx: usize) -> Option<usize> {
        self.groups.iter().position(|&g| g == idx)
    }

    fn intern(&mut self, func: AggFunc, arg: Option<usize>, ty: Option<ColumnType>) -> usize {
        let at = self
            .aggs
            .iter()
            .position(|(f, a, _)| *f == func && *a == arg)
            .unwrap_or_else(|| {
                self.aggs.push((func, arg, ty));
                self.aggs.len() - 1
            });
        self.groups.len() + at
    }
}

/// CTEs visible to a query: name and compiled query.
type Ctes = [(String, Arc<Query>)];

impl Compiler<'_> {
    fn query(
        &self,
        stmt: &SelectStmt,
        parent: Option<&Scope<'_>>,
        outer_ctes: &Ctes,
    ) -> Result<Query, ExecError> {
        let level = {
            let mut refs = self.refs.borrow_mut();
            refs.push(usize::MAX);
            refs.len() - 1
        };
        let compiled = self.query_body(stmt, parent, outer_ctes);
        let lowest = {
            let mut refs = self.refs.borrow_mut();
            let lowest = refs.pop().expect("pushed above");
            debug_assert_eq!(refs.len(), level);
            // What this query reads from further out, its parent reads too.
            if let Some(parent_lowest) = refs.last_mut() {
                *parent_lowest = (*parent_lowest).min(lowest);
            }
            lowest
        };
        let mut q = compiled?;
        q.correlated = lowest < level;
        Ok(q)
    }

    fn query_body(
        &self,
        stmt: &SelectStmt,
        parent: Option<&Scope<'_>>,
        outer_ctes: &Ctes,
    ) -> Result<Query, ExecError> {
        if stmt.join.is_some() && !stmt.joins.is_empty() {
            return Err(ExecError::Unsupported("mixing join forms".into()));
        }
        let mut ctes: Vec<(String, Arc<Query>)> = outer_ctes.to_vec();
        for cte in &stmt.ctes {
            let q = self.query(&cte.query, None, &ctes)?;
            ctes.push((cte.name.clone(), Arc::new(q)));
        }

        let mut scope = Scope {
            bindings: Vec::new(),
            parent,
        };
        let mut sources = Vec::with_capacity(1 + stmt.joins.len());
        let mut needs_frame = false;
        let (table, schema) = self.source(&stmt.from, parent, &ctes)?;
        self.bind(&mut scope, &stmt.from, schema)?;
        sources.push(Source {
            kind: JoinKind::Inner,
            width: scope.bindings[0].schema.width(),
            table,
            on: None,
        });
        for join in self.joins_of(stmt) {
            let (table, schema) = self.source(&join.table, parent, &ctes)?;
            let width = schema.width();
            self.bind(&mut scope, &join.table, schema)?;
            let (on, _) = self.expr(&join.on, &scope, &ctes, &mut Ctx::Row { clause: "JOIN" })?;
            needs_frame |= has_subquery(&join.on);
            sources.push(Source {
                kind: join.kind,
                table,
                on: Some(on),
                width,
            });
        }

        for n in stmt.limit_param.iter().chain(stmt.offset_param.iter()) {
            self.max_param.set(self.max_param.get().max(*n));
            self.record(&CExpr::Param(*n), Some(ColumnType::BigInt));
        }
        let filter = match &stmt.filter {
            Some(f) => {
                needs_frame |= condition_has_subquery(f);
                Some(self.condition(f, &scope, &ctes, &mut Ctx::Row { clause: "WHERE" })?)
            }
            None => None,
        };

        if stmt.from.is_no_relation() && matches!(stmt.projection, Projection::Star) {
            return Err(ExecError::eval(
                "42601",
                "SELECT * with no tables specified is not valid",
            ));
        }
        let items = self.items(stmt, &scope);
        needs_frame |= items.iter().any(|(e, _)| has_subquery(e));
        let aggregate = !stmt.group_by.is_empty()
            || stmt.having.is_some()
            || items.iter().any(|(e, _)| has_aggregate(e));
        let mut q = Query {
            sources,
            filter,
            windows: Vec::new(),
            mode: Mode::Plain {
                project: Vec::new(),
            },
            columns: Vec::new(),
            hidden: 0,
            order: Vec::new(),
            distinct: stmt.distinct,
            limit: stmt.limit,
            offset: stmt.offset,
            limit_param: stmt.limit_param,
            offset_param: stmt.offset_param,
            needs_frame,
            params_needed: 0,
            correlated: false,
            first_per_key: 0,
        };
        if items
            .iter()
            .any(|(expr, _)| matches!(expr, ScalarExpr::Fold { .. }))
        {
            if aggregate || !stmt.order_by.is_empty() {
                return Err(ExecError::Unsupported(
                    "grouped or mixed text/boolean aggregate".into(),
                ));
            }
            let mut project = Vec::new();
            let mut functions = Vec::new();
            let mut order = Vec::new();
            for (expr, name) in items {
                let ScalarExpr::Fold { function, arg } = expr else {
                    return Err(ExecError::Unsupported("mixed aggregate projection".into()));
                };
                let (c, ty) = self.expr(
                    &arg,
                    &scope,
                    &ctes,
                    &mut Ctx::Row {
                        clause: "aggregate argument",
                    },
                )?;
                let expected =
                    if let crate::ast::FoldFunction::StringAgg { order: keys, .. } = &function {
                        let keys = keys
                            .iter()
                            .map(|(col, dir)| {
                                Ok(SortKey {
                                    col: local_column(&scope, col)?.0,
                                    dir: *dir,
                                })
                            })
                            .collect::<Result<Vec<_>, ExecError>>()?;
                        if !keys.is_empty() {
                            if !order.is_empty() && order != keys {
                                return Err(ExecError::Unsupported(
                                    "different aggregate orders".into(),
                                ));
                            }
                            order = keys;
                        }
                        ColumnType::Text
                    } else {
                        ColumnType::Bool
                    };
                if ty.is_some_and(|t| t != expected) {
                    return Err(ExecError::eval("42883", "invalid aggregate argument type"));
                }
                project.push(c);
                functions.push(function);
                q.columns.push(Column::new(name, expected));
            }
            q.mode = Mode::Fold {
                project,
                functions,
                order,
            };
        } else if aggregate {
            self.aggregate(stmt, &scope, &ctes, items, &mut q)?;
        } else {
            self.plain(stmt, &scope, &ctes, items, &mut q)?;
        }
        Ok(q)
    }

    /// The general joins, or the legacy equi-join restated as one.
    fn joins_of(&self, stmt: &SelectStmt) -> Vec<crate::ast::JoinClause> {
        match &stmt.join {
            Some(j) => vec![crate::ast::JoinClause {
                kind: JoinKind::Inner,
                table: j.table.clone(),
                on: ScalarExpr::Binary {
                    op: BinOp::Cmp(CmpOp::Eq),
                    left: Box::new(ScalarExpr::Column(j.left.clone())),
                    right: Box::new(ScalarExpr::Column(j.right.clone())),
                },
            }],
            None => stmt.joins.clone(),
        }
    }

    /// A FROM item's rows and schema. `parent` is the enclosing query's scope: a
    /// computed item (`VALUES` / `UNNEST`) compiles its expressions there, so it reads
    /// an outer row but never a sibling FROM item (no `LATERAL`).
    fn source(
        &self,
        table: &TableRef,
        parent: Option<&Scope<'_>>,
        ctes: &Ctes,
    ) -> Result<(SourceTable, RelSchema), ExecError> {
        let rename = |mut schema: RelSchema| -> Result<RelSchema, ExecError> {
            if table.column_aliases.len() > schema.width() {
                return Err(ExecError::eval("42P10", "too many column aliases"));
            }
            for (column, alias) in schema.columns.iter_mut().zip(&table.column_aliases) {
                column.name.clone_from(alias);
            }
            Ok(schema)
        };
        if let Some(rows) = table.rows.as_deref() {
            return self.row_source(table.binding_name(), rows, parent, ctes);
        }
        if table.is_no_relation() {
            return Ok((SourceTable::OneRow, RelSchema::new(Vec::new())));
        }
        if table.schema.is_none() {
            if let Some((_, q)) = ctes.iter().rev().find(|(n, _)| *n == table.table) {
                let schema = RelSchema::new(q.columns.clone());
                return Ok((SourceTable::Cte(Arc::clone(q)), rename(schema)?));
            }
        }
        let schema_name = table.schema.as_deref().unwrap_or(self.default_schema);
        let provider = self
            .catalog
            .resolve(schema_name, &table.table)
            .ok_or_else(|| ExecError::NoSuchTable {
                schema: schema_name.to_string(),
                table: table.table.clone(),
            })?;
        let schema = provider.schema().clone();
        Ok((SourceTable::Table(provider), rename(schema)?))
    }

    fn row_source(
        &self,
        name: &str,
        rows: &RowSource,
        parent: Option<&Scope<'_>>,
        ctes: &Ctes,
    ) -> Result<(SourceTable, RelSchema), ExecError> {
        let scope = Scope {
            bindings: Vec::new(),
            parent,
        };
        let exprs: Vec<&ScalarExpr> = match rows {
            RowSource::Set { .. } => Vec::new(),
            RowSource::Values { rows, .. } => {
                let mut all = Vec::new();
                for row in rows {
                    all.extend(row.iter());
                }
                all
            }
            RowSource::Unnest { args, .. } => args.iter().collect(),
            RowSource::GenerateSeries { start, stop, .. } => vec![start.as_ref(), stop.as_ref()],
        };
        if exprs.iter().any(|e| has_subquery(e)) {
            return Err(ExecError::Unsupported(format!(
                "a subquery inside the FROM item \"{name}\""
            )));
        }
        let compile = |e: &ScalarExpr, clause: &'static str| {
            self.expr(e, &scope, ctes, &mut Ctx::Row { clause })
        };
        match rows {
            RowSource::Set { left, right, op } => {
                let find = |name: &str| {
                    ctes.iter()
                        .rev()
                        .find(|(n, _)| n == name)
                        .map(|(_, q)| Arc::clone(q))
                        .ok_or_else(|| ExecError::Unsupported("missing set operand".into()))
                };
                let (lhs, rhs) = (find(left)?, find(right)?);
                if lhs
                    .columns
                    .iter()
                    .map(|c| c.ty)
                    .ne(rhs.columns.iter().map(|c| c.ty))
                {
                    return Err(ExecError::eval(
                        "42804",
                        "set operands require matching column counts and types",
                    ));
                }
                if *op == crate::ast::SetOperation::RecursiveUnionAll
                    && (!matches!(rhs.mode, Mode::Plain { .. })
                        || !rhs.windows.is_empty()
                        || rhs.needs_frame
                        || !rhs.order.is_empty()
                        || rhs.limit.is_some()
                        || rhs.offset.is_some()
                        || rhs.limit_param.is_some()
                        || rhs.offset_param.is_some())
                {
                    return Err(ExecError::Unsupported("non-scalar recursive step".into()));
                }
                let schema = RelSchema::new(lhs.columns.clone());
                Ok((SourceTable::Set(lhs, rhs, *op), schema))
            }
            RowSource::Values { rows, columns } => {
                let width = if rows.is_empty() { 0 } else { rows[0].len() };
                if rows.iter().any(|r| r.len() != width) {
                    return Err(ExecError::eval(
                        "42601",
                        "VALUES lists must all be the same length",
                    ));
                }
                let mut types: Vec<Ty> = vec![None; width];
                let mut compiled = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut out = Vec::with_capacity(width);
                    for (i, e) in row.iter().enumerate() {
                        let (c, ty) = compile(e, "VALUES")?;
                        types[i] = unify_values_type(types[i], ty)?;
                        out.push(c);
                    }
                    compiled.push(out);
                }
                let tys: Vec<ColumnType> = types
                    .into_iter()
                    .map(|t| t.unwrap_or(ColumnType::Text))
                    .collect();
                let schema = item_schema(name, columns, &tys, |i| format!("column{}", i + 1))?;
                Ok((SourceTable::Values(compiled), schema))
            }
            RowSource::GenerateSeries {
                start,
                stop,
                columns,
            } => {
                // Two integer expressions, one output column. The series is generated
                // when the source is scanned (see run.rs), because the bounds are
                // evaluated against the enclosing row.
                let (c_start, ty_start) = compile(start, "generate_series")?;
                let (c_stop, ty_stop) = compile(stop, "generate_series")?;
                for t in [ty_start, ty_stop].into_iter().flatten() {
                    if !matches!(t, ColumnType::Int | ColumnType::BigInt) {
                        return Err(ExecError::eval(
                            "42883",
                            format!("function generate_series has no variant taking {t:?}"),
                        ));
                    }
                }
                let schema = item_schema(name, columns, &[ColumnType::Int], |_| name.to_string())?;
                Ok((
                    SourceTable::GenerateSeries {
                        start: c_start,
                        stop: c_stop,
                    },
                    schema,
                ))
            }
            RowSource::Unnest {
                args,
                ordinality,
                columns,
            } => {
                let mut compiled = Vec::with_capacity(args.len());
                let mut tys = Vec::with_capacity(args.len() + 1);
                for e in args {
                    let (c, ty) = compile(e, "UNNEST")?;
                    tys.push(match ty {
                        Some(ColumnType::Array(elem)) => elem_type(elem),
                        Some(ColumnType::TextArray) => ColumnType::Text,
                        other => {
                            return Err(ExecError::eval(
                                "42804",
                                format!("UNNEST needs an array argument, not {other:?}"),
                            ))
                        }
                    });
                    compiled.push(c);
                }
                if *ordinality {
                    tys.push(ColumnType::BigInt);
                }
                let single = args.len() == 1;
                let schema = item_schema(name, columns, &tys, |i| {
                    if *ordinality && i == args.len() {
                        "ordinality".to_string()
                    } else if single {
                        name.to_string()
                    } else {
                        "unnest".to_string()
                    }
                })?;
                Ok((
                    SourceTable::Unnest {
                        args: compiled,
                        ordinality: *ordinality,
                    },
                    schema,
                ))
            }
        }
    }

    fn bind(
        &self,
        scope: &mut Scope<'_>,
        table: &TableRef,
        schema: RelSchema,
    ) -> Result<(), ExecError> {
        let name = table.binding_name().to_string();
        if scope.bindings.iter().any(|b| b.name == name) {
            return Err(ExecError::eval(
                "42712",
                format!("table name \"{name}\" specified more than once"),
            ));
        }
        let base = scope
            .bindings
            .last()
            .map_or(0, |b| b.base + b.schema.width());
        scope.bindings.push(Binding {
            name,
            schema,
            base,
            remap: Vec::new(),
        });
        Ok(())
    }

    /// The SELECT list as expressions with output names (`*` expands).
    fn items(&self, stmt: &SelectStmt, scope: &Scope<'_>) -> Vec<(ScalarExpr, String)> {
        match &stmt.projection {
            Projection::Star => scope
                .bindings
                .iter()
                .flat_map(|b| {
                    b.schema.columns.iter().map(move |c| {
                        let col = ColumnRef {
                            qualifier: Some(b.name.clone()),
                            name: c.name.clone(),
                        };
                        (ScalarExpr::Column(col), c.name.clone())
                    })
                })
                .collect(),
            Projection::Items(items) => items.iter().map(item_expr).collect(),
        }
    }

    fn plain(
        &self,
        stmt: &SelectStmt,
        scope: &Scope<'_>,
        ctes: &Ctes,
        items: Vec<(ScalarExpr, String)>,
        q: &mut Query,
    ) -> Result<(), ExecError> {
        let mut project = Vec::with_capacity(items.len());
        let mut hidden = Vec::new();
        let mut ctx = Ctx::Row { clause: "SELECT" };
        for (expr, name) in &items {
            if matches!(expr, ScalarExpr::Window { .. }) {
                let (input, ty, w) =
                    window::compile(expr, scope, project.len(), items.len(), &mut hidden)?;
                q.windows.push(w);
                project.push(input);
                q.columns.push(Column::new(name.clone(), ty));
                continue;
            }
            let (c, ty) = self.expr(expr, scope, ctes, &mut ctx)?;
            project.push(c);
            q.columns
                .push(Column::new(name.clone(), ty.unwrap_or(ColumnType::Text)));
        }
        q.hidden += hidden.len();
        project.extend(hidden);
        for item in &stmt.order_by {
            if let Some(distance) = &item.distance {
                self.refuse_hidden_under_distinct(q, &item.column)?;
                let (expr, _) = self.expr(distance, scope, ctes, &mut ctx)?;
                q.order.push(SortKey {
                    col: project.len(),
                    dir: item.dir,
                });
                project.push(expr);
                q.hidden += 1;
                continue;
            }
            let col = match self.output_slot(&item.column, q)? {
                Some(i) => i,
                None => {
                    self.refuse_hidden_under_distinct(q, &item.column)?;
                    let (c, _) = self.column(&item.column, scope)?;
                    project.push(c);
                    q.hidden += 1;
                    project.len() - 1
                }
            };
            q.order.push(SortKey { col, dir: item.dir });
        }
        q.mode = Mode::Plain { project };
        Ok(())
    }

    fn aggregate(
        &self,
        stmt: &SelectStmt,
        scope: &Scope<'_>,
        ctes: &Ctes,
        items: Vec<(ScalarExpr, String)>,
        q: &mut Query,
    ) -> Result<(), ExecError> {
        let mut plan = AggPlan {
            groups: Vec::with_capacity(stmt.group_by.len()),
            group_types: Vec::with_capacity(stmt.group_by.len()),
            aggs: Vec::new(),
        };
        for g in &stmt.group_by {
            let (idx, ty) = local_column(scope, g)?;
            plan.groups.push(idx);
            plan.group_types.push(ty);
        }
        let mut project = Vec::with_capacity(items.len());
        for (expr, name) in &items {
            let (c, ty) = self.expr(expr, scope, ctes, &mut Ctx::Post(&mut plan))?;
            project.push(c);
            q.columns
                .push(Column::new(name.clone(), ty.unwrap_or(ColumnType::Text)));
        }
        let having = match &stmt.having {
            Some(h) => {
                q.needs_frame |= condition_has_subquery(h);
                Some(self.condition(h, scope, ctes, &mut Ctx::Post(&mut plan))?)
            }
            None => None,
        };
        for item in &stmt.order_by {
            if item.distance.is_some() {
                return Err(ExecError::Unsupported(
                    "aggregate ORDER BY vector distance".into(),
                ));
            }
            let col = match self.output_slot(&item.column, q)? {
                Some(i) => i,
                None => {
                    self.refuse_hidden_under_distinct(q, &item.column)?;
                    let (c, _) = self.expr(
                        &ScalarExpr::Column(item.column.clone()),
                        scope,
                        ctes,
                        &mut Ctx::Post(&mut plan),
                    )?;
                    project.push(c);
                    q.hidden += 1;
                    project.len() - 1
                }
            };
            q.order.push(SortKey { col, dir: item.dir });
        }
        let groups = plan.groups.len();
        let mut pre: Vec<CExpr> = plan
            .groups
            .iter()
            .map(|&idx| CExpr::Col { depth: 0, idx })
            .collect();
        let mut aggs = Vec::with_capacity(plan.aggs.len());
        for (func, arg, ty) in plan.aggs {
            let slot = arg.map(|idx| {
                pre.push(CExpr::Col { depth: 0, idx });
                pre.len() - 1
            });
            aggs.push(AggSpec {
                func,
                arg: slot,
                arg_type: ty,
            });
        }
        q.mode = Mode::Aggregate {
            pre,
            groups,
            aggs,
            having,
            project,
        };
        Ok(())
    }

    fn refuse_hidden_under_distinct(&self, q: &Query, col: &ColumnRef) -> Result<(), ExecError> {
        if q.distinct {
            return Err(ExecError::eval(
                "42P10",
                format!(
                    "for SELECT DISTINCT, ORDER BY expressions must appear in select list: {}",
                    col.qualified_name()
                ),
            ));
        }
        Ok(())
    }

    /// An `ORDER BY` key naming an output column (by name or ordinal).
    fn output_slot(&self, col: &ColumnRef, q: &Query) -> Result<Option<usize>, ExecError> {
        if col.qualifier.is_some() {
            return Ok(None);
        }
        if let Ok(n) = col.name.parse::<usize>() {
            return if (1..=q.columns.len()).contains(&n) {
                Ok(Some(n - 1))
            } else {
                Err(ExecError::InvalidOrderBy(col.name.clone()))
            };
        }
        let mut hits = q
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.name == col.name);
        match (hits.next(), hits.next()) {
            (Some((i, _)), None) => Ok(Some(i)),
            (Some(_), Some(_)) => Err(ExecError::AmbiguousColumn(col.name.clone())),
            _ => Ok(None),
        }
    }

    /// A legacy-shaped condition (`Compare`/`And`/`Or`/`Not`/`Scalar`).
    fn condition(
        &self,
        expr: &Expr,
        scope: &Scope<'_>,
        ctes: &Ctes,
        ctx: &mut Ctx<'_>,
    ) -> Result<CExpr, ExecError> {
        Ok(match expr {
            Expr::And(a, b) => CExpr::And(
                Box::new(self.condition(a, scope, ctes, ctx)?),
                Box::new(self.condition(b, scope, ctes, ctx)?),
            ),
            Expr::Or(a, b) => CExpr::Or(
                Box::new(self.condition(a, scope, ctes, ctx)?),
                Box::new(self.condition(b, scope, ctes, ctx)?),
            ),
            Expr::Not(a) => CExpr::Not(Box::new(self.condition(a, scope, ctes, ctx)?)),
            Expr::Scalar(e) => self.expr(e, scope, ctes, ctx)?.0,
            Expr::Compare { left, op, value } => {
                let left = match left {
                    Operand::Column(c) => ScalarExpr::Column(c.clone()),
                    Operand::Aggregate { func, arg } => ScalarExpr::Aggregate {
                        func: *func,
                        arg: arg.clone(),
                    },
                };
                let (l, lt) = self.expr(&left, scope, ctes, ctx)?;
                let r = term(value)?;
                if let CExpr::Param(n) = r {
                    self.max_param.set(self.max_param.get().max(n));
                }
                self.record(&r, lt);
                let rt = match &r {
                    CExpr::Lit(v) => literal_type(v),
                    _ => None,
                };
                let ((l, _), (r, _)) = comparable((l, lt), (r, rt))?;
                CExpr::Cmp(*op, Box::new(l), Box::new(r))
            }
        })
    }

    /// Compile one expression, returning it with its type. The parser bounds the
    /// tree's depth; the stack grows on demand so debug-build frames cannot
    /// overflow a worker stack within that bound.
    fn expr(
        &self,
        expr: &ScalarExpr,
        scope: &Scope<'_>,
        ctes: &Ctes,
        ctx: &mut Ctx<'_>,
    ) -> Result<(CExpr, Ty), ExecError> {
        stacker::maybe_grow(64 * 1024, 1024 * 1024, || {
            self.expr_node(expr, scope, ctes, ctx)
        })
    }

    fn expr_node(
        &self,
        expr: &ScalarExpr,
        scope: &Scope<'_>,
        ctes: &Ctes,
        ctx: &mut Ctx<'_>,
    ) -> Result<(CExpr, Ty), ExecError> {
        let sub = |e: &ScalarExpr, ctx: &mut Ctx<'_>| self.expr(e, scope, ctes, ctx);
        Ok(match expr {
            ScalarExpr::Column(col) => self.column_in(col, scope, ctx)?,
            ScalarExpr::Literal(v) => (CExpr::Lit(v.clone()), literal_type(v)),
            ScalarExpr::Param(n) => {
                self.max_param.set(self.max_param.get().max(*n));
                (CExpr::Param(*n), None)
            }
            ScalarExpr::Cast { expr, ty } if catalog_cast_type(ty).is_some() => {
                // Resolved by the front end before execution; typed here so Parse and
                // Describe work. Reaching evaluation unresolved is an error.
                let target = catalog_cast_type(ty).expect("guarded");
                // The operand still compiles, so its own errors surface here.
                let _operand = sub(expr, ctx)?;
                (CExpr::CatalogCast(ty.name.clone()), Some(target))
            }
            ScalarExpr::Cast { expr, ty } => {
                let target = cast_type(ty)?;
                let (inner, _) = sub(expr, ctx)?;
                self.record(&inner, Some(target));
                (CExpr::Cast(Box::new(inner), target), Some(target))
            }
            ScalarExpr::Unary {
                op: UnaryOp::Neg,
                expr,
            } => {
                let (inner, ty) = sub(expr, ctx)?;
                let ty = ty.unwrap_or(ColumnType::Int);
                (CExpr::Neg(Box::new(inner), ty), Some(ty))
            }
            ScalarExpr::Unary {
                op: UnaryOp::Not,
                expr,
            } => (
                CExpr::Not(Box::new(sub(expr, ctx)?.0)),
                Some(ColumnType::Bool),
            ),
            ScalarExpr::Binary { op, left, right } => {
                let (l, lt) = sub(left, ctx)?;
                let (r, rt) = sub(right, ctx)?;
                if !matches!(
                    op,
                    BinOp::And
                        | BinOp::Or
                        | BinOp::Concat
                        | BinOp::JsonGet
                        | BinOp::JsonGetText
                        | BinOp::JsonHasKey
                ) {
                    self.record(&l, rt);
                    self.record(&r, lt);
                }
                if let BinOp::Cmp(_) = op {
                    let ((l, lt), (r, rt)) = comparable((l, lt), (r, rt))?;
                    binary(*op, l, lt, r, rt)?
                } else {
                    binary(*op, l, lt, r, rt)?
                }
            }
            ScalarExpr::IsNull { expr, negated } => (
                CExpr::IsNull(Box::new(sub(expr, ctx)?.0), *negated),
                Some(ColumnType::Bool),
            ),
            ScalarExpr::InList {
                expr,
                list,
                negated,
            } => {
                let (e, et) = sub(expr, ctx)?;
                let mut items = Vec::with_capacity(list.len());
                for x in list {
                    let (c, ct) = sub(x, ctx)?;
                    self.record(&c, et);
                    self.record(&e, ct);
                    let (_, (c, _)) = comparable((CExpr::Lit(Value::Null), et), (c, ct))?;
                    items.push(c);
                }
                let list = items;
                (
                    CExpr::InList {
                        expr: Box::new(e),
                        list,
                        negated: *negated,
                    },
                    Some(ColumnType::Bool),
                )
            }
            ScalarExpr::Between {
                expr,
                low,
                high,
                symmetric,
                negated,
            } => {
                let (e, et) = sub(expr, ctx)?;
                let (lo, lot) = sub(low, ctx)?;
                let (hi, hit) = sub(high, ctx)?;
                let (_, (lo, lot)) = comparable((CExpr::Lit(Value::Null), et), (lo, lot))?;
                let (_, (hi, hit)) = comparable((CExpr::Lit(Value::Null), et), (hi, hit))?;
                self.record(&lo, et);
                self.record(&hi, et);
                self.record(&e, lot.or(hit));
                (
                    CExpr::Between {
                        expr: Box::new(e),
                        low: Box::new(lo),
                        high: Box::new(hi),
                        symmetric: *symmetric,
                        negated: *negated,
                    },
                    Some(ColumnType::Bool),
                )
            }
            ScalarExpr::Any { left, op, right } => {
                let (l, lt) = sub(left, ctx)?;
                let (r, rt) = sub(right, ctx)?;
                if let Some(t) = lt {
                    self.record(&r, array_elem(t).ok().map(ColumnType::Array));
                }
                if let Some(ColumnType::Array(e)) = rt {
                    self.record(&l, Some(elem_type(e)));
                }
                (
                    CExpr::Any {
                        left: Box::new(l),
                        op: *op,
                        right: Box::new(r),
                    },
                    Some(ColumnType::Bool),
                )
            }
            ScalarExpr::Func { name, args } => {
                let mut compiled = Vec::with_capacity(args.len());
                let mut types = Vec::with_capacity(args.len());
                for a in args {
                    let (c, t) = sub(a, ctx)?;
                    compiled.push(c);
                    types.push(t);
                }
                let (func, ty) = function(name, &types)?;
                if matches!(func, Func::Vector(_)) {
                    for (expr, ty) in compiled.iter().zip(types) {
                        vector_operand(expr, ty)?;
                    }
                }
                (CExpr::Func(func, compiled), ty)
            }
            ScalarExpr::Fold { .. } => {
                return Err(ExecError::Unsupported(
                    "nested text or boolean aggregate".into(),
                ))
            }
            ScalarExpr::Window { .. } => {
                return Err(ExecError::Unsupported(
                    "window outside a plain projection".into(),
                ))
            }
            ScalarExpr::Aggregate { func, arg } => self.aggregate_ref(*func, arg, scope, ctx)?,
            ScalarExpr::Case {
                operand,
                whens,
                otherwise,
            } => {
                let (operand, operand_ty) = match operand {
                    Some(o) => {
                        let (o, ot) = sub(o, ctx)?;
                        (Some(Box::new(o)), ot)
                    }
                    None => (None, None),
                };
                let mut ty: Ty = None;
                let mut arms = Vec::with_capacity(whens.len());
                for (w, t) in whens {
                    let (w, wt) = sub(w, ctx)?;
                    // A `$n` condition is a boolean; a simple CASE's `$n` takes the
                    // type of what it is compared with (either side).
                    match &operand {
                        Some(o) => {
                            self.record(&w, operand_ty);
                            self.record(o, wt);
                        }
                        None => self.record(&w, Some(ColumnType::Bool)),
                    }
                    let (t, tt) = sub(t, ctx)?;
                    ty = ty.or(tt);
                    arms.push((w, t));
                }
                let otherwise = match otherwise {
                    Some(o) => {
                        let (o, ot) = sub(o, ctx)?;
                        ty = ty.or(ot);
                        Some(Box::new(o))
                    }
                    None => None,
                };
                (
                    CExpr::Case {
                        operand,
                        whens: arms,
                        otherwise,
                    },
                    ty,
                )
            }
            ScalarExpr::Exists { query, negated } => {
                let q = self.query(query, Some(scope), ctes)?;
                (CExpr::Exists(Arc::new(q), *negated), Some(ColumnType::Bool))
            }
            ScalarExpr::Subquery(query) => {
                let q = self.query(query, Some(scope), ctes)?;
                let ty = single_column(&q, "subquery")?;
                (CExpr::Subquery(Arc::new(q)), Some(ty))
            }
            ScalarExpr::ArraySubquery(query) => {
                let q = self.query(query, Some(scope), ctes)?;
                let elem = array_elem(single_column(&q, "ARRAY subquery")?)?;
                (
                    CExpr::ArraySubquery(Arc::new(q), elem),
                    Some(ColumnType::Array(elem)),
                )
            }
            ScalarExpr::Array(items) => {
                let mut compiled = Vec::with_capacity(items.len());
                let mut ty: Ty = None;
                for i in items {
                    let (c, t) = sub(i, ctx)?;
                    ty = ty.or(t);
                    compiled.push(c);
                }
                let elem = array_elem(ty.unwrap_or(ColumnType::Text))?;
                (CExpr::Array(compiled, elem), Some(ColumnType::Array(elem)))
            }
            ScalarExpr::AtTimeZone { expr, zone } => {
                require_utc(zone)?;
                let (inner, ty) = sub(expr, ctx)?;
                match ty {
                    Some(ColumnType::Timestamp) => {
                        (CExpr::AtUtc(Box::new(inner)), Some(ColumnType::TimestampTz))
                    }
                    Some(ColumnType::TimestampTz) => {
                        (CExpr::AtUtc(Box::new(inner)), Some(ColumnType::Timestamp))
                    }
                    other => {
                        return Err(ExecError::eval(
                            "42883",
                            format!("AT TIME ZONE needs a timestamp, not {other:?}"),
                        ))
                    }
                }
            }
        })
    }

    fn aggregate_ref(
        &self,
        func: AggFunc,
        arg: &AggArg,
        scope: &Scope<'_>,
        ctx: &mut Ctx<'_>,
    ) -> Result<(CExpr, Ty), ExecError> {
        let Ctx::Post(plan) = ctx else {
            let clause = match ctx {
                Ctx::Row { clause } => *clause,
                Ctx::Post(_) => unreachable!(),
            };
            return Err(ExecError::AggregateInWhere(format!("{func:?} in {clause}")));
        };
        let (arg, arg_ty) = match arg {
            AggArg::Star => (None, None),
            AggArg::Column(c) => {
                let (idx, ty) = local_column(scope, c)?;
                (Some(idx), Some(ty))
            }
        };
        let slot = plan.intern(func, arg, arg_ty);
        let ty = aggregate_type(func, arg_ty);
        Ok((
            CExpr::Col {
                depth: 0,
                idx: slot,
            },
            Some(ty),
        ))
    }

    /// A column reference under `ctx`: a source slot, or (after aggregation) a
    /// group-key slot. A reference to an enclosing query reads its row either way.
    fn column_in(
        &self,
        col: &ColumnRef,
        scope: &Scope<'_>,
        ctx: &mut Ctx<'_>,
    ) -> Result<(CExpr, Ty), ExecError> {
        let (c, ty) = self.column(col, scope)?;
        match (c, ctx) {
            (CExpr::Col { depth: 0, idx }, Ctx::Post(plan)) => {
                let slot = plan
                    .slot_of_group(idx)
                    .ok_or_else(|| ExecError::NotGrouped(col.qualified_name()))?;
                Ok((
                    CExpr::Col {
                        depth: 0,
                        idx: slot,
                    },
                    Some(plan.group_types[slot]),
                ))
            }
            (c, _) => Ok((c, ty)),
        }
    }

    /// A column `depth` queries out from the one being compiled was read.
    fn note_reference(&self, depth: usize) {
        let mut refs = self.refs.borrow_mut();
        let current = refs.len() - 1;
        if let Some(lowest) = refs.last_mut() {
            *lowest = (*lowest).min(current.saturating_sub(depth));
        }
    }

    /// When `expr` is a bare `$n`, note `ty` as its type (first context wins).
    fn record(&self, expr: &CExpr, ty: Ty) {
        let (CExpr::Param(n), Some(ty)) = (expr, ty) else {
            return;
        };
        let mut params = self.params.borrow_mut();
        if params.len() < *n {
            params.resize(*n, None);
        }
        params[n - 1].get_or_insert(ty);
    }

    /// Resolve a column through the scope chain.
    fn column(&self, col: &ColumnRef, scope: &Scope<'_>) -> Result<(CExpr, Ty), ExecError> {
        let mut depth = 0;
        let mut at = Some(scope);
        let mut first_err = None;
        while let Some(s) = at {
            match local_column(s, col) {
                Ok((idx, ty)) => {
                    self.note_reference(depth);
                    return Ok((CExpr::Col { depth, idx }, Some(ty)));
                }
                Err(e @ ExecError::AmbiguousColumn(_)) => return Err(e),
                Err(e) => {
                    first_err.get_or_insert(e);
                }
            }
            at = s.parent;
            depth += 1;
        }
        Err(first_err.expect("a scope chain has at least one scope"))
    }
}

/// Resolve a column in one scope only.
fn local_column(scope: &Scope<'_>, col: &ColumnRef) -> Result<(usize, ColumnType), ExecError> {
    let mut found = None;
    for b in &scope.bindings {
        if col.qualifier.as_ref().is_some_and(|q| *q != b.name) {
            continue;
        }
        if let Some(local) = b.schema.index_of(&col.name) {
            if found.is_some() {
                return Err(ExecError::AmbiguousColumn(col.qualified_name()));
            }
            found = Some((b.slot(local), b.schema.columns[local].ty));
        }
    }
    if found.is_none() {
        if let Some(q) = &col.qualifier {
            if !scope.bindings.iter().any(|b| b.name == *q) {
                return Err(ExecError::UnknownQualifier(q.clone()));
            }
        }
    }
    found.ok_or_else(|| ExecError::NoSuchColumn(col.qualified_name()))
}

fn item_expr(item: &SelectItem) -> (ScalarExpr, String) {
    match item {
        SelectItem::Column { col, alias } => (
            ScalarExpr::Column(col.clone()),
            alias.clone().unwrap_or_else(|| col.name.clone()),
        ),
        SelectItem::Aggregate { func, arg, alias } => (
            ScalarExpr::Aggregate {
                func: *func,
                arg: arg.clone(),
            },
            alias
                .clone()
                .unwrap_or_else(|| aggregate_name(*func).to_string()),
        ),
        SelectItem::Expr { expr, alias } => (
            expr.clone(),
            alias.clone().unwrap_or_else(|| default_name(expr)),
        ),
    }
}

/// `name` after its last `.` (all of it when unqualified).
fn unqualified(name: &str) -> &str {
    let b = name.as_bytes();
    let mut start = 0;
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'.' {
            start = i + 1;
        }
        i += 1;
    }
    name.split_at(start).1
}

/// PostgreSQL's default output name for an unaliased expression.
fn default_name(expr: &ScalarExpr) -> String {
    match expr {
        ScalarExpr::Fold { function, .. } => match function {
            crate::ast::FoldFunction::BoolAnd => "bool_and",
            crate::ast::FoldFunction::BoolOr => "bool_or",
            crate::ast::FoldFunction::StringAgg { .. } => "string_agg",
        }
        .into(),
        ScalarExpr::Window { function, .. } => function.name().into(),
        ScalarExpr::Column(c) => c.name.clone(),
        ScalarExpr::Func { name, .. } if name == "jsonb_contains" => "?column?".into(),
        ScalarExpr::Func { name, args } if name == "array_element" && !args.is_empty() => {
            default_name(&args[0])
        }
        ScalarExpr::Func { name, .. } => unqualified(name).to_string(),
        ScalarExpr::Aggregate { func, .. } => aggregate_name(*func).to_string(),
        ScalarExpr::Cast { expr, ty } => match &**expr {
            ScalarExpr::Column(_) | ScalarExpr::Func { .. } => default_name(expr),
            _ => match ty.name.as_str() {
                "int" | "integer" => "int4".into(),
                "bigint" => "int8".into(),
                "boolean" => "bool".into(),
                _ => ty.name.clone(),
            },
        },
        ScalarExpr::Subquery(q) => match &q.projection {
            Projection::Items(items) if items.len() == 1 => item_expr(&items[0]).1,
            _ => "?column?".into(),
        },
        ScalarExpr::Case { .. } => "case".into(),
        ScalarExpr::Exists { .. } => "exists".into(),
        ScalarExpr::Array(_) | ScalarExpr::ArraySubquery(_) => "array".into(),
        _ => "?column?".into(),
    }
}

fn aggregate_name(func: AggFunc) -> &'static str {
    match func {
        AggFunc::Count => "count",
        AggFunc::Sum => "sum",
        AggFunc::Min => "min",
        AggFunc::Max => "max",
        AggFunc::Avg => "avg",
    }
}

/// PostgreSQL's aggregate result types (the legacy planner's rule).
fn aggregate_type(func: AggFunc, arg: Option<ColumnType>) -> ColumnType {
    let arg = arg.unwrap_or(ColumnType::BigInt);
    match func {
        AggFunc::Count => ColumnType::BigInt,
        AggFunc::Sum => match arg {
            ColumnType::Int => ColumnType::BigInt,
            ColumnType::Float => ColumnType::Float,
            _ => ColumnType::Numeric,
        },
        AggFunc::Avg => match arg {
            ColumnType::Float => ColumnType::Float,
            _ => ColumnType::Numeric,
        },
        AggFunc::Min | AggFunc::Max => arg,
    }
}

fn term(t: &Term) -> Result<CExpr, ExecError> {
    match t {
        Term::Literal(v) => Ok(CExpr::Lit(v.clone())),
        Term::Param(n) => Ok(CExpr::Param(*n)),
        Term::Cast { ty, .. } => Err(ExecError::UnresolvedCast(*ty)),
    }
}

fn literal_type(v: &Value) -> Ty {
    match v {
        Value::Null => None,
        Value::Int(n) if i32::try_from(*n).is_ok() => Some(ColumnType::Int),
        Value::Int(_) => Some(ColumnType::BigInt),
        Value::Text(_) => Some(ColumnType::Text),
        Value::Bool(_) => Some(ColumnType::Bool),
        Value::Float(_) => Some(ColumnType::Float),
        Value::Numeric { .. } => Some(ColumnType::Numeric),
        Value::Uuid(_) => Some(ColumnType::Uuid),
        Value::Timestamp(_) => Some(ColumnType::Timestamp),
        Value::Date(_) => Some(ColumnType::Date),
        Value::Time(_) => Some(ColumnType::Time),
        Value::Array(a) => Some(ColumnType::Array(a.elem)),
        Value::Interval(_) => Some(ColumnType::Interval),
        _ => None,
    }
}

/// PostgreSQL interval text input (`'30 days'`), for front ends decoding a text
/// parameter bound as `interval` (OID 1186). Errors carry SQLSTATE 22007/22008.
pub fn parse_interval(text: &str) -> Result<crate::types::Interval, ExecError> {
    interval::parse(text)
}

/// PostgreSQL interval text output (`IntervalStyle = postgres`).
pub fn format_interval(iv: &crate::types::Interval) -> String {
    interval::format(iv)
}

/// The engine column type a `::name` cast produces, or `None` when the engine does not
/// implement it (`::regclass` and enum casts belong to the front end).
pub fn cast_target_type(ty: &TypeName) -> Option<ColumnType> {
    cast_type(ty).ok()
}

/// Apply a `::type` cast to a value: the same conversion a cast in a general expression
/// performs (`expr::timestamptz`), for front ends that hold a value outside a query (an
/// `INSERT ... VALUES` scalar). NULL casts to NULL; a value that does not convert is an
/// error with its SQLSTATE (`22007`, `22P02`, `42846`, ...), never a default.
pub fn cast_value(v: Value, ty: ColumnType) -> Result<Value, ExecError> {
    eval::cast(v, ty)
}

/// Whether the engine implements a cast to `ty` (`::regclass` is the front end's).
pub fn cast_type_supported(ty: &TypeName) -> bool {
    let regclass = !ty.array
        && ty.name.eq_ignore_ascii_case("regclass")
        && ty
            .schema
            .as_deref()
            .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog"));
    regclass || cast_type(ty).is_ok()
}

/// The static type of a catalog cast: an OID for `regclass`/`regnamespace`, the
/// label text for a schema-qualified user type (an enum).
fn catalog_cast_type(ty: &TypeName) -> Option<ColumnType> {
    if ty.array {
        return None;
    }
    let pg_catalog = ty
        .schema
        .as_deref()
        .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog"));
    let name = ty.name.to_ascii_lowercase();
    match (pg_catalog, name.as_str()) {
        (true, "regclass" | "regnamespace") => Some(ColumnType::Oid),
        (false, _) => Some(ColumnType::Text),
        _ => None,
    }
}

/// The type a `::name` cast produces. A name outside this set is refused.
fn cast_type(ty: &TypeName) -> Result<ColumnType, ExecError> {
    if let Some(schema) = &ty.schema {
        if !schema.eq_ignore_ascii_case("pg_catalog") {
            return Err(ExecError::Unsupported(format!(
                "cast to {schema}.{}",
                ty.name
            )));
        }
    }
    let base = scalar_type(&ty.name)
        .ok_or_else(|| ExecError::Unsupported(format!("cast to {}", ty.name)))?;
    if ty.array {
        Ok(ColumnType::Array(array_elem(base)?))
    } else {
        Ok(base)
    }
}

fn scalar_type(name: &str) -> Option<ColumnType> {
    Some(match name.to_ascii_lowercase().as_str() {
        "int" | "int4" | "integer" | "int2" | "smallint" => ColumnType::Int,
        "int8" | "bigint" => ColumnType::BigInt,
        "oid" => ColumnType::Oid,
        "text" | "varchar" | "character varying" | "char" | "character" | "bpchar" | "name" => {
            ColumnType::Text
        }
        "bool" | "boolean" => ColumnType::Bool,
        "float8" | "float4" | "double precision" | "real" | "float" => ColumnType::Float,
        "numeric" | "decimal" => ColumnType::Numeric,
        "uuid" => ColumnType::Uuid,
        "timestamp" | "timestamp without time zone" => ColumnType::Timestamp,
        "timestamptz" | "timestamp with time zone" => ColumnType::TimestampTz,
        "date" => ColumnType::Date,
        "time" => ColumnType::Time,
        "jsonb" => ColumnType::Jsonb,
        "json" => ColumnType::Json,
        "interval" => ColumnType::Interval,
        _ => return None,
    })
}

/// The element type of an array of `ty`; an array of anything else is refused.
fn array_elem(ty: ColumnType) -> Result<ArrayElem, ExecError> {
    Ok(match ty {
        ColumnType::Int => ArrayElem::Int,
        ColumnType::BigInt => ArrayElem::BigInt,
        ColumnType::Oid => ArrayElem::Oid,
        ColumnType::Text => ArrayElem::Text,
        ColumnType::Bool => ArrayElem::Bool,
        ColumnType::Float => ArrayElem::Float,
        ColumnType::Uuid => ArrayElem::Uuid,
        ColumnType::Timestamp | ColumnType::TimestampTz => ArrayElem::Timestamp,
        ColumnType::Numeric => ArrayElem::Numeric,
        ColumnType::Jsonb => ArrayElem::Jsonb,
        other => return Err(ExecError::Unsupported(format!("an array of {other:?}"))),
    })
}

/// The column type of a `VALUES` column across rows: NULL / unknown rows defer to the
/// others; two known types must agree (`42804`, as PostgreSQL's "VALUES types … cannot
/// be matched").
fn unify_values_type(so_far: Ty, next: Ty) -> Result<Ty, ExecError> {
    match (so_far, next) {
        (None, t) | (t, None) => Ok(t),
        (Some(a), Some(b)) if a == b => Ok(Some(a)),
        (Some(a), Some(b)) => Err(ExecError::eval(
            "42804",
            format!("VALUES types {a:?} and {b:?} cannot be matched"),
        )),
    }
}

/// A computed FROM item's schema: the written column aliases first, defaults for the
/// rest. More aliases than columns is `42P10`, as in PostgreSQL.
fn item_schema(
    name: &str,
    aliases: &[String],
    tys: &[ColumnType],
    default: impl Fn(usize) -> String,
) -> Result<RelSchema, ExecError> {
    if aliases.len() > tys.len() {
        return Err(ExecError::eval(
            "42P10",
            format!(
                "table \"{name}\" has {} columns available but {} columns specified",
                tys.len(),
                aliases.len()
            ),
        ));
    }
    let columns = tys
        .iter()
        .enumerate()
        .map(|(i, ty)| Column::new(aliases.get(i).cloned().unwrap_or_else(|| default(i)), *ty))
        .collect();
    Ok(RelSchema::new(columns))
}

/// The scalar type of an array's elements.
fn elem_type(elem: ArrayElem) -> ColumnType {
    match elem {
        ArrayElem::Int => ColumnType::Int,
        ArrayElem::BigInt => ColumnType::BigInt,
        ArrayElem::Oid => ColumnType::Oid,
        ArrayElem::Text => ColumnType::Text,
        ArrayElem::Bool => ColumnType::Bool,
        ArrayElem::Float => ColumnType::Float,
        ArrayElem::Uuid => ColumnType::Uuid,
        ArrayElem::Timestamp => ColumnType::Timestamp,
        ArrayElem::Numeric => ColumnType::Numeric,
        ArrayElem::Jsonb => ColumnType::Jsonb,
    }
}

fn single_column(q: &Query, what: &str) -> Result<ColumnType, ExecError> {
    match q.columns.as_slice() {
        [c] => Ok(c.ty),
        _ => Err(ExecError::eval(
            "42601",
            format!("{what} must return only one column"),
        )),
    }
}

fn require_utc(zone: &ScalarExpr) -> Result<(), ExecError> {
    match zone {
        ScalarExpr::Literal(Value::Text(z)) if is_utc(z.as_str()) => Ok(()),
        _ => Err(ExecError::Unsupported(
            "AT TIME ZONE other than a literal 'UTC'".into(),
        )),
    }
}

pub(crate) fn is_utc(zone: &str) -> bool {
    matches!(
        zone.to_ascii_uppercase().as_str(),
        "UTC" | "ETC/UTC" | "Z" | "ZULU" | "GMT"
    )
}

/// Make two operands of a comparison comparable, as PostgreSQL resolves them:
/// a string literal facing a typed operand is read as that type (a literal that
/// is not a valid value of it is an error at plan time), and two typed operands
/// from different type families are refused (42883) rather than compared as
/// UNKNOWN, which would silently drop every row.
fn comparable((l, lt): Typed, (r, rt): Typed) -> Result<(Typed, Typed), ExecError> {
    let (l, lt) = coerce_literal(l, lt, rt)?;
    let (r, rt) = coerce_literal(r, rt, lt)?;
    if let (Some(a), Some(b)) = (lt, rt) {
        if family(a) != family(b) {
            return Err(ExecError::eval(
                "42883",
                format!("operator does not exist: {a:?} compared with {b:?}"),
            ));
        }
    }
    Ok(((l, lt), (r, rt)))
}

/// The legacy `column <op> literal` form, resolved as [`comparable`] does: the
/// literal read as the column's type when it is a string (`Some(value)`),
/// unchanged when the families already agree (`None`), refused otherwise.
pub(crate) fn coerce_legacy_literal(
    literal: &Value,
    column: ColumnType,
) -> Result<Option<Value>, ExecError> {
    let lit_ty = literal_type(literal);
    let (coerced, ty) = coerce_literal(CExpr::Lit(literal.clone()), lit_ty, Some(column))?;
    match (coerced, ty) {
        (_, Some(t)) if family(t) != family(column) => Err(ExecError::eval(
            "42883",
            format!("operator does not exist: {column:?} compared with {t:?}"),
        )),
        (CExpr::Lit(v), Some(t)) if Some(t) != lit_ty => Ok(Some(v)),
        _ => Ok(None),
    }
}

/// A string literal facing an operand of another type, read as that type.
fn coerce_literal(e: CExpr, ty: Ty, other: Ty) -> Result<(CExpr, Ty), ExecError> {
    match (e, other) {
        (CExpr::Lit(v @ Value::Text(_)), Some(t)) if family(t) != family(ColumnType::Text) => {
            Ok((CExpr::Lit(eval::cast(v, t)?), Some(t)))
        }
        (e, _) => Ok((e, ty)),
    }
}

/// Types that compare with each other.
#[derive(PartialEq, Eq)]
enum Family {
    Number,
    Time,
    Text,
    Json,
    Array(u8),
    Other(ColumnType),
}

fn family(t: ColumnType) -> Family {
    match t {
        ColumnType::Int
        | ColumnType::BigInt
        | ColumnType::Numeric
        | ColumnType::Float
        | ColumnType::Oid => Family::Number,
        ColumnType::Timestamp | ColumnType::TimestampTz => Family::Time,
        ColumnType::Text => Family::Text,
        ColumnType::Json | ColumnType::Jsonb => Family::Json,
        ColumnType::Array(e) => Family::Array(match family(elem_type(e)) {
            Family::Number => 0,
            Family::Time => 1,
            Family::Text => 2,
            Family::Json => 3,
            _ => 4 + e as u8,
        }),
        other => Family::Other(other),
    }
}

// Only string literals may acquire a vector type from context. A typed
// text column containing bracketed numbers remains ordinary text.
fn vector_operand(expr: &CExpr, ty: Ty) -> Result<(), ExecError> {
    match (expr, ty) {
        (_, Some(ColumnType::Vector) | None)
        | (CExpr::Lit(Value::Text(_)), Some(ColumnType::Text)) => Ok(()),
        _ => Err(ExecError::eval("42883", "expected a vector argument")),
    }
}

/// Combine two typed operands.
fn binary(op: BinOp, l: CExpr, lt: Ty, r: CExpr, rt: Ty) -> Result<(CExpr, Ty), ExecError> {
    let (l, r) = (Box::new(l), Box::new(r));
    Ok(match op {
        BinOp::Add | BinOp::Sub
            if lt == Some(ColumnType::Vector) || rt == Some(ColumnType::Vector) =>
        {
            vector_operand(&l, lt)?;
            vector_operand(&r, rt)?;
            let operation = if op == BinOp::Add {
                crate::vector::Operation::Add
            } else {
                crate::vector::Operation::Sub
            };
            (
                CExpr::Func(Func::Vector(operation), vec![*l, *r]),
                Some(operation.result()),
            )
        }
        BinOp::And => (CExpr::And(l, r), Some(ColumnType::Bool)),
        BinOp::Or => (CExpr::Or(l, r), Some(ColumnType::Bool)),
        BinOp::Cmp(c) => (CExpr::Cmp(c, l, r), Some(ColumnType::Bool)),
        BinOp::JsonGet | BinOp::JsonGetText | BinOp::JsonHasKey => {
            json_operand(op_name(op), lt)?;
            let ty = match op {
                BinOp::JsonGet => ColumnType::Jsonb,
                BinOp::JsonGetText => ColumnType::Text,
                _ => ColumnType::Bool,
            };
            (
                CExpr::Arith {
                    op,
                    left: l,
                    right: r,
                    ty,
                },
                Some(ty),
            )
        }
        BinOp::Like => {
            if [lt, rt]
                .into_iter()
                .flatten()
                .any(|t| family(t) != Family::Text)
            {
                return Err(ExecError::eval(
                    "42883",
                    "LIKE requires text operands".to_owned(),
                ));
            }
            (
                CExpr::Arith {
                    op,
                    left: l,
                    right: r,
                    ty: ColumnType::Bool,
                },
                Some(ColumnType::Bool),
            )
        }
        BinOp::Concat if matches!(lt, Some(ColumnType::Array(_))) => {
            let Some(ColumnType::Array(elem)) = lt else {
                unreachable!()
            };
            if rt.is_some() && rt != Some(elem_type(elem)) {
                return Err(ExecError::eval("42883", "incompatible array element"));
            }
            (CExpr::Func(Func::ArrayAppend(elem), vec![*l, *r]), lt)
        }
        BinOp::Concat => (
            CExpr::Arith {
                op,
                left: l,
                right: r,
                ty: ColumnType::Text,
            },
            Some(ColumnType::Text),
        ),
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            let ty = match interval_result(op, lt, rt)? {
                Some(ty) => ty,
                None => numeric_result(lt, rt)?,
            };
            (
                CExpr::Arith {
                    op,
                    left: l,
                    right: r,
                    ty,
                },
                Some(ty),
            )
        }
    })
}

/// The result type of `+`/`-` with an interval operand (`None`: no interval
/// involved). An untyped side (a parameter) takes the type the other side needs.
fn interval_result(op: BinOp, l: Ty, r: Ty) -> Result<Option<ColumnType>, ExecError> {
    use ColumnType::{Interval, Timestamp, TimestampTz};
    match (op, l, r) {
        (BinOp::Sub, Some(ColumnType::Date), Some(ColumnType::Date)) => {
            return Ok(Some(ColumnType::Int))
        }
        (BinOp::Add | BinOp::Sub, Some(ColumnType::Date), Some(ColumnType::Int)) => {
            return Ok(Some(ColumnType::Date))
        }
        _ => {}
    }
    // `timestamp - timestamp` is the interval between them (`now() - last_accessed_at`).
    if is_timestamp_difference(op, l, r) {
        return Ok(Some(Interval));
    }
    if l != Some(Interval) && r != Some(Interval) {
        return Ok(None);
    }
    let ty = match (op, l, r) {
        (BinOp::Add | BinOp::Sub, Some(t @ (Timestamp | TimestampTz)), _) => t,
        (BinOp::Add, Some(Interval), Some(t @ (Timestamp | TimestampTz))) => t,
        (BinOp::Add | BinOp::Sub, Some(Interval), Some(Interval)) => Interval,
        // `$1 - interval`: mbx-cache's `now() - $1::interval` shape with a bound
        // timestamp. Evaluation refuses a non-timestamp value by name (42883).
        (BinOp::Add | BinOp::Sub, None, Some(Interval)) => TimestampTz,
        (BinOp::Add, Some(Interval), None) => TimestampTz,
        _ => {
            return Err(ExecError::eval(
                "42883",
                format!("operator does not exist: {l:?} {} {r:?}", op_name(op)),
            ))
        }
    };
    Ok(Some(ty))
}

/// `timestamp[tz] - timestamp[tz]`. A separate predicate, not an `if let` with nested
/// alternatives in `interval_result`: every failed alternative of that pattern carried
/// the rest of `interval_result` with it, and the Lean extraction of this module ran
/// out of memory (14G+, against 8.9G before it). One boolean keeps a single join.
fn is_timestamp_difference(op: BinOp, l: Ty, r: Ty) -> bool {
    op == BinOp::Sub && is_timestamp(l) && is_timestamp(r)
}

fn is_timestamp(t: Ty) -> bool {
    matches!(t, Some(ColumnType::Timestamp | ColumnType::TimestampTz))
}

/// PostgreSQL's numeric promotion: int4 < int8 < numeric < float8.
fn numeric_result(l: Ty, r: Ty) -> Result<ColumnType, ExecError> {
    fn rank(t: ColumnType) -> Option<u8> {
        match t {
            ColumnType::Int => Some(0),
            ColumnType::BigInt => Some(1),
            ColumnType::Numeric => Some(2),
            ColumnType::Float => Some(3),
            _ => None,
        }
    }
    let pick = |t: Ty| -> Result<Option<u8>, ExecError> {
        match t {
            None => Ok(None),
            Some(t) => rank(t).map(Some).ok_or_else(|| {
                ExecError::eval("42883", format!("operator does not exist for type {t:?}"))
            }),
        }
    };
    let rank = pick(l)?.max(pick(r)?).unwrap_or(0);
    Ok([
        ColumnType::Int,
        ColumnType::BigInt,
        ColumnType::Numeric,
        ColumnType::Float,
    ][rank as usize])
}

/// Resolve a function by name, with its result type.
fn function(name: &str, args: &[Ty]) -> Result<(Func, Ty), ExecError> {
    let bare = name.strip_prefix("pg_catalog.").unwrap_or(name);
    let arity = |want: std::ops::RangeInclusive<usize>| -> Result<(), ExecError> {
        if want.contains(&args.len()) {
            Ok(())
        } else {
            Err(ExecError::eval(
                "42883",
                format!("function {bare} does not take {} arguments", args.len()),
            ))
        }
    };
    let first_typed = || args.iter().flatten().next().copied();
    use crate::vector::Operation;
    let vector = match bare {
        "vector_dims" => Some(Operation::Dims),
        "vector_norm" => Some(Operation::Norm),
        "l2_distance" => Some(Operation::L2),
        "cosine_distance" => Some(Operation::Cosine),
        "inner_product" => Some(Operation::Inner),
        "vector_negative_inner_product" => Some(Operation::NegativeInner),
        _ => None,
    };
    if let Some(op) = vector {
        let n = if matches!(op, Operation::Dims | Operation::Norm) {
            1
        } else {
            2
        };
        arity(n..=n)?;
        return Ok((Func::Vector(op), Some(op.result())));
    }
    Ok(match bare {
        "coalesce" => {
            arity(1..=usize::MAX)?;
            (Func::Coalesce, first_typed())
        }
        "nullif" => {
            arity(2..=2)?;
            (Func::NullIf, args[0].or(args[1]))
        }
        "char_length" | "character_length" | "length" => {
            arity(1..=1)?;
            (Func::CharLength, Some(ColumnType::Int))
        }
        "lower" => {
            arity(1..=1)?;
            (Func::Lower, Some(ColumnType::Text))
        }
        "upper" => {
            arity(1..=1)?;
            (Func::Upper, Some(ColumnType::Text))
        }
        "mod" => {
            arity(2..=2)?;
            (Func::Mod, Some(numeric_result(args[0], args[1])?))
        }
        "version" => {
            arity(0..=0)?;
            (Func::Version, Some(ColumnType::Text))
        }
        "substring" | "substr" => {
            arity(2..=3)?;
            (Func::Substring, Some(ColumnType::Text))
        }
        "replace" => {
            arity(3..=3)?;
            (Func::Replace, Some(ColumnType::Text))
        }
        "btrim" | "ltrim" | "rtrim" => {
            arity(1..=2)?;
            let trim = match name {
                "ltrim" => Func::Ltrim,
                "rtrim" => Func::Rtrim,
                _ => Func::Btrim,
            };
            (trim, Some(ColumnType::Text))
        }
        "octet_length" => {
            arity(1..=1)?;
            (Func::OctetLength, Some(ColumnType::Int))
        }
        "\0like_escape_match" => {
            arity(3..=3)?;
            (Func::LikeEscapeMatch, Some(ColumnType::Bool))
        }
        "position" => {
            arity(2..=2)?;
            (Func::Position, Some(ColumnType::Int))
        }
        "concat" => {
            arity(1..=usize::MAX)?;
            (Func::Concat, Some(ColumnType::Text))
        }
        "split_part" => {
            arity(3..=3)?;
            (Func::SplitPart, Some(ColumnType::Text))
        }
        "ceil" | "ceiling" | "floor" | "round" => {
            arity(1..=if bare == "round" { 2 } else { 1 })?;
            let f = match bare {
                "floor" => Func::Floor,
                "round" => Func::Round,
                _ => Func::Ceil,
            };
            let ty = match numeric_result(args[0], None)? {
                ColumnType::Float if args.len() == 1 => ColumnType::Float,
                _ => ColumnType::Numeric,
            };
            (f, Some(ty))
        }
        "sqrt" | "power" | "pow" => {
            let n = if bare == "sqrt" { 1 } else { 2 };
            arity(n..=n)?;
            numeric_result(args[0], args.get(1).copied().flatten())?;
            (
                if n == 1 { Func::Sqrt } else { Func::Power },
                Some(ColumnType::Float),
            )
        }
        "abs" => {
            arity(1..=1)?;
            (Func::Abs, args[0])
        }
        "greatest" => {
            arity(1..=usize::MAX)?;
            (Func::Greatest, first_typed())
        }
        "least" => {
            arity(1..=usize::MAX)?;
            (Func::Least, first_typed())
        }
        "extract" => {
            arity(2..=2)?;
            (Func::Extract, Some(ColumnType::Numeric))
        }
        "date_part" => {
            arity(2..=2)?;
            (Func::DatePart, Some(ColumnType::Float))
        }
        "date_trunc" => {
            // Truncation keeps the source's type: a timestamptz stays a timestamptz.
            arity(2..=2)?;
            let ty = match args[1] {
                Some(ColumnType::Timestamp) => ColumnType::Timestamp,
                _ => ColumnType::TimestampTz,
            };
            (Func::DateTrunc, Some(ty))
        }
        "pg_sleep" => {
            arity(1..=1)?;
            (Func::PgSleep, Some(ColumnType::Void))
        }
        "now" | "transaction_timestamp" | "statement_timestamp" | "current_timestamp" => {
            arity(0..=0)?;
            (Func::Now, Some(ColumnType::TimestampTz))
        }
        "timezone" => {
            arity(2..=2)?;
            let ty = match args[1] {
                Some(ColumnType::Timestamp) => ColumnType::TimestampTz,
                _ => ColumnType::Timestamp,
            };
            (Func::Timezone, Some(ty))
        }
        "array_element" | "cardinality" | "array_length" => {
            let n = if bare == "cardinality" { 1 } else { 2 };
            arity(n..=n)?;
            let Some(ColumnType::Array(elem)) = args[0] else {
                return Err(ExecError::eval("42883", "expected array"));
            };
            match bare {
                "array_element" => (Func::ArrayElement, Some(elem_type(elem))),
                "cardinality" => (Func::Cardinality, Some(ColumnType::Int)),
                _ => (Func::ArrayLength, Some(ColumnType::Int)),
            }
        }
        "array_append" => {
            arity(2..=2)?;
            let elem = match (args[0], args[1]) {
                (Some(ColumnType::Array(e)), _) => e,
                (_, Some(t)) => array_elem(t)?,
                _ => ArrayElem::Text,
            };
            (Func::ArrayAppend(elem), Some(ColumnType::Array(elem)))
        }
        "jsonb_contains" => {
            arity(2..=2)?;
            json_operand("@>", args[0])?;
            (Func::JsonbContains, Some(ColumnType::Bool))
        }
        "jsonb_typeof" => {
            arity(1..=1)?;
            json_operand("jsonb_typeof", args[0])?;
            (Func::JsonbTypeof, Some(ColumnType::Text))
        }
        "to_jsonb" => {
            arity(1..=1)?;
            (Func::ToJsonb, Some(ColumnType::Jsonb))
        }
        "json_build_object" | "jsonb_build_object" => {
            let binary = bare == "jsonb_build_object";
            if !args.len().is_multiple_of(2) {
                return Err(ExecError::eval(
                    if binary { "22023" } else { "42883" },
                    format!("{bare} needs an even number of arguments (key, value pairs)"),
                ));
            }
            (
                Func::JsonBuildObject,
                Some(if binary {
                    ColumnType::Jsonb
                } else {
                    ColumnType::Json
                }),
            )
        }
        // D15: there are no sequences — a bigserial column gets a unique server-generated
        // id instead — so the sequence functions are a refused feature, not unknown names.
        "nextval" | "setval" | "currval" | "lastval" => {
            return Err(ExecError::eval(
                "0A000",
                format!(
                    "{name}() is not supported: there are no sequences; bigserial columns \
                     get unique server-generated ids (D15)"
                ),
            ))
        }
        _ => {
            return Err(ExecError::eval(
                "42883",
                format!("function {name} is not supported by the SQL engine"),
            ))
        }
    })
}

fn has_aggregate(e: &ScalarExpr) -> bool {
    match e {
        ScalarExpr::Aggregate { .. } => true,
        _ => {
            let mut found = false;
            e.for_each_child(|c| found = found || has_aggregate(c));
            found
        }
    }
}

fn has_subquery(e: &ScalarExpr) -> bool {
    match e {
        ScalarExpr::Exists { .. } | ScalarExpr::Subquery(_) | ScalarExpr::ArraySubquery(_) => true,
        _ => {
            let mut found = false;
            e.for_each_child(|c| found = found || has_subquery(c));
            found
        }
    }
}

fn condition_has_subquery(e: &Expr) -> bool {
    match e {
        Expr::And(a, b) | Expr::Or(a, b) => condition_has_subquery(a) || condition_has_subquery(b),
        Expr::Not(a) => condition_has_subquery(a),
        Expr::Scalar(s) => has_subquery(s),
        Expr::Compare { .. } => false,
    }
}

/// The operator's spelling, for messages.
fn op_name(op: BinOp) -> &'static str {
    match op {
        BinOp::JsonGet => "->",
        BinOp::JsonGetText => "->>",
        BinOp::JsonHasKey => "?",
        _ => "operator",
    }
}

/// A jsonb operator's left operand must be `jsonb` (an untyped one is checked when
/// evaluated). PostgreSQL answers `42883` (no such operator) otherwise.
fn json_operand(what: &str, ty: Ty) -> Result<(), ExecError> {
    match ty {
        None | Some(ColumnType::Jsonb) => Ok(()),
        Some(other) => Err(ExecError::eval(
            "42883",
            format!("{what} is not defined for {other:?}; it takes jsonb"),
        )),
    }
}
