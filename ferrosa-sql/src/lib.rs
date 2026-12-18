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

//! Bespoke relational query engine for Ferrosa (decision D3).
//!
//! No DataFusion / Arrow: this crate owns the value/row model, a `TableProvider`
//! scan contract, and the physical operators (scan, filter, project, hash join)
//! that the Postgres front-end's queries lower onto. The first slice covers
//! single-table scans and an inner equi-join — the operators behind the M1
//! first-JOIN milestone — built TDD against an in-memory provider. The
//! storage-backed provider and the SQL parser/planner land on top.

// ferrosa-sql serves the Postgres front end, off the CQL request path; ParseError/ExecError/SpillError (40-48 B) conversion is tracked on t_89e82938.
#![allow(clippy::result_large_err)]
#![forbid(unsafe_code)]

pub mod ast;
pub mod catalog;
pub mod exec;
mod general;
pub mod parser;
mod parser_advisory;
mod parser_dml;
mod parser_scalar;
pub mod plan;
pub mod provider;
mod sort_order;
pub mod spill;
pub mod types;
pub mod vector;

pub use ast::SelectStmt;
pub use ast::{AdvisoryCall, AdvisoryKey, AdvisoryOp};
pub use ast::{
    AggArg, AlterOperation, AlterTableStmt, AnalyzeStmt, ArithOp, BinOp, CastTarget,
    CheckConstraint, ColumnDef, ConflictAction, CopyFormatKind, CopyFromStdinStmt, CreateTableStmt,
    Cte, DeleteStmt, DmlAction, DmlStmt, DropTableStatement, Expr, ForeignKeyConstraint,
    InsertStmt, IsolationLevel, JoinClause, JoinKind, LockStrength, LockWait, OnConflict, Operand,
    OrderItem, PgType, Projection, Returning, RowLock, RowSource, ScalarExpr, ScalarItem,
    ScalarValue, SelectItem, SetExpr, Statement, Term, TruncateStatement, TypeName, UnaryOp,
    UnsupportedClause, UpdateStmt, VacuumStmt,
};
pub use ast::{
    AlterTypeStmt, CommentStmt, CreateIndexStmt, CreateTypeStmt, DropIndexStmt, LockMode, LockStmt,
};
pub use catalog::{Catalog, MapCatalog, SharedTable};
pub use exec::{
    dedup, fallible, filter, hash_aggregate, hash_join, limit_offset, project, seq_scan, sort,
    try_filter, try_project, AggFunc, AggSpec, AggregateError, CmpOp, Predicate, RowStream,
    SortDir, SortKey, TryRowStream,
};
pub use general::{
    cast_target_type, cast_type_supported, cast_value, compile_conflict_update, compile_default,
    format_interval, parse_interval, ConflictUpdate, DefaultExpr,
};
pub use parser::{parse, parse_statement, ParseError, MAX_EXPR_DEPTH};
pub use plan::{
    describe, describe_dml, execute, execute_streaming, execute_with, infer_dml_param_types,
    infer_param_types, open_cursor, open_dml_cursor, DmlLayout, DmlSpec, ExecError, QueryResult,
    RowCursor, RowSink,
};
pub use provider::{InMemoryTable, TableProvider};
pub use spill::{
    default_temp_root, sweep_orphaned_temp_dirs, DirReserver, SpillCtx, SpillError, SpillReserver,
    SpillStats,
};
pub use types::{ArrayElem, ArrayValue, Column, ColumnType, Interval, RelSchema, Row, Value};

/// Server identity shared by the fast path and general SQL expressions.
pub const POSTGRES_VERSION: &str = "PostgreSQL 16.0 (ferrosa)";
