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

//! Logical AST for the SQL subset: `SELECT [DISTINCT] <list|*> FROM t [alias]
//! [INNER JOIN t2 [alias] ON a.x = b.y] [WHERE <bool-expr>]
//! [GROUP BY ...] [HAVING <bool-expr>] [ORDER BY ... [ASC|DESC]]
//! [LIMIT n] [OFFSET m]`, plus the no-`FROM` expression select
//! `SELECT <scalar> [, <scalar>]*` (see [`ScalarItem`]).
//!
//! The `SELECT` list itself is deliberately NOT an expression grammar. It holds
//! columns and aggregates (a table query) or [`ScalarValue`]s (an expression
//! query), and the ONE operator either will accept is `||` string concatenation.
//! Every other select-list expression form is refused by name at parse time.

use crate::exec::{AggFunc, CmpOp, SortDir};
use crate::types::{ColumnType, Value};

/// PostgreSQL transaction isolation level requested by `BEGIN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

/// A parsed top-level SQL statement — the unit a Postgres-wire client sends.
///
/// `parse_statement` returns this; the legacy `parse` returns just the
/// [`SelectStmt`] for table queries (kept for callers that only do table
/// scans). Transaction-control and session statements are *parsed* here; the
/// front-end gives them their real semantics (transactions route through
/// Accord — they are never silently no-op'd).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Statement {
    /// A table query: `SELECT ... FROM ...`. Boxed — `SelectStmt` is far larger
    /// than the other variants.
    Select(Box<SelectStmt>),
    /// A no-`FROM` expression query (`SELECT 1`, `SELECT version()`,
    /// `SELECT $1`, `SELECT 'a' || 'b'`) — yields exactly one row.
    SelectExprs(Vec<ScalarItem>),
    /// `SELECT pg_[try_]advisory_lock(k)` / `pg_advisory_unlock(k)`: a session-level
    /// advisory lock call, evaluated by the front end (it owns the session).
    AdvisoryLock(AdvisoryCall),
    /// `BEGIN` / `START TRANSACTION`, preserving an explicitly requested
    /// isolation level. `None` means the session default.
    Begin { isolation: Option<IsolationLevel> },
    /// `COMMIT` / `END`.
    Commit,
    /// `ROLLBACK` / `ABORT`.
    Rollback,
    /// `SET <name> [=|TO] <value>`.
    Set { name: String, value: String },
    /// `SHOW <name>`.
    Show { name: String },
    /// `RESET <name>` (`RESET ALL` carries name `ALL`).
    Reset { name: String },
    /// `DEALLOCATE [PREPARE] { <name> | ALL }`. `None` is `ALL`: every prepared
    /// statement on this connection.
    Deallocate { name: Option<String> },
    /// `INSERT INTO t [(cols)] VALUES (...)`. Boxed for size parity with `Select`.
    Insert(Box<InsertStmt>),
    /// `UPDATE t SET ... WHERE ...`. Boxed for size parity with `Select`.
    Update(Box<UpdateStmt>),
    /// `DELETE FROM t WHERE ...`. Boxed for size parity with `Select`.
    Delete(Box<DeleteStmt>),
    /// An `UPDATE` or `DELETE` the keyed legacy forms cannot carry: an aliased
    /// target, `FROM`/`USING`, `WITH`, a general `WHERE`, or `RETURNING`
    /// expressions (see [`DmlStmt`]). Boxed for size parity with `Select`.
    Dml(Box<DmlStmt>),
    /// `CREATE TABLE [IF NOT EXISTS] ...` (D10 Ecto-migration subset). Parse
    /// only: execution and schema creation are later packets. Boxed for size
    /// parity with `Select`.
    CreateTable(Box<CreateTableStmt>),
    /// `DROP TABLE [IF EXISTS] a [, b, ...]`. pgbench's initializer and any
    /// client-side schema reset drop several tables in one statement; each
    /// named table is dropped by the front-end. Boxed for size parity.
    DropTable(Box<DropTableStatement>),
    /// `ALTER TABLE t <operation>` (see [`AlterOperation`]).
    AlterTable(Box<AlterTableStmt>),
    /// `COPY t [(cols)] FROM STDIN [(options)]`.
    CopyFromStdin(Box<CopyFromStdinStmt>),
    /// `TRUNCATE [TABLE] a [, b, ...]` (see [`TruncateStatement`]). Routed by
    /// the front-end through the **replicated** cluster write path — never a
    /// node-local storage truncate, which would leave the replicas disagreeing
    /// about the table's contents.
    Truncate(Box<TruncateStatement>),
    /// `VACUUM [FULL] [ANALYZE] [table]` (see [`VacuumStmt`]). Accepted and
    /// answered as a successful no-op: ferrosa has no heap to vacuum.
    Vacuum(VacuumStmt),
    /// `ANALYZE [table]` (see [`AnalyzeStmt`]). Accepted and answered as a
    /// successful no-op: no statistics are collected.
    Analyze(AnalyzeStmt),
    /// `LOCK [TABLE] [ONLY] t [, ...] [IN <mode> MODE]` (see [`LockStmt`]).
    Lock(LockStmt),
    /// `COMMENT ON TABLE t IS 'text' | NULL` (see [`CommentStmt`]).
    Comment(Box<CommentStmt>),
    /// `CREATE TYPE [schema.]name AS ENUM ('label', ...)` (see [`CreateTypeStmt`]).
    CreateType(Box<CreateTypeStmt>),
    /// Register the built-in vector extension. No external library or script.
    CreateExtension { if_not_exists: bool },
    /// `ALTER TYPE [schema.]name ADD VALUE [IF NOT EXISTS] 'label'` (see [`AlterTypeStmt`]).
    AlterType(Box<AlterTypeStmt>),
    /// `CREATE INDEX [IF NOT EXISTS] name ON t [USING m] (cols) [WHERE pred]`.
    CreateIndex(Box<CreateIndexStmt>),
    /// `DROP INDEX [IF EXISTS] name [, ...]`.
    DropIndex(Box<DropIndexStmt>),
}

/// `CREATE INDEX [IF NOT EXISTS] name ON t [USING method] (col [ASC|DESC], ...) [WHERE pred]`.
/// `UNIQUE`, expression keys and other methods are refused at parse time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateIndexStmt {
    pub name: String,
    pub table: TableRef,
    pub if_not_exists: bool,
    /// Single explicit pgvector operator class, only for HNSW.
    pub vector_opclass: Option<String>,
    /// `btree` (the default), `hash`, `gin` or `hnsw`, lower-cased.
    pub method: String,
    /// `(column, descending)`, in key order.
    pub columns: Vec<(String, bool)>,
    /// A partial index's predicate, as canonical SQL.
    pub predicate: Option<String>,
}

/// `DROP INDEX [IF EXISTS] [schema.]name [, ...]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropIndexStmt {
    pub if_exists: bool,
    pub names: Vec<TableRef>,
}

/// `CREATE TYPE [schema.]name AS ENUM ('label', ...)`. Only enum types are accepted; the
/// labels are kept in declaration order (duplicates are the front end's refusal).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTypeStmt {
    pub name: TableRef,
    pub labels: Vec<String>,
}

/// `ALTER TYPE [schema.]name ADD VALUE [IF NOT EXISTS] 'label'`. `BEFORE`/`AFTER` placement
/// and every other `ALTER TYPE` form are refused at parse time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterTypeStmt {
    pub name: TableRef,
    pub value: String,
    pub if_not_exists: bool,
}

/// `COMMENT ON TABLE t IS 'text' | NULL`. `comment` is `None` for `IS NULL`, which removes
/// the comment (as does an empty string, in PostgreSQL). Other object kinds are refused at
/// parse time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommentStmt {
    pub table: TableRef,
    pub comment: Option<String>,
}

/// `LOCK [TABLE] [ONLY] name [, ...] [IN <mode> MODE]`.
///
/// The front end gives it real semantics (it is never a no-op): see `ferrosa-postgres`'s
/// `lock` module. `NOWAIT` is refused at parse time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockStmt {
    pub tables: Vec<TableRef>,
    pub mode: LockMode,
}

/// PostgreSQL's eight table lock modes, as written. `ACCESS EXCLUSIVE` is the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
    AccessShare,
    RowShare,
    RowExclusive,
    ShareUpdateExclusive,
    Share,
    ShareRowExclusive,
    Exclusive,
    AccessExclusive,
}

/// `TRUNCATE [TABLE] a [, b, ...]`. `tables` is non-empty; every entry names a
/// table (optionally schema-qualified) whose rows are to be removed.
///
/// Removal is a **cluster** operation. The front-end routes it through the
/// deployment's replicated write path (the same path CQL `TRUNCATE` uses), so
/// every node agrees the table is empty afterwards. A node-local storage
/// truncate is never used: it would empty one replica and leave the others
/// holding the old data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TruncateStatement {
    pub tables: Vec<TableRef>,
}

/// `VACUUM [FULL] [ANALYZE|ANALYSE] [table]`.
///
/// Parsed so the front-end can answer it as an accepted, successful no-op:
/// ferrosa stores data in an LSM tree with no dead-tuple heap to vacuum, so
/// nothing is reclaimed and (with `ANALYZE`) no statistics are collected. It is
/// recognized rather than refused because a client (e.g. `pgbench -i`) issues it
/// as routine maintenance and expects success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VacuumStmt {
    /// `FULL` was written. Accepted; it does not change what runs (the storage engine has
    /// one compaction path, with no separate "full" mode).
    pub full: bool,
    /// `ANALYZE`/`ANALYSE` was written. Accepted; no statistics are collected.
    pub analyze: bool,
    /// The table named, if any. Execution flushes this table (or every table when absent) and
    /// submits compaction — see the `Statement::Vacuum` arm in `ferrosa-postgres`.
    pub table: Option<TableRef>,
}

/// `ANALYZE [table]` — accepted and answered as a successful no-op: no
/// statistics are collected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalyzeStmt {
    /// The table named, if any. Recorded for fidelity; execution ignores it.
    pub table: Option<TableRef>,
}

/// `DROP TABLE [IF EXISTS] a [, b, ...]`. `tables` is non-empty; every entry
/// names a table (optionally schema-qualified) to drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropTableStatement {
    pub if_exists: bool,
    pub tables: Vec<TableRef>,
}

/// `COPY <table> [(<cols>)] FROM STDIN [[WITH] (<options>)]`.
///
/// The payload does not appear here: it arrives afterwards, as `CopyData` frames, which is why
/// this is a statement the connection loop must drive rather than one that can be answered in a
/// single step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyFromStdinStmt {
    pub table: TableRef,
    /// The columns named, or `None` meaning "the table's columns, in order".
    pub columns: Option<Vec<String>>,
    pub format: CopyFormatKind,
    /// `DELIMITER`, defaulted per format when absent.
    pub delimiter: Option<char>,
    /// `NULL`, defaulted per format when absent.
    pub null: Option<String>,
    /// `HEADER` — csv only.
    pub header: bool,
    /// `FREEZE [ON | OFF]`. PostgreSQL freezes the loaded rows into the table's heap pages;
    /// ferrosa is an LSM/SSTable store with no heap pages and therefore no frozen-row concept,
    /// so there is nothing to apply. The option is **accepted and recorded, not applied** —
    /// `Some(true)` for `freeze on`, `Some(false)` for `freeze off`, `None` when absent — so the
    /// acceptance is visible and testable rather than a silent swallow. This is what lets
    /// `pgbench -i` (which writes `with (freeze on)` on PostgreSQL v14+) load its tables; see
    /// `parser_ddl::ACCEPTED_COPY_OPTIONS`.
    pub freeze: Option<bool>,
}

/// The `FORMAT` of a `COPY` payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyFormatKind {
    /// PostgreSQL's default.
    Text,
    Csv,
}

/// A parsed `FOREIGN KEY (...)` / column `REFERENCES` clause.
///
/// The referenced-column list is optional in PostgreSQL. When it is omitted
/// (`REFERENCES parent`), the referenced columns default to the parent's
/// declared primary key, which the executor resolves — the AST records only
/// what was written.
///
/// `name` is the constraint name when one was written (`ADD CONSTRAINT <name>
/// ...` or `CONSTRAINT <name> FOREIGN KEY ...`); `None` means the front end must
/// generate the PostgreSQL default name (`<table>_<col>_fkey`). A `name` is
/// carried for a table-level constraint but is `None` for a column-level
/// `REFERENCES`, which PostgreSQL also auto-names.
/// An inline `CHECK (<expr>)` of a `CREATE TABLE`, the expression as canonical SQL.
/// `columns` are the distinct columns the expression reads, in first-use order. The
/// front end checks they exist and derives PostgreSQL's default name from them
/// (`<table>_<column>_check` when exactly one, else `<table>_check`), the rule
/// PostgreSQL applies to column and table checks alike.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckConstraint {
    pub name: Option<String>,
    pub columns: Vec<String>,
    pub sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyConstraint {
    pub name: Option<String>,
    /// The referencing (child) columns, in order. ferrosa supports exactly one.
    pub columns: Vec<String>,
    /// The referenced (parent) table.
    pub parent: TableRef,
    /// The referenced (parent) columns, or `None` when the clause omitted them
    /// and they default to the parent's primary key.
    pub parent_columns: Option<Vec<String>>,
}

/// `ALTER TABLE <table> <operation>`.
///
/// Only the operations ferrosa can actually apply are accepted. Every other `ALTER TABLE` form
/// is refused *by name* rather than parsed loosely: a change we do not implement must not look
/// like it took effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterTableStmt {
    pub table: TableRef,
    /// The first action.
    pub operation: AlterOperation,
    /// Further comma-separated actions (`ADD COLUMN a …, ADD COLUMN b …`), in order. The
    /// front end applies a statement's actions together or not at all.
    pub rest: Vec<AlterOperation>,
}

/// What an `ALTER TABLE` changes.
///
/// The set is exactly what ferrosa's schema layer can express — the operations of
/// `ferrosa_schema::TableUpdates` — plus the declared key, which is recorded in the table's
/// extensions. Forms that would need machinery ferrosa does not have (renaming, changing a
/// column's type, constraints other than a key) are refused, not approximated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterOperation {
    /// `ADD [CONSTRAINT <name>] PRIMARY KEY (<cols>)`.
    ///
    /// The **PostgreSQL** primary key, which is not necessarily the storage partition key: a
    /// table created without one has a synthetic `_sys_ck_` storage key and no PostgreSQL key at
    /// all until this runs. See `ferrosa-postgres`'s `pg_key`.
    AddPrimaryKey(Vec<String>),
    /// `ADD [COLUMN] <name> <type> [NOT NULL]`.
    AddColumn(ColumnDef),
    /// `ADD [COLUMN] IF NOT EXISTS <name> <type> …`: a no-op when the column exists.
    AddColumnIfNotExists(ColumnDef),
    /// `ALTER [COLUMN] c [SET DATA] TYPE <type>`. Only a change to the column's current type
    /// (a no-op) can be applied; the front end refuses a real type change by name.
    AlterColumnType {
        column: String,
        ty: PgType,
        user_type: Option<TableRef>,
        /// `T[]`.
        array: bool,
    },
    /// `ALTER [COLUMN] c SET DEFAULT <expr>`, the expression as canonical SQL text.
    SetDefault { column: String, sql: String },
    /// `ALTER [COLUMN] c DROP DEFAULT`.
    DropDefault { column: String },
    /// `ALTER [COLUMN] c SET NOT NULL` (validated against existing rows).
    SetNotNull { column: String },
    /// `ALTER [COLUMN] c DROP NOT NULL`.
    DropNotNull { column: String },
    /// `ADD [CONSTRAINT name] CHECK (<expr>) [NOT VALID]`, the expression as canonical SQL.
    AddCheck {
        name: Option<String>,
        sql: String,
        not_valid: bool,
    },
    /// `DROP CONSTRAINT [IF EXISTS] name`.
    DropConstraint { name: String, if_exists: bool },
    /// `SET UNLOGGED` (`true`) / `SET LOGGED` (`false`).
    SetLogged(bool),
    /// `DROP [COLUMN] <name>`.
    DropColumn(String),
    /// `ADD [CONSTRAINT <name>] FOREIGN KEY (<cols>) REFERENCES <parent> [(<pcols>)]`.
    ///
    /// Enforced, and backed by a real secondary index over the referencing columns
    /// (see `ferrosa-postgres`'s `ddl`/`pg_fk`): without the index the parent-side
    /// check would scan.
    AddForeignKey(ForeignKeyConstraint),
}

/// `CREATE TABLE [IF NOT EXISTS] [public.]name (col type [NOT NULL]..., PRIMARY KEY (...))`.
///
/// `primary_key` is non-empty and every entry names a column in `columns`; the
/// first entry is the partition key and the rest are clustering columns (D10).
/// Key columns have `not_null` and `primary_key` set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTableStmt {
    pub if_not_exists: bool,
    pub name: TableRef,
    pub columns: Vec<ColumnDef>,
    /// The declared primary key, in key order. **Empty means the statement declared
    /// none** — PostgreSQL allows that, and the Postgres front-end supplies a synthetic
    /// key (see `ferrosa_common::timeuuid::SYNTHETIC_KEY_COLUMN`) rather than the parser
    /// refusing the statement.
    pub primary_key: Vec<String>,
    /// The `FOREIGN KEY` / column `REFERENCES` clauses, in the order written. Recorded
    /// faithfully; the executor resolves the parent and either enforces the constraint or
    /// refuses it by name.
    pub foreign_keys: Vec<ForeignKeyConstraint>,
    /// Inline `CHECK` constraints, column-level and table-level, in the order written.
    pub checks: Vec<CheckConstraint>,
    /// The `WITH (key = value, ...)` table storage parameters, in the order written
    /// and with each key lowercased. **Recorded, not applied.** ferrosa is an
    /// LSM/SSTable store with no heap pages and no autovacuum, so these hints have no
    /// physical meaning here; they are kept on the AST so an option the parser
    /// accepted is visible (and testable) rather than silently dropped. Anything
    /// outside the accepted set is refused by name at parse time
    /// (`ParseError::UnsupportedStorageParameter`).
    pub storage_parameters: Vec<(String, String)>,
}

/// One column of a `CREATE TABLE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDef {
    pub name: String,
    pub ty: PgType,
    pub not_null: bool,
    /// True when the column is part of the table's primary key.
    pub primary_key: bool,
    /// A user-defined type named as the column type (`"public".oban_job_state`), as
    /// written. `ty` is then [`PgType::Text`], the storage of an enum; the front end
    /// resolves the name and refuses one that is not a known type.
    pub user_type: Option<TableRef>,
    /// `DEFAULT <expr>`, as canonical SQL text rendered from the parsed tokens (parsed
    /// with the general scalar grammar, so it is syntactically valid; never compare it
    /// byte-for-byte with what the client sent).
    pub default: Option<String>,
    /// `T[]`: a one-dimensional array of `ty` (stored as a frozen CQL list).
    pub array: bool,
    /// Omitted INSERT values use a durable standalone sequence (Integer) or D15 id (BigInt).
    pub serial: bool,
}

/// A PostgreSQL column type accepted by `CREATE TABLE`, as written (aliases
/// normalized). Mapping to a storage type is the next packet's job, except
/// [`PgType::storage`], which encodes D11: `json` is stored as `jsonb`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgType {
    SmallInt,
    Integer,
    BigInt,
    Real,
    /// Fixed-width vector of single-precision floats.
    Vector(u32),
    DoublePrecision,
    Numeric {
        precision: Option<u32>,
        scale: Option<u32>,
    },
    Boolean,
    Text,
    /// `varchar[(n)]` / `character varying[(n)]`.
    Varchar(Option<u32>),
    /// `char[(n)]` / `character[(n)]` — PostgreSQL's fixed-width, blank-padded
    /// `bpchar`. Distinct from `Varchar` because the two differ in behaviour, not
    /// only in spelling: a `char(n)` value is padded to `n` on write and read, so
    /// `'ab'` and `'ab  '` are the same value, and a longer value is an error.
    ///
    /// `None` is bare `char`, which PostgreSQL treats as `char(1)`.
    Char(Option<u32>),
    Bytea,
    Uuid,
    /// `timestamp [(p)] [without time zone]`.
    Timestamp,
    /// `timestamptz` / `timestamp [(p)] with time zone`.
    TimestampTz,
    Date,
    Time,
    Inet,
    Jsonb,
    /// `json`. Stored as `jsonb` (D11); see [`PgType::storage`].
    Json,
}

impl PgType {
    /// The type actually stored: `json` collapses to `jsonb` (D11), all else is
    /// itself.
    pub fn storage(self) -> PgType {
        match self {
            PgType::Json => PgType::Jsonb,
            PgType::SmallInt
            | PgType::Integer
            | PgType::BigInt
            | PgType::Real
            | PgType::Vector(_)
            | PgType::DoublePrecision
            | PgType::Numeric { .. }
            | PgType::Boolean
            | PgType::Text
            | PgType::Varchar(_)
            | PgType::Char(_)
            | PgType::Bytea
            | PgType::Uuid
            | PgType::Timestamp
            | PgType::TimestampTz
            | PgType::Date
            | PgType::Time
            | PgType::Inet
            | PgType::Jsonb => self,
        }
    }
}

/// A DDL clause that is out of scope for the PG subset (D10). Each is refused
/// by name, never dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsupportedClause {
    /// `CHECK (...)`, table or column level.
    Check,
    /// `SERIAL` / `BIGSERIAL` / `SMALLSERIAL` (implicit sequences).
    Serial,
    /// `DEFAULT <expr>`.
    DefaultExpr,
    /// A table schema other than the mapped one (`public`).
    ForeignSchema,
    /// `UNIQUE` constraints (not in the D10 subset).
    Unique,
}

impl UnsupportedClause {
    /// The clause as a user would write it, for error messages.
    pub fn name(self) -> &'static str {
        match self {
            UnsupportedClause::Check => "CHECK",
            UnsupportedClause::Serial => "SMALLSERIAL",
            UnsupportedClause::DefaultExpr => "DEFAULT",
            UnsupportedClause::ForeignSchema => "schema other than public",
            UnsupportedClause::Unique => "UNIQUE",
        }
    }
}

/// `INSERT INTO [schema.]table [(col, ...)] VALUES (val, ...) [RETURNING ...]`.
/// One or more rows of scalar values or `$N` parameters. The optional
/// `returning` clause names the columns to echo back (see [`Returning`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsertStmt {
    pub table: TableRef,
    /// Empty if omitted. Resolve against the first row's width and the table's
    /// visible columns in declaration order.
    pub columns: Vec<String>,
    /// One entry per VALUES tuple. All tuples have the same width, equal
    /// to the number of named columns when the column list is explicit.
    pub rows: Vec<Vec<ScalarValue>>,
    /// `ON CONFLICT [(cols)] DO NOTHING | DO UPDATE SET ...`, if present.
    pub on_conflict: Option<OnConflict>,
    pub returning: Option<Returning>,
}

/// An `INSERT`'s `ON CONFLICT` clause. `target` is the conflict target's columns as
/// written (empty when omitted); the front end requires it to name the primary key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnConflict {
    pub target: Vec<String>,
    pub action: ConflictAction,
}

/// What a conflicting proposed row does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictAction {
    /// Skip the proposed row.
    Nothing,
    /// Update the existing row. Each value is a general scalar expression (`CASE`,
    /// function calls, parameters, arithmetic), compiled by
    /// [`crate::compile_conflict_update`]: a column qualified `excluded` reads the
    /// proposed row; an unqualified or table-qualified column reads the existing row.
    Update(Vec<(String, ScalarExpr)>),
}

/// `UPDATE [schema.]table SET col = <expr>, ... WHERE col = val [AND ...]
/// [RETURNING ...]`. The `WHERE` is restricted to equality on key columns
/// (Cassandra-style upsert: the full primary key identifies the row);
/// `assignments` are the SET cells, each an [`SetExpr`] — a constant value or
/// an arithmetic read-modify-write over the row's own current columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateStmt {
    pub table: TableRef,
    pub assignments: Vec<(String, SetExpr)>,
    pub where_eq: Vec<(String, ScalarValue)>,
    pub returning: Option<Returning>,
}

/// A binary arithmetic operator in a DML `SET` right-hand side. Only the three
/// arithmetic operators are modelled: `+`, `-`, `*` (division and modulo are
/// deliberately absent — they are not part of any workload this surface exists
/// for, and a missing operator is refused loudly rather than approximated).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
}

impl ArithOp {
    /// The operator as a user would write it, for messages.
    pub fn symbol(self) -> char {
        match self {
            ArithOp::Add => '+',
            ArithOp::Sub => '-',
            ArithOp::Mul => '*',
        }
    }
}

/// The right-hand side of a DML `SET <col> = <expr>`.
///
/// A `SET` value is either a constant ([`SetExpr::Value`], the historical form:
/// a literal, a `$N` placeholder, or a zero-arg value function) or an arithmetic
/// expression over the row being updated. An arithmetic `SET` is a
/// **read-modify-write**: `UPDATE t SET c = c + 1` reads the row's CURRENT value
/// of `c` and writes `current + 1`. This is the pgbench shape
/// (`abalance = abalance + :delta`) and the reason `SET c = c + 1` used to be a
/// syntax error.
///
/// Precedence is the SQL one: `*` binds tighter than `+`/`-`, parentheses
/// override, and both are left-associative. Division and modulo have no variant
/// here, so `SET c = c / 2` is refused by the lexer/parser rather than mis-parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetExpr {
    /// A constant: an inline literal, a `$N` parameter, or a zero-arg value
    /// function (`now()`).
    Value(ScalarValue),
    /// A read of the CURRENT value of a column of the row being updated. The
    /// PostgreSQL front end resolves it against the committed row (and the open
    /// transaction's own buffered writes).
    Column(ColumnRef),
    /// `left <op> right`.
    Binary {
        op: ArithOp,
        left: Box<SetExpr>,
        right: Box<SetExpr>,
    },
}

impl SetExpr {
    /// Whether this expression reads any column of the row being updated — i.e.
    /// whether evaluating it requires a read-modify-write rather than a blind
    /// upsert.
    pub fn references_column(&self) -> bool {
        match self {
            SetExpr::Column(_) => true,
            SetExpr::Value(_) => false,
            SetExpr::Binary { left, right, .. } => {
                left.references_column() || right.references_column()
            }
        }
    }

    /// Collect every `$N` parameter index referenced by this expression, at any
    /// depth, in the order encountered.
    pub fn collect_params(&self, out: &mut Vec<usize>) {
        match self {
            SetExpr::Value(ScalarValue::Param(n)) => out.push(*n),
            SetExpr::Value(_) | SetExpr::Column(_) => {}
            SetExpr::Binary { left, right, .. } => {
                left.collect_params(out);
                right.collect_params(out);
            }
        }
    }
}

/// `DELETE FROM [schema.]table WHERE col = val [AND ...] [RETURNING ...]`.
/// Row-level delete; the equality `WHERE` supplies the full primary key
/// identifying the row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteStmt {
    pub table: TableRef,
    pub where_eq: Vec<(String, ScalarValue)>,
    pub returning: Option<Returning>,
}

/// A general `UPDATE` or `DELETE`:
///
/// ```text
/// [WITH …] UPDATE t [[AS] a] SET c = <expr>, … [FROM r, …] [WHERE <cond>] [RETURNING …]
/// [WITH …] DELETE FROM t [[AS] a] [USING r, …] [WHERE <cond>] [RETURNING …]
/// ```
///
/// The parser produces this only when the statement does not fit the keyed
/// legacy [`UpdateStmt`] / [`DeleteStmt`], so pgbench's shapes keep their fast
/// path (`specs/lean4/Ferrosa/Sql/Dml.lean`, `legacy_where_agrees` and
/// `legacy_set_agrees`, are why that choice does not change a statement's
/// meaning).
///
/// It runs as one general `SELECT` over the target joined with `from` (see
/// [`DmlStmt::read_select`]) followed by one keyed write per matching row
/// (`read_then_write_eq_declarative`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmlStmt {
    /// `WITH name AS (SELECT …), …`, visible to every clause.
    pub ctes: Vec<Cte>,
    /// The table written, with its alias if one was given.
    pub target: TableRef,
    pub action: DmlAction,
    /// `UPDATE … FROM` / `DELETE … USING`: further relations, cross-joined with
    /// the target and constrained by `filter`.
    pub from: Vec<TableRef>,
    pub filter: Option<Expr>,
    /// `RETURNING *` or a list of expressions, evaluated over the new row (an
    /// `UPDATE`) or the deleted row.
    pub returning: Option<Projection>,
}

/// What a [`DmlStmt`] does to each matching target row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DmlAction {
    /// `SET col = expr, …`: each expression is evaluated over the old row.
    Update(Vec<(String, ScalarExpr)>),
    /// Remove the row.
    Delete,
}

impl DmlStmt {
    /// The read half: `[WITH …] SELECT <set exprs, returning exprs> FROM target
    /// [JOIN r ON TRUE …] [WHERE filter]`. Its [`SelectStmt::tables`] is every
    /// relation the statement reads, which is what authorization, catalog
    /// loading and the transaction's read set need.
    pub fn read_select(&self) -> SelectStmt {
        let mut items: Vec<SelectItem> = Vec::new();
        if let DmlAction::Update(sets) = &self.action {
            items.extend(sets.iter().map(|(_, e)| SelectItem::Expr {
                expr: e.clone(),
                alias: None,
            }));
        }
        if let Some(Projection::Items(ret)) = &self.returning {
            items.extend(ret.iter().cloned());
        }
        let projection = if items.is_empty() {
            Projection::Star
        } else {
            Projection::Items(items)
        };
        let joins = self
            .from
            .iter()
            .map(|t| JoinClause {
                kind: JoinKind::Inner,
                table: t.clone(),
                on: ScalarExpr::Literal(Value::Bool(true)),
            })
            .collect();
        SelectStmt {
            ctes: self.ctes.clone(),
            distinct: false,
            projection,
            from: self.target.clone(),
            join: None,
            joins,
            filter: self.filter.clone(),
            group_by: Vec::new(),
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            limit_param: None,
            offset_param: None,
            lock: None,
        }
    }

    /// The command tag's verb.
    pub fn verb(&self) -> &'static str {
        match self.action {
            DmlAction::Update(_) => "UPDATE",
            DmlAction::Delete => "DELETE",
        }
    }
}

/// A `RETURNING` clause: either `RETURNING *` (all of the table's columns, in
/// schema order — resolved at execute time) or an explicit list of column names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Returning {
    /// `RETURNING *` — every column of the target table.
    Star,
    /// `RETURNING col, col, ...` — the named columns, in the order written.
    Columns(Vec<String>),
}

/// Which session-level advisory lock function a call names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvisoryOp {
    /// `pg_advisory_lock(k)`: wait until the key is free (or already ours), take it.
    Lock,
    /// `pg_try_advisory_lock(k)`: take the key if free (or already ours), else `false`.
    TryLock,
    /// `pg_advisory_unlock(k)`: release one hold; `false` if this session holds none.
    Unlock,
}

/// The `bigint` key of an advisory lock call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvisoryKey {
    Literal(i64),
    /// A `$N` placeholder (1-based), bound as `int8`.
    Param(usize),
}

/// A one-key, session-level advisory lock call (`specs/lean4/Ferrosa/Sql/AdvisoryLock.lean`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvisoryCall {
    pub op: AdvisoryOp,
    pub key: AdvisoryKey,
    /// The result column's `AS` name; PostgreSQL names it after the function otherwise.
    pub alias: Option<String>,
}

/// One projected scalar in a no-`FROM` SELECT, with an optional `AS` alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScalarItem {
    pub value: ScalarValue,
    pub alias: Option<String>,
}

/// A scalar value in a no-`FROM` SELECT.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScalarValue {
    /// An inline literal (`1`, `'x'`, `TRUE`, `NULL`).
    Literal(Value),
    /// A bare (zero-arg) function call (`version()`, `current_database()`, …),
    /// carrying the uppercased function name. The front-end evaluates it (it
    /// owns the session context the function needs).
    Func(String),
    /// A `$N` parameter placeholder (extended-query path).
    Param(usize),
    /// `<operand> || <operand>` — the SQL string-concatenation operator.
    ///
    /// Boxed to keep [`ScalarValue`] small (it is one variant of [`Statement`]'s
    /// largest arm). Each operand is itself a [`ScalarValue`], so `a || b || c`
    /// nests left-associatively. Concatenation is a **select-list** operator
    /// only: the WHERE/DML grammars never produce this variant, and `||` over a
    /// `FROM` relation is refused by name at parse time.
    Concat {
        left: Box<ScalarValue>,
        right: Box<ScalarValue>,
    },
    /// `( SELECT ... )` — a scalar subquery used as an operand.
    ///
    /// Boxed because [`SelectStmt`] is far larger than the other variants (and
    /// is itself boxed inside [`Statement`]). The front-end executes the inner
    /// query and uses its single value (PostgreSQL `EXPR_SUBLINK` semantics):
    /// no rows → SQL NULL; more than one row → `21000 cardinality_violation`;
    /// more than one output column → `42601` (refused, never the first column).
    ///
    /// Produced only by the select-list scalar grammar's `parse_scalar_primary`;
    /// the DML/`VALUES` and `FROM`-relation grammars never build one.
    Subquery(Box<SelectStmt>),
    /// `value::ty` — a cast in a select-list scalar.
    ///
    /// A **postfix** cast, so it binds tighter than `||`: `'a' || 'b'::regclass`
    /// is `'a' || ('b'::regclass)`, never `('a' || 'b')::regclass`. The target's
    /// meaning is owned by the front end, exactly as for [`crate::ast::Term::Cast`].
    Cast {
        value: Box<ScalarValue>,
        ty: CastTarget,
    },
    /// `value::type` in an `INSERT ... VALUES` scalar, to an engine type
    /// (`$4::timestamp`, `'2024-01-01 00:00:00+05'::timestamptz`).
    ///
    /// The parser resolves the written name to the [`ColumnType`] the cast
    /// produces ([`crate::cast_target_type`]) and refuses a name the engine does not
    /// implement, so the front end applies exactly the conversion a general
    /// expression's cast does ([`crate::cast_value`]) and never drops it. A
    /// `$N` operand takes the cast's type for parameter inference, as in PostgreSQL.
    TypeCast {
        value: Box<ScalarValue>,
        ty: ColumnType,
    },
}

impl ScalarValue {
    /// Whether this value references a `$N` parameter, at any depth.
    ///
    /// The extended-protocol `Parse` path refuses expression selects that carry
    /// a parameter (no column to infer its type from), so the check has to walk
    /// a concatenation rather than only looking at the top level. A scalar
    /// subquery is walked into through [`SelectStmt::references_param`]: a `$N`
    /// in the inner `WHERE`/`HAVING` would run unbound, so it is refused here.
    pub fn references_param(&self) -> bool {
        match self {
            ScalarValue::Param(_) => true,
            ScalarValue::Concat { left, right } => {
                left.references_param() || right.references_param()
            }
            ScalarValue::Cast { value, .. } | ScalarValue::TypeCast { value, .. } => {
                value.references_param()
            }
            ScalarValue::Subquery(stmt) => stmt.references_param(),
            ScalarValue::Literal(_) | ScalarValue::Func(_) => false,
        }
    }
}

impl SelectStmt {
    /// Whether a `$N` parameter placeholder appears anywhere in this table
    /// select's `WHERE`/`HAVING` — the only clauses whose grammar admits one.
    pub fn references_param(&self) -> bool {
        let items = match &self.projection {
            Projection::Items(items) => items.as_slice(),
            Projection::Star => &[],
        };
        self.filter.as_ref().is_some_and(Expr::references_param)
            || self.having.as_ref().is_some_and(Expr::references_param)
            || self.limit_param.is_some()
            || self.offset_param.is_some()
            || self.ctes.iter().any(|c| c.query.references_param())
            || self.joins.iter().any(|j| j.on.references_param())
            || items.iter().any(|i| match i {
                SelectItem::Expr { expr, .. } => expr.references_param(),
                _ => false,
            })
    }
}

impl Expr {
    /// Whether this boolean expression contains a `$N` parameter placeholder.
    pub fn references_param(&self) -> bool {
        match self {
            Expr::And(left, right) | Expr::Or(left, right) => {
                left.references_param() || right.references_param()
            }
            Expr::Not(inner) => inner.references_param(),
            Expr::Compare { value, .. } => value.references_param(),
            Expr::Scalar(e) => e.references_param(),
        }
    }
}

impl Term {
    /// Whether this comparison term carries a `$N` parameter, at any cast depth.
    pub fn references_param(&self) -> bool {
        match self {
            Term::Param(_) => true,
            Term::Cast { value, .. } => value.references_param(),
            Term::Literal(_) => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectStmt {
    /// `WITH name AS (SELECT …), …` — non-recursive CTEs, visible to the
    /// statement's FROM/JOIN as tables named `name`.
    pub ctes: Vec<Cte>,
    pub distinct: bool,
    pub projection: Projection,
    pub from: TableRef,
    /// The legacy single inner equi-join (`JOIN t ON a = b`), kept for the
    /// hash-join fast path. A query with any other join shape uses `joins`.
    pub join: Option<Join>,
    /// General joins (`[INNER | LEFT [OUTER]] JOIN t ON <expr>`), applied left to
    /// right after `from`. Empty when the legacy `join` (or no join) is used.
    pub joins: Vec<JoinClause>,
    /// `WHERE` boolean expression (operands must be plain columns).
    pub filter: Option<Expr>,
    pub group_by: Vec<ColumnRef>,
    /// `HAVING` boolean expression (operands may be columns or aggregates).
    pub having: Option<Expr>,
    pub order_by: Vec<OrderItem>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    /// `LIMIT $n`: the count arrives as bound parameter `n` (Oban's `LIMIT $2`).
    /// Resolved when the statement is opened (`Limit.lean`); `limit` is `None`.
    pub limit_param: Option<usize>,
    /// `OFFSET $n`, as `limit_param`.
    pub offset_param: Option<usize>,
    /// `FOR UPDATE [OF …] [NOWAIT | SKIP LOCKED]` and the weaker strengths.
    /// Recorded and accepted, and takes no row locks (decision D14): inside a
    /// transaction block Accord's serializability makes the losing writer fail
    /// with 40001, and under READ COMMITTED a later write of the row re-checks
    /// it (D16).
    pub lock: Option<RowLock>,
}

/// A row-locking clause as written (see [`SelectStmt::lock`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowLock {
    pub strength: LockStrength,
    /// `OF t, …`: the relations named, or empty for all of them.
    pub of: Vec<String>,
    pub wait: LockWait,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockStrength {
    Update,
    NoKeyUpdate,
    Share,
    KeyShare,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockWait {
    /// Neither `NOWAIT` nor `SKIP LOCKED`.
    Wait,
    NoWait,
    SkipLocked,
}

/// The right-hand side of a comparison: either an inline literal or a bound
/// parameter placeholder (`$N`, 1-based). Parameters are substituted with a
/// concrete [`Value`] at execute time (the prepared/extended-query path);
/// the simple-query path uses only literals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Term {
    Literal(Value),
    /// A `$N` placeholder, carrying the 1-based parameter index `N`.
    Param(usize),
    /// `value::ty` — the term's value cast to `ty`.
    ///
    /// A **postfix** cast, so it binds tighter than the comparison operator it
    /// sits beside: `oid = $1::regclass` is `oid = ($1::regclass)`, never
    /// `(oid = $1)::regclass`. The cast's *meaning* is the target's semantic,
    /// owned by the front end (see [`CastTarget`]); the parser only records it,
    /// and a target it cannot name is refused at parse time rather than dropped.
    Cast {
        value: Box<Term>,
        ty: CastTarget,
    },
}

/// A cast target (`::type_name`) — the set of casts ferrosa implements.
///
/// A cast must MEAN something: each target has a real semantic, given by the
/// front end. Anything outside this set is refused **by name** at parse time
/// ([`crate::parser::ParseError::UnsupportedCast`]) — never accepted and
/// silently ignored, which would let a client's query return a wrong answer
/// while looking like it worked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastTarget {
    /// `::regclass` / `::pg_catalog.regclass`. Resolves a relation name (text) to
    /// the `pg_class.oid` of the relation it names, so `oid = $1::regclass`
    /// compares exactly as PostgreSQL's does. An unresolvable name is an error,
    /// never a zero OID or NULL.
    Regclass,
}

impl CastTarget {
    /// The target as a user would write it (canonical spelling), for messages.
    pub fn name(self) -> &'static str {
        match self {
            CastTarget::Regclass => "regclass",
        }
    }
}

/// A boolean WHERE/HAVING expression: comparisons combined with AND/OR/NOT.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    /// Any other boolean condition, evaluated by the general scalar evaluator
    /// (`eval`): column-to-column comparisons, functions, `IN`, `IS NULL`,
    /// `EXISTS`, subqueries. The parser lowers what fits the legacy shapes
    /// (`Compare`, `And`/`Or`/`Not` of them) and keeps the rest here, so the
    /// fast paths that pattern-match `Compare` see exactly what they did.
    Scalar(Box<ScalarExpr>),
    /// A single comparison `<operand> <op> <term>`, where the term is a literal
    /// or a `$N` parameter placeholder.
    Compare {
        left: Operand,
        op: CmpOp,
        value: Term,
    },
}

/// The left-hand side of a comparison: a column reference or an aggregate call.
/// Aggregates are only legal in `HAVING`; an aggregate operand in `WHERE` is a
/// fail-loud error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operand {
    Column(ColumnRef),
    Aggregate { func: AggFunc, arg: AggArg },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Projection {
    /// `SELECT *`
    Star,
    /// `SELECT a, COUNT(*), b.c, ...`
    Items(Vec<SelectItem>),
}

/// One entry in a non-star SELECT list: a plain column or an aggregate, with an
/// optional output alias (`expr AS name`). The alias only names the OUTPUT
/// column — it does not change which cell is read, so `SELECT pad AS label FROM t`
/// returns the same `pad` values under a different `RowDescription` name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectItem {
    Column {
        col: ColumnRef,
        alias: Option<String>,
    },
    Aggregate {
        func: AggFunc,
        arg: AggArg,
        alias: Option<String>,
    },
    /// Any other projected expression (`a + 1`, `coalesce(n, 0)`, a subquery).
    Expr {
        expr: ScalarExpr,
        alias: Option<String>,
    },
}

impl SelectItem {
    /// The output alias, if the item names one.
    pub fn alias(&self) -> Option<&str> {
        match self {
            SelectItem::Column { alias, .. }
            | SelectItem::Aggregate { alias, .. }
            | SelectItem::Expr { alias, .. } => alias.as_deref(),
        }
    }
}

/// A general scalar expression.
///
/// Evaluation follows SQL's three-valued logic (`specs/lean4/Ferrosa/Sql/Expr.lean`):
/// a NULL operand makes a comparison UNKNOWN (carried as `Value::Null`), and a
/// condition keeps a row only when it is TRUE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScalarExpr {
    Fold {
        function: FoldFunction,
        arg: Box<ScalarExpr>,
    },
    /// A projected window over simple column keys with the default RANGE frame.
    Window {
        function: WindowFunction,
        partition: Vec<ColumnRef>,
        order: Vec<(ColumnRef, SortDir)>,
    },
    Column(ColumnRef),
    Literal(Value),
    /// A `$N` placeholder (1-based).
    Param(usize),
    /// `expr::type` (and `CAST(expr AS type)`).
    Cast {
        expr: Box<ScalarExpr>,
        ty: TypeName,
    },
    Unary {
        op: UnaryOp,
        expr: Box<ScalarExpr>,
    },
    Binary {
        op: BinOp,
        left: Box<ScalarExpr>,
        right: Box<ScalarExpr>,
    },
    IsNull {
        expr: Box<ScalarExpr>,
        negated: bool,
    },
    InList {
        expr: Box<ScalarExpr>,
        list: Vec<ScalarExpr>,
        negated: bool,
    },
    Between {
        expr: Box<ScalarExpr>,
        low: Box<ScalarExpr>,
        high: Box<ScalarExpr>,
        symmetric: bool,
        negated: bool,
    },
    /// `left <op> ANY(right)`, `right` an array.
    Any {
        left: Box<ScalarExpr>,
        op: CmpOp,
        right: Box<ScalarExpr>,
    },
    /// A function call (`coalesce(a, b)`, `pg_catalog.obj_description(x, y)`).
    /// The name is lowercased, schema-qualified if written so.
    Func {
        name: String,
        args: Vec<ScalarExpr>,
    },
    /// An aggregate inside an expression; legal only where aggregates are.
    Aggregate {
        func: AggFunc,
        arg: AggArg,
    },
    Case {
        operand: Option<Box<ScalarExpr>>,
        whens: Vec<(ScalarExpr, ScalarExpr)>,
        otherwise: Option<Box<ScalarExpr>>,
    },
    Exists {
        query: Box<SelectStmt>,
        negated: bool,
    },
    /// A scalar subquery: at most one row of one column; no row is NULL.
    Subquery(Box<SelectStmt>),
    /// `ARRAY(SELECT …)`: the query's single column, in order, as an array.
    ArraySubquery(Box<SelectStmt>),
    /// `ARRAY[a, b, …]`.
    Array(Vec<ScalarExpr>),
    /// `expr AT TIME ZONE zone`.
    AtTimeZone {
        expr: Box<ScalarExpr>,
        zone: Box<ScalarExpr>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Neg,
    Not,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FoldFunction {
    StringAgg {
        delimiter: String,
        order: Vec<(ColumnRef, SortDir)>,
    },
    BoolAnd,
    BoolOr,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowFunction {
    RowNumber,
    Rank,
    Lag(ColumnRef),
    Sum(ColumnRef),
}
impl WindowFunction {
    pub fn name(&self) -> &'static str {
        match self {
            Self::RowNumber => "row_number",
            Self::Rank => "rank",
            Self::Lag(_) => "lag",
            Self::Sum(_) => "sum",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    /// `jsonb -> text|int`: member or element, NULL when absent.
    JsonGet,
    /// `jsonb ->> text|int`: member or element as text.
    JsonGetText,
    /// `jsonb ? text`: top-level key (or string element) exists.
    JsonHasKey,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    /// Case-sensitive SQL pattern match with the default backslash escape.
    Like,
    Cmp(CmpOp),
    And,
    Or,
}

/// A type as written in a cast: optional schema, name (lowercased unless
/// quoted), and whether it is an array (`text[]`). Resolution to an engine type
/// is the binder's job; an unknown name is an error there, never a no-op.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeName {
    pub schema: Option<String>,
    pub name: String,
    pub array: bool,
}

/// `name AS (query)` in a `WITH` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cte {
    pub name: String,
    pub query: Box<SelectStmt>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
}

/// `[INNER | LEFT] JOIN table ON condition`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinClause {
    pub kind: JoinKind,
    pub table: TableRef,
    pub on: ScalarExpr,
}

impl SelectStmt {
    /// Every table this query reads, including the ones inside joins,
    /// subqueries and CTE bodies (CTE names themselves are not tables). Used for
    /// authorization and read sets: a subquery must not read a table the
    /// caller may not.
    pub fn tables(&self) -> Vec<&TableRef> {
        let mut out = Vec::new();
        self.collect_tables(&mut out);
        let ctes: Vec<&str> = self.ctes.iter().map(|c| c.name.as_str()).collect();
        // A computed FROM item (`VALUES` / `UNNEST`) is not a relation; the tables its
        // expressions read were collected through it.
        out.retain(|t| {
            !t.is_no_relation()
                && t.rows.is_none()
                && (t.schema.is_some() || !ctes.contains(&t.table.as_str()))
        });
        out
    }

    fn collect_tables<'a>(&'a self, out: &mut Vec<&'a TableRef>) {
        for cte in &self.ctes {
            cte.query.collect_tables(out);
        }
        self.from.collect_tables(out);
        if let Some(join) = &self.join {
            join.table.collect_tables(out);
        }
        for join in &self.joins {
            join.table.collect_tables(out);
            join.on.collect_tables(out);
        }
        if let Projection::Items(items) = &self.projection {
            for item in items {
                if let SelectItem::Expr { expr, .. } = item {
                    expr.collect_tables(out);
                }
            }
        }
        for expr in self.filter.iter().chain(self.having.iter()) {
            expr.collect_tables(out);
        }
    }

    /// Whether this query needs the general planner (anything the legacy
    /// single-table / single-equi-join pipeline cannot run).
    pub fn is_general(&self) -> bool {
        self.order_by.iter().any(|item| item.distance.is_some())
            || !self.ctes.is_empty()
            || !self.joins.is_empty()
            || matches!(&self.projection, Projection::Items(items)
                if items.iter().any(|i| matches!(i, SelectItem::Expr { .. })))
            || self.filter.as_ref().is_some_and(Expr::has_scalar)
            || self.having.as_ref().is_some_and(Expr::has_scalar)
            || self.limit_param.is_some()
            || self.offset_param.is_some()
            || self.from.is_no_relation()
            || !self.from.column_aliases.is_empty()
            || self.from.rows.is_some()
            || self
                .join
                .as_ref()
                .is_some_and(|j| !j.table.column_aliases.is_empty() || j.table.rows.is_some())
    }
}

impl Expr {
    fn collect_tables<'a>(&'a self, out: &mut Vec<&'a TableRef>) {
        match self {
            Expr::And(a, b) | Expr::Or(a, b) => {
                a.collect_tables(out);
                b.collect_tables(out);
            }
            Expr::Not(a) => a.collect_tables(out),
            Expr::Scalar(e) => e.collect_tables(out),
            Expr::Compare { .. } => {}
        }
    }

    /// Whether any node needs the general evaluator.
    pub fn has_scalar(&self) -> bool {
        match self {
            Expr::And(a, b) | Expr::Or(a, b) => a.has_scalar() || b.has_scalar(),
            Expr::Not(a) => a.has_scalar(),
            Expr::Scalar(_) => true,
            Expr::Compare { .. } => false,
        }
    }
}

impl ScalarExpr {
    fn collect_tables<'a>(&'a self, out: &mut Vec<&'a TableRef>) {
        match self {
            ScalarExpr::Exists { query, .. }
            | ScalarExpr::Subquery(query)
            | ScalarExpr::ArraySubquery(query) => query.collect_tables(out),
            _ => self.for_each_child(|child| child.collect_tables(out)),
        }
    }

    /// Whether a `$N` placeholder appears in this expression or any subquery in it.
    pub fn references_param(&self) -> bool {
        match self {
            ScalarExpr::Param(_) => true,
            ScalarExpr::Exists { query, .. }
            | ScalarExpr::Subquery(query)
            | ScalarExpr::ArraySubquery(query) => query.references_param(),
            _ => {
                let mut found = false;
                self.for_each_child(|c| found = found || c.references_param());
                found
            }
        }
    }

    /// The distinct column names this expression reads (not inside subqueries), in
    /// first-use order.
    pub fn column_names(&self, out: &mut Vec<String>) {
        if let ScalarExpr::Column(c) = self {
            if !out.contains(&c.name) {
                out.push(c.name.clone());
            }
        }
        self.for_each_child(|child| child.column_names(out));
    }

    /// Every `$N` index this expression references (not inside subqueries), in
    /// order of appearance, repeats included.
    pub fn collect_params(&self, out: &mut Vec<usize>) {
        if let ScalarExpr::Param(n) = self {
            out.push(*n);
        }
        self.for_each_child(|child| child.collect_params(out));
    }

    /// Visit each direct child expression (not into subqueries).
    pub fn for_each_child<'a>(&'a self, mut f: impl FnMut(&'a ScalarExpr)) {
        match self {
            ScalarExpr::Column(_)
            | ScalarExpr::Literal(_)
            | ScalarExpr::Param(_)
            | ScalarExpr::Window { .. }
            | ScalarExpr::Aggregate { .. }
            | ScalarExpr::Exists { .. }
            | ScalarExpr::Subquery(_)
            | ScalarExpr::ArraySubquery(_) => {}
            ScalarExpr::Fold { arg, .. } => f(arg),
            ScalarExpr::Cast { expr, .. }
            | ScalarExpr::Unary { expr, .. }
            | ScalarExpr::IsNull { expr, .. } => f(expr),
            ScalarExpr::Binary { left, right, .. } | ScalarExpr::Any { left, right, .. } => {
                f(left);
                f(right);
            }
            ScalarExpr::AtTimeZone { expr, zone } => {
                f(expr);
                f(zone);
            }
            ScalarExpr::InList { expr, list, .. } => {
                f(expr);
                list.iter().for_each(f);
            }
            ScalarExpr::Between {
                expr, low, high, ..
            } => {
                f(expr);
                f(low);
                f(high);
            }
            ScalarExpr::Func { args, .. } | ScalarExpr::Array(args) => args.iter().for_each(f),
            ScalarExpr::Case {
                operand,
                whens,
                otherwise,
            } => {
                if let Some(o) = operand {
                    f(o);
                }
                for (w, t) in whens {
                    f(w);
                    f(t);
                }
                if let Some(o) = otherwise {
                    f(o);
                }
            }
        }
    }

    /// Visit each direct child expression mutably, and each subquery, stopping at
    /// the first error. The front end rewrites casts in place through this.
    pub fn try_for_each_child_mut<E>(
        &mut self,
        f: &mut dyn FnMut(&mut ScalarExpr) -> Result<(), E>,
        q: &mut dyn FnMut(&mut SelectStmt) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            ScalarExpr::Column(_)
            | ScalarExpr::Literal(_)
            | ScalarExpr::Param(_)
            | ScalarExpr::Window { .. }
            | ScalarExpr::Aggregate { .. } => Ok(()),
            ScalarExpr::Fold { arg, .. } => f(arg),
            ScalarExpr::Exists { query, .. }
            | ScalarExpr::Subquery(query)
            | ScalarExpr::ArraySubquery(query) => q(query),
            ScalarExpr::Cast { expr, .. }
            | ScalarExpr::Unary { expr, .. }
            | ScalarExpr::IsNull { expr, .. } => f(expr),
            ScalarExpr::Binary { left, right, .. } | ScalarExpr::Any { left, right, .. } => {
                f(left)?;
                f(right)
            }
            ScalarExpr::AtTimeZone { expr, zone } => {
                f(expr)?;
                f(zone)
            }
            ScalarExpr::InList { expr, list, .. } => {
                f(expr)?;
                list.iter_mut().try_for_each(f)
            }
            ScalarExpr::Between {
                expr, low, high, ..
            } => {
                f(expr)?;
                f(low)?;
                f(high)
            }
            ScalarExpr::Func { args, .. } | ScalarExpr::Array(args) => {
                args.iter_mut().try_for_each(f)
            }
            ScalarExpr::Case {
                operand,
                whens,
                otherwise,
            } => {
                if let Some(o) = operand {
                    f(o)?;
                }
                for (w, t) in whens {
                    f(w)?;
                    f(t)?;
                }
                match otherwise {
                    Some(o) => f(o),
                    None => Ok(()),
                }
            }
        }
    }
}

/// The argument to an aggregate: `COUNT(*)` vs `FUNC(col)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggArg {
    Star,
    Column(ColumnRef),
}

/// One `ORDER BY` key. The column may also be an output name or ordinal in
/// aggregate mode; that resolution happens in the planner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderItem {
    /// A distance from this source column to a constant, sorted as a hidden projection.
    pub distance: Option<ScalarExpr>,
    pub column: ColumnRef,
    pub dir: SortDir,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRef {
    /// Positional names on a stored relation, as in FROM t AS a(x,y).
    pub column_aliases: Box<[String]>,
    pub schema: Option<String>,
    pub table: String,
    pub alias: Option<String>,
    /// A FROM item that is computed rather than stored: `(VALUES …)` or `UNNEST(…)`.
    /// Then `table` is the alias and `schema` is `None`. Only a FROM / JOIN /
    /// `UPDATE … FROM` item can carry one; the parser never builds it elsewhere.
    pub rows: Option<Box<RowSource>>,
}

/// A FROM item computed from expressions (`pg-mbx-cache-sql` items 5 and 6). Its
/// expressions may read an enclosing query's row (a correlated `(VALUES …)` inside
/// `EXISTS`), never a sibling FROM item (no `LATERAL`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowSource {
    /// The parser stores both operands as local CTEs so relation and parameter
    /// traversal, including wire-side rewriting, sees both queries.
    Set {
        left: String,
        right: String,
        op: SetOperation,
    },
    /// `(VALUES (e, …), …) AS alias(cols)`: one row per list, all the same width.
    Values {
        rows: Vec<Vec<ScalarExpr>>,
        columns: Vec<String>,
    },
    /// `UNNEST(a, …) [WITH ORDINALITY] AS alias(cols)`: the arrays zipped, the
    /// shorter ones padded with NULL; `ordinality` appends a 1-based bigint column.
    Unnest {
        args: Vec<ScalarExpr>,
        ordinality: bool,
        columns: Vec<String>,
    },
    /// `generate_series(start, stop)` in FROM: one row per integer in the INCLUSIVE
    /// range, ascending. A stop below start yields no rows (t_07aa234b).
    GenerateSeries {
        start: Box<ScalarExpr>,
        stop: Box<ScalarExpr>,
        columns: Vec<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOperation {
    RecursiveUnionAll,
    UnionAll,
    Union,
    Except,
    Intersect,
}

impl TableRef {
    /// The `FROM` of a select that has none: one row with no columns, as
    /// PostgreSQL evaluates `SELECT coalesce($1, 0)`. Names no relation.
    pub fn no_relation() -> Self {
        TableRef {
            column_aliases: Box::default(),
            schema: None,
            table: String::new(),
            alias: None,
            rows: None,
        }
    }

    /// Whether this is [`TableRef::no_relation`].
    pub fn is_no_relation(&self) -> bool {
        self.schema.is_none() && self.table.is_empty()
    }

    /// The name a column qualifier must match: the alias if present, else the table.
    pub fn binding_name(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.table)
    }

    /// This item, then the tables any subquery in its computed rows reads.
    fn collect_tables<'a>(&'a self, out: &mut Vec<&'a TableRef>) {
        out.push(self);
        match self.rows.as_deref() {
            None => {}
            Some(RowSource::Set { .. }) => {}
            Some(RowSource::Values { rows, .. }) => {
                for row in rows {
                    row.iter().for_each(|e| e.collect_tables(out));
                }
            }
            Some(RowSource::Unnest { args, .. }) => args.iter().for_each(|e| e.collect_tables(out)),
            Some(RowSource::GenerateSeries { start, stop, .. }) => {
                start.collect_tables(out);
                stop.collect_tables(out);
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnRef {
    /// Optional `table`/`alias` qualifier (`u` in `u.name`).
    pub qualifier: Option<String>,
    pub name: String,
}

impl ColumnRef {
    /// Render as `qualifier.name` (or just `name`) for diagnostics.
    pub fn qualified_name(&self) -> String {
        match &self.qualifier {
            Some(q) => format!("{q}.{}", self.name),
            None => self.name.clone(),
        }
    }
}

/// An inner equi-join: `JOIN <table> ON <left> = <right>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Join {
    pub table: TableRef,
    pub left: ColumnRef,
    pub right: ColumnRef,
}
