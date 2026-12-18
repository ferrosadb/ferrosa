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

//! CQL abstract syntax tree types.
//!
//! These types represent parsed CQL statements. The parser produces
//! `Statement` values; the router dispatches them to schema/storage.
//!
//! Correctness: compound WHERE tuples retain declared column order so prepared
//! metadata and lexicographic execution interpret every component identically.
//! Last revised: 2026-08-24.
//! Last changed: added compatible compound-restriction column decoding (t_4d8925f4).

use std::time::Duration;
use uuid::Uuid;

/// Which change stream(s) a `SUBSCRIBE` follows.
///
/// `Snapshot` is the legacy poll-and-diff behavior (re-execute the SELECT every
/// `interval`). `Cdc` selects the event-driven change-data-capture streams via
/// an explicit `ON LOCAL | COMMITTED` clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SubscribeStreams {
    /// No `ON` clause — legacy snapshot polling (re-runs the SELECT).
    #[default]
    Snapshot,
    /// Event-driven CDC: `written-on-node` (local) and/or `committed-to-cluster`.
    Cdc {
        /// `ON LOCAL` — local commit-log (written-on-node) change stream.
        local: bool,
        /// `ON COMMITTED` — cluster-committed change stream.
        committed: bool,
    },
}

/// Parameters of a `SUBSCRIBE` statement, grouped so they can be threaded as a
/// unit through the AST → router → connection layers without re-listing each
/// field at every site (and so new CDC options are a one-field change).
#[derive(Debug, Clone, PartialEq)]
pub struct SubscribeSpec {
    /// The inner statement being subscribed to (must be a SELECT).
    pub inner: Box<Statement>,
    /// `EVERY <duration>` poll interval (snapshot mode).
    pub interval: Option<Duration>,
    /// `DELTA` — deliver only changed rows (snapshot mode).
    pub delta: bool,
    /// Which change stream(s) to follow (`ON LOCAL | COMMITTED`).
    pub streams: SubscribeStreams,
}

/// Top-level parsed statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    Select(SelectStatement),
    Insert(InsertStatement),
    Update(UpdateStatement),
    Delete(DeleteStatement),
    Batch(BatchStatement),
    CreateKeyspace(CreateKeyspaceStatement),
    AlterKeyspace(AlterKeyspaceStatement),
    DropKeyspace(DropKeyspaceStatement),
    CreateTable(CreateTableStatement),
    AlterTable(AlterTableStatement),
    DropTable(DropTableStatement),
    CreateRole(CreateRoleStatement),
    AlterRole(AlterRoleStatement),
    DropRole(DropRoleStatement),
    /// `LIST ROLES [OF role] [NORECURSIVE]`. `LIST USERS` is the
    /// deprecated alias and parses to the same variant with
    /// `users_alias = true` so the result schema can match Cassandra's
    /// `system_auth.users` view.
    ListRoles {
        of: Option<String>,
        no_recursive: bool,
        users_alias: bool,
    },
    /// `LIST [ALL | <permission>] PERMISSIONS [ON <resource>] [OF <role>]
    /// [NORECURSIVE]`. `permission = None` means ALL permissions.
    ListPermissions {
        permission: Option<String>,
        resource: Option<GrantResource>,
        of: Option<String>,
        no_recursive: bool,
    },
    Grant(GrantStatement),
    Revoke(RevokeStatement),
    /// `GRANT <role> TO <member>` — role membership (the member inherits the
    /// granted role's permissions).
    GrantRole {
        role: String,
        member: String,
    },
    /// `REVOKE <role> FROM <member>`.
    RevokeRole {
        role: String,
        member: String,
    },
    Use(UseStatement),
    Truncate(TruncateStatement),
    Compact(CompactStatement),
    CreateIndex(CreateIndexStatement),
    DropIndex(DropIndexStatement),
    CreateType {
        keyspace: Option<String>,
        name: String,
        if_not_exists: bool,
        fields: Vec<(String, CqlTypeName)>,
    },
    AlterType {
        keyspace: Option<String>,
        name: String,
        alterations: Vec<TypeAlteration>,
    },
    DropType {
        keyspace: Option<String>,
        name: String,
        if_exists: bool,
    },
    CreateFunction {
        keyspace: Option<String>,
        name: String,
        or_replace: bool,
        if_not_exists: bool,
        params: Vec<(String, CqlTypeName)>,
        called_on_null: bool,
        return_type: CqlTypeName,
        language: String,
        body: FunctionBodySource,
    },
    DropFunction {
        keyspace: Option<String>,
        name: String,
        arg_types: Option<Vec<CqlTypeName>>,
        if_exists: bool,
    },
    CreateAggregate {
        keyspace: Option<String>,
        name: String,
        or_replace: bool,
        if_not_exists: bool,
        arg_types: Vec<CqlTypeName>,
        state_func: String,
        state_type: CqlTypeName,
        final_func: Option<String>,
        init_cond: Option<Term>,
    },
    DropAggregate {
        keyspace: Option<String>,
        name: String,
        arg_types: Option<Vec<CqlTypeName>>,
        if_exists: bool,
    },
    Subscribe(SubscribeSpec),
    Unsubscribe {
        stream_id: Option<u16>,
    },
    Explain(Box<SelectStatement>),
    /// `BEGIN TRANSACTION [USING TIMEOUT <ms>]` — starts a multi-statement Accord
    /// transaction and returns its server-minted id as a single result row.
    /// `timeout_ms` overrides the cluster-default open-transaction timeout (A1b),
    /// bounded by the hard cluster maximum.
    BeginTransaction {
        timeout_ms: Option<u64>,
    },
    /// A documented single-query transaction block:
    /// `BEGIN TRANSACTION; <DML/SELECT>; ...; COMMIT|ROLLBACK [TRANSACTION];`.
    /// The connection layer executes the body through the same registry-backed
    /// transaction path used by separately submitted control statements.
    TransactionBlock {
        timeout_ms: Option<u64>,
        statements: Vec<Statement>,
        rollback: bool,
        /// `LET` bindings declared in this block, in declaration order. Each names a read
        /// that is explicit at parse time (see [`LetBinding`]).
        bindings: Vec<LetBinding>,
    },
    /// `COMMIT [TRANSACTION [<id>]]` — commits a transaction. `txn_id = Some(id)`
    /// targets a connection-independent transaction by id; `None` resolves via the
    /// connection's compat-shim binding (bare `COMMIT`).
    Commit {
        txn_id: Option<String>,
    },
    /// `ROLLBACK [TRANSACTION [<id>]]` — aborts a transaction (explicit id or shim).
    Rollback {
        txn_id: Option<String>,
    },
    /// `<inner> IN TRANSACTION <id>` — a DML/SELECT explicitly scoped to a
    /// transaction by id (connection-independent). The router stages the write, or
    /// scopes the read, under `txn_id` in the transaction registry.
    InTransaction {
        txn_id: String,
        inner: Box<Statement>,
    },
}

/// A `LET <name> = SELECT ...` binding inside a transaction block.
///
/// The read is DECLARED in the statement, so the transaction's read-set is known at PARSE
/// time rather than inferred from an open transaction. `stmt_index` points at the SELECT this
/// binding names inside `TransactionBlock::statements`; later statements in the same block may
/// reference `name` instead of re-reading storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LetBinding {
    pub name: String,
    pub stmt_index: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FunctionBodySource {
    InlineHex(String),
    File(String),
    Url { url: String, sha256: String },
}

impl Statement {
    /// If this statement is a `SELECT`, return a reference to its inner
    /// [`SelectStatement`]. Returns `None` for all other variants.
    ///
    /// Used by delta subscriptions to call `route_select_raw` directly
    /// without re-parsing or cloning the full statement.
    pub fn as_select(&self) -> Option<&SelectStatement> {
        if let Statement::Select(s) = self {
            Some(s)
        } else {
            None
        }
    }

    /// Returns true if this is a DDL statement (schema-modifying).
    /// DDL is not permitted inside Accord transactions.
    pub fn is_ddl(&self) -> bool {
        matches!(
            self,
            Statement::CreateKeyspace(_)
                | Statement::AlterKeyspace(_)
                | Statement::DropKeyspace(_)
                | Statement::CreateTable(_)
                | Statement::AlterTable(_)
                | Statement::DropTable(_)
                | Statement::CreateRole(_)
                | Statement::AlterRole(_)
                | Statement::DropRole(_)
                | Statement::CreateIndex(_)
                | Statement::DropIndex(_)
                | Statement::CreateType { .. }
                | Statement::AlterType { .. }
                | Statement::DropType { .. }
                | Statement::CreateFunction { .. }
                | Statement::DropFunction { .. }
                | Statement::CreateAggregate { .. }
                | Statement::DropAggregate { .. }
                | Statement::Truncate(_)
                | Statement::Compact(_)
        )
    }
}

/// A value expression in DML statements.
///
/// Uses parser-level literal types (not CqlValue) because the parser
/// doesn't know the target column type at parse time. The bridge's
/// `term_to_cql_value()` handles type coercion using the target column's CqlType.
#[derive(Debug, Clone, PartialEq)]
pub enum Term {
    StringLiteral(String),
    IntegerLiteral(i64),
    /// Preserve digits until the destination type is known.
    LargeInteger(String),
    FloatLiteral(f64),
    /// Decimal spelling whose scale or digits would be lost in binary64.
    ExactFloat(String),
    UuidLiteral(Uuid),
    BlobLiteral(Vec<u8>),
    BoolLiteral(bool),
    Null,
    /// A bound value sent as "not set" (native protocol v4+, `[value]` length
    /// -2). It exists only between value decoding and
    /// `connection::apply_unset_values`, which drops the write it names (the
    /// column is left untouched, t_55203bf0) or refuses it where "not set"
    /// has no meaning (a key, a condition). It never reaches the router.
    Unset,
    BindMarker(Option<String>),
    InList(Vec<Term>),
    ListLiteral(Vec<Term>),
    MapLiteral(Vec<(Term, Term)>),
    SetLiteral(Vec<Term>),
    TupleLiteral(Vec<Term>),
    /// A row-value WHERE restriction such as `(ts, id) > (?, ?)`.
    ///
    /// Keeping the left-hand columns in the AST avoids conflating tuple syntax
    /// with a quoted scalar identifier whose text contains parentheses/commas.
    TupleRestriction {
        columns: Vec<String>,
        values: Vec<Term>,
    },
    FunctionCall {
        keyspace: Option<String>,
        name: String,
        args: Vec<Term>,
    },
    /// A CQL `duration` literal (months, days, nanoseconds).
    Duration {
        months: i32,
        days: i32,
        nanos: i64,
    },
    /// Temporal arithmetic: `base ± offset`, where `offset` is a duration and
    /// `base` resolves to a `date` or `timestamp`.
    TemporalArithmetic {
        base: Box<Term>,
        subtract: bool,
        offset: Box<Term>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComparisonOp {
    Eq,
    Lt,
    Gt,
    Le,
    Ge,
    In,
    Ne,
    Contains,
    ContainsKey,
    SoundsLike,
    /// `LIKE` pattern match (`%` wildcard). Requires ALLOW FILTERING or a
    /// matching index, evaluated as a post-scan predicate.
    Like,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WhereClause {
    pub column: String,
    pub op: ComparisonOp,
    pub value: Term,
    /// When true, this clause represents `token(column) op token(value)`
    /// and should be evaluated as a token-range predicate.
    pub token_fn: bool,
}

impl WhereClause {
    /// Return the ordered column names of a row-value restriction, or `None`
    /// for an ordinary scalar restriction.
    pub fn tuple_column_names(&self) -> Option<&[String]> {
        match &self.value {
            Term::TupleRestriction { columns, .. } => Some(columns),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SelectColumn {
    Star,
    Column(String),
    FunctionCall {
        keyspace: Option<String>,
        name: String,
        args: Vec<Term>,
        alias: Option<String>,
    },
    /// A builtin scalar aggregate: `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`.
    ///
    /// A separate node, not a [`SelectColumn::FunctionCall`] whose name happens
    /// to spell an aggregate: the function name is not a decision the execution
    /// layer should re-derive by string comparison, and two of the aggregates
    /// carry modifiers (`DISTINCT`, `ESTIMATE_DISTINCT`) that a name alone
    /// cannot express. The parser is the only place that maps a spelling to
    /// this node; everything downstream consumes [`AggregateCall::kind`].
    Aggregate(AggregateCall),
}

/// The builtin scalar aggregates, recognised once at parse time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateKind {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

impl AggregateKind {
    /// The aggregate a bare function name spells, or `None` for any other
    /// function (a UDF/UDA, `toJson`, `writetime`, ...).
    ///
    /// This is the ONE place a spelling becomes an aggregate; the router never
    /// repeats the comparison.
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("count") {
            Some(Self::Count)
        } else if name.eq_ignore_ascii_case("sum") {
            Some(Self::Sum)
        } else if name.eq_ignore_ascii_case("avg") {
            Some(Self::Avg)
        } else if name.eq_ignore_ascii_case("min") {
            Some(Self::Min)
        } else if name.eq_ignore_ascii_case("max") {
            Some(Self::Max)
        } else {
            None
        }
    }

    /// The canonical (lowercase) CQL spelling, used as the result column name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Avg => "avg",
            Self::Min => "min",
            Self::Max => "max",
        }
    }
}

/// What an aggregate folds.
///
/// `COUNT(*)` counts rows and needs no column at all; the other aggregates fold
/// one column. Keeping the star as its own case stops the old
/// `Term::StringLiteral("*")` sentinel from looking like a column named `*`.
#[derive(Debug, Clone, PartialEq)]
pub enum AggregateArgument {
    /// `COUNT(*)`
    Star,
    /// A bare column reference: `COUNT(c)`, `SUM(c)`, ...
    Column(String),
    /// Any other term (bind marker, literal, nested scalar function).
    Term(Term),
}

impl AggregateArgument {
    /// The folded column, as written, if this argument is a column reference.
    pub fn column_name(&self) -> Option<&str> {
        match self {
            Self::Column(name) => Some(name.as_str()),
            Self::Star | Self::Term(_) => None,
        }
    }

    /// Classify a parsed argument term.
    ///
    /// A bare identifier parses as a zero-argument call in this AST, so in
    /// argument position that call IS the folded column. A nested aggregate
    /// never reaches here: the parser rejects it where the inner call is parsed.
    pub fn from_term(term: Term) -> Self {
        match term {
            Term::FunctionCall {
                keyspace: None,
                name,
                ref args,
            } if args.is_empty() => Self::Column(name),
            other => Self::Term(other),
        }
    }
}

/// One builtin aggregate projection, e.g. `COUNT(ESTIMATE_DISTINCT c) AS n`.
///
/// `distinct` and `estimate_distinct` are mutually exclusive and only
/// `COUNT` accepts either: `COUNT(DISTINCT c)` is an exact distinct count,
/// while `COUNT(ESTIMATE_DISTINCT c)` is the bounded-memory **lower bound**
/// (`Ferrosa/Cql/Aggregate.lean`, `ferrosa-storage/src/count.rs`) — two
/// different functions, so neither is spelled with the other's flag.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateCall {
    pub kind: AggregateKind,
    pub argument: AggregateArgument,
    /// `COUNT(DISTINCT c)` — exact, de-duplicated.
    pub distinct: bool,
    /// `COUNT(ESTIMATE_DISTINCT c)` — approximate lower bound.
    pub estimate_distinct: bool,
    pub alias: Option<String>,
}

impl AggregateCall {
    /// Cassandra qualifies scalar folds by their system function and argument.
    pub fn result_name(&self) -> String {
        if let Some(alias) = &self.alias {
            return alias.clone();
        }
        let name = self.kind.as_str();
        match (self.kind, self.argument.column_name()) {
            (AggregateKind::Count, _) | (_, None) => name.into(),
            (_, Some(column)) => format!("system.{name}({column})"),
        }
    }

    /// True for the two distinct-flavoured counts, whose result is not the
    /// number of matched rows.
    pub fn is_distinct_family(&self) -> bool {
        self.distinct || self.estimate_distinct
    }
}

impl SelectColumn {
    /// The structural aggregate this projection carries, if it is one.
    pub fn builtin_aggregate(&self) -> Option<&AggregateCall> {
        match self {
            Self::Aggregate(call) => Some(call),
            Self::Star | Self::Column(_) | Self::FunctionCall { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderDirection {
    Asc,
    Desc,
}

/// A LIMIT clause value — either a literal integer or a bind marker.
#[derive(Debug, Clone, PartialEq)]
pub enum Limit {
    /// Literal integer value: `LIMIT 10`
    Literal(i32),
    /// Positional bind marker: `LIMIT ?`
    BindMarker,
    /// Named bind marker: `LIMIT :name`
    NamedBindMarker(String),
}

impl Limit {
    /// Extract the literal value, or `None` for bind markers.
    /// Bind marker values are resolved at prepared-statement execution time.
    pub fn as_literal(&self) -> Option<i32> {
        match self {
            Self::Literal(n) => Some(*n),
            _ => None,
        }
    }
}

/// `ORDER BY col GEO_NEAREST OF (lat, lon)` — k-nearest-neighbour geospatial
/// ordering. The companion `LIMIT k` bounds the result to the k nearest points.
#[derive(Debug, Clone, PartialEq)]
pub struct GeoNearest {
    /// The geo-indexed column being ordered by proximity.
    pub column: String,
    /// The query point's latitude.
    pub lat: f64,
    /// The query point's longitude.
    pub lon: f64,
}

/// A geospatial function predicate in a `WHERE` clause, evaluated against a
/// geo-indexed column. Coordinates are `(lat, lon)` in degrees; radius is in
/// metres. These mirror the vector `ANN OF` path: the planner detects the
/// predicate, asks the geo index for candidate cell ranges, then refines with
/// exact distance / containment.
#[derive(Debug, Clone, PartialEq)]
pub enum GeoPredicate {
    /// `GEO_WITHIN_RADIUS(col, (lat, lon), radius_m)` — points within
    /// `radius_m` metres of `(lat, lon)`.
    WithinRadius {
        /// The geo-indexed column.
        column: String,
        /// Centre latitude.
        lat: f64,
        /// Centre longitude.
        lon: f64,
        /// Radius in metres.
        radius_m: f64,
    },
    /// `GEO_WITHIN_BBOX(col, (sw_lat, sw_lon), (ne_lat, ne_lon))` — points
    /// inside the axis-aligned box. When `sw_lon > ne_lon` the box crosses the
    /// antimeridian and is treated as the union of the two longitude spans.
    WithinBbox {
        /// The geo-indexed column.
        column: String,
        /// South-west corner `(lat, lon)`.
        sw: (f64, f64),
        /// North-east corner `(lat, lon)`.
        ne: (f64, f64),
    },
    /// `ST_WITHIN(col, ((lat1, lon1), (lat2, lon2), ...))` — points inside the
    /// query polygon defined by its outer-ring `vertices` in `(lat, lon)`
    /// order. The ring is implicitly closed. The planner covers the polygon's
    /// bounding box with cell ranges, then refines candidates with an exact
    /// point-in-polygon test.
    WithinPolygon {
        /// The geo-indexed column.
        column: String,
        /// Outer-ring vertices in `(lat, lon)` order.
        vertices: Vec<(f64, f64)>,
    },
}

impl GeoPredicate {
    /// The geo-indexed column this predicate targets.
    pub fn column(&self) -> &str {
        match self {
            GeoPredicate::WithinRadius { column, .. } => column,
            GeoPredicate::WithinBbox { column, .. } => column,
            GeoPredicate::WithinPolygon { column, .. } => column,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum PartitionSelection {
    GroupBy(Vec<String>),
    Limit(usize),
}

#[derive(Debug, Clone, PartialEq)]
pub struct SelectStatement {
    pub partition_selection: Option<PartitionSelection>,
    pub json: bool,
    pub keyspace: Option<String>,
    pub table: String,
    pub columns: Vec<SelectColumn>,
    pub distinct: bool,
    pub where_clauses: Vec<WhereClause>,
    pub order_by: Vec<(String, OrderDirection)>,
    pub limit: Option<Limit>,
    pub allow_filtering: bool,
    /// ANN (Approximate Nearest Neighbor) ordering: `ORDER BY col ANN OF <term>`.
    /// Stores the column name and the vector term for similarity search.
    pub ann_of: Option<(String, Term)>,
    /// `ORDER BY col GEO_NEAREST OF (lat, lon)` — geospatial k-NN ordering.
    pub geo_nearest: Option<GeoNearest>,
    /// `GEO_WITHIN_RADIUS` / `GEO_WITHIN_BBOX` predicates extracted from the
    /// WHERE clause (kept separate from `where_clauses` because they are
    /// function predicates over a geo index, not scalar column comparisons).
    pub geo_predicates: Vec<GeoPredicate>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonDefault {
    Null,
    Unset,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InsertStatement {
    pub json_default: Option<JsonDefault>,
    pub keyspace: Option<String>,
    pub table: String,
    pub columns: Vec<String>,
    pub values: Vec<Term>,
    pub if_not_exists: bool,
    /// `USING TIMESTAMP <term>` — term is either a literal int or a bind marker.
    /// Gap 10 in ferrosa-nosqlbench/docs/initial-gaps-found.md: prior shape
    /// `Option<i64>` silently dropped bind markers, breaking
    /// `INSERT ... USING TIMESTAMP ?` from NoSQLBench's cql_timeseries2.
    pub using_timestamp: Option<Term>,
    /// `USING TTL <term>` — same shape as `using_timestamp`.
    pub using_ttl: Option<Term>,
    /// `USING DEADLINE <epoch ms>`: a conditional write applies only before it.
    /// Never dropped: a deadline that cannot be honoured refuses the statement.
    pub using_deadline: Option<Term>,
}

/// An assignment in an UPDATE SET clause.
#[derive(Debug, Clone, PartialEq)]
pub enum Assignment {
    /// Simple: `col = term`
    Simple { column: String, value: Term },
    /// Addition: `col = <lhs> + term` (counter increment or collection append).
    ///
    /// `lhs` is the name on the left of the operator — the column itself for a plain
    /// self-increment (`v = v + 1`), or the name a `LET` block bound (`v = cur + 1`). It is kept
    /// rather than dropped because a transaction must RESOLVE it to the value it read; without it
    /// the two forms are indistinguishable and the read inside the transaction is lost.
    Add {
        column: String,
        value: Term,
        lhs: Option<String>,
    },
    /// Subtraction: `col = <lhs> - term` (counter decrement or collection subtract). See
    /// [`Self::Add`], which carries the same `lhs`.
    Sub {
        column: String,
        value: Term,
        lhs: Option<String>,
    },
    /// List prepend (`l = [1] + l`).
    Prepend { column: String, value: Term },
    /// Non-frozen UDT field assignment.
    Field {
        column: String,
        field: String,
        value: Term,
    },
    /// Map/list element: `col[key] = term`
    Element {
        column: String,
        key: Term,
        value: Term,
    },
}

/// Comparison operator in an IF condition on UPDATE/DELETE (LWT).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IfOperator {
    Eq,    // =
    NotEq, // !=
    Lt,    // <
    Gt,    // >
    LtEq,  // <=
    GtEq,  // >=
    In,    // IN
}

/// A condition in an IF clause on UPDATE/DELETE (LWT).
/// e.g., `IF col = 'value' AND other_col != 42`
#[derive(Debug, Clone, PartialEq)]
pub struct IfCondition {
    pub column: String,
    pub operator: IfOperator,
    pub value: Term,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UpdateStatement {
    pub keyspace: Option<String>,
    pub table: String,
    pub assignments: Vec<Assignment>,
    pub where_clauses: Vec<WhereClause>,
    pub if_exists: bool,
    pub if_conditions: Vec<IfCondition>,
    /// `USING TIMESTAMP <term>` — term is either a literal int or a bind marker.
    /// Gap 10 in ferrosa-nosqlbench/docs/initial-gaps-found.md: prior shape
    /// `Option<i64>` silently dropped bind markers, breaking
    /// `INSERT ... USING TIMESTAMP ?` from NoSQLBench's cql_timeseries2.
    pub using_timestamp: Option<Term>,
    /// `USING TTL <term>` — same shape as `using_timestamp`.
    pub using_ttl: Option<Term>,
    /// `USING DEADLINE <epoch ms>`: a conditional write applies only before it.
    /// Never dropped: a deadline that cannot be honoured refuses the statement.
    pub using_deadline: Option<Term>,
}

/// A column target in a DELETE statement — either a whole column or a map element.
#[derive(Debug, Clone, PartialEq)]
pub enum DeleteTarget {
    /// Delete entire column: `DELETE col FROM ...`
    Column(String),
    /// Delete a single map element: `DELETE col['key'] FROM ...`
    MapElement { column: String, key: Term },
}

impl DeleteTarget {
    /// Returns the column name regardless of variant.
    pub fn column_name(&self) -> &str {
        match self {
            DeleteTarget::Column(name) => name,
            DeleteTarget::MapElement { column, .. } => column,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeleteStatement {
    pub keyspace: Option<String>,
    pub table: String,
    pub columns: Vec<DeleteTarget>,
    pub where_clauses: Vec<WhereClause>,
    pub if_exists: bool,
    pub if_conditions: Vec<IfCondition>,
    pub using_timestamp: Option<Term>,
    /// `USING DEADLINE <epoch ms>`: a conditional write applies only before it.
    /// Never dropped: a deadline that cannot be honoured refuses the statement.
    pub using_deadline: Option<Term>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchType {
    Logged,
    Unlogged,
    Counter,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchStatement {
    pub batch_type: BatchType,
    pub statements: Vec<Statement>,
    pub using_timestamp: Option<Term>,
    /// `USING DEADLINE <epoch ms>`: a conditional write applies only before it.
    /// Never dropped: a deadline that cannot be honoured refuses the statement.
    pub using_deadline: Option<Term>,
}

/// CQL type name as written in CREATE TABLE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CqlTypeName {
    Simple(String),
    List(Box<CqlTypeName>),
    Set(Box<CqlTypeName>),
    Map(Box<CqlTypeName>, Box<CqlTypeName>),
    Tuple(Vec<CqlTypeName>),
    Frozen(Box<CqlTypeName>),
    /// Vector type with element type and fixed dimension: `vector<float, 3>`.
    Vector(Box<CqlTypeName>, usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusteringOrder {
    Asc,
    Desc,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTableStatement {
    /// Names declared STATIC. Kept separate from the CQL type.
    pub static_columns: Vec<String>,
    pub keyspace: Option<String>,
    pub name: String,
    pub columns: Vec<(String, CqlTypeName)>,
    pub partition_key: Vec<String>,
    pub clustering_key: Vec<(String, ClusteringOrder)>,
    pub if_not_exists: bool,
    pub table_options: Vec<(String, String)>,
    /// Table extensions (e.g. graph metadata: `WITH extensions = {'vertex_label': 'Person'}`).
    pub extensions: Option<Vec<(String, String)>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterTableStatement {
    pub keyspace: Option<String>,
    pub table: String,
    pub add_columns: Vec<(String, CqlTypeName)>,
    pub drop_columns: Vec<String>,
    /// `RENAME <from> TO <to> [AND ...]` — Cassandra restricts this to primary
    /// key columns.
    pub rename_columns: Vec<(String, String)>,
    /// `ALTER <column> TYPE <new_type>`.
    pub alter_column_types: Vec<(String, CqlTypeName)>,
    /// Table extensions (e.g. graph metadata: `WITH extensions = {'vertex_label': 'Person'}`).
    pub extensions: Option<Vec<(String, String)>>,
    /// Generic table options (compaction, compression, comment, etc.).
    pub table_options: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropTableStatement {
    pub keyspace: Option<String>,
    pub table: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndexStatement {
    pub name: Option<String>,
    pub keyspace: Option<String>,
    pub table: String,
    pub columns: Vec<String>,
    pub using: Option<String>,
    pub filter: Option<String>,
    pub options: Vec<(String, String)>,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropIndexStatement {
    pub keyspace: Option<String>,
    pub name: String,
    pub if_exists: bool,
}

/// Alteration operations for `ALTER TYPE` statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeAlteration {
    AddField {
        name: String,
        field_type: CqlTypeName,
    },
    RenameField {
        from: String,
        to: String,
    },
    AlterField {
        name: String,
        new_type: CqlTypeName,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateKeyspaceStatement {
    pub name: String,
    pub if_not_exists: bool,
    pub replication: Vec<(String, String)>,
    pub durable_writes: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterKeyspaceStatement {
    pub name: String,
    pub replication: Option<Vec<(String, String)>>,
    pub durable_writes: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropKeyspaceStatement {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UseStatement {
    pub keyspace: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TruncateStatement {
    pub keyspace: Option<String>,
    pub table: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactStatement {
    pub keyspace: Option<String>,
    pub table: String,
}

/// A role's network-authorization `ACCESS` clause (Cassandra's CassandraNetworkAuthorizer
/// grammar). ferrosa parses these for CQL compatibility; enforcement is a separate concern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleAccess {
    /// `ACCESS TO DATACENTERS { 'dc1', 'dc2' }`
    ToDatacenters(Vec<String>),
    /// `ACCESS TO ALL DATACENTERS`
    ToAllDatacenters,
    /// `ACCESS FROM CIDRS { 'region1' }`
    FromCidrs(Vec<String>),
    /// `ACCESS FROM ALL CIDRS`
    FromAllCidrs,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateRoleStatement {
    pub name: String,
    pub if_not_exists: bool,
    /// Plaintext `PASSWORD = '...'` — hashed before storage.
    pub password: Option<String>,
    /// Pre-hashed `HASHED PASSWORD = '...'` — stored verbatim.
    pub hashed_password: Option<String>,
    pub superuser: Option<bool>,
    pub login: Option<bool>,
    /// Custom `OPTIONS = { 'k': v }` (passed to the authenticator).
    pub options: Vec<(String, String)>,
    /// `ACCESS TO/FROM ...` network-auth clauses.
    pub access: Vec<RoleAccess>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterRoleStatement {
    pub name: String,
    pub password: Option<String>,
    pub hashed_password: Option<String>,
    pub superuser: Option<bool>,
    pub login: Option<bool>,
    pub options: Vec<(String, String)>,
    pub access: Vec<RoleAccess>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropRoleStatement {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantResource {
    AllKeyspaces,
    Keyspace(String),
    Table(Option<String>, String),
    AllRoles,
    Role(String),
    Function {
        keyspace: Option<String>,
        name: String,
        arg_types: Vec<CqlTypeName>,
    },
    AllFunctions {
        keyspace: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantStatement {
    pub permissions: Vec<String>,
    pub resource: GrantResource,
    pub role: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokeStatement {
    pub permissions: Vec<String>,
    pub resource: GrantResource,
    pub role: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn construct_subscribe_statement() {
        let inner = Statement::Select(SelectStatement {
            partition_selection: None,
            json: false,
            keyspace: None,
            table: "users".to_string(),
            columns: vec![SelectColumn::Star],
            distinct: false,
            where_clauses: vec![],
            order_by: vec![],
            limit: None,
            allow_filtering: false,
            ann_of: None,
            geo_nearest: None,
            geo_predicates: vec![],
        });
        let stmt = Statement::Subscribe(SubscribeSpec {
            inner: Box::new(inner),
            interval: None,
            delta: false,
            streams: SubscribeStreams::Snapshot,
        });
        assert!(matches!(stmt, Statement::Subscribe(_)));
    }

    #[test]
    fn construct_unsubscribe_statement() {
        let stmt = Statement::Unsubscribe {
            stream_id: Some(42),
        };
        assert!(matches!(
            stmt,
            Statement::Unsubscribe {
                stream_id: Some(42)
            }
        ));

        let stmt_all = Statement::Unsubscribe { stream_id: None };
        assert!(matches!(
            stmt_all,
            Statement::Unsubscribe { stream_id: None }
        ));
    }

    #[test]
    fn construct_create_type_statement() {
        let stmt = Statement::CreateType {
            keyspace: Some("ks".to_string()),
            name: "address".to_string(),
            if_not_exists: true,
            fields: vec![
                (
                    "street".to_string(),
                    CqlTypeName::Simple("text".to_string()),
                ),
                ("zip".to_string(), CqlTypeName::Simple("int".to_string())),
            ],
        };
        match &stmt {
            Statement::CreateType {
                keyspace,
                name,
                if_not_exists,
                fields,
            } => {
                assert_eq!(keyspace.as_deref(), Some("ks"));
                assert_eq!(name, "address");
                assert!(if_not_exists);
                assert_eq!(fields.len(), 2);
            }
            other => panic!("expected CreateType, got {:?}", other),
        }
    }

    #[test]
    fn construct_alter_type_statement() {
        let stmt = Statement::AlterType {
            keyspace: None,
            name: "address".to_string(),
            alterations: vec![
                TypeAlteration::AddField {
                    name: "city".to_string(),
                    field_type: CqlTypeName::Simple("text".to_string()),
                },
                TypeAlteration::RenameField {
                    from: "zip".to_string(),
                    to: "postal_code".to_string(),
                },
                TypeAlteration::AlterField {
                    name: "street".to_string(),
                    new_type: CqlTypeName::Simple("varchar".to_string()),
                },
            ],
        };
        match &stmt {
            Statement::AlterType { alterations, .. } => {
                assert_eq!(alterations.len(), 3);
                assert!(
                    matches!(&alterations[0], TypeAlteration::AddField { name, .. } if name == "city")
                );
                assert!(
                    matches!(&alterations[1], TypeAlteration::RenameField { from, to } if from == "zip" && to == "postal_code")
                );
                assert!(
                    matches!(&alterations[2], TypeAlteration::AlterField { name, .. } if name == "street")
                );
            }
            other => panic!("expected AlterType, got {:?}", other),
        }
    }

    #[test]
    fn construct_drop_type_statement() {
        let stmt = Statement::DropType {
            keyspace: Some("ks".to_string()),
            name: "address".to_string(),
            if_exists: true,
        };
        assert!(matches!(
            stmt,
            Statement::DropType {
                keyspace: Some(_),
                name: _,
                if_exists: true,
            }
        ));
    }
}
