# ferrosa-postgres

> The PostgreSQL v3 wire-protocol front-end for ferrosa (developer preview) —
> SCRAM auth, the simple + extended query protocols, and SELECT/INSERT/UPDATE/
> DELETE over live ferrosa storage, differential-tested against real PostgreSQL 16.

## What this crate is

A Postgres frontend/backend (v3) listener that lets unmodified Postgres drivers
(`tokio-postgres`, JDBC, psql, ORMs) talk to ferrosa. It owns the wire codec, the
connection/SCRAM state machine, and the query lowering that turns a SQL string
into reads/writes against the ferrosa `StorageEngine`. It is **not** the
relational query engine — planning/binding/operators live in `ferrosa-sql`; this
crate is the protocol skin plus the storage glue.

Decision **D10**: the storage row codec is shared with the CQL front-end via the
neutral `ferrosa-row-bridge` crate, so a row written through Postgres decodes
byte-identically over CQL — without `ferrosa-postgres` ever depending on the
~54k-LOC `ferrosa-cql` crate.

This is a **developer preview**. See [specs/fmea.md](specs/fmea.md) for the exact
supported-vs-not surface. PostgreSQL transactions use a PostgreSQL-owned MVCC
manager; CQL/Cassandra transactions remain on Accord. In cluster mode, PostgreSQL
commits submit PG-owned mutations and a snapshot through Accord. A global PG
marker conservatively conflicts all PostgreSQL data commits; the read/write table
set is not yet used for per-table Accord validation. Accord apply carries
PostgreSQL row-version metadata to replicas, where each node retains history for
its active snapshots. The native-driver Jepsen workload covers transfer,
register, exact-key predicate/phantom, and write-skew histories. Its single-replica pause
schedule checks history validity and convergence on the active quorum; it does
not establish post-resume catch-up for the paused replica or mixed
CQL/PostgreSQL serializability.
Other query gaps include `UPDATE`/`DELETE … RETURNING` and `= ANY($N)` / IN-lists.
`INSERT … ON CONFLICT` is supported; see below.

## Scan and count ownership

Eligible `COUNT(*)` queries accumulate physical liveness. Plain counts skip
SQL key decoding. Staged writes and stable local snapshots exclude replacements
from the physical sum and add visible replacements once. These paths need no
visited-key set or per-key mutex. The count still visits storage.

Remote snapshot counts and a local retry after concurrent first-touch changes
retain exact membership to reconcile late deletes. Scans use the same membership
format. Single integer keys use a bitmap per occupied block of 64 values.
Other keys retain SQL equality and can grow with the number of distinct keys.

Prepared execution shares an immutable portal for the bounded execution path.
A rebind reuses the allocation only when the previous binding has no other
owner. Accord reserves at most one prefetch chunk, sized to the write count.

## What's implemented

- **`interval` (OID 1186):** the typed literal `interval '3 days'` (=`'3 days'::interval`),
  `timestamp - timestamp`, `EXTRACT(EPOCH FROM (now() - ts))` / `date_part` (`ferrosa-sql`),
  text parameters (OID 25 under `$1::interval`, or 1186)
  and binary 1186 (interval_send's micros/days/months); results in text
  (`IntervalStyle = postgres`) and binary. Value-only: no interval column. Stored row
  changes carry it as `PgMvccValue.intervalValue` (`ferrosa-net` envelope).
  `tests/pg_interval_wire.rs`.

- **`timestamptz` columns (OID 1184), casts in `INSERT ... VALUES`, timestamp text
  input (t_59df79e5).** `CREATE TABLE t (at timestamptz)` (also `timestamp with time
  zone`, and `ALTER TABLE ... ADD COLUMN`) stores a CQL `timestamp` cell and records the
  table extension `pg.column_type.<col> = timestamptz` (`pg_types::COLUMN_TYPE_PREFIX`).
  Every place that types a table column applies it through
  `pg_types::table_column_type` (scan schema, RowDescription, RETURNING, parameter
  inference, `pg_attribute`, CHECK relations, trigger records), so the column is OID
  1184 in text (`2024-01-01 00:00:00+00`) and binary; a `timestamp` column stays 1114.
  `DROP COLUMN` clears the marker; `ALTER COLUMN TYPE` between the two is refused (a
  type change), and `timestamptz[]` is refused `0A000` (no array mapping). A VALUES item
  takes postfix casts (`$4::timestamp`, `'...'::date::timestamptz`) to any type the
  engine's general cast implements; the front end applies them with
  `ferrosa_sql::cast_value`, the same conversion as a cast in a query, and a cast `$n`
  is typed by its cast (PostgreSQL's rule). A cast to an unknown type is `0A000` at
  parse. Text written to a `timestamp` column parses as UTC; text written to a
  `timestamptz` column applies its zone offset (`query::column_value_to_cql`). An
  offset written to a `timestamp` column is refused `0A000` (PostgreSQL discards it);
  malformed text is `22007`. Cells keep whole milliseconds. `tests/pg_timestamptz.rs`.

- **Wire protocol (v3)** — startup, the sans-IO [`Connection`] phase machine
  (`AwaitingStartup → [AwaitingTls →] Authenticating → Ready → Closed`), and
  message framing (`codec` / `messages`).
- **TLS** (t_e1c819ad) — `SSLRequest` is answered `S` and upgraded with rustls
  when `[postgres] tls_cert` / `tls_key` are set (env `FERROSA_POSTGRES_TLS_CERT`
  / `_KEY`); otherwise `N`. `[postgres] require_tls = true`
  (`FERROSA_POSTGRES_REQUIRE_TLS`) refuses a StartupMessage that did not
  negotiate TLS with a FATAL `28000`. The acceptor comes from
  `ferrosa_net::tls` — the same PEM loading and the single crypto provider the
  CQL and internode listeners use. Bytes pipelined after `SSLRequest` are
  refused (CVE-2021-23214 shape), as is a second `SSLRequest`.
- **Authentication** — SCRAM-SHA-256 (`scram` + `handshake`), driven against the
  live `ferrosa-schema` role store via [`SchemaVerifierStore`]. Fail loud: an
  unknown role / bad proof never authenticates, and a `NOLOGIN` role is refused
  even with a valid proof.
- **Unowned-node posture** (ADR-024; the decision and text live in `ferrosa-schema`,
  shared with Bolt) — a node with `auth_enabled=false` seeds and
  replays no roles, so no login can authenticate. The listener stays bound and
  refuses every login by name — `FATAL` `28000` "no roles are configured on this
  node, so no login can authenticate: enable CQL auth
  (`FERROSA_AUTH_ENABLED=true`) to seed the login roles, then set
  `FERROSA_SEED_ADMIN_PASSWORD` to choose the administrator password" — instead of the
  internal `Handshake(UnknownRole)` name. The node says the same thing once at
  startup. `NoRolesConfigured` is distinct from `UnknownRole` (which stays the
  answer on a node that *has* login roles, and still counts as a failed login)
  and is not charged to the failed-login limiter. The posture is read from the
  role registry, not from the config flag.
- **Failed-login limiter** (t_e1c819ad) — every login is admitted through the
  schema's shared per-user limiter (`Schema::check_login_rate_limit`, the one
  `Schema::authenticate` uses for CQL); unknown roles and bad proofs count as
  failures. A lockout earned over PostgreSQL also refuses CQL for that user, and
  vice versa. Refusal: FATAL `28000` "login throttled". The limiter is in-memory
  per node.
- **Authorization** (t_e1c819ad, `authz`) — every statement is checked with
  `Schema::check_permission`, the CQL router's model: `SELECT` needs `SELECT` on
  each table read, `INSERT`/`UPDATE`/`DELETE` need `MODIFY`, `RETURNING` also
  needs `SELECT`, `TRUNCATE` needs `MODIFY` on each named table (the CQL
  router's `route_truncate` rule), `VACUUM`/`ANALYZE` are maintenance and need
  no table permission, table-free statements need nothing. Checked on simple query,
  extended `Describe`, and `Execute`; a denial is `42501`
  `insufficient_privilege`. The mapping is an exhaustive match, so a new
  statement kind cannot compile without a rule.
- **Simple query protocol (`Q`)** — `execute_query` lowers one SQL string:
  `SELECT` (incl. a single `JOIN`, `WHERE`, `GROUP BY`, `ORDER BY`, `LIMIT`),
  no-`FROM` scalar selects (`SELECT 1`, `SELECT version()`, `current_database()`,
  `'a' || 'b'`, and a scalar subquery `( SELECT ... )` as an operand — incl.
  pgbench's `select (select count(*) from a)||'|'||…` census line), and single-row
  `INSERT` / `UPDATE` / `DELETE`. A projection item may carry an output alias
  (`expr AS name`, or a bare `expr name`) that names its `RowDescription` column
  without changing which cell is read, so `select count(*) as n from t` is served
  rather than refused `42601 expected FROM`.
- **Extended query protocol** — `Parse`/`Bind`/`Describe`/`Execute`/`Sync`/`Close`
  with a per-connection [`Session`] (prepared statements + portals), `$N`
  parameter type inference (`ParameterDescription`), text + binary parameter and
  result encodings, and Postgres error-skip-until-`Sync` semantics. The server
  decodes Bind parameters from borrowed frame slices. Only typed values
  survive in the portal. `SELECT`,
  no-`FROM` expression selects (incl. scalar subqueries), AND parameterized
  `INSERT` / `UPDATE` / `DELETE` can be prepared. This is the path
  `Ecto.Repo.insert/update/delete/all` drives. **DDL can be prepared too**
  (`PreparedKind::Utility`, classified by `query::is_utility`): Ecto sends every
  migration statement as an unnamed prepared statement. `Describe` answers an empty
  `ParameterDescription` and `NoData`; `Execute` runs the simple-query executor on the
  moved statement, so DDL means the same thing over either protocol. A `$N` in DDL is
  a parse error (`42601`). Transaction control (`BEGIN`/`COMMIT`/`ROLLBACK`) still goes
  through a simple `Query`, which is what Postgrex does.
- **Parameterized DML + `INSERT … RETURNING`** — `$N` placeholders in `INSERT`
  VALUES, `UPDATE` SET/WHERE, and `DELETE` WHERE are bound at `Bind` and
  substituted at `Execute` (fail-loud `08P01` if a `$N` has no bound value).
  Param OIDs in `Describe` are inferred from each placeholder's target column
  (so a driver that does not pre-declare OIDs gets a concrete type). `INSERT …
  RETURNING col,…` / `RETURNING *` echoes the just-written values as a `DataRow`
  (built in-memory — no storage read-back), exactly what Ecto needs to recover a
  generated/echoed key. RETURNING rows honor the portal's result formats (binary
  works). `UPDATE`/`DELETE … RETURNING` and `= ANY($N)` are **not yet supported**
  and fail loud (`0A000`/parse error), never silently.
- **`INSERT … ON CONFLICT` (pg-mbx-cache-sql items 8, 9)** — `[(key cols)] DO NOTHING`
  and `(key cols) DO UPDATE SET col = <expr>, …`. The target must be exactly the primary
  key (`42P10`); `DO UPDATE` needs one (`42601`). Each proposed row takes its writer
  stripe, then reads the existing row with `read_current_row_for_update`, so the read
  joins the serializable read set. `DO NOTHING` skips a row whose key exists or was
  claimed earlier in the statement; `DO UPDATE` evaluates its SET list with ferrosa-sql's
  general expression evaluator (`compile_conflict_update`, compiled once per statement:
  `CASE`, function calls such as `now()`, `$n`, arithmetic), with `excluded.col` reading
  the proposed row and unqualified or table-qualified columns the existing row, then
  writes the values through the UPDATE path; a second proposed row for one key is
  `21000`. A `$n` used only in `DO UPDATE SET` is counted in `ParameterDescription` and
  typed by its use (mbx-cache's `CASE WHEN $5` is `bool`). The tag counts inserted plus
  updated rows; `RETURNING` reports those rows only. Refused: `ON CONSTRAINT`, a
  `WHERE` on the target or the update, and tables with triggers (`0A000`). Model
  `specs/lean4/Ferrosa/Sql/Upsert.lean`; tests `tests/pg_on_conflict.rs`.
- **A plain `INSERT` never overwrites (t_ffc81e6e)** — where the declared primary key is
  the storage key, a proposed row whose key exists (committed, written earlier in the
  transaction, or proposed earlier in the same statement) is refused with PostgreSQL's
  `23505` (`duplicate key value violates unique constraint "<table>_pkey"`, detail
  `Key (a, b)=(1, 2) already exists.`, constraint, schema and table fields), and the
  statement writes nothing. The existing row is read with `read_current_row_for_update`,
  as `ON CONFLICT` reads it. COPY FROM uses the same checks. The statement holds
  single-column keys inline and reuses their SQL values for overlay lookups. A PK-less table's
  synthetic key is fresh per row, so it keeps duplicates. Test:
  `tests/pg_ddl_create_table.rs::inserting_an_existing_primary_key_is_a_unique_violation`.
  Not checked: a key added later with `ALTER TABLE ADD PRIMARY KEY` that is not the
  storage key (t_bf4e4647).
- **`(VALUES …)` and `UNNEST(…) [WITH ORDINALITY]` as FROM items (items 5, 6)** — parsed
  and run by ferrosa-sql's general planner. Over the wire, mbx-cache's own statements work
  (`tests/pg_from_rows.rs`):
  - the correlated sweep `DELETE … WHERE EXISTS (SELECT 1 FROM (VALUES (results.result
    -> 'metadata'), …) AS referenced(digest) … NOT EXISTS (…))`;
  - the UNNEST-to-table join;
  - `UPDATE … FROM UNNEST(…)`;
  - a correlated scalar subquery over UNNEST.
  Array parameters arrive as `text[]` / `int8[]` binds.
- **Corrupt stored cells fail the query (t_cf7ca2cc)** — the shared row bridge
  returns `RowDecodeError`; the streaming scan records a failure naming
  `keyspace.table` and the column, so the client gets an error rather than a NULL
  (FMEA `PG-Tcf7ca2cc`).
- **PostgreSQL MVCC transactions** — explicit `BEGIN ISOLATION LEVEL
  SERIALIZABLE` pins a
  local or Accord cluster timestamp. Simple and extended `SELECT` use sparse row
  overlays to restore versions changed after that timestamp; in-transaction
  inserts, updates, and deletes are visible to their own reads. Commit validates
  the transaction's read and write tables against local PostgreSQL MVCC epochs
  in standalone mode. In cluster mode the read set joins the DISTRIBUTED Accord
  ordering: the tables the transaction SCANNED each drive a synthetic
  `POSTGRES_READ_TABLE_KEY_PREFIX` conflict key, and the tables it WROTE each
  contribute a `POSTGRES_WRITE_TABLE_KEY_PREFIX` WRITE watermark that a scanner
  reads as a namespaced READ registration — so a phantom inserted into a scanned
  table is refused even when the writer never scanned it, while two readers never
  conflict and two writers of DISJOINT rows still commit (RT-2). The read set is HYBRID, at
  the granularity each read could be resolved to: a KEYED read (`WHERE <partition-key> =
  <literal>`, which the front end's `point_read_row_key` judgement resolves) registers the
  ROW it visited — encoded with the SAME canonical encoder the DML write path uses, so a
  reader's registration lands on the key a writer of that row registers — while a WIDE scan
  that cannot be resolved to keys keeps the TABLE-level key, unchanged. Two keyed readers of
  DISJOINT rows therefore both commit, a concurrent writer of one of those rows still
  conflicts, and the phantom path through the per-table WRITE WATERMARK does not move.
  The visited-row set is STAGED, never materialized: `Session.txn_read_rows` is a
  `ferrosa_storage::accord::RowReadSet` over the SAME threshold-bounded spill the write-set
  uses, so its RESIDENT bytes stay FLAT as the recorded row count grows — a resident
  `HashSet`/`Vec` of row keys is FORBIDDEN on this path (fixed 4 GB node). The gate
  `tests/pg_full_scan_memory_bound.rs::keyed_read_set_residency_stays_flat_through_the_postgres_front_end`
  drives `BEGIN ISOLATION LEVEL SERIALIZABLE`…N keyed reads…one write…`COMMIT` over the wire
  and asserts it on the `PgReadSet` the COMMIT hands the committer; it is SHOWN to fail
  under a resident read set. Accord atomically
  applies the buffered
  mutation batch. Row versions are staged before replica storage
  apply and made visible after the atomic batch succeeds. Conflicts return
  `40001`; rollback and failed transactions
  discard uncommitted mutations. Direct/single-node default `BEGIN`, explicit
  `READ COMMITTED`, and implicit statements use statement-fresh committed views
  plus their own buffered writes. Conflicting UPDATE/DELETE candidates acquire
  local writer ownership and recheck the committed winner before evaluation.
  Explicit `SERIALIZABLE` retains its BEGIN snapshot and conflict validation.
  Cluster READ COMMITTED still requires distributed writer ownership and statement
  snapshots: explicit requests currently return `0A000`, and cluster default
  behavior is not PostgreSQL READ COMMITTED parity. `REPEATABLE READ` still returns
  `0A000`. See the local ownership bounds below.
  Versions older than every live snapshot are reclaimed automatically — note this is
  an AGE bound only. The version history holds a full row per write in both the local
  and the distributed map and is never bounded by SIZE, so a very large single load
  retains roughly 1.8 KB per key after commit; see `PG-ACC-02` in `specs/fmea.md`. The
  commit path builds the Accord write-set in one streaming pass with a per-commit table
  codec, so it holds no whole-table row images and reads each row once. Per mutation
  the cost is bounded too: the table identity used as the per-table cache key is an
  interned `Arc<str>` pair, rebuilt only when the table changes (a bulk load writes one
  table at a time) rather than two `String` clones per mutation; one serialize buffer is
  reused across the whole write-set instead of a fresh zeroed `Vec` per mutation; and the
  mutation's partition-key bytes plus each row-version SQL key and partition value are
  MOVED out of the consumed mutation and its per-mutation map instead of cloned. Each
  partition's row-version metadata (the before/after row images and the SQL key) is now
  encoded with **Cap'n Proto** (`row_change_codec`, the `PgMvccRowChanges` family at new
  ordinals in `ferrosa-net`'s internode envelope), not `serde_json`: binary row images are
  never run through a text interchange format inside the internal Accord write-set. The
  buffered write set defaults to a 10,000 mutation cap, and each storage scan
  defaults to a 64-row channel; both are startup-configurable. PostgreSQL also
  expires active snapshots past a configurable maximum age so old transactions
  cannot retain history indefinitely. Distributed row-version history is
  in-memory and scoped to active process snapshots; storage serves snapshots
  begun after restart. The opt-in Jepsen history checker covers transfers,
  register updates, predicate reads/phantom insertion, and write skew. Its fault
  mode excludes the resumed node from convergence checks; see the Jepsen crate
  guide for the exact boundary.
- **DML execution** — INSERT/UPDATE/DELETE build storage rows through the shared
  `ferrosa-row-bridge` encoder. An `INSERT` accepts **one or more rows**
  (`INSERT ... VALUES (...), (...)`) and applies them as ONE atomic statement: every
  row is built and validated before any is written, so a failure on a later row writes
  nothing. **Autocommit** uses the PostgreSQL MVCC commit path; **inside a transaction**
  the write is buffered until commit (see above).
  **UPDATE/DELETE have PostgreSQL semantics:** they affect only EXISTING rows that
  match the WHOLE `WHERE` (key and non-key equalities alike), report exactly that count
  (`UPDATE 0` / `DELETE 0` when nothing matched), and never create a row. A `WHERE`
  naming the full storage key is a point read of that row, then a write only if it
  matches. On a cluster that point read goes through the ring at the front end's read
  consistency (`FERROSA_PG_READ_CONSISTENCY`, `QUORUM` by default), exactly like a point
  `SELECT`: this node may not own the row, or may not have applied its latest commit,
  and an unreachable quorum is an error, never a local fallback
  (`ferrosa/tests/pg_txn_value_process.rs`). Any other `WHERE` is resolved through the declared key's index or a
  filtering scan. So `UPDATE t SET etag = $new ... WHERE <key> AND etag = $old` is an
  optimistic compare-and-set: on a standalone node (implicit READ COMMITTED) a racer
  waits for the winner's row ownership, re-reads and reports `UPDATE 0`; on a cluster
  (SERIALIZABLE, Accord) a write to a row changed after the statement's snapshot is
  refused and nothing is applied, so two racers never both commit; the refused
  autocommit statement is then re-executed (below) and reports `UPDATE 0`
  (t_e945d04e; `tests/pg_update_predicates.rs`, `tests/pg_update_predicates_cluster.rs`).
- **An autocommit statement never answers `40001`** (`autocommit_retry`). A row-writing
  statement that is its own implicit transaction (a one-statement simple `Query`, or an
  extended `Execute` whose `Sync` follows it) and whose commit loses a serialization race
  (`could not serialize PostgreSQL transaction`, or its snapshot expired) applied nothing,
  so the front end discards that attempt and re-executes the whole statement on a fresh
  snapshot, as PostgreSQL's READ COMMITTED re-evaluates it. Replies are held until the
  attempt that commits, so the command tag and `RETURNING` rows are that attempt's.
  Bounded by the contention it observes, not by a constant: each lost attempt is a
  committed write by another writer on the same key, so every loss grows the budget by
  8 attempts from a floor of 20, up to a hard stop of 4096 executions (t_5d73c2a0). A
  fixed cap of 20 refused 27% of the statements on a key shared by 16 writers, because
  the refusal probability of a fixed cap `A` at `N` contenders is `((N-1)/N)^A` —
  measured 170 of 640, against a predicted 0.275. Full-jitter exponential backoff
  (2 ms doubling, capped at 100 ms); exhaustion logs WARN and returns the last `40001`.
  Any IMPLICIT transaction
  (no `BEGIN`) records no read set: it is judged by the rows it writes, so
  `UPDATE t ... FROM UNNEST(...)` no longer loses to a concurrent `INSERT` of other rows
  into `t`, and a read-only implicit statement (a `SELECT`, including the streamed ones
  that are never re-executed) validates nothing at its commit and so never answers
  `40001`. On a cluster its snapshot never expires under it either: a snapshot floor
  (`MvccManager::reserve_cluster_snapshot_floor`) is held across the snapshot barrier, so
  a commit applied between the barrier and the snapshot's registration keeps the version
  the snapshot needs instead of compacting it away ("snapshot expired"). Explicit `BEGIN` blocks,
  multi-statement `Query` strings and multi-`Execute` pipelines still return `40001` to
  the client. Metrics: `ferrosa_pg_autocommit_retries_total`,
  `ferrosa_pg_autocommit_recovered_total`, `ferrosa_pg_autocommit_retry_exhausted_total`.
  Tests: the hot-key upsert, `FROM UNNEST`, explicit-block and `RETURNING` tests in
  `tests/pg_update_predicates.rs` and `tests/pg_update_predicates_cluster.rs`;
  `autocommit_retry::tests` (classification, budget growth, backoff),
  `sixteen_clients_on_one_hot_key_never_surface_40001` (16 writers, one key, zero
  `40001`).
  A `SET` value may READ a column. `UPDATE t SET c = c + 1` (pgbench's `abalance = abalance + :delta`)
  reads the row's current value first — the committed storage image, with the open
  transaction's own buffered writes overlaid, so an earlier statement in the same
  transaction is visible — evaluates the arithmetic, and writes the result. The
  arithmetic is PostgreSQL-faithful: `NULL <op> x` is NULL, `integer` is exact and
  overflow is `22003` (never a wrap), `numeric` is exact and a decimal literal resolves
  `numeric <op> float8` to `double precision`, and any other operand type is refused by
  name (`42883`), never coerced. `/` and `%` are absent from the grammar and fail at the
  token. The read is an ordinary point read, so it enters the read set a serializable
  `COMMIT` validates — a concurrent writer of the same row fails that commit instead of
  silently losing this update. When the `WHERE` matches no live row nothing is written.
- **Literal → column coercion (`query::value_to_cql`)** — a DML value is coerced
  to its target column's CQL type. A `numeric`/`decimal` column takes an integer
  literal, widened exactly at scale 0 (`1`), and a decimal literal, recovered from
  its shortest round-trip text (`1.5` → unscaled 15, scale 1); a value that arrives
  as TEXT — an untyped string literal, or a COPY FROM STDIN payload cell — parses
  through the SAME routine the numeric text-parameter path uses. Widening is never
  loosening: a non-numeric string into `numeric` is refused `22P02`
  (`invalid_text_representation`) and any other type mismatch `42804`, never a
  silent guess.
- **`pg_catalog` projection** — `catalog` projects `pg_namespace`/`pg_class`/
  `pg_attribute`/`pg_type`/`pg_index`/`pg_constraint` from live schema metadata
  with deterministic OIDs. `pg_index`/`pg_constraint` report a table's primary key
  (with a matching `<table>_pkey` index row in `pg_class`), so psql's describe-table
  shows a declared `PRIMARY KEY`; a table whose only key is the synthesized
  `_sys_ck_` reports no key.
- **`::` casts to a catalog type, resolved before planning** (`catalog::resolve_regclass`,
  `query::resolve_casts`). `$1::pg_catalog.regclass` — what pgbench sends to test whether its
  tables exist — takes the relation NAME as text on the wire and resolves it to the same
  deterministic OID the `pg_catalog` projection reports, so `WHERE oid = $1::pg_catalog.regclass`
  compares like Postgres. An unresolvable name is `42P01`, never an empty result; a non-text
  operand is `42846`; every other cast target — and the `CAST(x AS t)` spelling — is refused BY
  NAME (`0A000`) rather than accepted and ignored. `::` binds tighter than `||`, so
  `'a' || 'b'::regclass` is `'a' || ('b'::regclass)`. A query's `FROM pg_catalog.*` is served
  from `catalog_tables`, which is what makes that query run at all.
- **Enforced `FOREIGN KEY`s, backed by real secondary indexes** (`pg_fk`, `ddl::execute_add_foreign_key`).
  `ALTER TABLE ... ADD [CONSTRAINT <name>] FOREIGN KEY (<col>) REFERENCES <parent> [(<pcol>)]`
  records the constraint on the child table (as `pg.foreign_key.<name>` in `TableMetadata::extensions`,
  beside `pg.primary_key`) and builds a **real secondary index** over the child's referencing column,
  so the parent-side check is a lookup, not a scan. The referenced column defaults to the parent's
  primary key when the list is omitted (what `pgbench -i --foreign-keys` emits). Both directions are
  enforced: a child `INSERT`/`UPDATE` whose parent row is absent is refused `23503`, and a parent
  `DELETE` with live children is refused `23503`, each naming the constraint, the child
  `table.column` and the value. The check is a **normal read** (a point read when the referenced
  column is the parent's storage key, otherwise a lookup through the parent's `<parent>_pkey`
  index), so it lands in the read set a serializable COMMIT validates — a concurrent parent delete
  bumps the parent's table epoch and fails that commit. **Refused by name** rather than recorded and
  mis-enforced: a multi-column FK or referenced key (`0A000`; ferrosa secondary indexes are
  single-column), a referenced column that is not the parent's key (`0A000`; a scan per check).
  **Unimplemented referential actions** — `ON DELETE`/`ON UPDATE CASCADE`, `SET NULL`, `SET DEFAULT`,
  `MATCH FULL`/`PARTIAL`, `DEFERRABLE`/`INITIALLY`, `NOT VALID` — are refused by the parser
  (`0A000`); there is no cascade, no deferral, and no skip-validation. A `FOREIGN KEY` written
  inline in `CREATE TABLE` is **refused by name** (`0A000`), never accepted-and-dropped, because
  `CREATE TABLE` cannot build the child index the constraint needs; add it with `ALTER TABLE … ADD
  CONSTRAINT … FOREIGN KEY`. A child whose FK column is its own storage key carries no FK index, so
  the parent-side probe reads that child partition directly (a point read) — both directions stay
  enforced. One REAL deviation remains: a parent row written earlier in the **same uncommitted
  transaction** is not visible to the child-side check (the probe reads committed storage, not the
  session write-set), so a cross-statement parent-then-child insert in one transaction can be
  wrongly refused — this front end is not referential-integrity-equivalent to PostgreSQL. See
  `specs/roadmap.md` for the named gaps.
- **`TRUNCATE [TABLE] t [, …]` — a transactional table tombstone** (`truncate`) —
  removes every row of each named table by writing ONE **table-level tombstone**:
  a reserved-partition `Mutation` carrying
  `ferrosa_storage::table_tombstone::table_tombstone_row`, through the SAME
  `apply_or_buffer` seam every DML write uses. It is therefore a normal replicated
  write, not a node-local `StorageEngine::truncate` (which would empty one replica
  and leave the others holding the old data). Reply `TRUNCATE TABLE`.
  - **Transactional.** Inside a `BEGIN` it BUFFERS into the write-set, applies
    atomically on `COMMIT`, and is discarded by `ROLLBACK` — the old `25001`
    refusal is gone; autocommit applies it at once.
  - **The reserved marker key is skipped when the transaction's row images are
    built.** The tombstone is buffered as a `Mutation` under a reserved partition
    key (`ferrosa_storage::table_tombstone::table_tombstone_key`), whose bytes are the
    marker magic — not a value of any key column. `query::prepare_row_changes_from_source` builds
    MVCC row images for the transaction's DML rows, and
    `storage_provider::apply_pending_writes_with_partition_keys` (which the read
    overlay also uses) decodes each mutation's key as its column type; both now
    **skip** a table-tombstone mutation, which carries no row image. Without the skip
    a PK-less table (synthetic `_sys_ck_` uuid) or an `int`-keyed table failed loud —
    `build transaction row image failed: uuid requires 16 bytes` at `COMMIT`,
    `transaction overlay failed: …` reading it back inside the transaction, and the
    same wrapped as `write failed: …` at autocommit — while a `text` key silently
    accepted the magic bytes as a bogus key (which is why only a text-keyed test could
    pass before). `pgbench -i` runs `TRUNCATE` inside its load transaction, so this is
    the failure that killed a load whose rows had all landed. The marker is still
    applied by the commit path — and, on a cluster, routed to every serving node
    (below).
  - **Logically immediate; physical reclamation is lazy.** Reads return no rows for
    the table *the moment the tombstone commits*, because the marker suppresses
    every row older than its `marked_for_delete_at` on every read path table-wide —
    the same predicate a per-partition `DELETE` uses, via
    `ferrosa_storage::merge::apply_table_deletion`. The **bytes**, however, are
    reclaimed lazily, at the next compaction, not at commit.
  - **`TRUNCATE` then `VACUUM` forces reclamation promptly, and the pair is
    strictly equivalent in effect to an immediate truncate.** `VACUUM` flushes the
    memtables and submits compaction, which drops the tombstoned rows. This
    synchronous-logical / lazy-physical split is **deliberate, for client
    compatibility**: a driver that issues `TRUNCATE` then `VACUUM` (pgbench's
    reset) reaches the same end state as one that issued a blocking truncate.
    Making reclamation itself synchronous at `TRUNCATE` would be a **purposeful,
    separate change** — not a fix to this one.
  - **Cluster replication: the whole ring, at `ConsistencyLevel::All`.** The
    tombstone is ONE reserved partition key, which the ordinary write path would
    replicate only to that key's RF replica set — a proper subset of the ring
    whenever `RF < node count` — leaving the nodes outside it serving the truncated
    rows (**resurrection**). So the commit splits the tombstone out of the per-key
    path and replicates it to **every node that can serve the table** at
    `ConsistencyLevel::All` (`WritePath::write_all_serving_nodes`, driven by
    `AccordTransactionCommitter::replicate_tombstones_all_nodes`). `CL=ALL` on its own
    is **not** sufficient: `eligible_replicas_for_cl` only filters the replica slice
    it is handed, which for one reserved key is its RF set. The marker therefore also
    **targets the whole ring** (`WritePath::all_serving_host_ids`), and **every** node
    must acknowledge. If any node does not — or the writer is unwired — the commit
    **fails loud** (`AccordTransactionCommitter` refuses); there is no quorum degrade
    and no hint fallback, because an unconfirmed truncate is a lie. Standalone/pair
    write locally, which is already table-wide. Pinned by
    `all_serving_host_ids_returns_the_whole_ring_not_the_rf_subset` and the
    `transaction_commit` tombstone-routing tests.
  - **Lifetime rule (no resurrection).** The reserved marker is **EXEMPT from
    purge**, so a stale replica's older copy can never re-appear; it is retained
    until the table itself is dropped. See the `ferrosa-storage` README.
  - Refusals: `42P01` for a missing table (checked BEFORE any write, so a refused
    statement changes nothing). `TRUNCATE … CASCADE` / `RESTART IDENTITY` are
    refused at parse time.
- **`COPY … FROM STDIN` — a transactional bulk load** (`copy_stdin`) — the one statement
  answered over several frames: the table, the column list and the payload options are
  resolved *before* `CopyInResponse`, then the payload is consumed as
  `CopyData`/`CopyDone` (or aborted by the client with `CopyFail`). Every row goes through
  the SAME `query::execute_insert` seam a DML `INSERT` uses — same coercion, same synthetic
  `_sys_ck_` minting — so there is **no second write path**.
  - **Statement batching.** Rows from one decoded frame share INSERT setup up to
    the next flush boundary. Single-row frames still use one setup each.
    The local commit folds staged mutations in order, reads the original image
    once per distinct key and registers all written keys in one MVCC update.
  - **Transactional.** Inside a `BEGIN` the rows BUFFER into the transaction's write-set
    (the seam `INSERT` and `TRUNCATE` share), become visible at `COMMIT` and are discarded
    by `ROLLBACK` — the old `25001` refusal is gone. Autocommit instead stages the rows and
    applies them in bounded `FLUSH_EVERY` batches. Each autocommit batch tracks
    partition tokens so a new key can skip replaying the pending write set.
    A possible match takes the full duplicate check. Each batch uses the atomic
    WAL commit path with a durability barrier before publication. Either staging structure is a
    threshold-bounded, spilling write-set: a write-set past
    `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES` SPILLS rather than growing front-end memory,
    and there is deliberately **no** capacity refusal — a COPY is never declined for being
    large (`53400`) — while a COPY that fails mid-payload **aborts** the transaction rather
    than committing a partial load. `pgbench -i`, which wraps its `COPY`s in one
    `BEGIN`/`COMMIT`, therefore loads.
  - **Refusals before the payload.** A missing table (`42P01`), a reserved or unknown column
    (`42P16`/`42703`) and an aborted transaction block (`25P02`) are all refused before
    `CopyInResponse`, so a client never streams a payload at a statement that cannot take
    it. A failure *after* the payload starts still drains every remaining frame to the
    terminator — client data is never reinterpreted as SQL. `FREEZE [ON|OFF]` is
    accepted-and-recorded (an LSM has no frozen rows, and it is what `pgbench -i` sends);
    other options, a bad option value, and `COPY … TO` are refused **by name** (`0A000`).
  - **The legacy end-of-data marker is honored.** A pre-3.0 client ends a text payload with a line
    `\.` on the wire and only then sends `CopyDone` — exactly what `pgbench -i` does. A server that
    does not honor it decodes the two bytes as an unknown escape (`22P04`) and the whole load fails
    at the client's `PQendcopy`. `copy_decode` recognises a lone `\.` line as end-of-data: it is
    never a row, and anything the client flushes after it is ignored.
  - **Simple or extended protocol.** A `COPY` sent as a simple `Query` ends with
    `ReadyForQuery`. A prepared one (`Parse`/`Bind`/`Execute`, what a driver's `copy_in` sends)
    ends at `CommandComplete`; the client's `Sync` brings `ReadyForQuery`, and after an error
    the session skips to that `Sync`. A `Sync` or `Flush` that arrives during copy-in is
    ignored, as PostgreSQL ignores it (t_9fa8d05e).
  - **Acknowledged exactly once.** `CopyInResponse` is the single cue for the client to start
    streaming, so it is sent **once and only once**: the frame is written before the payload is
    read, and the reply buffer is emptied before the tail (`COPY n` / the error, plus
    `ReadyForQuery`) is written. A second `G` arriving *after* the payload re-cues a real client
    into copy mode — psql answers `CopyFail "trying to exit copy mode"` (and the server then
    reports `08P01 COPY data received outside a COPY operation`) and `pgbench -i` dies with a bare
    `PQendcopy failed`. Pinned by `copy_from_stdin_is_acknowledged_exactly_once`,
    `a_failed_copy_is_acknowledged_exactly_once`, and the single-ack assertion in the
    `query_loop`-crossing tests `pgbench_legacy_copy_end_marker_lands_rows` and
    `copy_inside_a_transaction_over_the_wire_enters_copy_mode_and_lands_rows`.
- **`VACUUM` (flush + compact) / `ANALYZE` (accepted no-op)** — `VACUUM [FULL]
  [ANALYZE|ANALYSE]` answers `CommandComplete "VACUUM"` and `ANALYZE|ANALYSE`
  answers `"ANALYZE"`, so routine maintenance (e.g. `pgbench -i`) succeeds.
  `VACUUM` is **not** a no-op: in an LSM/SSTable store, flushing the memtables
  down and submitting compaction IS the vacuum, so it calls
  `StorageEngine::flush` for the named table (every table when none is named) and
  then `force_compact_all`. Three things it does not do, stated plainly: it does
  not **wait** for compaction (`force_compact_all` submits and returns, so the
  tag means "flushed and submitted", not "space reclaimed"); it does not promise
  reclamation, which depends on the purge policy gated by
  `compaction_purge_enabled()`; and because that engine entry point is
  all-tables, a named `VACUUM t` flushes only `t` but submits compaction
  cluster-wide. `ANALYZE` really is a no-op — no statistics are collected.
- **TCP server** — `serve` / `QueryContext`: one spawned task per connection over
  a tokio `TcpListener`, sharing the auth store and the storage+schema context.

## PostgreSQL MVCC resource bounds

These startup environment variables can be changed without recompiling. Invalid
values log an error and the process uses the complete defaults:

| Environment variable | Default | Bound |
|---|---:|---|
| `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES` | `8388608` | Resident buffer a transaction's write-set may hold before it SPILLS (a streaming buffer size, never a cap) |
| `FERROSA_POSTGRES_SCAN_BUFFER_ROWS` | `64` | In-flight rows between storage and the SQL executor |
| `FERROSA_POSTGRES_MVCC_MAX_SNAPSHOT_AGE_MS` | `600000` | Original transaction maximum age; actively releases idle ownership/wakes lock waits; expiry returns `40001` |
| `FERROSA_POSTGRES_MVCC_SNAPSHOT_REAPER_INTERVAL_MS` | `1000` | Background snapshot expiry interval |
| `FERROSA_POSTGRES_MAX_SUSPENDED_PORTALS_PER_CONNECTION` | `64` | Concurrent SUSPENDED portals one connection may hold — a concurrency bound, not a data cap (see the census) |
| `FERROSA_POSTGRES_MAX_SUSPENDED_PORTALS` | `2048` | Concurrent suspended portals per node — a concurrency bound, not a data cap (see the census) |
| `FERROSA_POSTGRES_SUSPENDED_PORTAL_IDLE_TIMEOUT_MS` | `600000` | Idle timeout after which a suspended portal is closed (`57014`) |

`FERROSA_POSTGRES_MAX_TXN_WRITES` is **GONE**: it bounded nothing (the write-set
spills) and its constant, config field and accessor were removed. Neither it nor
the consensus-side `FERROSA_ACCORD_CONFLICT_INDEX_CAPACITY` is read anywhere any
more — the conflict index grows rather than refusing (see `ferrosa-cluster` CL-49).

MVCC publishes persistent `imbl` HAMT roots through `arc-swap`. Active snapshots
own structurally shared roots and immutable `Arc` row payloads. Dropping the last
lease or expiring a snapshot removes its registry root; neither path sweeps
unrelated row histories. Local commits reserve changed keys and their point/scan
read scopes before storage apply, publish before-images before any physical
change, and invoke storage exactly once outside metadata CAS retries. Disjoint
writers and snapshot reads can progress while another storage apply pauses.
Overlapping reservations or stale reads fail with `40001` before storage effects.



Cursor resolution and the first bounded row fetch run in one blocking job.
A one-shot column publication preserves early metadata without requeueing the
cursor. The stream owns cancellation before awaiting that publication, so a
dropped opening future stops its producer. Queue-order and cancellation
regressions exercise the production opening path with one blocking worker.

Owned decoded storage rows move text, ASCII, blob, numeric and validated JSON
payloads into SQL values. The borrowed conversion API remains available for
callers retaining their input. Production-path identity/capacity tests require
text/blob allocations to survive the conversion unchanged; scalar/error results
match the borrowed conversion. This removes one intermediate payload copy and
does not change cluster reads, snapshot selection or wire encoding.

Fresh local inserts represent their pre-insert absence once in the current head.
An older snapshot missing that key resolves this shared absence without copying
an entry into every reader root. First-touch rows that already exist physically
still publish their before-image to active roots before storage apply; later
updates preserve the original absence fact and each snapshot's existing image.
The allocation regression compares 128/256-key commits with 1 versus 16 held
readers, and a paused-apply test checks both absent and pre-existing rows.
Storage/WAL work itself may block. Cluster prepare publishes timestamped images;
apply retains each key's latest applied image and future prepares, while active
roots retain their historical images. Applied-transaction replay is idempotent. A new cluster snapshot requesting
history older than a retained head fails with `40001` instead of falling through
to current physical storage.

Streaming providers resolve the live snapshot root after each physical read,
restore deleted rows once, and keep staged own writes ahead of snapshot images.
Restoration enumerates shared key-only roots and resolves each payload through
the live registry, so a held iterator cannot pin an expired historical table.
They retain an emitted-key set of O(scanned keys) for late-delete reconciliation,
in addition to the bounded row channel; they do not retain the scanned rows.
Cancellation drops the producer's keys and lease. Expiry is checked during the
scan and returns `40001`. Current heads, active roots, outstanding prepares and
the applied-transaction identity set remain resident; this is no total MVCC
memory cap or durable version store.

### Cap census (no-hard-bounds rule)

Every remaining bound in this crate, with a verdict. The rule: a bound on the SIZE
of DATA the engine accepts or returns that REFUSES or TRUNCATES is forbidden; the
replacement is a spilling, streaming path whose resident buffer is a tunable that
never refuses. Bounds that cannot affect data completeness (concurrency,
backpressure, timeouts) are kept.

| Bound | Kind | Refuse / drop / block? | Verdict | Evidence |
|---|---|---|---|---|
| `FERROSA_POSTGRES_MAX_TXN_WRITES` (const, `MvccConfig` field, `max_txn_writes()`, `with_max_txn_writes()`) | write-count cap | Bounded nothing: the write-set SPILLS; only a `tracing` field read it | **REMOVED** (vestige) | `mvcc.rs`; `server.rs` log field; `mvcc::tests::a_retired_write_cap_setting_cannot_reset_the_other_mvcc_settings` (RED first: a bad value for the dead knob reset the live `scan_buffer_rows` to its default) |
| `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES` | streaming buffer size | Neither — SPILLS past the buffer | **LEGITIMATE** (a buffer, tunable) | `ferrosa-storage::write_set_stage`; `txn_write_set.rs` |
| `FERROSA_POSTGRES_SCAN_BUFFER_ROWS` | scan buffer size | Blocks (backpressure) | **LEGITIMATE** | `storage_provider.rs`; bounded channel |
| `portal_limits::{per_connection: 64, per_node: 2048}` | concurrent suspended portals | REFUSES the (limit+1)th NEW suspension with `53000`; NEVER evicts a live portal | **LEGITIMATE** (concurrency bound + retryable backpressure) | `portal_limits.rs::admit`; `tests/pg_suspended_portal_limits.rs` — the refused portal holds nothing, and a resume of an already-suspended portal is not re-admitted |
| `suspended_portal_idle_timeout` | timeout | Closes an idle portal (`57014`) | **LEGITIMATE** (timeout) | `portal_limits.rs`; `extended.rs::expire_idle` |
| `RESULT_BATCH_ROWS` (16) + `RESULT_CHANNEL_BATCHES` (2) | fixed chunk + channel capacity | Blocks (channel backpressure) | **LEGITIMATE** (chunk size / backpressure) | `result_stream.rs` |
| `codec::MAX_MESSAGE_LEN` (256 MiB) | wire FRAME bound (incoming) | REFUSES an over-long frame LOUDLY (`MessageTooLarge`) — never truncates | **LEGITIMATE** (fixed frame chunk / untrusted-length pre-alloc guard) | `codec.rs` `read_startup`/`read_frontend`; `tests/pg_codec_proptest.rs`; see the honest limitation below |
| `jsonb_wire::TEXT_OUTPUT_BUDGET` (1 GiB) | print amplification bound | REFUSES (`54000`), never truncates | **LEGITIMATE** (pathological-amplification guard; a stored cell is capped far below by the write limits) | `jsonb_wire.rs` |
| `row_change_codec::TRAVERSAL_LIMIT_WORDS` (64 MiB) | decode traversal guard | Fails loud on over-limit | **LEGITIMATE** (untrusted-payload decode guard) | `row_change_codec.rs` |

Adjacent crates, adjudicated the same way (not changed here — see the notes):

| Bound | Kind | Refuse / drop / block? | Verdict | Evidence |
|---|---|---|---|---|
| `ferrosa-net::max_frame_body_size` (256 MiB) | internode wire FRAME bound | REFUSES (`FrameTooLarge`), never truncates | **LEGITIMATE** (fixed frame chunk / untrusted-length pre-alloc guard) | `ferrosa-net/src/codec.rs` |
| `FERROSA_CQL_TRANSACTION_MAX_OPEN` (10 000) | open-transaction count | REFUSES a `BEGIN` at capacity with a retryable `Overloaded`; in-flight txns untouched | **LEGITIMATE** (concurrency count + backpressure; no write-set is dropped) | `ferrosa-cql/src/txn_registry.rs::begin` |
| `FERROSA_CQL_TRANSACTION_MAX_STATEMENTS` (10 000) | staged statements in one txn | REFUSES **and POISONS** the txn | **ILLEGITIMATE — removal REFUSED, evidence** | `ferrosa-cql/src/session.rs::stage`/`stage_read` refuse+poison; the buffer is a resident `Vec<TransactionWrite>` with NO spill path and `TransactionCommitter::commit_with_reads` consumes the whole `Vec`, so removing the cap unbounds BOTH the staging and the commit peak (OOM). Blocked on a spilling CQL write-set + a streaming committer. |
| `FERROSA_CQL_MAX_BATCH_STATEMENTS` (500) | statements in one BATCH | REFUSES the whole batch (`CqlError::Invalid`) | **ILLEGITIMATE — removal REFUSED, evidence** | `ferrosa-cql/src/router.rs::route_batch` refuses `> max`; `route_logged_batch` builds a resident `Vec<Mutation>` sized by the statement count and calls `write_batch(Vec<..>)`, so removing the cap lets ONE request build an unbounded resident `Vec`. Blocked on a streaming atomic batch apply. |

Two deliberate remaining materializations (named, NOT claimed fixed): the MVCC
history `Vec<RowChange>` in `prepare_row_changes_from_source`, and the cluster branch's
`prepare_accord_writes` Accord-apply payload. Bounding either needs an on-disk
version store / a streaming Accord apply. See `specs/roadmap.md` and
`ferrosa-storage` FMEA ST-WS-02.

**Honest limitation on `MAX_MESSAGE_LEN` (kept, not removed).** It bounds the
`i32` length field of ONE inbound frame, before any allocation, and fails loud. A
single `Bind` parameter or `COPY` frame larger than 256 MiB is refused; a bulk
`COPY` is unaffected because drivers chunk `d` frames well under the bound. It is
kept because removing it converts a loud, recoverable protocol error into an
unbounded allocation from an attacker- or peer-controlled length (the OOM the rule
exists to prevent) — a wire frame cannot "spill".

The scan buffer is a storage-side backpressure bound. The result side is
bounded too: rows reach the client in batches of `RESULT_BATCH_ROWS` (16) through
a channel of `RESULT_CHANNEL_BATCHES` (2), with backpressure from the socket. See
the public [`PROFILE.md`](../PROFILE.md) for tuning guidance and caveats.

## Data flow

**Read (`SELECT`):** `Q`/`Execute` → `ferrosa_sql::parse_statement` →
`load_catalog` opens each referenced table as a streamed storage provider. The
provider scans the **cluster** when this deployment has one: it opens
`WritePath::range_read_stream_all_with` at the level
`cluster_read::read_consistency()` resolves — `FERROSA_PG_READ_CONSISTENCY`,
defaulting to [`DEFAULT_READ_CONSISTENCY`] (`QUORUM`) — through the `ClusterRead`
seam the binary wires to the live
`WritePath`, so a `SELECT` fans out across the ring exactly as a CQL `SELECT`
does. A standalone node (or an in-process unit test) keeps the local
`StorageEngine::range_iter` path, which IS complete there. A cluster read that
cannot be served at the requested consistency level is a **loud failure**
(`ScanFailure` → `58000`), never a downgrade to a local-only scan: an
under-return that looks like a small table is the defect this removes. A
snapshot's sparse MVCC row overlay replaces current versions and restores
deleted historical rows as the scan passes. The provider uses a bounded channel
and decodes one storage partition at a time. `ferrosa_sql::execute_streaming`
runs **on a blocking thread** and pushes its output through a bounded channel of
row batches (`result_stream`); the async side encodes each batch to `DataRow`s
and writes it to the socket, so nothing gathers the result:
`RowDescription` + `DataRow`s streamed + `CommandComplete "SELECT n"`.

**Extended protocol.** `Execute` honours `max_rows`: the portal returns that many
rows, answers `PortalSuspended`, and keeps its running query, so the next
`Execute` continues from the next row (no gap, no duplicate). `Close`, a rebind
of the portal name, `Sync` outside a transaction block, or a disconnect drops the
query, which stops the executor. **Simple protocol** streams the same way.

**Errors mid-stream.** A failure after rows were sent (an unencodable value, a
spill error, a storage error during the scan) is reported as an `ErrorResponse`
after the rows already written — as PostgreSQL does — never as a
`CommandComplete` and never as a silently short result (FMEA PG-Tf348ba0b).

The executor (`ferrosa_sql::open_cursor`, then `RowCursor::next_row`) is
synchronous and CPU-bound (scan, filter, sort, hash-aggregate, hash-join). It
must never run inline on the async handlers: doing so pins an async worker for
the whole query and starves connection keepalives — the failure mode PR #131
fixed on the CQL path. Both call sites (simple and extended) start it through
`result_stream::open_stream`, and
`result_stream::tests::executor_does_not_run_on_the_async_worker` fails if that
regresses (forge t_d3b2dec1).

**A waiting query holds no thread.** The query is an owned `RowCursor`, pulled
on a blocking thread one fetch (16 rows) at a time; the next fetch starts as
soon as a batch arrives. A fetch waits only on the executor's inputs, never on
the client, so a suspended portal or a client that stopped reading its socket
holds no blocking thread. Below it, the storage range scan pauses after a
10 ms grace and gives back its pool slot and thread too, keeping its exact
position (ferrosa-storage ST-82). Before this, each suspended portal parked
two blocking threads, and about `cores` idle clients exhausted the listener
runtime's bounded blocking pool (`tests/pg_suspended_portals_hold_no_thread.rs`:
16 portals beside a 4-thread pool, every thread free, another session's
SELECT completes; `tests/pg_stalled_reader_holds_no_thread.rs`: the same for
8 clients that stopped reading their sockets).

**Limits on suspended portals** (`portal_limits.rs`, FMEA PG-14/PG-15). A
suspended portal still holds its query (a few batches of rows, the storage
scan's open SSTable readers, spilled sort runs), so how many may wait, and for
how long, is bounded:

| `[postgres]` TOML | Environment | Default |
|---|---|---|
| `max_suspended_portals_per_connection` | `FERROSA_POSTGRES_MAX_SUSPENDED_PORTALS_PER_CONNECTION` | 64 |
| `max_suspended_portals` | `FERROSA_POSTGRES_MAX_SUSPENDED_PORTALS` | 2048 |
| `suspended_portal_idle_timeout_ms` | `FERROSA_POSTGRES_SUSPENDED_PORTAL_IDLE_TIMEOUT_MS` | 600000 |

TOML wins over the environment; a malformed value is logged at ERROR and the
defaults apply. A fresh portal executed with `max_rows` (the only kind that
can suspend) takes its place under both limits before it runs; past either
it is refused with SQLSTATE `53000` before any `DataRow`, as PostgreSQL
refuses a resource limit before output. **Write backpressure uses the same
class** (FMEA PG-BP-01): a write refused because the server cannot accept at
the producer's pace answers `53000 insufficient_resources`, not `58000`.
The class is the contract, not the message — class 58 is a system fault that
drivers and poolers treat as terminal and do not retry, so a producer handed
it is never told to slow down. `write_error_response` decides with the shared
`ferrosa_common::Error::is_backpressure()`, so this front end and CQL cannot
drift on what counts as backpressure; a genuine fault still answers `58000`.
This covers the direct write, the MVCC autocommit path and the explicit
`BEGIN..COMMIT` outcome. An Accord distributed commit cannot yet report an
overload at all (t_93dd5e99). A portal that completes without
suspending gives its place back. At the limit, such an `Execute` is refused
even if its result would have fit in `max_rows`. A portal left untouched past the idle timeout is closed
by its connection (which wakes for it even when the client sends nothing);
a later `Execute` on it answers `57014` naming the timeout, never a silent
restart. `Close`, a rebind, `Sync` outside a block, the end of a transaction
(PostgreSQL destroys a transaction's portals) and disconnect release a portal
at once. A portal run to its end answers a further `Execute` with no rows
(`SELECT 0`), as PostgreSQL does, instead of re-running its query. Metrics:
`ferrosa_pg_suspended_portals` (gauge), `ferrosa_pg_suspended_portal_refusals_total`,
`ferrosa_pg_suspended_portal_expiries_total`; refusals WARN when they start
and INFO when admission resumes.

**What a suspended portal sees of concurrent writes.** Rows changed by
PostgreSQL transactions follow the portal's MVCC snapshot (the overlay in
`storage_provider`). Rows written outside PostgreSQL (CQL, or the storage
engine directly) are read as the storage scan reaches them: a storage range
scan is not a snapshot, so a row written ahead of the scan's position may or
may not appear, suspended or not. Every row that existed when the portal
started and was not deleted appears exactly once, in storage (token) order
(`tests/pg_portal_resume.rs`).

**DDL (`CREATE TABLE [IF NOT EXISTS]`, T-132a).** Simple protocol only. The
statement is planned into a `TableMetadata` (`ddl.rs`) and applied through the
same `ferrosa_cluster::ddl_path::DdlPath` the CQL router uses, via `ClusterDdl`
(direct when standalone, coordinator in pair mode, Raft-replicated in a
cluster). A DDL that arrives while the node is still forming its cluster waits
for the replicated path (bounded, `ddl_path::load_settled`) instead of being
refused (ferrosa-cluster CL-88). Keys: one primary-key column is the partition key; a composite key is
the first column as partition key and the rest as ascending clustering columns.
Types go through `pg_types::cql_type_for_pg_name`; an unmapped type is `42704`
naming it; `json`/`jsonb` create a CQL `jsonb` column (T-161a, D11).
`varchar(n)` and `numeric(p,s)` store as unbounded `text`/`decimal`: the length
and precision are not enforced. `char(n)` / `character(n)` is different and IS
enforced (t_32ad6b5f): it parses to its own `PgType::Char`, the declared width is
recorded on `ColumnMetadata::char_width`, and a value is blank-padded to that width
on write AND on read, so `'ab'` and `'ab  '` are one value — comparing a `char(4)`
column with `'ab'` matches the stored `'ab  '`, as PostgreSQL's `bpchareq` does. A
value longer than `n` is `22001`, never silently truncated. Bare `char` is
`char(1)`. The field is `Option` and `#[serde(default)]`, so a schema persisted
before it existed loads unchanged with no width, and no migration is needed. An existing table is `42P07`, or a success
under `IF NOT EXISTS` with no NOTICE (there is no `NoticeResponse`). A missing
keyspace is `3F000`; DDL in a transaction block is `25001`; a context without a
`ddl` executor refuses `0A000`. Unsupported clauses keep their `0A000` names.
A trailing `CREATE TABLE ... WITH (key = value, ...)` storage-parameter clause is
parsed: the accepted hints (`fillfactor`, `autovacuum_enabled`) are recorded on the
AST but not applied — ferrosa has no heap pages or autovacuum to configure — and any
other option name is `0A000` naming it. pgbench's `with (fillfactor=100)` is the case
this exists for.
`CREATE TABLE` requires `CREATE` on the target keyspace, checked at dispatch
in `authz::statement_permissions` before the executor reads the schema (42501). `DROP`/`ALTER` are T-132b; extended-protocol `Parse` of DDL is refused.

**`TRUNCATE` (replicated table tombstone) and `VACUUM` (flush + compact) / `ANALYZE` (no-op).**
`TRUNCATE [TABLE] t [, …]` executes in `query::execute_truncate`: each named table
(resolved in the default schema) is truncated by writing ONE **table-level tombstone**
through the same `apply_or_buffer` write seam every DML uses — a normal replicated
write, never the local `StorageEngine::truncate`, which would empty one replica and
leave the cluster disagreeing about the table. In autocommit `Statement::Truncate` is
in the "data statement" set, so it enters the implicit transaction and, in cluster
mode, commits through the cluster committer (where the tombstone is fanned out to
every serving node at `ConsistencyLevel::All`, failing loud on any missing ack).
Inside an explicit transaction it buffers and applies on `COMMIT` — the old `25001`
refusal is gone — and `ROLLBACK` discards it. Missing table → `42P01`.
`VACUUM [FULL] [ANALYZE|ANALYSE]` flushes the named table (all tables when none
is named) and submits compaction, then answers `CommandComplete "VACUUM"`;
`ANALYZE|ANALYSE` is answered `"ANALYZE"` and collects nothing. Unlike DDL they
are also accepted inside a transaction block — neither is rolled back.

**Write (`INSERT`/`UPDATE`/`DELETE`):** parse → resolve each value to a
`CqlValue` by the column's CQL type (`value_to_cql`) → `build_decorated_key` +
`build_row`/`build_delete_row` (the SAME `ferrosa-row-bridge` encoder CQL uses) →
build a `Mutation`. An `INSERT` of N rows builds and validates EVERY row first, then
applies the whole set as ONE atomic batch via `apply_batch_or_buffer`: **autocommit** →
apply and publish MVCC row versions (one `write_atomic_batch` / one MVCC commit);
**in a transaction** → buffer the rows as PostgreSQL-owned `PgWrite`s, later
atomically applied by the PostgreSQL MVCC commit path. A failure on any row leaves
nothing behind (all rows or none). With a cluster committer,
the PG-owned mutation batch and snapshot are submitted through Accord after
local MVCC validation. Accord validates the cluster snapshot against the
PostgreSQL commit marker and atomically applies the batch. The marker is
conservative across tables, so unrelated PostgreSQL writes can cause `40001`.
CQL transaction writes retain their existing Accord contract.

See [specs/data-flow.md](specs/data-flow.md) for the sequence diagrams.

## Public API (key entry points)

| Area | Items |
|------|-------|
| Server | `server::serve`, `server::QueryContext`, `server::PgTls`, `server::handle_connection` |
| Connection | `connection::Connection`, `ConnError`, `TlsPolicy` |
| Auth | `handshake::Handshake`, `VerifierStore` (verifier + limiter hooks), `store::SchemaVerifierStore`, `scram::{ScramVerifier, ScramServerFirst, server_first, verify_client_final}` |
| Simple query | `query::execute_query` |
| Extended query | `extended::Session` (`on_parse`/`on_bind`/`on_close`/`on_sync`), `query::decode_param_checked` (fails loud: `22P02` text parse, `22P03` binary, `42704` unmapped OID)/`encode_value` |
| Storage glue | `storage_provider::load_table`, `cql_to_value`, `LoadError` |
| Catalog | `catalog::{pg_namespace, pg_class, pg_attribute, pg_type, pg_index, pg_constraint, catalog_tables}` (`pg_attribute`/`pg_type`/`catalog_tables` are fallible: `PgTypeError`) |
| Synthetic key | `synthetic_key::next_synthetic_key` — the per-row v1 TimeUUID for the `_sys_ck_` key of a PK-less table |
| DDL | `ddl::DdlExecutor` (`create_table`/`drop_table`/`alter_table`/`create_index`), `ddl::execute_alter_table` — `ALTER TABLE ... ADD PRIMARY KEY` / `ADD FOREIGN KEY` / `ADD COLUMN` / `DROP COLUMN`; every other ALTER form is refused by name |
| Truncate (replicated) | `query::execute_truncate` — `TRUNCATE` as ONE reserved-partition **table tombstone** through the same write seam as DML; never a node-local truncate |
| Declared key | `pg_key::{of, recorded, encode, PRIMARY_KEY_EXTENSION}` — the *PostgreSQL* primary key, which is not the storage key |
| Foreign keys | `pg_fk::{ForeignKey, recorded, encode, decode, check_child_row, check_parent_row}` — enforced FK constraints, recorded as `pg.foreign_key.<name>` extensions and checked as index lookups |
| Type map | `pg_types::{pg_type_of, pg_type_of_column, for_column_type, cql_type_for_pg_name, PgType, PgTypeError}` — the one `CqlType` ↔ Postgres type map (OID, typname, typlen, engine `ColumnType`, binary support); catalog, storage provider, RowDescription and parameter inference all read it |
| Codec / messages | `codec::{read_startup, read_frontend, MAX_MESSAGE_LEN}`, `messages::{FrontendMessage, BackendMessage, TransactionStatus, …}` |

## Dependencies

Persistent MVCC metadata uses `imbl = 7.0.2` (MPL-2.0) for structurally shared
HAMTs/ordered maps and `arc-swap` for atomic root publication.

**Calls** (ferrosa crates this depends on):

- **`ferrosa-common`** — `CqlValue`, `CqlType`, `DecoratedKey`, `PartitionKey`,
  `CellValue` (the shared value/key model).
- **`ferrosa-row-bridge`** — the canonical row codec and partition→row
  decomposition (`build_decorated_key`, `build_row`, `build_delete_row`,
  `partition_to_rows_with_storage_mapping`, `parse_cql_type_in_keyspace`). D10:
  the SAME code `ferrosa-cql` uses, so there is no row-ordering divergence and no
  dependency on `ferrosa-cql`.
- **`ferrosa-schema`** — keyspace/table metadata, column kinds, the role store
  (`scram_credential`) the verifier reads, the shared login limiter
  (`check_login_rate_limit` / `record_login_failure` / `complete_login`) and
  `check_permission`.
- **`ferrosa-cluster`** — `ddl_path::DdlPath` (the DDL path `ClusterDdl` adapts)
  and `write_path::WritePath` (the replicated write path the cluster committer
  replicates a `TRUNCATE` table tombstone over, at `ConsistencyLevel::All` to every
  serving node; and the **read** path `ClusterRangeRead` opens at
  `ConsistencyLevel::Quorum` so a `SELECT` reads the ring, not only local
  storage), so PG DDL, `TRUNCATE` and `SELECT` reach the cluster through the
  SAME paths CQL uses.
- **`ferrosa-net`** — `tls::optional_server_config`, the shared TLS acceptor
  builder and crypto provider.
- **`ferrosa-sql`** — the bespoke relational engine: `parse_statement`,
  `execute`, `describe`, `infer_param_types`, `MapCatalog`, `Value`/`Column`.
- **`ferrosa-sstable`** — names the `Partition` type `range_iter` streams.
- **`ferrosa-storage`** — `StorageEngine` (`range_iter`, `write_atomic_batch`),
  `Mutation`, `TableId`.

**Notably does NOT depend on `ferrosa-cql`** (decision D10).

**Called by**:

- **`ferrosa`** — the main binary mounts the Postgres listener.

## Tests

284 in-crate unit tests (codec/messages/scram/handshake/connection/extended/
query/storage_provider/catalog/store + `mvcc`/transaction tests, `ddl`, `authz`)
run with no infrastructure, plus integration tests. The `TRUNCATE`/`VACUUM`
coverage is in `server` tests — `TRUNCATE` writes a table tombstone rather than a
local truncate, an autocommit `TRUNCATE` on a cluster reaches the committer instead
of local storage, and inside a transaction it buffers then applies on `COMMIT` or
is discarded by `ROLLBACK`; `VACUUM`/`ANALYZE` answer the expected tag — and in
`authz` (per-table `MODIFY` for `TRUNCATE`):

- `tests/m1_join_live.rs` (15) — full stack over a real `tokio-postgres` driver
  in-process: SCRAM → JOIN, parameterized extended query, GROUP BY/ORDER
  BY/LIMIT, error-recovery-after-`Sync`, AND the parameterized DML path
  (`INSERT`/`UPDATE`/`DELETE` via `$N`, `INSERT … RETURNING id`/`*`,
  `UPDATE`/`DELETE … RETURNING` fail-loud, and extended-protocol DML inside a
  transaction: BEGIN/INSERT RETURNING/ROLLBACK discards and BEGIN/INSERT/COMMIT
  uses the PostgreSQL MVCC manager). Local temp engine, no Docker.
- `tests/scram_live.rs` (3) — real-driver SCRAM + `SELECT 1`, extended
  expression select, wrong-password rejection. In-process loopback.
- `tests/security_live.rs` (7) — against the schema-backed role store: `42501`
  for a role without `SELECT` (simple + extended) / without `MODIFY` / `RETURNING`
  without `SELECT`; repeated bad passwords lock the user out of PostgreSQL AND
  CQL; TLS handshake succeeds and plaintext is refused when required.
- `tests/differential_oracle.rs` (3, `#[cfg(feature = "live-infra-tests")]`) —
  runs a fixed corpus + DML against BOTH real PostgreSQL 16 (container) and
  ferrosa over the same data and asserts agreement. Gated; panics with setup
  instructions if `FERROSA_TEST_CONTAINERS=1` is unset (never a silent skip).
  Also holds the jsonb differential (T-301): `differential_oracle_jsonb_corpus_agrees`
  (80 documents x literal / text `$1` / binary `$1`, read back in text and binary
  format, byte for byte against `SELECT doc::text` on postgres:16),
  `differential_oracle_jsonb_bad_binary_version_agrees` and
  `differential_oracle_jsonb_plain_select_equals_cast_on_postgres`.
- `tests/jsonb_slice.rs` (4) — the same corpus (`tests/common/jsonb_corpus.rs`)
  through the in-process server with `tokio-postgres`, no infrastructure, against
  PostgreSQL 16's recorded output.

```bash
cargo test -p ferrosa-postgres                       # unit + in-process integration
FERROSA_TEST_CONTAINERS=1 cargo test -p ferrosa-postgres \
  --features live-infra-tests --test differential_oracle -- --nocapture
```

## Specs

- [Architecture overview](specs/overview.md) — module map, invariants, data flow
- [FMEA / known issues](specs/fmea.md) — supported-vs-not surface + RPN-ranked gaps
- [Roadmap](specs/roadmap.md) — Now / Next / Later
- [Data flow](specs/data-flow.md) — SELECT + INSERT sequence diagrams

Public marketing page: `docs/database/postgres.html` (ferrosadb.com).

## jsonb (T-150, T-160, T-161a)

`CqlType::Jsonb` maps to the engine `ColumnType::Jsonb` (OID 3802; `json` 114, `jsonpath` 4072 and `text[]` 1009 have `ALL_PG_TYPES` entries, all `binary: false`). `storage_provider::cql_to_value` and `query::value_to_cql` move the validated cell across unchanged as `Value::Jsonb` (T-160). The wire codec is T-161a: `query::encode_value` refuses jsonb, jsonpath and `text[]` values in both formats, and binding anything but a jsonb value to a jsonb column is `0A000`.

`CqlType::Jsonb` has a named arm in `pg_types::column_type_of` that advertises `text`; reading or writing a jsonb value is refused (`0A000` on write, a conversion error on read) until T-160 adds the SQL value and T-161a the wire codec (T-150).

### jsonb in a PRIMARY KEY (T-154a)

`CREATE TABLE t (doc jsonb PRIMARY KEY)` (or jsonb in a composite key) is
refused with `42P16` naming the column. Postgres accepts it; ferrosa keeps
jsonb out of key bytes (D3). The schema registry's own check runs again before
the change is handed to the DDL path.

`CqlType::Jsonb` maps to the engine `ColumnType::Jsonb` (OID 3802, typlen -1, `binary: true`; `json` 114, `jsonpath` 4072 and `text[]` 1009 have `ALL_PG_TYPES` entries, all `binary: false`). `storage_provider::cql_to_value` and `query::value_to_cql` move the validated cell across unchanged as `Value::Jsonb` (T-160). The wire codec is `jsonb_wire` (T-161a): text format is the PostgreSQL 16 jsonb text (`TextStyle::PgText`, D26; `{"aa":2,"b":1}` prints `{"b": 1, "aa": 2}`, scale kept); binary format is `0x01` then that text (`jsonb_send`). `render_value` never returns NULL for a jsonb value: a corrupt cell is `XX001`, an over-budget print `54000`, and jsonpath/`text[]` are `0A000` (T-161b). Input is parsed with `ferrosa_jsonb::parse_text_observed` under `QueryContext::jsonb_limits` (resolved from `[jsonb]` in `ferrosa/src/main.rs`, no default): a parameter declared 3802 or 114 (or bound to a jsonb column after `Describe`) is parsed in `decode_param_checked`; an untyped string literal or a text-declared parameter bound to a jsonb column is parsed in `value_to_cql`. SQLSTATEs: `22P02` invalid JSON (byte offset, input never echoed), `22P05` a `\u0000` escape (a PG text value cannot hold NUL; `NulPolicy::Reject`), `XX000` unknown binary version byte and `08P01` no version byte (both what PostgreSQL 16 answers), `22030` duplicate key under the strict policy, `54000` over a limit, `XX001` corrupt stored cell. Duplicate keys resolve last-wins and are logged as a `jsonb_duplicate_keys_dropped` edge line (D6b). DDL: `jsonb` and `json` create a CQL `jsonb` column (`json` is stored as jsonb, D11) on every deployment mode — there is no capability gate (the former off-standalone refusal, T-300/D24/D32, was REMOVED, not disabled; jsonb is a first-class data type). The one surviving jsonb DDL constraint is placement (T-154a, D3): jsonb is still refused in a key column. An unspecified-OID binary-format parameter is decoded as text: clients get 3802 from `Describe`, and a raw Bind without one fails 22P02 rather than writing.

### Slice acceptance evidence (T-301)

Acceptance for the PG-first slice (D24): `CREATE TABLE ... jsonb` through PG DDL;
`INSERT` by literal, text `$1` and binary `$1`; `SELECT` in text and binary
format. `tests/jsonb_slice.rs` runs without infrastructure. The differential
oracle sends the identical statements to a postgres:16 container and to ferrosa
and compares byte for byte (`SELECT doc::text` there, `SELECT doc` here) with no
tolerance. Live run (podman, `FERROSA_TEST_CONTAINERS=1`): 80 corpus cases x 3
paths = 240 runs, 0 differences, 0 stale expectations. The oracle found two
differences, both fixed: a `\u0000` escape was accepted (Postgres: `22P05`), and
a bad binary version byte answered `22P03` (Postgres: `XX000`; `08P01` for an
empty value). There are no named divergences: `NAMED_DIVERGENCES` in the oracle is
empty and fails if an entry stops differing.

### Transactional DDL (`ddl_txn`, Lean `Ferrosa.Sql.Ddl`)

Ecto runs every migration inside `BEGIN … COMMIT`, so DDL inside a transaction block is
**buffered** and replayed at `COMMIT` rather than refused (`25001` is gone). The same
holds for an extended-protocol pipeline's implicit transaction: its DDL applies at `Sync`.

- **Visible inside the block.** Each DDL statement plans against the block's *view*: the
  committed schema with the statements buffered so far applied (`DdlBatch::view`). So
  `CREATE TABLE t …` followed by `ALTER TABLE t ADD COLUMN …` or `CREATE TABLE IF NOT
  EXISTS t` works, and a second `CREATE TABLE t` is `42P07`. A statement the view refuses
  is never buffered and aborts the block like any failed statement.
- **Nothing before COMMIT.** The committed schema does not change until `COMMIT`.
  `ROLLBACK` (and `COMMIT` of an aborted block) discards the batch with the rest of the
  transaction.
- **DML sees the committed schema.** Row statements inside the block run against the
  committed schema, so an `INSERT` into a table created earlier in the same block is
  `42P01`. (Ecto's migrations only write `schema_migrations`, which already exists.)
- **COMMIT = preflight, then replay.** The batch is first re-applied in memory to the
  schema as it is now (`ddl_txn::preflight`). If a concurrent session changed it so a
  buffered step no longer applies (the table now exists, the altered table was dropped and
  re-created), `COMMIT` fails with `40001` and **no** schema change is applied. Then the
  steps are replayed in order through `DdlPath`, one replicated schema change each.
- **Failure semantics (not atomic across steps).** Each step is an independent Raft entry,
  so the replay is atomic only when every step succeeds. If step *k* of *n* fails at replay
  (the schema-change path became unavailable, or a concurrent change landed between the
  preflight and that step), steps 1…*k*-1 **stay applied** — compensating them would be a
  second non-atomic sequence that could drop a table another session already writes into.
  The client gets `58000` naming the applied steps, the failed step and its cause, and the
  steps never run ("COMMIT applied 2 of 5 schema changes and then failed; the applied ones
  are NOT rolled back …"); the same is logged at `error`. The block's row writes are then
  not committed. Proved shape: `failed_commit_reports_the_exact_prefix`,
  `third_of_five_fails_loudly`; tested by `ddl_txn::tests::third_of_five_reports_the_exact_prefix`.
- **DDL before rows.** DDL replays before the row writes (they may target a new table). If
  the row writes then fail to commit, the error message states that the schema changes
  were applied and are not rolled back.
- **Bound.** A block may buffer at most `MAX_BUFFERED_DDL` (4096) DDL statements.

Tests: `tests/pg_oban_ddl.rs` (`ddl_inside_a_transaction_is_buffered_until_commit`,
`rollback_discards_buffered_ddl`, `commit_refuses_a_batch_a_concurrent_change_invalidated`,
…).

### `LOCK TABLE` (`lock`)

`LOCK [TABLE] [ONLY] t [, …] [IN <mode> MODE]` — Ecto's migration lock — has real
semantics, never a no-op:

- Only inside a transaction block (`25P01` otherwise); a missing table is `42P01` and takes
  nothing; it needs `MODIFY` on each table; `NOWAIT` is refused (`0A000`).
- **Standalone node: a blocking lock.** The transaction takes local writer ownership of
  every stripe of the table (`mvcc::writer_ownership`), held until `COMMIT`/`ROLLBACK`.
  Another `LOCK` of the table, and any writer of it, waits; a cycle is `40P01`. Every mode
  is treated alike, which is **stronger** than PostgreSQL for the weak modes (`SHARE UPDATE
  EXCLUSIVE` admits plain `INSERT`s in PostgreSQL and blocks them here). Readers never wait.
- **Every node: the table joins the transaction's read set**, so a serializable
  transaction — every transaction block on a cluster, where blocks run on Accord (D11) —
  fails at `COMMIT` with `40001` if another transaction wrote the table after it began. On
  a cluster that is the whole lock: optimistic, not blocking; of two concurrent migrators
  the second to commit is refused. Writer ownership is node-local, so it is not taken there.

Tests: `tests/pg_oban_ddl.rs` (`migration_lock_serializes_two_migrators`,
`migration_lock_holds_off_writers_of_the_table`, …) and `tests/pg_lock_cluster.rs`.

### `COMMENT ON TABLE` and `pg_description` (`catalog_stream`)

`COMMENT ON TABLE t IS 'text' | NULL` sets the table's `pg.comment` extension through the
schema-change path (so it is transactional DDL and needs `ALTER`); `IS NULL` and `IS ''`
both remove it, as in PostgreSQL. Other object kinds (`COMMENT ON COLUMN` …) are `0A000`.
`pg_catalog.pg_description` projects one row per commented table (`objoid`, `classoid` =
1259, `objsubid` = 0, `description`) as a **streamed** catalog relation: the scan holds
the shared schema snapshot and builds each row on pull. Oban reads its migration version
with `obj_description(oid, 'pg_class')` over a `LEFT JOIN` (census statement 8); that form
needs the expression engine (W1) and is refused loudly until then
(`obj_description_awaits_the_expression_engine` pins the refusal). Catalog relations are
resolved only when qualified `pg_catalog.` today; unqualified resolution is W1's.

`pg_catalog.pg_range` exists with PostgreSQL's columns and **no rows** — correct, since
ferrosa has no range types — because Postgrex's type bootstrap `LEFT JOIN`s it.

### Enum types (`pg_enum`, Lean `Ferrosa.Sql.Enum`)

- `CREATE TYPE [schema.]name AS ENUM ('a', …)` and `ALTER TYPE … ADD VALUE [IF NOT EXISTS]
  'x'` (appended; `BEFORE`/`AFTER` and every other `CREATE`/`ALTER TYPE` form are `0A000`).
  A repeated label or an existing type is `42710`; a missing type `42704`; `ADD VALUE IF NOT
  EXISTS` of an existing label is a no-op (idempotent). Both are transactional DDL.
- **Storage of the definition.** A keyspace's enums live as `pg.enum.<name>` extensions on a
  hidden, row-less table `_sys_pg_types` in that keyspace, so creating a type and adding a
  value are ordinary replicated `CREATE TABLE`/`ALTER TABLE` schema changes (the schema layer
  has no replicated "alter type"). The table is hidden from the `pg_catalog` projections
  (`_sys_` is ferrosa's reserved prefix; a user `CREATE TABLE _sys_…` is `42939`); CQL sees it.
- **Columns.** A column typed by an enum (`"state" "public".oban_job_state`) is stored as
  `text`, marked `pg.enum_column.<col>`; every `INSERT`/`UPDATE` value is validated against
  the type's current labels and a non-label is `22P02` (both protocols). An unknown type name
  in a column is `42704`.
- **Catalog.** `pg_type` carries a row for each enum and its array type `_name`
  (`pg_enum::enum_type_rows` also holds the bootstrap facts — `typtype` `e`/`b`,
  `enum_send`/`array_send` …, `typelem` — for W1's `pg_type` columns), and
  `pg_attribute.atttypid` of an enum column is the enum's OID.
- **Divergences, stated.** On the wire (`RowDescription`/`ParameterDescription`) an enum
  column is described as `text` (25), not the enum OID; the values are exact, and carrying
  the enum OID needs an engine column type that holds a type OID (coordinate with W1).
  (`ADD VALUE` writes one extension key per added label, so concurrent adds of different
  labels both survive — Lean `concurrent_adds_both_survive`.)
- **Awaiting W1 (cast engine).** `'x'::schema.enum` and `'public'::regnamespace::oid` are
  refused by the parser today (`UnsupportedCast`); their semantics are implemented as
  `pg_enum::cast_text_to_enum` and `catalog::resolve_regnamespace` for W1's cast evaluation.

### `bigserial` (D15; `serial_id`, `pg_default`, Lean `Ferrosa.Sql.Serial`)

A `bigserial`/`serial8` column is a `bigint` (implicitly `NOT NULL`) marked
`pg.column_serial.<col>` = `bigserial`. Newly created standalone tables also
store a sequence UUID in `pg.bigserial_sequence.<col>`. Omitted IDs start at
one and use the durable counter described below, with an int8 ceiling.
Existing tables without that sequence and replicated tables retain D15.
Their omitted values come from `serial_id::next_id`. The id is
`millis << 22 | node << 12 | seq` (41/10/12 bits since 2025-01-01): unique across nodes
with distinct node tags, never repeated on one node (the sequence borrows the next
millisecond instead of waiting, and never goes back when the clock does), positive,
**not dense and not ordered across nodes**. The node tag is `FERROSA_PG_SERIAL_NODE_TAG`
(0–1023, the operator assigns distinct tags); unset, a random tag is used and a WARN says
cross-node uniqueness is then probabilistic. A standalone `serial` or `serial4` column instead
uses a per-column int4 counter. Its data directory file `pg-serial-<uuid>.json`
must be backed up alongside the schema. Omitted INSERT values reserve a durable
range before the write, so rollback or failure may leave gaps. Missing counters
fail closed. The allocator does not support pair or cluster operation.
`smallserial` is `0A000`; `CREATE SEQUENCE`, `nextval`, `setval`, `currval` and `lastval` are `0A000`
(through the general planner; a no-`FROM` `SELECT nextval(…)` still fails at parse in the
narrow scalar grammar, a W1 item). Column DEFAULTs are recorded as
`pg.column_default.<col>` (canonical SQL text) — the shared format of `pg_default`.

### Enforced `NOT NULL` (`pg_constraint`, Lean `Ferrosa.Sql.Constraint`)

A non-key column declared `NOT NULL` is recorded (`pg.not_null.<col>`) and enforced: an
`INSERT` that omits it or writes NULL, and an `UPDATE` that sets it to NULL, are refused
with `23502` and write nothing. (It used to be parsed and dropped; see `oban-compat.md`.)
Key columns are NOT NULL by construction.

### `ALTER TABLE` actions, `DEFAULT`s and enforced `CHECK`s (`ddl_alter`, `pg_constraint`)

- **DEFAULT.** A column `DEFAULT <expr>` (in `CREATE TABLE`, `ADD COLUMN`, `ALTER COLUMN …
  SET DEFAULT`) is parsed with the general scalar grammar (a malformed one is refused) and
  recorded as canonical SQL in `pg.column_default.<col>` for the INSERT path (W2 applies
  it). A string-literal default on an enum column must be a label (`22P02`), as PostgreSQL
  checks. `DROP DEFAULT` clears it.
- **Multi-action ALTER.** A statement's actions (`ADD COLUMN [IF NOT EXISTS]`, `DROP
  COLUMN`, `ALTER COLUMN … TYPE / SET|DROP DEFAULT / SET|DROP NOT NULL`, `ADD [CONSTRAINT n]
  CHECK (…) [NOT VALID]`, `DROP CONSTRAINT [IF EXISTS]`, `SET [UN]LOGGED`) are planned in
  order and applied as ONE schema change: all or nothing. `ADD PRIMARY KEY` / `ADD FOREIGN
  KEY` must stand alone.
- **Type changes.** `ALTER COLUMN c TYPE` to the column's current type is a no-op; any real
  change is `0A000` naming the column and its type (stored values would need rewriting).
- **Existing rows.** `SET NOT NULL` is refused (`23502`) if a row is NULL, and a validated
  `ADD CHECK` (`23514`) if a row violates it — checked with a streamed `SELECT 1 … WHERE …
  LIMIT 1` probe; `NOT VALID` skips that. `ADD COLUMN` with a `DEFAULT` or `NOT NULL` on a
  table that already has rows is `0A000`: PostgreSQL backfills, ferrosa does not. Inside a
  block, a table created earlier in it has no rows to check.
- **CHECK enforcement.** Every `INSERT`/`UPDATE` evaluates every CHECK on the complete new
  row (an UPDATE reads the current row first when the table has a CHECK); false is
  `23514`, NULL passes (Lean `Ferrosa.Sql.Constraint`). Evaluation compiles
  `SELECT (<check>) FROM <one-row relation>` and streams it through W1's engine
  (`ferrosa_sql::execute_streaming`). `pg_constraint::check_row` is the single entry point
  for a write path (enum labels, `NOT NULL`, CHECKs) on the complete, typed new row.
- **SET UNLOGGED** is recorded (`pg.unlogged`), not applied: the table stays durable, which
  is stronger than requested. `DROP CONSTRAINT` of a key or foreign key is `0A000`.
- An inline `CHECK` in `CREATE TABLE` (column or table level) becomes the same
  `pg.check.<name>` constraint `ADD CHECK` records, enforced on INSERT and UPDATE with
  `23514` (`ddl::inline_check_extensions`). Unnamed ones get PostgreSQL's names:
  `<table>_<col>_check` when the expression reads one column, else `<table>_check`,
  numbered when taken. An unknown column is `42703`, a duplicate name `42710`.
  Identifiers are not truncated to PostgreSQL's 63 bytes. `ADD COLUMN ... CHECK` is
  refused; add the column, then `ADD CHECK`. Tests: `inline_check_constraints_are_enforced`,
  `unnamed_table_checks_get_distinct_names` (`tests/pg_oban_ddl.rs`).

### `CREATE INDEX` / `DROP INDEX` (`pg_index`)

Ferrosa secondary indexes cover one column. A **single-column, non-partial, ascending
`btree`/`hash` index** is a real secondary index (built through `DdlPath`; on pair/cluster
index creation is still refused, the existing `t_9fba4678` readiness gap). A **composite,
partial (`WHERE`), `DESC` or `USING gin` index is accepted and recorded but builds nothing
and is never used for planning** — those queries scan. Each of these indexes is recorded as
`pg.index.<name>` (JSON) on its table; names are unique per schema (`42P07`), `IF NOT
EXISTS` is idempotent, `DROP INDEX [IF EXISTS]` removes the record and any physical index,
a key/foreign-key index cannot be dropped (`0A000`), a missing one is `42704`. `UNIQUE`,
expression keys, `CONCURRENTLY` and other methods are `0A000`. Recorded indexes are not
yet projected into `pg_class`/`pg_index`. Both statements are transactional DDL.

### Array columns (`pg_array`, on W1's `ArrayValue`)

`text[]`, `jsonb[]` (and arrays of the other element types the engine carries) are
one-dimensional array columns stored as a **frozen** CQL list, so the array is one cell and
an empty array (`'{}'`) stays distinct from NULL. Input: PostgreSQL's array text form
(`'{a,"b c"}'`, quoted elements, backslash escapes) for literals and text parameters, and
`array_recv`'s binary form for `text[]`/`jsonb[]` parameters (OIDs 1009/3807). `int8[]`
parameters (OID 1016) decode in both formats straight to a `bigint` array, NULL elements
kept (a value, not a stored column); a binary array of another element type under 1016 is
`42804` (`tests/pg_int8_array_wire.rs`). Output is
W1's `array_out`/`array_send`; the binary header carries the column's element OID even for
an empty array. Refused, never substituted: a NULL element (`0A000` — a CQL list cannot
hold NULL), a multi-dimensional or size-bounded array type (`0A000`), a malformed literal
(`22P02`). `ARRAY[...]` constructors in DML are W1/W2's (a DEFAULT of `ARRAY[]::jsonb[]` is
recorded as SQL and applied by W2's INSERT).

### Extended-protocol transaction boundary

Extended-protocol pipelines stage DML until `Sync` and commit the group as one atomic batch. An error rolls back preceding writes in that group, disconnect discards staging, and an explicit `BEGIN` remains open across `Sync`. Commit failures are reported before `ReadyForQuery`. Tests: `server::txn_atomicity_tests::extended_pipeline_*`.


Scalar primary-key SELECTs now request exactly one physical partition for
literal and bound-parameter equality, using the canonical write-side key codec.
The snapshot tail resolves only that row, including a late delete and own staged
insert. Cluster reads use `WritePath::pk_read` with the configured consistency
and replication strategy; failures propagate without a local fallback. Joins,
compound/clustering keys, floating/decimal keys and other unproved key families
retain scans. Floating signed zero cannot use byte-key equality because SQL
equates both signs. Selective-decode, recording-reader and snapshot tests cover
this path. The [current PR #613 comparison](../deploy/fly-bench/pipeline/RESULTS.md)
measures roughly 90% of PostgreSQL throughput in the small warm workload, with
remaining local lookup overhead recorded there. See the [experiment record](../deploy/fly-bench/pipeline/HISTORY.md)
for earlier revisions, the four-change walk and placement controls.

### Response buffering and encoding

The connection reuses one response buffer, flushing at Sync, simple-query completion,
explicit Flush (including error-pending state), and an 8 KiB streaming threshold.
COPY flushes pending replies before its input handshake. Common scalar DataRows
encode directly into that buffer; specialized codecs retain their checked fallback.
A failed row rolls back its partial bytes while preserving earlier rows. Collecting
ReplySink callers keep the existing message interface. Ownership/allocation tests,
wire parity, bounded streaming, Sync batching and explicit Flush tests cover this
change. Current measurements and limits are in [the benchmark results](../deploy/fly-bench/pipeline/RESULTS.md).


### Row validation and MVCC replacement

Storage reads retain their configured consistency path and complete shared CQL
decoding. A borrowed validation pass preserves SQL representability errors before
MVCC lookup. Only key fields become SQL values before lookup; a full SQL row is
materialized when no MVCC or staged image replaces it. This removes throwaway SQL
row materialization, while physical CQL decoding and the owned MVCC image copy
remain. Tests pin zero-allocation payload validation, conversion-error parity, and
a corrupt physical payload failing even when MVCC holds a valid replacement.
The [experiment record](../deploy/fly-bench/pipeline/HISTORY.md) retains the staged measurements.

## Transaction timestamp expressions (t_6b946676)

`CURRENT_TIMESTAMP` and `now()` work in no-FROM SELECTs and DML scalar values,
including stock pgbench history INSERTs and UPDATE assignments. The session
captures a statement wall clock before execution; BEGIN pins that clock until
COMMIT/ROLLBACK. An implicit extended-protocol pipeline keeps its clock until
Sync. Autocommit statements capture a fresh clock. Parse/Describe do not freeze
prepared values; Execute evaluates them using its transaction's clock.

Clock SELECT results advertise `timestamptz` (OID 1184), with UTC text (`+00`) and
PostgreSQL-epoch binary microseconds. Assignment to a `timestamp` column uses UTC
and RETURNING retains OID 1114. The SQL column type distinguishes the two temporal
types; both use the existing microsecond value representation. Persisted CQL
`timestamp` cells still have millisecond precision. `timestamptz` table columns are
supported (t_59df79e5, see "What's implemented"). Non-UTC session timezone
conversion, precision arguments, and other clock functions remain unsupported.
Unknown functions fail loudly.


### PostgreSQL table incarnation isolation (2026-10-26)

PostgreSQL MVCC uses `(qualified table name, TableMetadata.id)` for images, row conflicts, scan epochs and reservations. Statement-bound UUIDs accompany buffered writes and survive write-set spill. Local COMMIT validates the entire set before storage effects while holding a synchronous shared schema lifecycle lease; a retired incarnation aborts the transaction with SQLSTATE `40001`, including its unrelated writes. Reads bind the same UUID and refuse rebinding a retained snapshot to a replacement. Unrelated table histories remain intact.

Accord partition metadata and row images carry the UUID in the canonical Cap'n Proto schema. The replica apply lease spans validation, storage apply and MVCC publication. Missing/invalid legacy UUID metadata is rejected, including replay; it is never assigned the current table ID. Upgrade requires draining/checkpointing legacy PostgreSQL Accord work and upgrading all participating readers/writers together. Additive fields alone do not make mixed old/new binaries safe: old readers ignore the UUID. This change does not rewrite historical metadata or introduce a storage-WAL migration.

The existing distributed TRUNCATE all-serving fan-out bypasses Accord MVCC observers. Its raw marker protocol is unchanged; although buffered/local incarnation checks apply, this change does not fence that remote fan-out against concurrent remote DROP.


### PostgreSQL index DDL readiness (t_9fba4678)

On the single-node Direct path, `ClusterDdl::create_index` waits after schema
apply until the engine declares the index and its build tracker is current.
This covers stock pgbench's `ALTER TABLE ... ADD PRIMARY KEY` and the shared
foreign-key index path. The wait checks the original table UUID and deployment
path, propagates builder errors, and times out after 30 seconds if backfill is
pending or deferred. Dropping the future cancels the wait; it does not undo
schema changes or cancel durable background builds. SQL errors use `58000`;
ALTER can already have recorded the key before its index fails. Storage still
refuses incomplete postings. No storage or cluster dependencies changed.

Pair/cluster index creation is explicitly refused: schema replication alone
cannot establish readiness on every eligible replica read source. Replica build
readiness integration remains required; no wait runs on Raft apply. SQL
`CREATE INDEX` parsing and wire CancelRequest support remain outside this fix.
The readiness integration test exercises real backfill and immediate indexed
UPDATE. Its SELECT may use complete MVCC rows and is not evidence of an indexed
SELECT plan or of distributed readiness. This readiness wait is independent of
the transaction timestamp and table-incarnation MVCC changes documented above.

Binding a replacement lazily reclaims only retired-incarnation MVCC heads and scan keys. Active snapshots retain their immutable historical roots until release/expiry; unrelated tables are not cleared.

### Direct READ COMMITTED writer ownership (t_3c15a13f)

`mvcc::writer_ownership` scopes async ownership by table UUID and partition-key
hash. Each live table has 1,024 stripes; a transaction retains at most 1,024
ownership entries per touched table regardless of spilled row count. Unrelated
tables do not share locks. Uniformly distributed distinct partition keys collide
with probability 1/1,024; a bulk writer or TRUNCATE can own every stripe of its
table. There is no database-wide writer gate. Default lock timeout is disabled.
A local FIFO manager tracks stable transaction identities and explicit predecessor
dependencies. An acquisition that closes a real cycle fails its requester with
`40P01`; an acyclic wait is not a deadlock.

Admission is limited to 16,384 live writer transaction identities and 262,144
combined held/pending resource references per manager. Exhaustion returns `53200`
and transaction failure discards the staged writes and leases. Reentrant requests
consume no extra references; empty resource and identity entries are reclaimed.
Cycle checks are iterative and bounded by admitted identities. These are explicit
resource limits, not exact byte accounting; stripe collisions still serialize.

Candidate selection uses the same bounded MVCC scan channel as SELECT, with own
buffered writes overlaid. Storage-key predicates use point reads. Declared-key
index candidates are retained when the table has neither changed nor entered
physical apply since the statement snapshot; a raced index uses the MVCC scan
for complete candidate recovery. Initially nonmatching rows are not enrolled
later. After ownership, the existing candidate is read again, its full predicate
is rechecked, and column-dependent expressions use the winner's values. A deleted
candidate is skipped. User transactions and previously emitted statements are
never replayed.

Ownership spans buffering, atomic storage apply, and MVCC publication. Commit,
rollback, statement failure and task cancellation release it; an idle disconnect
is also observed by the session reader. A failed
explicit transaction remains aborted through extended-protocol Sync. Cancellation
here means dropping the server execution future; this does not add PostgreSQL
wire CancelRequest support or prompt EOF detection during a blocked statement.
SERIALIZABLE joins ownership at commit and retains its
original conflict checks. The original transaction lease and staged UUIDs continue
fencing snapshot expiry and DROP/recreate; SQL transaction-clock values stay fixed.
The existing maximum snapshot age (default 600 seconds) remains tied to the original
BEGIN, including RC statement/commit refresh. Expiry wakes lock waiters and discards
idle owners without client input; the next command on an expired idle transaction
reports `40001`. Expiry never revokes a durable commit's ownership: once local apply
starts, apply/publication finish coherently. Connection loss around commit can leave
the client uncertain about the outcome.

Positive `SET`/`RESET`/`SHOW lock_timeout` support is separate (`t_cc11529a`);
SET and RESET currently apply only to application_name. Native CancelRequest keys/routing and a
bounded reader for EOF/Terminate during execution remain separate (`t_b254fd86`,
FMEA PG-8). Future-drop tests do not establish wire cancellation.
Synchronous bulk staging (COPY) acquires ownership at commit and retains conservative
conflict validation if its table changed before ownership. Broader COPY contention
compatibility and distributed READ COMMITTED remain implementation requirements,
not guarantees supplied by this local hot-row cycle. Cross-protocol CQL writers
are outside this PostgreSQL ownership domain.

Evidence: `tests/pg_stock_contention.rs` covers stock TPC-B conservation, default
and explicit RC, declared-key index RMW, own buffered inserts, initial predicate
selection and winner rechecks, autocommit/disjoint progress, aborted extended
transactions, rollback/disconnect, and bounded opposite key order. Server tests
cover cancellation and ownership through physical apply/publication. Existing
SERIALIZABLE snapshot, write-skew, phantom, expiry, spill and UUID tests remain gates.

Writer-wait evidence (`t_87e93bce`): `pg_writer_wait` retains the >5-second
owner, exact balance/deadlock victim and execution-drop audits. Ownership/session
unit tests cover FIFO chains/cycles, injected small admission limits, queue/grant
cancellation, original lifetime, idle expiry and pre/post-apply publication.

## Single-row COUNT pushdown

Unfiltered `COUNT(*)` on tables with one partition-key column and no clustering/static columns uses a key/liveness count capability. It avoids SQL payload decoding and the per-row producer channel. The physical key pass reconciles sparse own-write and live MVCC before-images, records visited keys, includes historical rows absent from storage, and refuses expired snapshots. Cluster counts retain the requested consistency and replication strategy; an unsupported count capability may use the existing cluster scan, while a count error fails the query. This is a linear scan, not a cached table cardinality. Other table/query shapes retain the normal scan.

## Immutable scalar scan values

Scans consume each owned storage partition through the row bridge, retaining text/blob payload backing in CQL and SQL values. Own writes and MVCC images remain immutable value owners; cloning a text/blob value shares its payload. The direct row encoder borrows these values while appending protocol bytes to its reusable output buffer. The per-row bounded producer channel, MVCC key tracking, storage reconciliation and final wire serialization still have costs; this ownership change does not claim those waits or all scan bottlenecks are eliminated.

The PostgreSQL consumer pulls owned rows lazily from `OwnedPartitionRows`, without collecting a second decoded partition buffer. A decoding failure terminates the iterator and records a statement failure; a streamed prefix never becomes a successful truncated result.

## Session-level advisory locks

`SELECT pg_advisory_lock(k)`, `pg_try_advisory_lock(k)` and `pg_advisory_unlock(k)` with one
`bigint` key (a literal or `$n`, bound as `int8`) and an optional alias. This is the shape
sqlx's migrator uses. Both protocols are supported, and the column is described as
PostgreSQL does (`void` for the lock, `bool` for the try and the unlock).
`src/advisory.rs`; model `specs/lean4/Ferrosa/Sql/AdvisoryLock.lean`.

- One table per node (`AdvisoryHub`, owned by `procedural::Procedural`). Holds are
  re-entrant: n locks need n unlocks. A disconnect releases every key the session holds.
- `pg_advisory_lock` waits for the key. A wait that would close a wait-for cycle is refused
  with `40P01`. A session may hold up to `FERROSA_PG_ADVISORY_LOCKS_PER_SESSION` distinct keys
  (default 4096; `53200` beyond, like PostgreSQL's `max_locks_per_transaction`). A value
  that is not a positive whole number stops the node at startup rather than falling back.
- Unlocking a key the session does not hold returns `false`. PostgreSQL also sends a
  WARNING; here it is logged instead.
- **Cluster (t_b2d244ba):** a cluster node configured with
  `Procedural::with_cluster_advisory` keeps the lock table cluster-wide
  (`src/advisory_cluster.rs`; model `specs/lean4/Ferrosa/Sql/ClusterAdvisoryLock.lean`).
  - Every change is a compare-and-set on one row of a linearizable store. The `ferrosa`
    binary's store (`ferrosa/src/advisory_store.rs`) uses Accord conditional writes on the
    `ferrosa_pg_advisory` keyspace (RF 3).
  - Each node renews a liveness row every second. A node that cannot complete a renewal
    within 5 s of starting one **fences**: its lock-holding connections are closed with
    FATAL `57P01`, and the next use starts a new incarnation.
  - Another node takes a silent node's keys only after 20 s without a renewal, and only by
    first marking that node's incarnation dead.
  - `ClusterTiming::new` refuses timings without `fence * 3 < takeover`. The Lean theorem
    `fence_before_takeover` shows that fencing then precedes takeover. This needs no
    synchronized clocks, only clocks whose rates differ by less than a factor of three.
  - A cluster node without a configured store still refuses lock/try with `0A000`.
  - Not provided on a cluster node: deadlock detection (a cycle waits until a session
    ends). Also open: the commit-after-fence window in `specs/fmea.md`.
- Not built: the two-key forms, `_shared` locks, and transaction-level
  `pg_advisory_xact_lock`. These fall to the general grammar, which refuses the function.

## PL/pgSQL, triggers and LISTEN/NOTIFY (D13)

Statements of this lane are recognised by `ferrosa_plpgsql::utility::parse_utility` before
the SQL engine parses anything, on both protocols (`PreparedKind::Utility` on the extended
path), and run by `procedural::execute`.

### LISTEN / NOTIFY / pg_notify

- `LISTEN ch`, `UNLISTEN ch | *`, `NOTIFY ch [, 'payload']`, `SELECT pg_notify(a, b)` with
  literal or `$n` arguments (one `void` row), and `PERFORM pg_notify(…)` inside PL/pgSQL.
- Inside a transaction block, notifications and LISTEN/UNLISTEN are queued in the session
  (`Session::txn_notes`) and take effect only at commit; `end_txn` drops them, so ROLLBACK,
  a failed COMMIT, a poisoned block or a cancelled statement notifies nobody. Outside a block
  each statement is its own transaction and takes effect at once.
- **Delivery** (`notify::NotifyHub`, one per listener, shared by every session of the node):
  `commit_txn` takes the queued notes, takes the hub's publish lock, checks every listener
  queue it would write to has room, commits, and publishes only if the commit answered
  `COMMIT` — then releases the lock. A commit and its publication are one step, so sessions
  see commit order (`specs/lean4/Ferrosa/Sql/Notify.lean`: `commit_order`,
  `delivered_only_if_committed`, `delivered_at_most_once`). A repeated (channel, payload)
  within one transaction is delivered once.
- A listening session receives `NotificationResponse` (`A`) messages while idle (outside a
  transaction block), as PostgreSQL does; the query loop waits on the listener queue alongside
  the socket.
- **Bounds and refusals:** each listener queue holds `LISTENER_QUEUE_DEPTH` (8192)
  notifications; a COMMIT that would overflow one is refused with `54000` before anything is
  applied. One transaction may queue `MAX_NOTES_PER_TXN` (65,536) distinct notifications. An
  empty channel or a payload of 8000 bytes or more is `22023`.
- The notification's process id is a per-session id from the hub. (`BackendKeyData` still
  advertises `0`: the cancel protocol is a separate follow-up.)

### DO blocks

`DO [LANGUAGE plpgsql] $$ … $$` is parsed by `ferrosa-plpgsql` (refusing constructs outside
the subset with `0A000` before anything runs) and **interpreted** on a blocking thread whose
host calls are served from the session (`procedural/host.rs`): `query` opens the portal read
path (snapshot, read-set tracking, read-your-own-writes) and `fetch` pulls at most the
requested rows; `execute` runs DML with parameters bound, or any other statement through the
simple-query dispatch; `notify` queues in the transaction. Outside a transaction block the
DO block is its own implicit transaction (all or nothing); inside one, a failure poisons the
block (`25P02` afterwards). Expressions evaluate as `SELECT <expr>` through the SQL engine
with variables bound as `$n` (a literal-only select on the legacy scalar grammar has its `$n`
substituted by the host). DDL inside a DO block is buffered with the block's transaction (W3's
`ddl_txn`) and commits or rolls back with it.

### PL/pgSQL functions

`CREATE [OR REPLACE] FUNCTION … LANGUAGE plpgsql` parses and compiles the body first (a
refused body never replaces a function), then stores it through
`DdlExecutor::create_function` → `DdlOperation::CreateFunction`, the path CQL functions take,
as language `plpgsql` with a JSON body envelope (source + signature). `RETURNS trigger` /
`void` are recorded as the marker types `pg_catalog.trigger` / `pg_catalog.void`. Each node
compiles on first use and caches by the SHA-256 of the envelope (`CACHE_CAPACITY` 256).
How functions run is the node's explicit `procedural::FunctionBackend`, logged at startup:
`Compiled` (D13; `ferrosa` feature `plpgsql-compile`, part of `full`; needs
`FERROSA_ASC_BUNDLE`), `Interpreted` (tests), or `Unavailable` (`CREATE FUNCTION` and trigger
firing refuse with `0A000` naming the reason). `DROP FUNCTION [IF EXISTS] name[(types)]`
refuses with `2BP01` while a trigger uses the function. SQLSTATEs: `42723` duplicate,
`42P13` changed return type, `42883` missing, `42725` ambiguous name. Inside a transaction
block, function and trigger DDL plan against the block's view and are buffered as
`ddl_txn` steps (`CreateFunction`, `DropFunction`, the trigger's table ALTER), applied at
COMMIT and dropped by ROLLBACK; triggers fire from the committed schema, as DML in a block
reads it. Calling a PL/pgSQL function from a SQL
expression (`SELECT f(1)`) is not wired: the expression engine has no user-function hook.

### Triggers

`CREATE TRIGGER name AFTER INSERT | UPDATE [OF col, …] [OR …] ON t FOR EACH ROW EXECUTE
PROCEDURE|FUNCTION f()` stores the trigger in table extension `pg.triggers` (JSON) through
`ALTER TABLE`'s schema-change path; `DROP TRIGGER [IF EXISTS] name ON t` removes it.
Refused by name: BEFORE, INSTEAD OF, FOR EACH STATEMENT, DELETE/TRUNCATE events, WHEN,
trigger arguments, constraint triggers. Firing: `DmlContext::row_events` makes INSERT and
UPDATE record one event per written row of a table with triggers (`NEW`, `OLD`, the `SET`
columns); `server::execute_dml_firing` then runs, before the statement returns and before
any commit, every matching trigger once per event in row order then trigger-name order, with
`NEW`/`OLD` fields bound with their column's type OID and `TG_OP`, through the same session —
so trigger writes join the transaction. W2's general `UPDATE` (non-key `WHERE`,
`RETURNING`, `UPDATE … FROM`) records the same events (`DmlRun::row_events`) and fires through
`server::execute_general_dml_firing` (`specs/lean4/Ferrosa/Sql/Trigger.lean`). UPDATE OF
fires when one of its columns is a SET target (PostgreSQL's rule). An UPDATE of a row that
does not exist records no event. Bounds: `MAX_ROW_EVENTS` (100,000) events per statement
(`54000`), trigger nesting `MAX_TRIGGER_DEPTH` (8, `54001`; each level is boxed, so the bound
— not the stack — ends a cascade). A trigger error fails the statement.

**Cluster status (precise):** delivery is **node-local**. A standalone node delivers to every
session. On a cluster node (`AccordAccess::committer()` is `Some`), `LISTEN` is refused with
`0A000` — a session that subscribed there would silently miss notifications committed on
other nodes — while `NOTIFY`/`pg_notify` are accepted and, with no listener anywhere, deliver
to nobody, which is exact. Cross-node delivery is designed (below) but not implemented.

Design for cross-node delivery: a committed notifying transaction already passes through
Accord, which gives it a cluster-wide commit order. The notification batch rides in the
transaction's write set as rows of a per-node-unreplicated `system_pg.notifications` log
keyed by Accord's execute timestamp; every node's apply observer (the same
`PostgresMvccApplyObserver` the MVCC layer registers) publishes applied batches to its local
hub in execute-timestamp order. Delivery is then at most once per node and in Accord commit
order everywhere; a node that restarts resumes from its last published timestamp.

## Session settings and vectors

Use `SHOW` to inspect the parameters advertised at connection startup. Only `application_name` accepts `SET` and `RESET`. Reset restores the startup value. Changes inside a transaction are local to that connection and roll back on abort.

The PostgreSQL adapter maps `vector(n)` to a fixed-width float vector in storage. It accepts bracketed text and reports results over the text interface. Native pgvector binary OIDs remain outside this path.

Standalone administrators can register the built-in capability with
`CREATE EXTENSION [IF NOT EXISTS] vector`. This installs no code. Native
vector columns also work before registration. The engine data directory
identifies the database across connection aliases. Back up
`pg-vector-extension.json` with the schema. The catalog records the original
owner, public namespace and Ferrosa compatibility version `ferrosa-1`.
Inspect `pg_extension` and `pg_available_extensions` for installed state.
Plain duplicate creation returns 42710. Conditional duplicates preserve
the original identity and emit a notice. Other extension names, options,
updates and drops are unsupported.

On standalone nodes, `CREATE INDEX ... USING hnsw (embedding vector_cosine_ops)`
builds a physical HNSW index on a regular float vector with 1 to 2000 dimensions.
The supported operator classes are `vector_cosine_ops`, `vector_ip_ops` and
`vector_l2_ops`. The only supported build settings are `m=16` and
`ef_construction=64`. PostgreSQL DDL uses the `ferrosa-index` vector type in
physical index metadata. Both `pg_class` and `pg_index` expose these indexes.
The SQL distance expression path still evaluates exact results. This DDL does
not switch the SQL planner to approximate search.

An INSERT without a column list binds VALUES to declared columns in order, skipping synthetic keys. Trailing columns follow the same defaults as an explicit partial column list.

## Information schema

The listener exposes a subset of information_schema.tables and
information_schema.columns from live schema metadata. It reports schema and
table names, base-table type, column names, ordinal positions, SQL type names
and nullability. System columns are omitted. Type names follow the PostgreSQL
mapping of the stored type, which can lose distinctions between DDL aliases.

## Single-list IVFFlat

Standalone nodes accept `CREATE INDEX ix ON items USING ivfflat (v vector_l2_ops) WITH (lists=1)`.
Simple column projections with ascending L2 distance and a literal LIMIT can
use a single stable flushed generation and score its full-precision postings.
The executor orders the selected rows again using the original SQL expression.
Filters, joins, overlays, historical images and incomplete coverage use ordinary
SQL scans. Multi-list training, probes and replicated index DDL are unsupported.

## COPY batch ownership

Autocommit COPY shares complete, unescaped text fields with the incoming frame. CSV,
escapes and fragmented rows use the owned decoder. Resident COPY batches borrow
immutable mutations across commit passes. Once the staging budget is exceeded the
prefix spills in order. Explicit transactions retain serialized staging. MVCC shares
key values and publishes the commit epoch once per table incarnation.

## Immutable row images

An INSERT binds each input column on first use and reuses the column maps across rows.
Explicit NULL values overwrite earlier slots. Trigger images take ownership when
needed. Local MVCC shares the immutable write-set root with an empty point-read set
and retains prior reads otherwise. The COPY allocation test counts only the requesting
thread.

## Batch allocation behavior

COPY looks up schema markers with stack storage for common identifiers. A local
commit retains key and row images, while the Accord encoder also retains physical
partition routing. The account allocation regression uses one current-thread batch of
1,000 four-column rows. It excludes background workers.

## Write frames name their columns (t_91e466cd)

A staged write's frame ends with the column layout its rows were built under,
so a replica whose `ALTER TABLE` state differs stores each value under the right
column or refuses it. See `ferrosa-cluster/specs/row-column-layout.md`.

A statement on one node is protected the same way: a write planned before an
ALTER is stored by column name, or refused so that the client can retry it
(SQLSTATE 40001, not retried automatically). A read that decides a write, such as `SET c = c + 1`, is matched to the statement's
columns by name.
