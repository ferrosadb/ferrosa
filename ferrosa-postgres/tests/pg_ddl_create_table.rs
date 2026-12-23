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

//! PG DDL `CREATE TABLE [IF NOT EXISTS]` end to end (T-132a, D10, D24).
//!
//! A real driver (`tokio-postgres`) runs the DDL against the real server. The
//! server's `ddl` executor is `ClusterDdl` over `DdlPath::Direct`: the same
//! schema-change path CQL `CREATE TABLE` takes in standalone mode. The tests
//! then read the table back through PG and through the schema registry (what
//! CQL `DESCRIBE` reads).
//!
//! NOTICE is not supported by this front-end (there is no `NoticeResponse`
//! message), so `IF NOT EXISTS` on an existing table succeeds silently.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use ferrosa_cluster::ddl_path::DdlPath;
use ferrosa_postgres::handshake::VerifierStore;
use ferrosa_postgres::scram::ScramVerifier;
use ferrosa_postgres::{server, AccordAccess, ClusterDdl, QueryContext};
use ferrosa_schema::{
    AuthContext, AuthMethod, ColumnKind, DeploymentMode, EnvSecretsProvider, KeyspaceMetadata,
    PasswordHasher, PasswordPolicy, RateLimitConfig, ReplicationParams, Schema, SchemaConfig,
    TestAuditSink,
};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
};
use tokio::net::TcpListener;
use tokio_postgres::config::SslMode;
use tokio_postgres::types::Type;
use tokio_postgres::{Config, NoTls};

// t_6b946676: stock pgbench timestamp compatibility, through the real wire path.
mod timestamp_regression {
    use super::{start, Duration, Fixture, Type};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio_postgres::{Client, SimpleQueryMessage};

    async fn history() -> Fixture {
        let fixture = start().await;
        fixture
            .client
            .batch_execute(
                "CREATE TABLE pgbench_history \
                 (tid int, bid int, aid int, delta int, mtime timestamp, filler char(22))",
            )
            .await
            .expect("create stock pgbench history table");
        fixture
    }

    fn epoch_micros() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64
    }

    async fn timestamps(client: &Client, sql: &str) -> Vec<i64> {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|error| panic!("timestamp query failed: {sql}: {error:?}"))
            .into_iter()
            .filter_map(|message| match message {
                SimpleQueryMessage::Row(row) => Some(
                    ferrosa_common::temporal::parse::naive_datetime(
                        row.get(0).expect("timestamp must not be NULL"),
                        ferrosa_common::temporal::parse::formats::YMD_HMS_FRAC,
                    )
                    .expect("valid PostgreSQL timestamp text")
                    .timestamp_micros(),
                ),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn prepared_select_uses_execute_time_and_autocommit_refreshes() {
        let fixture = start().await;
        let client = &fixture.client;
        let prepared = client
            .prepare("SELECT CURRENT_TIMESTAMP, now()")
            .await
            .unwrap();
        assert!(prepared
            .columns()
            .iter()
            .all(|c| c.type_() == &Type::TIMESTAMPTZ));
        tokio::time::sleep(Duration::from_millis(30)).await;
        let before = SystemTime::now();
        let first = client.query_one(&prepared, &[]).await.unwrap();
        let started: SystemTime = first.get(0);
        assert!(started >= before && started <= SystemTime::now());
        assert_eq!(started, first.get::<_, SystemTime>(1));
        tokio::time::sleep(Duration::from_millis(30)).await;
        let second: SystemTime = client.query_one(&prepared, &[]).await.unwrap().get(0);
        assert!(second > started);
        let messages = client
            .simple_query("SELECT CURRENT_TIMESTAMP, now()")
            .await
            .unwrap();
        let row = messages
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some(r),
                _ => None,
            })
            .unwrap();
        assert_eq!(row.get(0), row.get(1));
        assert!(row.get(0).unwrap().ends_with("+00"));
    }

    #[tokio::test]
    async fn timestamp_update_uses_transaction_clock_and_unknown_functions_fail() {
        let fixture = start().await;
        let client = &fixture.client;
        client
            .batch_execute("CREATE TABLE clock_updates (id int PRIMARY KEY, ts timestamp)")
            .await
            .unwrap();
        client.batch_execute("BEGIN").await.unwrap();
        let first = timestamps(
            client,
            "INSERT INTO clock_updates (id, ts) VALUES (1, now()) RETURNING ts",
        )
        .await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        client
            .batch_execute("UPDATE clock_updates SET ts = CURRENT_TIMESTAMP WHERE id = 1")
            .await
            .unwrap();
        client.batch_execute("COMMIT").await.unwrap();
        assert_eq!(
            timestamps(client, "SELECT ts FROM clock_updates WHERE id = 1").await,
            vec![first[0] / 1000 * 1000]
        );
        for sql in [
            "SELECT clock_timestamp()",
            "INSERT INTO clock_updates (id, ts) VALUES (2, clock_timestamp())",
        ] {
            let error = client.simple_query(sql).await.unwrap_err();
            assert_eq!(error.code().unwrap().code(), "0A000");
        }
    }

    #[tokio::test]
    async fn stock_pgbench_insert_current_timestamp_persists_a_current_timestamp() {
        let fixture = history().await;
        let before = epoch_micros();
        let messages = fixture
            .client
            .simple_query(
                "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) \
                 VALUES (1, 1, 1, 100, CURRENT_TIMESTAMP)",
            )
            .await
            .expect("stock pgbench CURRENT_TIMESTAMP INSERT must succeed");
        let after = epoch_micros();
        assert!(messages
            .iter()
            .any(|message| matches!(message, SimpleQueryMessage::CommandComplete(1))));
        let stored = timestamps(&fixture.client, "SELECT mtime FROM pgbench_history").await;
        assert_eq!(stored.len(), 1);
        // The current storage bridge persists milliseconds. This bound detects
        // NULL/epoch/fabricated values without claiming microsecond storage fidelity.
        assert!((before / 1000 * 1000..=after).contains(&stored[0]));
    }

    #[tokio::test]
    async fn current_timestamp_is_begin_time_across_rows_and_statements() {
        let fixture = history().await;
        let client = &fixture.client;
        let before_begin = epoch_micros();
        client.batch_execute("BEGIN").await.unwrap();
        let after_begin = epoch_micros();
        // A delay before the FIRST use rejects lazy initialization at INSERT.
        tokio::time::sleep(Duration::from_millis(30)).await;
        let first = timestamps(
            client,
            "INSERT INTO pgbench_history (tid, mtime) \
             VALUES (1, CURRENT_TIMESTAMP), (2, CURRENT_TIMESTAMP) RETURNING mtime",
        )
        .await;
        assert_eq!(first.len(), 2);
        assert_eq!(first[0], first[1], "one transaction time for every row");
        // RETURNING reports the row as stored, and a `timestamp` cell keeps milliseconds.
        assert!((before_begin / 1000 * 1000..=after_begin).contains(&first[0]));
        assert_eq!(first[0] % 1000, 0, "RETURNING reports the stored precision");
        tokio::time::sleep(Duration::from_millis(30)).await;
        let second = timestamps(
            client,
            "INSERT INTO pgbench_history (tid, mtime) \
             VALUES (3, CURRENT_TIMESTAMP) RETURNING mtime",
        )
        .await;
        assert_eq!(
            second,
            vec![first[0]],
            "stable across separate wire queries"
        );
        client.batch_execute("COMMIT").await.unwrap();
        let stored = timestamps(client, "SELECT mtime FROM pgbench_history").await;
        assert_eq!(stored.len(), 3);
        assert!(stored.iter().all(|value| *value == first[0]));
    }

    #[tokio::test]
    async fn prepared_now_alias_uses_execution_transaction_and_resets_after_end() {
        let fixture = history().await;
        let client = &fixture.client;
        // Parse/Describe happen before BEGIN: now() must not freeze at prepare time.
        let insert = client
            .prepare("INSERT INTO pgbench_history (tid, mtime) VALUES ($1, now()) RETURNING mtime")
            .await
            .expect("prepare now() INSERT");
        tokio::time::sleep(Duration::from_millis(30)).await;
        let before_begin = epoch_micros();
        client.batch_execute("BEGIN").await.unwrap();
        let after_begin = epoch_micros();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let row = client
            .query_one(&insert, &[&1_i32])
            .await
            .expect("execute now() INSERT");
        assert_eq!(row.columns()[0].type_(), &Type::TIMESTAMP);
        let first: SystemTime = row.get(0);
        let first_micros = first.duration_since(UNIX_EPOCH).unwrap().as_micros() as i64;
        // RETURNING reports the row as stored, and a `timestamp` cell keeps milliseconds.
        assert!((before_begin / 1000 * 1000..=after_begin).contains(&first_micros));
        tokio::time::sleep(Duration::from_millis(30)).await;
        let current = timestamps(
            client,
            "INSERT INTO pgbench_history (tid, mtime) \
             VALUES (2, CURRENT_TIMESTAMP) RETURNING mtime",
        )
        .await;
        assert_eq!(
            current,
            vec![first_micros],
            "now() aliases CURRENT_TIMESTAMP"
        );
        client.batch_execute("COMMIT").await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let second: SystemTime = client.query_one(&insert, &[&3_i32]).await.unwrap().get(0);
        assert!(second > first, "COMMIT must clear the previous timestamp");

        client.batch_execute("BEGIN").await.unwrap();
        let rolled_back: SystemTime = client.query_one(&insert, &[&4_i32]).await.unwrap().get(0);
        client.batch_execute("ROLLBACK").await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let after_rollback: SystemTime = client.query_one(&insert, &[&5_i32]).await.unwrap().get(0);
        assert!(
            after_rollback > rolled_back,
            "ROLLBACK must clear the timestamp"
        );
        let stored = timestamps(client, "SELECT mtime FROM pgbench_history").await;
        assert_eq!(stored.len(), 4, "rolled-back INSERT must not persist");
    }

    #[tokio::test]
    async fn select_timestamp_aliases_have_postgres_type_and_transaction_stability() {
        let fixture = start().await;
        let client = &fixture.client;
        client.batch_execute("BEGIN").await.unwrap();
        let first = client
            .query_one("SELECT CURRENT_TIMESTAMP, now()", &[])
            .await
            .expect("SELECT both transaction timestamp spellings");
        for column in first.columns() {
            assert_eq!(column.type_(), &Type::TIMESTAMPTZ);
        }
        let current: SystemTime = first.get(0);
        assert_eq!(current, first.get::<_, SystemTime>(1));
        tokio::time::sleep(Duration::from_millis(30)).await;
        let second = client
            .query_one("SELECT CURRENT_TIMESTAMP, now()", &[])
            .await
            .unwrap();
        assert_eq!(current, second.get::<_, SystemTime>(0));
        assert_eq!(current, second.get::<_, SystemTime>(1));
        client.batch_execute("ROLLBACK").await.unwrap();
    }
}

struct OneRole(ScramVerifier);

/// A single superuser login with no limiter (PR #465 added the limiter
/// methods; `security_live.rs` covers the schema-backed store).
impl VerifierStore for OneRole {
    fn verifier(&self, user: &str) -> Option<ScramVerifier> {
        (user == "ferrosa_user").then(|| self.0.clone())
    }
    fn admit(&self, _user: &str) -> Result<(), String> {
        Ok(())
    }
    fn record_failure(&self, _user: &str) {}
    fn record_success(&self, user: &str) -> Result<ferrosa_schema::AuthContext, String> {
        Ok(ferrosa_schema::AuthContext {
            role: user.to_string(),
            is_superuser: true,
            must_change_password: false,
        })
    }
}

fn schema_config() -> SchemaConfig {
    SchemaConfig {
        hasher: PasswordHasher::Bcrypt { cost: 4 },
        password_policy: PasswordPolicy::permissive(),
        auth_method: AuthMethod::Password,
        rate_limit: RateLimitConfig::default(),
        audit_sink: Box::new(TestAuditSink::new()),
        secrets: Box::new(EnvSecretsProvider),
        mode: DeploymentMode::Development,
    }
}

fn engine_config(dir: &Path) -> StorageEngineConfig {
    StorageEngineConfig {
        commit_log: CommitLogConfig {
            segment_size: 256 * 1024,
            max_segment_age: Duration::from_secs(60),
            sync_strategy: SyncStrategyConfig::Batch,
            batch: Default::default(),
            log_dir: dir.join("commitlog"),
            checkpoint_dir: dir.join("commitlog"),
            archive: None,
        },
        compaction: CompactionConfig::from_env(dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: 4096,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 5,
        data_dir: dir.to_path_buf(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        auth_enabled: false,
        auth_warn: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
        write_verify: false,
    }
}

struct Fixture {
    client: tokio_postgres::Client,
    schema: Arc<Schema>,
    /// The live storage engine, so a test can wait on engine-side state (e.g. that an
    /// `ALTER`'s asynchronous index backfill has completed before issuing the workload).
    engine: Arc<StorageEngine>,
    _dir: tempfile::TempDir,
}

/// A server whose only keyspace is `public` (the session's default schema) and
/// which has no tables: every table in a test comes from PG DDL.
async fn start() -> Fixture {
    start_with(true).await
}

/// As [`start`]; `with_public = false` leaves the default keyspace uncreated.
async fn start_with(with_public: bool) -> Fixture {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).expect("engine"));
    // Production registers the catalog tables at boot (`ferrosa/src/main.rs:2242`). Without
    // them an `ALTER ... ADD PRIMARY KEY` cannot record its index and fails loud with
    // E58000 "table not registered: system_schema.indexes", which is a fixture gap rather
    // than a product failure.
    engine
        .register_system_tables()
        .expect("system tables register");
    let schema = Arc::new(Schema::new(schema_config()).expect("schema bootstraps"));
    let auth = AuthContext {
        role: "cassandra".to_string(),
        is_superuser: true,
        must_change_password: false,
    };
    let mut options = HashMap::new();
    options.insert("replication_factor".to_string(), "1".to_string());
    if with_public {
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: "public".to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options,
                    },
                },
                &auth,
            )
            .expect("create keyspace");
    }
    let path = Arc::new(ArcSwap::from_pointee(DdlPath::Direct {
        schema: schema.clone(),
        engine: engine.clone(),
    }));
    let ctx = Arc::new(QueryContext {
        procedural: Default::default(),
        cluster_read: Default::default(),
        engine: engine.clone(),
        schema: schema.clone(),
        default_schema: "public".into(),
        mvcc: Arc::new(ferrosa_postgres::MvccManager::default()),
        accord: AccordAccess::disabled(),
        ddl: Some(Arc::new(ClusterDdl::new(path))),
        jsonb_limits: ferrosa_postgres::jsonb_wire::test_limits(),
        portals: Default::default(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let store = Arc::new(OneRole(ScramVerifier::from_password(
        "devpass",
        b"ferrosa-dev-salt",
        4096,
    )));
    tokio::spawn(server::serve(
        listener,
        store,
        ctx,
        server::PgTls::plaintext(),
    ));
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("ferrosa_user")
        .password("devpass")
        .dbname("ferrosa")
        .ssl_mode(SslMode::Disable)
        .connect(NoTls)
        .await
        .expect("SCRAM handshake succeeds");
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            eprintln!("driver connection ended: {error}");
        }
    });
    Fixture {
        client,
        schema,
        engine,
        _dir: dir,
    }
}

/// Wait until the `<table>_pkey` secondary index is CURRENT — its backfill has completed.
///
/// `ALTER ... ADD PRIMARY KEY` records the key and builds the index over the rows it
/// flushes; that backfill runs on the engine's index-build scheduler and is therefore
/// asynchronous, so the index is briefly NOT current after the `ALTER` returns. A
/// production `pgbench` issues its workload after that backfill has finished; this makes
/// the test wait for the same condition instead of racing it (deterministically, with a
/// bounded budget rather than a fixed sleep).
async fn await_index_current(fx: &Fixture, table: &str, index: &str) {
    let table_id = ferrosa_storage::TableId::new("public", table);
    for _ in 0..500 {
        if fx.engine.index_is_current(&table_id, index) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the {table}.{index} index never became current within the wait budget");
}

/// The SQLSTATE of a failed statement.
fn sqlstate(result: Result<(), tokio_postgres::Error>) -> String {
    let error = result.expect_err("the statement must fail");
    error
        .as_db_error()
        .map(|db| db.code().code().to_string())
        .unwrap_or_else(|| format!("not a database error: {error}"))
}

fn message(result: Result<(), tokio_postgres::Error>) -> String {
    let error = result.expect_err("the statement must fail");
    error
        .as_db_error()
        .map(|db| db.message().to_string())
        .unwrap_or_else(|| format!("not a database error: {error}"))
}

/// (name, kind, position, cql type) of every column, in declared order.
fn columns_of(schema: &Schema, table: &str) -> Vec<(String, ColumnKind, i32, String)> {
    let snapshot = schema.snapshot();
    let meta = snapshot
        .tables
        .get(&("public".to_string(), table.to_string()))
        .unwrap_or_else(|| panic!("public.{table} is not in the schema registry"));
    meta.columns
        .values()
        .map(|c| (c.name.clone(), c.kind, c.position, c.column_type.clone()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_ddl_create_table_round_trip_catalog() {
    let fx = start().await;
    fx.client
        .batch_execute(
            "CREATE TABLE users (id bigint NOT NULL, name text, age integer, \
             active boolean, score double precision, PRIMARY KEY (id))",
        )
        .await
        .expect("CREATE TABLE executes");

    // The schema registry (what CQL DESCRIBE reads) agrees on every column type.
    let cols = columns_of(&fx.schema, "users");
    let want: Vec<(&str, ColumnKind, &str)> = vec![
        ("id", ColumnKind::PartitionKey, "bigint"),
        ("name", ColumnKind::Regular, "text"),
        ("age", ColumnKind::Regular, "int"),
        ("active", ColumnKind::Regular, "boolean"),
        ("score", ColumnKind::Regular, "double"),
    ];
    let got: Vec<(&str, ColumnKind, &str)> = cols
        .iter()
        .map(|(n, k, _, t)| (n.as_str(), *k, t.as_str()))
        .collect();
    assert_eq!(got, want);

    // INSERT and SELECT through PG return the row.
    fx.client
        .batch_execute(
            "INSERT INTO users (id, name, age, active, score) VALUES (7, 'ada', 36, true, 1.5)",
        )
        .await
        .expect("INSERT into the table PG created");
    let rows = fx
        .client
        .query("SELECT id, name, age, active, score FROM users", &[])
        .await
        .expect("SELECT from the table PG created");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i64>(0), 7);
    assert_eq!(rows[0].get::<_, &str>(1), "ada");
    assert_eq!(rows[0].get::<_, i32>(2), 36);
    assert!(rows[0].get::<_, bool>(3));
    assert_eq!(rows[0].get::<_, f64>(4), 1.5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_ddl_create_table_key_mapping_and_if_not_exists() {
    let fx = start().await;

    // Single-column key: the partition key.
    fx.client
        .batch_execute("CREATE TABLE one (id uuid PRIMARY KEY, v text)")
        .await
        .expect("single-column key");
    let one = columns_of(&fx.schema, "one");
    assert_eq!(one[0].1, ColumnKind::PartitionKey);
    assert_eq!(one[1].1, ColumnKind::Regular);

    // Composite key: first column partition, the rest clustering, in order.
    fx.client
        .batch_execute("CREATE TABLE comp (a int, b int, c int, v text, PRIMARY KEY (a, b, c))")
        .await
        .expect("composite key");
    let comp = columns_of(&fx.schema, "comp");
    assert_eq!(
        comp.iter().map(|c| (c.1, c.2)).collect::<Vec<_>>(),
        vec![
            (ColumnKind::PartitionKey, 0),
            (ColumnKind::Clustering, 0),
            (ColumnKind::Clustering, 1),
            (ColumnKind::Regular, 0),
        ]
    );

    // IF NOT EXISTS twice succeeds; the second changes nothing.
    fx.client
        .batch_execute("CREATE TABLE IF NOT EXISTS twice (id int PRIMARY KEY)")
        .await
        .expect("first IF NOT EXISTS creates");
    fx.client
        .batch_execute("CREATE TABLE IF NOT EXISTS twice (id int PRIMARY KEY, extra text)")
        .await
        .expect("second IF NOT EXISTS is a no-op success");
    assert_eq!(columns_of(&fx.schema, "twice").len(), 1);

    // A duplicate without IF NOT EXISTS is 42P07.
    let dup = fx
        .client
        .batch_execute("CREATE TABLE twice (id int PRIMARY KEY)")
        .await;
    assert_eq!(sqlstate(dup), "42P07");

    // An unknown type is 42704 and names the type.
    let unknown = fx
        .client
        .batch_execute("CREATE TABLE bad (id int PRIMARY KEY, v money)")
        .await;
    let msg = message(unknown);
    assert!(msg.contains("money"), "message names the type: {msg}");
    let unknown = fx
        .client
        .batch_execute("CREATE TABLE bad (id int PRIMARY KEY, v money)")
        .await;
    assert_eq!(sqlstate(unknown), "42704");
    assert!(
        !fx.schema
            .snapshot()
            .tables
            .contains_key(&("public".to_string(), "bad".to_string())),
        "a refused CREATE TABLE creates nothing"
    );
}

/// T-161a lifted the jsonb refusal: `jsonb` and `json` (stored as jsonb, D11)
/// columns create a CQL `jsonb` column. The T-300 mode gate is REMOVED, so such
/// DDL is permitted off a standalone node too — see
/// `pg_ddl_create_table_jsonb_is_permitted_off_standalone`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_ddl_create_table_jsonb_and_json_create_jsonb_columns() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE j (id int PRIMARY KEY, a jsonb, b json)")
        .await
        .expect("jsonb and json columns are creatable");
    let cols = columns_of(&fx.schema, "j");
    let types: Vec<(&str, &str)> = cols
        .iter()
        .map(|(n, _, _, t)| (n.as_str(), t.as_str()))
        .collect();
    assert_eq!(types, vec![("id", "int"), ("a", "jsonb"), ("b", "jsonb")]);
}

/// T-300 gate REMOVED (t_57fa8a9e): off a standalone node a jsonb or json
/// column is still created as a CQL `jsonb` column — there is no mode gate.
/// The surviving constraint is the T-154a placement rule (see the PRIMARY KEY
/// case below).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_ddl_create_table_jsonb_is_permitted_off_standalone() {
    let fx = start().await;
    fx.schema
        .set_deployment_mode(ferrosa_common::deployment_mode::DeploymentMode::Cluster);
    fx.client
        .batch_execute("CREATE TABLE g (id int PRIMARY KEY, doc jsonb, j json)")
        .await
        .expect("jsonb DDL is permitted off a standalone node");
    let cols = columns_of(&fx.schema, "g");
    let types: Vec<(&str, &str)> = cols
        .iter()
        .map(|(n, _, _, t)| (n.as_str(), t.as_str()))
        .collect();
    assert_eq!(types, vec![("id", "int"), ("doc", "jsonb"), ("j", "jsonb")]);
}

/// T-154a (D3): jsonb in a PRIMARY KEY column is refused with `42P16`
/// (invalid_table_definition) naming the column. Postgres accepts it; the
/// divergence is documented (D3). Nothing is created.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_ddl_create_table_jsonb_primary_key_is_invalid_table_definition() {
    let fx = start().await;
    let statements = [
        "CREATE TABLE k (doc jsonb PRIMARY KEY)",
        "CREATE TABLE k (id int, doc jsonb, PRIMARY KEY (id, doc))",
        "CREATE TABLE k (doc jsonb, v int, PRIMARY KEY (doc))",
    ];
    for sql in statements {
        let error = fx
            .client
            .batch_execute(sql)
            .await
            .expect_err("jsonb key is refused");
        let db = error.as_db_error().expect("db error");
        assert_eq!(db.code().code(), "42P16", "{sql}: {}", db.message());
        assert!(
            db.message().contains("\"doc\""),
            "names the column: {}",
            db.message()
        );
    }
    assert!(!fx
        .schema
        .snapshot()
        .tables
        .contains_key(&("public".to_string(), "k".to_string())));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_ddl_create_table_named_refusals_survive_end_to_end() {
    let fx = start().await;
    // A PK-less `CREATE TABLE` is *accepted*, not refused: `ddl::plan_create_table`
    // gives it a synthetic `_sys_ck_` partition key (the "PK-less CREATE TABLE end to
    // end" item in the roadmap). It is exercised here as an accepted statement so a
    // future regression to "refused" is caught, and it is deliberately NOT in the
    // named-refusal list below.
    fx.client
        .batch_execute("CREATE TABLE pk_less (id int, v int)")
        .await
        .expect("a PK-less CREATE TABLE is accepted with a synthetic key");
    let cases = [
        // (sql, expected sqlstate)
        ("CREATE TABLE t (id int PRIMARY KEY, v int UNIQUE)", "0A000"),
        // `DEFAULT` is no longer refused: it is recorded for the INSERT path
        // (`pg_default`, Oban W3). Nor is an inline CHECK (enforced, `pg_oban_ddl.rs`
        // `inline_check_constraints_are_enforced`); its NO INHERIT form still is.
        (
            "CREATE TABLE t (id int PRIMARY KEY, v int CHECK (v > 0) NO INHERIT)",
            "0A000",
        ),
        ("CREATE TABLE nosuch.t (id int PRIMARY KEY)", "0A000"),
        ("CREATE TABLE t (id int PRIMARY KEY, v money)", "42704"),
        ("CREATE TABLE t (id int PRIMARY KEY, id text)", "42701"),
    ];
    for (sql, code) in cases {
        let result = fx.client.batch_execute(sql).await;
        assert_eq!(sqlstate(result), code, "{sql}");
    }

    // A PK-less `CREATE TABLE` is NO LONGER a named refusal: it is accepted with a
    // synthesized `_sys_ck_` key (f7c03c1d), which is what lets `pgbench -i` create
    // `pgbench_accounts (aid int, bid int, abalance int, filler char(84))`. Pinned
    // positively here so the one shape that was removed from the list above stays covered.
    fx.client
        .batch_execute("CREATE TABLE pkless (id int, v int)")
        .await
        .expect("a PK-less CREATE TABLE is accepted with a synthesized key");
    let cols = columns_of(&fx.schema, "pkless");
    assert!(
        cols.iter()
            .any(|(name, kind, _, _)| name == "_sys_ck_" && *kind == ColumnKind::PartitionKey),
        "the table carries a synthesized `_sys_ck_` partition key: {cols:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_ddl_create_table_without_the_keyspace_is_3f000() {
    let fx = start_with(false).await;
    let result = fx
        .client
        .batch_execute("CREATE TABLE t (id int PRIMARY KEY)")
        .await;
    assert_eq!(sqlstate(result), "3F000");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_ddl_create_table_inside_a_transaction_block_is_buffered_and_rolled_back() {
    // DDL inside BEGIN is transactional (`ddl_txn`): accepted and buffered, so ROLLBACK
    // leaves no table behind. (It used to be refused with 25001.)
    let fx = start().await;
    fx.client.batch_execute("BEGIN").await.expect("BEGIN");
    fx.client
        .batch_execute("CREATE TABLE t (id int PRIMARY KEY)")
        .await
        .expect("CREATE TABLE inside a transaction block is buffered");
    fx.client.batch_execute("ROLLBACK").await.expect("ROLLBACK");
    assert!(!fx
        .schema
        .snapshot()
        .tables
        .contains_key(&("public".to_string(), "t".to_string())));
}

// ---------------------------------------------------------------------------
// Test list: rows -> index -> the index must be USED by the queries.
//
// A PG table with no PRIMARY KEY gets the synthetic `_sys_ck_` storage key, so a later
// `ALTER TABLE ... ADD PRIMARY KEY (aid)` cannot become the storage key: it records the
// DECLARED key and, because the storage key is shadowed, must build a SECONDARY index over
// `aid`. From that point the row the client names is reachable only through that index —
// `aid` cannot address a partition by itself.
//
// - [x] rows land in a PK-less table
// - [x] ALTER ADD PRIMARY KEY indexes the rows already written (not just future ones)
// - [x] SELECT by the declared key finds the row (asserted by VALUE)
// - [x] UPDATE by the declared key hits exactly that row (VALUE + untouched sibling)
// - [ ] DELETE by the declared key removes exactly that row
// - [ ] rows inserted AFTER the index exists are findable too (index maintained on write)
// - [x] a WHERE on a column with NO index still WORKS: fall back to a scan, never refuse
//       (user ruling 2026-10-11). The scan must still APPLY the predicate — a scan that
//       skipped it would rewrite every row — so the sibling row is asserted unchanged.
//       This REVERSES the earlier "refuse a non-key column rather than scan" decision
//       recorded at ddl.rs:449-452 for the FK check and in this feature item's own
//       decision section; both need updating in the same change.
// - [x] a scan fallback is LOGGED LOUDLY (user ruling 2026-10-11) — never silent. Nothing in
//       ferrosa-postgres/src logs a scan today (zero matches), so the SELECT scan and the DML
//       fallback are both silent right now. Copy the precedent already in the tree:
//       ferrosa-sparql/src/executor.rs:641-646 warns on its scan fallback, naming the index it
//       could not use and that it is streaming a full scan with filtering.
// ---------------------------------------------------------------------------

/// `pgbench -i`'s shape, end to end: rows first, the primary key afterwards.
///
/// RED as written: `ALTER` reports success and the index machinery exists, but nothing in
/// the PG front-end consults it — `query.rs` has no `_pkey` and no `pg_key::of` — so
/// tpcb's row statements cannot address the row the client names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_primary_key_becomes_a_secondary_index_the_queries_then_use() {
    let fx = start().await;

    // No PRIMARY KEY at CREATE — exactly what `pgbench -i` issues, so the storage key is
    // the synthetic uuid the client never sees.
    fx.client
        .batch_execute("CREATE TABLE pbalter (aid integer, abalance integer)")
        .await
        .expect("a PK-less CREATE TABLE executes");

    // Rows land BEFORE the key exists, so the index has to cover them.
    fx.client
        .batch_execute("INSERT INTO pbalter (aid, abalance) VALUES (1, 100), (2, 200), (7, 700)")
        .await
        .expect("rows land in a PK-less table");

    // `pgbench -i` then adds the key: for us a secondary index over `aid`.
    fx.client
        .batch_execute("ALTER TABLE pbalter ADD PRIMARY KEY (aid)")
        .await
        .expect("ALTER ADD PRIMARY KEY executes");

    // The ALTER returns before its backfill lands: the index is briefly NOT current, and a
    // read through it fails LOUD ("58000 ... not current; refusing to return incomplete
    // results while index backfill is pending") rather than answering incompletely. pgbench
    // issues its workload after that backfill; wait for the same condition, deterministically.
    //
    // OPEN ITEM, not papered over: a client that queries by the declared key without waiting
    // gets that 58000 straight after a successful ALTER. Either ALTER should await its own
    // backfill, or the front-end should retry — worth deciding before this ships.
    await_index_current(&fx, "pbalter", "pbalter_pkey").await;

    // tpcb command 1: SELECT by the declared key.
    let selected = fx
        .client
        .query("SELECT abalance FROM pbalter WHERE aid = 2", &[])
        .await
        .unwrap_or_else(|e| panic!("SELECT by the declared key must be served: {e}"));
    assert_eq!(selected.len(), 1, "exactly one row is named by aid = 2");
    let balance: i32 = selected[0].get(0);
    assert_eq!(balance, 200, "the index over aid must find the row");

    // tpcb command 5: UPDATE by the declared key.
    fx.client
        .execute(
            "UPDATE pbalter SET abalance = abalance + 5 WHERE aid = 2",
            &[],
        )
        .await
        .unwrap_or_else(|e| panic!("UPDATE by the declared key must not be refused: {e}"));

    let after = fx
        .client
        .query("SELECT abalance FROM pbalter WHERE aid = 2", &[])
        .await
        .expect("read back after the update");
    assert_eq!(
        after[0].get::<_, i32>(0),
        205,
        "the UPDATE must hit the row the index names"
    );

    // The rows the predicate did NOT name are untouched — values, not counts.
    let sibling = fx
        .client
        .query("SELECT abalance FROM pbalter WHERE aid = 7", &[])
        .await
        .expect("read the sibling row");
    assert_eq!(
        sibling[0].get::<_, i32>(0),
        700,
        "the row not named by the predicate must not change"
    );
}

/// User ruling (2026-10-11): a WHERE on a column with NO index still WORKS — it falls back
/// to a scan rather than being refused. The scan must also still APPLY the predicate: one
/// that skipped it would rewrite every row, so the sibling row is asserted here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_where_on_a_column_with_no_index_falls_back_to_a_filtering_scan() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE pbscan (aid integer, abalance integer)")
        .await
        .expect("a PK-less CREATE TABLE executes");
    fx.client
        .batch_execute("INSERT INTO pbscan (aid, abalance) VALUES (1, 100), (2, 200)")
        .await
        .expect("rows land");

    // No ALTER: `aid` has no index at all, so nothing can address the row but a scan.
    let selected = fx
        .client
        .query("SELECT abalance FROM pbscan WHERE aid = 2", &[])
        .await
        .unwrap_or_else(|e| panic!("SELECT with no index must be served by a scan: {e}"));
    assert_eq!(
        selected.len(),
        1,
        "the scan must apply the predicate, not return every row"
    );
    assert_eq!(
        selected[0].get::<_, i32>(0),
        200,
        "the scanned row is the one named"
    );

    // The same fallback must serve DML — a refusal is not an option.
    fx.client
        .execute(
            "UPDATE pbscan SET abalance = abalance + 5 WHERE aid = 2",
            &[],
        )
        .await
        .unwrap_or_else(|e| panic!("UPDATE with no index must not be refused: {e}"));

    let sibling = fx
        .client
        .query("SELECT abalance FROM pbscan WHERE aid = 1", &[])
        .await
        .expect("read the sibling");
    assert_eq!(
        sibling[0].get::<_, i32>(0),
        100,
        "a non-indexed UPDATE must not touch rows the predicate did not name"
    );
}

/// The DELETE twin of the declared-key UPDATE.
///
/// LABEL, honestly: this was written AFTER the implementation landed, so it is a regression
/// guard and not a red. The behaviour it pins was `0A000` before the change — the UPDATE twin
/// failed on exactly the same gate (`query.rs:3653` for DELETE, `:3226` for UPDATE), so the
/// pre-fix outcome is evidenced rather than assumed. To make it a true red, revert the
/// `execute_delete` half alone and watch this fail.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_by_the_declared_key_removes_exactly_that_row() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE pbdel (aid integer, abalance integer)")
        .await
        .expect("a PK-less CREATE TABLE executes");
    fx.client
        .batch_execute("INSERT INTO pbdel (aid, abalance) VALUES (1, 100), (2, 200), (7, 700)")
        .await
        .expect("rows land");
    fx.client
        .batch_execute("ALTER TABLE pbdel ADD PRIMARY KEY (aid)")
        .await
        .expect("ALTER ADD PRIMARY KEY executes");
    await_index_current(&fx, "pbdel", "pbdel_pkey").await;

    fx.client
        .execute("DELETE FROM pbdel WHERE aid = 2", &[])
        .await
        .unwrap_or_else(|e| panic!("DELETE by the declared key must not be refused: {e}"));

    // Values, not a count: the SURVIVING identities are what a wrong-row delete cannot fake.
    let survivors = fx
        .client
        .query("SELECT aid FROM pbdel", &[])
        .await
        .expect("read the survivors");
    let mut ids: Vec<i32> = survivors.iter().map(|r| r.get::<_, i32>(0)).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![1, 7],
        "exactly the row the predicate named is gone"
    );
}

/// Invariants for tpcb's statements, stated BEFORE the assertions. Each must hold AFTER the
/// statement runs — not merely "the statement returned no error", which is the check that
/// let a live UPDATE pass: it returned in 0 s, logged no error, and changed nothing.
///
///  I1  a load that reports success lands EVERY row: `count(*)` is exactly N. (Live at
///      scale 10 the census was exactly 1000000|100|10, so the invariant is measured.)
///  I2  a point lookup by the DECLARED key returns the named row, compared by VALUE — the
///      key must address the row, not a prefix of the table.
///  I3  that lookup does NOT fall back to a scan. The observable is the warning
///      `ferrosa_postgres::query` emits when it scans — the loud log added for exactly this
///      purpose — so its ABSENCE is evidence the index was used. Paired with a POSITIVE
///      CONTROL below, without which the absence assertion would be vacuous.
///  I4  after `UPDATE ... WHERE <declared key> = k`, reading k back returns the UPDATED
///      value and every other row is unchanged (identity, never a count).
#[test]
fn the_tpcb_statement_invariants_hold_after_each_statement() {
    let test_name = "the_tpcb_statement_invariants_hold_after_each_statement";
    with_captured_logs(test_name, |logs| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build runtime");
        runtime.block_on(async {
            let fx = start().await;

            // I1 — the load must land every row, at test scale.
            const N: i64 = 64;
            fx.client
                .batch_execute("CREATE TABLE inv (aid integer, abalance integer)")
                .await
                .expect("a PK-less CREATE TABLE executes");
            for aid in 1..=N {
                fx.client
                    .execute(
                        "INSERT INTO inv (aid, abalance) VALUES ($1, $2)",
                        &[&(aid as i32), &100i32],
                    )
                    .await
                    .expect("row lands");
            }
            let counted: i64 = fx
                .client
                .query_one("SELECT count(*) FROM inv", &[])
                .await
                .expect("count(*) is queryable")
                .get(0);
            assert_eq!(counted, N, "I1: every inserted row must be countable");

            // I6 (strengthened here): the `count` column is advertised as int8,
            // so the `i64` read above deserializes — asserted directly on the wire
            // OID, not inferred from the cast succeeding.
            let typed = fx
                .client
                .query_one("SELECT count(*) FROM inv", &[])
                .await
                .expect("count(*) is queryable for its type");
            assert_eq!(
                typed.columns()[0].type_(),
                &Type::INT8,
                "I6: count(*) must be advertised as int8 (a client reads i64)"
            );

            // The declared key arrives by ALTER: `aid` becomes a SECONDARY index and the
            // storage key stays the synthetic `_sys_ck_`.
            fx.client
                .batch_execute("ALTER TABLE inv ADD PRIMARY KEY (aid)")
                .await
                .expect("ALTER ADD PRIMARY KEY executes");
            await_index_current(&fx, "inv", "inv_pkey").await;

            // I2 + I3 — the row comes back, and it comes back through the index.
            let read: i32 = fx
                .client
                .query_one("SELECT abalance FROM inv WHERE aid = 42", &[])
                .await
                .expect("I2: the named row must come back")
                .get(0);
            assert_eq!(
                read, 100,
                "I2: the lookup must return the row the key names"
            );
            assert!(
                !logs.text().contains("names no indexed column"),
                "I3: a lookup by the declared key must not scan. captured:\n{}",
                logs.text()
            );

            // I4 — the update takes effect, and only on the named row.
            fx.client
                .execute("UPDATE inv SET abalance = abalance + 5 WHERE aid = 42", &[])
                .await
                .expect("I4: UPDATE by the declared key must not be refused");
            let after: i32 = fx
                .client
                .query_one("SELECT abalance FROM inv WHERE aid = 42", &[])
                .await
                .expect("read back after the update")
                .get(0);
            assert_eq!(
                after, 105,
                "I4: the UPDATE must be visible when the row is read back"
            );
            let sibling: i32 = fx
                .client
                .query_one("SELECT abalance FROM inv WHERE aid = 43", &[])
                .await
                .expect("read the sibling")
                .get(0);
            assert_eq!(
                sibling, 100,
                "I4: rows the predicate did not name must be unchanged"
            );

            // POSITIVE CONTROL for I3: the same capture, on a column with NO index, MUST see
            // the warning. Without this, "the warning was absent" proves nothing about the
            // index — it would also be absent if the capture were broken.
            fx.client
                .batch_execute("CREATE TABLE inv2 (aid integer, abalance integer)")
                .await
                .expect("a PK-less CREATE TABLE executes");
            fx.client
                .execute("INSERT INTO inv2 (aid, abalance) VALUES (1, 100)", &[])
                .await
                .expect("row lands");
            fx.client
                .execute("UPDATE inv2 SET abalance = abalance + 5 WHERE aid = 1", &[])
                .await
                .expect("a non-indexed UPDATE must not be refused");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while std::time::Instant::now() < deadline
                && !logs.text().contains("names no indexed column")
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(
                logs.text().contains("names no indexed column"),
                "positive control: a non-indexed WHERE MUST log the scan warning, otherwise \
                 I3's absence assertion is vacuous. captured:\n{}",
                logs.text()
            );
        });
    });
}
/// A `MakeWriter` that collects everything logged into a shared buffer, so a test can
/// assert a warning was actually emitted. The same pattern ferrosa-cql's router tests and
/// ferrosa-storage's engine tests use for their scan/index warnings.
#[derive(Clone, Default)]
struct CapturedLogs(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl CapturedLogs {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
    type Writer = Self;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Isolate each capture from the test harness's other subscribers and callsites.
/// In tracing-core 0.1.36, the single-dispatch registration fast path consults the
/// emitting thread's default. A first use on an unsubscribed thread can cache
/// `Interest::never()` even while another thread has a scoped capture installed.
/// A dedicated child with a global default covers every server task and first use.
fn with_captured_logs(test_name: &str, test: impl FnOnce(CapturedLogs)) {
    const CHILD: &str = "FERROSA_PG_DDL_LOG_CAPTURE_CHILD";
    if std::env::var(CHILD).as_deref() == Ok(test_name) {
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber)
            .expect("one global subscriber per capture child");
        test(logs);
    } else {
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
            .env(CHILD, test_name)
            .output()
            .expect("run isolated log capture");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stdout.contains("running 1 test"),
            "isolated capture {test_name} failed ({}):\n{stdout}\n{stderr}",
            output.status
        );
    }
}

/// Force the first-use interleaving that broke the SQL warning capture, then
/// verify that an overlapping thread-local subscriber neither steals nor leaks events.
#[test]
fn log_capture_survives_unsubscribed_first_use_and_concurrent_subscriber() {
    fn emit(label: &str) {
        tracing::warn!(label, "capture isolation control");
    }
    with_captured_logs(
        "log_capture_survives_unsubscribed_first_use_and_concurrent_subscriber",
        |logs| {
            std::thread::spawn(|| emit("first-use-without-local-subscriber"))
                .join()
                .expect("first-use thread");
            emit("capture-after-first-use");
            assert!(
                logs.text().contains("capture-after-first-use"),
                "an unsubscribed first use must not disable later capture: {}",
                logs.text()
            );
            assert!(logs.text().contains("first-use-without-local-subscriber"));

            let competing_logs = CapturedLogs::default();
            let ready = std::sync::Barrier::new(2);
            let done = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let subscriber = tracing_subscriber::fmt()
                        .with_writer(competing_logs.clone())
                        .with_max_level(tracing::Level::WARN)
                        .with_ansi(false)
                        .finish();
                    tracing::subscriber::with_default(subscriber, || {
                        emit("competing-subscriber-only");
                        ready.wait();
                        done.wait();
                    });
                });
                ready.wait();
                emit("capture-during-competing-subscriber");
                done.wait();
            });
            assert!(logs.text().contains("capture-during-competing-subscriber"));
            assert!(!logs.text().contains("competing-subscriber-only"));
            assert!(competing_logs.text().contains("competing-subscriber-only"));
            assert!(!competing_logs
                .text()
                .contains("capture-during-competing-subscriber"));
        },
    );
}

/// User ruling (2026-10-11): the scan fallback that serves the previous test must be
/// LOGGED LOUDLY, never silent. A silent fallback hides a missing or unusable index
/// behind a result that looks the same, so this pins the warning on the real statement
/// path: it boots a server under a capturing subscriber and asserts that an UPDATE whose
/// WHERE names no indexed column emits a warning that names the table.
///
/// Runs in its own process with a global subscriber: a thread-local subscriber cannot
/// isolate tracing's process-wide callsite interest cache from concurrent tests.
#[test]
fn a_scan_fallback_is_logged_loudly() {
    with_captured_logs("a_scan_fallback_is_logged_loudly", |logs| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build runtime");
        runtime.block_on(async {
            let fx = start().await;
            fx.client
                .batch_execute("CREATE TABLE pbscanlog (aid integer, abalance integer)")
                .await
                .expect("a PK-less CREATE TABLE executes");
            fx.client
                .batch_execute("INSERT INTO pbscanlog (aid, abalance) VALUES (1, 100), (2, 200)")
                .await
                .expect("rows land");
            // No ALTER: `aid` has no index, so this must scan — and say so.
            fx.client
                .execute(
                    "UPDATE pbscanlog SET abalance = abalance + 5 WHERE aid = 2",
                    &[],
                )
                .await
                .expect("UPDATE with no index must not be refused");

            // CandidateContext::rows emits the warning synchronously before the
            // UPDATE response. Awaiting execute is the synchronization boundary.
        });

        let captured = logs.text();
        assert!(
            captured.contains("pbscanlog"),
            "the scan fallback must be logged LOUDLY and name the table it scanned. \
         --- captured warnings ---\n{captured}"
        );
        assert!(
            captured.contains("full scan"),
            "the warning must say the statement is streaming a full scan with filtering. \
         --- captured warnings ---\n{captured}"
        );
    });
}

/// I6 — `count(*)` MUST be reported and encoded as `int8` (PostgreSQL's own type
/// for `count()`), so a client reading `i64` deserializes it.
///
/// RED before the fix: the front end derived `count` as `int4` (OID 23), so
/// tokio-postgres refused the value with `WrongType { postgres: Int4, rust:
/// "i64" }` — a client could not read a `count(*)` at all. The advertised OID is
/// the whole contract a client deserializes against, so it is asserted directly
/// rather than inferred from the cast succeeding.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn count_star_is_reported_and_encoded_as_int8() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE cnt (aid integer)")
        .await
        .expect("a PK-less CREATE TABLE executes");
    fx.client
        .batch_execute("INSERT INTO cnt (aid) VALUES (1), (2), (3)")
        .await
        .expect("rows land");

    let row = fx
        .client
        .query_one("SELECT count(*) FROM cnt", &[])
        .await
        .expect("count(*) is queryable");
    let column = &row.columns()[0];
    assert_eq!(column.name(), "count");
    assert_eq!(
        column.type_(),
        &Type::INT8,
        "I6: count(*) must be advertised as int8, not {}",
        column.type_()
    );
    assert_eq!(column.type_().oid(), 20, "I6: int8 is OID 20");
    // The client reads in the type the advertised OID names.
    let n: i64 = row.get(0);
    assert_eq!(n, 3, "I6: a client reading i64 must deserialize the count");
}

/// I7 — a computed/aggregate column is the GENERAL case. The invariant is not
/// "count(*) is int8"; it is that every DERIVED column's advertised OID is
/// PostgreSQL's RESULT type for that aggregate, and that OID is the type its
/// bytes are encoded as, so a client reading the matching Rust type
/// deserializes. This SELECT derives several distinct aggregates through the
/// SAME derivation path (`ferrosa_sql::plan::aggregate_column`), so a
/// special-case fix for `count` alone would leave the rest unchecked.
///
/// Derived here, matching PostgreSQL exactly: `count(*)` -> int8;
/// `min`/`max` over an `integer` argument -> int4 (the argument's engine type);
/// `sum(integer)` -> int8 (PostgreSQL widens an int4 sum to int8). Each is read
/// back with the Rust type its advertised OID names — the deserialization only
/// succeeds if the OID and the bytes agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derived_columns_advertise_the_oid_their_bytes_carry() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE aggd (aid integer, abalance integer)")
        .await
        .expect("a PK-less CREATE TABLE executes");
    fx.client
        .batch_execute("INSERT INTO aggd (aid, abalance) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("rows land");

    let row = fx
        .client
        .query_one(
            "SELECT count(*), min(aid), max(aid), sum(abalance) FROM aggd",
            &[],
        )
        .await
        .expect("derived columns are queryable");
    let columns = row.columns();
    let expected = [
        ("count", Type::INT8),
        ("min", Type::INT4),
        ("max", Type::INT4),
        ("sum", Type::INT8),
    ];
    assert_eq!(columns.len(), expected.len());
    for (i, (name, want)) in expected.iter().enumerate() {
        assert_eq!(columns[i].name(), *name, "column {i}");
        assert_eq!(
            columns[i].type_(),
            want,
            "I7: derived column {i} ({name}) must be advertised as {want}, not {}",
            columns[i].type_()
        );
    }
    // A client deserializes each column on the strength of its advertised OID.
    assert_eq!(row.get::<_, i64>(0), 3, "count");
    assert_eq!(row.get::<_, i32>(1), 1, "min");
    assert_eq!(row.get::<_, i32>(2), 3, "max");
    // sum(integer) is int8 in PostgreSQL: read back as i64.
    assert_eq!(row.get::<_, i64>(3), 60, "sum");
}

/// The raw bytes of a result column, whatever its type: what a binary-format
/// client receives before it decodes anything.
struct RawBytes(Vec<u8>);

impl<'a> tokio_postgres::types::FromSql<'a> for RawBytes {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(RawBytes(raw.to_vec()))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

/// A parameter sent in TEXT format under whatever type the statement declares,
/// as a driver that sends every parameter as text does.
#[derive(Debug)]
struct TextParam(&'static str);

impl tokio_postgres::types::ToSql for TextParam {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(tokio_postgres::types::IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    fn encode_format(&self, _: &Type) -> tokio_postgres::types::Format {
        tokio_postgres::types::Format::Text
    }

    tokio_postgres::types::to_sql_checked!();
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// I6b / t_fc9f020a — a `numeric` result is sent in binary as PostgreSQL's
/// `numeric_send` bytes: a numeric column, and the aggregates PostgreSQL types
/// as `numeric` (`sum(bigint)`, `avg(integer)`), whose engine values are an
/// integer and a float. tokio-postgres asks for every result column in binary.
/// The expected bytes were taken from PostgreSQL 16 (`numeric_send(x)`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numeric_results_are_sent_in_binary_as_postgresql_does() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE numagg (aid bigint, aval integer, amount numeric)")
        .await
        .expect("a PK-less CREATE TABLE executes");
    fx.client
        .batch_execute(
            "INSERT INTO numagg (aid, aval, amount) VALUES (1, 10, 0), (2, 20, 1.5), \
             (3, 30, -12345.678), (4, 40, 0.00000123), (5, 50, 10000), (6, 60, NULL)",
        )
        .await
        .expect("rows land");

    let rows = fx
        .client
        .query("SELECT amount FROM numagg ORDER BY aid", &[])
        .await
        .expect("a numeric column is readable in binary");
    let got: Vec<Option<String>> = rows
        .iter()
        .map(|r| r.get::<_, Option<RawBytes>>(0).map(|b| hex(&b.0)))
        .collect();
    let want = [
        Some("0000000000000000"),
        Some("000200000000000100011388"),
        Some("0003000140000003000109291a7c"),
        Some("0001fffe00000008007b"),
        Some("00010001000000000001"),
        None,
    ];
    assert_eq!(got, want.map(|w| w.map(str::to_string)), "numeric column");

    // 1 + ... + 6 = 21.
    let sum = numeric_result(&fx, "SELECT sum(aid) FROM numagg").await;
    assert_eq!(hex(&sum), "00010000000000000015", "sum(bigint)");
    // avg(10..60) = 35. PostgreSQL sends 00010000000000100023: display scale 16
    // (35.0000000000000000). The engine computes avg in floating point and shows
    // it as 35 (t_a64dd303), so the display scale (bytes 6..8) is not compared;
    // the value is.
    let avg = numeric_result(&fx, "SELECT avg(aval) FROM numagg").await;
    let pg = "00010000000000100023";
    assert_eq!(
        (hex(&avg[..6]), hex(&avg[8..])),
        (pg[..12].to_string(), pg[16..].to_string()),
        "avg(integer): {}",
        hex(&avg)
    );
}

/// The one value of a one-column, one-row query whose column is `numeric`.
async fn numeric_result(fx: &Fixture, sql: &str) -> Vec<u8> {
    let row = fx
        .client
        .query_one(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    assert_eq!(row.columns()[0].type_(), &Type::NUMERIC, "{sql}");
    row.get::<_, RawBytes>(0).0
}

/// t_3af9adf9 — a `timestamp` parameter in text format may be ISO 8601: a `T`
/// separator and a zone. PostgreSQL reads the wall clock and ignores the zone
/// for `timestamp` (checked on PostgreSQL 16).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_iso_8601_timestamp_parameter_is_accepted() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE stamps (id bigint, at timestamp)")
        .await
        .expect("a PK-less CREATE TABLE executes");
    let insert = fx
        .client
        .prepare_typed(
            "INSERT INTO stamps (id, at) VALUES ($1, $2)",
            &[Type::INT8, Type::TIMESTAMP],
        )
        .await
        .expect("the INSERT prepares");
    let cases = [
        ("2024-02-29T01:02:03.500Z", "2024-02-29 01:02:03.5"),
        ("2026-12-11 10:00:00+00", "2026-12-11 10:00:00"),
        ("2026-12-11T10:00:00+05:30", "2026-12-11 10:00:00"),
        ("2026-12-11T10:00:00", "2026-12-11 10:00:00"),
    ];
    for (id, (text, _)) in cases.iter().enumerate() {
        fx.client
            .execute(&insert, &[&(id as i64), &TextParam(text)])
            .await
            .unwrap_or_else(|e| panic!("{text}: {e:?}"));
    }
    let shown: Vec<String> = fx
        .client
        .simple_query("SELECT at FROM stamps ORDER BY id")
        .await
        .expect("the rows read back")
        .into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(shown, cases.map(|(_, s)| s));
}

/// t_f0ec1444 — `pg_sleep(seconds)` sleeps, then returns `void` (OID 2278): a
/// non-NULL value whose text and binary forms are both empty. It is strict, so
/// `pg_sleep(NULL)` is NULL; a negative or NaN duration returns at once
/// (checked on PostgreSQL 16).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_sleep_sleeps_and_returns_void() {
    let fx = start().await;
    let began = std::time::Instant::now();
    let row = fx
        .client
        .query_one("SELECT pg_sleep(0.2)", &[])
        .await
        .expect("pg_sleep runs");
    assert!(
        began.elapsed() >= Duration::from_millis(200),
        "pg_sleep(0.2) returned after {:?}",
        began.elapsed()
    );
    assert_eq!(row.columns()[0].name(), "pg_sleep");
    assert_eq!(row.columns()[0].type_().oid(), 2278, "void");
    let value = row.get::<_, Option<RawBytes>>(0).expect("void is not NULL");
    assert!(value.0.is_empty(), "void has no bytes: {:?}", value.0);

    let shown: Vec<Option<String>> = fx
        .client
        .simple_query("SELECT pg_sleep(-1), pg_sleep('NaN'), pg_sleep(NULL)")
        .await
        .expect("pg_sleep runs in text")
        .into_iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => {
                Some((0..3).map(|i| r.get(i).map(str::to_string)).collect())
            }
            _ => None,
        })
        .expect("one row");
    assert_eq!(shown, [Some(String::new()), Some(String::new()), None]);
}

/// The text of each column of the first row a simple query returns.
async fn first_row_text(fx: &Fixture, sql: &str) -> Vec<Option<String>> {
    fx.client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect())
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("{sql}: no row"))
}

/// t_522dfd58 — `date` and `time` values arrive as TEXT (an untyped literal, a
/// COPY cell) and compare with an untyped literal, as PostgreSQL reads them. The
/// smoke's COPY into a table with a date column failed with `no text form is
/// implemented for column type Date`, leaving the table empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_and_time_text_round_trips_through_insert_copy_and_where() {
    use futures::SinkExt;
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE days (id bigint, d date, t time, ts timestamp)")
        .await
        .expect("a PK-less CREATE TABLE executes");
    fx.client
        .batch_execute(
            "INSERT INTO days (id, d, t, ts) VALUES \
             (1, '2024-02-29', '10:30:00.25', '2024-02-29 01:02:03')",
        )
        .await
        .expect("an untyped date/time literal is stored");
    let sink = fx
        .client
        .copy_in("COPY days (id, d, t, ts) FROM STDIN")
        .await
        .expect("COPY starts");
    let mut sink = Box::pin(sink);
    sink.send(bytes::Bytes::from_static(
        b"2\t2025-07-15\t23:59:59\t2025-07-15 12:00:00\n",
    ))
    .await
    .expect("COPY payload is sent");
    let copied = sink
        .as_mut()
        .finish()
        .await
        .expect("COPY of date/time text lands");
    assert_eq!(copied, 1);

    assert_eq!(
        first_row_text(&fx, "SELECT d, t, ts FROM days WHERE id = 1").await,
        [
            Some("2024-02-29".to_string()),
            Some("10:30:00.25".to_string()),
            Some("2024-02-29 01:02:03".to_string()),
        ]
    );
    assert_eq!(
        first_row_text(
            &fx,
            "SELECT count(*) FROM days WHERE d >= '2025-07-10' AND d <= '2025-07-20'"
        )
        .await,
        [Some("1".to_string())]
    );
}

/// The SQLSTATE, message, detail and constraint of a statement that must fail.
fn db_error<T: std::fmt::Debug>(
    what: &str,
    result: Result<T, tokio_postgres::Error>,
) -> [Option<String>; 4] {
    let err = result.expect_err(what);
    let db = err
        .as_db_error()
        .unwrap_or_else(|| panic!("{what}: not a server error: {err:?}"));
    [
        Some(db.code().code().to_string()),
        Some(db.message().to_string()),
        db.detail().map(str::to_string),
        db.constraint().map(str::to_string),
    ]
}

/// The `[code, message, detail, constraint]` PostgreSQL 17 sends for a duplicate key.
fn unique_violation(table: &str, key: &str) -> [Option<String>; 4] {
    [
        Some("23505".to_string()),
        Some(format!(
            "duplicate key value violates unique constraint \"{table}_pkey\""
        )),
        Some(format!("Key {key} already exists.")),
        Some(format!("{table}_pkey")),
    ]
}

/// t_ffc81e6e — an INSERT whose primary key already exists raises 23505 and
/// leaves the row as it was. A plain INSERT used to overwrite it, which loses
/// data for any client that relies on first-writer-wins. Expected errors and
/// rows are PostgreSQL 17's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inserting_an_existing_primary_key_is_a_unique_violation() {
    use futures::SinkExt;
    let fx = start().await;
    for sql in [
        "CREATE TABLE cov_kv (k text PRIMARY KEY, v integer DEFAULT 0, note text)",
        "INSERT INTO cov_kv (k, v) VALUES ('a', 1)",
        "CREATE TABLE ck2 (a integer, b integer, v integer, PRIMARY KEY (a, b))",
        "INSERT INTO ck2 (a, b, v) VALUES (1, 1, 1), (1, 2, 2)",
        "CREATE TABLE nokey (x integer)",
    ] {
        fx.client
            .batch_execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    let v_of = |k: &'static str| {
        let sql = format!("SELECT count(*), max(v) FROM cov_kv WHERE k = '{k}'");
        let fx = &fx;
        async move { first_row_text(fx, &sql).await }
    };
    let row = |n: &str, v: Option<&str>| vec![Some(n.to_string()), v.map(str::to_string)];

    let dup = fx
        .client
        .batch_execute("INSERT INTO cov_kv (k, v) VALUES ('a', 9)")
        .await;
    assert_eq!(
        db_error("a second 'a'", dup),
        unique_violation("cov_kv", "(k)=(a)")
    );
    assert_eq!(v_of("a").await, row("1", Some("1")), "the first row stands");

    // A statement is all or nothing: the fresh 'c' is not written either.
    let mixed = fx
        .client
        .batch_execute("INSERT INTO cov_kv (k, v) VALUES ('c', 3), ('a', 5)")
        .await;
    assert_eq!(
        db_error("'c' then 'a'", mixed),
        unique_violation("cov_kv", "(k)=(a)")
    );
    assert_eq!(v_of("c").await, row("0", None));
    assert_eq!(v_of("a").await, row("1", Some("1")));

    // A key repeated inside one statement conflicts with itself.
    let twice = fx
        .client
        .batch_execute("INSERT INTO cov_kv (k, v) VALUES ('b', 1), ('b', 2)")
        .await;
    assert_eq!(
        db_error("'b' twice", twice),
        unique_violation("cov_kv", "(k)=(b)")
    );
    assert_eq!(v_of("b").await, row("0", None));

    // A composite key names every column.
    let composite = fx
        .client
        .batch_execute("INSERT INTO ck2 (a, b, v) VALUES (1, 2, 9)")
        .await;
    assert_eq!(
        db_error("(1, 2) again", composite),
        unique_violation("ck2", "(a, b)=(1, 2)")
    );
    assert_eq!(
        first_row_text(&fx, "SELECT v FROM ck2 WHERE a = 1 AND b = 2").await,
        [Some("2".to_string())]
    );

    // COPY is an INSERT too.
    let sink = fx
        .client
        .copy_in("COPY cov_kv (k, v) FROM STDIN")
        .await
        .expect("COPY starts");
    let mut sink = Box::pin(sink);
    sink.send(bytes::Bytes::from_static(b"a\t7\n"))
        .await
        .expect("COPY payload is sent");
    let copied = sink.as_mut().finish().await;
    assert_eq!(
        db_error("COPY of 'a'", copied),
        unique_violation("cov_kv", "(k)=(a)")
    );
    assert_eq!(v_of("a").await, row("1", Some("1")));

    // Not a conflict: ON CONFLICT takes the row, a deleted key is free again, and
    // a table with no primary key keeps duplicates.
    for sql in [
        "INSERT INTO cov_kv (k, v) VALUES ('a', 100) ON CONFLICT (k) DO NOTHING",
        "INSERT INTO cov_kv (k, v) VALUES ('d', 4)",
        "DELETE FROM cov_kv WHERE k = 'd'",
        "INSERT INTO cov_kv (k, v) VALUES ('d', 5)",
        "INSERT INTO nokey (x) VALUES (1), (1)",
        "INSERT INTO nokey (x) VALUES (1)",
    ] {
        fx.client
            .batch_execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    assert_eq!(v_of("a").await, row("1", Some("1")));
    assert_eq!(v_of("d").await, row("1", Some("5")));
    assert_eq!(
        first_row_text(&fx, "SELECT count(*) FROM nokey").await,
        [Some("3".to_string())]
    );
}

/// t_f18876d4 — a `numeric` column compares with an integer, bigint, float or
/// another numeric BY VALUE.
///
/// PostgreSQL has one numeric comparison domain, so `WHERE n = 1` matches a row
/// whose `numeric` holds `1`, and `WHERE n > 2` excludes `1.99`. Ferrosa's
/// `Value::sql_cmp` had no `Numeric`/`Int` or `Numeric`/`Float` arm, so both were
/// UNKNOWN, the predicate was false, and the query returned NO ROWS — a silent
/// wrong answer rather than an error.
///
/// RED as written: every `assert_eq!(rows, …)` below holds only once the two arms
/// exist. It fails on the VALUES the caller reads back, at the wire, not on a
/// missing symbol.
#[tokio::test]
async fn a_numeric_column_compares_with_an_integer_by_value() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE nn (id int PRIMARY KEY, n numeric)")
        .await
        .expect("CREATE TABLE nn executes");
    fx.client
        .batch_execute("INSERT INTO nn (id, n) VALUES (1, 1.00), (2, 1.99), (3, 2.00), (4, 500.25)")
        .await
        .expect("seed nn");

    let ids = |rows: Vec<tokio_postgres::Row>| -> Vec<i32> {
        let mut v: Vec<i32> = rows.iter().map(|r| r.get::<_, i32>(0)).collect();
        v.sort_unstable();
        v
    };

    // Equality against an integer literal.
    let rows = fx
        .client
        .query("SELECT id FROM nn WHERE n = 1", &[])
        .await
        .expect("n = 1");
    assert_eq!(ids(rows), vec![1], "numeric 1.00 equals the integer 1");

    // Ordering against an integer literal.
    let rows = fx
        .client
        .query("SELECT id FROM nn WHERE n > 2", &[])
        .await
        .expect("n > 2");
    // 2.00 is NOT greater than 2: a numeric with the same value compares Equal,
    // so only 500.25 matches. (This expectation was wrong on the first write, and
    // the code was right.)
    assert_eq!(ids(rows), vec![4], "only 500.25 exceeds 2");

    // Ordering against a float literal: 1.99 < 2.0, and the float must not be
    // rounded into equality with it.
    let rows = fx
        .client
        .query("SELECT id FROM nn WHERE n < 2.0", &[])
        .await
        .expect("n < 2.0");
    assert_eq!(ids(rows), vec![1, 2]);

    // Against a negative float, and against a bigint beyond f64's exact range.
    let rows = fx
        .client
        .query("SELECT id FROM nn WHERE n > -0.5", &[])
        .await
        .expect("n > -0.5");
    assert_eq!(ids(rows), vec![1, 2, 3, 4]);
    let rows = fx
        .client
        .query("SELECT id FROM nn WHERE n < 9007199254740993", &[])
        .await
        .expect("n < 2^53+1");
    assert_eq!(
        ids(rows),
        vec![1, 2, 3, 4],
        "a bigint beyond 2^53 must not be rounded down into the rows' range"
    );

    // A numeric compared with a numeric still works, and the column's own
    // declared scale does not change the comparison.
    let rows = fx
        .client
        .query("SELECT id FROM nn WHERE n = 2.00", &[])
        .await
        .expect("n = 2.00");
    assert_eq!(ids(rows), vec![3]);
}

/// t_176d4426 — a scalar subquery's output column is named after the inner
/// select's column, not `?column?`.
///
/// PostgreSQL names `(SELECT max(amount) FROM ro ...)` as `max`, because the
/// subquery's output column already has that name and an unaliased expression
/// inherits it. Ferrosa named it `?column?`, so a driver reading the record by key
/// — which is how psql and every typed client display it — saw the wrong name.
///
/// RED as written: the `columns[0].name` assertion fails, and it fails on the value
/// the caller reads back, not on a symbol this change adds.
#[tokio::test]
async fn a_scalar_subquery_is_named_after_the_inner_column() {
    let fx = start().await;
    fx.client
        .batch_execute(
            "CREATE TABLE ro (id integer PRIMARY KEY, customer_id integer, amount numeric)",
        )
        .await
        .expect("CREATE TABLE ro");
    fx.client
        .batch_execute("INSERT INTO ro (id, customer_id, amount) VALUES (13, 3, 42.00)")
        .await
        .expect("seed ro");

    let rows = fx
        .client
        .query(
            "SELECT (SELECT max(amount) FROM ro o WHERE o.customer_id = 3)",
            &[],
        )
        .await
        .expect("scalar subquery");
    let columns = rows[0].columns();
    assert_eq!(
        columns[0].name(),
        "max",
        "an unaliased scalar subquery inherits the inner select's column name"
    );

    // The value is still the aggregate's. Read through `CAST(... AS text)` so the
    // assertion is about the number, not about tokio-postgres' numeric decoder.
    let rows = fx
        .client
        .query(
            "SELECT CAST((SELECT max(amount) FROM ro o WHERE o.customer_id = 3) AS text)",
            &[],
        )
        .await
        .expect("scalar subquery as text");
    assert_eq!(
        rows[0].get::<_, Option<String>>(0).as_deref(),
        Some("42"),
        "max(amount) is 42.00"
    );

    // An explicit alias still wins.
    let rows = fx
        .client
        .query(
            "SELECT (SELECT max(amount) FROM ro o WHERE o.customer_id = 3) AS peak",
            &[],
        )
        .await
        .expect("aliased scalar subquery");
    assert_eq!(rows[0].columns()[0].name(), "peak");
}

/// t_32ad6b5f — `char(n)` is blank-padded to n on read, and on write.
///
/// PostgreSQL stores and returns `character(n)` blank-padded to n: `'ab'` in a
/// `char(4)` column reads back `'ab  '`. Ferrosa stored `char(n)` as `varchar(n)`
/// and dropped `n` entirely at DDL, so the column was indistinguishable from
/// `text` and `'ab'` read back `'ab'`.
///
/// This is option B: the declared width is recorded, and padding is applied on
/// BOTH write and read, so a stored value and a returned value agree — `'ab'` and
/// `'ab  '` therefore compare and index the same way, which is the whole point of a
/// fixed-width type.
///
/// RED as written: the read-back is `ab`, not `ab  `.
#[tokio::test]
async fn a_char_column_is_blank_padded_to_its_declared_width() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE rch (id int PRIMARY KEY, c char(4))")
        .await
        .expect("CREATE TABLE rch");
    fx.client
        .batch_execute("INSERT INTO rch (id, c) VALUES (1, 'ab')")
        .await
        .expect("insert short value");

    let rows = fx
        .client
        .query("SELECT c FROM rch WHERE id = 1", &[])
        .await
        .expect("read back");
    assert_eq!(
        rows[0].get::<_, Option<String>>(0).as_deref(),
        Some("ab  "),
        "char(4) blank-pads a short value to its declared width"
    );

    // A value that already fills the width is unchanged, and an over-long value is
    // an error in PostgreSQL rather than a silent truncation.
    fx.client
        .batch_execute("INSERT INTO rch (id, c) VALUES (2, 'abcd')")
        .await
        .expect("insert exact-width value");
    let rows = fx
        .client
        .query("SELECT c FROM rch WHERE id = 2", &[])
        .await
        .expect("read back exact");
    assert_eq!(rows[0].get::<_, Option<String>>(0).as_deref(), Some("abcd"));

    let too_long = fx
        .client
        .batch_execute("INSERT INTO rch (id, c) VALUES (3, 'abcde')")
        .await;
    assert!(
        too_long.is_err(),
        "a value longer than char(n) is refused, not silently truncated"
    );

    // Equality is judged on the padded value: 'ab' matches the stored 'ab  '.
    let rows = fx
        .client
        .query("SELECT id FROM rch WHERE c = 'ab'", &[])
        .await
        .expect("compare short literal");
    assert_eq!(
        rows.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>(),
        vec![1],
        "comparing against the unpadded literal still finds the padded row"
    );
}

#[tokio::test]
async fn information_schema_projects_declared_columns_and_tables() {
    let f = start().await;
    f.client
        .batch_execute(
            "CREATE TABLE order_items (id int PRIMARY KEY, amount numeric NOT NULL, placed date)",
        )
        .await
        .unwrap();
    let tables=f.client.query("SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_name='order_items'",&[]).await.unwrap();
    assert_eq!(tables.len(), 1);
    let cols=f.client.query("SELECT column_name,data_type,is_nullable FROM information_schema.columns WHERE table_schema='public' AND table_name='order_items' ORDER BY ordinal_position",&[]).await.unwrap();
    assert_eq!(
        cols.iter()
            .map(|r| (
                r.get::<_, &str>(0),
                r.get::<_, &str>(1),
                r.get::<_, &str>(2)
            ))
            .collect::<Vec<_>>(),
        [
            ("id", "integer", "NO"),
            ("amount", "numeric", "NO"),
            ("placed", "date", "YES")
        ]
    );
}

#[tokio::test]
async fn hnsw_indexes_are_physical_and_visible_after_commit() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE embeddings (id integer PRIMARY KEY, v vector(3))")
        .await
        .unwrap();
    fx.client
        .batch_execute(
            "INSERT INTO embeddings (id,v) VALUES (1,'[2,0,0]'),(2,'[10,10,0]'),(3,'[1,0.1,0]')",
        )
        .await
        .unwrap();
    let table = ferrosa_storage::TableId::new("public", "embeddings");
    fx.engine.flush(&table).unwrap();
    for (name, class, metric, id) in [
        ("hv_cos", "vector_cosine_ops", "cosine", 1i32),
        ("hv_ip", "vector_ip_ops", "dot_product", 2),
        ("hv_l2", "vector_l2_ops", "euclidean", 3),
    ] {
        let sql=format!("CREATE INDEX {name} ON embeddings USING hnsw (v {class}) WITH (m=16,ef_construction=64)");
        if name == "hv_ip" {
            fx.client.batch_execute("BEGIN").await.unwrap();
        }
        fx.client.batch_execute(&sql).await.unwrap();
        if name == "hv_ip" {
            assert!(!fx
                .engine
                .check_vector_indexes(&table, 0)
                .unwrap()
                .iter()
                .any(|c| c.index_name == name));
            fx.client.batch_execute("COMMIT").await.unwrap();
        }
        let snapshot = fx.schema.snapshot();
        let idx = snapshot
            .indexes
            .get(&("public".into(), "embeddings".into(), name.into()))
            .unwrap();
        assert_eq!(idx.index_type.to_string(), "vector");
        assert_eq!(idx.target_columns, ["v"]);
        assert_eq!(idx.options["similarity_function"], metric);
        assert_eq!(idx.options["method"], "hnsw");
        assert_eq!(idx.options["m"], "16");
        assert_eq!(idx.options["ef_construction"], "64");
        let hits = fx
            .engine
            .ann_search_partitions(&table, name, &[1., 0., 0.], 1, 16)
            .unwrap();
        assert_eq!(hits.len(), 1, "{class}");
        assert_eq!(hits[0].key.key.as_bytes(), id.to_be_bytes(), "{class}");
        assert!(fx
            .engine
            .check_vector_indexes(&table, 1)
            .unwrap()
            .iter()
            .any(|check| check.index_name == name && check.verify.pending == 0));
    }
    let list="SELECT c.relname FROM pg_class c JOIN pg_index i ON i.indexrelid=c.oid WHERE c.relname LIKE 'hv_%'";
    assert_eq!(fx.client.query(list, &[]).await.unwrap().len(), 3);
    fx.client
        .batch_execute("DROP INDEX hv_cos,hv_ip,hv_l2")
        .await
        .unwrap();
    assert!(fx
        .engine
        .check_vector_indexes(&table, 1)
        .unwrap()
        .is_empty());
    assert!(fx.client.query(list, &[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn hnsw_refuses_invalid_shapes_without_leaving_metadata() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE embeddings (id integer PRIMARY KEY,v vector(3))")
        .await
        .unwrap();
    for tail in [
        "(id vector_l2_ops)",
        "(v vector_unknown_ops)",
        "(v vector_ip_ops) WITH (m=8)",
        "(v vector_cosine_ops) WITH (ef_construction=64,ef_construction=64)",
        "(v)",
        "(v vector_l2_ops) WHERE id>0",
    ] {
        let sql = format!("CREATE INDEX bad ON embeddings USING hnsw {tail}");
        assert!(fx.client.batch_execute(&sql).await.is_err(), "{sql}");
    }
    assert!(fx.schema.snapshot().indexes.is_empty());
    fx.client
        .batch_execute(
            "BEGIN; CREATE INDEX bad ON embeddings USING hnsw (v vector_l2_ops); ROLLBACK",
        )
        .await
        .unwrap();
    assert!(fx.schema.snapshot().indexes.is_empty());
}

#[tokio::test]
async fn ivfflat_single_list_is_a_physical_full_precision_index() {
    let fx = start().await;
    fx.client
        .batch_execute("CREATE TABLE iv (id integer PRIMARY KEY, v vector(3))")
        .await
        .unwrap();
    fx.client
        .batch_execute("INSERT INTO iv(id,v) VALUES (1,'[1,0,0]'),(2,'[0,1,0]'),(3,'[5,1,4]')")
        .await
        .unwrap();
    let table = ferrosa_storage::TableId::new("public", "iv");
    fx.engine.flush(&table).unwrap();
    for bad in ["lists=0", "lists=1,lists=1", "m=16", "lists=-1"] {
        let sql = format!("CREATE INDEX bad ON iv USING ivfflat (v vector_l2_ops) WITH ({bad})");
        assert!(fx.client.batch_execute(&sql).await.is_err());
    }
    assert!(fx.schema.snapshot().indexes.is_empty());
    fx.client
        .batch_execute("CREATE INDEX iv_idx ON iv USING ivfflat (v vector_l2_ops) WITH (lists=1)")
        .await
        .unwrap();
    let snap = fx.schema.snapshot();
    let idx = &snap.indexes[&("public".into(), "iv".into(), "iv_idx".into())];
    assert_eq!(idx.options["method"], "ivfflat");
    assert_eq!(idx.options["lists"], "1");
    assert_eq!(
        format!(
            "{:?}",
            fx.engine.vector_index_method(&table, "iv_idx").unwrap()
        ),
        "IvfFlat"
    );
    let hits = fx
        .engine
        .ann_search_partitions(&table, "iv_idx", &[0., 0.8, 0.], 1, 1)
        .unwrap();
    assert_eq!(hits[0].key.key.as_bytes(), 2i32.to_be_bytes());
    let before = fx.engine.ivfflat_list_visits(&table).unwrap();
    let row = fx
        .client
        .query_one("SELECT id FROM iv ORDER BY v <-> '[0,0.8,0]' LIMIT 1", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i32>(0), 2);
    assert_eq!(fx.engine.ivfflat_list_visits(&table).unwrap() - before, 3);
    fx.client
        .batch_execute("DELETE FROM iv WHERE id=2")
        .await
        .unwrap();
    let row = fx
        .client
        .query_one("SELECT id FROM iv ORDER BY v <-> '[0,0.8,0]' LIMIT 1", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i32>(0), 1);
    fx.client.batch_execute("DROP INDEX iv_idx").await.unwrap();
    assert!(fx
        .engine
        .check_vector_indexes(&table, 1)
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn surface_private_table_reads_staged_rows_until_rollback_or_commit() {
    let fx = start().await;
    for finish in ["ROLLBACK", "COMMIT"] {
        fx.client
            .batch_execute("BEGIN; CREATE TABLE MixedCase (A INT, \"B\" INT)")
            .await
            .unwrap();
        let query = "SELECT A, \"B\" FROM MixedCase";
        let empty = fx.client.simple_query(query).await.unwrap();
        assert!(!empty
            .iter()
            .any(|x| matches!(x, tokio_postgres::SimpleQueryMessage::Row(_))));
        fx.client
            .batch_execute("INSERT INTO MixedCase VALUES (5,9), (8,10); UPDATE MixedCase SET a = 7 WHERE a = 5; DELETE FROM MixedCase WHERE a = 8")
            .await
            .unwrap();
        let rows = fx.client.simple_query(query).await.unwrap();
        let row = rows
            .iter()
            .find_map(|x| match x {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(row),
                _ => None,
            })
            .unwrap();
        assert_eq!(row.get("a"), Some("7"));
        assert_eq!(row.get("B"), Some("9"));
        assert!(!fx
            .schema
            .snapshot()
            .tables
            .contains_key(&("public".into(), "mixedcase".into())));
        fx.client.batch_execute(finish).await.unwrap();
    }
    let rows = fx
        .client
        .simple_query("SELECT a FROM mixedcase")
        .await
        .unwrap();
    assert!(rows.iter().any(
        |x| matches!(x, tokio_postgres::SimpleQueryMessage::Row(row) if row.get(0)==Some("7"))
    ));
}
