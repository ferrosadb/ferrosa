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

//! Live SCRAM handshake driven by a real Postgres driver (`tokio-postgres`),
//! in-process over loopback — no external infrastructure required. This
//! exercises the full random-nonce SCRAM-SHA-256 exchange and the run-time
//! parameter / ReadyForQuery sequence that the RFC-vector unit tests cannot.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ferrosa_postgres::handshake::VerifierStore;
use ferrosa_postgres::scram::ScramVerifier;
use ferrosa_postgres::{server, AccordAccess, QueryContext};
use ferrosa_schema::{
    AuthMethod, DeploymentMode, EnvSecretsProvider, PasswordHasher, PasswordPolicy,
    RateLimitConfig, Schema, SchemaConfig, TestAuditSink,
};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
};
use tokio::net::TcpListener;
use tokio_postgres::config::SslMode;
use tokio_postgres::{Config, NoTls};

struct OneRole {
    user: String,
    verifier: ScramVerifier,
}

/// A single superuser login with no limiter; `security_live.rs` covers the
/// schema-backed store and its limiter.
impl VerifierStore for OneRole {
    fn verifier(&self, user: &str) -> Option<ScramVerifier> {
        (user == self.user).then(|| self.verifier.clone())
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

fn dev_store() -> Arc<OneRole> {
    let salt = b"ferrosa-dev-salt";
    Arc::new(OneRole {
        user: "ferrosa_user".into(),
        verifier: ScramVerifier::from_password("devpass", salt, 4096),
    })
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

/// A minimal `QueryContext` over a temp engine and bare schema. The returned
/// `TempDir` guard must outlive the server (its `Drop` removes the data dir).
fn minimal_ctx() -> (Arc<QueryContext>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(engine_config(dir.path()), None).unwrap();
    let schema = Schema::new(schema_config()).expect("schema bootstraps");
    let ctx = Arc::new(QueryContext {
        procedural: Default::default(),
        cluster_read: Default::default(),
        engine: Arc::new(engine),
        schema: Arc::new(schema),
        default_schema: "public".into(),
        mvcc: Arc::new(ferrosa_postgres::MvccManager::default()),
        accord: AccordAccess::disabled(),
        ddl: None,
        jsonb_limits: ferrosa_postgres::jsonb_wire::test_limits(),
        portals: Default::default(),
    });
    (ctx, dir)
}

async fn spawn_server(store: Arc<OneRole>, ctx: Arc<QueryContext>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(server::serve(
        listener,
        store,
        ctx,
        server::PgTls::plaintext(),
    ));
    port
}

#[tokio::test]
async fn real_driver_scram_then_select1_succeeds_and_txn_fails_loud() {
    let (ctx, _dir) = minimal_ctx();
    let port = spawn_server(dev_store(), ctx).await;

    // tokio-postgres performs a real SCRAM-SHA-256 exchange with random nonces.
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("ferrosa_user")
        .password("devpass")
        .dbname("ferrosa")
        .ssl_mode(SslMode::Disable)
        .connect(NoTls)
        .await
        .expect("SCRAM handshake should succeed against ferrosa-postgres");
    let conn_task = tokio::spawn(async move {
        let _ = connection.await;
    });

    // Auth succeeded and the session reached ReadyForQuery. No-FROM expression
    // SELECTs are now supported: `SELECT 1` returns one row with value 1.
    let msgs = client
        .simple_query("SELECT 1")
        .await
        .expect("SELECT 1 should succeed");
    let one = msgs
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(r),
            _ => None,
        })
        .expect("expected a data row from SELECT 1");
    assert_eq!(one.get(0), Some("1"));

    // `version()` is evaluated from the connection context.
    let vmsgs = client
        .simple_query("SELECT version()")
        .await
        .expect("version() should succeed");
    assert!(
        vmsgs.iter().any(|m| matches!(
            m,
            tokio_postgres::SimpleQueryMessage::Row(r)
                if r.get(0).unwrap_or_default().contains("ferrosa")
        )),
        "version() should report a ferrosa version string"
    );

    // Transaction protocol state: BEGIN/COMMIT drive the session, and a read
    // inside the block works. (Write atomicity routes through Accord once DML
    // lands; the front-end is read-only today.)
    client
        .simple_query("BEGIN")
        .await
        .expect("BEGIN should succeed");
    let in_txn = client
        .simple_query("SELECT 1")
        .await
        .expect("SELECT inside a transaction should succeed");
    assert!(in_txn
        .iter()
        .any(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_))));
    client
        .simple_query("COMMIT")
        .await
        .expect("COMMIT should succeed");

    // Failed-transaction semantics: an error inside a txn aborts it; subsequent
    // statements are rejected with 25P02 until ROLLBACK clears it.
    client.simple_query("BEGIN").await.expect("BEGIN");
    let _ = client.simple_query("SELECT bogus_unsupported_fn()").await; // errors
    let aborted = client
        .simple_query("SELECT 1")
        .await
        .expect_err("an aborted transaction must reject further statements");
    assert_eq!(
        aborted.code().map(|c| c.code()),
        Some("25P02"),
        "unexpected error: {aborted}"
    );
    client
        .simple_query("ROLLBACK")
        .await
        .expect("ROLLBACK should clear the aborted transaction");
    // The session is usable again after ROLLBACK.
    client
        .simple_query("SELECT 1")
        .await
        .expect("session usable after ROLLBACK");

    drop(client);
    let _ = conn_task.await;
}

#[tokio::test]
async fn real_driver_extended_protocol_expression_select() {
    let (ctx, _dir) = minimal_ctx();
    let port = spawn_server(dev_store(), ctx).await;
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("ferrosa_user")
        .password("devpass")
        .dbname("ferrosa")
        .ssl_mode(SslMode::Disable)
        .connect(NoTls)
        .await
        .expect("SCRAM handshake should succeed");
    let conn_task = tokio::spawn(async move {
        let _ = connection.await;
    });

    // `client.query` drives the EXTENDED protocol (Parse/Bind/Describe/Execute/
    // Sync) — exercising the SelectExprs path through the prepared-statement
    // machinery, not just simple-query.
    let rows = client
        .query("SELECT version()", &[])
        .await
        .expect("extended-protocol version() should succeed");
    assert_eq!(rows.len(), 1);
    let v: &str = rows[0].get(0);
    assert!(v.contains("ferrosa"), "version() = {v}");

    let rows = client
        .query("SELECT 1", &[])
        .await
        .expect("extended-protocol SELECT 1 should succeed");
    let n: i32 = rows[0].get(0);
    assert_eq!(n, 1);

    drop(client);
    let _ = conn_task.await;
}

#[tokio::test]
async fn wrong_password_is_rejected_by_real_driver() {
    let (ctx, _dir) = minimal_ctx();
    let port = spawn_server(dev_store(), ctx).await;

    let result = Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("ferrosa_user")
        .password("WRONG")
        .dbname("ferrosa")
        .ssl_mode(SslMode::Disable)
        .connect(NoTls)
        .await;

    assert!(result.is_err(), "wrong password must not authenticate");
}
