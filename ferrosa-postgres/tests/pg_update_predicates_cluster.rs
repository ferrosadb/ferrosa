//! `UPDATE` / `DELETE` predicate semantics over a REAL 3-node Accord cluster
//! (t_e945d04e).
//!
//! A cluster node runs every autocommit statement as an implicit SERIALIZABLE
//! transaction committed through Accord. There, an `UPDATE` whose `WHERE` named the
//! full storage key took the keyed fast path: a blind upsert reported as `UPDATE 1`,
//! whatever the rest of the `WHERE` said. That is the live defect: a stale-etag
//! compare-and-set overwrote the row, and an update of a missing key created it.
//!
//! The racing test is the compare-and-set contract: two sessions move one row from the
//! same expected etag. At most one may report 1; the other reports 0 or is refused with
//! 40001, and the row must hold the winner's values.
//!
//! The harness is the one `pg_multirow_cluster_rowdrop.rs` uses: three independent
//! `AccordStateMachine`s and `StorageEngine`s, one PG listener per node, the real
//! `AccordTransactionCommitter`, and an in-process transport to each node's real
//! `AccordHandler`. Only the socket is elided.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ferrosa_postgres::handshake::VerifierStore;
use ferrosa_postgres::scram::ScramVerifier;
use ferrosa_postgres::{server, AccordAccess, QueryContext};
use ferrosa_schema::{
    AuthContext, AuthMethod, ClusteringOrder, ColumnKind, ColumnMetadata, DeploymentMode,
    EnvSecretsProvider, KeyspaceMetadata, PasswordHasher, PasswordPolicy, RateLimitConfig,
    ReplicationParams, Schema, SchemaConfig, TableMetadata, TableParams, TestAuditSink,
};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
};
use indexmap::IndexMap;
use tokio::net::TcpListener;
use tokio_postgres::config::SslMode;
use tokio_postgres::{Client, Config, NoTls};
use uuid::Uuid;

// ── Fixture ───────────────────────────────────────────────────────────────────

struct OneRole(ScramVerifier);

impl VerifierStore for OneRole {
    fn verifier(&self, user: &str) -> Option<ScramVerifier> {
        (user == "ferrosa_user").then(|| self.0.clone())
    }
    fn admit(&self, _user: &str) -> Result<(), String> {
        Ok(())
    }
    fn record_failure(&self, _user: &str) {}
    fn record_success(&self, user: &str) -> Result<AuthContext, String> {
        Ok(AuthContext {
            role: user.to_string(),
            is_superuser: true,
            must_change_password: false,
        })
    }
}

fn superuser() -> AuthContext {
    AuthContext {
        role: "cassandra".to_string(),
        is_superuser: true,
        must_change_password: false,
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
        local_cache_max_bytes: 64 * 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: 4 * 1024 * 1024,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 60,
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

fn column(name: &str, kind: ColumnKind, ty: &str) -> ColumnMetadata {
    ColumnMetadata {
        name: name.to_string(),
        kind,
        position: 0,
        column_type: ty.to_string(),
        clustering_order: ClusteringOrder::None,
        mask: None,
    }
}

/// Keyspace `public` (RF=3) + `kv(k text PRIMARY KEY, e text, v text)`. Replicated DDL
/// gives every replica one table incarnation, so the id is shared.
fn create_schema(table_id: Uuid) -> Schema {
    let schema = Schema::new(SchemaConfig {
        hasher: PasswordHasher::Bcrypt { cost: 4 },
        password_policy: PasswordPolicy::permissive(),
        auth_method: AuthMethod::Password,
        rate_limit: RateLimitConfig::default(),
        audit_sink: Box::new(TestAuditSink::new()),
        secrets: Box::new(EnvSecretsProvider),
        mode: DeploymentMode::Development,
    })
    .expect("schema bootstraps");
    let mut options = HashMap::new();
    options.insert("replication_factor".to_string(), "3".to_string());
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
            &superuser(),
        )
        .expect("create keyspace public");
    let mut columns = IndexMap::new();
    for (name, kind) in [
        ("k", ColumnKind::PartitionKey),
        ("e", ColumnKind::Regular),
        ("v", ColumnKind::Regular),
    ] {
        columns.insert(name.to_string(), column(name, kind, "text"));
    }
    schema
        .create_table(
            TableMetadata {
                keyspace: "public".to_string(),
                name: "kv".to_string(),
                id: table_id,
                columns,
                partition_key: vec!["k".to_string()],
                clustering_key: vec![],
                params: TableParams::default(),
                flags: HashSet::new(),
                extensions: HashMap::new(),
                is_system: false,
            },
            &superuser(),
        )
        .expect("create table kv");
    schema
}

fn kv_storage_schema() -> ferrosa_common::schema::TableSchema {
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    let text = |name: &str| ColumnDefinition {
        name: name.to_string(),
        type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
    };
    TableSchema {
        keyspace: "public".to_string(),
        table: "kv".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![text("e"), text("v")],
        extensions: Default::default(),
    }
}

async fn connect(port: u16) -> Client {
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
    client
}

/// Every message goes through the addressed node's REAL `AccordHandler`.
struct AccordTestTransport {
    handlers: HashMap<Uuid, Arc<ferrosa_cluster::accord::AccordHandler>>,
}

#[async_trait::async_trait]
impl ferrosa_cluster::accord::transport::AccordTransport for AccordTestTransport {
    async fn send(
        &self,
        host: Uuid,
        msg: ferrosa_net::message::Message,
        _lane: ferrosa_net::codec::Lane,
    ) -> ferrosa_net::error::Result<ferrosa_net::message::Message> {
        use ferrosa_net::rpc::handler::{PeerId, RpcHandler};
        let handler = self
            .handlers
            .get(&host)
            .ok_or_else(|| ferrosa_net::error::NetError::Timeout("unknown test peer".into()))?;
        let peer: PeerId = (host, "127.0.0.1:0".parse().expect("socket address"));
        handler
            .handle(peer, msg)
            .await
            .ok_or_else(|| ferrosa_net::error::NetError::Timeout("no test-peer response".into()))
    }
}

struct Node {
    host: Uuid,
    engine: Arc<StorageEngine>,
    handler: Arc<ferrosa_cluster::accord::AccordHandler>,
    applier: Arc<ferrosa_cluster::accord::EngineStorageApplier>,
    local_state: Arc<parking_lot::Mutex<ferrosa_cluster::accord::AccordStateMachine>>,
    _dir: tempfile::TempDir,
}

fn build_nodes() -> Vec<Node> {
    use ferrosa_cluster::accord::{AccordHandler, AccordStateMachine, EngineStorageApplier};
    use ferrosa_storage::accord::sync_writer::MockSyncWriter;
    [
        Uuid::from_u128(0xA000_0000_0000_0000_0000_0000_0000_0001),
        Uuid::from_u128(0xB000_0000_0000_0000_0000_0000_0000_0002),
        Uuid::from_u128(0xC000_0000_0000_0000_0000_0000_0000_0003),
    ]
    .into_iter()
    .map(|host| {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = StorageEngine::new(engine_config(dir.path()), None).expect("engine");
        engine
            .register_table(kv_storage_schema())
            .expect("register kv");
        let engine = Arc::new(engine);
        let node_id = u64::from_be_bytes(host.as_bytes()[..8].try_into().expect("8 bytes"));
        let applier = Arc::new(EngineStorageApplier::new(engine.clone()));
        let local_state = Arc::new(parking_lot::Mutex::new(AccordStateMachine::with_applier(
            node_id,
            Arc::new(MockSyncWriter::new()),
            applier.clone(),
        )));
        let handler = Arc::new(AccordHandler::new(local_state.clone(), node_id));
        Node {
            host,
            engine,
            handler,
            applier,
            local_state,
            _dir: dir,
        }
    })
    .collect()
}

/// Start a PG listener on `node` whose commits go through that node's real
/// `AccordTransactionCommitter`; every key is replicated to all three nodes.
async fn start_pg_on_node(
    node: &Node,
    table_id: Uuid,
    hosts: &[Uuid],
    transport: Arc<dyn ferrosa_cluster::accord::transport::AccordTransport>,
) -> u16 {
    use ferrosa_cluster::accord::AccordTransactionCommitter;
    use ferrosa_common::accord::HybridLogicalClock;
    use ferrosa_storage::accord::TransactionCommitter;

    let node_id = u64::from_be_bytes(node.host.as_bytes()[..8].try_into().expect("8 bytes"));
    let clock = Arc::new(HybridLogicalClock::new(node_id, 0));
    let replicas = hosts.to_vec();
    let resolve: ferrosa_cluster::accord::ReplicaResolver =
        Arc::new(move |_keyspace: &str, _key: &[u8]| Some(replicas.clone()));
    let committer: Arc<dyn TransactionCommitter> = Arc::new(
        AccordTransactionCommitter::new(node_id, clock, transport, node.applier.clone(), resolve)
            .with_local_accord_state(node.local_state.clone()),
    );
    let ctx = Arc::new(QueryContext {
        procedural: Default::default(),
        cluster_read: Default::default(),
        engine: node.engine.clone(),
        schema: Arc::new(create_schema(table_id)),
        default_schema: "public".into(),
        mvcc: Arc::new(ferrosa_postgres::MvccManager::default()),
        accord: AccordAccess::fixed(committer),
        ddl: None,
        jsonb_limits: ferrosa_postgres::jsonb_wire::test_limits(),
        portals: Default::default(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(server::serve(
        listener,
        Arc::new(OneRole(ScramVerifier::from_password(
            "devpass",
            b"ferrosa-dev-salt",
            4096,
        ))),
        ctx,
        server::PgTls::plaintext(),
    ));
    port
}

struct Cluster {
    _nodes: Vec<Node>,
    ports: Vec<u16>,
}

async fn cluster() -> Cluster {
    let nodes = build_nodes();
    let table_id = Uuid::new_v4();
    let hosts: Vec<Uuid> = nodes.iter().map(|n| n.host).collect();
    let transport: Arc<dyn ferrosa_cluster::accord::transport::AccordTransport> =
        Arc::new(AccordTestTransport {
            handlers: nodes.iter().map(|n| (n.host, n.handler.clone())).collect(),
        });
    let mut ports = Vec::new();
    for node in &nodes {
        ports.push(start_pg_on_node(node, table_id, &hosts, transport.clone()).await);
    }
    Cluster {
        _nodes: nodes,
        ports,
    }
}

/// A cluster with `kv` seeded with `('a', 'etag-2', 'new')`, and a client on node 0.
async fn seeded() -> (Cluster, Client) {
    let cluster = cluster().await;
    let client = connect(cluster.ports[0]).await;
    client
        .execute(
            "INSERT INTO kv (k, e, v) VALUES ('a', 'etag-2', 'new')",
            &[],
        )
        .await
        .expect("seed kv");
    (cluster, client)
}

async fn simple_count(client: &Client, sql: &str) -> u64 {
    let messages = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let counts: Vec<u64> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::CommandComplete(n) => Some(*n),
            _ => None,
        })
        .collect();
    assert_eq!(counts.len(), 1, "{sql}: one command tag, got {counts:?}");
    counts[0]
}

async fn kv_rows(client: &Client) -> Vec<(String, String, String)> {
    let mut rows: Vec<_> = client
        .query("SELECT k, e, v FROM kv", &[])
        .await
        .expect("read kv")
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    rows.sort();
    rows
}

fn row(k: &str, e: &str, v: &str) -> (String, String, String) {
    (k.to_string(), e.to_string(), v.to_string())
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_etag_updates_nothing_on_a_cluster() {
    let (_cluster, client) = seeded().await;
    let sql = "UPDATE kv SET e = $1, v = $2 WHERE k = $3 AND e = $4";
    let stale = client
        .execute(sql, &[&"etag-3", &"stale", &"a", &"etag-1"])
        .await
        .expect("stale update");
    assert_eq!(stale, 0, "extended: the etag does not match");
    let stale = simple_count(
        &client,
        "UPDATE kv SET e = 'etag-3', v = 'stale' WHERE k = 'a' AND e = 'etag-1'",
    )
    .await;
    assert_eq!(stale, 0, "simple: the etag does not match");
    assert_eq!(kv_rows(&client).await, vec![row("a", "etag-2", "new")]);

    let current = client
        .execute(sql, &[&"etag-3", &"fresh", &"a", &"etag-2"])
        .await
        .expect("current update");
    assert_eq!(current, 1);
    assert_eq!(kv_rows(&client).await, vec![row("a", "etag-3", "fresh")]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_of_a_missing_row_inserts_nothing_on_a_cluster() {
    let (_cluster, client) = seeded().await;
    let with_predicate = simple_count(
        &client,
        "UPDATE kv SET v = 'ghost' WHERE k = 'zzz' AND e = 'etag-1'",
    )
    .await;
    let key_only = client
        .execute("UPDATE kv SET v = $1 WHERE k = $2", &[&"ghost", &"yyy"])
        .await
        .expect("key-only update");
    assert_eq!(
        (with_predicate, key_only),
        (0, 0),
        "UPDATE is not an upsert"
    );
    assert_eq!(kv_rows(&client).await, vec![row("a", "etag-2", "new")]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_respects_the_predicate_on_a_cluster() {
    let (_cluster, client) = seeded().await;
    let stale = simple_count(&client, "DELETE FROM kv WHERE k = 'a' AND e = 'etag-1'").await;
    let missing = client
        .execute("DELETE FROM kv WHERE k = $1", &[&"zzz"])
        .await
        .expect("delete missing");
    assert_eq!((stale, missing), (0, 0));
    assert_eq!(kv_rows(&client).await, vec![row("a", "etag-2", "new")]);
    let current = client
        .execute("DELETE FROM kv WHERE k = $1 AND e = $2", &[&"a", &"etag-2"])
        .await
        .expect("delete current");
    assert_eq!(current, 1);
    assert!(kv_rows(&client).await.is_empty());
}

/// What one racer's compare-and-set came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Outcome {
    /// `UPDATE 1`: it matched and its write committed.
    Won,
    /// `UPDATE 0`: it read the winner's row, so its `WHERE` no longer matched.
    Lost,
    /// SQLSTATE 40001: its write was ordered after a concurrent write of the same row
    /// that its snapshot did not see, so Accord refused it and nothing was applied.
    Refused,
}

fn outcome(round: usize, who: &str, result: Result<u64, tokio_postgres::Error>) -> Outcome {
    match result {
        Ok(1) => Outcome::Won,
        Ok(0) => Outcome::Lost,
        Ok(n) => panic!("round {round}: session {who} reported {n} rows for one key"),
        Err(error) => {
            let code = error.code().map(|c| c.code().to_string());
            assert_eq!(
                code.as_deref(),
                Some("40001"),
                "round {round}: session {who} failed other than by a serialization failure: \
                 {error:?}"
            );
            Outcome::Refused
        }
    }
}

/// Two sessions race one compare-and-set from the same expected etag through one
/// coordinator node.
///
/// A cluster serves autocommit statements as SERIALIZABLE transactions ordered by
/// Accord, so this is PostgreSQL's SERIALIZABLE contract: AT MOST one racer commits,
/// and a racer that does not is told so, either by matching no row (`UPDATE 0`, it read
/// the winner's row) or by SQLSTATE 40001 (its snapshot predates the winner's commit;
/// nothing it wrote was applied, and a retry re-reads the row). Never both, and never a
/// silent overwrite: the row always holds exactly the winner's values.
///
/// Both sessions use node 0. Racing through two DIFFERENT coordinators is still safe
/// (never two winners) but not yet live: both racers are usually refused, and a refused
/// transaction can leave the next statement's snapshot barrier waiting until it fails
/// 58000 "snapshot barrier dependencies were not applied locally" (tracked separately).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_updates_never_both_win() {
    let (cluster, setup) = seeded().await;
    let a = connect(cluster.ports[0]).await;
    let b = connect(cluster.ports[0]).await;
    const ROUNDS: usize = 20;
    let mut tally: HashMap<(Outcome, Outcome), usize> = HashMap::new();
    for round in 0..ROUNDS {
        let expected = format!("round-{round}");
        let reset = setup
            .execute(
                "UPDATE kv SET e = $1, v = 'start' WHERE k = 'a'",
                &[&expected],
            )
            .await
            .expect("reset");
        assert_eq!(reset, 1, "round {round}: reset");
        let sql = "UPDATE kv SET e = $1, v = $2 WHERE k = 'a' AND e = $3";
        let params_a: [&(dyn tokio_postgres::types::ToSql + Sync); 3] =
            [&"won-by-a", &"a", &expected];
        let params_b: [&(dyn tokio_postgres::types::ToSql + Sync); 3] =
            [&"won-by-b", &"b", &expected];
        let (ra, rb) = tokio::join!(a.execute(sql, &params_a), b.execute(sql, &params_b));
        let (oa, ob) = (outcome(round, "a", ra), outcome(round, "b", rb));
        *tally.entry((oa, ob)).or_default() += 1;
        let expected_row = match (oa, ob) {
            (Outcome::Won, Outcome::Won) => panic!("round {round}: both racers won"),
            (Outcome::Won, _) => row("a", "won-by-a", "a"),
            (_, Outcome::Won) => row("a", "won-by-b", "b"),
            // Neither committed: the row is the reset one.
            _ => row("a", &expected, "start"),
        };
        assert_eq!(
            kv_rows(&setup).await,
            vec![expected_row],
            "round {round}: a={oa:?} b={ob:?}"
        );
    }
    eprintln!("racing outcomes over {ROUNDS} rounds: {tally:?}");
}
