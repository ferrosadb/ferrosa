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

//! Bolt-protocol divergences found by the protocol benchmark harness.
//!
//! Each test drives the real `start_bolt_server` over TCP with a minimal Bolt
//! 5.0 client, the way a driver does, and pins the reference behaviour
//! (openCypher for statements, the Bolt protocol for the session). Every test
//! was watched red on the tree before its fix.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use ferrosa_cluster::write_path::WritePath;
use ferrosa_graph::bolt::codec::{chunk_encode, ChunkDecoder, PackValue, DEFAULT_MAX_CHUNK_SIZE};
use ferrosa_graph::bolt::handshake::{BOLT_MAGIC, BOLT_VERSION_5_0};
use ferrosa_graph::bolt::message::BoltMessage;
use ferrosa_graph::bolt::server::{start_bolt_server, BoltConfig};
use ferrosa_graph::engine::GraphEngine;
use ferrosa_graph::executor::expand::GraphEngineConfig;
use ferrosa_schema::auth::bootstrap::{
    seed_default_roles_with_config, SeedConfig, NO_ROLES_REFUSAL, SEED_ADMIN_USER,
};
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
use ferrosa_schema::metadata::table::{TableMetadata, TableParams};
use ferrosa_schema::{
    AuthMethod, ClusteringOrder, ColumnKind, ColumnMetadata, DeploymentMode, EnvSecretsProvider,
    PasswordHasher, PasswordPolicy, RateLimitConfig, Schema, SchemaConfig, TestAuditSink,
};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
};
use indexmap::IndexMap;
use std::collections::HashSet;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const KEYSPACE: &str = "bench";

/// The administrator password the owned test node is seeded with.
const ADMIN_PASSWORD: &str = "bolt-divergences-test-admin";

/// HELLO fields for the `basic` scheme.
fn basic_auth(principal: &str, credentials: &str) -> Vec<(String, PackValue)> {
    vec![
        ("scheme".into(), PackValue::String("basic".into())),
        ("principal".into(), PackValue::String(principal.into())),
        ("credentials".into(), PackValue::String(credentials.into())),
    ]
}

fn admin() -> AuthContext {
    AuthContext {
        role: "ferrosa_admin".to_string(),
        is_superuser: true,
        must_change_password: false,
    }
}

fn build_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
    let config = StorageEngineConfig {
        commit_log: CommitLogConfig {
            segment_size: 4096,
            max_segment_age: std::time::Duration::from_secs(60),
            sync_strategy: SyncStrategyConfig::Batch,
            batch: Default::default(),
            log_dir: dir.to_path_buf(),
            checkpoint_dir: dir.to_path_buf(),
            archive: None,
        },
        compaction: CompactionConfig::from_env(dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: 1024 * 1024,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 5,
        data_dir: dir.to_path_buf(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        write_verify: true,
        auth_enabled: false,
        auth_warn: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
    };
    Arc::new(StorageEngine::new(config, None).unwrap())
}

fn build_schema() -> Arc<Schema> {
    let schema = Arc::new(
        Schema::new(SchemaConfig {
            hasher: PasswordHasher::default(),
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        })
        .unwrap(),
    );
    schema
        .create_keyspace(
            KeyspaceMetadata {
                name: KEYSPACE.to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
                },
            },
            &admin(),
        )
        .unwrap();
    schema
}

fn column(name: &str, kind: ColumnKind, column_type: &str) -> ColumnMetadata {
    ColumnMetadata {
        name: name.to_string(),
        kind,
        position: if kind == ColumnKind::Regular { -1 } else { 0 },
        column_type: column_type.to_string(),
        clustering_order: ClusteringOrder::None,
        mask: None,
        char_width: None,
    }
}

/// `CREATE TABLE bench.benchrow (pk bigint PRIMARY KEY, bucket bigint, payload
/// text) WITH extensions = {'graph.type': 'vertex', 'graph.label': 'BenchRow'}`
fn benchrow_table() -> TableMetadata {
    let columns = IndexMap::from([
        (
            "pk".to_string(),
            column("pk", ColumnKind::PartitionKey, "bigint"),
        ),
        (
            "bucket".to_string(),
            column("bucket", ColumnKind::Regular, "bigint"),
        ),
        (
            "payload".to_string(),
            column("payload", ColumnKind::Regular, "text"),
        ),
    ]);
    TableMetadata {
        keyspace: KEYSPACE.to_string(),
        name: "benchrow".to_string(),
        id: uuid::Uuid::new_v4(),
        columns,
        partition_key: vec!["pk".to_string()],
        clustering_key: vec![],
        params: TableParams::default(),
        flags: HashSet::new(),
        extensions: HashMap::from([
            ("graph.type".to_string(), "vertex".to_string()),
            ("graph.label".to_string(), "BenchRow".to_string()),
        ]),
        is_system: false,
    }
}

/// `CREATE TABLE bench.<name> (src bigint, dst bigint, PRIMARY KEY (src, dst))`
/// declared as a `BenchRow -> BenchRow` edge with graph label `label`.
fn bench_edge_table(name: &str, label: &str) -> TableMetadata {
    let columns = IndexMap::from([
        (
            "src".to_string(),
            column("src", ColumnKind::PartitionKey, "bigint"),
        ),
        (
            "dst".to_string(),
            column("dst", ColumnKind::Clustering, "bigint"),
        ),
        (
            "roles".into(),
            column("roles", ColumnKind::Regular, "list<text>"),
        ),
    ]);
    TableMetadata {
        keyspace: KEYSPACE.to_string(),
        name: name.to_string(),
        id: uuid::Uuid::new_v4(),
        columns,
        partition_key: vec!["src".to_string()],
        clustering_key: vec![("dst".to_string(), ClusteringOrder::Asc)],
        params: TableParams::default(),
        flags: HashSet::new(),
        extensions: HashMap::from([
            ("graph.type".to_string(), "edge".to_string()),
            ("graph.label".to_string(), label.to_string()),
            ("graph.source".to_string(), "src".to_string()),
            ("graph.target".to_string(), "dst".to_string()),
            ("graph.source_label".to_string(), "BenchRow".to_string()),
            ("graph.target_label".to_string(), "BenchRow".to_string()),
        ]),
        is_system: false,
    }
}

/// One in-process node: storage, schema, graph engine and a Bolt listener.
struct Node {
    engine: Arc<GraphEngine>,
    schema: Arc<Schema>,
    storage: Arc<StorageEngine>,
    addr: std::net::SocketAddr,
    shutdown: tokio::sync::watch::Sender<bool>,
    server: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
    _dir: tempfile::TempDir,
}

impl Node {
    /// An owned node: authentication on and `ferrosa_admin` seeded with
    /// [`ADMIN_PASSWORD`], as `FERROSA_AUTH_ENABLED=true` plus
    /// `FERROSA_SEED_ADMIN_PASSWORD` boots one.
    async fn start() -> Self {
        Self::start_with(true).await
    }

    /// An unowned node: authentication disabled, so no role is seeded and the
    /// registry holds no login role (ADR-024).
    async fn start_unowned() -> Self {
        Self::start_with(false).await
    }

    async fn start_with(owned: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = build_storage(dir.path());
        let schema = build_schema();
        if owned {
            seed_default_roles_with_config(
                &schema,
                &SeedConfig::from_parts(
                    DeploymentMode::Development,
                    Some(ADMIN_PASSWORD.to_string()),
                ),
            )
            .expect("seed the login roles");
        }
        let path = Arc::new(arc_swap::ArcSwap::from_pointee(WritePath::direct(
            storage.clone(),
        )));
        let engine = Arc::new(GraphEngine::new(
            schema.clone(),
            storage.clone(),
            path,
            GraphEngineConfig::default(),
            std::time::Duration::ZERO,
        ));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let (shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
        let server = tokio::spawn(start_bolt_server(
            engine.clone(),
            schema.clone(),
            BoltConfig {
                bind_addr: addr,
                auth_disabled: !owned,
                ..Default::default()
            },
            shutdown_rx,
        ));
        Self {
            engine,
            schema,
            storage,
            addr,
            shutdown,
            server: Some(server),
            _dir: dir,
        }
    }

    /// Declare the benchmark's BenchRow vertex table and NEXT / BUCKET_PEER
    /// edge tables, as the CQL schema workload does.
    fn declare_bench_schema(&self) {
        for table in [
            benchrow_table(),
            bench_edge_table("next_e", "NEXT"),
            bench_edge_table("bucket_peer_e", "BUCKET_PEER"),
        ] {
            self.schema
                .create_table(table.clone(), &admin())
                .unwrap_or_else(|e| panic!("DDL for {}: {e}", table.name));
            self.storage
                .register_table(table.to_storage_schema())
                .unwrap_or_else(|e| panic!("storage registration for {}: {e}", table.name));
        }
    }

    /// `n` BenchRow vertices `pk = 1..=n` and the chain `pk -[:NEXT]-> pk + 1`,
    /// written through the engine with the forms that already work.
    async fn seed_chain(&self, n: i64) {
        for pk in 1..=n {
            self.admin_query(&format!(
                "CREATE (n:BenchRow {{pk: {pk}, bucket: {}, payload: 'x'}})",
                pk % 10
            ))
            .await;
        }
        for pk in 1..n {
            self.admin_query(&format!(
                "MATCH (a:BenchRow {{pk: {pk}}}), (b:BenchRow {{pk: {}}}) MERGE (a)-[:NEXT]->(b)",
                pk + 1
            ))
            .await;
        }
    }

    /// Connect and send HELLO with `auth` (scheme and, optionally, principal
    /// and credentials); returns the client and the server's reply.
    async fn hello(&self, auth: Vec<(String, PackValue)>) -> (BoltClient, BoltMessage) {
        let mut client = BoltClient::connect(self.addr).await;
        let mut extra = vec![(
            "user_agent".into(),
            PackValue::String("ferrosa-test/1.0".into()),
        )];
        extra.extend(auth);
        client.send(&BoltMessage::Hello { extra }).await;
        let reply = client.recv().await;
        (client, reply)
    }

    /// A client logged in as `ferrosa_admin` with the seeded password.
    async fn client(&self) -> BoltClient {
        let (client, reply) = self
            .hello(basic_auth(SEED_ADMIN_USER, ADMIN_PASSWORD))
            .await;
        assert!(
            matches!(reply, BoltMessage::Success { .. }),
            "Bolt HELLO with the admin credentials expected SUCCESS, got {reply:?}"
        );
        client
    }

    /// Run through the engine directly as a superuser, bypassing Bolt.
    async fn admin_query(&self, query: &str) -> Vec<Vec<serde_json::Value>> {
        use futures::StreamExt as _;
        let (_, rows, _) = self
            .engine
            .execute_stream_with_params(query, KEYSPACE, &admin(), &HashMap::new())
            .await
            .unwrap_or_else(|e| panic!("admin query {query:?} failed: {e}"));
        rows.map(|row| row.unwrap()).collect().await
    }

    async fn stop(mut self) {
        self.shutdown.send(true).unwrap();
        self.server.take().unwrap().await.unwrap().unwrap();
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            let _ = self.shutdown.send(true);
            server.abort();
        }
    }
}

type Failure = Vec<(String, PackValue)>;

/// A minimal Bolt 5.0 client over TCP.
struct BoltClient {
    stream: tokio::net::TcpStream,
    decoder: ChunkDecoder,
    pending: VecDeque<Vec<u8>>,
}

impl BoltClient {
    async fn connect(addr: std::net::SocketAddr) -> Self {
        let mut stream = None;
        for _ in 0..100 {
            if let Ok(s) = tokio::net::TcpStream::connect(addr).await {
                stream = Some(s);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let mut stream = stream.expect("Bolt TCP connect must succeed");
        let mut hs = Vec::with_capacity(20);
        hs.extend_from_slice(&BOLT_MAGIC);
        hs.extend_from_slice(&BOLT_VERSION_5_0.to_be_bytes());
        hs.extend_from_slice(&[0u8; 12]);
        stream.write_all(&hs).await.expect("handshake write");
        let mut resp = [0u8; 4];
        stream.read_exact(&mut resp).await.expect("handshake read");
        assert_eq!(u32::from_be_bytes(resp), BOLT_VERSION_5_0);
        Self {
            stream,
            decoder: ChunkDecoder::new(),
            pending: VecDeque::new(),
        }
    }

    async fn send(&mut self, msg: &BoltMessage) {
        let framed = chunk_encode(&msg.encode(), DEFAULT_MAX_CHUNK_SIZE);
        self.stream.write_all(&framed).await.expect("bolt send");
    }

    async fn recv(&mut self) -> BoltMessage {
        loop {
            if let Some(data) = self.pending.pop_front() {
                return BoltMessage::decode(&data).expect("decode bolt message");
            }
            let mut buf = [0u8; 4096];
            let n = self.stream.read(&mut buf).await.expect("bolt recv read");
            assert!(n > 0, "unexpected EOF from Bolt server");
            self.pending.extend(self.decoder.feed(&buf[..n]));
        }
    }

    async fn expect_success(&mut self, ctx: &str) {
        match self.recv().await {
            BoltMessage::Success { .. } => {}
            other => panic!("Bolt {ctx} expected SUCCESS, got {other:?}"),
        }
    }

    /// RUN + PULL; a FAILURE is returned (and the session RESET) so a test can
    /// assert on it.
    async fn run(&mut self, query: &str) -> Result<Vec<Vec<PackValue>>, Failure> {
        self.send(&BoltMessage::Run {
            query: query.to_string(),
            params: vec![],
            extra: vec![("db".into(), PackValue::String(KEYSPACE.into()))],
        })
        .await;
        if let BoltMessage::Failure { metadata } = self.recv().await {
            self.reset().await;
            return Err(metadata);
        }
        self.send(&BoltMessage::Pull {
            extra: vec![("n".into(), PackValue::Int(-1))],
        })
        .await;
        let mut rows = Vec::new();
        loop {
            match self.recv().await {
                BoltMessage::Record { values } => rows.push(values),
                BoltMessage::Success { .. } => return Ok(rows),
                BoltMessage::Failure { metadata } => {
                    self.reset().await;
                    return Err(metadata);
                }
                other => panic!("Bolt PULL `{query}` unexpected message {other:?}"),
            }
        }
    }

    async fn ok(&mut self, query: &str) -> Vec<Vec<PackValue>> {
        self.run(query)
            .await
            .unwrap_or_else(|failure| panic!("Bolt `{query}` returned FAILURE: {failure:?}"))
    }

    async fn reset(&mut self) {
        self.send(&BoltMessage::Reset).await;
        self.expect_success("RESET").await;
    }
}

fn failure_message(failure: &Failure) -> String {
    failure
        .iter()
        .find(|(k, _)| k == "message")
        .map(|(_, v)| format!("{v:?}"))
        .unwrap_or_default()
}

fn ints(rows: &[Vec<PackValue>]) -> Vec<i64> {
    rows.iter()
        .map(|row| match row.first() {
            Some(PackValue::Int(v)) => *v,
            other => panic!("expected an integer column, got {other:?}"),
        })
        .collect()
}

// ── t_7ee4ab54: Bolt login on a node with no login role (ADR-024) ──────────

/// The `code` and `message` of a FAILURE reply, or a panic naming the reply.
fn failure_of(reply: &BoltMessage, ctx: &str) -> (String, String) {
    let BoltMessage::Failure { metadata } = reply else {
        panic!("{ctx}: expected a FAILURE, got {reply:?}");
    };
    let field = |key: &str| match metadata.iter().find(|(k, _)| k == key) {
        Some((_, PackValue::String(v))) => v.clone(),
        other => panic!("{ctx}: FAILURE has no string `{key}`: {other:?}"),
    };
    (field("code"), field("message"))
}

/// The Bolt status code for an authentication refusal.
const UNAUTHORIZED: &str = "Neo.ClientError.Security.Unauthorized";

/// An unowned node refuses a credential-less HELLO by name, at HELLO, with
/// ADR-024's text and an authentication status code: the session never
/// starts, so the refusal cannot surface later as a write denial.
#[tokio::test]
async fn an_unowned_node_refuses_a_credentialless_hello_by_name() {
    let node = Node::start_unowned().await;
    let (_client, reply) = node
        .hello(vec![("scheme".into(), PackValue::String("none".into()))])
        .await;
    let (code, message) = failure_of(&reply, "credential-less HELLO");
    assert_eq!(code, UNAUTHORIZED);
    assert_eq!(message, NO_ROLES_REFUSAL);
    node.stop().await;
}

/// Credentials do not change the answer: with no login role there is nothing
/// to check them against, so no principal becomes a session.
#[tokio::test]
async fn an_unowned_node_refuses_a_credentialed_hello_by_name() {
    let node = Node::start_unowned().await;
    let (_client, reply) = node.hello(basic_auth("bench", "anything")).await;
    let (code, message) = failure_of(&reply, "credentialed HELLO");
    assert_eq!(code, UNAUTHORIZED);
    assert_eq!(message, NO_ROLES_REFUSAL);
    node.stop().await;
}

/// Positive control: on an owned node the same client, with the seeded
/// administrator's credentials, logs in and writes.
#[tokio::test]
async fn an_owned_node_logs_in_with_credentials_and_writes() {
    let node = Node::start().await;
    node.declare_bench_schema();
    let mut client = node.client().await;
    client.ok("CREATE (n:BenchRow {pk: 1, bucket: 1})").await;
    let rows = client.ok("MATCH (n:BenchRow) RETURN count(n) AS c").await;
    assert_eq!(ints(&rows), vec![1], "the authenticated write landed");
    node.stop().await;
}

/// Negative control: an owned node still refuses a wrong password, with the
/// ordinary authentication failure, not the unowned-node text.
#[tokio::test]
async fn an_owned_node_refuses_a_wrong_password_without_the_unowned_text() {
    let node = Node::start().await;
    let (_client, reply) = node
        .hello(basic_auth(SEED_ADMIN_USER, "not-the-password"))
        .await;
    let (code, message) = failure_of(&reply, "wrong-password HELLO");
    assert_eq!(code, UNAUTHORIZED);
    assert_ne!(message, NO_ROLES_REFUSAL);
    node.stop().await;
}

// ── t_4fdfeb33: CREATE of an anonymous labelled node ─────────────────────────

/// `CREATE (:L {..})` writes the node exactly as `CREATE (n:L {..})` does.
#[tokio::test]
async fn create_of_an_anonymous_labelled_node_writes_it() {
    let node = Node::start().await;
    node.declare_bench_schema();
    let mut client = node.client().await;
    client
        .ok("CREATE (:BenchRow {pk: 900001, bucket: 1, payload: \"x\"})")
        .await;
    let rows = client
        .ok("MATCH (n:BenchRow {pk: 900001}) RETURN n.bucket AS bucket")
        .await;
    assert_eq!(ints(&rows), vec![1], "the anonymous node was written");
    // Negative control: the named form still writes one node, and the
    // anonymous form wrote exactly one, not zero or two.
    client
        .ok("CREATE (n:BenchRow {pk: 900002, bucket: 2, payload: \"y\"})")
        .await;
    let count = client.ok("MATCH (n:BenchRow) RETURN count(n) AS c").await;
    assert_eq!(ints(&count), vec![2]);
    node.stop().await;
}

// ── t_4620c815: relationship patterns that start from an anonymous node ──────

/// `MATCH (:L {..})-[:R]->(m)` anchors on the anonymous node like the named form.
#[tokio::test]
async fn an_anonymous_labelled_anchor_expands_like_a_named_one() {
    let node = Node::start().await;
    node.declare_bench_schema();
    node.seed_chain(3).await;
    let mut client = node.client().await;
    let named = client
        .ok("MATCH (a:BenchRow {pk: 1})-[:NEXT]->(m) RETURN m.pk AS pk")
        .await;
    assert_eq!(ints(&named), vec![2], "positive control: the named form");
    let anonymous = client
        .ok("MATCH (:BenchRow {pk: 1})-[:NEXT]->(m) RETURN m.pk AS pk")
        .await;
    assert_eq!(ints(&anonymous), vec![2]);
    let rels = client
        .ok("MATCH (:BenchRow)-[r:NEXT]->() RETURN count(r) AS c")
        .await;
    assert_eq!(ints(&rels), vec![2], "two NEXT edges in a chain of three");
    // Negative control: the end of the chain has no outgoing NEXT.
    let none = client
        .ok("MATCH (:BenchRow {pk: 3})-[:NEXT]->(m) RETURN m.pk AS pk")
        .await;
    assert!(none.is_empty(), "{none:?}");
    node.stop().await;
}

/// `MATCH ()-[:R]->(b:L {..})` and `MATCH (a)-[:R]->(b:L {..})` start from an
/// unlabelled node; the labelled end anchors the match.
#[tokio::test]
async fn an_unlabelled_first_node_matches_through_the_labelled_end() {
    let node = Node::start().await;
    node.declare_bench_schema();
    node.seed_chain(3).await;
    let mut client = node.client().await;
    let anonymous = client
        .ok("MATCH ()-[:NEXT]->(b:BenchRow {pk: 2}) RETURN b.pk AS pk")
        .await;
    assert_eq!(ints(&anonymous), vec![2]);
    let named = client
        .ok("MATCH (a)-[:NEXT]->(b:BenchRow {pk: 2}) RETURN a.pk AS pk")
        .await;
    assert_eq!(ints(&named), vec![1], "the unlabelled start binds to pk 1");
    // Negative control: the head of the chain has no incoming NEXT.
    let none = client
        .ok("MATCH (a)-[:NEXT]->(b:BenchRow {pk: 1}) RETURN a.pk AS pk")
        .await;
    assert!(none.is_empty(), "{none:?}");
    node.stop().await;
}

// ── t_80d4e74a: CREATE of a relationship between matched nodes ───────────────

/// `MATCH (a ..), (b ..) CREATE (a)-[:R]->(b)` writes one relationship per
/// matched row, readable from both ends; a MATCH that finds nothing creates
/// nothing.
#[tokio::test]
async fn match_then_create_writes_the_relationship() {
    let node = Node::start().await;
    node.declare_bench_schema();
    node.seed_chain(3).await;
    let mut client = node.client().await;
    let records = client
        .ok("MATCH (a:BenchRow {pk: 1}), (b:BenchRow {pk: 3}) CREATE (a)-[:BUCKET_PEER]->(b)")
        .await;
    assert!(records.is_empty(), "CREATE without RETURN sent {records:?}");
    let out = client
        .ok("MATCH (a:BenchRow {pk: 1})-[:BUCKET_PEER]->(m) RETURN m.pk AS pk")
        .await;
    assert_eq!(ints(&out), vec![3]);
    let back = client
        .ok("MATCH (b:BenchRow {pk: 3})<-[:BUCKET_PEER]-(m) RETURN m.pk AS pk")
        .await;
    assert_eq!(ints(&back), vec![1], "the IN adjacency entry was written");
    // A WHERE over both patterns selects the pair.
    client
        .ok(
            "MATCH (a:BenchRow), (b:BenchRow) WHERE a.pk = 3 AND b.pk = 2 \
             CREATE (a)-[:BUCKET_PEER]->(b)",
        )
        .await;
    let from_three = client
        .ok("MATCH (a:BenchRow {pk: 3})-[:BUCKET_PEER]->(m) RETURN m.pk AS pk")
        .await;
    assert_eq!(ints(&from_three), vec![2]);
    // Negative control: no row matches pk 99, so nothing is created, not even
    // the missing node.
    client
        .ok("MATCH (a:BenchRow {pk: 1}), (b:BenchRow {pk: 99}) CREATE (a)-[:BUCKET_PEER]->(b)")
        .await;
    let rels = client
        .ok("MATCH (:BenchRow)-[r:BUCKET_PEER]->() RETURN count(r) AS c")
        .await;
    assert_eq!(ints(&rels), vec![2]);
    let nodes = client.ok("MATCH (n:BenchRow) RETURN count(n) AS c").await;
    assert_eq!(ints(&nodes), vec![3]);
    node.stop().await;
}

/// An edge table holds one relationship of a type per node pair: a CREATE of a
/// second one is refused by name and changes nothing.
#[tokio::test]
async fn match_then_create_of_an_existing_relationship_fails_loud() {
    let node = Node::start().await;
    node.declare_bench_schema();
    node.seed_chain(2).await;
    let mut client = node.client().await;
    let failure = client
        .run("MATCH (a:BenchRow {pk: 1}), (b:BenchRow {pk: 2}) CREATE (a)-[:NEXT]->(b)")
        .await
        .expect_err("a second NEXT between the same nodes has nowhere to go");
    assert!(
        failure_message(&failure).contains("already exists"),
        "{}",
        failure_message(&failure)
    );
    let rels = client
        .ok("MATCH (:BenchRow)-[r:NEXT]->() RETURN count(r) AS c")
        .await;
    assert_eq!(ints(&rels), vec![1]);
    node.stop().await;
}

/// CREATE of a new node after MATCH is not implemented: it is refused by name
/// and writes nothing, rather than creating a relationship to nowhere.
#[tokio::test]
async fn match_then_create_of_a_new_node_is_refused_and_writes_nothing() {
    let node = Node::start().await;
    node.declare_bench_schema();
    node.seed_chain(1).await;
    let mut client = node.client().await;
    let failure = client
        .run("MATCH (a:BenchRow {pk: 1}) CREATE (a)-[:NEXT]->(:BenchRow {pk: 5})")
        .await
        .expect_err("a new node after MATCH is not supported");
    assert!(
        failure_message(&failure).contains("not supported"),
        "{}",
        failure_message(&failure)
    );
    let nodes = client.ok("MATCH (n:BenchRow) RETURN count(n) AS c").await;
    assert_eq!(ints(&nodes), vec![1]);
    node.stop().await;
}

// ── t_e8dd505a: RETURN of a node is a Bolt Node, not a map ──────────────────

/// `RETURN n` must send a Bolt Node (tag 0x4E): labels and properties, no
/// storage-internal keys.
///
/// Ferrosa sent a plain map carrying `__ferrosa_clustering`, `__ferrosa_key` and
/// `_id` — storage internals exposed as user properties, no labels, and no Node
/// structure, so a driver cannot use the value as a node (`.labels`, `.element_id`).
///
/// RED as written: the value is a Map, not a Structure with tag 0x4E.
#[tokio::test]
async fn returning_a_node_sends_a_bolt_node_with_labels() {
    let node = Node::start().await;
    let mut client = node.client().await;
    client
        .ok("CREATE (:BenchRow {pk: 910001, bucket: 1})")
        .await;

    let rows = client.ok("MATCH (n:BenchRow {pk: 910001}) RETURN n").await;
    assert_eq!(rows.len(), 1, "one node returned");
    match rows[0].first() {
        Some(PackValue::Structure { tag, fields }) => {
            assert_eq!(*tag, 0x4E, "a Bolt Node is tag 0x4E");
            // Neo4j's Node: [id, labels, properties].
            let labels = &fields[1];
            assert_eq!(
                labels,
                &PackValue::List(vec![PackValue::String("BenchRow".to_string())]),
                "the node carries its label"
            );
            let props = &fields[2];
            let props_text = format!("{props:?}");
            assert!(
                !props_text.contains("__ferrosa"),
                "storage-internal keys must not be exposed as properties: {props_text}"
            );
            assert!(
                !props_text.contains("_id"),
                "the internal _id must not be exposed as a property: {props_text}"
            );
        }
        other => panic!("RETURN n must be a Bolt Node structure, got {other:?}"),
    }
    node.stop().await;
}

#[tokio::test]
async fn match_then_create_preserves_ordered_text_list_properties() {
    let node = Node::start().await;
    node.declare_bench_schema();
    node.seed_chain(3).await;
    let mut client = node.client().await;
    let records = client.ok("MATCH (a:BenchRow {pk: 1}), (b:BenchRow {pk: 3}) CREATE (a)-[:BUCKET_PEER {roles:['Z','A','Z']}]->(b)").await;
    assert!(records.is_empty());
    let rows = client
        .ok("MATCH (:BenchRow {pk: 1})-[r:BUCKET_PEER]->(b) RETURN r.roles AS roles")
        .await;
    let roles = ["Z", "A", "Z"]
        .into_iter()
        .map(|s| PackValue::String(s.into()))
        .collect();
    assert_eq!(rows, vec![vec![PackValue::List(roles)]]);
    node.stop().await;
}

#[tokio::test]
async fn match_then_create_never_discards_undeclared_lists() {
    let node = Node::start().await;
    node.declare_bench_schema();
    node.seed_chain(3).await;
    let mut client = node.client().await;
    let failure = client.run("MATCH (a:BenchRow {pk: 1}), (b:BenchRow {pk: 3}) CREATE (a)-[:BUCKET_PEER {missing:[1,'Z']}]->(b)").await.expect_err("cannot infer a mixed list");
    assert!(failure_message(&failure).contains("missing"));
    let rows = client
        .ok("MATCH (:BenchRow)-[r:BUCKET_PEER]->() RETURN count(r) AS c")
        .await;
    assert_eq!(ints(&rows), vec![0]);
    client.ok("MATCH (a:BenchRow {pk: 1}), (b:BenchRow {pk: 3}) CREATE (a)-[:BUCKET_PEER {missing:['Z','A','Z']}]->(b)").await;
    let rows = client
        .ok("MATCH (:BenchRow {pk: 1})-[r:BUCKET_PEER]->(b) RETURN r.missing AS values")
        .await;
    let values = ["Z", "A", "Z"]
        .into_iter()
        .map(|s| PackValue::String(s.into()))
        .collect();
    assert_eq!(rows, vec![vec![PackValue::List(values)]]);
    node.stop().await;
}
