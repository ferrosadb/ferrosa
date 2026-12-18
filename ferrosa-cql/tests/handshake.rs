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

//! Integration test: CQL v5 auth handshake.
//!
//! These tests validate the CQL protocol handshake sequence including
//! the ConnectionPhase state machine (M7).

use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use arc_swap::ArcSwap;
use ferrosa_cluster::WritePath;
use ferrosa_cql::frame::*;
use ferrosa_cql::prepared::PreparedCache;
use ferrosa_cql::router::SharedState;
use ferrosa_cql::server::{CqlServer, ServerConfig};
use ferrosa_cql::topology::ClientTopologyPolicy;
use ferrosa_cql::virtual_tables::active_queries::QueryTracker;
use ferrosa_cql::virtual_tables::connections::ConnectionTracker;

use ferrosa_schema::{
    AuthMethod, DeploymentMode, EnvSecretsProvider, NodeConfig, PasswordHasher, PasswordPolicy,
    RateLimitConfig, Schema, SchemaConfig, TestAuditSink,
};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
};
use tempfile::TempDir;

/// Timeout for handshake operations — fail fast if the server doesn't respond.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);

fn setup_state() -> (Arc<SharedState>, TempDir) {
    let dir = TempDir::new().unwrap();
    let commit_log = CommitLogConfig {
        segment_size: 4096,
        max_segment_age: std::time::Duration::from_secs(60),
        sync_strategy: SyncStrategyConfig::Batch,
        batch: Default::default(),
        log_dir: dir.path().join("commitlog"),
        checkpoint_dir: dir.path().join("commitlog"),
        archive: None,
    };
    let compaction = CompactionConfig::from_env(dir.path().join("compaction"));
    let engine_config = StorageEngineConfig {
        commit_log,
        compaction,
        object_store: None,
        local_cache_max_bytes: 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: 4096,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 5,
        data_dir: dir.path().to_path_buf(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        write_verify: true,
        auth_enabled: false,
        auth_warn: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
    };
    let engine = Arc::new(StorageEngine::new(engine_config, None).unwrap());
    // Match the real boot sequence (engine startup registers system_schema.* /
    // system_auth.* before serving DDL), so DDL that dogfoods system tables
    // (e.g. CREATE TYPE → system_schema.types) has its target table registered.
    engine.register_system_tables().unwrap();
    let schema = Arc::new(
        Schema::new(SchemaConfig {
            hasher: PasswordHasher::Bcrypt { cost: 4 },
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        })
        .unwrap(),
    );
    let node_config = Arc::new(NodeConfig {
        cluster_name: "test".into(),
        data_center: "dc1".into(),
        rack: "rack1".into(),
        rpc_port: 9042,
        host_id: uuid::Uuid::new_v4(),
        listen_address: "127.0.0.1".parse().unwrap(),
        listen_port: 7000,
        broadcast_address: "127.0.0.1".parse().unwrap(),
        broadcast_port: 7000,
        rpc_address: "127.0.0.1".parse().unwrap(),
        internal_rpc_address: "127.0.0.1".parse().unwrap(),
        internal_rpc_port: 9042,
        tokens: vec![],
    });
    let udf_executor =
        Arc::new(ferrosa_udf::UdfExecutor::new(ferrosa_udf::SandboxConfig::default()).unwrap());
    let mode_controller =
        ferrosa_cluster::ModeController::standalone_for_test(schema.clone(), engine.clone());
    let state = Arc::new(SharedState {
        core: Arc::new(ferrosa_session::SessionCore {
            engine: engine.clone(),
            schema: schema.clone(),
            node_config,
            cluster_state: Arc::new(ArcSwap::from_pointee(
                ferrosa_cluster::ClusterStateHolder::Standalone,
            )),
            write_path: Arc::new(ArcSwap::from_pointee(WritePath::direct(engine.clone()))),
            ddl_path: Arc::new(ArcSwap::from_pointee(ferrosa_cluster::DdlPath::Direct {
                schema,
                engine,
            })),
            udf_executor,
            mode_controller,
            auth_warn: false,
            peer_manager: None,
            accord_clock: None,
            accord_state: ferrosa_cluster::accord::empty_accord_state_slot(),
        }),
        prepared_cache: Arc::new(PreparedCache::new(10 * 1024 * 1024)),
        param_cache: None,
        connection_tracker: Arc::new(ConnectionTracker::new()),
        query_tracker: Arc::new(QueryTracker::new()),
        full_scan_tracker: Arc::new(ferrosa_cql::virtual_tables::FullScanTracker::new()),
        index_usage_tracker: Arc::new(ferrosa_cql::virtual_tables::IndexUsageTracker::new()),
        table_access_tracker: std::sync::Arc::new(
            ferrosa_cql::virtual_tables::TableAccessTracker::new(),
        ),
        event_sender: tokio::sync::broadcast::channel(64).0,
        last_schema_event: tokio::sync::watch::channel(None).0,
        topology_policy: ClientTopologyPolicy::default(),
        txn_registry: ferrosa_cql::txn_registry::TransactionRegistry::shared_default(),
        result_cursors: Default::default(),
        cql_metrics: Arc::new(ferrosa_cql::observability::CqlMetrics::new()),
    });
    (state, dir)
}

fn encode_startup_frame() -> BytesMut {
    let mut body = BytesMut::new();
    body.put_u16(1);
    let key = b"CQL_VERSION";
    body.put_u16(key.len() as u16);
    body.put_slice(key);
    let val = b"3.0.0";
    body.put_u16(val.len() as u16);
    body.put_slice(val);

    let header = FrameHeader {
        version: 0x04, // v4 — raw TCP tests don't implement v5 framing
        flags: 0,
        stream_id: 0,
        opcode: Opcode::Startup,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(&body);
    buf
}

fn encode_auth_response(username: &str, password: &str) -> BytesMut {
    let sasl = format!("\0{username}\0{password}");
    let sasl_bytes = sasl.as_bytes();

    let mut body = BytesMut::new();
    body.put_i32(sasl_bytes.len() as i32);
    body.put_slice(sasl_bytes);

    let header = FrameHeader {
        version: 0x04, // v4 — raw TCP tests don't implement v5 framing
        flags: 0,
        stream_id: 0,
        opcode: Opcode::AuthResponse,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(&body);
    buf
}

async fn send_startup(stream: &mut TcpStream) {
    let buf = encode_startup_frame();
    stream.write_all(&buf).await.unwrap();
}

struct RawFrame {
    header: FrameHeader,
    opcode: Opcode,
    body: Vec<u8>,
}

async fn read_frame(stream: &mut TcpStream) -> RawFrame {
    let mut hdr_buf = vec![0u8; HEADER_SIZE];
    timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut hdr_buf))
        .await
        .expect("timed out waiting for frame header — connection handler not implemented?")
        .unwrap();
    let header = FrameHeader::decode(&hdr_buf).unwrap();
    let mut body = vec![0u8; header.length as usize];
    if !body.is_empty() {
        timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut body))
            .await
            .expect("timed out waiting for frame body")
            .unwrap();
    }
    let opcode = header.opcode;
    RawFrame {
        header,
        opcode,
        body,
    }
}

async fn send_raw_frame(stream: &mut TcpStream, opcode: Opcode, body: &[u8]) {
    let header = FrameHeader {
        version: 0x04,
        flags: 0,
        stream_id: 0,
        opcode,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(body);
    stream.write_all(&buf).await.unwrap();
}

// ── v5 framing helpers ──────────────────────────────────────────────────

fn encode_startup_frame_v5() -> BytesMut {
    let mut body = BytesMut::new();
    body.put_u16(1);
    let key = b"CQL_VERSION";
    body.put_u16(key.len() as u16);
    body.put_slice(key);
    let val = b"3.0.0";
    body.put_u16(val.len() as u16);
    body.put_slice(val);

    let header = FrameHeader {
        version: 0x05, // v5
        flags: 0x10,   // USE_BETA: opt into v5 framing
        stream_id: 0,
        opcode: Opcode::Startup,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(&body);
    buf
}

/// Read a v5 framed response: 6-byte LE header + CRC24 + payload + CRC32.
/// Extracts the 9-byte envelope from inside the frame.
async fn read_v5_frame(stream: &mut TcpStream) -> RawFrame {
    // Read 6-byte frame header.
    let mut frame_hdr = [0u8; 6];
    timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut frame_hdr))
        .await
        .expect("timed out waiting for v5 frame header")
        .unwrap();

    let h = u32::from_le_bytes([frame_hdr[0], frame_hdr[1], frame_hdr[2], 0]);
    let payload_len = (h & 0x1FFFF) as usize;

    // Read payload + 4-byte CRC32.
    let mut payload_and_crc = vec![0u8; payload_len + 4];
    timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut payload_and_crc))
        .await
        .expect("timed out waiting for v5 frame payload")
        .unwrap();

    // Extract the 9-byte envelope from the payload.
    let envelope = &payload_and_crc[..payload_len];
    assert!(
        envelope.len() >= HEADER_SIZE,
        "v5 frame payload too short for envelope"
    );
    let header = FrameHeader::decode(&envelope[..HEADER_SIZE]).unwrap();
    let body = envelope[HEADER_SIZE..].to_vec();
    let opcode = header.opcode;
    RawFrame {
        header,
        opcode,
        body,
    }
}

/// Send a v5 framed message.
async fn send_v5_frame(stream: &mut TcpStream, opcode: Opcode, body: &[u8]) {
    let header = FrameHeader {
        version: 0x05,
        flags: 0,
        stream_id: 0,
        opcode,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    ferrosa_cql::frame::encode_v5_frame(&header, body, &mut buf);

    stream.write_all(&buf).await.unwrap();
}

#[allow(dead_code)]
async fn send_raw_frame_with_stream(
    stream: &mut TcpStream,
    opcode: Opcode,
    body: &[u8],
    stream_id: i16,
) {
    let header = FrameHeader {
        version: 0x04, // v4 — raw TCP tests don't implement v5 framing
        flags: 0,
        stream_id,
        opcode,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(body);
    stream.write_all(&buf).await.unwrap();
}

fn test_config(auth_disabled: bool) -> ServerConfig {
    ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        max_connections: 10,
        auth_disabled,
        ..ServerConfig::default()
    }
}

/// Same shape as `setup_state` but calls `seed_default_roles` so the
/// public documented credentials (`ferrosa_admin` / `ferrosa_user`) are
/// available. Mirrors how a real auth-enabled cluster boots.
fn setup_state_with_seeded_roles() -> (Arc<SharedState>, TempDir) {
    let (state, dir) = setup_state();
    ferrosa_schema::auth::bootstrap::seed_default_roles(&state.schema).unwrap();
    (state, dir)
}

/// Helper: complete startup+auth handshake and return a ready connection.
#[allow(dead_code)]
async fn connect_and_authenticate(addr: std::net::SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    send_startup(&mut stream).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);

    let auth = encode_auth_response("ferrosa_admin", "ferrosa_admin");
    stream.write_all(&auth).await.unwrap();
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::AuthSuccess);
    stream
}

/// Helper: complete startup for auth_disabled server.
async fn connect_auth_disabled(addr: std::net::SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    send_startup(&mut stream).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Ready);
    stream
}

fn encode_query_body(query: &str) -> Vec<u8> {
    let query_bytes = query.as_bytes();
    let mut body = Vec::new();
    body.extend_from_slice(&(query_bytes.len() as i32).to_be_bytes());
    body.extend_from_slice(query_bytes);
    // consistency (short) + flags (byte)
    body.extend_from_slice(&0u16.to_be_bytes()); // ONE
    body.push(0); // no flags
    body
}

fn encode_prepare_body(query: &str) -> Vec<u8> {
    let query_bytes = query.as_bytes();
    let mut body = Vec::new();
    body.extend_from_slice(&(query_bytes.len() as i32).to_be_bytes());
    body.extend_from_slice(query_bytes);
    body
}

/// Assert that the frame is a RESULT; if it's an ERROR, decode and panic with the error message.
fn assert_result(resp: &RawFrame) {
    if resp.opcode == Opcode::Error && resp.body.len() >= 6 {
        let error_code = i32::from_be_bytes(resp.body[..4].try_into().unwrap());
        let msg_len = u16::from_be_bytes(resp.body[4..6].try_into().unwrap()) as usize;
        let msg = if resp.body.len() >= 6 + msg_len {
            std::str::from_utf8(&resp.body[6..6 + msg_len]).unwrap_or("<invalid utf8>")
        } else {
            "<truncated>"
        };
        panic!("expected RESULT but got ERROR(0x{error_code:04X}): {msg}");
    }
    assert_eq!(resp.opcode, Opcode::Result);
}

// ── Original handshake tests (un-ignored) ────────────────────────────────

/// Native protocol v5 switches to checksummed framing immediately after the
/// server sends AUTHENTICATE. Python-driver enables its segment decoder at that
/// boundary; sending raw AUTH_SUCCESS makes it interpret response byte 0x85 as
/// a segment header and raise CrcMismatchException.
#[tokio::test]
async fn v5_auth_response_and_auth_success_use_modern_framing() {
    let (state, _dir) = setup_state_with_seeded_roles();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();

    stream.write_all(&encode_startup_frame_v5()).await.unwrap();
    let authenticate = read_frame(&mut stream).await;
    assert_eq!(authenticate.opcode, Opcode::Authenticate);
    assert_eq!(authenticate.header.version, 0x85);

    let sasl = b"\0ferrosa_admin\0ferrosa_admin";
    let mut body = BytesMut::new();
    body.put_i32(sasl.len() as i32);
    body.put_slice(sasl);
    send_v5_frame(&mut stream, Opcode::AuthResponse, &body).await;

    let success = read_v5_frame(&mut stream).await;
    assert_eq!(success.opcode, Opcode::AuthSuccess);
    assert_eq!(success.header.version, 0x85);
}

/// Bug: auth-enabled cluster times out for cdrs-tokio with
/// `ferrosa_admin / ferrosa_admin` credentials. This is the documented
/// public credential pair (see seed_default_roles) that `ferrosa-memory`
/// uses. A full v4 STARTUP → AUTHENTICATE → AUTH_RESPONSE → AUTH_SUCCESS
/// must complete; failure here indicates a wire-level server bug.
///
/// See `specs/in-process/bug-cql-auth-enabled-cluster-times-out-for-cdrs-clients.md`.
#[tokio::test]
async fn seeded_ferrosa_admin_can_authenticate_over_v4_tcp() {
    let (state, _dir) = setup_state_with_seeded_roles();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();

    // STARTUP
    let startup = encode_startup_frame();
    stream.write_all(&startup).await.unwrap();

    // AUTHENTICATE
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);

    // AUTH_RESPONSE with the seeded admin credentials
    let auth = encode_auth_response("ferrosa_admin", "ferrosa_admin");
    stream.write_all(&auth).await.unwrap();

    // AUTH_SUCCESS — if this times out or returns ERROR, the bug is real.
    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::AuthSuccess,
        "ferrosa_admin must authenticate — got opcode {:?} body {:?}",
        resp.opcode,
        resp.body
    );
}

/// Reproduce the exact post-AUTH_SUCCESS sequence that cdrs-tokio's
/// session builder runs: introspect system.local + system.peers +
/// system_schema.* under authenticated context. If any of these hangs
/// or returns a malformed frame, cdrs-tokio's transport logs
/// "failed to fill whole buffer" and the 10s session-build timer
/// fires. See specs/in-process/bug-cql-auth-enabled-cluster-times-
/// out-for-cdrs-clients.md.
#[tokio::test]
async fn auth_enabled_post_auth_introspection_does_not_hang() {
    let (state, _dir) = setup_state_with_seeded_roles();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();

    // STARTUP → AUTHENTICATE → AUTH_RESPONSE → AUTH_SUCCESS
    let startup = encode_startup_frame();
    stream.write_all(&startup).await.unwrap();
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);

    let auth = encode_auth_response("ferrosa_admin", "ferrosa_admin");
    stream.write_all(&auth).await.unwrap();
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::AuthSuccess);

    // The same introspection sequence cqlsh + cdrs-tokio session build run.
    let introspection = [
        "SELECT * FROM system.local",
        "SELECT * FROM system.peers",
        "SELECT * FROM system.peers_v2",
        "SELECT * FROM system_schema.keyspaces",
        "SELECT * FROM system_schema.tables",
        "SELECT * FROM system_schema.columns",
        "SELECT * FROM system_schema.types",
        "SELECT * FROM system_schema.functions",
        "SELECT * FROM system_schema.aggregates",
        "SELECT * FROM system_schema.triggers",
        "SELECT * FROM system_schema.views",
        "SELECT * FROM system_schema.indexes",
    ];

    for cql in &introspection {
        let body = encode_query_body(cql);
        send_raw_frame(&mut stream, Opcode::Query, &body).await;
        let resp = read_frame(&mut stream).await;
        assert_eq!(
            resp.opcode,
            Opcode::Result,
            "{cql} under authenticated context must return RESULT — got opcode={:?} body_len={}",
            resp.opcode,
            resp.body.len()
        );
        // Result kind: Rows = 0x0002. If we got Error or partial bytes the body
        // would be too short or kind would be different.
        assert!(
            resp.body.len() >= 4,
            "{cql} result body must be at least 4 bytes (kind tag) — got {}",
            resp.body.len()
        );
        let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
        assert_eq!(
            kind, 0x0002,
            "{cql} result kind must be Rows (0x0002) — got {kind:#x}"
        );
    }
}

/// cdrs-tokio's `cluster_metadata_manager` runs the EXACT queries below
/// during session bootstrap (see cluster_metadata_manager.rs:497, 665, 729,
/// 757). If any of these returns a malformed RESULT body, cdrs-tokio's
/// row decoder fails and the session-build retries forever (manifesting
/// as `IO error: failed to fill whole buffer` on the wire side).
///
/// See specs/in-process/bug-cql-auth-enabled-cluster-times-out-for-cdrs-clients.md.
#[tokio::test]
async fn cdrs_tokio_session_bootstrap_queries_return_well_formed_results() {
    let (state, _dir) = setup_state_with_seeded_roles();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();

    // STARTUP → AUTHENTICATE → AUTH_RESPONSE → AUTH_SUCCESS
    let startup = encode_startup_frame();
    stream.write_all(&startup).await.unwrap();
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);
    let auth = encode_auth_response("ferrosa_admin", "ferrosa_admin");
    stream.write_all(&auth).await.unwrap();
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::AuthSuccess);

    // The four EXACT queries cdrs-tokio's cluster_metadata_manager fires.
    let session_bootstrap_queries = [
        "SELECT * FROM system.local",
        "SELECT * FROM system.peers",
        "SELECT * FROM system.peers_v2",
        // toJson() on the system_schema.keyspaces.replication map column.
        // cdrs-tokio expects a single Varchar column called "replication"
        // holding a JSON object; any other shape and its row decoder fails.
        "SELECT keyspace_name, toJson(replication) AS replication FROM system_schema.keyspaces",
    ];

    for cql in &session_bootstrap_queries {
        let body = encode_query_body(cql);
        send_raw_frame(&mut stream, Opcode::Query, &body).await;
        let resp = read_frame(&mut stream).await;
        assert_eq!(
            resp.opcode,
            Opcode::Result,
            "{cql} must return RESULT — got opcode={:?}",
            resp.opcode
        );
        assert!(
            resp.body.len() >= 4,
            "{cql} body too short ({} bytes)",
            resp.body.len()
        );
        let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
        assert_eq!(
            kind, 0x0002,
            "{cql} kind must be Rows (0x0002), got {kind:#x}"
        );
    }
}

/// One sample of the process-wide request metrics, by exact series text.
fn request_metric(series: &str) -> f64 {
    let mut text = String::new();
    ferrosa_cql::request_metrics::render_prometheus(&mut text);
    text.lines()
        .find_map(|l| {
            l.strip_prefix(series)?
                .strip_prefix(' ')?
                .trim()
                .parse()
                .ok()
        })
        .unwrap_or_else(|| panic!("series {series} not rendered:\n{text}"))
}

/// Client requests are counted and timed on the real request path. `/metrics` had no
/// request-rate or latency series, so a dashboard could not show client load. The
/// metrics are process-wide and other tests run in parallel, so this asserts a lower
/// bound on how far each series moved, never an exact value.
#[tokio::test]
async fn client_requests_are_counted_and_timed() {
    let ok = |k: &str| format!("ferrosa_cql_requests_total{{kind=\"{k}\",outcome=\"ok\"}}");
    let err = |k: &str| format!("ferrosa_cql_requests_total{{kind=\"{k}\",outcome=\"error\"}}");
    let count = |k: &str| format!("ferrosa_cql_request_duration_seconds_count{{kind=\"{k}\"}}");
    let (query_ok, query_err, query_count, prepare_ok) = (
        request_metric(&ok("query")),
        request_metric(&err("query")),
        request_metric(&count("query")),
        request_metric(&ok("prepare")),
    );

    let (state, _dir) = setup_state_with_seeded_roles();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_and_authenticate(addr).await;

    send_raw_frame(
        &mut stream,
        Opcode::Query,
        &encode_query_body("SELECT * FROM system.local"),
    )
    .await;
    assert_eq!(read_frame(&mut stream).await.opcode, Opcode::Result);
    send_raw_frame(
        &mut stream,
        Opcode::Query,
        &encode_query_body("SELECT * FROM no_such_keyspace.no_such_table"),
    )
    .await;
    assert_eq!(read_frame(&mut stream).await.opcode, Opcode::Error);
    send_raw_frame(
        &mut stream,
        Opcode::Prepare,
        &encode_prepare_body("SELECT * FROM system.local"),
    )
    .await;
    assert_eq!(read_frame(&mut stream).await.opcode, Opcode::Result);

    assert!(
        request_metric(&ok("query")) >= query_ok + 1.0,
        "an answered QUERY is counted ok"
    );
    assert!(
        request_metric(&err("query")) >= query_err + 1.0,
        "a QUERY answered with an error is counted error"
    );
    assert!(
        request_metric(&count("query")) >= query_count + 2.0,
        "both QUERYs were timed"
    );
    assert!(
        request_metric(&ok("prepare")) >= prepare_ok + 1.0,
        "PREPARE is counted"
    );
}

/// Reproduce cdrs-tokio's actual handshake: OPTIONS first, THEN
/// STARTUP. If SUPPORTED or AUTHENTICATE is mis-encoded, cdrs-tokio's
/// transport logs `IO error: failed to fill whole buffer` and the
/// session never becomes ready.
#[tokio::test]
async fn cdrs_tokio_shaped_handshake_options_then_startup_then_auth() {
    let (state, _dir) = setup_state_with_seeded_roles();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();

    // 1. OPTIONS — cdrs-tokio opens a connection by asking what the
    //    server supports before STARTUP. If the SUPPORTED response is
    //    malformed, cdrs-tokio hangs here.
    let options_header = FrameHeader {
        version: 0x04,
        flags: 0,
        stream_id: 0,
        opcode: Opcode::Options,
        length: 0,
    };
    let mut options_buf = BytesMut::new();
    options_header.encode(&mut options_buf);
    stream.write_all(&options_buf).await.unwrap();

    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::Supported,
        "OPTIONS must elicit SUPPORTED — got {:?}",
        resp.opcode
    );
    // SUPPORTED body must be parseable as a string-multimap: [short n_keys]...
    assert!(
        resp.body.len() >= 2,
        "SUPPORTED body too short: {} bytes",
        resp.body.len()
    );
    let n_keys = u16::from_be_bytes([resp.body[0], resp.body[1]]);
    assert!(
        n_keys >= 1,
        "SUPPORTED must advertise at least CQL_VERSION — got {n_keys} keys"
    );

    // 2. STARTUP — still using the same stream, cdrs-tokio follows up.
    let startup = encode_startup_frame();
    stream.write_all(&startup).await.unwrap();
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);

    // 3. AUTH_RESPONSE with seeded admin creds.
    let auth = encode_auth_response("ferrosa_admin", "ferrosa_admin");
    stream.write_all(&auth).await.unwrap();
    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::AuthSuccess,
        "AUTH_SUCCESS expected — got {:?} body={:?}",
        resp.opcode,
        resp.body
    );
}

/// cdrs-tokio requests LZ4 compression in STARTUP by default. After
/// AUTH_SUCCESS the server flips the codec to compressed mode. Any
/// mismatch in when compression is enabled will manifest as "failed to
/// fill whole buffer" on the client side.
#[tokio::test]
async fn cdrs_tokio_startup_with_lz4_compression_completes_handshake() {
    let (state, _dir) = setup_state_with_seeded_roles();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();

    // STARTUP with COMPRESSION=lz4 in the string-map body.
    let mut body = BytesMut::new();
    body.put_u16(2); // n_keys
    let k1 = b"CQL_VERSION";
    body.put_u16(k1.len() as u16);
    body.put_slice(k1);
    let v1 = b"3.0.0";
    body.put_u16(v1.len() as u16);
    body.put_slice(v1);
    let k2 = b"COMPRESSION";
    body.put_u16(k2.len() as u16);
    body.put_slice(k2);
    let v2 = b"lz4";
    body.put_u16(v2.len() as u16);
    body.put_slice(v2);

    let header = FrameHeader {
        version: 0x04,
        flags: 0,
        stream_id: 0,
        opcode: Opcode::Startup,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(&body);
    stream.write_all(&buf).await.unwrap();

    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);

    let auth = encode_auth_response("ferrosa_admin", "ferrosa_admin");
    stream.write_all(&auth).await.unwrap();

    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::AuthSuccess,
        "AUTH_SUCCESS expected after compressed STARTUP — got {:?}",
        resp.opcode
    );
    // AUTH_SUCCESS must be sent UNCOMPRESSED (compression is enabled
    // on the server *after* sending AUTH_SUCCESS per CQL spec). If the
    // server compressed it, cdrs-tokio would fail to decompress.
    assert_eq!(
        resp.header.flags & 0x01,
        0,
        "AUTH_SUCCESS must have COMPRESSION flag clear — got flags={:#x}",
        resp.header.flags
    );
}

/// Parity check: the other seeded role (`ferrosa_user`) must also
/// complete the handshake, not just the admin. This pins the fix for
/// bug-seeded-ferrosa-user-cannot-authenticate-to-graph-http.md at the
/// CQL layer as well.
#[tokio::test]
async fn seeded_ferrosa_user_can_authenticate_over_v4_tcp() {
    let (state, _dir) = setup_state_with_seeded_roles();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();

    let startup = encode_startup_frame();
    stream.write_all(&startup).await.unwrap();

    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);

    let auth = encode_auth_response("ferrosa_user", "ferrosa_user");
    stream.write_all(&auth).await.unwrap();

    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::AuthSuccess,
        "ferrosa_user must authenticate — got opcode {:?} body {:?}",
        resp.opcode,
        resp.body
    );
}

#[tokio::test]
async fn startup_then_authenticate_then_auth_success() {
    let (state, _dir) = setup_state_with_seeded_roles();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();

    // Send STARTUP
    let startup = encode_startup_frame();
    stream.write_all(&startup).await.unwrap();

    // Read AUTHENTICATE response
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);

    // Send AUTH_RESPONSE with valid credentials
    let auth = encode_auth_response("ferrosa_admin", "ferrosa_admin");
    stream.write_all(&auth).await.unwrap();

    // Read AUTH_SUCCESS
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::AuthSuccess);
}

#[tokio::test]
async fn malformed_sasl_payload_returns_bad_credentials() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();

    send_startup(&mut stream).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);

    let bad_payload = b"not-valid-sasl";
    let mut body = Vec::new();
    body.extend_from_slice(&(bad_payload.len() as i32).to_be_bytes());
    body.extend_from_slice(bad_payload);
    send_raw_frame(&mut stream, Opcode::AuthResponse, &body).await;

    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Error);
    let error_code = i32::from_be_bytes(resp.body[..4].try_into().unwrap());
    assert_eq!(error_code, 0x0100);
}

#[tokio::test]
async fn three_failed_auth_attempts_closes_connection() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(false), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();

    send_startup(&mut stream).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Authenticate);

    let bad_payload = b"not-valid-sasl";
    for _ in 0..3 {
        let mut body = Vec::new();
        body.extend_from_slice(&(bad_payload.len() as i32).to_be_bytes());
        body.extend_from_slice(bad_payload);
        send_raw_frame(&mut stream, Opcode::AuthResponse, &body).await;

        let resp = read_frame(&mut stream).await;
        assert_eq!(resp.opcode, Opcode::Error);
    }

    let mut buf = vec![0u8; 64];
    let n = stream.read(&mut buf).await.unwrap();
    assert_eq!(n, 0, "connection should be closed after 3 auth failures");
}

#[tokio::test]
async fn auth_disabled_startup_returns_ready() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();

    send_startup(&mut stream).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Ready);
}

// ── New integration tests ─────────────────────────────────────────────────

#[tokio::test]
async fn query_creates_keyspace_and_table_and_inserts_and_selects() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace
    let query = encode_query_body(
        "CREATE KEYSPACE test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // USE keyspace
    let query = encode_query_body("USE test_ks");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Create table
    let query = encode_query_body("CREATE TABLE users (id int PRIMARY KEY, name text)");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Insert
    let query = encode_query_body("INSERT INTO users (id, name) VALUES (1, 'Alice')");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Select
    let query = encode_query_body("SELECT * FROM users WHERE id = 1");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
}

#[tokio::test]
async fn prepare_and_execute() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace and table
    let query = encode_query_body(
        "CREATE KEYSPACE prep_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let query = encode_query_body("USE prep_ks");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let query = encode_query_body("CREATE TABLE items (id int PRIMARY KEY, val text)");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // PREPARE an INSERT
    let prep_body = encode_prepare_body("INSERT INTO items (id, val) VALUES (1, 'test')");
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Extract the prepared ID from the response body.
    // Body format: [i32 kind=0x0004][u16 id_len=16][bytes id]
    assert!(resp.body.len() >= 22, "PREPARED response too short");
    let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
    assert_eq!(kind, 0x0004, "expected PREPARED result kind");
    let id_len = u16::from_be_bytes(resp.body[4..6].try_into().unwrap()) as usize;
    assert_eq!(id_len, 16);
    let mut prepared_id = [0u8; 16];
    prepared_id.copy_from_slice(&resp.body[6..22]);

    // EXECUTE the prepared statement.
    let mut exec_body = Vec::new();
    exec_body.extend_from_slice(&16u16.to_be_bytes()); // id_len
    exec_body.extend_from_slice(&prepared_id);
    exec_body.extend_from_slice(&0u16.to_be_bytes()); // consistency ONE
    exec_body.push(0); // flags: no bound values
    send_raw_frame(&mut stream, Opcode::Execute, &exec_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
}

/// Exercises the full set of system table queries that cqlsh sends during
/// startup introspection. This is the sequence that caused "'local' not found
/// in keyspace 'system'" and similar errors.
#[tokio::test]
async fn cqlsh_introspection_queries_all_succeed() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // cqlsh startup introspection queries — these must all return RESULT (Rows).
    let introspection_queries = [
        "SELECT * FROM system.local",
        "SELECT * FROM system.peers",
        "SELECT * FROM system.peers_v2",
        "SELECT * FROM system_schema.keyspaces",
        "SELECT * FROM system_schema.tables",
        "SELECT * FROM system_schema.columns",
        "SELECT * FROM system_schema.types",
        "SELECT * FROM system_schema.functions",
        "SELECT * FROM system_schema.aggregates",
        "SELECT * FROM system_schema.triggers",
        "SELECT * FROM system_schema.views",
        "SELECT * FROM system_schema.indexes",
    ];

    for cql in &introspection_queries {
        let query = encode_query_body(cql);
        send_raw_frame(&mut stream, Opcode::Query, &query).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);

        // Verify it's a Rows result (kind = 0x0002)
        let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
        assert_eq!(kind, 0x0002, "{cql} should return Rows result");
    }
}

/// Verifies system.local returns the `tokens` column (set<text>).
/// Regression: cqlsh prints "'local' not found in keyspace 'system'" when
/// the tokens column is missing from system_schema.columns metadata.
#[tokio::test]
async fn cqlsh_system_local_has_tokens_column() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Query system_schema.columns for system.local columns
    let query = encode_query_body("SELECT * FROM system_schema.columns");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // The response body should contain "tokens" somewhere in the row data.
    // Simple check: the bytes for "tokens" must appear in the result.
    let body_str = String::from_utf8_lossy(&resp.body);
    assert!(
        body_str.contains("tokens"),
        "system_schema.columns must include a 'tokens' entry for system.local"
    );
}

/// Full cqlsh-like workflow: connect, introspect, create schema, write, read.
#[tokio::test]
async fn cqlsh_full_workflow() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Phase 1: Introspection (what cqlsh does on startup)
    for cql in &[
        "SELECT * FROM system.local",
        "SELECT * FROM system_schema.keyspaces",
        "SELECT * FROM system_schema.tables",
        "SELECT * FROM system_schema.columns",
    ] {
        let query = encode_query_body(cql);
        send_raw_frame(&mut stream, Opcode::Query, &query).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);
    }

    // Phase 2: DDL
    let ddl_queries = [
        "CREATE KEYSPACE smoke_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
        "USE smoke_ks",
        "CREATE TABLE users (id int PRIMARY KEY, name text, email text)",
        "CREATE TABLE events (user_id int, ts timestamp, data text, PRIMARY KEY (user_id, ts))",
    ];
    for cql in &ddl_queries {
        let query = encode_query_body(cql);
        send_raw_frame(&mut stream, Opcode::Query, &query).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);
    }

    // Phase 3: DML writes
    let insert_queries = [
        "INSERT INTO users (id, name, email) VALUES (1, 'Alice', 'alice@example.com')",
        "INSERT INTO users (id, name, email) VALUES (2, 'Bob', 'bob@example.com')",
        "INSERT INTO events (user_id, ts, data) VALUES (1, 1000, 'login')",
        "INSERT INTO events (user_id, ts, data) VALUES (1, 2000, 'logout')",
    ];
    for cql in &insert_queries {
        let query = encode_query_body(cql);
        send_raw_frame(&mut stream, Opcode::Query, &query).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);
    }

    // Phase 4: DML reads
    let select_queries = [
        "SELECT * FROM users WHERE id = 1",
        "SELECT * FROM users WHERE id = 2",
        "SELECT * FROM events WHERE user_id = 1",
    ];
    for cql in &select_queries {
        let query = encode_query_body(cql);
        send_raw_frame(&mut stream, Opcode::Query, &query).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);
        let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
        assert_eq!(kind, 0x0002, "{cql} should return Rows");
        // Verify at least 1 row returned (row count at varying offset, but body should be non-trivial)
        assert!(resp.body.len() > 20, "{cql} should return non-empty rows");
    }

    // Phase 5: UPDATE and DELETE
    let mutate_queries = [
        "UPDATE users SET name = 'Alice Updated' WHERE id = 1",
        "DELETE FROM events WHERE user_id = 1 AND ts = 1000",
    ];
    for cql in &mutate_queries {
        let query = encode_query_body(cql);
        send_raw_frame(&mut stream, Opcode::Query, &query).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);
    }

    // Phase 6: Verify update took effect
    let query = encode_query_body("SELECT * FROM users WHERE id = 1");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    // Should contain "Alice Updated" in the response
    let body_str = String::from_utf8_lossy(&resp.body);
    assert!(
        body_str.contains("Alice Updated"),
        "updated name should appear in SELECT result"
    );
}

/// Regression: partition-level DELETE on a clustered table must succeed
/// end-to-end (memtable accept → SELECT after).
///
/// Reproduces examples/cql-comprehensive/queries.cql:90 — `DELETE FROM
/// delete_test WHERE pk = 2;` followed by `SELECT * FROM delete_test
/// WHERE pk = 2;`. Pre-fix, the strict clustering-shape guard added in
/// the timeuuid flush-wedge fix rejected the row that the bridge builds
/// for the partition delete (empty clustering on a clustered table) at
/// memtable boundary, surfacing as `NoHostAvailable: server error:
/// storage error: invalid data: ks.delete_test (clustering): clustering
/// bytes are empty but schema declares 1 clustering column(s)` on the
/// next SELECT.
#[tokio::test]
async fn partition_delete_on_clustered_table_does_not_wedge_validator() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    let setup = [
        "CREATE KEYSPACE part_del_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
        "USE part_del_ks",
        "CREATE TABLE delete_test (pk int, ck int, v text, PRIMARY KEY (pk, ck))",
        "INSERT INTO delete_test (pk, ck, v) VALUES (1, 1, 'a')",
        "INSERT INTO delete_test (pk, ck, v) VALUES (1, 2, 'b')",
        "INSERT INTO delete_test (pk, ck, v) VALUES (2, 1, 'c')",
        "INSERT INTO delete_test (pk, ck, v) VALUES (2, 2, 'd')",
        // Row-level delete (control case — already worked pre-fix).
        "DELETE FROM delete_test WHERE pk = 1 AND ck = 2",
        // Partition-level delete — the regression case.
        "DELETE FROM delete_test WHERE pk = 2",
    ];
    for cql in &setup {
        let query = encode_query_body(cql);
        send_raw_frame(&mut stream, Opcode::Query, &query).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);
    }

    // The follow-up SELECT must succeed — pre-fix this returned a server
    // error because the partition-tombstone Row got rejected on flush.
    let query = encode_query_body("SELECT * FROM delete_test WHERE pk = 2");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
    assert_eq!(
        kind, 0x0002,
        "SELECT after partition delete should return Rows"
    );
}

/// M7 / T5: QUERY before STARTUP must be rejected with ERROR(Protocol).
/// Regression test for Critical-rated auth bypass threat (T5, risk 9).
#[tokio::test]
async fn query_before_startup_returns_protocol_error() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();

    // Send QUERY directly without STARTUP — should be rejected
    let query = b"SELECT * FROM system.local";
    let mut body = Vec::new();
    body.extend_from_slice(&(query.len() as i32).to_be_bytes());
    body.extend_from_slice(query);
    body.extend_from_slice(&1u16.to_be_bytes()); // consistency ONE
    body.push(0); // flags
    send_raw_frame(&mut stream, Opcode::Query, &body).await;

    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::Error,
        "must get ERROR for query before STARTUP"
    );
    let error_code = i32::from_be_bytes(resp.body[..4].try_into().unwrap());
    assert_eq!(error_code, 0x000A, "must be Protocol error (0x000A)");
}

#[tokio::test]
async fn stream_id_preserved() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();

    // Send STARTUP with stream_id = 42
    let mut body = BytesMut::new();
    body.put_u16(1);
    let key = b"CQL_VERSION";
    body.put_u16(key.len() as u16);
    body.put_slice(key);
    let val = b"3.0.0";
    body.put_u16(val.len() as u16);
    body.put_slice(val);

    let header = FrameHeader {
        version: 0x04, // v4 — raw TCP tests don't implement v5 framing
        flags: 0,
        stream_id: 42,
        opcode: Opcode::Startup,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(&body);
    stream.write_all(&buf).await.unwrap();

    // Read response and verify stream_id is preserved
    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.header.stream_id, 42,
        "response stream_id must match request"
    );
}

// ── SUBSCRIBE tests ──────────────────────────────────────────────────────

#[tokio::test]
async fn subscribe_every_receives_streaming_frames() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace and table
    let body = encode_query_body(
        "CREATE KEYSPACE sub_test WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 1).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Result);

    let body = encode_query_body("CREATE TABLE sub_test.data (id text PRIMARY KEY, value text)");
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 2).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Result);

    // Insert some data
    let body = encode_query_body("INSERT INTO sub_test.data (id, value) VALUES ('k1', 'v1')");
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 3).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Result);

    // Subscribe with 500ms polling interval (minimum allowed)
    let body = encode_query_body("SUBSCRIBE SELECT * FROM sub_test.data EVERY 500ms");
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 10).await;

    // First response: void ACK
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Result, "should get void ACK");
    assert_eq!(resp.header.stream_id, 10);

    // Second frame: first polling result (streaming flag set)
    let resp = timeout(Duration::from_secs(3), read_frame(&mut stream))
        .await
        .expect("should receive streaming frame within 3s");
    assert_eq!(resp.opcode, Opcode::Result);
    assert_eq!(resp.header.stream_id, 10);
    assert_ne!(
        resp.header.flags & STREAMING_FLAG,
        0,
        "streaming flag must be set"
    );
    // Body should contain rows (non-empty)
    assert!(
        !resp.body.is_empty(),
        "streaming frame should have row data"
    );

    // Send UNSUBSCRIBE to cancel
    let body = encode_query_body("UNSUBSCRIBE");
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 11).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Result);
}

#[tokio::test]
async fn subscribe_without_every_returns_error() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace and table
    let body = encode_query_body(
        "CREATE KEYSPACE sub_err WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 1).await;
    read_frame(&mut stream).await;

    let body = encode_query_body("CREATE TABLE sub_err.t (id text PRIMARY KEY)");
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 2).await;
    read_frame(&mut stream).await;

    // SUBSCRIBE without EVERY — should return error
    let body = encode_query_body("SUBSCRIBE SELECT * FROM sub_err.t");
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 3).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::Error,
        "subscribe without EVERY should fail"
    );
}

#[tokio::test]
async fn unsubscribe_returns_void_result() {
    // UNSUBSCRIBE without active subscriptions should still succeed.
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    let body = encode_query_body("UNSUBSCRIBE");
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 1).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(resp.opcode, Opcode::Result);
}

#[tokio::test]
async fn subscribe_max_subscriptions_enforced() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create table
    let body = encode_query_body(
        "CREATE KEYSPACE sub_max WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 1).await;
    read_frame(&mut stream).await;

    let body = encode_query_body("CREATE TABLE sub_max.t (id text PRIMARY KEY)");
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 2).await;
    read_frame(&mut stream).await;

    // Create 8 subscriptions (the max) — use long polling interval to avoid
    // interleaved streaming frames confusing the ACK reads.
    for i in 0..8u16 {
        let body = encode_query_body("SUBSCRIBE SELECT * FROM sub_max.t EVERY 60s");
        send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 100 + i as i16).await;
        let resp = read_frame(&mut stream).await;
        assert_eq!(
            resp.opcode,
            Opcode::Result,
            "subscription {i} should succeed"
        );
    }

    // 9th subscription should fail
    let body = encode_query_body("SUBSCRIBE SELECT * FROM sub_max.t EVERY 60s");
    send_raw_frame_with_stream(&mut stream, Opcode::Query, &body, 200).await;
    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::Error,
        "9th subscription should be rejected"
    );
}

// ── UDT integration tests ────────────────────────────────────────────────

#[tokio::test]
async fn create_type_and_use_in_table() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace
    let query = encode_query_body(
        "CREATE KEYSPACE udt_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // USE keyspace
    let query = encode_query_body("USE udt_ks");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // CREATE TYPE
    let query = encode_query_body("CREATE TYPE address (street text, city text, zip int)");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    // Verify it's a SchemaChange result (kind = 0x0005)
    let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
    assert_eq!(kind, 0x0005, "CREATE TYPE should return SchemaChange");

    // CREATE TABLE with frozen<address> column
    let query = encode_query_body("CREATE TABLE users (id int PRIMARY KEY, home frozen<address>)");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // INSERT with UDT literal (field names as quoted strings)
    let query = encode_query_body(
        "INSERT INTO users (id, home) VALUES (1, {'street': '123 Main', 'city': 'Springfield', 'zip': 62701})",
    );
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // SELECT and verify the result
    let query = encode_query_body("SELECT * FROM users WHERE id = 1");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
    assert_eq!(kind, 0x0002, "SELECT should return Rows");
    // Verify row data contains our UDT values
    let body_str = String::from_utf8_lossy(&resp.body);
    assert!(
        body_str.contains("123 Main"),
        "SELECT result should contain UDT street value"
    );
    assert!(
        body_str.contains("Springfield"),
        "SELECT result should contain UDT city value"
    );
}

#[tokio::test]
async fn create_type_if_not_exists() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace
    let query = encode_query_body(
        "CREATE KEYSPACE udt_ine_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let query = encode_query_body("USE udt_ine_ks");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Create type first time
    let query = encode_query_body("CREATE TYPE address (street text, city text)");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Create same type again with IF NOT EXISTS — should succeed without error
    let query = encode_query_body("CREATE TYPE IF NOT EXISTS address (street text, city text)");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
}

#[tokio::test]
async fn drop_type_if_exists() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace
    let query = encode_query_body(
        "CREATE KEYSPACE udt_die_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let query = encode_query_body("USE udt_die_ks");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // DROP TYPE IF EXISTS on nonexistent type — should succeed without error
    let query = encode_query_body("DROP TYPE IF EXISTS nonexistent_type");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Create type, then drop it, then drop again with IF EXISTS
    let query = encode_query_body("CREATE TYPE temp_type (x text)");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let query = encode_query_body("DROP TYPE temp_type");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Drop again with IF EXISTS — should succeed
    let query = encode_query_body("DROP TYPE IF EXISTS temp_type");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
}

#[tokio::test]
async fn alter_type_add_field() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace
    let query = encode_query_body(
        "CREATE KEYSPACE udt_alter_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let query = encode_query_body("USE udt_alter_ks");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Create type with one field
    let query = encode_query_body("CREATE TYPE address (street text)");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // ALTER TYPE ADD city text
    let query = encode_query_body("ALTER TYPE address ADD city text");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Verify via system_schema.types that the new field appears
    let query = encode_query_body("SELECT * FROM system_schema.types");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let body_str = String::from_utf8_lossy(&resp.body);
    assert!(
        body_str.contains("address"),
        "system_schema.types should contain the altered type"
    );
    assert!(
        body_str.contains("city"),
        "system_schema.types should show the added field 'city'"
    );
    assert!(
        body_str.contains("street"),
        "system_schema.types should still show the original field 'street'"
    );
}

#[tokio::test]
async fn system_schema_types_queryable() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Query system_schema.types before any types exist — should return empty Rows
    let query = encode_query_body("SELECT * FROM system_schema.types");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
    assert_eq!(kind, 0x0002, "should return Rows");

    // Create keyspace and type
    let query = encode_query_body(
        "CREATE KEYSPACE udt_sys_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let query = encode_query_body("USE udt_sys_ks");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let query = encode_query_body("CREATE TYPE contact (name text, phone text, email text)");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Query system_schema.types — should now contain our type
    let query = encode_query_body("SELECT * FROM system_schema.types");
    send_raw_frame(&mut stream, Opcode::Query, &query).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
    assert_eq!(kind, 0x0002, "should return Rows");

    let body_str = String::from_utf8_lossy(&resp.body);
    assert!(
        body_str.contains("udt_sys_ks"),
        "system_schema.types should contain our keyspace"
    );
    assert!(
        body_str.contains("contact"),
        "system_schema.types should contain our type name"
    );
    assert!(
        body_str.contains("name"),
        "system_schema.types should list field 'name'"
    );
    assert!(
        body_str.contains("phone"),
        "system_schema.types should list field 'phone'"
    );
    assert!(
        body_str.contains("email"),
        "system_schema.types should list field 'email'"
    );
}

// ── QUERY frame with bind values (filtering bug) ────────────────────────
//
// Regression test for ferrosa-memory bug: QUERY frames with bind values
// (query_with_values) must correctly substitute bind markers and return
// matching rows. This tests the exact code path that debug_dynamic_query_
// with_bind_values and debug_query_bind_values_vs_inline exercise.

/// Encode a CQL v4 QUERY frame body WITH bind values.
///
/// Frame format:
///   [int query_len][bytes query][short consistency][byte flags][short n][value*]
/// Each value: [int len][bytes data]
fn encode_query_body_with_values(query: &str, values: &[&[u8]]) -> Vec<u8> {
    let query_bytes = query.as_bytes();
    let mut body = Vec::new();
    // [int] query string length + bytes
    body.extend_from_slice(&(query_bytes.len() as i32).to_be_bytes());
    body.extend_from_slice(query_bytes);
    // [short] consistency = ONE
    body.extend_from_slice(&1u16.to_be_bytes());
    // [byte] flags: bit 0 = values present
    body.push(0x01);
    // [short] number of values
    body.extend_from_slice(&(values.len() as u16).to_be_bytes());
    // Each value: [int len][bytes]
    for val in values {
        body.extend_from_slice(&(val.len() as i32).to_be_bytes());
        body.extend_from_slice(val);
    }
    body
}

/// Encode a CQL v4 EXECUTE frame body with positional bind values.
fn encode_execute_body_with_values(prepared_id: &[u8; 16], values: &[&[u8]]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&16u16.to_be_bytes()); // prepared id len
    body.extend_from_slice(prepared_id);
    body.extend_from_slice(&1u16.to_be_bytes()); // consistency = ONE
    body.push(0x01); // values present
    body.extend_from_slice(&(values.len() as u16).to_be_bytes());
    for val in values {
        body.extend_from_slice(&(val.len() as i32).to_be_bytes());
        body.extend_from_slice(val);
    }
    body
}

/// Extract row count from a CQL RESULT Rows frame body.
fn extract_row_count_from_result(body: &[u8]) -> i32 {
    assert!(body.len() >= 4, "result body too short");
    let kind = i32::from_be_bytes(body[0..4].try_into().unwrap());
    assert_eq!(kind, 0x0002, "expected Rows result kind, got {kind:#06x}");
    // flags at offset 4..8
    let _flags = i32::from_be_bytes(body[4..8].try_into().unwrap());
    let col_count = i32::from_be_bytes(body[8..12].try_into().unwrap()) as usize;
    let mut off = 12;
    // Skip keyspace string
    let ks_len = u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
    off += 2 + ks_len;
    // Skip table string
    let tbl_len = u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
    off += 2 + tbl_len;
    // Skip column specs
    for _ in 0..col_count {
        let name_len = u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
        off += 2 + name_len;
        let type_id = u16::from_be_bytes(body[off..off + 2].try_into().unwrap());
        off += 2;
        match type_id {
            0x0020 | 0x0022 => off += 2, // List/Set: element type_id
            0x0021 => off += 4,          // Map: key + val type_ids
            0x0031 => {
                let n = u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
                off += 2 + n * 2;
            }
            _ => {}
        }
    }
    // row_count
    i32::from_be_bytes(body[off..off + 4].try_into().unwrap())
}

/// Return the raw column bytes for the first row in a Rows result.
fn extract_first_row_values_from_result(body: &[u8]) -> Vec<Option<Vec<u8>>> {
    assert!(body.len() >= 4, "result body too short");
    let kind = i32::from_be_bytes(body[0..4].try_into().unwrap());
    assert_eq!(kind, 0x0002, "expected Rows result kind, got {kind:#06x}");

    let col_count = i32::from_be_bytes(body[8..12].try_into().unwrap()) as usize;
    let mut off = 12;

    let ks_len = u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
    off += 2 + ks_len;
    let tbl_len = u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
    off += 2 + tbl_len;

    for _ in 0..col_count {
        let name_len = u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
        off += 2 + name_len;
        let type_id = u16::from_be_bytes(body[off..off + 2].try_into().unwrap());
        off += 2;
        match type_id {
            0x0000 => {
                let custom_len =
                    u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
                off += 2 + custom_len;
            }
            0x0020 | 0x0022 => off += 2, // List/Set element type
            0x0021 => off += 4,          // Map key/value type
            0x0030 => {
                let ks_len = u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
                off += 2 + ks_len;
                let type_name_len =
                    u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
                off += 2 + type_name_len;
                let field_count =
                    u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
                off += 2;
                for _ in 0..field_count {
                    let field_name_len =
                        u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
                    off += 2 + field_name_len;
                    let nested_type_id = u16::from_be_bytes(body[off..off + 2].try_into().unwrap());
                    off += 2;
                    match nested_type_id {
                        0x0000 => {
                            let nested_len =
                                u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
                            off += 2 + nested_len;
                        }
                        0x0020 | 0x0022 => off += 2,
                        0x0021 => off += 4,
                        _ => {}
                    }
                }
            }
            0x0031 => {
                let n = u16::from_be_bytes(body[off..off + 2].try_into().unwrap()) as usize;
                off += 2 + n * 2;
            }
            _ => {}
        }
    }

    let row_count = i32::from_be_bytes(body[off..off + 4].try_into().unwrap()) as usize;
    off += 4;
    assert!(row_count >= 1, "expected at least one row");

    let mut values = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let len = i32::from_be_bytes(body[off..off + 4].try_into().unwrap());
        off += 4;
        if len < 0 {
            values.push(None);
        } else {
            let len = len as usize;
            values.push(Some(body[off..off + len].to_vec()));
            off += len;
        }
    }
    values
}

#[tokio::test]
async fn query_with_bind_values_returns_matching_rows() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace + table
    let body = encode_query_body(
        "CREATE KEYSPACE bv WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let body = encode_query_body(
        "CREATE TABLE bv.entities (\
         tenant_id uuid, session_id uuid, entity_id uuid, \
         entity_name text, entity_type text, \
         PRIMARY KEY ((tenant_id, session_id), entity_id))",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let tid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    let sid = "11111111-2222-3333-4444-555555555555";

    // Insert 2 rows with inline values
    for (eid, name, etype) in [
        ("00000001-0000-0000-0000-000000000001", "Alice", "person"),
        ("00000002-0000-0000-0000-000000000002", "Rust", "concept"),
    ] {
        let body = encode_query_body(&format!(
            "INSERT INTO bv.entities \
             (tenant_id, session_id, entity_id, entity_name, entity_type) \
             VALUES ({tid}, {sid}, {eid}, '{name}', '{etype}')"
        ));
        send_raw_frame(&mut stream, Opcode::Query, &body).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);
    }

    // Query 1: inline values (baseline) — should return 2 rows
    let body = encode_query_body(&format!(
        "SELECT * FROM bv.entities \
         WHERE tenant_id = {tid} AND session_id = {sid}"
    ));
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let inline_count = extract_row_count_from_result(&resp.body);
    assert_eq!(inline_count, 2, "inline query should return 2 rows");

    // Query 2: bind values via QUERY frame — must also return 2 rows
    let tid_uuid = uuid::Uuid::parse_str(tid).unwrap();
    let sid_uuid = uuid::Uuid::parse_str(sid).unwrap();
    let body = encode_query_body_with_values(
        "SELECT * FROM bv.entities WHERE tenant_id = ? AND session_id = ?",
        &[tid_uuid.as_bytes(), sid_uuid.as_bytes()],
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let bind_count = extract_row_count_from_result(&resp.body);
    assert_eq!(
        bind_count, 2,
        "QUERY with bind values should return 2 rows (got {bind_count}); \
         bind values in QUERY frame may not be substituted correctly"
    );
}

/// Encode a CQL v4 QUERY frame body with bind values AND page_size
/// (flags = 0x05 = VALUES | PAGE_SIZE), mimicking cdrs-tokio's default behavior.
fn encode_query_body_with_values_and_page_size(
    query: &str,
    values: &[&[u8]],
    page_size: i32,
) -> Vec<u8> {
    let query_bytes = query.as_bytes();
    let mut body = Vec::new();
    body.extend_from_slice(&(query_bytes.len() as i32).to_be_bytes());
    body.extend_from_slice(query_bytes);
    // [short] consistency = ONE
    body.extend_from_slice(&1u16.to_be_bytes());
    // [byte] flags: bit 0x01 = values, bit 0x04 = page_size
    body.push(0x05);
    // [short] number of values
    body.extend_from_slice(&(values.len() as u16).to_be_bytes());
    // Each value: [int len][bytes]
    for val in values {
        body.extend_from_slice(&(val.len() as i32).to_be_bytes());
        body.extend_from_slice(val);
    }
    // [int] page_size
    body.extend_from_slice(&page_size.to_be_bytes());
    body
}

#[tokio::test]
async fn query_with_bind_values_and_page_size_flag() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace + table
    let body = encode_query_body(
        "CREATE KEYSPACE bvp WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let body = encode_query_body(
        "CREATE TABLE bvp.items (\
         tenant_id uuid, session_id uuid, entity_id uuid, \
         entity_name text, \
         PRIMARY KEY ((tenant_id, session_id), entity_id))",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let tid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    let sid = "11111111-2222-3333-4444-555555555555";

    // Insert 3 rows
    for (eid, name) in [
        ("00000001-0000-0000-0000-000000000001", "Alice"),
        ("00000002-0000-0000-0000-000000000002", "Bob"),
        ("00000003-0000-0000-0000-000000000003", "Carol"),
    ] {
        let body = encode_query_body(&format!(
            "INSERT INTO bvp.items \
             (tenant_id, session_id, entity_id, entity_name) \
             VALUES ({tid}, {sid}, {eid}, '{name}')"
        ));
        send_raw_frame(&mut stream, Opcode::Query, &body).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);
    }

    // Send QUERY with bind values AND page_size flag (0x05), like cdrs-tokio does
    let tid_uuid = uuid::Uuid::parse_str(tid).unwrap();
    let sid_uuid = uuid::Uuid::parse_str(sid).unwrap();
    let body = encode_query_body_with_values_and_page_size(
        "SELECT * FROM bvp.items WHERE tenant_id = ? AND session_id = ?",
        &[tid_uuid.as_bytes(), sid_uuid.as_bytes()],
        5000, // page_size
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let count = extract_row_count_from_result(&resp.body);
    assert_eq!(
        count, 3,
        "QUERY with bind values + page_size flag should return 3 rows, \
         got {count} — page_size flag may be corrupting bind value parsing"
    );
}

/// Exact ferrosa-memory entity_store scenario: composite UUID PK,
/// bind values in QUERY frame, specific column selection.
#[tokio::test]
async fn query_with_bind_values_entity_store_scenario() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace
    let body = encode_query_body(
        "CREATE KEYSPACE agent_memory WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Create entity_store with same schema as ferrosa-memory DDL
    let body = encode_query_body(
        "CREATE TABLE agent_memory.entity_store (\
         tenant_id uuid, entity_id uuid, session_id uuid, \
         entity_name text, entity_type text, source_fold_id uuid, \
         context_snippet text, confidence float, created_at timestamp, \
         PRIMARY KEY ((tenant_id, session_id), entity_id))",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let tid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    let sid = "11111111-2222-3333-4444-555555555555";
    let eid = "66666666-7777-8888-9999-aaaaaaaaaaaa";

    // Insert via inline (known working path)
    let body = encode_query_body(&format!(
        "INSERT INTO agent_memory.entity_store \
         (tenant_id, session_id, entity_id, entity_name, entity_type, \
          context_snippet, confidence, created_at) \
         VALUES ({tid}, {sid}, {eid}, 'test-entity', 'concept', \
                 'test context', 1.0, 1711036800000)"
    ));
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Query 1: inline values (baseline)
    let body = encode_query_body(&format!(
        "SELECT entity_id, entity_name, entity_type, source_fold_id, \
         context_snippet, confidence, created_at \
         FROM agent_memory.entity_store \
         WHERE tenant_id = {tid} AND session_id = {sid}"
    ));
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let inline_count = extract_row_count_from_result(&resp.body);
    assert_eq!(inline_count, 1, "inline query should return 1 row");

    // Query 2: bind values (the path ferrosa-memory uses)
    let tid_uuid = uuid::Uuid::parse_str(tid).unwrap();
    let sid_uuid = uuid::Uuid::parse_str(sid).unwrap();
    let body = encode_query_body_with_values(
        "SELECT entity_id, entity_name, entity_type, source_fold_id, \
         context_snippet, confidence, created_at \
         FROM agent_memory.entity_store \
         WHERE tenant_id = ? AND session_id = ?",
        &[tid_uuid.as_bytes(), sid_uuid.as_bytes()],
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let bind_count = extract_row_count_from_result(&resp.body);
    assert_eq!(
        bind_count, 1,
        "bind value QUERY should return 1 row, got {bind_count}"
    );

    // Query 3: bind values + ALLOW FILTERING (exact query from ferrosa_bugs.rs)
    let body = encode_query_body_with_values(
        "SELECT entity_id, entity_name, entity_type, source_fold_id, \
         context_snippet, confidence, created_at \
         FROM agent_memory.entity_store \
         WHERE tenant_id = ? AND session_id = ? ALLOW FILTERING",
        &[tid_uuid.as_bytes(), sid_uuid.as_bytes()],
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let af_count = extract_row_count_from_result(&resp.body);
    assert_eq!(
        af_count, 1,
        "bind value QUERY with ALLOW FILTERING should return 1 row, got {af_count}"
    );

    // Query 4: bind values + page_size flag (what cdrs-tokio actually sends)
    let body = encode_query_body_with_values_and_page_size(
        "SELECT entity_id, entity_name, entity_type, source_fold_id, \
         context_snippet, confidence, created_at \
         FROM agent_memory.entity_store \
         WHERE tenant_id = ? AND session_id = ? ALLOW FILTERING",
        &[tid_uuid.as_bytes(), sid_uuid.as_bytes()],
        5000,
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let paged_count = extract_row_count_from_result(&resp.body);
    assert_eq!(
        paged_count, 1,
        "bind value QUERY with ALLOW FILTERING + page_size should return 1 row, \
         got {paged_count}"
    );
}

#[tokio::test]
async fn prepared_update_existing_entity_store_row_is_visible_to_readback() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    let body = encode_query_body(
        "CREATE KEYSPACE agent_memory WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let body = encode_query_body(
        "CREATE TABLE agent_memory.entity_store (\
         tenant_id uuid, session_id uuid, entity_id uuid, \
         entity_name text, updated_at timestamp, entity_embedding vector<float, 3>, \
         PRIMARY KEY ((tenant_id, session_id), entity_id))",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let tid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    let sid = "11111111-2222-3333-4444-555555555555";
    let eid = "66666666-7777-8888-9999-aaaaaaaaaaaa";

    let body = encode_query_body(&format!(
        "INSERT INTO agent_memory.entity_store \
         (tenant_id, session_id, entity_id, entity_name, updated_at) \
         VALUES ({tid}, {sid}, {eid}, 'test-entity', 1711036800000)"
    ));
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let prep_body = encode_prepare_body(
        "UPDATE agent_memory.entity_store \
         SET updated_at = ?, entity_embedding = ? \
         WHERE tenant_id = ? AND session_id = ? AND entity_id = ?",
    );
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    assert!(resp.body.len() >= 22, "PREPARED response too short");
    let kind = i32::from_be_bytes(resp.body[0..4].try_into().unwrap());
    assert_eq!(kind, 0x0004, "expected PREPARED result kind");
    let mut prepared_id = [0u8; 16];
    prepared_id.copy_from_slice(&resp.body[6..22]);

    let updated_at = 1712036800000i64.to_be_bytes();
    let embedding = ferrosa_index::vec_f32_to_bytes(&[1.0, 2.0, 3.0]);
    let tid_uuid = uuid::Uuid::parse_str(tid).unwrap();
    let sid_uuid = uuid::Uuid::parse_str(sid).unwrap();
    let eid_uuid = uuid::Uuid::parse_str(eid).unwrap();
    let exec_body = encode_execute_body_with_values(
        &prepared_id,
        &[
            &updated_at,
            &embedding,
            tid_uuid.as_bytes(),
            sid_uuid.as_bytes(),
            eid_uuid.as_bytes(),
        ],
    );
    send_raw_frame(&mut stream, Opcode::Execute, &exec_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let body = encode_query_body(&format!(
        "SELECT updated_at, entity_embedding \
         FROM agent_memory.entity_store \
         WHERE tenant_id = {tid} AND session_id = {sid} AND entity_id = {eid}"
    ));
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let values = extract_first_row_values_from_result(&resp.body);
    assert_eq!(values.len(), 2, "expected updated_at and entity_embedding");
    assert_eq!(
        values[0].as_deref(),
        Some(updated_at.as_slice()),
        "updated_at should reflect the prepared UPDATE value"
    );
    assert_eq!(
        values[1].as_deref(),
        Some(embedding.as_slice()),
        "entity_embedding should reflect the prepared UPDATE value"
    );
}

#[tokio::test]
async fn query_with_bind_values_allow_filtering() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Create keyspace + table with PK = id, non-PK = category
    let body = encode_query_body(
        "CREATE KEYSPACE bvf WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let body =
        encode_query_body("CREATE TABLE bvf.items (id int PRIMARY KEY, category text, score int)");
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    // Insert 4 rows: 2 tech, 2 art
    for (id, cat, score) in [
        (1, "tech", 10),
        (2, "art", 20),
        (3, "tech", 30),
        (4, "art", 40),
    ] {
        let body = encode_query_body(&format!(
            "INSERT INTO bvf.items (id, category, score) VALUES ({id}, '{cat}', {score})"
        ));
        send_raw_frame(&mut stream, Opcode::Query, &body).await;
        let resp = read_frame(&mut stream).await;
        assert_result(&resp);
    }

    // Query with bind values on non-PK column + ALLOW FILTERING
    // category = 'tech' as a CQL varchar bind value
    let category_bytes = b"tech";
    let body = encode_query_body_with_values(
        "SELECT * FROM bvf.items WHERE category = ? ALLOW FILTERING",
        &[category_bytes],
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    let filtered_count = extract_row_count_from_result(&resp.body);
    assert_eq!(
        filtered_count, 2,
        "ALLOW FILTERING with bind value category='tech' should return 2 rows, \
         got {filtered_count}"
    );
}

// ── CQL v5 negotiation tests ────────────────────────────────────────────────
//
// Ferrosa-CQL now accepts native protocol v5. The STARTUP/READY exchange still
// uses legacy 9-byte envelopes; after READY the connection switches to modern
// v5 framing (length-prefixed segments with per-segment CRCs). This keeps legacy
// drivers working for the handshake while letting v5-aware clients use the full
// modern transport afterwards.

/// A v5 STARTUP now completes the handshake and replies READY at 0x85. The
/// handshake itself still uses legacy 9-byte envelopes; modern v5 framing is
/// enabled only after READY/ERROR.
#[tokio::test]
async fn v5_startup_is_accepted_and_replies_ready_at_v5() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();

    // Send a v5 STARTUP (version byte 0x05 + USE_BETA flag).
    stream.write_all(&encode_startup_frame_v5()).await.unwrap();

    // The server now supports v5: STARTUP → READY at 0x85.
    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::Ready,
        "v5 STARTUP must be accepted with READY"
    );
    assert_eq!(
        resp.header.version, 0x85,
        "the READY response must carry negotiated v5 byte 0x85"
    );
}

/// Parse the bind-variable `col_count` from a RESULT/Prepared body.
///
/// Body layout starting at byte 0:
///   [0..4]   i32 kind = 0x0004
///   [4..6]   u16 id_len = 16
///   [6..22]  16 bytes id
///   [22..26] i32 bind_flags
///   [26..30] i32 bind_col_count  ← returned by this function
fn extract_bind_col_count_from_prepared_response(body: &[u8]) -> i32 {
    assert!(
        body.len() >= 30,
        "PREPARED response body too short to contain bind_col_count; \
         body len = {}, expected >= 30",
        body.len()
    );
    let kind = i32::from_be_bytes(body[0..4].try_into().unwrap());
    assert_eq!(
        kind, 0x0004,
        "expected Prepared kind (0x0004), got 0x{kind:04X}"
    );
    let id_len = u16::from_be_bytes(body[4..6].try_into().unwrap()) as usize;
    assert_eq!(id_len, 16, "prepared ID length must be 16");
    // bind_flags at offset 22, bind_col_count at offset 26
    i32::from_be_bytes(body[26..30].try_into().unwrap())
}

/// Decode the simple global-table bind metadata emitted by the v4 test server.
///
/// The regression uses only scalar types, so every variable spec ends after its
/// two-byte type id; collection and UDT type parameters are deliberately out of
/// scope for this narrow wire assertion.
fn extract_global_bind_specs_from_prepared_response(body: &[u8]) -> Vec<(String, u16)> {
    let id_len = u16::from_be_bytes(body[4..6].try_into().unwrap()) as usize;
    let mut offset = 6 + id_len;
    let bind_flags = i32::from_be_bytes(body[offset..offset + 4].try_into().unwrap());
    offset += 4;
    assert_eq!(
        bind_flags & 0x0001,
        0x0001,
        "expected global-table metadata"
    );
    let bind_col_count = i32::from_be_bytes(body[offset..offset + 4].try_into().unwrap());
    offset += 4;

    let pk_count = i32::from_be_bytes(body[offset..offset + 4].try_into().unwrap()) as usize;
    offset += 4 + pk_count * 2;
    for _ in 0..2 {
        let string_len = u16::from_be_bytes(body[offset..offset + 2].try_into().unwrap()) as usize;
        offset += 2 + string_len;
    }

    (0..bind_col_count)
        .map(|_| {
            let name_len =
                u16::from_be_bytes(body[offset..offset + 2].try_into().unwrap()) as usize;
            offset += 2;
            let name = std::str::from_utf8(&body[offset..offset + name_len])
                .unwrap()
                .to_string();
            offset += name_len;
            let type_id = u16::from_be_bytes(body[offset..offset + 2].try_into().unwrap());
            offset += 2;
            (name, type_id)
        })
        .collect()
}

/// P0-22 regression: INSERT with 3 `?` bind markers must report col_count = 3.
///
/// This is the canonical external-driver compatibility test.  A strict driver
/// (scylla, gocql, DataStax) reads col_count from the PREPARE response and
/// rejects execute_unpaged when the Rust tuple length != col_count.  Returning
/// col_count = 0 causes:
///   WrongColumnCount { rust_cols: 3, cql_cols: 0 }
#[tokio::test]
async fn prepare_insert_bind_col_count_matches_placeholder_count() {
    let (state, _dir) = setup_state();
    let server = ferrosa_cql::server::CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // DDL: keyspace + table
    let body = encode_query_body(
        "CREATE KEYSPACE p0_22_ins WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let body = encode_query_body("CREATE TABLE p0_22_ins.t (a uuid PRIMARY KEY, b text, c int)");
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    // PREPARE an INSERT with 3 bind markers
    let prep_body = encode_prepare_body("INSERT INTO p0_22_ins.t (a, b, c) VALUES (?, ?, ?)");
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let col_count = extract_bind_col_count_from_prepared_response(&resp.body);
    assert_eq!(
        col_count, 3,
        "PREPARE INSERT with 3 bind markers must report bind col_count = 3; \
         got {col_count}. A strict CQL driver (scylla, gocql, DataStax) would \
         reject execute_unpaged with WrongColumnCount {{ rust_cols: 3, cql_cols: {col_count} }}"
    );
}

/// P0-22 regression: INSERT with 8 `?` bind markers (the fmem entity_store case).
///
/// This exercises the exact statement that failed in ferrosa-memory PR #10 CI:
///   WrongColumnCount { rust_cols: 8, cql_cols: 0 }
#[tokio::test]
async fn prepare_insert_eight_bind_markers_reports_col_count_eight() {
    let (state, _dir) = setup_state();
    let server = ferrosa_cql::server::CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    let body = encode_query_body(
        "CREATE KEYSPACE agent_memory_p0_22 WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    // Mirrors the fmem entity_store schema (minus vector column, which is not
    // part of the failing INSERT).
    let body = encode_query_body(
        "CREATE TABLE agent_memory_p0_22.entity_store (\
         tenant_id uuid, session_id uuid, entity_id uuid, \
         entity_name text, entity_type text, context_snippet text, \
         confidence float, created_at timestamp, \
         PRIMARY KEY ((tenant_id, session_id), entity_id))",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    // This is the exact PREPARE statement from ferrosa_bugs.rs:100-104
    let prep_body = encode_prepare_body(
        "INSERT INTO agent_memory_p0_22.entity_store \
         (tenant_id, session_id, entity_id, entity_name, entity_type, \
          context_snippet, confidence, created_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    );
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let col_count = extract_bind_col_count_from_prepared_response(&resp.body);
    assert_eq!(
        col_count, 8,
        "PREPARE INSERT (entity_store, 8 bind markers) must report bind col_count = 8; \
         got {col_count}. This is the fmem p0-22 failure: \
         WrongColumnCount {{ rust_cols: 8, cql_cols: {col_count} }}"
    );
}

/// P0-22 regression: SELECT with 1 WHERE bind marker must report col_count = 1.
#[tokio::test]
async fn prepare_select_with_one_where_bind_marker_reports_col_count_one() {
    let (state, _dir) = setup_state();
    let server = ferrosa_cql::server::CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    let body = encode_query_body(
        "CREATE KEYSPACE p0_22_sel WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let body = encode_query_body("CREATE TABLE p0_22_sel.t (a uuid PRIMARY KEY, b text)");
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let prep_body = encode_prepare_body("SELECT * FROM p0_22_sel.t WHERE a = ?");
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let col_count = extract_bind_col_count_from_prepared_response(&resp.body);
    assert_eq!(
        col_count, 1,
        "PREPARE SELECT with 1 WHERE bind marker must report bind col_count = 1; \
         got {col_count}"
    );
}

/// A parameterized LIMIT must contribute its synthetic `int` variable spec
/// after the table-column marker in the prepared response.
#[tokio::test]
async fn prepare_select_with_where_and_limit_bind_markers_reports_col_count_two() {
    let (state, _dir) = setup_state();
    let server = ferrosa_cql::server::CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    let body = encode_query_body(
        "CREATE KEYSPACE control WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let body =
        encode_query_body("CREATE TABLE control.vm_health (vm_id uuid PRIMARY KEY, status text)");
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let vm_id = uuid::Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
    let body = encode_query_body(
        "INSERT INTO control.vm_health (vm_id, status) \
         VALUES (aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee, 'healthy')",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let prep_body = encode_prepare_body("SELECT * FROM control.vm_health WHERE vm_id = ? LIMIT ?");
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let col_count = extract_bind_col_count_from_prepared_response(&resp.body);
    assert_eq!(
        col_count, 2,
        "PREPARE SELECT with WHERE ? and LIMIT ? must report two bind column specs; \
         got {col_count}"
    );
    assert_eq!(
        extract_global_bind_specs_from_prepared_response(&resp.body),
        vec![("vm_id".into(), 0x000C), ("[limit]".into(), 0x0009)],
        "PREPARE must advertise LIMIT ? as the synthetic [limit] int variable"
    );

    let mut prepared_id = [0u8; 16];
    prepared_id.copy_from_slice(&resp.body[6..22]);
    let limit = 1i32.to_be_bytes();
    let exec_body = encode_execute_body_with_values(&prepared_id, &[vm_id.as_bytes(), &limit]);
    send_raw_frame(&mut stream, Opcode::Execute, &exec_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);
    assert_eq!(
        extract_row_count_from_result(&resp.body),
        1,
        "the prepared LIMIT value must be accepted during EXECUTE"
    );
}

/// Regression for ferrosa-memory PR #245: a clustering-range SELECT declines
/// the exact-partition prepared fast path, so the generic EXECUTE path must
/// still substitute and enforce `LIMIT ?` before routing the storage read.
#[tokio::test]
async fn prepared_select_bound_limit_constrains_clustering_range() {
    let (state, _dir) = setup_state();
    let server = ferrosa_cql::server::CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    let body = encode_query_body(
        "CREATE KEYSPACE mobile_control WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let body = encode_query_body(
        "CREATE TABLE mobile_control.mobile_control_events (\
         tenant_id text, server_fingerprint text, cursor_bucket int, cursor bigint, \
         event_id uuid, command_id uuid, event_type text, payload blob, created_at timestamp, \
         PRIMARY KEY ((tenant_id, server_fingerprint, cursor_bucket), cursor))",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    for cursor in 1..=5 {
        let body = encode_query_body(&format!(
            "INSERT INTO mobile_control.mobile_control_events \
             (tenant_id, server_fingerprint, cursor_bucket, cursor, event_id) \
             VALUES ('tenant-a', 'server-a', 7, {cursor}, \
             00000000-0000-0000-0000-{cursor:012})"
        ));
        send_raw_frame(&mut stream, Opcode::Query, &body).await;
        assert_result(&read_frame(&mut stream).await);
    }

    let query = "SELECT cursor, event_id, command_id, event_type, payload, created_at \
                 FROM mobile_control.mobile_control_events \
                 WHERE tenant_id = ? AND server_fingerprint = ? AND cursor_bucket = ? \
                 AND cursor > ? LIMIT ?";
    let prep_body = encode_prepare_body(query);
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let prepared = read_frame(&mut stream).await;
    assert_result(&prepared);
    assert_eq!(
        extract_bind_col_count_from_prepared_response(&prepared.body),
        5,
        "the four WHERE markers and synthetic [limit] marker must all be declared"
    );

    let mut prepared_id = [0u8; 16];
    prepared_id.copy_from_slice(&prepared.body[6..22]);
    let bucket = 7i32.to_be_bytes();
    let after_cursor = 0i64.to_be_bytes();
    let limit = 2i32.to_be_bytes();
    let exec_body = encode_execute_body_with_values(
        &prepared_id,
        &[b"tenant-a", b"server-a", &bucket, &after_cursor, &limit],
    );
    send_raw_frame(&mut stream, Opcode::Execute, &exec_body).await;
    let response = read_frame(&mut stream).await;
    assert_result(&response);
    assert_eq!(
        extract_row_count_from_result(&response.body),
        2,
        "LIMIT ? must constrain the generic prepared range read, not return the full partition"
    );
}

/// FRSA-BUG-025 regression: SELECT with WHERE bind markers plus `ANN OF ?`
/// must report all bind marker columns in PREPARE metadata. The ANN query
/// vector is bound against the vector column (`fold_embedding`) and strict
/// drivers reject the prepared statement if this third col_spec is missing.
#[tokio::test]
async fn prepare_select_ann_of_bind_marker_reports_col_count_three() {
    let (state, _dir) = setup_state();
    let server = ferrosa_cql::server::CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    let body = encode_query_body(
        "CREATE KEYSPACE ann_prepare WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let body = encode_query_body(
        "CREATE TABLE ann_prepare.trajectory_folds (\
         session_id uuid, tenant_id uuid, fold_id uuid, \
         fold_embedding vector<float, 3>, fold_summary text, \
         PRIMARY KEY ((session_id, tenant_id), fold_id))",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let prep_body = encode_prepare_body(
        "SELECT fold_id, fold_summary \
         FROM ann_prepare.trajectory_folds \
         WHERE session_id = ? AND tenant_id = ? \
         ORDER BY fold_embedding ANN OF ? LIMIT 5",
    );
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let col_count = extract_bind_col_count_from_prepared_response(&resp.body);
    assert_eq!(
        col_count, 3,
        "PREPARE SELECT with 2 WHERE bind markers plus ANN OF ? must report \
         bind col_count = 3; got {col_count}. Missing the ANN vector col_spec \
         reproduces FRSA-BUG-025 / strict-driver WrongColumnCount."
    );
}

/// P0-22 regression: PREPARE for a table that is not yet in the local schema
/// (simulates Raft schema-replication lag) must return an error, NOT a
/// PREPARED response with col_count = 0.
///
/// Background: In a multi-node ferrosa cluster the CREATE TABLE DDL goes
/// through Raft.  After the leader commits the entry, a follower node may
/// receive a PREPARE on the same connection before its state machine has
/// applied the log entry.  Before this fix, handle_prepare() returned a
/// valid-looking PREPARED result with bind col_count = 0, which caused
/// strict CQL drivers to reject every subsequent execute_unpaged call:
///   WrongColumnCount { rust_cols: N, cql_cols: 0 }
///
/// After the fix, handle_prepare() returns an ERROR (Invalid) when the
/// bound-column count from schema lookup does not match the bind-marker count
/// from the AST, so the driver retries and hits a node with current schema.
#[tokio::test]
async fn prepare_against_missing_table_returns_error_not_col_count_zero() {
    let (state, _dir) = setup_state();
    let server = ferrosa_cql::server::CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    // Intentionally do NOT create the keyspace or table — the table does not
    // exist in the schema on this node (simulates Raft schema lag).
    let prep_body =
        encode_prepare_body("INSERT INTO ghost_ks.ghost_table (a, b, c) VALUES (?, ?, ?)");
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let resp = read_frame(&mut stream).await;

    // Must be ERROR, NOT RESULT
    assert_eq!(
        resp.opcode,
        Opcode::Error,
        "PREPARE against a table not in local schema must return ERROR (not PREPARED \
         with col_count=0). Before p0-22 fix this returned PREPARED with col_count=0, \
         causing WrongColumnCount in strict CQL drivers."
    );
}

/// P0-22 control case: SELECT with no `?` markers must report col_count = 0.
#[tokio::test]
async fn prepare_no_bind_markers_reports_col_count_zero() {
    let (state, _dir) = setup_state();
    let server = ferrosa_cql::server::CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();
    let mut stream = connect_auth_disabled(addr).await;

    let body = encode_query_body(
        "CREATE KEYSPACE p0_22_ctrl WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
    );
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let body = encode_query_body("CREATE TABLE p0_22_ctrl.t (a uuid PRIMARY KEY, b text)");
    send_raw_frame(&mut stream, Opcode::Query, &body).await;
    assert_result(&read_frame(&mut stream).await);

    let prep_body = encode_prepare_body("SELECT * FROM p0_22_ctrl.t");
    send_raw_frame(&mut stream, Opcode::Prepare, &prep_body).await;
    let resp = read_frame(&mut stream).await;
    assert_result(&resp);

    let col_count = extract_bind_col_count_from_prepared_response(&resp.body);
    assert_eq!(
        col_count, 0,
        "PREPARE SELECT with no bind markers must report col_count = 0; \
         got {col_count} (control case)"
    );
}

/// On the same server, v4 and v5 connections both succeed and negotiate
/// independent response versions.
#[tokio::test]
async fn v4_and_v5_connections_work_on_same_server() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();

    // v4 connection: STARTUP → READY at 0x84.
    let mut v4 = TcpStream::connect(addr).await.unwrap();
    send_startup(&mut v4).await;
    let ready4 = read_frame(&mut v4).await;
    assert_eq!(ready4.opcode, Opcode::Ready);
    assert_eq!(ready4.header.version, 0x84, "v4 response should be 0x84");

    // v5 connection: STARTUP → READY at 0x85.
    let mut v5 = TcpStream::connect(addr).await.unwrap();
    v5.write_all(&encode_startup_frame_v5()).await.unwrap();
    let resp5 = read_frame(&mut v5).await;
    assert_eq!(
        resp5.opcode,
        Opcode::Ready,
        "v5 must be accepted alongside v4"
    );
    assert_eq!(resp5.header.version, 0x85, "v5 response should be 0x85");
}

// ── STARTUP compression negotiation (t_205f7e06) ─────────────────────────

/// A STARTUP envelope (always unframed) carrying `CQL_VERSION` and, when given,
/// `COMPRESSION`.
fn encode_startup_with_compression(version: u8, compression: Option<&str>) -> BytesMut {
    let mut body = BytesMut::new();
    let pairs: Vec<(&str, &str)> = std::iter::once(("CQL_VERSION", "3.0.0"))
        .chain(compression.map(|c| ("COMPRESSION", c)))
        .collect();
    body.put_u16(pairs.len() as u16);
    for (key, val) in pairs {
        body.put_u16(key.len() as u16);
        body.put_slice(key.as_bytes());
        body.put_u16(val.len() as u16);
        body.put_slice(val.as_bytes());
    }
    let header = FrameHeader {
        version,
        flags: 0,
        stream_id: 0,
        opcode: Opcode::Startup,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(&body);
    buf
}

/// `[int code][string message]` of an ERROR body.
fn decode_error_body(body: &[u8]) -> (u32, String) {
    assert!(body.len() >= 6, "ERROR body too short: {body:?}");
    let code = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    let len = u16::from_be_bytes([body[4], body[5]]) as usize;
    let msg = String::from_utf8(body[6..6 + len].to_vec()).expect("utf8 error message");
    (code, msg)
}

/// Native protocol v5 defines LZ4 as the only segment compression, and the
/// reference server refuses `COMPRESSION: snappy` in a v5 STARTUP with a
/// protocol error (code 0x000A):
///
/// * `doc/native_protocol_v5.spec` §2.3.1 lines 189-191, "Compression of the
///   frames is dictated by the COMPRESSION option sent in the STARTUP message.
///   Only LZ4 compression is currently supported for v5", and §2.3.2 lines
///   211-212;
/// * `src/java/org/apache/cassandra/transport/messages/StartupMessage.java`
///   lines 96-97: `throw new ProtocolException("Snappy compression is not
///   supported in protocol V5")`.
///
/// Both at Apache Cassandra `cassandra-5.0` commit
/// ffe7f761b8a0bc170d7cacedc53c5e0607847d25, the commit `cassandra/README.md`
/// vendors the CQL examples from.
///
/// RED on main: the server answered READY, enabled Snappy on v5 segments, and
/// then sent every response Snappy shrank with four bytes cut from the front of
/// the block (`&compressed[4..]` on a block with no length prefix), so no
/// client could read it. It fails on the STARTUP reply, not on a missing symbol.
#[tokio::test]
async fn v5_startup_requesting_snappy_is_refused_as_the_reference_does() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&encode_startup_with_compression(0x05, Some("snappy")))
        .await
        .unwrap();
    let resp = read_frame(&mut stream).await;
    assert_eq!(
        resp.opcode,
        Opcode::Error,
        "a v5 STARTUP asking for Snappy must be refused, got {:?}",
        resp.opcode
    );
    assert_eq!(resp.header.version, 0x85);
    let (code, msg) = decode_error_body(&resp.body);
    assert_eq!(code, 0x000A, "protocol error code, got 0x{code:04X}: {msg}");
    assert!(
        msg.contains("Snappy compression is not supported in protocol V5"),
        "message must name the reason, got: {msg}"
    );

    // The refusal is specific to Snappy: LZ4 on v5 is still negotiated.
    let mut lz4 = TcpStream::connect(addr).await.unwrap();
    lz4.write_all(&encode_startup_with_compression(0x05, Some("lz4")))
        .await
        .unwrap();
    let ready = read_frame(&mut lz4).await;
    assert_eq!(ready.opcode, Opcode::Ready, "v5 + LZ4 must stay accepted");
}

/// Read a v4 envelope and undo per-envelope Snappy compression with an
/// independent decoder (`snap::raw`, the raw block format the v4 spec's
/// `snappy` names). Returns the frame and whether it arrived compressed.
async fn read_v4_snappy_frame(stream: &mut TcpStream) -> (RawFrame, bool) {
    let mut frame = read_frame(stream).await;
    let compressed = frame.header.flags & COMPRESSION_FLAG != 0;
    if compressed {
        frame.body = snap::raw::Decoder::new()
            .decompress_vec(&frame.body)
            .expect("a compressed v4 body must be a valid raw Snappy block");
    }
    (frame, compressed)
}

/// Rows of a RESULT/Rows body whose columns are all simple types, each cell
/// as its raw `[bytes]` value.
fn decode_simple_rows(body: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    use bytes::Buf;
    let mut c = body;
    assert_eq!(c.get_i32(), 2, "RESULT kind must be Rows");
    let flags = c.get_i32();
    let ncols = c.get_i32() as usize;
    let skip_string = |c: &mut &[u8]| {
        let n = c.get_u16() as usize;
        c.advance(n);
    };
    if flags & 0x0002 != 0 {
        let n = c.get_i32();
        if n > 0 {
            c.advance(n as usize);
        }
    }
    if flags & 0x0004 == 0 {
        let global = flags & 0x0001 != 0;
        if global {
            skip_string(&mut c);
            skip_string(&mut c);
        }
        for _ in 0..ncols {
            if !global {
                skip_string(&mut c);
                skip_string(&mut c);
            }
            skip_string(&mut c);
            let ty = c.get_u16();
            assert!(
                ty < 0x0020,
                "only simple column types expected, got 0x{ty:04X}"
            );
        }
    }
    let nrows = c.get_i32() as usize;
    (0..nrows)
        .map(|_| {
            (0..ncols)
                .map(|_| {
                    let n = c.get_i32();
                    (n >= 0).then(|| {
                        let v = c[..n as usize].to_vec();
                        c.advance(n as usize);
                        v
                    })
                })
                .collect()
        })
        .collect()
}

/// v4 Snappy is per-envelope compression and stays supported: a client that
/// negotiates it reads back the exact rows it wrote, through a Snappy decoder
/// that is not ferrosa's own. The SELECT response must actually arrive
/// compressed, or this would pass without exercising Snappy at all.
#[tokio::test]
async fn v4_snappy_round_trips_rows_through_an_independent_decoder() {
    let (state, _dir) = setup_state();
    let server = CqlServer::new(test_config(true), state);
    let addr = server.start_background().await.unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&encode_startup_with_compression(0x04, Some("snappy")))
        .await
        .unwrap();
    let (ready, _) = read_v4_snappy_frame(&mut stream).await;
    assert_eq!(ready.opcode, Opcode::Ready);

    for ddl in [
        "CREATE KEYSPACE snap_ks WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}",
        "CREATE TABLE snap_ks.t (id int PRIMARY KEY, payload text)",
    ] {
        send_raw_frame(&mut stream, Opcode::Query, &encode_query_body(ddl)).await;
        let (resp, _) = read_v4_snappy_frame(&mut stream).await;
        assert_result(&resp);
    }

    let payload = |id: i32| format!("row-{id}-{}", "z".repeat(1500));
    for id in 1..=3 {
        let insert = format!(
            "INSERT INTO snap_ks.t (id, payload) VALUES ({id}, '{}')",
            payload(id)
        );
        send_raw_frame(&mut stream, Opcode::Query, &encode_query_body(&insert)).await;
        let (resp, _) = read_v4_snappy_frame(&mut stream).await;
        assert_result(&resp);
    }

    let select = encode_query_body("SELECT id, payload FROM snap_ks.t");
    send_raw_frame(&mut stream, Opcode::Query, &select).await;
    let (resp, compressed) = read_v4_snappy_frame(&mut stream).await;
    assert_result(&resp);
    assert!(
        compressed,
        "a ~4.5 KiB repetitive RESULT must be sent Snappy-compressed"
    );

    let mut rows: Vec<(i32, String)> = decode_simple_rows(&resp.body)
        .into_iter()
        .map(|row| {
            let id = row[0].as_ref().expect("id");
            let text = row[1].as_ref().expect("payload");
            (
                i32::from_be_bytes(id[..4].try_into().unwrap()),
                String::from_utf8(text.clone()).unwrap(),
            )
        })
        .collect();
    rows.sort();
    let expected: Vec<(i32, String)> = (1..=3).map(|id| (id, payload(id))).collect();
    assert_eq!(rows, expected);
}
