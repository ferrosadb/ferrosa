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

//! Cluster-wide session advisory locks on REAL node processes (forge t_b2d244ba; model
//! `specs/lean4/Ferrosa/Sql/ClusterAdvisoryLock.lean`).
//!
//! sqlx's migrator takes `SELECT pg_advisory_lock($1)` before it migrates. On a cluster,
//! two migrators connected to two different nodes must exclude each other, as they would
//! on one PostgreSQL server. The lock table is a replicated system keyspace changed only
//! by Accord conditional writes (`ferrosa/src/advisory_store.rs`).
//!
//! The harness is `pg_txn_value_process.rs`'s: three nodes in a star.

#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use tokio_postgres::config::SslMode;
use tokio_postgres::{Client, Config, NoTls};

mod common;
use common::ports::PortAllocator;

/// `base64("ferrosa_admin:ferrosa_admin")` — the seeded development superuser.
const ADMIN_BASIC: &str = "Basic ZmVycm9zYV9hZG1pbjpmZXJyb3NhX2FkbWlu";

// ── ports ─────────────────────────────────────────────────────────────────────

/// The eight listeners one node binds. A node that fails any of these never becomes fully
/// ready and must not be used as evidence.
#[derive(Clone, Copy)]
struct Ports {
    cql: u16,
    web: u16,
    internode: u16,
    graph: u16,
    bolt: u16,
    pg: u16,
    sparql: u16,
    flight: u16,
}

/// A band of eight ports for one node, from the shared allocator whose ports sit
/// BELOW the kernel's ephemeral range (`tests/common/ports.rs`): a port inside that
/// range can already be held by any outbound connection in the VM, which is how a
/// node's SPARQL listener lost its port in CI on 2026-10-13.
fn alloc_ports(alloc: &mut PortAllocator) -> Ports {
    Ports {
        cql: alloc.get(),
        web: alloc.get(),
        internode: alloc.get(),
        graph: alloc.get(),
        bolt: alloc.get(),
        pg: alloc.get(),
        sparql: alloc.get(),
        flight: alloc.get(),
    }
}

// ── node process ──────────────────────────────────────────────────────────────

struct Node {
    _dir: tempfile::TempDir,
    data_dir: PathBuf,
    ports: Ports,
    host_id: String,
    child: Child,
}

impl Node {
    fn log(&self) -> String {
        std::fs::read_to_string(self.data_dir.join("node.log")).unwrap_or_default()
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Launch one `ferrosa` process. `seed` is the node's seed list; `None` leaves it empty —
/// the seed node of the star.
fn spawn_child(
    data_dir: &Path,
    ports: Ports,
    host_id: &str,
    cluster_name: &str,
    seed: Option<&str>,
) -> Child {
    let log = std::fs::File::create(data_dir.join("node.log")).expect("create node log");
    let stderr = log.try_clone().expect("clone log handle");

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ferrosa"));
    cmd.env("RUST_MIN_STACK", "33554432")
        .env("RUST_LOG", "info")
        .env("FERROSA_AUTH_ENABLED", "true")
        .env("FERROSA_DATA_DIR", data_dir)
        .env("FERROSA_CLUSTER_NAME", cluster_name)
        .env("FERROSA_HOST_ID", host_id)
        .env("FERROSA_CQL_BIND", format!("127.0.0.1:{}", ports.cql))
        .env("FERROSA_WEB_BIND", format!("127.0.0.1:{}", ports.web))
        .env(
            "FERROSA_INTERNODE_BIND",
            format!("127.0.0.1:{}", ports.internode),
        )
        .env(
            "FERROSA_INTERNODE_BROADCAST",
            format!("127.0.0.1:{}", ports.internode),
        )
        .env("FERROSA_GRAPH_BIND", format!("127.0.0.1:{}", ports.graph))
        .env("FERROSA_BOLT_PORT", ports.bolt.to_string())
        .env("FERROSA_POSTGRES_BIND", format!("127.0.0.1:{}", ports.pg))
        .env("FERROSA_SPARQL_BIND", format!("127.0.0.1:{}", ports.sparql))
        .env("FERROSA_FLIGHT_BIND", format!("127.0.0.1:{}", ports.flight))
        .env("FERROSA_FLUSH_INTERVAL_SECS", "1")
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(stderr));
    if let Some(seed) = seed {
        cmd.env("FERROSA_SEED", seed);
    }
    cmd.spawn().expect("spawn ferrosa node")
}

fn spawn_node(
    dir: tempfile::TempDir,
    ports: Ports,
    host_id: String,
    cluster_name: &str,
    seed: Option<&str>,
) -> Node {
    let data_dir = dir.path().to_path_buf();
    let child = spawn_child(&data_dir, ports, &host_id, cluster_name, seed);
    Node {
        _dir: dir,
        data_dir,
        ports,
        host_id,
        child,
    }
}

// ── readiness ─────────────────────────────────────────────────────────────────

/// A minimal HTTP/1.1 GET. Returns the raw response text, or `None` if the listener is not
/// up yet. `header` is an optional extra header line, already terminated.
fn http_get(port: u16, path: &str, header: Option<&str>) -> Option<String> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(3))).ok()?;
    let extra = header.map(|h| format!("{h}\r\n")).unwrap_or_default();
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{extra}Connection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut body = String::new();
    stream.read_to_string(&mut body).ok()?;
    Some(body)
}

/// Extract a top-level `"key":"value"` string field from a small flat JSON object, without
/// pulling in a JSON parser.
fn json_str(body: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\":\"");
    let start = body.find(&needle)? + needle.len();
    let rest = &body[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

fn tail(text: &str, lines: usize) -> String {
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

/// The host UUID for node `i` — distinct in BOTH Raft's `bytes[8..16]` and Accord's
/// `bytes[0..8]`: repeating one byte across all sixteen is distinct in both, matching
/// `tests/docker-compose.cluster.yml`.
fn node_host_id(i: usize) -> String {
    let d = 0x11u8 * (i as u8 + 1);
    format!(
        "{d:02x}{d:02x}{d:02x}{d:02x}-{d:02x}{d:02x}-{d:02x}{d:02x}-\
         {d:02x}{d:02x}-{d:02x}{d:02x}{d:02x}{d:02x}{d:02x}{d:02x}"
    )
}

/// The node's message when one of its eight listeners cannot bind.
const PORT_IN_USE: &str = "Address already in use";

/// Why a node did not reach readiness.
///
/// A listener that cannot bind is a HARNESS accident, not a product failure:
/// [`alloc_ports`] hands out a port that is free at that instant, and between then and the
/// node's `bind` a concurrently running process can take it. The band it draws from sits
/// BELOW the kernel's ephemeral range (`common::ports`), so the kernel can no longer hand
/// a node's port to an outbound connection; this retry is the second line of defence
/// against a process that binds inside the band. The node never reports ready when it
/// loses a port, and reporting THAT as a red would be a false failure about the product.
/// It is re-drawn and retried instead (see [`start_node_with`]).
enum NotReady {
    /// The node log shows a listener that could not bind: its port was taken by another
    /// process after allocation.
    PortCollision,
    /// Nothing in the log says the node failed to bind; it is simply not ready.
    Timeout,
}

/// Wait until the node reports `{"ready":true}` on `/readyz` (leader elected and every
/// listener up). A bind collision is reported as soon as the node logs it, so the caller
/// can re-draw the band and restart instead of waiting out the whole budget.
fn wait_ready(node: &Node, timeout: Duration) -> Result<(), NotReady> {
    let deadline = Instant::now() + timeout;
    let mut polls: u32 = 0;
    loop {
        if let Some(body) = http_get(node.ports.web, "/readyz", None) {
            if body.contains("\"ready\":true") {
                return Ok(());
            }
        }
        // Re-read the node log once a second (5 x 200 ms). A failed bind is fatal to
        // readiness, so seeing it early is what makes the retry cheap.
        polls += 1;
        if polls.is_multiple_of(5) && node.log().contains(PORT_IN_USE) {
            return Err(NotReady::PortCollision);
        }
        if Instant::now() >= deadline {
            return Err(if node.log().contains(PORT_IN_USE) {
                NotReady::PortCollision
            } else {
                NotReady::Timeout
            });
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Bring ONE node up, re-drawing its whole port band and restarting it if any listener
/// lost its port to a concurrent process. A node that never becomes ready for any other
/// reason is reported with its log, exactly as before.
fn start_node(
    alloc: &mut PortAllocator,
    host_id: &str,
    cluster_name: &str,
    seed: Option<&str>,
) -> Node {
    start_node_with(alloc, host_id, cluster_name, seed, alloc_ports)
}

/// [`start_node`] with the band allocator injected, so a test can hand the first attempt
/// a band that is already taken and prove the retry rather than assert it.
fn start_node_with(
    alloc: &mut PortAllocator,
    host_id: &str,
    cluster_name: &str,
    seed: Option<&str>,
    mut allocate: impl FnMut(&mut PortAllocator) -> Ports,
) -> Node {
    const ATTEMPTS: usize = 5;
    let mut last_log = String::new();
    for attempt in 1..=ATTEMPTS {
        let dir = tempfile::tempdir().expect("node data dir");
        let node = spawn_node(
            dir,
            allocate(alloc),
            host_id.to_string(),
            cluster_name,
            seed,
        );
        match wait_ready(&node, Duration::from_secs(90)) {
            Ok(()) => return node,
            Err(NotReady::PortCollision) => {
                eprintln!(
                    "node {host_id} lost a listener port to a concurrent process; re-drawing \
                     its band and restarting (attempt {attempt}/{ATTEMPTS})"
                );
                last_log = node.log();
            }
            Err(NotReady::Timeout) => panic!(
                "node {host_id} did not become ready within 90s; web={} log tail:\n{}",
                node.ports.web,
                tail(&node.log(), 40)
            ),
        }
    }
    panic!(
        "node {host_id} never became ready: every one of {ATTEMPTS} attempts lost a listener \
         port to a concurrent process. Last log tail:\n{}",
        tail(&last_log, 40)
    );
}

/// Every node's log tail, labelled — the evidence a failing harness must show.
fn dump_all_logs(nodes: &[Node], lines: usize) -> String {
    nodes
        .iter()
        .enumerate()
        .map(|(i, n)| {
            format!(
                "\n===== node {i} host {} (web {}) log tail =====\n{}",
                n.host_id,
                n.ports.web,
                tail(&n.log(), lines)
            )
        })
        .collect()
}

/// Whether this node has installed the Raft-replicated `DdlPath::Cluster`.
fn ddl_path_is_cluster(node: &Node) -> bool {
    let auth = format!("Authorization: {ADMIN_BASIC}");
    http_get(node.ports.web, "/api/cluster/status", Some(&auth))
        .map(|body| json_str(&body, "ddl_path").as_deref() == Some("cluster"))
        .unwrap_or(false)
}

/// Wait until **every** node reports the replicated `DdlPath::Cluster`.
async fn wait_cluster_ddl_ready(nodes: &[Node], budget: Duration) {
    let deadline = Instant::now() + budget;
    loop {
        let ddl: Vec<bool> = nodes.iter().map(ddl_path_is_cluster).collect();
        if ddl.iter().all(|ready| *ready) {
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "cluster did not install the replicated DDL path on every node within \
                 {budget:?} (ddl_path_per_node={ddl:?}):{}",
                dump_all_logs(nodes, 60)
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

// ── PostgreSQL wire ───────────────────────────────────────────────────────────

async fn pg_connect(port: u16) -> Client {
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("ferrosa_admin")
        .password("ferrosa_admin")
        .dbname("ferrosa")
        .ssl_mode(SslMode::Disable)
        .connect(NoTls)
        .await
        .expect("PostgreSQL SCRAM handshake must succeed as ferrosa_admin");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// A Postgres error rendered with its SQLSTATE, message and detail — the bare `Display` is
/// only "db error".
fn describe(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!(
            "SQLSTATE {} {} (detail {:?})",
            db.code().code(),
            db.message(),
            db.detail()
        ),
        None => format!("{error:?}"),
    }
}

fn flag(row: &tokio_postgres::Row) -> bool {
    row.get::<_, bool>(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_on_different_nodes_exclude_each_other() {
    let mut alloc = PortAllocator::new();
    let cluster = format!("adv-{}", std::process::id());
    let n0 = start_node(&mut alloc, &node_host_id(0), &cluster, None);
    let seed = format!("127.0.0.1:{}", n0.ports.internode);
    let n1 = start_node(&mut alloc, &node_host_id(1), &cluster, Some(&seed));
    let n2 = start_node(&mut alloc, &node_host_id(2), &cluster, Some(&seed));
    let nodes = vec![n0, n1, n2];
    wait_cluster_ddl_ready(&nodes, Duration::from_secs(120)).await;

    let a = pg_connect(nodes[0].ports.pg).await;
    let b = pg_connect(nodes[1].ports.pg).await;
    let key: i64 = 4_243_121_970_412_354_311;

    if let Err(e) = a.execute("SELECT pg_advisory_lock($1)", &[&key]).await {
        panic!(
            "pg_advisory_lock on node 0: {}{}",
            describe(&e),
            dump_all_logs(&nodes, 40)
        );
    }
    let got = b
        .query_one("SELECT pg_try_advisory_lock($1)", &[&key])
        .await
        .unwrap_or_else(|e| {
            panic!(
                "try on node 1: {}{}",
                describe(&e),
                dump_all_logs(&nodes, 60)
            )
        });
    assert!(!flag(&got), "node 1 took a key node 0 holds");

    let unlocked = a
        .query_one("SELECT pg_advisory_unlock($1)", &[&key])
        .await
        .unwrap_or_else(|e| {
            panic!(
                "unlock on node 0: {}{}",
                describe(&e),
                dump_all_logs(&nodes, 60)
            )
        });
    assert!(flag(&unlocked));
    let got = b
        .query_one("SELECT pg_try_advisory_lock($1)", &[&key])
        .await
        .unwrap_or_else(|e| {
            panic!(
                "try on node 1: {}{}",
                describe(&e),
                dump_all_logs(&nodes, 60)
            )
        });
    assert!(flag(&got), "node 1 could not take the released key");

    // Disconnecting releases node 1's hold for a session on node 2.
    drop(b);
    let c = pg_connect(nodes[2].ports.pg).await;
    tokio::time::timeout(
        Duration::from_secs(30),
        c.execute("SELECT pg_advisory_lock($1)", &[&key]),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "node 1's hold outlived its connection{}",
            dump_all_logs(&nodes, 40)
        )
    })
    .unwrap_or_else(|e| {
        panic!(
            "lock on node 2: {}{}",
            describe(&e),
            dump_all_logs(&nodes, 60)
        )
    });
}
