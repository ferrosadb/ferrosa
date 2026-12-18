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

//! Acknowledged CQL writes must survive SIGKILL after a graceful restart
//! (t_25fbffec, P0).
//!
//! The real binary (`CARGO_BIN_EXE_ferrosa`) on a throwaway data dir, loopback
//! ports from the harness band, and a local object store
//! (`FERROSA_LOCAL_STORE_PATH`), driven over CQL v4 and the web API:
//!
//! 1. `CREATE KEYSPACE d ...; CREATE TABLE d.t (k int PRIMARY KEY, v text)`
//! 2. INSERT k=0..99; optionally `POST /api/snapshots` (what
//!    `ferrosa-ctl snapshot create` sends) and `POST /api/restore`; INSERT
//!    k=100..149
//! 3. SIGTERM, start again on the same data dir: all 150 rows
//! 4. INSERT k=150..159, each acknowledged, then SIGKILL once the periodic
//!    sync window has passed (see [`PERIODIC_ACK_WINDOW`])
//! 5. start again: all 160 rows, each with the value written
//!
//! The restore request is what makes this red: restore-on-boot builds the
//! engine with `StorageEngine::new`, whose commit log restarted at segment 1
//! under a checkpoint that survived from the previous lifetime, so the crash
//! replay dropped every later write as already flushed.
//!
//! The control runs the same writes with SIGKILL in place of the graceful
//! restart, twice, and must keep everything: it proves the harness reads back
//! what the commit log rebuilds.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

mod common;
use common::ports::PortAllocator;

/// How long a node may take to boot or to exit.
const DEADLINE: Duration = Duration::from_secs(180);
/// The log line a node writes once every listener is up.
const READY: &str = "ferrosa ready; waiting for SIGINT or SIGTERM";
/// Client read timeout for one CQL frame or HTTP answer.
const IO_TIMEOUT: Duration = Duration::from_secs(60);
/// How long the harness waits after the last acknowledged write before the
/// SIGKILL.
///
/// The node's default commit-log sync is Periodic: it acknowledges a write
/// while its entry is still in the segment's in-process buffer and writes and
/// fsyncs it on a timer, so a SIGKILL inside that window loses the write
/// (measured on this Mac: the entries reach the file 4 to 30 ms after the
/// last ack). The documented bound on the window is `sync_stall_deadline`
/// (default 2 s): past it the node refuses writes instead of acknowledging
/// them. Waiting longer than that bound tests what the contract promises;
/// whether the window should survive a process kill at all is t_25fbffec's
/// open decision, not this test's subject.
const PERIODIC_ACK_WINDOW: Duration = Duration::from_secs(3);
/// Fixed so a restore's node-id check sees the same node across restarts.
const HOST_ID: &str = "25fbffec-0000-4000-8000-000000000001";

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

impl Ports {
    fn alloc() -> Self {
        let mut a = PortAllocator::new();
        Self {
            cql: a.get(),
            web: a.get(),
            internode: a.get(),
            graph: a.get(),
            bolt: a.get(),
            pg: a.get(),
            sparql: a.get(),
            flight: a.get(),
        }
    }
}

/// One node lifetime on `root`'s data dir. Dropping it SIGKILLs a node that
/// is still running, so a failed assertion never leaves a process behind.
struct Node {
    child: Child,
    log_dir: PathBuf,
    ports: Ports,
}

impl Node {
    fn start(root: &Path, ports: Ports, name: &str) -> Self {
        Self::start_with(root, ports, name, &[])
    }

    /// [`Self::start`] with extra environment, e.g. `FERROSA_RESTORE_SNAPSHOT`.
    fn start_with(root: &Path, ports: Ports, name: &str, extra: &[(&str, &str)]) -> Self {
        let log_dir = root.join(format!("logs-{name}"));
        std::fs::create_dir_all(&log_dir).expect("create log dir");
        let out = std::fs::File::create(log_dir.join("stdout.log")).expect("stdout log");
        let err = out.try_clone().expect("clone stdout log");
        let config = root.join("ferrosa.toml");
        if !config.exists() {
            std::fs::write(&config, "").expect("write empty config");
        }
        let bind = |p: u16| format!("127.0.0.1:{p}");
        let mut command = Command::new(env!("CARGO_BIN_EXE_ferrosa"));
        command.env_clear();
        for (key, value) in extra {
            command.env(key, value);
        }
        let child = command
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", root)
            .env("RUST_LOG", "info")
            .env("RUST_MIN_STACK", "33554432")
            .env("FERROSA_AUTH_ENABLED", "false")
            .env("FERROSA_HOST_ID", HOST_ID)
            .env("FERROSA_CONFIG", &config)
            .env("FERROSA_DATA_DIR", root.join("data"))
            .env("FERROSA_LOCAL_STORE_PATH", root.join("store"))
            .env("FERROSA_LOG_DIR", &log_dir)
            .env("FERROSA_CQL_BIND", bind(ports.cql))
            .env("FERROSA_WEB_BIND", bind(ports.web))
            .env("FERROSA_INTERNODE_BIND", bind(ports.internode))
            .env("FERROSA_GRAPH_BIND", bind(ports.graph))
            .env("FERROSA_BOLT_PORT", ports.bolt.to_string())
            .env("FERROSA_POSTGRES_BIND", bind(ports.pg))
            .env("FERROSA_SPARQL_BIND", bind(ports.sparql))
            .env("FERROSA_FLIGHT_BIND", bind(ports.flight))
            .stdin(Stdio::null())
            .stdout(Stdio::from(out))
            .stderr(Stdio::from(err))
            .spawn()
            .expect("spawn the ferrosa binary");
        let mut node = Self {
            child,
            log_dir,
            ports,
        };
        node.wait_ready();
        node
    }

    fn log(&self) -> String {
        let mut text = String::new();
        for file in ["ferrosa.log", "stdout.log"] {
            match std::fs::read_to_string(self.log_dir.join(file)) {
                Ok(t) => text.push_str(&t),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => panic!("read {file}: {e}"),
            }
        }
        text
    }

    fn tail(&self) -> String {
        let log = self.log();
        let lines: Vec<&str> = log.lines().collect();
        lines[lines.len().saturating_sub(60)..].join("\n")
    }

    fn wait_ready(&mut self) {
        let started = Instant::now();
        while !self.log().contains(READY) {
            if let Some(status) = self.child.try_wait().expect("try_wait") {
                panic!("ferrosa exited ({status}) before ready:\n{}", self.tail());
            }
            assert!(
                started.elapsed() < DEADLINE,
                "not ready within {DEADLINE:?}:\n{}",
                self.tail()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// SIGKILL: no shutdown path runs, nothing is flushed on the way down.
    /// Called once the last write was acknowledged, after the periodic sync
    /// window has passed (see [`PERIODIC_ACK_WINDOW`]).
    fn kill(mut self) {
        std::thread::sleep(PERIODIC_ACK_WINDOW);
        self.child.kill().expect("SIGKILL ferrosa");
        self.child.wait().expect("reap ferrosa");
    }

    /// SIGTERM and require a clean exit.
    fn stop(mut self) {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .expect("run kill");
        assert!(sent.success(), "kill -TERM {pid} failed");
        let started = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("try_wait") {
                break status;
            }
            assert!(
                started.elapsed() < DEADLINE,
                "no exit within {DEADLINE:?}:\n{}",
                self.tail()
            );
            std::thread::sleep(Duration::from_millis(50));
        };
        assert_eq!(status.code(), Some(0), "clean shutdown:\n{}", self.tail());
    }

    fn cql(&self) -> Cql {
        Cql::connect(self.ports.cql)
    }

    /// `POST path` with a JSON body; returns the status code and body.
    fn post(&self, path: &str, json: &str) -> (u16, String) {
        http_post(self.ports.web, path, json)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // Best-effort teardown of the child this test spawned: a node that
        // already exited makes kill fail, which is the outcome wanted.
        if let Ok(None) = self.child.try_wait() {
            if let Err(e) = self.child.kill() {
                eprintln!("teardown: kill ferrosa pid {}: {e}", self.child.id());
            }
            if let Err(e) = self.child.wait() {
                eprintln!("teardown: wait ferrosa pid {}: {e}", self.child.id());
            }
        }
    }
}

fn http_post(port: u16, path: &str, json: &str) -> (u16, String) {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
    let mut s = TcpStream::connect_timeout(&addr, IO_TIMEOUT).expect("connect web");
    s.set_read_timeout(Some(IO_TIMEOUT)).expect("read timeout");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{json}",
        json.len()
    );
    s.write_all(req.as_bytes()).expect("send request");
    let mut answer = String::new();
    s.read_to_string(&mut answer).expect("read answer");
    let status = answer
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or_else(|| panic!("no HTTP status in {answer:?}"));
    (status, answer)
}

// ── a minimal CQL v4 client ───────────────────────────────────────────────────

const OP_ERROR: u8 = 0x00;
const OP_STARTUP: u8 = 0x01;
const OP_READY: u8 = 0x02;
const OP_QUERY: u8 = 0x07;
const OP_RESULT: u8 = 0x08;
const CL_ONE: u16 = 0x0001;

struct Cql(TcpStream);

impl Cql {
    fn connect(port: u16) -> Self {
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
        let stream = TcpStream::connect_timeout(&addr, IO_TIMEOUT).expect("connect CQL");
        stream.set_read_timeout(Some(IO_TIMEOUT)).expect("timeout");
        let mut cql = Self(stream);
        let mut body = 1u16.to_be_bytes().to_vec();
        for s in ["CQL_VERSION", "3.0.0"] {
            body.extend_from_slice(&(s.len() as u16).to_be_bytes());
            body.extend_from_slice(s.as_bytes());
        }
        let (op, body) = cql.round_trip(OP_STARTUP, &body);
        assert_eq!(op, OP_READY, "STARTUP: {}", decode_error(&body));
        cql
    }

    fn round_trip(&mut self, opcode: u8, body: &[u8]) -> (u8, Vec<u8>) {
        let mut frame = vec![0x04, 0x00, 0x00, 0x00, opcode];
        frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
        frame.extend_from_slice(body);
        self.0.write_all(&frame).expect("send CQL frame");
        let mut header = [0u8; 9];
        self.0.read_exact(&mut header).expect("read CQL header");
        let len = u32::from_be_bytes(header[5..9].try_into().expect("4 bytes")) as usize;
        let mut out = vec![0u8; len];
        self.0.read_exact(&mut out).expect("read CQL body");
        (header[4], out)
    }

    /// Runs `query` at CL ONE; panics on a server error.
    fn query(&mut self, query: &str) -> Vec<u8> {
        let mut body = (query.len() as i32).to_be_bytes().to_vec();
        body.extend_from_slice(query.as_bytes());
        body.extend_from_slice(&CL_ONE.to_be_bytes());
        body.push(0);
        match self.round_trip(OP_QUERY, &body) {
            (OP_RESULT, body) => body,
            (OP_ERROR, body) => panic!("{query}: {}", decode_error(&body)),
            (op, _) => panic!("{query}: unexpected opcode {op:#x}"),
        }
    }
}

fn decode_error(body: &[u8]) -> String {
    let code = body
        .get(0..4)
        .map(|b| i32::from_be_bytes(b.try_into().expect("4")));
    let msg = body.get(6..).map(String::from_utf8_lossy);
    format!("{code:?} {msg:?}")
}

struct Cursor<'a> {
    body: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> &'a [u8] {
        let out = self
            .body
            .get(self.pos..self.pos + n)
            .unwrap_or_else(|| panic!("RESULT truncated at {} (+{n})", self.pos));
        self.pos += n;
        out
    }
    fn i32(&mut self) -> i32 {
        i32::from_be_bytes(self.take(4).try_into().expect("4 bytes"))
    }
    fn short(&mut self) -> usize {
        u16::from_be_bytes(self.take(2).try_into().expect("2 bytes")) as usize
    }
    fn skip_string(&mut self) {
        let len = self.short();
        self.take(len);
    }
    fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = self.i32();
        (len >= 0).then(|| self.take(len as usize))
    }
}

/// `(k, v)` pairs from a Rows result of `SELECT k, v` (int, text).
fn rows_k_v(body: &[u8]) -> Vec<(i32, String)> {
    let mut c = Cursor { body, pos: 0 };
    assert_eq!(c.i32(), 0x0002, "expected a Rows result");
    let flags = c.i32();
    let columns = c.i32() as usize;
    assert_eq!(columns, 2, "SELECT k, v returns two columns");
    assert_eq!(flags & 0x0002, 0, "a paging state means rows were cut off");
    if flags & 0x0004 == 0 {
        let global = flags & 0x0001 != 0;
        if global {
            c.skip_string();
            c.skip_string();
        }
        for _ in 0..columns {
            if !global {
                c.skip_string();
                c.skip_string();
            }
            c.skip_string();
            c.take(2);
        }
    }
    let count = c.i32() as usize;
    (0..count)
        .map(|_| {
            let k = c.bytes().expect("k is not null");
            let v = c.bytes().expect("v is not null");
            let k = i32::from_be_bytes(k.try_into().expect("int is 4 bytes"));
            (k, String::from_utf8(v.to_vec()).expect("v is utf8"))
        })
        .collect()
}

// ── the scenario ──────────────────────────────────────────────────────────────

fn value(k: i32) -> String {
    format!("v{k}")
}

fn insert(node: &Node, keys: std::ops::Range<i32>) {
    let mut cql = node.cql();
    for k in keys {
        cql.query(&format!(
            "INSERT INTO d.t (k, v) VALUES ({k}, '{}')",
            value(k)
        ));
    }
}

/// Every key in `0..upto` must read back with its written value.
fn assert_all(node: &Node, upto: i32, stage: &str) {
    let mut got = rows_k_v(&node.cql().query("SELECT k, v FROM d.t"));
    got.sort();
    let want: Vec<(i32, String)> = (0..upto).map(|k| (k, value(k))).collect();
    let missing: Vec<i32> = want
        .iter()
        .filter(|w| !got.contains(w))
        .map(|(k, _)| *k)
        .collect();
    assert!(
        missing.is_empty() && got.len() == want.len(),
        "{stage}: {} rows read back, {upto} acknowledged; missing or wrong: {missing:?}\n{}",
        got.len(),
        node.tail()
    );
}

fn create_schema(node: &Node) {
    let mut cql = node.cql();
    cql.query(
        "CREATE KEYSPACE d WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': 1}",
    );
    cql.query("CREATE TABLE d.t (k int PRIMARY KEY, v text)");
}

#[derive(Clone, Copy, Debug)]
enum BeforeRestart {
    /// Only writes.
    Nothing,
    /// `ferrosa-ctl snapshot create snap1`.
    Snapshot,
    /// The snapshot, then `POST /api/restore` for it (the coverage suite's
    /// sequence).
    SnapshotAndRestoreRequest,
}

fn snapshot_and_maybe_restore(node: &Node, before: BeforeRestart) {
    if matches!(before, BeforeRestart::Nothing) {
        return;
    }
    let (status, answer) = node.post("/api/snapshots", r#"{"name":"snap1"}"#);
    assert!((200..300).contains(&status), "snapshot create: {answer}");
    if matches!(before, BeforeRestart::SnapshotAndRestoreRequest) {
        let (status, answer) = node.post("/api/restore", r#"{"snapshot":"snap1"}"#);
        assert_eq!(status, 202, "restore request: {answer}");
    }
}

/// Steps 1 to 5 of t_25fbffec.
fn graceful_restart_then_kill(before: BeforeRestart) {
    let root = tempfile::tempdir().expect("temp dir");
    let ports = Ports::alloc();
    let node = Node::start(root.path(), ports, "first");
    create_schema(&node);
    insert(&node, 0..100);
    snapshot_and_maybe_restore(&node, before);
    insert(&node, 100..150);
    node.stop();

    // A restore serves the snapshot's 100 rows (t_7c6be59d); otherwise all 150.
    let kept = match before {
        BeforeRestart::SnapshotAndRestoreRequest => 100,
        BeforeRestart::Nothing | BeforeRestart::Snapshot => 150,
    };
    let node = Node::start(root.path(), ports, "after-sigterm");
    assert_all(&node, kept, "after the graceful restart");
    insert(&node, kept..kept + 10);
    node.kill();

    let node = Node::start(root.path(), ports, "after-sigkill");
    assert_all(
        &node,
        kept + 10,
        &format!("{before:?}: SIGKILL after a graceful restart"),
    );
    node.stop();
}

/// t_7c6be59d, the board repro: a node started with FERROSA_RESTORE_SNAPSHOT
/// serves the snapshot's rows, not the ones written after it, and records
/// the restore as applied. RED before: 150 rows and `.restore-applied`.
#[test]
fn a_restore_snapshot_boot_serves_the_snapshot_state() {
    let root = tempfile::tempdir().expect("temp dir");
    let ports = Ports::alloc();
    let node = Node::start(root.path(), ports, "first");
    create_schema(&node);
    insert(&node, 0..100);
    snapshot_and_maybe_restore(&node, BeforeRestart::Snapshot);
    insert(&node, 100..150);
    node.stop();

    let env = [("FERROSA_RESTORE_SNAPSHOT", "snap1")];
    let node = Node::start_with(root.path(), ports, "restored", &env);
    assert_all(&node, 100, "after FERROSA_RESTORE_SNAPSHOT=snap1");
    let data = root.path().join("data");
    assert!(
        data.join(".restore-applied").exists(),
        "the restore is recorded"
    );
    node.stop();

    // The env var survives the reboot; the marker stops a second restore, so
    // a write after the restore is kept.
    let node = Node::start_with(root.path(), ports, "restored-again", &env);
    insert(&node, 100..105);
    node.stop();
    let node = Node::start_with(root.path(), ports, "restored-third", &env);
    assert_all(
        &node,
        105,
        "a reboot with the same env var does not restore again",
    );
    node.stop();
}

/// The coverage suite's exact sequence: snapshot, restore request, restart.
#[test]
fn writes_after_a_restore_on_boot_survive_a_kill() {
    graceful_restart_then_kill(BeforeRestart::SnapshotAndRestoreRequest);
}

/// The board's sequence: a snapshot, no restore request.
#[test]
fn writes_after_a_graceful_restart_with_a_snapshot_survive_a_kill() {
    graceful_restart_then_kill(BeforeRestart::Snapshot);
}

/// No snapshot at all.
#[test]
fn writes_after_a_graceful_restart_survive_a_kill() {
    graceful_restart_then_kill(BeforeRestart::Nothing);
}

/// Positive control: SIGKILL in place of the graceful restart, twice.
#[test]
fn writes_survive_repeated_kills_without_a_graceful_restart() {
    let root = tempfile::tempdir().expect("temp dir");
    let ports = Ports::alloc();
    let node = Node::start(root.path(), ports, "first");
    create_schema(&node);
    insert(&node, 0..100);
    snapshot_and_maybe_restore(&node, BeforeRestart::Snapshot);
    insert(&node, 100..150);
    node.kill();

    let node = Node::start(root.path(), ports, "after-first-kill");
    assert_all(&node, 150, "after the first SIGKILL");
    insert(&node, 150..160);
    node.kill();

    let node = Node::start(root.path(), ports, "after-second-kill");
    assert_all(&node, 160, "after the second SIGKILL");
    node.stop();
}
