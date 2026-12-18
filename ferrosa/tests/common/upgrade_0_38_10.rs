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

// Shared by `upgrade_from_0_38_10_process.rs` and the parked
// `upgrade_from_0_38_10_rolling_process.rs.pending`, which pull it in with
// `include!` (plain comments only: an included file cannot carry inner
// attributes or `//!` docs). The including file declares `mod common;`.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use common::ports::PortAllocator;

/// Where the 0.38.10 binary is.
const OLD_BIN_ENV: &str = "FERROSA_TEST_UPGRADE_FROM_BIN";
/// What `ferrosa --version` prints for the binary 0.8.5 ships.
const OLD_VERSION: &str = "0.38.10-nightly";
/// Overrides [`OLD_VERSION`] so the same tests run against any build an earlier
/// installer shipped. The check stays: a run must name the version it means.
const OLD_VERSION_ENV: &str = "FERROSA_TEST_UPGRADE_FROM_VERSION";

/// Throwaway credentials for a throwaway data dir; seeded on first start.
const ADMIN: &str = "ferrosa_admin";
const ADMIN_PASSWORD: &str = "upgrade-test-admin";
const READER: &str = "upgrade_reader";
const READER_PASSWORD: &str = "upgrade-test-reader";

const CQL_LISTEN_BUDGET: Duration = Duration::from_secs(180);
const DDL_BUDGET: Duration = Duration::from_secs(120);
/// For the old build's commit log to reach its file. Normally about 10 ms.
const COMMIT_LOG_BUDGET: Duration = Duration::from_secs(60);
const STOP_BUDGET: Duration = Duration::from_secs(90);
const FRAME_TIMEOUT: Duration = Duration::from_secs(60);

// ── binaries ──────────────────────────────────────────────────────────────────

fn old_bin() -> PathBuf {
    let path = std::env::var_os(OLD_BIN_ENV).map(PathBuf::from).unwrap_or_else(|| {
        panic!(
            "{OLD_BIN_ENV} is not set. This test upgrades a data directory written by the ferrosa \
             that ferrosa-installer 0.8.5 ships. Download it and point {OLD_BIN_ENV} at the \
             extracted `ferrosa`:\n  gh release download v2026.12.04.0602 -R ferrosadb/ferrosa \
             -p 'ferrosa-v2026.12.04.0602-<target>.tar.gz'\n  tar -xzf ferrosa-v2026.12.04.0602-*.tar.gz"
        )
    });
    let out = Command::new(&path)
        .arg("--version")
        .output()
        .unwrap_or_else(|e| panic!("{OLD_BIN_ENV}={}: cannot run it: {e}", path.display()));
    let version = String::from_utf8_lossy(&out.stdout);
    let want = std::env::var(OLD_VERSION_ENV).unwrap_or_else(|_| OLD_VERSION.to_string());
    assert!(
        !want.trim().is_empty() && version.contains(want.trim()),
        "{OLD_BIN_ENV}={} reports {version:?}; this run needs ferrosa {want:?} (default \
         {OLD_VERSION}, v2026.12.04.0602, the build 0.8.5 ships; set {OLD_VERSION_ENV} for another)",
        path.display()
    );
    eprintln!("upgrading from {}", version.trim());
    path
}

fn new_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_ferrosa"))
}

// ── nodes ─────────────────────────────────────────────────────────────────────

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

/// One node: a data directory that outlives the processes run on it.
struct Node {
    index: usize,
    data_dir: PathBuf,
    ports: Ports,
    host_id: String,
    seed: Option<u16>,
    child: Option<Child>,
    /// Which binary the running process is.
    running: &'static str,
}

impl Node {
    fn log(&self) -> String {
        std::fs::read_to_string(self.data_dir.join("node.log")).unwrap_or_default()
    }

    fn start(&mut self, bin: &Path, label: &'static str, extra: &[(&str, String)]) {
        assert!(
            self.child.is_none(),
            "node {} is already running",
            self.index
        );
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.data_dir.join("node.log"))
            .expect("open node log");
        let stderr = log.try_clone().expect("clone log handle");
        let p = self.ports;
        let mut cmd = Command::new(bin);
        cmd.env("RUST_MIN_STACK", "33554432")
            .env("RUST_LOG", "info")
            .env("FERROSA_AUTH_ENABLED", "true")
            .env("FERROSA_SEED_ADMIN_PASSWORD", ADMIN_PASSWORD)
            .env("FERROSA_DATA_DIR", &self.data_dir)
            .env("FERROSA_CLUSTER_NAME", "upgrade-0-38-10")
            .env("FERROSA_HOST_ID", &self.host_id)
            .env("FERROSA_CQL_BIND", format!("127.0.0.1:{}", p.cql))
            .env("FERROSA_WEB_BIND", format!("127.0.0.1:{}", p.web))
            .env(
                "FERROSA_INTERNODE_BIND",
                format!("127.0.0.1:{}", p.internode),
            )
            .env(
                "FERROSA_INTERNODE_BROADCAST",
                format!("127.0.0.1:{}", p.internode),
            )
            .env("FERROSA_GRAPH_BIND", format!("127.0.0.1:{}", p.graph))
            .env("FERROSA_BOLT_PORT", p.bolt.to_string())
            .env("FERROSA_POSTGRES_BIND", format!("127.0.0.1:{}", p.pg))
            .env("FERROSA_SPARQL_BIND", format!("127.0.0.1:{}", p.sparql))
            .env("FERROSA_FLIGHT_BIND", format!("127.0.0.1:{}", p.flight))
            // Flushes happen when this test says so (a TERM), never on a timer.
            .env("FERROSA_FLUSH_INTERVAL_SECS", "3600")
            // Small, so the old Raft group takes a snapshot.
            .env("FERROSA_RAFT_SNAPSHOT_LOGS", "10")
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(stderr));
        if let Some(seed) = self.seed {
            cmd.env("FERROSA_SEED", format!("127.0.0.1:{seed}"));
        }
        for (k, v) in extra {
            cmd.env(k, v);
        }
        self.child = Some(cmd.spawn().expect("spawn ferrosa node"));
        self.running = label;
    }

    /// Stop with `signal` (`TERM` flushes memtables, `KILL` leaves the commit
    /// log to replay) and wait for the process to exit.
    fn stop(&mut self, signal: &str) {
        let mut child = self.child.take().expect("node is running");
        let status = Command::new("kill")
            .args(["-s", signal, &child.id().to_string()])
            .status()
            .expect("run kill");
        assert!(
            status.success(),
            "kill -s {signal} node {} failed",
            self.index
        );
        let deadline = Instant::now() + STOP_BUDGET;
        loop {
            if child.try_wait().expect("try_wait").is_some() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "node {} did not exit within {STOP_BUDGET:?} of SIG{signal}\n{}",
                self.index,
                tail(&self.log(), 40)
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn wait_cql(&mut self) {
        let deadline = Instant::now() + CQL_LISTEN_BUDGET;
        loop {
            if let Some(status) = self
                .child
                .as_mut()
                .expect("node is running")
                .try_wait()
                .expect("try_wait")
            {
                panic!(
                    "node {} ({}) exited before CQL answered: {status}\n{}",
                    self.index,
                    self.running,
                    tail(&self.log(), 60)
                );
            }
            if let Ok(mut s) = cql_connect(self.ports.cql, ADMIN, ADMIN_PASSWORD) {
                if cql_query(&mut s, "SELECT release_version FROM system.local", CL_ONE).is_ok() {
                    return;
                }
            }
            assert!(
                Instant::now() < deadline,
                "node {} ({}) CQL never answered within {CQL_LISTEN_BUDGET:?}\n{}",
                self.index,
                self.running,
                tail(&self.log(), 60)
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    fn cql(&self) -> TcpStream {
        cql_connect(self.ports.cql, ADMIN, ADMIN_PASSWORD).unwrap_or_else(|e| {
            panic!(
                "node {} CQL connect: {e}\n{}",
                self.index,
                tail(&self.log(), 40)
            )
        })
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // Best-effort teardown of a child this test spawned and still owns; a
        // kill of an already-exited child fails and there is nothing to stop.
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn host_id(index: usize) -> String {
    let d = 0x11u8 * (index as u8 + 1);
    format!(
        "{d:02x}{d:02x}{d:02x}{d:02x}-{d:02x}{d:02x}-{d:02x}{d:02x}-\
         {d:02x}{d:02x}-{d:02x}{d:02x}{d:02x}{d:02x}{d:02x}{d:02x}"
    )
}

fn make_nodes(root: &Path, count: usize) -> Vec<Node> {
    let mut alloc = PortAllocator::new();
    let ports: Vec<Ports> = (0..count).map(|_| alloc_ports(&mut alloc)).collect();
    (0..count)
        .map(|i| {
            let data_dir = root.join(format!("n{i}"));
            std::fs::create_dir_all(&data_dir).expect("node data dir");
            Node {
                index: i,
                data_dir,
                ports: ports[i],
                host_id: host_id(i),
                // Node 0 founds the cluster; the others seed off it, and node 0
                // seeds off node 1 when it restarts so it rejoins.
                seed: (count > 1 && i > 0).then_some(ports[0].internode),
                child: None,
                running: "",
            }
        })
        .collect()
}

// ── a minimal authenticating CQL v4 client ────────────────────────────────────

const OP_ERROR: u8 = 0x00;
const OP_STARTUP: u8 = 0x01;
const OP_READY: u8 = 0x02;
const OP_AUTHENTICATE: u8 = 0x03;
const OP_QUERY: u8 = 0x07;
const OP_RESULT: u8 = 0x08;
const OP_AUTH_RESPONSE: u8 = 0x0F;
const OP_AUTH_SUCCESS: u8 = 0x10;

const CL_ONE: u16 = 0x0001;
const CL_QUORUM: u16 = 0x0004;
const CL_ALL: u16 = 0x0005;

fn frame(opcode: u8, body: &[u8]) -> Vec<u8> {
    let mut buf = vec![0x04, 0x00, 0x00, 0x00, opcode];
    buf.extend_from_slice(&(body.len() as u32).to_be_bytes());
    buf.extend_from_slice(body);
    buf
}

fn read_frame(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut header = [0u8; 9];
    stream.read_exact(&mut header)?;
    let len = u32::from_be_bytes(header[5..9].try_into().expect("4 bytes")) as usize;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    Ok((header[4], body))
}

fn cql_connect(port: u16, user: &str, password: &str) -> std::io::Result<TcpStream> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(FRAME_TIMEOUT))?;
    let mut body = Vec::new();
    body.extend_from_slice(&1u16.to_be_bytes());
    for s in ["CQL_VERSION", "3.0.0"] {
        body.extend_from_slice(&(s.len() as u16).to_be_bytes());
        body.extend_from_slice(s.as_bytes());
    }
    stream.write_all(&frame(OP_STARTUP, &body))?;
    let (op, body) = read_frame(&mut stream)?;
    match op {
        OP_READY => Ok(stream),
        OP_AUTHENTICATE => {
            let token = format!("\0{user}\0{password}");
            let mut auth = Vec::new();
            auth.extend_from_slice(&(token.len() as i32).to_be_bytes());
            auth.extend_from_slice(token.as_bytes());
            stream.write_all(&frame(OP_AUTH_RESPONSE, &auth))?;
            let (op, body) = read_frame(&mut stream)?;
            if op == OP_AUTH_SUCCESS {
                Ok(stream)
            } else {
                Err(std::io::Error::other(format!(
                    "login as {user} answered opcode {op:#x}: {}",
                    decode_error(&body)
                )))
            }
        }
        _ => Err(std::io::Error::other(format!(
            "STARTUP answered opcode {op:#x}: {}",
            decode_error(&body)
        ))),
    }
}

fn decode_error(body: &[u8]) -> String {
    if body.len() < 6 {
        return format!("malformed error body: {body:?}");
    }
    let code = i32::from_be_bytes(body[0..4].try_into().expect("4 bytes"));
    let len = u16::from_be_bytes(body[4..6].try_into().expect("2 bytes")) as usize;
    let msg = body
        .get(6..6 + len)
        .and_then(|b| std::str::from_utf8(b).ok())
        .unwrap_or("<invalid utf8>");
    format!("0x{code:04x} {msg}")
}

fn cql_query(stream: &mut TcpStream, query: &str, cl: u16) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    body.extend_from_slice(&(query.len() as i32).to_be_bytes());
    body.extend_from_slice(query.as_bytes());
    body.extend_from_slice(&cl.to_be_bytes());
    body.push(0);
    stream
        .write_all(&frame(OP_QUERY, &body))
        .map_err(|e| format!("send failed: {e}"))?;
    match read_frame(stream) {
        Ok((OP_RESULT, body)) => Ok(body),
        Ok((OP_ERROR, body)) => Err(decode_error(&body)),
        Ok((op, _)) => Err(format!("unexpected opcode {op:#x}")),
        Err(e) => Err(format!("no answer within {FRAME_TIMEOUT:?}: {e}")),
    }
}

/// Run a statement, panicking with the node's log on error.
fn exec(node: &Node, stream: &mut TcpStream, q: &str) -> Vec<u8> {
    cql_query(stream, q, CL_QUORUM).unwrap_or_else(|e| {
        panic!(
            "node {} ({}) refused `{q}`: {e}\n{}",
            node.index,
            node.running,
            tail(&node.log(), 40)
        )
    })
}

/// Run a DDL, retrying only while the cluster is still forming.
fn exec_ddl(node: &Node, stream: &mut TcpStream, q: &str) {
    let deadline = Instant::now() + DDL_BUDGET;
    loop {
        match cql_query(stream, q, CL_QUORUM) {
            Ok(_) => return,
            Err(e) if e.contains("formation") || e.contains("no Raft leader") => {
                assert!(
                    Instant::now() < deadline,
                    "node {} never took `{q}`: {e}\n{}",
                    node.index,
                    tail(&node.log(), 60)
                );
                std::thread::sleep(Duration::from_millis(500));
            }
            Err(e) => panic!(
                "node {} ({}) refused `{q}`: {e}\n{}",
                node.index,
                node.running,
                tail(&node.log(), 60)
            ),
        }
    }
}

// ── RESULT/Rows decoding ──────────────────────────────────────────────────────

type Cell = Option<Vec<u8>>;

fn take<'a>(body: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8], String> {
    let out = body
        .get(*pos..*pos + n)
        .ok_or_else(|| format!("RESULT body truncated at {pos}"))?;
    *pos += n;
    Ok(out)
}

fn read_i32(body: &[u8], pos: &mut usize) -> Result<i32, String> {
    Ok(i32::from_be_bytes(
        take(body, pos, 4)?.try_into().expect("4 bytes"),
    ))
}

fn read_u16(body: &[u8], pos: &mut usize) -> Result<u16, String> {
    Ok(u16::from_be_bytes(
        take(body, pos, 2)?.try_into().expect("2 bytes"),
    ))
}

fn skip_string(body: &[u8], pos: &mut usize) -> Result<(), String> {
    let len = read_u16(body, pos)? as usize;
    take(body, pos, len).map(|_| ())
}

/// Skip one `[option]` type spec. Bounded by the frame: every branch consumes
/// bytes, and nesting is limited by `depth`.
fn skip_type(body: &[u8], pos: &mut usize, depth: usize) -> Result<(), String> {
    if depth > 16 {
        return Err("type spec nested deeper than 16".into());
    }
    match read_u16(body, pos)? {
        0x0000 => skip_string(body, pos),
        0x0020 | 0x0022 => skip_type(body, pos, depth + 1),
        0x0021 => {
            skip_type(body, pos, depth + 1)?;
            skip_type(body, pos, depth + 1)
        }
        0x0030 => {
            skip_string(body, pos)?;
            skip_string(body, pos)?;
            let n = read_u16(body, pos)?;
            for _ in 0..n {
                skip_string(body, pos)?;
                skip_type(body, pos, depth + 1)?;
            }
            Ok(())
        }
        0x0031 => {
            let n = read_u16(body, pos)?;
            for _ in 0..n {
                skip_type(body, pos, depth + 1)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// The rows of a RESULT/Rows body as raw cells. A paged answer is refused:
/// the test reads whole small tables, so a page boundary would hide rows.
fn rows(body: &[u8]) -> Result<Vec<Vec<Cell>>, String> {
    let mut pos = 0;
    let kind = read_i32(body, &mut pos)?;
    if kind != 0x0002 {
        return Err(format!("expected a Rows result, got kind {kind:#x}"));
    }
    let flags = read_i32(body, &mut pos)?;
    let columns = read_i32(body, &mut pos)? as usize;
    if flags & 0x0002 != 0 {
        return Err("the answer was paged; this reader needs whole results".into());
    }
    if flags & 0x0004 == 0 {
        let global = flags & 0x0001 != 0;
        if global {
            skip_string(body, &mut pos)?;
            skip_string(body, &mut pos)?;
        }
        for _ in 0..columns {
            if !global {
                skip_string(body, &mut pos)?;
                skip_string(body, &mut pos)?;
            }
            skip_string(body, &mut pos)?;
            skip_type(body, &mut pos, 0)?;
        }
    }
    let count = read_i32(body, &mut pos)? as usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let mut row = Vec::with_capacity(columns);
        for _ in 0..columns {
            let len = read_i32(body, &mut pos)?;
            row.push(if len < 0 {
                None
            } else {
                Some(take(body, &mut pos, len as usize)?.to_vec())
            });
        }
        out.push(row);
    }
    if pos != body.len() {
        return Err(format!(
            "{} trailing bytes after the rows",
            body.len() - pos
        ));
    }
    Ok(out)
}

fn text(cell: &Cell) -> String {
    String::from_utf8(cell.clone().expect("non-null text")).expect("utf8 text")
}

fn int(cell: &Cell) -> i32 {
    i32::from_be_bytes(
        cell.as_deref()
            .expect("non-null int")
            .try_into()
            .expect("4 bytes"),
    )
}

fn bigint(cell: &Cell) -> i64 {
    i64::from_be_bytes(
        cell.as_deref()
            .expect("non-null bigint")
            .try_into()
            .expect("8 bytes"),
    )
}

// ── the workload ──────────────────────────────────────────────────────────────

/// The schema: every shape ferrosa-memory's DDL uses (composite partition key,
/// DESC clustering, vector, graph extensions, phonetic and vector indexes),
/// plus a UDT, every collection, a counter, a static column, ALTER ADD, and a
/// signed clustering key (0.38.10 orders clustering bytes, this build orders
/// typed values).
fn schema(rf: usize) -> Vec<String> {
    vec![
        format!(
            "CREATE KEYSPACE IF NOT EXISTS upg WITH replication = \
             {{'class':'SimpleStrategy','replication_factor':{rf}}}"
        ),
        "CREATE TYPE IF NOT EXISTS upg.addr (street text, zip int, tags set<text>)".into(),
        "CREATE TABLE IF NOT EXISTS upg.kv (k int PRIMARY KEY, v text, n bigint, f double, b boolean, u uuid)".into(),
        "CREATE TABLE IF NOT EXISTS upg.coll (k int PRIMARY KEY, s set<text>, m map<text,int>, l list<int>, a frozen<addr>)".into(),
        "CREATE TABLE IF NOT EXISTS upg.ts (p text, t timeuuid, v int, PRIMARY KEY (p, t)) WITH CLUSTERING ORDER BY (t DESC)".into(),
        "CREATE TABLE IF NOT EXISTS upg.vec (k int PRIMARY KEY, name text, e vector<float, 4>)".into(),
        "CREATE TABLE IF NOT EXISTS upg.cnt (k int PRIMARY KEY, c counter)".into(),
        "CREATE TABLE IF NOT EXISTS upg.stat (p int, c int, s text static, v text, PRIMARY KEY (p, c))".into(),
        "CREATE TABLE IF NOT EXISTS upg.ord (p int, c int, v text, PRIMARY KEY (p, c))".into(),
        "CREATE TABLE IF NOT EXISTS upg.mark (k int PRIMARY KEY, v text)".into(),
        "CREATE TABLE IF NOT EXISTS upg.mem_like (session_id uuid, tenant_id uuid, fold_id timeuuid, \
         depth int, fold_summary text, emb vector<float, 4>, created_at timestamp, \
         PRIMARY KEY ((session_id, tenant_id), fold_id)) WITH CLUSTERING ORDER BY (fold_id DESC)".into(),
        "ALTER TABLE upg.mem_like WITH extensions = {'graph.type': 'vertex', 'graph.label': 'Fold'}".into(),
        "ALTER TABLE upg.kv ADD extra text".into(),
        "CREATE INDEX IF NOT EXISTS kv_v_idx ON upg.kv (v)".into(),
        "CREATE INDEX IF NOT EXISTS vec_name_phon ON upg.vec (name) USING 'phonetic' \
         WITH OPTIONS = {'algorithm': 'double_metaphone'}".into(),
        "CREATE INDEX IF NOT EXISTS vec_e_hnsw ON upg.vec (e) USING 'vector' \
         WITH OPTIONS = {'method': 'hnsw', 'metric': 'cosine', 'dimensions': '4'}".into(),
        format!("CREATE ROLE IF NOT EXISTS {READER} WITH PASSWORD = '{READER_PASSWORD}' AND LOGIN = true"),
        format!("GRANT SELECT ON KEYSPACE upg TO {READER}"),
    ]
}

/// Wait until every replica serves every `upg` table to `node`, on the OLD build.
///
/// A shipped build acknowledges a DDL before each replica can serve the table,
/// so the first write after the schema can time out ("received=0, required=2").
/// That is the old build's defect and this test only needs its data in place.
/// Never call it on this build: there the same refusal must fail the test.
fn wait_old_cluster_serves_schema(node: &Node) {
    assert_ne!(node.running, "this build", "only an old build gets this wait");
    let probes = [
        "INSERT INTO upg.kv (k, v) VALUES (0, 'v0')",
        "SELECT k FROM upg.kv",
        "SELECT k FROM upg.coll",
        "SELECT p FROM upg.ts",
        "SELECT k FROM upg.vec",
        "SELECT k FROM upg.cnt",
        "SELECT p FROM upg.stat",
        "SELECT p FROM upg.ord",
        "SELECT depth FROM upg.mem_like",
    ];
    let deadline = Instant::now() + RECONNECT_BUDGET;
    for q in probes {
        let mut refusals = 0u32;
        while let Err(e) = cql_query(&mut node.cql(), q, CL_ALL) {
            assert!(
                Instant::now() < deadline,
                "node {} ({}) never served `{q}` from every replica: {e}\n{}",
                node.index,
                node.running,
                tail(&node.log(), 40)
            );
            refusals += 1;
            if refusals == 1 {
                eprintln!("setup: node {} ({}) `{q}`: {e}", node.index, node.running);
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }
}

fn timeuuid(i: i32) -> String {
    format!("{i:08x}-0000-1000-8000-000000000001")
}

/// Rows `base..base+20`, plus element-level collection updates and deletes.
fn write_rows(node: &Node, s: &mut TcpStream, base: i32) {
    for i in base..base + 20 {
        let b = i % 2 == 0;
        exec(
            node,
            s,
            &format!(
                "INSERT INTO upg.kv (k, v, n, f, b, u, extra) VALUES ({i}, 'v{}', {}, {i}.5, {b}, \
             00000000-0000-0000-0000-{i:012x}, 'x{i}')",
                i % 5,
                i64::from(i) * 1_000_000_007
            ),
        );
        exec(node, s, &format!(
            "INSERT INTO upg.coll (k, s, m, l, a) VALUES ({i}, {{'a{i}','b'}}, {{'k{i}': {i}, 'z': 0}}, \
             [{i}, {}, {i}], {{street: 's{i}', zip: {i}, tags: {{'t{i}'}}}})",
            i + 1
        ));
        exec(
            node,
            s,
            &format!(
                "INSERT INTO upg.ts (p, t, v) VALUES ('p{}', {}, {i})",
                i % 3,
                timeuuid(i)
            ),
        );
        exec(
            node,
            s,
            &format!(
            "INSERT INTO upg.vec (k, name, e) VALUES ({i}, 'Smith{}', [{i}.0, 1.0, 0.5, {}.25])",
            i % 4,
            i % 3
        ),
        );
        exec(
            node,
            s,
            &format!("UPDATE upg.cnt SET c = c + {} WHERE k = {}", i + 1, i % 5),
        );
        exec(
            node,
            s,
            &format!(
                "INSERT INTO upg.stat (p, c, s, v) VALUES ({}, {i}, 'static{}-{base}', 'v{i}')",
                i % 4,
                i % 4
            ),
        );
        // Two signed keys per row, disjoint sets: -10..10, and -9500..9500
        // step 1000 (every one at least 490 away from the first set).
        for c in [i - base - 10, (i - base - 10) * 1000 + 500] {
            exec(
                node,
                s,
                &format!("INSERT INTO upg.ord (p, c, v) VALUES ({base}, {c}, 'o{c}')"),
            );
        }
        exec(node, s, &format!(
            "INSERT INTO upg.mem_like (session_id, tenant_id, fold_id, depth, fold_summary, emb, created_at) \
             VALUES (11111111-1111-1111-1111-111111111111, 22222222-2222-2222-2222-222222222222, {}, {}, \
             'summary {i}', [0.1, 0.2, {i}.0, 0.4], {})",
            timeuuid(i),
            i % 3,
            1_700_000_000_000_i64 + i64::from(i)
        ));
    }
    exec(
        node,
        s,
        &format!(
            "UPDATE upg.coll SET l = l + [99], s = s - {{'b'}}, m['added'] = 7 WHERE k = {base}"
        ),
    );
    exec(
        node,
        s,
        &format!("DELETE m['z'] FROM upg.coll WHERE k = {}", base + 1),
    );
    exec(
        node,
        s,
        &format!("DELETE FROM upg.kv WHERE k = {}", base + 2),
    );
}

/// Every value the workload wrote, by query, rows sorted by their cell bytes
/// (row ORDER is checked separately: 0.38.10 orders clustering bytewise).
const SNAPSHOT_QUERIES: &[&str] = &[
    "SELECT k, v, n, f, b, u, extra FROM upg.kv",
    "SELECT k, s, m, l, a FROM upg.coll",
    "SELECT p, t, v FROM upg.ts",
    "SELECT k, name, e FROM upg.vec",
    "SELECT k, c FROM upg.cnt",
    "SELECT p, c, s, v FROM upg.stat",
    "SELECT p, c, v FROM upg.ord",
    "SELECT session_id, tenant_id, fold_id, depth, fold_summary, emb, created_at FROM upg.mem_like",
    "SELECT k FROM upg.kv WHERE v = 'v3'",
    "SELECT k FROM upg.vec WHERE name = 'Smith1'",
];

type Snapshot = BTreeMap<&'static str, Vec<Vec<Cell>>>;

/// How long a just-restarted node may refuse a read while it reconnects to
/// the other replicas. Only the two LOUD refusals that window produces are
/// waited out: "unknown peer" (the read is not served below its level) and a
/// read timeout (the client is told nothing was read). Neither returns a
/// wrong value, and a client sees the same window after any restart. Every
/// refusal is printed, so the window stays visible; any other error, and any
/// wrong value, fails at once.
const RECONNECT_BUDGET: Duration = Duration::from_secs(60);

fn is_reconnect_window_refusal(error: &str) -> bool {
    error.contains("unknown peer") || error.contains("read timeout")
}

fn query_after_reconnect(node: &Node, s: &mut TcpStream, q: &str, cl: u16) -> Vec<u8> {
    let started = Instant::now();
    let deadline = started + RECONNECT_BUDGET;
    let mut refusals = 0u32;
    loop {
        match cql_query(s, q, cl) {
            Ok(body) => {
                if refusals > 0 {
                    eprintln!(
                        "node {} ({}) `{q}`: served after {refusals} reconnect-window \
                         refusals over {:?}",
                        node.index,
                        node.running,
                        started.elapsed()
                    );
                }
                return body;
            }
            Err(e) if is_reconnect_window_refusal(&e) && Instant::now() < deadline => {
                refusals += 1;
                if refusals == 1 {
                    eprintln!(
                        "node {} ({}) `{q}`: refused, waiting: {e}",
                        node.index, node.running
                    );
                }
                std::thread::sleep(Duration::from_millis(250));
            }
            Err(e) => panic!(
                "node {} ({}) `{q}`: {e}\n{}",
                node.index,
                node.running,
                tail(&node.log(), 40)
            ),
        }
    }
}

// ── secondary-index readiness ─────────────────────────────────────────────────
//
// THE WINDOW. A node that has just (re)started answers CQL before its secondary
// indexes are current: it re-declares each index (from its local schema, or
// when the Raft schema replays) and backfills every SSTable the tracker does not
// already count as indexed. Until both are done, `IndexStateTracker::is_current`
// is false, and a replica asked for an index walk refuses it
// (`read_by_index_each_after`: "secondary index ... is not current"), which a
// 0.38.10 replica reports as a truncated stream; the coordinator then fails the
// whole read with `TruncatedReplica`. The read is refused, never answered
// short, so production lives with it as a loud, retryable refusal after a
// restart: no wrong value reaches a client, and `/readyz` names the index under
// `stale_indexes` while it lasts. This harness must not read that refusal as an
// upgrade regression, so after every (re)start it waits, on every node, for the
// exact condition the replica checks, read from the node's own tracker
// (`system_observability.secondary_indexes`, present in 0.38.10 and this
// build): a row for the index, `status = 'current'`, no pending SSTables.
// `/readyz` is not enough: it lists only REGISTERED stale indexes, so an index
// the node has not re-declared yet is invisible there.

/// Every secondary index `SNAPSHOT_QUERIES` reads through.
const SNAPSHOT_INDEXES: &[(&str, &str, &str)] =
    &[("upg", "kv", "kv_v_idx"), ("upg", "vec", "vec_name_phon")];

/// `SELECT *`, read by the column layout below: 0.38.10 ignores a column list
/// on this virtual table and returns every column.
const INDEX_READINESS_QUERY: &str = "SELECT * FROM system_observability.secondary_indexes";

/// The table's columns in 0.38.10 and this build alike
/// (`SecondaryIndexesVirtualTable::new`): keyspace_name, table_name,
/// index_name, index_type, status, indexed_sstable_count,
/// pending_sstable_count, pending_bytes, lag_seconds, last_build_ms,
/// total_builds, build_errors.
const TRACKER_COLUMNS: usize = 12;
const TRACKER_KEYSPACE: usize = 0;
const TRACKER_TABLE: usize = 1;
const TRACKER_INDEX: usize = 2;
const TRACKER_STATUS: usize = 4;
const TRACKER_PENDING: usize = 6;
/// `status_label` in the tracker's virtual table; anything else means the
/// layout moved under this reader.
const TRACKER_STATUSES: &[&str] = &["current", "building", "stale", "failed"];

/// How long a restarted node may take to make its indexes current. The
/// workload is a few hundred rows, so a node that needs longer is stuck.
const INDEX_READY_BUDGET: Duration = Duration::from_secs(120);
const INDEX_READY_INTERVAL: Duration = Duration::from_millis(250);

/// One tracker row: (keyspace, table, index, status, pending SSTables).
fn tracker_entry(row: &[Cell]) -> Result<(String, String, String, String, i32), String> {
    if row.len() != TRACKER_COLUMNS {
        return Err(format!(
            "tracker row has {} columns, expected {TRACKER_COLUMNS}",
            row.len()
        ));
    }
    let text_at = |i: usize, what: &str| {
        row[i]
            .as_deref()
            .ok_or_else(|| format!("tracker row has a null {what}"))
            .and_then(|b| String::from_utf8(b.to_vec()).map_err(|e| format!("{what}: {e}")))
    };
    let status = text_at(TRACKER_STATUS, "status")?;
    if !TRACKER_STATUSES.contains(&status.as_str()) {
        return Err(format!(
            "tracker status {status:?} is not one of {TRACKER_STATUSES:?}"
        ));
    }
    let pending = match row[TRACKER_PENDING].as_deref() {
        Some(b) if b.len() == 4 => i32::from_be_bytes(b.try_into().expect("4 bytes")),
        other => return Err(format!("pending_sstable_count is not an int: {other:?}")),
    };
    Ok((
        text_at(TRACKER_KEYSPACE, "keyspace_name")?,
        text_at(TRACKER_TABLE, "table_name")?,
        text_at(TRACKER_INDEX, "index_name")?,
        status,
        pending,
    ))
}

/// Which of `wanted` are not current in the tracker rows `rows` (the
/// [`INDEX_READINESS_QUERY`] answer), each described with what the tracker
/// says. Empty means every wanted index is current: the replica's own
/// predicate. `Err` means the answer could not be read at all.
fn indexes_not_current(
    rows: &[Vec<Cell>],
    wanted: &[(&str, &str, &str)],
) -> Result<Vec<String>, String> {
    let seen = rows
        .iter()
        .map(|r| tracker_entry(r))
        .collect::<Result<Vec<_>, String>>()?;
    Ok(wanted
        .iter()
        .filter_map(|(ks, table, index)| {
            let name = format!("{ks}.{table}.{index}");
            match seen
                .iter()
                .find(|s| s.0 == *ks && s.1 == *table && s.2 == *index)
            {
                None => Some(format!("{name}: not registered")),
                Some((.., status, 0)) if status == "current" => None,
                Some((.., status, pending)) => Some(format!(
                    "{name}: status={status} pending_sstables={pending}"
                )),
            }
        })
        .collect())
}

/// Poll `probe` every `interval` until it answers `Ok`, at most `budget`.
/// `Ok(polls)` on success; on timeout an error naming `condition` and the
/// probe's last answer, so a wait that cannot end says what it waited for.
fn poll_until(
    condition: &str,
    budget: Duration,
    interval: Duration,
    mut probe: impl FnMut() -> Result<(), String>,
) -> Result<u32, String> {
    assert!(!interval.is_zero(), "poll interval must be non-zero");
    let max_polls = (budget.as_millis() / interval.as_millis()).max(1) as u32 + 1;
    let mut last = String::new();
    for poll in 1..=max_polls {
        match probe() {
            Ok(()) => return Ok(poll),
            Err(e) => last = e,
        }
        if poll < max_polls {
            std::thread::sleep(interval);
        }
    }
    Err(format!(
        "{condition}: not reached within {budget:?} ({max_polls} polls); last answer: {last}"
    ))
}

/// Wait until every index `SNAPSHOT_QUERIES` reads through is current on every
/// node in `nodes` (see THE WINDOW above). A refused connection or query is
/// waited out (the node has just restarted); an answer this reader cannot
/// interpret fails at once, and so does a node that never gets there, with its
/// log. A wait is printed, so the window stays visible.
fn wait_indexes_current(nodes: &[Node], phase: &str) {
    for node in nodes {
        let started = Instant::now();
        let mut first: Option<String> = None;
        let condition = format!(
            "{phase}: node {} ({}) secondary indexes current",
            node.index, node.running
        );
        let polls = poll_until(&condition, INDEX_READY_BUDGET, INDEX_READY_INTERVAL, || {
            let answer = cql_connect(node.ports.cql, ADMIN, ADMIN_PASSWORD)
                .map_err(|e| format!("connect: {e}"))
                .and_then(|mut s| cql_query(&mut s, INDEX_READINESS_QUERY, CL_ONE))
                .and_then(|body| {
                    let not_current = rows(&body)
                        .and_then(|r| indexes_not_current(&r, SNAPSHOT_INDEXES))
                        .unwrap_or_else(|e| panic!("{condition}: unreadable tracker answer: {e}"));
                    match not_current.is_empty() {
                        true => Ok(()),
                        false => Err(not_current.join("; ")),
                    }
                });
            if let Err(e) = &answer {
                first.get_or_insert_with(|| e.clone());
            }
            answer
        })
        .unwrap_or_else(|e| panic!("{e}\n{}", tail(&node.log(), 60)));
        if let Some(first) = first {
            eprintln!(
                "{phase}: node {} ({}) indexes became current after {polls} polls over {:?}; \
                 first answer: {first}",
                node.index,
                node.running,
                started.elapsed()
            );
        }
    }
}

fn snapshot(node: &Node, cl: u16) -> Snapshot {
    let mut s = node.cql();
    SNAPSHOT_QUERIES
        .iter()
        .map(|q| {
            let body = query_after_reconnect(node, &mut s, q, cl);
            let mut r = rows(&body).unwrap_or_else(|e| panic!("node {} `{q}`: {e}", node.index));
            r.sort();
            (*q, r)
        })
        .collect()
}

/// Spot checks of decoded values against what the workload wrote, so the
/// snapshot comparison is anchored to the input and not only to itself.
fn assert_written_values(snap: &Snapshot, bases: &[i32]) {
    let kv = &snap[SNAPSHOT_QUERIES[0]];
    let expected_kv = bases.len() * 19; // 20 per phase, one deleted
    assert_eq!(kv.len(), expected_kv, "upg.kv row count");
    for base in bases {
        let k = base + 7;
        let row = kv
            .iter()
            .find(|r| int(&r[0]) == k)
            .unwrap_or_else(|| panic!("upg.kv k={k} is missing"));
        assert_eq!(text(&row[1]), format!("v{}", k % 5), "upg.kv k={k} v");
        assert_eq!(
            bigint(&row[2]),
            i64::from(k) * 1_000_000_007,
            "upg.kv k={k} n"
        );
        assert_eq!(text(&row[6]), format!("x{k}"), "upg.kv k={k} extra");
        assert!(
            kv.iter().all(|r| int(&r[0]) != base + 2),
            "upg.kv k={} was deleted and must stay deleted",
            base + 2
        );
    }
    let cnt = &snap[SNAPSHOT_QUERIES[4]];
    for row in cnt {
        let k = int(&row[0]);
        let want: i64 = bases
            .iter()
            .flat_map(|b| *b..b + 20)
            .filter(|i| i % 5 == k)
            .map(|i| i64::from(i) + 1)
            .sum();
        assert_eq!(bigint(&row[1]), want, "counter upg.cnt k={k}");
    }
    assert_eq!(
        snap[SNAPSHOT_QUERIES[6]].len(),
        bases.len() * 40,
        "upg.ord rows"
    );
}

fn assert_same_values(before: &Snapshot, after: &Snapshot, what: &str) {
    for q in SNAPSHOT_QUERIES {
        let lost: Vec<&Vec<Cell>> = before[q].iter().filter(|r| !after[q].contains(r)).collect();
        let gained: Vec<&Vec<Cell>> = after[q].iter().filter(|r| !before[q].contains(r)).collect();
        assert!(
            before[q] == after[q],
            "{what}: `{q}` no longer returns the values the old build wrote \
             ({} rows before, {} after)\n  rows lost: {lost:?}\n  rows gained: {gained:?}",
            before[q].len(),
            after[q].len()
        );
    }
}

/// This build orders a signed clustering key by value.
fn assert_typed_clustering_order(node: &Node, base: i32) {
    let mut s = node.cql();
    let body = exec(
        node,
        &mut s,
        &format!("SELECT c FROM upg.ord WHERE p = {base}"),
    );
    let got: Vec<i32> = rows(&body)
        .expect("rows")
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    let mut want = got.clone();
    want.sort();
    assert_eq!(
        got, want,
        "node {} must return upg.ord in value order",
        node.index
    );
    assert!(
        got.iter().any(|c| *c < 0),
        "the ordering fixture must hold negative keys"
    );
}

/// New DDL and a write through `node`, read back through `reader`.
fn ddl_and_write(node: &Node, reader: &Node, tag: &str) {
    let mut s = node.cql();
    exec_ddl(
        node,
        &mut s,
        &format!("CREATE TABLE upg.after_{tag} (k int PRIMARY KEY, v text)"),
    );
    exec_ddl(
        node,
        &mut s,
        &format!("ALTER TABLE upg.kv ADD col_{tag} int"),
    );
    exec(
        node,
        &mut s,
        &format!("INSERT INTO upg.after_{tag} (k, v) VALUES (1, 'new-{tag}')"),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut r = reader.cql();
    loop {
        match cql_query(
            &mut r,
            &format!("SELECT v FROM upg.after_{tag} WHERE k = 1"),
            CL_QUORUM,
        )
        .and_then(|b| rows(&b))
        {
            Ok(rows) if rows.len() == 1 => {
                assert_eq!(text(&rows[0][0]), format!("new-{tag}"));
                return;
            }
            other => assert!(
                Instant::now() < deadline,
                "node {} never read upg.after_{tag} written through node {}: {other:?}\n{}",
                reader.index,
                node.index,
                tail(&reader.log(), 40)
            ),
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

// ── PostgreSQL wire ───────────────────────────────────────────────────────────

/// Run `sql` over the PostgreSQL wire as the admin; rows as text cells.
fn pg(port: u16, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    rt.block_on(async {
        let (client, connection) = tokio_postgres::Config::new()
            .host("127.0.0.1")
            .port(port)
            .user(ADMIN)
            .password(ADMIN_PASSWORD)
            .dbname("ferrosa")
            .ssl_mode(tokio_postgres::config::SslMode::Disable)
            .connect(tokio_postgres::NoTls)
            .await
            .map_err(|e| format!("pg connect: {e:?}"))?;
        let conn = tokio::spawn(connection);
        let out = client
            .simple_query(sql)
            .await
            .map_err(|e| match e.as_db_error() {
                Some(db) => format!("SQLSTATE {} {}", db.code().code(), db.message()),
                None => format!("{e:?}"),
            });
        drop(client);
        // The connection task ends when the client is dropped; its own error,
        // if any, is not what this helper reports.
        let _ = conn.await;
        let msgs = out?;
        Ok(msgs
            .iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                    (0..row.len())
                        .map(|i| row.get(i).map(str::to_string))
                        .collect(),
                ),
                _ => None,
            })
            .collect())
    })
}

// ── data-dir evidence ─────────────────────────────────────────────────────────

fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else {
                out.push(p);
            }
        }
    }
    out
}

/// The old build flushed the workload tables to SSTables.
fn assert_has_sstables(node: &Node) {
    let dir = node.data_dir.join("sstables").join("upg.kv");
    assert!(
        files_under(&dir)
            .iter()
            .any(|p| p.to_string_lossy().ends_with("Data.db")),
        "precondition: node {} has no upg.kv SSTable under {}",
        node.index,
        dir.display()
    );
}

/// Every commit-log segment `node` has on disk, one after another.
fn commit_log_bytes(node: &Node) -> Vec<u8> {
    files_under(&node.data_dir.join("commitlog"))
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "log"))
        .flat_map(|p| std::fs::read(p).unwrap_or_else(|e| panic!("read {}: {e}", p.display())))
        .collect()
}

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|w| w == needle.as_bytes())
}

/// The `upg.kv` rows of the phase that starts at `base` whose `extra` value is
/// in no commit-log segment on disk.
fn rows_missing_from_commit_log(node: &Node, base: i32) -> Vec<i32> {
    let log = commit_log_bytes(node);
    (base..base + 20)
        .filter(|i| !contains(&log, &format!("x{i}")))
        .collect()
}

/// Wait until the phase that starts at `base` is in `node`'s commit log.
///
/// 0.38.10 acknowledges a write from memory and writes its log on a timer, so a
/// KILL right after the last reply loses acknowledged rows (ST-1). The marker is
/// written last and the log is written in order: once the marker is on disk,
/// so is every write before it, the deletes included.
///
/// So this test checks what the old build promises: every row in its log
/// survives the upgrade. Whether an acknowledged row may be lost before it
/// reaches the log is an open decision (t_19e2541a), not checked here.
///
/// Another process writes the file and offers no signal, so this reads it
/// until the marker is there.
fn wait_for_commit_log(node: &Node, s: &mut TcpStream, base: i32) {
    let marker = format!("phase-{base}-is-logged");
    exec(
        node,
        s,
        &format!("INSERT INTO upg.mark (k, v) VALUES ({base}, '{marker}')"),
    );
    let deadline = Instant::now() + COMMIT_LOG_BUDGET;
    while !contains(&commit_log_bytes(node), &marker)
        || !rows_missing_from_commit_log(node, base).is_empty()
    {
        assert!(
            Instant::now() < deadline,
            "node {} did not write phase {base} to its commit log within {COMMIT_LOG_BUDGET:?}; \
             rows missing: {:?}\n{}",
            node.index,
            rows_missing_from_commit_log(node, base),
            tail(&node.log(), 60)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The phase that starts at `base` was left in the commit log, all of it.
/// Called with the node stopped: a row missing here never reached the old
/// build's log, so no build could replay it.
fn assert_commit_log_holds_rows(node: &Node, base: i32) {
    let missing = rows_missing_from_commit_log(node, base);
    assert!(
        missing.is_empty(),
        "precondition: node {} was killed before the old build had written these \
         acknowledged upg.kv rows to its commit log: {missing:?}\nlast log lines:\n{}",
        node.index,
        tail(&node.log(), 60)
    );
}

/// The old Raft group took a snapshot (FERROSA_RAFT_SNAPSHOT_LOGS = 10).
fn assert_raft_snapshot(node: &Node) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if files_under(&node.data_dir.join("raft")).iter().any(|p| {
            p.file_name()
                .is_some_and(|n| n == "state-machine.snapshot.bin")
        }) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "precondition: node {} wrote no Raft snapshot",
            node.index
        );
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn tail(text: &str, lines: usize) -> String {
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

/// The width of a PostgreSQL `char(n)` column through `node`.
fn char_table_ddl(node: &Node, table: &str) -> Result<Vec<Vec<Option<String>>>, String> {
    pg(
        node.ports.pg,
        &format!("CREATE TABLE {table} (id int PRIMARY KEY, c char(4))"),
    )
}

/// Whether `error` is `node` saying `table` does not exist. Builds up to 0.29
/// answer 58000 and name the missing registration; later ones answer 42P01.
fn says_no_such_table(node: &Node, table: &str, error: &str) -> bool {
    error.contains("42P01")
        || (node.running != "this build"
            && error.contains(&format!("{table} is not registered")))
}

/// While any node runs 0.38.10, a `char(n)` column cannot be replicated
/// without losing its width or stalling the old followers, so it must be
/// refused by name, nothing created, and Raft must keep committing.
fn assert_char_width_ddl_refused_while_mixed(nodes: &[Node], step: &str) {
    for node in nodes.iter().filter(|n| n.running == "this build") {
        let table = format!("cw_{step}_{}", node.index);
        let result = char_table_ddl(node, &table);
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!(
                "{step}: node {} committed `{table}` with a char(4) column while a 0.38.10 node is \
                 in the cluster; that node cannot carry the width (it is dropped, or the Raft log \
                 stalls), so the DDL must be refused",
                node.index
            ),
        };
        assert!(
            err.contains("char(n)") && err.contains("upgrade"),
            "{step}: node {} must name the reason it refused `{table}`, got: {err}",
            node.index
        );
        for reader in nodes {
            let read = pg(reader.ports.pg, &format!("SELECT id FROM {table}"));
            assert!(
                read.as_ref()
                    .is_err_and(|e| says_no_such_table(reader, &table, e)),
                "{step}: a refused `{table}` must not exist anywhere; node {} answered {read:?}",
                reader.index
            );
        }
    }
    // Raft still commits: plain DDL through every node, old and new.
    for node in nodes {
        let reader = &nodes[(node.index + 1) % nodes.len()];
        ddl_and_write(node, reader, &format!("{step}_{}", node.index));
    }
}
