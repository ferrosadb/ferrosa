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

//! Bound values on a statement scoped with `... IN TRANSACTION <id>`
//! (t_3560e6bf).
//!
//! ferrosa-memory's `TrustStore::commit` writes a trust change as one
//! transaction: BEGIN, `SELECT revision ... IN TRANSACTION`, the writes, COMMIT.
//! Its writes carry user text, sets and maps, so they must travel as bound
//! values: inlining them as CQL literals is an injection path.
//!
//! Measured on nightly v2026.12.07.0041 before this change: PREPARE of
//! `... WHERE k = ? IN TRANSACTION <id>` reported 0 bind markers while the same
//! text without the clause reported 1, and an EXECUTE of such a plan reached the
//! normal router and was refused as an internal error. The connection layer's
//! bind helpers (`count_bind_markers`, `analyze_prepared_columns`,
//! `extract_keyspace_table`, `substitute_in_statement`) matched only the bare
//! DML/SELECT and never looked inside the `Statement::InTransaction` wrapper,
//! and `handle_execute` never offered a plan to `route_transactional`.
//!
//! Harness level: the real TCP server, raw CQL v4 frames, a standalone node. The
//! defect lives in the opcode handlers, so an in-process `route_transactional`
//! test (which takes a parsed, literal-only statement) cannot see it. Every
//! assertion reads the VALUE back after COMMIT, not a row count or a void reply.
//!
//! The last section (t_caa4846c) holds what TrustStore's writes found next: a
//! whole-value collection written in a transaction read back empty after a
//! COMMIT that answered success, and the rest of that class (statement order on
//! one row, range deletes, `USING TIMESTAMP`).

#![cfg(feature = "test-util")]

use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use ferrosa_cql::frame::*;
use ferrosa_cql::server::{CqlServer, ServerConfig};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const V4: u8 = 0x04;

/// CQL `[option]` type ids used by the tables below.
const TYPE_BIGINT: u16 = 0x0002;
const TYPE_INT: u16 = 0x0009;
const TYPE_VARCHAR: u16 = 0x000D;
const TYPE_SET: u16 = 0x0022;

/// RESULT kinds.
const KIND_VOID: i32 = 0x0001;
const KIND_ROWS: i32 = 0x0002;
const KIND_PREPARED: i32 = 0x0004;

// ── Server and connection ───────────────────────────────────────────────────

async fn start_server() -> (std::net::SocketAddr, tempfile::TempDir) {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let state = ferrosa_cql::test_util::standalone_for_test(dir.path());
    let config = ServerConfig {
        bind_addr: "127.0.0.1:0".parse().expect("bind addr"),
        max_connections: 10,
        auth_disabled: true,
        ..ServerConfig::default()
    };
    let addr = CqlServer::new(config, state)
        .start_background()
        .await
        .expect("server starts");
    (addr, dir)
}

struct Reply {
    opcode: Opcode,
    body: Vec<u8>,
}

impl Reply {
    fn kind(&self) -> i32 {
        assert_eq!(
            self.opcode,
            Opcode::Result,
            "expected RESULT, got {:?}: {}",
            self.opcode,
            self.error_text()
        );
        i32::from_be_bytes(self.body[0..4].try_into().expect("kind"))
    }

    fn error_text(&self) -> String {
        if self.opcode != Opcode::Error {
            return String::new();
        }
        let mut cur = &self.body[..];
        let code = cur.get_u32();
        let len = cur.get_u16() as usize;
        format!("[{code:#06x}] {}", String::from_utf8_lossy(&cur[..len]))
    }

    /// The reply must be an ERROR; returns its message with the code.
    fn expect_error(&self, what: &str) -> String {
        assert_eq!(
            self.opcode,
            Opcode::Error,
            "{what}: expected ERROR, got {:?} (body kind {:?})",
            self.opcode,
            self.body.get(0..4)
        );
        self.error_text()
    }
}

struct Conn {
    stream: TcpStream,
    next_id: i16,
}

impl Conn {
    async fn open(addr: std::net::SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect");
        let mut conn = Self { stream, next_id: 0 };
        let mut body = BytesMut::new();
        body.put_u16(1);
        put_string(&mut body, "CQL_VERSION");
        put_string(&mut body, "3.0.0");
        let ready = conn.round_trip(Opcode::Startup, &body).await;
        assert_eq!(ready.opcode, Opcode::Ready, "STARTUP must yield READY");
        conn
    }

    async fn round_trip(&mut self, opcode: Opcode, body: &[u8]) -> Reply {
        self.next_id += 1;
        let header = FrameHeader {
            version: V4,
            flags: 0,
            stream_id: self.next_id,
            opcode,
            length: body.len() as u32,
        };
        let mut buf = BytesMut::new();
        header.encode(&mut buf);
        buf.extend_from_slice(body);
        self.stream.write_all(&buf).await.expect("write frame");

        let mut hdr = vec![0u8; HEADER_SIZE];
        timeout(IO_TIMEOUT, self.stream.read_exact(&mut hdr))
            .await
            .expect("timed out waiting for a reply header")
            .expect("read header");
        let header = FrameHeader::decode(&hdr).expect("decode header");
        let mut body = vec![0u8; header.length as usize];
        if !body.is_empty() {
            timeout(IO_TIMEOUT, self.stream.read_exact(&mut body))
                .await
                .expect("timed out waiting for a reply body")
                .expect("read body");
        }
        Reply {
            opcode: header.opcode,
            body,
        }
    }

    /// QUERY with no values.
    async fn query(&mut self, cql: &str) -> Reply {
        let mut body = BytesMut::new();
        put_long_string(&mut body, cql);
        body.put_u16(0x0001); // consistency ONE
        body.put_u8(0); // flags: none
        self.round_trip(Opcode::Query, &body).await
    }

    /// QUERY that must succeed.
    async fn ok(&mut self, cql: &str) -> Reply {
        let reply = self.query(cql).await;
        assert_eq!(
            reply.opcode,
            Opcode::Result,
            "[{cql}] failed: {}",
            reply.error_text()
        );
        reply
    }

    /// QUERY carrying positional bound values (flag 0x01).
    async fn query_values(&mut self, cql: &str, values: &[Vec<u8>]) -> Reply {
        let mut body = BytesMut::new();
        put_long_string(&mut body, cql);
        body.put_u16(0x0001);
        body.put_u8(0x01);
        put_values(&mut body, values);
        self.round_trip(Opcode::Query, &body).await
    }

    async fn prepare(&mut self, cql: &str) -> Reply {
        let mut body = BytesMut::new();
        put_long_string(&mut body, cql);
        self.round_trip(Opcode::Prepare, &body).await
    }

    /// PREPARE that must succeed; returns the decoded PREPARED result.
    async fn prepared(&mut self, cql: &str) -> Prepared {
        let reply = self.prepare(cql).await;
        assert_eq!(
            reply.opcode,
            Opcode::Result,
            "PREPARE [{cql}] failed: {}",
            reply.error_text()
        );
        Prepared::decode(&reply.body)
    }

    async fn execute(&mut self, id: &[u8; 16], values: &[Vec<u8>]) -> Reply {
        let mut body = BytesMut::new();
        body.put_u16(16);
        body.put_slice(id);
        body.put_u16(0x0001);
        body.put_u8(0x01);
        put_values(&mut body, values);
        self.round_trip(Opcode::Execute, &body).await
    }

    /// `BEGIN TRANSACTION`, returning the minted id from its one-row reply.
    async fn begin(&mut self) -> String {
        let reply = self.ok("BEGIN TRANSACTION").await;
        let rows = decode_rows(&reply.body);
        let cell = rows[0][0].clone().expect("BEGIN returns a txn id");
        String::from_utf8(cell).expect("txn id is text")
    }

    /// The single row `SELECT <cols> FROM tx.acct WHERE k = '<k>'` returns, or
    /// `None` when the row is absent. Read outside any transaction.
    async fn row(&mut self, cols: &str, k: &str) -> Option<Vec<Option<Vec<u8>>>> {
        let reply = self
            .ok(&format!("SELECT {cols} FROM tx.acct WHERE k = '{k}'"))
            .await;
        decode_rows(&reply.body).into_iter().next()
    }
}

fn put_string(buf: &mut BytesMut, s: &str) {
    buf.put_u16(s.len() as u16);
    buf.put_slice(s.as_bytes());
}

fn put_long_string(buf: &mut BytesMut, s: &str) {
    buf.put_i32(s.len() as i32);
    buf.put_slice(s.as_bytes());
}

fn put_values(buf: &mut BytesMut, values: &[Vec<u8>]) {
    buf.put_u16(values.len() as u16);
    for v in values {
        buf.put_i32(v.len() as i32);
        buf.put_slice(v);
    }
}

// ── Value encodings ─────────────────────────────────────────────────────────

fn text(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn bigint(v: i64) -> Vec<u8> {
    v.to_be_bytes().to_vec()
}

/// A `set<text>` in protocol v4: `[int n]([int len][bytes])*`.
fn text_set(items: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(items.len() as i32).to_be_bytes());
    for item in items {
        out.extend_from_slice(&(item.len() as i32).to_be_bytes());
        out.extend_from_slice(item.as_bytes());
    }
    out
}

// ── Result decoding ─────────────────────────────────────────────────────────

/// Skip one `[option]` type at `cur`, returning its top-level id.
fn read_type(cur: &mut &[u8]) -> u16 {
    let id = cur.get_u16();
    match id {
        0x0020 | 0x0022 => {
            read_type(cur);
        }
        0x0021 => {
            read_type(cur);
            read_type(cur);
        }
        0x0000 => {
            let n = cur.get_u16() as usize;
            cur.advance(n);
        }
        // UDT: keyspace, type name, then each field's name and type.
        0x0030 => {
            read_string(cur);
            read_string(cur);
            let fields = cur.get_u16();
            for _ in 0..fields {
                read_string(cur);
                read_type(cur);
            }
        }
        // Tuple: each element's type.
        0x0031 => {
            let elements = cur.get_u16();
            for _ in 0..elements {
                read_type(cur);
            }
        }
        _ => {}
    }
    id
}

fn read_string(cur: &mut &[u8]) -> String {
    let n = cur.get_u16() as usize;
    let s = String::from_utf8_lossy(&cur[..n]).to_string();
    cur.advance(n);
    s
}

/// Decode `<metadata>` into `(name, type id)` per column. Handles the global
/// table spec (flag 0x01) and No_metadata (0x04).
fn read_metadata(cur: &mut &[u8], with_pk_indexes: bool) -> Vec<(String, u16)> {
    let flags = cur.get_i32();
    let count = cur.get_i32() as usize;
    if with_pk_indexes {
        let pk_count = cur.get_i32() as usize;
        cur.advance(pk_count * 2);
    }
    if flags & 0x0002 != 0 {
        let n = cur.get_i32() as usize;
        cur.advance(n);
    }
    if flags & 0x0004 != 0 {
        return Vec::new();
    }
    let global = flags & 0x0001 != 0;
    if global {
        read_string(cur);
        read_string(cur);
    }
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        if !global {
            read_string(cur);
            read_string(cur);
        }
        let name = read_string(cur);
        let ty = read_type(cur);
        cols.push((name, ty));
    }
    cols
}

fn decode_rows(body: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    let mut cur = body;
    let kind = cur.get_i32();
    assert_eq!(
        kind, KIND_ROWS,
        "expected a ROWS result, got kind {kind:#06x}"
    );
    let cols = read_metadata(&mut cur, false).len();
    let n_rows = cur.get_i32() as usize;
    let mut rows = Vec::with_capacity(n_rows);
    for _ in 0..n_rows {
        let mut row = Vec::with_capacity(cols);
        for _ in 0..cols {
            let len = cur.get_i32();
            if len < 0 {
                row.push(None);
            } else {
                row.push(Some(cur[..len as usize].to_vec()));
                cur.advance(len as usize);
            }
        }
        rows.push(row);
    }
    rows
}

struct Prepared {
    id: [u8; 16],
    binds: Vec<(String, u16)>,
    results: Vec<(String, u16)>,
}

impl Prepared {
    fn decode(body: &[u8]) -> Self {
        let mut cur = body;
        let kind = cur.get_i32();
        assert_eq!(kind, KIND_PREPARED, "expected PREPARED, got {kind:#06x}");
        let id_len = cur.get_u16() as usize;
        assert_eq!(id_len, 16, "prepared id length");
        let mut id = [0u8; 16];
        id.copy_from_slice(&cur[..16]);
        cur.advance(16);
        let binds = read_metadata(&mut cur, true);
        let results = read_metadata(&mut cur, false);
        Self { id, binds, results }
    }
}

/// Decode a `set<text>` cell into its sorted members.
fn decode_text_set(cell: &[u8]) -> Vec<String> {
    let mut cur = cell;
    let n = cur.get_i32() as usize;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let len = cur.get_i32() as usize;
        out.push(String::from_utf8_lossy(&cur[..len]).to_string());
        cur.advance(len);
    }
    out.sort();
    out
}

fn as_text(cell: &Option<Vec<u8>>) -> String {
    String::from_utf8(cell.clone().expect("cell is set")).expect("utf8")
}

fn as_bigint(cell: &Option<Vec<u8>>) -> i64 {
    let bytes = cell.clone().expect("cell is set");
    i64::from_be_bytes(bytes.as_slice().try_into().expect("8 bytes"))
}

// ── Fixture ─────────────────────────────────────────────────────────────────

/// The Trust Center shape: a row keyed by text carrying a revision, a free-text
/// note and a set of tags. Row 'a' starts at revision 1.
async fn trust_zone(conn: &mut Conn) {
    conn.ok("CREATE KEYSPACE tx WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}")
        .await;
    conn.ok(
        "CREATE TABLE tx.acct (k text PRIMARY KEY, revision bigint, note text, tags set<text>)",
    )
    .await;
    conn.ok("INSERT INTO tx.acct (k, revision, note) VALUES ('a', 1, 'seed')")
        .await;
}

async fn server_with_zone() -> (std::net::SocketAddr, tempfile::TempDir, Conn) {
    let (addr, dir) = start_server().await;
    let mut conn = Conn::open(addr).await;
    trust_zone(&mut conn).await;
    (addr, dir, conn)
}

/// User text that would break out of a CQL string literal if it were inlined.
/// Bound, it must land byte for byte.
const HOSTILE: &str = "it's'); DROP TABLE tx.acct; --";

// ── 1. Prepared UPDATE, bound, IN TRANSACTION ───────────────────────────────

/// RED before the fix: PREPARE reported 0 bind columns for the three markers,
/// and the EXECUTE reached the normal router and was refused as "transaction-
/// scoped statement reached the normal router (internal error)". It fails on
/// the handler's behaviour, not on a symbol this change adds.
///
/// The set is bound as an append (`tags = tags + ?`). A bound whole-value set
/// (`tags = ?`) is covered with the other overwrites in the t_caa4846c section
/// below.
#[tokio::test]
async fn a_prepared_update_in_transaction_binds_its_values_and_commits() {
    let (_addr, _dir, mut conn) = server_with_zone().await;

    let id = conn.begin().await;
    let plan = conn
        .prepared(&format!(
            "UPDATE tx.acct SET note = ?, tags = tags + ? WHERE k = ? IN TRANSACTION '{id}'"
        ))
        .await;
    let staged = conn
        .execute(
            &plan.id,
            &[text(HOSTILE), text_set(&["owner", "admin"]), text("a")],
        )
        .await;
    assert_eq!(
        staged.kind(),
        KIND_VOID,
        "staging a bound write answers void"
    );
    // Staged, not applied: the row is unchanged until COMMIT.
    let before = conn.row("note", "a").await.expect("row a exists");
    assert_eq!(as_text(&before[0]), "seed", "a staged write is not visible");

    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;

    let row = conn.row("note, tags", "a").await.expect("row a exists");
    assert_eq!(as_text(&row[0]), HOSTILE, "the bound note, byte for byte");
    assert_eq!(
        decode_text_set(row[1].as_deref().expect("tags set")),
        vec!["admin".to_string(), "owner".to_string()],
        "the bound set"
    );
}

// ── 2. QUERY with values, IN TRANSACTION ────────────────────────────────────

/// RED before the fix: the QUERY-with-values path resolved no bind columns for
/// the wrapped INSERT and substituted nothing, so staging refused it with "bind
/// markers not supported in non-prepared queries".
#[tokio::test]
async fn a_query_with_values_in_transaction_binds_and_commits() {
    let (_addr, _dir, mut conn) = server_with_zone().await;

    let id = conn.begin().await;
    let staged = conn
        .query_values(
            &format!(
                "INSERT INTO tx.acct (k, revision, note) VALUES (?, ?, ?) IN TRANSACTION '{id}'"
            ),
            &[text("b"), bigint(42), text(HOSTILE)],
        )
        .await;
    assert_eq!(
        staged.opcode,
        Opcode::Result,
        "staging the bound INSERT: {}",
        staged.error_text()
    );
    let staged = conn
        .query_values(
            &format!("UPDATE tx.acct SET tags = tags + ? WHERE k = ? IN TRANSACTION '{id}'"),
            &[text_set(&["reader"]), text("b")],
        )
        .await;
    assert_eq!(
        staged.opcode,
        Opcode::Result,
        "staging the bound set append: {}",
        staged.error_text()
    );
    assert!(
        conn.row("k", "b").await.is_none(),
        "a staged INSERT is not visible before COMMIT"
    );

    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;

    let row = conn
        .row("revision, note, tags", "b")
        .await
        .expect("the committed INSERT is visible");
    assert_eq!(as_bigint(&row[0]), 42);
    assert_eq!(as_text(&row[1]), HOSTILE);
    assert_eq!(
        decode_text_set(row[2].as_deref().expect("tags set")),
        vec!["reader".to_string()]
    );
}

// ── 3. PREPARE metadata with and without the clause ─────────────────────────

/// RED before the fix: the wrapped forms report no bind columns (and no result
/// columns for the SELECT), where the bare forms report them.
#[tokio::test]
async fn prepare_reports_the_same_metadata_with_and_without_in_transaction() {
    let (_addr, _dir, mut conn) = server_with_zone().await;
    let id = conn.begin().await;

    let cases = [
        (
            "UPDATE tx.acct SET note = ?, tags = ? WHERE k = ?",
            vec![
                ("note".to_string(), TYPE_VARCHAR),
                ("tags".to_string(), TYPE_SET),
                ("k".to_string(), TYPE_VARCHAR),
            ],
            vec![],
        ),
        (
            "INSERT INTO tx.acct (k, revision) VALUES (?, ?)",
            vec![
                ("k".to_string(), TYPE_VARCHAR),
                ("revision".to_string(), TYPE_BIGINT),
            ],
            vec![],
        ),
        (
            "DELETE FROM tx.acct WHERE k = ?",
            vec![("k".to_string(), TYPE_VARCHAR)],
            vec![],
        ),
        (
            "SELECT revision, note FROM tx.acct WHERE k = ?",
            vec![("k".to_string(), TYPE_VARCHAR)],
            vec![
                ("revision".to_string(), TYPE_BIGINT),
                ("note".to_string(), TYPE_VARCHAR),
            ],
        ),
    ];

    for (bare, binds, results) in cases {
        let plain = conn.prepared(bare).await;
        assert_eq!(plain.binds, binds, "bare [{bare}] bind metadata");
        assert_eq!(plain.results, results, "bare [{bare}] result metadata");

        let scoped_text = format!("{bare} IN TRANSACTION '{id}'");
        let scoped = conn.prepared(&scoped_text).await;
        assert_eq!(
            scoped.binds, binds,
            "[{scoped_text}] must report the same bind metadata as its bare form"
        );
        assert_eq!(
            scoped.results, results,
            "[{scoped_text}] must report the same result metadata as its bare form"
        );
    }
}

// ── 4. Prepared SELECT keeps the read set validated ─────────────────────────

/// Positive half: a prepared, bound SELECT IN TRANSACTION reads the row, and an
/// uncontended COMMIT applies the bound write and returns the revision the
/// transaction READ (CL-92), which only happens when the bound read was
/// recorded in the read set under its real key.
///
/// RED before the fix: the EXECUTE of the scoped SELECT reached the normal
/// router and was refused as an internal error.
#[tokio::test]
async fn a_prepared_select_in_transaction_reads_and_commit_returns_what_it_read() {
    let (_addr, _dir, mut conn) = server_with_zone().await;

    let id = conn.begin().await;
    let read = conn
        .prepared(&format!(
            "SELECT revision FROM tx.acct WHERE k = ? IN TRANSACTION '{id}'"
        ))
        .await;
    let reply = conn.execute(&read.id, &[text("a")]).await;
    assert_eq!(reply.kind(), KIND_ROWS, "the scoped SELECT returns rows");
    let rows = decode_rows(&reply.body);
    assert_eq!(rows.len(), 1, "one row for k = 'a'");
    assert_eq!(as_bigint(&rows[0][0]), 1, "the revision as read");

    let write = conn
        .prepared(&format!(
            "UPDATE tx.acct SET revision = ? WHERE k = ? IN TRANSACTION '{id}'"
        ))
        .await;
    let staged = conn.execute(&write.id, &[bigint(2), text("a")]).await;
    assert_eq!(staged.kind(), KIND_VOID, "stage the bound revision bump");

    let commit = conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;
    assert_eq!(
        commit.kind(),
        KIND_ROWS,
        "a COMMIT whose transaction read returns what it read, so the read was recorded"
    );
    let text_body = String::from_utf8_lossy(&commit.body);
    assert!(
        text_body.contains("\"revision\": 1"),
        "COMMIT reports the revision read through the bound SELECT: {text_body}"
    );
    let row = conn.row("revision", "a").await.expect("row a");
    assert_eq!(as_bigint(&row[0]), 2, "the bound write applied");
}

/// Negative half: binding must not bypass read-set validation. Another
/// transaction commits a change to the row this one read through a prepared,
/// bound SELECT, so this COMMIT must be refused and apply nothing.
#[tokio::test]
async fn a_prepared_select_in_transaction_still_makes_a_stale_commit_refuse() {
    let (addr, _dir, mut ours) = server_with_zone().await;
    let mut theirs = Conn::open(addr).await;

    let id = ours.begin().await;
    let read = ours
        .prepared(&format!(
            "SELECT revision FROM tx.acct WHERE k = ? IN TRANSACTION '{id}'"
        ))
        .await;
    let reply = ours.execute(&read.id, &[text("a")]).await;
    assert_eq!(reply.kind(), KIND_ROWS, "the scoped SELECT returns rows");
    assert_eq!(as_bigint(&decode_rows(&reply.body)[0][0]), 1);

    // A second writer runs the same CAS to completion first, also bound.
    let other = theirs.begin().await;
    let their_read = theirs
        .prepared(&format!(
            "SELECT revision FROM tx.acct WHERE k = ? IN TRANSACTION '{other}'"
        ))
        .await;
    assert_eq!(
        theirs.execute(&their_read.id, &[text("a")]).await.kind(),
        KIND_ROWS
    );
    let their_write = theirs
        .prepared(&format!(
            "UPDATE tx.acct SET revision = ? WHERE k = ? IN TRANSACTION '{other}'"
        ))
        .await;
    assert_eq!(
        theirs
            .execute(&their_write.id, &[bigint(99), text("a")])
            .await
            .kind(),
        KIND_VOID
    );
    theirs.ok(&format!("COMMIT TRANSACTION '{other}'")).await;

    let our_write = ours
        .prepared(&format!(
            "UPDATE tx.acct SET revision = ? WHERE k = ? IN TRANSACTION '{id}'"
        ))
        .await;
    assert_eq!(
        ours.execute(&our_write.id, &[bigint(2), text("a")])
            .await
            .kind(),
        KIND_VOID
    );
    let refused = ours.query(&format!("COMMIT TRANSACTION '{id}'")).await;
    let message = refused.expect_error("a COMMIT against a stale bound read");
    assert!(
        message.contains("nothing was applied"),
        "the refusal is the retryable read conflict: {message}"
    );
    let row = ours.row("revision", "a").await.expect("row a");
    assert_eq!(as_bigint(&row[0]), 99, "the other writer's 99 survives");
}

// ── 5. The transaction id itself cannot be a bind marker ────────────────────

/// `IN TRANSACTION <id>` takes a literal: the id is a quoted string or a uuid
/// (ferrosa extension; `ferrosa-cql/src/parser.rs` `parse_optional_txn_id_literal`,
/// `specs/proposed/unified-transaction-manager/architecture.md` "IN TRANSACTION
/// <id> text"). Nothing documents a bindable id, so `?` is refused, and the
/// refusal must say that a bind marker is the problem.
///
/// RED before the fix: the message was "expected a transaction id after IN
/// TRANSACTION", which does not tell a driver author that `?` is the problem.
#[tokio::test]
async fn in_transaction_with_a_bound_id_is_refused_by_name() {
    let (_addr, _dir, mut conn) = server_with_zone().await;

    for cql in [
        "UPDATE tx.acct SET note = ? WHERE k = ? IN TRANSACTION ?",
        "SELECT revision FROM tx.acct WHERE k = ? IN TRANSACTION :txn",
    ] {
        let reply = conn.prepare(cql).await;
        let message = reply.expect_error(cql);
        assert!(
            message.contains("bind marker") && message.contains("IN TRANSACTION"),
            "the refusal names the bound transaction id: {message}"
        );
    }
}

// ── 6. A BATCH whose members are IN TRANSACTION ─────────────────────────────

/// The text grammar has no `IN TRANSACTION` on a BATCH, but a driver BATCH
/// (opcode 0x0D) can carry members that each say `IN TRANSACTION <id>`. Routing
/// those members as an ordinary batch would apply them immediately, outside the
/// transaction, behind a success reply. The batch must be refused by name with
/// nothing written, and the transaction must stay usable.
#[tokio::test]
async fn a_batch_of_in_transaction_members_is_refused_and_writes_nothing() {
    let (_addr, _dir, mut conn) = server_with_zone().await;
    let id = conn.begin().await;

    let members = [
        (
            format!("INSERT INTO tx.acct (k, note) VALUES (?, ?) IN TRANSACTION '{id}'"),
            vec![text("c"), text("batched")],
        ),
        (
            format!("UPDATE tx.acct SET note = ? WHERE k = ? IN TRANSACTION '{id}'"),
            vec![text("batched"), text("a")],
        ),
    ];
    let mut body = BytesMut::new();
    body.put_u8(0); // LOGGED
    body.put_u16(members.len() as u16);
    for (cql, values) in &members {
        body.put_u8(0); // kind 0: query string
        put_long_string(&mut body, cql);
        put_values(&mut body, values);
    }
    body.put_u16(0x0001); // consistency ONE
    let reply = conn.round_trip(Opcode::Batch, &body).await;
    let message = reply.expect_error("a BATCH of IN TRANSACTION members");
    assert!(
        message.contains("IN TRANSACTION"),
        "the refusal names IN TRANSACTION: {message}"
    );

    assert!(
        conn.row("k", "c").await.is_none(),
        "the batch's INSERT was not applied"
    );
    let row = conn.row("note", "a").await.expect("row a");
    assert_eq!(
        as_text(&row[0]),
        "seed",
        "the batch's UPDATE was not applied"
    );

    // Nothing of the batch was staged either: the transaction commits clean.
    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;
    assert!(conn.row("k", "c").await.is_none(), "nothing was staged");
    let row = conn.row("note", "a").await.expect("row a");
    assert_eq!(as_text(&row[0]), "seed", "nothing was staged");
}

// ── 7. A prepared COMMIT commits ────────────────────────────────────────────

/// A driver that prepares every statement prepares COMMIT too. EXECUTE used to
/// route every plan through the normal router, which answers transaction
/// control with a bare void: the client was told it committed while the staged
/// write never applied.
#[tokio::test]
async fn a_prepared_commit_applies_the_transaction() {
    let (_addr, _dir, mut conn) = server_with_zone().await;

    // Stage through QUERY so that only the COMMIT travels as EXECUTE: this
    // test isolates how a prepared COMMIT is routed.
    let id = conn.begin().await;
    let staged = conn
        .query_values(
            &format!("UPDATE tx.acct SET note = ? WHERE k = ? IN TRANSACTION '{id}'"),
            &[text("committed"), text("a")],
        )
        .await;
    assert_eq!(staged.kind(), KIND_VOID, "stage through QUERY");
    let commit = conn.prepared(&format!("COMMIT TRANSACTION '{id}'")).await;
    let reply = conn.execute(&commit.id, &[]).await;
    assert_eq!(
        reply.opcode,
        Opcode::Result,
        "prepared COMMIT: {}",
        reply.error_text()
    );

    let row = conn.row("note", "a").await.expect("row a");
    assert_eq!(
        as_text(&row[0]),
        "committed",
        "a COMMIT that answered success must have applied the staged write"
    );
}

// ── 8. Prepared bare DML inside a compat-shim transaction stages ────────────

/// The compat shim: a bare `BEGIN TRANSACTION` binds the connection, and bare
/// DML that follows stages into it until COMMIT. QUERY honoured that; EXECUTE
/// did not. A prepared INSERT took the borrowed fast path straight to storage,
/// and a prepared UPDATE went to the normal router, so both applied at once,
/// outside the transaction the client had opened.
#[tokio::test]
async fn prepared_bare_dml_inside_begin_stages_until_commit() {
    let (_addr, _dir, mut conn) = server_with_zone().await;

    conn.begin().await;
    let insert = conn
        .prepared("INSERT INTO tx.acct (k, note) VALUES (?, ?)")
        .await;
    let staged = conn.execute(&insert.id, &[text("d"), text(HOSTILE)]).await;
    assert_eq!(staged.kind(), KIND_VOID, "stage the bound INSERT");
    let update = conn
        .prepared("UPDATE tx.acct SET note = ? WHERE k = ?")
        .await;
    let staged = conn
        .execute(&update.id, &[text("shimmed"), text("a")])
        .await;
    assert_eq!(staged.kind(), KIND_VOID, "stage the bound UPDATE");

    assert!(
        conn.row("k", "d").await.is_none(),
        "a prepared INSERT inside BEGIN must not apply before COMMIT"
    );
    let row = conn.row("note", "a").await.expect("row a");
    assert_eq!(
        as_text(&row[0]),
        "seed",
        "a prepared UPDATE inside BEGIN must not apply before COMMIT"
    );

    conn.ok("COMMIT").await;

    let row = conn.row("note", "d").await.expect("the INSERT committed");
    assert_eq!(as_text(&row[0]), HOSTILE);
    let row = conn.row("note", "a").await.expect("row a");
    assert_eq!(as_text(&row[0]), "shimmed", "the UPDATE committed");
}

// ── 9. A bound LIMIT on a scoped SELECT ─────────────────────────────────────

/// A SELECT's `LIMIT ?` is bound after its WHERE markers, by a step separate
/// from the generic substitution walk. That step looked only at a bare SELECT,
/// so a scoped SELECT kept `LIMIT ?` as a marker, which the router reads as no
/// limit at all. Three clustered rows, `LIMIT ?` bound to 2: exactly the first
/// two must come back.
#[tokio::test]
async fn a_bound_limit_on_a_scoped_select_is_honoured() {
    let (_addr, _dir, mut conn) = server_with_zone().await;
    conn.ok("CREATE TABLE tx.log (k text, seq int, v text, PRIMARY KEY (k, seq))")
        .await;
    conn.ok("INSERT INTO tx.log (k, seq, v) VALUES ('a', 1, 'v1')")
        .await;
    conn.ok("INSERT INTO tx.log (k, seq, v) VALUES ('a', 2, 'v2')")
        .await;
    conn.ok("INSERT INTO tx.log (k, seq, v) VALUES ('a', 3, 'v3')")
        .await;

    let id = conn.begin().await;
    let plan = conn
        .prepared(&format!(
            "SELECT v FROM tx.log WHERE k = ? LIMIT ? IN TRANSACTION '{id}'"
        ))
        .await;
    assert_eq!(
        plan.binds,
        vec![
            ("k".to_string(), TYPE_VARCHAR),
            ("[limit]".to_string(), TYPE_INT)
        ],
        "the scoped SELECT reports its LIMIT marker"
    );
    let reply = conn
        .execute(&plan.id, &[text("a"), 2i32.to_be_bytes().to_vec()])
        .await;
    assert_eq!(reply.kind(), KIND_ROWS, "the scoped SELECT returns rows");
    let values: Vec<String> = decode_rows(&reply.body)
        .iter()
        .map(|row| as_text(&row[0]))
        .collect();
    assert_eq!(
        values,
        vec!["v1".to_string(), "v2".to_string()],
        "LIMIT ? bound to 2 returns exactly the first two rows"
    );
    conn.ok(&format!("ROLLBACK TRANSACTION '{id}'")).await;
}

// ── t_caa4846c: a whole-value write inside a transaction keeps its own order ─
//
// A statement's write carries more than one timestamp. A whole-value collection
// write is a collection tombstone one microsecond before its elements
// (`router.rs`, the `timestamp.saturating_sub(1)` sentinel), so the new
// elements outlive the old ones. Two statements on one row in one transaction
// are ordered by their own timestamps too. The Accord applier re-stamped every
// cell of a committed write to the one agreed timestamp, so the tombstone tied
// with the elements it was written to sit under, and a tie goes to the
// tombstone: the COMMIT answered success and the collection read back empty.
// Every assertion below reads back exactly the elements written, over a seeded
// old value, so a stale element surviving is as red as a new one lost.

/// A `list<text>` cell's elements, in list order.
fn decode_text_list(cell: &[u8]) -> Vec<String> {
    let mut cur = cell;
    let n = cur.get_i32() as usize;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let len = cur.get_i32() as usize;
        out.push(String::from_utf8_lossy(&cur[..len]).to_string());
        cur.advance(len);
    }
    out
}

/// A `map<text, text>` cell's entries, sorted by key.
fn decode_text_map(cell: &[u8]) -> Vec<(String, String)> {
    let mut cur = cell;
    let n = cur.get_i32() as usize;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let klen = cur.get_i32() as usize;
        let k = String::from_utf8_lossy(&cur[..klen]).to_string();
        cur.advance(klen);
        let vlen = cur.get_i32() as usize;
        let v = String::from_utf8_lossy(&cur[..vlen]).to_string();
        cur.advance(vlen);
        out.push((k, v));
    }
    out.sort();
    out
}

/// A UDT cell's text fields in declaration order; `None` for a null field. A
/// value may stop early: trailing fields it omits are null.
fn decode_text_udt(cell: &[u8], fields: usize) -> Vec<Option<String>> {
    let mut cur = cell;
    let mut out = Vec::with_capacity(fields);
    for _ in 0..fields {
        if cur.is_empty() {
            out.push(None);
            continue;
        }
        let len = cur.get_i32();
        if len < 0 {
            out.push(None);
            continue;
        }
        let len = len as usize;
        out.push(Some(String::from_utf8_lossy(&cur[..len]).to_string()));
        cur.advance(len);
    }
    out
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

/// Every row `cql` returns, read outside any transaction.
async fn select(conn: &mut Conn, cql: &str) -> Vec<Vec<Option<Vec<u8>>>> {
    let reply = conn.ok(cql).await;
    assert_eq!(reply.kind(), KIND_ROWS, "{cql} returns rows");
    decode_rows(&reply.body)
}

/// Row `k` with `tags = {'old1', 'old2'}` and `attrs = {'ok': 'ov'}`, written
/// outside any transaction, so an overwrite has something to replace.
async fn seed_collections(conn: &mut Conn, k: &str) {
    conn.ok(&format!(
        "INSERT INTO tx.acct (k, tags, attrs) VALUES ('{k}', {{'old1', 'old2'}}, {{'ok': 'ov'}})"
    ))
    .await;
}

/// RED before the fix, in all three forms: the COMMIT answered success and the
/// overwritten set read back NULL, the elements shadowed by their own
/// tombstone.
#[tokio::test]
async fn a_whole_value_set_and_map_written_in_a_transaction_read_back_exactly() {
    let (_addr, _dir, mut conn) = server_with_zone().await;
    conn.ok("ALTER TABLE tx.acct ADD attrs map<text, text>")
        .await;

    // Bound, IN TRANSACTION.
    seed_collections(&mut conn, "b").await;
    let id = conn.begin().await;
    let plan = conn
        .prepared(&format!(
            "UPDATE tx.acct SET tags = ? WHERE k = ? IN TRANSACTION '{id}'"
        ))
        .await;
    let staged = conn
        .execute(&plan.id, &[text_set(&["owner", "admin"]), text("b")])
        .await;
    assert_eq!(staged.kind(), KIND_VOID, "stage the bound overwrite");
    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;
    let row = conn.row("tags, attrs", "b").await.expect("row b");
    assert_eq!(
        decode_text_set(row[0].as_deref().expect("the bound set survives COMMIT")),
        strings(&["admin", "owner"]),
        "the bound set replaces the seeded one, exactly"
    );
    assert_eq!(
        decode_text_map(row[1].as_deref().expect("the untouched map survives")),
        pairs(&[("ok", "ov")])
    );

    // Literal set and map, IN TRANSACTION.
    seed_collections(&mut conn, "e").await;
    let id = conn.begin().await;
    conn.ok(&format!(
        "UPDATE tx.acct SET tags = {{'lit'}}, attrs = {{'k1': 'v1', 'k2': 'v2'}} \
         WHERE k = 'e' IN TRANSACTION '{id}'"
    ))
    .await;
    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;
    let row = conn.row("tags, attrs", "e").await.expect("row e");
    assert_eq!(
        decode_text_set(row[0].as_deref().expect("the literal set survives COMMIT")),
        strings(&["lit"])
    );
    assert_eq!(
        decode_text_map(row[1].as_deref().expect("the literal map survives COMMIT")),
        pairs(&[("k1", "v1"), ("k2", "v2")])
    );

    // An INSERT IN TRANSACTION overwrites both too.
    seed_collections(&mut conn, "i").await;
    let id = conn.begin().await;
    conn.ok(&format!(
        "INSERT INTO tx.acct (k, tags, attrs) VALUES ('i', {{'ins'}}, {{'ik': 'iv'}}) \
         IN TRANSACTION '{id}'"
    ))
    .await;
    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;
    let row = conn.row("tags, attrs", "i").await.expect("row i");
    assert_eq!(
        decode_text_set(row[0].as_deref().expect("the inserted set survives COMMIT")),
        strings(&["ins"])
    );
    assert_eq!(
        decode_text_map(row[1].as_deref().expect("the inserted map survives COMMIT")),
        pairs(&[("ik", "iv")])
    );

    // Block form.
    seed_collections(&mut conn, "g").await;
    conn.ok("BEGIN TRANSACTION; \
         UPDATE tx.acct SET tags = {'blk'}, attrs = {'bk': 'bv'} WHERE k = 'g'; \
         COMMIT TRANSACTION;")
        .await;
    let row = conn.row("tags, attrs", "g").await.expect("row g");
    assert_eq!(
        decode_text_set(
            row[0]
                .as_deref()
                .expect("the block-form set survives COMMIT")
        ),
        strings(&["blk"])
    );
    assert_eq!(
        decode_text_map(
            row[1]
                .as_deref()
                .expect("the block-form map survives COMMIT")
        ),
        pairs(&[("bk", "bv")])
    );
}

/// A whole-value list overwrite is the same tombstone-under-elements shape.
#[tokio::test]
async fn a_whole_value_list_written_in_a_transaction_reads_back_exactly() {
    let (_addr, _dir, mut conn) = server_with_zone().await;
    conn.ok("ALTER TABLE tx.acct ADD steps list<text>").await;
    conn.ok("INSERT INTO tx.acct (k, steps) VALUES ('l', ['x', 'y', 'z'])")
        .await;

    let id = conn.begin().await;
    conn.ok(&format!(
        "UPDATE tx.acct SET steps = ['a', 'b'] WHERE k = 'l' IN TRANSACTION '{id}'"
    ))
    .await;
    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;

    let row = conn.row("steps", "l").await.expect("row l");
    assert_eq!(
        decode_text_list(row[0].as_deref().expect("the list survives COMMIT")),
        strings(&["a", "b"]),
        "the list replaces the seeded one, exactly and in order"
    );
}

/// A whole-value write of a non-frozen UDT replaces every field: one the new
/// value leaves out reads back null, not the seeded value.
#[tokio::test]
async fn a_whole_value_udt_written_in_a_transaction_reads_back_exactly() {
    let (_addr, _dir, mut conn) = server_with_zone().await;
    conn.ok("CREATE TYPE tx.addr (street text, city text)")
        .await;
    conn.ok("ALTER TABLE tx.acct ADD home addr").await;
    conn.ok("INSERT INTO tx.acct (k, home) VALUES ('u', {street: 's0', city: 'c0'})")
        .await;

    let id = conn.begin().await;
    conn.ok(&format!(
        "UPDATE tx.acct SET home = {{street: 's1'}} WHERE k = 'u' IN TRANSACTION '{id}'"
    ))
    .await;
    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;

    let row = conn.row("home", "u").await.expect("row u");
    assert_eq!(
        decode_text_udt(row[0].as_deref().expect("the UDT survives COMMIT"), 2),
        vec![Some("s1".to_string()), None],
        "the UDT replaces the seeded one: street written, city cleared"
    );
}

/// Two statements on one row are ordered as the client sent them. A DELETE
/// then an INSERT leaves the inserted row; an INSERT then a DELETE leaves none.
#[tokio::test]
async fn delete_then_insert_of_one_row_in_a_transaction_keeps_the_insert() {
    let (_addr, _dir, mut conn) = server_with_zone().await;

    let id = conn.begin().await;
    conn.ok(&format!(
        "DELETE FROM tx.acct WHERE k = 'a' IN TRANSACTION '{id}'"
    ))
    .await;
    conn.ok(&format!(
        "INSERT INTO tx.acct (k, revision, note) VALUES ('a', 2, 'reborn') IN TRANSACTION '{id}'"
    ))
    .await;
    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;
    let row = conn
        .row("revision, note", "a")
        .await
        .expect("the INSERT after the DELETE leaves the row");
    assert_eq!(as_bigint(&row[0]), 2);
    assert_eq!(as_text(&row[1]), "reborn");

    // The reverse order, in block form: the row ends deleted.
    conn.ok("INSERT INTO tx.acct (k, revision, note) VALUES ('r', 1, 'seed')")
        .await;
    conn.ok("BEGIN TRANSACTION; \
         INSERT INTO tx.acct (k, revision, note) VALUES ('r', 2, 'doomed'); \
         DELETE FROM tx.acct WHERE k = 'r'; \
         COMMIT TRANSACTION;")
        .await;
    assert!(
        conn.row("revision, note", "r").await.is_none(),
        "a DELETE after the INSERT leaves no row"
    );
}

/// The `(c, v)` rows of partition `p` in `tx.events`, in clustering order.
async fn events(conn: &mut Conn, p: &str) -> Vec<(i32, String)> {
    select(conn, &format!("SELECT c, v FROM tx.events WHERE p = '{p}'"))
        .await
        .iter()
        .map(|r| {
            let c = i32::from_be_bytes(r[0].as_deref().expect("c").try_into().expect("int"));
            (c, as_text(&r[1]))
        })
        .collect()
}

/// A partition DELETE followed by a write into that partition: the rows the
/// DELETE covered are gone and the write after it lands.
#[tokio::test]
async fn a_partition_delete_then_a_write_in_a_transaction_keeps_the_write() {
    let (_addr, _dir, mut conn) = server_with_zone().await;
    conn.ok("CREATE TABLE tx.events (p text, c int, v text, PRIMARY KEY (p, c))")
        .await;
    for c in [1, 2] {
        conn.ok(&format!(
            "INSERT INTO tx.events (p, c, v) VALUES ('p1', {c}, 'old')"
        ))
        .await;
    }

    let id = conn.begin().await;
    conn.ok(&format!(
        "DELETE FROM tx.events WHERE p = 'p1' IN TRANSACTION '{id}'"
    ))
    .await;
    conn.ok(&format!(
        "INSERT INTO tx.events (p, c, v) VALUES ('p1', 3, 'new') IN TRANSACTION '{id}'"
    ))
    .await;
    conn.ok(&format!("COMMIT TRANSACTION '{id}'")).await;
    assert_eq!(
        events(&mut conn, "p1").await,
        vec![(3, "new".to_string())],
        "the partition DELETE removed c=1 and c=2, and the write after it landed"
    );

    // The reverse order: the write, then the partition DELETE, leaves nothing.
    conn.ok("BEGIN TRANSACTION; \
         INSERT INTO tx.events (p, c, v) VALUES ('p1', 4, 'doomed'); \
         DELETE FROM tx.events WHERE p = 'p1'; \
         COMMIT TRANSACTION;")
        .await;
    assert_eq!(
        events(&mut conn, "p1").await,
        Vec::<(i32, String)>::new(),
        "a partition DELETE after the write leaves the partition empty"
    );
}

/// A DELETE that restricts a clustering column by a range or by IN removed the
/// WHOLE partition: the clustering restriction was read only for `=`, so a
/// range left no clustering values and the delete became a partition delete.
/// Row c=3, outside `c >= 1 AND c <= 2`, was lost. An UPDATE read its
/// clustering key the same way. Transaction ranges, IN and range updates must still refuse.
/// A standalone range must only touch the specified rows.
#[tokio::test]
async fn range_delete_is_bounded_and_unsupported_mutations_preserve_rows() {
    let (addr, _dir, mut conn) = server_with_zone().await;
    conn.ok("CREATE TABLE tx.events (p text, c int, v text, PRIMARY KEY (p, c))")
        .await;
    for c in [1, 2, 3] {
        conn.ok(&format!(
            "INSERT INTO tx.events (p, c, v) VALUES ('p2', {c}, 'old')"
        ))
        .await;
    }
    let all_old = vec![
        (1, "old".to_string()),
        (2, "old".to_string()),
        (3, "old".to_string()),
    ];

    let id = conn.begin().await;
    let reply = conn
        .query(&format!(
            "DELETE FROM tx.events WHERE p = 'p2' AND c >= 1 AND c <= 2 IN TRANSACTION '{id}'"
        ))
        .await;
    let error = reply.expect_error("a range DELETE IN TRANSACTION");
    assert!(
        error.contains("clustering column 'c'"),
        "the refusal names the restricted clustering column: {error}"
    );
    conn.query(&format!("ROLLBACK TRANSACTION '{id}'")).await;

    for cql in [
        "DELETE FROM tx.events WHERE p = 'p2' AND c IN (1, 2)",
        "UPDATE tx.events SET v = 'wide' WHERE p = 'p2' AND c >= 1",
        "UPDATE tx.events SET v = 'wide' WHERE p = 'p2' AND c IN (1, 2)",
    ] {
        let error = conn.query(cql).await.expect_error(cql);
        assert!(
            error.contains("clustering column 'c'"),
            "{cql}: the refusal names the restricted clustering column: {error}"
        );
    }

    let mut reader = Conn::open(addr).await;
    assert_eq!(
        events(&mut reader, "p2").await,
        all_old,
        "no refused DELETE removed any row"
    );
    conn.ok("DELETE FROM tx.events WHERE p = 'p2' AND c >= 1 AND c <= 2")
        .await;
    assert_eq!(
        events(&mut reader, "p2").await,
        vec![(3, "old".to_string())]
    );
    conn.ok("DELETE FROM tx.events WHERE p = 'p2' AND c > 2")
        .await;
    assert!(events(&mut reader, "p2").await.is_empty());
}

/// The `(a, b, v)` rows of partition `p` in `tx.pairs`, in clustering order.
async fn pairs_rows(conn: &mut Conn, p: &str) -> Vec<(i32, i32, String)> {
    let int = |cell: &Option<Vec<u8>>| {
        i32::from_be_bytes(cell.as_deref().expect("int").try_into().expect("4 bytes"))
    };
    select(
        conn,
        &format!("SELECT a, b, v FROM tx.pairs WHERE p = '{p}'"),
    )
    .await
    .iter()
    .map(|r| (int(&r[0]), int(&r[1]), as_text(&r[2])))
    .collect()
}

/// A DELETE that fixes only a PREFIX of a compound clustering key (`a = 1` on
/// `(a, b)`) names several rows. It was not refused: its one clustering value
/// was encoded as a whole key, which matches no stored row, so the statement
/// answered success and deleted nothing. It is refused by name, in a
/// transaction and outside one, until storage can write a range tombstone, and
/// every row survives unchanged. An UPDATE on a prefix names no single row and
/// is refused the same way.
#[tokio::test]
async fn a_clustering_prefix_delete_is_refused_and_removes_nothing() {
    let (addr, _dir, mut conn) = server_with_zone().await;
    conn.ok("CREATE TABLE tx.pairs (p text, a int, b int, v text, PRIMARY KEY (p, a, b))")
        .await;
    for (a, b) in [(1, 1), (1, 2), (2, 1)] {
        conn.ok(&format!(
            "INSERT INTO tx.pairs (p, a, b, v) VALUES ('p3', {a}, {b}, 'old')"
        ))
        .await;
    }
    let all_old = vec![
        (1, 1, "old".to_string()),
        (1, 2, "old".to_string()),
        (2, 1, "old".to_string()),
    ];

    let id = conn.begin().await;
    let error = conn
        .query(&format!(
            "DELETE FROM tx.pairs WHERE p = 'p3' AND a = 1 IN TRANSACTION '{id}'"
        ))
        .await
        .expect_error("a prefix DELETE IN TRANSACTION");
    assert!(
        error.contains("clustering column 'b'"),
        "the refusal names the unrestricted clustering column: {error}"
    );
    conn.query(&format!("ROLLBACK TRANSACTION '{id}'")).await;

    for cql in [
        "DELETE FROM tx.pairs WHERE p = 'p3' AND a = 1",
        "DELETE v FROM tx.pairs WHERE p = 'p3' AND a = 1",
        "DELETE FROM tx.pairs WHERE p = 'p3' AND a IN (1, 2)",
        "UPDATE tx.pairs SET v = 'wide' WHERE p = 'p3' AND a = 1",
    ] {
        let error = conn.query(cql).await.expect_error(cql);
        assert!(
            error.contains("clustering column 'b'") || error.contains("clustering column 'a'"),
            "{cql}: the refusal names a clustering column: {error}"
        );
    }

    let mut reader = Conn::open(addr).await;
    assert_eq!(
        pairs_rows(&mut reader, "p3").await,
        all_old,
        "no refused statement changed any row"
    );

    // Control: a DELETE naming the full key still removes exactly that row.
    conn.ok("DELETE FROM tx.pairs WHERE p = 'p3' AND a = 1 AND b = 2")
        .await;
    assert_eq!(
        pairs_rows(&mut reader, "p3").await,
        vec![(1, 1, "old".to_string()), (2, 1, "old".to_string())],
        "a full-key DELETE removes only its row"
    );
    conn.ok("DELETE FROM tx.pairs WHERE p = 'p3' AND a = 1 AND b >= 1")
        .await;
    assert_eq!(
        pairs_rows(&mut reader, "p3").await,
        vec![(2, 1, "old".to_string())]
    );
}

/// A transaction's writes take the timestamp the transaction commits at, so a
/// client `USING TIMESTAMP` cannot be honoured inside one. Re-stamping it
/// silently would answer success for a write that does not carry the timestamp
/// the client asked for. It is refused by name, and nothing is written.
#[tokio::test]
async fn using_timestamp_inside_a_transaction_is_refused_and_writes_nothing() {
    let (addr, _dir, mut conn) = server_with_zone().await;

    let id = conn.begin().await;
    let reply = conn
        .query(&format!(
            "UPDATE tx.acct USING TIMESTAMP 1000 SET note = 'stamped' WHERE k = 'a' \
             IN TRANSACTION '{id}'"
        ))
        .await;
    let error = reply.expect_error("USING TIMESTAMP IN TRANSACTION");
    assert!(
        error.contains("USING TIMESTAMP") && error.contains("transaction"),
        "the refusal names USING TIMESTAMP and the transaction: {error}"
    );
    let commit = conn.query(&format!("COMMIT TRANSACTION '{id}'")).await;
    commit.expect_error("a COMMIT after a refused statement");

    let reply = conn
        .query(
            "BEGIN TRANSACTION; \
             INSERT INTO tx.acct (k, note) VALUES ('t', 'stamped') USING TIMESTAMP 1000; \
             COMMIT TRANSACTION;",
        )
        .await;
    let error = reply.expect_error("USING TIMESTAMP in a BEGIN block");
    assert!(
        error.contains("USING TIMESTAMP"),
        "the block-form refusal names USING TIMESTAMP: {error}"
    );

    // Read on a fresh connection: the block's BEGIN may still bind this one.
    let mut reader = Conn::open(addr).await;
    let row = reader.row("note", "a").await.expect("row a");
    assert_eq!(as_text(&row[0]), "seed", "the refused UPDATE wrote nothing");
    assert!(
        reader.row("note", "t").await.is_none(),
        "the refused INSERT wrote nothing"
    );
}

#[tokio::test]
async fn scalar_range_delete_keeps_boundaries_and_suppresses_late_writes() {
    let (addr, _dir, mut conn) = server_with_zone().await;
    conn.ok("CREATE TABLE tx.events (p text, c int, v text, PRIMARY KEY (p, c))")
        .await;
    for c in [-2, -1, 0, 1, 2] {
        conn.ok(&format!(
            "INSERT INTO tx.events (p,c,v) VALUES ('range',{c},'old') USING TIMESTAMP 100"
        ))
        .await;
    }
    conn.ok("DELETE FROM tx.events USING TIMESTAMP 200 WHERE p='range' AND c > -2 AND c <= 1")
        .await;
    let mut reader = Conn::open(addr).await;
    let edges = vec![(-2, "old".to_string()), (2, "old".to_string())];
    assert_eq!(events(&mut reader, "range").await, edges);
    conn.ok("INSERT INTO tx.events (p,c,v) VALUES ('range',0,'late') USING TIMESTAMP 150")
        .await;
    assert_eq!(events(&mut reader, "range").await, edges);
    conn.ok("INSERT INTO tx.events (p,c,v) VALUES ('range',0,'new') USING TIMESTAMP 201")
        .await;
    assert_eq!(
        events(&mut reader, "range").await,
        vec![
            (-2, "old".to_string()),
            (0, "new".to_string()),
            (2, "old".to_string())
        ]
    );
    for invalid in [
        "DELETE FROM tx.events WHERE p='range' AND c>1 AND c>0",
        "DELETE FROM tx.events WHERE p='range' AND c>1 AND v='old'",
        "DELETE FROM tx.events WHERE p='range' AND c>1 IF EXISTS",
        "DELETE v FROM tx.events WHERE p='range' AND c>1",
    ] {
        conn.query(invalid).await.expect_error(invalid);
    }
}

/// The original UPDATE was rejected at the dot. Check the entire stored value.
#[tokio::test]
async fn native_udt_field_update_preserves_siblings() {
    let (_, _dir, mut conn) = server_with_zone().await;
    conn.ok("CREATE TYPE tx.address (street text, zip int, tags frozen<set<text>>)")
        .await;
    conn.ok("CREATE TABLE tx.places (k int PRIMARY KEY, nad address, ad frozen<address>)")
        .await;
    conn.ok(
        "INSERT INTO tx.places (k,nad) VALUES (1,{street:'Side',zip:54321,tags:{'work','po'}})",
    )
    .await;
    conn.ok("UPDATE tx.places SET nad.zip = 99999 WHERE k = 1")
        .await;
    let reply = conn.ok("SELECT nad FROM tx.places WHERE k = 1").await;
    let mut expected = BytesMut::new();
    for field in [
        text("Side"),
        99999i32.to_be_bytes().to_vec(),
        text_set(&["po", "work"]),
    ] {
        expected.put_i32(field.len() as i32);
        expected.extend_from_slice(&field);
    }
    assert_eq!(
        decode_rows(&reply.body),
        vec![vec![Some(expected.to_vec())]]
    );
}

#[tokio::test]
async fn native_udt_prepared_field_uses_field_type_and_preserves_newer_siblings() {
    let (_, _dir, mut conn) = server_with_zone().await;
    conn.ok("CREATE TYPE tx.contact (name text, age int)").await;
    conn.ok("CREATE TABLE tx.users (id int PRIMARY KEY, c contact, f frozen<contact>)")
        .await;
    let stmt = conn
        .prepared("UPDATE tx.users USING TIMESTAMP 20 SET c.age=? WHERE id=?")
        .await;
    assert_eq!(
        stmt.binds.iter().map(|(_, id)| *id).collect::<Vec<_>>(),
        [9, 9]
    );
    let reply = conn
        .execute(
            &stmt.id,
            &[41i32.to_be_bytes().to_vec(), 1i32.to_be_bytes().to_vec()],
        )
        .await;
    assert_eq!(reply.opcode, Opcode::Result, "{}", reply.error_text());
    conn.ok("UPDATE tx.users USING TIMESTAMP 10 SET c.name='Jo', c.age=1 WHERE id=1")
        .await;
    let reply = conn.ok("SELECT c FROM tx.users WHERE id=1").await;
    assert_eq!(
        decode_rows(&reply.body),
        vec![vec![Some(b"\0\0\0\x02Jo\0\0\0\x04\0\0\0\x29".to_vec())]]
    );
    conn.ok("UPDATE tx.users USING TIMESTAMP 30 SET c.age=null WHERE id=1")
        .await;
    let reply = conn.ok("SELECT c FROM tx.users WHERE id=1").await;
    assert_eq!(
        decode_rows(&reply.body),
        vec![vec![Some(b"\0\0\0\x02Jo\xff\xff\xff\xff".to_vec())]]
    );
}

#[tokio::test]
async fn native_udt_invalid_targets_do_not_change_any_field() {
    let (_, _dir, mut conn) = server_with_zone().await;
    conn.ok("CREATE TYPE tx.details (a int, b int)").await;
    conn.ok("CREATE TABLE tx.invalids (k int PRIMARY KEY, c details, f frozen<details>, s int)")
        .await;
    conn.ok("INSERT INTO tx.invalids (k,c,s) VALUES (1,{a:1,b:2},7)")
        .await;
    for set in [
        "c.a=3,c.a=4",
        "c.a=3,c={a:4,b:5}",
        "c.b=9,c.x=4",
        "f.a=3",
        "s.a=3",
        "c.b='oops'",
        "c['a']=4",
    ] {
        let sql = format!("UPDATE tx.invalids SET {set} WHERE k=1");
        conn.query(&sql).await.expect_error(&sql);
    }
    let reply = conn.ok("SELECT c FROM tx.invalids WHERE k=1").await;
    assert_eq!(
        decode_rows(&reply.body),
        vec![vec![Some(
            b"\0\0\0\x04\0\0\0\x01\0\0\0\x04\0\0\0\x02".to_vec()
        )]]
    );
}
