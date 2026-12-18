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

//! Deleting one element of a collection, over the wire (t_9f4fed77).
//!
//! `DELETE m['x'] FROM t WHERE ...` must remove that one entry and keep the
//! rest. It used to tombstone the whole column, so the statement succeeded and
//! every other entry was lost. Each test drives a CQL client against an
//! in-process server and asserts the collection's remaining entries, before
//! and after the element tombstone goes through an SSTable flush.

// `ferrosa_cql::test_util` exists only with the `test-util` feature.
#![cfg(feature = "test-util")]

use std::sync::Arc;

use ferrosa_cql::client::CqlClient;
use ferrosa_cql::router::SharedState;
use ferrosa_cql::server::{CqlServer, ServerConfig};

/// One in-process node with a large memtable threshold, so data stays in the
/// memtable until a test flushes it on purpose.
struct Node {
    state: Arc<SharedState>,
    client: CqlClient,
    _dir: tempfile::TempDir,
}

impl Node {
    async fn start() -> Self {
        let dir = tempfile::TempDir::new().unwrap();
        let state = ferrosa_cql::test_util::standalone_for_test_with_flush_threshold(
            dir.path(),
            64 * 1024 * 1024,
        );
        let config = ServerConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            max_connections: 4,
            auth_disabled: true,
            ..ServerConfig::default()
        };
        let addr = CqlServer::new(config, Arc::clone(&state))
            .start_background()
            .await
            .unwrap();
        let mut client = CqlClient::connect(addr).await.unwrap();
        for ddl in [
            "CREATE KEYSPACE r WITH replication = \
             {'class': 'SimpleStrategy', 'replication_factor': 1}",
            "CREATE TABLE r.t (k int PRIMARY KEY, m map<text, int>, s set<text>, \
             l list<int>, fm frozen<map<text, int>>)",
        ] {
            client
                .query(ddl)
                .await
                .unwrap_or_else(|e| panic!("{ddl}: {e}"));
        }
        Self {
            state,
            client,
            _dir: dir,
        }
    }

    async fn ok(&mut self, cql: &str) {
        self.client
            .query(cql)
            .await
            .unwrap_or_else(|e| panic!("`{cql}` failed: {e}"));
    }

    /// Flush every memtable to an SSTable, so the next read merges from disk.
    fn flush(&self) {
        self.state.core.engine.flush_all().expect("flush");
    }

    /// The raw bytes of `column` for row `k`, `None` when it is null.
    async fn column(&mut self, column: &str, k: i32) -> Option<Vec<u8>> {
        let cql = format!("SELECT {column} FROM r.t WHERE k = {k}");
        let result = self
            .client
            .query(&cql)
            .await
            .unwrap_or_else(|e| panic!("`{cql}` failed: {e}"));
        assert_eq!(result.rows.len(), 1, "`{cql}` returns the row");
        result.rows[0].columns[0].clone()
    }

    async fn map(&mut self, column: &str, k: i32) -> Vec<(String, i32)> {
        self.column(column, k)
            .await
            .map(|bytes| decode_text_int_map(&bytes))
            .unwrap_or_default()
    }

    async fn texts(&mut self, column: &str, k: i32) -> Vec<String> {
        self.column(column, k)
            .await
            .map(|bytes| decode_elements(&bytes, |b| String::from_utf8(b.to_vec()).unwrap()))
            .unwrap_or_default()
    }

    async fn ints(&mut self, column: &str, k: i32) -> Vec<i32> {
        self.column(column, k)
            .await
            .map(|bytes| decode_elements(&bytes, int))
            .unwrap_or_default()
    }

    async fn error_of(&mut self, cql: &str) -> String {
        match self.client.query(cql).await {
            Err(e) => e.to_string(),
            Ok(result) => panic!("`{cql}` must fail, got {:?}", result.rows),
        }
    }
}

fn int(b: &[u8]) -> i32 {
    i32::from_be_bytes(b.try_into().expect("a 4-byte int"))
}

/// Read one `[i32 length][bytes]` item at `*pos`.
fn item<'a>(bytes: &'a [u8], pos: &mut usize) -> &'a [u8] {
    let len = int(&bytes[*pos..*pos + 4]) as usize;
    *pos += 4;
    let out = &bytes[*pos..*pos + len];
    *pos += len;
    out
}

/// Decode a protocol v4+ list or set: `[i32 n]` then `n` items.
fn decode_elements<T>(bytes: &[u8], decode: impl Fn(&[u8]) -> T) -> Vec<T> {
    let mut pos = 4;
    (0..int(&bytes[0..4]))
        .map(|_| decode(item(bytes, &mut pos)))
        .collect()
}

/// Decode a protocol v4+ `map<text, int>`: `[i32 n]` then `n` key/value items.
fn decode_text_int_map(bytes: &[u8]) -> Vec<(String, i32)> {
    let mut pos = 4;
    (0..int(&bytes[0..4]))
        .map(|_| {
            let key = String::from_utf8(item(bytes, &mut pos).to_vec()).unwrap();
            (key, int(item(bytes, &mut pos)))
        })
        .collect()
}

fn entries(pairs: &[(&str, i32)]) -> Vec<(String, i32)> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

/// The task's repro: write a map, add an entry, delete one entry.
async fn seed_map(node: &mut Node) {
    node.ok("INSERT INTO r.t (k, m) VALUES (1, {'x': 1, 'y': 2})")
        .await;
    node.ok("UPDATE r.t SET m['z'] = 26 WHERE k = 1").await;
    assert_eq!(
        node.map("m", 1).await,
        entries(&[("x", 1), ("y", 2), ("z", 26)])
    );
}

#[tokio::test]
async fn delete_of_one_map_element_keeps_the_other_entries() {
    let mut node = Node::start().await;
    seed_map(&mut node).await;
    node.ok("DELETE m['x'] FROM r.t WHERE k = 1").await;
    assert_eq!(node.map("m", 1).await, entries(&[("y", 2), ("z", 26)]));
}

/// The element tombstone survives an SSTable round trip, both when it shadows
/// entries already on disk and when it is flushed together with them.
#[tokio::test]
async fn a_map_element_tombstone_survives_a_flush() {
    let mut node = Node::start().await;
    seed_map(&mut node).await;
    node.flush();
    node.ok("DELETE m['x'] FROM r.t WHERE k = 1").await;
    assert_eq!(node.map("m", 1).await, entries(&[("y", 2), ("z", 26)]));
    node.flush();
    assert_eq!(node.map("m", 1).await, entries(&[("y", 2), ("z", 26)]));

    node.ok("INSERT INTO r.t (k, m) VALUES (2, {'a': 1, 'b': 2})")
        .await;
    node.ok("DELETE m['a'] FROM r.t WHERE k = 2").await;
    node.flush();
    assert_eq!(node.map("m", 2).await, entries(&[("b", 2)]));
}

#[tokio::test]
async fn prepared_delete_of_a_map_element_binds_the_key() {
    let mut node = Node::start().await;
    seed_map(&mut node).await;
    let stmt = node
        .client
        .prepare("DELETE m[?] FROM r.t WHERE k = ?")
        .await
        .expect("prepare DELETE m[?]");
    node.client
        .execute(
            &stmt,
            &[Some(b"y".to_vec()), Some(1i32.to_be_bytes().to_vec())],
            0x0001,
        )
        .await
        .expect("execute DELETE m[?]");
    assert_eq!(node.map("m", 1).await, entries(&[("x", 1), ("z", 26)]));
}

#[tokio::test]
async fn batched_delete_of_a_map_element_keeps_the_other_entries() {
    let mut node = Node::start().await;
    seed_map(&mut node).await;
    node.ok("BEGIN BATCH DELETE m['z'] FROM r.t WHERE k = 1; APPLY BATCH")
        .await;
    assert_eq!(node.map("m", 1).await, entries(&[("x", 1), ("y", 2)]));
}

/// The rest of the class: map-key and set-element removal by UPDATE.
#[tokio::test]
async fn update_removal_of_map_keys_and_set_elements_keeps_the_rest() {
    let mut node = Node::start().await;
    seed_map(&mut node).await;
    node.ok("UPDATE r.t SET m = m - {'x'} WHERE k = 1").await;
    assert_eq!(node.map("m", 1).await, entries(&[("y", 2), ("z", 26)]));

    node.ok("UPDATE r.t SET s = {'a', 'b', 'c'} WHERE k = 1")
        .await;
    node.ok("UPDATE r.t SET s = s - {'b'} WHERE k = 1").await;
    assert_eq!(node.texts("s", 1).await, vec!["a", "c"]);
    node.flush();
    assert_eq!(node.map("m", 1).await, entries(&[("y", 2), ("z", 26)]));
    assert_eq!(node.texts("s", 1).await, vec!["a", "c"]);
}

/// A list element delete by index needs the list's current element paths, a
/// read this path does not do. It is refused by name and changes nothing,
/// instead of nulling the whole list.
#[tokio::test]
async fn list_element_delete_by_index_is_refused_and_keeps_the_list() {
    let mut node = Node::start().await;
    node.ok("INSERT INTO r.t (k, l) VALUES (1, [10, 20, 30])")
        .await;
    let error = node.error_of("DELETE l[1] FROM r.t WHERE k = 1").await;
    assert!(error.contains("list"), "{error}");
    assert_eq!(node.ints("l", 1).await, vec![10, 20, 30]);
}

/// A UDT field delete (`DELETE a.street`) is not supported: it is refused at
/// parse time and the value is untouched.
#[tokio::test]
async fn udt_field_delete_is_refused_and_keeps_the_value() {
    let mut node = Node::start().await;
    node.ok("CREATE TYPE r.addr (street text, city text)").await;
    node.ok("CREATE TABLE r.u (k int PRIMARY KEY, a frozen<addr>)")
        .await;
    node.ok("INSERT INTO r.u (k, a) VALUES (1, {street: 'main', city: 'x'})")
        .await;
    let error = node.error_of("DELETE a.street FROM r.u WHERE k = 1").await;
    assert!(!error.is_empty());
    let rows = node
        .client
        .query("SELECT a FROM r.u WHERE k = 1")
        .await
        .unwrap()
        .rows;
    assert!(rows[0].columns[0].is_some(), "the UDT value is untouched");
}

/// Negative controls: a frozen map is one value, so an element delete is
/// refused; a whole-column delete still removes the whole map.
#[tokio::test]
async fn frozen_element_delete_is_refused_and_whole_column_delete_still_works() {
    let mut node = Node::start().await;
    node.ok("INSERT INTO r.t (k, m, fm) VALUES (1, {'x': 1, 'y': 2}, {'x': 1})")
        .await;
    let error = node.error_of("DELETE fm['x'] FROM r.t WHERE k = 1").await;
    assert!(error.contains("frozen"), "{error}");
    assert_eq!(node.map("fm", 1).await, entries(&[("x", 1)]));
    node.ok("DELETE m FROM r.t WHERE k = 1").await;
    assert_eq!(node.column("m", 1).await, None);
}

#[tokio::test]
async fn native_udt_cells_reconcile_through_sstable_flush() {
    let mut n = Node::start().await;
    n.ok("CREATE TYPE r.contact (first text, last text)").await;
    n.ok("CREATE TABLE r.people (id int PRIMARY KEY, c contact)")
        .await;
    n.ok("INSERT INTO r.people (id,c) VALUES (1,{first:'Ada',last:'Byron'}) USING TIMESTAMP 10")
        .await;
    n.flush();
    n.ok("UPDATE r.people USING TIMESTAMP 30 SET c.last='Lovelace' WHERE id=1")
        .await;
    n.flush();
    n.ok("UPDATE r.people USING TIMESTAMP 20 SET c.last='stale' WHERE id=1")
        .await;
    let row = n
        .client
        .query("SELECT c FROM r.people WHERE id=1")
        .await
        .unwrap();
    assert_eq!(
        row.rows[0].columns[0].as_deref(),
        Some(&b"\0\0\0\x03Ada\0\0\0\x08Lovelace"[..])
    );
    n.ok("UPDATE r.people USING TIMESTAMP 40 SET c={first:'Ann'} WHERE id=1")
        .await;
    n.flush();
    let row = n
        .client
        .query("SELECT c FROM r.people WHERE id=1")
        .await
        .unwrap();
    assert_eq!(
        row.rows[0].columns[0].as_deref(),
        Some(&b"\0\0\0\x03Ann\xff\xff\xff\xff"[..])
    );
}

#[tokio::test]
async fn native_udt_added_column_supports_partial_updates() {
    let mut n = Node::start().await;
    n.ok("CREATE TYPE r.coords (x int,y int)").await;
    n.ok("ALTER TABLE r.t ADD pos coords").await;
    n.ok("UPDATE r.t SET pos.y=2 WHERE k=1").await;
    n.flush();
    assert_eq!(
        n.column("pos", 1).await.as_deref(),
        Some(&b"\xff\xff\xff\xff\0\0\0\x04\0\0\0\x02"[..])
    );
}

#[tokio::test]
async fn native_udt_clearing_last_field_returns_null() {
    let mut n = Node::start().await;
    n.ok("CREATE TYPE r.coords (x int,y int)").await;
    n.ok("CREATE TABLE r.points (k int PRIMARY KEY, pos coords, s int)")
        .await;
    n.ok("INSERT INTO r.points (k,pos,s) VALUES (1,{x:1},7)")
        .await;
    n.ok("UPDATE r.points SET pos.x=null WHERE k=1").await;
    let row = n
        .client
        .query("SELECT pos,s FROM r.points WHERE k=1")
        .await
        .unwrap();
    assert_eq!(
        row.rows[0].columns,
        vec![None, Some(7i32.to_be_bytes().to_vec())]
    );
}
