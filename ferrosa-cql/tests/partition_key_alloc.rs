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

//! Partition-key copies per request (t_7a1e2cc3).
//!
//! A request's partition key is decoded from the frame once. After that it
//! should be moved or borrowed, never copied: every copy is a heap allocation
//! plus a memcpy, and in the saturated lab profile key copies were 6% of DB
//! CPU. This test counts them.
//!
//! Method: the partition key is a blob of a length nothing else on the path
//! allocates (`KEY_LEN`). A process-wide allocator counts allocations of
//! exactly that size while the measured window is armed. A prepared INSERT
//! and a prepared SELECT run through the real connection loop over an
//! in-memory pipe (the `request_path_alloc` bench's harness), and the test
//! asserts the per-request count of key-sized allocations.
//!
//! Set `FERROSA_KEY_ALLOC_TRACE=1` to print a backtrace for every counted
//! allocation: that is how the census of copy sites was taken.
//!
//! All shapes run in one `#[test]`: the counter is process-wide.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use bytes::{BufMut, BytesMut};
use ferrosa_cql::test_util::{serve_connection, standalone_for_test_with_flush_threshold};
use ferrosa_net::task_pool::TaskPool;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

/// Partition-key length. Prime, and unlike any frame, value or buffer size on
/// the path, so an allocation of exactly this size is a key.
const KEY_LEN: usize = 211;
const VALUE_LEN: usize = 100;
const OPS: usize = 64;

struct KeySizedCounter;

static ARMED: AtomicBool = AtomicBool::new(false);
static TRACE: AtomicBool = AtomicBool::new(false);
static KEY_ALLOCS: AtomicUsize = AtomicUsize::new(0);
static TRACES: Mutex<Vec<String>> = Mutex::new(Vec::new());

thread_local! {
    static IN_HOOK: Cell<bool> = const { Cell::new(false) };
}

fn note(size: usize) {
    if size != KEY_LEN || !ARMED.load(Ordering::Relaxed) {
        return;
    }
    KEY_ALLOCS.fetch_add(1, Ordering::Relaxed);
    if !TRACE.load(Ordering::Relaxed) {
        return;
    }
    // The backtrace allocates; the guard keeps it from recursing into here.
    if IN_HOOK.with(|h| h.replace(true)) {
        return;
    }
    let bt = std::backtrace::Backtrace::force_capture().to_string();
    if let Ok(mut traces) = TRACES.lock() {
        traces.push(bt);
    }
    IN_HOOK.with(|h| h.set(false));
}

unsafe impl GlobalAlloc for KeySizedCounter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
}

#[global_allocator]
static GLOBAL: KeySizedCounter = KeySizedCounter;

const OP_STARTUP: u8 = 0x01;
const OP_QUERY: u8 = 0x07;
const OP_RESULT: u8 = 0x08;
const OP_PREPARE: u8 = 0x09;
const OP_EXECUTE: u8 = 0x0A;
const CL_ONE: u16 = 0x0001;

struct Client {
    pipe: DuplexStream,
    request: BytesMut,
    response: Vec<u8>,
}

impl Client {
    fn begin(&mut self, opcode: u8) {
        self.request.clear();
        self.request.put_u8(4);
        self.request.put_u8(0);
        self.request.put_i16(1);
        self.request.put_u8(opcode);
        self.request.put_u32(0);
    }

    async fn round_trip(&mut self) -> u8 {
        let body_len = (self.request.len() - 9) as u32;
        self.request[5..9].copy_from_slice(&body_len.to_be_bytes());
        self.pipe.write_all(&self.request).await.expect("write");
        let mut header = [0u8; 9];
        self.pipe.read_exact(&mut header).await.expect("header");
        let len = u32::from_be_bytes(header[5..9].try_into().expect("4 bytes")) as usize;
        self.response.resize(len, 0);
        self.pipe
            .read_exact(&mut self.response[..len])
            .await
            .expect("body");
        header[4]
    }

    async fn query(&mut self, cql: &str) {
        self.begin(OP_QUERY);
        self.request.put_u32(cql.len() as u32);
        self.request.extend_from_slice(cql.as_bytes());
        self.request.put_u16(CL_ONE);
        self.request.put_u8(0);
        let op = self.round_trip().await;
        assert_eq!(
            op,
            OP_RESULT,
            "{cql}: {:?}",
            String::from_utf8_lossy(&self.response)
        );
    }

    async fn prepare(&mut self, cql: &str) -> [u8; 16] {
        self.begin(OP_PREPARE);
        self.request.put_u32(cql.len() as u32);
        self.request.extend_from_slice(cql.as_bytes());
        let op = self.round_trip().await;
        assert_eq!(op, OP_RESULT, "{cql}");
        assert_eq!(&self.response[0..6], &[0, 0, 0, 4, 0, 16]);
        self.response[6..22].try_into().expect("16-byte id")
    }

    async fn execute(&mut self, id: &[u8; 16], key: &[u8], value: Option<&[u8]>) {
        self.begin(OP_EXECUTE);
        self.request.put_u16(16);
        self.request.extend_from_slice(id);
        self.request.put_u16(CL_ONE);
        self.request.put_u8(0x01);
        self.request.put_u16(if value.is_some() { 2 } else { 1 });
        self.request.put_i32(key.len() as i32);
        self.request.extend_from_slice(key);
        if let Some(value) = value {
            self.request.put_i32(value.len() as i32);
            self.request.extend_from_slice(value);
        }
        let op = self.round_trip().await;
        assert_eq!(
            op,
            OP_RESULT,
            "{:?}",
            String::from_utf8_lossy(&self.response)
        );
    }
}

fn key_for(i: usize) -> [u8; KEY_LEN] {
    let mut key = [0x5Au8; KEY_LEN];
    key[..8].copy_from_slice(&(i as u64).to_be_bytes());
    key
}

/// Key-sized allocations per request over `OPS` requests on keys
/// `first..first + OPS`, after a warm-up on keys `0..OPS`.
async fn key_allocs_per_op(
    client: &mut Client,
    id: &[u8; 16],
    value: Option<&[u8]>,
    first: usize,
    label: &str,
) -> f64 {
    for i in 0..OPS {
        client.execute(id, &key_for(i), value).await;
    }
    KEY_ALLOCS.store(0, Ordering::Relaxed);
    ARMED.store(true, Ordering::SeqCst);
    for i in first..first + OPS {
        client.execute(id, &key_for(i), value).await;
    }
    ARMED.store(false, Ordering::SeqCst);
    let per_op = KEY_ALLOCS.load(Ordering::Relaxed) as f64 / OPS as f64;
    eprintln!("partition_key_alloc {label}: {per_op:.2} key-sized allocations/request");
    if TRACE.load(Ordering::Relaxed) {
        let traces = std::mem::take(&mut *TRACES.lock().expect("trace lock"));
        for (i, bt) in traces.iter().take(12).enumerate() {
            eprintln!("--- {label} key allocation {i} ---\n{bt}");
        }
    }
    per_op
}

#[test]
fn partition_key_is_not_copied_after_decode() {
    TRACE.store(
        std::env::var_os("FERROSA_KEY_ALLOC_TRACE").is_some(),
        Ordering::Relaxed,
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let dir = tempfile::tempdir().expect("tempdir");
    let state = standalone_for_test_with_flush_threshold(dir.path(), 1 << 30);
    let (client_side, server_side) = tokio::io::duplex(1 << 16);
    let (write_per_op, read_per_op) = rt.block_on(async {
        tokio::spawn(serve_connection(
            server_side,
            state,
            TaskPool::current("test-partition-key-alloc"),
        ));
        let mut client = Client {
            pipe: client_side,
            request: BytesMut::with_capacity(4096),
            response: Vec::with_capacity(4096),
        };
        client.begin(OP_STARTUP);
        client.request.put_u16(1);
        for s in ["CQL_VERSION", "3.0.0"] {
            client.request.put_u16(s.len() as u16);
            client.request.extend_from_slice(s.as_bytes());
        }
        client.round_trip().await;
        client
            .query(
                "CREATE KEYSPACE ks WITH replication = \
                 {'class': 'SimpleStrategy', 'replication_factor': 1}",
            )
            .await;
        client
            .query("CREATE TABLE ks.kv (k blob PRIMARY KEY, v blob)")
            .await;
        let insert = client
            .prepare("INSERT INTO ks.kv (k, v) VALUES (?, ?)")
            .await;
        let select = client.prepare("SELECT v FROM ks.kv WHERE k = ?").await;
        let value = [0xABu8; VALUE_LEN];
        // A write to a new partition (the memtable must keep the key) and an
        // overwrite of an existing one (it already holds an equal key).
        let fresh = key_allocs_per_op(&mut client, &insert, Some(&value), OPS, "write").await;
        let over = key_allocs_per_op(&mut client, &insert, Some(&value), 0, "overwrite").await;
        let r = key_allocs_per_op(&mut client, &select, None, 0, "read").await;
        (fresh.max(over), r)
    });
    // The decode itself owns the key once: one allocation per request.
    // Anything above that is a copy.
    assert!(
        write_per_op <= 1.0,
        "a prepared write copied its partition key after decode: \
         {write_per_op:.2} key-sized allocations per request (decode is 1)"
    );
    assert!(
        read_per_op <= 1.0,
        "a prepared read copied its partition key after decode: \
         {read_per_op:.2} key-sized allocations per request (decode is 1)"
    );
}
