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

//! Module: Exercise connection admission through real CQL frames and a blocked worker.
//! Correctness: Default admission pauses input, drains replies and resumes; explicit rejection stays opt-in.
//! Last revised: 2026-12-04
//! Last changed: Add deterministic wire tests for per-connection overload negotiation.

use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use ferrosa_net::task_pool::TaskPool;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

use super::tests::setup_state;

struct WorkerRelease(Option<std::sync::mpsc::SyncSender<()>>);
impl WorkerRelease {
    fn release(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.try_send(());
        }
    }
}
impl Drop for WorkerRelease {
    fn drop(&mut self) {
        self.release();
    }
}

fn string(body: &mut BytesMut, value: &str) {
    body.put_u16(value.len() as u16);
    body.extend_from_slice(value.as_bytes());
}

fn frame(opcode: u8, stream: i16, body: &[u8]) -> BytesMut {
    let mut bytes = BytesMut::with_capacity(9 + body.len());
    bytes.put_u8(4);
    bytes.put_u8(0);
    bytes.put_i16(stream);
    bytes.put_u8(opcode);
    bytes.put_u32(body.len() as u32);
    bytes.extend_from_slice(body);
    bytes
}

async fn response(client: &mut DuplexStream) -> (i16, u8, Vec<u8>) {
    let mut header = [0; 9];
    client.read_exact(&mut header).await.unwrap();
    let stream = i16::from_be_bytes([header[2], header[3]]);
    let length = u32::from_be_bytes(header[5..9].try_into().unwrap()) as usize;
    assert!(length <= 65536, "test response must remain bounded");
    let mut body = vec![0; length];
    client.read_exact(&mut body).await.unwrap();
    (stream, header[4], body)
}

fn exercise(throw_on_overload: Option<&str>, expect_rejection: bool, cancel_before_release: bool) {
    // Retain and drop this runtime outside the async context. Its only worker
    // is deliberately held: request 1 cannot finish before request 2 reaches
    // the connection's capacity limit.
    let workers = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap(),
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        let mut release = WorkerRelease(Some(release_tx));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        workers.spawn(async move {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        started_rx.await.unwrap();
        let (state, _dir) = setup_state();
        let (mut client, server) = tokio::io::duplex(4096);
        let connection = tokio::spawn(crate::connection::handle_connection(
            server,
            "127.0.0.1:19042".parse().unwrap(),
            65536,
            1,
            true,
            state.clone(),
            None,
            TaskPool::runtime("cql-backpressure-wire-test", workers.clone()),
        ));
        let mut startup = BytesMut::new();
        startup.put_u16(if throw_on_overload.is_some() { 2 } else { 1 });
        string(&mut startup, "CQL_VERSION");
        string(&mut startup, "3.0.0");
        if let Some(value) = throw_on_overload {
            string(&mut startup, "THROW_ON_OVERLOAD");
            string(&mut startup, value);
        }
        client.write_all(&frame(0x01, 0, &startup)).await.unwrap();
        let ready = tokio::time::timeout(Duration::from_secs(5), response(&mut client))
            .await
            .unwrap();
        assert_eq!(ready.1, 0x02);
        let query = "SELECT cluster_name FROM system.local";
        let mut body = BytesMut::new();
        body.put_u32(query.len() as u32);
        body.extend_from_slice(query.as_bytes());
        // PREPARE is concurrently dispatched on the supplied worker pool,
        // like benchmark EXECUTE. QUERY takes the inline path and therefore
        // cannot be held by the worker barrier.
        let mut pipeline = frame(0x09, 1, &body);
        pipeline.extend_from_slice(&frame(0x09, 2, &body));
        client.write_all(&pipeline).await.unwrap();
        let early = tokio::time::timeout(Duration::from_millis(200), response(&mut client)).await;
        if cancel_before_release {
            assert!(
                early.is_err(),
                "the connection must be paused before cancellation"
            );
            connection.abort();
            let cancelled = tokio::time::timeout(Duration::from_secs(5), connection)
                .await
                .unwrap()
                .unwrap_err();
            assert!(cancelled.is_cancelled());
            assert_eq!(state.connection_tracker.active_count(), 0);
            release.release();
            // The already accepted request can finish, but its response has
            // no receiver. It must release its permit and worker task too.
            tokio::time::timeout(Duration::from_secs(5), async {
                while workers.metrics().num_alive_tasks() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("accepted work and its permit must retire after disconnect");
        } else {
            release.release();
            if expect_rejection {
                let rejected =
                    early.expect("opt-in overload must reject without waiting for worker capacity");
                assert_eq!((rejected.0, rejected.1), (2, 0x00));
                assert_eq!(
                    u32::from_be_bytes(rejected.2[..4].try_into().unwrap()),
                    0x1001
                );
                let first = tokio::time::timeout(Duration::from_secs(5), response(&mut client))
                    .await
                    .unwrap();
                assert_eq!((first.0, first.1), (1, 0x08));
            } else {
                assert!(
                    early.is_err(),
                    "default backpressure must wait, not send ERROR(Overloaded): {early:?}"
                );
                // Draining the first reply must return capacity and resume request
                // 2. Waiting on a permit inside the response loop would deadlock.
                for stream in [1, 2] {
                    let reply = tokio::time::timeout(Duration::from_secs(5), response(&mut client))
                        .await
                        .expect("paused input must resume after the prior response drains");
                    assert_eq!((reply.0, reply.1), (stream, 0x08));
                }
            }
            drop(client);
            tokio::time::timeout(Duration::from_secs(5), connection)
                .await
                .expect("connection must observe peer close after draining")
                .unwrap();
        }
    });
}

#[test]
fn connection_backpressure_default_pauses_until_responses_drain() {
    exercise(None, false, false);
}

#[test]
fn connection_backpressure_explicit_false_pauses_until_responses_drain() {
    exercise(Some("false"), false, false);
}

#[test]
fn connection_backpressure_explicit_true_returns_overloaded() {
    exercise(Some("true"), true, false);
}

#[test]
fn connection_backpressure_wire_one_returns_overloaded() {
    // Cassandra's canonical wire value is "1"; "true" is also accepted as
    // a convenient explicit spelling by Ferrosa.
    exercise(Some("1"), true, false);
}

#[test]
fn connection_backpressure_cancellation_retires_waiter_and_accepted_task() {
    exercise(None, false, true);
}

#[tokio::test]
async fn connection_backpressure_zero_capacity_is_configuration_error() {
    let (state, _dir) = setup_state();
    let server = super::CqlServer::new(
        super::ServerConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            max_in_flight_per_connection: 0,
            ..super::ServerConfig::default()
        },
        state,
    );
    let error = server
        .start_background()
        .await
        .expect_err("zero capacity must fail configuration rather than pause forever");
    assert!(error.to_string().contains("max_in_flight_per_connection"));
}

#[test]
fn negotiated_cancel_read_retires_only_target_and_allows_stream_reuse() {
    let workers = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap(),
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            let mut release = WorkerRelease(Some(tx));
            let (started, wait) = tokio::sync::oneshot::channel();
            workers.spawn(async move {
                started.send(()).unwrap();
                rx.recv().unwrap();
            });
            wait.await.unwrap();
            let (state, _dir) = setup_state();
            let (mut client, server) = tokio::io::duplex(4096);
            let connection = tokio::spawn(crate::connection::handle_connection(
                server,
                "127.0.0.1:19042".parse().unwrap(),
                65536,
                1,
                true,
                state,
                None,
                TaskPool::runtime("cancel-wire", workers.clone()),
            ));
            tokio::time::timeout(Duration::from_secs(5), async {
                let mut startup = BytesMut::new();
                startup.put_u16(2);
                for s in ["CQL_VERSION", "3.0.0", "FERROSA_CANCEL_READ", "1"] {
                    string(&mut startup, s);
                }
                client.write_all(&frame(1, 0, &startup)).await.unwrap();
                assert_eq!(response(&mut client).await.1, 2);
                let query = "SELECT cluster_name FROM system.local";
                let mut body = BytesMut::new();
                body.put_u32(query.len() as u32);
                body.extend_from_slice(query.as_bytes());
                body.put_u16(1);
                body.put_u8(0);
                client.write_all(&frame(7, 7, &body)).await.unwrap();
                client
                    .write_all(&frame(5, -2, &7i16.to_be_bytes()))
                    .await
                    .unwrap();
                client.write_all(&frame(5, 9, &[])).await.unwrap();
                let fence = response(&mut client).await;
                assert_eq!((fence.0, fence.1), (9, 6));
                release.release();
                let result = response(&mut client).await;
                assert_eq!((result.0, result.1), (7, 0));
                assert!(String::from_utf8_lossy(&result.2).contains("read cancelled"));
                client.write_all(&frame(7, 7, &body)).await.unwrap();
                let next = response(&mut client).await;
                assert_eq!((next.0, next.1), (7, 8));
            })
            .await
            .unwrap();
            drop(client);
            connection.await.unwrap();
        });
}
