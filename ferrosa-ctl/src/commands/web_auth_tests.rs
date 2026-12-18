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

//! Every web admin call carries the operator's credentials.
//!
//! 2026-11-06: against an auth-enabled cluster `ferrosa-ctl repair` (and every
//! other web-API command) failed with `401 missing Authorization header`,
//! because none of them sent one. A capture server records the request each
//! command makes.

use super::*;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

/// Accept one request, answer `status` with `body`, return its request line
/// and headers, then a blank line and the request body.
async fn serve_once(status: u16, body: &'static str) -> (u16, tokio::task::JoinHandle<String>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = tokio::io::BufReader::new(socket);
        let mut headers = String::new();
        let mut length = 0;
        loop {
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert!(!line.is_empty(), "client closed before the end of headers");
            if line == "\r\n" {
                break;
            }
            if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = v.trim().parse::<usize>().unwrap();
            }
            headers.push_str(&line);
            assert!(headers.len() <= 8192);
        }
        assert!(length <= 8192);
        let mut request = vec![0; length];
        socket.read_exact(&mut request).await.unwrap();
        let response = format!(
            "HTTP/1.1 {status} Reply\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        format!("{headers}\r\n{}", String::from_utf8(request).unwrap())
    });
    (port, server)
}

fn operator() -> crate::credentials::Credentials {
    crate::credentials::Credentials::new("operator", "secret")
}

/// `Basic base64("operator:secret")`.
const OPERATOR_AUTH: &str = "authorization: basic b3blcmf0b3i6c2vjcmv0";

#[tokio::test]
async fn repair_sends_basic_auth_to_the_repair_endpoint() {
    let (port, server) = serve_once(200, r#"{"sessions":0}"#).await;
    repair(
        "127.0.0.1",
        port,
        "agent_memory",
        "temporal_edges",
        3,
        Some(&operator()),
    )
    .await
    .unwrap();
    let headers = server.await.unwrap();
    assert!(
        headers.starts_with(
            "POST /api/cluster/repair?keyspace=agent_memory&table=temporal_edges&rf=3 HTTP/1.1\r\n"
        ),
        "got: {headers}"
    );
    assert!(
        headers.to_ascii_lowercase().contains(OPERATOR_AUTH),
        "got: {headers}"
    );
}

#[tokio::test]
async fn repair_without_credentials_sends_no_authorization_header() {
    let (port, server) = serve_once(200, r#"{"sessions":0}"#).await;
    repair("127.0.0.1", port, "ks", "t", 3, None).await.unwrap();
    let headers = server.await.unwrap();
    assert!(
        !headers.to_ascii_lowercase().contains("authorization:"),
        "got: {headers}"
    );
}

#[tokio::test]
async fn ring_sends_basic_auth() {
    let (port, server) = serve_once(200, "[]").await;
    ring("127.0.0.1", port, Some(&operator())).await.unwrap();
    let headers = server.await.unwrap();
    assert!(
        headers.starts_with("GET /api/cluster/ring HTTP/1.1\r\n"),
        "got: {headers}"
    );
    assert!(
        headers.to_ascii_lowercase().contains(OPERATOR_AUTH),
        "got: {headers}"
    );
}

#[tokio::test]
async fn snapshot_list_sends_basic_auth() {
    let (port, server) = serve_once(200, "[]").await;
    snapshot_list("127.0.0.1", port, Some(&operator()))
        .await
        .unwrap();
    let headers = server.await.unwrap();
    assert!(
        headers.starts_with("GET /api/snapshots HTTP/1.1\r\n"),
        "got: {headers}"
    );
    assert!(
        headers.to_ascii_lowercase().contains(OPERATOR_AUTH),
        "got: {headers}"
    );
}

#[tokio::test]
async fn rebalance_sends_basic_auth() {
    let (port, server) = serve_once(200, "{}").await;
    rebalance("127.0.0.1", port, Some(&operator()))
        .await
        .unwrap();
    let headers = server.await.unwrap();
    assert!(
        headers.to_ascii_lowercase().contains(OPERATOR_AUTH),
        "got: {headers}"
    );
}

/// The JSON body of a request `serve_once` captured.
fn json_body(request: &str) -> serde_json::Value {
    let (_, body) = request
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("no body in {request}"));
    serde_json::from_str(body).unwrap_or_else(|e| panic!("not JSON ({e}): {body}"))
}

/// `POST /api/restore` reads the snapshot's name from `snapshot`
/// (ferrosa/src/web/snapshots.rs `RestoreRequest`). `ferrosa-ctl restore` sent
/// it as `snapshot_name`, so the server refused every restore it asked
/// (t_1c03945e).
#[tokio::test]
async fn restore_names_the_snapshot_the_way_the_server_reads_it() {
    let (port, server) = serve_once(202, "{}").await;
    restore(
        "127.0.0.1",
        port,
        "daily-backup",
        Some("2026-03-18T12:00:00Z"),
        false,
        Some(&operator()),
    )
    .await
    .unwrap();
    let request = server.await.unwrap();
    assert!(
        request.starts_with("POST /api/restore HTTP/1.1\r\n"),
        "got: {request}"
    );
    assert!(
        request.to_ascii_lowercase().contains(OPERATOR_AUTH),
        "got: {request}"
    );
    let body = json_body(&request);
    assert_eq!(body["snapshot"], "daily-backup", "sent: {body}");
    assert_eq!(
        body["point_in_time"], "2026-03-18T12:00:00Z",
        "sent: {body}"
    );
    assert_eq!(body["force"], false, "sent: {body}");
}

/// Without a point in time the request carries none, and `force` as given.
#[tokio::test]
async fn restore_without_a_point_in_time_sends_none() {
    let (port, server) = serve_once(202, "{}").await;
    restore("127.0.0.1", port, "my-snap", None, true, None)
        .await
        .unwrap();
    let body = json_body(&server.await.unwrap());
    assert_eq!(body["snapshot"], "my-snap", "sent: {body}");
    assert!(body.get("point_in_time").is_none(), "sent: {body}");
    assert_eq!(body["force"], true, "sent: {body}");
}
