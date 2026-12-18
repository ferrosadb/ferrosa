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

//! A Sentry DSN must not kill the node at startup (outage 2026-11-29 / 2026-12-01).
//!
//! `32179a99c` moved the `sentry` dependency onto `rustls-no-provider`. Sentry's
//! reqwest transport takes no provider argument, so `sentry::init` builds its
//! client against the PROCESS default — and nothing in the workspace installs
//! one. Every node deployed with `FERROSA_SENTRY_DSN` set exited 101 within two
//! seconds of every start; nodes without a DSN never build that client, which is
//! why CI stayed green while `maas-dev-v2-control` could not start.
//!
//! The panic is only reachable through the startup path with a DSN present, so
//! the regression guard has to be a PROCESS test: a node that starts with a DSN
//! and reaches `/readyz`. A unit test of the reporting module would not prove the
//! binary installs the provider before anything builds a client.

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use common::ports::PortAllocator;
use tempfile::TempDir;

/// How long a node may take to reach `/readyz`. Debug-profile boot, and this is
/// a bounded poll on the node's own condition, not a sleep.
const READY_BUDGET: Duration = Duration::from_secs(120);

/// A DSN that parses and points nowhere: the transport is built (which is where
/// the panic is), but nothing is ever sent to it.
const UNREACHABLE_DSN: &str = "https://k@example.invalid/1";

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

struct Node {
    child: Child,
    _dir: TempDir,
    ports: Ports,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Node {
    fn log(&self) -> String {
        std::fs::read_to_string(self._dir.path().join("node.log")).unwrap_or_default()
    }

    fn exited(&mut self) -> Option<std::process::ExitStatus> {
        self.child.try_wait().expect("try_wait on the node")
    }
}

/// Start one standalone node (expected cluster size 1, so it reports ready on
/// its own) with the given extra environment.
fn spawn_node(extra_env: &[(&str, &str)]) -> Node {
    let mut alloc = PortAllocator::new();
    let ports = alloc_ports(&mut alloc);
    // `tempdir()` makes its directory INSIDE `TMPDIR` and fails outright when that
    // parent is missing, which it can be when a caller exports a scratch path that has
    // since been pruned. A stale TMPDIR is not a defect in the node, so make the parent
    // first instead of reporting "node data dir: NotFound".
    std::fs::create_dir_all(std::env::temp_dir()).expect("create the temp parent");
    let dir = tempfile::tempdir().expect("node data dir");
    let log_path = dir.path().join("node.log");
    let log = std::fs::File::create(&log_path).expect("create node log");
    let stderr = log.try_clone().expect("clone log handle");

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ferrosa"));
    cmd.env("RUST_LOG", "info")
        .env("FERROSA_DATA_DIR", dir.path())
        .env("FERROSA_AUTH_ENABLED", "false")
        .env("FERROSA_CLUSTER_NAME", "sentry-dsn-probe")
        .env("FERROSA_HOST_ID", "22222222-2222-2222-2222-222222222222")
        .env("FERROSA_EXPECTED_CLUSTER_SIZE", "1")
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
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(stderr));
    for (key, value) in extra_env {
        cmd.env(key, value);
    }

    Node {
        child: cmd.spawn().expect("spawn a ferrosa node"),
        _dir: dir,
        ports,
    }
}

/// A minimal HTTP/1.1 GET. `None` while the listener is not up yet.
fn http_get(port: u16, path: &str) -> Option<String> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(3))).ok()?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut body = String::new();
    stream.read_to_string(&mut body).ok()?;
    Some(body)
}

/// Poll `/readyz` until the node reports ready. Fails early, with the log, if the
/// process exits instead — an exited node is the bug this test exists for.
fn wait_ready(node: &mut Node, budget: Duration) {
    let deadline = Instant::now() + budget;
    loop {
        if let Some(body) = http_get(node.ports.web, "/readyz") {
            if body.contains("\"ready\":true") {
                return;
            }
        }
        if let Some(status) = node.exited() {
            panic!(
                "node exited with {status} instead of reaching /readyz; log was:\n{}",
                node.log()
            );
        }
        assert!(
            Instant::now() < deadline,
            "node never reached /readyz within {budget:?}; log was:\n{}",
            node.log()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// The regression: with a Sentry DSN configured the node must start and serve.
#[test]
fn a_node_with_a_sentry_dsn_reaches_ready() {
    let mut node = spawn_node(&[("FERROSA_SENTRY_DSN", UNREACHABLE_DSN)]);
    wait_ready(&mut node, READY_BUDGET);
    let log = node.log();
    assert!(
        !log.contains("No rustls crypto provider"),
        "the node must install a process-wide rustls provider before Sentry builds \
         its client; log was:\n{log}"
    );
}
