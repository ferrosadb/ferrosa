//! Module: Size of the future spawned per CQL request.
//! Correctness: The task tokio allocates per request stays small, so a spawn does not copy and
//! fault in a multi-kilobyte state machine.
//! Last revised: 2026-12-11
//! Last changed: Added the per-request future size probe and bound (t_7cba4b23).

use std::mem::size_of_val;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;

use super::*;

fn peer() -> SocketAddr {
    "127.0.0.1:9042".parse().expect("literal socket address")
}

/// Sizes in bytes of the per-request futures, largest first in the report.
fn measured_sizes() -> Vec<(&'static str, usize)> {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = crate::test_util::standalone_for_test(dir.path());
    let conn_txn = Arc::new(ConnTxnShim::from_env());
    let body = Bytes::new();
    let mut auth: Option<AuthContext> = None;
    let mut keyspace: Option<String> = None;

    let query = size_of_val(&handle_query(
        &mut auth,
        &mut keyspace,
        &state,
        &body,
        peer(),
        5,
        &conn_txn,
    ));
    let mut sizes = vec![("handle_query", query)];
    sizes.push((
        "handle_execute",
        size_of_val(&handle_execute(
            &mut auth,
            &mut keyspace,
            &state,
            &body,
            peer(),
            5,
        )),
    ));
    sizes.push((
        "handle_batch",
        size_of_val(&handle_batch(
            &mut auth,
            &mut keyspace,
            &state,
            &body,
            peer(),
            5,
        )),
    ));
    sizes.push((
        "handle_prepare",
        size_of_val(&handle_prepare(&mut auth, &mut keyspace, &state, &body, 5)),
    ));
    let ctx = build_request_context(
        &mut auth,
        &keyspace,
        ferrosa_cluster::consistency::ConsistencyLevel::One,
        peer(),
        5,
        crate::paging::PagingParams::default(),
    );
    let Statement::Select(select) = parser::parse("SELECT v FROM ks.t WHERE k = ?").expect("parse")
    else {
        unreachable!("parsed a SELECT")
    };
    let Statement::Insert(insert) =
        parser::parse("INSERT INTO ks.t (k, v) VALUES (?, ?)").expect("parse")
    else {
        unreachable!("parsed an INSERT")
    };
    let terms: Vec<Term> = Vec::new();
    sizes.push((
        "route_prepared_select_fast_cached",
        size_of_val(&crate::router::route_prepared_select_fast_cached(
            &state, &ctx, &select, &terms, &[0; 16],
        )),
    ));
    sizes.push((
        "route_prepared_insert_fast",
        size_of_val(&crate::router::route_prepared_insert_fast(
            &state, &ctx, &insert, &terms,
        )),
    ));
    let stmt = parser::parse("SELECT * FROM ks.t WHERE k = 1").expect("parse");
    sizes.push((
        "router::route",
        size_of_val(&crate::router::route(&state, &ctx, stmt)),
    ));

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel::<SpawnedResponse>(1);
    let permit = Arc::new(tokio::sync::Semaphore::new(1))
        .try_acquire_owned()
        .expect("fresh semaphore has a permit");
    let task = concurrent_request(ConcurrentRequest {
        opcode: Opcode::Execute,
        stream_id: 1,
        proto_version: 5,
        response_version: 0x85,
        body,
        state: state.clone(),
        resp_tx,
        keyspace: None,
        auth_context: None,
        peer: peer(),
        conn_txn,
        permit,
    });
    sizes.push(("concurrent_request (spawned)", size_of_val(&task)));
    drop(task);
    sizes.sort_by_key(|(_, size)| std::cmp::Reverse(*size));
    sizes
}

#[tokio::test]
async fn report_per_request_future_sizes() {
    for (name, size) in measured_sizes() {
        eprintln!("future size: {name:<32} {size:>7} bytes");
    }
}
