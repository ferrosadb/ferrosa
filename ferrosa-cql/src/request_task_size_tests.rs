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
    let mut auth: Option<Arc<AuthContext>> = None;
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
            &conn_txn,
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
    // The EXECUTE handler's entry points (they take the bind values).
    let mut select_terms: Vec<Term> = Vec::new();
    let mut insert_terms: Vec<Term> = Vec::new();
    sizes.push((
        "route_prepared_select_fast_cached",
        size_of_val(&crate::router::route_prepared_select_fast_cached_taking(
            &state,
            &ctx,
            &select,
            &mut select_terms,
            &[0; 16],
        )),
    ));
    sizes.push((
        "route_prepared_insert_fast",
        size_of_val(&crate::router::route_prepared_insert_fast_taking(
            &state,
            &ctx,
            &insert,
            &mut insert_terms,
            Some(&[0; 16]),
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

/// Upper bound, in bytes, on the future tokio allocates per CQL request.
const SPAWNED_REQUEST_TASK_MAX_BYTES: usize = 6144;

/// t_7cba4b23: the task spawned per request is the size of its largest
/// possible state, whatever the request does, and a spawn copies it (through
/// the spawn call chain) and touches every page of it. It was 13984 B
/// (debug; 13952 B release), the size of the general router, which cold paths
/// inlined into it set: peer dials, the pair write, read repair, schema,
/// Accord and transaction statements. With those boxed, and QUERY, BATCH and
/// EXECUTE's general-router fallback boxed so the prepared fast paths size
/// the task, it is 5320 B, set by the prepared SELECT fast path (4536 B, of
/// which the coordinator read is 3976 B). The bound leaves about 15% headroom
/// and fails if a several-KiB path is inlined again; getting under one page
/// needs the coordinator read future smaller (follow-up on the board).
#[tokio::test]
async fn spawned_request_task_stays_small() {
    let sizes = measured_sizes();
    for (name, size) in &sizes {
        eprintln!("future size: {name:<34} {size:>7} bytes");
    }
    let task = sizes
        .iter()
        .find(|(name, _)| name.starts_with("concurrent_request"))
        .map(|(_, size)| *size)
        .expect("the spawned task was measured");
    assert!(
        task <= SPAWNED_REQUEST_TASK_MAX_BYTES,
        "the task spawned per CQL request is {task} bytes \
         (max {SPAWNED_REQUEST_TASK_MAX_BYTES}); box the cold path that sized it: {sizes:?}"
    );
}
