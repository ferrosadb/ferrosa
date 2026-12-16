//! The 3-node rolling upgrade from 0.38.10.
//!
//! Before t_f8252859 was fixed this was RED on a real defect, not on the harness: once
//! node 0 runs this build and nodes 1-2 still run 0.38.10, `SELECT p, c, v FROM upg.ord`
//! at CL=ALL through node 0 returned 120 rows for 80 written, every extra row a duplicate
//! of a written one. The 40 duplicates were exactly the rows with a NEGATIVE clustering
//! key: 0.38.10 streams a partition's rows in raw byte order, this build merges replica
//! rows in typed order, so equal keys never met. The coordinator's replica merge now
//! puts each replica's fragment into typed order before pairing
//! (`TokenRowPuller::load_fragment`). Everything before that holds: the char(n) gate
//! (CL-102) refuses the DDL by name on the upgraded node, nothing is created, and plain
//! DDL through every node commits; with the gate reverted it fails on that assertion
//! instead.
//!
//! See `upgrade_from_0_38_10_process.rs` for how to run it.

#![cfg(feature = "live-infra-tests")]
#![cfg(unix)]
// Each including test binary uses a subset of the shared helpers.
#![allow(dead_code)]

mod common;
include!("common/upgrade_0_38_10.rs");

/// What `GET /api/cluster/status` answers on `node`. The old build serves it.
fn cluster_status(node: &Node) -> Result<String, String> {
    use base64::Engine;
    let login =
        base64::engine::general_purpose::STANDARD.encode(format!("{ADMIN}:{ADMIN_PASSWORD}"));
    let addr = SocketAddr::from(([127, 0, 0, 1], node.ports.web));
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
        .map_err(|e| format!("connect: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(|e| format!("set timeout: {e}"))?;
    let request = format!(
        "GET /api/cluster/status HTTP/1.1\r\nHost: {addr}\r\n\
         Authorization: Basic {login}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|e| format!("send: {e}"))?;
    let mut answer = String::new();
    stream
        .read_to_string(&mut answer)
        .map_err(|e| format!("read: {e}"))?;
    Ok(answer)
}

/// Wait until every node sends its DDL through Raft and lists every other node.
///
/// A node answers CQL before its cluster has formed. A DDL in that window is
/// applied on that node alone, and a shipped build never gives the others the
/// index or type it made (CL-107): a 0.38.10 node then refuses index reads for
/// good, so this test would fail before it upgraded anything.
fn wait_cluster_formed(nodes: &[Node]) {
    for node in nodes {
        let condition = format!(
            "setup: node {} ({}) in a formed cluster of {}",
            node.index,
            node.running,
            nodes.len()
        );
        let polls = poll_until(&condition, INDEX_READY_BUDGET, INDEX_READY_INTERVAL, || {
            let status = cluster_status(node)?;
            let body = cql_connect(node.ports.cql, ADMIN, ADMIN_PASSWORD)
                .map_err(|e| format!("connect: {e}"))
                .and_then(|mut s| cql_query(&mut s, "SELECT peer FROM system.peers", CL_ONE))?;
            let peers = rows(&body)?.len();
            match status.contains("\"ddl_path\":\"cluster\"") && peers == nodes.len() - 1 {
                true => Ok(()),
                false => Err(format!("{peers} peers, status {status}")),
            }
        })
        .unwrap_or_else(|e| panic!("{e}\n{}", tail(&node.log(), 60)));
        eprintln!("{condition}: after {polls} polls");
    }
}

#[test]
fn upgrade_0_38_10_three_node_rolling_keeps_data_raft_and_refuses_lossy_ddl() {
    let old = old_bin();
    let root = tempfile::tempdir().expect("root dir");
    let mut nodes = make_nodes(root.path(), 3);
    let rejoin_seed = nodes[1].ports.internode;

    for node in nodes.iter_mut() {
        node.start(&old, "0.38.10", &[]);
        node.wait_cql();
    }
    wait_cluster_formed(&nodes);
    {
        let n0 = &nodes[0];
        let mut s = n0.cql();
        for q in schema(3) {
            exec_ddl(n0, &mut s, &q);
        }
        write_rows(n0, &mut s, 0);
    }
    assert_raft_snapshot(&nodes[0]);
    // TERM-restart the old cluster so phase A is in SSTables everywhere.
    nodes[0].seed = Some(rejoin_seed);
    for node in nodes.iter_mut() {
        node.stop("TERM");
        assert_has_sstables(node);
        node.start(&old, "0.38.10", &[]);
        node.wait_cql();
    }
    {
        let n1 = &nodes[1];
        let mut s = n1.cql();
        write_rows(n1, &mut s, 100);
    }
    // Every restarted node must have its indexes current before an index read
    // reaches it; see THE WINDOW in common/upgrade_0_38_10.rs (t_88920e93).
    wait_indexes_current(&nodes, "baseline");
    let before = snapshot(&nodes[0], CL_ALL);
    assert_written_values(&before, &[0, 100]);

    // The roll: node 0, node 2 (the founding leader is the highest host id),
    // then node 1 by SIGKILL so its commit log is replayed by this build.
    for (step, i, signal) in [
        ("roll0", 0, "TERM"),
        ("roll2", 2, "TERM"),
        ("roll1", 1, "KILL"),
    ] {
        nodes[i].stop(signal);
        nodes[i].start(&new_bin(), "this build", &[]);
        nodes[i].wait_cql();
        wait_indexes_current(&nodes, step);
        if nodes.iter().any(|n| n.running == "0.38.10") {
            assert_char_width_ddl_refused_while_mixed(&nodes, step);
        }
        for node in &nodes {
            assert_same_values(
                &before,
                &snapshot(node, CL_ALL),
                &format!("{step}: node {}", node.index),
            );
        }
    }

    // Upgraded everywhere: values, Raft, ordering, and the char(n) DDL now
    // carries its width.
    for node in &nodes {
        assert_same_values(
            &before,
            &snapshot(node, CL_ALL),
            &format!("upgraded: node {}", node.index),
        );
        assert_typed_clustering_order(node, 0);
        ddl_and_write(
            node,
            &nodes[(node.index + 2) % 3],
            &format!("done_{}", node.index),
        );
    }
    char_table_ddl(&nodes[0], "cw_done").expect("char(n) DDL once every node runs this build");
    pg(
        nodes[0].ports.pg,
        "INSERT INTO cw_done (id, c) VALUES (1, 'ab')",
    )
    .expect("insert");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let read = pg(nodes[1].ports.pg, "SELECT c FROM cw_done WHERE id = 1");
        if let Ok(rows) = &read {
            if rows.len() == 1 {
                assert_eq!(
                    rows[0][0].as_deref(),
                    Some("ab  "),
                    "char(4) pads once upgraded"
                );
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "cw_done never readable on node 1: {read:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}
