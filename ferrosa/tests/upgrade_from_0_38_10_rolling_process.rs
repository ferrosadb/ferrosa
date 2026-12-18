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

//! The 3-node upgrades from 0.38.10: one node at a time, and all nodes at once.
//!
//! `upgrade_0_38_10_three_node_full_restart_...` stops every old node before any new one
//! starts, as a machine reboot or a stopped-service install does. No old node is left to
//! serve data or lead Raft, so this build must form the cluster from the old on-disk
//! state alone.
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
        wait_old_cluster_serves_schema(n0);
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
        wait_old_cluster_serves_schema(n1);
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

/// Whether `node` can decode the `upg.addr` type. Any other failure panics.
fn knows_addr_type(node: &Node) -> bool {
    match cql_query(&mut node.cql(), "SELECT a FROM upg.coll", CL_ONE) {
        Ok(_) => true,
        Err(e) if e.contains("unknown CQL type") => false,
        Err(e) => panic!("node {} ({}): {e}", node.index, node.running),
    }
}

/// The schema replay runs after the node starts serving, so a repaired type can
/// arrive a little later. It must arrive without a restart or a new DDL.
fn wait_for_addr_type(node: &Node) {
    let started = std::time::Instant::now();
    while !knows_addr_type(node) {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(60),
            "node {} ({}) still lacks type upg.addr 60 s after the upgrade:\n{}",
            node.index,
            node.running,
            tail(&node.log(), 40)
        );
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
}

#[test]
fn upgrade_0_38_10_three_node_full_restart_keeps_data_roles_and_raft() {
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
        wait_old_cluster_serves_schema(n0);
        write_rows(n0, &mut s, 0);
    }
    assert_raft_snapshot(&nodes[0]);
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
        wait_old_cluster_serves_schema(n1);
        write_rows(n1, &mut s, 100);
        wait_for_commit_log(n1, &mut s, 100);
    }
    wait_indexes_current(&nodes, "baseline");
    let before = snapshot(&nodes[0], CL_ALL);
    assert_written_values(&before, &[0, 100]);
    // The cluster had formed before the schema, so every member should know the
    // type. The test that grows one node to three covers a member without it.
    for node in &nodes {
        eprintln!(
            "before the upgrade: node {} knows upg.addr: {}",
            node.index,
            knows_addr_type(node)
        );
    }

    // Everything is down before anything new is up. Node 1 is killed, so its
    // second phase exists only in the old commit log.
    for (i, signal) in [(0, "TERM"), (2, "TERM"), (1, "KILL")] {
        nodes[i].stop(signal);
    }
    assert_commit_log_holds_rows(&nodes[1], 100);
    // Started together: a node may need a peer before it serves.
    for node in nodes.iter_mut() {
        node.start(&new_bin(), "this build", &[]);
    }
    for node in nodes.iter_mut() {
        node.wait_cql();
    }
    for node in &nodes {
        wait_for_addr_type(node);
    }
    wait_indexes_current(&nodes, "full restart");

    for node in &nodes {
        assert_same_values(
            &before,
            &snapshot(node, CL_ALL),
            &format!("full restart: node {}", node.index),
        );
        assert_typed_clustering_order(node, 0);
        let mut r = cql_connect(node.ports.cql, READER, READER_PASSWORD).unwrap_or_else(|e| {
            panic!(
                "{READER} created on 0.38.10 can no longer log in to node {}: {e}",
                node.index
            )
        });
        query_after_reconnect(node, &mut r, "SELECT k FROM upg.kv", CL_QUORUM);
        let refused = cql_query(&mut r, "INSERT INTO upg.kv (k) VALUES (9999)", CL_QUORUM);
        assert!(
            refused.as_ref().is_err_and(|e| e.contains("0x2100")),
            "{READER} has no MODIFY grant; node {} must refuse the INSERT, got {refused:?}",
            node.index
        );
        // Raft commits through every node, so all three are members again.
        ddl_and_write(
            node,
            &nodes[(node.index + 1) % 3],
            &format!("full_{}", node.index),
        );
    }
    char_table_ddl(&nodes[0], "cw_full").expect("char(n) DDL when no old node is left");
}

/// Read `upg.kv` through `kv_v_idx` on `node`. Listing the index proves little:
/// an old member can list one its own table does not have.
fn reads_through_index(node: &Node) -> Result<(), String> {
    let q = "SELECT k FROM upg.kv WHERE v = 'v0'";
    cql_query(&mut node.cql(), q, CL_ONE).map(drop)
}

/// CL-107: one node that became three.
///
/// Node 0 runs alone on the OLD build and takes the whole schema; nodes 1 and 2
/// then join it. The old build hands the new group node 0's keyspaces and
/// tables, but none of its types or indexes, so the gap this test needs is
/// there every time rather than when formation happens to lose a race.
#[test]
fn upgrade_0_38_10_one_node_grown_to_three_gets_its_types_and_indexes() {
    let old = old_bin();
    let root = tempfile::tempdir().expect("root dir");
    let mut nodes = make_nodes(root.path(), 3);
    let rejoin_seed = nodes[1].ports.internode;

    nodes[0].start(&old, "0.38.10", &[]);
    nodes[0].wait_cql();
    let mut s = nodes[0].cql();
    for q in schema(3) {
        old_ddl(&nodes[0], &mut s, &q);
    }
    drop(s);
    for node in &mut nodes[1..] {
        node.start(&old, "0.38.10", &[]);
        node.wait_cql();
    }
    // An old node that answered CQL alone refuses it again ("topology is not
    // ready") while it goes from a pair to a cluster, so a refused connection
    // is part of the wait, not a failure (merge queue run 49928469156).
    wait_cluster_formed(&nodes);
    for node in &nodes {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let read_table = || {
            let mut s = cql_connect(node.ports.cql, ADMIN, ADMIN_PASSWORD)
                .map_err(|e| format!("connect: {e}"))?;
            cql_query(&mut s, "SELECT * FROM upg.cnt", CL_ONE)
        };
        while let Err(e) = read_table() {
            assert!(
                std::time::Instant::now() < deadline,
                "setup: old node {} never got the tables: {e}\n{}",
                node.index,
                tail(&node.log(), 40)
            );
            std::thread::sleep(std::time::Duration::from_millis(250));
        }
    }
    let gaps: Vec<(bool, bool)> = nodes
        .iter()
        .map(|n| (knows_addr_type(n), reads_through_index(n).is_ok()))
        .collect();
    eprintln!("before the upgrade, per node (knows the type, reads through the index): {gaps:?}");
    assert!(
        gaps.iter().any(|g| !g.0) && gaps.iter().any(|g| !g.1),
        "setup: every old node already has both objects, so this test proves nothing: {gaps:?}"
    );

    nodes[0].seed = Some(rejoin_seed);
    for node in nodes.iter_mut() {
        node.stop("TERM");
    }
    for node in nodes.iter_mut() {
        node.start(&new_bin(), "this build", &[]);
    }
    for node in nodes.iter_mut() {
        node.wait_cql();
    }
    for node in &nodes {
        wait_for_addr_type(node);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !nodes.iter().all(|n| reads_through_index(n).is_ok()) {
        assert!(
            std::time::Instant::now() < deadline,
            "an upgraded node still cannot read through the index: {:?}",
            nodes.iter().map(reads_through_index).collect::<Vec<_>>()
        );
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
    // Usable, not only listed: rows with the type, read back through the index.
    wait_indexes_current(&nodes, "after the repair");
    write_rows(&nodes[0], &mut nodes[0].cql(), 0);
    for node in &nodes {
        assert_written_values(&snapshot(node, CL_ALL), &[0]);
    }
}

/// Which of the two dropped objects `node` lists in its own `system_schema`.
fn lists_dropped_objects(node: &Node) -> Vec<String> {
    let mut s = node.cql();
    let mut found = Vec::new();
    for (q, name) in [
        ("SELECT * FROM system_schema.types", "gone_type"),
        ("SELECT * FROM system_schema.indexes", "gone_idx"),
    ] {
        let body = cql_query(&mut s, q, CL_ONE)
            .unwrap_or_else(|e| panic!("node {} ({}) `{q}`: {e}", node.index, node.running));
        let listed = rows(&body).expect("rows");
        let names_it = |c: &Cell| c.as_deref() == Some(name.as_bytes());
        if listed.iter().flatten().any(names_it) {
            found.push(name.to_string());
        }
    }
    found
}

/// Log entries every shipped build keeps after a Raft snapshot
/// (`max_in_snapshot_log_to_keep`). A node that missed fewer replays them.
const KEPT_LOG_ENTRIES: usize = 1000;

/// Run an idempotent DDL on an OLD cluster whose leader may just have stopped.
///
/// A shipped build refuses DDL while it elects a leader and reconnects. That is
/// setup here, not the subject, so any refusal is retried within a bound, and
/// the first one is printed. Every statement passed in must be safe to repeat.
fn old_ddl(node: &Node, stream: &mut TcpStream, q: &str) {
    assert_ne!(
        node.running, "this build",
        "only an old build gets this retry"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut refusals = 0u32;
    while let Err(e) = cql_query(stream, q, CL_QUORUM) {
        assert!(
            std::time::Instant::now() < deadline,
            "setup: old node {} never took `{q}`: {e}\n{}",
            node.index,
            tail(&node.log(), 40)
        );
        refusals += 1;
        if refusals == 1 {
            eprintln!("setup: old node {} `{q}`: {e}", node.index);
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
}

/// Commit more DDL on `node`'s old cluster than a snapshot keeps in the log.
///
/// With a member down, a shipped build holds each DDL reply for about 5 s while
/// it waits for schema agreement, so one connection would need over 90 minutes.
/// Each connection alters a table of its own, so none waits on another.
fn outrun_the_kept_log(node: &Node) {
    const CONNECTIONS: usize = 20;
    let each = (KEPT_LOG_ENTRIES + 100) / CONNECTIONS;
    assert!(each * CONNECTIONS > KEPT_LOG_ENTRIES);
    std::thread::scope(|scope| {
        for table in 0..CONNECTIONS {
            scope.spawn(move || {
                let mut s = node.cql();
                for i in 0..each {
                    old_ddl(
                        node,
                        &mut s,
                        &format!("ALTER TABLE warm.t{table} WITH comment = 'c{i}'"),
                    );
                }
            });
        }
    });
}

/// Nested, so its tests carry `::slow::` in their names: PR CI leaves them out
/// and nightly-slow-tests.yml runs them.
#[cfg(feature = "slow-tests")]
mod dropped_objects {
    mod slow {
        use super::super::*;

        /// CL-107: an object the cluster dropped must not come back.
        ///
        /// Node 2 is down on the OLD build while a type and an index are dropped, and
        /// stays down until the log no longer holds the drops. It catches up from a
        /// snapshot, which never removes anything from its registry, so it enters the
        /// upgrade still holding both. This build replicates local objects the cluster
        /// lacks; it must tell these two from objects that never reached the cluster.
        #[test]
        fn upgrade_0_38_10_objects_dropped_while_a_node_was_down_stay_dropped() {
            let old = old_bin();
            let root = tempfile::tempdir().expect("root dir");
            let mut nodes = make_nodes(root.path(), 3);
            let rejoin_seed = nodes[1].ports.internode;
            for node in nodes.iter_mut() {
                node.start(&old, "0.38.10", &[]);
                node.wait_cql();
            }
            let mut s = nodes[0].cql();
            // DDL an old cluster takes before Raft runs on every member stays on the
            // members that applied it. This test needs a cluster that agrees, so warm
            // it up in a keyspace of its own until every member has a Raft snapshot.
            old_ddl(
        &nodes[0],
        &mut s,
        "CREATE KEYSPACE IF NOT EXISTS warm WITH replication = {'class':'SimpleStrategy','replication_factor':3}",
    );
            for i in 0..20 {
                old_ddl(
                    &nodes[0],
                    &mut s,
                    &format!("CREATE TABLE IF NOT EXISTS warm.t{i} (k int PRIMARY KEY)"),
                );
            }
            for node in &nodes {
                assert_raft_snapshot(node);
            }
            for q in schema(3) {
                old_ddl(&nodes[0], &mut s, &q);
            }
            wait_old_cluster_serves_schema(&nodes[0]);
            old_ddl(
                &nodes[0],
                &mut s,
                "CREATE TYPE IF NOT EXISTS upg.gone_type (a int)",
            );
            old_ddl(
                &nodes[0],
                &mut s,
                "CREATE INDEX IF NOT EXISTS gone_idx ON upg.kv (n)",
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            while nodes.iter().any(|n| lists_dropped_objects(n).len() != 2) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "setup: not every old node holds both objects: {:?}",
                    nodes.iter().map(lists_dropped_objects).collect::<Vec<_>>()
                );
                std::thread::sleep(std::time::Duration::from_millis(200));
            }

            nodes[2].stop("TERM");
            old_ddl(&nodes[0], &mut s, "DROP TYPE IF EXISTS upg.gone_type");
            old_ddl(&nodes[0], &mut s, "DROP INDEX IF EXISTS upg.gone_idx");
            outrun_the_kept_log(&nodes[0]);
            old_ddl(
                &nodes[0],
                &mut s,
                "CREATE TABLE IF NOT EXISTS upg.caught_up (k int PRIMARY KEY)",
            );
            drop(s);

            nodes[2].start(&old, "0.38.10", &[]);
            nodes[2].wait_cql();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while let Err(e) = cql_query(&mut nodes[2].cql(), "SELECT k FROM upg.caught_up", CL_ONE)
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "setup: old node 2 never caught up: {e}\n{}",
                    tail(&nodes[2].log(), 40)
                );
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
            assert_eq!(
                lists_dropped_objects(&nodes[2]),
                ["gone_type", "gone_idx"],
                "setup: node 2 must still hold both dropped objects, or this test proves nothing"
            );
            for node in &nodes[..2] {
                assert!(
                    lists_dropped_objects(node).is_empty(),
                    "setup: node {} applied the drops",
                    node.index
                );
            }

            nodes[0].seed = Some(rejoin_seed);
            for node in nodes.iter_mut() {
                node.stop("TERM");
            }
            for node in nodes.iter_mut() {
                node.start(&new_bin(), "this build", &[]);
            }
            for node in nodes.iter_mut() {
                node.wait_cql();
            }
            let watch_until = std::time::Instant::now() + std::time::Duration::from_secs(45);
            while std::time::Instant::now() < watch_until {
                for node in &nodes[..2] {
                    let back = lists_dropped_objects(node);
                    assert!(
                        back.is_empty(),
                        "node {} (this build) got back {back:?}, dropped before the upgrade:\n{}",
                        node.index,
                        tail(&node.log(), 40)
                    );
                }
                std::thread::sleep(std::time::Duration::from_millis(500));
            }
            // Not merely slow: node 2 compared, asked, and left both alone.
            let log = nodes[2].log();
            for object in ["type upg.gone_type", "index upg.kv.gone_idx"] {
                assert!(
                    log.lines()
                        .any(|l| l.contains("an object the cluster dropped") && l.contains(object)),
                    "node 2 never reported leaving `{object}` alone:\n{}",
                    tail(&log, 60)
                );
            }
        }
    }
}
