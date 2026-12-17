//! A read of part of a partition costs what that part costs (t_321e923b,
//! t_bf4cbd1e).
//!
//! `WHERE pk = ? AND ck >= ? AND ck < ?` read the whole partition and dropped
//! the rows outside the range, and so did an `fts_match` with more than 16
//! hits in one partition. A table kept in one partition (the task board) made
//! each such query cost the whole table.
//!
//! Each case runs through the router over a 1,000 row and a 10,000 row
//! partition that live only in SSTables, after the node is shut down and
//! opened again. The query returns the same number of rows from both. The
//! cost is counted, not timed: the bytes allocated while the query runs (every
//! row decoded is allocated, on the coordinator and, with three nodes in this
//! process, on every replica) and the reads of SSTable data blocks. A read
//! bounded by its range costs about the same on both; a read of the partition
//! costs ten times more on the larger one.
//!
//! Every result is also compared with the same rows picked out of a full read
//! of the partition, and the full read with what was written.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;
use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cluster::coordinator::ClusterCoordinator;
use ferrosa_cluster::raft::handlers::{
    FulltextSearchHandler, FulltextSearchScoredHandler, ReadRequestHandler,
};
use ferrosa_cluster::raft::{NodeInfo, NodeState};
use ferrosa_cluster::ring::TokenRing;
use ferrosa_cluster::WritePath;
use ferrosa_cql::ast::Statement;
use ferrosa_cql::router::{route, route_select_raw, RequestContext, SharedState};
use ferrosa_cql::types::CqlValue;
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::HandlerRegistry;
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_storage::{StorageEngine, TableId};

// --- counts every byte allocated in this test binary while armed ---
struct CountingAlloc;
static ARMED: AtomicBool = AtomicBool::new(false);
static ALLOCATED: AtomicU64 = AtomicU64::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ARMED.load(Ordering::Relaxed) {
            ALLOCATED.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

const KS: &str = "part";
const TABLES: [&str; 3] = ["t", "two", "docs"];
const SMALL: i32 = 1_000;
const LARGE: i32 = 10_000;
/// Length of `v`.
const VALUE_LEN: usize = 256;
/// What a cost may grow by besides doubling: one 64 KiB block.
const BLOCK: u64 = 64 * 1024;
/// What the block reads may grow by besides doubling: those of one row.
const SPARE_BLOCK_READS: u64 = 12;

/// How often an SSTable data block was read since this process started, whether
/// the block cache had it (opening a node loads them) or not. Every node here
/// shares the cache. Decoding one row takes about 12 reads, so this counts rows.
fn block_reads() -> u64 {
    let mut metrics = String::new();
    ferrosa_sstable::resident_cache::render_data_cache_metrics(&mut metrics);
    let counter = |name: &str| -> u64 {
        metrics
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .expect("the block cache exists once an SSTable is open")
            .trim()
            .parse()
            .expect("a count")
    };
    counter("ferrosa_sstable_data_cache_hits_total ")
        + counter("ferrosa_sstable_data_cache_misses_total ")
}

#[derive(Clone, Copy, Debug)]
struct Cost {
    allocated: u64,
    block_reads: u64,
}

/// `v` of row `ck`: a fixed pseudo-random text, different for every version.
fn value(ck: i32, version: u64) -> String {
    let mut x = (ck as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (version << 56);
    let mut out = String::with_capacity(VALUE_LEN);
    while out.len() < VALUE_LEN {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push_str(&format!("{x:016x}"));
    }
    out
}

fn superuser() -> AuthContext {
    AuthContext {
        role: "cassandra".into(),
        is_superuser: true,
        must_change_password: false,
    }
}

fn context<'a>(
    auth: &'a AuthContext,
    ks: &'a Option<String>,
    consistency: ConsistencyLevel,
) -> RequestContext<'a> {
    RequestContext {
        auth,
        current_keyspace: ks,
        consistency,
        serial_consistency: None,
        paging: ferrosa_cql::paging::PagingParams {
            page_size: None,
            paging_state: None,
        },
        client_address: "127.0.0.1:40000".into(),
        protocol_version: 4,
    }
}

async fn exec(state: &SharedState, cql: &str) {
    let (auth, ks) = (superuser(), Some(KS.to_string()));
    let ctx = context(&auth, &ks, ConsistencyLevel::One);
    route(state, &ctx, ferrosa_cql::parser::parse(cql).unwrap())
        .await
        .unwrap_or_else(|e| panic!("{cql}: {e}"));
}

type Rows = Vec<(i32, String)>;

async fn select(state: &SharedState, cql: &str, cl: ConsistencyLevel) -> Result<Rows, String> {
    let (auth, ks) = (superuser(), Some(KS.to_string()));
    let ctx = context(&auth, &ks, cl);
    let Statement::Select(stmt) = ferrosa_cql::parser::parse(cql).unwrap() else {
        panic!("not a SELECT: {cql}");
    };
    let result = route_select_raw(state, &ctx, &stmt)
        .await
        .map_err(|e| format!("{e}"))?;
    Ok(result
        .rows
        .into_iter()
        .map(|row| match (&row[0], &row[1]) {
            (Some(CqlValue::Int(ck)), Some(CqlValue::Text(v))) => (*ck, v.to_string()),
            other => panic!("{cql}: expected (int, text), got {other:?}"),
        })
        .collect())
}

/// Open a node over `dir`, with the schema a previous run left there.
fn open(dir: &Path) -> Arc<SharedState> {
    let state = ferrosa_cql::test_util::standalone_for_test_with_flush_threshold(dir, 1 << 30);
    let saved = ferrosa_storage::schema_snapshot::SchemaSnapshotStore::new(dir)
        .load()
        .expect("read the schema snapshot");
    if let Some(snapshot) = saved {
        state.schema.apply_snapshot(snapshot).expect("apply schema");
        for table in state.schema.snapshot().tables.values() {
            if !ferrosa_schema::is_system_keyspace(&table.keyspace) {
                state
                    .engine
                    .register_table(table.to_storage_schema())
                    .expect("register table");
            }
        }
        restore_indexes(&state);
    }
    state
}

/// Rebuild the indexes the schema lists, as node startup does.
fn restore_indexes(state: &SharedState) {
    let partition_keys = state
        .schema
        .snapshot()
        .tables
        .values()
        .map(|t| (TableId::new(&t.keyspace, &t.name), t.partition_key.clone()))
        .collect();
    let reloaded = state
        .engine
        .reload_indexes_from_system_schema(&partition_keys)
        .expect("reload indexes");
    assert_eq!(reloaded.failed, 0, "every saved index must be restored");
    ferrosa_cluster::system_table_loader::SystemTableLoader::new(state.engine.clone())
        .replay_indexes_into_schema(&state.schema)
        .expect("replay indexes into the schema");
}

/// Fails unless every row of the tables is in SSTables and none in memory.
fn assert_on_disk(state: &SharedState) {
    for table in TABLES {
        let id = TableId::new(KS, table);
        assert_eq!(
            state.engine.memtable_size(&id),
            0,
            "{table}: rows in memory"
        );
        assert!(state.engine.sstable_count(&id) > 0, "{table}: no SSTables");
    }
}

fn shut_down(state: Arc<SharedState>) {
    state.engine.shutdown().expect("shutdown");
}

/// 40 rows of either size, spread over the partition.
fn is_hit(ck: i32, rows: i32) -> bool {
    ck % (rows / 40) == 0
}

/// Rows `0..rows` in one SSTable; in a second one, rows 0, 1 and `mid + 1` deleted,
/// row `mid + 2` overwritten, and rows `mid + 10 .. mid + 13` deleted as a range.
/// Returns what the partition holds.
async fn write_partition(state: &SharedState, rows: i32) -> BTreeMap<i32, String> {
    let mut model = BTreeMap::new();
    for cql in [
        "CREATE KEYSPACE part WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': 3}",
        "CREATE TABLE part.t (pk int, ck int, v text, PRIMARY KEY (pk, ck))",
        "CREATE TABLE part.two (pk int, a int, ck int, v text, PRIMARY KEY (pk, a, ck))",
        "CREATE TABLE part.docs (pk int, ck int, v text, body text, PRIMARY KEY (pk, ck))",
        "CREATE INDEX docs_fts ON part.docs (body) USING 'fulltext'",
    ] {
        exec(state, cql).await;
    }
    for ck in 0..rows {
        let v = value(ck, 0);
        let a = ck % 2;
        let body = if is_hit(ck, rows) { "needle" } else { "filler" };
        for cql in [
            format!("INSERT INTO part.t (pk, ck, v) VALUES (0, {ck}, '{v}')"),
            format!("INSERT INTO part.two (pk, a, ck, v) VALUES (0, {a}, {ck}, '{v}')"),
            format!("INSERT INTO part.docs (pk, ck, v, body) VALUES (0, {ck}, '{v}', '{body}')"),
        ] {
            exec(state, &cql).await;
        }
        model.insert(ck, v);
    }
    flush(state);
    let mid = rows / 2;
    let newer = value(mid + 2, 1);
    for cql in [
        "DELETE FROM part.t WHERE pk = 0 AND ck = 0".to_string(),
        "DELETE FROM part.t WHERE pk = 0 AND ck = 1".to_string(),
        format!("DELETE FROM part.t WHERE pk = 0 AND ck = {}", mid + 1),
        format!(
            "INSERT INTO part.t (pk, ck, v) VALUES (0, {}, '{newer}')",
            mid + 2
        ),
        format!(
            "DELETE FROM part.t WHERE pk = 0 AND ck >= {} AND ck < {}",
            mid + 10,
            mid + 13
        ),
    ] {
        exec(state, &cql).await;
    }
    model.retain(|ck, _| ![0, 1, mid + 1].contains(ck));
    model.insert(mid + 2, newer);
    model.retain(|ck, _| !(mid + 10..mid + 13).contains(ck));
    flush(state);
    model
}

fn flush(state: &SharedState) {
    for table in TABLES {
        state
            .engine
            .flush(&TableId::new(KS, table))
            .unwrap_or_else(|e| panic!("flush {table}: {e}"));
    }
}

/// A SELECT of a fixed number of rows, for a partition of `n` rows with middle
/// `m`, and the same rows picked from a full read.
struct Case {
    name: &'static str,
    cql: fn(n: i32, m: i32) -> String,
    keep: fn(ck: i32, n: i32, m: i32) -> bool,
    descending: bool,
    limit: usize,
}

const ALL: usize = usize::MAX;

fn forward_cases() -> Vec<Case> {
    vec![
        Case {
            name: "exact row",
            cql: |_, m| format!("SELECT ck, v FROM part.t WHERE pk = 0 AND ck = {m}"),
            keep: |ck, _, m| ck == m,
            descending: false,
            limit: ALL,
        },
        Case {
            name: ">= and <",
            cql: |_, m| {
                let end = m + 20;
                format!("SELECT ck, v FROM part.t WHERE pk = 0 AND ck >= {m} AND ck < {end}")
            },
            keep: |ck, _, m| ck >= m && ck < m + 20,
            descending: false,
            limit: ALL,
        },
        Case {
            name: "> and <=",
            cql: |_, m| {
                let end = m + 20;
                format!("SELECT ck, v FROM part.t WHERE pk = 0 AND ck > {m} AND ck <= {end}")
            },
            keep: |ck, _, m| ck > m && ck <= m + 20,
            descending: false,
            limit: ALL,
        },
        Case {
            name: ">= to the end",
            cql: |n, _| format!("SELECT ck, v FROM part.t WHERE pk = 0 AND ck >= {}", n - 20),
            keep: |ck, n, _| ck >= n - 20,
            descending: false,
            limit: ALL,
        },
        Case {
            name: "< from the start",
            cql: |_, _| "SELECT ck, v FROM part.t WHERE pk = 0 AND ck < 20".to_string(),
            keep: |ck, _, _| ck < 20,
            descending: false,
            limit: ALL,
        },
        Case {
            name: "range of the second clustering column",
            cql: |_, m| {
                let end = m + 20;
                format!(
                    "SELECT ck, v FROM part.two \
                     WHERE pk = 0 AND a = 0 AND ck >= {m} AND ck < {end}"
                )
            },
            keep: |ck, _, m| ck % 2 == 0 && ck >= m && ck < m + 20,
            descending: false,
            limit: ALL,
        },
    ]
}

fn reverse_and_limited_cases() -> Vec<Case> {
    vec![
        Case {
            name: "range in reverse",
            cql: |_, m| {
                let end = m + 20;
                format!(
                    "SELECT ck, v FROM part.t WHERE pk = 0 AND ck >= {m} AND ck < {end} \
                     ORDER BY ck DESC"
                )
            },
            keep: |ck, _, m| ck >= m && ck < m + 20,
            descending: true,
            limit: ALL,
        },
        Case {
            name: "last rows in reverse",
            cql: |_, _| {
                "SELECT ck, v FROM part.t WHERE pk = 0 ORDER BY ck DESC LIMIT 20".to_string()
            },
            keep: |_, _, _| true,
            descending: true,
            limit: 20,
        },
        Case {
            name: "limit over a deleted start",
            cql: |_, _| "SELECT ck, v FROM part.t WHERE pk = 0 LIMIT 2".to_string(),
            keep: |_, _, _| true,
            descending: false,
            limit: 2,
        },
        Case {
            name: "> with a limit over a deleted row",
            cql: |_, m| format!("SELECT ck, v FROM part.t WHERE pk = 0 AND ck > {m} LIMIT 2"),
            keep: |ck, _, m| ck > m,
            descending: false,
            limit: 2,
        },
        Case {
            name: "limit counted from deleted rows",
            cql: |_, m| {
                let start = m + 10;
                format!("SELECT ck, v FROM part.t WHERE pk = 0 AND ck >= {start} LIMIT 2")
            },
            keep: |ck, _, m| ck >= m + 10,
            descending: false,
            limit: 2,
        },
    ]
}

fn range_cases() -> Vec<Case> {
    let mut cases = forward_cases();
    cases.extend(reverse_and_limited_cases());
    cases
}

fn fulltext_cases() -> Vec<Case> {
    vec![Case {
        name: "40 full-text hits",
        cql: |_, _| {
            "SELECT ck, v FROM part.docs WHERE body = fts_match('needle') LIMIT 100".to_string()
        },
        keep: |ck, n, _| is_hit(ck, n),
        descending: false,
        limit: ALL,
    }]
}

/// The rows `case` must return, picked from a full read of its partition.
async fn expected(node: &Node, case: &Case, rows: i32, model: &BTreeMap<i32, String>) -> Rows {
    let mid = rows / 2;
    let cql = (case.cql)(rows, mid);
    let table = ["part.two", "part.docs", "part.t"]
        .into_iter()
        .find(|t| cql.contains(&format!("{t} ")))
        .expect("a known table");
    let mut full = select(
        &node.state,
        &format!("SELECT ck, v FROM {table} WHERE pk = 0"),
        node.consistency,
    )
    .await
    .expect("full read");
    full.sort();
    if table == "part.t" {
        let written: Rows = model.clone().into_iter().collect();
        assert!(
            full == written,
            "{table}: the full read is not what was written"
        );
    } else {
        assert_eq!(full.len(), rows as usize, "{table}: the full read");
    }
    full.retain(|(ck, _)| (case.keep)(*ck, rows, mid));
    if case.descending {
        full.reverse();
    }
    full.truncate(case.limit);
    full
}

/// The node a query is sent to, and the replicas it reads from.
struct Node {
    state: Arc<SharedState>,
    consistency: ConsistencyLevel,
    servers: Vec<(Arc<RpcServer>, Arc<SharedState>)>,
}

impl Node {
    /// The coordinator goes first, so its connections are closed when the
    /// replicas wait for theirs to drain.
    async fn stop(self) {
        shut_down(self.state);
        for (server, state) in self.servers {
            server.shutdown(std::time::Duration::from_secs(2)).await;
            shut_down(state);
        }
    }
}

/// Run `case` on `node`; the cost, or what is wrong with the result.
async fn measure(
    node: &Node,
    case: &Case,
    rows: i32,
    model: &BTreeMap<i32, String>,
) -> Result<Cost, String> {
    let cql = (case.cql)(rows, rows / 2);
    let before = block_reads();
    ALLOCATED.store(0, Ordering::SeqCst);
    ARMED.store(true, Ordering::SeqCst);
    let got = select(&node.state, &cql, node.consistency).await;
    ARMED.store(false, Ordering::SeqCst);
    let cost = Cost {
        allocated: ALLOCATED.load(Ordering::SeqCst),
        block_reads: block_reads() - before,
    };
    let mut got = got.map_err(|e| format!("{rows} rows: {e}"))?;
    if cql.contains("fts_match") {
        // Equal scores: the order between them is not part of the contract.
        got.sort();
    }
    let want = expected(node, case, rows, model).await;
    if got != want {
        let keys = |r: &Rows| r.iter().map(|(ck, _)| *ck).collect::<Vec<_>>();
        return Err(format!(
            "{rows} rows: returned {:?}, a full read has {:?}",
            keys(&got),
            keys(&want)
        ));
    }
    Ok(cost)
}

/// Compare the costs of `case` at both sizes, adding what is wrong to
/// `failures`.
fn judge(
    case: &Case,
    small: Result<Cost, String>,
    large: Result<Cost, String>,
    failures: &mut Vec<String>,
) {
    let (small, large) = match (small, large) {
        (Ok(small), Ok(large)) => (small, large),
        (small, large) => {
            for error in [small.err(), large.err()].into_iter().flatten() {
                failures.push(format!("{}: {error}", case.name));
            }
            return;
        }
    };
    eprintln!(
        "{}: {SMALL} rows {small:?}, {LARGE} rows {large:?}",
        case.name
    );
    let grew = |small: u64, large: u64| large > 2 * small + BLOCK;
    if grew(small.allocated, large.allocated) {
        failures.push(format!(
            "{}: allocated {} B over {SMALL} rows and {} B over {LARGE}",
            case.name, small.allocated, large.allocated
        ));
    }
    if large.block_reads > 2 * small.block_reads + SPARE_BLOCK_READS {
        failures.push(format!(
            "{}: {} block reads over {SMALL} rows and {} over {LARGE}",
            case.name, small.block_reads, large.block_reads
        ));
    }
}

/// One partition size: a data directory per node, and what the partition holds.
struct Seeded {
    rows: i32,
    dirs: Vec<tempfile::TempDir>,
    model: BTreeMap<i32, String>,
}

async fn seed(rows: i32, nodes: usize) -> Seeded {
    let mut dirs = Vec::new();
    let mut model = BTreeMap::new();
    for _ in 0..nodes {
        let dir = tempfile::tempdir().unwrap();
        let state = open(dir.path());
        model = write_partition(&state, rows).await;
        shut_down(state);
        dirs.push(dir);
    }
    Seeded { rows, dirs, model }
}

/// Run every case against both partition sizes. Each case starts from freshly
/// opened nodes, so nothing it reads is already in memory.
async fn check(cases: Vec<Case>, nodes: usize) {
    let sizes = [seed(SMALL, nodes).await, seed(LARGE, nodes).await];
    let mut failures = Vec::new();
    for case in &cases {
        let mut costs = Vec::new();
        for size in &sizes {
            let node = start(&size.dirs).await;
            costs.push(measure(&node, case, size.rows, &size.model).await);
            node.stop().await;
        }
        let large = costs.pop().expect("large");
        let small = costs.pop().expect("small");
        judge(case, small, large, &mut failures);
    }
    assert!(
        failures.is_empty(),
        "{} failures over {} queries on {nodes} node(s):\n  {}",
        failures.len(),
        cases.len(),
        failures.join("\n  ")
    );
}

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: (uuid::Uuid, std::net::SocketAddr)) {}
    fn on_peer_disconnected(&self, _peer: (uuid::Uuid, std::net::SocketAddr)) {}
    fn on_peer_suspected(&self, _peer: (uuid::Uuid, std::net::SocketAddr)) {}
    fn on_peer_recovered(&self, _peer_id: uuid::Uuid) {}
    fn on_peer_failed(&self, _peer_id: uuid::Uuid) {}
}

fn net_config() -> NetConfig {
    NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    }
}

fn ring_node(host_id: uuid::Uuid, addr: &str) -> NodeInfo {
    NodeInfo {
        host_id,
        addr: addr.to_string(),
        data_center: "dc1".to_string(),
        rack: "rack1".to_string(),
        state: NodeState::Normal,
        cql_broadcast: None,
    }
}

/// Serve reads of `engine` with the production handlers.
async fn serve(engine: Arc<StorageEngine>) -> (uuid::Uuid, String, Arc<RpcServer>) {
    let registry = Arc::new(HandlerRegistry::new());
    let reads = Arc::new(ReadRequestHandler::new(engine.clone()));
    registry.register(MsgType::ReadRequest, reads.clone());
    registry.register(MsgType::PartitionSuffixReadRequest, reads);
    registry.register(
        MsgType::FulltextSearchRequest,
        Arc::new(FulltextSearchHandler::new(engine.clone())),
    );
    registry.register(
        MsgType::FulltextSearchScoredRequest,
        Arc::new(FulltextSearchScoredHandler::new(engine)),
    );
    let host = uuid::Uuid::new_v4();
    let server = Arc::new(RpcServer::new(net_config(), host, registry));
    let addr = server.start_and_get_addr().await.unwrap().to_string();
    (host, addr, server)
}

/// Open a node over each of `dirs`. With more than one, the first coordinates
/// QUORUM reads over all of them, each holding a replica of every partition.
async fn start(dirs: &[tempfile::TempDir]) -> Node {
    let state = open(dirs[0].path());
    assert_on_disk(&state);
    if dirs.len() == 1 {
        return Node {
            state,
            consistency: ConsistencyLevel::One,
            servers: Vec::new(),
        };
    }
    let local = uuid::Uuid::new_v4();
    let peers = Arc::new(PeerManager::new(
        Arc::new(net_config()),
        local,
        Arc::new(NoopListener),
    ));
    let mut ring = TokenRing::new();
    ring.add_node(1, ring_node(local, "127.0.0.1:1"));
    ring.assign_tokens(1, &[i64::MIN / 2]);
    let mut servers = Vec::new();
    for (i, dir) in dirs.iter().enumerate().skip(1) {
        let replica = open(dir.path());
        assert_on_disk(&replica);
        let (host, addr, server) = serve(replica.engine.clone()).await;
        let id = i as u64 + 1;
        ring.add_node(id, ring_node(host, &addr));
        ring.assign_tokens(id, &[(i as i64 - 1) * (i64::MAX / 2)]);
        peers.ensure_peer(host, &addr).await.unwrap();
        servers.push((server, replica));
    }
    let coordinator = ClusterCoordinator::new(
        Arc::new(ArcSwap::from_pointee(ring)),
        peers,
        1,
        state.engine.clone(),
        dirs.len(),
        ConsistencyLevel::Quorum,
    );
    state
        .write_path
        .store(Arc::new(WritePath::cluster(Arc::new(coordinator))));
    Node {
        state,
        consistency: ConsistencyLevel::Quorum,
        servers,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn a_clustering_range_costs_its_rows_on_one_node() {
    check(range_cases(), 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn a_clustering_range_costs_its_rows_on_three_nodes() {
    check(range_cases(), 3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn full_text_hits_cost_their_rows_on_one_node() {
    check(fulltext_cases(), 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn full_text_hits_cost_their_rows_on_three_nodes() {
    check(fulltext_cases(), 3).await;
}
