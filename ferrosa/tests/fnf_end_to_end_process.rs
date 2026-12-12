//! `fnf` tables end to end, on a real `ferrosa` node process over the CQL wire.
//!
//! The claim under test: **`fnf` is swappable for BTI.** A table stored as `fnf`
//! answers every query exactly as the same table stored as BTI does. So each
//! test keeps two tables with the same schema and the same writes, one `fnf`
//! and one BTI, and compares what they return: after the rows reach SSTables,
//! after deletes and overwrites, and after the node is killed and restarted.
//! BTI is the oracle.
//!
//! The format on disk is checked from the bytes: an `fnf` `Data.db` starts with
//! the `fnf` magic, a BTI one does not. A test that compared answers without
//! this would pass with both tables stored as BTI.
//!
//! * `an_fnf_table_answers_as_its_bti_twin_across_flush_and_restart`: the
//!   table option, with a local `file://` object store so the upload path runs.
//! * `a_node_whose_default_is_fnf_stores_every_table_as_fnf_and_restarts`:
//!   the node default. Every table that names no format is written as `fnf`,
//!   the node comes back up from those files, and so does a node whose
//!   default is BTI.
//! * `a_three_node_cluster_stores_an_fnf_table_as_fnf_on_every_replica`:
//!   three nodes at replication factor three. The table is created through
//!   the cluster feature gate, every node stores its replica as `fnf`, and a
//!   killed and restarted node answers as the others do.

mod common;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use common::ports::PortAllocator;
use ferrosa_cql::client::CqlClient;
use ferrosa_sstable::fnf::{sniff_format, SstableFormat};

const PARTITIONS: i32 = 60;
const ROWS_PER_PARTITION: i32 = 8;
const READY: Duration = Duration::from_secs(120);
const FLUSH_WAIT: Duration = Duration::from_secs(90);

// ── node process ──────────────────────────────────────────────────────────────

#[derive(Clone, Copy)]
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

/// One allocator for every test of this binary: the tests run at once in
/// one process, and an allocator each would hand out the same ports.
fn alloc_ports() -> Ports {
    static ALLOCATOR: std::sync::OnceLock<std::sync::Mutex<PortAllocator>> =
        std::sync::OnceLock::new();
    let mut alloc = ALLOCATOR
        .get_or_init(|| std::sync::Mutex::new(PortAllocator::new()))
        .lock()
        .expect("the port allocator lock");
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
    data_dir: PathBuf,
    ports: Ports,
    child: Child,
}

impl Node {
    fn log_tail(&self, lines: usize) -> String {
        let log = std::fs::read_to_string(self.data_dir.join("node.log")).unwrap_or_default();
        let all: Vec<&str> = log.lines().collect();
        all[all.len().saturating_sub(lines)..].join("\n")
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Start one single-node `ferrosa` process on `data_dir`. `extra_env` is
/// applied last. The log is appended to, so a restart keeps the first run's.
fn spawn_node(data_dir: &Path, ports: Ports, name: &str, extra_env: &[(&str, &str)]) -> Node {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(data_dir.join("node.log"))
        .expect("open node log");
    let stderr = log.try_clone().expect("clone log handle");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ferrosa"));
    cmd.env("RUST_MIN_STACK", "33554432")
        .env("RUST_LOG", "info")
        .env("FERROSA_AUTH_ENABLED", "false")
        .env("FERROSA_DATA_DIR", data_dir)
        .env("FERROSA_CLUSTER_NAME", name)
        .env("FERROSA_HOST_ID", "11111111-1111-1111-1111-111111111111")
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
        .env("FERROSA_FLUSH_INTERVAL_SECS", "1")
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(stderr));
    for (key, value) in extra_env {
        cmd.env(key, value);
    }
    Node {
        data_dir: data_dir.to_path_buf(),
        ports,
        child: cmd.spawn().expect("spawn ferrosa node"),
    }
}

fn http_get(addr: SocketAddr, path: &str) -> Result<String, String> {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(2))
        .map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(|e| e.to_string())?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )
    .map_err(|e| e.to_string())?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).map_err(|e| e.to_string())?;
    Ok(raw)
}

fn wait_ready(node: &mut Node) {
    let addr: SocketAddr = format!("127.0.0.1:{}", node.ports.web).parse().unwrap();
    let deadline = Instant::now() + READY;
    let mut last = String::new();
    while Instant::now() < deadline {
        if let Ok(Some(status)) = node.child.try_wait() {
            panic!(
                "the node exited ({status}) before it was ready\n=== log tail ===\n{}",
                node.log_tail(80)
            );
        }
        if let Ok(body) = http_get(addr, "/readyz") {
            if body.contains("\"ready\":true") {
                return;
            }
            last = body;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    panic!(
        "the node was not ready within {READY:?}; last /readyz: {last}\n=== log tail ===\n{}",
        node.log_tail(80)
    );
}

// ── files ─────────────────────────────────────────────────────────────────────

/// Every `Data.db` under `root` whose path contains `needle`.
fn data_files(root: &Path, needle: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    // Bounded by the directory tree of one test's temp dir.
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            // `.sstable-staging/` holds files still being written.
            let hidden = entry.file_name().to_string_lossy().starts_with('.');
            if hidden {
                continue;
            }
            if path.is_dir() {
                pending.push(path);
            } else if path.to_string_lossy().ends_with("Data.db")
                && path.to_string_lossy().contains(needle)
            {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

fn format_of(path: &Path) -> SstableFormat {
    use std::io::Read;
    let mut magic = [0u8; 8];
    std::fs::File::open(path)
        .and_then(|mut file| file.read_exact(&mut magic))
        .unwrap_or_else(|e| panic!("read the first bytes of {}: {e}", path.display()));
    sniff_format(&magic)
}

/// Wait until `root` holds a data file for `needle`, then return the format of
/// each one found.
fn wait_for_data_files(root: &Path, needle: &str, node: &Node) -> Vec<SstableFormat> {
    let deadline = Instant::now() + FLUSH_WAIT;
    while Instant::now() < deadline {
        let files = data_files(root, needle);
        if !files.is_empty() {
            return files.iter().map(|file| format_of(file)).collect();
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    panic!(
        "no Data.db for {needle} under {} within {FLUSH_WAIT:?}\n=== log tail ===\n{}",
        root.display(),
        node.log_tail(60)
    );
}

// ── CQL ───────────────────────────────────────────────────────────────────────

/// A CQL connection and the consistency level its statements run at.
struct Session {
    client: CqlClient,
    /// QUORUM when set, else ONE. A cluster test writes and reads at QUORUM
    /// so that what it reads is what it wrote, whichever replica answers.
    quorum: bool,
}

impl Session {
    async fn ask(
        &mut self,
        cql: &str,
    ) -> Result<ferrosa_cql::client::QueryResult, ferrosa_cql::error::CqlError> {
        if self.quorum {
            self.client.query_quorum(cql).await
        } else {
            self.client.query(cql).await
        }
    }
}

async fn connect(node: &Node) -> Session {
    let client = CqlClient::connect(format!("127.0.0.1:{}", node.ports.cql).parse().unwrap())
        .await
        .expect("CQL handshake");
    Session {
        client,
        quorum: false,
    }
}

async fn run(client: &mut Session, cql: &str) {
    client
        .ask(cql)
        .await
        .unwrap_or_else(|e| panic!("{cql}: {e:?}"));
}

/// Runs a statement a forming cluster may not accept yet, until it does.
async fn run_until_accepted(client: &mut Session, cql: &str, budget: Duration, node: &Node) {
    let deadline = Instant::now() + budget;
    loop {
        match client.ask(cql).await {
            Ok(_) => return,
            Err(error) => assert!(
                Instant::now() < deadline,
                "{cql} was not accepted within {budget:?}; last error: {error:?}\n{}",
                node.log_tail(60)
            ),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

type Rows = Vec<Vec<Option<Vec<u8>>>>;

async fn rows(client: &mut Session, cql: &str) -> Rows {
    let result = client
        .ask(cql)
        .await
        .unwrap_or_else(|e| panic!("{cql}: {e:?}"));
    result.rows.into_iter().map(|row| row.columns).collect()
}

/// The queries both tables must answer alike. `{t}` is the table.
const QUERIES: &[&str] = &[
    "SELECT k, c, v, n FROM {t} WHERE k = 0",
    "SELECT k, c, v, n FROM {t} WHERE k = 7",
    "SELECT k, c, v, n FROM {t} WHERE k = 7 AND c = 3",
    "SELECT k, c, v, n FROM {t} WHERE k = 7 AND c >= 2 AND c < 6",
    "SELECT k, c, v, n FROM {t} WHERE k = 7 ORDER BY c DESC LIMIT 3",
    "SELECT k, c, v, n FROM {t} WHERE k = 11",
    "SELECT k, c, v, n FROM {t} WHERE k = 12 AND c = 4",
    "SELECT k, c, v, n FROM {t} WHERE k = 13",
    "SELECT k, c, v, n FROM {t} WHERE k = 59",
    "SELECT k, c, v, n FROM {t} WHERE k = 1000",
    "SELECT v FROM {t} WHERE k = 30 AND c = 0",
    "SELECT count(*) FROM {t}",
];

/// Assert that the `fnf` table and its BTI twin answer every query alike, and
/// that the answers are not empty by accident.
async fn assert_twins_agree(client: &mut Session, fnf: &str, bti: &str, when: &str) {
    for query in QUERIES {
        let from_fnf = rows(client, &query.replace("{t}", fnf)).await;
        let from_bti = rows(client, &query.replace("{t}", bti)).await;
        assert_eq!(
            from_fnf, from_bti,
            "{when}: `{query}` differs between the fnf table and the BTI table"
        );
    }
    let all = rows(client, &format!("SELECT k, c, v, n FROM {fnf}")).await;
    let mut sorted_fnf = all.clone();
    sorted_fnf.sort();
    let mut sorted_bti = rows(client, &format!("SELECT k, c, v, n FROM {bti}")).await;
    sorted_bti.sort();
    assert_eq!(sorted_fnf, sorted_bti, "{when}: full scans differ");
    assert!(
        all.len() > (PARTITIONS * ROWS_PER_PARTITION) as usize / 2,
        "{when}: the scan returned {} rows; the tables are not populated",
        all.len()
    );
    let one = rows(
        client,
        &format!("SELECT v FROM {fnf} WHERE k = 30 AND c = 0"),
    )
    .await;
    assert_eq!(
        one,
        vec![vec![Some(value(30, 0).into_bytes())]],
        "{when}: a known row reads back wrong from the fnf table"
    );
}

/// A value long enough that a partition spans more than one frame.
fn value(k: i32, c: i32) -> String {
    format!("{k}-{c}-").repeat(900)
}

async fn create_twins(client: &mut Session, ks: &str, fnf_option: &str) {
    run(
        client,
        &format!(
            "CREATE KEYSPACE {ks} WITH REPLICATION = \
             {{'class': 'SimpleStrategy', 'replication_factor': '1'}}"
        ),
    )
    .await;
    create_twin_tables(client, ks, fnf_option).await;
}

async fn create_twin_tables(client: &mut Session, ks: &str, fnf_option: &str) {
    let columns = "(k int, c int, v text, n bigint, PRIMARY KEY (k, c))";
    run(
        client,
        &format!("CREATE TABLE {ks}.native {columns}{fnf_option}"),
    )
    .await;
    run(
        client,
        &format!("CREATE TABLE {ks}.classic {columns} WITH sstable_format = 'bti'"),
    )
    .await;
}

async fn write_rows(client: &mut Session, ks: &str) {
    for table in ["native", "classic"] {
        for k in 0..PARTITIONS {
            for c in 0..ROWS_PER_PARTITION {
                run(
                    client,
                    &format!(
                        "INSERT INTO {ks}.{table} (k, c, v, n) VALUES ({k}, {c}, '{}', {})",
                        value(k, c),
                        i64::from(k) * 1000 + i64::from(c)
                    ),
                )
                .await;
            }
        }
    }
}

/// Deletes and overwrites, so the second generation of files shadows the first.
async fn change_rows(client: &mut Session, ks: &str) {
    for table in ["native", "classic"] {
        for cql in [
            format!("DELETE FROM {ks}.{table} WHERE k = 11"),
            format!("DELETE FROM {ks}.{table} WHERE k = 12 AND c = 4"),
            format!("UPDATE {ks}.{table} SET v = 'rewritten', n = -1 WHERE k = 13 AND c = 2"),
            format!("DELETE v FROM {ks}.{table} WHERE k = 13 AND c = 5"),
            format!("INSERT INTO {ks}.{table} (k, c, v, n) VALUES (13, 99, 'added', 99)"),
        ] {
            run(client, &cql).await;
        }
    }
}

/// Write, flush, change, flush, and check the twins agree at each step. Returns
/// once both generations of both tables are in SSTables.
async fn exercise(node: &Node, ks: &str, fnf_option: &str) {
    let mut client = connect(node).await;
    create_twins(&mut client, ks, fnf_option).await;
    write_rows(&mut client, ks).await;
    let (fnf, bti) = (format!("{ks}.native"), format!("{ks}.classic"));
    assert_twins_agree(&mut client, &fnf, &bti, "before any flush").await;

    let sstables = node.data_dir.join("sstables");
    let native = wait_for_data_files(&sstables, &format!("{ks}.native"), node);
    let classic = wait_for_data_files(&sstables, &format!("{ks}.classic"), node);
    assert!(
        native.iter().all(|format| *format == SstableFormat::Fnf),
        "the fnf table's data files are {native:?}"
    );
    assert!(
        classic.iter().all(|format| *format == SstableFormat::Bti),
        "the BTI table's data files are {classic:?}"
    );
    assert_twins_agree(&mut client, &fnf, &bti, "after the first flush").await;

    change_rows(&mut client, ks).await;
    assert_twins_agree(&mut client, &fnf, &bti, "after deletes and overwrites").await;
    // Let the changes reach a second generation of files.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_twins_agree(&mut client, &fnf, &bti, "after the second flush").await;
}

// ── the tests ─────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_fnf_table_answers_as_its_bti_twin_across_flush_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let store_dir = dir.path().join("store");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&store_dir).unwrap();
    let store = store_dir.to_string_lossy().to_string();
    let env = [("FERROSA_LOCAL_STORE_PATH", store.as_str())];
    let ports = alloc_ports();

    let mut node = spawn_node(&data_dir, ports, "fnf-e2e-option", &env);
    wait_ready(&mut node);
    exercise(&node, "e2e", " WITH sstable_format = 'fnf'").await;

    // The upload path: the object store holds the table's data files, as fnf.
    let uploaded = wait_for_data_files(&store_dir, "native", &node);
    assert!(
        uploaded.iter().all(|format| *format == SstableFormat::Fnf),
        "the uploaded data files of the fnf table are {uploaded:?}"
    );

    node.stop();
    let mut node = spawn_node(&data_dir, ports, "fnf-e2e-option", &env);
    wait_ready(&mut node);
    let mut client = connect(&node).await;
    assert_twins_agree(&mut client, "e2e.native", "e2e.classic", "after a restart").await;

    // Swap the table back to BTI: new writes land in BTI files beside the fnf
    // ones, and the table still answers as its twin.
    run(
        &mut client,
        "ALTER TABLE e2e.native WITH sstable_format = 'bti'",
    )
    .await;
    for table in ["native", "classic"] {
        run(
            &mut client,
            &format!("INSERT INTO e2e.{table} (k, c, v, n) VALUES (40, 500, 'after-swap', 5)"),
        )
        .await;
    }
    let deadline = Instant::now() + FLUSH_WAIT;
    let sstables = data_dir.join("sstables");
    loop {
        let formats: Vec<SstableFormat> = data_files(&sstables, "e2e.native")
            .iter()
            .map(|file| format_of(file))
            .collect();
        if formats.contains(&SstableFormat::Bti) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no BTI data file appeared for the swapped table; files are {formats:?}\n{}",
            node.log_tail(40)
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_twins_agree(
        &mut client,
        "e2e.native",
        "e2e.classic",
        "after swapping the table to BTI",
    )
    .await;
    assert_eq!(
        rows(
            &mut client,
            "SELECT v FROM e2e.native WHERE k = 40 AND c = 500"
        )
        .await,
        vec![vec![Some(b"after-swap".to_vec())]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_whose_default_is_fnf_stores_every_table_as_fnf_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let env = [("FERROSA_SSTABLE_FORMAT", "fnf")];
    let ports = alloc_ports();

    let mut node = spawn_node(&data_dir, ports, "fnf-e2e-default", &env);
    wait_ready(&mut node);
    // The fnf twin names no format: it takes the node's default.
    exercise(&node, "dflt", "").await;

    // Every data file on the node that is not the BTI twin's is fnf: any
    // other table that reached disk took the node's default too.
    let sstables = data_dir.join("sstables");
    let others: Vec<(PathBuf, SstableFormat)> = data_files(&sstables, "")
        .into_iter()
        .filter(|file| !file.to_string_lossy().contains("dflt.classic"))
        .map(|file| {
            let format = format_of(&file);
            (file, format)
        })
        .collect();
    assert!(!others.is_empty(), "the fnf table has data files");
    for (file, format) in &others {
        assert_eq!(
            *format,
            SstableFormat::Fnf,
            "{} is not fnf on a node whose default is fnf",
            file.display()
        );
    }

    node.stop();
    let mut node = spawn_node(&data_dir, ports, "fnf-e2e-default", &env);
    wait_ready(&mut node);
    let mut client = connect(&node).await;
    assert_twins_agree(
        &mut client,
        "dflt.native",
        "dflt.classic",
        "after a restart",
    )
    .await;

    // The same data directory read by a node whose default is BTI: the format
    // of a file is taken from the file, so the tables still answer.
    node.stop();
    let mut node = spawn_node(&data_dir, ports, "fnf-e2e-default", &[]);
    wait_ready(&mut node);
    let mut client = connect(&node).await;
    assert_twins_agree(
        &mut client,
        "dflt.native",
        "dflt.classic",
        "after a restart with a BTI default",
    )
    .await;
}

/// Waits until `node` runs the replicated DDL path and lists every other
/// node of a cluster of `size` in `system.peers`.
async fn wait_for_full_membership(node: &Node, size: usize, budget: Duration) {
    let web: SocketAddr = format!("127.0.0.1:{}", node.ports.web).parse().unwrap();
    let deadline = Instant::now() + budget;
    let mut client = connect(node).await;
    loop {
        let status = http_get(web, "/api/cluster/status").unwrap_or_default();
        let replicated = status.contains("\"ddl_path\":\"cluster\"");
        let peers = match client.ask("SELECT peer FROM system.peers").await {
            Ok(_) => rows(&mut client, "SELECT peer FROM system.peers")
                .await
                .len(),
            Err(_) => 0,
        };
        if replicated && peers == size - 1 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the node did not see a cluster of {size} within {budget:?}: \
             replicated DDL path {replicated}, peers {peers}; status {status}\n{}",
            node.log_tail(60)
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Three real nodes, replication factor three. The `fnf` table is created
/// through the cluster's own DDL path, which lets it through only because
/// every node advertises that it reads `fnf`; every node then stores its
/// replica as `fnf`, answers as the BTI twin does, and one of them does so
/// again after being killed and restarted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_three_node_cluster_stores_an_fnf_table_as_fnf_on_every_replica() {
    const NODES: usize = 3;
    let dir = tempfile::tempdir().unwrap();
    let name = format!("fnf-e2e-cluster-{}", std::process::id());
    let ports: Vec<Ports> = (0..NODES).map(|_| alloc_ports()).collect();
    // A full mesh: every node seeds off the other two, as
    // `drop_table_replica_process` does. With a star the third node does not
    // reliably become a replica before the writes.
    let seeds: Vec<String> = (0..NODES)
        .map(|n| {
            (0..NODES)
                .filter(|other| *other != n)
                .map(|other| format!("127.0.0.1:{}", ports[other].internode))
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect();
    // Distinct in both halves: Raft reads bytes 8..16 and Accord bytes 0..8.
    let host_id = |n: usize| {
        let d = 0x11u8 * (n as u8 + 1);
        format!(
            "{d:02x}{d:02x}{d:02x}{d:02x}-{d:02x}{d:02x}-{d:02x}{d:02x}-\
             {d:02x}{d:02x}-{d:02x}{d:02x}{d:02x}{d:02x}{d:02x}{d:02x}"
        )
    };
    let start = |n: usize| {
        let data_dir = dir.path().join(format!("node{n}"));
        std::fs::create_dir_all(&data_dir).unwrap();
        let id = host_id(n);
        let env = [
            ("FERROSA_HOST_ID", id.as_str()),
            ("FERROSA_EXPECTED_CLUSTER_SIZE", "3"),
            ("FERROSA_SEED", seeds[n].as_str()),
        ];
        spawn_node(&data_dir, ports[n], &name, &env)
    };
    let mut nodes: Vec<Node> = (0..NODES).map(start).collect();
    for node in &mut nodes {
        wait_ready(node);
    }

    let budget = Duration::from_secs(180);
    // `/readyz` on one node does not say the other two have joined. Writing
    // before they have leaves a replica with nothing to store.
    for node in &nodes {
        wait_for_full_membership(node, NODES, budget).await;
    }
    let mut client = connect(&nodes[0]).await;
    client.quorum = true;
    run_until_accepted(
        &mut client,
        "CREATE KEYSPACE clu WITH REPLICATION = \
         {'class': 'SimpleStrategy', 'replication_factor': '3'}",
        budget,
        &nodes[0],
    )
    .await;
    // The gate refuses `fnf` until this node has heard from both others.
    run_until_accepted(
        &mut client,
        "CREATE TABLE clu.native (k int, c int, v text, n bigint, PRIMARY KEY (k, c)) \
         WITH sstable_format = 'fnf'",
        budget,
        &nodes[0],
    )
    .await;
    run_until_accepted(
        &mut client,
        "CREATE TABLE clu.classic (k int, c int, v text, n bigint, PRIMARY KEY (k, c)) \
         WITH sstable_format = 'bti'",
        budget,
        &nodes[0],
    )
    .await;
    // A QUORUM write succeeds with two replicas. Every node must hold both
    // tables before the rows are written, or a node still applying the schema
    // misses them and has nothing to flush.
    for node in &nodes {
        let mut local = connect(node).await;
        for table in ["clu.native", "clu.classic"] {
            let probe = format!("SELECT k FROM {table} LIMIT 1");
            run_until_accepted(&mut local, &probe, budget, node).await;
        }
    }
    write_rows(&mut client, "clu").await;
    change_rows(&mut client, "clu").await;
    assert_twins_agree(&mut client, "clu.native", "clu.classic", "on the cluster").await;

    for (n, node) in nodes.iter().enumerate() {
        let sstables = node.data_dir.join("sstables");
        let native = wait_for_data_files(&sstables, "clu.native", node);
        let classic = wait_for_data_files(&sstables, "clu.classic", node);
        assert!(
            native.iter().all(|format| *format == SstableFormat::Fnf),
            "node {n} stores the fnf table as {native:?}"
        );
        assert!(
            classic.iter().all(|format| *format == SstableFormat::Bti),
            "node {n} stores the BTI table as {classic:?}"
        );
        let mut client = connect(node).await;
        client.quorum = true;
        assert_twins_agree(
            &mut client,
            "clu.native",
            "clu.classic",
            &format!("through node {n}"),
        )
        .await;
    }

    nodes[2].stop();
    nodes[2] = start(2);
    wait_ready(&mut nodes[2]);
    let mut client = connect(&nodes[2]).await;
    client.quorum = true;
    assert_twins_agree(
        &mut client,
        "clu.native",
        "clu.classic",
        "through the restarted node",
    )
    .await;
}
