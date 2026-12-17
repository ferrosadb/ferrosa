//! What a client write can store while `ALTER TABLE ... ADD` is running.
//!
//! The ALTER changes the registry, then swaps the memtable, then writes the old
//! memtable to an SSTable. Each test stops between two of those steps.

use super::*;
use std::os::unix::fs::PermissionsExt;

struct Fixture {
    state: SharedState,
    dir: TempDir,
    auth: AuthContext,
    ks: Option<String>,
}

impl Fixture {
    async fn new(create: &str) -> Self {
        let (state, dir) = setup();
        let f = Self {
            state,
            dir,
            auth: dev_auth(),
            ks: Some("ks".into()),
        };
        f.run(
            "CREATE KEYSPACE ks WITH REPLICATION = \
             {'class': 'SimpleStrategy', 'replication_factor': '1'}",
        )
        .await
        .unwrap();
        f.run(create).await.unwrap();
        f
    }

    async fn run(&self, cql: &str) -> Result<(), String> {
        self.statement(cql).await.map_err(|e| e.to_string())
    }

    async fn statement(&self, cql: &str) -> Result<(), CqlError> {
        let ctx = test_ctx(&self.auth, &self.ks);
        route(&self.state, &ctx, crate::parser::parse(cql).unwrap())
            .await
            .map(drop)
    }

    /// Step 1 of `route_alter_table`.
    fn alter_registry(&self, name: &str, column_type: &str) {
        let updates = TableUpdates {
            params: None,
            add_columns: vec![ColumnMetadata {
                name: name.into(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: column_type.into(),
                clustering_order: SchemaClusteringOrder::None,
                mask: None,
                char_width: None,
            }],
            drop_columns: vec![],
            extensions: None,
        };
        self.state
            .schema
            .alter_table("ks", "t", updates, &self.auth)
            .unwrap();
    }

    /// Steps 2 and 3 of `route_alter_table`.
    fn alter_engine(&self) -> Result<(), String> {
        let snap = self.state.schema.snapshot();
        let table = &snap.tables[&("ks".to_string(), "t".to_string())];
        self.state
            .engine
            .update_table_schema(&table_id(), table.to_storage_schema())
            .map_err(|e| e.to_string())
    }

    /// Run `f` while no SSTable of `t` can be written, which holds the ALTER
    /// between its memtable swap and the end of its flush.
    fn without_flush<T>(&self, f: impl FnOnce() -> T) -> T {
        let dirs = table_dirs(self.dir.path());
        assert!(!dirs.is_empty(), "the table's SSTable directory");
        set_mode(&dirs, 0o555);
        let out = f();
        set_mode(&dirs, 0o755);
        out
    }

    async fn row(&self) -> std::collections::BTreeMap<String, CqlValue> {
        let snap = self.state.schema.snapshot();
        let table = &snap.tables[&("ks".to_string(), "t".to_string())];
        let key = crate::bridge::build_decorated_key(&[CqlValue::Int(1)], &[]).unwrap();
        let row = read_lwt_row(
            &self.state,
            &LwtRow {
                ks: "ks",
                table_meta: table,
                table_id: &table_id(),
                key: &key,
                ck_values: &[],
            },
        )
        .await
        .unwrap()
        .expect("the row exists");
        table
            .columns
            .keys()
            .cloned()
            .zip(row)
            .filter_map(|(name, value)| Some((name, value?)))
            .filter(|(name, _)| name != "k")
            .collect()
    }
}

fn table_id() -> ferrosa_storage::TableId {
    ferrosa_storage::TableId::new("ks", "t")
}

fn table_dirs(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = vec![];
    let mut todo = vec![root.to_path_buf()];
    while let Some(dir) = todo.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.ends_with("ks.t") || path.ends_with("ks/t") {
                    found.push(path.clone());
                }
                todo.push(path);
            }
        }
    }
    found
}

fn set_mode(dirs: &[std::path::PathBuf], mode: u32) {
    for dir in dirs {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
    }
}

fn text(value: &str) -> CqlValue {
    CqlValue::Text(value.into())
}

fn expect(pairs: &[(&str, CqlValue)]) -> std::collections::BTreeMap<String, CqlValue> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.clone()))
        .collect()
}

/// A plain INSERT between the registry change and the memtable swap.
#[tokio::test]
async fn an_insert_before_the_memtable_swap_keeps_its_column() {
    let f = Fixture::new("CREATE TABLE ks.t (k int PRIMARY KEY, b text, c text)").await;
    f.alter_registry("a", "text");
    f.run("INSERT INTO ks.t (k, b) VALUES (1, 'for-b')")
        .await
        .unwrap();
    f.alter_engine().unwrap();
    f.state.engine.flush(&table_id()).unwrap();
    assert_eq!(f.row().await, expect(&[("b", text("for-b"))]));
}

/// The same naming the new column, which storage does not have yet. The
/// statement is refused, tells the client to retry, and stores nothing.
async fn refused_until_the_memtable_swap(added: &str) {
    let f = Fixture::new("CREATE TABLE ks.t (k int PRIMARY KEY, b text, c text)").await;
    f.run("INSERT INTO ks.t (k, b, c) VALUES (1, 'old-b', 'old-c')")
        .await
        .unwrap();
    f.alter_registry(added, "text");
    let insert = format!("INSERT INTO ks.t (k, {added}, b, c) VALUES (1, 'new', 'new-b', 'new-c')");
    let refused = f.statement(&insert).await.expect_err("storage lacks it");
    assert_eq!(refused.error_code(), 0x1001, "{refused}");
    assert!(refused.to_string().contains(added), "{refused}");

    f.alter_engine().unwrap();
    f.state.engine.flush(&table_id()).unwrap();
    let old = expect(&[("b", text("old-b")), ("c", text("old-c"))]);
    assert_eq!(f.row().await, old, "nothing of the refused write is stored");

    f.run(&insert).await.expect("the retry fits");
    f.state.engine.flush(&table_id()).unwrap();
    let new = expect(&[
        (added, text("new")),
        ("b", text("new-b")),
        ("c", text("new-c")),
    ]);
    assert_eq!(f.row().await, new);
}

#[tokio::test]
async fn a_new_first_column_is_refused_until_the_memtable_swap() {
    refused_until_the_memtable_swap("a").await;
}

#[tokio::test]
async fn a_new_last_column_is_refused_until_the_memtable_swap() {
    refused_until_the_memtable_swap("z").await;
}

/// `c = c + 1` while the old memtable is being written out.
#[tokio::test]
async fn a_counter_update_during_the_flush_adds_to_its_own_value() {
    let f = Fixture::new("CREATE TABLE ks.t (k int PRIMARY KEY, b counter, c counter)").await;
    f.run("UPDATE ks.t SET b = b + 100, c = c + 7 WHERE k = 1")
        .await
        .unwrap();
    f.alter_registry("a", "counter");
    let alter = f.without_flush(|| f.alter_engine());
    assert!(alter.is_err(), "the flush was held back");
    f.run("UPDATE ks.t SET b = b + 1, c = c + 1 WHERE k = 1")
        .await
        .unwrap();
    f.state.engine.flush(&table_id()).unwrap();
    assert_eq!(
        f.row().await,
        expect(&[("b", CqlValue::Counter(101)), ("c", CqlValue::Counter(8))])
    );
}

/// `IF b = ...` while the old memtable is being written out.
#[tokio::test]
async fn a_condition_during_the_flush_reads_its_own_column() {
    let f = Fixture::new("CREATE TABLE ks.t (k int PRIMARY KEY, b text, c text)").await;
    f.run("INSERT INTO ks.t (k, b, c) VALUES (1, 'locked', 'free')")
        .await
        .unwrap();
    f.alter_registry("a", "text");
    let alter = f.without_flush(|| f.alter_engine());
    assert!(alter.is_err(), "the flush was held back");
    f.run("UPDATE ks.t SET c = 'stolen' WHERE k = 1 IF b = 'free'")
        .await
        .unwrap();
    f.state.engine.flush(&table_id()).unwrap();
    assert_eq!(
        f.row().await,
        expect(&[("b", text("locked")), ("c", text("free"))])
    );
}

/// Control: the same ALTER with nothing written during it.
#[tokio::test]
async fn rows_written_before_the_alter_are_stored_correctly() {
    let f = Fixture::new("CREATE TABLE ks.t (k int PRIMARY KEY, b text, c text)").await;
    f.run("INSERT INTO ks.t (k, b, c) VALUES (1, 'for-b', 'for-c')")
        .await
        .unwrap();
    f.alter_registry("a", "text");
    let alter = f.without_flush(|| f.alter_engine());
    assert!(alter.is_err(), "the flush was held back");
    f.state.engine.flush(&table_id()).unwrap();
    assert_eq!(
        f.row().await,
        expect(&[("b", text("for-b")), ("c", text("for-c"))])
    );
}

/// Restart without a clean shutdown: only the disk survives.
impl Fixture {
    fn crash_and_restart(self) -> Self {
        let Self {
            state,
            dir,
            auth,
            ks,
        } = self;
        drop(state);
        let state = reopen_state(dir.path());
        Self {
            state,
            dir,
            auth,
            ks,
        }
    }

    /// What every DDL statement leaves on disk for the next start.
    fn save_schema(&self) {
        ferrosa_storage::schema_snapshot::SchemaSnapshotStore::new(self.dir.path())
            .persist(&self.state.schema.snapshot())
            .unwrap();
    }
}

/// An ALTER that finished, then a crash. Nothing is written during the ALTER.
#[tokio::test]
async fn rows_logged_before_an_alter_keep_their_columns_after_a_crash() {
    let f = Fixture::new("CREATE TABLE ks.t (k int PRIMARY KEY, b text, c text)").await;
    f.run("INSERT INTO ks.t (k, b, c) VALUES (1, 'for-b', 'for-c')")
        .await
        .unwrap();
    f.run("ALTER TABLE ks.t ADD a text").await.unwrap();
    f.save_schema();
    let f = f.crash_and_restart();
    let expected = expect(&[("b", text("for-b")), ("c", text("for-c"))]);
    assert_eq!(f.row().await, expected);
}

/// The same while another table's unflushed rows keep the log segment alive.
#[tokio::test]
async fn a_log_segment_kept_for_another_table_does_not_move_altered_columns() {
    let f = Fixture::new("CREATE TABLE ks.t (k int PRIMARY KEY, b text, c text)").await;
    f.run("CREATE TABLE ks.other (k int PRIMARY KEY, v text)")
        .await
        .unwrap();
    f.run("INSERT INTO ks.t (k, b, c) VALUES (1, 'for-b', 'for-c')")
        .await
        .unwrap();
    f.run("INSERT INTO ks.other (k, v) VALUES (1, 'x')")
        .await
        .unwrap();
    f.run("ALTER TABLE ks.t ADD a text").await.unwrap();
    f.save_schema();
    let f = f.crash_and_restart();
    let expected = expect(&[("b", text("for-b")), ("c", text("for-c"))]);
    assert_eq!(f.row().await, expected);
}
