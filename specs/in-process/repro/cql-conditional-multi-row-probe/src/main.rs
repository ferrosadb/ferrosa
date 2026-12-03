//! Probe: which multi-row conditional write shapes does Ferrosa honour through
//! the scylla 0.15 LegacySession path ferrosa-memory uses? THROWAWAY node only.
#![allow(deprecated)]
use scylla::batch::Batch;
use scylla::frame::response::result::CqlValue;
use scylla::query::Query;
use scylla::statement::{Consistency, SerialConsistency};
use scylla::{LegacySession, SessionBuilder};

async fn q(s: &LegacySession, label: &str, cql: &str, serial: bool) -> Option<Vec<Vec<Option<CqlValue>>>> {
    let mut st = Query::new(cql.to_string());
    if serial {
        st.set_serial_consistency(Some(SerialConsistency::Serial));
    }
    match s.query_unpaged(st, ()).await {
        Ok(r) => {
            let rows: Vec<_> = r.rows.unwrap_or_default().into_iter().map(|r| r.columns).collect();
            println!("OK  [{label}] {:?}", rows);
            Some(rows)
        }
        Err(e) => {
            println!("ERR [{label}] {e}");
            None
        }
    }
}

async fn show(s: &LegacySession, tag: &str) {
    q(s, &format!("{tag} auth"), "SELECT k, revision FROM tcprobe.auth", false).await;
    q(s, &format!("{tag} users"), "SELECT k, u, role FROM tcprobe.users", false).await;
}

async fn batch(s: &LegacySession, label: &str, stmts: &[&str]) {
    let mut b = Batch::default();
    for st in stmts {
        b.append_statement(Query::new(st.to_string()));
    }
    b.set_serial_consistency(Some(SerialConsistency::Serial));
    let values: Vec<()> = stmts.iter().map(|_| ()).collect();
    match s.batch(&b, values).await {
        Ok(r) => println!(
            "OK  [{label}] {:?}",
            r.rows.unwrap_or_default().into_iter().map(|r| r.columns).collect::<Vec<_>>()
        ),
        Err(e) => println!("ERR [{label}] {e}"),
    }
}

#[tokio::main]
async fn main() {
    let contact = std::env::args().nth(1).expect("host:port");
    assert!(!contact.ends_with(":9042") && !contact.ends_with(":19044"), "never the live node");
    let s = SessionBuilder::new().known_node(&contact).build_legacy().await.expect("connect");

    if std::env::args().nth(2).as_deref() == Some("lwt") {
        q(&s, "M seed", "UPDATE tcprobe.auth SET revision = 7 WHERE k = 'm'", false).await;
        q(&s, "M lwt match", "UPDATE tcprobe.auth SET revision = 8 WHERE k = 'm' IF revision = 7", true).await;
        q(&s, "M lwt stale", "UPDATE tcprobe.auth SET revision = 9 WHERE k = 'm' IF revision = 7", true).await;
        q(&s, "M read", "SELECT revision FROM tcprobe.auth WHERE k = 'm'", false).await;
        q(&s, "N tbl", "CREATE TABLE IF NOT EXISTS tcprobe.ints (k text PRIMARY KEY, v int)", false).await;
        q(&s, "N seed", "UPDATE tcprobe.ints SET v = 1 WHERE k = 'n'", false).await;
        q(&s, "N let int", "BEGIN TRANSACTION; LET cur = SELECT v FROM tcprobe.ints WHERE k = 'n'; UPDATE tcprobe.ints SET v = cur + 1 WHERE k = 'n'; COMMIT TRANSACTION;", false).await;
        q(&s, "N read", "SELECT v FROM tcprobe.ints WHERE k = 'n'", false).await;
        return;
    }
    q(&s, "drop", "DROP KEYSPACE IF EXISTS tcprobe", false).await;
    q(&s, "ks", "CREATE KEYSPACE tcprobe WITH replication = {'class':'SimpleStrategy','replication_factor':1}", false).await;
    q(&s, "t1", "CREATE TABLE tcprobe.auth (k text PRIMARY KEY, revision bigint)", false).await;
    q(&s, "t2", "CREATE TABLE tcprobe.users (k text, u text, role text, PRIMARY KEY (k, u))", false).await;
    q(&s, "seed", "INSERT INTO tcprobe.auth (k, revision) VALUES ('a', 0)", false).await;

    println!("\n== A. cross-table Batch CAS (text batch), revision matches");
    q(&s, "A", "BEGIN BATCH UPDATE tcprobe.auth SET revision = 1 WHERE k = 'a' IF revision = 0; INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'alice', 'owner'); APPLY BATCH", true).await;
    show(&s, "A").await;

    println!("\n== B. cross-table Batch CAS (text batch), STALE revision: expect not applied, no bob");
    q(&s, "B", "BEGIN BATCH UPDATE tcprobe.auth SET revision = 1 WHERE k = 'a' IF revision = 0; INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'bob', 'owner'); APPLY BATCH", true).await;
    show(&s, "B").await;

    println!("\n== C0. driver Batch API, revision MATCHES (IF revision = 0 -> 1), adds zed");
    batch(&s, "C0", &["UPDATE tcprobe.auth SET revision = 1 WHERE k = 'a' IF revision = 0", "INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'zed', 'admin')"]).await;
    show(&s, "C0").await;
    q(&s, "reset", "UPDATE tcprobe.auth SET revision = 0 WHERE k = 'a'", false).await;

    println!("\n== C. driver Batch API, revision matches (1 -> 2), adds carol");
    batch(&s, "C", &["UPDATE tcprobe.auth SET revision = 2 WHERE k = 'a' IF revision = 1", "INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'carol', 'admin')"]).await;
    show(&s, "C").await;

    println!("\n== D. driver Batch API, STALE (IF revision = 1): expect no dave");
    batch(&s, "D", &["UPDATE tcprobe.auth SET revision = 2 WHERE k = 'a' IF revision = 1", "INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'dave', 'admin')"]).await;
    show(&s, "D").await;

    println!("\n== E. driver Batch API with a DELETE, matching (2 -> 3), removes alice");
    batch(&s, "E", &["UPDATE tcprobe.auth SET revision = 3 WHERE k = 'a' IF revision = 2", "DELETE FROM tcprobe.users WHERE k = 'a' AND u = 'alice'"]).await;
    show(&s, "E").await;

    println!("\n== F. Transaction block with an IF, matching (3 -> 4), adds erin");
    q(&s, "F", "BEGIN TRANSACTION; UPDATE tcprobe.auth SET revision = 4 WHERE k = 'a' IF revision = 3; INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'erin', 'admin'); COMMIT TRANSACTION;", false).await;
    show(&s, "F").await;

    println!("\n== G. Transaction block with an IF, STALE (IF revision = 3): expect no frank");
    q(&s, "G", "BEGIN TRANSACTION; UPDATE tcprobe.auth SET revision = 4 WHERE k = 'a' IF revision = 3; INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'frank', 'admin'); COMMIT TRANSACTION;", false).await;
    show(&s, "G").await;

    println!("\n== H. SERIAL read");
    let mut st = Query::new("SELECT k, revision FROM tcprobe.auth WHERE k = 'a'".to_string());
    st.set_consistency(Consistency::Serial);
    match s.query_unpaged(st, ()).await {
        Ok(r) => println!("OK  [H] {:?}", r.rows.unwrap_or_default().into_iter().map(|r| r.columns).collect::<Vec<_>>()),
        Err(e) => println!("ERR [H] {e}"),
    }

    println!("\n== I. interactive txn: read rev, concurrent plain write bumps rev, commit must FAIL");
    let begin = q(&s, "I begin", "BEGIN TRANSACTION", false).await;
    let id = match begin.as_ref().and_then(|r| r.first()).and_then(|r| r.first().cloned()).flatten() {
        Some(CqlValue::Text(t)) => t,
        other => { println!("no txn id: {other:?}"); return; }
    };
    q(&s, "I read", &format!("SELECT revision FROM tcprobe.auth WHERE k = 'a' IN TRANSACTION {id}"), false).await;
    let s2 = SessionBuilder::new().known_node(&contact).build_legacy().await.expect("connect 2");
    q(&s2, "I concurrent(s2)", "UPDATE tcprobe.auth SET revision = 99 WHERE k = 'a'", false).await;
    q(&s, "I stage", &format!("UPDATE tcprobe.auth SET revision = 5 WHERE k = 'a' IN TRANSACTION {id}"), false).await;
    q(&s, "I stage2", &format!("INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'grace', 'admin') IN TRANSACTION {id}"), false).await;
    q(&s, "I commit", &format!("COMMIT TRANSACTION {id}"), false).await;
    show(&s, "I").await;

    println!("\n== J. interactive txn, no interference: read 99, write 100 + henry, commit must SUCCEED");
    let begin = q(&s, "J begin", "BEGIN TRANSACTION", false).await;
    let Some(CqlValue::Text(id)) = begin.as_ref().and_then(|r| r.first()).and_then(|r| r.first().cloned()).flatten() else { println!("no id"); return; };
    q(&s, "J read", &format!("SELECT revision FROM tcprobe.auth WHERE k = 'a' IN TRANSACTION {id}"), false).await;
    q(&s, "J stage", &format!("UPDATE tcprobe.auth SET revision = 100 WHERE k = 'a' IN TRANSACTION {id}"), false).await;
    q(&s, "J stage2", &format!("INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'henry', 'admin') IN TRANSACTION {id}"), false).await;
    q(&s, "J stage3", &format!("DELETE FROM tcprobe.users WHERE k = 'a' AND u = 'carol' IN TRANSACTION {id}"), false).await;
    q(&s, "J commit", &format!("COMMIT TRANSACTION {id}"), false).await;
    show(&s, "J").await;

    println!("\n== K. interactive txn, concurrent write lands AFTER our read but before our commit (s2), on a DIFFERENT row we read");
    let begin = q(&s, "K begin", "BEGIN TRANSACTION", false).await;
    let Some(CqlValue::Text(id)) = begin.as_ref().and_then(|r| r.first()).and_then(|r| r.first().cloned()).flatten() else { println!("no id"); return; };
    q(&s, "K read", &format!("SELECT revision FROM tcprobe.auth WHERE k = 'a' IN TRANSACTION {id}"), false).await;
    q(&s2, "K concurrent(s2)", "UPDATE tcprobe.auth SET revision = 500 WHERE k = 'a'", false).await;
    q(&s, "K stage", &format!("INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'ivan', 'admin') IN TRANSACTION {id}"), false).await;
    q(&s, "K commit", &format!("COMMIT TRANSACTION {id}"), false).await;
    show(&s, "K").await;

    println!("\n== L. LET block: read-modify-write in one statement (no IF)");
    q(&s, "L", "BEGIN TRANSACTION; LET cur = SELECT revision FROM tcprobe.auth WHERE k = 'a'; UPDATE tcprobe.auth SET revision = cur + 1 WHERE k = 'a'; INSERT INTO tcprobe.users (k, u, role) VALUES ('a', 'judy', 'admin'); COMMIT TRANSACTION;", false).await;
    show(&s, "L").await;
}
