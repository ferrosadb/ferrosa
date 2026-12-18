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

//! `USING DEADLINE` on a real cluster, through the Rust driver.
//!
//! Usage: cargo run -p ferrosa-jepsen --example lwt_deadline_probe -- <mode> <host:port>...
//!
//! - `check`: prepared statements, batches and racing writers. Every reply is
//!   compared with what the table holds afterwards.
//! - `stall <deadline_ms>`: one conditional write with a deadline that far
//!   ahead, sent to the first contact. It connects, prints `ready` and waits for
//!   a line on stdin: pause the other replicas, then send the line. It prints
//!   `deadline <epoch ms>`; resume them once that instant has passed. Then it
//!   prints the reply, or the error of an unknown result.
//! - `settle`: a conditional statement that decides what `stall` left behind,
//!   then the row every node holds. Fails if the stalled write applied.
//! - `refused`: a deadline must be refused, and the same write without one
//!   must work. For a cluster with a member of an older build.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Context, Result};
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::policies::load_balancing::{NodeIdentifier, SingleTargetLoadBalancingPolicy};
use scylla::policies::retry::FallthroughRetryPolicy;
use scylla::response::query_result::QueryResult;
use scylla::serialize::row::SerializeRow;
use scylla::statement::batch::{Batch, BatchType};
use scylla::statement::{Consistency, Statement};
use scylla::value::{CqlValue, Row};

/// Writers per node and rounds per writer in the race.
const WRITERS_PER_NODE: usize = 4;
const ROUNDS: usize = 60;

#[derive(Debug, PartialEq, Clone, Copy)]
enum Verdict {
    Applied,
    ConditionFailed,
    Missed,
}

fn epoch_ms(offset_ms: i64) -> Result<i64> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
    Ok(i64::try_from(now.as_millis())? + offset_ms)
}

/// A session whose every statement is coordinated by `contact`.
async fn pinned(contact: &str) -> Result<Session> {
    let probe = SessionBuilder::new().known_node(contact).build().await?;
    let node = probe
        .get_cluster_state()
        .get_nodes_info()
        .iter()
        .find(|n| n.address.to_string() == contact)
        .cloned()
        .with_context(|| format!("{contact} is not a known node"))?;
    let profile = ExecutionProfile::builder()
        .load_balancing_policy(SingleTargetLoadBalancingPolicy::new(
            NodeIdentifier::Node(node),
            None,
        ))
        .retry_policy(Arc::new(FallthroughRetryPolicy))
        .consistency(Consistency::Quorum)
        .request_timeout(Some(Duration::from_secs(30)))
        .build();
    Ok(SessionBuilder::new()
        .known_node(contact)
        .default_execution_profile_handle(profile.into_handle())
        .build()
        .await?)
}

fn verdict(result: QueryResult) -> Result<Verdict> {
    let rows = result.into_rows_result()?;
    let names: Vec<String> = rows
        .column_specs()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    let row: Row = rows.first_row()?;
    let flag = |name: &str| {
        let at = names.iter().position(|n| n == name);
        at.and_then(|i| row.columns[i].as_ref())
            .and_then(CqlValue::as_boolean)
    };
    match (flag("[applied]"), flag("[deadline_exceeded]")) {
        (Some(true), Some(false)) => Ok(Verdict::Applied),
        (Some(false), Some(false)) => Ok(Verdict::ConditionFailed),
        (Some(false), Some(true)) => Ok(Verdict::Missed),
        other => bail!("unexpected flags {other:?} in {names:?}"),
    }
}

/// Prepare and execute one conditional statement.
async fn run(session: &Session, cql: &str, values: impl SerializeRow) -> Result<Verdict> {
    let prepared = session.prepare(cql).await.context(cql.to_string())?;
    let result = session.execute_unpaged(&prepared, values).await;
    verdict(result.context(cql.to_string())?)
}

/// `(e, v)` of one partition, in clustering order.
async fn rows_of(session: &Session, s: &str) -> Result<Vec<(String, String)>> {
    let mut read = Statement::new("SELECT e, v FROM dl.j WHERE s = ?");
    read.set_consistency(Consistency::Quorum);
    let rows = session.query_unpaged(read, (s,)).await?;
    let rows = rows.into_rows_result()?;
    let rows = rows.rows::<(String, String)>()?;
    Ok(rows.collect::<std::result::Result<_, _>>()?)
}

async fn create(session: &Session) -> Result<()> {
    for cql in [
        "CREATE KEYSPACE IF NOT EXISTS dl WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': 3}",
        "CREATE TABLE IF NOT EXISTS dl.j (s text, e text, v text, n int, PRIMARY KEY (s, e))",
    ] {
        session.query_unpaged(cql, ()).await.context(cql)?;
    }
    session.await_schema_agreement().await?;
    Ok(())
}

/// Each statement kind, late and then in time, from one coordinator.
async fn check_statements(session: &Session, s: &str) -> Result<()> {
    let insert = "INSERT INTO dl.j (s, e, v) VALUES (?, ?, ?) IF NOT EXISTS USING DEADLINE ?";
    let update = "UPDATE dl.j USING DEADLINE ? SET v = ? WHERE s = ? AND e = 'root' IF v = ?";
    let delete = "DELETE FROM dl.j USING DEADLINE ? WHERE s = ? AND e = 'root' IF v = ?";
    for (offset, want) in [(-1, Verdict::Missed), (10_000, Verdict::Applied)] {
        let got = run(session, insert, (s, "root", "r0", epoch_ms(offset)?)).await?;
        ensure!(got == want, "INSERT: {got:?}, want {want:?}");
    }
    for (offset, expect, want) in [
        (-1, "r0", Verdict::Missed),
        (10_000, "stale", Verdict::ConditionFailed),
        (10_000, "r0", Verdict::Applied),
    ] {
        let got = run(session, update, (epoch_ms(offset)?, "r1", s, expect)).await?;
        ensure!(got == want, "UPDATE: {got:?}, want {want:?}");
    }
    let got = run(session, delete, (epoch_ms(-1)?, s, "r1")).await?;
    ensure!(got == Verdict::Missed, "late DELETE: {got:?}");
    ensure!(rows_of(session, s).await? == [("root".into(), "r1".into())]);
    let got = run(session, delete, (epoch_ms(10_000)?, s, "r1")).await?;
    ensure!(got == Verdict::Applied, "DELETE: {got:?}");
    ensure!(rows_of(session, s).await?.is_empty());
    Ok(())
}

/// The guarded switch (root, receipt, audit) as text and as a driver batch.
async fn check_batches(session: &Session, s: &str) -> Result<()> {
    let text = "BEGIN BATCH USING DEADLINE ? \
         INSERT INTO dl.j (s, e, v) VALUES (?, 'root', ?) IF NOT EXISTS; \
         INSERT INTO dl.j (s, e, v) VALUES (?, 'receipt-1', ?); APPLY BATCH";
    for (offset, want, rows) in [(-1, Verdict::Missed, 0), (10_000, Verdict::Applied, 2)] {
        let got = run(session, text, (epoch_ms(offset)?, s, "r1", s, "ok")).await?;
        ensure!(got == want, "text batch: {got:?}, want {want:?}");
        ensure!(rows_of(session, s).await?.len() == rows);
    }

    let mut batch = Batch::new(BatchType::Logged);
    for cql in [
        "UPDATE dl.j USING DEADLINE ? SET v = ? WHERE s = ? AND e = 'root' IF v = ?",
        "INSERT INTO dl.j (s, e, v) VALUES (?, 'receipt-2', ?) IF NOT EXISTS",
        "INSERT INTO dl.j (s, e, v) VALUES (?, 'audit', ?)",
    ] {
        batch.append_statement(session.prepare(cql).await?);
    }
    for (offset, expect, want, rows) in [
        (-1, "r1", Verdict::Missed, 2),
        (10_000, "stale", Verdict::ConditionFailed, 2),
        (10_000, "r1", Verdict::Applied, 4),
    ] {
        let values = ((epoch_ms(offset)?, "r2", s, expect), (s, "ok"), (s, "who"));
        let got = verdict(session.batch(&batch, values).await?)?;
        ensure!(got == want, "driver batch: {got:?}, want {want:?}");
        ensure!(rows_of(session, s).await?.len() == rows);
    }
    Ok(())
}

#[derive(Default, Debug)]
struct Tally {
    applied: usize,
    failed: usize,
    missed: usize,
    unknown: usize,
}

/// One writer of the race: each round inserts its own row, guarded by a counter
/// that every writer moves, with a deadline that lands around the write.
async fn race_writer(session: Arc<Session>, who: usize) -> Result<(Tally, Vec<(String, bool)>)> {
    let read = "SELECT n FROM dl.j WHERE s = 'race' AND e = 'root'";
    let cas = "BEGIN BATCH USING DEADLINE ? \
         UPDATE dl.j SET n = ? WHERE s = 'race' AND e = 'root' IF n = ?; \
         INSERT INTO dl.j (s, e, v) VALUES ('race', ?, 'x'); APPLY BATCH";
    let read = session.prepare(read).await?;
    let cas = session.prepare(cas).await?;
    let mut tally = Tally::default();
    let mut known = Vec::new();
    for round in 0..ROUNDS {
        let rows = session.execute_unpaged(&read, ()).await?;
        let rows = rows.into_rows_result()?;
        let (n,) = rows.single_row::<(i32,)>()?;
        let row = format!("w{who:02}-{round:03}");
        // 500 ms is the default uncertainty, so these leave 0 to 2.8 s to commit.
        let slack = 500 + i64::try_from((who * 7 + round * 13) % 71)? * 40;
        let values = (epoch_ms(slack)?, n + 1, n, row.as_str());
        match session.execute_unpaged(&cas, values).await {
            Ok(reply) => {
                let v = verdict(reply)?;
                match v {
                    Verdict::Applied => tally.applied += 1,
                    Verdict::ConditionFailed => tally.failed += 1,
                    Verdict::Missed => tally.missed += 1,
                }
                known.push((row, v == Verdict::Applied));
            }
            Err(_) => tally.unknown += 1,
        }
    }
    Ok((tally, known))
}

/// Every known reply must match the rows, and the counter must equal them.
async fn check_race(sessions: &[Arc<Session>]) -> Result<()> {
    let seed = "INSERT INTO dl.j (s, e, n, v) VALUES ('race', 'root', 0, 'c')";
    sessions[0].query_unpaged(seed, ()).await?;
    let mut tasks = Vec::new();
    for who in 0..sessions.len() * WRITERS_PER_NODE {
        let session = Arc::clone(&sessions[who % sessions.len()]);
        tasks.push(tokio::spawn(race_writer(session, who)));
    }
    let mut total = Tally::default();
    let mut known = Vec::new();
    for task in tasks {
        let (tally, replies) = task.await??;
        total.applied += tally.applied;
        total.failed += tally.failed;
        total.missed += tally.missed;
        total.unknown += tally.unknown;
        known.extend(replies);
    }
    println!("race: {total:?}");
    for (i, session) in sessions.iter().enumerate() {
        let rows = rows_of(session, "race").await?;
        for (row, applied) in &known {
            let present = rows.iter().any(|(e, _)| e == row);
            ensure!(
                present == *applied,
                "node {i}: {row} applied={applied}, present={present}"
            );
        }
        let counter = "SELECT n FROM dl.j WHERE s = 'race' AND e = 'root'";
        let result = session
            .query_unpaged(counter, ())
            .await?
            .into_rows_result()?;
        let (n,) = result.single_row::<(i32,)>()?;
        ensure!(
            usize::try_from(n)? == rows.len() - 1,
            "node {i}: counter {n}, {} rows",
            rows.len() - 1
        );
    }
    ensure!(total.applied > 0, "no write of the race applied");
    ensure!(total.missed > 0, "no write of the race missed its deadline");
    Ok(())
}

async fn check(contacts: &[String]) -> Result<()> {
    let mut sessions = Vec::new();
    for contact in contacts {
        sessions.push(Arc::new(pinned(contact).await?));
    }
    create(&sessions[0]).await?;
    for (i, session) in sessions.iter().enumerate() {
        check_statements(session, &format!("st-{i}")).await?;
        check_batches(session, &format!("ba-{i}")).await?;
        println!("node {i}: statements and batches ok");
    }
    check_race(&sessions).await
}

async fn stall(contacts: &[String], deadline_ms: &str) -> Result<()> {
    let session = pinned(&contacts[0]).await?;
    println!("ready");
    tokio::task::spawn_blocking(|| std::io::stdin().read_line(&mut String::new())).await??;
    let deadline = epoch_ms(deadline_ms.parse()?)?;
    let cql = format!(
        "BEGIN BATCH USING DEADLINE {deadline} \
         INSERT INTO dl.j (s, e, v) VALUES ('stall', 'root', 'late') IF NOT EXISTS; \
         INSERT INTO dl.j (s, e, v) VALUES ('stall', 'audit', 'late'); APPLY BATCH"
    );
    // The caller resumes the replicas once this instant has passed.
    println!("deadline {deadline}");
    match session.query_unpaged(cql, ()).await {
        Ok(result) => println!("reply: {:?}", verdict(result)?),
        Err(e) => println!("unknown result: {e}"),
    }
    Ok(())
}

async fn settle(contacts: &[String]) -> Result<()> {
    for (i, contact) in contacts.iter().enumerate() {
        let session = pinned(contact).await?;
        let cql = "INSERT INTO dl.j (s, e, v) VALUES ('stall', 'root', 'settled') \
                   IF NOT EXISTS USING DEADLINE ?";
        let got = run(&session, cql, (epoch_ms(10_000)?,)).await?;
        let want = [Verdict::Applied, Verdict::ConditionFailed][usize::from(i > 0)];
        ensure!(got == want, "settle via {contact}: {got:?}, want {want:?}");
        let rows = rows_of(&session, "stall").await?;
        ensure!(rows == [("root".into(), "settled".into())], "{rows:?}");
    }
    println!("settled: the stalled write never applied");
    Ok(())
}

async fn refused(contacts: &[String]) -> Result<()> {
    for contact in contacts {
        let session = pinned(contact).await?;
        create(&session).await?;
        let with = format!(
            "UPDATE dl.j USING DEADLINE {} SET v = 'x' WHERE s = 'mixed' AND e = 'r' IF v = null",
            epoch_ms(10_000)?
        );
        match session.query_unpaged(with, ()).await {
            Ok(_) => bail!("{contact} accepted a deadline"),
            Err(e) => println!("{contact} refused: {e}"),
        }
        let without = "INSERT INTO dl.j (s, e, v) VALUES ('mixed', 'r', 'x') IF NOT EXISTS";
        session
            .query_unpaged(without, ())
            .await
            .context("no deadline")?;
        let delete = "DELETE FROM dl.j WHERE s = 'mixed' AND e = 'r' IF EXISTS";
        session
            .query_unpaged(delete, ())
            .await
            .context("no deadline")?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (mode, rest) = args.split_first().context("a mode is required")?;
    ensure!(!rest.is_empty(), "at least one host:port is required");
    match mode.as_str() {
        "check" => check(rest).await?,
        "stall" => stall(&rest[1..], &rest[0]).await?,
        "settle" => settle(rest).await?,
        "refused" => refused(rest).await?,
        other => bail!("unknown mode {other}"),
    }
    println!("{mode}: ok");
    Ok(())
}
