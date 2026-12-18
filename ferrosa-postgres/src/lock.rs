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

//! Module: `LOCK TABLE` — Ecto's migration lock, given real semantics.
//!
//! Ecto takes `LOCK TABLE "schema_migrations" IN SHARE UPDATE EXCLUSIVE MODE` at the start
//! of every migration transaction so that two nodes migrating at once run one after the
//! other. Accepting it as a no-op would let both migrate concurrently. What it does here:
//!
//! * **Only inside a transaction block** (`25P01` otherwise, as PostgreSQL), and the table
//!   must exist (`42P01`), checked before anything is taken.
//! * **Standalone (Direct) node: a real, blocking lock**, held until `COMMIT`/`ROLLBACK`
//!   through the writer-ownership registry (`writer_ownership`, with its deadlock detection,
//!   `40P01`). Every mode takes the table's *table-lock slot*, so a `LOCK` waits for every
//!   other `LOCK` of the table (PostgreSQL lets some weak pairs share; never weaker here).
//!   Only `SHARE` and stronger also take the table's writer stripes, so exactly those modes
//!   block plain writers, as PostgreSQL's matrix says (`Sql/TableLock.lean`
//!   `impl_blocks_writers_iff_pg`). `SHARE UPDATE EXCLUSIVE` therefore admits writers: Ecto
//!   inserts its version row from another connection while holding it, and blocking that
//!   deadlocked every migration run (found by the live Oban probe). Readers are never
//!   blocked.
//! * **Every node: the table enters the transaction's read set**, so a serializable
//!   transaction — every transaction block on a cluster, which runs on Accord (D11) — fails
//!   at `COMMIT` with `40001` if another transaction wrote the table after it began. On a
//!   cluster that is the whole lock: optimistic, not blocking. Two concurrent migrators
//!   both proceed, and the one that commits second is refused, which is what Ecto's lock is
//!   for (the migration runs once). Writer ownership is node-local, so it is not taken on a
//!   cluster, where it would protect nothing.
//! * `NOWAIT` is refused at parse time (the Direct lock waits).
//!
//! Last revised: 2026-11-08

use ferrosa_sql::{LockMode, LockStmt};

use crate::extended::Session;
use crate::messages::BackendMessage;
use crate::mvcc::writer_ownership::STRIPES;
use crate::query::error_response;
use crate::server::QueryContext;

/// Execute `LOCK TABLE` for `session`. An error leaves the caller to abort the block.
pub(crate) async fn lock_tables(
    ctx: &QueryContext,
    session: &mut Session,
    stmt: &LockStmt,
) -> Vec<BackendMessage> {
    if !session.in_txn() {
        return vec![error_response(
            "25P01",
            "LOCK TABLE can only be used in transaction blocks",
        )];
    }
    let targets = match resolve(ctx, stmt) {
        Ok(targets) => targets,
        Err(error) => return vec![error],
    };
    for (name, id) in targets {
        if let Err(error) = lock_one(ctx, session, name, id, stmt.mode).await {
            return vec![error];
        }
    }
    vec![BackendMessage::CommandComplete {
        tag: "LOCK TABLE".to_string(),
    }]
}

/// Resolve every named table to its qualified name and incarnation before taking anything,
/// so a missing table takes no lock.
fn resolve(
    ctx: &QueryContext,
    stmt: &LockStmt,
) -> Result<Vec<(String, uuid::Uuid)>, BackendMessage> {
    let snapshot = ctx.schema.snapshot();
    stmt.tables
        .iter()
        .map(|t| {
            let keyspace = t.schema.as_deref().unwrap_or(&ctx.default_schema);
            snapshot
                .tables
                // The table map is keyed by an owned pair, so a lookup needs one.
                .get(&(keyspace.to_string(), t.table.clone()))
                .map(|meta| (format!("{keyspace}.{}", t.table), meta.id))
                .ok_or_else(|| {
                    error_response("42P01", &format!("relation \"{}\" does not exist", t.table))
                })
        })
        .collect()
}

/// Whether `mode` conflicts with plain writers (PostgreSQL's ROW EXCLUSIVE).
fn blocks_writers(mode: LockMode) -> bool {
    matches!(
        mode,
        LockMode::Share
            | LockMode::ShareRowExclusive
            | LockMode::Exclusive
            | LockMode::AccessExclusive
    )
}

/// The registry key of `table`'s table-lock slot: a key no row write ever takes, so
/// only `LOCK` statements meet there.
fn table_lock_key(table: uuid::Uuid) -> uuid::Uuid {
    const TABLE_LOCK_MASK: u128 = 0x7461_626c_655f_6c6f_636b_5f73_6c6f_7400; // "table_lock_slot"
    uuid::Uuid::from_u128(table.as_u128() ^ TABLE_LOCK_MASK)
}

async fn lock_one(
    ctx: &QueryContext,
    session: &mut Session,
    name: String,
    id: uuid::Uuid,
    mode: LockMode,
) -> Result<(), BackendMessage> {
    if ctx.accord.committer().is_none() {
        let writers = &mut session.txn_writes_mut().writers;
        writers
            .acquire(&ctx.mvcc.writers, table_lock_key(id), 0)
            .await?;
        if blocks_writers(mode) {
            for slot in 0..STRIPES {
                writers.acquire(&ctx.mvcc.writers, id, slot).await?;
            }
        }
    }
    if let Some(snapshot) = session.txn_snapshot() {
        ctx.mvcc
            .bind_relation(snapshot, &name, id)
            .map_err(|_| error_response("40001", "table incarnation changed during transaction"))?;
    }
    session.txn_read_tables_mut().insert(name);
    Ok(())
}
