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

//! Module: `USING DEADLINE` on conditional statements and batches.
//! Correctness: a deadline is honoured or its statement is refused; no path
//! ignores one.
//! Last revised: 2026-12-16
//! Last changed: New.
//!
//! [`statement_deadline`] runs at the top of [`route`](super::route) and the
//! transaction path refuses a deadline when a statement is staged, so every
//! statement that carries one passes a check before it can write. The prepared
//! and literal INSERT fast paths, which skip `route`, hand such a statement on.
//!
//! A cluster enforces it in Accord (`ferrosa_cluster::accord::deadline`). A
//! standalone node enforces it under the partition lock, after the current row
//! was read and before the write.

use ferrosa_cluster::accord::DeadlineClock;
use ferrosa_common::accord::WriteDeadline;

use super::*;
use crate::accord_router::{statement_is_lwt, DEADLINE_EXCEEDED_COLUMN};

/// The instant `stmt` must execute before, or `None` without a deadline.
///
/// Refuses a deadline on anything but a conditional statement, and a value that
/// is not a usable instant (null, unset, zero, negative, out of range). A batch
/// is bounded by the earliest of its own deadline and its members'.
pub(super) fn statement_deadline(stmt: &Statement) -> Result<Option<WriteDeadline>, CqlError> {
    let term = match stmt {
        Statement::Batch(batch) => return batch_deadline(batch, stmt),
        Statement::InTransaction { inner, .. } => {
            refuse_deadline_in_transaction(inner)?;
            return Ok(None);
        }
        _ => deadline_term(stmt),
    };
    let Some(term) = term else {
        return Ok(None);
    };
    require_conditional(stmt)?;
    deadline_value(term).map(Some)
}

/// A transaction's writes are staged and commit together later, so no one
/// statement of it can carry a deadline.
pub(super) fn refuse_deadline_in_transaction(stmt: &Statement) -> Result<(), CqlError> {
    if deadline_term(stmt).is_none() {
        return Ok(());
    }
    Err(CqlError::Invalid(
        "USING DEADLINE cannot be used inside a transaction: it bounds one conditional \
         statement or BATCH"
            .into(),
    ))
}

fn batch_deadline(
    batch: &BatchStatement,
    stmt: &Statement,
) -> Result<Option<WriteDeadline>, CqlError> {
    let mut earliest = None;
    if let Some(term) = &batch.using_deadline {
        require_conditional(stmt)?;
        earliest = Some(deadline_value(term)?);
    }
    for member in &batch.statements {
        // A batch cannot nest, so this recurses once.
        if let Some(deadline) = statement_deadline(member)? {
            earliest = Some(earliest.map_or(deadline, |e: WriteDeadline| e.min(deadline)));
        }
    }
    Ok(earliest)
}

fn deadline_term(stmt: &Statement) -> Option<&Term> {
    match stmt {
        Statement::Insert(s) => s.using_deadline.as_ref(),
        Statement::Update(s) => s.using_deadline.as_ref(),
        Statement::Delete(s) => s.using_deadline.as_ref(),
        Statement::Batch(b) => b.using_deadline.as_ref(),
        _ => None,
    }
}

fn require_conditional(stmt: &Statement) -> Result<(), CqlError> {
    if statement_is_lwt(stmt) {
        return Ok(());
    }
    Err(CqlError::Invalid(
        "USING DEADLINE needs a condition (IF ...): an unconditional write has no agreed \
         execution time to compare it with"
            .into(),
    ))
}

fn deadline_value(term: &Term) -> Result<WriteDeadline, CqlError> {
    let value = match term {
        Term::IntegerLiteral(ms) => WriteDeadline::from_epoch_ms(*ms),
        _ => None,
    };
    value.ok_or_else(|| {
        CqlError::Invalid(
            "USING DEADLINE takes a positive bigint: milliseconds since the Unix epoch".into(),
        )
    })
}

/// Whether a standalone node may no longer apply a write with `deadline`. The
/// caller holds the partition lock and writes right after.
pub(super) fn deadline_passed(deadline: Option<WriteDeadline>) -> bool {
    deadline.is_some_and(|deadline| DeadlineClock::configured().reached(deadline))
}

/// `[applied]=false, [deadline_exceeded]=true`: nothing was written.
pub(super) fn encode_missed_deadline(keyspace: &str, table: &str) -> BytesMut {
    encode_flags(
        keyspace,
        table,
        &[(APPLIED, false), (DEADLINE_EXCEEDED_COLUMN, true)],
    )
}

/// The result of a conditional write that applied.
pub(super) fn encode_lwt_success(keyspace: &str, table: &str, with_deadline: bool) -> BytesMut {
    let flags = [(APPLIED, true), (DEADLINE_EXCEEDED_COLUMN, false)];
    let shown = if with_deadline {
        &flags[..]
    } else {
        &flags[..1]
    };
    encode_flags(keyspace, table, shown)
}

const APPLIED: &str = "[applied]";

fn encode_flags(keyspace: &str, table: &str, flags: &[(&str, bool)]) -> BytesMut {
    let names: Vec<String> = flags.iter().map(|(name, _)| name.to_string()).collect();
    let types = vec![CqlType::Boolean; flags.len()];
    let row = flags
        .iter()
        .map(|(_, value)| Some(CqlValue::Boolean(*value)))
        .collect();
    result::encode_rows(&names, &types, keyspace, table, &[row])
}

/// Refuse a deadline while any known member of the cluster runs a build that
/// would ignore it.
///
/// A node this one never connected to is not a reason to refuse: it cannot
/// vote before a handshake tells its build, and the coordinator asks each
/// replica's capability again before the first message.
pub(super) async fn require_cluster_honours_deadlines(state: &SharedState) -> Result<(), CqlError> {
    use ferrosa_schema::system::peers::ClusterState as _;
    let Some(manager) = &state.peer_manager else {
        return Ok(());
    };
    for peer in state.cluster_state.load().peers() {
        let caps = manager.peer_capabilities(peer.host_id).await;
        if caps.is_some_and(|c| c & ferrosa_net::handshake::CAP_ACCORD_DEADLINE == 0) {
            return Err(unsupported_by(peer.host_id));
        }
    }
    Ok(())
}

pub(super) fn unsupported_by(host: uuid::Uuid) -> CqlError {
    CqlError::Invalid(format!(
        "USING DEADLINE needs every node of the cluster to run a build that honours it; \
         node {host} does not. Finish the upgrade first"
    ))
}
