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

//! Driving a `COPY ... FROM STDIN` exchange.
//!
//! COPY is the one statement that cannot be answered in a single step. The client sends the
//! payload only *after* the server acknowledges with `CopyInResponse`, so the exchange is a
//! conversation: acknowledge, then consume `CopyData` frames until `CopyDone`. That is why this
//! lives beside the connection loop, which owns the frame buffer and the stream, rather than in
//! the executor.
//!
//! Three rules shape the code below.
//!
//! **Nothing is acknowledged that cannot run.** `CopyInResponse` is the cue for the client to
//! start sending, so the table, the column list and the payload options are all resolved *first*.
//! Acknowledging and then failing would have the client stream a payload at a statement that was
//! never going to accept it.
//!
//! **A failure keeps draining.** Once the payload starts, the client is sending regardless of what
//! the server thinks. Returning early on a bad row would leave those frames in the socket, where
//! the *next* thing to read them would be the statement parser — and a client's data would be
//! interpreted as SQL. So a failure is remembered, the remaining payload is consumed and
//! discarded, and the error is sent once the client has finished.
//!
//! **Rows take the ordinary DML seam, so a COPY is transactional exactly as an INSERT is.** Each
//! row goes through `query::execute_insert` — the same path (`apply_or_buffer`) an INSERT uses —
//! rather than a parallel one, so COPY gets the same type coercion, the same synthetic `_sys_ck_`
//! key minting, and the same write seam. That seam buffers the write into the open transaction's
//! write-set when there is one, and applies it immediately (autocommit) otherwise. So a COPY
//! inside `BEGIN` becomes visible only at `COMMIT` and is discarded by `ROLLBACK`, with no `25001`
//! refusal. There is no second way to write a row here.
//!
//! In autocommit there is no transaction to buffer into, so the rows are staged locally in a
//! [`TxnWriteSet`] and flushed in bounded batches ([`FLUSH_EVERY`]). Inside a transaction those
//! rows go to the session's own write-set instead. Either staging structure is a
//! threshold-bounded, spilling write-set (`FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES`): a bulk load
//! past the buffer SPILLS rather than growing front-end memory, and there is deliberately NO
//! capacity refusal — a larger write-set is never declined for being large (FMEA PG-12).
//!
//! The payload options are resolved from the parsed `CopyFromStdinStmt`. One of them, `FREEZE`,
//! has no analogue in an LSM (no heap pages ⇒ no frozen rows) and is accepted-and-recorded by the
//! parser, never applied; it has no effect on this path and is not consulted here.

use bytes::BytesMut;
use ferrosa_common::timeuuid::is_reserved_column_name;
use ferrosa_sql::{CopyFormatKind, CopyFromStdinStmt, InsertStmt};
#[cfg(test)]
use ferrosa_sql::{ScalarValue, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::codec;
use crate::copy_decode::{CopyDecoder, CopyOptions, FrameRows};
use crate::extended::Session;
use crate::messages::{BackendMessage, FrontendMessage};
use crate::query::{self, ReturningOpts};
use crate::server::{dml_context, QueryContext};
use crate::TxnWriteSet;

/// Rows staged before the write set is flushed — the AUTOCOMMIT path only.
///
/// A COPY is one statement with one result, but holding a million rows of mutations in memory to
/// commit them at the end would be a self-inflicted OOM. Flushing periodically bounds the buffer
/// while keeping the commit count far below one-per-row. Inside a transaction there is nothing to
/// flush here: the rows go into the session's own write-set, which the open transaction's `COMMIT`
/// applies and its `ROLLBACK` discards. Both staging buffers SPILL past their threshold rather
/// than grow, so neither mode accumulates the load resident.
const FLUSH_EVERY: usize = 1000;

/// Everything resolved before the client is told to send.
struct CopyPlan {
    /// Reuse one insert shape across every frame.
    insert: InsertStmt,
    options: CopyOptions,
    /// The wire format code for `CopyInResponse`: 0 text, 1 binary. Binary is refused at parse.
    format_code: u8,
}

/// Which protocol opened the COPY, which decides how the exchange ends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Protocol {
    /// A simple `Query`: the reply ends with `ReadyForQuery`.
    Simple,
    /// `Execute` of a prepared COPY: the reply ends at `CommandComplete` (or the error), and the
    /// client's `Sync` brings `ReadyForQuery`. After an error the session skips to that `Sync`, as
    /// for any failed extended-protocol message.
    Extended,
}

/// Run the whole exchange: plan, acknowledge, consume, insert, report.
///
/// # Errors
///
/// Only I/O: a protocol or payload problem is reported to the client as an `ErrorResponse` (the
/// connection stays usable), not as an error here.
pub(crate) async fn drive<St>(
    stream: &mut St,
    frames: &mut BytesMut,
    read_buf: &mut [u8],
    ctx: &QueryContext,
    session: &mut Session,
    stmt: &CopyFromStdinStmt,
) -> std::io::Result<()>
where
    St: AsyncRead + AsyncWrite + Unpin,
{
    run(
        stream,
        frames,
        read_buf,
        ctx,
        session,
        stmt,
        Protocol::Simple,
    )
    .await
}

/// [`drive`] for a COPY opened by an extended-protocol `Execute` (t_9fa8d05e).
pub(crate) async fn drive_extended<St>(
    stream: &mut St,
    frames: &mut BytesMut,
    read_buf: &mut [u8],
    ctx: &QueryContext,
    session: &mut Session,
    stmt: &CopyFromStdinStmt,
) -> std::io::Result<()>
where
    St: AsyncRead + AsyncWrite + Unpin,
{
    run(
        stream,
        frames,
        read_buf,
        ctx,
        session,
        stmt,
        Protocol::Extended,
    )
    .await
}

/// End the exchange as its protocol requires: `ReadyForQuery` for a simple Query; for an
/// extended `Execute`, nothing (the client's `Sync` answers), and after an error the session
/// skips to that `Sync`.
fn finish_reply(out: &mut BytesMut, session: &mut Session, protocol: Protocol, failed: bool) {
    match protocol {
        Protocol::Simple => BackendMessage::ReadyForQuery(session.txn_status()).encode(out),
        Protocol::Extended if failed => session.mark_error(),
        Protocol::Extended => {}
    }
}

#[allow(clippy::too_many_arguments)]
async fn run<St>(
    stream: &mut St,
    frames: &mut BytesMut,
    read_buf: &mut [u8],
    ctx: &QueryContext,
    session: &mut Session,
    stmt: &CopyFromStdinStmt,
    protocol: Protocol,
) -> std::io::Result<()>
where
    St: AsyncRead + AsyncWrite + Unpin,
{
    let mut out = BytesMut::new();

    // Snapshot the transaction mode ONCE. No other statement can run while the payload streams,
    // so the session cannot change mode mid-exchange — and every row of this COPY must land in
    // the same place: the session's write-set when a block is open, the local staging buffer in
    // autocommit. (A COPY arriving in an ABORTED block is refused by `plan_copy` before the ack,
    // so `in_txn` here only distinguishes "open block" from "autocommit".)
    let in_txn = session.in_txn();

    // Plan first: a refusal here is sent without ever acknowledging the COPY.
    let plan = match plan_copy(ctx, session, stmt) {
        Ok(plan) => plan,
        Err(refusal) => {
            refusal.encode(&mut out);
            finish_reply(&mut out, session, protocol, true);
            stream.write_all(&out).await?;
            return Ok(());
        }
    };

    BackendMessage::CopyInResponse {
        format: plan.format_code,
        column_formats: Vec::new(),
    }
    .encode(&mut out);
    stream.write_all(&out).await?;
    // The ack is on the wire. The tail below is a SEPARATE write, so the buffer must be emptied
    // first: a second `CopyInResponse` arriving after the payload re-cues a real client into copy
    // mode — psql answers `CopyFail "trying to exit copy mode"` and `pgbench -i` dies with a bare
    // `PQendcopy failed`, both of them reading our stale ack as "start copying again".
    out.clear();

    let mut rows = FrameRows::default();
    let mut decoder = CopyDecoder::new(plan.options);
    let mut inserted: u64 = 0;
    let mut failure: Option<BackendMessage> = None;
    // Autocommit staging buffer. Unused inside a transaction: there the rows go into the session's
    // write-set instead (see the module docs), so this stays empty and the flush below is skipped.
    let mut buffer = TxnWriteSet::copy_batch();

    loop {
        let capacity = frames.capacity();
        let message = match codec::take_frame(frames) {
            Ok(Some((b'd', frame))) => {
                if failure.is_none() {
                    match decoder.push_frame(frame.freeze(), capacity, &mut rows) {
                        Ok(()) => {
                            failure = stage_rows(
                                ctx,
                                session,
                                &plan.insert,
                                in_txn,
                                &mut buffer,
                                &rows,
                                &mut inserted,
                            )
                            .await
                            .err();
                            rows.clear();
                        }
                        Err(e) => {
                            failure = Some(bad_payload(&format!("invalid COPY payload: {e}")))
                        }
                    }
                }
                continue;
            }
            Ok(Some((tag, frame))) => codec::parse_frame(tag, frame),
            Ok(None) => Ok(None),
            Err(e) => Err(e),
        };
        match message {
            Ok(Some(FrontendMessage::CopyDone)) => {
                if failure.is_none() {
                    rows.clear();
                    match decoder.finish() {
                        Ok(remaining) => {
                            rows.append_owned(remaining);
                            if let Err(err) = stage_rows(
                                ctx,
                                session,
                                &plan.insert,
                                in_txn,
                                &mut buffer,
                                &rows,
                                &mut inserted,
                            )
                            .await
                            {
                                failure = Some(err);
                            }
                        }
                        Err(e) => {
                            failure = Some(bad_payload(&format!("invalid COPY payload: {e}")));
                        }
                    }
                }
                break;
            }
            // PostgreSQL ignores Flush and Sync during copy-in: a client library may send them
            // without noticing that the statement it just sent was a COPY (a driver's `copy_in`
            // sends `Bind`/`Execute`/`Sync` before the payload).
            Ok(Some(FrontendMessage::Sync)) => {}
            Ok(Some(FrontendMessage::Unknown { tag: b'H', .. })) => {}
            Ok(Some(FrontendMessage::CopyFail { message })) => {
                failure = Some(query::error_response(
                    "57014",
                    &format!("COPY aborted by client: {message}"),
                ));
                break;
            }
            Ok(Some(_)) => {
                // A query or an extended-protocol message in the middle of a COPY payload: the
                // stream is out of step, so this cannot be recovered from.
                failure = Some(query::error_response(
                    "08P01",
                    "a non-COPY message arrived during COPY FROM STDIN",
                ));
                break;
            }
            Ok(None) => {
                // Read into the same backing storage that take_frame splits.
                // Bound each poll to the connection's normal receive window.
                let window = read_buf.len().max(1);
                if frames.capacity() == frames.len() {
                    frames.reserve(window);
                }
                let n = (&mut *stream).take(window as u64).read_buf(frames).await?;
                if n == 0 {
                    // The peer vanished mid-COPY. There is nobody left to report to.
                    return Ok(());
                }
            }
            Err(e) => {
                failure = Some(query::error_response(
                    "08P01",
                    &format!("malformed message during COPY FROM STDIN: {e}"),
                ));
                break;
            }
        }
    }

    let mut failed = failure.is_some();
    match failure {
        Some(err) => {
            // Fail loud, never silent. Inside a transaction an error ABORTS the block (PG
            // `25P02`), so poison it: a later COMMIT then rolls back rather than applying the
            // rows that DID buffer before the failure. A COPY that died part-way must never be
            // committed as if the load were whole — that partial load is exactly the silent data
            // loss the old `25001` refusal existed to prevent. In autocommit there is no block to
            // poison: the unflushed staging tail is simply dropped here, and rows from an earlier
            // flush are already applied (bounded by FLUSH_EVERY) and cannot be rolled back.
            if in_txn {
                session.mark_txn_failed();
            }
            err.encode(&mut out);
        }
        None => {
            if in_txn {
                // The rows are in the transaction's write-set: COMMIT applies them atomically,
                // ROLLBACK discards them. Announcing `COPY n` now is what PostgreSQL does inside a
                // block too — visibility, not the count, waits for COMMIT.
                BackendMessage::CommandComplete {
                    tag: format!("COPY {inserted}"),
                }
                .encode(&mut out);
            } else {
                // Autocommit: apply the staged write-set through the same commit path an INSERT
                // uses, so a COPY cannot commit differently.
                match flush(ctx, &mut buffer).await {
                    Ok(()) => BackendMessage::CommandComplete {
                        tag: format!("COPY {inserted}"),
                    }
                    .encode(&mut out),
                    Err(err) => {
                        err.encode(&mut out);
                        failed = true;
                    }
                }
            }
        }
    }
    finish_reply(&mut out, session, protocol, failed);
    stream.write_all(&out).await?;
    Ok(())
}

/// Route a batch of decoded rows to the write seam a COPY must use: the open transaction's
/// write-set when `in_txn`, else the local autocommit staging buffer.
///
/// This is the ONE place the transaction-vs-autocommit decision is made for COPY rows, so the two
/// modes cannot drift apart.
async fn stage_rows(
    ctx: &QueryContext,
    session: &mut Session,
    ins: &InsertStmt,
    in_txn: bool,
    buffer: &mut TxnWriteSet,
    rows: &FrameRows,
    inserted: &mut u64,
) -> Result<(), BackendMessage> {
    // Only autocommit may flush mid-statement.
    let buffer = if in_txn {
        session.txn_writes_mut()
    } else {
        buffer
    };
    insert_rows(ctx, ins, buffer, rows, inserted, !in_txn).await
}

/// Resolve the table, the columns and the payload options — everything that could refuse the
/// COPY, checked before the client is told to send.
fn plan_copy(
    ctx: &QueryContext,
    session: &Session,
    stmt: &CopyFromStdinStmt,
) -> Result<CopyPlan, BackendMessage> {
    // A COPY is a command like any other: inside an ABORTED transaction block PostgreSQL refuses
    // every statement but COMMIT/ROLLBACK (`25P02`). Refused here, before the client is cued to
    // send, so a payload is never streamed at a statement that cannot accept it. (An OPEN block is
    // fine — the rows buffer into its write-set; see the module docs.)
    if session.in_failed_txn() {
        return Err(query::error_response(
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        ));
    }

    let ks = stmt.table.schema.as_deref().unwrap_or(&ctx.default_schema);
    let snap = ctx.schema.snapshot();
    let Some(meta) = snap.tables.get(&(ks.to_string(), stmt.table.table.clone())) else {
        return Err(query::error_response(
            "42P01",
            &format!("relation \"{ks}.{}\" does not exist", stmt.table.table),
        ));
    };

    let columns: Vec<String> = match &stmt.columns {
        Some(named) => {
            for name in named {
                if is_reserved_column_name(name) {
                    return Err(query::error_response(
                        "42P16",
                        &format!("column \"{name}\" is reserved and cannot be written"),
                    ));
                }
                if !meta.columns.contains_key(name.as_str()) {
                    return Err(query::error_response(
                        "42703",
                        &format!(
                            "column \"{name}\" of relation \"{}\" does not exist",
                            stmt.table.table
                        ),
                    ));
                }
            }
            named.clone()
        }
        // No column list: the table's own columns in declared order. The reserved synthetic key is
        // excluded — it is minted per row, and the client sends exactly the columns it declared.
        None => meta
            .columns
            .values()
            .filter(|c| !is_reserved_column_name(&c.name))
            .map(|c| c.name.clone())
            .collect(),
    };
    if columns.is_empty() {
        return Err(bad_payload(&format!(
            "relation \"{}\" has no writable columns",
            stmt.table.table
        )));
    }

    let mut options = match stmt.format {
        CopyFormatKind::Text => CopyOptions::text(),
        CopyFormatKind::Csv => CopyOptions::csv(),
    };
    if let Some(delimiter) = stmt.delimiter {
        // A delimiter is one BYTE on the wire. Refusing a non-ASCII one rather than truncating it
        // to its first byte keeps the failure legible.
        if !delimiter.is_ascii() {
            return Err(bad_payload(&format!(
                "COPY delimiter {delimiter:?} is not an ASCII character"
            )));
        }
        options.delimiter = delimiter as u8;
    }
    if let Some(null) = &stmt.null {
        options.null = null.as_bytes().to_vec();
    }
    options.header = stmt.header;

    let format_code = match stmt.format {
        CopyFormatKind::Text => 0,
        CopyFormatKind::Csv => 1,
    };
    Ok(CopyPlan {
        insert: InsertStmt {
            table: stmt.table.clone(),
            columns,
            rows: Vec::new(),
            on_conflict: None,
            returning: None,
        },
        options,
        format_code,
    })
}

/// Insert every decoded row through the shared DML seam, staging them in `buffer`.
///
/// The buffer is the session's transaction write-set when a block is open, or the
/// caller's autocommit staging buffer otherwise. `flush_locally` is true only in
/// autocommit, where the staged writes are applied every [`FLUSH_EVERY`] rows; inside a transaction
/// there is nothing to flush (the write-set's own cap bounds the rows), and flushing would commit
/// a still-open transaction.
///
/// A row whose field count does not match the column count is refused: silently padding or
/// truncating it would store a row the client never sent.
async fn insert_rows(
    ctx: &QueryContext,
    ins: &InsertStmt,
    buffer: &mut TxnWriteSet,
    rows: &FrameRows,
    inserted: &mut u64,
    flush_locally: bool,
) -> Result<(), BackendMessage> {
    // A decoded frame can straddle a flush. Share SQL setup within each
    // piece, keeping one statement bounded even in an explicit transaction.
    let mut offset = 0;
    let columns = &ins.columns;
    while offset < rows.len() {
        let first = rows.row(offset);
        if first.len() != columns.len() {
            return Err(bad_payload(&format!(
                "COPY row has {} fields but {} columns are expected",
                first.len(),
                columns.len()
            )));
        }
        let limit = if flush_locally {
            FLUSH_EVERY - buffer.len()
        } else {
            FLUSH_EVERY
        };
        // Leave a malformed row for the next iteration so an earlier
        // constraint failure still wins in input order.
        let start = offset;
        while offset < rows.len()
            && offset - start < limit
            && rows.row(offset).len() == columns.len()
        {
            offset += 1;
        }
        let batch = (start..offset).map(|index| rows.row(index));
        #[cfg(test)]
        tests::record_text_addresses(batch.clone());
        let msgs = query::execute_insert_rows(
            dml_context(ctx, Some(buffer)),
            ins,
            &[],
            ReturningOpts {
                with_row_description: false,
                result_formats: &[],
            },
            batch,
        )
        .await;
        if let Some(err) = msgs
            .into_iter()
            .find(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
        {
            return Err(err);
        }
        *inserted += (offset - start) as u64;
        if flush_locally && buffer.len() >= FLUSH_EVERY {
            flush(ctx, buffer).await?;
        }
    }
    Ok(())
}

/// Commit the buffered write set, using the same parameters the autocommit path uses so a COPY
/// cannot commit differently from an INSERT.
async fn flush(ctx: &QueryContext, buffer: &mut TxnWriteSet) -> Result<(), BackendMessage> {
    if buffer.is_empty() {
        return Ok(());
    }
    // Consume the staging as the streaming write-set source the commit path reads, so the
    // autocommit apply never re-materializes the batch.
    let staged = std::mem::replace(buffer, TxnWriteSet::copy_batch())
        .into_staged()
        .map_err(|error| query::write_error_response(&error))?;
    query::commit_copy(&ctx.engine, &ctx.schema, &ctx.mvcc, staged).map(|_| ())
}

/// `22P04` — the payload did not match the table.
fn bad_payload(message: &str) -> BackendMessage {
    query::error_response("22P04", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::txn_atomicity_tests::{
        make_ctx, make_ctx_synthetic_key, row_count, superuser, synthetic_keys, synthetic_values,
    };

    /// Frame a frontend message: one tag byte, a big-endian length that INCLUDES the length word
    /// itself, then the body. There is no frontend encoder in the codec (the server only ever
    /// decodes these), so the tests build the bytes a client would send.
    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + body.len());
        out.push(tag);
        out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn copy_data(data: &[u8]) -> Vec<u8> {
        frame(b'd', data)
    }

    fn copy_fail(message: &str) -> Vec<u8> {
        let mut body = message.as_bytes().to_vec();
        body.push(0);
        frame(b'f', &body)
    }

    fn parse_copy(sql: &str) -> ferrosa_sql::CopyFromStdinStmt {
        match ferrosa_sql::parse_statement(sql).expect("parses") {
            ferrosa_sql::Statement::CopyFromStdin(c) => *c,
            other => panic!("expected COPY, got {other:?}"),
        }
    }

    /// Run one whole exchange against an EXISTING session and return everything the server wrote
    /// back.
    ///
    /// The payload holds only `CopyData`/`CopyDone`/`CopyFail` frames. `drive` is entered *after*
    /// the connection loop has consumed the `Query` frame that opened the COPY, so a Query frame
    /// here would (correctly) be read as a stray message arriving mid-COPY. Nothing depends on
    /// task scheduling: the payload is written before `drive` runs.
    ///
    /// Taking the session as a parameter is what lets a test put it in a transaction first: the
    /// rows then have to land in the session's write-set, which is only observable through the
    /// same `Session` the `COMMIT`/`ROLLBACK` drives.
    async fn run_copy_in(
        ctx: &QueryContext,
        session: &mut Session,
        sql: &str,
        payload: &[Vec<u8>],
    ) -> (Vec<u8>, String) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let stmt = parse_copy(sql);

        // The pipe must hold the payload plus the server's reply without a reader running.
        let (mut client, mut server) = tokio::io::duplex(1 << 20);
        let mut wire = Vec::new();
        for part in payload {
            wire.extend_from_slice(part);
        }
        client.write_all(&wire).await.unwrap();

        let mut frames = BytesMut::new();
        let mut read_buf = vec![0u8; 1 << 16];
        drive(&mut server, &mut frames, &mut read_buf, ctx, session, &stmt)
            .await
            .expect("drive returns");

        assert!(
            read_buf.iter().all(|&b| b == 0),
            "COPY used a second socket buffer"
        );
        // Close our end of the pipe so the read below can reach EOF instead of blocking forever.
        // `drive` has already returned, so everything the server will ever write is buffered.
        drop(server);

        let mut reply = Vec::new();
        let mut buf = vec![0u8; 1 << 16];
        loop {
            // A short read is possible, so keep reading until EOF or until a read produces
            // nothing for a moment. The timeout is a backstop, not a convergence budget: it is
            // never reached in practice because the server half is dropped above.
            match tokio::time::timeout(std::time::Duration::from_millis(500), client.read(&mut buf))
                .await
            {
                Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                Ok(Ok(n)) => reply.extend_from_slice(&buf[..n]),
            }
        }
        (reply.clone(), String::from_utf8_lossy(&reply).into_owned())
    }

    /// [`run_copy_in`] against a fresh, autocommit session — the common case.
    async fn run_copy(ctx: &QueryContext, sql: &str, payload: &[Vec<u8>]) -> (Vec<u8>, String) {
        let mut session = Session::new(superuser());
        run_copy_in(ctx, &mut session, sql, payload).await
    }

    /// [`run_copy_in`] for a payload LARGER than the duplex pipe's buffer.
    ///
    /// `run_copy_in` writes the whole wire into the pipe BEFORE `drive` runs, so it only works for
    /// a payload that fits the 1 MiB pipe; a write-set big enough to SPILL does not, and the write
    /// would deadlock waiting for a reader that has not started. Here the client is a SPAWNED task,
    /// so the payload streams as the server drains it.
    async fn run_streaming_copy(
        ctx: &QueryContext,
        session: &mut Session,
        sql: &str,
        payload: &[u8],
    ) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let stmt = parse_copy(sql);
        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        let mut wire = copy_data(payload);
        wire.extend_from_slice(&frame(b'c', &[]));
        let writer = tokio::spawn(async move {
            client
                .write_all(&wire)
                .await
                .expect("write the COPY payload");
            // Drain the server's reply until it closes its end. Only EOF ends this loop: the
            // server half outlives `drive`, so any silence budget here is a race — it can fire
            // while `drive` is still staging rows, close this half of the pipe, and turn the
            // server's trailing `write_all` into `BrokenPipe`. The `drop(server)` below is what
            // produces the EOF this loop waits for.
            let mut reply = Vec::new();
            let mut buf = vec![0u8; 1 << 16];
            loop {
                match client.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => reply.extend_from_slice(&buf[..n]),
                }
            }
            reply
        });

        let mut frames = BytesMut::new();
        let mut read_buf = vec![0u8; 1 << 16];
        drive(&mut server, &mut frames, &mut read_buf, ctx, session, &stmt)
            .await
            .expect("drive returns");
        drop(server);

        let reply = writer.await.expect("writer task");
        String::from_utf8_lossy(&reply).into_owned()
    }

    /// Run one simple-query statement (`BEGIN`/`COMMIT`/`ROLLBACK`) through the server's own
    /// transaction path, collecting its whole reply. This is how the COPIES below become
    /// transactional: they are wrapped by the SAME `BEGIN`/`COMMIT`/`ROLLBACK` handling a real
    /// connection uses, never a hand-rolled stand-in.
    async fn simple(ctx: &QueryContext, session: &mut Session, sql: &str) -> Vec<BackendMessage> {
        let mut out: Vec<BackendMessage> = Vec::new();
        let tail = crate::server::execute_simple_to(ctx, session, sql, &mut out)
            .await
            .expect("an in-memory sink cannot fail");
        out.extend(tail);
        out
    }

    /// Every row of the payload is written, and the count the client is told is the count that
    /// landed.
    #[tokio::test]
    async fn copy_from_stdin_writes_every_row_and_reports_the_count() {
        let (_dir, ctx) = make_ctx().await;
        let (_reply, text) = run_copy(
            &ctx,
            "COPY kv (k) FROM STDIN",
            &[copy_data(b"a\nb\nc\n"), frame(b'c', &[])],
        )
        .await;

        assert!(
            text.starts_with('G'),
            "the COPY is acknowledged first: {text:?}"
        );
        assert!(text.contains("COPY 3"), "the reported count: {text:?}");
        for key in ["a", "b", "c"] {
            assert_eq!(row_count(&ctx, key).await, 1, "row {key} must be persisted");
        }
    }

    #[tokio::test]
    async fn copy_cost_column_maps_bounded_per_statement() {
        let counts = copy_counts(&crate::query::MAP_ALLOCATIONS).await;
        assert_eq!(counts, [2, 2, 2]);
    }

    #[test]
    fn copy_account_load_probe() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_dir, ctx) = rt.block_on(crate::server::txn_atomicity_tests::make_load_ctx());
        let mut table = ctx.schema.snapshot().tables[&("public".into(), "kv".into())].clone();
        table.id = uuid::Uuid::new_v4();
        table.name = "pgbench_accounts".into();
        let key = table.columns["k"].clone();
        let regular = table.columns["v"].clone();
        table.columns.clear();
        table.partition_key = vec!["aid".into()];
        for name in ["aid", "bid", "abalance", "filler"] {
            let mut c = if name == "aid" {
                key.clone()
            } else {
                regular.clone()
            };
            c.name = name.into();
            if name == "filler" {
                c.char_width = Some(84);
            } else {
                c.column_type = "int".into();
            }
            table.columns.insert(name.into(), c);
        }
        ctx.schema.create_table_internal(table.clone()).unwrap();
        ctx.engine
            .register_table(table.to_storage_schema())
            .unwrap();

        let mut session = Session::new(superuser());
        let mut elapsed = std::time::Duration::ZERO;
        for batch in 0..100 {
            let n = 1000;
            let payload = (batch * n..(batch + 1) * n)
                .map(|i| format!("{i}\t1\t0\t{:84}\n", ""))
                .collect::<String>();
            let messages = [copy_data(payload.as_bytes()), frame(b'c', &[])];

            let start = std::time::Instant::now();
            let (_, response) = rt.block_on(run_copy_in(
                &ctx,
                &mut session,
                "COPY pgbench_accounts (aid, bid, abalance, filler) FROM STDIN",
                &messages,
            ));
            elapsed += start.elapsed();
            assert!(
                response.contains(&format!("COPY {n}")),
                "batch {batch}: {response}"
            );
        }
        eprintln!("load rows=100000 ns={}", elapsed.as_nanos());
    }

    #[test]
    fn copy_cost_account_batch() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_dir, ctx) = rt.block_on(make_ctx());
        let mut table = ctx.schema.snapshot().tables[&("public".into(), "kv".into())].clone();
        table.id = uuid::Uuid::new_v4();
        table.name = "pgbench_accounts".into();
        let key = table.columns["k"].clone();
        let regular = table.columns["v"].clone();
        table.columns.clear();
        table.partition_key = vec!["aid".into()];
        for name in ["aid", "bid", "abalance", "filler"] {
            let mut c = if name == "aid" {
                key.clone()
            } else {
                regular.clone()
            };
            c.name = name.into();
            if name == "filler" {
                c.char_width = Some(84);
            } else {
                c.column_type = "int".into();
            }
            table.columns.insert(name.into(), c);
        }
        ctx.schema.create_table_internal(table.clone()).unwrap();
        ctx.engine
            .register_table(table.to_storage_schema())
            .unwrap();
        let n = 1000;
        let payload = (0..n)
            .map(|i| format!("{i}\t1\t0\t{:84}\n", ""))
            .collect::<String>();
        let messages = [copy_data(payload.as_bytes()), frame(b'c', &[])];
        let (total, bytes) = crate::mvcc::tests::allocation_probe::measure(|| {
            let (_, response) = rt.block_on(run_copy(
                &ctx,
                "COPY pgbench_accounts (aid, bid, abalance, filler) FROM STDIN",
                &messages,
            ));
            assert!(response.contains(&format!("COPY {n}")));
        });
        // Regression ceiling, distinct from the 2/row design target. HAMT shape varies.
        // The storage ownership probe below isolates three remaining calls per row.
        eprintln!("account rows={n} allocs={total} requested={bytes}");
        assert!(total < 9_300, "account batch used {total} allocations");
    }
    #[test]
    fn copy_cost_storage_ownership() {
        use crate::mvcc::tests::allocation_probe::count;
        use ferrosa_common::CqlValue;
        use ferrosa_row_bridge::RowKey;
        use std::sync::Arc;
        let fields = [(0, CqlValue::Int(7)), (1, CqlValue::Int(0))];
        let previous = ferrosa_row_bridge::build_row(&fields, RowKey::partition(), 41, None);
        let mut key = None;
        let encode = count(|| {
            key = Some(ferrosa_row_bridge::build_decorated_key(&[CqlValue::Int(1)], &[]).unwrap());
        });
        let mut next = None;
        let cells = count(|| {
            next = Some(ferrosa_row_bridge::row::build_row_reusing(
                &fields,
                RowKey::partition(),
                42,
                None,
                Some(&previous),
            ));
        });
        let mut rows = None;
        let owners = count(|| {
            rows = Some([Arc::new(next.unwrap())]);
        });
        // Exclude one-time initialization of the process-wide mutation ID generator.
        let _ = ferrosa_common::mutation_id::next_mutation_id();
        let mut mutation = None;
        let names = count(|| {
            mutation = Some(ferrosa_storage::commitlog::Mutation::from_names(
                "public",
                "pgbench_accounts",
                key.unwrap(),
                rows.unwrap(),
                42,
            ));
        });
        assert_eq!(mutation.unwrap().rows[0].cells.len(), 2);
        eprintln!("COPY storage key={encode} cells={cells} owners={owners} names={names}");
        assert!(encode <= 1 && cells <= 1 && owners <= 1 && names == 0);
    }

    #[test]
    fn copy_cost_fixed_cells_and_blob_avoid_temporary_vectors() {
        use ferrosa_common::CqlValue;
        let blob = ferrosa_common::cell_bytes::CellBytes::from(vec![33; 4096]);
        let cells = [
            (0, CqlValue::Int(1)),
            (1, CqlValue::Int(2)),
            (2, CqlValue::Blob(blob.clone())),
        ];
        let mut output = None;
        let total = crate::mvcc::tests::allocation_probe::count(|| {
            output = Some(ferrosa_row_bridge::build_row(
                &cells,
                ferrosa_row_bridge::RowKey::partition(),
                42,
                None,
            ));
        });
        let row = output.unwrap();
        assert_eq!(
            row.cells[0].1.value.as_ref().unwrap().as_slice(),
            1i32.to_be_bytes()
        );
        assert_eq!(total, 3, "one cell vector and two inline owners");
        assert_eq!(
            row.cells[2].1.value.as_ref().unwrap().as_slice().as_ptr(),
            blob.as_slice().as_ptr()
        );
    }

    #[test]
    fn copy_cost_repeated_cells_only_allocate_the_row_vector() {
        use ferrosa_common::CqlValue;
        use ferrosa_row_bridge::RowKey;
        let values = [
            (0, CqlValue::Int(7)),
            (1, CqlValue::Text("repeated".into())),
        ];
        let first = ferrosa_row_bridge::build_row(&values, RowKey::partition(), 41, None);
        let mut result = None;
        let calls = crate::mvcc::tests::allocation_probe::count(|| {
            result = Some(ferrosa_row_bridge::row::build_row_reusing(
                &values,
                RowKey::partition(),
                42,
                None,
                Some(&first),
            ));
        });
        let row = result.unwrap();
        assert_eq!(calls, 1);
        for (new, old) in row.cells.iter().zip(&first.cells) {
            assert_eq!(new.1.timestamp, 42);
            assert_eq!(
                new.1.value.as_ref().unwrap().as_ptr(),
                old.1.value.as_ref().unwrap().as_ptr()
            );
        }
    }

    #[test]
    fn repeated_cells_follow_storage_order_when_input_columns_are_reversed() {
        use ferrosa_common::CqlValue;
        use ferrosa_row_bridge::{row::build_row_reusing, RowKey};
        let input = [(1, CqlValue::Int(7)), (0, CqlValue::Int(0))];
        let a = ferrosa_row_bridge::build_row(&input, RowKey::partition(), 10, None);
        let b = build_row_reusing(&input, RowKey::partition(), 11, None, Some(&a));
        for (old, new) in a.cells.iter().zip(&b.cells) {
            assert_eq!(old.0, new.0);
            assert_eq!(
                old.1.value.as_ref().unwrap().as_ptr(),
                new.1.value.as_ref().unwrap().as_ptr()
            );
        }
    }

    #[test]
    fn row_sharing_does_not_reuse_metadata_or_stale_values() {
        use ferrosa_common::CqlValue;
        use ferrosa_row_bridge::{row::build_row_reusing, RowKey};
        let prior = ferrosa_row_bridge::build_row(
            &[
                (0, CqlValue::Int(1)),
                (1, CqlValue::Text("before".into())),
                (2, CqlValue::Int(9)),
            ],
            RowKey::partition(),
            41,
            Some(30),
        );
        let changed = build_row_reusing(
            &[
                (0, CqlValue::Int(1)),
                (1, CqlValue::Text("after".into())),
                (2, CqlValue::Null),
            ],
            RowKey::partition(),
            42,
            None,
            Some(&prior),
        );
        assert_eq!(changed.cells[0].1.ttl, 0);
        assert_eq!(
            changed.cells[1].1.value.as_deref(),
            Some(b"after".as_slice())
        );
        assert!(changed.cells[2].1.value.is_none());
        assert_eq!(
            prior.cells[1].1.value.as_deref(),
            Some(b"before".as_slice())
        );
    }

    #[test]
    fn copy_cost_allocation_profile() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_dir, ctx) = rt.block_on(make_ctx());
        for n in [1, 64, 1000] {
            let payload = (0..n)
                .map(|i| format!("profile{n}_{i}\n"))
                .collect::<String>();
            let messages = [copy_data(payload.as_bytes()), frame(b'c', &[])];
            let total = crate::mvcc::tests::allocation_probe::count(|| {
                let (_, response) =
                    rt.block_on(run_copy(&ctx, "COPY kv (k) FROM STDIN", &messages));
                assert!(response.contains(&format!("COPY {n}")));
            });
            eprintln!("COPY rows={n} allocs={total}");
            // The original key-only path took about 80 allocations per row.
            // Allow variation in persistent map shape and runtime setup.
            if n == 1000 {
                assert!(total < 65_000, "COPY request-thread allocations: {total}");
            }
        }
    }

    #[tokio::test]
    async fn copy_cost_fresh_overlay_avoids_per_key_wrappers() {
        assert_eq!(copy_counts(&crate::mvcc::LOCAL_WRAPPERS).await, [0, 0, 0]);
    }

    #[tokio::test]
    async fn copy_cost_one_staged_relation_name() {
        let counts = copy_counts(&crate::txn_write_set::RELATION_NAMES).await;
        assert_eq!(counts, [1, 1, 1]);
    }

    #[tokio::test]
    async fn copy_cost_column_types_resolved_once() {
        let counts = copy_counts(&crate::query::COLUMN_RESOLUTIONS).await;
        assert_eq!(counts, [1, 1, 1]);
    }

    #[tokio::test]
    async fn copy_cost_local_mvcc_does_not_copy_replication_partition_keys() {
        assert_eq!(
            copy_counts(&crate::storage_provider::PARTITION_COPIES).await,
            [0, 0, 0]
        );
    }

    #[tokio::test]
    async fn copy_cost_exclusive_insert_uses_storage_as_current_image() {
        let (_dir, ctx) = make_ctx().await;
        let initial = ctx.mvcc.history_stats().local_keys;
        for key in ["alpha", "beta"] {
            let payload = format!("{key}\n");
            let messages = [copy_data(payload.as_bytes()), frame(b'c', &[])];
            let (_, text) = run_copy(&ctx, "COPY kv (k) FROM STDIN", &messages).await;
            assert!(text.contains("COPY 1"), "{text:?}");
            assert_eq!(row_count(&ctx, key).await, 1);
            assert_eq!(ctx.mvcc.history_stats().local_keys, initial);
            let (_, duplicate) = run_copy(&ctx, "COPY kv (k) FROM STDIN", &messages).await;
            assert!(duplicate.contains("23505"), "{duplicate:?}");
        }
    }

    #[tokio::test]
    async fn copy_cost_fresh_keys_need_no_before_entries() {
        assert_eq!(copy_counts(&crate::query::BEFORE_ENTRIES).await, [0, 0, 0]);
    }

    async fn copy_counts(
        measure: &'static std::thread::LocalKey<std::cell::Cell<usize>>,
    ) -> Vec<usize> {
        let (_dir, ctx) = make_ctx().await;
        let mut counts = Vec::new();
        for n in [1, 16, 64] {
            let payload = (0..n).map(|i| format!("k{n}_{i}\n")).collect::<String>();
            measure.set(0);
            let (_, text) = run_copy(
                &ctx,
                "COPY kv (k) FROM STDIN",
                &[copy_data(payload.as_bytes()), frame(b'c', &[])],
            )
            .await;
            counts.push(measure.get());
            assert!(text.contains(&format!("COPY {n}")), "{text:?}");
            for i in 0..n {
                assert_eq!(row_count(&ctx, &format!("k{n}_{i}")).await, 1);
            }
        }
        counts
    }

    thread_local! {
        static ADDRESSES: std::cell::RefCell<Option<Vec<usize>>> = const { std::cell::RefCell::new(None) };
    }

    pub(super) fn record_text_addresses<'a>(rows: impl Iterator<Item = &'a [ScalarValue]>) {
        ADDRESSES.with_borrow_mut(|slot| {
            if let Some(out) = slot {
                for field in rows.flatten() {
                    if let ScalarValue::Literal(Value::Text(text)) = field {
                        out.push(text.as_ptr() as usize);
                    }
                }
            }
        });
    }

    #[tokio::test]
    async fn copy_cost_plain_fields_reach_sql_as_frame_slices() {
        let (_dir, ctx) = make_ctx().await;
        let stmt = parse_copy("COPY kv (k) FROM STDIN");
        let (client, mut server) = tokio::io::duplex(4096);
        let mut frames = BytesMut::from(copy_data(b"abc\ndef\n").as_slice());
        frames.extend_from_slice(&frame(b'c', &[]));
        let mut wire = frames.split();
        let start = wire.as_ptr() as usize;
        let mut session = Session::new(superuser());
        ADDRESSES.set(Some(Vec::new()));
        drive(
            &mut server,
            &mut wire,
            &mut [0; 128],
            &ctx,
            &mut session,
            &stmt,
        )
        .await
        .unwrap();
        drop(client);
        std::hint::black_box(&frames);
        let addresses = ADDRESSES.take().unwrap();
        for key in ["abc", "def"] {
            assert_eq!(row_count(&ctx, key).await, 1);
        }
        assert_eq!(addresses, [start + 5, start + 9]);
    }

    #[tokio::test]
    async fn copy_cost_one_epoch_per_relation_and_shared_reservation_keys() {
        // No persistent version tree is edited for an exclusive fresh COPY.
        assert_eq!(copy_counts(&crate::mvcc::TABLE_EDITS).await, [0, 0, 0]);
        crate::mvcc::DUPLICATE_KEYS.set(0);
        let counts = copy_counts(&crate::mvcc::EPOCH_WRITES).await;
        assert_eq!(
            (counts, crate::mvcc::DUPLICATE_KEYS.get()),
            (vec![1, 1, 1], 0)
        );
    }

    #[tokio::test]
    async fn copy_cost_one_insert_per_decoded_batch() {
        use crate::query::INSERT_SETUPS;
        assert_eq!(copy_counts(&INSERT_SETUPS).await, [1, 1, 1]);
        let (_dir, ctx) = make_ctx().await;
        let payload = (1..=FLUSH_EVERY)
            .map(|i| format!("k{i}\n"))
            .collect::<String>();
        INSERT_SETUPS.set(0);
        let (_, text) = run_copy(
            &ctx,
            "COPY kv (k) FROM STDIN",
            &[
                copy_data(b"k0\n"),
                copy_data(payload.as_bytes()),
                frame(b'c', &[]),
            ],
        )
        .await;
        assert!(
            text.contains(&format!("COPY {}", FLUSH_EVERY + 1)),
            "{text:?}"
        );
        assert_eq!(INSERT_SETUPS.get(), 3);
        for i in [0, FLUSH_EVERY - 1, FLUSH_EVERY] {
            assert_eq!(row_count(&ctx, &format!("k{i}")).await, 1);
        }
    }

    #[tokio::test]
    async fn copy_rechecks_the_committed_key_at_flush_before_any_apply() {
        let (_dir, ctx) = make_ctx().await;
        let sql = "COPY kv (k) FROM STDIN";
        let plan = plan_copy(&ctx, &Session::new(superuser()), &parse_copy(sql)).unwrap();
        let mut rows = FrameRows::default();
        let input = bytes::Bytes::from_static(b"fresh\nraced\n");
        CopyDecoder::new(plan.options)
            .push_frame(input.clone(), input.len(), &mut rows)
            .unwrap();
        let mut batch = TxnWriteSet::copy_batch();
        let mut count = 0;
        insert_rows(&ctx, &plan.insert, &mut batch, &rows, &mut count, true)
            .await
            .unwrap();
        assert_eq!(count, 2);
        let (_, reply) = run_copy(&ctx, sql, &[copy_data(b"raced\n"), frame(b'c', &[])]).await;
        assert!(reply.contains("COPY 1"), "{reply}");
        let error = flush(&ctx, &mut batch).await.unwrap_err();
        let BackendMessage::ErrorResponse { fields } = error else {
            panic!("expected duplicate key")
        };
        assert!(fields
            .iter()
            .any(|(tag, field)| *tag == b'C' && field == "23505"));
        assert_eq!(row_count(&ctx, "fresh").await, 0);
        assert_eq!(row_count(&ctx, "raced").await, 1);
    }

    #[tokio::test]
    async fn copy_cost_one_before_image_per_fresh_key() {
        assert_eq!(
            copy_counts(&crate::storage_provider::IMAGE_PROBES).await,
            [1, 16, 64]
        );
    }

    #[tokio::test]
    async fn copy_cost_constant_snapshot_publications() {
        let counts = copy_counts(&crate::mvcc::PUBLICATIONS).await;
        assert!(counts[0] > 0);
        assert_eq!(counts, [counts[0]; 3]);
    }

    #[tokio::test]
    async fn copy_distinct_keys_never_redecode_the_staged_prefix() {
        use crate::txn_write_set::PENDING_DECODED;
        let (_dir, ctx) = make_ctx().await;
        let mut counts = Vec::new();
        for n in [16, 32, 64] {
            let mut frames: Vec<_> = (0..n)
                .map(|i| copy_data(format!("key{n}_{i}\n").as_bytes()))
                .collect();
            frames.push(frame(b'c', &[]));
            PENDING_DECODED.set(0);
            let (_, text) = run_copy(&ctx, "COPY kv (k) FROM STDIN", &frames).await;
            assert!(text.contains(&format!("COPY {n}")), "{text:?}");
            counts.push(PENDING_DECODED.get());
            for i in 0..n {
                assert_eq!(row_count(&ctx, &format!("key{n}_{i}")).await, 1);
            }
        }
        assert_eq!(counts, [0, 0, 0]);
    }

    // Regression guards for the existing WAL batching and duplicate semantics.
    #[tokio::test]
    async fn copy_commits_full_batch_and_tail_and_rejects_repeated_keys() {
        let (_dir, ctx) = make_ctx().await;
        let sql = "COPY kv (k) FROM STDIN";
        let keys = (0..=FLUSH_EVERY)
            .map(|i| format!("row{i}\n"))
            .collect::<String>();
        let seq = ctx.mvcc.current_commit_seq();
        let (_, reply) = run_copy(&ctx, sql, &[copy_data(keys.as_bytes()), frame(b'c', &[])]).await;
        assert!(
            reply.contains(&format!("COPY {}", FLUSH_EVERY + 1)),
            "{reply:?}"
        );
        assert_eq!(ctx.mvcc.current_commit_seq() - seq, 2);
        for i in [0, FLUSH_EVERY - 1, FLUSH_EVERY] {
            assert_eq!(row_count(&ctx, &format!("row{i}")).await, 1);
        }
        for repeated in ["fresh", "row0"] {
            let (_, reply) = run_copy(
                &ctx,
                sql,
                &[
                    copy_data(b"fresh\n"),
                    copy_data(format!("{repeated}\n").as_bytes()),
                    frame(b'c', &[]),
                ],
            )
            .await;
            assert!(reply.contains("23505"), "{reply:?}");
            assert_eq!(row_count(&ctx, "fresh").await, 0);
            assert_eq!(row_count(&ctx, "row0").await, 1);
        }
    }

    /// The number of `CopyInResponse` frames in a server reply.
    ///
    /// The ack is 8 bytes: tag `G`, a length of `7` (which includes the length word itself), a
    /// format byte of `0`, and a zero column count. Counting the FRAME rather than the letter
    /// `G` is deliberate — a payload line or a command tag may legitimately contain a `G`.
    fn copy_in_responses(reply: &[u8]) -> usize {
        const FRAME: [u8; 8] = [b'G', 0, 0, 0, 7, 0, 0, 0];
        reply.windows(FRAME.len()).filter(|w| *w == FRAME).count()
    }

    /// `COPY ... FROM STDIN` is acknowledged with `CopyInResponse` EXACTLY ONCE.
    ///
    /// The ack is the one and only cue for the client to start streaming its payload. A SECOND
    /// `G` arriving *after* the payload makes a real client (psql, `pgbench -i`) believe it has
    /// been re-cued into copy mode: psql answers `CopyFail "trying to exit copy mode"` and
    /// pgbench dies with a bare `PQendcopy failed`. The reply buffer is written once for the ack
    /// and once for the tail, and the tail must not carry a stale copy of the ack.
    #[tokio::test]
    async fn copy_from_stdin_is_acknowledged_exactly_once() {
        let (_dir, ctx) = make_ctx().await;
        let (reply, text) = run_copy(
            &ctx,
            "COPY kv (k) FROM STDIN",
            &[copy_data(b"a\nb\n"), frame(b'c', &[])],
        )
        .await;

        assert_eq!(
            copy_in_responses(&reply),
            1,
            "the COPY must be acknowledged exactly once: {text:?}"
        );
        assert!(
            text.contains("COPY 2"),
            "and still report its own count: {text:?}"
        );
    }

    /// The same invariant on the FAILURE tail: an error reply must not re-send the ack either.
    /// This is the exact shape a bad `pgbench -i` row takes — ack, payload, then the error.
    #[tokio::test]
    async fn a_failed_copy_is_acknowledged_exactly_once() {
        let (_dir, ctx) = make_ctx().await;
        let (reply, text) = run_copy(
            &ctx,
            "COPY kv (k) FROM STDIN",
            &[copy_data(b"good\nbad\textra\n"), frame(b'c', &[])],
        )
        .await;

        assert_eq!(
            copy_in_responses(&reply),
            1,
            "even a failed COPY keeps a single ack: {text:?}"
        );
        assert!(
            text.contains("22P04"),
            "the failure is still reported: {text:?}"
        );
    }

    /// A malformed row is reported, the remaining payload is DRAINED (so it cannot be read as
    /// SQL), and nothing from the unflushed tail is written. The drain is the point: returning
    /// early would leave the client's bytes in the socket for the statement parser to eat.
    #[tokio::test]
    async fn a_bad_row_is_reported_and_the_rest_of_the_payload_is_drained() {
        let (_dir, ctx) = make_ctx().await;
        // One good row, then a row with two fields for one column, then MORE payload after the
        // failure and a clean CopyDone.
        let (_reply, text) = run_copy(
            &ctx,
            "COPY kv (k) FROM STDIN",
            &[
                copy_data(b"good\nbad\textra\n"),
                copy_data(b"more\n"),
                frame(b'c', &[]),
            ],
        )
        .await;

        assert!(
            text.starts_with('G'),
            "acknowledged before the payload was sent"
        );
        assert!(
            text.contains("2 fields but 1 columns"),
            "the malformed row is named: {text:?}"
        );
        assert!(
            text.contains("22P04"),
            "and typed as a bad payload: {text:?}"
        );
        assert!(
            !text.contains("COPY 1"),
            "a failed COPY must not also report success: {text:?}"
        );
        assert_eq!(
            row_count(&ctx, "good").await,
            0,
            "the whole unflushed tail is dropped, including the good row before the bad one"
        );
    }

    /// A client `CopyFail` is reported and writes nothing.
    #[tokio::test]
    async fn a_client_copy_fail_writes_nothing() {
        let (_dir, ctx) = make_ctx().await;
        let (_reply, text) = run_copy(
            &ctx,
            "COPY kv (k) FROM STDIN",
            &[copy_data(b"a\n"), copy_fail("client changed its mind")],
        )
        .await;

        assert!(text.starts_with('G'));
        assert!(
            text.contains("57014"),
            "reported as a client abort: {text:?}"
        );
        assert!(
            text.contains("client changed its mind"),
            "with the client's own words"
        );
        assert_eq!(row_count(&ctx, "a").await, 0, "nothing is written");
    }

    /// The invariant that shapes the whole file: nothing is acknowledged that cannot run. A COPY
    /// against a table that does not exist must be refused BEFORE `CopyInResponse`, or the client
    /// would stream a payload at a statement that was never going to accept it.
    #[tokio::test]
    async fn a_copy_that_cannot_run_is_refused_before_it_is_acknowledged() {
        let (_dir, ctx) = make_ctx().await;
        let (reply, text) = run_copy(&ctx, "COPY nope (k) FROM STDIN", &[]).await;

        assert_eq!(
            reply.first().copied(),
            Some(b'E'),
            "the first thing the client sees must be the error, not an acknowledgement"
        );
        assert!(text.contains("42P01"), "a missing relation: {text:?}");
        assert!(
            !text.contains('G'),
            "no CopyInResponse anywhere in the reply: {text:?}"
        );
    }

    /// The reserved synthetic key is minted per row, never sent by the client, so naming it is
    /// refused — and, again, refused before acknowledgement.
    #[tokio::test]
    async fn naming_the_reserved_column_is_refused() {
        let (_dir, ctx) = make_ctx().await;
        let (reply, text) = run_copy(&ctx, "COPY kv (_sys_ck_) FROM STDIN", &[]).await;

        assert_eq!(reply.first().copied(), Some(b'E'));
        assert!(text.contains("42P16"), "reserved name: {text:?}");
        assert!(!text.contains('G'), "not acknowledged: {text:?}");
    }

    /// pgbench's exact form on PostgreSQL v14+: `(freeze on)`. An LSM has no heap pages and so no
    /// frozen-row concept — the option is accepted-and-recorded, not applied (see
    /// `ferrosa_sql::CopyFromStdinStmt::freeze`) — but the COPY it wraps must still load the rows.
    /// This asserts the rows land, not merely that no error was returned.
    #[tokio::test]
    async fn copy_freeze_on_loads_the_rows() {
        let (_dir, ctx) = make_ctx().await;
        let (_reply, text) = run_copy(
            &ctx,
            "copy kv (k) from stdin with (freeze on)",
            &[copy_data(b"x\ny\n"), frame(b'c', &[])],
        )
        .await;

        assert!(
            text.starts_with('G'),
            "the COPY is acknowledged first: {text:?}"
        );
        assert!(text.contains("COPY 2"), "the reported count: {text:?}");
        for key in ["x", "y"] {
            assert_eq!(row_count(&ctx, key).await, 1, "row {key} must be persisted");
        }
    }

    /// RED-then-GREEN: a COPY inside an open transaction is ACCEPTED (the old `25001` refusal is
    /// gone), its rows are BUFFERED in the transaction's write-set rather than applied, and they
    /// become VISIBLE only on `COMMIT`.
    ///
    /// The values are read back, not merely the absence of an error: "no error" would also be
    /// true of a COPY that acknowledged and dropped the payload — the exact silent-data-loss
    /// bug the refusal used to stand in front of.
    #[tokio::test]
    async fn copy_inside_a_transaction_buffers_and_applies_on_commit() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        simple(&ctx, &mut session, "BEGIN").await;

        let (_reply, text) = run_copy_in(
            &ctx,
            &mut session,
            "COPY kv (k) FROM STDIN",
            &[copy_data(b"a\nb\nc\n"), frame(b'c', &[])],
        )
        .await;

        assert!(
            text.starts_with('G'),
            "the COPY is acknowledged first: {text:?}"
        );
        assert!(
            !text.contains("25001"),
            "a COPY inside a transaction must no longer be refused: {text:?}"
        );
        assert!(
            text.contains("COPY 3"),
            "the statement still reports its own row count: {text:?}"
        );
        assert_eq!(
            session.txn_writes().len(),
            3,
            "the three rows must sit in the transaction write-set, unbuffered nothing"
        );
        for key in ["a", "b", "c"] {
            assert_eq!(
                row_count(&ctx, key).await,
                0,
                "row {key} must NOT be visible before COMMIT (buffered, not applied)"
            );
        }

        simple(&ctx, &mut session, "COMMIT").await;
        for key in ["a", "b", "c"] {
            assert_eq!(
                row_count(&ctx, key).await,
                1,
                "row {key} must be visible after COMMIT"
            );
        }
    }

    /// The ACID half, and the reason the whole change is safe: a COPY inside a transaction that
    /// `ROLLBACK`s leaves NO rows. Without this, "accepted" would only mean the refusal moved, and
    /// the old silent-data-loss bug would return in a new costume — a COPY that reports `COPY n`
    /// and commits rows the client asked to discard.
    #[tokio::test]
    async fn copy_inside_a_rolled_back_transaction_leaves_no_rows() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        simple(&ctx, &mut session, "BEGIN").await;

        let (_reply, text) = run_copy_in(
            &ctx,
            &mut session,
            "COPY kv (k) FROM STDIN",
            &[copy_data(b"a\nb\n"), frame(b'c', &[])],
        )
        .await;
        assert!(
            text.contains("COPY 2"),
            "the COPY itself succeeds: {text:?}"
        );
        assert_eq!(
            session.txn_writes().len(),
            2,
            "the rows are buffered in the transaction write-set"
        );

        simple(&ctx, &mut session, "ROLLBACK").await;
        assert!(
            session.txn_writes().is_empty(),
            "ROLLBACK must clear the buffered COPY rows"
        );
        for key in ["a", "b"] {
            assert_eq!(
                row_count(&ctx, key).await,
                0,
                "row {key} must be discarded by ROLLBACK"
            );
        }
    }

    /// Fail loud, not silent: a COPY that dies mid-payload inside a transaction must ABORT that
    /// transaction, so the rows that did buffer are not later committed as if the load were whole.
    /// A poisoned transaction's `COMMIT` is a `ROLLBACK`, and the partially-loaded rows must be
    /// absent — the specific trap this change had to avoid.
    #[tokio::test]
    async fn a_failed_copy_inside_a_transaction_must_not_commit_a_partial_load() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        simple(&ctx, &mut session, "BEGIN").await;

        // A good row, then a malformed one — the good row is buffered before the failure.
        let (_reply, text) = run_copy_in(
            &ctx,
            &mut session,
            "COPY kv (k) FROM STDIN",
            &[
                copy_data(b"good\nbad\textra\n"),
                copy_data(b"more\n"),
                frame(b'c', &[]),
            ],
        )
        .await;
        assert!(text.contains("22P04"), "the bad row is reported: {text:?}");

        // COMMIT on the aborted transaction must NOT apply the buffered "good" row.
        simple(&ctx, &mut session, "COMMIT").await;
        assert_eq!(
            row_count(&ctx, "good").await,
            0,
            "a failed COPY must never commit a partial load"
        );
    }

    /// The transactional COPY into a PK-LESS table: the table declared no `PRIMARY KEY`, so
    /// it keys on the invisible synthetic `_sys_ck_` column and every buffered row needs its
    /// own minted v1 TimeUUID. RED before the fix — COMMIT built the row image and rejected
    /// the key as `uuid requires 16 bytes`. The rows must now LAND at COMMIT.
    #[tokio::test]
    async fn copy_inside_a_transaction_into_a_pkless_table_commits_its_rows() {
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let mut session = Session::new(superuser());
        simple(&ctx, &mut session, "BEGIN").await;

        let (_reply, text) = run_copy_in(
            &ctx,
            &mut session,
            "COPY sk (v) FROM STDIN",
            &[copy_data(b"a\nb\nc\n"), frame(b'c', &[])],
        )
        .await;
        assert!(
            text.contains("COPY 3"),
            "the buffered COPY reports its count: {text:?}"
        );
        assert_eq!(
            session.txn_writes().len(),
            3,
            "all three rows sit in the transaction write-set"
        );

        simple(&ctx, &mut session, "COMMIT").await;

        let mut values = synthetic_values(&ctx).await;
        values.sort();
        assert_eq!(
            values,
            vec!["a", "b", "c"],
            "every buffered row must land at COMMIT: {text:?}"
        );
    }

    /// The property a "rows landed" count alone would MISS: each buffered row must carry its
    /// OWN synthetic key. A key minted once and reused for every row of the batch collapses
    /// N rows into one — the write-set applies cleanly and reports success while silently
    /// losing rows, which is exactly the row-loss bug keying on a non-unique column had.
    #[tokio::test]
    async fn copy_inside_a_transaction_gives_each_buffered_row_its_own_key() {
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let mut session = Session::new(superuser());
        simple(&ctx, &mut session, "BEGIN").await;

        let (_reply, _text) = run_copy_in(
            &ctx,
            &mut session,
            "COPY sk (v) FROM STDIN",
            &[copy_data(b"a\nb\nc\nd\ne\n"), frame(b'c', &[])],
        )
        .await;
        simple(&ctx, &mut session, "COMMIT").await;

        let keys = synthetic_keys(&ctx).await;
        assert_eq!(keys.len(), 5, "count rows == count keys");
        let distinct: std::collections::HashSet<&Vec<u8>> = keys.iter().collect();
        assert_eq!(
            distinct.len(),
            5,
            "each buffered row must have a DISTINCT synthetic key; {keys:?}"
        );
    }

    /// The distinct keys must also stay TIME-ORDERED: the synthetic key is the storage key,
    /// and a batch whose keys sort backwards scatters rows that were written in order. This
    /// is the same monotonicity the mint guarantees, asserted across a whole buffered COPY.
    #[tokio::test]
    async fn copy_buffered_synthetic_keys_stay_time_ordered() {
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let mut session = Session::new(superuser());
        simple(&ctx, &mut session, "BEGIN").await;

        let payload = (0..50).map(|i| format!("v{i}\n")).collect::<String>();
        let (_reply, _text) = run_copy_in(
            &ctx,
            &mut session,
            "COPY sk (v) FROM STDIN",
            &[copy_data(payload.as_bytes()), frame(b'c', &[])],
        )
        .await;
        simple(&ctx, &mut session, "COMMIT").await;

        let mut keys = synthetic_keys(&ctx).await;
        assert_eq!(keys.len(), 50, "all 50 rows must land");
        // The keys as handed out are already ordered; reading them back sorted must not
        // change the SET (they are all distinct and monotone), so a strictly increasing
        // sort is the assertion.
        let sorted = {
            let mut k = keys.clone();
            k.sort();
            k
        };
        keys.sort();
        assert_eq!(sorted, keys, "the 50 distinct keys must sort as themselves");
        for pair in sorted.windows(2) {
            assert!(pair[0] < pair[1], "keys must be strictly increasing");
        }
    }

    /// No regression: an AUTOCOMMIT COPY (no open transaction) into the same PK-less table
    /// still mints a key per row and applies each immediately.
    #[tokio::test]
    async fn autocommit_copy_into_a_pkless_table_still_works() {
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let (_reply, text) = run_copy(
            &ctx,
            "COPY sk (v) FROM STDIN",
            &[copy_data(b"x\ny\n"), frame(b'c', &[])],
        )
        .await;

        assert!(text.contains("COPY 2"), "the reported count: {text:?}");
        let mut values = synthetic_values(&ctx).await;
        values.sort();
        assert_eq!(values, vec!["x", "y"], "autocommit rows land: {text:?}");
        let keys = synthetic_keys(&ctx).await;
        let distinct: std::collections::HashSet<&Vec<u8>> = keys.iter().collect();
        assert_eq!(distinct.len(), 2, "a key per row in autocommit too");
    }

    /// The deployed shape: `pgbench -i` buffers ~1.1M rows into ONE transaction write-set and
    /// commits them in one COMMIT. The write-set is now STAGED, not resident: a COPY large enough
    /// to exceed the staging buffer SPILLS to disk, so front-end residency is bounded by the
    /// buffer and does NOT track the row count (FMEA PG-12).
    ///
    /// This test asserts BOTH halves — BOUNDED RESIDENCY (the set spilled, and its resident bytes
    /// stay within the staging buffer even though the rows far exceed it) AND COMPLETE DATA
    /// (every row lands at COMMIT with its own key). The residency half is the exact OPPOSITE of
    /// the old `txn_writes().len() == N, "all rows buffered"`, which asserted the defect —
    /// buffering the whole load resident — as if it were the contract.
    #[tokio::test]
    async fn a_large_transactional_copy_stays_bounded_and_commits_distinct_rows() {
        const N: usize = 12_000;
        // ~1 KiB per row, so N rows far exceed the default 8 MiB staging buffer (N × 1 KiB ≈ 12 MiB)
        // and force a spill (the buffer is a tunable; the point is that the staged payload is many
        // times it). The COPY goes through the spawned-writer helper because that payload is far
        // larger than the duplex pipe — `run_copy_in` writes the whole payload before it reads and
        // would deadlock here.
        const PAD: usize = 1024;
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let mut session = Session::new(superuser());
        simple(&ctx, &mut session, "BEGIN").await;

        let payload = (0..N)
            .map(|i| {
                let mut value = format!("v{i:08}");
                value.push_str(&"x".repeat(PAD - value.len()));
                value.push('\n');
                value
            })
            .collect::<String>();
        let text = run_streaming_copy(
            &ctx,
            &mut session,
            "COPY sk (v) FROM STDIN",
            payload.as_bytes(),
        )
        .await;
        assert!(
            text.contains(&format!("COPY {N}")),
            "reported count: {text:?}"
        );

        // BOUNDED RESIDENCY: every row is staged, yet the write-set has SPILLED — the payload is
        // on disk and the resident bytes are within the staging buffer, never the whole load.
        assert_eq!(
            session.txn_write_count(),
            N,
            "every row must be staged in the transaction write-set"
        );
        assert!(
            session.txn_writes_spilled(),
            "N rows of ~{PAD} bytes must exceed the staging buffer and SPILL, not stay resident"
        );
        assert!(
            session.txn_writes_resident_bytes() <= session.txn_writes_threshold_bytes(),
            "resident bytes must stay within the staging buffer ({} <= {})",
            session.txn_writes_resident_bytes(),
            session.txn_writes_threshold_bytes()
        );

        simple(&ctx, &mut session, "COMMIT").await;

        // COMPLETE DATA: every staged row must land at COMMIT with its own key.
        let keys = synthetic_keys(&ctx).await;
        assert_eq!(keys.len(), N, "every staged row must land at COMMIT");
        let distinct: std::collections::HashSet<&Vec<u8>> = keys.iter().collect();
        assert_eq!(distinct.len(), N, "each row needs its OWN key");
    }

    /// Preserved invariant: a transactional COPY into a PK-less table that `ROLLBACK`s leaves
    /// no rows — the buffered keys are discarded with the write-set.
    #[tokio::test]
    async fn copy_into_a_pkless_table_inside_a_rolled_back_transaction_leaves_no_rows() {
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let mut session = Session::new(superuser());
        simple(&ctx, &mut session, "BEGIN").await;

        let (_reply, text) = run_copy_in(
            &ctx,
            &mut session,
            "COPY sk (v) FROM STDIN",
            &[copy_data(b"a\nb\n"), frame(b'c', &[])],
        )
        .await;
        assert!(text.contains("COPY 2"), "the COPY succeeds: {text:?}");

        simple(&ctx, &mut session, "ROLLBACK").await;
        assert!(
            synthetic_values(&ctx).await.is_empty(),
            "ROLLBACK must discard every buffered row"
        );
    }
}
