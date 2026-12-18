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

//! Index build state — `ferrosa-ctl index list`.
//!
//! # Why this exists
//!
//! The engine has always known which indexes are built. `IndexStateTracker`
//! maintains a status per index — `current`, `building`, `stale`, `failed` —
//! and `system_observability.secondary_indexes` has exposed it over CQL for
//! some time. What was missing was a way to ASK from an operator's shell.
//!
//! Repair is deliberately NOT here. Triggering a rebuild needs a server-side
//! entry point that does not exist yet: `reload_indexes_from_system_schema`
//! runs only at startup, and there is no `REBUILD INDEX` statement. A flag
//! that quietly did nothing would be worse than no flag.
//!
//! Until now the only way to learn that an index had not been built was to
//! notice a latency step, or to catch a WARN scrolling past:
//!
//! ```text
//! index NOT used: this node's table does not have it, though the schema lists it
//! engine: partition-key index backfill FAILED; rows in this SSTable are not in
//!   the index and reads through it will be incomplete
//! ```
//!
//! That second line is the one that costs: a failed backfill leaves reads
//! through those SSTables incomplete. The planner is honest — it withholds the
//! index and takes a scan where one is licensed — but nothing surfaces the
//! standing condition, so an index can sit failed indefinitely while every
//! query silently pays for a full scan.
//!
//! # The vocabulary is the engine's, deliberately
//!
//! `current` / `building` / `stale` / `failed` are the tracker's own words,
//! rendered verbatim. An operator who greps a log and an operator who runs
//! this command must be looking at the same thing, not at two vocabularies
//! that happen to describe it.
//!
//! # This speaks for ONE node
//!
//! The tracker records what THIS node's SSTables contain. An index can be
//! `current` here and `failed` on a replica. So every answer names the node it
//! asked; reporting one node's state as the cluster's would be a lie in the
//! most expensive direction — "all healthy" while a replica scans.

use std::net::SocketAddr;

use ferrosa_cql::client::{QueryResult, ResultRow};
use ferrosa_cql::error::CqlError;

/// The observability table the engine already publishes.
const SECONDARY_INDEXES: &str =
    "SELECT keyspace_name, table_name, index_name, index_type, status, \
     indexed_sstable_count, pending_sstable_count, lag_seconds, build_errors \
     FROM system_observability.secondary_indexes";

/// Column order of [`SECONDARY_INDEXES`], so a row read is not a pile of
/// magic subscripts.
mod col {
    pub const KEYSPACE: usize = 0;
    pub const TABLE: usize = 1;
    pub const NAME: usize = 2;
    pub const KIND: usize = 3;
    pub const STATUS: usize = 4;
    pub const PENDING: usize = 6;
}

/// One index as one node reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexRow {
    pub keyspace: String,
    pub table: String,
    pub name: String,
    /// What kind of index this is. Shown because `index rebuild` currently
    /// only handles partition-key indexes, and an operator refused a rebuild
    /// needs to see WHY without reading the source.
    pub kind: String,
    /// The tracker's own word: `current`, `building`, `stale`, or `failed`.
    pub status: String,
    /// SSTables awaiting indexing. Non-zero means reads through them are
    /// incomplete right now.
    pub pending: i64,
}

impl IndexRow {
    /// Whether reads through this index are incomplete right now.
    ///
    /// This is the operator's actual question. `failed` qualifies whatever the
    /// pending count says: the rows in the SSTable whose backfill failed are
    /// not in the index, and nothing is currently planning to put them there.
    #[must_use]
    pub fn reads_are_incomplete(&self) -> bool {
        self.status == "failed" || self.pending > 0
    }
}

/// Decode the query result into rows, tolerating a node that predates the
/// observability table.
///
/// A short or reordered row is a real mismatch between this tool and the node
/// it is talking to, so it is reported rather than skipped — a silently
/// dropped row here would read as "that index is fine".
fn decode(result: &QueryResult) -> Result<Vec<IndexRow>, CqlError> {
    let cell = |row: &ResultRow, i: usize| -> String {
        row.columns
            .get(i)
            .and_then(|c| c.as_ref())
            .map(|b| String::from_utf8_lossy(b).to_string())
            // A NULL cell shows as `null`, not as an empty cell that reads as
            // an unnamed keyspace or index.
            .unwrap_or_else(|| "null".to_string())
    };

    // `pending_sstable_count` is a CQL `int`: four big-endian bytes, NOT text.
    //
    // Decoding it as a string and calling `.parse().unwrap_or(0)` is how this
    // first shipped, and it was silently wrong in the worst direction — every
    // index reported zero pending SSTables, which renders as "reads complete"
    // for an index that cannot answer in full. A wrong width is a real
    // disagreement with the node, so it is reported, never defaulted.
    let count = |row: &ResultRow, i: usize| -> Result<i64, CqlError> {
        match row.columns.get(i).and_then(|c| c.as_ref()) {
            // NULL means the node had no count to give, which is a genuine
            // zero rather than a decode failure.
            None => Ok(0),
            Some(b) if b.len() == 4 => Ok(i32::from_be_bytes(
                b[..4].try_into().expect("length checked immediately above"),
            ) as i64),
            Some(b) if b.len() == 8 => Ok(i64::from_be_bytes(
                b[..8].try_into().expect("length checked immediately above"),
            )),
            Some(b) => Err(CqlError::ServerError(format!(
                "secondary_indexes column {i} is {} bytes; expected a 4- or 8-byte integer. \
                 This ferrosa-ctl disagrees with the node about that table's shape.",
                b.len()
            ))),
        }
    };

    let mut out = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        if row.columns.len() <= col::PENDING {
            return Err(CqlError::ServerError(format!(
                "system_observability.secondary_indexes returned {} columns, expected at least {}. \
                 This ferrosa-ctl is newer than the node it is talking to.",
                row.columns.len(),
                col::PENDING + 1
            )));
        }
        out.push(IndexRow {
            keyspace: cell(row, col::KEYSPACE),
            table: cell(row, col::TABLE),
            name: cell(row, col::NAME),
            kind: cell(row, col::KIND),
            status: cell(row, col::STATUS),
            pending: count(row, col::PENDING)?,
        });
    }

    // Stable order: two runs against an unchanged node must produce the same
    // list, so an operator comparing before and after is not diffing a set.
    out.sort_by(|a, b| (&a.keyspace, &a.table, &a.name).cmp(&(&b.keyspace, &b.table, &b.name)));
    Ok(out)
}

/// `ferrosa-ctl index list` — what this node knows about every index it has.
///
/// # Errors
///
/// Propagates connection and query failures. A node without the observability
/// table fails loudly rather than reporting an empty, healthy-looking list.
pub async fn run_index_list(
    addr: SocketAddr,
    problems_only: bool,
    credentials: Option<&crate::credentials::Credentials>,
) -> Result<(), CqlError> {
    let mut client = crate::credentials::connect_cql(addr, credentials).await?;
    let result = client.query(SECONDARY_INDEXES).await?;
    let rows = decode(&result)?;

    println!("Indexes on the node at {addr}");
    if rows.is_empty() {
        println!("  (this node has no registered indexes)");
        return Ok(());
    }

    let mut builder = tabled::builder::Builder::default();
    builder.push_record(vec![
        "keyspace", "table", "index", "kind", "status", "pending", "reads",
    ]);
    // `rows` is the node's index registry, one row per index: bounded by the
    // schema, and already one CQL result frame. Filter it in place.
    for r in rows
        .iter()
        .filter(|r| !problems_only || r.reads_are_incomplete())
    {
        builder.push_record(vec![
            r.keyspace.clone(),
            r.table.clone(),
            r.name.clone(),
            r.kind.clone(),
            r.status.clone(),
            r.pending.to_string(),
            if r.reads_are_incomplete() {
                "INCOMPLETE".into()
            } else {
                "complete".to_string()
            },
        ]);
    }
    let mut table = builder.build();
    table.with(tabled::settings::Style::psql());
    println!("{table}");

    let incomplete = rows.iter().filter(|r| r.reads_are_incomplete()).count();
    if incomplete > 0 {
        // Say the consequence, not just the count. "3 indexes are failed" is a
        // status; "reads through them are incomplete" is why you care.
        println!(
            "\n{incomplete} of {} indexes cannot answer in full. Reads through them fall back \
             to a scan where one is licensed, and are refused where it is not.",
            rows.len()
        );
        // Say what is actually true about the remedy. A `stale` index has work
        // queued and the build scheduler drains it; a `failed` one is waiting
        // on a retry backoff and may never clear on its own. Promising a
        // `rebuild` subcommand here would be advertising something unbuilt.
        println!(
            "  stale  — SSTables are queued; the build scheduler is working through them.\n\
             \x20 failed — the last build errored and is on a retry backoff. Check the node log \
             for `index backfill FAILED` and the reason."
        );
    }
    // NOT a cluster-wide verdict: this is one node's view.
    println!(
        "\nThis is the state on {addr} alone. An index can be built here and failed on a replica."
    );
    Ok(())
}

/// Build the rebuild URL for one index on one node.
///
/// Split out so the query-string construction is testable without a server —
/// a misspelled parameter name would otherwise surface as a 400 at 3am.
#[must_use]
pub fn rebuild_url(host: &str, web_port: u16, keyspace: &str, table: &str, index: &str) -> String {
    format!(
        "http://{host}:{web_port}/api/index/rebuild?keyspace={keyspace}&table={table}&index={index}"
    )
}

/// What the node said about a rebuild it ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebuildReport {
    pub sstables_rebuilt: u64,
    pub sstables_total: u64,
    /// SSTables compacted away with their metadata left behind: no rows, so
    /// neither built nor missing.
    pub sstables_vanished: u64,
    /// SSTables that should have been indexed and were not. Non-zero means the
    /// index stays stale and refuses reads.
    pub sstables_failed: u64,
    pub complete: bool,
}

/// The node's rebuild response as sent, parsed straight off the wire.
///
/// Fields are optional here so a missing one is reported by name in
/// [`RebuildWire::into_report`] instead of as a generic parse error; unknown
/// fields are skipped without being stored. `complete` is taken from the node
/// rather than recomputed: the node knows how many SSTables it holds, and a
/// client that guessed would drift. A missing count is a disagreement about
/// the API, reported rather than defaulted — defaulting to zero would render a
/// failed repair as "rebuilt 0 of 0, complete".
#[derive(Debug, Default, serde::Deserialize)]
struct RebuildWire {
    sstables_rebuilt: Option<u64>,
    sstables_total: Option<u64>,
    sstables_vanished: Option<u64>,
    sstables_failed: Option<u64>,
    complete: Option<bool>,
}

impl RebuildWire {
    fn into_report(self) -> Result<RebuildReport, String> {
        Ok(RebuildReport {
            sstables_rebuilt: required(self.sstables_rebuilt, "sstables_rebuilt")?,
            sstables_total: required(self.sstables_total, "sstables_total")?,
            sstables_vanished: required(self.sstables_vanished, "sstables_vanished")?,
            sstables_failed: required(self.sstables_failed, "sstables_failed")?,
            complete: self.complete.ok_or(
                "response has no `complete`; refusing to guess whether the repair finished",
            )?,
        })
    }
}

/// A count the node must report. Missing means this tool and the node disagree
/// about the response: defaulting to zero would render "3 SSTables failed" as
/// "none failed" against a node that predates the field.
fn required(value: Option<u64>, field: &str) -> Result<u64, String> {
    value.ok_or_else(|| {
        format!(
            "response has no `{field}`; this ferrosa-ctl and the node disagree about \
             /api/index/rebuild"
        )
    })
}

/// Turn the node's report into what the operator reads and the process
/// verdict: `Ok` is printed and exits 0, `Err` is printed and exits non-zero.
///
/// A rebuild that left any SSTable failed is an `Err` even when the node said
/// `complete`: the two can only disagree through a bug, and the safe reading of
/// a disagreement is "not repaired".
///
/// # Errors
///
/// Returns the message to print when the rebuild did not complete.
pub fn render_rebuild(
    report: &RebuildReport,
    index: &str,
    table: &str,
    host: &str,
) -> Result<String, String> {
    let indexable = report
        .sstables_total
        .saturating_sub(report.sstables_vanished);
    let vanished_note = if report.sstables_vanished > 0 {
        format!(
            " ({} more had no data file: compacted away, nothing to index there)",
            report.sstables_vanished
        )
    } else {
        String::new()
    };
    if report.complete && report.sstables_failed == 0 {
        Ok(format!(
            "Rebuilt '{index}' on {table}: {} of {indexable} SSTables, {} failed{vanished_note}. \
             Reads through it are complete on {host}.",
            report.sstables_rebuilt, report.sstables_failed,
        ))
    } else {
        // A partial rebuild is NOT a success. Saying so in the exit code is
        // what keeps a repair script from marching on.
        Err(format!(
            "Rebuilt '{index}' on {table}: only {} of {indexable} SSTables, {} FAILED\
             {vanished_note}. Reads through this index are STILL incomplete on {host}; the \
             index stays stale and refuses reads. Check the node log for `index backfill \
             FAILED` and the reason.",
            report.sstables_rebuilt, report.sstables_failed,
        ))
    }
}

/// `ferrosa-ctl index rebuild` — repair one index on one node.
///
/// # Errors
///
/// Fails when the node is unreachable, refuses the request, or answers in a
/// shape this tool does not recognise.
pub async fn run_index_rebuild(
    web_host: &str,
    web_port: u16,
    keyspace: &str,
    table: &str,
    index: &str,
    credentials: Option<&crate::credentials::Credentials>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let url = rebuild_url(web_host, web_port, keyspace, table, index);
    let resp = crate::credentials::authorize(reqwest::Client::new().post(&url), credentials)
        .json(&serde_json::json!({}))
        .send()
        .await?;
    let status = resp.status();
    if status.as_u16() == 404 {
        return Err(format!(
            "the node at {web_host}:{web_port} has no /api/index/rebuild endpoint (HTTP 404). \
             It is older than this ferrosa-ctl."
        )
        .into());
    }
    if !status.is_success() {
        let what = format!("{keyspace}.{table} index '{index}'");
        return Err(crate::commands::body::error_from_body(resp, &what).await);
    }

    let wire: RebuildWire = crate::commands::body::parse_json_body(resp)
        .await
        .map_err(|e| format!("could not read the node's response: {e}"))?;
    let report = wire.into_report()?;
    let line = render_rebuild(&report, index, &format!("{keyspace}.{table}"), web_host)?;
    println!("{line}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_rebuild_report(body: &serde_json::Value) -> Result<RebuildReport, String> {
        use serde::Deserialize as _;
        RebuildWire::deserialize(body)
            .map_err(|e| format!("response is not a rebuild report: {e}"))?
            .into_report()
    }

    fn row(name: &str, status: &str, pending: i64) -> IndexRow {
        IndexRow {
            keyspace: "agent_memory".into(),
            table: "entity_warmth".into(),
            name: name.into(),
            kind: "btree".into(),
            status: status.into(),
            pending,
        }
    }

    #[test]
    fn a_current_index_with_nothing_pending_answers_in_full() {
        let r = row("idx_ok", "current", 0);
        assert!(!r.reads_are_incomplete());
    }

    #[test]
    fn a_failed_backfill_means_incomplete_reads() {
        // The condition on Ben's cluster: 13 SSTables whose partition-key
        // index backfill failed. Reads through them are short, and nothing
        // fixes it on its own.
        let r = row("idx_warm", "failed", 0);
        assert!(
            r.reads_are_incomplete(),
            "a failed backfill is incomplete even when the pending queue has drained"
        );
    }

    #[test]
    fn a_stale_index_with_queued_sstables_is_incomplete() {
        let r = row("idx_lag", "stale", 7);
        assert!(
            r.reads_are_incomplete(),
            "7 SSTables are queued, so this index does not cover the whole table yet"
        );
    }

    /// Build a full-width row with `pending` encoded the way the node encodes
    /// it: a CQL `int`, four big-endian bytes.
    fn wire_row(status: &str, pending: i32) -> ResultRow {
        let mut cols: Vec<Option<Vec<u8>>> = vec![
            Some(b"agent_memory".to_vec()),
            Some(b"typed_edges".to_vec()),
            Some(b"idx_typed_edges_dst".to_vec()),
            Some(b"btree".to_vec()),
            Some(status.as_bytes().to_vec()),
            Some(0i32.to_be_bytes().to_vec()),
            Some(pending.to_be_bytes().to_vec()),
        ];
        cols.push(Some(0i64.to_be_bytes().to_vec()));
        ResultRow { columns: cols }
    }

    #[test]
    fn a_binary_int_pending_count_is_decoded_not_stringified() {
        // Regression. This first shipped decoding `pending_sstable_count` as
        // UTF-8 text and swallowing the parse failure with `unwrap_or(0)`, so
        // every index on a live cluster reported zero pending SSTables — which
        // renders as "reads complete" for an index that cannot answer in full.
        let result = QueryResult {
            column_names: vec![],
            column_types: Vec::new(),
            rows: vec![wire_row("stale", 7)],
            paging_state: None,
        };
        let rows = decode(&result).expect("a well-formed wire row decodes");
        assert_eq!(
            rows[0].pending, 7,
            "the count must survive the wire, not default to 0"
        );
        assert!(
            rows[0].reads_are_incomplete(),
            "7 pending SSTables means reads through this index are short"
        );
    }

    #[test]
    fn an_integer_of_unexpected_width_is_reported_not_defaulted() {
        let mut row = wire_row("current", 0);
        row.columns[col::PENDING] = Some(vec![0u8; 3]);
        let result = QueryResult {
            column_names: vec![],
            column_types: Vec::new(),
            rows: vec![row],
            paging_state: None,
        };
        let err = decode(&result).expect_err("a 3-byte integer is a real disagreement");
        assert!(
            err.to_string().contains("expected a 4- or 8-byte integer"),
            "{err}"
        );
    }

    #[test]
    fn a_node_returning_too_few_columns_fails_loudly() {
        // A short row means this tool and the node disagree about the table.
        // Skipping it would render as "that index is fine".
        let result = QueryResult {
            column_types: Vec::new(),
            column_names: vec!["keyspace_name".into()],
            rows: vec![ResultRow {
                columns: vec![Some(b"agent_memory".to_vec())],
            }],
            paging_state: None,
        };
        let err = decode(&result).expect_err("a short row must not be silently dropped");
        assert!(
            err.to_string().contains("newer than the node"),
            "the message must say what to do about it: {err}"
        );
    }
    #[test]
    fn the_rebuild_url_names_every_parameter_the_node_requires() {
        let u = rebuild_url(
            "10.0.0.4",
            9090,
            "agent_memory",
            "entity_store",
            "idx_entity_by_id",
        );
        assert!(
            u.starts_with("http://10.0.0.4:9090/api/index/rebuild?"),
            "{u}"
        );
        assert!(u.contains("keyspace=agent_memory"), "{u}");
        assert!(u.contains("table=entity_store"), "{u}");
        assert!(u.contains("index=idx_entity_by_id"), "{u}");
    }

    #[test]
    fn a_complete_rebuild_reports_complete() {
        let body = serde_json::json!({
            "sstables_rebuilt": 17, "sstables_total": 17, "sstables_vanished": 0,
            "sstables_failed": 0, "complete": true
        });
        let r = parse_rebuild_report(&body).unwrap();
        assert!(r.complete);
        assert_eq!(r.sstables_rebuilt, 17);
    }

    #[test]
    fn a_partial_rebuild_is_not_reported_as_complete() {
        // 3 of 17 leaves reads incomplete. Rendering that as success is the
        // failure this whole command exists to avoid.
        let body = serde_json::json!({
            "sstables_rebuilt": 3, "sstables_total": 17, "sstables_vanished": 0,
            "sstables_failed": 14, "complete": false
        });
        let r = parse_rebuild_report(&body).unwrap();
        assert!(!r.complete);
    }

    #[test]
    fn a_response_missing_the_counts_is_refused_not_defaulted() {
        // Defaulting to zero would render a failed repair as
        // "rebuilt 0 of 0, complete".
        let err = parse_rebuild_report(&serde_json::json!({ "ok": true }))
            .expect_err("a shapeless response must not parse");
        assert!(err.contains("sstables_rebuilt"), "{err}");
    }

    #[test]
    fn a_response_without_complete_is_refused_rather_than_guessed() {
        let body = serde_json::json!({
            "sstables_rebuilt": 5, "sstables_total": 5,
            "sstables_vanished": 0, "sstables_failed": 0
        });
        let err = parse_rebuild_report(&body).expect_err("must not infer completeness");
        assert!(err.contains("refusing to guess"), "{err}");
    }

    fn report(
        rebuilt: u64,
        total: u64,
        vanished: u64,
        failed: u64,
        complete: bool,
    ) -> RebuildReport {
        RebuildReport {
            sstables_rebuilt: rebuilt,
            sstables_total: total,
            sstables_vanished: vanished,
            sstables_failed: failed,
            complete,
        }
    }

    #[test]
    fn an_incomplete_rebuild_names_the_failed_sstables_and_is_an_error() {
        let err = render_rebuild(&report(3, 17, 0, 14, false), "idx", "ks.t", "h")
            .expect_err("a partial rebuild must exit non-zero");
        assert!(err.contains("14 FAILED"), "{err}");
        assert!(err.contains("only 3 of 17"), "{err}");
    }

    #[test]
    fn a_failed_sstable_is_an_error_even_if_the_node_said_complete() {
        let err = render_rebuild(&report(16, 17, 0, 1, true), "idx", "ks.t", "h")
            .expect_err("failed > 0 contradicts complete; not repaired");
        assert!(err.contains("1 FAILED"), "{err}");
    }

    #[test]
    fn a_complete_rebuild_prints_zero_failed_and_accounts_for_vanished() {
        let line = render_rebuild(&report(2, 23, 21, 0, true), "idx", "ks.t", "h").unwrap();
        assert!(line.contains("2 of 2 SSTables, 0 failed"), "{line}");
        assert!(line.contains("21 more had no data file"), "{line}");
    }

    #[test]
    fn a_response_missing_the_failed_count_is_refused_not_defaulted() {
        let body = serde_json::json!({
            "sstables_rebuilt": 5, "sstables_total": 5, "sstables_vanished": 0, "complete": true
        });
        let err = parse_rebuild_report(&body).expect_err("an older node must not read as 0 failed");
        assert!(err.contains("sstables_failed"), "{err}");
    }
}
