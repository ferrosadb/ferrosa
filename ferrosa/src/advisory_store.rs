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

//! The cluster store behind PostgreSQL advisory locks (forge t_b2d244ba): the rows of
//! `ferrosa_postgres::advisory_cluster`, kept in a replicated keyspace and changed ONLY
//! by CQL lightweight transactions, which run through Accord's single-row conditional
//! write (`INSERT … IF NOT EXISTS`, `UPDATE … IF`, `DELETE … IF`). That conditional
//! write is the linearizable compare-and-set the protocol needs
//! (`specs/lean4/Ferrosa/Sql/ClusterAdvisoryLock.lean`, section 1).
//!
//! Reads are ordinary quorum reads. They need not be linearizable: every decision is a
//! CAS against the row as read, so a stale read only makes that CAS fail.
//!
//! Schema (created on first use, replicated by the cluster DDL path):
//!
//! ```text
//! ferrosa_pg_advisory.locks    (lock_key bigint PRIMARY KEY, node bigint,
//!                               incarnation bigint, session bigint, holds int)
//! ferrosa_pg_advisory.liveness (node bigint PRIMARY KEY, incarnation bigint,
//!                               heartbeat bigint, dead boolean)
//! ```
//!
//! Node ids and other `u64` fields are stored bit-cast to `bigint`.

use std::sync::Arc;

use async_trait::async_trait;
use ferrosa_common::CqlValue;
use ferrosa_cql::router::{RequestContext, RouteResult, SharedState};
use ferrosa_postgres::advisory_cluster::{AdvisoryLockStore, Liveness, LockRow, Owner, StoreError};
use ferrosa_schema::AuthContext;

const KEYSPACE: &str = "ferrosa_pg_advisory";
/// Replicas of the lock keyspace. Accord's conditional write needs a quorum of them.
const REPLICATION_FACTOR: u32 = 3;

/// [`AdvisoryLockStore`] over this node's CQL router.
pub struct CqlAdvisoryStore {
    state: Arc<SharedState>,
    auth: AuthContext,
    schema: tokio::sync::OnceCell<()>,
}

impl CqlAdvisoryStore {
    pub fn new(state: Arc<SharedState>) -> Self {
        Self {
            state,
            auth: AuthContext {
                role: "ferrosa_pg_advisory".to_string(),
                is_superuser: true,
                must_change_password: false,
            },
            schema: tokio::sync::OnceCell::new(),
        }
    }

    async fn run(&self, cql: &str) -> Result<RouteResult, StoreError> {
        let stmt = ferrosa_cql::parser::parse(cql)
            .map_err(|e| StoreError(format!("generated CQL did not parse ({cql}): {e}")))?;
        let keyspace: Option<String> = None;
        let ctx = RequestContext {
            auth: &self.auth,
            current_keyspace: &keyspace,
            consistency: ferrosa_cluster::consistency::ConsistencyLevel::Quorum,
            serial_consistency: Some(ferrosa_cluster::consistency::ConsistencyLevel::Serial),
            paging: ferrosa_cql::paging::PagingParams::default(),
            client_address: String::new(),
            protocol_version: 4,
        };
        ferrosa_cql::router::route(&self.state, &ctx, stmt)
            .await
            .map_err(|e| StoreError(format!("{cql}: {e}")))
    }

    async fn ensure_schema(&self) -> Result<(), StoreError> {
        self.schema
            .get_or_try_init(|| async {
                self.run(&format!(
                    "CREATE KEYSPACE IF NOT EXISTS {KEYSPACE} WITH replication = \
                     {{'class': 'SimpleStrategy', 'replication_factor': {REPLICATION_FACTOR}}}"
                ))
                .await?;
                self.run(&format!(
                    "CREATE TABLE IF NOT EXISTS {KEYSPACE}.locks (lock_key bigint PRIMARY KEY, \
                     node bigint, incarnation bigint, session bigint, holds int)"
                ))
                .await?;
                self.run(&format!(
                    "CREATE TABLE IF NOT EXISTS {KEYSPACE}.liveness (node bigint PRIMARY KEY, \
                     incarnation bigint, heartbeat bigint, dead boolean)"
                ))
                .await?;
                tracing::info!(keyspace = KEYSPACE, "advisory lock tables ready");
                Ok(())
            })
            .await
            .map(|_| ())
    }

    async fn select_one(&self, cql: &str) -> Result<Option<Vec<Option<CqlValue>>>, StoreError> {
        let stmt = ferrosa_cql::parser::parse(cql)
            .map_err(|e| StoreError(format!("generated CQL did not parse ({cql}): {e}")))?;
        let ferrosa_cql::ast::Statement::Select(select) = stmt else {
            return Err(StoreError(format!("not a SELECT: {cql}")));
        };
        let keyspace: Option<String> = None;
        let ctx = RequestContext {
            auth: &self.auth,
            current_keyspace: &keyspace,
            consistency: ferrosa_cluster::consistency::ConsistencyLevel::Quorum,
            serial_consistency: None,
            paging: ferrosa_cql::paging::PagingParams::default(),
            client_address: String::new(),
            protocol_version: 4,
        };
        let raw = ferrosa_cql::router::route_select_raw(&self.state, &ctx, &select)
            .await
            .map_err(|e| StoreError(format!("{cql}: {e}")))?;
        match raw.rows.len() {
            0 => Ok(None),
            1 => Ok(raw.rows.into_iter().next()),
            n => Err(StoreError(format!("{cql}: {n} rows for one primary key"))),
        }
    }

    /// Run a conditional statement and return its `[applied]`.
    async fn lwt(&self, cql: &str) -> Result<bool, StoreError> {
        match self.run(cql).await? {
            RouteResult::Result(body) => applied(&body)
                .map_err(|why| StoreError(format!("{cql}: unreadable LWT result: {why}"))),
            _ => Err(StoreError(format!("{cql}: not a rows result"))),
        }
    }
}

fn int(v: u64) -> i64 {
    i64::from_ne_bytes(v.to_ne_bytes())
}

fn uint(v: i64) -> u64 {
    u64::from_ne_bytes(v.to_ne_bytes())
}

fn cell_i64(row: &[Option<CqlValue>], i: usize) -> Result<i64, StoreError> {
    match row.get(i) {
        Some(Some(CqlValue::Bigint(v))) => Ok(*v),
        Some(Some(CqlValue::Int(v))) => Ok(i64::from(*v)),
        other => Err(StoreError(format!(
            "column {i}: expected an integer, got {other:?}"
        ))),
    }
}

fn cell_bool(row: &[Option<CqlValue>], i: usize) -> Result<bool, StoreError> {
    match row.get(i) {
        Some(Some(CqlValue::Boolean(v))) => Ok(*v),
        other => Err(StoreError(format!(
            "column {i}: expected a boolean, got {other:?}"
        ))),
    }
}

fn lock_row_of(row: &[Option<CqlValue>]) -> Result<LockRow, StoreError> {
    let holds = cell_i64(row, 3)?;
    Ok(LockRow {
        owner: Owner {
            node: uint(cell_i64(row, 0)?),
            incarnation: uint(cell_i64(row, 1)?),
            session: uint(cell_i64(row, 2)?),
        },
        count: u32::try_from(holds)
            .map_err(|_| StoreError(format!("hold count {holds} out of range")))?,
    })
}

fn lock_condition(r: &LockRow) -> String {
    format!(
        "node = {} AND incarnation = {} AND session = {} AND holds = {}",
        int(r.owner.node),
        int(r.owner.incarnation),
        int(r.owner.session),
        r.count
    )
}

fn live_condition(l: &Liveness) -> String {
    format!(
        "incarnation = {} AND heartbeat = {} AND dead = {}",
        int(l.incarnation),
        int(l.heartbeat),
        l.dead
    )
}

#[async_trait]
impl AdvisoryLockStore for CqlAdvisoryStore {
    async fn lock_row(&self, key: i64) -> Result<Option<LockRow>, StoreError> {
        self.ensure_schema().await?;
        let row = self
            .select_one(&format!(
                "SELECT node, incarnation, session, holds FROM {KEYSPACE}.locks \
                 WHERE lock_key = {key}"
            ))
            .await?;
        row.as_deref().map(lock_row_of).transpose()
    }

    async fn cas_lock_row(
        &self,
        key: i64,
        expected: Option<LockRow>,
        new: Option<LockRow>,
    ) -> Result<bool, StoreError> {
        self.ensure_schema().await?;
        let cql = match (expected, new) {
            (None, None) => return Ok(self.lock_row(key).await?.is_none()),
            (None, Some(n)) => format!(
                "INSERT INTO {KEYSPACE}.locks (lock_key, node, incarnation, session, holds) \
                 VALUES ({key}, {}, {}, {}, {}) IF NOT EXISTS",
                int(n.owner.node),
                int(n.owner.incarnation),
                int(n.owner.session),
                n.count
            ),
            (Some(e), Some(n)) => format!(
                "UPDATE {KEYSPACE}.locks SET node = {}, incarnation = {}, session = {}, \
                 holds = {} WHERE lock_key = {key} IF {}",
                int(n.owner.node),
                int(n.owner.incarnation),
                int(n.owner.session),
                n.count,
                lock_condition(&e)
            ),
            (Some(e), None) => format!(
                "DELETE FROM {KEYSPACE}.locks WHERE lock_key = {key} IF {}",
                lock_condition(&e)
            ),
        };
        self.lwt(&cql).await
    }

    async fn liveness(&self, node: u64) -> Result<Option<Liveness>, StoreError> {
        self.ensure_schema().await?;
        let row = self
            .select_one(&format!(
                "SELECT incarnation, heartbeat, dead FROM {KEYSPACE}.liveness WHERE node = {}",
                int(node)
            ))
            .await?;
        let Some(row) = row else { return Ok(None) };
        Ok(Some(Liveness {
            incarnation: uint(cell_i64(&row, 0)?),
            heartbeat: uint(cell_i64(&row, 1)?),
            dead: cell_bool(&row, 2)?,
        }))
    }

    async fn cas_liveness(
        &self,
        node: u64,
        expected: Option<Liveness>,
        new: Option<Liveness>,
    ) -> Result<bool, StoreError> {
        self.ensure_schema().await?;
        let id = int(node);
        let cql = match (expected, new) {
            (None, None) => return Ok(self.liveness(node).await?.is_none()),
            (None, Some(n)) => format!(
                "INSERT INTO {KEYSPACE}.liveness (node, incarnation, heartbeat, dead) \
                 VALUES ({id}, {}, {}, {}) IF NOT EXISTS",
                int(n.incarnation),
                int(n.heartbeat),
                n.dead
            ),
            (Some(e), Some(n)) => format!(
                "UPDATE {KEYSPACE}.liveness SET incarnation = {}, heartbeat = {}, dead = {} \
                 WHERE node = {id} IF {}",
                int(n.incarnation),
                int(n.heartbeat),
                n.dead,
                live_condition(&e)
            ),
            (Some(e), None) => format!(
                "DELETE FROM {KEYSPACE}.liveness WHERE node = {id} IF {}",
                live_condition(&e)
            ),
        };
        self.lwt(&cql).await
    }
}

/// The `[applied]` cell of an LWT's Rows RESULT body: the first column of the first row.
fn applied(body: &[u8]) -> Result<bool, String> {
    let mut r = Reader { buf: body, pos: 0 };
    let kind = r.int()?;
    if kind != 2 {
        return Err(format!("result kind {kind}, expected Rows (2)"));
    }
    let flags = r.int()?;
    let columns = r.int()?;
    if flags & 0x0002 != 0 {
        r.bytes()?; // paging state
    }
    let global = flags & 0x0001 != 0;
    if global {
        r.string()?;
        r.string()?;
    }
    for _ in 0..columns {
        if !global {
            r.string()?;
            r.string()?;
        }
        r.string()?; // column name
        let type_id = r.short()?;
        if type_id > 0x0020 {
            return Err(format!(
                "unexpected column type 0x{type_id:04x} in an LWT result"
            ));
        }
    }
    if r.int()? < 1 {
        return Err("no row".into());
    }
    match r.bytes()? {
        Some([b]) => Ok(*b != 0),
        other => Err(format!("[applied] cell is {other:?}, expected one byte")),
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.pos.checked_add(n).filter(|&e| e <= self.buf.len());
        let end = end.ok_or_else(|| format!("truncated at byte {}", self.pos))?;
        let out = &self.buf[self.pos..end];
        self.pos = end;
        Ok(out)
    }
    fn int(&mut self) -> Result<i32, String> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn short(&mut self) -> Result<u16, String> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }
    fn string(&mut self) -> Result<&'a [u8], String> {
        let n = self.short()?;
        self.take(usize::from(n))
    }
    fn bytes(&mut self) -> Result<Option<&'a [u8]>, String> {
        let n = self.int()?;
        if n < 0 {
            return Ok(None);
        }
        let n = usize::try_from(n).map_err(|_| "length".to_string())?;
        self.take(n).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::CqlType;

    fn lwt_body(applied: bool, extra: Option<i64>) -> Vec<u8> {
        let mut names = vec!["[applied]".to_string()];
        let mut types = vec![CqlType::Boolean];
        let mut row = vec![Some(CqlValue::Boolean(applied))];
        if let Some(v) = extra {
            names.push("holds".into());
            types.push(CqlType::Int);
            row.push(Some(CqlValue::Int(i32::try_from(v).unwrap())));
        }
        ferrosa_cql::result::encode_rows(&names, &types, KEYSPACE, "locks", &[row]).to_vec()
    }

    #[test]
    fn applied_reads_the_first_cell_of_an_lwt_result() {
        assert_eq!(applied(&lwt_body(true, None)), Ok(true));
        assert_eq!(applied(&lwt_body(false, Some(3))), Ok(false));
    }

    #[test]
    fn a_truncated_or_foreign_result_is_an_error_not_a_verdict() {
        let body = lwt_body(true, None);
        assert!(applied(&body[..body.len() - 1]).is_err());
        assert!(applied(&ferrosa_cql::result::encode_void()).is_err());
    }

    #[test]
    fn u64_fields_round_trip_through_bigint() {
        for v in [0, 1, u64::MAX, 1 << 63] {
            assert_eq!(uint(int(v)), v);
        }
    }
}
