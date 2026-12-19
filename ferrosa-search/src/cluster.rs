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

//! Search uses the same schema, placement and transaction coordinators as CQL.
use super::*;
use ferrosa_cluster::{
    pair::ddl::DdlOperation, ring::strategy::ReplicationStrategy, ConsistencyLevel as Cl, DdlPath,
    DeploymentMode as Mode, PairRole, WritePath,
};
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_schema::metadata::{
    column::{ClusteringOrder, ColumnKind, ColumnMetadata},
    keyspace::{KeyspaceMetadata, ReplicationParams},
    table::{TableFlag, TableMetadata, TableParams},
};
use ferrosa_storage::{
    accord::{CommitOutcome, TransactionRead, TransactionWrite},
    column_layout::ColumnLayout,
    commitlog::Mutation,
    TableId,
};

const SNAPSHOT_KEYS: [&[u8]; 2] = [
    ferrosa_storage::accord::conflict_index::POSTGRES_TRANSACTION_BARRIER_KEY,
    ferrosa_storage::accord::conflict_index::POSTGRES_TRANSACTION_MARKER_KEY,
];

pub(super) const KS: &str = "ferrosa_search";
pub(super) const TABLE: &str = "records_v1";

pub fn routing_key(index: Option<&str>) -> Vec<u8> {
    match index {
        None => b"ferrosa:search:metadata".to_vec(),
        Some(name) => format!("ferrosa:search:docs:{name}").into_bytes(),
    }
}

pub(super) fn unavailable(reason: impl std::fmt::Display) -> Failure {
    tracing::warn!(%reason,"search coordinator unavailable");
    error(
        503,
        "unavailable_shards_exception",
        "search coordinator unavailable",
    )
}

fn table() -> TableMetadata {
    let columns = [
        ("bucket", ColumnKind::PartitionKey, ClusteringOrder::None),
        ("key", ColumnKind::Clustering, ClusteringOrder::Asc),
        ("payload", ColumnKind::Regular, ClusteringOrder::None),
    ]
    .into_iter()
    .map(|(name, kind, clustering_order)| {
        (
            name.to_string(),
            ColumnMetadata {
                name: name.to_string(),
                kind,
                position: 0,
                column_type: "blob".into(),
                clustering_order,
                mask: None,
                char_width: None,
            },
        )
    })
    .collect();
    TableMetadata {
        keyspace: KS.into(),
        name: TABLE.into(),
        id: uuid::Uuid::from_u128(0x8d16a311_72ef_4686_a9f6_24c8f8785331),
        columns,
        partition_key: vec!["bucket".into()],
        clustering_key: vec![("key".into(), ClusteringOrder::Asc)],
        params: TableParams::default(),
        flags: [TableFlag::Compound].into_iter().collect(),
        extensions: Default::default(),
        is_system: false,
    }
}

// Reserve RF3 from the first write. Direct and pair paths use their actual
// membership. Operators can configure NetworkTopologyStrategy through CQL.
async fn schema(core: &SessionCore, writable: bool) -> Result<ReplicationStrategy> {
    let ddl = core.ddl_path.load_full();
    let id = (KS.to_string(), TABLE.to_string());
    let expected = table();
    let mut proposed = [false; 2];
    for _ in 0..100 {
        let snap = core.schema.snapshot();
        let (step, op) = if let Some(ks) = snap.keyspaces.get(KS) {
            let strategy = ReplicationStrategy::try_from(&ks.replication).map_err(unavailable)?;
            if !ks.durable_writes || strategy.replication_factor() < 3 {
                return Err(unavailable("search needs durable RF >= 3"));
            }
            if let Some(t) = snap.tables.get(&id) {
                if t.columns != expected.columns
                    || t.partition_key != expected.partition_key
                    || t.clustering_key != expected.clustering_key
                {
                    return Err(unavailable("incompatible search schema"));
                }
                return Ok(strategy);
            }
            (1, DdlOperation::CreateTable(Box::new(table())))
        } else {
            (
                0,
                DdlOperation::CreateKeyspace(KeyspaceMetadata {
                    name: KS.into(),
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".into(),
                        options: std::collections::HashMap::from([(
                            "replication_factor".into(),
                            "3".into(),
                        )]),
                    },
                    durable_writes: true,
                }),
            )
        };
        if !writable {
            return Err(unavailable("waiting for primary schema"));
        }
        if !proposed[step] {
            proposed[step] = true;
            if let Err(e) = ddl.execute_with_cl(op, Cl::All).await {
                tracing::warn!(error=%e,"waiting for concurrent search DDL");
            }
        } else {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        }
    }
    Err(unavailable("schema did not converge"))
}

// Accord computes quorum from the participants it is given. Never shrink
// a configured DC's voting set merely because the ring is still forming.
pub(super) fn validate_placement(
    strategy: &ReplicationStrategy,
    replicas: &[uuid::Uuid],
) -> Result<()> {
    if replicas.iter().collect::<BTreeSet<_>>().len() != strategy.replication_factor() {
        return Err(unavailable("incomplete search replica placement"));
    }
    Ok(())
}

pub(super) struct Routing {
    strategy: ReplicationStrategy,
    ring: Option<Arc<ferrosa_cluster::ring::TokenRing>>,
}

impl Routing {
    pub(super) fn reads<'a>(
        &'a self,
        path: &'a WritePath,
    ) -> ferrosa_cluster::write_path::ReadPath<'a> {
        path.reads_on(&self.strategy, self.ring.as_ref())
    }
}

impl std::ops::Deref for Routing {
    type Target = ReplicationStrategy;
    fn deref(&self) -> &Self::Target {
        &self.strategy
    }
}

pub(super) fn check_key(path: &WritePath, strategy: &Routing, key: &[u8]) -> Result<()> {
    if let Some(replicas) = strategy
        .reads(path)
        .replicas_for_key(ferrosa_common::Token::from_key(key).0)
    {
        validate_placement(strategy, &replicas)?;
    }
    Ok(())
}

async fn read(
    path: &WritePath,
    strategy: &Routing,
    reads: &mut Vec<TransactionRead>,
    index: Option<&str>,
) -> Result<Option<ferrosa_sstable::types::Partition>> {
    let key = routing_key(index);
    check_key(path, strategy, &key)?;
    let decorated = DecoratedKey::new(PartitionKey::new(key));
    let part = strategy
        .reads(path)
        .pk_read(&TableId::new(KS, TABLE), &decorated, Cl::Quorum)
        .await
        .map_err(unavailable)?;
    reads.push(TransactionRead {
        keyspace: KS.into(),
        table: TABLE.into(),
        key: decorated.key.into_bytes(),
    });
    Ok(part)
}

// Rewrites fill an unreachable generation first. Only the final validated
// metadata commit publishes it. A failed page can never expose a partial index.
pub(super) struct Writer {
    path: Arc<WritePath>,
    strategy: Arc<Routing>,
    layout: Arc<ColumnLayout>,
    tx: Option<Arc<dyn ferrosa_storage::accord::TransactionCommitter>>,
    cl: Cl,
    writable: bool,
    mode: Mode,
    core: Arc<SessionCore>,
    epoch: u64,
}
impl Writer {
    pub fn staged(&self, name: Arc<str>, bucket: &str) -> store::Retired {
        let source = Arc::new(scan::Reader::live(
            Arc::clone(&self.path),
            Arc::clone(&self.strategy),
            Arc::clone(&name),
            bucket,
        ));
        store::Retired {
            name,
            bucket: bucket.into(),
            source,
        }
    }

    pub fn flush(&self, pending: store::Pending) -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let controller = &self.core.mode_controller;
        if !self.writable
            || controller.mode() != self.mode
            || controller
                .recovery_admission()
                .admits_epoch(self.epoch)
                .is_err()
            || !controller.accepts_cql_connections()
            || !controller.consensus_health().is_healthy()
            || matches!(&*self.path,WritePath::Pair(pair) if pair.role()!=PairRole::Primary)
        {
            return Err(unavailable("rewrite lost write admission"));
        }
        let batch = mutations(pending, Arc::clone(&self.layout));
        tokio::runtime::Handle::current().block_on(async {
            if let Some(tx) = &self.tx {
                for m in &batch {
                    check_key(&self.path, &self.strategy, m.key.key.as_bytes())?
                }
                let outcome = tx.commit(encode(batch)?).await.map_err(unavailable)?;
                if matches!(outcome, CommitOutcome::Aborted { .. }) {
                    return Err(unavailable("rewrite page aborted"));
                }
            } else {
                self.path
                    .write_batch(batch, self.cl, if self.mode == Mode::Pair { 2 } else { 1 })
                    .await
                    .map_err(unavailable)?;
            }
            Ok(())
        })
    }
}

// Reclamation is safe only when the commit outcome identifies which
// generation is unreachable. A timeout cannot establish this.
struct Cleanup {
    writer: Writer,
    staged: Option<store::Retired>,
    previous: Option<store::Retired>,
    discard: bool,
}
impl Cleanup {
    fn after(self, committed: bool) {
        let retired = if committed && !self.discard {
            self.previous
        } else {
            self.staged
        };
        if let Some(retired) = retired {
            tokio::task::spawn_blocking(move || {
                if let Err(err) = retired.reclaim(self.writer) {
                    tracing::warn!(status = err.0, "search generation reclamation incomplete");
                }
            });
        }
    }
}

fn mutations(pending: store::Pending, layout: Arc<ColumnLayout>) -> Vec<Mutation> {
    pending
        .into_iter()
        .map(|(key, rows)| {
            let ts = rows
                .values()
                .map(|r| r.cells[0].1.timestamp)
                .max()
                .unwrap_or_default();
            let mut m = Mutation::new(
                KS.into(),
                TABLE.into(),
                DecoratedKey::new(PartitionKey::new(key)),
                rows.into_values().collect(),
                ts,
            );
            m.layout = Some(Arc::clone(&layout));
            m
        })
        .collect()
}

fn encode(batch: Vec<Mutation>) -> Result<Vec<TransactionWrite>> {
    if batch.is_empty() {
        return Ok(Vec::new());
    }
    let mut writes = Vec::with_capacity(batch.len() + SNAPSHOT_KEYS.len());
    for m in batch {
        let mut mutation = Vec::new();
        let layout = m
            .layout
            .as_ref()
            .ok_or_else(|| internal("missing mutation layout"))?;
        m.serialize_with_layout_into(layout, &mut mutation);
        writes.push(TransactionWrite {
            keyspace: KS.into(),
            key: m.key.key.into_bytes(),
            mutation,
        });
    }
    // Match the staged SQL commit path. A later snapshot must wait for
    // pending writes to apply before reading the partitions at quorum.
    for key in SNAPSHOT_KEYS {
        writes.push(TransactionWrite {
            keyspace: KS.into(),
            key: key.to_vec(),
            mutation: Vec::new(),
        });
    }
    Ok(writes)
}

// Accord validates the whole read set at commit, including the catalog
// partition. Direct and pair batches lack that conflict check.
async fn local_snapshot_guard(
    serial: &tokio::sync::Mutex<()>,
    mode: Mode,
) -> Option<tokio::sync::MutexGuard<'_, ()>> {
    if mode == Mode::Cluster {
        None
    } else {
        Some(serial.lock().await)
    }
}

pub(super) fn lifetime(raw: &str) -> Result<std::time::Duration> {
    let invalid = || bad("keep_alive must be between 1ms and 5m");
    let split = raw
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(invalid)?;
    let (value, unit) = raw.split_at(split);
    let factor = match unit {
        "ms" => 1,
        "s" => 1000,
        "m" => 60000,
        _ => return Err(invalid()),
    };
    value
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(factor))
        .filter(|n| (1..=300000).contains(n))
        .map(std::time::Duration::from_millis)
        .ok_or_else(invalid)
}

// Build the response from serving identities. Never publish internode addresses.
async fn membership(
    core: &SessionCore,
    path: &WritePath,
    ring: Option<&ferrosa_cluster::ring::TokenRing>,
) -> Result<(Vec<discovery::Member>, Option<uuid::Uuid>)> {
    use discovery::Member;
    let local = core.node_config.host_id;
    let live = async |id| {
        if id == local {
            return true;
        }
        match &core.peer_manager {
            Some(pm) => pm.is_reachable(id).await,
            None => false,
        }
    };
    let me = Member {
        id: local,
        live: true,
    };
    match path {
        WritePath::Direct(_) => Ok((vec![me], Some(local))),
        WritePath::Pair(pair) => {
            let id = pair.peer_host_id();
            let primary = if pair.role() == PairRole::Primary {
                local
            } else {
                id
            };
            Ok((
                vec![
                    me,
                    Member {
                        id,
                        live: live(id).await,
                    },
                ],
                Some(primary),
            ))
        }
        WritePath::Cluster(_) => {
            let ring = ring.ok_or_else(|| unavailable("missing membership"))?;
            let mut members = Vec::with_capacity(ring.node_count());
            for id in ring.node_ids() {
                let node = ring
                    .get_node(id)
                    .ok_or_else(|| unavailable("missing member"))?;
                if matches!(
                    node.state,
                    ferrosa_cluster::raft::NodeState::Normal
                        | ferrosa_cluster::raft::NodeState::Learner { owns_tokens: true }
                ) {
                    members.push(Member {
                        id: node.host_id,
                        live: live(node.host_id).await,
                    });
                }
            }
            let controller = &core.mode_controller;
            let leader = controller.raft().and_then(|r| {
                if controller.raft_leader_liveness(&r).reason().is_some() {
                    return None;
                }
                let leader = r.metrics().borrow().current_leader?;
                ring.get_node(leader).map(|n| n.host_id)
            });
            Ok((members, leader))
        }
        _ => Err(unavailable("incomplete membership")),
    }
}

pub(super) fn start_clock(weak: std::sync::Weak<Service>) {
    tokio::spawn(async move {
        loop {
            let now = time::OffsetDateTime::now_utc().unix_timestamp().max(0) as u64;
            tokio::time::sleep(std::time::Duration::from_secs(60 - now % 60)).await;
            let Some(service) = weak.upgrade() else { break };
            if !service.core.schema.snapshot().keyspaces.contains_key(KS) {
                continue;
            }
            let minute = time::OffsetDateTime::now_utc().unix_timestamp().max(0) as u64 / 60;
            if let Err(e) = execute(
                &service,
                Method::POST,
                Uri::from_static("/_connector"),
                Params::new(),
                Bytes::new(),
                false,
                tasks::Caller::Tick(minute),
            )
            .await
            {
                tracing::warn!(status = e.0, "connector scheduling tick deferred");
            }
        }
    });
}

pub async fn execute(
    service: &Service,
    method: Method,
    uri: Uri,
    params: Params,
    body: Bytes,
    pair_one: bool,
    caller: tasks::Caller<'_>,
) -> Reply {
    let (role, run, tick) = match caller {
        tasks::Caller::Client(role) => (role, None, None),
        tasks::Caller::Tick(minute) => ("", None, Some(minute)),
        tasks::Caller::Worker(role, id) => (role, Some(id), None),
    };
    let core = &service.core;
    let controller = &core.mode_controller;
    let mode = controller.mode();
    // Discovery and lease reads never touch mutable local catalog state.
    // Take the existing standalone/pair guard only on the catalog path below.
    let path = core.write_path.load_full();
    let admission = controller.recovery_admission();
    let epoch = admission.epoch();
    let ready = || {
        controller.accepts_cql_connections()
            && controller.consensus_health().is_healthy()
            && admission.admits_epoch(epoch).is_ok()
            && controller.mode() == mode
            && Arc::ptr_eq(&path, &core.write_path.load_full())
    };
    if !ready() {
        return Err(unavailable("topology in transition"));
    }
    if pair_one && !matches!(mode, Mode::Pair | Mode::DegradedPair) {
        return Err(bad("ONE override requires pair mode"));
    }
    let (nodes, writable, cl) = match (&*path, mode) {
        (WritePath::Direct(_), Mode::Standalone) if core.ddl_path.load().kind() == "direct" => {
            (1, true, Cl::One)
        }
        (WritePath::Pair(pair), Mode::Pair)
            if matches!(&**core.ddl_path.load(), DdlPath::Pair(_)) =>
        {
            let connected = match &core.peer_manager {
                Some(pm) => pm.is_reachable(pair.peer_host_id()).await,
                None => false,
            };
            (
                1 + usize::from(connected),
                pair.role() == PairRole::Primary,
                if pair_one { Cl::One } else { Cl::All },
            )
        }
        (WritePath::DegradedPair(_), Mode::DegradedPair) => (1, false, Cl::All),
        (WritePath::Cluster(_), Mode::Cluster)
            if matches!(&**core.ddl_path.load(), DdlPath::Cluster { .. }) =>
        {
            (
                path.all_serving_host_ids()
                    .ok_or_else(|| unavailable("no ring"))?
                    .len(),
                true,
                Cl::Quorum,
            )
        }
        _ => return Err(unavailable("waiting for deployment coordinator")),
    };
    let route = uri.path().trim_matches('/');
    // The reserved partition is outside both user metadata and the document catalog.
    let service_route = matches!(
        percent_encoding::percent_decode_str(route.split('/').next().unwrap_or_default())
            .decode_utf8()
            .map_err(|_| bad("invalid service path"))?
            .as_ref(),
        "_connector" | "_ingest" | "_tasks" | "_jobs"
    );
    let service_route = service_route || route == "_cat/tasks";
    let submitting = tasks::background(&method, uri.path(), &params);
    let load_services =
        service_route || params.contains_key("pipeline") || submitting || run.is_some();
    let term = || {
        controller
            .raft()
            .map_or(0, |r| r.metrics().borrow().current_term)
    };
    let scope = pit::Scope {
        role,
        epoch,
        term: term(),
    };
    let initial_term = scope.term;
    let stable = || ready() && term() == initial_term;
    if method == Method::GET && matches!(route, "_cat/master" | "_cat/nodes") {
        if !body.is_empty() || params.iter().any(|(k, v)| k != "format" || v != "json") {
            return Err(bad("expected JSON CAT request"));
        }
        let ring = controller.token_ring();
        let (members, leader) = membership(core, &path, ring.as_deref()).await?;
        if !stable() {
            return Err(unavailable("membership changed"));
        }
        return if route == "_cat/master" {
            discovery::master(&members, leader)
        } else {
            discovery::nodes(&members, leader)
        };
    }
    if (route == "_search" && matches!(method, Method::POST | Method::GET) && !body.is_empty())
        || (route == "_pit" && method == Method::DELETE && !body.is_empty())
    {
        let mut input = decode(&body)?;
        if route == "_pit" {
            if !params.is_empty() || single(&input)?.0 != "id" {
                return Err(bad("expected a point-in-time id"));
            }
            let id = required(&input["id"])?
                .parse()
                .map_err(|_| bad("invalid point-in-time id"))?;
            let freed = service.leases.close(id, scope);
            return ok(json!({"succeeded":true,"num_freed":usize::from(freed)}));
        }
        if let Some(spec) = object(&input)?.get("pit") {
            if object(spec)?
                .keys()
                .any(|k| !matches!(k.as_str(), "id" | "keep_alive"))
                || params
                    .keys()
                    .any(|k| !matches!(k.as_str(), "size" | "sort" | "q" | "from"))
            {
                return Err(bad("unsupported point-in-time option"));
            }
            let id = required(&spec["id"])?
                .parse()
                .map_err(|_| bad("invalid point-in-time id"))?;
            let ttl = spec
                .get("keep_alive")
                .map(|v| lifetime(required(v)?))
                .transpose()?;
            let view = service.leases.get(id, scope, ttl)?;
            if let V::Object(fields) = &mut input {
                fields.remove("pit");
            }
            let result = tokio::task::spawn_blocking(move || {
                let mut index: Index = serde_json::from_slice(&view.data).map_err(internal)?;
                index.reader = view.reader.as_ref().map(Arc::clone);
                let (_, mut result) =
                    index.search_view(&view.name, &mut input, &params, false, true)?;
                result["pit_id"] = json!(id);
                ok(result)
            })
            .await
            .map_err(internal)?;
            if !stable() {
                return Err(unavailable("lease owner changed"));
            }
            return result;
        }
    }
    if tick.is_some() && !writable {
        return ok(V::Null);
    }
    let _guard = local_snapshot_guard(&service.serial, mode).await;
    if !ready()
        || matches!(&*path, WritePath::Pair(pair) if writable != (pair.role()==PairRole::Primary))
    {
        return Err(unavailable("deployment changed during admission"));
    }
    let strategy = schema(core, writable).await?;
    let mut view = controller.token_ring();
    let (ring, committer, nodes) = if matches!(&*path, WritePath::Cluster(_)) {
        if strategy.dc_replication_factors().len() > 1 {
            let placement = multidc::placement(core, &strategy)?;
            let count = placement.ring.node_count();
            view = Some(Arc::clone(&placement.ring));
            (Some(placement.ring), Some(placement.committer), count)
        } else {
            if !controller.cross_dc_registry().is_empty() {
                return Err(unavailable(
                    "configure NetworkTopologyStrategy for multi-DC search",
                ));
            }
            (
                None,
                Some(
                    core.accord_transaction_committer()
                        .ok_or_else(|| unavailable("Accord unavailable"))?,
                ),
                nodes,
            )
        }
    } else {
        (None, None, nodes)
    };
    let strategy = Routing { strategy, ring };
    if committer.is_some() {
        for key in SNAPSHOT_KEYS {
            check_key(&path, &strategy, key)?;
        }
    }
    let strategy = Arc::new(strategy);
    let special = match route.split_once('/') {
        Some((index, op))
            if (method == Method::POST && op == "_pit")
                || (matches!(method, Method::GET | Method::POST) && op == "_search_shards") =>
        {
            let index = percent_encoding::percent_decode_str(index)
                .decode_utf8()
                .map_err(|_| bad("invalid index"))?;
            valid_name(&index)?;
            let ttl = if op == "_pit" {
                if params.len() != 1 {
                    return Err(bad("keep_alive required"));
                }
                Some(lifetime(
                    params
                        .get("keep_alive")
                        .ok_or_else(|| bad("keep_alive required"))?,
                )?)
            } else {
                if !params.is_empty() {
                    return Err(bad("unsupported routing option"));
                }
                None
            };
            if !body.is_empty() && !object(&decode(&body)?)?.is_empty() {
                return Err(bad("unexpected request body"));
            }
            // Keep the decoded target across clean Accord retries.
            Some((index.into_owned(), ttl))
        }
        _ => None,
    };
    // Two coordinators can both invalidate their snapshots and immediately
    // collide again. Jitter only clean aborts. An uncertain result must not
    // replay an update or a bulk request.
    // The blocking worker owns its input. Accord may need that same input
    // after a clean abort, so share one allocation across attempts.
    let request = Arc::new((method, uri, params, body, run));
    for attempt in 0..8 {
        if attempt > 0 {
            let window = 8_u64 << attempt;
            let jitter = uuid::Uuid::new_v4().as_u128() as u64 % window;
            tokio::time::sleep(std::time::Duration::from_millis(jitter)).await;
        }
        if !ready() {
            return Err(unavailable("deployment changed"));
        }
        let snapshot = match &committer {
            Some(tx) => Some(tx.begin_postgres_snapshot(KS).await.map_err(unavailable)?),
            None => None,
        };
        let mut reads = Vec::new();
        let mut catalog = if service_route && special.is_none() {
            store::Store::load(None)?
        } else {
            store::Store::load(read(&path, &strategy, &mut reads, None).await?)?
        };
        if load_services {
            catalog.services.principal = role.into();
            catalog.services.node = core.node_config.host_id;
            catalog.services.can_schedule = service.authenticated
                && !core.auth_warn
                && core
                    .schema
                    .snapshot()
                    .roles
                    .get(role)
                    .is_some_and(|r| r.can_login && r.is_superuser);
            if let Some(part) =
                read(&path, &strategy, &mut reads, Some(connectors::PARTITION)).await?
            {
                catalog.load_services(part)?;
            }
        }
        // Every document write advances the metadata checkpoint in the same
        // transaction. Validating that read fences all pages without asking
        // Accord to reconstruct the entire document partition at commit.
        for (name, index) in &mut catalog.indexes {
            if let Some(bucket) = &index.meta.bucket {
                catalog
                    .store
                    .buckets
                    .insert(Arc::clone(name), bucket.to_owned());
            }
            index.reader = Some(Arc::new(scan::Reader::live(
                Arc::clone(&path),
                Arc::clone(&strategy),
                Arc::clone(name),
                index.meta.bucket.as_deref().unwrap_or(name),
            )));
        }
        if let Some((target, ttl)) = &special {
            let name = catalog.resolve(target)?;
            let mut index = catalog
                .indexes
                .remove(&name)
                .ok_or_else(|| internal("index vanished"))?;
            if ttl.is_some() {
                index = tokio::task::spawn_blocking(move || index.freeze())
                    .await
                    .map_err(internal)??;
            }
            if let (Some(tx), Some(ts)) = (&committer, snapshot) {
                let (outcome, _) = tx
                    .commit_with_reads(Vec::new(), reads, Some(ts))
                    .await
                    .map_err(unavailable)?;
                if matches!(outcome, CommitOutcome::Aborted { .. }) {
                    continue;
                }
            }
            if let Some(ttl) = ttl {
                let data = serde_json::to_vec(&index)
                    .map_err(internal)?
                    .into_boxed_slice();
                if !stable() {
                    return Err(unavailable("snapshot changed"));
                }
                let id = service
                    .leases
                    .open_snapshot(scope, name, data, index.reader, *ttl)?;
                return ok(json!({"id":id,"_shards":shards()}));
            }
            let (members, leader) = membership(core, &path, view.as_deref()).await?;
            let key = routing_key(Some(index.meta.bucket.as_deref().unwrap_or(&name)));
            let copies = if let Some(ids) = strategy
                .reads(&path)
                .replicas_for_key(ferrosa_common::Token::from_key(&key).0)
            {
                validate_placement(&strategy, &ids)?;
                ids
            } else {
                let mut ids: Vec<_> = members.iter().map(|m| m.id).collect();
                ids.sort_by_key(|id| Some(*id) != leader);
                ids
            };
            if !stable() {
                return Err(unavailable("placement changed"));
            }
            return discovery::shards(&members, &name, &copies);
        }
        let layout =
            Arc::new(ColumnLayout::from_schema(&table().to_storage_schema()).map_err(internal)?);
        catalog.store.writer = Some(Writer {
            path: Arc::clone(&path),
            strategy: Arc::clone(&strategy),
            layout: Arc::clone(&layout),
            tx: committer.as_ref().map(Arc::clone),
            cl,
            writable,
            mode,
            core: Arc::clone(core),
            epoch,
        });
        let (mut reply, batch, cleanup) = {
            let request = Arc::clone(&request);
            let grants = tick.map(|_| core.schema.snapshot());
            let executor = (request.4.is_some()
                && service.authenticated
                && !core.auth_warn
                && core
                    .schema
                    .snapshot()
                    .roles
                    .get(role)
                    .is_some_and(|r| r.can_login && r.is_superuser))
            .then(|| Arc::clone(&core.udf_executor));
            tokio::task::spawn_blocking(move || {
                let (method, uri, params, body, run) = request.as_ref();
                let result = if let (Some(minute), Some(snapshot)) = (tick, grants) {
                    catalog.tick(minute, |owner| {
                        snapshot
                            .roles
                            .get(owner)
                            .is_some_and(|r| r.is_superuser && r.can_login)
                    })
                } else if let Some(id) = run {
                    catalog.run_once(id, executor.as_deref())
                } else {
                    catalog.dispatch(method.as_str(), uri.path(), params, body)
                };
                let result = result.and_then(|reply| {
                    for (name, index) in &catalog.indexes {
                        if index.dirty {
                            catalog.store.save(
                                name,
                                vec![(
                                    "",
                                    Some(serde_json::to_vec(&index.meta).map_err(internal)?),
                                )],
                            )?;
                        }
                    }
                    Ok(reply)
                });
                let batch = if result.is_ok() {
                    mutations(catalog.store.pending, layout)
                } else {
                    vec![]
                };
                let cleanup = catalog.store.writer.map(|writer| Cleanup {
                    writer,
                    staged: catalog.store.staged,
                    previous: catalog.store.retired,
                    discard: catalog.store.discard,
                });
                (result, batch, cleanup)
            })
            .await
            .map_err(internal)?
        };
        if !ready() {
            if let Some(cleanup) = cleanup {
                cleanup.after(false);
            }
            return Err(unavailable("deployment changed"));
        }
        if let (Some(tx), Some(ts)) = (&committer, snapshot) {
            for mutation in &batch {
                check_key(&path, &strategy, mutation.key.key.as_bytes())?;
            }
            let (outcome, _) = tx
                .commit_with_reads(encode(batch)?, reads, Some(ts))
                .await
                .map_err(unavailable)?;
            if matches!(outcome, CommitOutcome::Aborted { .. }) {
                if let Some(cleanup) = cleanup {
                    cleanup.after(false);
                }
                continue;
            }
        } else if !batch.is_empty() {
            if !writable {
                return Err(error(
                    403,
                    "cluster_block_exception",
                    "write to the pair primary",
                ));
            }
            path.write_batch(batch, cl, if mode == Mode::Pair { 2 } else { 1 })
                .await
                .map_err(unavailable)?;
        }
        if let Some(cleanup) = cleanup {
            cleanup.after(reply.is_ok());
        }
        let route = request.1.path().trim_matches('/');
        if let Ok((200, data)) = &mut reply {
            if route.is_empty() {
                data["name"] = json!(core.node_config.host_id);
                data["cluster_name"] = json!(core.node_config.cluster_name);
            } else if matches!(route, "_cat/health" | "_cluster/health")
                || route.starts_with("_cluster/health/")
            {
                health(core, &strategy, nodes, writable, cl, data, view.as_deref()).await;
                if route == "_cat/health" {
                    *data = json!([{"cluster":data["cluster_name"],"status":data["status"],"node.total":data["number_of_nodes"].to_string(),"node.data":data["number_of_data_nodes"].to_string(),"shards":data["active_shards"].to_string(),"pri":data["active_primary_shards"].to_string()}]);
                } else if route != "_cluster/health" {
                    // Quorum diagnostics belong to cluster-wide health.
                    if let Some(obj) = data.as_object_mut() {
                        obj.remove("ferrosa");
                    }
                }
            }
        }
        return reply;
    }
    Err(error(
        409,
        "version_conflict_engine_exception",
        "concurrent changes prevented commit",
    ))
}

async fn health(
    core: &SessionCore,
    strategy: &ReplicationStrategy,
    nodes: usize,
    primary: bool,
    cl: Cl,
    data: &mut V,
    view: Option<&ferrosa_cluster::ring::TokenRing>,
) {
    use ferrosa_cluster::accord::{
        coordinator::{fast_quorum_size, slow_quorum_size},
        cross_dc_dispatch as relay,
    };
    let controller = &core.mode_controller;
    let mode = controller.mode();
    let clustered = mode == Mode::Cluster;
    let rf = match mode {
        Mode::Standalone => 1,
        Mode::Pair | Mode::DegradedPair => 2,
        _ => strategy.replication_factor(),
    };
    let raft = controller.raft().map(|r| {
        let leader_live = controller.raft_leader_liveness(&r).reason().is_none();
        let metrics = r.metrics();
        let m = metrics.borrow();
        let voters = m.membership_config.membership().voter_ids().count();
        json!({
            "voters":voters,"majority":voters/2+1,
            "term":m.current_term,"leader":m.current_leader,
            "last_applied":m.last_applied.map(|l|l.index),
            "leader_live":leader_live,
            "stalled_peers":controller.replication_health().stalled_peers().len()
        })
    });
    let accord = clustered.then(|| {
        json!({
            "fast_quorum":fast_quorum_size(rf),
            "slow_quorum":slow_quorum_size(rf),
            "read_quorum":Cl::Quorum.block_for(rf)
        })
    });
    let mut live = nodes;
    let mut reachable_by_dc = BTreeMap::<&str, usize>::new();
    if clustered {
        live = 0;
        if let (Some(ring), Some(pm)) = (view, &core.peer_manager) {
            for id in ring.node_ids() {
                if let Some(node) = ring.get_node(id) {
                    if node.host_id == core.node_config.host_id
                        || pm.is_reachable(node.host_id).await
                    {
                        live += 1;
                        *reachable_by_dc
                            .entry(node.data_center.as_str())
                            .or_default() += 1;
                    }
                }
            }
        }
    }
    data["number_of_nodes"] = json!(live);
    data["number_of_data_nodes"] = json!(live);
    data["cluster_name"] = json!(core.node_config.cluster_name);
    data["ferrosa"] = json!({
        "mode":format!("{mode:?}"), "writable":primary && live>=cl.block_for(rf), "members":if matches!(mode,Mode::Pair|Mode::DegradedPair){2}else{nodes},
        "role":controller.role().map(|role|format!("{role:?}")),
        "replication_factor":rf,"required":cl.block_for(rf),"consistency":cl.as_str(),
        "reachable_by_dc":reachable_by_dc,"local_dc":core.node_config.data_center,"datacenters":strategy.dc_replication_factors(),
        "raft":raft,"accord":accord,
        "node_cross_dc_relay":{
            "deliveries":relay::cross_dc_sends_total(),"retries":relay::cross_dc_retries_total(),
            "failures":relay::cross_dc_send_failures_total(),"pending_repairs":relay::cross_dc_pending_repairs_total()
        }
    });
    if live < nodes || live < rf || data["ferrosa"]["raft"]["leader_live"] == false {
        data["status"] = json!("yellow")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_cluster::{
        raft::{NodeInfo, NodeState},
        ring::TokenRing,
    };

    #[test]
    fn search_writes_join_snapshot_barrier() {
        use ferrosa_storage::accord::conflict_index::{
            POSTGRES_TRANSACTION_BARRIER_KEY, POSTGRES_TRANSACTION_MARKER_KEY,
        };
        let key = routing_key(Some("places"));
        let mut mutation = Mutation::new(
            KS.into(),
            TABLE.into(),
            DecoratedKey::new(PartitionKey::new(key)),
            vec![],
            1,
        );
        mutation.layout = Some(Arc::new(
            ColumnLayout::from_schema(&table().to_storage_schema()).unwrap(),
        ));
        let writes = encode(vec![mutation]).unwrap();
        assert_eq!(writes.len(), 3);
        assert_eq!(writes[0].key, routing_key(Some("places")));
        assert!(!writes[0].mutation.is_empty());
        for (entry, key) in writes[1..].iter().zip([
            POSTGRES_TRANSACTION_BARRIER_KEY,
            POSTGRES_TRANSACTION_MARKER_KEY,
        ]) {
            assert_eq!(entry.keyspace, KS);
            assert_eq!(entry.key, key);
            assert!(entry.mutation.is_empty());
        }
        assert!(encode(vec![]).unwrap().is_empty());
    }

    #[test]
    fn cross_dc_search_requires_the_full_placement_for_each_partition() {
        let mut ring = TokenRing::new();
        let strategy = ReplicationStrategy::NetworkTopology {
            dc_rf: [("east".into(), 3), ("west".into(), 3)]
                .into_iter()
                .collect(),
        };
        let mut hosts = Vec::new();
        for i in 1..=6 {
            let host_id = uuid::Uuid::new_v4();
            hosts.push(host_id);
            ring.add_node(
                i,
                NodeInfo {
                    host_id,
                    addr: format!("127.0.0.1:{}", 7000 + i),
                    rack: format!("r{i}"),
                    data_center: if i <= 3 { "east".into() } else { "west".into() },
                    state: NodeState::Normal,
                    cql_broadcast: None,
                },
            );
            ring.assign_tokens(i, &[i as i64 * 100]);
            for key in [routing_key(None), routing_key(Some("books"))] {
                let actual = ring.replica_host_ids_for_strategy(
                    ferrosa_common::Token::from_key(&key).0,
                    &strategy,
                );
                let result = validate_placement(&strategy, &actual);
                assert_eq!(result.is_ok(), i == 6);
                if i == 6 {
                    assert!(hosts.iter().all(|h| actual.contains(h)))
                }
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn accord_does_not_wait_for_a_local_snapshot_writer() {
    let serial = tokio::sync::Mutex::default();
    let held = serial.lock().await;
    let guard = tokio::time::timeout(
        std::time::Duration::from_millis(50),
        local_snapshot_guard(&serial, Mode::Cluster),
    )
    .await
    .unwrap();
    assert!(guard.is_none());
    drop(held);
    for mode in [Mode::Standalone, Mode::Pair] {
        let guard = local_snapshot_guard(&serial, mode).await;
        assert!(guard.is_some() && serial.try_lock().is_err());
    }
}
