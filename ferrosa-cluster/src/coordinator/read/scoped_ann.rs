//! Fast path only for identical ordered top-k rows from a read quorum.
//! No merging of partial rankings: a delete or changed winner can expose
//! an arbitrary row below k. On disagreement use normal paged reconciliation.
use super::*;
use crate::coordinator::ann_metrics::{self, Path};
use crate::ring::strategy::ReplicationStrategy;
use ferrosa_common::PartitionKey;
use ferrosa_net::rpc::handler::{PeerId, RpcHandler};
use ferrosa_storage::StorageEngine;
use serde::{Deserialize, Serialize};

const MAX_REQUEST: usize = 512 * 1024;
const MAX_K: usize = 1024;

#[derive(Serialize, Deserialize)]
struct Request {
    table: TableId,
    key: Vec<u8>,
    index: String,
    query: Vec<f32>,
    limit: u32,
}

impl Request {
    fn valid(&self) -> bool {
        (1..=MAX_K).contains(&(self.limit as usize))
            && (1..=65536).contains(&self.query.len())
            && self.query.iter().all(|x| x.is_finite())
    }

    // Include the layout used for this read, so even matching ordinals
    // from different schemas cannot certify one another.
    async fn read(self, storage: Arc<StorageEngine>) -> Option<(Vec<Partition>, Bytes)> {
        if !self.valid() {
            return None;
        }
        tokio::task::spawn_blocking(move || {
            let key = DecoratedKey::new(PartitionKey::new(self.key));
            let (rows, layout) = storage
                .read_with_layout(&self.table, || {
                    storage.scoped_ann_rows(
                        &self.table,
                        &key,
                        &self.index,
                        &self.query,
                        self.limit as usize,
                    )
                })
                .ok()?;
            let rows = rows?;
            // Only certify single-row point reads within the requested top-k.
            // Reject a bad batch before hashing, even on a remote voter.
            if rows.len() > self.limit as usize
                || rows.iter().any(|p| p.key != key || p.rows.len() != 1)
            {
                return None;
            }
            let hashes = rows
                .iter()
                .map(crate::raft::handlers::compute_partition_digest)
                .collect::<Result<Vec<_>, _>>()
                .ok()?;
            let bytes = crate::row_layout::encode_with_layout(&hashes, &layout).ok()?;
            Some((rows, bytes))
        })
        .await
        .ok()?
    }
}

pub(crate) struct Handler(pub(crate) Arc<StorageEngine>);
#[async_trait::async_trait]
impl RpcHandler for Handler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let Message::ScopedAnnDigestRequest(bytes) = msg else {
            return None;
        };
        // Empty bytes mean unavailable. A successful zero-row lookup
        // always encodes at least the vector length.
        let reply = if bytes.len() <= MAX_REQUEST {
            match bincode::deserialize::<Request>(&bytes) {
                Ok(req) => req.read(self.0.clone()).await.map(|(_, digest)| digest),
                Err(_) => None,
            }
        } else {
            None
        };
        Some(Message::ScopedAnnDigestResponse(reply.unwrap_or_default()))
    }
}

/// Partition-local vector ordering requested by the CQL router.
pub struct ScopedAnn<'a> {
    pub index: &'a str,
    pub query: Vec<f32>,
    pub limit: usize,
}

impl ClusterCoordinator {
    fn ann_replicas(
        &self,
        key: &DecoratedKey,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
        limit: usize,
    ) -> Result<KeyedIndexReplicas, Path> {
        if !(1..=MAX_K).contains(&limit) {
            return Err(Path::Bounds);
        }
        if !matches!(cl, ConsistencyLevel::LocalQuorum | ConsistencyLevel::Quorum) {
            return Err(Path::Unsupported);
        }
        let replicas = self
            .keyed_index_replicas(key, cl, strategy)
            .map_err(|_| Path::InsufficientReplies)?;
        if !replicas
            .nodes
            .iter()
            .any(|(id, _)| *id == self.local_node_id)
        {
            return Err(Path::NonOwner);
        }
        Ok(replicas)
    }

    /// Planning only. The runtime also checks peer support and actual results.
    pub fn quorum_ann_eligible(
        &self,
        key: &DecoratedKey,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
        limit: usize,
    ) -> bool {
        self.ann_replicas(key, cl, strategy, limit).is_ok()
    }

    /// Try an indexed ranking only on a coordinator owning the partition.
    /// An error requests the usual consistency-preserving partition read.
    pub async fn quorum_ann_rows(
        &self,
        table: &TableId,
        key: &DecoratedKey,
        ranking: ScopedAnn<'_>,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> Result<impl ExactSizeIterator<Item = Partition>, Path> {
        let replicas = self.ann_replicas(key, cl, strategy, ranking.limit)?;
        let request = Request {
            table: table.clone(),
            key: key.key.as_bytes().to_vec(),
            index: ranking.index.into(),
            query: ranking.query,
            limit: ranking.limit.try_into().map_err(|_| Path::Bounds)?,
        };
        if !request.valid() {
            return Err(Path::Bounds);
        }
        let body = Bytes::from(bincode::serialize(&request).map_err(|_| Path::Bounds)?);
        if body.len() > MAX_REQUEST {
            return Err(Path::Bounds);
        }
        let mut pending = FuturesUnordered::new();
        for (id, remote) in &replicas.nodes {
            if *id == self.local_node_id {
                continue;
            }
            let Some((host, addr)) = remote else { continue };
            pending.push(self.ann_vote(*id, *host, addr, body.clone()));
        }
        let collect = async {
            let mut votes = std::collections::HashSet::from([self.local_node_id]);
            let enough = |votes: &std::collections::HashSet<u64>| {
                replicas.progress(cl, strategy, votes.iter()).satisfied()
            };
            let local = request.read(self.storage.clone());
            if enough(&votes) {
                return local
                    .await
                    .map(|(rows, _)| rows.into_iter())
                    .ok_or(Path::LocalUnavailable);
            }
            let (local, first) = tokio::join!(local, pending.next());
            let (rows, expected) = local.ok_or(Path::LocalUnavailable)?;
            let mut replies = futures::stream::iter(first).chain(pending);
            while let Some(reply) = replies.next().await {
                let Some((id, actual)) = reply else {
                    continue;
                };
                if actual != expected {
                    return Err(Path::Mismatch);
                }
                votes.insert(id);
                if enough(&votes) {
                    return Ok(rows.into_iter());
                }
            }
            Err(Path::InsufficientReplies)
        };
        tokio::time::timeout(std::time::Duration::from_secs(2), collect)
            .await
            .map_err(|_| Path::Timeout)?
    }

    async fn ann_vote(
        &self,
        id: u64,
        host: uuid::Uuid,
        addr: &str,
        body: Bytes,
    ) -> Option<(u64, Bytes)> {
        let start = std::time::Instant::now();
        self.peer_manager.ensure_peer(host, addr).await.ok()?;
        let caps = self.peer_manager.peer_capabilities(host).await?;
        if caps & ferrosa_net::handshake::CAP_SCOPED_ANN_DIGEST == 0 {
            return None;
        }
        match self
            .send_remote_with_reconnect_timeout(
                host,
                addr,
                Message::ScopedAnnDigestRequest(body),
                Lane::Bulk,
                Self::BULK_READ_TIMEOUT,
            )
            .await
            .ok()?
        {
            Message::ScopedAnnDigestResponse(bytes) if !bytes.is_empty() => {
                ann_metrics::replica(start.elapsed());
                Some((id, bytes))
            }
            _ => None,
        }
    }
}
