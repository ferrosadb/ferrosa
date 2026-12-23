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

//! Delivery of a Raft-fenced private write through the existing Accord handlers.
//! Replay keeps the original ID, timestamp, dependencies and placement.
use super::{node_id_of, AccordTransactionCommitter, CREATE_LIMIT};
use crate::accord::{
    handlers::AccordHandler,
    wire::{ApplyOkPayload, ApplyPayload, CommitOkPayload, CommitPayload},
};
use bincode::Options;
use ferrosa_common::accord::{Timestamp, TxnId};
use ferrosa_net::{codec::Lane, message::Message, rpc::handler::RpcHandler};
use ferrosa_storage::accord::transaction_committer::PrivateCreateJournal;
use uuid::Uuid;

fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(CREATE_LIMIT)
}
fn encode<T: serde::Serialize>(value: &T) -> Result<bytes::Bytes, String> {
    codec()
        .serialize(value)
        .map(Into::into)
        .map_err(|e| e.to_string())
}

// Same bincode field order as WriteSetEntry. The frozen backing buffer
// outlives all sends. Replication copies slice descriptors only.
#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
struct Entry<'a> {
    #[serde(borrow)]
    key: &'a [u8],
    #[serde(borrow)]
    mutation: &'a [u8],
}

impl AccordTransactionCommitter {
    async fn send_create_step(&self, peer: Uuid, message: Message) -> Result<Message, String> {
        if node_id_of(&peer) == self.node_id {
            let state = self
                .local_accord_state
                .clone()
                .or_else(|| {
                    self.local_accord_state_slot
                        .as_ref()
                        .and_then(|s| s.load_full())
                })
                .ok_or("local Accord state unavailable")?;
            let from = (peer, std::net::SocketAddr::from(([127, 0, 0, 1], 0)));
            AccordHandler::new(state, self.node_id)
                .handle(from, message)
                .await
                .ok_or_else(|| "local Accord step unconfirmed".into())
        } else {
            self.transport
                .send(peer, message, Lane::Data)
                .await
                .map_err(|e| e.to_string())
        }
    }

    pub(super) async fn replay_create(
        &self,
        identity: &[u8],
        frozen: Option<&[u8]>,
        progress: Option<&dyn PrivateCreateJournal>,
    ) -> Result<(), String> {
        let (txn_id, t0, peers): (TxnId, Timestamp, Vec<Uuid>) =
            codec().deserialize(identity).map_err(|e| e.to_string())?;
        if peers.is_empty() || txn_id.0.time != t0.time {
            return Err("invalid private transaction identity".into());
        }
        let mut by_peer: std::collections::BTreeMap<_, Vec<Entry>> =
            peers.iter().map(|&id| (id, vec![])).collect();
        let commit = if let Some(mut bytes) = frozen {
            if bytes.len() as u64 > CREATE_LIMIT {
                return Err("oversized recovery record".into());
            }
            let commit: CommitPayload = codec()
                .deserialize_from(&mut bytes)
                .map_err(|e| e.to_string())?;
            if commit.txn_id != txn_id || commit.t0 != t0 || bytes.is_empty() {
                return Err("wrong private transaction decision".into());
            }
            while !bytes.is_empty() {
                let row: (Vec<Uuid>, Entry) = codec()
                    .allow_trailing_bytes()
                    .deserialize(bytes)
                    .map_err(|e| e.to_string())?;
                let used = codec().serialized_size(&row).map_err(|e| e.to_string())? as usize;
                bytes = bytes.get(used..).ok_or("truncated recovery row")?;
                let (owners, entry) = row;
                if owners.is_empty() {
                    return Err("unowned recovery key".into());
                }
                for id in owners {
                    by_peer
                        .get_mut(&id)
                        .ok_or("unexpected recovery replica")?
                        .push(entry);
                }
            }
            Some(encode(&commit)?)
        } else {
            None
        };
        for (peer, writes) in by_peer {
            let apply = if let Some(commit) = &commit {
                let Message::AccordCommit(bytes) = self
                    .send_create_step(peer, Message::AccordCommit(commit.clone()))
                    .await?
                else {
                    return Err("missing CommitOK".into());
                };
                let ack: CommitOkPayload =
                    codec().deserialize(&bytes).map_err(|e| e.to_string())?;
                if ack.txn_id != txn_id || ack.from != node_id_of(&peer) {
                    return Err("wrong CommitOK".into());
                }
                Message::AccordApplyV2(encode(&(txn_id, writes))?)
            } else {
                Message::AccordApply(encode(&ApplyPayload {
                    txn_id,
                    result_data: Vec::new(),
                })?)
            };
            let Message::AccordApplyOK(bytes) = self.send_create_step(peer, apply).await? else {
                return Err("missing ApplyOK".into());
            };
            let ack: ApplyOkPayload = codec().deserialize(&bytes).map_err(|e| e.to_string())?;
            if ack.txn_id != txn_id || ack.from != node_id_of(&peer) {
                return Err("wrong ApplyOK".into());
            }
            if let Some(p) = progress {
                p.checkpoint("partial").await;
            }
        }
        Ok(())
    }
}
