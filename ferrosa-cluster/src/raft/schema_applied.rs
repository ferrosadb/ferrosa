//! Has every voter applied this DDL?
//!
//! A committed DDL is stored on a majority, and the leader has applied it. The
//! other voters apply it a little later, and openraft shows the leader only what
//! they have stored. A client told "done" in between could read through a voter
//! that did not know the new table yet (CL-116, t_3c5eef9f). So the leader asks
//! each voter, and the voter answers once its own state machine has applied the
//! entry.
//!
//! Correct when, on return, every voter that runs this build and answered in
//! time has applied the index. A voter that did not is named in the log. It
//! never fails the DDL: the DDL is committed, and a stuck or older node must not
//! stop schema changes.
//!
//! Wire: `SchemaAppliedRequest` (index, then wait in milliseconds) and
//! `SchemaAppliedResponse` (the applied index), big-endian `u64`s. Sent only to
//! a peer that advertised `CAP_SCHEMA_APPLIED`.

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;
use ferrosa_net::rpc::error_reply::RemoteFailureKind;
use ferrosa_net::rpc::handler::{HandlerOutcome, PeerId, RpcHandler};
use tokio::time::Instant;
use uuid::Uuid;

use super::handlers::{unexpected_message, LazyRaft};
use super::FerrosRaft;

/// Longest a voter waits before it answers, whatever the request asks for.
const MAX_WAIT: Duration = Duration::from_secs(5);

fn encode_request(index: u64, wait: Duration) -> Bytes {
    let wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
    let mut body = Vec::with_capacity(16);
    body.extend_from_slice(&index.to_be_bytes());
    body.extend_from_slice(&wait_ms.to_be_bytes());
    Bytes::from(body)
}

fn decode_request(body: &[u8]) -> Result<(u64, Duration), String> {
    let words: [u8; 16] = body
        .try_into()
        .map_err(|_| format!("a schema-applied request has 16 bytes, got {}", body.len()))?;
    let (index, wait) = words.split_at(8);
    let word = |b: &[u8]| b.iter().fold(0u64, |n, byte| (n << 8) | u64::from(*byte));
    Ok((word(index), Duration::from_millis(word(wait)).min(MAX_WAIT)))
}

fn decode_response(message: Message) -> Result<u64, String> {
    let Message::SchemaAppliedResponse(body) = message else {
        return Err(format!(
            "expected SchemaAppliedResponse, got {:?}",
            message.msg_type()
        ));
    };
    let word: [u8; 8] = body
        .as_ref()
        .try_into()
        .map_err(|_| format!("a schema-applied response has 8 bytes, got {}", body.len()))?;
    Ok(u64::from_be_bytes(word))
}

/// What one voter said.
enum Answer {
    Applied,
    /// An older build, which cannot be asked.
    Unsupported,
    NotApplied(String),
}

/// How the leader reaches the other voters.
pub(crate) struct Voters<'a> {
    pub(crate) peers: &'a PeerManager,
    pub(crate) node_map: &'a RwLock<HashMap<u64, Uuid>>,
}

impl Voters<'_> {
    async fn ask(&self, node_id: u64, index: u64, deadline: Instant) -> Answer {
        let host = self
            .node_map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&node_id)
            .copied();
        let Some(host) = host else {
            return Answer::NotApplied("its host id is not known".to_string());
        };
        match self.peers.peer_capabilities(host).await {
            None => return Answer::NotApplied("not connected".to_string()),
            Some(caps) if caps & ferrosa_net::handshake::CAP_SCHEMA_APPLIED == 0 => {
                return Answer::Unsupported
            }
            Some(_) => {}
        }
        let wait = deadline.saturating_duration_since(Instant::now());
        let request = Message::SchemaAppliedRequest(encode_request(index, wait));
        let reply =
            tokio::time::timeout_at(deadline, self.peers.send(host, request, Lane::Data)).await;
        match reply {
            Err(_elapsed) => Answer::NotApplied("no answer in time".to_string()),
            Ok(Err(e)) => Answer::NotApplied(e.to_string()),
            Ok(Ok(message)) => match decode_response(message) {
                Ok(applied) if applied >= index => Answer::Applied,
                Ok(applied) => Answer::NotApplied(format!("applied only up to {applied}")),
                Err(reason) => Answer::NotApplied(reason),
            },
        }
    }

    /// Wait until every other voter has applied `index`, or until `deadline`.
    pub(crate) async fn confirm_applied(&self, raft: &FerrosRaft, index: u64, deadline: Instant) {
        // The wait before this one used up the budget and has logged why.
        if Instant::now() >= deadline {
            return;
        }
        let voters: Vec<u64> = {
            let metrics = raft.metrics();
            let metrics = metrics.borrow();
            metrics
                .membership_config
                .membership()
                .voter_ids()
                .filter(|id| *id != metrics.id)
                .collect()
        };
        if voters.is_empty() {
            return;
        }
        // A follower learns that the entry is committed from the leader's next
        // message. Send one now instead of at the next heartbeat tick.
        if let Err(e) = raft.trigger().heartbeat().await {
            tracing::warn!(index, error = %e, "ddl: could not send the commit to the voters early");
        }
        let answers =
            futures::future::join_all(voters.iter().map(|id| self.ask(*id, index, deadline))).await;
        for (node_id, answer) in voters.iter().zip(answers) {
            match answer {
                Answer::Applied => {}
                Answer::Unsupported => tracing::info!(
                    node_id,
                    index,
                    "ddl: this voter runs an older build and cannot confirm that it applied \
                     the change; a read through it may briefly use the old schema"
                ),
                Answer::NotApplied(reason) => tracing::warn!(
                    node_id,
                    index,
                    %reason,
                    "ddl: committed, but this voter did not confirm that it applied the \
                     change; a read through it may briefly use the old schema"
                ),
            }
        }
    }
}

/// Serves `SchemaAppliedRequest`.
pub struct SchemaAppliedHandler {
    raft: LazyRaft,
}

impl SchemaAppliedHandler {
    pub fn new(raft: LazyRaft) -> Self {
        Self { raft }
    }

    /// This node's applied index, once it reaches the one asked for or the wait
    /// ends.
    async fn answer(&self, body: &[u8]) -> Result<u64, String> {
        let (index, wait) = decode_request(body)?;
        let raft = self
            .raft
            .current()
            .ok_or("Raft is not running on this node")?;
        let waited = raft
            .wait(Some(wait))
            .applied_index_at_least(Some(index), "schema applied")
            .await;
        if let Err(e) = waited {
            tracing::warn!(index, error = %e, "ddl: this node has not applied the change yet");
        }
        let applied = raft.metrics().borrow().last_applied;
        Ok(applied.map_or(0, |log_id| log_id.index))
    }
}

#[async_trait]
impl RpcHandler for SchemaAppliedHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        let body = match msg {
            Message::SchemaAppliedRequest(body) => body,
            other => return unexpected_message("SchemaAppliedHandler", &other),
        };
        match self.answer(&body).await {
            Ok(applied) => HandlerOutcome::Reply(Message::SchemaAppliedResponse(
                Bytes::copy_from_slice(&applied.to_be_bytes()),
            )),
            Err(reason) => HandlerOutcome::fail(RemoteFailureKind::HandlerFailed, reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_round_trips_and_its_wait_is_capped() {
        let body = encode_request(0x0102_0304_0506_0708, Duration::from_millis(250));
        assert_eq!(
            body.as_ref(),
            [1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 0, 0, 0, 0, 250],
            "the body is a shipped layout"
        );
        assert_eq!(
            decode_request(&body),
            Ok((0x0102_0304_0506_0708, Duration::from_millis(250)))
        );
        let long = encode_request(1, Duration::from_secs(3600));
        assert_eq!(decode_request(&long), Ok((1, MAX_WAIT)));
    }

    #[test]
    fn a_body_of_the_wrong_length_is_refused() {
        assert!(decode_request(&[0; 15]).is_err());
        assert!(decode_request(&[0; 17]).is_err());
        let short = Message::SchemaAppliedResponse(Bytes::from_static(&[0; 7]));
        assert!(decode_response(short).is_err());
    }
}
