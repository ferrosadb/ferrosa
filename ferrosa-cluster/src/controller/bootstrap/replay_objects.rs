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

//! Replicate the local types, indexes and functions the group lacks.
//!
//! [`super::replay_schema`] hands every local keyspace and table to the leader.
//! It never sent the other object kinds, so a type or index created before Raft
//! took over DDL stayed on the nodes that had applied it: every other member
//! refused reads of the table ("unknown CQL type") for good, across restarts
//! and upgrades (CL-107).
//!
//! Correct when, once [`replicate_missing_objects`] returns, the group's applied
//! state holds every such object the local registry held, except those some
//! member recorded a DROP of.
//!
//! Four rules:
//!
//! * Only objects ABSENT from the applied state are proposed. Applying
//!   `CreateIndex` for an index a member already has rebuilds it from every
//!   SSTable, so a blind re-send would do that on every restart.
//! * A dropped object is never proposed. A node that missed the DROP still holds
//!   the object, so EVERY member is asked first whether it recorded one
//!   ([`crate::raft::drop_record`]). A member that cannot answer (down, or an
//!   older build) holds the proposal back; it is never read as "no". In a
//!   rolling upgrade the repair therefore happens once the last node is upgraded.
//! * An object waits until its keyspace (and an index's table) is in the applied
//!   state. Applying a `CreateType` whose keyspace is missing latches the group.
//! * Success is read from the applied state, not from the acknowledgements.
//!
//! Aggregates are only named in the log. No build stores them in
//! `system_schema`, so a DROP of one leaves nothing to check.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use ferrosa_schema::{Schema, SchemaSnapshot};
use ferrosa_storage::engine::StorageEngine;

use super::replay_schema::{replay_round, LabeledDdl, ReplayTarget};
use crate::pair::ddl::DdlOperation;
use crate::raft::drop_record::{
    local_answers, DropRecordRequest, DropRecordResponse, DroppableObject, MAX_OBJECTS,
};
use crate::raft::replicated_schema::ReplicatedSchema;

const FIRST_DELAY: Duration = Duration::from_millis(500);
/// A member may be down, or on an older build, for hours. Retry at this pace
/// until it answers; the loop ends when Raft shuts down.
const MAX_DELAY: Duration = Duration::from_secs(30);

/// How long one round waits for the local log tail to apply.
const APPLY_WAIT: Duration = Duration::from_secs(10);

/// How long one member may take to answer, its own apply wait included.
const ANSWER_WAIT: Duration = Duration::from_secs(10);

/// Members that hold the same unreplicated object take turns, so the first
/// proposal is usually applied before the next member compares.
const TURN: Duration = Duration::from_secs(2);

/// One object to propose, and the identity to ask the members about.
#[derive(Clone, Debug)]
pub struct Candidate {
    pub ddl: LabeledDdl,
    pub object: DroppableObject,
}

/// What one round should do.
#[derive(Debug, Default)]
pub struct ObjectPlan {
    /// Absent from the group; propose once no member recorded a DROP.
    pub send: Vec<Candidate>,
    /// Absent, but not proposable yet: a parent is missing, or the proposal was
    /// acknowledged and has not applied here.
    pub waiting: Vec<String>,
    /// Aggregates the group lacks. Never proposed: see the module doc.
    pub unprovable: Vec<String>,
}

impl ObjectPlan {
    fn is_converged(&self) -> bool {
        self.send.is_empty() && self.waiting.is_empty()
    }

    fn push(&mut self, candidate: Candidate, ready: bool, settled: &Settled) {
        let label = &candidate.ddl.label;
        if settled.refused.contains(label) || settled.dropped.contains(label) {
            return;
        }
        if ready && !settled.acknowledged.contains(label) {
            self.send.push(candidate);
        } else {
            self.waiting.push(candidate.ddl.label);
        }
    }
}

/// Objects an earlier round already dealt with, by label.
#[derive(Debug, Default)]
pub struct Settled {
    /// Accepted by the leader; waiting to be applied here.
    pub acknowledged: BTreeSet<String>,
    /// Failed in a way no retry can fix.
    pub refused: BTreeSet<String>,
    /// Some member recorded a DROP: left alone.
    pub dropped: BTreeSet<String>,
}

/// Compare the objects `at_start` held with what the group has applied.
///
/// An object counts only while `now` still holds it: one dropped since the
/// replay began must not be brought back, and one created since went through
/// Raft already.
pub fn plan_round(
    at_start: &SchemaSnapshot,
    now: &SchemaSnapshot,
    group: &ReplicatedSchema,
    settled: &Settled,
) -> ObjectPlan {
    let mut plan = ObjectPlan::default();
    let user = |ks: &str| !ferrosa_schema::is_system_keyspace(ks);

    for (key, udt) in &at_start.types {
        if user(&key.0) && now.types.contains_key(key) && !group.types.contains(key) {
            let candidate = Candidate {
                ddl: LabeledDdl {
                    label: format!("type {}.{}", key.0, key.1),
                    op: DdlOperation::CreateType(udt.clone()),
                },
                object: DroppableObject::Type {
                    keyspace: key.0.clone(),
                    name: key.1.clone(),
                },
            };
            plan.push(candidate, group.keyspaces.contains(&key.0), settled);
        }
    }
    for (key, index) in &at_start.indexes {
        if user(&key.0) && now.indexes.contains_key(key) && !group.indexes.contains(key) {
            let candidate = Candidate {
                ddl: LabeledDdl {
                    label: format!("index {}.{}.{}", key.0, key.1, key.2),
                    op: DdlOperation::CreateIndex(index.clone()),
                },
                object: DroppableObject::Index {
                    keyspace: key.0.clone(),
                    table: key.1.clone(),
                    name: key.2.clone(),
                },
            };
            let table = (key.0.clone(), key.1.clone());
            plan.push(candidate, group.tables.contains(&table), settled);
        }
    }
    for (key, function) in &at_start.functions {
        if user(&key.0) && now.functions.contains_key(key) && !group.functions.contains(key) {
            let candidate = Candidate {
                ddl: LabeledDdl {
                    label: format!("function {}.{}({:?})", key.0, key.1, key.2),
                    op: DdlOperation::CreateFunction(function.clone()),
                },
                object: DroppableObject::Function {
                    keyspace: key.0.clone(),
                    name: key.1.clone(),
                    arg_types: key.2.clone(),
                },
            };
            plan.push(candidate, group.keyspaces.contains(&key.0), settled);
        }
    }
    for key in at_start.aggregates.keys() {
        if user(&key.0) && now.aggregates.contains_key(key) && !group.aggregates.contains(key) {
            plan.unprovable
                .push(format!("aggregate {}.{}({:?})", key.0, key.1, key.2));
        }
    }
    plan
}

/// What a round left undone.
enum RoundOutcome {
    Converged,
    Outstanding(String),
    /// Raft is shutting down: another instance, or a restart, takes over.
    RaftStopped,
}

/// Propose every local type, index and function the group lacks and nobody
/// dropped. Returns when the applied state holds them all, or Raft stops.
pub async fn replicate_missing_objects(
    target: &ReplayTarget<'_>,
    engine: &Arc<StorageEngine>,
    schema: &Schema,
    at_start: &SchemaSnapshot,
    group: &ArcSwap<ReplicatedSchema>,
) {
    tokio::time::sleep(TURN * turn_of(target)).await;
    let mut settled = Settled::default();
    let mut delay = FIRST_DELAY;
    let mut reported: Option<String> = None;
    loop {
        match run_round(target, engine, schema, at_start, group, &mut settled).await {
            RoundOutcome::Converged => break,
            RoundOutcome::RaftStopped => {
                tracing::info!("schema object replay: Raft stopped; ending");
                return;
            }
            // One line per distinct reason, not one per retry.
            RoundOutcome::Outstanding(reason) => {
                if reported.as_ref() != Some(&reason) {
                    tracing::warn!(%reason, "schema object replay: not finished; still retrying");
                    reported = Some(reason);
                }
            }
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_DELAY);
    }
    let unprovable = plan_round(at_start, &schema.snapshot(), &group.load(), &settled).unprovable;
    report_converged(&settled, &unprovable);
}

/// This node's position among the members, so holders propose one at a time.
fn turn_of(target: &ReplayTarget<'_>) -> u32 {
    let members = target.node_map.read().unwrap_or_else(|e| e.into_inner());
    let earlier = members
        .keys()
        .filter(|id| **id < target.local_node_id)
        .count();
    u32::try_from(earlier).unwrap_or(u32::MAX).min(16)
}

/// One compare, ask and propose pass.
async fn run_round(
    target: &ReplayTarget<'_>,
    engine: &Arc<StorageEngine>,
    schema: &Schema,
    at_start: &SchemaSnapshot,
    group: &ArcSwap<ReplicatedSchema>,
    settled: &mut Settled,
) -> RoundOutcome {
    // The applied state lags the log right after a restart. Comparing before it
    // catches up would re-propose objects the group already has.
    let tail = target.raft.metrics().borrow().last_log_index;
    match target
        .raft
        .wait(Some(APPLY_WAIT))
        .applied_index_at_least(tail, "schema object replay")
        .await
    {
        Ok(_) => {}
        Err(openraft::metrics::WaitError::ShuttingDown) => return RoundOutcome::RaftStopped,
        Err(openraft::metrics::WaitError::Timeout(..)) => {
            return RoundOutcome::Outstanding("the local log has not applied".into())
        }
    }

    let plan = plan_round(at_start, &schema.snapshot(), &group.load(), settled);
    if plan.is_converged() {
        return RoundOutcome::Converged;
    }
    if plan.send.is_empty() {
        return RoundOutcome::Outstanding(format!("waiting to apply {}", plan.waiting.join(", ")));
    }
    let clear = match without_dropped(target, engine, plan.send, settled).await {
        Ok(clear) => clear,
        Err(reason) => return RoundOutcome::Outstanding(reason),
    };
    if clear.is_empty() {
        return RoundOutcome::Outstanding("re-checking after leaving dropped objects alone".into());
    }
    propose(target, clear, settled).await
}

async fn propose(
    target: &ReplayTarget<'_>,
    clear: Vec<LabeledDdl>,
    settled: &mut Settled,
) -> RoundOutcome {
    let labels: Vec<String> = clear.iter().map(|ddl| ddl.label.clone()).collect();
    tracing::warn!(
        objects = ?labels,
        "schema object replay: this node holds objects the cluster lacks, and no member \
         dropped them; replicating them"
    );
    let failures = replay_round(target, clear).await;
    let mut failed = BTreeSet::new();
    for (ddl, e) in failures.permanent {
        tracing::error!(object = %ddl.label, error = %e,
            "schema object replay: the cluster cannot accept this object; not retrying it");
        failed.insert(ddl.label.clone());
        settled.refused.insert(ddl.label);
    }
    let first_error = failures.retryable.first().map(|(_, e)| e.to_string());
    failed.extend(failures.retryable.into_iter().map(|(ddl, _)| ddl.label));
    for label in labels {
        if !failed.contains(&label) {
            settled.acknowledged.insert(label);
        }
    }
    RoundOutcome::Outstanding(match first_error {
        Some(e) => format!("the leader did not take every object: {e}"),
        None => "proposed; waiting to apply".into(),
    })
}

/// Ask every member about the candidates. `Ok` holds those nobody dropped; the
/// dropped ones move to `settled`. `Err` names a member that could not say.
async fn without_dropped(
    target: &ReplayTarget<'_>,
    engine: &Arc<StorageEngine>,
    candidates: Vec<Candidate>,
    settled: &mut Settled,
) -> Result<Vec<LabeledDdl>, String> {
    let members: BTreeSet<u64> = target
        .raft
        .metrics()
        .borrow()
        .membership_config
        .nodes()
        .map(|(id, _)| *id)
        .collect();
    if members.is_empty() {
        return Err("the cluster membership is not known yet".into());
    }
    let mut clear = Vec::new();
    for batch in candidates.chunks(MAX_OBJECTS) {
        let objects: Vec<DroppableObject> = batch.iter().map(|c| c.object.clone()).collect();
        let mut dropped = vec![false; batch.len()];
        for member in &members {
            let answers = ask(target, engine, *member, &objects).await?;
            for (seen, answer) in dropped.iter_mut().zip(answers) {
                *seen |= answer;
            }
        }
        for (candidate, dropped) in batch.iter().zip(dropped) {
            if !dropped {
                clear.push(candidate.ddl.clone());
                continue;
            }
            let object = &candidate.ddl.label;
            tracing::error!(%object,
                "schema object replay: this node still holds an object the cluster dropped (or \
                 whose keyspace or table it dropped); not bringing it back. Re-create it if the \
                 cluster should have it");
            settled.dropped.insert(object.clone());
        }
    }
    Ok(clear)
}

/// One member's answers, in the order of `objects`.
async fn ask(
    target: &ReplayTarget<'_>,
    engine: &Arc<StorageEngine>,
    member: u64,
    objects: &[DroppableObject],
) -> Result<Vec<bool>, String> {
    if member == target.local_node_id {
        return local_answers(target.raft, engine, objects.to_vec()).await;
    }
    let host_id = target
        .node_map
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&member)
        .copied()
        .ok_or_else(|| format!("member {member} has no known host id"))?;
    let able = target
        .peer_manager
        .peer_capabilities(host_id)
        .await
        .is_some_and(|caps| caps & ferrosa_net::handshake::CAP_SCHEMA_DROP_RECORD != 0);
    if !able {
        return Err(format!(
            "member {host_id} is down or runs an older build, so it cannot say what it dropped"
        ));
    }
    let request = DropRecordRequest {
        objects: objects.to_vec(),
    }
    .encode()?;
    let reply = target
        .peer_manager
        .send_with_timeout(
            host_id,
            request,
            ferrosa_net::codec::Lane::Data,
            ANSWER_WAIT,
        )
        .await
        .map_err(|e| format!("member {host_id} did not answer: {e}"))?;
    DropRecordResponse::decode(reply, objects.len()).map_err(|e| format!("member {host_id}: {e}"))
}

fn report_converged(settled: &Settled, unprovable: &[String]) {
    if !unprovable.is_empty() {
        tracing::error!(aggregates = ?unprovable,
            "schema object replay: the cluster lacks these aggregates and nothing records whether \
             they were dropped; not replicating them. Re-create them if the cluster should have \
             them");
    }
    tracing::info!(
        replicated = settled.acknowledged.len(),
        left_dropped = settled.dropped.len(),
        refused = settled.refused.len(),
        "schema object replay: finished"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_schema::metadata::user_type::UserTypeMetadata;

    fn local() -> SchemaSnapshot {
        let mut snap = SchemaSnapshot::new();
        snap.types.insert(
            ("ks".into(), "addr".into()),
            UserTypeMetadata {
                keyspace: "ks".into(),
                name: "addr".into(),
                fields: vec![("zip".into(), ferrosa_common::CqlType::Int)],
            },
        );
        snap.indexes.insert(
            ("ks".into(), "t".into(), "t_v".into()),
            crate::pair::ddl::secondary_index("ks", "t", "t_v", &["v".to_string()]),
        );
        snap
    }

    fn group_with_parents() -> ReplicatedSchema {
        ReplicatedSchema {
            keyspaces: BTreeSet::from(["ks".to_string()]),
            tables: BTreeSet::from([("ks".to_string(), "t".to_string())]),
            ..Default::default()
        }
    }

    fn labels(plan: &ObjectPlan) -> Vec<&str> {
        plan.send.iter().map(|c| c.ddl.label.as_str()).collect()
    }

    /// CL-107: the replay used to send keyspaces and tables only.
    #[test]
    fn a_type_and_an_index_the_group_lacks_are_sent() {
        let snap = local();
        let plan = plan_round(&snap, &snap, &group_with_parents(), &Settled::default());
        assert_eq!(labels(&plan), ["type ks.addr", "index ks.t.t_v"]);
        assert!(plan.waiting.is_empty());
    }

    /// Applying `CreateIndex` again rebuilds the index from every SSTable.
    #[test]
    fn an_object_the_group_holds_is_never_sent_again() {
        let snap = local();
        let mut group = group_with_parents();
        group.types.insert(("ks".into(), "addr".into()));
        group
            .indexes
            .insert(("ks".into(), "t".into(), "t_v".into()));
        assert!(plan_round(&snap, &snap, &group, &Settled::default()).is_converged());
    }

    /// Applying a `CreateType` whose keyspace is missing latches the group.
    #[test]
    fn objects_wait_for_their_keyspace_and_table() {
        let snap = local();
        let plan = plan_round(
            &snap,
            &snap,
            &ReplicatedSchema::default(),
            &Settled::default(),
        );
        assert!(plan.send.is_empty(), "sent early: {:?}", labels(&plan));
        assert_eq!(plan.waiting.len(), 2);

        let mut group = group_with_parents();
        group.tables.clear();
        let plan = plan_round(&snap, &snap, &group, &Settled::default());
        assert_eq!(labels(&plan), ["type ks.addr"]);
        assert_eq!(plan.waiting, ["index ks.t.t_v"]);
    }

    #[test]
    fn an_object_dropped_since_the_replay_began_is_not_brought_back() {
        let now = SchemaSnapshot::new();
        let plan = plan_round(&local(), &now, &group_with_parents(), &Settled::default());
        assert!(plan.is_converged());
    }

    /// An acknowledgement is not success: the object stays outstanding until the
    /// applied state holds it, and is not proposed twice meanwhile.
    #[test]
    fn an_acknowledged_object_is_awaited_and_not_resent() {
        let snap = local();
        let settled = Settled {
            acknowledged: BTreeSet::from(["type ks.addr".to_string()]),
            refused: BTreeSet::from(["index ks.t.t_v".to_string()]),
            ..Default::default()
        };
        let plan = plan_round(&snap, &snap, &group_with_parents(), &settled);
        assert!(plan.send.is_empty());
        assert_eq!(plan.waiting, ["type ks.addr"]);
    }

    /// Some member recorded a DROP: the object is neither sent nor waited for.
    #[test]
    fn a_dropped_object_is_left_alone() {
        let snap = local();
        let settled = Settled {
            dropped: BTreeSet::from(["type ks.addr".to_string(), "index ks.t.t_v".to_string()]),
            ..Default::default()
        };
        assert!(plan_round(&snap, &snap, &group_with_parents(), &settled).is_converged());
    }
}
