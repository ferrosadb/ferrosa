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

//! A durable pre-effect guard shared by the live machine and snapshot builders.
use super::recovery_journal::{RecoveryJournal, RecoveryPhase, RecoveryRecord};
use std::{
    io,
    path::{Path, PathBuf},
    sync::Mutex,
};

pub(crate) struct RecoverySession {
    path: PathBuf,
    group: String,
    state: Mutex<SessionState>,
}

#[derive(Default)]
struct SessionState {
    journal: Option<RecoveryJournal>,
    record: Option<RecoveryRecord>,
    reopened_unclean: bool,
    highest_started: u64,
}

pub(crate) struct PreparedRaftRepair {
    pub(crate) retirement_scope: uuid::Uuid,
    pub(crate) required_snapshot_index: u64,
    pub(crate) committed_target: Option<super::recovery_journal::RecoveryLogPosition>,
}

pub(crate) struct ActiveRaftRepair {
    pub(crate) preparation: PreparedRaftRepair,
    pub(crate) epoch: u64,
    session: std::sync::Arc<RecoverySession>,
    _retired: std::sync::Arc<super::physical_apply::RetiredRaftGroup>,
    /// Held for the whole completion (install, purge, journal, release) so
    /// two callers never open the group's log store and journal at once.
    install: tokio::sync::Mutex<()>,
}
impl ActiveRaftRepair {
    /// The lowest snapshot index this repair can install: at or above both
    /// the journal's floor and the committed target, so no entry this node
    /// may have half-applied is ever replayed.
    pub(crate) fn minimum_index(&self) -> u64 {
        let target = self
            .preparation
            .committed_target
            .as_ref()
            .map_or(0, |target| target.index);
        self.preparation.required_snapshot_index.max(target)
    }

    /// Whether a peer cut ending at `cut` covers this repair. At the target
    /// index the leader must match too, or the peer holds another entry.
    pub(crate) fn covers(&self, cut: openraft::LogId<u64>) -> Result<(), String> {
        let minimum = self.minimum_index();
        if cut.index < minimum {
            return Err(format!("cut {cut} is below the repair minimum {minimum}"));
        }
        if let Some(target) = &self.preparation.committed_target {
            let same = cut.leader_id.term == target.term && cut.leader_id.node_id == target.node_id;
            if cut.index == target.index && !same {
                return Err(format!(
                    "cut {cut} holds another entry than committed target {}-{}-{}",
                    target.term, target.node_id, target.index
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn session(&self) -> std::sync::Arc<RecoverySession> {
        std::sync::Arc::clone(&self.session)
    }

    /// Exclusive right to complete this repair, or `None` while another
    /// completion runs.
    pub(crate) fn try_begin_install(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        self.install.try_lock().ok()
    }

    pub(crate) fn new(
        preparation: PreparedRaftRepair,
        epoch: u64,
        session: std::sync::Arc<RecoverySession>,
        retired: std::sync::Arc<super::physical_apply::RetiredRaftGroup>,
    ) -> Self {
        Self {
            preparation,
            epoch,
            session,
            _retired: retired,
            install: tokio::sync::Mutex::new(()),
        }
    }
    pub(crate) fn record(&self) -> io::Result<Option<RecoveryRecord>> {
        self.session.record()
    }
}
pub(crate) enum RepairPreparationState {
    Pending,
    Prepared(std::sync::Arc<ActiveRaftRepair>),
    Failed(String),
}

impl RecoverySession {
    pub(crate) fn for_snapshot(path: &Path) -> Self {
        let group_dir = path.parent().unwrap_or_else(|| Path::new("."));
        let group = group_dir
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        Self {
            // Outside the directory that Raft reset rotates.
            path: {
                let mut path = group_dir.as_os_str().to_os_string();
                path.push(".recovery.json");
                PathBuf::from(path)
            },
            group,
            state: Mutex::new(SessionState::default()),
        }
    }

    fn initialize(&self, state: &mut SessionState) -> io::Result<()> {
        if state.journal.is_none() {
            if let Some(parent) = self.path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let (journal, record) = RecoveryJournal::open(self.path.clone(), self.group.clone())?;
            state.reopened_unclean = record.as_ref().is_some_and(|r| !r.phase.is_clean());
            state.highest_started = record.as_ref().map_or(0, |r| r.synced);
            state.record = record;
            state.journal = Some(journal);
        }
        Ok(())
    }

    pub(crate) fn startup_reason(&self) -> io::Result<Option<String>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("recovery session poisoned"))?;
        self.initialize(&mut state)?;
        Ok(state.reopened_unclean.then(|| {
            state.record.as_ref().map_or_else(
                || "unfinished Raft session".into(),
                |r| format!("{} (failed index {:?})", r.reason, r.failed_at),
            )
        }))
    }

    /// Quarantine this group because its persisted startup snapshot cannot be
    /// ordered against the table incarnations the engine holds and the
    /// committed log does not create them (t_264c39f1). Nothing was
    /// half-applied, so there is no failed index; the journal records the
    /// reason before startup returns, so a restart resumes the same
    /// quarantine and the repair prepares from it like any other.
    pub(crate) fn quarantine_unordered_startup(&self, reason: &str) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("recovery session poisoned"))?;
        self.initialize(&mut state)?;
        if state.reopened_unclean {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "this Raft session is already quarantined",
            ));
        }
        let record = state
            .journal
            .as_ref()
            .ok_or_else(|| io::Error::other("missing recovery journal"))?
            .quarantine(reason)?;
        state.record = Some(record);
        state.reopened_unclean = true;
        Ok(())
    }

    pub(crate) fn before_apply(&self, index: u64, previous: u64) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("recovery session poisoned"))?;
        self.initialize(&mut state)?;
        if state.reopened_unclean {
            return Err(io::Error::other(
                "Raft group requires verified online repair",
            ));
        }
        let journal = state
            .journal
            .as_ref()
            .ok_or_else(|| io::Error::other("missing recovery journal"))?;
        let record = match state.record.as_ref() {
            None => journal.arm_session(previous, 0)?,
            Some(record) if record.phase.is_clean() => {
                let mut record = record.clone();
                record.phase = RecoveryPhase::SessionArmed;
                record.reason = "unclean Raft apply session".into();
                journal.persist(&record)?;
                record
            }
            Some(record) => record.clone(),
        };
        state.record = Some(record);
        state.highest_started = state.highest_started.max(index);
        Ok(())
    }

    pub(crate) fn execute<T, E>(
        &self,
        index: u64,
        previous: u64,
        on_failure: impl FnOnce(&str),
        transition: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<io::Error> + std::fmt::Display,
    {
        if let Err(error) = self.before_apply(index, previous) {
            on_failure(&error.to_string());
            return Err(error.into());
        }
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(transition)) {
            Ok(Ok(value)) => {
                if let Err(error) = self.settled(index) {
                    // The effects are complete but the guard stays armed, so the
                    // next restart quarantines. That is fail-closed, and loud.
                    let reason = format!("cannot settle apply group through {index}: {error}");
                    tracing::error!(%reason, "Raft recovery guard left armed");
                    on_failure(&reason);
                    return Err(error.into());
                }
                Ok(value)
            }
            Ok(Err(error)) => {
                let reason = error.to_string();
                on_failure(&reason);
                if let Err(journal_error) = self.failed(index, &reason) {
                    tracing::error!(%journal_error, "pre-effect guard retained after failure-reason update failed");
                }
                Err(error)
            }
            Err(payload) => {
                let reason = format!("owned physical apply group through {index} panicked");
                on_failure(&reason);
                if let Err(journal_error) = self.failed(index, &reason) {
                    tracing::error!(%journal_error, "pre-effect guard retained after panic-reason update failed");
                }
                std::panic::resume_unwind(payload)
            }
        }
    }

    /// Disarm the guard once the group through `index` completed every effect.
    ///
    /// Only the group that armed it may settle it, and a quarantined session
    /// never settles: its repair, not a later success, clears it.
    fn settled(&self, index: u64) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("recovery session poisoned"))?;
        self.initialize(&mut state)?;
        if state.reopened_unclean {
            return Err(io::Error::other("a quarantined Raft session cannot settle"));
        }
        let mut record = state
            .record
            .clone()
            .ok_or_else(|| io::Error::other("settle before journal armed"))?;
        if record.phase != RecoveryPhase::SessionArmed || state.highest_started != index {
            return Err(io::Error::other(format!(
                "settle of group {index} does not match the armed group {} ({:?})",
                state.highest_started, record.phase
            )));
        }
        record.phase = RecoveryPhase::Settled;
        record.reason = "every armed apply group completed".into();
        state
            .journal
            .as_ref()
            .ok_or_else(|| io::Error::other("missing recovery journal"))?
            .persist(&record)?;
        state.record = Some(record);
        Ok(())
    }

    pub(crate) fn prepare_from_retired(
        &self,
        retired: &super::physical_apply::RetiredRaftGroup,
    ) -> io::Result<PreparedRaftRepair> {
        if retired.group() != super::RaftGroupId::for_dc(&self.group) || retired.owners().is_empty()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "retirement scope does not match this Raft group",
            ));
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("recovery session poisoned"))?;
        self.initialize(&mut state)?;
        if !state.reopened_unclean {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "healthy session cannot prepare quarantine repair",
            ));
        }
        let mut record = state
            .record
            .clone()
            .ok_or_else(|| io::Error::other("quarantine record is missing"))?;
        let mut committed = record.committed_target.clone();
        for owner in retired.owners() {
            if let Some(purged) = owner.purged {
                record.purge_point = record.purge_point.max(purged.index);
            }
            if let Some(target) = owner.committed {
                let candidate = super::recovery_journal::RecoveryLogPosition {
                    term: target.leader_id.term,
                    node_id: target.leader_id.node_id,
                    index: target.index,
                };
                if let Some(previous) = &committed {
                    if previous.index == candidate.index && previous != &candidate {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "conflicting committed log identity during repair",
                        ));
                    }
                }
                if committed
                    .as_ref()
                    .is_none_or(|old| old.index < candidate.index)
                {
                    committed = Some(candidate);
                }
            }
        }
        record.phase = RecoveryPhase::Repairing;
        record.retirement_scope = Some(retired.scope());
        record.committed_target = committed.clone();
        let required_snapshot_index = record.synced.max(record.purge_point);
        state
            .journal
            .as_ref()
            .ok_or_else(|| io::Error::other("missing recovery journal"))?
            .persist(&record)?;
        state.record = Some(record);
        Ok(PreparedRaftRepair {
            retirement_scope: retired.scope(),
            required_snapshot_index,
            committed_target: committed,
        })
    }

    /// Record that a peer's snapshot through `installed` is now this group's
    /// durable state, ending the quarantine.
    ///
    /// The caller has already applied the snapshot to the schema and engine
    /// and fsynced it as `state-machine.snapshot.bin`. This is the step after
    /// which a restart replays from that file instead of re-entering
    /// quarantine, so it accepts only a cut that covers everything this node
    /// might have half-applied: the prepared retirement scope, the floor
    /// (`synced`, purge point), and the committed target. At the target's own
    /// index the term must match too, or the snapshot holds a different entry.
    pub(crate) fn repair_installed(
        &self,
        scope: uuid::Uuid,
        installed: openraft::LogId<u64>,
        source: u64,
    ) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("recovery session poisoned"))?;
        self.initialize(&mut state)?;
        let refuse = |reason: String| Err(io::Error::new(io::ErrorKind::InvalidInput, reason));
        if !state.reopened_unclean {
            return refuse("a healthy Raft session has no repair to complete".into());
        }
        let mut record = state
            .record
            .clone()
            .ok_or_else(|| io::Error::other("quarantine record is missing"))?;
        if record.phase != RecoveryPhase::Repairing || record.retirement_scope != Some(scope) {
            return refuse(format!(
                "installation for retirement {scope} does not match the prepared repair \
                 ({:?}, scope {:?})",
                record.phase, record.retirement_scope
            ));
        }
        let floor = record.synced.max(record.purge_point);
        if installed.index < floor {
            return refuse(format!(
                "installed snapshot at {} is below the repair floor {floor}",
                installed.index
            ));
        }
        if let Some(target) = &record.committed_target {
            let same_entry = installed.leader_id.term == target.term
                && installed.leader_id.node_id == target.node_id;
            if installed.index < target.index || (installed.index == target.index && !same_entry) {
                return refuse(format!(
                    "installed snapshot at {installed} does not cover committed target \
                     {}-{}-{}",
                    target.term, target.node_id, target.index
                ));
            }
        }
        record.phase = RecoveryPhase::SnapshotSynced;
        record.reason =
            format!("verified repair installed peer {source}'s snapshot through {installed}");
        record.synced = record.synced.max(installed.index);
        record.received = record.received.max(installed.index);
        record.source = Some(source);
        state
            .journal
            .as_ref()
            .ok_or_else(|| io::Error::other("missing recovery journal"))?
            .persist(&record)?;
        state.record = Some(record);
        state.reopened_unclean = false;
        state.highest_started = state.highest_started.max(installed.index);
        Ok(())
    }

    pub(crate) fn record(&self) -> io::Result<Option<RecoveryRecord>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("recovery session poisoned"))?;
        self.initialize(&mut state)?;
        Ok(state.record.clone())
    }

    pub(crate) fn failed(&self, index: u64, reason: &str) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("recovery session poisoned"))?;
        self.initialize(&mut state)?;
        let mut record = state
            .record
            .clone()
            .ok_or_else(|| io::Error::other("failure before journal armed"))?;
        record.phase = RecoveryPhase::Quarantined;
        record.reason = reason.into();
        record.failed_at = Some(index);
        state.reopened_unclean = true;
        state.record = Some(record.clone());
        // Failed reason persistence leaves the pre-existing armed guard intact.
        state
            .journal
            .as_ref()
            .ok_or_else(|| io::Error::other("missing recovery journal"))?
            .persist(&record)
    }

    pub(crate) fn snapshot_synced(&self, index: u64) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("recovery session poisoned"))?;
        self.initialize(&mut state)?;
        if state.reopened_unclean || state.highest_started > index {
            return Ok(());
        }
        let Some(mut record) = state.record.clone() else {
            return Ok(());
        };
        record.phase = RecoveryPhase::SnapshotSynced;
        record.synced = record.synced.max(index);
        state
            .journal
            .as_ref()
            .ok_or_else(|| io::Error::other("missing recovery journal"))?
            .persist(&record)?;
        state.record = Some(record);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::{CommittedLeaderId, LogId};

    fn log_id(term: u64, index: u64) -> LogId<u64> {
        LogId::new(CommittedLeaderId::new(term, 1), index)
    }

    /// A session interrupted mid-apply, reopened, and prepared for repair with
    /// committed target (term 2, index 9) and purge point 4.
    fn prepared_session(
        path: &Path,
    ) -> (
        RecoverySession,
        super::super::physical_apply::RetiredRaftGroup,
    ) {
        let session = RecoverySession::for_snapshot(path);
        session.before_apply(9, 4).unwrap();
        drop(session);
        let reopened = RecoverySession::for_snapshot(path);
        assert!(reopened.startup_reason().unwrap().is_some());
        let retired = super::super::physical_apply::RetiredRaftGroup::for_test(
            super::super::RaftGroupId::for_dc("dc-a"),
            vec![super::super::physical_apply::RetiredRaftOwner {
                applied: Some(log_id(2, 8)),
                committed: Some(log_id(2, 9)),
                purged: Some(log_id(1, 4)),
                failure: None,
                shutdown_error: None,
            }],
        );
        reopened.prepare_from_retired(&retired).unwrap();
        (reopened, retired)
    }

    #[test]
    fn a_verified_installation_covering_the_committed_target_ends_quarantine() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("dc-a/state-machine.snapshot.bin");
        let (session, retired) = prepared_session(&path);
        session
            .repair_installed(retired.scope(), log_id(3, 12), 7)
            .expect("a peer cut above the committed target is a verified repair");
        assert_eq!(session.startup_reason().unwrap(), None);
        drop(session);

        let restarted = RecoverySession::for_snapshot(&path);
        assert_eq!(
            restarted.startup_reason().unwrap(),
            None,
            "the installed repair must survive a restart as a clean session"
        );
        let record = restarted.record().unwrap().unwrap();
        assert_eq!(record.phase, RecoveryPhase::SnapshotSynced);
        assert_eq!(record.synced, 12);
        assert_eq!(record.source, Some(7));
        assert_eq!(record.received, 12);
    }

    #[test]
    fn an_installation_that_does_not_cover_the_committed_target_stays_quarantined() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("dc-a/state-machine.snapshot.bin");
        let (session, retired) = prepared_session(&path);
        assert!(session
            .repair_installed(retired.scope(), log_id(2, 8), 7)
            .is_err());
        assert!(
            session
                .repair_installed(retired.scope(), log_id(3, 9), 7)
                .is_err(),
            "the committed index under another term is a different entry"
        );
        assert!(
            session
                .repair_installed(uuid::Uuid::new_v4(), log_id(3, 12), 7)
                .is_err(),
            "another retirement's installation cannot clear this one"
        );
        drop(session);
        let restarted = RecoverySession::for_snapshot(&path);
        assert!(restarted.startup_reason().unwrap().is_some());
        assert_eq!(
            restarted.record().unwrap().unwrap().phase,
            RecoveryPhase::Repairing
        );
    }

    #[test]
    fn a_healthy_session_cannot_record_a_repair() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("dc-a/state-machine.snapshot.bin");
        let session = RecoverySession::for_snapshot(&path);
        assert_eq!(session.startup_reason().unwrap(), None);
        assert!(session
            .repair_installed(uuid::Uuid::new_v4(), log_id(1, 3), 7)
            .is_err());
    }

    #[test]
    fn runtime_review_dotted_group_names_have_independent_sessions() {
        let directory = tempfile::tempdir().unwrap();
        let first = RecoverySession::for_snapshot(
            &directory.path().join("dc.alpha/state-machine.snapshot.bin"),
        );
        let second = RecoverySession::for_snapshot(
            &directory.path().join("dc.beta/state-machine.snapshot.bin"),
        );
        first.before_apply(1, 0).unwrap();
        second
            .before_apply(1, 0)
            .expect("different full group names must not share a lock or journal");
    }
    #[test]
    fn a_completed_group_settles_and_an_interrupted_one_does_not() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("dc-a/state-machine.snapshot.bin");
        let session = RecoverySession::for_snapshot(&path);
        session
            .execute::<(), io::Error>(3, 2, |_| {}, || Ok(()))
            .unwrap();
        drop(session);
        let reopened = RecoverySession::for_snapshot(&path);
        assert_eq!(
            reopened.startup_reason().unwrap(),
            None,
            "a group whose effects all completed must not quarantine a restart"
        );

        // Arm the next group without completing it: the crash window.
        reopened.before_apply(4, 3).unwrap();
        drop(reopened);
        let crashed = RecoverySession::for_snapshot(&path);
        assert!(
            crashed.startup_reason().unwrap().is_some(),
            "a group interrupted mid-effect must still quarantine"
        );
    }

    /// t_264c39f1: an unordered startup snapshot quarantines a clean session
    /// durably, so a restart resumes the quarantine and its repair prepares
    /// like any other. An already-unclean session is not overwritten: its own
    /// recovery (and failed index) must be resumed.
    #[test]
    fn an_unordered_startup_quarantines_a_clean_session_durably() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("dc-a/state-machine.snapshot.bin");
        let session = RecoverySession::for_snapshot(&path);
        session
            .execute::<(), io::Error>(3, 2, |_| {}, || Ok(()))
            .unwrap();
        assert_eq!(session.startup_reason().unwrap(), None);
        session
            .quarantine_unordered_startup("the committed log never creates ks.t")
            .unwrap();
        assert!(
            session.before_apply(4, 3).is_err(),
            "no apply while quarantined"
        );
        assert!(session
            .quarantine_unordered_startup("again")
            .is_err_and(|e| e.kind() == io::ErrorKind::AlreadyExists));
        drop(session);

        let reopened = RecoverySession::for_snapshot(&path);
        let reason = reopened.startup_reason().unwrap().expect("quarantined");
        assert!(reason.contains("never creates ks.t"), "{reason}");
        let record = reopened.record().unwrap().unwrap();
        assert_eq!(record.phase, RecoveryPhase::Quarantined);
        assert_eq!(record.failed_at, None);

        // A session interrupted mid-apply keeps its own record.
        let interrupted_path = directory.path().join("dc-b/state-machine.snapshot.bin");
        let interrupted = RecoverySession::for_snapshot(&interrupted_path);
        interrupted.before_apply(9, 4).unwrap();
        drop(interrupted);
        let reopened = RecoverySession::for_snapshot(&interrupted_path);
        assert!(reopened.quarantine_unordered_startup("unordered").is_err());
        assert_eq!(
            reopened.record().unwrap().unwrap().phase,
            RecoveryPhase::SessionArmed
        );
    }

    #[test]
    fn runtime_review_panicked_worker_persists_fault_without_waiter() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("dc-a/state-machine.snapshot.bin");
        let session = RecoverySession::for_snapshot(&path);
        let closed = std::sync::atomic::AtomicBool::new(false);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            session.execute::<(), io::Error>(
                7,
                2,
                |_| closed.store(true, std::sync::atomic::Ordering::SeqCst),
                || panic!("injected physical worker panic"),
            )
        }));
        assert!(outcome.is_err(), "preserve the original worker panic");
        assert!(
            closed.load(std::sync::atomic::Ordering::SeqCst),
            "the owning job must close admission without depending on its waiter"
        );
        drop(session);
        let reopened = RecoverySession::for_snapshot(&path);
        let reason = reopened
            .startup_reason()
            .unwrap()
            .expect("panic survives cold restart");
        assert!(
            reason.contains("Some(7)"),
            "durable fault identifies the submitted group: {reason}"
        );
    }
}
