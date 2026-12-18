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

//! Module: A search of an index the schema lists and this engine lacks starts
//! a build of that index.
//!
//! The planner picks an index from the CQL schema, and the engine answers from
//! its own registrations. When the two disagree a full-text or vector search
//! must not answer "no rows" (t_2c7c851e), and an error alone would repeat
//! until the next restart. So the search is refused with a retryable error and
//! the index is built in the background, through the same
//! [`StorageEngine::register_index_in_engine`] that CREATE INDEX and the
//! restart reload use. Its sidecar jobs go to the index scheduler, so
//! `FERROSA_INDEX_BACKEND` applies.
//!
//! Correctness: at most one build of an index runs however many searches want
//! it; a search is refused from the moment a build is claimed until it ends; an
//! index the schema does not list is never built; a build that fails is
//! reported in the search's error and retried no sooner than its backoff.
//! Last revised: 2026-12-15
//! Last changed: Added.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use ferrosa_common::{Error, ErrorKind, Result};
use ferrosa_schema::metadata::index::IndexMetadata;
use ferrosa_schema::Schema;

use super::{IndexToRegister, StorageEngine};
use crate::TableId;

/// Wait after the first failed build; doubles per consecutive failure.
const FIRST_RETRY: Duration = Duration::from_secs(5);
/// The longest wait between attempts at an index that keeps failing.
const MAX_RETRY: Duration = Duration::from_secs(300);

type IndexKey = (TableId, String);

/// Builds started by searches, by index. An index with no entry is either
/// registered or has never been searched for while missing.
#[derive(Default)]
pub(super) struct MissingIndexBuilds {
    /// What to build from, and the engine a background thread builds in. Unset
    /// until [`StorageEngine::build_missing_indexes_from`].
    source: OnceLock<BuildSource>,
    states: ArcSwap<HashMap<IndexKey, BuildState>>,
    /// Held by a test to keep a build from finishing.
    #[cfg(test)]
    pub(super) gate: parking_lot::Mutex<()>,
    #[cfg(test)]
    pub(super) started: std::sync::atomic::AtomicUsize,
}

struct BuildSource {
    engine: Weak<StorageEngine>,
    schema: Arc<Schema>,
}

#[derive(Clone, Debug)]
enum BuildState {
    Building,
    Failed {
        reason: Arc<str>,
        failures: u32,
        retry_at: Instant,
    },
}

/// What a search that wants a missing index may do.
enum Claim {
    /// This search owns the build; `failures` earlier ones in a row failed.
    Won {
        failures: u32,
    },
    Running,
    BackingOff {
        reason: Arc<str>,
        retry_in: Duration,
    },
}

fn retry_delay(failures: u32) -> Duration {
    FIRST_RETRY
        .saturating_mul(
            1u32.checked_shl(failures.saturating_sub(1))
                .unwrap_or(u32::MAX),
        )
        .min(MAX_RETRY)
}

impl MissingIndexBuilds {
    fn is_building(&self, table_id: &TableId, index_name: &str) -> bool {
        let states = self.states.load();
        // Nothing has been missing in the ordinary case: no key to allocate.
        !states.is_empty()
            && matches!(
                states.get(&(table_id.clone(), index_name.to_string())),
                Some(BuildState::Building)
            )
    }

    /// Single flight: exactly one caller wins until the build is settled.
    fn claim(&self, key: &IndexKey, now: Instant) -> Claim {
        // A failed swap means another claim or settle landed, so this ends.
        loop {
            let current = self.states.load_full();
            let failures = match current.get(key) {
                Some(BuildState::Building) => return Claim::Running,
                Some(BuildState::Failed {
                    reason, retry_at, ..
                }) if now < *retry_at => {
                    return Claim::BackingOff {
                        reason: Arc::clone(reason),
                        retry_in: *retry_at - now,
                    }
                }
                Some(BuildState::Failed { failures, .. }) => *failures,
                None => 0,
            };
            let mut next = HashMap::clone(&current);
            next.insert(key.clone(), BuildState::Building);
            let previous = self.states.compare_and_swap(&current, Arc::new(next));
            if Arc::ptr_eq(&previous, &current) {
                return Claim::Won { failures };
            }
        }
    }

    /// End a build: `None` when the index is registered or no longer wanted.
    fn settle(&self, key: &IndexKey, outcome: Option<BuildState>) {
        self.states.rcu(|current| {
            let mut next = HashMap::clone(current);
            match &outcome {
                Some(state) => next.insert(key.clone(), state.clone()),
                None => next.remove(key),
            };
            next
        });
    }
}

/// Settles a claimed build however its thread ends. A build that panicked
/// must not leave the index refusing every search as "being built" for good.
struct ClaimedBuild<'a> {
    builds: &'a MissingIndexBuilds,
    key: IndexKey,
    failures: u32,
    settled: bool,
}

impl ClaimedBuild<'_> {
    fn succeed(mut self) {
        self.settled = true;
        self.builds.settle(&self.key, None);
    }

    fn fail(mut self, reason: &str) {
        self.settled = true;
        self.record_failure(reason);
    }

    fn record_failure(&self, reason: &str) {
        let failures = self.failures.saturating_add(1);
        let retry_in = retry_delay(failures);
        tracing::error!(table = %self.key.0, index = %self.key.1, failures, ?retry_in, reason,
            "the build a search started for a missing index FAILED; searches of it are refused");
        self.builds.settle(
            &self.key,
            Some(BuildState::Failed {
                reason: reason.into(),
                failures,
                retry_at: Instant::now() + retry_in,
            }),
        );
    }
}

impl Drop for ClaimedBuild<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.record_failure("the build thread panicked");
        }
    }
}

fn building_error(table_id: &TableId, index_name: &str) -> Error {
    // Overloaded is the retryable class, as for a vector index whose
    // generations are being rebuilt.
    ErrorKind::Overloaded {
        reason: format!(
            "index '{index_name}' was missing on this node and is being built; a search \
             now could miss rows, retry shortly"
        ),
        table: table_id.to_string(),
    }
    .into()
}

impl StorageEngine {
    /// From now on, a full-text or vector search of an index `schema` lists
    /// and this engine lacks starts a build of it. Boot calls this before
    /// anything is served. Without it such a search is only refused.
    pub fn build_missing_indexes_from(self: &Arc<Self>, schema: Arc<Schema>) {
        let source = BuildSource {
            engine: Arc::downgrade(self),
            schema,
        };
        if self.missing_index_builds.source.set(source).is_err() {
            tracing::error!(
                "the schema that missing indexes are built from was already set; keeping the first"
            );
        }
    }

    /// Pass when this engine can answer from `index_name`. Otherwise refuse,
    /// and when the schema lists the index, see that a build of it is running.
    ///
    /// `declared` is the caller's own check that the index exists here as the
    /// kind it searches; its error stands for an index the schema lacks.
    pub(super) fn require_index_or_build(
        &self,
        table_id: &TableId,
        index_name: &str,
        declared: impl Fn() -> Result<()>,
    ) -> Result<()> {
        let builds = &self.missing_index_builds;
        if builds.is_building(table_id, index_name) {
            return Err(building_error(table_id, index_name));
        }
        let Err(undeclared) = declared() else {
            return Ok(());
        };
        let Some(source) = builds.source.get() else {
            return Err(undeclared);
        };
        let Some(index) = listed_index(&source.schema, table_id, index_name) else {
            return Err(undeclared);
        };
        let key = (table_id.clone(), index_name.to_string());
        match builds.claim(&key, Instant::now()) {
            Claim::Running => Err(building_error(table_id, index_name)),
            Claim::BackingOff { reason, retry_in } => Err(Error::InvalidData(format!(
                "index '{index_name}' on {table_id} is missing on this node and building it \
                 failed: {reason}; the next attempt is in {}s",
                retry_in.as_secs() + 1
            ))),
            Claim::Won { failures } => {
                // Another search's build can end between the check and the claim.
                if self.has_index(table_id, index_name) {
                    builds.settle(&key, None);
                    return declared();
                }
                self.spawn_missing_index_build(source, key, index, failures);
                Err(building_error(table_id, index_name))
            }
        }
    }

    fn spawn_missing_index_build(
        &self,
        source: &BuildSource,
        key: IndexKey,
        index: IndexMetadata,
        failures: u32,
    ) {
        tracing::error!(table = %key.0, index = %key.1,
            "a search needs an index the schema lists and this engine does not have; building it");
        let engine = source.engine.clone();
        let schema = Arc::clone(&source.schema);
        let thread_key = key.clone();
        let spawned = std::thread::Builder::new()
            .name("missing-index".into())
            .spawn(move || {
                // Gone only when the node is shutting down.
                if let Some(engine) = engine.upgrade() {
                    engine.build_missing_index(&schema, thread_key, &index, failures);
                }
            });
        if let Err(error) = spawned {
            ClaimedBuild {
                builds: &self.missing_index_builds,
                key,
                failures,
                settled: false,
            }
            .fail(&format!("could not start the build thread: {error}"));
        }
    }

    fn build_missing_index(
        &self,
        schema: &Schema,
        key: IndexKey,
        index: &IndexMetadata,
        failures: u32,
    ) {
        let claim = ClaimedBuild {
            builds: &self.missing_index_builds,
            key,
            failures,
            settled: false,
        };
        #[cfg(test)]
        let _held = {
            let builds = &self.missing_index_builds;
            builds
                .started
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            builds.gate.lock()
        };
        let (table_id, index_name) = claim.key.clone();
        let started = Instant::now();
        match self.register_listed_index(schema, &table_id, index) {
            Ok(true) => {}
            Ok(false) => {
                return claim.fail("the index cannot be built here; the log line above says why")
            }
            Err(error) => return claim.fail(&error.to_string()),
        }
        // A DROP removes the index from the schema first, then from the
        // engine. One that ran while this build did found nothing to remove.
        if listed_index(schema, &table_id, &index_name).is_none() {
            if let Err(error) = self.drop_index(&table_id, &index_name) {
                return claim.fail(&format!(
                    "the index was dropped during its build and could not be removed: {error}"
                ));
            }
            tracing::info!(table = %table_id, index = %index_name,
                "the index was dropped while it was being built; removed it");
            return claim.succeed();
        }
        tracing::info!(table = %table_id, index = %index_name,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "built the index a search was missing");
        claim.succeed();
    }

    fn register_listed_index(
        &self,
        schema: &Schema,
        table_id: &TableId,
        index: &IndexMetadata,
    ) -> Result<bool> {
        let Some(target_col) = index.target_columns.first() else {
            return Err(Error::InvalidData(
                "the schema lists the index with no target column".into(),
            ));
        };
        let partition_key = schema
            .snapshot()
            .tables
            .get(&(index.keyspace.clone(), index.table.clone()))
            .map(|table| table.partition_key.clone())
            .unwrap_or_default();
        self.register_index_in_engine(
            table_id,
            IndexToRegister {
                index_name: &index.name,
                index_type: index.index_type,
                target_col,
                partition_key_columns: &partition_key,
                filter_predicate: index.filter_predicate.clone(),
                options: &index.options,
                defer_until_table_exists: false,
                site: "because a search needed it",
            },
        )
    }
}

fn listed_index(schema: &Schema, table_id: &TableId, index_name: &str) -> Option<IndexMetadata> {
    schema
        .snapshot()
        .indexes
        .get(&(
            table_id.keyspace().to_string(),
            table_id.table().to_string(),
            index_name.to_string(),
        ))
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failing_build_backs_off_and_is_claimed_once_per_attempt() {
        let builds = MissingIndexBuilds::default();
        let key = (TableId::new("ks", "t"), "idx".to_string());
        let now = Instant::now();
        assert!(matches!(
            builds.claim(&key, now),
            Claim::Won { failures: 0 }
        ));
        assert!(matches!(builds.claim(&key, now), Claim::Running));

        ClaimedBuild {
            builds: &builds,
            key: key.clone(),
            failures: 0,
            settled: false,
        }
        .fail("disk full");
        let Claim::BackingOff { reason, .. } = builds.claim(&key, now) else {
            panic!("a failed build must not restart on the next search");
        };
        assert_eq!(&*reason, "disk full");
        assert!(matches!(
            builds.claim(&key, now + MAX_RETRY),
            Claim::Won { failures: 1 }
        ));

        // The thread died without reporting: refuse, but not for good.
        drop(ClaimedBuild {
            builds: &builds,
            key: key.clone(),
            failures: 1,
            settled: false,
        });
        let Claim::BackingOff { reason, .. } = builds.claim(&key, now) else {
            panic!("an abandoned build must be settled");
        };
        assert_eq!(&*reason, "the build thread panicked");
    }

    #[test]
    fn the_retry_delay_doubles_to_its_cap() {
        let seconds: Vec<u64> = [1, 2, 3, 7, 40, u32::MAX]
            .map(|failures| retry_delay(failures).as_secs())
            .to_vec();
        assert_eq!(seconds, [5, 10, 20, 300, 300, 300]);
    }
}
