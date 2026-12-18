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

//! Single-flight and adjacent-miss coalescing for chunk loads (t_2aa63e9e).
//! Correctness: one load per chunk at a time; every waiter gets that load's
//! value, its error, or a turn to load; no lock is held across a load.
//! Last revised: 2026-12-11.
//!
//! A miss calls [`FlightTable::join`]:
//!
//! - no load of that chunk is running, so the caller **leads**: it owns the
//!   chunk's slot and must [`Lead::complete`] it;
//! - a load is running, so the caller **follows**: it blocks on that load's
//!   flight and receives the leader's value (cheaply cloned), or its error;
//! - a leader is still *gathering* and the chunk is close to the chunks it
//!   gathered, so the caller's chunk joins that leader's read: it follows a
//!   flight the leader will complete.
//!
//! The leader closes its gather with [`Lead::close_gather`] and reads every
//! chunk it owns with one device read per run. The table's mutex covers only
//! the map of slots; a slot's flight (mutex, condvar) exists only once a
//! follower arrives, so an uncontended miss allocates nothing here. A flight's
//! mutex is held only to publish or observe a state. Nothing here holds any
//! lock while the caller reads the device.
//!
//! A leader that unwinds (a panic in the loader, or an early return that
//! forgot a chunk) drops its [`Lead`], which marks every chunk it still owns
//! *abandoned*. Its followers then call `join` again and one of them leads:
//! nobody waits on a load that will never finish.
//!
//! Waiters per flight are capped. A caller over the cap gets
//! [`Join::Overflow`] and reads without the cache; the table counts it and
//! logs the first overflow and each recovery, not every one.

// The parent picks the primitives: `std` for the cache, `loom` for the
// model's separate copy (`resident_cache::loom_model`).
use super::flight_sync::{Arc, AtomicBool, AtomicU64, Condvar, Mutex, Ordering};

use std::collections::HashMap;

/// Why a load failed, as every follower of it sees it.
///
/// `message` is a `Box<str>` rather than a `String` so the error stays at 24
/// bytes: it is returned on the chunk read path (forge task t_6e068600).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlightError {
    /// The bytes were read but did not verify (checksum, decompression):
    /// reported as invalid data rather than an I/O error.
    pub invalid_data: bool,
    pub message: Box<str>,
}

impl FlightError {
    /// Classify a load error for its followers.
    pub fn from_error(error: &ferrosa_common::Error) -> Self {
        Self {
            invalid_data: matches!(
                error.kind(),
                ferrosa_common::ErrorKind::InvalidData(_)
                    | ferrosa_common::ErrorKind::InvalidFormat(_)
            ),
            message: error.to_string().into_boxed_str(),
        }
    }

    /// The error a follower returns. Never an empty value.
    pub fn to_error(&self) -> ferrosa_common::Error {
        let message = format!("coalesced chunk load failed: {}", self.message);
        if self.invalid_data {
            ferrosa_common::Error::InvalidData(message)
        } else {
            ferrosa_common::Error::Io(std::io::Error::other(message))
        }
    }
}

enum State<V> {
    Pending,
    Done(V),
    Failed(FlightError),
    /// The leader went away without completing: followers retry `join`.
    Abandoned,
}

/// What followers of one in-flight load wait on.
pub struct Flight<V> {
    state: Mutex<State<V>>,
    ready: Condvar,
    /// Followers admitted to wait on this flight (bounded by the table).
    waiters: AtomicU64,
}

impl<V: Clone> Flight<V> {
    fn new() -> Self {
        Self {
            state: Mutex::new(State::Pending),
            ready: Condvar::new(),
            waiters: AtomicU64::new(0),
        }
    }

    fn resolve(&self, state: State<V>) {
        let mut current = self.state.lock().expect("flight state poisoned");
        if matches!(*current, State::Pending) {
            *current = state;
        }
        drop(current);
        self.ready.notify_all();
    }

    /// Block until the leader resolves this flight.
    fn wait(&self) -> Waited<V> {
        let mut state = self.state.lock().expect("flight state poisoned");
        loop {
            match &*state {
                State::Pending => {
                    state = self.ready.wait(state).expect("flight state poisoned");
                }
                State::Done(value) => return Waited::Value(value.clone()),
                State::Failed(error) => return Waited::Error(error.clone()),
                State::Abandoned => return Waited::Retry,
            }
        }
    }
}

/// What a follower got from the flight it waited on.
pub enum Waited<V> {
    Value(V),
    Error(FlightError),
    /// The leader abandoned the load; call [`FlightTable::join`] again.
    Retry,
}

/// Limits for merging adjacent misses, in chunk indices.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MergeLimits {
    /// The most chunks one merged read may cover, gaps included.
    pub max_span_chunks: usize,
    /// The most unrequested chunks one merged read may read between two
    /// requested ones.
    pub max_gap_chunks: usize,
}

impl MergeLimits {
    /// No merging: every chunk is its own read.
    pub const NONE: Self = Self {
        max_span_chunks: 1,
        max_gap_chunks: 0,
    };

    /// Whether `chunk` may join a read already covering `lo..=hi`.
    fn admits(&self, lo: usize, hi: usize, chunk: usize) -> bool {
        let new_lo = lo.min(chunk);
        let new_hi = hi.max(chunk);
        let span = new_hi - new_lo + 1;
        let gap = if chunk < lo {
            lo - chunk - 1
        } else if chunk > hi {
            chunk - hi - 1
        } else {
            0
        };
        span <= self.max_span_chunks && gap <= self.max_gap_chunks
    }
}

/// An open gather: chunks a leader will read together.
struct Gather {
    leader: u64,
    lo: usize,
    hi: usize,
    members: Vec<usize>,
}

/// A chunk with a load running. `token` names the load (so a late retire
/// never removes a newer load's slot); `flight` exists once anyone follows.
struct Slot<V> {
    token: u64,
    flight: Option<Arc<Flight<V>>>,
}

impl<V: Clone> Slot<V> {
    fn flight(&mut self) -> Arc<Flight<V>> {
        Arc::clone(self.flight.get_or_insert_with(|| Arc::new(Flight::new())))
    }
}

struct Inner<V> {
    slots: HashMap<usize, Slot<V>>,
    gather: Option<Gather>,
    next_token: u64,
}

impl<V> Inner<V> {
    fn token(&mut self) -> u64 {
        self.next_token += 1;
        self.next_token
    }
}

/// The flights of one file (one reader's chunks).
pub struct FlightTable<V> {
    inner: Mutex<Inner<V>>,
    max_waiters: u64,
    overflows: AtomicU64,
    overflowing: AtomicBool,
}

/// Outcome of [`FlightTable::join`].
pub enum Join<'a, V: Clone> {
    /// Load the chunk (and whatever [`Lead::close_gather`] returns).
    Lead(Lead<'a, V>),
    /// Wait for another caller's load.
    Follow(Arc<Flight<V>>),
    /// Too many callers wait on this chunk already: read it without the cache.
    Overflow,
}

impl<V: Clone> FlightTable<V> {
    /// A table whose flights admit at most `max_waiters` followers each.
    pub fn new(max_waiters: usize) -> Self {
        Self {
            inner: Mutex::new(Inner {
                slots: HashMap::new(),
                gather: None,
                next_token: 0,
            }),
            max_waiters: u64::try_from(max_waiters.max(1)).unwrap_or(u64::MAX),
            overflows: AtomicU64::new(0),
            overflowing: AtomicBool::new(false),
        }
    }

    /// Callers sent to an uncached read because a flight was full.
    pub fn overflows(&self) -> u64 {
        self.overflows.load(Ordering::Relaxed)
    }

    /// Chunks with a load in flight now.
    pub fn in_flight(&self) -> usize {
        self.inner
            .lock()
            .expect("flight table poisoned")
            .slots
            .len()
    }

    /// Join the load of `chunk`. `gather` lets this caller, when it leads,
    /// open a gather other misses within `limits` may join.
    pub fn join(&self, chunk: usize, limits: MergeLimits, gather: bool) -> Join<'_, V> {
        let mut inner = self.inner.lock().expect("flight table poisoned");
        if let Some(slot) = inner.slots.get_mut(&chunk) {
            let flight = slot.flight();
            drop(inner);
            return self.follow(flight);
        }
        let token = inner.token();
        // Join an open gather when this chunk is close enough to it.
        if let Some(open) = inner.gather.as_mut() {
            if limits.admits(open.lo, open.hi, chunk) {
                open.lo = open.lo.min(chunk);
                open.hi = open.hi.max(chunk);
                open.members.push(chunk);
                let flight = Arc::new(Flight::new());
                let slot = Slot {
                    token,
                    flight: Some(Arc::clone(&flight)),
                };
                inner.slots.insert(chunk, slot);
                drop(inner);
                return self.follow(flight);
            }
        }
        inner.slots.insert(
            chunk,
            Slot {
                token,
                flight: None,
            },
        );
        let gathering = gather && inner.gather.is_none() && limits.max_span_chunks > 1;
        if gathering {
            inner.gather = Some(Gather {
                leader: token,
                lo: chunk,
                hi: chunk,
                members: Vec::new(),
            });
        }
        drop(inner);
        Join::Lead(Lead {
            table: self,
            leader: token,
            gathering,
            first: Some((chunk, token)),
            rest: Vec::new(),
        })
    }

    fn follow(&self, flight: Arc<Flight<V>>) -> Join<'_, V> {
        let admitted = flight
            .waiters
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.max_waiters).then_some(n + 1)
            })
            .is_ok();
        if admitted {
            if self.overflowing.swap(false, Ordering::AcqRel) {
                tracing::info!(
                    overflows = self.overflows(),
                    "chunk load waiters back under the per-load cap"
                );
            }
            return Join::Follow(flight);
        }
        self.overflows.fetch_add(1, Ordering::Relaxed);
        if !self.overflowing.swap(true, Ordering::AcqRel) {
            tracing::warn!(
                max_waiters = self.max_waiters,
                "a chunk load reached its waiter cap; further callers read uncached \
                 (counted in ferrosa_sstable_data_cache_waiter_overflows_total)"
            );
        }
        Join::Overflow
    }

    /// Remove `chunk`'s slot if it is still load `token`'s; return its
    /// flight, if anyone followed. After this, a new miss leads a new load.
    fn retire(&self, chunk: usize, token: u64) -> Option<Arc<Flight<V>>> {
        let mut inner = self.inner.lock().expect("flight table poisoned");
        match inner.slots.get(&chunk) {
            Some(slot) if slot.token == token => inner.slots.remove(&chunk)?.flight,
            _ => None,
        }
    }
}

/// Block on a followed flight.
pub fn wait<V: Clone>(flight: &Flight<V>) -> Waited<V> {
    flight.wait()
}

/// The right to load a set of chunks. Every owned chunk must be completed;
/// one left over when the `Lead` drops is abandoned, so its followers retry.
pub struct Lead<'a, V: Clone> {
    table: &'a FlightTable<V>,
    leader: u64,
    gathering: bool,
    /// The chunk this leader joined for, inline: the common single-chunk
    /// load allocates nothing.
    first: Option<(usize, u64)>,
    /// Chunks gathered from others or claimed for read-ahead.
    rest: Vec<(usize, u64)>,
}

impl<V: Clone> Lead<'_, V> {
    /// Close this leader's gather. Chunks other callers added while it was
    /// open are now this leader's. Returns whether this leader owns only the
    /// chunk it joined for (the single-chunk fast path).
    pub fn close(&mut self) -> bool {
        if self.gathering {
            self.gathering = false;
            let mut inner = self.table.inner.lock().expect("flight table poisoned");
            if let Some(gather) = inner.gather.take_if(|g| g.leader == self.leader) {
                for chunk in gather.members {
                    let token = inner
                        .slots
                        .get(&chunk)
                        .map(|slot| slot.token)
                        .expect("a gathered chunk has a slot until its leader completes it");
                    self.rest.push((chunk, token));
                }
            }
        }
        self.rest.is_empty()
    }

    /// Close the gather and return every chunk this leader owns, sorted.
    pub fn close_gather(&mut self) -> Vec<usize> {
        self.close();
        let mut chunks: Vec<usize> = self
            .first
            .iter()
            .chain(self.rest.iter())
            .map(|(c, _)| *c)
            .collect();
        chunks.sort_unstable();
        chunks
    }

    /// Also own `chunk` if nobody is loading it (read-ahead). Returns whether
    /// this leader now owns it. The caller checks the cache first.
    pub fn claim(&mut self, chunk: usize) -> bool {
        let mut inner = self.table.inner.lock().expect("flight table poisoned");
        if inner.slots.contains_key(&chunk) {
            return false;
        }
        let token = inner.token();
        inner.slots.insert(
            chunk,
            Slot {
                token,
                flight: None,
            },
        );
        drop(inner);
        self.rest.push((chunk, token));
        true
    }

    fn take_owned(&mut self, chunk: usize) -> Option<u64> {
        if let Some((c, token)) = self.first {
            if c == chunk {
                self.first = None;
                return Some(token);
            }
        }
        let at = self.rest.iter().position(|(c, _)| *c == chunk)?;
        Some(self.rest.swap_remove(at).1)
    }

    /// Publish `chunk`'s result to its followers and stop owning it.
    pub fn complete(&mut self, chunk: usize, result: Result<V, FlightError>) {
        let Some(token) = self.take_owned(chunk) else {
            // A caller bug: nothing waits on a load this leader never owned,
            // so there is nobody to resolve. Loud in debug, logged in release.
            tracing::error!(chunk, "completed a chunk load this leader does not own");
            debug_assert!(false, "completed a chunk this leader does not own");
            return;
        };
        // Retire before waking, so a caller woken by this flight that misses
        // again starts a new load instead of following a finished one.
        if let Some(flight) = self.table.retire(chunk, token) {
            flight.resolve(match result {
                Ok(value) => State::Done(value),
                Err(error) => State::Failed(error),
            });
        }
    }
}

impl<V: Clone> Drop for Lead<'_, V> {
    fn drop(&mut self) {
        if self.gathering {
            // Collect late joiners so they are abandoned too, not orphaned.
            self.close();
        }
        for (chunk, token) in self.first.take().into_iter().chain(self.rest.drain(..)) {
            if let Some(flight) = self.table.retire(chunk, token) {
                flight.resolve(State::Abandoned);
            }
        }
    }
}
