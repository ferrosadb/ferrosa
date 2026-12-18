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

//! A `loom` model of the chunk-load flight table (t_2aa63e9e), driving the
//! REAL flight-table source: the `loom` feature builds a second copy of it,
//! `ferrosa_sstable::resident_cache::loom_model::flight`, on `loom::sync`, so
//! loom explores every legal interleaving of its table mutex, per-flight mutex
//! and condvar. The cache itself always runs on `std::sync`.
//!
//! Proves, for every interleaving loom tries:
//! - a waiter arriving while the load is in flight receives the leader's
//!   value, or its error, and never hangs;
//! - a waiter arriving just after completion starts a fresh load (or finds
//!   the value published) instead of following a finished flight;
//! - a leader that goes away without completing (its loader unwound) does not
//!   strand its followers: one takes over and every caller ends with a value;
//! - eviction racing a waiter cannot change the bytes the waiter receives;
//! - a caller over the waiter cap is refused, not queued.
//!
//! Run: `cargo test -p ferrosa-sstable --release --features test-support,loom
//! --test coalesce_loom`.
#![cfg(feature = "loom")]
// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use ferrosa_sstable::resident_cache::loom_model::flight::{
    wait, FlightError, FlightTable, Join, MergeLimits, Waited,
};
use loom::sync::{Arc, Mutex};

type Value = Arc<u64>;

/// The cache slot a published value lives in; eviction clears it.
type Slot = Arc<Mutex<Option<Value>>>;

/// One caller: hit the slot, else join; lead (load = publish 42) or follow,
/// retrying when the leader abandons. Returns the value it ended with.
fn read(
    table: &FlightTable<Value>,
    slot: &Slot,
    abandon_first: &Mutex<bool>,
) -> Result<u64, FlightError> {
    for _ in 0..4 {
        if let Some(v) = slot.lock().unwrap().as_ref() {
            return Ok(**v);
        }
        match table.join(7, MergeLimits::NONE, false) {
            Join::Lead(mut lead) => {
                let abandon = std::mem::replace(&mut *abandon_first.lock().unwrap(), false);
                if abandon {
                    drop(lead); // the loader unwound: flight abandoned
                    continue;
                }
                let value = Arc::new(42);
                *slot.lock().unwrap() = Some(Arc::clone(&value));
                lead.complete(7, Ok(Arc::clone(&value)));
                return Ok(*value);
            }
            Join::Follow(flight) => match wait(&flight) {
                Waited::Value(v) => return Ok(*v),
                Waited::Error(e) => return Err(e),
                Waited::Retry => continue,
            },
            Join::Overflow => unreachable!("cap not reached in this model"),
        }
    }
    panic!("no progress after 4 takeovers")
}

#[test]
fn coalesce_loom_waiters_get_the_value_and_never_hang() {
    loom::model(|| {
        let table = Arc::new(FlightTable::<Value>::new(8));
        let slot: Slot = Arc::new(Mutex::new(None));
        let never = Arc::new(Mutex::new(false));
        let other = {
            let (table, slot, never) = (table.clone(), slot.clone(), never.clone());
            loom::thread::spawn(move || read(&table, &slot, &never))
        };
        assert_eq!(read(&table, &slot, &never), Ok(42));
        assert_eq!(other.join().unwrap(), Ok(42));
        assert_eq!(table.in_flight(), 0);
    });
}

#[test]
fn coalesce_loom_an_abandoned_load_is_taken_over() {
    loom::model(|| {
        let table = Arc::new(FlightTable::<Value>::new(8));
        let slot: Slot = Arc::new(Mutex::new(None));
        // Whoever leads first abandons; the other must not hang.
        let abandon = Arc::new(Mutex::new(true));
        let other = {
            let (table, slot, abandon) = (table.clone(), slot.clone(), abandon.clone());
            loom::thread::spawn(move || read(&table, &slot, &abandon))
        };
        assert_eq!(read(&table, &slot, &abandon), Ok(42));
        assert_eq!(other.join().unwrap(), Ok(42));
        assert_eq!(table.in_flight(), 0);
    });
}

#[test]
fn coalesce_loom_a_failed_load_reaches_every_waiter_as_an_error() {
    loom::model(|| {
        let table = Arc::new(FlightTable::<Value>::new(8));
        let Join::Lead(mut lead) = table.join(3, MergeLimits::NONE, false) else {
            panic!("first caller leads");
        };
        let follower = {
            let table = table.clone();
            loom::thread::spawn(move || match table.join(3, MergeLimits::NONE, false) {
                Join::Follow(flight) => match wait(&flight) {
                    Waited::Error(e) => Some(e.message),
                    Waited::Value(_) => panic!("a failed load produced a value"),
                    Waited::Retry => panic!("a failed load is not an abandoned one"),
                },
                // Arrived after the failure: it leads a fresh load.
                Join::Lead(mut again) => {
                    again.complete(3, Ok(Arc::new(1)));
                    None
                }
                Join::Overflow => unreachable!(),
            })
        };
        lead.complete(
            3,
            Err(FlightError {
                invalid_data: false,
                message: "device error".into(),
            }),
        );
        if let Some(message) = follower.join().unwrap() {
            assert_eq!(&*message, "device error");
        }
        assert_eq!(table.in_flight(), 0);
    });
}

#[test]
fn coalesce_loom_eviction_racing_a_waiter_keeps_its_bytes() {
    loom::model(|| {
        let table = Arc::new(FlightTable::<Value>::new(8));
        let slot: Slot = Arc::new(Mutex::new(None));
        let never = Arc::new(Mutex::new(false));
        let evictor = {
            let slot = slot.clone();
            loom::thread::spawn(move || {
                slot.lock().unwrap().take();
            })
        };
        let other = {
            let (table, slot, never) = (table.clone(), slot.clone(), never.clone());
            loom::thread::spawn(move || read(&table, &slot, &never))
        };
        assert_eq!(read(&table, &slot, &never), Ok(42));
        assert_eq!(other.join().unwrap(), Ok(42));
        evictor.join().unwrap();
    });
}

#[test]
fn coalesce_loom_a_caller_over_the_waiter_cap_is_refused() {
    loom::model(|| {
        let table = Arc::new(FlightTable::<Value>::new(1));
        let Join::Lead(mut lead) = table.join(1, MergeLimits::NONE, false) else {
            panic!("first caller leads");
        };
        let Join::Follow(first) = table.join(1, MergeLimits::NONE, false) else {
            panic!("one follower fits");
        };
        assert!(matches!(
            table.join(1, MergeLimits::NONE, false),
            Join::Overflow
        ));
        assert_eq!(table.overflows(), 1);
        let waiter = loom::thread::spawn(move || matches!(wait(&first), Waited::Value(_)));
        lead.complete(1, Ok(Arc::new(5)));
        assert!(waiter.join().unwrap());
    });
}

#[test]
fn coalesce_loom_a_gathered_neighbour_is_completed_by_the_leader() {
    loom::model(|| {
        let limits = MergeLimits {
            max_span_chunks: 4,
            max_gap_chunks: 1,
        };
        let table = Arc::new(FlightTable::<Value>::new(8));
        let Join::Lead(mut lead) = table.join(10, limits, true) else {
            panic!("first caller leads");
        };
        let neighbour = {
            let table = table.clone();
            loom::thread::spawn(move || match table.join(11, limits, true) {
                Join::Follow(flight) => match wait(&flight) {
                    Waited::Value(v) => *v,
                    _ => panic!("gathered chunk not completed"),
                },
                // Arrived after the gather closed: loads it itself.
                Join::Lead(mut own) => {
                    own.complete(11, Ok(Arc::new(11)));
                    11
                }
                Join::Overflow => unreachable!(),
            })
        };
        for chunk in lead.close_gather() {
            lead.complete(chunk, Ok(Arc::new(chunk as u64)));
        }
        assert_eq!(neighbour.join().unwrap(), 11);
        assert_eq!(table.in_flight(), 0);
    });
}
