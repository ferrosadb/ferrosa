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

//! Module: capture log events and spans in unit tests that run in parallel.
//! Correctness: a subscriber set through this module receives every event and
//! span its thread emits, whichever thread reached the callsite first.
//!
//! `tracing` asks once per callsite whether any subscriber wants it and caches
//! the answer. While a single subscriber exists it asks only the thread that
//! got there, so a parallel test without one answers "nobody" for the whole
//! process, and a test capturing on another thread then sees nothing. With two
//! alive it asks them all. So one that wants everything is kept alive here; it
//! is never any thread's current subscriber, and receives nothing.
//!
//! Last revised: 2026-12-17
//! Last changed: new; the capturing tests each set a lone subscriber.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use tracing::subscriber::DefaultGuard;
use tracing::{Dispatch, Subscriber};

static SECOND: OnceLock<Dispatch> = OnceLock::new();

fn keep_a_second_subscriber() {
    SECOND.get_or_init(|| Dispatch::new(SpanNames::default()));
}

/// `tracing::subscriber::set_default`, safe beside parallel tests.
pub(crate) fn set_default(subscriber: impl Subscriber + Send + Sync + 'static) -> DefaultGuard {
    keep_a_second_subscriber();
    tracing::subscriber::set_default(subscriber)
}

/// `tracing::subscriber::with_default`, safe beside parallel tests.
pub(crate) fn with_default<T>(
    subscriber: impl Subscriber + Send + Sync + 'static,
    run: impl FnOnce() -> T,
) -> T {
    keep_a_second_subscriber();
    tracing::subscriber::with_default(subscriber, run)
}

/// Records the name of every span. Clones share the record.
#[derive(Clone, Default)]
pub(crate) struct SpanNames {
    names: Arc<Mutex<Vec<String>>>,
    next_id: Arc<AtomicU64>,
}

impl SpanNames {
    pub(crate) fn recorded(&self) -> Vec<String> {
        self.names.lock().unwrap().clone()
    }
}

impl Subscriber for SpanNames {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        let name = span.metadata().name().to_string();
        self.names.lock().unwrap().push(name);
        tracing::span::Id::from_u64(self.next_id.fetch_add(1, Ordering::Relaxed) + 1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// What a parallel test does to a capturing one: it reaches the callsite first,
/// on a thread with no subscriber. With `tracing::subscriber::set_default`, and
/// this test alone in its process, nothing is captured.
#[test]
fn a_capture_sees_a_callsite_another_thread_reached_first() {
    fn reach_it() {
        let _span = tracing::info_span!("reached_by_two_threads").entered();
    }
    let spans = SpanNames::default();
    let _guard = set_default(spans.clone());

    std::thread::spawn(reach_it).join().unwrap();
    reach_it();

    assert_eq!(spans.recorded(), ["reached_by_two_threads"]);
}
