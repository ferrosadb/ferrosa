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

//! Regression: a foreground read opens no span at the INFO level nodes run at.
//!
//! The 2026-12-12 lab profile at CPU saturation charged 4.5% of node CPU to the
//! `storage.read` INFO span: every read allocated a registry span, formatted
//! its `TableId` for the fmt layer, and started a Sentry transaction. A read
//! happens once per request, so its span belongs at DEBUG, where an operator
//! who asks for it still gets it.
//!
//! Each read is made against an unregistered table: the span is opened before
//! the table lookup, so no schema is needed to reach it.

use std::sync::{Arc, Mutex};

use ferrosa_common::key::{DecoratedKey, PartitionKey};
use tracing::span;
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::{filter::LevelFilter, Layer};

use crate::{StorageEngine, StorageEngineConfig, TableId};

/// Records the name of every span the subscriber actually creates.
#[derive(Clone, Default)]
struct SpanNames(Arc<Mutex<Vec<&'static str>>>);

impl<S: tracing::Subscriber> Layer<S> for SpanNames {
    fn on_new_span(&self, attrs: &span::Attributes<'_>, _id: &span::Id, _ctx: Context<'_, S>) {
        self.0
            .lock()
            .expect("span-name recorder poisoned")
            .push(attrs.metadata().name());
    }
}

fn spans_opened_at(level: LevelFilter, read: impl FnOnce(&StorageEngine)) -> Vec<&'static str> {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None)
        .expect("engine open");
    let names = SpanNames::default();
    let subscriber = tracing_subscriber::registry().with(names.clone().with_filter(level));
    tracing::subscriber::with_default(subscriber, || read(&engine));
    let opened = names.0.lock().expect("span-name recorder poisoned").clone();
    opened
}

fn reads(engine: &StorageEngine) {
    let table = TableId::new("ks", "absent");
    let key = DecoratedKey::new(PartitionKey::new(b"pk".to_vec()));
    assert!(engine.read(&table, &key).expect("read").is_none());
    assert!(engine
        .read_clustering_row(&table, &key, b"ck")
        .expect("read row")
        .is_none());
    let batch = engine
        .read_clustering_rows_batch(&table, &[(key.clone(), b"ck".to_vec())])
        .expect("read batch");
    assert_eq!(batch.len(), 1);
}

#[test]
fn a_foreground_read_opens_no_span_at_info() {
    let opened = spans_opened_at(LevelFilter::INFO, reads);
    assert!(
        opened.is_empty(),
        "per-request read spans opened at INFO: {opened:?}"
    );
}

/// Positive control: the spans still exist for an operator who asks for
/// DEBUG, so the INFO assertion above is not passing on a read that never
/// reached the span.
#[test]
fn the_read_spans_are_still_there_at_debug() {
    let opened = spans_opened_at(LevelFilter::DEBUG, reads);
    for name in [
        "storage.read",
        "storage.read_clustering_row",
        "storage.read_clustering_rows_batch",
    ] {
        assert!(
            opened.contains(&name),
            "{name} missing at DEBUG: {opened:?}"
        );
    }
}
