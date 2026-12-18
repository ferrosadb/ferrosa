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

//! Paging through a clustering range gives the rows of the full read.

use std::num::NonZeroUsize;
use std::sync::Arc;

use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey, RowBound, RowRange};
use ferrosa_sstable::reader::RowDirection;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use proptest::prelude::*;

use super::*;
use crate::flush::InMemoryFlushTarget;
use crate::{StorageEngine, StorageEngineConfig, TableId};

const LDT: u32 = 1_800_000_000;

fn schema() -> TableSchema {
    let column = |name: &str, type_name: &str| ColumnDefinition {
        name: name.into(),
        type_name: format!("org.apache.cassandra.db.marshal.{type_name}"),
    };
    TableSchema {
        keyspace: "ranges".into(),
        table: "events".into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![column("ck", "Int32Type")],
        static_columns: vec![],
        regular_columns: vec![column("v", "UTF8Type")],
        extensions: Default::default(),
    }
}

fn table() -> TableId {
    TableId::new("ranges", "events")
}

fn key() -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(b"k".to_vec()))
}

fn ck(i: i32) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

fn engine(dir: &std::path::Path) -> StorageEngine {
    let engine = StorageEngine::new(StorageEngineConfig::test_config(dir), None).unwrap();
    engine.register_table(schema()).unwrap();
    engine
}

#[derive(Debug, Clone)]
enum Step {
    Insert(i32),
    DeleteRow(i32),
    DeleteRange(i32, i32),
    DeletePartition,
    Flush,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        12 => (-20..20i32).prop_map(Step::Insert),
        4 => (-20..20i32).prop_map(Step::DeleteRow),
        1 => (-20..20i32, 0..8i32).prop_map(|(from, n)| Step::DeleteRange(from, from + n)),
        1 => Just(Step::DeletePartition),
        3 => Just(Step::Flush),
    ]
}

/// The row `step` writes at `ts`; `None` for a flush.
fn row(step: &Step, ts: i64) -> Option<Row> {
    let deletion = |clustering| Row {
        clustering,
        cells: vec![],
        deletion: DeletionTime::new(ts, LDT),
        primary_key_liveness: LivenessInfo::NONE,
    };
    Some(match step {
        Step::Insert(i) => Row {
            clustering: ck(*i),
            cells: vec![(0, CellValue::live(format!("{i}@{ts}").into_bytes(), ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        },
        Step::DeleteRow(i) => deletion(ck(*i)),
        Step::DeleteRange(from, to) => crate::range_tombstone::mutation(
            vec![],
            Some((ck(*from), true)),
            Some((ck(*to), false)),
            ts,
            LDT,
        ),
        Step::DeletePartition => deletion(vec![]),
        Step::Flush => return None,
    })
}

fn apply(engine: &StorageEngine, steps: &[Step]) {
    for (ts, step) in (1..).zip(steps) {
        match row(step, ts) {
            Some(row) => engine.write(&table(), &key(), Arc::new(row), ts).unwrap(),
            None => engine.flush(&table()).unwrap(),
        }
    }
}

/// All rows of `range`, read `page_rows` at a time.
fn read_all(
    engine: &StorageEngine,
    range: &RowRange,
    direction: RowDirection,
    page_rows: usize,
) -> Vec<Arc<Row>> {
    let page_rows = NonZeroUsize::new(page_rows).unwrap();
    let mut rows = Vec::new();
    let mut rest = Some(range.clone());
    for _ in 0..1_000 {
        let Some(range) = rest else {
            return rows;
        };
        let page = engine
            .read_partition_range(&table(), &key(), &range, direction, page_rows)
            .unwrap();
        rest = page.and_then(|page| {
            let got = page.partition.rows.len();
            assert!(
                got <= page_rows.get(),
                "{got} rows in a page of {page_rows}"
            );
            assert!(
                page.rest.is_none() || got == page_rows.get(),
                "{got} rows in a page of {page_rows} that is not the last"
            );
            rows.extend(page.partition.rows);
            page.rest
        });
    }
    panic!("the pages of {range:?} do not end");
}

/// A history, and the ranges to read after it. Each history costs a few
/// flushes, so it is read several ways.
#[test]
fn pages_of_a_range_are_the_rows_of_a_full_read() {
    let end = || prop::option::of((-22..22i32, any::<bool>()));
    let reads = prop::collection::vec((end(), end(), any::<bool>(), 1..12usize), 24);
    let cases = (prop::collection::vec(step(), 0..60), reads);
    ferrosa_common::property_check::check(16, &cases, |(steps, reads)| {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        apply(&engine, &steps);
        let full = engine.read(&table(), &key()).unwrap();
        let full = full.map(|p| p.rows).unwrap_or_default();
        for (from, to, descending, page_rows) in reads {
            check_range(&engine, &full, (from, to), descending, page_rows);
        }
    });
}

/// A clustering key, and whether the bound lies after it.
type End = (i32, bool);

fn check_range(
    engine: &StorageEngine,
    full: &[Arc<Row>],
    (from, to): (Option<End>, Option<End>),
    descending: bool,
    page_rows: usize,
) {
    let bound = |(i, after)| {
        if after {
            RowBound::After(ck(i))
        } else {
            RowBound::Before(ck(i))
        }
    };
    let range = RowRange {
        start: from.map(bound),
        end: to.map(bound),
    };
    let order = ferrosa_common::ClusteringComparator::for_schema(&schema());
    let mut want = full.to_vec();
    want.retain(|r| range.locate(&order, &r.clustering).is_eq());
    let direction = if descending {
        want.reverse();
        RowDirection::Descending
    } else {
        RowDirection::Ascending
    };
    let got = read_all(engine, &range, direction, page_rows);
    assert_eq!(got, want, "{range:?} {direction:?} by {page_rows}");
}

/// The second SSTable is in the view and covers the key, but nothing can open
/// it: rows may be missing, so a page of what is left must not pass for one.
#[test]
fn a_range_over_an_unreadable_sstable_fails() {
    let options = ferrosa_sstable::WriteOptions {
        compression: None,
        ..Default::default()
    };
    let store = TableStore::new(schema(), InMemoryFlushTarget::new(), options);
    for i in 0..10 {
        let row = row(&Step::Insert(i), 1).unwrap();
        store.write(&key(), Arc::new(row)).unwrap();
        if i % 5 == 4 {
            store.flush().unwrap();
        }
    }
    let view = store.view.load_full();
    let mut sstables = view.sstables.to_vec();
    assert_eq!(sstables.len(), 2, "one SSTable per flush");
    sstables[1].gen = "missing-gen".into();
    store.view.store(Arc::new(StoreView {
        active: Arc::clone(&view.active),
        flushing: Arc::clone(&view.flushing),
        sstables: Arc::new(sstables),
        sstable_ids: Arc::clone(&view.sstable_ids),
        indexes: Arc::clone(&view.indexes),
        sidecar_indexes: Arc::clone(&view.sidecar_indexes),
        vector_indexes: Arc::clone(&view.vector_indexes),
    }));
    let range = RowRange {
        start: Some(RowBound::Before(ck(3))),
        end: None,
    };
    let two = NonZeroUsize::new(2).unwrap();
    // The first read finds it out; the second meets the quarantine.
    for _ in 0..2 {
        let error = store
            .read_partition_range(&key(), &range, RowDirection::Ascending, two)
            .expect_err("rows may be missing");
        assert!(
            error.corrupt_sstable_range().is_some() && error.to_string().contains("missing-gen"),
            "{error}"
        );
    }
}
