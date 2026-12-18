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

//! Full-table partition projections share the spill-backed result cursor.
//! Keep state across adjacent storage fragments of the same decorated key.
use super::*;
use std::{cmp::Ordering, collections::BTreeMap, ops::ControlFlow};

pub(super) fn validate(s: &SelectStatement, table: &TableMetadata) -> Result<(), CqlError> {
    let Some(mode) = &s.partition_selection else {
        return Ok(());
    };
    if !s.where_clauses.is_empty()
        || s.distinct
        || !s.order_by.is_empty()
        || !s.geo_predicates.is_empty()
        || s.geo_nearest.is_some()
        || s.ann_of.is_some()
    {
        return Err(CqlError::Invalid(
            "partition projections require a plain full-table scan".into(),
        ));
    }
    match mode {
        PartitionSelection::GroupBy(keys) => {
            let valid = keys == &table.partition_key
                && s.columns.iter().all(|col| match col {
                    SelectColumn::Column(name) => keys.contains(name),
                    SelectColumn::Aggregate(call) => {
                        call.kind == AggregateKind::Count
                            && matches!(call.argument, AggregateArgument::Star)
                            && !call.distinct
                            && !call.estimate_distinct
                    }
                    _ => false,
                });
            if !valid {
                return Err(CqlError::Invalid("GROUP BY requires the full partition key and supports only key columns and count(*)".into()));
            }
        }
        PartitionSelection::Limit(n) => {
            if *n == 0
                || !s
                    .columns
                    .iter()
                    .all(|col| matches!(col, SelectColumn::Column(_) | SelectColumn::Star))
            {
                return Err(CqlError::Invalid(
                    "PER PARTITION LIMIT requires a positive limit and plain column projections"
                        .into(),
                ));
            }
        }
    }
    Ok(())
}

// Keep the first N rows in declared clustering order without buffering an
// entire descending partition or assuming a fragment boundary ends the key.
struct Key<'a>(&'a ClusteringReadOrder, Vec<u8>);
impl Ord for Key<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.compare(&self.1, &other.1)
    }
}
impl PartialOrd for Key<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Key<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Key<'_> {}

type Cells = Vec<Option<CqlValue>>;
#[derive(Default)]
struct Fold<'a> {
    count: i64,
    first: Cells,
    rows: BTreeMap<Key<'a>, Cells>,
}

impl<'a> Fold<'a> {
    fn observe(
        &mut self,
        mode: &PartitionSelection,
        order: &'a ClusteringReadOrder,
        ck: &[u8],
        row: Cells,
    ) {
        match mode {
            PartitionSelection::GroupBy(_) => {
                if self.count == 0 {
                    self.first = row;
                }
                self.count += 1;
            }
            PartitionSelection::Limit(n) => {
                if self.rows.len() == *n {
                    if self
                        .rows
                        .last_key_value()
                        .is_some_and(|(last, _)| !order.compare(ck, &last.1).is_lt())
                    {
                        return;
                    }
                    self.rows.pop_last();
                }
                self.rows.insert(Key(order, ck.to_vec()), row);
            }
        }
    }

    fn flush(
        &mut self,
        sources: &[Option<usize>],
        emit: &mut impl FnMut(Cells) -> Result<(), CqlError>,
    ) -> Result<(), CqlError> {
        let batch = std::mem::take(self);
        let project = |row: &Cells| {
            sources
                .iter()
                .map(|index| match index {
                    Some(i) => row[*i].clone(),
                    None => Some(CqlValue::Bigint(batch.count)),
                })
                .collect()
        };
        if batch.count > 0 {
            emit(project(&batch.first))?;
        }
        for row in batch.rows.into_values() {
            emit(project(&row))?;
        }
        Ok(())
    }
}

pub(super) async fn scan(
    q: &CursorQuery<'_>,
    mode: &PartitionSelection,
    mut stream: ferrosa_cluster::write_path::PartitionResultStream,
    mut emit: impl FnMut(Cells) -> Result<(), CqlError>,
) -> Result<(), CqlError> {
    let ctx = &q.rows;
    let sources = q
        .col_names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            if matches!(q.s.columns.get(i), Some(SelectColumn::Aggregate(_))) {
                Ok(None)
            } else {
                ctx.all_col_names
                    .iter()
                    .position(|n| n == name)
                    .map(Some)
                    .ok_or_else(|| CqlError::Invalid(format!("unknown column {name}")))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut fold = Fold::default();
    let mut current = None;
    let mut remaining = literal_limit(q.s).unwrap_or(usize::MAX);
    while let Some(part) = stream.next().await {
        let part = part?;
        if current.as_ref() != Some(&part.key) {
            fold.flush(&sources, &mut |row| {
                if remaining > 0 {
                    emit(row)?;
                    remaining -= 1;
                }
                Ok(())
            })?;
            if remaining == 0 {
                return Ok(());
            }
            current = Some(part.key.clone());
        }
        ferrosa_row_bridge::visit_partition_rows_with_clustering(
            &part,
            ctx.all_col_names,
            ctx.all_col_types,
            ctx.pk_indices,
            ctx.ck_indices,
            ctx.storage_to_table,
            |ck, row| {
                fold.observe(mode, ctx.clustering_order, ck, row);
                ControlFlow::Continue(())
            },
        )?;
        tokio::task::consume_budget().await;
    }
    fold.flush(&sources, &mut emit)
}
