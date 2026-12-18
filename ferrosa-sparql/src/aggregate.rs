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

//! Streaming, spillable SPARQL aggregation. DISTINCT uses one spilling
//! admission set keyed by group, aggregate index and canonical RDF value.
//! Group partials merge in input run order to preserve GROUP_CONCAT.

mod state;
use state::State;
use std::borrow::Cow;
use std::collections::HashMap;
use std::future::ready;
use std::sync::Arc;

use ferrosa_storage::engine::TempSortTableReservation;
use ferrosa_storage::external_sort::{ExternalSorter, SortedRows, SpillOrder, SpillRow};
use futures::stream;
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};

use crate::error::SparqlError;
use crate::executor::SolutionStream;
use crate::planner::CountAggregate;
use crate::results::Binding;
use crate::spill::{
    decode_solution_key, solution_key, spill_error, term_key, ExecutionContext, Solution,
    SpillDedup, TermRef,
};

/// Fold `rows` into aggregate results: one row for a global reduction, one row per
/// group otherwise.
pub(crate) fn aggregate_stream(
    rows: SolutionStream,
    variables: Arc<[String]>,
    specs: Arc<[(String, CountAggregate)]>,
    cx: ExecutionContext,
) -> SolutionStream {
    stream::once(async move {
        let mut states = Groups::new(variables, specs, cx);
        rows.try_for_each(|row| ready(states.feed(row))).await?;
        states.finish()
    })
    .try_flatten()
    .boxed()
}

/// One group's partial aggregates, as an external-sort row.
#[derive(Serialize, Deserialize)]
struct Partial {
    key: Vec<u8>,
    states: Vec<State>,
    run: u64,
}

impl SpillRow for Partial {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.key.capacity() + state_bytes(&self.states)
    }
}

#[derive(Clone, Copy)]
struct ByKey;

impl SpillOrder<Partial> for ByKey {
    fn compare(&self, a: &Partial, b: &Partial) -> std::cmp::Ordering {
        a.key.cmp(&b.key).then_with(|| a.run.cmp(&b.run))
    }
}

struct Groups {
    variables: Arc<[String]>,
    specs: Arc<[(String, CountAggregate)]>,
    cx: ExecutionContext,
    /// The global aggregate states (no GROUP BY variables).
    single: Option<Vec<State>>,
    /// Resident partial groups, keyed by canonical group bytes.
    groups: HashMap<Vec<u8>, Vec<State>>,
    group_bytes: usize,
    run: u64,
    spilled: Option<(ExternalSorter<Partial, ByKey>, TempSortTableReservation)>,
    /// Admitted DISTINCT keys, shared by every DISTINCT aggregate and group.
    distinct: Option<SpillDedup>,
}

impl Groups {
    fn new(
        variables: Arc<[String]>,
        specs: Arc<[(String, CountAggregate)]>,
        cx: ExecutionContext,
    ) -> Self {
        let distinct = specs
            .iter()
            .any(|(_, spec)| spec.distinct)
            .then(|| cx.dedup("sparql-count-distinct"));
        Self {
            single: variables
                .is_empty()
                .then(|| (0..specs.len()).map(|_| State::Empty).collect()),
            variables,
            specs,
            cx,
            groups: HashMap::new(),
            group_bytes: 0,
            run: 0,
            spilled: None,
            distinct,
        }
    }

    fn feed(&mut self, row: Solution) -> Result<(), SparqlError> {
        let key = if self.single.is_some() {
            Vec::new()
        } else {
            solution_key(&row, &self.variables)?
        };
        let increments = self.increments(&key, &row)?;
        if let Some(single) = self.single.as_mut() {
            return add(single, increments, &self.specs);
        }
        if let Some(states) = self.groups.get_mut(&key) {
            self.group_bytes -= state_bytes(states);
            add(states, increments, &self.specs)?;
            self.group_bytes += state_bytes(states);
        } else {
            self.group_bytes += key.capacity() + state_bytes(&increments) + 64;
            self.groups.insert(key, increments);
        }
        if self.group_bytes as u64 >= self.cx.spill_threshold_bytes() {
            self.flush_groups()?;
        }
        Ok(())
    }

    /// What `row` adds to each aggregate of its group.
    fn increments(&mut self, group: &[u8], row: &Solution) -> Result<Vec<State>, SparqlError> {
        let specs = Arc::clone(&self.specs);
        let mut increments = Vec::with_capacity(specs.len());
        for (index, (_, spec)) in specs.iter().enumerate() {
            let part = match &spec.expression {
                Some(expression) => match aggregate_expression(expression, row)? {
                    None => State::Empty,
                    Some(value)
                        if spec.distinct && !self.admit(group, index, &term_key(&value)?)? =>
                    {
                        State::Empty
                    }
                    Some(value) => State::one(&spec.function, value)?,
                },
                None if !spec.distinct
                    || self.admit(group, index, &whole_solution_key(row)?)? =>
                {
                    State::Count(1)
                }
                None => State::Empty,
            };
            increments.push(part);
        }
        Ok(increments)
    }

    /// Admit a DISTINCT value of aggregate `index` in `group` once.
    fn admit(&mut self, group: &[u8], index: usize, value: &[u8]) -> Result<bool, SparqlError> {
        let set = self
            .distinct
            .as_mut()
            .expect("a DISTINCT aggregate always has a set");
        let mut key = Vec::with_capacity(16 + group.len() + value.len());
        key.extend_from_slice(&(group.len() as u64).to_le_bytes());
        key.extend_from_slice(group);
        key.extend_from_slice(&(index as u64).to_le_bytes());
        key.extend_from_slice(value);
        set.insert(&key)
    }

    /// Move the resident partial groups into the spilling sorter.
    fn flush_groups(&mut self) -> Result<(), SparqlError> {
        if self.spilled.is_none() {
            let dir = self.cx.reserve_dir("sparql-group-by")?;
            let sorter = ExternalSorter::new(dir.path(), ByKey, self.cx.spill_threshold_bytes());
            self.spilled = Some((sorter, dir));
        }
        let (sorter, _) = self.spilled.as_mut().expect("sorter was just created");
        for (key, states) in self.groups.drain() {
            sorter
                .push(Partial {
                    key,
                    states,
                    run: self.run,
                })
                .map_err(|e| spill_error("GROUP BY", e))?;
        }
        self.run += 1;
        self.group_bytes = 0;
        Ok(())
    }

    fn finish(mut self) -> Result<SolutionStream, SparqlError> {
        let variables = Arc::clone(&self.variables);
        let specs = Arc::clone(&self.specs);
        if let Some(single) = self.single.take() {
            let row = finish_group(&variables, &specs, Vec::new(), single)?;
            return Ok(stream::iter([Ok(row)]).boxed());
        }
        if self.spilled.is_none() {
            let rows: Vec<_> = self
                .groups
                .drain()
                .map(|(key, states)| {
                    let terms = decode_solution_key(&key)?;
                    finish_group(&variables, &specs, terms, states)
                })
                .collect();
            return Ok(stream::iter(rows).boxed());
        }
        self.flush_groups()?;
        let (sorter, dir) = self.spilled.take().expect("spilled state checked above");
        self.cx.stats().note_sort_spill();
        let sorted = sorter.finish().map_err(|e| spill_error("GROUP BY", e))?;
        Ok(stream::iter(MergedGroups {
            sorted: sorted.peekable(),
            variables,
            specs,
            _dir: dir,
        })
        .boxed())
    }
}

/// Merges the sorted partials of each group as they stream out.
struct MergedGroups {
    sorted: std::iter::Peekable<SortedRows<Partial, ByKey>>,
    variables: Arc<[String]>,
    specs: Arc<[(String, CountAggregate)]>,
    _dir: TempSortTableReservation,
}

impl MergedGroups {
    fn next_group(&mut self) -> Result<Option<Solution>, SparqlError> {
        let Some(first) = self.sorted.next() else {
            return Ok(None);
        };
        let Partial {
            key, mut states, ..
        } = first.map_err(|e| spill_error("GROUP BY", e))?;
        while let Some(Ok(next)) = self.sorted.peek() {
            if next.key != key {
                break;
            }
            let Some(Ok(next)) = self.sorted.next() else {
                unreachable!("peeked an Ok partial");
            };
            add(&mut states, next.states, &self.specs)?;
        }
        let terms = decode_solution_key(&key)?;
        Ok(Some(finish_group(
            &self.variables,
            &self.specs,
            terms,
            states,
        )?))
    }
}

impl Iterator for MergedGroups {
    type Item = Result<Solution, SparqlError>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_group().transpose()
    }
}

fn state_bytes(states: &[State]) -> usize {
    std::mem::size_of_val(states) + states.iter().map(State::heap).sum::<usize>()
}

fn add(
    states: &mut [State],
    increments: Vec<State>,
    specs: &[(String, CountAggregate)],
) -> Result<(), SparqlError> {
    for ((state, inc), (_, spec)) in states.iter_mut().zip(increments).zip(specs) {
        state.merge(inc, &spec.function)?;
    }
    Ok(())
}

/// Canonical bytes of a whole solution, for COUNT(DISTINCT *).
fn whole_solution_key(row: &Solution) -> Result<Vec<u8>, SparqlError> {
    let mut entries: Vec<(&str, TermRef<'_>)> = row
        .iter()
        .map(|(name, value)| (name.as_str(), TermRef::from(value)))
        .collect();
    entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
    serde_json::to_vec(&entries)
        .map_err(|e| SparqlError::Execution(format!("COUNT(DISTINCT *) key: {e}")))
}

fn finish_group(
    variables: &[String],
    specs: &[(String, CountAggregate)],
    key: Vec<Option<Binding>>,
    states: Vec<State>,
) -> Result<Solution, SparqlError> {
    let mut row: Solution = variables
        .iter()
        .zip(key)
        .filter_map(|(name, value)| value.map(|v| (name.clone(), v)))
        .collect();
    for ((name, spec), state) in specs.iter().zip(states) {
        if let Some(term) = state.finish(&spec.function)? {
            row.insert(name.clone(), term);
        }
    }
    Ok(row)
}

/// Borrow a variable term; only computed expressions need an owned binding.
fn aggregate_expression<'a>(
    expression: &spargebra::algebra::Expression,
    row: &'a Solution,
) -> Result<Option<Cow<'a, Binding>>, SparqlError> {
    if let spargebra::algebra::Expression::Variable(variable) = expression {
        Ok(row.get(variable.as_str()).map(Cow::Borrowed))
    } else {
        Ok(crate::bind::evaluate(expression, row)?.map(Cow::Owned))
    }
}
