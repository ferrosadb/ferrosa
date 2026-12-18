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

//! Execute a compiled [`Query`] as a `'static` row stream.
//!
//! Pipeline: scan(FROM) → nested-loop join per JOIN → WHERE → project (or
//! pre-project → hash aggregate → HAVING → project) → DISTINCT → sort → strip
//! sort-only columns → LIMIT/OFFSET. Every stage streams except the blocking
//! ones (join's right side, aggregate, DISTINCT, sort), which spill past the
//! context's threshold, so memory stays bounded however large the input.
//!
//! **Rows move.** A row is lent to subqueries by moving it into an `Arc<Frame>`
//! and moving it back out once the expression is done (`Arc::try_unwrap`); no
//! row is copied for that. A join copies the left row's values once per match,
//! because each match is a distinct output row.
//!
//! **Errors are fenced.** The streams carry [`SpillError`], the type the
//! spilling operators already propagate. An expression error is parked in the
//! query's [`Fence`] and a placeholder `SpillError` flows downstream, through any
//! sort or aggregate, to the cursor, which reports the parked [`ExecError`]
//! (with its SQLSTATE) instead of the placeholder.

use std::sync::{Arc, Mutex};

use super::eval::{eval, internal, truth, Env};
use super::{CExpr, Mode, Query, Source, SourceTable};
use crate::ast::JoinKind;
use crate::exec::{
    dedup, fallible, hash_aggregate, limit_offset, seq_scan, sort, AggregateError, TryRowStream,
};
use crate::plan::ExecError;
use crate::spill::{
    Lookahead, ReplayBuffer, ReplayIter, SeqRow, SpillCtx, SpillError, SpillSort, SpillSortStream,
    SqlOrder,
};
use crate::types::{Row, Value};

/// A row lent to the subqueries of the expression evaluating over it.
#[derive(Debug)]
pub(crate) struct Frame {
    pub(crate) row: Row,
    pub(crate) parent: Option<Arc<Frame>>,
}

/// Per-statement runtime state shared by every stage (and every subquery).
#[derive(Debug)]
pub(crate) struct Rt {
    pub(crate) params: Arc<[Value]>,
    pub(crate) ctx: SpillCtx,
    pub(crate) fence: Arc<Fence>,
    /// `now()`: the statement's start, one value for the whole statement.
    pub(crate) now_micros: i64,
    /// The value of each uncorrelated subquery node, computed once. Keyed by the
    /// node's address in the compiled query, which the statement holds alive;
    /// bounded by the number of subquery nodes in the statement.
    pub(crate) memo: Mutex<std::collections::HashMap<usize, Value>>,
}

/// Where an expression error waits while its placeholder flows downstream.
#[derive(Debug, Default)]
pub(crate) struct Fence {
    slot: Mutex<Option<ExecError>>,
}

impl Fence {
    /// Park `err` (the first one wins) and return the placeholder to stream.
    pub(crate) fn park(&self, err: ExecError) -> SpillError {
        let message = err.to_string();
        let mut slot = self.slot.lock().unwrap_or_else(|p| p.into_inner());
        slot.get_or_insert(err);
        SpillError::new("expression", message)
    }

    /// The error a stream failure stands for: the parked expression error if
    /// there is one, else the spill failure itself.
    pub(crate) fn lift(&self, err: SpillError) -> ExecError {
        let mut slot = self.slot.lock().unwrap_or_else(|p| p.into_inner());
        slot.take().unwrap_or(ExecError::Spill(err))
    }
}

/// Open the top-level statement.
pub(crate) fn open_top(
    query: &Arc<Query>,
    params: &[Value],
    ctx: &SpillCtx,
) -> Result<(TryRowStream<'static>, Arc<Fence>), ExecError> {
    if params.len() < query.params_needed {
        return Err(ExecError::MissingParameter(query.params_needed));
    }
    let fence = Arc::new(Fence::default());
    let rt = Arc::new(Rt {
        params: params.into(),
        ctx: ctx.clone(),
        fence: Arc::clone(&fence),
        now_micros: now_micros(),
        memo: Mutex::new(std::collections::HashMap::new()),
    });
    let rows = open(query, &rt, None)?;
    Ok((rows, fence))
}

fn now_micros() -> i64 {
    // A clock before 1970 reads as the epoch.
    let since = match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => d,
        Err(_) => std::time::Duration::ZERO,
    };
    i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
}

/// Open a subquery's row stream for the row `env` is evaluating. The caller pulls only what
/// its operator needs (`EXISTS` one row, a scalar subquery two), so nothing past that is read.
pub(crate) fn subquery_stream<'e>(
    q: &Arc<Query>,
    env: &Env<'e>,
) -> Result<impl Iterator<Item = Result<Row, ExecError>> + 'e, ExecError> {
    // An uncorrelated subquery reads no outer row, so it is lent none.
    let outer = if q.correlated {
        let frame = env
            .frame
            .ok_or_else(|| internal("a subquery ran without its outer row".into()))?;
        Some(Arc::clone(frame))
    } else {
        None
    };
    let rows = open(q, env.rt, outer)?;
    let rt: &'e Arc<Rt> = env.rt;
    Ok(rows.map(move |row| row.map_err(|e| rt.fence.lift(e))))
}

/// Build `q`'s row stream. `outer` is the enclosing query's current row.
fn open(
    q: &Arc<Query>,
    rt: &Arc<Rt>,
    outer: Option<Arc<Frame>>,
) -> Result<TryRowStream<'static>, ExecError> {
    let mut rows = scan(&q.sources[0], rt, outer.as_ref())?;
    for j in 1..q.sources.len() {
        rows = nested_loop(rows, q, j, rt, outer.clone())?;
    }
    if q.filter.is_some() {
        rows = keep(rows, q, rt, outer.clone(), Pred::Where);
    }
    match &q.mode {
        Mode::Fold {
            functions, order, ..
        } => {
            if !order.is_empty() {
                rows = sort(rows, order, &rt.ctx).map_err(|e| rt.fence.lift(e))?;
            }
            let args = project(rows, q, rt, outer, Proj::Plain);
            let result = fold_values(args, functions, rt)?;
            rows = Box::new(std::iter::once(Ok(result)));
        }
        Mode::Plain { .. } => rows = project(rows, q, rt, outer, Proj::Plain),
        Mode::Aggregate {
            groups,
            aggs,
            having,
            ..
        } => {
            let pre = project(rows, q, rt, outer.clone(), Proj::Pre);
            let group_cols: Vec<usize> = (0..*groups).collect();
            rows = hash_aggregate(pre, &group_cols, aggs, &rt.ctx).map_err(|e| match e {
                AggregateError::Spill(s) => rt.fence.lift(s),
                AggregateError::OutOfRange(m) => ExecError::AggregateOutOfRange(m),
            })?;
            if having.is_some() {
                rows = keep(rows, q, rt, outer.clone(), Pred::Having);
            }
            rows = project(rows, q, rt, outer, Proj::Post);
        }
    }
    for window in &q.windows {
        rows = window.apply(rows, rt)?;
    }
    if !q.windows.is_empty() {
        // Drop the temporary window keys before DISTINCT, retaining any
        // separate trailing ORDER BY expressions until the final sort.
        let extra = q.windows.iter().map(|w| w.key_count()).sum::<usize>();
        let width = q.columns.len();
        if q.distinct || q.order.is_empty() {
            rows = Box::new(rows.map(move |r| {
                r.map(|mut row| {
                    row.0.drain(width..width + extra);
                    row
                })
            }));
        }
    }
    if q.distinct {
        rows = dedup(rows, &rt.ctx).map_err(|e| rt.fence.lift(e))?;
    }
    if !q.order.is_empty() {
        rows = sort(rows, &q.order, &rt.ctx).map_err(|e| rt.fence.lift(e))?;
        if q.hidden > 0 {
            let width = q.columns.len();
            rows = Box::new(rows.map(move |r| {
                r.map(|mut row| {
                    row.0.truncate(width);
                    row
                })
            }));
        }
    }
    if q.first_per_key > 0 {
        rows = first_per_key(rows, q.first_per_key);
    }
    let offset = match q.offset_param {
        Some(n) => bound_param(rt, n, "OFFSET", "2201X")?,
        None => q.offset,
    }
    .map_or(0, |n| usize::try_from(n).unwrap_or(usize::MAX));
    let limit = match q.limit_param {
        Some(n) => bound_param(rt, n, "LIMIT", "2201W")?,
        None => q.limit,
    }
    .map(|n| usize::try_from(n).unwrap_or(usize::MAX));
    Ok(limit_offset(rows, offset, limit))
}

/// Keep the first row of each run of rows equal on their first `n` values
/// (`Dml.lean`, `firstPerRun`). The input is sorted on those values by a stable
/// sort, so the kept row is the first in arrival order. Only the current key is
/// held: memory is one key, whatever the input size.
fn first_per_key(rows: TryRowStream<'static>, n: usize) -> TryRowStream<'static> {
    debug_assert!(n > 0, "a zero-width key would keep one row");
    let mut prev: Option<Vec<Value>> = None;
    Box::new(rows.filter_map(move |r| {
        let row = match r {
            Ok(row) => row,
            Err(e) => return Some(Err(e)),
        };
        let key = &row.0[..n.min(row.0.len())];
        if prev.as_deref() == Some(key) {
            return None;
        }
        prev = Some(key.to_vec());
        Some(Ok(row))
    }))
}

/// Resolve a `LIMIT $n` / `OFFSET $n` value (`Limit.lean` `resolve`): NULL is no
/// bound, a negative count is an error, never clamped.
fn bound_param(
    rt: &Rt,
    n: usize,
    clause: &str,
    negative_state: &'static str,
) -> Result<Option<u64>, ExecError> {
    match rt.params.get(n - 1) {
        None => Err(ExecError::MissingParameter(n)),
        Some(Value::Null) => Ok(None),
        Some(Value::Int(v)) => u64::try_from(*v)
            .map(Some)
            .map_err(|_| ExecError::eval(negative_state, format!("{clause} must not be negative"))),
        Some(other) => Err(ExecError::eval(
            "22023",
            format!("{clause} must be an integer, not {other:?}"),
        )),
    }
}

/// A source's rows. `outer` is the enclosing query's current row: a computed source
/// (`VALUES` / `UNNEST`) evaluates its expressions against it, all at once, here.
fn scan(
    source: &Source,
    rt: &Arc<Rt>,
    outer: Option<&Arc<Frame>>,
) -> Result<TryRowStream<'static>, ExecError> {
    let computed = |rows: Vec<Row>| -> TryRowStream<'static> { Box::new(rows.into_iter().map(Ok)) };
    let empty = Row(Vec::new());
    let env = Env {
        row: &empty,
        frame: None,
        outer,
        rt,
    };
    match &source.table {
        SourceTable::Table(t) => Ok(fallible(seq_scan(&**t))),
        SourceTable::Cte(q) => open(q, rt, None),
        SourceTable::Set(seed, step, crate::ast::SetOperation::RecursiveUnionAll) => {
            let mut seed_rows = open(seed, rt, None)?;
            let mut current = seed_rows.next();
            let mut first = true;
            let step = Arc::clone(step);
            let rt = Arc::clone(rt);
            Ok(Box::new(std::iter::from_fn(move || {
                if first {
                    first = false;
                    return current.clone();
                }
                let row = current.take()?;
                let mut rows: TryRowStream<'static> = Box::new(std::iter::once(row));
                if step.filter.is_some() {
                    rows = keep(rows, &step, &rt, None, Pred::Where);
                }
                current = project(rows, &step, &rt, None, Proj::Plain).next();
                current.clone()
            })))
        }
        SourceTable::Set(lhs, rhs, op) => {
            set_operation(open(lhs, rt, None)?, open(rhs, rt, None)?, *op, rt)
        }
        SourceTable::OneRow => Ok(Box::new(std::iter::once(Ok(Row(Vec::new()))))),
        SourceTable::Values(rows) => {
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                out.push(Row(row
                    .iter()
                    .map(|e| eval(e, &env))
                    .collect::<Result<_, _>>()?));
            }
            Ok(computed(out))
        }
        SourceTable::Unnest { args, ordinality } => {
            let arrays = args
                .iter()
                .map(|e| unnest_items(eval(e, &env)?))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Box::new(zip_longest(arrays, *ordinality).map(Ok)))
        }
        // `generate_series(start, stop)`: the INCLUSIVE range, ascending, as in
        // PostgreSQL (t_07aa234b). It is STREAMED: rows are produced as the consumer
        // pulls them, so LIMIT and paging bound it and no row cap is needed. No
        // length is computed, so the full i64 range cannot overflow. A stop below
        // start is an empty range; a NULL bound is an empty series, as in PostgreSQL.
        SourceTable::GenerateSeries { start, stop } => {
            match (eval(start, &env)?, eval(stop, &env)?) {
                (Value::Int(lo), Value::Int(hi)) => {
                    Ok(Box::new((lo..=hi).map(|n| Ok(Row(vec![Value::Int(n)])))))
                }
                (Value::Null, _) | (_, Value::Null) => Ok(Box::new(std::iter::empty())),
                _ => Err(ExecError::eval(
                    "42883",
                    "function generate_series requires two integer arguments".to_string(),
                )),
            }
        }
    }
}

/// An `UNNEST` argument's elements; a NULL array has none (PostgreSQL).
fn unnest_items(v: Value) -> Result<Vec<Value>, ExecError> {
    match v {
        Value::Null => Ok(Vec::new()),
        Value::Array(a) => Ok(a.items.to_vec()),
        Value::TextArray(items) => Ok(items
            .into_iter()
            .map(|o| o.map_or(Value::Null, |s| Value::Text(s.into())))
            .collect()),
        other => Err(ExecError::eval(
            "42804",
            format!("UNNEST needs an array, got {other:?}"),
        )),
    }
}

/// Row `i` holds element `i` of every array, NULL past an array's end, then the
/// 1-based ordinal when asked (`Unnest.lean`). Rows are produced lazily: only the
/// argument arrays (already evaluated values) are held, never the zipped rows.
fn zip_longest(arrays: Vec<Vec<Value>>, ordinality: bool) -> impl Iterator<Item = Row> + Send {
    let mut n = 0;
    for a in &arrays {
        if a.len() > n {
            n = a.len();
        }
    }
    (0..n).map(move |i| {
        let mut row: Vec<Value> = arrays
            .iter()
            .map(|a| a.get(i).cloned().unwrap_or(Value::Null))
            .collect();
        if ordinality {
            row.push(Value::Int(i as i64 + 1));
        }
        Row(row)
    })
}

/// Evaluate `f` over `row`, lending the row to subqueries when the query needs
/// it, and hand the row back (moved, never copied) with the result.
fn with_row<T>(
    q: &Query,
    row: Row,
    rt: &Arc<Rt>,
    outer: Option<&Arc<Frame>>,
    f: impl FnOnce(&Env<'_>) -> Result<T, ExecError>,
) -> Result<(Row, T), ExecError> {
    if !q.needs_frame {
        let t = f(&Env {
            row: &row,
            frame: None,
            outer,
            rt,
        })?;
        return Ok((row, t));
    }
    let frame = Arc::new(Frame {
        row,
        parent: outer.cloned(),
    });
    let t = f(&Env {
        row: &frame.row,
        frame: Some(&frame),
        outer,
        rt,
    })?;
    // Every subquery stream holding the frame was drained and dropped inside `f`.
    let frame = Arc::try_unwrap(frame)
        .map_err(|_| internal("an outer row outlived its subqueries".into()))?;
    Ok((frame.row, t))
}

#[derive(Clone, Copy)]
enum Pred {
    Where,
    Having,
}

fn predicate(q: &Query, which: Pred) -> Option<&CExpr> {
    match (which, &q.mode) {
        (Pred::Where, _) => q.filter.as_ref(),
        (Pred::Having, Mode::Aggregate { having, .. }) => having.as_ref(),
        (Pred::Having, Mode::Plain { .. } | Mode::Fold { .. }) => None,
    }
}

/// Keep the rows whose condition is TRUE; UNKNOWN and FALSE rows are dropped
/// (`filter_keeps_only_true`).
fn keep(
    rows: TryRowStream<'static>,
    q: &Arc<Query>,
    rt: &Arc<Rt>,
    outer: Option<Arc<Frame>>,
    which: Pred,
) -> TryRowStream<'static> {
    let (q, rt) = (Arc::clone(q), Arc::clone(rt));
    Box::new(rows.filter_map(move |r| {
        let row = match r {
            Ok(row) => row,
            Err(e) => return Some(Err(e)),
        };
        let Some(cond) = predicate(&q, which) else {
            return Some(Ok(row));
        };
        match with_row(&q, row, &rt, outer.as_ref(), |env| truth(&eval(cond, env)?)) {
            Ok((row, Some(true))) => Some(Ok(row)),
            Ok(_) => None,
            Err(e) => Some(Err(rt.fence.park(e))),
        }
    }))
}

#[derive(Clone, Copy)]
enum Proj {
    Plain,
    Pre,
    Post,
}

fn projection(q: &Query, which: Proj) -> &[CExpr] {
    match (which, &q.mode) {
        (Proj::Plain, Mode::Plain { project } | Mode::Fold { project, .. }) => project,
        (Proj::Pre, Mode::Aggregate { pre, .. }) => pre,
        (Proj::Post, Mode::Aggregate { project, .. }) => project,
        _ => &[],
    }
}

fn project(
    rows: TryRowStream<'static>,
    q: &Arc<Query>,
    rt: &Arc<Rt>,
    outer: Option<Arc<Frame>>,
    which: Proj,
) -> TryRowStream<'static> {
    let (q, rt) = (Arc::clone(q), Arc::clone(rt));
    Box::new(rows.map(move |r| {
        let row = r?;
        let exprs = projection(&q, which);
        let evaluated = with_row(&q, row, &rt, outer.as_ref(), |env| {
            let mut out = Vec::with_capacity(exprs.len());
            for e in exprs {
                out.push(eval(e, env)?);
            }
            Ok(out)
        });
        match evaluated {
            Ok((_, out)) => Ok(Row(out)),
            Err(e) => Err(rt.fence.park(e)),
        }
    }))
}

/// Join source `j` onto the rows so far: its rows are buffered once (spilling
/// past the threshold) and replayed against each left row in order, so the
/// output keeps the left side's order. A LEFT join emits an unmatched left row
/// padded with NULLs.
fn nested_loop(
    left: TryRowStream<'static>,
    q: &Arc<Query>,
    j: usize,
    rt: &Arc<Rt>,
    outer: Option<Arc<Frame>>,
) -> Result<TryRowStream<'static>, ExecError> {
    const LABEL: &str = "nested_loop_join";
    let reservation = rt.ctx.reserve(LABEL).map_err(ExecError::Spill)?;
    let mut right = ReplayBuffer::new(reservation.path(), &rt.ctx, LABEL);
    for (seq, row) in (0u64..).zip(scan(&q.sources[j], rt, outer.as_ref())?) {
        let row = row.map_err(|e| rt.fence.lift(e))?;
        right
            .push(SeqRow::new(seq, row))
            .map_err(ExecError::Spill)?;
    }
    let matches = if matches!(q.sources[j].kind, JoinKind::Full | JoinKind::Right) {
        Some(SpillSort::new(&rt.ctx, SqlOrder::Seq, "matched_right").map_err(ExecError::Spill)?)
    } else {
        None
    };
    Ok(Box::new(NestedLoop {
        matches,
        remaining: None,
        left,
        right,
        _reservation: reservation,
        q: Arc::clone(q),
        j,
        rt: Arc::clone(rt),
        outer,
        current: None,
    }))
}

struct NestedLoop {
    // Sorting the matched sequence numbers keeps outer joins bounded even
    // when the right input exceeds the spill threshold.
    matches: Option<SpillSort>,
    remaining: Option<(ReplayIter, Lookahead<SpillSortStream>)>,
    left: TryRowStream<'static>,
    right: ReplayBuffer,
    /// Owns the directory the buffer may spill into; removed on drop.
    _reservation: ferrosa_storage::TempSortTableReservation,
    q: Arc<Query>,
    j: usize,
    rt: Arc<Rt>,
    outer: Option<Arc<Frame>>,
    /// The left row being joined, its pass over the right side, and whether it
    /// has matched yet.
    current: Option<(Row, ReplayIter, bool)>,
}

impl NestedLoop {
    fn unmatched_right(&mut self) -> Result<Option<Row>, SpillError> {
        if let Some(ids) = self.matches.take() {
            self.remaining = Some((self.right.replay()?, Lookahead::new(ids.finish()?)));
        }
        let Some((pass, ids)) = &mut self.remaining else {
            return Ok(None);
        };
        for item in pass {
            let item = item?;
            while let Some(next) = ids.peek() {
                if matches!(next,Ok(n) if n.seq>=item.seq) {
                    break;
                }
                ids.next_row()?;
            }
            if matches!(ids.peek(),Some(Ok(n)) if n.seq==item.seq) {
                continue;
            }
            let width = self.q.sources[..self.j].iter().map(|s| s.width).sum();
            let mut values = vec![Value::Null; width];
            values.extend(item.row.0);
            return Ok(Some(Row(values)));
        }
        Ok(None)
    }

    fn source(&self) -> &Source {
        &self.q.sources[self.j]
    }

    /// Start the next left row's pass, or report the end / an error.
    fn advance_left(&mut self) -> Option<Result<(), SpillError>> {
        match self.left.next()? {
            Err(e) => Some(Err(e)),
            Ok(row) => match self.right.replay() {
                Ok(pass) => {
                    self.current = Some((row, pass, false));
                    Some(Ok(()))
                }
                Err(e) => Some(Err(e)),
            },
        }
    }

    /// The left row's pass ended: a LEFT join pads an unmatched row.
    fn finish_left(&mut self) -> Option<Row> {
        let (row, _, matched) = self.current.take()?;
        if matched || !matches!(self.source().kind, JoinKind::Left | JoinKind::Full) {
            return None;
        }
        let mut values = row.0;
        values.resize(values.len() + self.source().width, Value::Null);
        Some(Row(values))
    }
}

impl Iterator for NestedLoop {
    type Item = Result<Row, SpillError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.current.is_none() {
                match self.advance_left() {
                    Some(Ok(())) => {}
                    Some(Err(e)) => return Some(Err(e)),
                    None => return self.unmatched_right().transpose(),
                }
            }
            let (left, pass, _) = self.current.as_mut().expect("a left row is open");
            let (seq, right) = match pass.next() {
                None => match self.finish_left() {
                    Some(padded) => return Some(Ok(padded)),
                    None => continue,
                },
                Some(Err(e)) => return Some(Err(e)),
                Some(Ok(item)) => (item.seq, item.row),
            };
            let mut values = Vec::with_capacity(left.0.len() + right.0.len());
            values.extend(left.0.iter().cloned());
            values.extend(right.0);
            let on = self.q.sources[self.j].on.as_ref();
            let verdict = match on {
                None => Ok((Row(values), Some(true))),
                Some(on) => with_row(&self.q, Row(values), &self.rt, self.outer.as_ref(), |env| {
                    truth(&eval(on, env)?)
                }),
            };
            match verdict {
                Ok((row, Some(true))) => {
                    if let Some(ids) = &mut self.matches {
                        if let Err(e) = ids.push_tagged(SeqRow::new(seq, Row(Vec::new()))) {
                            return Some(Err(e));
                        }
                    }
                    if let Some((_, _, matched)) = self.current.as_mut() {
                        *matched = true;
                    }
                    return Some(Ok(row));
                }
                Ok(_) => {}
                Err(e) => return Some(Err(self.rt.fence.park(e))),
            }
        }
    }
}

fn set_operation(
    lhs: TryRowStream<'static>,
    rhs: TryRowStream<'static>,
    op: crate::ast::SetOperation,
    rt: &Rt,
) -> Result<TryRowStream<'static>, ExecError> {
    use crate::ast::SetOperation::*;
    if op == UnionAll {
        return Ok(Box::new(lhs.chain(rhs)));
    }
    if op == Union {
        return dedup(Box::new(lhs.chain(rhs)), &rt.ctx).map_err(|e| rt.fence.lift(e));
    }
    // Canonical order groups equal rows, including NULLs. The sequence tag
    // identifies the operand and puts the left rows before right rows.
    let mut sorter =
        SpillSort::new(&rt.ctx, SqlOrder::Canonical(None), "set_op").map_err(ExecError::Spill)?;
    for (side, rows) in [(0, lhs), (1, rhs)] {
        for row in rows {
            let row = row.map_err(|e| rt.fence.lift(e))?;
            sorter
                .push_tagged(SeqRow::new(side, row))
                .map_err(ExecError::Spill)?;
        }
    }
    let mut sorted = sorter.finish().map_err(ExecError::Spill)?.peekable();
    Ok(Box::new(std::iter::from_fn(move || loop {
        let first = match sorted.next()? {
            Ok(row) => row,
            Err(e) => return Some(Err(e)),
        };
        let mut both = false;
        while let Some(Ok(next)) = sorted.peek() {
            if first
                .row
                .0
                .iter()
                .zip(&next.row.0)
                .any(|(a, b)| !crate::spill::canonical_cmp(a, b).is_eq())
            {
                break;
            }
            both |= next.seq != first.seq;
            sorted.next();
        }
        if first.seq == 0 && both == (op == Intersect) {
            return Some(Ok(first.row));
        }
    })))
}

fn fold_values(
    rows: TryRowStream<'static>,
    functions: &[crate::ast::FoldFunction],
    rt: &Rt,
) -> Result<Row, ExecError> {
    use crate::ast::FoldFunction::*;
    let mut strings = vec![None::<String>; functions.len()];
    let mut out = vec![Value::Null; functions.len()];
    // Each ordered input can spill, but the final SQL row must fit in memory.
    let mut remaining = 16usize * 1024 * 1024;
    for row in rows {
        let row = row.map_err(|e| rt.fence.lift(e))?;
        for (i, (function, value)) in functions.iter().zip(row.0).enumerate() {
            match (function, value) {
                (_, Value::Null) => {}
                (BoolAnd | BoolOr, Value::Bool(v)) => {
                    let value = if let Value::Bool(old) = out[i] {
                        if matches!(function, BoolAnd) {
                            old && v
                        } else {
                            old || v
                        }
                    } else {
                        v
                    };
                    out[i] = Value::Bool(value);
                }
                (StringAgg { delimiter, .. }, Value::Text(v)) => {
                    let sep = if strings[i].is_some() {
                        delimiter.as_str()
                    } else {
                        ""
                    };
                    remaining = remaining
                        .checked_sub(sep.len() + v.as_str().len())
                        .ok_or_else(|| {
                            ExecError::eval("54000", "string_agg output exceeds 16 MiB")
                        })?;
                    let s = strings[i].get_or_insert_with(String::new);
                    s.push_str(sep);
                    s.push_str(v.as_str());
                }
                _ => return Err(ExecError::eval("42883", "invalid aggregate input")),
            }
        }
    }
    for (slot, text) in out.iter_mut().zip(strings) {
        if let Some(s) = text {
            *slot = Value::Text(s.into());
        }
    }
    Ok(Row(out))
}
