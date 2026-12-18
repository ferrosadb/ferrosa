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

//! Window projections with the default RANGE frame. Sort and replay use the
//! statement spill context, so even a partition of identical keys can spill.
use super::*;
use crate::ast::WindowFunction;
use crate::exec::{sort, SortDir, TryRowStream};
use crate::spill::{ReplayBuffer, SeqRow, SpillSort, SqlOrder};
use crate::types::Row;

#[derive(Debug)]
pub(super) struct Window {
    function: WindowFunction,
    keys: Vec<SortKey>,
    partition: usize,
    slot: usize,
    ty: ColumnType,
}

pub(super) fn compile(
    expr: &ScalarExpr,
    scope: &Scope<'_>,
    slot: usize,
    hidden_start: usize,
    hidden: &mut Vec<CExpr>,
) -> Result<(CExpr, ColumnType, Window), ExecError> {
    let ScalarExpr::Window {
        function,
        partition,
        order,
    } = expr
    else {
        unreachable!()
    };
    let mut keys = Vec::new();
    let mut add_key = |c: &ColumnRef, dir| {
        let (idx, _) = local_column(scope, c)?;
        keys.push(SortKey {
            col: hidden_start + hidden.len(),
            dir,
        });
        hidden.push(CExpr::Col { depth: 0, idx });
        Ok::<_, ExecError>(())
    };
    for c in partition {
        add_key(c, SortDir::Asc)?;
    }
    for (c, dir) in order {
        add_key(c, *dir)?;
    }
    let (input, ty) = match function {
        WindowFunction::Lag(c) | WindowFunction::Sum(c) => {
            let (idx, ty) = local_column(scope, c)?;
            let result = if matches!(function, WindowFunction::Sum(_)) {
                numeric_result(Some(ty), Some(ty))?;
                aggregate_type(AggFunc::Sum, Some(ty))
            } else {
                ty
            };
            (CExpr::Col { depth: 0, idx }, result)
        }
        _ => (CExpr::Lit(Value::Null), ColumnType::BigInt),
    };
    Ok((
        input,
        ty,
        Window {
            function: function.clone(),
            keys,
            partition: partition.len(),
            slot,
            ty,
        },
    ))
}

impl Window {
    pub(super) fn key_count(&self) -> usize {
        self.keys.len()
    }
    fn key(&self, row: &Row) -> Vec<Value> {
        self.keys.iter().map(|k| row.get(k.col).clone()).collect()
    }
    fn same_key(&self, row: &Row, key: &[Value]) -> bool {
        self.keys
            .iter()
            .zip(key)
            .all(|(k, v)| row.get(k.col).sort_cmp(v).is_eq())
    }

    pub(super) fn apply(
        &self,
        input: TryRowStream<'static>,
        rt: &run::Rt,
    ) -> Result<TryRowStream<'static>, ExecError> {
        let mut sorted = sort(input, &self.keys, &rt.ctx)
            .map_err(|e| rt.fence.lift(e))?
            .peekable();
        let mut output =
            SpillSort::new(&rt.ctx, SqlOrder::Seq, "window").map_err(ExecError::Spill)?;
        let reservation = rt.ctx.reserve("window_peers").map_err(ExecError::Spill)?;
        let mut peers = ReplayBuffer::new(reservation.path(), &rt.ctx, "window_peers");
        let mut previous = None::<Vec<Value>>;
        let mut count = 0;
        let mut state = Value::Null;
        while let Some(row) = sorted.next() {
            let row = row.map_err(ExecError::Spill)?;
            if previous
                .as_ref()
                .is_none_or(|key| !self.same_key(&row, &key[..self.partition]))
            {
                count = 0;
                state = Value::Null;
            }
            let key = self.key(&row);
            let rank = count + 1;
            let mut current = row;
            loop {
                count += 1;
                let cell = &mut current.0[self.slot];
                match self.function {
                    WindowFunction::RowNumber => *cell = Value::Int(count),
                    WindowFunction::Rank => *cell = Value::Int(rank),
                    WindowFunction::Lag(_) => std::mem::swap(cell, &mut state),
                    WindowFunction::Sum(_) => {
                        if !cell.is_null() {
                            let value = eval::cast(std::mem::replace(cell, Value::Null), self.ty)?;
                            state = if state.is_null() {
                                value
                            } else {
                                eval::arith(BinOp::Add, state, value, self.ty)?
                            };
                        }
                    }
                }
                if matches!(self.function, WindowFunction::Sum(_)) {
                    peers
                        .push(SeqRow::new(count as u64, current))
                        .map_err(ExecError::Spill)?;
                } else {
                    output.push(current).map_err(ExecError::Spill)?;
                }
                if !matches!(sorted.peek(),Some(Ok(next)) if self.same_key(next,&key)) {
                    break;
                }
                current = sorted
                    .next()
                    .expect("peeked peer")
                    .map_err(ExecError::Spill)?;
            }
            if !peers.is_empty() {
                for item in peers.replay().map_err(ExecError::Spill)? {
                    let mut row = item.map_err(ExecError::Spill)?.row;
                    row.0[self.slot] = state.clone();
                    output.push(row).map_err(ExecError::Spill)?;
                }
                peers.clear().map_err(ExecError::Spill)?;
            }
            previous = Some(key);
        }
        Ok(Box::new(
            output
                .finish()
                .map_err(ExecError::Spill)?
                .map(|x| x.map(|item| item.row)),
        ))
    }
}
