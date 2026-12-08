// Copyright 2024 KipData/KiteSQL
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::errors::DatabaseError;
use crate::execution::{
    build_read, ExecBuilder, ExecContext, ExecNode, ExecutorNode, ReadExecutor,
};
use crate::expression::window::WindowFunctionKind;
use crate::planner::operator::sort::SortField;
use crate::planner::operator::window::WindowOperator;
use crate::planner::LogicalPlan;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::tuple::TupleImpl;
use crate::types::value::DataValue;

mod function;

use function::WindowFunction;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Retention {
    Row,
    Peer,
    Partition,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Boundary {
    Partition,
    Peer,
}

#[derive(Default)]
struct WindowState {
    buffered: Vec<(usize, TupleImpl)>,
    pending: Option<(TupleImpl, Boundary)>,
    sort_values: Vec<DataValue>,
    started: bool,
    partition_rows: usize,
    peer_start: usize,
    peer_index: usize,
}

impl WindowState {
    fn clear(&mut self) {
        self.buffered.clear();
        self.pending = None;
        self.sort_values.clear();
        self.started = false;
        self.begin_partition();
    }

    fn begin_partition(&mut self) {
        self.partition_rows = 0;
        self.peer_start = 0;
        self.peer_index = 0;
    }

    fn begin_peer(&mut self) {
        self.peer_start = self.partition_rows;
        self.peer_index += 1;
    }
}

pub struct Window<'a> {
    state: WindowState,
    retention: Retention,
    sort_fields: &'a [SortField],
    partition_by_len: usize,
    functions: Vec<Box<dyn WindowFunction>>,
    input_exhausted: bool,
    input: ExecNode<'a>,
}

impl<'a> ReadExecutor<'a> for Window<'a> {
    type Input = (&'a WindowOperator, &'a LogicalPlan);

    fn into_executor<B: ExecBuilder>(
        (operator, input): Self::Input,
        arena: &mut B,
        plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let input = build_read(arena, plan_arena, input);
        let WindowOperator {
            sort_fields,
            partition_by_len,
            functions: window_functions,
            ..
        } = operator;
        let has_aggregate = window_functions
            .iter()
            .any(|function| matches!(function.kind, WindowFunctionKind::Aggregate(_)));
        let retention = if !has_aggregate {
            Retention::Row
        } else if sort_fields.len() == *partition_by_len {
            Retention::Partition
        } else {
            Retention::Peer
        };
        let functions = window_functions
            .iter()
            .map(|function| {
                function::new(
                    function.kind.clone(),
                    function.args.clone(),
                    function.ty.clone(),
                )
            })
            .collect();
        ExecNode::Window(Box::new(Window {
            state: WindowState::default(),
            retention,
            sort_fields,
            partition_by_len: *partition_by_len,
            functions,
            input_exhausted: false,
            input,
        }))
    }
}

impl<'a> Window<'a> {
    fn update_keys(
        &mut self,
        tuple: &TupleImpl,
        plan_arena: &(dyn MetaArena + '_),
    ) -> Result<Option<Boundary>, DatabaseError> {
        let mut boundary = (!self.state.started).then_some(Boundary::Partition);
        for (index, field) in self.sort_fields.iter().enumerate() {
            let value = plan_arena
                .expression(field.expr)
                .eval(plan_arena, Some(tuple))?;
            if self.state.started && self.state.sort_values[index] != *value {
                if index < self.partition_by_len {
                    boundary = Some(Boundary::Partition);
                } else if boundary.is_none() {
                    boundary = Some(Boundary::Peer);
                }
                // SAFETY: the keys live until `reset` clears them, before the next execution.
                self.state.sort_values[index] = unsafe { DataValue::own_in_txn(value) };
            } else if !self.state.started {
                // SAFETY: as above.
                self.state
                    .sort_values
                    .push(unsafe { DataValue::own_in_txn(value) });
            }
        }
        self.state.started = true;
        Ok(boundary)
    }

    fn reset_functions(&mut self) -> Result<(), DatabaseError> {
        for function in &mut self.functions {
            function.reset()?;
        }
        Ok(())
    }

    fn eval_functions(&mut self, plan_arena: &(dyn MetaArena + '_)) -> Result<(), DatabaseError> {
        if self.state.buffered.is_empty() {
            return Ok(());
        }
        let output_offset = self.state.buffered[0].1.len();
        for (_, row) in &mut self.state.buffered {
            row.resize(output_offset + self.functions.len(), DataValue::Null);
        }
        let len = self.state.buffered.len();
        for (slot, function) in self.functions.iter_mut().enumerate() {
            function.evaluate(
                &mut self.state.buffered,
                0..len,
                self.state.peer_start,
                self.state.peer_index,
                output_offset + slot,
                plan_arena,
            )?;
        }
        self.state.buffered.reverse();
        Ok(())
    }

    fn eval(
        &mut self,
        tuple: TupleImpl,
        boundary: Option<Boundary>,
        plan_arena: &(dyn MetaArena + '_),
    ) -> Result<bool, DatabaseError> {
        let boundary = match boundary {
            Some(boundary) => Some(boundary),
            None => self.update_keys(&tuple, plan_arena)?,
        };
        if let Some(boundary) = boundary {
            let reached_boundary = boundary == Boundary::Partition
                || boundary == Boundary::Peer && self.retention == Retention::Peer;
            if reached_boundary && !self.state.buffered.is_empty() {
                self.state.pending = Some((tuple, boundary));
                self.eval_functions(plan_arena)?;
                return Ok(true);
            }
        }

        match boundary {
            Some(Boundary::Partition) => {
                self.state.begin_partition();
                self.reset_functions()?;
            }
            Some(Boundary::Peer) => self.state.begin_peer(),
            None => {}
        }

        let row_index = self.state.partition_rows;
        self.state.partition_rows += 1;
        self.state.buffered.push((row_index, tuple));
        if self.retention == Retention::Row {
            self.eval_functions(plan_arena)?;
            return Ok(true);
        }
        Ok(false)
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for Window<'a> {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        self.state.clear();
        self.input_exhausted = false;
        self.reset_functions()?;
        self.input.reset(arena, plan_arena).await
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        let mut output_ready = true;
        loop {
            if output_ready {
                if let Some((_, tuple)) = self.state.buffered.pop() {
                    arena.produce(tuple);
                    return Ok(());
                }
            }
            if self.input_exhausted {
                arena.finish();
                return Ok(());
            }

            let (tuple, boundary) = if let Some((tuple, boundary)) = self.state.pending.take() {
                (tuple, Some(boundary))
            } else if self.input.next_tuple(arena, plan_arena).await? {
                (arena.take_tuple(), None)
            } else {
                self.eval_functions(plan_arena)?;
                self.input_exhausted = true;
                output_ready = true;
                continue;
            };

            output_ready = self.eval(tuple, boundary, plan_arena)?;
        }
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::catalog::{ColumnCatalog, ColumnDesc};
    use crate::expression::agg::AggKind;
    use crate::expression::ScalarExpression;
    use crate::planner::ExprRef;
    use crate::types::LogicalType;

    /// An `INTEGER` column read from `position` of the input.
    fn column(arena: &mut crate::planner::PlanArena, position: usize) -> ExprRef {
        let column = arena.alloc_column(ColumnCatalog::new(
            format!("c{position}"),
            true,
            ColumnDesc::new(LogicalType::Integer, None, false, None).unwrap(),
        ));
        arena.alloc_expression(ScalarExpression::column_expr(column, position))
    }

    fn window<'a>(
        retention: Retention,
        sort_fields: &'a [SortField],
        partition_by_len: usize,
        functions: Vec<Box<dyn WindowFunction>>,
    ) -> Window<'a> {
        Window {
            state: WindowState::default(),
            retention,
            sort_fields,
            partition_by_len,
            functions,
            input_exhausted: false,
            input: ExecNode::Dummy(Box::default()),
        }
    }

    fn tuple(values: &[i32]) -> TupleImpl {
        crate::types::tuple::Tuple::new(None, values.iter().copied().map(DataValue::from).collect())
            .into()
    }

    #[test]
    fn clear_restores_window_state_and_keeps_buffer_capacity() {
        let mut state = WindowState {
            buffered: Vec::with_capacity(8),
            pending: Some((tuple(&[2, 20]), Boundary::Peer)),
            sort_values: Vec::with_capacity(4),
            started: true,
            partition_rows: 5,
            peer_start: 3,
            peer_index: 2,
        };
        state.buffered.push((0, tuple(&[1, 10])));
        state.sort_values.push(DataValue::Int32(10));
        let buffered = (state.buffered.as_ptr(), state.buffered.capacity());
        let keys = (state.sort_values.as_ptr(), state.sort_values.capacity());
        for _ in 0..2 {
            state.clear();
            assert!(state.buffered.is_empty());
            assert!(state.pending.is_none());
            assert!(state.sort_values.is_empty());
            assert!(!state.started);
            assert_eq!(
                (state.partition_rows, state.peer_start, state.peer_index),
                (0, 0, 0)
            );
            assert_eq!(
                (state.buffered.as_ptr(), state.buffered.capacity()),
                buffered
            );
            assert_eq!(
                (state.sort_values.as_ptr(), state.sort_values.capacity()),
                keys
            );
        }
        state.buffered.push((0, tuple(&[3, 30])));
        state.sort_values.push(DataValue::Int32(30));
        assert_eq!(
            (state.buffered.as_ptr(), state.buffered.capacity()),
            buffered
        );
        assert_eq!(
            (state.sort_values.as_ptr(), state.sort_values.capacity()),
            keys
        );
    }

    #[test]
    fn row_materialization_streams_rows() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);
        let partition = column(&mut plan_arena, 0);
        let order = column(&mut plan_arena, 1);
        let sort_fields = [
            SortField::from(partition).asc(),
            SortField::from(order).asc(),
        ];
        let mut window = window(
            Retention::Row,
            &sort_fields,
            1,
            vec![
                function::new(
                    WindowFunctionKind::RowNumber,
                    Vec::new(),
                    LogicalType::Bigint,
                ),
                function::new(WindowFunctionKind::Rank, Vec::new(), LogicalType::Bigint),
            ],
        );
        for (value, expected) in [(10, [1_i64, 1]), (10, [2, 1]), (20, [3, 3])] {
            window.eval(tuple(&[1, value]), None, &plan_arena)?;
            let row = window.state.buffered.pop().unwrap().1;
            assert!(row.iter().skip(2).eq(&expected.map(DataValue::from)));
        }
        Ok(())
    }

    #[test]
    fn peer_materialization_waits_for_peer_boundary() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);
        let partition = column(&mut plan_arena, 0);
        let value = column(&mut plan_arena, 1);
        let sort_fields = [
            SortField::from(partition).asc(),
            SortField::from(value).asc(),
        ];
        let mut window = window(
            Retention::Peer,
            &sort_fields,
            1,
            vec![function::new(
                WindowFunctionKind::Aggregate(AggKind::Sum),
                vec![value],
                LogicalType::Integer,
            )],
        );
        window.eval(tuple(&[1, 10]), None, &plan_arena)?;
        window.eval(tuple(&[1, 10]), None, &plan_arena)?;
        window.eval(tuple(&[1, 20]), None, &plan_arena)?;
        assert_eq!(window.state.buffered.len(), 2);
        assert!(window.state.pending.is_some());
        Ok(())
    }

    #[test]
    fn partition_materialization_waits_for_partition_boundary() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);
        let partition = column(&mut plan_arena, 0);
        let value = column(&mut plan_arena, 1);
        let sort_fields = [SortField::from(partition).asc()];
        let mut window = window(
            Retention::Partition,
            &sort_fields,
            1,
            vec![function::new(
                WindowFunctionKind::Aggregate(AggKind::Sum),
                vec![value],
                LogicalType::Integer,
            )],
        );
        window.eval(tuple(&[1, 3]), None, &plan_arena)?;
        window.eval(tuple(&[1, 7]), None, &plan_arena)?;
        window.eval(tuple(&[2, 5]), None, &plan_arena)?;
        assert_eq!(window.state.buffered.len(), 2);
        assert!(window.state.pending.is_some());
        Ok(())
    }
}
// GRCOV_EXCL_STOP
