// GRCOV_EXCL_START
#[cfg(test)]
use crate::planner::PlanArena;
// GRCOV_EXCL_STOP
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
#[cfg(feature = "spill")]
use crate::execution::spill::{SpillReader, SpillVec};
use crate::execution::{
    build_read, ExecBuilder, ExecContext, ExecNode, ExecutorNode, ReadExecutor,
};
use crate::planner::operator::recursive_cte::RecursiveScanOperator;
use crate::planner::LogicalPlan;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::tuple::TupleImpl;
use std::mem;

pub(crate) enum RecursiveInput {
    One {
        tuple: TupleImpl,
        emitted: bool,
    },
    #[cfg(feature = "spill")]
    Many(SpillReader<TupleImpl>),
    #[cfg(not(feature = "spill"))]
    Many {
        rows: Vec<TupleImpl>,
        position: usize,
    },
}

impl Iterator for RecursiveInput {
    type Item = Result<TupleImpl, DatabaseError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::One { tuple, emitted } => {
                if *emitted {
                    None
                } else {
                    *emitted = true;
                    Some(Ok(tuple.clone()))
                }
            }
            #[cfg(feature = "spill")]
            Self::Many(rows) => rows.next(),
            #[cfg(not(feature = "spill"))]
            Self::Many { rows, position } => {
                let row = rows.get(*position).cloned();
                *position += usize::from(row.is_some());
                row.map(Ok)
            }
        }
    }
}

impl RecursiveInput {
    fn reset(&mut self) -> Result<(), DatabaseError> {
        match self {
            Self::One { emitted, .. } => *emitted = false,
            #[cfg(feature = "spill")]
            Self::Many(rows) => rows.reset()?,
            #[cfg(not(feature = "spill"))]
            Self::Many { position, .. } => *position = 0,
        }
        Ok(())
    }
}

#[derive(Default)]
enum RecursiveRows {
    #[default]
    Empty,
    One {
        tuple: TupleImpl,
        output_done: bool,
    },
    #[cfg(feature = "spill")]
    Writing(SpillVec<'static, TupleImpl>),
    #[cfg(feature = "spill")]
    Reading(SpillReader<TupleImpl>),
    #[cfg(not(feature = "spill"))]
    Writing(Vec<TupleImpl>),
    #[cfg(not(feature = "spill"))]
    Reading {
        rows: Vec<TupleImpl>,
        output_index: usize,
    },
}

impl RecursiveRows {
    fn push(&mut self, tuple: TupleImpl) -> Result<(), DatabaseError> {
        match self {
            Self::Empty => {
                *self = Self::One {
                    tuple,
                    output_done: false,
                };
            }
            Self::One {
                tuple: first,
                output_done: false,
            } => {
                let first = mem::take(first);
                #[cfg(feature = "spill")]
                {
                    let mut rows = SpillVec::new();
                    let _ = rows.push(first)?;
                    let _ = rows.push(tuple)?;
                    *self = Self::Writing(rows);
                }
                #[cfg(not(feature = "spill"))]
                {
                    *self = Self::Writing(vec![first, tuple]);
                }
            }
            #[cfg(feature = "spill")]
            Self::Writing(rows) => {
                let _ = rows.push(tuple)?;
            }
            #[cfg(not(feature = "spill"))]
            Self::Writing(rows) => rows.push(tuple),
            #[cfg(feature = "spill")]
            Self::One { .. } | Self::Reading(_) => {
                unreachable!("cannot append to a finished recursive generation")
            }
            #[cfg(not(feature = "spill"))]
            Self::One { .. } | Self::Reading { .. } => {
                unreachable!("cannot append to a finished recursive generation")
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<Self, DatabaseError> {
        match self {
            #[cfg(feature = "spill")]
            Self::Writing(mut rows) => {
                let _ = rows.flush()?;
                Ok(Self::Reading(rows.into_iter()))
            }
            #[cfg(not(feature = "spill"))]
            Self::Writing(rows) => Ok(Self::Reading {
                rows,
                output_index: 0,
            }),
            rows => Ok(rows),
        }
    }

    fn next_output(&mut self) -> Result<Option<TupleImpl>, DatabaseError> {
        match self {
            Self::Empty => Ok(None),
            Self::One { tuple, output_done } => {
                if *output_done {
                    return Ok(None);
                }
                *output_done = true;
                Ok(Some(tuple.clone()))
            }
            #[cfg(feature = "spill")]
            Self::Reading(reader) => reader.next().transpose(),
            #[cfg(not(feature = "spill"))]
            Self::Reading { rows, output_index } => {
                let tuple = rows.get(*output_index).cloned();
                *output_index += usize::from(tuple.is_some());
                Ok(tuple)
            }
            Self::Writing(_) => unreachable!("recursive generation must be finished first"),
        }
    }

    fn into_input(self) -> Result<Option<RecursiveInput>, DatabaseError> {
        match self {
            Self::Empty => Ok(None),
            Self::One { tuple, .. } => Ok(Some(RecursiveInput::One {
                tuple,
                emitted: false,
            })),
            #[cfg(feature = "spill")]
            Self::Reading(mut reader) => {
                reader.reset()?;
                Ok(Some(RecursiveInput::Many(reader)))
            }
            #[cfg(not(feature = "spill"))]
            Self::Reading { rows, .. } => Ok(Some(RecursiveInput::Many { rows, position: 0 })),
            Self::Writing(_) => unreachable!("recursive generation must be finished first"),
        }
    }
}

enum RecursivePhase {
    Anchor,
    Output,
    Recursive,
}

pub struct RecursiveCte<'a> {
    recursive_plan: &'a LogicalPlan,
    anchor_input: ExecNode<'a>,
    // Iterator slots below this mark belong to the rest of the tree; the step owns the tail.
    iter_mark: usize,
    recursive_root: Option<ExecNode<'a>>,
    working: RecursiveRows,
    next: RecursiveRows,
    phase: RecursivePhase,
    depth: usize,
}

#[maybe_async]
impl<'a> RecursiveCte<'a> {
    fn new(anchor_input: ExecNode<'a>, recursive_plan: &'a LogicalPlan) -> Self {
        Self {
            recursive_plan,
            anchor_input,
            iter_mark: 0,
            recursive_root: None,
            working: RecursiveRows::default(),
            next: RecursiveRows::default(),
            phase: RecursivePhase::Anchor,
            depth: 0,
        }
    }

    async fn start_recursive<T: StorageTransaction + 'a, A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<bool, DatabaseError> {
        let Some(input) = mem::take(&mut self.working).into_input()? else {
            return Ok(false);
        };
        self.depth += 1;
        if let Some(max) = arena
            .cte_max_recursion_depth()
            .filter(|max| self.depth > *max)
        {
            return Err(DatabaseError::RecursionTooDeep(max));
        }

        self.iter_mark = arena.iter_len();
        arena.set_recursive_input(input);
        self.recursive_root = Some(build_read(arena, plan_arena, self.recursive_plan));
        Ok(true)
    }
}

impl<'a> ReadExecutor<'a> for RecursiveCte<'a> {
    type Input = (&'a LogicalPlan, &'a LogicalPlan);

    fn into_executor<B: ExecBuilder>(
        (anchor_plan, recursive_plan): Self::Input,
        arena: &mut B,
        plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let anchor_input = build_read(arena, plan_arena, anchor_plan);
        ExecNode::RecursiveCte(Box::new(Self::new(anchor_input, recursive_plan)))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for RecursiveCte<'a> {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        self.working = RecursiveRows::default();
        self.next = RecursiveRows::default();
        self.phase = RecursivePhase::Anchor;
        self.depth = 0;
        if self.recursive_root.take().is_some() {
            arena.truncate_iters(self.iter_mark);
        }
        self.anchor_input.reset(arena, plan_arena).await
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        loop {
            match self.phase {
                RecursivePhase::Anchor => {
                    while self.anchor_input.next_tuple(arena, plan_arena).await? {
                        self.next.push(arena.take_tuple())?;
                    }
                    self.working = mem::take(&mut self.next).finish()?;
                    self.phase = RecursivePhase::Output;
                }
                RecursivePhase::Output => {
                    if let Some(tuple) = self.working.next_output()? {
                        arena.produce(tuple);
                        return Ok(());
                    }
                    if !self.start_recursive(arena, plan_arena).await? {
                        arena.finish();
                        return Ok(());
                    }
                    self.phase = RecursivePhase::Recursive;
                }
                RecursivePhase::Recursive => {
                    let root = self
                        .recursive_root
                        .as_mut()
                        .expect("recursive step is built before it runs");
                    while root.next_tuple(arena, plan_arena).await? {
                        self.next.push(arena.take_tuple())?;
                    }
                    self.recursive_root = None;
                    arena.truncate_iters(self.iter_mark);
                    self.working = mem::take(&mut self.next).finish()?;
                    self.phase = RecursivePhase::Output;
                }
            }
        }
    }
}

pub struct RecursiveScan {
    input: RecursiveInput,
}

impl<'a> ReadExecutor<'a> for RecursiveScan {
    type Input = &'a RecursiveScanOperator;

    fn into_executor<B: ExecBuilder>(
        _input: Self::Input,
        arena: &mut B,
        _plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let input = arena.take_recursive_input();
        ExecNode::RecursiveScan(Box::new(Self { input }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for RecursiveScan {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        _arena: &mut ExecContext<'_, 'a, '_, T>,
        _plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        self.input.reset()
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        _plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        match self.input.next().transpose()? {
            Some(tuple) => arena.produce(tuple),
            None => arena.finish(),
        }
        Ok(())
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::catalog::{ColumnCatalog, ColumnDesc};
    use crate::execution::{execute_input, try_collect};
    use crate::expression::{BinaryOperator, ScalarExpression};
    use crate::planner::operator::filter::FilterOperator;
    use crate::planner::operator::project::ProjectOperator;
    use crate::planner::operator::recursive_cte::RecursiveScanOperator;
    use crate::planner::operator::values::ValuesOperator;
    use crate::planner::operator::Operator;
    use crate::planner::test::PlanArenaTestExt;
    use crate::planner::Childrens;
    use crate::planner::LogicalPlan;
    use crate::storage::{Storage, TableCache};
    use crate::types::evaluator::binary_create;
    use crate::types::value::DataValue;
    use crate::types::LogicalType;
    use std::borrow::Cow;

    #[cfg(feature = "spill")]
    #[test]
    fn spilled_generation_is_written_once_and_replayed_for_scan() -> Result<(), DatabaseError> {
        let expected = (0..1100)
            .map(|value| {
                TupleImpl::from(crate::types::tuple::Tuple::new(
                    None,
                    vec![DataValue::Int32(value)],
                ))
            })
            .collect::<Vec<_>>();
        let mut rows = RecursiveRows::default();
        for tuple in expected.iter().cloned() {
            rows.push(tuple)?;
        }

        let mut working = rows.finish()?;
        assert!(matches!(&working, RecursiveRows::Reading(_)));
        let mut output = Vec::new();
        while let Some(tuple) = working.next_output()? {
            output.push(tuple);
        }
        assert_eq!(output, expected);

        let scan = working.into_input()?.unwrap();
        assert_eq!(scan.collect::<Result<Vec<_>, _>>()?, expected);
        Ok(())
    }

    #[cfg(not(feature = "spill"))]
    #[test]
    fn memory_generation_is_replayed_for_scan() -> Result<(), DatabaseError> {
        let expected = (0..3)
            .map(|value| {
                TupleImpl::from(crate::types::tuple::Tuple::new(
                    None,
                    vec![DataValue::Int32(value)],
                ))
            })
            .collect::<Vec<_>>();
        let mut rows = RecursiveRows::default();
        for tuple in expected.iter().cloned() {
            rows.push(tuple)?;
        }

        let mut working = rows.finish()?;
        assert!(matches!(&working, RecursiveRows::Reading { .. }));
        let mut output = Vec::new();
        while let Some(tuple) = working.next_output()? {
            output.push(tuple);
        }
        assert_eq!(output, expected);

        let scan = working.into_input()?.unwrap();
        assert_eq!(scan.collect::<Result<Vec<_>, _>>()?, expected);
        Ok(())
    }

    #[test]
    fn empty_generation_has_no_recursive_input() -> Result<(), DatabaseError> {
        let rows = RecursiveRows::default();
        let working = rows.finish()?;
        assert!(working.into_input()?.is_none());
        Ok(())
    }

    #[test]
    async fn recursive_cte_replays_each_generation() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);
        let column = plan_arena.alloc_column(ColumnCatalog::new(
            "value".to_string(),
            true,
            ColumnDesc::new(LogicalType::Integer, None, false, None).unwrap(),
        ));
        let schema_ref = vec![column];
        let anchor = LogicalPlan::new(
            Operator::Values(ValuesOperator::new(
                plan_arena.alloc_expression_rows(&[vec![DataValue::Int32(1)]]),
                1,
                schema_ref.clone(),
            )),
            Childrens::None,
        );
        let scan = LogicalPlan::new(
            Operator::RecursiveScan(RecursiveScanOperator { schema_ref }),
            Childrens::None,
        );
        let filter_left = plan_arena.alloc_expression(ScalarExpression::column_expr(column, 0));
        let filter_right = plan_arena.alloc_expression(DataValue::Int32(3).into());
        let filter_expr = plan_arena.alloc_expression(ScalarExpression::Binary {
            op: BinaryOperator::Lt,
            left_expr: filter_left,
            right_expr: filter_right,
            evaluator: Some(binary_create(
                Cow::Owned(LogicalType::Integer),
                BinaryOperator::Lt,
            )?),
            ty: LogicalType::Boolean,
        });
        let filter = FilterOperator::build(filter_expr, scan, false);
        let project_left = plan_arena.alloc_expression(ScalarExpression::column_expr(column, 0));
        let project_right = plan_arena.alloc_expression(DataValue::Int32(1).into());
        let project_expr = plan_arena.alloc_expression(ScalarExpression::Binary {
            op: BinaryOperator::Plus,
            left_expr: project_left,
            right_expr: project_right,
            evaluator: Some(binary_create(
                Cow::Owned(LogicalType::Integer),
                BinaryOperator::Plus,
            )?),
            ty: LogicalType::Integer,
        });
        let recursive = LogicalPlan::new(
            Operator::Project(ProjectOperator::new(vec![project_expr])),
            Childrens::Only(Box::new(filter)),
        );

        let storage = crate::storage::new_test_storage().await;
        let transaction = storage.transaction()?;
        let table_cache = TableCache::default();
        let tuples = try_collect(execute_input::<_, RecursiveCte<'_>>(
            (&anchor, &recursive),
            &table_cache,
            plan_arena,
            &transaction,
        ))
        .await?;

        assert_eq!(
            tuples
                .into_iter()
                .flat_map(|mut tuple| tuple.take_values())
                .collect::<Vec<_>>(),
            vec![
                DataValue::Int32(1),
                DataValue::Int32(2),
                DataValue::Int32(3),
            ]
        );
        Ok(())
    }
}
// GRCOV_EXCL_STOP
