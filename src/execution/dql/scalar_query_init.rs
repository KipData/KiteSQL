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
use crate::expression::ScalarExpression;
use crate::planner::operator::scalar_query_init::ScalarQueryInitOperator;
use crate::planner::ExecMetaArena;
use crate::planner::{ExprRef, LogicalPlan, MetaArena, ScalarQueryRef};
use crate::storage::StorageTransaction;
use crate::types::tuple::TupleImpl;
use crate::types::value::DataValue;

enum ScalarQueryInitState {
    Initialize,
    ReadInput,
    ReadOuter,
    EvaluateOuter,
    Finished,
}

pub struct ScalarQueryInit<'a> {
    input: ExecNode<'a>,
    reference: ScalarQueryRef,
    state: ScalarQueryInitState,
    param_bindings: &'a [(ScalarQueryRef, ExprRef)],
    scratch_tuple: TupleImpl,

    init: ExecNode<'a>,
}

#[maybe_async]
impl<'a> ScalarQueryInit<'a> {
    async fn evaluate_init<T: StorageTransaction + 'a, A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        let mut value = DataValue::Null;
        if self.init.next_tuple(arena, plan_arena).await? {
            std::mem::swap(&mut value, &mut arena.result_mut()[0]);
        }
        if self.init.next_tuple(arena, plan_arena).await? {
            return Err(DatabaseError::InvalidValue(
                "scalar subquery returned more than one row".into(),
            ));
        }
        plan_arena.set_init_value(self.reference, value);
        Ok(())
    }

    pub(crate) fn build<B: ExecBuilder>(
        op: &'a ScalarQueryInitOperator,
        input: ExecNode<'a>,
        init_plan: &'a LogicalPlan,
        arena: &mut B,
        plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let init = build_read(arena, plan_arena, init_plan);
        ExecNode::ScalarQueryInit(Box::new(Self {
            input,
            init,
            reference: op.reference(plan_arena),
            state: if matches!(
                plan_arena.expression(op.value),
                ScalarExpression::OuterValue { .. }
            ) {
                ScalarQueryInitState::ReadOuter
            } else {
                ScalarQueryInitState::Initialize
            },
            param_bindings: &op.param_bindings,
            scratch_tuple: TupleImpl::default(),
        }))
    }
}

impl<'a> ReadExecutor<'a> for ScalarQueryInit<'a> {
    type Input = (
        &'a ScalarQueryInitOperator,
        &'a LogicalPlan,
        &'a LogicalPlan,
    );

    fn into_executor<B: ExecBuilder>(
        (op, input, init): Self::Input,
        arena: &mut B,
        plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let input = build_read(arena, plan_arena, input);
        Self::build(op, input, init, arena, plan_arena)
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for ScalarQueryInit<'a> {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        self.state = if self.reference.is_outer_value {
            ScalarQueryInitState::ReadOuter
        } else {
            ScalarQueryInitState::Initialize
        };
        self.scratch_tuple.output_mut().clear();
        self.input.reset(arena, plan_arena).await
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        loop {
            match self.state {
                ScalarQueryInitState::Initialize => {
                    if plan_arena.init_value(self.reference).is_none() {
                        self.init.reset(arena, plan_arena).await?;
                        self.evaluate_init(arena, plan_arena).await?;
                    }
                    self.state = ScalarQueryInitState::ReadInput;
                }
                ScalarQueryInitState::ReadInput => {
                    if !self.input.next_tuple(arena, plan_arena).await? {
                        self.state = ScalarQueryInitState::Finished;
                    }
                    return Ok(());
                }
                ScalarQueryInitState::ReadOuter => {
                    if !self.input.next_tuple(arena, plan_arena).await? {
                        self.state = ScalarQueryInitState::Finished;
                        return Ok(());
                    }
                    // Preserve the outer row and lend the previous subquery buffer to the arena.
                    std::mem::swap(arena.result_mut(), &mut self.scratch_tuple);
                    for (reference, expr) in self.param_bindings {
                        let value = plan_arena
                            .expression(*expr)
                            .eval(plan_arena, Some(&self.scratch_tuple))?
                            .into_owned();
                        plan_arena.set_init_value(*reference, value);
                    }
                    self.state = ScalarQueryInitState::EvaluateOuter;
                }
                ScalarQueryInitState::EvaluateOuter => {
                    self.init.reset(arena, plan_arena).await?;
                    self.evaluate_init(arena, plan_arena).await?;
                    std::mem::swap(arena.result_mut(), &mut self.scratch_tuple);
                    self.state = ScalarQueryInitState::ReadOuter;
                    arena.resume();
                    return Ok(());
                }
                ScalarQueryInitState::Finished => {
                    arena.finish();
                    return Ok(());
                }
            }
        }
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::catalog::{ColumnCatalog, ColumnDesc};
    use crate::execution::ExecArena;
    use crate::expression::ScalarExpression;
    use crate::planner::operator::scalar_subquery::ScalarSubqueryOperator;
    use crate::planner::operator::values::ValuesOperator;
    use crate::planner::operator::Operator;
    use crate::planner::{Childrens, ExecMetaArena, PlanArena, TableArenaCell};
    use crate::storage::{Storage, TableCache};
    use crate::types::LogicalType;

    #[test]
    async fn scalar_init_shared_slot_caches_null_and_checks_cardinality(
    ) -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let transaction = storage.transaction()?;
        let tables = TableCache::default();
        let cache = &tables;
        for (value, row_count) in [
            (DataValue::Null, 1),
            (DataValue::Int32(7), 1),
            (DataValue::Int32(7), 2),
        ] {
            let table_arena = TableArenaCell::default();
            let mut metadata = PlanArena::new(&table_arena);
            let reference = metadata.alloc_scalar_query_ref(false);
            let column = metadata.alloc_column(ColumnCatalog::new(
                "v".into(),
                true,
                ColumnDesc::new(LogicalType::Integer, None, false, None)?,
            ));
            let expr = metadata.alloc_expression(ScalarExpression::Constant(value.clone()));
            let marker = metadata.alloc_expression(ScalarExpression::InitValue {
                id: reference,
                ty: LogicalType::Integer,
            });
            let make_init = |rows| {
                ScalarSubqueryOperator::build(LogicalPlan::new(
                    Operator::Values(ValuesOperator::new(vec![expr; rows], rows, vec![column])),
                    Childrens::None,
                ))
            };
            let mut first = ScalarQueryInitOperator::build(
                LogicalPlan::new(Operator::Dummy, Childrens::None),
                make_init(row_count),
                marker,
                Vec::new(),
            );
            // This duplicate would error if executed, making cache reuse observable even for NULL.
            let mut duplicate = ScalarQueryInitOperator::build(
                LogicalPlan::new(Operator::Dummy, Childrens::None),
                make_init(2),
                marker,
                Vec::new(),
            );
            first.populate_output_schema_recursive(&mut metadata);
            duplicate.populate_output_schema_recursive(&mut metadata);
            let mut exec_buffer = crate::execution::ExecBuffer::default();
            let functions = (
                &Default::default(),
                &Default::default(),
                &Default::default(),
            );
            let mut exec_arena = ExecArena::new(cache, functions, &transaction);
            let mut arena = crate::execution::ExecContext::new(&mut exec_buffer, &mut exec_arena);
            let mut first_root = build_read(&mut arena, &metadata, &first);
            let mut duplicate_root = build_read(&mut arena, &metadata, &duplicate);
            let mut view = ExecMetaArena::new(metadata);
            if row_count == 2 {
                assert!(first_root.next_tuple(&mut arena, &mut view).await.is_err());
                assert_eq!(view.init_value(reference), None);
            } else {
                assert!(first_root.next_tuple(&mut arena, &mut view).await?);
                assert_eq!(view.init_value(reference), Some(&value));
                assert!(duplicate_root.next_tuple(&mut arena, &mut view).await?);
                assert!(!duplicate_root.next_tuple(&mut arena, &mut view).await?);
            }
        }
        Ok(())
    }
}
// GRCOV_EXCL_STOP
