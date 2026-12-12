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
use crate::execution::{ExecBuilder, ExecContext, ExecNode, ExecutorNode, ReadExecutor};
use crate::planner::LogicalPlan;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::value::{DataValue, Utf8Type};
use crate::types::visitor::TypeVisitorRef;
use crate::types::CharLengthUnits;

pub struct Explain<'a> {
    type_visitor: TypeVisitorRef,
    plan: &'a LogicalPlan,
    emitted: bool,
}

impl<'a> ReadExecutor<'a> for Explain<'a> {
    type Input = (TypeVisitorRef, &'a LogicalPlan);

    fn into_executor<B: ExecBuilder>(
        (type_visitor, plan): Self::Input,
        _arena: &mut B,
        _plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        ExecNode::Explain(Box::new(Explain {
            type_visitor,
            plan,
            emitted: false,
        }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for Explain<'a> {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        _arena: &mut ExecContext<'_, 'a, '_, T>,
        _plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        self.emitted = false;
        Ok(())
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        if self.emitted {
            arena.finish();
            return Ok(());
        }

        let plan = self.plan.explain(plan_arena, &*self.type_visitor, 0);
        let output = arena.output_tuple_mut();
        output.pk = None;
        output.values.clear();
        output.values.push(DataValue::Utf8 {
            value: plan.into(),
            ty: Utf8Type::Variable(None),
            unit: CharLengthUnits::Characters,
        });

        self.emitted = true;
        arena.resume();
        Ok(())
    }
}
