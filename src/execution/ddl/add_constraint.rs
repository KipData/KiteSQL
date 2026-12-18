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

use super::visit_table_in_batches;
use crate::errors::DatabaseError;
use crate::execution::{DDLApply, ExecBuilder, ExecContext, ExecNode, ExecutorNode, WriteExecutor};
use crate::iter_ext::Itertools;
use crate::planner::operator::alter_table::add_constraint::AddConstraintOperator;
use crate::planner::operator::create_table::ConstraintDef;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::constraint::check_expr;

pub struct AddConstraint<'a> {
    op: &'a AddConstraintOperator,
}

impl<'a> WriteExecutor<'a> for AddConstraint<'a> {
    type Input = &'a AddConstraintOperator;

    fn into_executor<B: ExecBuilder>(
        op: Self::Input,
        _arena: &mut B,
        _plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        ExecNode::AddConstraint(Box::new(AddConstraint { op }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for AddConstraint<'a> {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        _arena: &mut ExecContext<'_, 'a, '_, T>,
        _plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        let AddConstraintOperator {
            table_id,
            constraint,
        } = self.op;
        let ConstraintDef::Check(check) = constraint;
        let table_catalog = arena
            .table_cache()
            .get(table_id)
            .ok_or(DatabaseError::TableNotFound)?;
        let serializers = table_catalog
            .columns()
            .map(|column| plan_arena.column(*column).datatype().serializable())
            .collect_vec();
        let pk_ty = table_catalog.primary_keys_type().clone();

        {
            let rows_arena: &ExecMetaArena<A> = plan_arena;
            let (transaction, table_codec) = arena.transaction_codec_mut();
            visit_table_in_batches(
                transaction,
                table_codec,
                *table_id,
                &pk_ty,
                &serializers,
                |tuple| check_expr(&check.name, check.expr, rows_arena, tuple),
            )
            .await?;
        }

        let mut decode = arena.decode_context();
        let (transaction, table_codec) = arena.transaction_codec_mut();
        let table = transaction
            .add_check(
                table_codec,
                plan_arena,
                table_catalog.name(),
                check,
                &mut decode,
            )
            .await?;
        arena.push_ddl_apply(DDLApply::upsert_table(table, false));

        arena.finish();
        Ok(())
    }
}
