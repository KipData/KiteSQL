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
use crate::execution::{DDLApply, ExecBuilder, ExecContext, ExecNode, ExecutorNode, WriteExecutor};
use crate::planner::operator::alter_table::drop_constraint::DropConstraintOperator;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;

pub struct DropConstraint<'a> {
    op: &'a DropConstraintOperator,
}

impl<'a> WriteExecutor<'a> for DropConstraint<'a> {
    type Input = &'a DropConstraintOperator;

    fn into_executor<B: ExecBuilder>(
        op: Self::Input,
        _arena: &mut B,
        _plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        ExecNode::DropConstraint(Box::new(DropConstraint { op }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for DropConstraint<'a> {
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
        let DropConstraintOperator {
            table_id,
            constraint_name,
            if_exists,
        } = self.op;
        let table_catalog = arena
            .table_cache()
            .get(table_id)
            .ok_or(DatabaseError::TableNotFound)?;

        let mut decode = arena.decode_context();
        let (transaction, table_codec) = arena.transaction_codec_mut();
        let table = transaction
            .drop_constraint(
                table_codec,
                plan_arena,
                table_catalog.name(),
                constraint_name,
                &mut decode,
            )
            .await?;
        match table {
            Some((table, update)) => {
                arena.push_ddl_apply(DDLApply::upsert_table(table, false));
                if let Some(update) = update {
                    arena.push_ddl_apply(DDLApply::referenced_by(update));
                }
            }
            None if *if_exists => (),
            None => {
                return Err(DatabaseError::InvalidValue(format!(
                    "constraint `{constraint_name}` of table `{}` does not exist",
                    table_catalog.name()
                )))
            }
        }

        arena.finish();
        Ok(())
    }
}
