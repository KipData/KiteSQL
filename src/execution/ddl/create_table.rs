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
use crate::planner::operator::create_table::CreateTableOperator;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;

pub struct CreateTable<'a> {
    op: &'a CreateTableOperator,
}

impl<'a> WriteExecutor<'a> for CreateTable<'a> {
    type Input = &'a CreateTableOperator;

    fn into_executor<B: ExecBuilder>(
        op: Self::Input,
        _arena: &mut B,
        _plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        ExecNode::CreateTable(Box::new(CreateTable { op }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for CreateTable<'a> {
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
        let CreateTableOperator {
            table_name,
            columns,
            composite_unique_keys,
            indexes,
            checks,
            foreign_keys,
            if_not_exists,
        } = self.op;

        let mut decode = arena.decode_context();
        let (transaction, table_codec) = arena.transaction_codec_mut();
        let table = transaction
            .create_table(
                table_codec,
                plan_arena,
                table_name.clone(),
                columns.clone(),
                composite_unique_keys,
                indexes,
                *if_not_exists,
            )
            .await?;
        if let Some(mut table) = table {
            transaction.create_checks(table_codec, plan_arena, &mut table, checks)?;
            for foreign_key in foreign_keys {
                let (transaction, table_codec) = arena.transaction_codec_mut();
                let (update, _) = transaction
                    .create_foreign_key(
                        table_codec,
                        plan_arena,
                        &mut table,
                        foreign_key,
                        &mut decode,
                    )
                    .await?;
                if let Some(update) = update {
                    arena.push_ddl_apply(DDLApply::referenced_by(update));
                }
            }
            arena.push_ddl_apply(DDLApply::upsert_table(table, false));
        }

        arena.finish();
        Ok(())
    }
}
