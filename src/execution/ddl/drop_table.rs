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
use crate::planner::operator::drop_table::DropTableOperator;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;

pub struct DropTable<'a> {
    op: &'a DropTableOperator,
}

impl<'a> WriteExecutor<'a> for DropTable<'a> {
    type Input = &'a DropTableOperator;

    fn into_executor<B: ExecBuilder>(
        op: Self::Input,
        _arena: &mut B,
        _plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        ExecNode::DropTable(Box::new(DropTable { op }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for DropTable<'a> {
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
        let DropTableOperator {
            table_name,
            if_exists,
        } = self.op;

        let mut decode = arena.decode_context();
        let (transaction, table_codec) = arena.transaction_codec_mut();
        if let Some(updates) = transaction
            .drop_table(
                table_codec,
                plan_arena,
                table_name.clone(),
                *if_exists,
                &mut decode,
            )
            .await?
        {
            arena.push_ddl_apply(DDLApply::DropTable {
                name: table_name.clone(),
            });
            for update in updates {
                arena.push_ddl_apply(DDLApply::referenced_by(update));
            }
        }

        arena.finish();
        Ok(())
    }
}
