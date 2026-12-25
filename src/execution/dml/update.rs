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

use crate::catalog::table::DmlTable;
use crate::errors::DatabaseError;
use crate::execution::dml::delete::read_row;
use crate::execution::dml::foreign_key::run_actions;
use crate::execution::dml::update_row;
use crate::execution::{
    build_read, ExecBuilder, ExecContext, ExecNode, ExecutorNode, WriteExecutor,
};
use crate::planner::operator::update::UpdateOperator;
use crate::planner::ExprRef;
use crate::planner::LogicalPlan;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::constraint::ForeignKeyAction;
use crate::types::tuple::TupleImpl;
use crate::types::tuple_builder::TupleBuilder;
use std::mem;

pub struct Update<'a> {
    table: &'a DmlTable,
    value_exprs: &'a [(usize, ExprRef)],
    input: ExecNode<'a>,
    done: bool,
}

impl<'a> WriteExecutor<'a> for Update<'a> {
    type Input = (&'a UpdateOperator, &'a LogicalPlan);

    fn into_executor<B: ExecBuilder>(
        (UpdateOperator { table, value_exprs }, input_plan): Self::Input,
        arena: &mut B,
        plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let input = build_read(arena, plan_arena, input_plan);
        ExecNode::Update(Box::new(Update {
            table,
            value_exprs,
            input,
            done: false,
        }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for Update<'a> {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        self.done = false;
        self.input.reset(arena, plan_arena).await
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        if mem::replace(&mut self.done, true) {
            arena.finish();
            return Ok(());
        }
        let Update {
            table,
            value_exprs,
            input,
            ..
        } = self;
        let mut updated_count = 0;
        let mut changes = Vec::with_capacity(value_exprs.len());
        let catalog = arena
            .table_cache()
            .get(&table.table_id)
            .ok_or(DatabaseError::TableNotFound)?;
        let table_cache = arena.table_cache();
        let has_cascades = catalog.referenced_by().iter().any(|reference| {
            table_cache
                .get(&reference.table_id)
                .and_then(|child| child.foreign_key(reference.constraint_id))
                .is_some_and(|foreign_key| foreign_key.on_update != ForeignKeyAction::Restrict)
        });
        let mut cascaded = Vec::new();
        let mut set_tables = Vec::new();
        let mut row = TupleImpl::default();

        while input.next_tuple(arena, plan_arena).await? {
            let mut tuple = arena.take_tuple();
            let Some(tuple_id) = tuple.pk() else {
                continue;
            };
            if has_cascades && !read_row(arena, catalog, tuple_id, &mut row).await? {
                continue;
            }

            for (position, expr) in value_exprs.iter() {
                let value = plan_arena
                    .expression(*expr)
                    .eval(plan_arena, Some(&tuple))?;
                changes.push((*position, value.into_owned()));
            }
            // A joined update reads joined columns after the target row; only the row is written.
            if tuple.len() > table.columns.len() {
                let TupleImpl::Tuple(row) = &mut tuple else {
                    unreachable!("joined UPDATE input is flattened by its projection");
                };
                row.values.truncate(table.columns.len());
            }
            let target = if has_cascades { &mut row } else { &mut tuple };
            update_row(
                arena,
                plan_arena,
                table,
                catalog,
                target,
                &mut changes,
                &mut cascaded,
            )
            .await?;
            run_actions(
                arena,
                plan_arena,
                &mut cascaded,
                &mut set_tables,
                &mut changes,
                &mut row,
            )
            .await?;
            updated_count += 1;
        }
        arena.produce(TupleBuilder::build_result(updated_count.to_string()).into());
        arena.resume();
        Ok(())
    }
}
