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
use crate::execution::dml::foreign_key::{check_children, check_parents};
use crate::execution::{
    build_read, ExecBuilder, ExecContext, ExecNode, ExecutorNode, WriteExecutor,
};
use crate::planner::operator::update::UpdateOperator;
use crate::planner::ExprRef;
use crate::planner::LogicalPlan;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::constraint::CheckConstraint;
use crate::types::index::Index;
use crate::types::tuple::{Input, Tuple, TupleImpl};
use crate::types::tuple_builder::TupleBuilder;
use crate::types::value::DataValue;
use std::borrow::Cow;
use std::mem;

pub struct Update<'a> {
    table: &'a DmlTable,
    value_exprs: &'a [(usize, ExprRef)],
    input: ExecNode<'a>,
    done: bool,
}

struct UpdatedRow<'a> {
    row: &'a TupleImpl,
    value_exprs: &'a [(usize, ExprRef)],
    values: &'a [DataValue],
}

impl Input for UpdatedRow<'_> {
    fn width(&self) -> usize {
        Input::width(self.row)
    }

    fn column(&self, position: usize) -> Cow<'_, DataValue> {
        match self
            .value_exprs
            .iter()
            .position(|(updated, _)| *updated == position)
        {
            Some(index) => Cow::Borrowed(&self.values[index]),
            None => Input::column(self.row, position),
        }
    }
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
        let mut values = Vec::with_capacity(value_exprs.len());
        let catalog = arena
            .table_cache()
            .get(&table.table_id)
            .ok_or(DatabaseError::TableNotFound)?;

        while input.next_tuple(arena, plan_arena).await? {
            let mut is_overwrite = true;

            let mut tuple = arena.take_tuple();
            let Some(old_pk) = tuple.pk().cloned() else {
                continue;
            };

            // Evaluate and validate against the old row before removing any index entries.
            for (position, expr) in value_exprs.iter() {
                let value = plan_arena
                    .expression(*expr)
                    .eval(plan_arena, Some(&tuple))?;
                let column = plan_arena.column(table.columns[*position]);
                if value.is_null() && (!column.nullable() || column.desc().is_primary()) {
                    return Err(DatabaseError::not_null_column(column.name().to_string()));
                }
                values.push(value.into_owned());
            }
            let new_row = UpdatedRow {
                row: &tuple,
                value_exprs,
                values: &values,
            };
            CheckConstraint::check_row(&table.checks, plan_arena, &new_row)?;
            // Only the foreign keys and references the updated columns take part in are checked.
            let is_updated = |position| value_exprs.iter().any(|(updated, _)| *updated == position);
            check_parents(
                arena,
                plan_arena,
                catalog,
                catalog.foreign_keys_reading(is_updated),
                &new_row,
            )
            .await?;
            check_children(
                arena,
                plan_arena,
                catalog,
                catalog.referenced_by_reading(is_updated, plan_arena),
                &tuple,
                Some(&new_row),
            )
            .await?;
            // A joined update reads joined columns after the target row; only the row is written.
            if tuple.len() > table.columns.len() {
                let TupleImpl::Tuple(row) = &mut tuple else {
                    unreachable!("joined UPDATE input is flattened by its projection");
                };
                row.values.truncate(table.columns.len());
            }

            for (index_meta, exprs) in table.index_exprs.iter() {
                let index_meta = plan_arena.index(*index_meta);
                arena.rewrite(exprs, plan_arena, Some(&tuple))?;
                let mut state = arena.local_state(plan_arena);
                let (values, transaction, table_codec) = state.tuple_transaction_codec_mut();
                let old_index = Index::from_meta(index_meta, values);
                transaction
                    .del_index(table_codec, table.table_id, &old_index, &old_pk)
                    .await?;
            }
            for ((position, _), value) in value_exprs.iter().zip(values.drain(..)) {
                tuple[*position] = value;
            }

            let new_pk = Tuple::primary_projection(&table.primary_key_indices, &tuple);
            let primary_key_changed = new_pk != old_pk;
            if primary_key_changed {
                let mut state = arena.local_state(plan_arena);
                let (transaction, table_codec) = state.transaction_codec_mut();
                transaction
                    .remove_tuple(table_codec, table.table_id, &old_pk)
                    .await?;
                is_overwrite = false;
            }

            for (index_meta, exprs) in table.index_exprs.iter() {
                let index_meta = plan_arena.index(*index_meta);
                arena.rewrite(exprs, plan_arena, Some(&tuple))?;
                let mut state = arena.local_state(plan_arena);
                let (values, transaction, table_codec) = state.tuple_transaction_codec_mut();
                let new_index = Index::from_meta(index_meta, values);
                transaction
                    .add_index(table_codec, table.table_id, new_index, &new_pk)
                    .await?;
            }

            tuple.set_pk(Some(new_pk));
            let mut state = arena.local_state(plan_arena);
            let (transaction, table_codec) = state.transaction_codec_mut();
            let stamp = if is_overwrite { 0 } else { table_codec.stamp() };
            table_codec
                .with_stamp(stamp, async |table_codec| {
                    transaction
                        .append_tuple(
                            table_codec,
                            table.table_id,
                            &tuple,
                            &table.serializers,
                            is_overwrite,
                        )
                        .await
                })
                .await?;
            updated_count += 1;
        }
        arena.produce(TupleBuilder::build_result(updated_count.to_string()).into());
        arena.resume();
        Ok(())
    }
}
