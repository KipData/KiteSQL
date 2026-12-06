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
use crate::execution::{
    build_read, ExecBuilder, ExecContext, ExecNode, ExecutorNode, WriteExecutor,
};
use crate::planner::operator::insert::InsertOperator;
use crate::planner::LogicalPlan;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::index::Index;
use crate::types::tuple::{Tuple, TupleImpl};
use crate::types::tuple_builder::TupleBuilder;
use crate::types::value::DataValue;
use crate::types::LogicalType;
use std::mem;

pub struct Insert<'a> {
    table: &'a DmlTable,
    input: ExecNode<'a>,
    tuple: TupleImpl,
    done: bool,
    is_overwrite: bool,
    identity_zero_generates: bool,
}

impl<'a> WriteExecutor<'a> for Insert<'a> {
    type Input = (&'a InsertOperator, &'a LogicalPlan);

    fn into_executor<B: ExecBuilder>(
        (
            InsertOperator {
                table,
                is_overwrite,
                identity_zero_generates,
            },
            input_plan,
        ): Self::Input,
        arena: &mut B,
        plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let input = build_read(arena, plan_arena, input_plan);
        ExecNode::Insert(Box::new(Insert {
            table,
            input,
            tuple: TupleImpl::from(Tuple::new(None, Vec::with_capacity(table.columns_len))),
            done: false,
            is_overwrite: *is_overwrite,
            identity_zero_generates: *identity_zero_generates,
        }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for Insert<'a> {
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
        let Insert {
            table,
            input,
            tuple,
            is_overwrite,
            identity_zero_generates,
            ..
        } = self;
        if table.primary_key_indices.is_empty() {
            return Err(DatabaseError::not_null());
        }
        let mut inserted_count = 0;
        let identity = table
            .columns
            .iter()
            .position(|column| plan_arena.column(*column).is_identity());
        // The last identity value used, read on the first row; written back if it moved.
        let mut counter = None;
        let mut counter_moved = false;

        while input.next_tuple(arena, plan_arena).await? {
            tuple.clear();
            arena.result_mut().drain_values(|value| tuple.push(value));
            if identity.is_some() && counter.is_none() {
                let mut state = arena.local_state(plan_arena);
                let (transaction, table_codec) = state.transaction_codec();
                counter = Some(
                    transaction
                        .identity_counter(table_codec, table.table_id)
                        .await?
                        .unwrap_or(0),
                );
            }
            for (i, column) in table.columns.iter().enumerate() {
                let column = plan_arena.column(*column);
                let mut value =
                    mem::replace(&mut tuple[i], DataValue::Null).cast(column.datatype())?;
                if let (true, Some(counter)) = (identity == Some(i), counter.as_mut()) {
                    value = identity_value(
                        value,
                        column.datatype(),
                        *identity_zero_generates,
                        counter,
                        &mut counter_moved,
                    )?;
                }
                value.check_len(column.datatype())?;
                if value.is_null() && !column.nullable() {
                    return Err(DatabaseError::not_null_column(column.name().to_string()));
                }
                tuple[i] = value;
            }
            tuple.set_pk(Some(Tuple::primary_projection(
                &table.primary_key_indices,
                &*tuple,
            )));
            for (index_meta, exprs) in table.index_exprs.iter() {
                let index_meta = plan_arena.index(*index_meta);
                let tuple_id = tuple.pk().ok_or(DatabaseError::PrimaryKeyNotFound)?;
                arena.rewrite(exprs, plan_arena, Some(&*tuple))?;
                let mut state = arena.local_state(plan_arena);
                let (values, transaction, table_codec) = state.tuple_transaction_codec_mut();
                let index = Index::from_meta(index_meta, values);
                transaction
                    .add_index(table_codec, table.table_id, index, tuple_id)
                    .await?;
            }
            let mut state = arena.local_state(plan_arena);
            let (transaction, table_codec) = state.transaction_codec_mut();
            transaction
                .append_tuple(
                    table_codec,
                    table.table_id,
                    &*tuple,
                    &table.serializers,
                    *is_overwrite,
                )
                .await?;
            inserted_count += 1;
        }
        if let (true, Some(counter)) = (counter_moved, counter) {
            let mut state = arena.local_state(plan_arena);
            let (transaction, table_codec) = state.transaction_codec_mut();
            transaction
                .set_identity_counter(table_codec, table.table_id, counter)
                .await?;
        }
        arena.produce(TupleBuilder::build_result(inserted_count.to_string()).into());
        arena.resume();
        Ok(())
    }
}

/// The value to store in an identity column: NULL (or 0, when 0 generates) takes the next
/// counter value; an explicit value larger than the counter moves the counter up to it, so
/// generated values never collide with it and are never reused.
fn identity_value(
    value: DataValue,
    ty: &LogicalType,
    zero_generates: bool,
    counter: &mut i128,
    moved: &mut bool,
) -> Result<DataValue, DatabaseError> {
    let explicit = match &value {
        DataValue::Int8(v) => Some(*v as i128),
        DataValue::Int16(v) => Some(*v as i128),
        DataValue::Int32(v) => Some(*v as i128),
        DataValue::Int64(v) => Some(*v as i128),
        DataValue::UInt8(v) => Some(*v as i128),
        DataValue::UInt16(v) => Some(*v as i128),
        DataValue::UInt32(v) => Some(*v as i128),
        DataValue::UInt64(v) => Some(*v as i128),
        _ => None,
    };
    let generate = match explicit {
        Some(explicit) => zero_generates && explicit == 0,
        None => value.is_null(),
    };
    if !generate {
        if let Some(explicit) = explicit.filter(|explicit| *explicit > *counter) {
            *counter = explicit;
            *moved = true;
        }
        return Ok(value);
    }
    let next = counter.checked_add(1).ok_or(DatabaseError::OverFlow)?;
    *counter = next;
    *moved = true;
    let generated = match i64::try_from(next) {
        Ok(next) => DataValue::Int64(next),
        Err(_) => DataValue::UInt64(u64::try_from(next).map_err(|_| DatabaseError::OverFlow)?),
    };
    generated.cast(ty)
}
