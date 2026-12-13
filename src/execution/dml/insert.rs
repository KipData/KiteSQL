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
use crate::catalog::{ColumnRef, TableId};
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
        let mut identity = Identity::load(
            arena,
            plan_arena,
            table.table_id,
            &table.columns,
            *identity_zero_generates,
        )
        .await?;

        while input.next_tuple(arena, plan_arena).await? {
            tuple.clear();
            arena.result_mut().drain_values(|value| tuple.push(value));
            if let Some(identity) = identity.as_mut() {
                identity.fill_row(tuple)?;
            }
            for (i, column) in table.columns.iter().enumerate() {
                let column = plan_arena.column(*column);
                let value = mem::replace(&mut tuple[i], DataValue::Null).cast(column.datatype())?;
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
        Identity::save(identity, arena, plan_arena).await?;
        arena.produce(TupleBuilder::build_result(inserted_count.to_string()).into());
        arena.resume();
        Ok(())
    }
}

pub(crate) struct Identity {
    table_id: TableId,
    position: usize,
    ty: LogicalType,
    zero_generates: bool,
    last: i64,
    moved: bool,
}

#[maybe_async]
impl Identity {
    pub(crate) async fn load<'a, T: StorageTransaction + 'a>(
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &(dyn MetaArena + 'a),
        table_id: TableId,
        columns: &[ColumnRef],
        zero_generates: bool,
    ) -> Result<Option<Self>, DatabaseError> {
        let Some((position, ty)) = columns
            .iter()
            .map(|column| plan_arena.column(*column))
            .enumerate()
            .find(|(_, column)| column.is_identity())
            .map(|(position, column)| (position, column.datatype().clone()))
        else {
            return Ok(None);
        };
        let mut state = arena.local_state(plan_arena);
        let (transaction, table_codec) = state.transaction_codec();
        let last = transaction
            .identity_counter(table_codec, table_id)
            .await?
            .unwrap_or(0);
        Ok(Some(Self {
            table_id,
            position,
            ty,
            zero_generates,
            last,
            moved: false,
        }))
    }

    pub(crate) async fn save<'a, T: StorageTransaction + 'a>(
        identity: Option<Self>,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &(dyn MetaArena + 'a),
    ) -> Result<(), DatabaseError> {
        let Some(identity) = identity.filter(|identity| identity.moved) else {
            return Ok(());
        };
        let mut state = arena.local_state(plan_arena);
        let (transaction, table_codec) = state.transaction_codec_mut();
        transaction
            .set_identity_counter(table_codec, identity.table_id, identity.last)
            .await
    }
}

impl Identity {
    pub(crate) fn position(&self) -> usize {
        self.position
    }

    pub(crate) fn fill_row(&mut self, row: &mut TupleImpl) -> Result<(), DatabaseError> {
        let value = mem::replace(&mut row[self.position], DataValue::Null).cast(&self.ty)?;
        row[self.position] = self.fill(value)?;
        Ok(())
    }

    fn fill(&mut self, value: DataValue) -> Result<DataValue, DatabaseError> {
        let explicit = match value {
            DataValue::Null => None,
            DataValue::Int8(v) => Some(i64::from(v)),
            DataValue::Int16(v) => Some(i64::from(v)),
            DataValue::Int32(v) => Some(i64::from(v)),
            DataValue::Int64(v) => Some(v),
            _ => return Ok(value),
        };
        if let Some(explicit) = explicit.filter(|v| !(self.zero_generates && *v == 0)) {
            if explicit > self.last {
                self.last = explicit;
                self.moved = true;
            }
            return Ok(value);
        }
        self.last = self.last.checked_add(1).ok_or(DatabaseError::OverFlow)?;
        self.moved = true;
        DataValue::Int64(self.last).cast(&self.ty)
    }
}
