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

pub(crate) mod analyze;
#[cfg(feature = "copy")]
pub(crate) mod copy_from_file;
#[cfg(feature = "copy")]
pub(crate) mod copy_to_file;
pub(crate) mod delete;
pub(crate) mod foreign_key;
pub(crate) mod insert;
pub(crate) mod update;

use crate::catalog::table::DmlTable;
use crate::catalog::{TableCatalog, TableId};
use crate::errors::DatabaseError;
use crate::execution::dml::foreign_key::{check_children, check_parents, ChildRow, ParentChange};
use crate::execution::ExecContext;
use crate::maybe_async::MaybeSync;
use crate::planner::operator::Operator;
use crate::planner::{Childrens, LogicalPlan, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::constraint::CheckConstraint;
use crate::types::index::{Index, IndexKey, IndexMetaRef};
use crate::types::tuple::{Input, Tuple, TupleId, TupleImpl, TupleLike};
use crate::types::value::DataValue;
use std::borrow::Cow;

/// Whether `input` may come back to a row of `table_id` it has already produced: a subquery or a join
/// scans the table again, or the row matches several rows of another table. The statement then
/// changes its rows only after the input has ended, so that each is found as it was before.
pub(crate) fn revisits(input: &LogicalPlan, table_id: TableId) -> bool {
    match input.childrens.as_ref() {
        Childrens::None => false,
        Childrens::Only(child) => revisits(child, table_id),
        Childrens::Twins { left, right } => {
            let mut scanned = false;
            right.visit_referenced_tables(&mut |id| scanned |= id == table_id);
            scanned || matches!(input.operator, Operator::Join(_)) || revisits(left, table_id)
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum IndexWrite {
    Add,
    Remove,
}

#[maybe_async]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_index_entries<'a, 'i, T, M, R>(
    arena: &mut ExecContext<'_, 'a, '_, T>,
    plan_arena: &M,
    write: IndexWrite,
    table_id: TableId,
    indexes: impl IntoIterator<Item = &'i IndexMetaRef>,
    row: &R,
    tuple_id: &TupleId,
) -> Result<(), DatabaseError>
where
    T: StorageTransaction + 'a,
    M: MetaArena + ?Sized,
    R: TupleLike + ?Sized + MaybeSync,
{
    let (transaction, table_codec) = arena.transaction_codec_mut();
    for &index in indexes {
        let meta = plan_arena.index(index);
        let key = IndexKey::new(meta, row);
        let index = Index::from_meta(meta, &key);
        match write {
            IndexWrite::Add => {
                transaction
                    .add_index(table_codec, table_id, index, tuple_id)
                    .await?
            }
            IndexWrite::Remove => {
                transaction
                    .del_index(table_codec, table_id, &index, tuple_id)
                    .await?
            }
        }
    }
    Ok(())
}

pub(crate) struct UpdatedRow<'a> {
    pub(crate) row: &'a TupleImpl,
    pub(crate) changes: &'a [(usize, DataValue)],
}

impl Input for UpdatedRow<'_> {
    fn width(&self) -> usize {
        Input::width(self.row)
    }

    fn column(&self, position: usize) -> Cow<'_, DataValue> {
        match self
            .changes
            .iter()
            .find(|(changed, _)| *changed == position)
        {
            Some((_, value)) => Cow::Borrowed(value),
            None => Input::column(self.row, position),
        }
    }
}

#[maybe_async]
pub(crate) async fn update_row<'a, T, M>(
    arena: &mut ExecContext<'_, 'a, '_, T>,
    plan_arena: &M,
    table: &DmlTable,
    catalog: &TableCatalog,
    row: &mut TupleImpl,
    changes: &mut Vec<(usize, DataValue)>,
    cascaded: &mut Vec<ChildRow>,
) -> Result<(), DatabaseError>
where
    T: StorageTransaction + 'a,
    M: MetaArena + 'a,
{
    for (position, value) in changes.iter() {
        let column = plan_arena.column(table.columns[*position]);
        if value.is_null() && (!column.nullable() || column.desc().is_primary()) {
            return Err(DatabaseError::not_null_column(column.name().to_string()));
        }
    }
    let new_row = UpdatedRow {
        row: &*row,
        changes,
    };
    CheckConstraint::check_row(&table.checks, plan_arena, &new_row)?;

    let is_updated = |position| changes.iter().any(|(changed, _)| *changed == position);
    let foreign_keys = catalog.foreign_keys_reading(is_updated);
    check_parents(arena, plan_arena, catalog, foreign_keys, &new_row).await?;

    let references = catalog.referenced_by_reading(is_updated, plan_arena);
    let change = ParentChange::Update(&new_row, Some(cascaded));
    check_children(arena, plan_arena, catalog, references, &*row, change).await?;

    let (table_id, indexes) = (table.table_id, &table.indexes);
    let old_pk = row.pk().cloned().ok_or(DatabaseError::PrimaryKeyNotFound)?;
    let remove = IndexWrite::Remove;
    write_index_entries(arena, plan_arena, remove, table_id, indexes, &*row, &old_pk).await?;

    for (position, value) in changes.drain(..) {
        row[position] = value;
    }
    let new_pk = Tuple::primary_projection(&table.primary_key_indices, &*row);
    let is_overwrite = new_pk == old_pk;
    if !is_overwrite {
        let (transaction, table_codec) = arena.transaction_codec_mut();
        transaction
            .remove_tuple(table_codec, table_id, &old_pk)
            .await?;
    }
    let add = IndexWrite::Add;
    write_index_entries(arena, plan_arena, add, table_id, indexes, &*row, &new_pk).await?;

    row.set_pk(Some(new_pk));
    let (transaction, table_codec) = arena.transaction_codec_mut();
    let stamp = if is_overwrite { 0 } else { table_codec.stamp() };
    table_codec
        .with_stamp(stamp, async |table_codec| {
            transaction
                .append_tuple(
                    table_codec,
                    table_id,
                    &*row,
                    &table.serializers,
                    is_overwrite,
                )
                .await
        })
        .await
}
