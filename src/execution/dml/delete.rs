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
use crate::catalog::{TableCatalog, TableId};
use crate::errors::DatabaseError;
use crate::execution::dml::foreign_key::{check_children, ChildRow, ParentChange};
use crate::execution::dml::{update_row, write_index_entries, IndexWrite};
use crate::execution::{
    build_read, ExecBuilder, ExecContext, ExecNode, ExecutorNode, WriteExecutor,
};
use crate::planner::operator::delete::DeleteOperator;
use crate::planner::LogicalPlan;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::constraint::{
    CheckConstraint, ConstraintId, ForeignKeyAction, ForeignKeyConstraint,
};
use crate::types::index::IndexMeta;
use crate::types::tuple::{TupleId, TupleImpl};
use crate::types::tuple_builder::TupleBuilder;
use crate::types::value::DataValue;
use std::mem;

pub struct Delete<'a> {
    table_id: TableId,
    input: ExecNode<'a>,
    // Set once the statement ran; cleared when the executor is reset.
    done: bool,
}

impl<'a> WriteExecutor<'a> for Delete<'a> {
    type Input = (&'a DeleteOperator, &'a LogicalPlan);

    fn into_executor<B: ExecBuilder>(
        (DeleteOperator { table_id, .. }, input_plan): Self::Input,
        arena: &mut B,
        plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let input = build_read(arena, plan_arena, input_plan);
        ExecNode::Delete(Box::new(Delete {
            table_id: *table_id,
            input,
            done: false,
        }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for Delete<'a> {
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
        let input = &mut self.input;

        let table_cache = arena.table_cache();
        let table = table_cache
            .get(&self.table_id)
            .ok_or(DatabaseError::TableNotFound)?;
        let has_cascades = table.referenced_by().iter().any(|reference| {
            table_cache
                .get(&reference.table_id)
                .and_then(|child| child.foreign_key(reference.constraint_id))
                .is_some_and(|foreign_key| foreign_key.on_delete != ForeignKeyAction::Restrict)
        });
        let mut cascaded = Vec::new();
        let mut set_tables = Vec::new();
        let mut changes = Vec::new();
        let mut row = TupleImpl::default();
        let mut deleted_count = 0;

        while input.next_tuple(arena, plan_arena).await? {
            let tuple = arena.take_tuple();
            let Some(tuple_id) = tuple.pk() else {
                continue;
            };
            let target = if has_cascades {
                if !read_row(arena, table, tuple_id, &mut row).await? {
                    continue;
                }
                &row
            } else {
                &tuple
            };
            delete_row(arena, plan_arena, table, target, &mut cascaded).await?;
            deleted_count += 1;
            while let Some((child_id, foreign_key, tuple_id)) = cascaded.pop() {
                let child = table_cache
                    .get(&child_id)
                    .ok_or(DatabaseError::TableNotFound)?;
                if !read_row(arena, child, &tuple_id, &mut row).await? {
                    continue;
                }
                let foreign_key = child
                    .foreign_key(foreign_key)
                    .ok_or(DatabaseError::TableNotFound)?;

                if foreign_key.on_delete == ForeignKeyAction::Cascade {
                    delete_row(arena, plan_arena, child, &row, &mut cascaded).await?;
                } else {
                    let table = set_table(&mut set_tables, plan_arena, child, foreign_key)?;
                    for column in &foreign_key.columns {
                        let value = match foreign_key.on_delete {
                            ForeignKeyAction::SetDefault => plan_arena
                                .column(table.columns[column.position])
                                .default_value(plan_arena)?,
                            _ => None,
                        };
                        changes.push((column.position, value.unwrap_or(DataValue::Null)));
                    }
                    update_row(arena, plan_arena, table, child, &mut row, &mut changes).await?;
                }
            }
        }

        arena.produce(TupleBuilder::build_result(deleted_count.to_string()).into());
        arena.resume();
        Ok(())
    }
}

#[maybe_async]
async fn read_row<'a, T: StorageTransaction + 'a>(
    arena: &mut ExecContext<'_, 'a, '_, T>,
    table: &TableCatalog,
    tuple_id: &TupleId,
    row: &mut TupleImpl,
) -> Result<bool, DatabaseError> {
    let TupleImpl::Tuple(row) = row else {
        unreachable!("rows are read into a plain tuple");
    };
    let (transaction, table_codec) = arena.transaction_codec_mut();
    transaction
        .get_tuple_by_id_into(
            table_codec,
            table.id(),
            tuple_id,
            table.serializers(),
            table.columns_len(),
            row,
        )
        .await
}

#[maybe_async]
async fn delete_row<'a, T, M>(
    arena: &mut ExecContext<'_, 'a, '_, T>,
    plan_arena: &M,
    table: &TableCatalog,
    row: &TupleImpl,
    cascaded: &mut Vec<ChildRow>,
) -> Result<(), DatabaseError>
where
    T: StorageTransaction + 'a,
    M: MetaArena + 'a,
{
    let tuple_id = row.pk().ok_or(DatabaseError::PrimaryKeyNotFound)?;
    let references = table.referenced_by();
    let change = ParentChange::<TupleImpl>::Delete(cascaded);
    check_children(arena, plan_arena, table, references, row, change).await?;
    let (table_id, indexes) = (table.id(), table.indexes());
    let remove = IndexWrite::Remove;
    write_index_entries(arena, plan_arena, remove, table_id, indexes, row, tuple_id).await?;
    let (transaction, table_codec) = arena.transaction_codec_mut();
    transaction
        .remove_tuple(table_codec, table_id, tuple_id)
        .await
}

fn set_table<'t>(
    set_tables: &'t mut Vec<(TableId, ConstraintId, DmlTable)>,
    plan_arena: &(dyn MetaArena + '_),
    child: &TableCatalog,
    foreign_key: &ForeignKeyConstraint,
) -> Result<&'t DmlTable, DatabaseError> {
    let made = set_tables
        .iter()
        .position(|(table_id, id, _)| *table_id == child.id() && *id == foreign_key.id);
    let i = match made {
        Some(i) => i,
        None => {
            let reads = |index: &IndexMeta| {
                index
                    .columns
                    .iter()
                    .any(|column| foreign_key.reads(|read| read == column.position))
            };
            let checks = |check: &CheckConstraint, arena: &dyn MetaArena| {
                check.reads(arena, |position| foreign_key.reads(|read| read == position))
            };
            let table = child.dml_table(plan_arena, reads, checks)?;
            set_tables.push((child.id(), foreign_key.id, table));
            set_tables.len() - 1
        }
    };
    Ok(&set_tables[i].2)
}
