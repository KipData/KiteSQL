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

use super::{read_tuple_batch, REWRITE_BATCH_SIZE};
use crate::errors::DatabaseError;
use crate::execution::dml::foreign_key::check_parents;
use crate::execution::{DDLApply, ExecBuilder, ExecContext, ExecNode, ExecutorNode, WriteExecutor};
use crate::iter_ext::Itertools;
use crate::planner::operator::alter_table::add_constraint::AddConstraintOperator;
use crate::planner::operator::create_table::ConstraintDef;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::constraint::{check_expr, Constraint};
use crate::types::index::Index;
use crate::types::tuple::Input;
use std::slice;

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
        let mut table = arena
            .table_cache()
            .get(table_id)
            .ok_or(DatabaseError::TableNotFound)?
            .clone();

        let mut decode = arena.decode_context();
        let (transaction, table_codec) = arena.transaction_codec_mut();
        let (update, created_index) = match constraint {
            ConstraintDef::Check(check) => {
                transaction.create_checks(
                    table_codec,
                    plan_arena,
                    &mut table,
                    slice::from_ref(check),
                )?;
                (None, None)
            }
            ConstraintDef::ForeignKey(foreign_key) => {
                transaction
                    .create_foreign_key(
                        table_codec,
                        plan_arena,
                        &mut table,
                        foreign_key,
                        &mut decode,
                    )
                    .await?
            }
        };

        // Every existing row must satisfy the new constraint, and gets an entry in the index
        // a foreign key created.
        let added = table
            .constraint(constraint.name())
            .ok_or(DatabaseError::TableNotFound)?;
        let created_index = created_index
            .map(|index| {
                let meta = plan_arena.index(index);
                let positions = meta
                    .column_ids
                    .iter()
                    .map(|id| {
                        table
                            .get_column_by_id(id)
                            .map(|(position, _)| position)
                            .ok_or_else(|| DatabaseError::column_not_found(id.to_string()))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, DatabaseError>((meta, positions))
            })
            .transpose()?;
        let serializers = table
            .columns()
            .map(|column| plan_arena.column(*column).datatype().serializable())
            .collect_vec();
        let mut last_pk = None;
        let mut batch = Vec::with_capacity(REWRITE_BATCH_SIZE);
        let mut index_values = Vec::new();
        loop {
            let (transaction, table_codec) = arena.transaction_codec_mut();
            let batch_len = read_tuple_batch(
                transaction,
                table_codec,
                *table_id,
                table.primary_keys_type(),
                &serializers,
                last_pk.as_ref(),
                &mut batch,
                REWRITE_BATCH_SIZE,
            )
            .await?;
            for tuple in batch.iter().take(batch_len) {
                match added {
                    Constraint::Check(check) => {
                        check_expr(&check.name, check.expr, plan_arena, tuple)?
                    }
                    Constraint::ForeignKey(foreign_key) => {
                        check_parents(arena, plan_arena, &table, [foreign_key], tuple).await?
                    }
                }
                if let Some((meta, positions)) = &created_index {
                    index_values.clear();
                    index_values.extend(
                        positions
                            .iter()
                            .map(|&position| tuple.column(position).into_owned()),
                    );
                    let tuple_id = tuple.pk().ok_or(DatabaseError::PrimaryKeyNotFound)?;
                    let (transaction, table_codec) = arena.transaction_codec_mut();
                    transaction
                        .add_index(
                            table_codec,
                            *table_id,
                            Index::from_meta(meta, index_values.as_slice()),
                            tuple_id,
                        )
                        .await?;
                }
            }
            if batch_len < REWRITE_BATCH_SIZE {
                break;
            }
            last_pk = batch[batch_len - 1].pk().cloned();
        }

        if let Some(update) = update {
            arena.push_ddl_apply(DDLApply::referenced_by(update));
        }
        arena.push_ddl_apply(DDLApply::upsert_table(table, false));
        arena.finish();
        Ok(())
    }
}
