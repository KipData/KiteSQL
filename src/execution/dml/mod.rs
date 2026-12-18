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

use crate::catalog::TableId;
use crate::errors::DatabaseError;
use crate::execution::{ExecContext, RewriteExpression};
use crate::planner::MetaArena;
use crate::storage::StorageTransaction;
use crate::types::index::{Index, IndexMetaRef};
use crate::types::tuple::{Input, TupleId};

#[maybe_async]
pub(crate) async fn remove_index_entries<'a, T, M, E, R>(
    arena: &mut ExecContext<'_, 'a, '_, T>,
    plan_arena: &M,
    table_id: TableId,
    index_exprs: &[(IndexMetaRef, Vec<E>)],
    row: &R,
    tuple_id: &TupleId,
) -> Result<(), DatabaseError>
where
    T: StorageTransaction + 'a,
    M: MetaArena + 'a,
    E: RewriteExpression,
    R: Input + ?Sized,
{
    for (index_meta, exprs) in index_exprs {
        arena.rewrite(exprs, plan_arena, Some(row))?;
        let mut state = arena.local_state(plan_arena);
        let (values, transaction, table_codec) = state.tuple_transaction_codec_mut();
        let index = Index::from_meta(plan_arena.index(*index_meta), values);
        transaction
            .del_index(table_codec, table_id, &index, tuple_id)
            .await?;
    }
    Ok(())
}
