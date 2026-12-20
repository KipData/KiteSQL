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
use crate::execution::ExecContext;
use crate::maybe_async::MaybeSync;
use crate::planner::MetaArena;
use crate::storage::StorageTransaction;
use crate::types::index::{Index, IndexKey, IndexMetaRef};
use crate::types::tuple::{TupleId, TupleLike};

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
