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

pub mod add_column;
pub(crate) mod add_constraint;
pub(crate) mod change_column;
pub(crate) mod create_index;
pub(crate) mod create_table;
pub(crate) mod create_view;
pub(crate) mod drop_column;
pub(crate) mod drop_constraint;
pub(crate) mod drop_index;
pub(crate) mod drop_table;
pub(crate) mod drop_view;
pub(crate) mod rename_table;
pub(crate) mod truncate;

use crate::catalog::TableId;
use crate::errors::DatabaseError;
use crate::storage::table_codec::TableCodec;
use crate::storage::{InnerIter, StorageTransaction};
use crate::types::serialize::TupleValueSerializableImpl;
use crate::types::tuple::{Tuple, TupleId, TupleImpl};
use crate::types::LogicalType;
use std::collections::Bound;

const REWRITE_BATCH_SIZE: usize = 1024;

#[maybe_async]
#[allow(clippy::too_many_arguments)]
async fn read_tuple_batch<T: StorageTransaction>(
    transaction: &T,
    table_codec: &mut TableCodec,
    table_id: TableId,
    pk_ty: &LogicalType,
    old_deserializers: &[TupleValueSerializableImpl],
    start_after: Option<&TupleId>,
    batch: &mut Vec<TupleImpl>,
    batch_size: usize,
) -> Result<usize, DatabaseError> {
    let lower = if let Some(last_pk) = start_after {
        table_codec
            .with_tuple_unchecked(table_id, last_pk, None, async |key, _, _| {
                Ok::<_, DatabaseError>(Bound::Excluded(key.to_vec()))
            })
            .await?
    } else {
        Bound::Unbounded
    };

    table_codec
        .with_tuple_bound(table_id, async |min, max, pool| {
            let lower = match &lower {
                Bound::Included(bytes) => Bound::Included(bytes.as_slice()),
                Bound::Excluded(bytes) => Bound::Excluded(bytes.as_slice()),
                Bound::Unbounded => Bound::Included(min),
            };
            let mut iter = transaction.range(lower, Bound::Included(max), pool).await?;
            let mut len = 0;

            while len < batch_size {
                let Some((key, value)) = iter.try_next().await? else {
                    break;
                };
                let tuple_id = TableCodec::decode_tuple_key(key, pk_ty)?;
                let tuple = if len < batch.len() {
                    &mut batch[len]
                } else {
                    batch.push(TupleImpl::from(Tuple::new(
                        None,
                        Vec::with_capacity(old_deserializers.len()),
                    )));
                    batch
                        .last_mut()
                        .expect("batch contains the tuple that was just pushed")
                };
                // SAFETY: without a scope every value is copied.
                unsafe {
                    TableCodec::decode_tuple_into(
                        tuple.output_mut(),
                        old_deserializers,
                        Some(tuple_id),
                        value,
                        old_deserializers.len(),
                        pool,
                        None,
                    )?
                };
                len += 1;
            }

            Ok(len)
        })
        .await
}

#[maybe_async]
pub(crate) async fn visit_table_in_batches<T, F>(
    transaction: &T,
    table_codec: &mut TableCodec,
    table_id: TableId,
    pk_ty: &LogicalType,
    old_deserializers: &[TupleValueSerializableImpl],
    mut visit: F,
) -> Result<(), DatabaseError>
where
    T: StorageTransaction,
    F: FnMut(&TupleImpl) -> Result<(), DatabaseError>,
{
    let mut last_pk = None;
    let mut batch = Vec::with_capacity(REWRITE_BATCH_SIZE);

    loop {
        let batch_len = read_tuple_batch(
            transaction,
            table_codec,
            table_id,
            pk_ty,
            old_deserializers,
            last_pk.as_ref(),
            &mut batch,
            REWRITE_BATCH_SIZE,
        )
        .await?;
        if batch_len == 0 {
            break;
        }
        last_pk = batch
            .get(batch_len - 1)
            .and_then(|tuple| tuple.pk().cloned());

        for tuple in batch.iter().take(batch_len) {
            visit(tuple)?;
        }

        if batch_len < REWRITE_BATCH_SIZE {
            break;
        }
    }

    Ok(())
}

#[maybe_async]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn rewrite_table_in_batches<T, F, G>(
    transaction: &mut T,
    table_codec: &mut TableCodec,
    table_id: TableId,
    pk_ty: &LogicalType,
    old_deserializers: &[TupleValueSerializableImpl],
    new_serializers: &[TupleValueSerializableImpl],
    mut rewrite: F,
    mut after_write: G,
) -> Result<(), DatabaseError>
where
    T: StorageTransaction,
    F: FnMut(&mut TupleImpl) -> Result<(), DatabaseError>,
    G: AsyncFnMut(&mut T, &mut TableCodec, &TupleImpl) -> Result<(), DatabaseError>,
{
    let mut last_pk = None;
    let mut batch = Vec::with_capacity(REWRITE_BATCH_SIZE);

    loop {
        let batch_len = read_tuple_batch(
            transaction,
            table_codec,
            table_id,
            pk_ty,
            old_deserializers,
            last_pk.as_ref(),
            &mut batch,
            REWRITE_BATCH_SIZE,
        )
        .await?;
        if batch_len == 0 {
            break;
        }
        last_pk = batch
            .get(batch_len - 1)
            .and_then(|tuple| tuple.pk().cloned());

        for tuple in batch.iter_mut().take(batch_len) {
            rewrite(tuple)?;
            transaction
                .append_tuple(table_codec, table_id, tuple, new_serializers, true)
                .await?;
            after_write(transaction, table_codec, tuple).await?;
        }

        if batch_len < REWRITE_BATCH_SIZE {
            break;
        }
    }

    Ok(())
}
