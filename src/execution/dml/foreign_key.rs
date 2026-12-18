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

use crate::catalog::{TableCatalog, TableId};
use crate::errors::DatabaseError;
use crate::execution::ExecContext;
use crate::planner::MetaArena;
use crate::storage::table_codec::TableCodec;
use crate::storage::{InnerIter, StorageTransaction, TableCache};
use crate::types::constraint::{ForeignKeyConstraint, ForeignKeyRef};
use crate::types::index::{Index, IndexMeta, IndexType};
use crate::types::serialize::BytesPool;
use crate::types::tuple::{Input, TupleId, TupleImpl};
use crate::types::value::DataValue;
use crate::types::ColumnId;
use std::borrow::Cow;
use std::mem;
use std::ops::Bound;

/// Rejects `row` of `table` when one of `foreign_keys` finds no parent row.
#[maybe_async]
pub(crate) async fn check_parents<'f, 'a, T, M, R>(
    arena: &mut ExecContext<'_, 'a, '_, T>,
    plan_arena: &M,
    table: &TableCatalog,
    foreign_keys: impl IntoIterator<Item = &'f ForeignKeyConstraint>,
    row: &R,
) -> Result<(), DatabaseError>
where
    T: StorageTransaction + 'a,
    M: MetaArena + ?Sized,
    R: Input + ?Sized,
{
    let table_cache = arena.table_cache();
    let (transaction, table_codec) = arena.transaction_codec_mut();
    for foreign_key in foreign_keys {
        let link = Link::from_child(table_cache, table, foreign_key, plan_arena)?;
        if has_null(link.child_values(row))? {
            continue;
        }
        if link.is_self_reference() && same(link.child_values(row), link.parent_values(row))? {
            continue;
        }
        link.lock_parent(transaction, table_codec, link.child_values(row))
            .await?;
    }
    Ok(())
}

/// Rejects removing `old`, or changing its referenced columns to those of `new`, while a row
/// still references it.
#[maybe_async]
pub(crate) async fn check_children<'f, 'a, T, M, N>(
    arena: &mut ExecContext<'_, 'a, '_, T>,
    plan_arena: &M,
    table: &TableCatalog,
    references: impl IntoIterator<Item = &'f ForeignKeyRef>,
    old: &TupleImpl,
    new: Option<&N>,
) -> Result<(), DatabaseError>
where
    T: StorageTransaction + 'a,
    M: MetaArena + ?Sized,
    N: Input + ?Sized,
{
    let table_cache = arena.table_cache();
    let (transaction, table_codec) = arena.transaction_codec_mut();
    for reference in references {
        let link = Link::from_parent(table_cache, table, reference, plan_arena)?;
        if has_null(link.parent_values(old))? {
            continue;
        }
        if let Some(new) = new {
            if same(link.parent_values(old), link.parent_values(new))? {
                continue;
            }
        }
        let skipped = link.is_self_reference().then(|| old.pk()).flatten();
        if link
            .has_child(transaction, table_codec, old, skipped)
            .await?
        {
            return Err(link.violation());
        }
    }
    Ok(())
}

/// A foreign key with both of its tables resolved.
struct Link<'a> {
    foreign_key: &'a ForeignKeyConstraint,
    child: &'a TableCatalog,
    /// An index of the child led by the foreign key columns.
    child_index: &'a IndexMeta,
    parent: &'a TableCatalog,
    parent_index: &'a IndexMeta,
}

#[maybe_async]
impl<'a> Link<'a> {
    fn new<M: MetaArena + ?Sized>(
        child: &'a TableCatalog,
        foreign_key: &'a ForeignKeyConstraint,
        parent: &'a TableCatalog,
        arena: &'a M,
    ) -> Result<Self, DatabaseError> {
        let parent_index = parent
            .indexes()
            .map(|index| arena.index(*index))
            .find(|index| index.id == foreign_key.parent_index_id)
            .filter(|index| index.column_ids.len() == foreign_key.column_ids.len())
            .ok_or(DatabaseError::InvalidIndex)?;
        let child_index = child
            .indexes()
            .map(|index| arena.index(*index))
            .find(|index| index.leads_with(&foreign_key.column_ids))
            .ok_or(DatabaseError::InvalidIndex)?;
        Ok(Self {
            foreign_key,
            child,
            child_index,
            parent,
            parent_index,
        })
    }

    fn from_child<M: MetaArena + ?Sized>(
        table_cache: &'a TableCache,
        child: &'a TableCatalog,
        foreign_key: &'a ForeignKeyConstraint,
        arena: &'a M,
    ) -> Result<Self, DatabaseError> {
        let parent = other_end(table_cache, child, foreign_key.parent_table_id)?;
        Self::new(child, foreign_key, parent, arena)
    }

    fn from_parent<M: MetaArena + ?Sized>(
        table_cache: &'a TableCache,
        parent: &'a TableCatalog,
        reference: &ForeignKeyRef,
        arena: &'a M,
    ) -> Result<Self, DatabaseError> {
        let child = other_end(table_cache, parent, reference.table_id)?;
        let foreign_key = child
            .foreign_key(reference.constraint_id)
            .ok_or(DatabaseError::TableNotFound)?;
        Self::new(child, foreign_key, parent, arena)
    }

    fn is_self_reference(&self) -> bool {
        self.child.id() == self.parent.id()
    }

    fn violation(&self) -> DatabaseError {
        DatabaseError::ForeignKeyViolation(self.foreign_key.name.clone())
    }

    /// The foreign key columns of `row` of the child.
    fn child_values<'r, R: Input + ?Sized>(
        &'r self,
        row: &'r R,
    ) -> impl Iterator<Item = Value<'r>> + 'r {
        values(self.child, &self.foreign_key.column_ids, row)
    }

    /// The referenced columns of `row` of the parent.
    fn parent_values<'r, R: Input + ?Sized>(
        &'r self,
        row: &'r R,
    ) -> impl Iterator<Item = Value<'r>> + 'r {
        values(self.parent, &self.parent_index.column_ids, row)
    }

    /// The referenced columns of `row` of the parent, in the order the child index leads with
    /// their foreign key columns. `new` makes sure each leading column has one.
    fn prefix_values<'r, R: Input + ?Sized>(
        &'r self,
        row: &'r R,
    ) -> impl Iterator<Item = Value<'r>> + 'r {
        let foreign_key = &self.foreign_key.column_ids;
        let referenced = self.child_index.column_ids[..foreign_key.len()]
            .iter()
            .filter_map(move |leading| {
                let i = foreign_key.iter().position(|id| id == leading)?;
                self.parent_index.column_ids.get(i)
            });
        values(self.parent, referenced, row)
    }

    /// Fails unless the parent row of `values` exists, then writes it back unchanged, so a
    /// concurrent delete of it conflicts.
    async fn lock_parent<'v, T: StorageTransaction>(
        &self,
        transaction: &mut T,
        table_codec: &mut TableCodec,
        values: impl Iterator<Item = Value<'v>>,
    ) -> Result<(), DatabaseError> {
        write_index_key(table_codec, self.parent.id(), self.parent_index, values).await?;
        // The key is in the first buffer; the parent row is copied into the second to write back.
        let [key, value] = &mut table_codec.buffers;
        value.clear();
        match transaction.get_borrowed(key).await? {
            Some(bytes) => value.extend_from_slice(bytes.as_ref()),
            None => return Err(self.violation()),
        }
        transaction.set(key, value)
    }

    /// Whether a child row other than `skipped` references `parent`, a row of the parent.
    async fn has_child<T: StorageTransaction, R: Input + ?Sized>(
        &self,
        transaction: &T,
        table_codec: &mut TableCodec,
        parent: &R,
        skipped: Option<&TupleId>,
    ) -> Result<bool, DatabaseError> {
        let prefix = self.prefix_values(parent);
        write_index_key(table_codec, self.child.id(), self.child_index, prefix).await?;
        let is_primary = matches!(self.child_index.ty, IndexType::PrimaryKey { .. });
        let pk_ty = self.child.primary_keys_type();
        let is_match = |key: &[u8], value: &[u8]| {
            let Some(skipped) = skipped else {
                return Ok(true);
            };
            let tuple_id = if is_primary {
                TableCodec::decode_tuple_key(key, pk_ty)?
            } else {
                TableCodec::decode_index(value)?
            };
            Ok(tuple_id != *skipped)
        };
        // The scan borrows the pool of the codec, so its buffers are moved out of it meanwhile; the
        // second, empty one holds the end of the prefix, which lets RocksDB use the prefix bloom
        // filter and stop there.
        let [prefix, mut upper] = mem::take(&mut table_codec.buffers);
        let found = any_with_prefix(
            transaction,
            &prefix,
            prefix_end(&prefix, &mut upper),
            table_codec.bytes_pool(),
            is_match,
        )
        .await;
        upper.clear();
        table_codec.buffers = [prefix, upper];
        found
    }
}

/// The least key above every key starting with `prefix`, written into `upper`. Unbounded when
/// `prefix` is all `0xFF`, as no key is above them.
#[inline]
fn prefix_end<'u>(prefix: &[u8], upper: &'u mut Vec<u8>) -> Bound<&'u [u8]> {
    upper.clear();
    upper.extend_from_slice(prefix);
    while upper.pop_if(|byte| *byte == u8::MAX).is_some() {}
    match upper.last_mut() {
        Some(last) => {
            *last += 1;
            Bound::Excluded(upper)
        }
        None => Bound::Unbounded,
    }
}

/// The table `table_id` at the other end of a foreign key of `table`, `table` itself for a self
/// reference.
fn other_end<'a>(
    table_cache: &'a TableCache,
    table: &'a TableCatalog,
    table_id: TableId,
) -> Result<&'a TableCatalog, DatabaseError> {
    if table_id == table.id() {
        return Ok(table);
    }
    table_cache
        .get(&table_id)
        .ok_or(DatabaseError::TableNotFound)
}

type Value<'r> = Result<Cow<'r, DataValue>, DatabaseError>;

/// The values of `column_ids` of `row`, a row of `table`, borrowed from it where it holds them.
fn values<'r, R: Input + ?Sized>(
    table: &'r TableCatalog,
    column_ids: impl IntoIterator<Item = &'r ColumnId, IntoIter: 'r>,
    row: &'r R,
) -> impl Iterator<Item = Value<'r>> + 'r {
    column_ids.into_iter().map(move |column_id| {
        let (position, _) = table
            .get_column_by_id(column_id)
            .ok_or_else(|| DatabaseError::column_not_found(column_id.to_string()))?;
        Ok(row.column(position))
    })
}

/// Whether one of `values` is NULL, which a foreign key does not check.
fn has_null<'r>(values: impl Iterator<Item = Value<'r>>) -> Result<bool, DatabaseError> {
    for value in values {
        if value?.is_null() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn same<'l, 'r>(
    left: impl Iterator<Item = Value<'l>>,
    right: impl Iterator<Item = Value<'r>>,
) -> Result<bool, DatabaseError> {
    for (left, right) in left.zip(right) {
        if left? != right? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn owned<'r>(values: impl Iterator<Item = Value<'r>>) -> Result<Vec<DataValue>, DatabaseError> {
    values.map(|value| value.map(Cow::into_owned)).collect()
}

/// Writes the key of `index` for `values`, its leading values, into the first buffer of
/// `table_codec`; the second stays empty. A composite primary key is a tuple, even for a prefix of
/// it.
#[maybe_async]
async fn write_index_key<'v>(
    table_codec: &mut TableCodec,
    table_id: TableId,
    index: &IndexMeta,
    mut values: impl Iterator<Item = Value<'v>>,
) -> Result<(), DatabaseError> {
    if !matches!(index.ty, IndexType::PrimaryKey { .. }) {
        let values = owned(values)?;
        return table_codec
            .with_index(
                table_id,
                &Index::from_meta(index, &values[..]),
                None,
                async |_, _| Ok(()),
            )
            .await;
    }
    let tuple_id = if index.column_ids.len() > 1 {
        Cow::Owned(DataValue::Tuple(owned(values)?))
    } else {
        values.next().ok_or(DatabaseError::PrimaryKeyNotFound)??
    };
    table_codec
        .with_tuple_unchecked(table_id, &tuple_id, None, async |_, _, _| Ok(()))
        .await
}

/// Whether a key starting with `prefix` matches. Keys with a prefix are adjacent, so the scan stops
/// at the first key without it; `upper` bounds the scan.
#[maybe_async]
async fn any_with_prefix<T: StorageTransaction>(
    transaction: &T,
    prefix: &[u8],
    upper: Bound<&[u8]>,
    pool: &mut BytesPool,
    is_match: impl Fn(&[u8], &[u8]) -> Result<bool, DatabaseError>,
) -> Result<bool, DatabaseError> {
    let mut iter = transaction
        .range(Bound::Included(prefix), upper, pool)
        .await?;
    let mut found = false;
    while let Some((key, value)) = iter.try_next().await? {
        if !key.starts_with(prefix) {
            break;
        }
        if is_match(key, value)? {
            found = true;
            break;
        }
    }
    iter.recycle(pool);
    Ok(found)
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::Link;
    use crate::catalog::{ColumnCatalog, ColumnDesc, TableCatalog};
    use crate::errors::DatabaseError;
    use crate::planner::operator::create_table::{ForeignKeyDef, IndexKey, UniqueKey};
    use crate::planner::{PlanArena, TableArenaCell};
    use crate::storage::table_codec::TableCodec;
    use crate::storage::{Storage, StorageTransaction};
    use crate::types::index::{Index, IndexType};
    use crate::types::value::DataValue;
    use crate::types::LogicalType;

    fn int(value: i32) -> DataValue {
        DataValue::Int32(value)
    }

    fn columns(names: &[&str], primary: &[&str]) -> Result<Vec<ColumnCatalog>, DatabaseError> {
        names
            .iter()
            .map(|name| {
                let primary = primary.iter().position(|key| key == name);
                let desc = ColumnDesc::new(LogicalType::Integer, primary, false, None)?;
                Ok(ColumnCatalog::new(
                    name.to_string(),
                    primary.is_none(),
                    desc,
                ))
            })
            .collect()
    }

    /// `p(id, x, y)` with a unique key `(x, y)`; `c(id, a, b, note)` references it with `(a, b)`
    /// through its index `(b, a, note)`; `k(pid, n)` references `p(id)` with the head of its
    /// primary key.
    async fn tables<T: StorageTransaction>(
        transaction: &mut T,
        table_codec: &mut TableCodec,
        arena: &mut PlanArena<'_>,
    ) -> Result<[TableCatalog; 3], DatabaseError> {
        let key = |positions: Vec<usize>| {
            (
                positions.clone(),
                vec![LogicalType::Integer.into(); positions.len()],
            )
        };
        let (column_positions, index_val_ty) = key(vec![1, 2]);
        let unique = [UniqueKey {
            column_positions,
            index_val_ty,
        }];
        let parent = transaction
            .create_table(
                table_codec,
                arena,
                "p".to_string(),
                columns(&["id", "x", "y"], &["id"])?,
                &unique,
                &[],
                false,
            )
            .await?
            .unwrap();
        let (column_positions, index_val_ty) = key(vec![2, 1, 3]);
        let index = [IndexKey {
            name: "c_ba".to_string(),
            column_positions,
            index_val_ty,
        }];
        let mut child = transaction
            .create_table(
                table_codec,
                arena,
                "c".to_string(),
                columns(&["id", "a", "b", "note"], &["id"])?,
                &[],
                &index,
                false,
            )
            .await?
            .unwrap();
        let mut keyed = transaction
            .create_table(
                table_codec,
                arena,
                "k".to_string(),
                columns(&["pid", "n"], &["pid", "n"])?,
                &[],
                &[],
                false,
            )
            .await?
            .unwrap();
        for (table, columns, parent_columns) in [
            (&mut child, vec!["a", "b"], vec!["x", "y"]),
            (&mut keyed, vec!["pid"], vec![]),
        ] {
            let foreign_key = ForeignKeyDef {
                name: "fk".to_string(),
                columns: columns.into_iter().map(String::from).collect(),
                parent_table: "p".to_string(),
                parent_columns: parent_columns.into_iter().map(String::from).collect(),
            };
            transaction
                .create_foreign_key(
                    table_codec,
                    arena,
                    table,
                    &foreign_key,
                    &mut Default::default(),
                )
                .await?;
        }
        Ok([parent, child, keyed])
    }

    fn link<'a>(
        child: &'a TableCatalog,
        parent: &'a TableCatalog,
        arena: &'a PlanArena<'_>,
    ) -> Result<Link<'a>, DatabaseError> {
        let foreign_key = child.foreign_keys().next().unwrap();
        Link::new(child, foreign_key, parent, arena)
    }

    #[test]
    async fn has_child_reads_the_child_index_in_its_order() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let mut table_codec = TableCodec::default();
        let table_arena = TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let [parent, child, _] = tables(&mut transaction, &mut table_codec, &mut arena).await?;
        let index = child
            .indexes()
            .map(|index| arena.index(*index))
            .find(|index| index.name == "c_ba")
            .unwrap()
            .clone();
        // The row `c(1, a = 1, b = 2, note = 0)`.
        let values = [int(2), int(1), int(0)];
        transaction
            .add_index(
                &mut table_codec,
                child.id(),
                Index::from_meta(&index, &values[..]),
                &int(1),
            )
            .await?;

        let link = link(&child, &parent, &arena)?;
        let parent_row = |x, y| [int(9), int(x), int(y)];
        assert!(
            link.has_child(&transaction, &mut table_codec, &parent_row(1, 2)[..], None)
                .await?
        );
        assert!(
            !link
                .has_child(&transaction, &mut table_codec, &parent_row(2, 1)[..], None)
                .await?
        );
        assert!(
            !link
                .has_child(
                    &transaction,
                    &mut table_codec,
                    &parent_row(1, 2)[..],
                    Some(&int(1))
                )
                .await?
        );
        Ok(())
    }

    #[test]
    async fn has_child_reads_a_primary_key_led_by_the_foreign_key() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let mut table_codec = TableCodec::default();
        let table_arena = TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let [parent, _, keyed] = tables(&mut transaction, &mut table_codec, &mut arena).await?;
        // The row `k(pid = 1, n = 1)`.
        let tuple_id = DataValue::Tuple(vec![int(1), int(1)]);
        table_codec
            .with_tuple_unchecked(keyed.id(), &tuple_id, None, async |key, _, _| {
                transaction.set(key, &[])
            })
            .await?;

        let link = link(&keyed, &parent, &arena)?;
        let parent_row = |id| [int(id), int(0), int(0)];
        assert!(
            link.has_child(&transaction, &mut table_codec, &parent_row(1)[..], None)
                .await?
        );
        assert!(
            !link
                .has_child(&transaction, &mut table_codec, &parent_row(2)[..], None)
                .await?
        );
        assert!(
            !link
                .has_child(
                    &transaction,
                    &mut table_codec,
                    &parent_row(1)[..],
                    Some(&tuple_id)
                )
                .await?
        );
        Ok(())
    }

    #[test]
    async fn lock_parent_needs_the_parent_row() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let mut table_codec = TableCodec::default();
        let table_arena = TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let [parent, child, _] = tables(&mut transaction, &mut table_codec, &mut arena).await?;
        let unique = parent
            .indexes()
            .map(|index| arena.index(*index))
            .find(|index| index.ty == IndexType::Unique)
            .unwrap()
            .clone();
        // The row `p(1, x = 1, y = 2)`.
        let values = [int(1), int(2)];
        transaction
            .add_index(
                &mut table_codec,
                parent.id(),
                Index::from_meta(&unique, &values[..]),
                &int(1),
            )
            .await?;

        let link = link(&child, &parent, &arena)?;
        let child_row = |a, b| [int(5), int(a), int(b), int(0)];
        link.lock_parent(
            &mut transaction,
            &mut table_codec,
            link.child_values(&child_row(1, 2)[..]),
        )
        .await?;
        assert!(matches!(
            link.lock_parent(&mut transaction, &mut table_codec, link.child_values(&child_row(2, 1)[..])).await,
            Err(DatabaseError::ForeignKeyViolation(name)) if name == "fk"
        ));
        Ok(())
    }
}
// GRCOV_EXCL_STOP
