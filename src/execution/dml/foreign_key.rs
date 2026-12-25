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
use crate::execution::dml::delete::{delete_row, read_row, set_table};
use crate::execution::dml::update_row;
use crate::execution::ExecContext;
use crate::planner::MetaArena;
use crate::storage::table_codec::TableCodec;
use crate::storage::{InnerIter, StorageTransaction, TableCache};
use crate::types::constraint::{
    ConstraintId, ForeignKeyAction, ForeignKeyConstraint, ForeignKeyRef,
};
use crate::types::index::{Index, IndexMeta, IndexType};
use crate::types::serialize::BytesPool;
use crate::types::tuple::{Input, TupleId, TupleImpl};
use crate::types::value::DataValue;
use std::borrow::Cow;
use std::mem;
use std::ops::Bound;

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

#[derive(Debug, PartialEq)]
pub(crate) struct ChildRow {
    pub(crate) table_id: TableId,
    pub(crate) constraint_id: ConstraintId,
    pub(crate) tuple_id: TupleId,
    pub(crate) new_key: Option<Vec<DataValue>>,
}

pub(crate) enum ParentChange<'a, N: ?Sized> {
    /// ON DELETE CASCADE, SET NULL and SET DEFAULT add the children they change here.
    Delete(&'a mut Vec<ChildRow>),
    Update(&'a N, Option<&'a mut Vec<ChildRow>>),
}

#[maybe_async]
pub(crate) async fn check_children<'f, 'a, T, M, N>(
    arena: &mut ExecContext<'_, 'a, '_, T>,
    plan_arena: &M,
    table: &TableCatalog,
    references: impl IntoIterator<Item = &'f ForeignKeyRef>,
    old: &TupleImpl,
    mut change: ParentChange<'_, N>,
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
        let skipped = link.is_self_reference().then(|| old.pk()).flatten();
        let mut key = None;
        let cascaded = match &mut change {
            ParentChange::Delete(cascaded) => {
                let acts = link.foreign_key.on_delete != ForeignKeyAction::Restrict;
                acts.then_some(&mut **cascaded)
            }
            ParentChange::Update(new, cascaded) => {
                if same(link.parent_values(old), link.parent_values(*new))? {
                    continue;
                }
                // self reference: A row that still references its old key is its own child.
                if skipped.is_some() && same(link.child_values(*new), link.parent_values(old))? {
                    return Err(link.violation());
                }
                let cascaded = cascaded
                    .as_deref_mut()
                    .filter(|_| link.foreign_key.on_update != ForeignKeyAction::Restrict);
                if cascaded.is_some() {
                    key = Some(owned(link.parent_values(*new))?);
                }
                cascaded
            }
        };
        let restricts = cascaded.is_none();
        // The scan holds a storage iterator; boxing it keeps every executor future small.
        #[cfg(feature = "async")]
        let found =
            Box::pin(link.has_child(transaction, table_codec, old, skipped, cascaded, key)).await?;
        #[cfg(not(feature = "async"))]
        let found = link
            .has_child(transaction, table_codec, old, skipped, cascaded, key)
            .await?;
        if restricts && found {
            return Err(link.violation());
        }
    }
    Ok(())
}

#[maybe_async]
pub(crate) async fn run_actions<'a, T, M>(
    arena: &mut ExecContext<'_, 'a, '_, T>,
    plan_arena: &M,
    cascaded: &mut Vec<ChildRow>,
    set_tables: &mut Vec<(TableId, ConstraintId, DmlTable)>,
    changes: &mut Vec<(usize, DataValue)>,
    row: &mut TupleImpl,
) -> Result<(), DatabaseError>
where
    T: StorageTransaction + 'a,
    M: MetaArena + 'a,
{
    let table_cache = arena.table_cache();
    while let Some(ChildRow {
        table_id,
        constraint_id,
        tuple_id,
        mut new_key,
    }) = cascaded.pop()
    {
        let child = table_cache
            .get(&table_id)
            .ok_or(DatabaseError::TableNotFound)?;
        if !read_row(arena, child, &tuple_id, row).await? {
            continue;
        }
        let foreign_key = child
            .foreign_key(constraint_id)
            .ok_or(DatabaseError::TableNotFound)?;
        let action = match new_key {
            Some(_) => foreign_key.on_update,
            None => foreign_key.on_delete,
        };

        if new_key.is_none() && action == ForeignKeyAction::Cascade {
            delete_row(arena, plan_arena, child, row, cascaded).await?;
        } else {
            let table = set_table(set_tables, plan_arena, child, foreign_key)?;
            for (i, column) in foreign_key.columns.iter().enumerate() {
                let value = match action {
                    ForeignKeyAction::Cascade => new_key
                        .as_mut()
                        .map(|key| mem::replace(&mut key[i], DataValue::Null)),
                    ForeignKeyAction::SetDefault => plan_arena
                        .column(table.columns[column.position])
                        .default_value(plan_arena)?,
                    _ => None,
                };
                changes.push((column.position, value.unwrap_or(DataValue::Null)));
            }
            update_row(arena, plan_arena, table, child, row, changes, cascaded).await?;
        }
    }
    Ok(())
}

struct Link<'a> {
    foreign_key: &'a ForeignKeyConstraint,
    child: &'a TableCatalog,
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
            .filter(|index| index.columns.len() == foreign_key.columns.len())
            .ok_or(DatabaseError::InvalidIndex)?;
        let child_index = child
            .indexes()
            .map(|index| arena.index(*index))
            .find(|index| index.leads_with(&foreign_key.columns))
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

    fn child_values<'r, R: Input + ?Sized>(
        &'r self,
        row: &'r R,
    ) -> impl Iterator<Item = Value<'r>> + 'r {
        let columns = self.foreign_key.columns.iter();
        columns.map(move |column| Ok(row.column(column.position)))
    }

    fn parent_values<'r, R: Input + ?Sized>(
        &'r self,
        row: &'r R,
    ) -> impl Iterator<Item = Value<'r>> + 'r {
        let positions = self
            .parent_index
            .columns
            .iter()
            .map(|column| column.position);
        positions.map(move |position| Ok(row.column(position)))
    }

    fn prefix_values<'r, R: Input + ?Sized>(
        &'r self,
        row: &'r R,
    ) -> impl Iterator<Item = Value<'r>> + 'r {
        let foreign_key = &self.foreign_key.columns;
        self.child_index.columns[..foreign_key.len()]
            .iter()
            .filter_map(move |leading| {
                let i = foreign_key.iter().position(|column| column == leading)?;
                let position = self.parent_index.columns.get(i)?.position;
                Some(Ok(row.column(position)))
            })
    }

    async fn lock_parent<'v, T: StorageTransaction>(
        &self,
        transaction: &mut T,
        table_codec: &mut TableCodec,
        values: impl Iterator<Item = Value<'v>>,
    ) -> Result<(), DatabaseError> {
        encode_index_key(table_codec, self.parent.id(), self.parent_index, values).await?;
        let [key, value] = &mut table_codec.buffers;
        value.clear();
        match transaction.get_borrowed(key).await? {
            Some(bytes) => value.extend_from_slice(bytes.as_ref()),
            None => return Err(self.violation()),
        }
        transaction.set(key, value)
    }

    async fn has_child<T: StorageTransaction, R: Input + ?Sized>(
        &self,
        transaction: &T,
        table_codec: &mut TableCodec,
        parent: &R,
        skipped: Option<&TupleId>,
        mut cascaded: Option<&mut Vec<ChildRow>>,
        new_key: Option<Vec<DataValue>>,
    ) -> Result<bool, DatabaseError> {
        let prefix = self.prefix_values(parent);
        encode_index_key(table_codec, self.child.id(), self.child_index, prefix).await?;
        let is_primary = matches!(self.child_index.ty, IndexType::PrimaryKey { .. });
        let pk_ty = self.child.primary_keys_type();
        let (child_id, foreign_key) = (self.child.id(), self.foreign_key.id);
        let mut found = false;
        let visit = |key: &[u8], value: &[u8]| {
            if skipped.is_none() && cascaded.is_none() {
                found = true;
                return Ok(false);
            }
            let tuple_id = if is_primary {
                TableCodec::decode_tuple_key(key, pk_ty)?
            } else {
                TableCodec::decode_index(value)?
            };
            if Some(&tuple_id) == skipped {
                return Ok(true);
            }
            found = true;
            match cascaded.as_deref_mut() {
                Some(cascaded) => {
                    cascaded.push(ChildRow {
                        table_id: child_id,
                        constraint_id: foreign_key,
                        tuple_id,
                        new_key: new_key.clone(),
                    });
                    Ok(true)
                }
                None => Ok(false),
            }
        };
        let [prefix, mut upper] = mem::take(&mut table_codec.buffers);
        let scanned = scan_prefix(
            transaction,
            &prefix,
            prefix_end(&prefix, &mut upper),
            table_codec.bytes_pool(),
            visit,
        )
        .await;
        upper.clear();
        table_codec.buffers = [prefix, upper];
        scanned.map(|()| found)
    }
}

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

#[maybe_async]
async fn encode_index_key<'v>(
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
    let tuple_id = if index.columns.len() > 1 {
        Cow::Owned(DataValue::Tuple(owned(values)?))
    } else {
        values.next().ok_or(DatabaseError::PrimaryKeyNotFound)??
    };
    table_codec
        .with_tuple_unchecked(table_id, &tuple_id, None, async |_, _, _| Ok(()))
        .await
}

#[maybe_async]
async fn scan_prefix<T: StorageTransaction>(
    transaction: &T,
    prefix: &[u8],
    upper: Bound<&[u8]>,
    pool: &mut BytesPool,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool, DatabaseError>,
) -> Result<(), DatabaseError> {
    let mut iter = transaction
        .range(Bound::Included(prefix), upper, pool)
        .await?;
    let mut scanned = Ok(());
    while let Some((key, value)) = iter.try_next().await? {
        if !key.starts_with(prefix) {
            break;
        }
        match visit(key, value) {
            Ok(true) => (),
            Ok(false) => break,
            Err(err) => {
                scanned = Err(err);
                break;
            }
        }
    }
    iter.recycle(pool);
    scanned
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::{ChildRow, Link};
    use crate::catalog::{ColumnCatalog, ColumnDesc, TableCatalog};
    use crate::errors::DatabaseError;
    use crate::planner::operator::create_table::{ForeignKeyDef, IndexDef, UniqueKey};
    use crate::planner::{PlanArena, TableArenaCell};
    use crate::storage::table_codec::TableCodec;
    use crate::storage::{Storage, StorageTransaction};
    use crate::types::constraint::ForeignKeyAction;
    use crate::types::index::{Index, IndexType, IndexedColumn};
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
        let index = [IndexDef {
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
        for (table, columns, parent_index) in [
            (&mut child, ["a", "b"].as_slice(), IndexType::Unique),
            (
                &mut keyed,
                &["pid"],
                IndexType::PrimaryKey { is_multiple: false },
            ),
        ] {
            let parent_index_id = parent
                .indexes()
                .map(|index| arena.index(*index))
                .find(|index| index.ty == parent_index)
                .unwrap()
                .id;
            let foreign_key = ForeignKeyDef {
                name: "fk".to_string(),
                columns: columns
                    .iter()
                    .map(|name| {
                        let id = *table.get_column_id_by_name(name).unwrap();
                        let (position, _) = table.get_column_by_id(&id).unwrap();
                        IndexedColumn { id, position }
                    })
                    .collect(),
                parent_table: Some((parent.id(), "p".to_string())),
                parent_index_id,
                index: None,
                on_delete: ForeignKeyAction::Restrict,
                on_update: ForeignKeyAction::Restrict,
            };
            transaction.create_foreign_key(table_codec, arena, table, &foreign_key)?;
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
        let child_id = int(1);
        let mut has_child = async |parent: [DataValue; 3], skipped, cascaded| {
            link.has_child(
                &transaction,
                &mut table_codec,
                &parent[..],
                skipped,
                cascaded,
                None,
            )
            .await
        };
        assert!(has_child(parent_row(1, 2), None, None).await?);
        assert!(!has_child(parent_row(2, 1), None, None).await?);
        assert!(!has_child(parent_row(1, 2), Some(&child_id), None).await?);
        let mut cascaded = Vec::new();
        assert!(has_child(parent_row(1, 2), None, Some(&mut cascaded)).await?);
        let foreign_key = child.foreign_keys().next().unwrap().id;
        let child_row = ChildRow {
            table_id: child.id(),
            constraint_id: foreign_key,
            tuple_id: child_id,
            new_key: None,
        };
        assert_eq!(cascaded, vec![child_row]);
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
        let tuple_id = DataValue::Tuple(vec![int(1), int(1)]);
        table_codec
            .with_tuple_unchecked(keyed.id(), &tuple_id, None, async |key, _, _| {
                transaction.set(key, &[])
            })
            .await?;

        let link = link(&keyed, &parent, &arena)?;
        let parent_row = |id| [int(id), int(0), int(0)];
        let mut has_child = async |parent: [DataValue; 3], skipped, cascaded| {
            link.has_child(
                &transaction,
                &mut table_codec,
                &parent[..],
                skipped,
                cascaded,
                None,
            )
            .await
        };
        assert!(has_child(parent_row(1), None, None).await?);
        assert!(!has_child(parent_row(2), None, None).await?);
        assert!(!has_child(parent_row(1), Some(&tuple_id), None).await?);
        let mut cascaded = Vec::new();
        assert!(has_child(parent_row(1), None, Some(&mut cascaded)).await?);
        let foreign_key = keyed.foreign_keys().next().unwrap().id;
        let child_row = ChildRow {
            table_id: keyed.id(),
            constraint_id: foreign_key,
            tuple_id: tuple_id.clone(),
            new_key: None,
        };
        assert_eq!(cascaded, vec![child_row]);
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
