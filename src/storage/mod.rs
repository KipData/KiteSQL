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

#[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
pub mod lmdb;
#[cfg(not(feature = "async"))]
pub mod memory;
#[cfg(all(not(target_arch = "wasm32"), feature = "rocksdb"))]
pub mod rocksdb;
#[cfg(feature = "slatedb")]
pub mod slatedb;
mod staged_map;
pub(crate) mod table_codec;

use crate::catalog::view::View;
use crate::catalog::{ColumnCatalog, ColumnRef, TableCatalog, TableId, TableMeta, TableName};
use crate::db::{AggFunctions, ScalaFunctions, TableFunctions};
use crate::errors::DatabaseError;
use crate::expression::range_detacher::{Range, RangeValue};
use crate::expression::TypeCast;
use crate::maybe_async::{MaybeSend, MaybeStatic, MaybeSync};
use crate::optimizer::core::cm_sketch::{
    CountMinSketch, CountMinSketchPage, COUNT_MIN_SKETCH_STORAGE_PAGE_LEN,
};
use crate::optimizer::core::histogram::HistogramMeta;
use crate::optimizer::core::statistics_meta::IndexStatistics;
use crate::planner::operator::alter_table::change_column::{DefaultChange, NotNullChange};
use crate::planner::operator::create_table::{CheckDef, ForeignKeyDef, IndexKey, UniqueKey};
use crate::planner::{MetaArena, TableArenaCell};
use crate::serdes::ReferenceDecodeContext;
pub(crate) use crate::storage::staged_map::StagedMap;
use crate::storage::table_codec::{Bytes, IndexStatisticsCodecType, TableCodec, BOUND_MAX_TAG};
use crate::types::constraint::{Constraint, ForeignKeyRef, ReferencedByUpdate};
use crate::types::index::{
    Index, IndexId, IndexMeta, IndexMetaRef, IndexType, IndexValType, IndexedColumn,
};
use crate::types::mapped::MappedScope;
use crate::types::serialize::{BytesPool, TupleValueSerializableImpl};
use crate::types::tuple::{Tuple, TupleId, TupleImpl, TupleLike};
use crate::types::value::{DataValue, OrderedMapping, TupleMappingRef};
use crate::types::{ColumnId, LogicalType};
use kite_sql_serde_macros::ReferenceSerialization;
use std::borrow::{Borrow, Cow};
use std::collections::Bound;
use std::fmt::{self, Display, Formatter};
use std::io::Cursor;
use std::mem;
use std::ops::SubAssign;
use std::path::Path;

pub type KeyValueRef<'a> = (&'a [u8], &'a [u8]);

#[derive(Default)]
pub(crate) struct StatisticsMetaCache {
    pub(crate) indexes: StagedMap<(TableId, IndexId), IndexStatistics>,
    pub(crate) columns: StagedMap<(TableId, ColumnId), HistogramMeta>,
}

impl StatisticsMetaCache {
    pub(crate) fn remove_table(&mut self, table_id: TableId) {
        self.indexes.retain(|(id, _), _| *id != table_id);
        self.columns.retain(|(id, _), _| *id != table_id);
    }

    pub(crate) fn stage(&mut self) {
        self.indexes.stage();
        self.columns.stage();
    }

    pub(crate) fn finish(&mut self, merge: bool) {
        self.indexes.finish(merge);
        self.columns.finish(merge);
    }
}

pub(crate) type TableCache = StagedMap<TableId, TableCatalog>;
pub(crate) type ViewCache = StagedMap<TableId, View>;

#[derive(Debug, Default)]
pub struct NameMapping {
    names: StagedMap<TableName, TableMeta>,
}

impl NameMapping {
    pub(crate) fn get(&self, name: &str) -> Option<&TableMeta> {
        self.names.get(name)
    }

    pub(crate) fn table_id(&self, name: &str) -> Option<TableId> {
        self.get(name)
            .filter(|meta| !meta.is_view)
            .map(|meta| meta.id)
    }

    pub(crate) fn table<'a>(&self, tables: &'a TableCache, name: &str) -> Option<&'a TableCatalog> {
        self.table_id(name).and_then(|id| tables.get(&id))
    }

    pub(crate) fn view<'a>(&self, views: &'a ViewCache, name: &str) -> Option<&'a View> {
        self.get(name)
            .filter(|meta| meta.is_view)
            .and_then(|meta| views.get(&meta.id))
    }

    pub(crate) fn insert_table(&mut self, tables: &mut TableCache, table: TableCatalog) {
        let meta = TableMeta::new(table.name().clone(), table.id(), false);
        self.names.insert(meta.table_name.clone(), meta);
        tables.insert(table.id(), table);
    }

    pub(crate) fn insert_view(&mut self, views: &mut ViewCache, view_id: TableId, view: View) {
        let meta = TableMeta::new(view.name.clone(), view_id, true);
        self.names.insert(meta.table_name.clone(), meta);
        views.insert(view_id, view);
    }

    pub(crate) fn remove(&mut self, name: &str) -> Option<TableMeta> {
        let meta = self.names.get(name).cloned();
        self.names.remove(name);
        meta
    }

    pub(crate) fn stage(&mut self) {
        self.names.stage();
    }

    pub(crate) fn finish(&mut self, merge: bool) {
        self.names.finish(merge);
    }
}

/// Transaction isolation levels supported by KiteSQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionIsolationLevel {
    /// Every statement in a transaction reads the snapshot taken when it began.
    RepeatableRead,
}

impl Display for TransactionIsolationLevel {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            TransactionIsolationLevel::RepeatableRead => f.write_str("repeatable read"),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EmptyStorageMetrics;

impl Display for EmptyStorageMetrics {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("")
    }
}

pub trait Storage: Clone + MaybeSend + MaybeSync {
    type Metrics: Display;

    type TransactionType<'a>: StorageTransaction
    where
        Self: 'a;

    fn transaction(&self) -> Result<Self::TransactionType<'_>, DatabaseError> {
        self.transaction_with_isolation(self.default_transaction_isolation(), false)
    }

    fn transaction_with_isolation(
        &self,
        isolation: TransactionIsolationLevel,
        read_only: bool,
    ) -> Result<Self::TransactionType<'_>, DatabaseError>;

    fn default_transaction_isolation(&self) -> TransactionIsolationLevel {
        TransactionIsolationLevel::RepeatableRead
    }

    fn validate_transaction_isolation(
        &self,
        isolation: TransactionIsolationLevel,
    ) -> Result<(), DatabaseError> {
        if isolation == self.default_transaction_isolation() {
            Ok(())
        } else {
            Err(DatabaseError::UnsupportedStmt(format!(
                "transaction isolation `{isolation}` is not supported by this storage"
            )))
        }
    }

    fn metrics(&self) -> Option<Self::Metrics> {
        None
    }
}

/// Optional capability for storage engines that can materialize an online
/// consistent checkpoint to the local filesystem.
pub trait CheckpointableStorage: Storage {
    fn create_checkpoint<P: AsRef<Path>>(&self, path: P) -> Result<(), DatabaseError>;
}

/// Optional bounds of the reader, of the form (offset, limit).
pub(crate) type Bounds = (Option<usize>, Option<usize>);

#[maybe_async]
pub trait StorageTransaction: Sized + MaybeSend + MaybeSync + MaybeStatic {
    type BorrowedBytes<'a>: AsRef<[u8]> + MaybeSend
    where
        Self: 'a;

    type IterType<'a>: InnerIter
    where
        Self: 'a;

    type RevIterType<'a>: InnerIter
    where
        Self: 'a;

    type PointCursor<'a>: MaybeSend + MaybeSync
    where
        Self: 'a;

    fn next_statement_stamp(&mut self) -> Result<u64, DatabaseError> {
        Ok(0)
    }

    /// The scope of a transaction whose reads stay valid, unchanged and at the same address
    /// until it ends. Strings decoded from its reads then point into them instead of copying.
    fn mapped_scope(&self) -> Option<&MappedScope> {
        None
    }

    /// The bounds is applied to the whole data batches, not per batch.
    async fn read<'a>(
        &'a self,
        table_codec: &mut TableCodec,
        deserializers: &'a TupleDeserializers,
        table_id: TableId,
        bounds: Bounds,
    ) -> Result<TupleIter<'a, Self>, DatabaseError> {
        let offset = bounds.0.unwrap_or(0);

        table_codec
            .with_tuple_bound(table_id, async |min, max, pool| {
                let iter = self
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?;

                Ok(TupleIter {
                    table_id,
                    bounds: IterBounds::new(offset, bounds.1),
                    deserializers,
                    iter,
                    mapped: self.mapped_scope(),
                })
            })
            .await
    }

    #[allow(clippy::too_many_arguments)]
    fn read_by_index<'a>(
        &'a self,
        arena: &(dyn MetaArena + 'a),
        table_id: TableId,
        (offset_option, limit_option): Bounds,
        index_meta: IndexMetaRef,
        reverse: bool,
        with_pk: bool,
        deserializers: &'a TupleDeserializers,
        covered: bool,
    ) -> Result<IndexIter<'a, Self>, DatabaseError> {
        let inner = IndexImplEnum::instance(arena.index(index_meta).ty, covered);

        Ok(IndexIter {
            bounds: IterBounds::new(offset_option.unwrap_or(0), limit_option),
            params: IndexImplParams {
                index_meta,
                meta_arena: arena.table_arena_cell().borrow(),
                table_id,
                deserializers,
                tx: self,
                cursor: None,
                with_pk,
                reverse,
            },
            inner,
            range_pos: 0,
            state: IndexIterState::Init,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn add_index_meta(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table_name: &str,
        index_name: String,
        columns: Vec<IndexedColumn>,
        value_ty: Vec<IndexValType>,
        ty: IndexType,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<(TableCatalog, IndexMetaRef), DatabaseError> {
        let mut table = self
            .load_table(table_codec, plan_arena, table_name, context)
            .await?
            .ok_or(DatabaseError::TableNotFound)?;
        let index_ref = self.write_index_meta(
            table_codec,
            plan_arena,
            &mut table,
            index_name,
            columns,
            value_ty,
            ty,
        )?;
        Ok((table, index_ref))
    }

    /// Adds an index to `table` and writes its meta; the rows are not indexed.
    #[allow(clippy::too_many_arguments)]
    fn write_index_meta(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table: &mut TableCatalog,
        index_name: String,
        columns: Vec<IndexedColumn>,
        value_ty: Vec<IndexValType>,
        ty: IndexType,
    ) -> Result<IndexMetaRef, DatabaseError> {
        let index_ref = table.add_index_meta(index_name, columns, value_ty, ty, plan_arena)?;
        let index_meta = plan_arena.index(index_ref);
        table_codec.with_index_meta(
            table.id(),
            index_meta.id,
            Some(index_meta),
            plan_arena,
            |key, value| self.set(key, value),
        )?;
        Ok(index_ref)
    }

    async fn add_index<V: TupleLike + ?Sized + MaybeSync>(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        index: Index<'_, V>,
        tuple_id: &TupleId,
    ) -> Result<(), DatabaseError> {
        if matches!(index.ty, IndexType::PrimaryKey { .. }) {
            return Ok(());
        }
        table_codec
            .with_index(table_id, &index, Some(tuple_id), async |key, value| {
                if matches!(index.ty, IndexType::Unique) && !index.is_unique_with_null() {
                    if let Some(bytes) = self.get_borrowed(key).await? {
                        return if TableCodec::strip_stamp(bytes.as_ref())?
                            != TableCodec::strip_stamp(value)?
                        {
                            Err(DatabaseError::DuplicateUniqueValue)
                        } else {
                            Ok(())
                        };
                    }
                }
                self.set(key, value)
            })
            .await
    }

    async fn del_index<V: TupleLike + ?Sized + MaybeSync>(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        index: &Index<'_, V>,
        tuple_id: &TupleId,
    ) -> Result<(), DatabaseError> {
        if matches!(index.ty, IndexType::PrimaryKey { .. }) {
            return Ok(());
        }
        table_codec
            .with_index(table_id, index, Some(tuple_id), async |key, _| {
                self.remove(key)
            })
            .await?;

        Ok(())
    }

    async fn append_tuple<I, S>(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        tuple: &TupleImpl,
        serializers: I,
        is_overwrite: bool,
    ) -> Result<(), DatabaseError>
    where
        I: IntoIterator<Item = S> + MaybeSend,
        I::IntoIter: MaybeSend,
        S: Borrow<TupleValueSerializableImpl>,
    {
        let tuple_id = tuple.pk().ok_or(DatabaseError::PrimaryKeyNotFound)?;
        let mut serializers = serializers.into_iter();
        let mut write_value = |value: &mut Bytes| tuple.serialize_to(&mut serializers, value);
        table_codec
            .with_tuple(
                table_id,
                tuple_id,
                Some((tuple.serialized_len_hint(), &mut write_value)),
                async |key, value| {
                    if !is_overwrite && self.exists(key).await? {
                        return Err(DatabaseError::DuplicatePrimaryKey);
                    }
                    self.set(key, value)
                },
            )
            .await
    }

    async fn remove_tuple(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        tuple_id: &TupleId,
    ) -> Result<(), DatabaseError> {
        table_codec
            .with_tuple(table_id, tuple_id, None, async |key, _| self.remove(key))
            .await
    }

    async fn get_tuple_by_id_into<I, S>(
        &self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        tuple_id: &TupleId,
        deserializers: I,
        total_len: usize,
        tuple: &mut Tuple,
    ) -> Result<bool, DatabaseError>
    where
        I: IntoIterator<Item = S> + MaybeSend,
        I::IntoIter: MaybeSend,
        S: Borrow<TupleValueSerializableImpl>,
    {
        table_codec
            .with_tuple_unchecked(table_id, tuple_id, None, async |key, _, pool| {
                let Some(bytes) = self.get_borrowed(key).await? else {
                    return Ok(false);
                };
                // SAFETY: `bytes` was read from `self`.
                unsafe {
                    TableCodec::decode_tuple_into(
                        tuple,
                        deserializers,
                        Some(tuple_id.clone()),
                        bytes.as_ref(),
                        total_len,
                        pool,
                        self.mapped_scope(),
                    )?
                };
                Ok(true)
            })
            .await
    }

    async fn rewrite_table_metadata(
        &mut self,
        table_codec: &mut TableCodec,
        arena: &(impl MetaArena + ?Sized),
        table: &TableCatalog,
    ) -> Result<(), DatabaseError> {
        let table_id = table.id();
        table_codec
            .with_columns_bound(table_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        table_codec
            .with_index_meta_bound(table_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        for column in table.columns().map(|column| arena.column(*column)) {
            table_codec.with_column(table_id, column, true, arena, |key, value| {
                self.set(key, value)
            })?;
        }
        for index_meta in table.indexes() {
            let index_meta = arena.index(*index_meta);
            table_codec.with_index_meta(
                table_id,
                index_meta.id,
                Some(index_meta),
                arena,
                |key, value| self.set(key, value),
            )?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn change_column(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table_name: &str,
        old_column_name: &str,
        new_column_name: &str,
        new_data_type: &LogicalType,
        default_change: &DefaultChange,
        not_null_change: &NotNullChange,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<TableCatalog, DatabaseError> {
        let table = self
            .load_table(table_codec, plan_arena, table_name, context)
            .await?
            .ok_or(DatabaseError::TableNotFound)?;
        let mut column_catalogs = Vec::with_capacity(table.columns_len());
        let mut found = false;

        if old_column_name != new_column_name && table.get_column_by_name(new_column_name).is_some()
        {
            return Err(DatabaseError::DuplicateColumn(new_column_name.to_string()));
        }

        for (position, column_ref) in table.columns().enumerate() {
            let mut new_column = plan_arena.column(*column_ref).clone();
            if new_column.name() == old_column_name {
                found = true;
                if new_column.datatype() != new_data_type {
                    if let Some(column_id) = new_column.id() {
                        table.ensure_no_foreign_key(
                            column_id,
                            &format!("change the type of column `{old_column_name}`"),
                            plan_arena,
                        )?;
                    }
                    if let Some(check) = table.check_reading(position, plan_arena)? {
                        return Err(DatabaseError::UnsupportedStmt(format!(
                            "cannot change the type of column `{old_column_name}`: check constraint `{}` reads it",
                            check.name
                        )));
                    }
                }
                new_column.set_name(new_column_name.to_string());
                if new_column.is_identity() {
                    ColumnCatalog::check_identity_type(new_column_name, new_data_type)?;
                }
                new_column.desc_mut().column_datatype = new_data_type.clone();
                match default_change {
                    DefaultChange::NoChange => {
                        if let Some(default_expr) = new_column.desc().default {
                            new_column.desc_mut().default = Some(default_expr.type_cast(
                                Cow::Borrowed(new_data_type),
                                false,
                                plan_arena,
                            )?);
                        }
                    }
                    DefaultChange::Set(default_expr) => {
                        new_column.desc_mut().default = Some(*default_expr);
                    }
                    DefaultChange::Drop => {
                        new_column.desc_mut().default = None;
                    }
                }
                match not_null_change {
                    NotNullChange::NoChange => {}
                    NotNullChange::Set => new_column.set_nullable(false),
                    NotNullChange::Drop => new_column.set_nullable(true),
                }
                if new_column.desc().is_primary() {
                    TableCodec::check_primary_key_type(new_data_type)?;
                    new_column.set_nullable(false);
                }
            }
            column_catalogs.push(new_column);
        }
        if !found {
            return Err(DatabaseError::column_not_found(old_column_name.to_string()));
        }

        let temp_table = TableCatalog::reload(
            table.id(),
            table.name().clone(),
            column_catalogs.clone().into_iter(),
            std::iter::empty(),
            Vec::new(),
            Vec::new(),
            plan_arena,
        )?;
        let index_metas = table
            .indexes()
            .map(|index_meta| {
                let index_meta = plan_arena.index(*index_meta);
                Ok(IndexMeta {
                    id: index_meta.id,
                    columns: index_meta.columns.clone(),
                    table_id: index_meta.table_id,
                    pk_ty: temp_table.primary_keys_type().clone(),
                    // Indexed column types cannot change during this metadata rewrite.
                    value_ty: index_meta.value_ty.clone(),
                    name: index_meta.name.clone(),
                    ty: index_meta.ty,
                })
            })
            .collect::<Result<Vec<_>, DatabaseError>>()?;
        let updated_table = TableCatalog::reload(
            table.id(),
            table.name().clone(),
            column_catalogs.into_iter(),
            index_metas.into_iter(),
            table.constraints().to_vec(),
            table.referenced_by().to_vec(),
            plan_arena,
        )?;
        self.rewrite_table_metadata(table_codec, plan_arena, &updated_table)
            .await?;
        table_codec
            .with_statistics_bound(updated_table.id(), async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        Ok(updated_table)
    }

    async fn add_column(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table_name: &str,
        column: &ColumnCatalog,
        if_not_exists: bool,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<(TableCatalog, ColumnId), DatabaseError> {
        let mut table = self
            .load_table(table_codec, plan_arena, table_name, context)
            .await?
            .ok_or(DatabaseError::TableNotFound)?;
        if !column.nullable() && column.default_value(plan_arena)?.is_none() {
            return Err(DatabaseError::NeedNullAbleOrDefault);
        }

        for col in table.columns().map(|column| plan_arena.column(*column)) {
            if col.name() == column.name() {
                return if if_not_exists {
                    Ok((table, col.id().unwrap()))
                } else {
                    Err(DatabaseError::DuplicateColumn(column.name().to_string()))
                };
            }
        }
        let col_id = table.add_column(column.clone(), plan_arena)?;

        if column.desc().is_unique() {
            let meta_ref = table.add_index_meta(
                format!("uk_{}", column.name()),
                vec![IndexedColumn {
                    id: col_id,
                    position: table.columns_len() - 1,
                }],
                vec![column.datatype().clone().into()],
                IndexType::Unique,
                plan_arena,
            )?;
            let meta = plan_arena.index(meta_ref);
            table_codec.with_index_meta(
                table.id(),
                meta.id,
                Some(meta),
                plan_arena,
                |key, value| self.set(key, value),
            )?;
        }

        let column = plan_arena.column(table.get_column_by_id(&col_id).unwrap().1);
        table_codec.with_column(table.id(), column, true, plan_arena, |key, value| {
            self.set(key, value)
        })?;

        Ok((table, col_id))
    }

    async fn drop_column(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table_name: &str,
        column_name: &str,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<TableCatalog, DatabaseError> {
        let table_catalog = self
            .load_table(table_codec, plan_arena, table_name, context)
            .await?
            .ok_or(DatabaseError::TableNotFound)?;
        let (position, column) = table_catalog.get_column_by_name(column_name).unwrap();
        let column_id = plan_arena.column(column).id().unwrap();

        table_catalog.ensure_no_foreign_key(
            column_id,
            &format!("drop column `{column_name}`"),
            plan_arena,
        )?;
        if let Some(foreign_key) = table_catalog
            .foreign_key_losing_index(|index| index.contains_column(column_id), plan_arena)
        {
            return Err(DatabaseError::UnsupportedStmt(format!(
                "cannot drop column `{column_name}`: foreign key `{}` needs an index on it",
                foreign_key.name
            )));
        }
        let mut changed = Vec::new();
        for constraint in table_catalog.constraints() {
            match constraint {
                Constraint::Check(check) => {
                    if check.reads(plan_arena, |read| read == position)? {
                        if check.reads(plan_arena, |read| read != position)? {
                            return Err(DatabaseError::UnsupportedStmt(format!(
                                "cannot drop column `{column_name}`: check constraint `{}` also reads other columns",
                                check.name
                            )));
                        }
                        changed.push((check.id, None));
                    } else if check.reads(plan_arena, |read| read > position)? {
                        let check = check.drop_position(position, plan_arena)?;
                        changed.push((check.id, Some(Constraint::Check(check))));
                    }
                }
                Constraint::ForeignKey(foreign_key) => {
                    if foreign_key.reads(|read| read > position) {
                        let mut foreign_key = foreign_key.clone();
                        foreign_key.drop_position(position);
                        changed.push((foreign_key.id, Some(Constraint::ForeignKey(foreign_key))));
                    }
                }
            }
        }
        table_codec.with_column(
            table_catalog.id(),
            plan_arena.column(column),
            false,
            plan_arena,
            |key, _| self.remove(key),
        )?;

        let table_id = table_catalog.id();
        for (constraint_id, constraint) in changed {
            table_codec.with_constraint(
                table_id,
                constraint_id,
                constraint.as_ref(),
                plan_arena,
                |key, value| match constraint {
                    Some(_) => self.set(key, value),
                    None => self.remove(key),
                },
            )?;
        }
        self.remove_column_statistics(table_codec, table_id, column_id, plan_arena)
            .await?;
        for index_meta in table_catalog.indexes.iter() {
            let index_meta = plan_arena.index(*index_meta);
            if index_meta.reads(|read| read == position) {
                table_codec.with_index_meta(
                    table_id,
                    index_meta.id,
                    None,
                    plan_arena,
                    |key, _| self.remove(key),
                )?;
                table_codec
                    .with_index_bound(table_id, index_meta.id, async |min, max, pool| {
                        self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                            .await
                    })
                    .await?;
                self.remove_index_statistics(table_codec, table_id, index_meta.id)
                    .await?;
            } else if index_meta.reads(|read| read > position) {
                let mut index_meta = index_meta.clone();
                index_meta.drop_position(position);
                table_codec.with_index_meta(
                    table_id,
                    index_meta.id,
                    Some(&index_meta),
                    plan_arena,
                    |key, value| self.set(key, value),
                )?;
            }
        }
        self.load_table(table_codec, plan_arena, table_name, context)
            .await?
            .ok_or(DatabaseError::TableNotFound)
    }

    async fn create_view(
        &mut self,
        table_codec: &mut TableCodec,
        arena: &mut (dyn MetaArena + '_),
        view: &View,
        or_replace: bool,
    ) -> Result<TableId, DatabaseError> {
        let view_id = match self.root_table(table_codec, &view.name, arena).await? {
            Some(meta) if !meta.is_view => return Err(DatabaseError::TableExists),
            Some(_) if !or_replace => return Err(DatabaseError::ViewExists),
            Some(meta) => meta.id,
            None => {
                self.create_root_table(table_codec, arena, view.name.clone(), true)
                    .await?
            }
        };
        table_codec.with_view_value(view_id, view, arena, |key, value| self.set(key, value))?;

        Ok(view_id)
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_table(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table_name: TableName,
        columns: Vec<ColumnCatalog>,
        composite_unique_keys: &[UniqueKey],
        indexes: &[IndexKey],
        if_not_exists: bool,
    ) -> Result<Option<TableCatalog>, DatabaseError> {
        match self
            .root_table(table_codec, &table_name, plan_arena)
            .await?
        {
            Some(meta) if meta.is_view => return Err(DatabaseError::ViewExists),
            Some(_) if if_not_exists => return Ok(None),
            Some(_) => return Err(DatabaseError::TableExists),
            None => (),
        }
        let table_id = self
            .create_root_table(table_codec, plan_arena, table_name.clone(), false)
            .await?;
        let mut table_catalog = TableCatalog::new(table_id, table_name, columns, plan_arena)?;

        for (_, column) in table_catalog.primary_keys() {
            TableCodec::check_primary_key_type(plan_arena.column(*column).datatype())?;
        }
        self.create_table_indexes(
            table_codec,
            plan_arena,
            &mut table_catalog,
            composite_unique_keys,
            indexes,
        )?;

        for column in table_catalog
            .columns()
            .map(|column| plan_arena.column(*column))
        {
            table_codec.with_column(table_id, column, true, plan_arena, |key, value| {
                self.set(key, value)
            })?;
        }

        Ok(Some(table_catalog))
    }

    fn create_checks(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table: &mut TableCatalog,
        checks: &[CheckDef],
    ) -> Result<(), DatabaseError> {
        let table_id = table.id();
        for check in checks {
            let constraint = table.add_check(check.name.clone(), check.expr);
            table_codec.with_constraint(
                table_id,
                constraint.id(),
                Some(constraint),
                plan_arena,
                |key, value| self.set(key, value),
            )?;
        }
        Ok(())
    }

    async fn create_foreign_key(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table: &mut TableCatalog,
        foreign_key: &ForeignKeyDef,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<(Option<ReferencedByUpdate>, Option<IndexMetaRef>), DatabaseError> {
        let duplicate = |names: &[String]| {
            names
                .iter()
                .enumerate()
                .find(|(i, name)| names[..*i].contains(name))
                .map(|(_, name)| name.clone())
        };
        if let Some(name) =
            duplicate(&foreign_key.columns).or_else(|| duplicate(&foreign_key.parent_columns))
        {
            return Err(DatabaseError::InvalidValue(format!(
                "foreign key `{}`: column `{}` is listed twice",
                foreign_key.name, name
            )));
        }
        let parent = if foreign_key.parent_table == *table.name() {
            None
        } else {
            let parent = self
                .load_table(table_codec, plan_arena, &foreign_key.parent_table, context)
                .await?
                .ok_or(DatabaseError::TableNotFound)?;
            Some(parent)
        };
        let (columns, value_ty, parent_index_id) = {
            let parent = parent.as_ref().unwrap_or(table);
            let parent_index = parent
                .indexes()
                .map(|index| plan_arena.index(*index))
                .find(|index| {
                    let references = || {
                        index.columns.len() == foreign_key.parent_columns.len()
                            && index.columns.iter().zip(&foreign_key.parent_columns).all(
                                |(column, name)| {
                                    let column = parent.columns().as_slice()[column.position];
                                    plan_arena.column(column).name() == name
                                },
                            )
                    };
                    match index.ty {
                        IndexType::PrimaryKey { .. } => {
                            foreign_key.parent_columns.is_empty() || references()
                        }
                        IndexType::Unique => references(),
                        IndexType::Normal | IndexType::Composite => false,
                    }
                })
                .ok_or_else(|| {
                    DatabaseError::UnsupportedStmt(format!(
                        "foreign key `{}`: the referenced columns are not the primary key or a unique key of `{}`",
                        foreign_key.name,
                        parent.name()
                    ))
                })?;
            if foreign_key.columns.len() != parent_index.columns.len() {
                return Err(DatabaseError::InvalidValue(format!(
                    "foreign key `{}` has {} columns but references {}",
                    foreign_key.name,
                    foreign_key.columns.len(),
                    parent_index.columns.len()
                )));
            }
            let mut columns = Vec::with_capacity(foreign_key.columns.len());
            let mut value_ty = Vec::with_capacity(foreign_key.columns.len());
            for (name, parent_column) in foreign_key.columns.iter().zip(&parent_index.columns) {
                let (position, child_column) = table
                    .get_column_by_name(name)
                    .ok_or_else(|| DatabaseError::column_not_found(name.clone()))?;
                let child_column = plan_arena.column(child_column);
                let parent_column =
                    plan_arena.column(parent.columns().as_slice()[parent_column.position]);
                if child_column.datatype() != parent_column.datatype() {
                    return Err(DatabaseError::InvalidValue(format!(
                        "foreign key `{}`: column `{}` ({}) references `{}`.`{}` ({}) of a different type",
                        foreign_key.name,
                        child_column.name(),
                        child_column.datatype(),
                        parent.name(),
                        parent_column.name(),
                        parent_column.datatype()
                    )));
                }
                let id = child_column
                    .id()
                    .ok_or_else(|| DatabaseError::column_not_found(name.clone()))?;
                columns.push(IndexedColumn { id, position });
                value_ty.push(child_column.datatype().clone().into());
            }
            (columns, value_ty, parent_index.id)
        };
        let created_index = match &foreign_key.index {
            _ if table
                .indexes()
                .any(|index| plan_arena.index(*index).leads_with(&columns)) =>
            {
                None
            }
            None => {
                return Err(DatabaseError::UnsupportedStmt(format!(
                    "foreign key `{}`: no index of `{}` leads with its columns",
                    foreign_key.name,
                    table.name()
                )))
            }
            Some(index_name) => {
                let ty = if columns.len() > 1 {
                    IndexType::Composite
                } else {
                    IndexType::Normal
                };
                Some(self.write_index_meta(
                    table_codec,
                    plan_arena,
                    table,
                    index_name.clone(),
                    columns.clone(),
                    value_ty,
                    ty,
                )?)
            }
        };
        let table_id = table.id();
        let parent_table_id = parent.as_ref().map_or(table_id, TableCatalog::id);
        let constraint = table.add_foreign_key(
            foreign_key.name.clone(),
            columns,
            parent_table_id,
            parent_index_id,
        );
        let reference = ForeignKeyRef {
            table_id,
            constraint_id: constraint.id(),
            index_id: parent_index_id,
        };
        table_codec.with_constraint(
            table_id,
            reference.constraint_id,
            Some(constraint),
            plan_arena,
            |key, value| self.set(key, value),
        )?;
        table_codec.with_referenced_by(parent_table_id, &reference, |key, value| {
            self.set(key, value)
        })?;
        for related in [Some(&*table), parent.as_ref()].into_iter().flatten() {
            table_codec.with_table_name(related.id(), Some(related.name()), |key, value| {
                self.set(key, value)
            })?;
        }
        let update = match parent {
            None => {
                table.add_referenced_by(reference);
                None
            }
            Some(_) => Some(ReferencedByUpdate::Add(parent_table_id, reference)),
        };
        Ok((update, created_index))
    }

    async fn drop_constraint(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table_name: &str,
        constraint_name: &str,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<Option<(TableCatalog, Option<ReferencedByUpdate>)>, DatabaseError> {
        let table = self
            .load_table(table_codec, plan_arena, table_name, context)
            .await?
            .ok_or(DatabaseError::TableNotFound)?;
        let Some(constraint) = table.constraint(constraint_name) else {
            return Ok(None);
        };
        table_codec.with_constraint(table.id(), constraint.id(), None, plan_arena, |key, _| {
            self.remove(key)
        })?;
        let mut update = None;
        if let Constraint::ForeignKey(foreign_key) = constraint {
            let reference = ForeignKeyRef {
                table_id: table.id(),
                constraint_id: foreign_key.id,
                index_id: foreign_key.parent_index_id,
            };
            let parent_table_id = foreign_key.parent_table_id;
            table_codec
                .with_referenced_by(parent_table_id, &reference, |key, _| self.remove(key))?;
            if parent_table_id != table.id() {
                update = Some(ReferencedByUpdate::Remove(parent_table_id, reference));
            }
        }
        let table = self
            .load_table(table_codec, plan_arena, table_name, context)
            .await?
            .ok_or(DatabaseError::TableNotFound)?;
        Ok(Some((table, update)))
    }

    /// The table or view registered under `table_name`.
    async fn root_table(
        &self,
        table_codec: &mut TableCodec,
        table_name: &str,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<Option<TableMeta>, DatabaseError> {
        let bytes = table_codec
            .with_root_table(table_name, None, arena, async |key, _| {
                self.get_borrowed(key).await
            })
            .await?;
        bytes
            .map(|bytes| TableCodec::decode_root_table::<Self>(bytes.as_ref(), arena))
            .transpose()
    }

    /// Registers a new table or view under `table_name` with the next id.
    async fn create_root_table(
        &mut self,
        table_codec: &mut TableCodec,
        arena: &(impl MetaArena + ?Sized),
        table_name: TableName,
        is_view: bool,
    ) -> Result<TableId, DatabaseError> {
        let table_id = table_codec
            .with_next_table_id(async |key| {
                let table_id = match self.get_borrowed(key).await? {
                    Some(bytes) => {
                        TableId::from_le_bytes(bytes.as_ref().try_into().map_err(|_| {
                            DatabaseError::InvalidValue("next table id".to_string())
                        })?)
                    }
                    None => 0,
                };
                self.set(key, &(table_id + 1).to_le_bytes())?;
                Ok(table_id)
            })
            .await?;
        let meta = TableMeta::new(table_name.clone(), table_id, is_view);
        table_codec
            .with_root_table(&table_name, Some(&meta), arena, async |key, value| {
                self.set(key, value)
            })
            .await?;
        Ok(table_id)
    }

    async fn drop_view(
        &mut self,
        table_codec: &mut TableCodec,
        arena: &mut (dyn MetaArena + '_),
        view_name: TableName,
        if_exists: bool,
    ) -> Result<bool, DatabaseError> {
        let Some(meta) = self
            .root_table(table_codec, &view_name, arena)
            .await?
            .filter(|meta| meta.is_view)
        else {
            if if_exists {
                return Ok(false);
            } else {
                return Err(DatabaseError::ViewNotFound);
            }
        };

        table_codec
            .with_view(meta.id, async |key, _| self.remove(key))
            .await?;
        table_codec
            .with_root_table(&view_name, None, arena, async |key, _| self.remove(key))
            .await?;

        Ok(true)
    }

    async fn drop_index(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table_name: &str,
        index_name: &str,
        if_exists: bool,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<Option<(TableCatalog, IndexId)>, DatabaseError> {
        let table = self
            .load_table(table_codec, plan_arena, table_name, context)
            .await?
            .ok_or(DatabaseError::TableNotFound)?;
        let Some(index_meta_ref) = table
            .indexes
            .iter()
            .copied()
            .find(|index| plan_arena.index(*index).name == index_name)
        else {
            if if_exists {
                return Ok(None);
            } else {
                return Err(DatabaseError::TableNotFound);
            }
        };
        let index_meta = plan_arena.index(index_meta_ref);
        match index_meta.ty {
            IndexType::PrimaryKey { .. } => return Err(DatabaseError::InvalidIndex),
            IndexType::Unique | IndexType::Normal | IndexType::Composite => (),
        }
        if table
            .referenced_by()
            .iter()
            .any(|reference| reference.index_id == index_meta.id)
        {
            return Err(DatabaseError::UnsupportedStmt(format!(
                "cannot drop index `{index_name}`: a foreign key references it"
            )));
        }
        if let Some(foreign_key) =
            table.foreign_key_losing_index(|index| index.id == index_meta.id, plan_arena)
        {
            return Err(DatabaseError::UnsupportedStmt(format!(
                "cannot drop index `{index_name}`: foreign key `{}` needs it",
                foreign_key.name
            )));
        }

        let index_id = index_meta.id;
        table_codec.with_index_meta(table.id(), index_id, None, plan_arena, |key, _| {
            self.remove(key)
        })?;

        table_codec
            .with_index_bound(table.id(), index_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        self.remove_index_statistics(table_codec, table.id(), index_id)
            .await?;

        self.load_table(table_codec, plan_arena, table_name, context)
            .await?
            .map(|table| (table, index_id))
            .map(Some)
            .ok_or(DatabaseError::TableNotFound)
    }

    async fn drop_table(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        table_name: TableName,
        if_exists: bool,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<Option<Vec<ReferencedByUpdate>>, DatabaseError> {
        let Some(table) = self
            .load_table(table_codec, plan_arena, &table_name, context)
            .await?
        else {
            if if_exists {
                return Ok(None);
            } else {
                return Err(DatabaseError::TableNotFound);
            }
        };
        let table_id = table.id();
        if let Some(reference) = table
            .referenced_by()
            .iter()
            .find(|reference| reference.table_id != table_id)
        {
            let child = self
                .table_name(table_codec, reference.table_id)
                .await?
                .unwrap_or_else(|| reference.table_id.to_string());
            return Err(DatabaseError::UnsupportedStmt(format!(
                "cannot drop table `{table_name}`: a foreign key of table `{child}` references it"
            )));
        }
        let mut updates = Vec::new();
        for foreign_key in table
            .foreign_keys()
            .filter(|foreign_key| foreign_key.parent_table_id != table_id)
        {
            let parent_id = foreign_key.parent_table_id;
            let reference = ForeignKeyRef {
                table_id,
                constraint_id: foreign_key.id,
                index_id: foreign_key.parent_index_id,
            };
            table_codec.with_referenced_by(parent_id, &reference, |key, _| self.remove(key))?;
            updates.push(ReferencedByUpdate::Remove(parent_id, reference));
        }

        self.drop_data(table_codec, table_id).await?;

        table_codec
            .with_columns_bound(table_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        table_codec
            .with_index_meta_bound(table_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        table_codec
            .with_constraints_bound(table_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        table_codec
            .with_referenced_by_bound(table_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        table_codec.with_table_name(table_id, None, |key, _| self.remove(key))?;

        table_codec
            .with_root_table(table_name.as_ref(), None, plan_arena, async |key, _| {
                self.remove(key)
            })
            .await?;

        Ok(Some(updates))
    }

    /// Moves the table to `new_name`; rows, columns and indexes are keyed by id and stay put.
    async fn rename_table(
        &mut self,
        table_codec: &mut TableCodec,
        plan_arena: &mut (dyn MetaArena + '_),
        old_name: &str,
        new_name: TableName,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<TableCatalog, DatabaseError> {
        let meta = self
            .root_table(table_codec, old_name, plan_arena)
            .await?
            .filter(|meta| !meta.is_view)
            .ok_or(DatabaseError::TableNotFound)?;
        if old_name != new_name.as_str() {
            match self.root_table(table_codec, &new_name, plan_arena).await? {
                Some(meta) if meta.is_view => return Err(DatabaseError::ViewExists),
                Some(_) => return Err(DatabaseError::TableExists),
                None => (),
            }
            table_codec
                .with_root_table(old_name, None, plan_arena, async |key, _| self.remove(key))
                .await?;
            let meta = TableMeta::new(new_name.clone(), meta.id, false);
            table_codec
                .with_root_table(&new_name, Some(&meta), plan_arena, async |key, value| {
                    self.set(key, value)
                })
                .await?;
            if self.table_name(table_codec, meta.id).await?.is_some() {
                table_codec
                    .with_table_name(meta.id, Some(&new_name), |key, value| self.set(key, value))?;
            }
        }
        self.load_table(table_codec, plan_arena, &new_name, context)
            .await?
            .ok_or(DatabaseError::TableNotFound)
    }

    async fn identity_counter(
        &self,
        table_codec: &mut TableCodec,
        table_id: TableId,
    ) -> Result<Option<i64>, DatabaseError> {
        table_codec
            .with_identity_counter(table_id, async |key| {
                self.get_borrowed(key)
                    .await?
                    .map(|bytes| TableCodec::decode_identity_counter(bytes.as_ref()))
                    .transpose()
            })
            .await
    }

    async fn set_identity_counter(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        counter: i64,
    ) -> Result<(), DatabaseError> {
        table_codec
            .with_identity_counter(table_id, async |key| self.set(key, &counter.to_le_bytes()))
            .await
    }

    async fn drop_data(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
    ) -> Result<(), DatabaseError> {
        table_codec
            .with_identity_counter(table_id, async |key| self.remove(key))
            .await?;
        table_codec
            .with_tuple_bound(table_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        table_codec
            .with_all_index_bound(table_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        table_codec
            .with_statistics_bound(table_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await
    }

    #[allow(clippy::too_many_arguments)]
    fn view<'a>(
        &'a self,
        names: &NameMapping,
        table_cache: &'a TableCache,
        view_cache: &'a ViewCache,
        scala_functions: &'a ScalaFunctions,
        table_functions: &'a TableFunctions,
        aggregate_functions: &'a AggFunctions,
        view_name: &str,
    ) -> Result<Option<&'a View>, DatabaseError> {
        let _ = (
            table_cache,
            scala_functions,
            table_functions,
            aggregate_functions,
        );
        Ok(names.view(view_cache, view_name))
    }

    async fn load_view(
        &self,
        table_codec: &mut TableCodec,
        table_arena: &TableArenaCell,
        scala_functions: &ScalaFunctions,
        table_functions: &TableFunctions,
        aggregate_functions: &AggFunctions,
        view_name: TableName,
    ) -> Result<Option<(TableId, View)>, DatabaseError> {
        let Some(meta) = self
            .root_table(table_codec, &view_name, &mut *table_arena.borrow_mut())
            .await?
            .filter(|meta| meta.is_view)
        else {
            return Ok(None);
        };
        table_codec
            .with_view(meta.id, async |key, _| {
                let Some(bytes) = self.get_borrowed(key).await? else {
                    return Ok(None);
                };
                TableCodec::decode_view::<Self>(
                    bytes.as_ref(),
                    scala_functions,
                    table_functions,
                    aggregate_functions,
                    table_arena.borrow_mut(),
                )
                .map(|view| Some((meta.id, view)))
            })
            .await
    }

    async fn views<'a>(
        &'a self,
        table_codec: &mut TableCodec,
    ) -> Result<ViewIter<'a, Self>, DatabaseError> {
        table_codec
            .with_view_bound(async |min, max, pool| {
                Ok(ViewIter {
                    iter: self
                        .range(Bound::Included(min), Bound::Included(max), pool)
                        .await?,
                })
            })
            .await
    }

    fn table<'a>(
        &self,
        names: &NameMapping,
        table_cache: &'a TableCache,
        table_name: &str,
    ) -> Result<Option<&'a TableCatalog>, DatabaseError> {
        Ok(names.table(table_cache, table_name))
    }

    async fn load_table(
        &self,
        table_codec: &mut TableCodec,
        arena: &mut (impl MetaArena + ?Sized),
        table_name: &str,
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<Option<TableCatalog>, DatabaseError> {
        let Some(meta) = self
            .root_table(table_codec, table_name, arena)
            .await?
            .filter(|meta| !meta.is_view)
        else {
            return Ok(None);
        };
        let Some((columns, indexes, constraints)) = self
            .table_collect(table_codec, meta.id, arena, context)
            .await?
        else {
            return Ok(None);
        };
        let referenced_by = self.referenced_by(table_codec, meta.id).await?;
        TableCatalog::reload(
            meta.id,
            meta.table_name,
            columns.into_iter(),
            indexes.into_iter(),
            constraints,
            referenced_by,
            arena,
        )
        .map(Some)
    }

    async fn referenced_by(
        &self,
        table_codec: &mut TableCodec,
        table_id: TableId,
    ) -> Result<Vec<ForeignKeyRef>, DatabaseError> {
        table_codec
            .with_referenced_by_bound(table_id, async |min, max, pool| {
                let mut iter = self
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?;
                let mut referenced_by = Vec::new();
                while let Some((key, value)) = iter.try_next().await? {
                    referenced_by.push(TableCodec::decode_referenced_by(key, value)?);
                }
                iter.recycle(pool);
                Ok(referenced_by)
            })
            .await
    }

    async fn table_name(
        &self,
        table_codec: &mut TableCodec,
        table_id: TableId,
    ) -> Result<Option<TableName>, DatabaseError> {
        let key = table_codec.with_table_name(table_id, None, |key, _| Ok(key.to_vec()))?;
        Ok(self
            .get_borrowed(&key)
            .await?
            .map(|bytes| String::from_utf8_lossy(bytes.as_ref()).into_owned()))
    }

    async fn tables<'a>(
        &'a self,
        table_codec: &mut TableCodec,
    ) -> Result<TableIter<'a, Self>, DatabaseError> {
        table_codec
            .with_root_table_bound(async |min, max, pool| {
                Ok(TableIter {
                    iter: self
                        .range(Bound::Included(min), Bound::Included(max), pool)
                        .await?,
                })
            })
            .await
    }

    async fn save_column_statistics(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        column_id: ColumnId,
        meta: &HistogramMeta,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        table_codec
            .with_column_statistics(
                table_id,
                column_id,
                Some(meta),
                arena,
                async |key, value| self.set(key, value),
            )
            .await
    }

    async fn column_statistics(
        &self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        column_id: ColumnId,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<Option<HistogramMeta>, DatabaseError> {
        let value = table_codec
            .with_column_statistics(table_id, column_id, None, arena, async |key, _| {
                self.get_borrowed(key).await
            })
            .await?;
        value
            .map(|bytes| TableCodec::decode_column_statistics::<Self>(bytes.as_ref(), arena))
            .transpose()
    }

    async fn remove_column_statistics(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        column_id: ColumnId,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        table_codec
            .with_column_statistics(table_id, column_id, None, arena, async |key, _| {
                self.remove(key)
            })
            .await
    }

    fn save_index_statistics(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        index_statistics: IndexStatistics,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        let index_id = index_statistics.index_id();
        let (root, buckets, cm_sketch, top_n) = index_statistics.into_parts();
        table_codec.with_index_statistics(
            table_id,
            index_id,
            Some(&root),
            arena,
            |key, value| self.set(key, value),
        )?;
        let (sketch_meta, sketch_pages) =
            cm_sketch.into_storage_parts(COUNT_MIN_SKETCH_STORAGE_PAGE_LEN);
        table_codec.with_index_statistics_sketch_meta(
            table_id,
            index_id,
            Some(&sketch_meta),
            arena,
            |key, value| self.set(key, value),
        )?;
        for sketch_page in sketch_pages {
            table_codec.with_index_statistics_sketch_page(
                table_id,
                index_id,
                &sketch_page,
                true,
                arena,
                |key, value| self.set(key, value),
            )?;
        }

        for (ordinal, bucket) in buckets.iter().enumerate() {
            table_codec.with_index_statistics_bucket(
                table_id,
                index_id,
                ordinal as u32,
                Some(bucket),
                arena,
                |key, value| self.set(key, value),
            )?;
        }
        table_codec.with_index_statistics_top_n(
            table_id,
            index_id,
            Some(&top_n),
            arena,
            |key, value| self.set(key, value),
        )?;

        Ok(())
    }

    async fn index_statistics(
        &self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        index_id: IndexId,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<Option<IndexStatistics>, DatabaseError> {
        table_codec
            .with_index_statistics_bound(table_id, index_id, async |min, max, pool| {
                let mut iter = self
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?;
                let mut root = None;
                let mut buckets = Vec::new();
                let mut sketch_meta = None;
                let mut sketch_pages = Vec::<CountMinSketchPage>::new();
                let mut top_n = None;

                while let Some((key, value)) = iter.try_next().await? {
                    match TableCodec::decode_index_statistics_codec_type(key)? {
                        IndexStatisticsCodecType::Root => {
                            root = Some(TableCodec::decode_index_statistics::<Self>(value, arena)?);
                        }
                        IndexStatisticsCodecType::SketchMeta => {
                            sketch_meta = Some(TableCodec::decode_index_statistics_sketch_meta::<
                                Self,
                            >(value, arena)?);
                        }
                        IndexStatisticsCodecType::SketchPage => {
                            sketch_pages.push(TableCodec::decode_index_statistics_sketch_page::<
                                Self,
                            >(value, arena)?);
                        }
                        IndexStatisticsCodecType::Bucket => {
                            buckets.push(TableCodec::decode_index_statistics_bucket::<Self>(
                                value, arena,
                            )?);
                        }
                        IndexStatisticsCodecType::TopN => {
                            top_n = Some(TableCodec::decode_index_statistics_top_n::<Self>(
                                value, arena,
                            )?);
                        }
                    }
                }
                iter.recycle(pool);

                match (root, sketch_meta) {
                    (Some(root), Some(sketch_meta)) => {
                        let sketch = CountMinSketch::from_storage_parts(sketch_meta, sketch_pages)?;
                        IndexStatistics::from_parts(root, buckets, sketch, top_n).map(Some)
                    }
                    (None, None)
                        if buckets.is_empty() && sketch_pages.is_empty() && top_n.is_none() =>
                    {
                        Ok(None)
                    }
                    _ => Err(DatabaseError::InvalidValue(
                        "statistics meta is incomplete".to_string(),
                    )),
                }
            })
            .await
    }

    async fn remove_index_statistics(
        &mut self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        index_id: IndexId,
    ) -> Result<(), DatabaseError> {
        table_codec
            .with_index_statistics_bound(table_id, index_id, async |min, max, pool| {
                self.remove_range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        Ok(())
    }

    #[allow(clippy::type_complexity)]
    async fn table_collect(
        &self,
        table_codec: &mut TableCodec,
        table_id: TableId,
        arena: &mut (impl MetaArena + ?Sized),
        context: &mut ReferenceDecodeContext<'_, Self>,
    ) -> Result<Option<(Vec<ColumnCatalog>, Vec<IndexMeta>, Vec<Constraint>)>, DatabaseError> {
        let columns = table_codec
            .with_columns_bound(table_id, async |min, max, pool| {
                let mut iter = self
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?;
                let mut columns = Vec::new();
                while let Some((_, value)) = iter.try_next().await? {
                    let mut cursor = Cursor::new(value);
                    columns.push(TableCodec::decode_column(&mut cursor, arena, context)?);
                }
                iter.recycle(pool);
                Ok::<_, DatabaseError>(columns)
            })
            .await?;
        if columns.is_empty() {
            return Ok(None);
        }
        let index_metas = table_codec
            .with_index_meta_bound(table_id, async |min, max, pool| {
                let mut iter = self
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?;
                let mut index_metas = Vec::new();
                while let Some((_, value)) = iter.try_next().await? {
                    index_metas.push(TableCodec::decode_index_meta::<Self>(value, arena)?);
                }
                iter.recycle(pool);
                Ok::<_, DatabaseError>(index_metas)
            })
            .await?;
        let constraints = table_codec
            .with_constraints_bound(table_id, async |min, max, pool| {
                let mut iter = self
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?;
                let mut constraints = Vec::new();
                while let Some((_, value)) = iter.try_next().await? {
                    let mut cursor = Cursor::new(value);
                    constraints.push(TableCodec::decode_constraint(&mut cursor, arena, context)?);
                }
                iter.recycle(pool);
                Ok::<_, DatabaseError>(constraints)
            })
            .await?;
        Ok(Some((columns, index_metas, constraints)))
    }

    fn create_table_indexes(
        &mut self,
        table_codec: &mut TableCodec,
        arena: &mut (impl MetaArena + ?Sized),
        table: &mut TableCatalog,
        composite_unique_keys: &[UniqueKey],
        indexes: &[IndexKey],
    ) -> Result<(), DatabaseError> {
        let table_id = table.id();
        let single_primary_key = table.primary_keys().len() == 1;

        let mut position = 0;
        while position < table.columns_len() {
            let column = table.column_ref(position).unwrap();
            position += 1;
            let col = arena.column(column);
            let col_id = col.id().ok_or(DatabaseError::PrimaryKeyNotFound)?;
            if (single_primary_key && col.desc().is_primary()) || !col.desc().is_unique() {
                continue;
            }
            let index_name = format!("uk_{}_index", col.name());
            let value_ty = vec![col.datatype().clone().into()];
            let columns = vec![IndexedColumn {
                id: col_id,
                position: position - 1,
            }];
            table.add_index_meta(index_name, columns, value_ty, IndexType::Unique, arena)?;
        }
        let primary_keys = table
            .primary_keys()
            .iter()
            .map(|&(position, column)| {
                let id = arena
                    .column(column)
                    .id()
                    .ok_or(DatabaseError::PrimaryKeyNotFound)?;
                Ok(IndexedColumn { id, position })
            })
            .collect::<Result<Vec<_>, DatabaseError>>()?;
        let pk_index_ty = IndexType::PrimaryKey {
            is_multiple: primary_keys.len() != 1,
        };
        let pk_value_ty = table
            .primary_keys_type()
            .as_slice()
            .iter()
            .cloned()
            .map(IndexValType::from)
            .collect();
        table.add_index_meta(
            "pk_index".to_string(),
            primary_keys,
            pk_value_ty,
            pk_index_ty,
            arena,
        )?;

        fn columns(
            table: &TableCatalog,
            arena: &(impl MetaArena + ?Sized),
            positions: &[usize],
        ) -> Result<Vec<IndexedColumn>, DatabaseError> {
            positions
                .iter()
                .map(|&position| {
                    let id = table
                        .column_ref(position)
                        .and_then(|column| arena.column(column).id())
                        .ok_or(DatabaseError::InvalidIndex)?;
                    Ok(IndexedColumn { id, position })
                })
                .collect()
        }
        for (i, key) in composite_unique_keys.iter().enumerate() {
            let columns = columns(table, arena, &key.column_positions)?;
            let name = format!("uk_composite_index_{}", i + 1);
            let value_ty = key.index_val_ty.clone();
            table.add_index_meta(name, columns, value_ty, IndexType::Unique, arena)?;
        }
        for index in indexes {
            let columns = columns(table, arena, &index.column_positions)?;
            let ty = if columns.len() == 1 {
                IndexType::Normal
            } else {
                IndexType::Composite
            };
            let value_ty = index.index_val_ty.clone();
            table.add_index_meta(index.name.clone(), columns, value_ty, ty, arena)?;
        }

        for &meta_ref in table.indexes() {
            let meta = arena.index(meta_ref);
            table_codec.with_index_meta(table_id, meta.id, Some(meta), arena, |key, value| {
                self.set(key, value)
            })?;
        }

        Ok(())
    }

    async fn get_borrowed<'a>(
        &'a self,
        key: &[u8],
    ) -> Result<Option<Self::BorrowedBytes<'a>>, DatabaseError>;

    fn point_cursor(&self) -> Result<Self::PointCursor<'_>, DatabaseError>;

    async fn get_at<'a>(
        &'a self,
        _cursor: &Self::PointCursor<'a>,
        key: &[u8],
    ) -> Result<Option<Self::BorrowedBytes<'a>>, DatabaseError> {
        self.get_borrowed(key).await
    }

    async fn exists(&self, key: &[u8]) -> Result<bool, DatabaseError> {
        Ok(self.get_borrowed(key).await?.is_some())
    }

    fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), DatabaseError>;

    fn remove(&mut self, key: &[u8]) -> Result<(), DatabaseError>;

    async fn range<'txn, 'key>(
        &'txn self,
        min: Bound<&'key [u8]>,
        max: Bound<&'key [u8]>,
        pool: &mut BytesPool,
    ) -> Result<Self::IterType<'txn>, DatabaseError>;

    async fn range_rev<'txn, 'key>(
        &'txn self,
        min: Bound<&'key [u8]>,
        max: Bound<&'key [u8]>,
        pool: &mut BytesPool,
    ) -> Result<Self::RevIterType<'txn>, DatabaseError>;

    async fn remove_range(
        &mut self,
        min: Bound<&[u8]>,
        max: Bound<&[u8]>,
        pool: &mut BytesPool,
    ) -> Result<(), DatabaseError> {
        const DELETE_BATCH_SIZE: usize = 1024;

        let mut lower = owned_bound(min);
        let upper = owned_bound(max);
        let mut data_keys = Vec::with_capacity(DELETE_BATCH_SIZE);

        loop {
            data_keys.clear();
            let mut iter = self
                .range(
                    bytes_bound_as_slice(&lower),
                    bytes_bound_as_slice(&upper),
                    pool,
                )
                .await?;

            while data_keys.len() < DELETE_BATCH_SIZE {
                let Some((key, _)) = iter.try_next().await? else {
                    break;
                };
                data_keys.push(key.to_vec());
            }
            iter.recycle(pool);

            let Some(last_key) = data_keys.pop() else {
                return Ok(());
            };
            let batch_full = data_keys.len() + 1 == DELETE_BATCH_SIZE;

            for key in data_keys.drain(..) {
                self.remove(&key)?;
            }
            self.remove(&last_key)?;

            if !batch_full {
                return Ok(());
            }
            reuse_bound_as_excluded(&mut lower, &last_key);
        }
    }

    async fn commit(self) -> Result<(), DatabaseError>;
}

pub(crate) fn owned_bound(bound: Bound<&[u8]>) -> Bound<Bytes> {
    match bound {
        Bound::Included(bytes) => Bound::Included(bytes.to_vec()),
        Bound::Excluded(bytes) => Bound::Excluded(bytes.to_vec()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

pub(crate) fn reuse_bound_as_excluded(bound: &mut Bound<Bytes>, key: &[u8]) {
    let mut bytes = match mem::replace(bound, Bound::Unbounded) {
        Bound::Included(bytes) | Bound::Excluded(bytes) => bytes,
        Bound::Unbounded => Vec::new(),
    };
    bytes.clear();
    bytes.extend_from_slice(key);
    *bound = Bound::Excluded(bytes);
}

#[cfg(any(test, all(not(target_arch = "wasm32"), feature = "lmdb")))]
pub(crate) fn bounds_contain(min: Bound<&[u8]>, max: Bound<&[u8]>, key: &[u8]) -> bool {
    std::ops::RangeBounds::<[u8]>::contains(&(min, max), key)
}

pub(crate) fn bytes_bound_as_slice(bound: &Bound<Bytes>) -> Bound<&[u8]> {
    match bound {
        Bound::Included(bytes) => Bound::Included(bytes.as_slice()),
        Bound::Excluded(bytes) => Bound::Excluded(bytes.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

#[inline]
fn fill_default_bound<'a>(bound: Bound<&'a [u8]>, default: &'a [u8]) -> Bound<&'a [u8]> {
    match bound {
        Bound::Included(bytes) => Bound::Included(bytes),
        Bound::Excluded(bytes) => Bound::Excluded(bytes),
        Bound::Unbounded => Bound::Included(default),
    }
}

#[inline]
fn encode_bound_key(buffer: &mut Bytes, key: &[u8], is_upper: bool) {
    buffer.clear();
    buffer.extend_from_slice(key);
    if is_upper {
        buffer.push(BOUND_MAX_TAG);
    }
}

#[maybe_async]
#[inline]
async fn encode_bound<'a>(
    table_codec: &mut TableCodec,
    bound: &Bound<RangeValue>,
    is_upper: bool,
    buffer: &'a mut Bytes,
    params: &IndexImplParams<'_, impl StorageTransaction>,
    inner: &IndexImplEnum,
) -> Result<Bound<&'a [u8]>, DatabaseError> {
    match bound {
        Bound::Included(val) => {
            inner
                .bound_key(table_codec, params, val.value()?, is_upper, buffer)
                .await?;
            Ok(Bound::Included(buffer.as_slice()))
        }
        Bound::Excluded(val) => {
            inner
                .bound_key(table_codec, params, val.value()?, !is_upper, buffer)
                .await?;
            Ok(Bound::Excluded(buffer.as_slice()))
        }
        Bound::Unbounded => Ok(Bound::Unbounded),
    }
}

#[maybe_async]
trait IndexImpl<T: StorageTransaction> {
    async fn index_lookup_into(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        key: &[u8],
        value: &[u8],
        params: &IndexImplParams<T>,
        cover_mapping: Option<&TupleMapping>,
    ) -> Result<(), DatabaseError>;

    async fn eq_to_res<'a>(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        value: &DataValue,
        params: &IndexImplParams<'a, T>,
        encode_min: &mut Bytes,
        encode_max: &mut Bytes,
    ) -> Result<IndexResult<'a, T>, DatabaseError>;

    async fn bound_key(
        &self,
        table_codec: &mut TableCodec,
        params: &IndexImplParams<T>,
        value: &DataValue,
        is_upper: bool,
        out: &mut Bytes,
    ) -> Result<(), DatabaseError>;
}

enum IndexImplEnum {
    PrimaryKey(PrimaryKeyIndexImpl),
    Unique(UniqueIndexImpl),
    Normal(NormalIndexImpl),
    Composite(CompositeIndexImpl),
    Covered(CoveredIndexImpl),
}

impl IndexImplEnum {
    fn instance(index_type: IndexType, covered: bool) -> IndexImplEnum {
        match index_type {
            IndexType::PrimaryKey { .. } => IndexImplEnum::PrimaryKey(PrimaryKeyIndexImpl),
            _ if covered => IndexImplEnum::Covered(CoveredIndexImpl),
            IndexType::Unique => IndexImplEnum::Unique(UniqueIndexImpl),
            IndexType::Normal => IndexImplEnum::Normal(NormalIndexImpl),
            IndexType::Composite => IndexImplEnum::Composite(CompositeIndexImpl),
        }
    }
}

struct PrimaryKeyIndexImpl;
struct UniqueIndexImpl;
struct NormalIndexImpl;
struct CompositeIndexImpl;
struct CoveredIndexImpl;

pub(crate) struct TupleMapping {
    index_to_scan: Vec<usize>,
    target_len: usize,
}

impl TupleMapping {
    pub(crate) fn cover(
        meta: &IndexMeta,
        deserializers: &TupleDeserializers,
        indices: Option<&[usize]>,
    ) -> Option<Self> {
        if matches!(meta.ty, IndexType::PrimaryKey { .. }) {
            return None;
        }
        let tuple_len = meta.value_ty.len();
        let columns_len = deserializers.read_columns().count();
        match indices {
            Some(slots) => Some(TupleMapping::new(slots.iter().copied(), tuple_len)),
            None if columns_len < tuple_len => Some(TupleMapping::new(0..columns_len, tuple_len)),
            None => None,
        }
    }

    fn new(scan_to_index: impl Iterator<Item = usize>, tuple_len: usize) -> Self {
        let mut index_to_scan = vec![usize::MAX; tuple_len];
        let mut target_len = 0;

        for index_idx in scan_to_index {
            // No index field fills a `usize::MAX` slot, which stays NULL.
            if index_idx == usize::MAX {
                target_len += 1;
                continue;
            }
            if index_idx >= index_to_scan.len() {
                index_to_scan.resize(index_idx + 1, usize::MAX);
            }
            index_to_scan[index_idx] = target_len;
            target_len += 1;
        }
        TupleMapping {
            index_to_scan,
            target_len,
        }
    }

    fn as_ref(&self) -> TupleMappingRef<'_> {
        TupleMappingRef::new(&self.index_to_scan, self.target_len)
    }
}

struct IndexImplParams<'a, T: StorageTransaction> {
    index_meta: IndexMetaRef,
    meta_arena: &'a dyn MetaArena,
    table_id: TableId,
    deserializers: &'a TupleDeserializers,
    tx: &'a T,
    cursor: Option<T::PointCursor<'a>>,
    with_pk: bool,
    reverse: bool,
}

#[maybe_async]
impl<T: StorageTransaction> IndexImplParams<'_, T> {
    #[inline]
    pub(crate) fn index_meta(&self) -> &IndexMeta {
        self.meta_arena.index(self.index_meta)
    }
}

enum IndexResult<'a, T: StorageTransaction + 'a> {
    Hit,
    Miss,
    Scope(RangeIter<'a, T>),
}

pub enum RangeIter<'a, T: StorageTransaction + 'a> {
    Forward(T::IterType<'a>),
    Reverse(T::RevIterType<'a>),
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> RangeIter<'a, T> {
    async fn open(
        tx: &'a T,
        min: Bound<&[u8]>,
        max: Bound<&[u8]>,
        reverse: bool,
        pool: &mut BytesPool,
    ) -> Result<Self, DatabaseError> {
        Ok(if reverse {
            RangeIter::Reverse(tx.range_rev(min, max, pool).await?)
        } else {
            RangeIter::Forward(tx.range(min, max, pool).await?)
        })
    }

    fn recycle(self, pool: &mut BytesPool) {
        match self {
            RangeIter::Forward(iter) => iter.recycle(pool),
            RangeIter::Reverse(iter) => iter.recycle(pool),
        }
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> InnerIter for RangeIter<'a, T> {
    async fn try_next(&mut self) -> Result<Option<KeyValueRef<'_>>, DatabaseError> {
        match self {
            RangeIter::Forward(iter) => iter.try_next().await,
            RangeIter::Reverse(iter) => iter.try_next().await,
        }
    }
}

#[maybe_async]
impl<T: StorageTransaction> IndexImpl<T> for IndexImplEnum {
    async fn index_lookup_into(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        key: &[u8],
        value: &[u8],
        params: &IndexImplParams<'_, T>,
        cover_mapping: Option<&TupleMapping>,
    ) -> Result<(), DatabaseError> {
        match self {
            IndexImplEnum::PrimaryKey(inner) => {
                inner
                    .index_lookup_into(table_codec, tuple, key, value, params, cover_mapping)
                    .await
            }
            IndexImplEnum::Unique(inner) => {
                inner
                    .index_lookup_into(table_codec, tuple, key, value, params, cover_mapping)
                    .await
            }
            IndexImplEnum::Normal(inner) => {
                inner
                    .index_lookup_into(table_codec, tuple, key, value, params, cover_mapping)
                    .await
            }
            IndexImplEnum::Composite(inner) => {
                inner
                    .index_lookup_into(table_codec, tuple, key, value, params, cover_mapping)
                    .await
            }
            IndexImplEnum::Covered(inner) => {
                inner
                    .index_lookup_into(table_codec, tuple, key, value, params, cover_mapping)
                    .await
            }
        }
    }

    async fn eq_to_res<'a>(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        value: &DataValue,
        params: &IndexImplParams<'a, T>,
        encode_min: &mut Bytes,
        encode_max: &mut Bytes,
    ) -> Result<IndexResult<'a, T>, DatabaseError> {
        match self {
            IndexImplEnum::PrimaryKey(inner) => {
                inner
                    .eq_to_res(table_codec, tuple, value, params, encode_min, encode_max)
                    .await
            }
            IndexImplEnum::Unique(inner) => {
                inner
                    .eq_to_res(table_codec, tuple, value, params, encode_min, encode_max)
                    .await
            }
            IndexImplEnum::Normal(inner) => {
                inner
                    .eq_to_res(table_codec, tuple, value, params, encode_min, encode_max)
                    .await
            }
            IndexImplEnum::Composite(inner) => {
                inner
                    .eq_to_res(table_codec, tuple, value, params, encode_min, encode_max)
                    .await
            }
            IndexImplEnum::Covered(inner) => {
                inner
                    .eq_to_res(table_codec, tuple, value, params, encode_min, encode_max)
                    .await
            }
        }
    }

    async fn bound_key(
        &self,
        table_codec: &mut TableCodec,
        params: &IndexImplParams<'_, T>,
        value: &DataValue,
        is_upper: bool,
        out: &mut Bytes,
    ) -> Result<(), DatabaseError> {
        match self {
            IndexImplEnum::PrimaryKey(inner) => {
                inner
                    .bound_key(table_codec, params, value, is_upper, out)
                    .await
            }
            IndexImplEnum::Unique(inner) => {
                inner
                    .bound_key(table_codec, params, value, is_upper, out)
                    .await
            }
            IndexImplEnum::Normal(inner) => {
                inner
                    .bound_key(table_codec, params, value, is_upper, out)
                    .await
            }
            IndexImplEnum::Composite(inner) => {
                inner
                    .bound_key(table_codec, params, value, is_upper, out)
                    .await
            }
            IndexImplEnum::Covered(inner) => {
                inner
                    .bound_key(table_codec, params, value, is_upper, out)
                    .await
            }
        }
    }
}

#[maybe_async]
impl<T: StorageTransaction> IndexImpl<T> for PrimaryKeyIndexImpl {
    async fn index_lookup_into(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        key: &[u8],
        value: &[u8],
        params: &IndexImplParams<'_, T>,
        _: Option<&TupleMapping>,
    ) -> Result<(), DatabaseError> {
        let tuple_id = params
            .with_pk
            .then(|| TableCodec::decode_tuple_key(key, &params.index_meta().pk_ty))
            .transpose()?;
        // SAFETY: index iterators only scan ranges of `params.tx`, so `value` was read from it.
        unsafe {
            TableCodec::decode_tuple_into(
                tuple,
                params.deserializers.deserializers(),
                tuple_id,
                value,
                params.deserializers.total_len,
                table_codec.bytes_pool(),
                params.tx.mapped_scope(),
            )
        }
    }

    async fn eq_to_res<'a>(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        value: &DataValue,
        params: &IndexImplParams<'a, T>,
        _: &mut Bytes,
        _: &mut Bytes,
    ) -> Result<IndexResult<'a, T>, DatabaseError> {
        let found = table_codec
            .with_tuple_unchecked(params.table_id, value, None, async |key, _, pool| {
                let bytes = match &params.cursor {
                    Some(cursor) => params.tx.get_at(cursor, key).await?,
                    None => params.tx.get_borrowed(key).await?,
                };
                let Some(bytes) = bytes else {
                    return Ok(false);
                };
                // SAFETY: `bytes` was read from `params.tx`.
                unsafe {
                    TableCodec::decode_tuple_into(
                        tuple,
                        params.deserializers.deserializers(),
                        params.with_pk.then(|| value.clone()),
                        bytes.as_ref(),
                        params.deserializers.total_len,
                        pool,
                        params.tx.mapped_scope(),
                    )?
                };
                Ok(true)
            })
            .await?;
        Ok(if found {
            IndexResult::Hit
        } else {
            IndexResult::Miss
        })
    }

    async fn bound_key(
        &self,
        table_codec: &mut TableCodec,
        params: &IndexImplParams<'_, T>,
        value: &DataValue,
        is_upper: bool,
        out: &mut Bytes,
    ) -> Result<(), DatabaseError> {
        table_codec
            .with_tuple_unchecked(params.table_id, value, None, async |key, _, _| {
                encode_bound_key(out, key, is_upper);
                Ok(())
            })
            .await
    }
}

#[maybe_async]
#[inline(always)]
async fn secondary_index_lookup<T: StorageTransaction>(
    table_codec: &mut TableCodec,
    tuple: &mut Tuple,
    bytes: &[u8],
    params: &IndexImplParams<'_, T>,
) -> Result<(), DatabaseError> {
    let tuple_id = TableCodec::decode_index(bytes)?;
    if params
        .tx
        .get_tuple_by_id_into(
            table_codec,
            params.table_id,
            &tuple_id,
            params.deserializers.deserializers(),
            params.deserializers.total_len,
            tuple,
        )
        .await?
    {
        Ok(())
    } else {
        Err(DatabaseError::TupleIdNotFound(tuple_id))
    }
}

#[maybe_async]
impl<T: StorageTransaction> IndexImpl<T> for UniqueIndexImpl {
    async fn index_lookup_into(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        _: &[u8],
        value: &[u8],
        params: &IndexImplParams<'_, T>,
        _: Option<&TupleMapping>,
    ) -> Result<(), DatabaseError> {
        secondary_index_lookup(table_codec, tuple, value, params).await
    }

    async fn eq_to_res<'a>(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        value: &DataValue,
        params: &IndexImplParams<'a, T>,
        encode_min: &mut Bytes,
        encode_max: &mut Bytes,
    ) -> Result<IndexResult<'a, T>, DatabaseError> {
        let meta = params.index_meta();
        let index = Index::from_meta(meta, value.as_slice());
        if index.values.len() < meta.columns.len() || index.is_unique_with_null() {
            return eq_to_res_scope(
                table_codec,
                tuple,
                self,
                value,
                params,
                encode_min,
                encode_max,
            )
            .await;
        }
        let Some(bytes) = table_codec
            .with_index(params.table_id, &index, None, async |key, _| {
                params.tx.get_borrowed(key).await
            })
            .await?
        else {
            return Ok(IndexResult::Miss);
        };
        secondary_index_lookup(table_codec, tuple, bytes.as_ref(), params).await?;
        Ok(IndexResult::Hit)
    }

    async fn bound_key(
        &self,
        table_codec: &mut TableCodec,
        params: &IndexImplParams<'_, T>,
        value: &DataValue,
        is_upper: bool,
        out: &mut Bytes,
    ) -> Result<(), DatabaseError> {
        let index = Index::from_meta(params.index_meta(), value.as_slice());

        table_codec
            .with_index(params.table_id, &index, None, async |key, _| {
                if index.values.len() < params.index_meta().columns.len()
                    || index.is_unique_with_null()
                {
                    // Both partial and NULL-containing keys may have multiple entries.
                    encode_bound_key(out, key, is_upper);
                } else {
                    out.clear();
                    out.extend_from_slice(key);
                }
                Ok(())
            })
            .await
    }
}

#[maybe_async]
impl<T: StorageTransaction> IndexImpl<T> for NormalIndexImpl {
    async fn index_lookup_into(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        _: &[u8],
        value: &[u8],
        params: &IndexImplParams<'_, T>,
        _: Option<&TupleMapping>,
    ) -> Result<(), DatabaseError> {
        secondary_index_lookup(table_codec, tuple, value, params).await
    }

    async fn eq_to_res<'a>(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        value: &DataValue,
        params: &IndexImplParams<'a, T>,
        encode_min: &mut Bytes,
        encode_max: &mut Bytes,
    ) -> Result<IndexResult<'a, T>, DatabaseError> {
        eq_to_res_scope(
            table_codec,
            tuple,
            self,
            value,
            params,
            encode_min,
            encode_max,
        )
        .await
    }

    async fn bound_key(
        &self,
        table_codec: &mut TableCodec,
        params: &IndexImplParams<'_, T>,
        value: &DataValue,
        is_upper: bool,
        out: &mut Bytes,
    ) -> Result<(), DatabaseError> {
        let index = Index::from_meta(params.index_meta(), value.as_slice());
        table_codec
            .with_index(params.table_id, &index, None, async |key, _| {
                encode_bound_key(out, key, is_upper);
                Ok(())
            })
            .await
    }
}

#[maybe_async]
impl<T: StorageTransaction> IndexImpl<T> for CompositeIndexImpl {
    async fn index_lookup_into(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        _: &[u8],
        value: &[u8],
        params: &IndexImplParams<'_, T>,
        _: Option<&TupleMapping>,
    ) -> Result<(), DatabaseError> {
        secondary_index_lookup(table_codec, tuple, value, params).await
    }

    async fn eq_to_res<'a>(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        value: &DataValue,
        params: &IndexImplParams<'a, T>,
        encode_min: &mut Bytes,
        encode_max: &mut Bytes,
    ) -> Result<IndexResult<'a, T>, DatabaseError> {
        eq_to_res_scope(
            table_codec,
            tuple,
            self,
            value,
            params,
            encode_min,
            encode_max,
        )
        .await
    }

    async fn bound_key(
        &self,
        table_codec: &mut TableCodec,
        params: &IndexImplParams<'_, T>,
        value: &DataValue,
        is_upper: bool,
        out: &mut Bytes,
    ) -> Result<(), DatabaseError> {
        let index = Index::from_meta(params.index_meta(), value.as_slice());
        table_codec
            .with_index(params.table_id, &index, None, async |key, _| {
                encode_bound_key(out, key, is_upper);
                Ok(())
            })
            .await
    }
}

#[maybe_async]
impl<T: StorageTransaction> IndexImpl<T> for CoveredIndexImpl {
    async fn index_lookup_into(
        &self,
        _: &mut TableCodec,
        tuple: &mut Tuple,
        key: &[u8],
        value: &[u8],
        params: &IndexImplParams<'_, T>,
        cover_mapping: Option<&TupleMapping>,
    ) -> Result<(), DatabaseError> {
        let types = &params.index_meta().value_ty;
        match cover_mapping {
            Some(mapping) => TableCodec::decode_index_into(
                tuple,
                key,
                value,
                types,
                &mapping.as_ref(),
                params.with_pk,
            ),
            None => TableCodec::decode_index_into(
                tuple,
                key,
                value,
                types,
                &OrderedMapping,
                params.with_pk,
            ),
        }
    }

    async fn eq_to_res<'a>(
        &self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
        value: &DataValue,
        params: &IndexImplParams<'a, T>,
        encode_min: &mut Bytes,
        encode_max: &mut Bytes,
    ) -> Result<IndexResult<'a, T>, DatabaseError> {
        eq_to_res_scope(
            table_codec,
            tuple,
            self,
            value,
            params,
            encode_min,
            encode_max,
        )
        .await
    }

    async fn bound_key(
        &self,
        table_codec: &mut TableCodec,
        params: &IndexImplParams<'_, T>,
        value: &DataValue,
        is_upper: bool,
        out: &mut Bytes,
    ) -> Result<(), DatabaseError> {
        let index = Index::from_meta(params.index_meta(), value.as_slice());
        table_codec
            .with_index(params.table_id, &index, None, async |key, _| {
                encode_bound_key(out, key, is_upper);
                Ok(())
            })
            .await
    }
}

#[maybe_async]
#[inline(always)]
async fn eq_to_res_scope<'a, T: StorageTransaction + 'a>(
    table_codec: &mut TableCodec,
    tuple: &mut Tuple,
    index_impl: &impl IndexImpl<T>,
    value: &DataValue,
    params: &IndexImplParams<'a, T>,
    encode_min: &mut Bytes,
    encode_max: &mut Bytes,
) -> Result<IndexResult<'a, T>, DatabaseError> {
    let _ = tuple;
    index_impl
        .bound_key(table_codec, params, value, false, encode_min)
        .await?;
    index_impl
        .bound_key(table_codec, params, value, true, encode_max)
        .await?;

    let iter = RangeIter::open(
        params.tx,
        Bound::Included(encode_min.as_slice()),
        Bound::Included(encode_max.as_slice()),
        params.reverse,
        table_codec.bytes_pool(),
    )
    .await?;
    Ok(IndexResult::Scope(iter))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, ReferenceSerialization)]
pub struct ScanColumn {
    pub(crate) column: ColumnRef,
    pub(crate) deserializer: TupleValueSerializableImpl,
    pub(crate) pinned: bool,
}

impl ScanColumn {
    pub(crate) fn is_read(&self) -> bool {
        !matches!(
            self.deserializer,
            TupleValueSerializableImpl::SkipFixed { null: false, .. }
                | TupleValueSerializableImpl::SkipVariable { null: false }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, ReferenceSerialization)]
pub struct TupleDeserializers {
    columns: Vec<ScanColumn>,
    total_len: usize,
    pk_ty: Option<LogicalType>,
}

impl TupleDeserializers {
    pub(crate) fn new(table: &TableCatalog, arena: &(dyn MetaArena + '_), with_pk: bool) -> Self {
        Self {
            columns: table
                .columns()
                .map(|column| ScanColumn {
                    column: *column,
                    deserializer: arena.column(*column).datatype().serializable(),
                    pinned: true,
                })
                .collect(),
            total_len: table.columns_len(),
            pk_ty: with_pk.then(|| table.primary_keys_type().clone()),
        }
    }

    pub(crate) fn read_columns(&self) -> impl Iterator<Item = &ScanColumn> + '_ {
        self.columns.iter().filter(|column| column.is_read())
    }

    pub(crate) fn retain(
        &mut self,
        arena: &(dyn MetaArena + '_),
        mut keep: impl FnMut(usize, ColumnRef) -> bool,
    ) {
        let with_pk = self.pk_ty.is_some();
        let read = self
            .columns
            .iter_mut()
            .enumerate()
            .filter(|(_, column)| column.is_read());
        let mut read_len = 0;
        for (position, (index, scan_column)) in read.enumerate() {
            let table_column = arena.column(scan_column.column);
            let forced = with_pk && table_column.desc().primary().is_some();

            if forced || keep(position, scan_column.column) {
                read_len = index + 1;
            } else {
                scan_column.deserializer = table_column.datatype().skip_serializable(false);
            }
        }
        self.columns.truncate(read_len);
    }

    pub(crate) fn null_unread<A: MetaArena + ?Sized>(
        &mut self,
        arena: &A,
        mut keep: impl FnMut(ColumnRef) -> bool,
    ) -> bool {
        let with_pk = self.pk_ty.is_some();
        let mut changed = false;
        for scan_column in self.columns.iter_mut().filter(|column| column.is_read()) {
            let table_column = arena.column(scan_column.column);
            if scan_column.pinned
                || (with_pk && table_column.desc().primary().is_some())
                || matches!(
                    scan_column.deserializer,
                    TupleValueSerializableImpl::SkipFixed { .. }
                        | TupleValueSerializableImpl::SkipVariable { .. }
                )
                || keep(scan_column.column)
            {
                continue;
            }
            scan_column.deserializer = table_column.datatype().skip_serializable(true);
            changed = true;
        }
        changed
    }

    pub(crate) fn unpin(&mut self) {
        for column in &mut self.columns {
            column.pinned = false;
        }
    }

    fn deserializers(&self) -> impl Iterator<Item = &TupleValueSerializableImpl> {
        self.columns.iter().map(|column| &column.deserializer)
    }
}

pub struct TupleIter<'a, T: StorageTransaction + 'a> {
    table_id: TableId,
    bounds: IterBounds,
    deserializers: &'a TupleDeserializers,
    iter: T::IterType<'a>,
    // The scope of the transaction `iter` reads.
    mapped: Option<&'a MappedScope>,
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> TupleIter<'a, T> {
    pub(crate) fn recycle(self, pool: &mut BytesPool) {
        self.iter.recycle(pool);
    }

    pub(crate) async fn reset(
        &mut self,
        tx: &'a T,
        table_codec: &mut TableCodec,
        bounds: Bounds,
    ) -> Result<(), DatabaseError> {
        let iter = table_codec
            .with_tuple_bound(self.table_id, async |min, max, pool| {
                tx.range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;
        mem::replace(&mut self.iter, iter).recycle(table_codec.bytes_pool());
        self.mapped = tx.mapped_scope();
        self.bounds = IterBounds::new(bounds.0.unwrap_or(0), bounds.1);
        Ok(())
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> Iter for TupleIter<'a, T> {
    async fn next_tuple_into(
        &mut self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
    ) -> Result<bool, DatabaseError> {
        while let Some((key, value)) = self.iter.try_next().await? {
            if table_codec.is_own_write(value) || self.bounds.consume_offset() {
                continue;
            }
            if self.bounds.limit_reached() {
                return Ok(false);
            }
            self.bounds.consume_limit();
            let tuple_id = if let Some(pk_ty) = &self.deserializers.pk_ty {
                Some(TableCodec::decode_tuple_key(key, pk_ty)?)
            } else {
                None
            };
            // SAFETY: `value` was read from the transaction `self.mapped` belongs to.
            unsafe {
                TableCodec::decode_tuple_into(
                    tuple,
                    self.deserializers.deserializers(),
                    tuple_id,
                    value,
                    self.deserializers.total_len,
                    table_codec.bytes_pool(),
                    self.mapped,
                )?
            };

            return Ok(true);
        }

        Ok(false)
    }
}

#[derive(Debug, Clone, Copy)]
struct IterBounds {
    offset: usize,
    limit: Option<usize>,
}

impl IterBounds {
    fn new(offset: usize, limit: Option<usize>) -> Self {
        Self { offset, limit }
    }

    fn consume_offset(&mut self) -> bool {
        if self.offset > 0 {
            self.offset.sub_assign(1);
            true
        } else {
            false
        }
    }

    fn limit_reached(&self) -> bool {
        matches!(self.limit, Some(0))
    }

    fn consume_limit(&mut self) {
        if let Some(num) = self.limit.as_mut() {
            num.sub_assign(1);
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct IndexScanView<'s> {
    pub(crate) range: &'s Range,
    pub(crate) cover_mapping: Option<&'s TupleMapping>,
}

pub struct IndexIter<'a, T: StorageTransaction> {
    bounds: IterBounds,
    params: IndexImplParams<'a, T>,
    inner: IndexImplEnum,
    range_pos: usize,
    state: IndexIterState<'a, T>,
}

pub enum IndexIterState<'a, T: StorageTransaction + 'a> {
    Init,
    Range(RangeIter<'a, T>),
    Over,
}

#[maybe_async]
impl<'a, T: StorageTransaction> IndexIter<'a, T> {
    pub(crate) fn recycle(self, pool: &mut BytesPool) {
        if let IndexIterState::Range(iter) = self.state {
            iter.recycle(pool);
        }
    }

    pub(crate) fn rewind(&mut self, bounds: Bounds) {
        self.state = IndexIterState::Init;
        self.range_pos = 0;
        self.bounds = IterBounds::new(bounds.0.unwrap_or(0), bounds.1);
    }

    fn next_range<'r>(&mut self, range: &'r Range) -> Option<&'r Range> {
        let ranges = range.as_slice();
        let idx = if self.params.reverse {
            ranges.len().checked_sub(self.range_pos + 1)?
        } else {
            self.range_pos
        };
        let range = ranges.get(idx)?;
        self.range_pos += 1;
        Some(range)
    }

    pub(crate) async fn next_tuple_into(
        &mut self,
        view: IndexScanView<'_>,
        bound_buffers: &mut [Bytes; 2],
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
    ) -> Result<bool, DatabaseError> {
        if self.bounds.limit_reached() {
            self.state = IndexIterState::Over;

            return Ok(false);
        }

        loop {
            match &mut self.state {
                IndexIterState::Init => {
                    let Some(binary) = self.next_range(view.range) else {
                        self.state = IndexIterState::Over;
                        continue;
                    };
                    match binary {
                        Range::Scope { min, max } => {
                            let table_id = self.params.table_id;
                            let index_meta = self.params.index_meta();
                            let [encode_min, encode_max] = &mut *bound_buffers;
                            let encode_min = encode_bound(
                                table_codec,
                                min,
                                false,
                                encode_min,
                                &self.params,
                                &self.inner,
                            )
                            .await?;
                            let encode_max = encode_bound(
                                table_codec,
                                max,
                                true,
                                encode_max,
                                &self.params,
                                &self.inner,
                            )
                            .await?;

                            let tx = self.params.tx;
                            let reverse = self.params.reverse;
                            let open_iter =
                                async move |bound_min: &[u8],
                                            bound_max: &[u8],
                                            pool: &mut BytesPool| {
                                    RangeIter::open(
                                        tx,
                                        fill_default_bound(encode_min, bound_min),
                                        fill_default_bound(encode_max, bound_max),
                                        reverse,
                                        pool,
                                    )
                                    .await
                                };
                            let iter = if matches!(index_meta.ty, IndexType::PrimaryKey { .. }) {
                                table_codec.with_tuple_bound(table_id, open_iter).await?
                            } else {
                                table_codec
                                    .with_index_bound(table_id, index_meta.id, open_iter)
                                    .await?
                            };
                            self.state = IndexIterState::Range(iter);
                        }
                        Range::Eq(val) => {
                            let [encode_min, encode_max] = &mut *bound_buffers;
                            if self.params.cursor.is_none()
                                && matches!(self.inner, IndexImplEnum::PrimaryKey(_))
                            {
                                self.params.cursor = Some(self.params.tx.point_cursor()?);
                            }
                            match self
                                .inner
                                .eq_to_res(
                                    table_codec,
                                    tuple,
                                    val.value()?,
                                    &self.params,
                                    encode_min,
                                    encode_max,
                                )
                                .await?
                            {
                                IndexResult::Hit => {
                                    if self.bounds.consume_offset() {
                                        continue;
                                    }
                                    self.bounds.consume_limit();
                                    return Ok(true);
                                }
                                IndexResult::Miss => continue,
                                IndexResult::Scope(iter) => {
                                    self.state = IndexIterState::Range(iter);
                                }
                            }
                        }
                        _ => (),
                    }
                }
                IndexIterState::Range(iter) => {
                    while let Some((key, value)) = iter.try_next().await? {
                        if table_codec.is_own_write(value) || self.bounds.consume_offset() {
                            continue;
                        }
                        self.bounds.consume_limit();
                        self.inner
                            .index_lookup_into(
                                table_codec,
                                tuple,
                                key,
                                value,
                                &self.params,
                                view.cover_mapping,
                            )
                            .await?;

                        return Ok(true);
                    }
                    if let IndexIterState::Range(iter) =
                        mem::replace(&mut self.state, IndexIterState::Init)
                    {
                        iter.recycle(table_codec.bytes_pool());
                    }
                }
                IndexIterState::Over => return Ok(false),
            }
        }
    }
}

#[maybe_async]
pub trait InnerIter: MaybeSend {
    async fn try_next(&mut self) -> Result<Option<KeyValueRef<'_>>, DatabaseError>;

    #[doc(hidden)]
    fn recycle(self, pool: &mut BytesPool)
    where
        Self: Sized,
    {
        let _ = pool;
    }
}

#[maybe_async]
pub trait Iter: MaybeSend {
    async fn next_tuple_into(
        &mut self,
        table_codec: &mut TableCodec,
        tuple: &mut Tuple,
    ) -> Result<bool, DatabaseError>;
}

pub struct TableIter<'a, T: StorageTransaction + 'a> {
    pub(crate) iter: T::IterType<'a>,
}

#[maybe_async]
impl<T: StorageTransaction> TableIter<'_, T> {
    pub async fn try_next(
        &mut self,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<Option<TableMeta>, DatabaseError> {
        // Views share the root namespace.
        while let Some((_, value)) = self.iter.try_next().await? {
            let meta = TableCodec::decode_root_table::<T>(value, arena)?;
            if !meta.is_view {
                return Ok(Some(meta));
            }
        }
        Ok(None)
    }
}

pub struct ViewIter<'a, T: StorageTransaction + 'a> {
    pub(crate) iter: T::IterType<'a>,
}

#[maybe_async]
impl<T: StorageTransaction> ViewIter<'_, T> {
    pub async fn try_next(
        &mut self,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<Option<TableName>, DatabaseError> {
        let Some((_, value)) = self.iter.try_next().await? else {
            return Ok(None);
        };

        Ok(Some(TableCodec::decode_view_name::<T>(value, arena)?))
    }
}

// GRCOV_EXCL_START
#[maybe_async]
#[cfg(test)]
pub(crate) async fn check_range_rev_matches_range<T: StorageTransaction>(
    tx: &mut T,
) -> Result<(), DatabaseError> {
    async fn keys<I: InnerIter>(mut iter: I) -> Result<Vec<Vec<u8>>, DatabaseError> {
        let mut keys = Vec::new();
        while let Some((key, _)) = iter.try_next().await? {
            keys.push(key.to_vec());
        }
        Ok(keys)
    }

    let data: Vec<Vec<u8>> = [
        &b"a"[..],
        b"prefix0000\x01",
        b"prefix0000\x03",
        b"prefix0000\x03\x00",
        b"prefix0000\x05",
        b"prefix0001\x01",
        b"z",
    ]
    .iter()
    .map(|key| key.to_vec())
    .collect();
    for key in &data {
        tx.set(key, b"v")?;
    }
    let probes: Vec<&[u8]> = vec![
        b"a",
        b"prefix0000\x00",
        b"prefix0000\x01",
        b"prefix0000\x02",
        b"prefix0000\x03",
        b"prefix0000\x05",
        b"prefix0000\x06",
        b"prefix0001\x01",
        b"z",
        b"zz",
    ];
    let mut pool = BytesPool::default();
    let mut bounds = vec![(None, Bound::Unbounded)];
    for (rank, probe) in probes.iter().enumerate() {
        bounds.push((Some(rank), Bound::Included(*probe)));
        bounds.push((Some(rank), Bound::Excluded(*probe)));
    }
    for (min_rank, min) in &bounds {
        for (max_rank, max) in &bounds {
            let valid = match (min_rank, max_rank) {
                (Some(lo), Some(hi)) => {
                    lo < hi
                        || (lo == hi
                            && matches!((min, max), (Bound::Included(_), Bound::Included(_))))
                }
                _ => true,
            };
            if !valid {
                continue;
            }
            let mut expected: Vec<Vec<u8>> = data
                .iter()
                .filter(|key| bounds_contain(*min, *max, key.as_slice()))
                .cloned()
                .collect();
            assert_eq!(
                keys(tx.range(*min, *max, &mut pool).await?).await?,
                expected,
                "min={min:?} max={max:?}"
            );
            expected.reverse();
            let actual = keys(tx.range_rev(*min, *max, &mut pool).await?).await?;
            assert_eq!(actual, expected, "min={min:?} max={max:?}");
        }
    }
    Ok(())
}

#[maybe_async]
#[cfg(test)]
pub(crate) async fn check_explicit_transaction_does_not_rescan_own_writes<S: Storage>(
    mut db: crate::db::Database<S>,
) -> Result<(), DatabaseError> {
    db.ddl("create table t (id int primary key, v int not null)")
        .await?;
    let mut tx = db.new_transaction(false)?;
    tx.run("insert into t values (1,1), (2,2), (3,3), (4,4), (5,5)")
        .await?
        .done()
        .await?;
    tx.run("update t set id = id + 1000 where id > 3 and id < 3000")
        .await?
        .done()
        .await?;
    tx.run("insert into t select id + 1000, v from t where id < 3000")
        .await?
        .done()
        .await?;
    let mut iter = tx.run("select id from t order by id").await?;
    let mut ids = Vec::new();
    while let Some(id) = iter.next_tuple(|_, tuple| tuple[0].clone()).await? {
        ids.push(id);
    }
    iter.done().await?;
    tx.commit().await?;
    let expected = [1, 2, 3, 1001, 1002, 1003, 1004, 1005, 2004, 2005]
        .map(DataValue::Int32)
        .to_vec();
    assert_eq!(ids, expected);
    Ok(())
}

#[cfg(all(test, not(feature = "async")))]
pub(crate) type TestStorage = crate::storage::memory::MemoryStorage;

#[cfg(all(test, not(feature = "async")))]
pub(crate) type TestTransaction = crate::storage::memory::MemoryTransaction;

#[cfg(all(test, feature = "async"))]
pub(crate) type TestStorage = crate::storage::slatedb::SlateDbStorage;

#[cfg(all(test, feature = "async"))]
pub(crate) type TestTransaction = crate::storage::slatedb::SlateDbTransaction;

#[cfg(all(test, not(feature = "async")))]
pub(crate) fn new_test_storage() -> TestStorage {
    TestStorage::new()
}

#[cfg(all(test, feature = "async"))]
pub(crate) async fn new_test_storage() -> TestStorage {
    use ::slatedb::object_store::memory::InMemory;
    use std::sync::Arc;

    TestStorage::open(
        "kitesql-test",
        Arc::new(InMemory::new()),
        Default::default(),
    )
    .await
    .expect("failed to open SlateDB on an in-memory object store")
    .await_durable(false)
}

// The async path's stand-in for `DataBaseBuilder::build_in_memory` in unit tests.
#[cfg(all(test, feature = "async"))]
impl<D: crate::dialect::SqlDialect> crate::db::DataBaseBuilder<D> {
    pub(crate) async fn build_in_memory(
        self,
    ) -> Result<crate::db::Database<TestStorage, D>, DatabaseError> {
        self.build_with_storage(new_test_storage().await)
    }
}

#[maybe_async]
#[cfg(test)]
pub(crate) async fn check_remove_range<T: StorageTransaction>(
    tx: &mut T,
) -> Result<(), DatabaseError> {
    let data: Vec<[u8; 4]> = (0u32..3000).map(u32::to_be_bytes).collect();
    let [k0, k1, k10, k2500, k2999, k5000] = [0u32, 1, 10, 2500, 2999, 5000].map(u32::to_be_bytes);
    type Case<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);
    let cases: [Case; 7] = [
        (Bound::Unbounded, Bound::Unbounded),
        (Bound::Included(&k10), Bound::Excluded(&k2500)),
        (Bound::Excluded(&k10), Bound::Included(&k2500)),
        (Bound::Included(&k0), Bound::Included(&k0)),
        (Bound::Excluded(&k2999), Bound::Unbounded),
        (Bound::Unbounded, Bound::Excluded(&k1)),
        (Bound::Included(&k5000), Bound::Unbounded),
    ];
    let mut pool = BytesPool::default();
    for (min, max) in cases {
        for key in &data {
            tx.set(key, &[7; 64])?;
        }
        tx.remove_range(min, max, &mut pool).await?;

        let mut iter = tx
            .range(Bound::Unbounded, Bound::Unbounded, &mut pool)
            .await?;
        let mut remaining = Vec::new();
        while let Some((key, _)) = iter.try_next().await? {
            remaining.push(key.to_vec());
        }
        let expected: Vec<Vec<u8>> = data
            .iter()
            .filter(|key| !bounds_contain(min, max, key.as_slice()))
            .map(|key| key.to_vec())
            .collect();
        assert_eq!(remaining, expected, "min={min:?} max={max:?}");
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn project_deserializers_for_test(
    names: &NameMapping,
    table_cache: &TableCache,
    table_name: &str,
    columns: &[ColumnRef],
    arena: &(dyn MetaArena + '_),
    with_pk: bool,
) -> TupleDeserializers {
    let mut deserializers = TupleDeserializers::new(
        names.table(table_cache, table_name).unwrap(),
        arena,
        with_pk,
    );
    deserializers.retain(arena, |_, column| {
        columns
            .iter()
            .any(|wanted| arena.same_column(*wanted, column))
    });
    deserializers
}

#[cfg(test)]
pub(crate) fn deserializers_for_test(
    columns: impl IntoIterator<Item = ColumnRef>,
) -> TupleDeserializers {
    let columns: Vec<_> = columns
        .into_iter()
        .map(|column| ScanColumn {
            column,
            deserializer: TupleValueSerializableImpl::Boolean,
            pinned: true,
        })
        .collect();
    TupleDeserializers {
        total_len: columns.len(),
        columns,
        pk_ty: None,
    }
}

/// Reads one tuple with `next`, which is given a fresh codec and tuple.
#[maybe_async]
#[cfg(test)]
pub(crate) async fn next_tuple_for_test(
    mut next: impl AsyncFnMut(&mut TableCodec, &mut Tuple) -> Result<bool, DatabaseError>,
) -> Result<Option<Tuple>, DatabaseError> {
    let mut tuple = Tuple::default();
    let mut table_codec = TableCodec::default();
    Ok(next(&mut table_codec, &mut tuple).await?.then_some(tuple))
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod test {
    use crate::binder::test::build_t1_table;
    use crate::catalog::view::View;
    use crate::catalog::{
        ColumnCatalog, ColumnDesc, ColumnRef, ColumnRelation, ColumnSummary, TableName,
    };
    use crate::db::test::build_table;
    use crate::errors::DatabaseError;
    use crate::expression::range_detacher::Range;
    use crate::expression::visitor_mut::ExprVisitorMut;
    use crate::expression::BindEvaluator;
    use crate::expression::{BinaryOperator, ScalarExpression};
    use crate::planner::operator::create_table::CheckDef;
    use crate::planner::{PlanArena, TableArenaCell};
    use crate::storage::table_codec::TableCodec;
    use crate::storage::NameMapping;
    use crate::storage::TestTransaction;
    use crate::storage::{
        project_deserializers_for_test, IndexIter, IndexScanView, InnerIter, Iter, Storage,
        StorageTransaction, TableCache, TupleDeserializers,
    };
    use crate::types::constraint::{CheckConstraint, Constraint};
    use crate::types::index::{Index, IndexType, IndexedColumn};
    use crate::types::tuple::Tuple;
    use crate::types::value::DataValue;
    use crate::types::LogicalType;
    use std::collections::Bound;
    use std::sync::Arc;

    fn full_columns(names: &NameMapping, table_cache: &TableCache) -> Vec<ColumnRef> {
        names
            .table(table_cache, "t1")
            .unwrap()
            .columns()
            .copied()
            .collect()
    }

    fn build_tuples() -> Vec<Tuple> {
        vec![
            Tuple::new(
                Some(DataValue::Int32(0)),
                vec![
                    DataValue::Int32(0),
                    DataValue::Boolean(true),
                    DataValue::Int32(0),
                ],
            ),
            Tuple::new(
                Some(DataValue::Int32(1)),
                vec![
                    DataValue::Int32(1),
                    DataValue::Boolean(true),
                    DataValue::Int32(1),
                ],
            ),
            Tuple::new(
                Some(DataValue::Int32(2)),
                vec![
                    DataValue::Int32(2),
                    DataValue::Boolean(false),
                    DataValue::Int32(0),
                ],
            ),
        ]
    }

    #[test]
    async fn test_table_create_drop() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let mut names = crate::storage::NameMapping::default();
        let mut table_cache = crate::storage::TableCache::default();
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);

        build_table(
            &mut names,
            &mut table_cache,
            &mut transaction,
            &mut plan_arena,
        )
        .await?;
        let plan_arena = PlanArena::new(&table_arena);

        let fn_assert = |transaction: &mut TestTransaction,
                         names: &NameMapping,
                         table_cache: &TableCache,
                         plan_arena: &PlanArena|
         -> Result<(), DatabaseError> {
            let table = transaction.table(names, table_cache, "t1")?.unwrap();
            let c1_column_id = *table.get_column_id_by_name("c1").unwrap();
            let c2_column_id = *table.get_column_id_by_name("c2").unwrap();
            let c3_column_id = *table.get_column_id_by_name("c3").unwrap();

            assert_eq!(table.name, "t1");
            assert_eq!(table.indexes.len(), 1);

            let primary_key_index_meta = plan_arena.index(table.indexes[0]);
            assert_eq!(primary_key_index_meta.id, 0);
            assert_eq!(
                primary_key_index_meta.column_ids().next(),
                Some(c1_column_id)
            );
            assert_eq!(primary_key_index_meta.table_id, 0);
            assert_eq!(primary_key_index_meta.pk_ty, LogicalType::Integer);
            assert_eq!(primary_key_index_meta.name, "pk_index".to_string());
            assert_eq!(
                primary_key_index_meta.ty,
                IndexType::PrimaryKey { is_multiple: false }
            );

            let mut column_iter = table.columns();
            let c1_column = plan_arena.column(*column_iter.next().unwrap());
            assert!(!c1_column.nullable());
            assert_eq!(
                c1_column.summary(),
                &ColumnSummary {
                    name: "c1".to_string(),
                    relation: ColumnRelation::Table {
                        table_id: 0,
                        column_id: c1_column_id
                    },
                }
            );
            assert_eq!(
                c1_column.desc(),
                &ColumnDesc::new(LogicalType::Integer, Some(0), false, None)?
            );

            let c2_column = plan_arena.column(*column_iter.next().unwrap());
            assert!(!c2_column.nullable());
            assert_eq!(
                c2_column.summary(),
                &ColumnSummary {
                    name: "c2".to_string(),
                    relation: ColumnRelation::Table {
                        table_id: 0,
                        column_id: c2_column_id
                    },
                }
            );
            assert_eq!(
                c2_column.desc(),
                &ColumnDesc::new(LogicalType::Boolean, None, false, None)?
            );

            let c3_column = plan_arena.column(*column_iter.next().unwrap());
            assert!(!c3_column.nullable());
            assert_eq!(
                c3_column.summary(),
                &ColumnSummary {
                    name: "c3".to_string(),
                    relation: ColumnRelation::Table {
                        table_id: 0,
                        column_id: c3_column_id
                    },
                }
            );
            assert_eq!(
                c3_column.desc(),
                &ColumnDesc::new(LogicalType::Integer, None, false, None)?
            );

            Ok(())
        };
        fn_assert(&mut transaction, &names, &table_cache, &plan_arena)?;
        let mut reloaded_names = crate::storage::NameMapping::default();
        let mut reloaded_table_cache = crate::storage::TableCache::default();
        let mut table_codec = TableCodec::default();
        let table_name = "t1".to_string();
        let table = transaction
            .load_table(
                &mut table_codec,
                table_arena.borrow_mut(),
                &table_name,
                &mut Default::default(),
            )
            .await?
            .ok_or(DatabaseError::TableNotFound)?;
        reloaded_names.insert_table(&mut reloaded_table_cache, table);
        let plan_arena = PlanArena::new(&table_arena);
        fn_assert(
            &mut transaction,
            &reloaded_names,
            &reloaded_table_cache,
            &plan_arena,
        )?;

        Ok(())
    }

    #[test]
    async fn test_check_create_load_drop() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);
        let mut table_codec = TableCodec::default();
        let columns = vec![
            ColumnCatalog::new(
                "c1".to_string(),
                false,
                ColumnDesc::new(LogicalType::Integer, Some(0), false, None)?,
            ),
            ColumnCatalog::new(
                "c2".to_string(),
                true,
                ColumnDesc::new(LogicalType::Integer, None, false, None)?,
            ),
        ];
        let mut table = transaction
            .create_table(
                &mut table_codec,
                &mut plan_arena,
                "t1".to_string(),
                columns,
                &[],
                &[],
                false,
            )
            .await?
            .unwrap();
        let left_expr = plan_arena.alloc_expression(ScalarExpression::InputRef {
            position: 1,
            ty: LogicalType::Integer,
        });
        let right_expr =
            plan_arena.alloc_expression(ScalarExpression::Constant(DataValue::Int32(0)));
        let mut expr = plan_arena.alloc_expression(ScalarExpression::Binary {
            op: BinaryOperator::Gt,
            left_expr,
            right_expr,
            evaluator: None,
            ty: LogicalType::Boolean,
        });
        BindEvaluator.visit(&mut expr, &mut plan_arena)?;
        transaction.create_checks(
            &mut table_codec,
            &mut plan_arena,
            &mut table,
            &[CheckDef {
                name: "c2_positive".to_string(),
                expr,
            }],
        )?;
        assert!(table.check_reading(1, &plan_arena)?.is_some());
        assert!(table.check_reading(0, &plan_arena)?.is_none());

        let loaded = transaction
            .load_table(
                &mut table_codec,
                &mut plan_arena,
                "t1",
                &mut Default::default(),
            )
            .await?
            .unwrap();
        let [Constraint::Check(check)] = loaded.constraints() else {
            panic!("expected one check: {:?}", loaded.constraints());
        };
        assert_eq!(check.name, "c2_positive");
        let checks = std::slice::from_ref(check);
        let passing = [DataValue::Int32(1), DataValue::Int32(1)];
        let failing = [DataValue::Int32(1), DataValue::Int32(-1)];
        CheckConstraint::check_row(checks, &plan_arena, &passing[..])?;
        assert!(matches!(
            CheckConstraint::check_row(checks, &plan_arena, &failing[..]),
            Err(DatabaseError::CheckViolation(name)) if name == "c2_positive"
        ));

        assert!(transaction
            .drop_table(
                &mut table_codec,
                &mut plan_arena,
                "t1".to_string(),
                false,
                &mut Default::default(),
            )
            .await?
            .is_some());
        let has_constraints = table_codec
            .with_constraints_bound(table.id(), async |min, max, pool| {
                let mut iter = transaction
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?;
                let found = iter.try_next().await?.is_some();
                iter.recycle(pool);
                Ok(found)
            })
            .await?;
        assert!(!has_constraints);

        Ok(())
    }

    #[test]
    async fn test_tuple_append_delete() -> Result<(), DatabaseError> {
        let mut table_codec = TableCodec::default();
        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let mut names = crate::storage::NameMapping::default();
        let mut table_cache = crate::storage::TableCache::default();
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);

        build_table(
            &mut names,
            &mut table_cache,
            &mut transaction,
            &mut plan_arena,
        )
        .await?;
        let plan_arena = PlanArena::new(&table_arena);

        let tuples = build_tuples();
        for tuple in build_tuples() {
            transaction
                .append_tuple(
                    &mut table_codec,
                    0,
                    &tuple.into(),
                    &[
                        LogicalType::Integer.serializable(),
                        LogicalType::Boolean.serializable(),
                        LogicalType::Integer.serializable(),
                    ],
                    false,
                )
                .await?;
        }
        {
            let deserializers = project_deserializers_for_test(
                &names,
                &table_cache,
                "t1",
                &full_columns(&names, &table_cache),
                &plan_arena,
                true,
            );
            let mut tuple_iter = transaction
                .read(
                    &mut table_codec,
                    &deserializers,
                    names.table(&table_cache, "t1").unwrap().id(),
                    (None, None),
                )
                .await?;

            assert_eq!(
                super::next_tuple_for_test(async |codec, tuple| {
                    tuple_iter.next_tuple_into(codec, tuple).await
                })
                .await?
                .unwrap(),
                tuples[0]
            );
            assert_eq!(
                super::next_tuple_for_test(async |codec, tuple| {
                    tuple_iter.next_tuple_into(codec, tuple).await
                })
                .await?
                .unwrap(),
                tuples[1]
            );
            assert_eq!(
                super::next_tuple_for_test(async |codec, tuple| {
                    tuple_iter.next_tuple_into(codec, tuple).await
                })
                .await?
                .unwrap(),
                tuples[2]
            );

            let mut iter = table_codec
                .with_tuple_bound(0, async |min, max, pool| {
                    transaction
                        .range(Bound::Included(min), Bound::Included(max), pool)
                        .await
                })
                .await?;

            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            assert!(iter.try_next().await?.is_none());
        }

        transaction
            .remove_tuple(&mut table_codec, 0, &tuples[1].values[0])
            .await?;
        {
            let deserializers = project_deserializers_for_test(
                &names,
                &table_cache,
                "t1",
                &full_columns(&names, &table_cache),
                &plan_arena,
                true,
            );
            let mut tuple_iter = transaction
                .read(
                    &mut table_codec,
                    &deserializers,
                    names.table(&table_cache, "t1").unwrap().id(),
                    (None, None),
                )
                .await?;

            assert_eq!(
                super::next_tuple_for_test(async |codec, tuple| {
                    tuple_iter.next_tuple_into(codec, tuple).await
                })
                .await?
                .unwrap(),
                tuples[0]
            );
            assert_eq!(
                super::next_tuple_for_test(async |codec, tuple| {
                    tuple_iter.next_tuple_into(codec, tuple).await
                })
                .await?
                .unwrap(),
                tuples[2]
            );

            let mut iter = table_codec
                .with_tuple_bound(0, async |min, max, pool| {
                    transaction
                        .range(Bound::Included(min), Bound::Included(max), pool)
                        .await
                })
                .await?;

            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            assert!(iter.try_next().await?.is_none());
        }

        Ok(())
    }

    #[test]
    async fn test_add_index_meta() -> Result<(), DatabaseError> {
        let mut table_codec = TableCodec::default();
        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let mut names = crate::storage::NameMapping::default();
        let mut table_cache = crate::storage::TableCache::default();
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);

        build_table(
            &mut names,
            &mut table_cache,
            &mut transaction,
            &mut plan_arena,
        )
        .await?;
        let mut plan_arena = PlanArena::new(&table_arena);
        let (c2, c3) = {
            let t1_table = transaction.table(&names, &table_cache, "t1")?.unwrap();
            let column = |name| {
                let id = *t1_table.get_column_id_by_name(name).unwrap();
                let (position, _) = t1_table.get_column_by_id(&id).unwrap();
                IndexedColumn { id, position }
            };
            (column("c2"), column("c3"))
        };

        let (table, _) = transaction
            .add_index_meta(
                &mut table_codec,
                &mut plan_arena,
                "t1",
                "i1".to_string(),
                vec![c3],
                vec![LogicalType::Integer.into()],
                IndexType::Normal,
                &mut Default::default(),
            )
            .await?;
        let table = table.transplant_to_table_arena(&plan_arena)?;
        names.insert_table(&mut table_cache, table);
        let mut plan_arena = PlanArena::new(&table_arena);
        let (table, _) = transaction
            .add_index_meta(
                &mut table_codec,
                &mut plan_arena,
                "t1",
                "i2".to_string(),
                vec![c3, c2],
                vec![LogicalType::Integer.into(), LogicalType::Boolean.into()],
                IndexType::Composite,
                &mut Default::default(),
            )
            .await?;
        let table = table.transplant_to_table_arena(&plan_arena)?;
        names.insert_table(&mut table_cache, table);

        let fn_assert = |transaction: &mut TestTransaction,
                         names: &NameMapping,
                         table_cache: &TableCache|
         -> Result<(), DatabaseError> {
            let table = transaction.table(names, table_cache, "t1")?.unwrap();
            let plan_arena = PlanArena::new(&table_arena);

            let i1_meta = plan_arena.index(table.indexes[1]);
            assert_eq!(i1_meta.id, 1);
            assert_eq!(i1_meta.columns, vec![c3]);
            assert_eq!(i1_meta.table_id, 0);
            assert_eq!(i1_meta.pk_ty, LogicalType::Integer);
            assert_eq!(i1_meta.value_ty, vec![LogicalType::Integer.into()]);
            assert_eq!(i1_meta.name, "i1".to_string());
            assert_eq!(i1_meta.ty, IndexType::Normal);

            let i2_meta = plan_arena.index(table.indexes[2]);
            assert_eq!(i2_meta.id, 2);
            assert_eq!(i2_meta.columns, vec![c3, c2]);
            assert_eq!(i2_meta.table_id, 0);
            assert_eq!(i2_meta.pk_ty, LogicalType::Integer);
            assert_eq!(
                i2_meta.value_ty,
                vec![LogicalType::Integer.into(), LogicalType::Boolean.into()]
            );
            assert_eq!(i2_meta.name, "i2".to_string());
            assert_eq!(i2_meta.ty, IndexType::Composite);

            Ok(())
        };
        fn_assert(&mut transaction, &names, &table_cache)?;
        let mut reloaded_names = crate::storage::NameMapping::default();
        let mut reloaded_table_cache = crate::storage::TableCache::default();
        let table_name = "t1".to_string();
        let table = transaction
            .load_table(
                &mut table_codec,
                table_arena.borrow_mut(),
                &table_name,
                &mut Default::default(),
            )
            .await?
            .ok_or(DatabaseError::TableNotFound)?;
        reloaded_names.insert_table(&mut reloaded_table_cache, table);
        let mut plan_arena = PlanArena::new(&table_arena);
        fn_assert(&mut transaction, &reloaded_names, &reloaded_table_cache)?;
        {
            let mut iter = table_codec
                .with_index_meta_bound(0, async |min, max, pool| {
                    transaction
                        .range(Bound::Included(min), Bound::Included(max), pool)
                        .await
                })
                .await?;

            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            assert!(iter.try_next().await?.is_none());
        }
        match transaction
            .drop_index(
                &mut table_codec,
                &mut plan_arena,
                "t1",
                "pk_index",
                false,
                &mut Default::default(),
            )
            .await
        {
            Err(DatabaseError::InvalidIndex) => (),
            _ => unreachable!(),
        }
        if let Some((table, _)) = transaction
            .drop_index(
                &mut table_codec,
                &mut plan_arena,
                "t1",
                "i1",
                false,
                &mut Default::default(),
            )
            .await?
        {
            let table = table.transplant_to_table_arena(&plan_arena)?;
            names.insert_table(&mut table_cache, table);
        }
        {
            let table = transaction.table(&names, &table_cache, "t1")?.unwrap();
            let i2_meta = plan_arena.index(table.indexes[1]);
            assert_eq!(i2_meta.id, 2);
            assert_eq!(i2_meta.columns, vec![c3, c2]);
            assert_eq!(i2_meta.table_id, 0);
            assert_eq!(i2_meta.pk_ty, LogicalType::Integer);
            assert_eq!(i2_meta.name, "i2".to_string());
            assert_eq!(i2_meta.ty, IndexType::Composite);

            let mut iter = table_codec
                .with_index_meta_bound(0, async |min, max, pool| {
                    transaction
                        .range(Bound::Included(min), Bound::Included(max), pool)
                        .await
                })
                .await?;

            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            assert!(iter.try_next().await?.is_none());
        }

        Ok(())
    }

    #[test]
    async fn test_index_insert_delete() -> Result<(), DatabaseError> {
        fn build_index_iter<'a>(
            transaction: &'a TestTransaction,
            names: &NameMapping,
            table_cache: &'a TableCache,
            plan_arena: &'a PlanArena<'a>,
            deserializers: &'a TupleDeserializers,
        ) -> Result<IndexIter<'a, TestTransaction>, DatabaseError> {
            let table_name: crate::catalog::TableName = "t1".to_string();
            let index_meta = names
                .table(table_cache, &table_name)
                .and_then(|table| {
                    table
                        .indexes()
                        .copied()
                        .find(|index| plan_arena.index(*index).id == 1)
                })
                .ok_or(DatabaseError::InvalidIndex)?;
            transaction.read_by_index(
                plan_arena,
                names.table(table_cache, "t1").unwrap().id(),
                (None, None),
                index_meta,
                false,
                true,
                deserializers,
                false,
            )
        }
        let full = Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Unbounded,
        };

        let mut table_codec = TableCodec::default();
        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let mut names = crate::storage::NameMapping::default();
        let mut table_cache = crate::storage::TableCache::default();
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);

        build_table(
            &mut names,
            &mut table_cache,
            &mut transaction,
            &mut plan_arena,
        )
        .await?;
        let mut plan_arena = PlanArena::new(&table_arena);
        let t1_table = transaction.table(&names, &table_cache, "t1")?.unwrap();
        let c3_column_id = *t1_table.get_column_id_by_name("c3").unwrap();
        let (c3_position, _) = t1_table.get_column_by_id(&c3_column_id).unwrap();

        let (table, _) = transaction
            .add_index_meta(
                &mut table_codec,
                &mut plan_arena,
                "t1",
                "i1".to_string(),
                vec![IndexedColumn {
                    id: c3_column_id,
                    position: c3_position,
                }],
                vec![LogicalType::Integer.into()],
                IndexType::Normal,
                &mut Default::default(),
            )
            .await?;
        let table = table.transplant_to_table_arena(&plan_arena)?;
        names.insert_table(&mut table_cache, table);
        let plan_arena = PlanArena::new(&table_arena);

        let tuples = build_tuples();
        let indexes = [
            (
                Arc::new(DataValue::Int32(0)),
                Index::new(
                    1,
                    std::slice::from_ref(&tuples[0].values[2]),
                    IndexType::Normal,
                ),
            ),
            (
                Arc::new(DataValue::Int32(1)),
                Index::new(
                    1,
                    std::slice::from_ref(&tuples[1].values[2]),
                    IndexType::Normal,
                ),
            ),
            (
                Arc::new(DataValue::Int32(2)),
                Index::new(
                    1,
                    std::slice::from_ref(&tuples[2].values[2]),
                    IndexType::Normal,
                ),
            ),
        ];
        for (tuple_id, index) in indexes.iter().cloned() {
            transaction
                .add_index(&mut table_codec, 0, index, &tuple_id)
                .await?;
        }
        for tuple in build_tuples() {
            transaction
                .append_tuple(
                    &mut table_codec,
                    0,
                    &tuple.into(),
                    &[
                        LogicalType::Integer.serializable(),
                        LogicalType::Boolean.serializable(),
                        LogicalType::Integer.serializable(),
                    ],
                    false,
                )
                .await?;
        }
        {
            let deserializers = project_deserializers_for_test(
                &names,
                &table_cache,
                "t1",
                &full_columns(&names, &table_cache),
                &plan_arena,
                true,
            );
            let mut index_iter = build_index_iter(
                &transaction,
                &names,
                &table_cache,
                &plan_arena,
                &deserializers,
            )?;

            assert_eq!(
                super::next_tuple_for_test(async |codec, tuple| {
                    index_iter
                        .next_tuple_into(
                            IndexScanView {
                                range: &full,
                                cover_mapping: None,
                            },
                            &mut Default::default(),
                            codec,
                            tuple,
                        )
                        .await
                })
                .await?
                .unwrap(),
                tuples[0]
            );
            assert_eq!(
                super::next_tuple_for_test(async |codec, tuple| {
                    index_iter
                        .next_tuple_into(
                            IndexScanView {
                                range: &full,
                                cover_mapping: None,
                            },
                            &mut Default::default(),
                            codec,
                            tuple,
                        )
                        .await
                })
                .await?
                .unwrap(),
                tuples[2]
            );
            assert_eq!(
                super::next_tuple_for_test(async |codec, tuple| {
                    index_iter
                        .next_tuple_into(
                            IndexScanView {
                                range: &full,
                                cover_mapping: None,
                            },
                            &mut Default::default(),
                            codec,
                            tuple,
                        )
                        .await
                })
                .await?
                .unwrap(),
                tuples[1]
            );

            let mut iter = table_codec
                .with_index_bound(0, 1, async |min, max, pool| {
                    transaction
                        .range(Bound::Included(min), Bound::Included(max), pool)
                        .await
                })
                .await?;

            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            let (_, value) = iter.try_next().await?.unwrap();
            dbg!(value);
            assert!(iter.try_next().await?.is_none());
        }
        transaction
            .del_index(&mut table_codec, 0, &indexes[0].1, &indexes[0].0)
            .await?;

        let deserializers = project_deserializers_for_test(
            &names,
            &table_cache,
            "t1",
            &full_columns(&names, &table_cache),
            &plan_arena,
            true,
        );

        let mut index_iter = build_index_iter(
            &transaction,
            &names,
            &table_cache,
            &plan_arena,
            &deserializers,
        )?;

        assert_eq!(
            super::next_tuple_for_test(async |codec, tuple| {
                index_iter
                    .next_tuple_into(
                        IndexScanView {
                            range: &full,
                            cover_mapping: None,
                        },
                        &mut Default::default(),
                        codec,
                        tuple,
                    )
                    .await
            })
            .await?
            .unwrap(),
            tuples[2]
        );
        assert_eq!(
            super::next_tuple_for_test(async |codec, tuple| {
                index_iter
                    .next_tuple_into(
                        IndexScanView {
                            range: &full,
                            cover_mapping: None,
                        },
                        &mut Default::default(),
                        codec,
                        tuple,
                    )
                    .await
            })
            .await?
            .unwrap(),
            tuples[1]
        );

        let mut iter = table_codec
            .with_index_bound(0, 1, async |min, max, pool| {
                transaction
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await
            })
            .await?;

        let (_, value) = iter.try_next().await?.unwrap();
        dbg!(value);
        let (_, value) = iter.try_next().await?.unwrap();
        dbg!(value);
        assert!(iter.try_next().await?.is_none());

        Ok(())
    }

    #[test]
    async fn test_column_add_drop() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let mut names = crate::storage::NameMapping::default();
        let mut table_cache = crate::storage::TableCache::default();
        let mut table_codec = TableCodec::default();
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);

        build_table(
            &mut names,
            &mut table_cache,
            &mut transaction,
            &mut plan_arena,
        )
        .await?;
        let mut plan_arena = PlanArena::new(&table_arena);
        let table_name: TableName = "t1".to_string();

        let new_column = ColumnCatalog::new(
            "c4".to_string(),
            true,
            ColumnDesc::new(LogicalType::Integer, None, false, None)?,
        );
        let (table, new_column_id) = transaction
            .add_column(
                &mut table_codec,
                &mut plan_arena,
                &table_name,
                &new_column,
                false,
                &mut Default::default(),
            )
            .await?;
        let table = table.transplant_to_table_arena(&plan_arena)?;
        names.insert_table(&mut table_cache, table);
        let mut plan_arena = PlanArena::new(&table_arena);
        {
            assert!(transaction
                .add_column(
                    &mut table_codec,
                    &mut plan_arena,
                    &table_name,
                    &new_column,
                    false,
                    &mut Default::default(),
                )
                .await
                .is_err());
            assert_eq!(
                new_column_id,
                transaction
                    .add_column(
                        &mut table_codec,
                        &mut plan_arena,
                        &table_name,
                        &new_column,
                        true,
                        &mut Default::default(),
                    )
                    .await?
                    .1
            );
        }
        {
            let table = transaction
                .table(&names, &table_cache, &table_name)?
                .unwrap();
            assert!(table.contains_column("c4"));

            let mut new_column = ColumnCatalog::new(
                "c4".to_string(),
                true,
                ColumnDesc::new(LogicalType::Integer, None, false, None)?,
            );
            new_column.summary_mut().relation = ColumnRelation::Table {
                table_id: 0,
                column_id: *table.get_column_id_by_name("c4").unwrap(),
            };
            let column = table.get_column_by_name("c4").unwrap().1;
            assert_eq!(table_arena.borrow().column(column), &new_column);
        }
        let table = transaction
            .drop_column(
                &mut table_codec,
                &mut plan_arena,
                &table_name,
                "c4",
                &mut Default::default(),
            )
            .await?;
        let table = table.transplant_to_table_arena(&plan_arena)?;
        names.insert_table(&mut table_cache, table);
        {
            let table = transaction
                .table(&names, &table_cache, &table_name)?
                .unwrap();
            assert!(!table.contains_column("c4"));
            assert!(table.get_column_by_name("c4").is_none());
        }

        Ok(())
    }

    #[test]
    async fn test_view_create_drop() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let scala_functions = Default::default();
        let table_functions = Default::default();
        let aggregate_functions = Default::default();

        let view_name: TableName = "v1".to_string();
        let mut plan_arena = PlanArena::new(&table_state.table_arena);
        let mut plan = table_state.plan_with_arena(
            "select c1, c3 from t1 inner join t2 on c1 = c3 and c1 > 1",
            &mut plan_arena,
        )?;
        let schema = plan.output_schema(&mut plan_arena).clone();
        let view = View {
            name: view_name.clone(),
            plan: Box::new(plan),
            schema,
        };
        let mut transaction = table_state.storage.transaction()?;
        let mut names = NameMapping::default();
        let mut view_cache = crate::storage::ViewCache::default();
        let mut table_codec = TableCodec::default();
        let view_id = transaction
            .create_view(&mut table_codec, &mut plan_arena, &view, true)
            .await?;
        names.insert_view(&mut view_cache, view_id, view.clone());

        assert_eq!(
            &view,
            transaction
                .view(
                    &names,
                    &table_state.table_arena.borrow().tables,
                    &view_cache,
                    &scala_functions,
                    &table_functions,
                    &aggregate_functions,
                    &view_name,
                )?
                .unwrap()
        );
        assert_eq!(
            &view,
            transaction
                .view(
                    &names,
                    &crate::storage::TableCache::default(),
                    &view_cache,
                    &scala_functions,
                    &table_functions,
                    &aggregate_functions,
                    &view_name,
                )?
                .unwrap()
        );

        if transaction
            .drop_view(&mut table_codec, &mut plan_arena, view_name.clone(), false)
            .await?
        {
            names.remove(&view_name);
        }
        if transaction
            .drop_view(&mut table_codec, &mut plan_arena, view_name.clone(), true)
            .await?
        {
            names.remove(&view_name);
        }
        assert!(transaction
            .view(
                &names,
                &table_state.table_arena.borrow().tables,
                &view_cache,
                &scala_functions,
                &table_functions,
                &aggregate_functions,
                &view_name,
            )?
            .is_none());

        Ok(())
    }
}
// GRCOV_EXCL_STOP
