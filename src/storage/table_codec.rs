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

use crate::catalog::view::View;
use crate::catalog::{ColumnCatalog, ColumnRelation, TableId, TableMeta, TableName};
use crate::db::{AggFunctions, ScalaFunctions, TableFunctions};
use crate::errors::DatabaseError;
use crate::optimizer::core::cm_sketch::{CountMinSketchMeta, CountMinSketchPage};
use crate::optimizer::core::histogram::Bucket;
use crate::optimizer::core::histogram::HistogramMeta;
use crate::optimizer::core::statistics_meta::IndexStatisticsRoot;
use crate::optimizer::core::top_n::ColumnTopN;
use crate::planner::MetaArena;
use crate::serdes::{ReferenceDecodeContext, ReferenceSerialization};
use crate::storage::StorageTransaction;
use crate::types::constraint::{Constraint, ConstraintId, ForeignKeyRef};
use crate::types::index::{Index, IndexId, IndexMeta, IndexType, IndexValType, INDEX_ID_LEN};
use crate::types::mapped::MappedScope;
use crate::types::serialize::{BytesPool, TupleValueSerializableImpl};
use crate::types::tuple::{Tuple, TupleId, TupleLike};
use crate::types::value::{DataValue, IndexKeyMapping};
use crate::types::{ColumnId, LogicalType};
use std::borrow::Borrow;
use std::io::{Cursor, Read};
use std::mem;
use std::sync::LazyLock;

pub(crate) const BOUND_MIN_TAG: u8 = u8::MIN;
pub(crate) const BOUND_MAX_TAG: u8 = u8::MAX;
// Nulls Last default
pub(crate) const NULL_TAG: u8 = 1u8;
pub(crate) const NOTNULL_TAG: u8 = 0u8;
const TABLE_ID_LEN: usize = size_of::<TableId>();
// A rough bound of the key prefix: the table id, the codec tag and the bound tags.
const KEY_PREFIX_LEN_HINT: usize = TABLE_ID_LEN + 4;
const KEY_TYPE_TAG_LEN: usize = 1;
const KEY_BOUND_LEN: usize = 1;
const TUPLE_KEY_PREFIX_LEN: usize = TABLE_ID_LEN + KEY_TYPE_TAG_LEN + KEY_BOUND_LEN;
const STATISTICS_BUCKET_ORD_LEN: usize = 4;
const STAMP_LEN: usize = 8;

static ROOT_BYTES: LazyLock<Vec<u8>> = LazyLock::new(|| b"Root".to_vec());
static VIEW_BYTES: LazyLock<Vec<u8>> = LazyLock::new(|| b"View".to_vec());
static NEXT_TABLE_ID_BYTES: LazyLock<Vec<u8>> = LazyLock::new(|| b"NextTableId".to_vec());

pub type Bytes = Vec<u8>;
pub type BumpBytes<'bump> = bumpalo::collections::Vec<'bump, u8>;
#[cfg(not(feature = "async"))]
type TupleValueWriter<'a> = (
    usize,
    &'a mut dyn FnMut(&mut Bytes) -> Result<(), DatabaseError>,
);
// The writer is held by the futures of `with_tuple*`, so it must be `Send` on the async path.
#[cfg(feature = "async")]
type TupleValueWriter<'a> = (
    usize,
    &'a mut (dyn FnMut(&mut Bytes) -> Result<(), DatabaseError> + Send),
);

/// The value a key held before a statement wrote it, `None` if the key did not exist.
pub(crate) type UndoEntry = (Vec<u8>, Option<Vec<u8>>);

#[derive(Default)]
pub struct TableCodec {
    pub(crate) buffers: [Bytes; 2],
    stamp: u64,
    bytes_pool: BytesPool,
    /// Keys the running statement wrote, with their previous values, oldest first. `None`
    /// unless the statement runs with statement-level atomicity
    /// (see [`SqlDialect::statement_atomicity`](crate::dialect::SqlDialect::statement_atomicity)).
    undo: Option<Vec<UndoEntry>>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum CodecSlot {
    S0,
    S1,
}

impl CodecSlot {
    #[inline]
    fn index(self) -> usize {
        match self {
            CodecSlot::S0 => 0,
            CodecSlot::S1 => 1,
        }
    }
}

#[derive(Copy, Clone)]
enum CodecType {
    Column,
    IndexMeta,
    Constraint,
    ReferencedBy,
    TableName,
    Index,
    Statistics,
    IdentityCounter,
    View,
    Tuple,
}

const CONSTRAINT_TAG: u8 = b'2';
const INDEX_STATISTICS_TAG: u8 = b'i';
const COLUMN_STATISTICS_TAG: u8 = b'c';

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexStatisticsCodecType {
    Root,
    SketchMeta,
    SketchPage,
    Bucket,
    TopN,
}

impl IndexStatisticsCodecType {
    fn tag(self) -> u8 {
        match self {
            IndexStatisticsCodecType::Root => b'0',
            IndexStatisticsCodecType::SketchMeta => b'1',
            IndexStatisticsCodecType::SketchPage => b'2',
            IndexStatisticsCodecType::Bucket => b'3',
            IndexStatisticsCodecType::TopN => b'4',
        }
    }

    fn from_tag(tag: u8) -> Result<Self, DatabaseError> {
        match tag {
            b'0' => Ok(IndexStatisticsCodecType::Root),
            b'1' => Ok(IndexStatisticsCodecType::SketchMeta),
            b'2' => Ok(IndexStatisticsCodecType::SketchPage),
            b'3' => Ok(IndexStatisticsCodecType::Bucket),
            b'4' => Ok(IndexStatisticsCodecType::TopN),
            _ => Err(DatabaseError::InvalidValue(format!(
                "invalid statistics codec tag: {tag}"
            ))),
        }
    }
}

#[maybe_async]
impl TableCodec {
    #[inline]
    pub(crate) fn bytes_pool(&mut self) -> &mut BytesPool {
        &mut self.bytes_pool
    }

    pub(crate) fn set_stamp(&mut self, stamp: u64) {
        self.stamp = stamp;
    }

    pub(crate) fn stamp(&self) -> u64 {
        self.stamp
    }

    /// Starts recording the previous value of every key the next statement writes (`true`),
    /// or stops recording (`false`). Either way, what was recorded so far is dropped.
    pub(crate) fn set_statement_undo(&mut self, enable: bool) {
        match (&mut self.undo, enable) {
            (Some(undo), true) => undo.clear(),
            (undo, enable) => *undo = enable.then(Vec::new),
        }
    }

    pub(crate) fn records_undo(&self) -> bool {
        self.undo.is_some()
    }

    pub(crate) fn record_undo(&mut self, entry: Option<UndoEntry>) {
        if let (Some(undo), Some(entry)) = (&mut self.undo, entry) {
            undo.push(entry);
        }
    }

    /// Takes the recorded entries, leaving recording on with an empty log.
    pub(crate) fn take_undo(&mut self) -> Vec<UndoEntry> {
        self.undo.as_mut().map(std::mem::take).unwrap_or_default()
    }

    pub(crate) async fn with_stamp<R>(
        &mut self,
        stamp: u64,
        f: impl AsyncFnOnce(&mut Self) -> R,
    ) -> R {
        let prev = std::mem::replace(&mut self.stamp, stamp);
        let result = f(self).await;
        self.stamp = prev;
        result
    }

    pub(crate) fn is_own_write(&self, value: &[u8]) -> bool {
        self.stamp != 0
            && value
                .len()
                .checked_sub(STAMP_LEN)
                .is_some_and(|n| value[n..] == self.stamp.to_le_bytes())
    }

    pub(crate) fn strip_stamp(value: &[u8]) -> Result<&[u8], DatabaseError> {
        value
            .len()
            .checked_sub(STAMP_LEN)
            .map(|n| &value[..n])
            .ok_or_else(|| {
                DatabaseError::InvalidValue("value is missing its statement stamp".into())
            })
    }

    #[inline]
    fn clear_buffers(&mut self) {
        self.buffers[CodecSlot::S0.index()].clear();
        self.buffers[CodecSlot::S1.index()].clear();
    }

    #[inline]
    fn slots_mut(&mut self) -> (&mut Bytes, &mut Bytes) {
        let [s0, s1] = &mut self.buffers;
        (s0, s1)
    }

    pub fn check_primary_key(value: &DataValue, indentation: usize) -> Result<(), DatabaseError> {
        if indentation > 1 {
            return Err(DatabaseError::PrimaryKeyTooManyLayers);
        }
        if value.is_null() {
            return Err(DatabaseError::not_null_column("primary key"));
        }

        if let DataValue::Tuple(values) = &value {
            for value in values {
                Self::check_primary_key(value, indentation + 1)?
            }

            return Ok(());
        } else {
            Self::check_primary_key_type(&value.logical_type())?;
        }

        Ok(())
    }

    pub fn check_primary_key_type(ty: &LogicalType) -> Result<(), DatabaseError> {
        if !matches!(
            ty,
            LogicalType::Tinyint
                | LogicalType::Smallint
                | LogicalType::Integer
                | LogicalType::Bigint
                | LogicalType::UTinyint
                | LogicalType::USmallint
                | LogicalType::UInteger
                | LogicalType::UBigint
                | LogicalType::Char(..)
                | LogicalType::Varchar(..)
                | LogicalType::Varbinary(..)
                | LogicalType::Date
                | LogicalType::DateTime
                | LogicalType::Time(..)
                | LogicalType::TimeStamp(..)
        ) {
            return Err(DatabaseError::InvalidType);
        }
        Ok(())
    }

    #[inline]
    fn write_key_prefix(out: &mut Bytes, ty: CodecType, prefix: [u8; TABLE_ID_LEN]) {
        match ty {
            CodecType::Column => {
                out.extend_from_slice(&prefix);
                out.push(b'0');
            }
            CodecType::IndexMeta => {
                out.extend_from_slice(&prefix);
                out.push(b'1');
            }
            CodecType::Constraint => {
                out.extend_from_slice(&prefix);
                out.push(CONSTRAINT_TAG);
            }
            CodecType::ReferencedBy => {
                out.extend_from_slice(&prefix);
                out.push(b'4');
            }
            CodecType::TableName => {
                out.extend_from_slice(&prefix);
                out.push(b'6');
            }
            CodecType::Statistics => {
                out.extend_from_slice(&prefix);
                out.push(b'3');
            }
            CodecType::IdentityCounter => {
                out.extend_from_slice(&prefix);
                out.push(b'5');
            }
            CodecType::Index => {
                out.extend_from_slice(&prefix);
                out.push(b'7');
            }
            CodecType::Tuple => {
                out.extend_from_slice(&prefix);
                out.push(b'8');
            }
            CodecType::View => {
                out.extend_from_slice(VIEW_BYTES.as_slice());
                out.push(BOUND_MIN_TAG);
                out.extend_from_slice(&prefix);
            }
        }
    }

    #[inline]
    fn write_global_bound_prefix(out: &mut Bytes, prefix: &[u8], bound: u8) {
        out.extend_from_slice(prefix);
        out.push(bound);
    }

    fn with_table_buffers<R>(
        &mut self,
        table_id: TableId,
        f: impl FnOnce(&mut Bytes, [u8; TABLE_ID_LEN], &mut Bytes) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        let prefix = table_id.to_be_bytes();
        let (s0, s1) = self.slots_mut();
        f(s0, prefix, s1)
    }

    /// Key: `{TableName}{TUPLE_TAG}{BOUND_MIN_TAG}{RowID}`.
    pub async fn with_tuple<R>(
        &mut self,
        table_id: TableId,
        tuple_id: &TupleId,
        tuple_value: Option<TupleValueWriter<'_>>,
        f: impl AsyncFnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        Self::check_primary_key(tuple_id, 0)?;
        self.with_tuple_unchecked(table_id, tuple_id, tuple_value, async |key, value, _| {
            f(key, value).await
        })
        .await
    }

    #[inline]
    pub(crate) async fn with_tuple_unchecked<R>(
        &mut self,
        table_id: TableId,
        tuple_id: &TupleId,
        tuple_value: Option<TupleValueWriter<'_>>,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, value] = &mut self.buffers;
        lower.reserve(KEY_PREFIX_LEN_HINT + tuple_id.memcomparable_len_hint());
        Self::write_key_prefix(lower, CodecType::Tuple, prefix);
        lower.push(BOUND_MIN_TAG);
        tuple_id.memcomparable_encode(lower)?;

        if let Some((len_hint, write_value)) = tuple_value {
            value.reserve(len_hint + size_of::<u64>());
            write_value(value)?;
            value.extend_from_slice(&self.stamp.to_le_bytes());
        }

        f(lower.as_slice(), value.as_slice(), &mut self.bytes_pool).await
    }

    /// Range bounds covering all tuple keys for a table. The bytes pool is
    /// handed over too, since the codec stays borrowed while `f` runs.
    pub(crate) async fn with_tuple_bound<R>(
        &mut self,
        table_id: TableId,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, upper] = &mut self.buffers;
        Self::write_key_prefix(lower, CodecType::Tuple, prefix);
        lower.push(BOUND_MIN_TAG);

        Self::write_key_prefix(upper, CodecType::Tuple, prefix);
        upper.push(BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    /// Key: `{TableName}{INDEX_META_TAG}{BOUND_MIN_TAG}{IndexID}`.
    pub fn with_index_meta<R>(
        &mut self,
        table_id: TableId,
        index_id: IndexId,
        index_meta: Option<&IndexMeta>,
        arena: &(impl MetaArena + ?Sized),
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        self.with_table_buffers(table_id, |lower, prefix, value| {
            Self::write_key_prefix(lower, CodecType::IndexMeta, prefix);
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&index_id.to_le_bytes());

            if let Some(index_meta) = index_meta {
                Self::encode_index_meta_value_into(index_meta, value, arena)?;
            }

            f(lower.as_slice(), value.as_slice())
        })
    }

    /// Range bounds covering all index metadata for a table.
    pub async fn with_index_meta_bound<R>(
        &mut self,
        table_id: TableId,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, upper] = &mut self.buffers;
        Self::write_key_prefix(lower, CodecType::IndexMeta, prefix);
        lower.push(BOUND_MIN_TAG);

        Self::write_key_prefix(upper, CodecType::IndexMeta, prefix);
        upper.push(BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    /// Range bounds covering a single secondary index.
    pub async fn with_index_bound<R>(
        &mut self,
        table_id: TableId,
        index_id: IndexId,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, upper] = &mut self.buffers;
        Self::write_key_prefix(lower, CodecType::Index, prefix);
        lower.push(BOUND_MIN_TAG);
        lower.extend_from_slice(&index_id.to_le_bytes());
        lower.push(BOUND_MIN_TAG);

        Self::write_key_prefix(upper, CodecType::Index, prefix);
        upper.push(BOUND_MIN_TAG);
        upper.extend_from_slice(&index_id.to_le_bytes());
        upper.push(BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    /// Range bounds covering all secondary indexes for a table.
    pub async fn with_all_index_bound<R>(
        &mut self,
        table_id: TableId,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, upper] = &mut self.buffers;
        Self::write_key_prefix(lower, CodecType::Index, prefix);
        lower.push(BOUND_MIN_TAG);

        Self::write_key_prefix(upper, CodecType::Index, prefix);
        upper.push(BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    /// Secondary index key:
    /// `{TableId}{INDEX_TAG}{BOUND_MIN_TAG}{IndexID}{BOUND_MIN_TAG}{DataValue...}[{TupleId}]`
    ///
    /// Only a fully non-NULL unique key identifies one row without a `TupleId` suffix.
    pub async fn with_index<R, V: TupleLike + ?Sized>(
        &mut self,
        table_id: TableId,
        index: &Index<'_, V>,
        tuple_id: Option<&TupleId>,
        f: impl AsyncFnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let stamp = self.stamp;
        {
            let prefix = table_id.to_be_bytes();
            let (lower, value) = self.slots_mut();
            let prefix_len = |i: usize| index.key_types.get(i).and_then(|ty| ty.prefix_len);
            let values_len = (0..index.values.len())
                .map(|i| index.values.value_at(i).index_key_len_hint(prefix_len(i)))
                .sum::<usize>();
            let tuple_id_len = tuple_id.map_or(0, DataValue::memcomparable_len_hint);
            lower.reserve(
                KEY_PREFIX_LEN_HINT
                    + std::mem::size_of_val(&index.id)
                    + 1
                    + values_len
                    + tuple_id_len,
            );
            Self::write_key_prefix(lower, CodecType::Index, prefix);
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&index.id.to_le_bytes());
            lower.push(BOUND_MIN_TAG);
            for i in 0..index.values.len() {
                let value = index.values.value_at(i);
                let truncated = value.truncate_index_key(prefix_len(i))?;
                truncated
                    .as_ref()
                    .unwrap_or(value)
                    .memcomparable_encode(lower)?;
            }

            if let Some(tuple_id) = tuple_id {
                if matches!(index.ty, IndexType::Normal | IndexType::Composite)
                    || index.is_unique_with_null()
                {
                    tuple_id.memcomparable_encode(lower)?;
                }
            }

            if let Some(tuple_id) = tuple_id {
                value.reserve(tuple_id.memcomparable_len_hint() + size_of::<u64>());
                tuple_id.encode_reference_value(&mut *value)?;
                value.extend_from_slice(&stamp.to_le_bytes());
            }

            f(lower.as_slice(), value.as_slice()).await
        }
    }

    /// Key: `{TableName}{COLUMN_TAG}{BOUND_MIN_TAG}{ColumnId}`.
    pub fn with_column<R>(
        &mut self,
        table_id: TableId,
        col: &ColumnCatalog,
        encode_value: bool,
        arena: &(impl MetaArena + ?Sized),
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        if let ColumnRelation::Table { column_id, .. } = &col.summary().relation {
            self.clear_buffers();
            self.with_table_buffers(table_id, |lower, prefix, value| {
                Self::write_key_prefix(lower, CodecType::Column, prefix);
                lower.push(BOUND_MIN_TAG);
                lower.extend_from_slice(&column_id.to_be_bytes());

                if encode_value {
                    Self::encode_column_value_into(col, value, arena)?;
                }

                f(lower.as_slice(), value.as_slice())
            })
        } else {
            Err(DatabaseError::invalid_column(
                "column does not belong to table".to_string(),
            ))
        }
    }

    /// Range bounds covering all column metadata for a table.
    pub async fn with_columns_bound<R>(
        &mut self,
        table_id: TableId,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, upper] = &mut self.buffers;
        Self::write_key_prefix(lower, CodecType::Column, prefix);
        lower.push(BOUND_MIN_TAG);

        Self::write_key_prefix(upper, CodecType::Column, prefix);
        upper.push(BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    pub fn with_constraint<R>(
        &mut self,
        table_id: TableId,
        constraint_id: ConstraintId,
        constraint: Option<&Constraint>,
        arena: &(impl MetaArena + ?Sized),
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        self.with_table_buffers(table_id, |lower, prefix, value| {
            Self::write_key_prefix(lower, CodecType::Constraint, prefix);
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&constraint_id.to_be_bytes());

            if let Some(constraint) = constraint {
                constraint.encode(value, true, arena)?;
            }

            f(lower.as_slice(), value.as_slice())
        })
    }

    pub async fn with_constraints_bound<R>(
        &mut self,
        table_id: TableId,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, upper] = &mut self.buffers;
        Self::write_key_prefix(lower, CodecType::Constraint, prefix);
        lower.push(BOUND_MIN_TAG);

        Self::write_key_prefix(upper, CodecType::Constraint, prefix);
        upper.push(BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    /// Key: `{ParentTableId}{REFERENCED_BY_TAG}{BOUND_MIN_TAG}{ChildTableId}{ConstraintId}`, value:
    /// the id of the parent index the foreign key references.
    pub fn with_referenced_by<R>(
        &mut self,
        parent_table_id: TableId,
        reference: &ForeignKeyRef,
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        self.with_table_buffers(parent_table_id, |lower, prefix, value| {
            Self::write_key_prefix(lower, CodecType::ReferencedBy, prefix);
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&reference.table_id.to_be_bytes());
            lower.extend_from_slice(&reference.constraint_id.to_be_bytes());
            value.extend_from_slice(&reference.index_id.to_be_bytes());
            f(lower.as_slice(), value.as_slice())
        })
    }

    pub async fn with_referenced_by_bound<R>(
        &mut self,
        table_id: TableId,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, upper] = &mut self.buffers;
        Self::write_key_prefix(lower, CodecType::ReferencedBy, prefix);
        lower.push(BOUND_MIN_TAG);

        Self::write_key_prefix(upper, CodecType::ReferencedBy, prefix);
        upper.push(BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    pub fn decode_referenced_by(key: &[u8], value: &[u8]) -> Result<ForeignKeyRef, DatabaseError> {
        let invalid = || DatabaseError::InvalidValue("referenced-by key".to_string());
        let start = TABLE_ID_LEN + 2;
        let table_id = key
            .get(start..start + TABLE_ID_LEN)
            .ok_or_else(invalid)?
            .try_into()
            .map(TableId::from_be_bytes)
            .map_err(|_| invalid())?;
        let constraint_id = key
            .get(start + TABLE_ID_LEN..)
            .and_then(|bytes| <[u8; 4]>::try_from(bytes).ok())
            .map(ConstraintId::from_be_bytes)
            .ok_or_else(invalid)?;
        let index_id = <[u8; 4]>::try_from(value)
            .map(IndexId::from_be_bytes)
            .map_err(|_| invalid())?;
        Ok(ForeignKeyRef {
            table_id,
            constraint_id,
            index_id,
        })
    }

    /// Key: `{TableId}{TABLE_NAME_TAG}`, value: the table's name, so a table can be found by id.
    pub fn with_table_name<R>(
        &mut self,
        table_id: TableId,
        name: Option<&str>,
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        self.with_table_buffers(table_id, |lower, prefix, value| {
            Self::write_key_prefix(lower, CodecType::TableName, prefix);
            if let Some(name) = name {
                value.extend_from_slice(name.as_bytes());
            }
            f(lower.as_slice(), value.as_slice())
        })
    }

    pub fn decode_constraint<T: StorageTransaction, R: Read>(
        reader: &mut R,
        arena: &mut (impl MetaArena + ?Sized),
        context: &mut ReferenceDecodeContext<'_, T>,
    ) -> Result<Constraint, DatabaseError> {
        Constraint::decode::<T, R, _>(reader, Some(context), arena)
    }

    pub async fn with_identity_counter<R>(
        &mut self,
        table_id: TableId,
        f: impl AsyncFnOnce(&[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [key, _] = &mut self.buffers;
        Self::write_key_prefix(key, CodecType::IdentityCounter, prefix);
        f(key.as_slice()).await
    }

    pub fn decode_identity_counter(bytes: &[u8]) -> Result<i64, DatabaseError> {
        let bytes: [u8; 8] = bytes
            .try_into()
            .map_err(|_| DatabaseError::InvalidValue("malformed identity counter".into()))?;
        Ok(i64::from_le_bytes(bytes))
    }

    /// Range bounds covering all statistics keys for a table.
    pub async fn with_statistics_bound<R>(
        &mut self,
        table_id: TableId,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, upper] = &mut self.buffers;
        Self::write_key_prefix(lower, CodecType::Statistics, prefix);
        lower.push(BOUND_MIN_TAG);

        Self::write_key_prefix(upper, CodecType::Statistics, prefix);
        upper.push(BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    /// Range bounds covering all statistics keys for one index.
    pub async fn with_index_statistics_bound<R>(
        &mut self,
        table_id: TableId,
        index_id: IndexId,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let [lower, upper] = &mut self.buffers;
        Self::write_key_prefix(lower, CodecType::Statistics, prefix);
        lower.push(BOUND_MIN_TAG);
        lower.extend_from_slice(&index_id.to_le_bytes());
        lower.push(INDEX_STATISTICS_TAG);

        upper.clear();
        upper.extend_from_slice(lower);
        upper.push(BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    fn with_statistics<R, V: ReferenceSerialization>(
        &mut self,
        table_id: TableId,
        id: &[u8],
        suffix: &[u8],
        statistics: Option<&V>,
        arena: &(impl MetaArena + ?Sized),
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.encode_statistics(table_id, id, suffix, statistics, arena)?;
        let (key, value) = self.slots_mut();
        f(key.as_slice(), value.as_slice())
    }

    fn encode_statistics<V: ReferenceSerialization>(
        &mut self,
        table_id: TableId,
        id: &[u8],
        suffix: &[u8],
        statistics: Option<&V>,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        self.clear_buffers();
        let prefix = table_id.to_be_bytes();
        let (key, value) = self.slots_mut();
        Self::write_key_prefix(key, CodecType::Statistics, prefix);
        key.push(BOUND_MIN_TAG);
        key.extend_from_slice(id);
        key.extend_from_slice(suffix);
        if let Some(statistics) = statistics {
            statistics.encode(value, true, arena)?;
        }
        Ok(())
    }

    pub async fn with_column_statistics<R>(
        &mut self,
        table_id: TableId,
        column_id: ColumnId,
        meta: Option<&HistogramMeta>,
        arena: &(impl MetaArena + ?Sized),
        f: impl AsyncFnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.encode_statistics(
            table_id,
            &column_id.to_le_bytes(),
            &[COLUMN_STATISTICS_TAG],
            meta,
            arena,
        )?;
        let (key, value) = self.slots_mut();
        f(key.as_slice(), value.as_slice()).await
    }

    pub fn decode_column_statistics<T: StorageTransaction>(
        bytes: &[u8],
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<HistogramMeta, DatabaseError> {
        HistogramMeta::decode::<T, _, _>(&mut Cursor::new(bytes), None, arena)
    }

    /// Key: `{TableName}{STATISTICS_TAG}{BOUND_MIN_TAG}{INDEX_ID}{INDEX_STATISTICS_TAG}{ROOT_TAG}`.
    pub fn with_index_statistics<R>(
        &mut self,
        table_id: TableId,
        index_id: IndexId,
        index_statistics: Option<&IndexStatisticsRoot>,
        arena: &(impl MetaArena + ?Sized),
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.with_statistics(
            table_id,
            &index_id.to_le_bytes(),
            &[INDEX_STATISTICS_TAG, IndexStatisticsCodecType::Root.tag()],
            index_statistics,
            arena,
            f,
        )
    }

    /// Key: `{TableName}{STATISTICS_TAG}{BOUND_MIN_TAG}{INDEX_ID}{INDEX_STATISTICS_TAG}{SKETCH_META_TAG}`.
    pub fn with_index_statistics_sketch_meta<R>(
        &mut self,
        table_id: TableId,
        index_id: IndexId,
        sketch_meta: Option<&CountMinSketchMeta>,
        arena: &(impl MetaArena + ?Sized),
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        self.with_table_buffers(table_id, |lower, prefix, value| {
            Self::write_key_prefix(lower, CodecType::Statistics, prefix);
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&index_id.to_le_bytes());
            lower.push(INDEX_STATISTICS_TAG);
            lower.push(IndexStatisticsCodecType::SketchMeta.tag());

            if let Some(sketch_meta) = sketch_meta {
                Self::encode_statistics_sketch_meta_value_into(sketch_meta, value, arena)?;
            }

            f(lower.as_slice(), value.as_slice())
        })
    }

    /// Key: `{TableName}{STATISTICS_TAG}{BOUND_MIN_TAG}{INDEX_ID}{INDEX_STATISTICS_TAG}{SKETCH_PAGE_TAG}{BOUND_MIN_TAG}{ROW_ID}{BOUND_MIN_TAG}{PAGE_ID}`.
    pub fn with_index_statistics_sketch_page<R>(
        &mut self,
        table_id: TableId,
        index_id: IndexId,
        sketch_page: &CountMinSketchPage,
        encode_value: bool,
        arena: &(impl MetaArena + ?Sized),
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        self.with_table_buffers(table_id, |lower, prefix, value| {
            Self::write_key_prefix(lower, CodecType::Statistics, prefix);
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&index_id.to_le_bytes());
            lower.push(INDEX_STATISTICS_TAG);
            lower.push(IndexStatisticsCodecType::SketchPage.tag());
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&(sketch_page.row_idx() as u32).to_be_bytes());
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&(sketch_page.page_idx() as u32).to_be_bytes());

            if encode_value {
                Self::encode_statistics_sketch_page_value_into(sketch_page, value, arena)?;
            }

            f(lower.as_slice(), value.as_slice())
        })
    }

    /// Key: `{TableName}{STATISTICS_TAG}{BOUND_MIN_TAG}{INDEX_ID}{INDEX_STATISTICS_TAG}{BUCKET_TAG}{BOUND_MIN_TAG}{ORDINAL}`.
    pub fn with_index_statistics_bucket<R>(
        &mut self,
        table_id: TableId,
        index_id: IndexId,
        ordinal: u32,
        bucket: Option<&Bucket>,
        arena: &(impl MetaArena + ?Sized),
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        self.with_table_buffers(table_id, |lower, prefix, value| {
            Self::write_key_prefix(lower, CodecType::Statistics, prefix);
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&index_id.to_le_bytes());
            lower.push(INDEX_STATISTICS_TAG);
            lower.push(IndexStatisticsCodecType::Bucket.tag());
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&ordinal.to_be_bytes());

            if let Some(bucket) = bucket {
                Self::encode_statistics_bucket_value_into(bucket, value, arena)?;
            }

            f(lower.as_slice(), value.as_slice())
        })
    }

    /// Key: `{TableName}{STATISTICS_TAG}{BOUND_MIN_TAG}{INDEX_ID}{INDEX_STATISTICS_TAG}{TOP_N_TAG}`.
    pub fn with_index_statistics_top_n<R>(
        &mut self,
        table_id: TableId,
        index_id: IndexId,
        top_n: Option<&ColumnTopN>,
        arena: &(impl MetaArena + ?Sized),
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        self.with_table_buffers(table_id, |lower, prefix, value| {
            Self::write_key_prefix(lower, CodecType::Statistics, prefix);
            lower.push(BOUND_MIN_TAG);
            lower.extend_from_slice(&index_id.to_le_bytes());
            lower.push(INDEX_STATISTICS_TAG);
            lower.push(IndexStatisticsCodecType::TopN.tag());

            if let Some(top_n) = top_n {
                Self::encode_statistics_top_n_value_into(top_n, value, arena)?;
            }

            f(lower.as_slice(), value.as_slice())
        })
    }

    /// Key: `View{BOUND_MIN_TAG}{ViewID}`.
    pub async fn with_view<R>(
        &mut self,
        view_id: TableId,
        f: impl AsyncFnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        {
            let prefix = view_id.to_be_bytes();
            let (lower, value) = self.slots_mut();
            Self::write_key_prefix(lower, CodecType::View, prefix);
            f(lower.as_slice(), value.as_slice()).await
        }
    }

    /// Key: `View{BOUND_MIN_TAG}{ViewID}` with encoded view payload.
    pub fn with_view_value<R, A: MetaArena + ?Sized>(
        &mut self,
        view_id: TableId,
        view: &View,
        arena: &A,
        f: impl FnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        self.with_table_buffers(view_id, |lower, prefix, value| {
            Self::write_key_prefix(lower, CodecType::View, prefix);
            Self::encode_view_value_into(view, value, arena)?;
            f(lower.as_slice(), value.as_slice())
        })
    }

    /// Range bounds covering all view definitions.
    pub async fn with_view_bound<R>(
        &mut self,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let [lower, upper] = &mut self.buffers;
        Self::write_global_bound_prefix(lower, VIEW_BYTES.as_slice(), BOUND_MIN_TAG);
        Self::write_global_bound_prefix(upper, VIEW_BYTES.as_slice(), BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    /// Key: `Root{BOUND_MIN_TAG}{TableName}`, for both tables and views.
    pub async fn with_root_table<R>(
        &mut self,
        table_name: &str,
        meta: Option<&TableMeta>,
        arena: &(impl MetaArena + ?Sized),
        f: impl AsyncFnOnce(&[u8], &[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let (lower, value) = self.slots_mut();
        Self::write_global_bound_prefix(lower, ROOT_BYTES.as_slice(), BOUND_MIN_TAG);
        lower.extend_from_slice(table_name.as_bytes());

        if let Some(meta) = meta {
            Self::encode_root_table_value_into(meta, value, arena)?;
        }

        f(lower.as_slice(), value.as_slice()).await
    }

    /// Range bounds covering all root table metadata.
    pub async fn with_root_table_bound<R>(
        &mut self,
        f: impl AsyncFnOnce(&[u8], &[u8], &mut BytesPool) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        self.clear_buffers();
        let [lower, upper] = &mut self.buffers;
        Self::write_global_bound_prefix(lower, ROOT_BYTES.as_slice(), BOUND_MIN_TAG);
        Self::write_global_bound_prefix(upper, ROOT_BYTES.as_slice(), BOUND_MAX_TAG);

        f(lower.as_slice(), upper.as_slice(), &mut self.bytes_pool).await
    }

    /// Key: `NextTableId`, the id the next table or view gets.
    pub async fn with_next_table_id<R>(
        &mut self,
        f: impl AsyncFnOnce(&[u8]) -> Result<R, DatabaseError>,
    ) -> Result<R, DatabaseError> {
        f(NEXT_TABLE_ID_BYTES.as_slice()).await
    }

    pub fn decode_tuple_key(bytes: &[u8], pk_ty: &LogicalType) -> Result<TupleId, DatabaseError> {
        DataValue::memcomparable_decode(&mut Cursor::new(&bytes[TUPLE_KEY_PREFIX_LEN..]), pk_ty)
    }

    /// Decodes a stored row. With a `scope` strings and binaries point into `bytes`, otherwise
    /// they are copied.
    ///
    /// # Safety
    ///
    /// `bytes` must be a row this crate encoded, since strings are not checked again as UTF-8.
    /// With a `scope`, `bytes` must be a read of the transaction holding it.
    #[inline]
    pub(crate) unsafe fn decode_tuple_into<I, S>(
        tuple: &mut Tuple,
        deserializers: I,
        tuple_id: Option<TupleId>,
        bytes: &[u8],
        total_len: usize,
        pool: &mut BytesPool,
        scope: Option<&MappedScope>,
    ) -> Result<(), DatabaseError>
    where
        I: IntoIterator<Item = S>,
        S: Borrow<TupleValueSerializableImpl>,
    {
        tuple.pk = tuple_id;
        let bytes = Self::strip_stamp(bytes)?;
        // SAFETY: the caller guarantees `bytes` is a read of `scope`'s transaction.
        unsafe { tuple.deserialize_from_into(deserializers, bytes, total_len, pool, scope) }
    }

    fn encode_index_meta_value_into(
        index_meta: &IndexMeta,
        value: &mut Bytes,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        index_meta.encode(value, true, arena)
    }

    pub fn decode_index_meta<T: StorageTransaction>(
        bytes: &[u8],
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<IndexMeta, DatabaseError> {
        IndexMeta::decode::<T, _, _>(&mut Cursor::new(bytes), None, arena)
    }

    pub fn decode_index_into<M: IndexKeyMapping>(
        tuple: &mut Tuple,
        key: &[u8],
        value: &[u8],
        types: &[IndexValType],
        mapping: &M,
        with_pk: bool,
    ) -> Result<(), DatabaseError> {
        fn mapping_value<'a, M: IndexKeyMapping>(
            values: &'a mut [DataValue],
            mapping: &M,
            index_pos: usize,
        ) -> Result<Option<&'a mut DataValue>, DatabaseError> {
            mapping
                .scan_index(index_pos)
                .map(|scan_pos| values.get_mut(scan_pos).ok_or(DatabaseError::InvalidIndex))
                .transpose()
        }
        // Hash + TypeTag + Bound Min + Index Id Len + Bound Min
        let start = TUPLE_KEY_PREFIX_LEN + INDEX_ID_LEN + KEY_BOUND_LEN;
        let bytes = key.get(start..).ok_or(DatabaseError::InvalidIndex)?;
        let mut reader = Cursor::new(bytes);
        tuple.values.clear();
        tuple
            .values
            .resize(mapping.target_len(types.len()), DataValue::Null);
        for (index_pos, IndexValType { ty, .. }) in types.iter().enumerate() {
            match mapping_value(&mut tuple.values, mapping, index_pos)? {
                Some(target) => *target = DataValue::memcomparable_decode(&mut reader, ty)?,
                None => DataValue::memcomparable_skip(&mut reader, ty)?,
            }
        }

        let has_pk_fields = mapping.has_pk_fields(types.len());
        if !with_pk && !has_pk_fields {
            tuple.pk = None;
            return Ok(());
        }
        let mut tuple_id = Self::decode_index(value)?;
        if has_pk_fields {
            for (pk_pos, field) in tuple_id.as_mut_slice().iter_mut().enumerate() {
                if let Some(target) =
                    mapping_value(&mut tuple.values, mapping, types.len() + pk_pos)?
                {
                    *target = if with_pk {
                        field.clone()
                    } else {
                        mem::replace(field, DataValue::Null)
                    };
                }
            }
        }
        tuple.pk = with_pk.then_some(tuple_id);
        Ok(())
    }

    pub fn decode_index(bytes: &[u8]) -> Result<TupleId, DatabaseError> {
        DataValue::decode_reference_value(&mut Cursor::new(Self::strip_stamp(bytes)?))
    }

    fn encode_column_value_into(
        col: &ColumnCatalog,
        value: &mut Bytes,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        col.encode(value, true, arena)
    }

    pub fn decode_column<T: StorageTransaction, R: Read>(
        reader: &mut R,
        arena: &mut (impl MetaArena + ?Sized),
        context: &mut ReferenceDecodeContext<'_, T>,
    ) -> Result<ColumnCatalog, DatabaseError> {
        ColumnCatalog::decode::<T, R, _>(reader, Some(context), arena)
    }

    pub fn decode_index_statistics<T: StorageTransaction>(
        bytes: &[u8],
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<IndexStatisticsRoot, DatabaseError> {
        IndexStatisticsRoot::decode::<T, _, _>(&mut Cursor::new(bytes), None, arena)
    }

    fn encode_statistics_sketch_meta_value_into(
        sketch_meta: &CountMinSketchMeta,
        value: &mut Bytes,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        sketch_meta.encode(value, true, arena)
    }

    pub fn decode_index_statistics_sketch_meta<T: StorageTransaction>(
        bytes: &[u8],
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<CountMinSketchMeta, DatabaseError> {
        CountMinSketchMeta::decode::<T, _, _>(&mut Cursor::new(bytes), None, arena)
    }

    fn encode_statistics_sketch_page_value_into(
        sketch_page: &CountMinSketchPage,
        value: &mut Bytes,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        sketch_page.encode(value, true, arena)
    }

    pub fn decode_index_statistics_sketch_page<T: StorageTransaction>(
        bytes: &[u8],
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<CountMinSketchPage, DatabaseError> {
        CountMinSketchPage::decode::<T, _, _>(&mut Cursor::new(bytes), None, arena)
    }

    fn encode_statistics_bucket_value_into(
        bucket: &Bucket,
        value: &mut Bytes,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        bucket.encode(value, true, arena)
    }

    pub(crate) fn decode_index_statistics_codec_type(
        key: &[u8],
    ) -> Result<IndexStatisticsCodecType, DatabaseError> {
        let prefix_len = TUPLE_KEY_PREFIX_LEN + INDEX_ID_LEN + 1;
        let Some(tag) = key.get(prefix_len).copied() else {
            return Err(DatabaseError::InvalidValue(
                "statistics key is too short".to_string(),
            ));
        };

        IndexStatisticsCodecType::from_tag(tag)
    }

    pub fn decode_index_statistics_bucket<T: StorageTransaction>(
        bytes: &[u8],
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<Bucket, DatabaseError> {
        Bucket::decode::<T, _, _>(&mut Cursor::new(bytes), None, arena)
    }

    fn encode_statistics_top_n_value_into(
        top_n: &ColumnTopN,
        value: &mut Bytes,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        top_n.encode(value, true, arena)
    }

    pub fn decode_index_statistics_top_n<T: StorageTransaction>(
        bytes: &[u8],
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<ColumnTopN, DatabaseError> {
        ColumnTopN::decode::<T, _, _>(&mut Cursor::new(bytes), None, arena)
    }

    pub fn decode_index_statistics_bucket_ordinal(bytes: &[u8]) -> Result<u32, DatabaseError> {
        let len = bytes.len();
        let Some(ordinal_bytes) = bytes.get(len - STATISTICS_BUCKET_ORD_LEN..) else {
            return Err(DatabaseError::InvalidValue(
                "statistics bucket key is too short".to_string(),
            ));
        };

        Ok(u32::from_be_bytes(ordinal_bytes.try_into().unwrap()))
    }

    fn encode_view_value_into(
        view: &View,
        bytes: &mut Bytes,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        bytes.clear();
        view.encode(&mut *bytes, false, arena)
    }

    pub fn decode_view<T: StorageTransaction>(
        bytes: &[u8],
        scala_functions: &ScalaFunctions,
        table_functions: &TableFunctions,
        aggregate_functions: &AggFunctions,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<View, DatabaseError> {
        let mut cursor = Cursor::new(bytes);

        let mut context = ReferenceDecodeContext::<T>::with_functions(
            scala_functions,
            table_functions,
            aggregate_functions,
        );
        View::decode(&mut cursor, Some(&mut context), arena)
    }

    pub fn decode_view_name<T: StorageTransaction>(
        bytes: &[u8],
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<TableName, DatabaseError> {
        let mut cursor = Cursor::new(bytes);
        TableName::decode::<T, _, _>(&mut cursor, None, arena)
    }

    fn encode_root_table_value_into(
        meta: &TableMeta,
        value: &mut Bytes,
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<(), DatabaseError> {
        meta.encode(value, true, arena)
    }

    pub fn decode_root_table<T: StorageTransaction>(
        bytes: &[u8],
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<TableMeta, DatabaseError> {
        let mut bytes = Cursor::new(bytes);

        TableMeta::decode::<T, _, _>(&mut bytes, None, arena)
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use crate::binder::test::build_t1_table;
    use crate::catalog::view::View;
    use crate::catalog::TableId;
    use crate::catalog::{ColumnCatalog, ColumnDesc, ColumnRelation, TableCatalog, TableMeta};
    use crate::errors::DatabaseError;
    use crate::iter_ext::Itertools;
    use crate::optimizer::core::histogram::{
        HistogramBuilder, HistogramMetaBuilder, DEFAULT_HLL_PRECISION,
        DEFAULT_STATISTICS_RELATIVE_ERROR,
    };
    use crate::optimizer::core::statistics_meta::IndexStatistics;
    use crate::planner::{PlanArena, TableArenaCell};
    use crate::storage::table_codec::{Bytes, TableCodec};
    use crate::storage::TestTransaction;
    use crate::types::index::{Index, IndexMeta, IndexType, IndexValType};
    use crate::types::tuple::Tuple;
    use crate::types::value::{DataValue, OrderedMapping, TupleMappingRef, Utf8Type};
    use crate::types::LogicalType;
    use crate::types::{CharLengthUnits, ColumnId};
    use rust_decimal::Decimal;
    use std::collections::BTreeSet;
    use std::io::Cursor;
    use std::ops::Bound;
    use std::sync::Arc;

    fn build_table_codec(table_arena: &TableArenaCell) -> TableCatalog {
        let columns = vec![
            ColumnCatalog::new(
                "c1".into(),
                false,
                ColumnDesc::new(LogicalType::Integer, Some(0), false, None).unwrap(),
            ),
            ColumnCatalog::new(
                "c2".into(),
                false,
                ColumnDesc::new(LogicalType::Decimal(None, None), None, false, None).unwrap(),
            ),
        ];
        TableCatalog::new(0, "t1".to_string(), columns, table_arena.borrow_mut()).unwrap()
    }

    #[test]
    async fn covered_key_decode_uses_skip_configuration_and_output_mapping(
    ) -> Result<(), DatabaseError> {
        let varchar = LogicalType::Varchar(None, CharLengthUnits::Characters);
        let char_type = LogicalType::Char(16, CharLengthUnits::Octets);
        let values = vec![
            DataValue::Int32(7),
            DataValue::Null,
            DataValue::Utf8 {
                value: "skipped汉字abcdefgh".into(),
                ty: Utf8Type::Variable(None),
                unit: CharLengthUnits::Characters,
            },
            DataValue::Utf8 {
                value: "0123456789abcdef".into(),
                ty: Utf8Type::Fixed(16),
                unit: CharLengthUnits::Octets,
            },
            DataValue::Int32(99),
        ];
        let index = Index::new(7, values.as_slice(), IndexType::Normal);
        let mut codec = TableCodec::default();
        let (key, value) = codec
            .with_index(0, &index, Some(&DataValue::Int32(1)), async |key, value| {
                Ok((key.to_vec(), value.to_vec()))
            })
            .await?;
        let index_ty: Vec<IndexValType> = vec![
            LogicalType::Integer.into(),
            varchar.clone().into(),
            varchar.into(),
            char_type.into(),
            LogicalType::Integer.into(),
        ];
        let mapping = TupleMappingRef::new(&[1, usize::MAX, usize::MAX, usize::MAX, 0], 2);
        let mut tuple = Tuple::new(None, Vec::with_capacity(8));
        let allocation = (tuple.values.as_ptr(), tuple.values.capacity());
        for _ in 0..2 {
            TableCodec::decode_index_into(&mut tuple, &key, &[], &index_ty, &mapping, false)?;
            assert_eq!(
                tuple.values,
                vec![DataValue::Int32(99), DataValue::Int32(7)]
            );
            assert_eq!((tuple.values.as_ptr(), tuple.values.capacity()), allocation);
        }

        let mapping = TupleMappingRef::new(&[usize::MAX, 0, usize::MAX, usize::MAX, usize::MAX], 1);
        TableCodec::decode_index_into(&mut tuple, &key, &[], &index_ty, &mapping, false)?;
        assert_eq!(tuple.values, vec![DataValue::Null]);

        // A slot after the index fields reads the primary key from the value.
        let mapping = TupleMappingRef::new(&[1, usize::MAX, usize::MAX, usize::MAX, 2, 0], 3);
        for with_pk in [false, true] {
            TableCodec::decode_index_into(&mut tuple, &key, &value, &index_ty, &mapping, with_pk)?;
            assert_eq!(
                tuple.values,
                vec![
                    DataValue::Int32(1),
                    DataValue::Int32(7),
                    DataValue::Int32(99)
                ]
            );
            assert_eq!(tuple.pk, with_pk.then_some(DataValue::Int32(1)));
        }
        assert!(TableCodec::decode_index_into(
            &mut tuple,
            &[],
            &[],
            &index_ty,
            &OrderedMapping,
            false
        )
        .is_err());
        Ok(())
    }

    #[test]
    async fn test_table_codec_tuple() -> Result<(), DatabaseError> {
        let table_arena = TableArenaCell::default();
        let table_catalog = build_table_codec(&table_arena);
        let plan_arena = PlanArena::new(&table_arena);

        let expected = crate::types::tuple::TupleImpl::from(Tuple::new(
            Some(DataValue::Int32(0)),
            vec![DataValue::Int32(0), DataValue::Decimal(Decimal::new(1, 0))],
        ));
        let serializers = [
            LogicalType::Integer.serializable(),
            LogicalType::Decimal(None, None).serializable(),
        ];
        let mut write_value = |value: &mut Bytes| expected.serialize_to(&serializers, value);
        let bytes = TableCodec::default()
            .with_tuple(
                0,
                &DataValue::Int32(0),
                Some((expected.serialized_len_hint(), &mut write_value)),
                async |_, value| Ok(value.to_vec()),
            )
            .await?;
        let deserializers = table_catalog
            .columns()
            .map(|column| plan_arena.column(*column).datatype().serializable())
            .collect_vec();

        let mut tuple = Tuple::default();
        // SAFETY: without a scope every value is copied.
        unsafe {
            TableCodec::decode_tuple_into(
                &mut tuple,
                &deserializers,
                None,
                &bytes,
                2,
                &mut crate::types::serialize::BytesPool::default(),
                None,
            )?
        };
        assert_eq!(
            tuple,
            Tuple::new(
                None,
                vec![DataValue::Int32(0), DataValue::Decimal(Decimal::new(1, 0))]
            )
        );

        Ok(())
    }

    #[test]
    async fn test_root_catalog() {
        let mut table_codec = TableCodec::default();
        let table_arena = TableArenaCell::default();
        let table_catalog = build_table_codec(&table_arena);
        let meta = TableMeta::new(table_catalog.name.clone(), 7, false);
        let bytes = table_codec
            .with_root_table(
                table_catalog.name.as_ref(),
                Some(&meta),
                table_arena.borrow(),
                async |_, value| Ok::<_, DatabaseError>(value.to_vec()),
            )
            .await
            .unwrap();

        let table_meta =
            TableCodec::decode_root_table::<TestTransaction>(&bytes, table_arena.borrow_mut())
                .unwrap();

        assert_eq!(table_meta, meta);
    }

    #[test]
    async fn test_table_codec_column_and_index_statistics() -> Result<(), DatabaseError> {
        let mut table_codec = TableCodec::default();
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);
        let index_meta = IndexMeta {
            id: 0,
            column_ids: vec![1],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into()],
            name: "pk_c1".to_string(),
            ty: IndexType::PrimaryKey { is_multiple: false },
        };
        let mut builder = HistogramBuilder::new(
            &index_meta,
            DEFAULT_STATISTICS_RELATIVE_ERROR,
            DEFAULT_HLL_PRECISION,
        )?;

        for value in 0..4 {
            builder.append(DataValue::Int32(value))?;
        }
        let (histogram, sketch, top_n) = builder.build(2)?;
        let (root, buckets, _, top_n) =
            IndexStatistics::new(histogram, sketch.clone(), top_n).into_parts();

        let root_bytes =
            table_codec.with_index_statistics(0, 0, Some(&root), &plan_arena, |_, value| {
                Ok::<_, DatabaseError>(value.to_vec())
            })?;
        let decoded_root =
            TableCodec::decode_index_statistics::<TestTransaction>(&root_bytes, &mut plan_arena)?;
        assert_eq!(decoded_root.index_id(), root.index_id());
        let index_key = table_codec
            .with_index_statistics(0, 0, None, &plan_arena, |key, _| Ok(key.to_vec()))?;
        let mut builder = HistogramMetaBuilder::new(DEFAULT_HLL_PRECISION)?;
        for value in [
            DataValue::Int32(1),
            DataValue::Int32(1),
            DataValue::Int32(2),
            DataValue::Null,
        ] {
            builder.append(&value);
        }
        let column_meta = builder.build();
        let (column_key, bytes) = table_codec
            .with_column_statistics(0, 0, Some(&column_meta), &plan_arena, async |key, value| {
                Ok((key.to_vec(), value.to_vec()))
            })
            .await?;
        assert_ne!(column_key, index_key);
        table_codec
            .with_index_statistics_bound(0, 0, async |min, max, _| {
                assert!(index_key.as_slice() >= min && index_key.as_slice() <= max);
                assert!(column_key.as_slice() < min || column_key.as_slice() > max);
                Ok(())
            })
            .await?;
        table_codec
            .with_statistics_bound(0, async |min, max, _| {
                assert!(index_key.as_slice() >= min && index_key.as_slice() <= max);
                assert!(column_key.as_slice() >= min && column_key.as_slice() <= max);
                Ok(())
            })
            .await?;
        let decoded =
            TableCodec::decode_column_statistics::<TestTransaction>(&bytes, &mut plan_arena)?;
        assert_eq!(decoded, column_meta);
        assert_eq!(decoded.distinct_values_len(), 2);
        assert_eq!(decoded.null_count(), 1);
        assert_eq!(decoded.buckets_len(), 0);
        assert_eq!(
            decoded_root.histogram_meta().values_len(),
            root.histogram_meta().values_len()
        );
        assert_eq!(
            decoded_root.histogram_meta().buckets_len(),
            root.histogram_meta().buckets_len()
        );

        let (sketch_meta, mut sketch_pages) = sketch.into_storage_parts(1);
        let sketch_meta_bytes = table_codec.with_index_statistics_sketch_meta(
            0,
            0,
            Some(&sketch_meta),
            &plan_arena,
            |_, value| Ok::<_, DatabaseError>(value.to_vec()),
        )?;
        let decoded_sketch_meta = TableCodec::decode_index_statistics_sketch_meta::<TestTransaction>(
            &sketch_meta_bytes,
            &mut plan_arena,
        )?;
        assert_eq!(decoded_sketch_meta.width(), sketch_meta.width());
        assert_eq!(decoded_sketch_meta.k_num(), sketch_meta.k_num());

        let first_sketch_page = sketch_pages.next().unwrap();
        let sketch_page_bytes = table_codec.with_index_statistics_sketch_page(
            0,
            0,
            &first_sketch_page,
            true,
            &plan_arena,
            |_, value| Ok::<_, DatabaseError>(value.to_vec()),
        )?;
        let decoded_sketch_page = TableCodec::decode_index_statistics_sketch_page::<TestTransaction>(
            &sketch_page_bytes,
            &mut plan_arena,
        )?;
        assert_eq!(decoded_sketch_page.counters(), first_sketch_page.counters());

        let bucket0_key =
            table_codec.with_index_statistics_bucket(0, 0, 0, None, &plan_arena, |key, _| {
                Ok::<_, DatabaseError>(key.to_vec())
            })?;
        let bucket1_key =
            table_codec.with_index_statistics_bucket(0, 0, 1, None, &plan_arena, |key, _| {
                Ok::<_, DatabaseError>(key.to_vec())
            })?;
        assert!(bucket0_key < bucket1_key);

        let (bucket0_min, bucket0_max) = table_codec
            .with_index_statistics_bound(0, 0, async |min, max, _| {
                Ok::<_, DatabaseError>((min.to_vec(), max.to_vec()))
            })
            .await?;
        assert!(bucket0_key.as_slice() >= bucket0_min.as_slice());
        assert!(bucket1_key.as_slice() <= bucket0_max.as_slice());

        let bucket_bytes = table_codec.with_index_statistics_bucket(
            0,
            0,
            0,
            Some(&buckets[0]),
            &plan_arena,
            |_, value| Ok::<_, DatabaseError>(value.to_vec()),
        )?;
        let decoded_bucket = TableCodec::decode_index_statistics_bucket::<TestTransaction>(
            &bucket_bytes,
            &mut plan_arena,
        )?;
        assert_eq!(decoded_bucket, buckets[0]);
        assert_eq!(
            TableCodec::decode_index_statistics_bucket_ordinal(&bucket0_key)?,
            0
        );
        assert_eq!(
            TableCodec::decode_index_statistics_bucket_ordinal(&bucket1_key)?,
            1
        );

        let top_n_key =
            table_codec.with_index_statistics_top_n(0, 0, None, &plan_arena, |key, _| {
                Ok::<_, DatabaseError>(key.to_vec())
            })?;
        assert!(top_n_key.as_slice() >= bucket0_min.as_slice());
        assert!(top_n_key.as_slice() <= bucket0_max.as_slice());

        let top_n_bytes = table_codec.with_index_statistics_top_n(
            0,
            0,
            Some(&top_n),
            &plan_arena,
            |_, value| Ok::<_, DatabaseError>(value.to_vec()),
        )?;
        let decoded_top_n = TableCodec::decode_index_statistics_top_n::<TestTransaction>(
            &top_n_bytes,
            &mut plan_arena,
        )?;
        assert_eq!(decoded_top_n, top_n);

        Ok(())
    }

    #[test]
    fn test_table_codec_index_meta() -> Result<(), DatabaseError> {
        let mut table_codec = TableCodec::default();
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);
        let index_meta = IndexMeta {
            id: 0,
            column_ids: vec![1],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into()],
            name: "index_1".to_string(),
            ty: IndexType::PrimaryKey { is_multiple: false },
        };
        let bytes =
            table_codec.with_index_meta(0, 0, Some(&index_meta), &plan_arena, |_, value| {
                Ok::<_, DatabaseError>(value.to_vec())
            })?;

        assert_eq!(
            TableCodec::decode_index_meta::<TestTransaction>(&bytes, &mut plan_arena)?,
            index_meta
        );

        Ok(())
    }

    #[test]
    async fn test_table_codec_index() -> Result<(), DatabaseError> {
        let tuple_id = DataValue::Int32(0);
        let index = Index::new(0, &[][..], IndexType::Unique);
        let bytes = TableCodec::default()
            .with_index(0, &index, Some(&tuple_id), async |_, value| {
                Ok(value.to_vec())
            })
            .await?;

        assert_eq!(TableCodec::decode_index(&bytes)?, tuple_id);

        Ok(())
    }

    const COLUMN_RECORD_WITHOUT_IDENTITY: [u8; 35] = [
        2, 0, 0, 0, 99, 50, 1, 7, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 13, 1, 20, 0, 0,
        0, 0, 0, 0, 0, 0,
    ];

    fn fixture_column() -> ColumnCatalog {
        let mut col = ColumnCatalog::new(
            "c2".to_string(),
            false,
            ColumnDesc::new(
                LogicalType::Varchar(Some(20), CharLengthUnits::Characters),
                None,
                false,
                None,
            )
            .unwrap(),
        );
        col.summary_mut().relation = ColumnRelation::Table {
            table_id: 7,
            column_id: 3,
        };
        col
    }

    #[test]
    fn column_records_stay_compatible() -> Result<(), DatabaseError> {
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);
        let encode = |col: &ColumnCatalog, plan_arena: &PlanArena<'_>| {
            TableCodec::default()
                .with_column(7, col, true, plan_arena, |_, value| {
                    Ok::<_, DatabaseError>(value.to_vec())
                })
                .unwrap()
        };
        let decode = |bytes: &[u8], plan_arena: &mut PlanArena<'_>| {
            TableCodec::decode_column::<TestTransaction, _>(
                &mut Cursor::new(bytes),
                plan_arena,
                &mut Default::default(),
            )
        };

        let old = decode(&COLUMN_RECORD_WITHOUT_IDENTITY, &mut plan_arena)?;
        assert_eq!(old, fixture_column());
        assert!(!old.is_identity());

        assert_eq!(
            encode(&fixture_column(), &plan_arena),
            COLUMN_RECORD_WITHOUT_IDENTITY
        );

        let mut identity = fixture_column();
        identity.desc_mut().identity = true;
        let bytes = encode(&identity, &plan_arena);
        let changed = bytes
            .iter()
            .zip(COLUMN_RECORD_WITHOUT_IDENTITY)
            .enumerate()
            .filter(|(_, (new, old))| **new != *old)
            .map(|(i, _)| i)
            .collect::<Vec<_>>();
        let [flags] = changed.as_slice() else {
            panic!("expected one changed byte, got {changed:?}");
        };
        assert_eq!(bytes.len(), COLUMN_RECORD_WITHOUT_IDENTITY.len());
        assert_eq!(bytes[*flags], 0b10);
        let decoded = decode(&bytes, &mut plan_arena)?;
        assert!(decoded.is_identity());
        assert_eq!(decoded, identity);

        let mut later = bytes.clone();
        later[*flags] |= 0b100;
        assert!(decode(&later, &mut plan_arena).is_err());
        Ok(())
    }

    #[test]
    fn test_table_codec_column() -> Result<(), DatabaseError> {
        let mut col: ColumnCatalog = ColumnCatalog::new(
            "c2".to_string(),
            false,
            ColumnDesc::new(LogicalType::Boolean, None, false, None).unwrap(),
        );
        col.summary_mut().relation = ColumnRelation::Table {
            table_id: 0,
            column_id: 1,
        };
        let expected_col = col.clone();

        let mut table_codec = TableCodec::default();
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);
        let bytes = table_codec
            .with_column(0, &col, true, &plan_arena, |_, value| {
                Ok::<_, DatabaseError>(value.to_vec())
            })
            .unwrap();
        let mut cursor = Cursor::new(bytes);
        let decode_col = TableCodec::decode_column::<TestTransaction, _>(
            &mut cursor,
            &mut plan_arena,
            &mut Default::default(),
        )?;

        assert_eq!(decode_col, expected_col);

        Ok(())
    }

    #[test]
    async fn test_table_codec_view() -> Result<(), DatabaseError> {
        fn normalize_explain(explain: String) -> String {
            let mut normalized = String::with_capacity(explain.len());
            let bytes = explain.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i..].starts_with(b"pos: ") {
                    normalized.push_str("pos: _");
                    i += b"pos: ".len();
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                } else if bytes[i] == b'#' {
                    normalized.push_str("#_");
                    i += 1;
                    if bytes[i..].starts_with(b"expr") {
                        i += b"expr".len();
                    }
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                } else {
                    normalized.push(bytes[i] as char);
                    i += 1;
                }
            }
            normalized
        }

        let mut table_codec = TableCodec::default();
        let table_state = build_t1_table().await?;
        let scala_functions = Default::default();
        let table_functions = Default::default();
        let aggregate_functions = Default::default();
        let build_view = |name: &str, sql: &str| -> Result<(View, PlanArena<'_>), DatabaseError> {
            let mut plan_arena = PlanArena::new(&table_state.table_arena);
            let mut plan = table_state.plan_with_arena(sql, &mut plan_arena)?;
            let schema = plan.output_schema(&mut plan_arena).clone();
            Ok((
                View {
                    name: name.to_string(),
                    plan: Box::new(plan),
                    schema,
                },
                plan_arena,
            ))
        };
        // Subquery
        {
            println!("==== Subquery");
            let (view, mut plan_arena) = build_view(
                "view_subquery",
                "select * from t1 where c1 in (select c1 from t1 where c1 > 1)",
            )?;
            println!("{:#?}", view.plan);
            let mut decode_arena = PlanArena::new(&table_state.table_arena);
            let decoded = table_codec.with_view_value(0, &view, &plan_arena, |_, value| {
                TableCodec::decode_view::<TestTransaction>(
                    value,
                    &scala_functions,
                    &table_functions,
                    &aggregate_functions,
                    &mut decode_arena,
                )
            })?;

            assert_eq!(
                normalize_explain(view.plan.explain(
                    &mut plan_arena,
                    &crate::types::visitor::DefaultTypeVisitor,
                    0
                )),
                normalize_explain(decoded.plan.explain(
                    &mut decode_arena,
                    &crate::types::visitor::DefaultTypeVisitor,
                    0
                ))
            );
            assert_eq!(view.schema.len(), decoded.schema.len());
        }
        // No Join
        {
            println!("==== No Join");
            let (view, mut plan_arena) =
                build_view("view_filter", "select * from t1 where c1 > 1")?;
            let mut decode_arena = PlanArena::new(&table_state.table_arena);
            let decoded = table_codec.with_view_value(0, &view, &plan_arena, |_, value| {
                TableCodec::decode_view::<TestTransaction>(
                    value,
                    &scala_functions,
                    &table_functions,
                    &aggregate_functions,
                    &mut decode_arena,
                )
            })?;

            assert_eq!(
                normalize_explain(view.plan.explain(
                    &mut plan_arena,
                    &crate::types::visitor::DefaultTypeVisitor,
                    0
                )),
                normalize_explain(decoded.plan.explain(
                    &mut decode_arena,
                    &crate::types::visitor::DefaultTypeVisitor,
                    0
                ))
            );
            assert_eq!(view.schema.len(), decoded.schema.len());
        }
        // Join
        {
            println!("==== Join");
            let (view, mut plan_arena) =
                build_view("view_join", "select * from t1 left join t2 on c1 = c3")?;
            let mut decode_arena = PlanArena::new(&table_state.table_arena);
            let decoded = table_codec.with_view_value(0, &view, &plan_arena, |_, value| {
                TableCodec::decode_view::<TestTransaction>(
                    value,
                    &scala_functions,
                    &table_functions,
                    &aggregate_functions,
                    &mut decode_arena,
                )
            })?;

            assert_eq!(
                normalize_explain(view.plan.explain(
                    &mut plan_arena,
                    &crate::types::visitor::DefaultTypeVisitor,
                    0
                )),
                normalize_explain(decoded.plan.explain(
                    &mut decode_arena,
                    &crate::types::visitor::DefaultTypeVisitor,
                    0
                ))
            );
            assert_eq!(view.schema.len(), decoded.schema.len());
        }

        Ok(())
    }

    #[test]
    #[allow(clippy::mutable_key_type)]
    async fn test_table_codec_column_bound() {
        let mut table_codec = TableCodec::default();
        let mut set = BTreeSet::new();
        let op = |col_id: usize, table_id: TableId| {
            let mut table_codec = TableCodec::default();
            let mut col = ColumnCatalog::new(
                "".to_string(),
                false,
                ColumnDesc::new(LogicalType::SqlNull, None, false, None).unwrap(),
            );

            col.summary_mut().relation = ColumnRelation::Table {
                table_id,
                column_id: col_id as ColumnId,
            };

            let table_arena = TableArenaCell::default();
            let plan_arena = PlanArena::new(&table_arena);
            table_codec
                .with_column(table_id, &col, false, &plan_arena, |key, _| {
                    Ok::<_, DatabaseError>(key.to_vec())
                })
                .unwrap()
        };

        set.insert(op(0, 0));
        set.insert(op(1, 0));
        set.insert(op(2, 0));

        set.insert(op(0, 1));
        set.insert(op(1, 1));
        set.insert(op(2, 1));

        set.insert(op(0, 2));
        set.insert(op(0, 2));
        set.insert(op(0, 2));

        let (min, max) = table_codec
            .with_columns_bound(1, async |min, max, _| {
                Ok::<_, DatabaseError>((min.to_vec(), max.to_vec()))
            })
            .await
            .unwrap();

        let vec = set
            .range::<[u8], _>((
                Bound::Included(min.as_slice()),
                Bound::Included(max.as_slice()),
            ))
            .collect_vec();

        assert_eq!(vec.len(), 3);

        assert_eq!(vec[0], &op(0, 1));
        assert_eq!(vec[1], &op(1, 1));
        assert_eq!(vec[2], &op(2, 1));
    }

    #[test]
    #[allow(clippy::mutable_key_type)]
    async fn test_table_codec_index_meta_bound() {
        let mut table_codec = TableCodec::default();
        let mut set = BTreeSet::new();
        let op = |index_id: usize, table_id: TableId| {
            let mut table_codec = TableCodec::default();
            let index_meta = IndexMeta {
                id: index_id as u32,
                column_ids: vec![],
                table_id,
                pk_ty: LogicalType::Integer,
                value_ty: vec![LogicalType::Integer.into()],
                name: format!("{index_id}_index"),
                ty: IndexType::PrimaryKey { is_multiple: false },
            };

            let table_arena = TableArenaCell::default();
            let plan_arena = PlanArena::new(&table_arena);
            table_codec
                .with_index_meta(table_id, index_meta.id, None, &plan_arena, |key, _| {
                    Ok::<_, DatabaseError>(key.to_vec())
                })
                .unwrap()
        };

        set.insert(op(0, 0));
        set.insert(op(1, 0));
        set.insert(op(2, 0));

        set.insert(op(0, 1));
        set.insert(op(1, 1));
        set.insert(op(2, 1));

        set.insert(op(0, 2));
        set.insert(op(1, 2));
        set.insert(op(2, 2));

        let (min, max) = table_codec
            .with_index_meta_bound(1, async |min, max, _| {
                Ok::<_, DatabaseError>((min.to_vec(), max.to_vec()))
            })
            .await
            .unwrap();

        let vec = set
            .range::<[u8], _>((
                Bound::Included(min.as_slice()),
                Bound::Included(max.as_slice()),
            ))
            .collect_vec();

        assert_eq!(vec.len(), 3);

        assert_eq!(vec[0], &op(0, 1));
        assert_eq!(vec[1], &op(1, 1));
        assert_eq!(vec[2], &op(2, 1));
    }

    #[test]
    #[allow(clippy::mutable_key_type)]
    async fn test_table_codec_index_bound() {
        let mut table_codec = TableCodec::default();
        let mut set = BTreeSet::new();
        let column = ColumnCatalog::new(
            "".to_string(),
            false,
            ColumnDesc::new(LogicalType::Boolean, None, false, None).unwrap(),
        );
        let table_arena = TableArenaCell::default();
        let table_catalog =
            TableCatalog::new(0, "T0".to_string(), vec![column], table_arena.borrow_mut()).unwrap();

        let op = async |value: DataValue, index_id: usize, table_id: TableId| {
            let mut table_codec = TableCodec::default();
            let value = Arc::new(value);
            let index = Index::new(
                index_id as u32,
                std::slice::from_ref(value.as_ref()),
                IndexType::PrimaryKey { is_multiple: false },
            );

            table_codec
                .with_index(table_id, &index, None, async |key, _| {
                    Ok::<_, DatabaseError>(key.to_vec())
                })
                .await
                .unwrap()
        };

        set.insert(op(DataValue::Int32(0), 0, table_catalog.id()).await);
        set.insert(op(DataValue::Int32(1), 0, table_catalog.id()).await);
        set.insert(op(DataValue::Int32(2), 0, table_catalog.id()).await);

        set.insert(op(DataValue::Int32(0), 1, table_catalog.id()).await);
        set.insert(op(DataValue::Int32(1), 1, table_catalog.id()).await);
        set.insert(op(DataValue::Int32(2), 1, table_catalog.id()).await);

        set.insert(op(DataValue::Int32(0), 2, table_catalog.id()).await);
        set.insert(op(DataValue::Int32(1), 2, table_catalog.id()).await);
        set.insert(op(DataValue::Int32(2), 2, table_catalog.id()).await);

        let (min, max) = table_codec
            .with_index_bound(table_catalog.id(), 1, async |min, max, _| {
                Ok::<_, DatabaseError>((min.to_vec(), max.to_vec()))
            })
            .await
            .unwrap();

        let vec = set
            .range::<Bytes, (Bound<&Bytes>, Bound<&Bytes>)>((
                Bound::Included(&min),
                Bound::Included(&max),
            ))
            .collect_vec();

        assert_eq!(vec.len(), 3);

        assert_eq!(
            vec[0],
            &op(DataValue::Int32(0), 1, table_catalog.id()).await
        );
        assert_eq!(
            vec[1],
            &op(DataValue::Int32(1), 1, table_catalog.id()).await
        );
        assert_eq!(
            vec[2],
            &op(DataValue::Int32(2), 1, table_catalog.id()).await
        );
    }

    #[test]
    #[allow(clippy::mutable_key_type)]
    async fn test_table_codec_index_all_bound() {
        let mut table_codec = TableCodec::default();
        let mut set = BTreeSet::new();
        let op = async |value: DataValue, index_id: usize, table_id: TableId| {
            let mut table_codec = TableCodec::default();
            let value = Arc::new(value);
            let index = Index::new(
                index_id as u32,
                std::slice::from_ref(value.as_ref()),
                IndexType::PrimaryKey { is_multiple: false },
            );

            table_codec
                .with_index(table_id, &index, None, async |key, _| {
                    Ok::<_, DatabaseError>(key.to_vec())
                })
                .await
                .unwrap()
        };

        set.insert(op(DataValue::Int32(0), 0, 0).await);
        set.insert(op(DataValue::Int32(1), 0, 0).await);
        set.insert(op(DataValue::Int32(2), 0, 0).await);

        set.insert(op(DataValue::Int32(0), 0, 1).await);
        set.insert(op(DataValue::Int32(1), 0, 1).await);
        set.insert(op(DataValue::Int32(2), 0, 1).await);

        set.insert(op(DataValue::Int32(0), 0, 2).await);
        set.insert(op(DataValue::Int32(1), 0, 2).await);
        set.insert(op(DataValue::Int32(2), 0, 2).await);

        let (min, max) = table_codec
            .with_all_index_bound(1, async |min, max, _| {
                Ok::<_, DatabaseError>((min.to_vec(), max.to_vec()))
            })
            .await
            .unwrap();

        let vec = set
            .range::<Bytes, (Bound<&Bytes>, Bound<&Bytes>)>((
                Bound::Included(&min),
                Bound::Included(&max),
            ))
            .collect_vec();

        assert_eq!(vec.len(), 3);

        assert_eq!(vec[0], &op(DataValue::Int32(0), 0, 1).await);
        assert_eq!(vec[1], &op(DataValue::Int32(1), 0, 1).await);
        assert_eq!(vec[2], &op(DataValue::Int32(2), 0, 1).await);
    }

    #[test]
    #[allow(clippy::mutable_key_type)]
    async fn test_table_codec_tuple_bound() {
        let mut table_codec = TableCodec::default();
        let mut set = BTreeSet::new();
        let op = async |tuple_id: DataValue, table_id: TableId| {
            let mut table_codec = TableCodec::default();
            table_codec
                .with_tuple(table_id, &Arc::new(tuple_id), None, async |key, _| {
                    Ok::<_, DatabaseError>(key.to_vec())
                })
                .await
                .unwrap()
        };

        set.insert(op(DataValue::Int32(0), 0).await);
        set.insert(op(DataValue::Int32(1), 0).await);
        set.insert(op(DataValue::Int32(2), 0).await);

        set.insert(op(DataValue::Int32(0), 1).await);
        set.insert(op(DataValue::Int32(1), 1).await);
        set.insert(op(DataValue::Int32(2), 1).await);

        set.insert(op(DataValue::Int32(0), 2).await);
        set.insert(op(DataValue::Int32(1), 2).await);
        set.insert(op(DataValue::Int32(2), 2).await);

        let (min, max) = table_codec
            .with_tuple_bound(1, async |min, max, _| {
                Ok::<_, DatabaseError>((min.to_vec(), max.to_vec()))
            })
            .await
            .unwrap();

        let vec = set
            .range::<Bytes, (Bound<&Bytes>, Bound<&Bytes>)>((
                Bound::Included(&min),
                Bound::Included(&max),
            ))
            .collect_vec();

        assert_eq!(vec.len(), 3);

        assert_eq!(vec[0], &op(DataValue::Int32(0), 1).await);
        assert_eq!(vec[1], &op(DataValue::Int32(1), 1).await);
        assert_eq!(vec[2], &op(DataValue::Int32(2), 1).await);
    }

    #[test]
    #[allow(clippy::mutable_key_type)]
    async fn test_root_codec_name_bound() {
        let mut table_codec = TableCodec::default();
        let mut set: BTreeSet<Bytes> = BTreeSet::new();
        let op = async |table_name: &str| {
            let mut table_codec = TableCodec::default();
            let table_arena = TableArenaCell::default();
            let plan_arena = PlanArena::new(&table_arena);
            table_codec
                .with_root_table(table_name, None, &plan_arena, async |key, _| {
                    Ok::<_, DatabaseError>(key.to_vec())
                })
                .await
                .unwrap()
        };

        let value_0 = Bytes::from(b"A".as_slice());
        let value_1 = Bytes::from(b"Z".as_slice());

        set.insert(value_0);
        set.insert(value_1);
        set.insert(op("T0").await);
        set.insert(op("T1").await);
        set.insert(op("T2").await);

        let (min, max) = table_codec
            .with_root_table_bound(async |min, max, _| {
                Ok::<_, DatabaseError>((min.to_vec(), max.to_vec()))
            })
            .await
            .unwrap();

        let vec = set
            .range::<Bytes, (Bound<&Bytes>, Bound<&Bytes>)>((
                Bound::Included(&min),
                Bound::Included(&max),
            ))
            .collect_vec();

        assert_eq!(vec[0], &op("T0").await);
        assert_eq!(vec[1], &op("T1").await);
        assert_eq!(vec[2], &op("T2").await);
    }

    #[test]
    #[allow(clippy::mutable_key_type)]
    async fn test_view_codec_name_bound() {
        let mut table_codec = TableCodec::default();
        let mut set = BTreeSet::new();
        let op = async |view_id: TableId| {
            let mut table_codec = TableCodec::default();
            table_codec
                .with_view(view_id, async |key, _| Ok::<_, DatabaseError>(key.to_vec()))
                .await
                .unwrap()
        };

        let value_0 = Bytes::from(b"A".as_slice());
        let value_1 = Bytes::from(b"Z".as_slice());

        set.insert(value_0);
        set.insert(value_1);

        set.insert(op(0).await);
        set.insert(op(1).await);
        set.insert(op(2).await);

        let (min, max) = table_codec
            .with_view_bound(async |min, max, _| {
                Ok::<_, DatabaseError>((min.to_vec(), max.to_vec()))
            })
            .await
            .unwrap();

        let vec = set
            .range::<Bytes, (Bound<&Bytes>, Bound<&Bytes>)>((
                Bound::Included(&min),
                Bound::Included(&max),
            ))
            .collect_vec();

        assert_eq!(vec[0], &op(0).await);
        assert_eq!(vec[1], &op(1).await);
        assert_eq!(vec[2], &op(2).await);
    }
}
// GRCOV_EXCL_STOP
