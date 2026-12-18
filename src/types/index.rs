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
use crate::expression::range_detacher::{Range, RangeValue};
use crate::expression::ScalarExpression;
use crate::planner::operator::SortOption;
use crate::planner::Explain;
use crate::planner::ExprRef;
use crate::planner::MetaArena;
use crate::types::tuple::TupleLike;
use crate::types::value::DataValue;
use crate::types::visitor::TypeDisplayVisitor;
use crate::types::{ColumnId, LogicalType};
use kite_sql_serde_macros::ReferenceSerialization;
use std::borrow::Cow;
use std::collections::Bound;
use std::fmt;
use std::fmt::Formatter;

pub type IndexId = u32;

pub const INDEX_ID_LEN: usize = 4;

#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub struct IndexMetaRef {
    pos: usize,
}

impl IndexMetaRef {
    pub(crate) fn new(pos: usize) -> Self {
        Self { pos }
    }

    pub(crate) fn pos(self) -> usize {
        self.pos
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, ReferenceSerialization)]
pub enum IndexType {
    PrimaryKey { is_multiple: bool },
    Unique,
    Normal,
    Composite,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, ReferenceSerialization)]
pub enum RuntimeIndexProbe {
    Eq(DataValue),
    Scope {
        min: Bound<DataValue>,
        max: Bound<DataValue>,
    },
}

impl From<RuntimeIndexProbe> for Range {
    fn from(probe: RuntimeIndexProbe) -> Self {
        match probe {
            RuntimeIndexProbe::Eq(value) => Range::Eq(value.into()),
            RuntimeIndexProbe::Scope { min, max } => Range::Scope {
                min: min.map(RangeValue::Value),
                max: max.map(RangeValue::Value),
            },
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, ReferenceSerialization)]
pub enum IndexLookup {
    Static(Range),
    Probe,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, ReferenceSerialization)]
pub struct IndexInfo {
    pub(crate) meta: IndexMetaRef,
    pub(crate) sort_option: SortOption,
    pub(crate) lookup: Option<IndexLookup>,
    pub(crate) residual_predicate: Option<ExprRef>,
    // The index holds every scanned column, so no row is looked up.
    pub(crate) covered: bool,
    pub(crate) cover_mapping: Option<Vec<usize>>,
    pub(crate) sort_elimination_hint: Option<IndexOrderHint>,
    pub(crate) stream_aggregate_hint: Option<IndexOrderHint>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, ReferenceSerialization)]
pub struct IndexOrderHint {
    cover_num: usize,
}

impl IndexOrderHint {
    pub(crate) fn new(cover_num: usize) -> Self {
        Self { cover_num }
    }

    pub(crate) fn cover_num(self) -> usize {
        self.cover_num
    }

    pub(crate) fn merge_cover_num(&mut self, cover_num: usize) {
        self.cover_num = self.cover_num.max(cover_num);
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, ReferenceSerialization)]
pub struct IndexMeta {
    pub id: IndexId,
    pub column_ids: Vec<ColumnId>,
    pub table_id: TableId,
    pub pk_ty: LogicalType,
    /// One entry per indexed column, in key order.
    pub value_ty: Vec<IndexValType>,
    pub name: String,
    pub ty: IndexType,
}

/// An index key part: the column's own type and an optional prefix length.
/// A string prefix counts characters, a binary prefix counts bytes.
#[derive(Debug, Clone, Eq, PartialEq, Hash, ReferenceSerialization)]
pub struct IndexValType {
    pub ty: LogicalType,
    pub prefix_len: Option<u32>,
}

impl IndexValType {
    pub(crate) fn new(ty: LogicalType, prefix_len: Option<u32>) -> Result<Self, DatabaseError> {
        if prefix_len.is_some()
            && !matches!(
                ty,
                LogicalType::Char(..) | LogicalType::Varchar(..) | LogicalType::Varbinary(_)
            )
        {
            return Err(DatabaseError::UnsupportedStmt(format!(
                "index prefix length requires a string or binary column, got {ty}"
            )));
        }
        Ok(Self { ty, prefix_len })
    }
}

impl From<LogicalType> for IndexValType {
    fn from(ty: LogicalType) -> Self {
        Self {
            ty,
            prefix_len: None,
        }
    }
}

impl IndexMeta {
    pub(crate) fn has_prefix(&self) -> bool {
        self.value_ty.iter().any(|ty| ty.prefix_len.is_some())
    }

    /// Whether the leading key parts are `column_ids` in some order, none of them a prefix, so a
    /// range scan finds every key for values of `column_ids`.
    pub(crate) fn leads_with(&self, column_ids: &[ColumnId]) -> bool {
        let len = column_ids.len();
        let (Some(leading), Some(types)) = (self.column_ids.get(..len), self.value_ty.get(..len))
        else {
            return false;
        };
        leading.iter().all(|id| column_ids.contains(id))
            && types.iter().all(|ty| ty.prefix_len.is_none())
    }

    pub(crate) fn truncate_key(
        &self,
        value: Cow<'_, DataValue>,
    ) -> Result<DataValue, DatabaseError> {
        let mut value = value.into_owned();
        for (part, ty) in value.as_mut_slice().iter_mut().zip(&self.value_ty) {
            if let Some(truncated) = part.truncate_index_key(ty.prefix_len)? {
                *part = truncated;
            }
        }
        Ok(value)
    }

    pub(crate) fn column_exprs<'a>(
        &'a self,
        table: &'a TableCatalog,
    ) -> impl Iterator<Item = Result<ScalarExpression, DatabaseError>> + 'a {
        self.column_ids.iter().copied().map(move |column_id| {
            let (position, column_ref) = table
                .get_column_by_id(&column_id)
                .ok_or_else(|| DatabaseError::column_not_found(column_id.to_string()))?;
            Ok(ScalarExpression::column_expr(column_ref, position))
        })
    }
}

#[derive(Debug)]
pub struct Index<'a, V: TupleLike + ?Sized = [DataValue]> {
    pub id: IndexId,
    pub values: &'a V,
    pub ty: IndexType,
    pub(crate) key_types: &'a [IndexValType],
}

impl<V: TupleLike + ?Sized> Clone for Index<'_, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<V: TupleLike + ?Sized> Copy for Index<'_, V> {}

impl<'a, V: TupleLike + ?Sized> Index<'a, V> {
    pub fn new(id: IndexId, values: &'a V, ty: IndexType) -> Self {
        Index {
            id,
            values,
            ty,
            key_types: &[],
        }
    }

    pub(crate) fn from_meta(meta: &'a IndexMeta, values: &'a V) -> Self {
        Self {
            id: meta.id,
            values,
            ty: meta.ty,
            key_types: &meta.value_ty,
        }
    }

    pub(crate) fn is_unique_with_null(&self) -> bool {
        matches!(self.ty, IndexType::Unique)
            && (0..self.values.len()).any(|i| self.values.value_at(i).has_null())
    }
}

impl IndexInfo {
    pub(crate) fn is_reverse(&self) -> bool {
        matches!(
            &self.sort_option,
            SortOption::OrderBy { fields, .. } if fields.first().is_some_and(|field| !field.asc)
        )
    }

    pub(crate) fn reverse_order(&mut self) {
        if let SortOption::OrderBy { fields, .. } = &mut self.sort_option {
            for field in fields {
                field.asc = !field.asc;
                field.nulls_first = !field.nulls_first;
            }
        }
    }
}

impl Explain for IndexInfo {
    fn fmt<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        type_visitor: &dyn TypeDisplayVisitor,
        f: &mut Formatter<'_>,
    ) -> fmt::Result {
        write!(f, "{} => ", self.meta.explain(arena, type_visitor))?;
        match &self.lookup {
            Some(IndexLookup::Static(range)) => write!(f, "{range}")?,
            Some(IndexLookup::Probe) => f.write_str("Probe ?")?,
            None => f.write_str("EMPTY")?,
        }
        if self.is_reverse() {
            f.write_str(" Reverse")?;
        }
        if self.covered {
            f.write_str(" Covered")?;
        }
        Ok(())
    }
}

impl fmt::Display for IndexMeta {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

impl fmt::Display for IndexMetaRef {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        write!(f, "#{}", self.pos)
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::catalog::{ColumnCatalog, ColumnDesc, TableCatalog};
    use crate::planner::{PlanArena, TableArena, TableArenaCell};
    use crate::serdes::ReferenceSerialization;
    use crate::storage::TestTransaction;
    use std::fmt::Debug;
    use std::io::{Cursor, Seek, SeekFrom};

    fn index_info(lookup: Option<IndexLookup>) -> IndexInfo {
        IndexInfo {
            meta: IndexMetaRef::new(7),
            sort_option: SortOption::None,
            lookup,
            residual_predicate: None,
            covered: false,
            cover_mapping: None,
            sort_elimination_hint: None,
            stream_aggregate_hint: None,
        }
    }

    fn index_meta() -> IndexMeta {
        IndexMeta {
            id: 1,
            column_ids: vec![10],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into()],
            name: "idx_t".to_string(),
            ty: IndexType::Normal,
        }
    }

    fn roundtrip_with_arena<T>(
        value: T,
        encode_arena: &TableArena,
        decode_arena: &mut TableArena,
    ) -> Result<T, DatabaseError>
    where
        T: ReferenceSerialization + Debug + PartialEq,
    {
        let mut cursor = Cursor::new(Vec::new());

        value.encode(&mut cursor, false, encode_arena)?;
        cursor.seek(SeekFrom::Start(0))?;

        T::decode::<TestTransaction, _, _>(&mut cursor, None, decode_arena)
    }

    #[test]
    fn test_index_helpers_and_explain() {
        let meta_ref = IndexMetaRef::new(3);
        assert_eq!(meta_ref.pos(), 3);
        assert_eq!(meta_ref.to_string(), "#3");

        let mut hint = IndexOrderHint::new(2);
        assert_eq!(hint.cover_num(), 2);
        hint.merge_cover_num(5);
        assert_eq!(hint.cover_num(), 5);
        hint.merge_cover_num(3);
        assert_eq!(hint.cover_num(), 5);

        let meta = index_meta();
        assert_eq!(meta.to_string(), "idx_t");

        let table_arena = TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let index_ref = arena.alloc_index(index_meta());

        let mut empty = index_info(None);
        empty.meta = index_ref;
        assert_eq!(
            empty
                .explain(&arena, &crate::types::visitor::DefaultTypeVisitor)
                .to_string(),
            "idx_t => EMPTY"
        );

        let mut probe = index_info(Some(IndexLookup::Probe));
        probe.meta = index_ref;
        assert_eq!(
            probe
                .explain(&arena, &crate::types::visitor::DefaultTypeVisitor)
                .to_string(),
            "idx_t => Probe ?"
        );

        let mut info = index_info(Some(IndexLookup::Static(Range::Eq(
            DataValue::Int32(1).into(),
        ))));
        info.meta = index_ref;
        info.covered = true;
        assert_eq!(
            info.explain(&arena, &crate::types::visitor::DefaultTypeVisitor)
                .to_string(),
            "idx_t => 1 Covered"
        );

        let value = DataValue::Int32(1);
        let index = Index::new(9, std::slice::from_ref(&value), IndexType::Unique);
        assert_eq!(index.id, 9);
        assert_eq!(index.values, std::slice::from_ref(&value));
        assert_eq!(index.ty, IndexType::Unique);
    }

    #[test]
    fn test_index_types_hash() {
        use std::collections::HashSet;

        let mut set = HashSet::new();
        set.insert(IndexType::PrimaryKey { is_multiple: false });
        set.insert(IndexType::PrimaryKey { is_multiple: true });
        set.insert(IndexType::Unique);
        set.insert(IndexType::Normal);
        set.insert(IndexType::Composite);
        assert!(set.contains(&IndexType::Unique));
        assert!(!set.insert(IndexType::Normal));

        let mut probes = HashSet::new();
        probes.insert(RuntimeIndexProbe::Eq(DataValue::Int32(1)));
        probes.insert(RuntimeIndexProbe::Scope {
            min: Bound::Included(DataValue::Int32(1)),
            max: Bound::Excluded(DataValue::Int32(2)),
        });
        assert!(probes.contains(&RuntimeIndexProbe::Eq(DataValue::Int32(1))));

        let mut lookups = HashSet::new();
        lookups.insert(IndexLookup::Static(Range::Eq(DataValue::Int32(1).into())));
        lookups.insert(IndexLookup::Probe);
        assert!(lookups.contains(&IndexLookup::Probe));

        let mut hints = HashSet::new();
        hints.insert(IndexOrderHint::new(1));
        assert!(hints.contains(&IndexOrderHint::new(1)));

        let mut metas = HashSet::new();
        metas.insert(index_meta());
        assert!(metas.contains(&index_meta()));

        let mut infos = HashSet::new();
        infos.insert(index_info(Some(IndexLookup::Probe)));
        assert!(infos.contains(&index_info(Some(IndexLookup::Probe))));
    }

    #[test]
    fn test_index_serialization_roundtrips() -> Result<(), DatabaseError> {
        let mut encode_arena = TableArena::default();
        let mut decode_arena = TableArena::default();

        for ty in [
            IndexType::PrimaryKey { is_multiple: false },
            IndexType::PrimaryKey { is_multiple: true },
            IndexType::Unique,
            IndexType::Normal,
            IndexType::Composite,
        ] {
            assert_eq!(
                roundtrip_with_arena(ty, &encode_arena, &mut decode_arena)?,
                ty
            );
        }

        for probe in [
            RuntimeIndexProbe::Eq(DataValue::Int32(1)),
            RuntimeIndexProbe::Scope {
                min: Bound::Included(DataValue::Int32(1)),
                max: Bound::Excluded(DataValue::Int32(2)),
            },
        ] {
            assert_eq!(
                roundtrip_with_arena(probe.clone(), &encode_arena, &mut decode_arena)?,
                probe
            );
        }

        for lookup in [
            IndexLookup::Static(Range::Eq(DataValue::Int32(1).into())),
            IndexLookup::Probe,
        ] {
            assert_eq!(
                roundtrip_with_arena(lookup.clone(), &encode_arena, &mut decode_arena)?,
                lookup
            );
        }

        assert_eq!(
            roundtrip_with_arena(IndexOrderHint::new(3), &encode_arena, &mut decode_arena)?,
            IndexOrderHint::new(3)
        );
        assert_eq!(
            roundtrip_with_arena(index_meta(), &encode_arena, &mut decode_arena)?,
            index_meta()
        );

        let meta = encode_arena.alloc_index(index_meta());
        let info = IndexInfo {
            meta,
            sort_option: SortOption::None,
            lookup: Some(IndexLookup::Probe),
            residual_predicate: None,
            covered: true,
            cover_mapping: Some(vec![0]),
            sort_elimination_hint: Some(IndexOrderHint::new(1)),
            stream_aggregate_hint: Some(IndexOrderHint::new(1)),
        };

        assert_eq!(
            roundtrip_with_arena(info.clone(), &encode_arena, &mut decode_arena)?,
            info
        );

        Ok(())
    }

    #[test]
    fn test_index_meta_column_exprs() -> Result<(), DatabaseError> {
        let table_arena = TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let id_col = ColumnCatalog::new(
            "id".to_string(),
            false,
            ColumnDesc::new(LogicalType::Integer, Some(0), false, None)?,
        );
        let name_col = ColumnCatalog::new(
            "name".to_string(),
            true,
            ColumnDesc::new(
                LogicalType::Varchar(None, crate::types::CharLengthUnits::Characters),
                None,
                false,
                None,
            )?,
        );
        let table = TableCatalog::new(0, "t".into(), vec![id_col, name_col], &mut arena)?;
        let id_column = arena.column(*table.columns().next().unwrap()).id().unwrap();
        let meta = IndexMeta {
            id: 1,
            column_ids: vec![id_column],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into()],
            name: "idx_id".to_string(),
            ty: IndexType::Normal,
        };

        assert_eq!(
            meta.column_exprs(&table)
                .collect::<Result<Vec<_>, _>>()?
                .len(),
            1
        );

        let missing = IndexMeta {
            column_ids: vec![u64::MAX],
            ..meta
        };
        assert!(matches!(
            missing.column_exprs(&table).next(),
            Some(Err(DatabaseError::ColumnNotFound { .. }))
        ));

        Ok(())
    }
}
// GRCOV_EXCL_STOP
