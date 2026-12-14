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

use crate::catalog::{ColumnCatalog, ColumnRef, ColumnRelation};
use crate::errors::DatabaseError;
use crate::expression::visitor_mut::ExprVisitorMut;
use crate::expression::{BindEvaluator, ScalarExpression};
use crate::iter_ext::Itertools;
use crate::planner::{ExprRef, MetaArena, PlanArena};
use crate::serdes::{ReferenceDecodeContext, ReferenceSerialization};
use crate::storage::StorageTransaction;
use crate::types::index::{IndexMeta, IndexMetaRef, IndexType, IndexValType};
use crate::types::serialize::TupleValueSerializableImpl;
use crate::types::tuple::{Input, Schema};
use crate::types::value::DataValue;
use crate::types::{ColumnId, LogicalType};
use kite_sql_serde_macros::ReferenceSerialization;
use std::collections::BTreeMap;
use std::io::Cursor;
use std::{slice, vec};

pub type TableName = String;
/// Allocated once per table or view, in creation order; it prefixes the table's keys.
pub type TableId = u64;

#[derive(Debug, Clone, PartialEq)]
pub struct TableCatalog {
    pub(crate) id: TableId,
    pub(crate) name: TableName,
    /// Mapping from column names to column ids
    column_idxs: BTreeMap<String, (ColumnId, usize)>,
    columns: BTreeMap<ColumnId, usize>,
    column_refs: Vec<ColumnRef>,
    pub(crate) indexes: Vec<IndexMetaRef>,

    primary_keys: Vec<(usize, ColumnRef)>,
    primary_key_indices: Vec<usize>,
    primary_key_type: LogicalType,
    checks: Vec<CheckConstraint>,
}

/// A `CHECK` constraint as the catalog stores it.
///
/// The expression is kept encoded: its column references carry column ids, which stay valid
/// when columns are renamed, added or dropped, while their positions do not. A statement that
/// writes the table decodes it and resolves the columns by id; see `Binder::bind_checks`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, ReferenceSerialization)]
pub struct CheckConstraint {
    pub(crate) name: String,
    /// The columns the expression reads.
    pub(crate) column_ids: Vec<ColumnId>,
    pub(crate) expr: Vec<u8>,
}

impl CheckConstraint {
    /// `expr` is bound against the columns of `table` in order, as `CREATE TABLE` lists them.
    pub(crate) fn new(
        name: String,
        expr: ExprRef,
        table: &TableCatalog,
        arena: &mut (dyn MetaArena + '_),
    ) -> Result<Self, DatabaseError> {
        struct ToTableColumns<'a> {
            table: &'a TableCatalog,
            column_ids: Vec<ColumnId>,
        }

        impl<A: MetaArena + ?Sized> ExprVisitorMut<A> for ToTableColumns<'_> {
            fn visit_column_ref(
                &mut self,
                column: &mut ColumnRef,
                position: &mut usize,
                arena: &mut A,
            ) -> Result<(), DatabaseError> {
                let table_column = self
                    .table
                    .column_ref(*position)
                    .ok_or_else(|| DatabaseError::column_not_found(position.to_string()))?;
                let column_id = arena
                    .column(table_column)
                    .id()
                    .ok_or_else(|| DatabaseError::column_not_found(position.to_string()))?;
                if !self.column_ids.contains(&column_id) {
                    self.column_ids.push(column_id);
                }
                *column = table_column;
                Ok(())
            }
        }

        let mut expr = expr.clone_expression(arena)?;
        let mut visitor = ToTableColumns {
            table,
            column_ids: Vec::new(),
        };
        visitor.visit(&mut expr, arena)?;
        let mut bytes = Vec::new();
        expr.encode(&mut bytes, true, arena)?;

        Ok(CheckConstraint {
            name,
            column_ids: visitor.column_ids,
            expr: bytes,
        })
    }

    /// Decodes the expression against the current positions of the columns of `table`.
    pub(crate) fn bind<T: StorageTransaction>(
        &self,
        table: &TableCatalog,
        context: &mut ReferenceDecodeContext<'_, T>,
        arena: &mut (dyn MetaArena + '_),
    ) -> Result<BoundCheck, DatabaseError> {
        struct ById<'a>(&'a TableCatalog);

        impl<A: MetaArena + ?Sized> ExprVisitorMut<A> for ById<'_> {
            fn visit_column_ref(
                &mut self,
                column: &mut ColumnRef,
                position: &mut usize,
                arena: &mut A,
            ) -> Result<(), DatabaseError> {
                let catalog = arena.column(*column);
                let (table_position, table_column) = catalog
                    .id()
                    .and_then(|column_id| self.0.get_column_by_id(&column_id))
                    .ok_or_else(|| DatabaseError::column_not_found(catalog.name().to_string()))?;
                *column = table_column;
                *position = table_position;
                Ok(())
            }
        }

        let mut expr =
            ExprRef::decode(&mut Cursor::new(self.expr.as_slice()), Some(context), arena)?;
        ById(table).visit(&mut expr, arena)?;
        BindEvaluator.visit(&mut expr, arena)?;
        Ok(BoundCheck {
            name: self.name.clone(),
            expr,
        })
    }
}

/// A `CHECK` constraint bound against the row a write produces.
#[derive(Debug, Clone, PartialEq, Eq, Hash, ReferenceSerialization)]
pub struct BoundCheck {
    pub(crate) name: String,
    pub(crate) expr: ExprRef,
}

impl BoundCheck {
    /// Rejects `row` when a check evaluates to FALSE; TRUE and NULL (unknown) pass.
    pub(crate) fn check_row<T: Input + ?Sized>(
        checks: &[BoundCheck],
        arena: &(dyn MetaArena + '_),
        row: &T,
    ) -> Result<(), DatabaseError> {
        for check in checks {
            let value = arena.expression(check.expr).eval(arena, Some(row))?;
            let passed = match value.as_ref() {
                DataValue::Null => true,
                DataValue::Boolean(passed) => *passed,
                value => !matches!(
                    value.clone().cast(&LogicalType::Boolean)?,
                    DataValue::Boolean(false)
                ),
            };
            if !passed {
                return Err(DatabaseError::CheckViolation(check.name.clone()));
            }
        }
        Ok(())
    }
}

/// What a write needs of its table, worked out once when the statement is bound.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default, ReferenceSerialization)]
pub struct DmlTable {
    pub(crate) table_id: TableId,
    pub(crate) columns: Schema,
    pub(crate) serializers: Vec<TupleValueSerializableImpl>,
    pub(crate) primary_key_indices: Vec<usize>,
    pub(crate) columns_len: usize,
    pub(crate) index_exprs: Vec<(IndexMetaRef, Vec<ExprRef>)>,
    pub(crate) checks: Vec<BoundCheck>,
}

//TODO: can add some like Table description and other information as attributes
#[derive(Debug, Clone, PartialEq, ReferenceSerialization)]
pub struct TableMeta {
    pub(crate) table_name: TableName,
    pub(crate) id: TableId,
    pub(crate) is_view: bool,
}

impl TableCatalog {
    pub(crate) fn id(&self) -> TableId {
        self.id
    }

    pub(crate) fn name(&self) -> &TableName {
        &self.name
    }

    pub(crate) fn get_unique_index(
        &self,
        col_id: &ColumnId,
        arena: &(impl MetaArena + ?Sized),
    ) -> Option<IndexMetaRef> {
        self.indexes.iter().copied().find(|meta| {
            let meta = arena.index(*meta);
            matches!(meta.ty, IndexType::Unique) && meta.column_ids.as_slice() == [*col_id]
        })
    }

    pub(crate) fn get_column_by_id(&self, id: &ColumnId) -> Option<(usize, ColumnRef)> {
        self.columns.get(id).map(|i| (*i, self.column_refs[*i]))
    }

    // GRCOV_EXCL_START
    #[cfg(all(test, not(target_arch = "wasm32")))]
    pub(crate) fn get_column_id_by_name(&self, name: &str) -> Option<&ColumnId> {
        self.column_idxs.get(name).map(|(id, _)| id)
    }
    // GRCOV_EXCL_STOP

    pub(crate) fn get_column_by_name(&self, name: &str) -> Option<ColumnRef> {
        self.column_idxs
            .get(name)
            .map(|(_, i)| self.column_refs[*i])
    }

    #[allow(dead_code)]
    pub(crate) fn contains_column(&self, name: &str) -> bool {
        self.column_idxs.contains_key(name)
    }

    pub(crate) fn columns(&self) -> slice::Iter<'_, ColumnRef> {
        self.column_refs.iter()
    }

    pub(crate) fn column_ref(&self, index: usize) -> Option<ColumnRef> {
        self.column_refs.get(index).copied()
    }

    pub(crate) fn indexes(&self) -> slice::Iter<'_, IndexMetaRef> {
        self.indexes.iter()
    }

    pub(crate) fn columns_len(&self) -> usize {
        self.columns.len()
    }

    pub(crate) fn primary_keys(&self) -> &[(usize, ColumnRef)] {
        &self.primary_keys
    }

    pub(crate) fn primary_keys_type(&self) -> &LogicalType {
        &self.primary_key_type
    }

    pub(crate) fn primary_key_indices(&self) -> &[usize] {
        &self.primary_key_indices
    }

    pub(crate) fn checks(&self) -> &[CheckConstraint] {
        &self.checks
    }

    pub(crate) fn add_check(&mut self, check: CheckConstraint) {
        self.checks.push(check);
    }

    /// The first check whose expression reads the column.
    pub(crate) fn check_reading(&self, column_id: ColumnId) -> Option<&CheckConstraint> {
        self.checks
            .iter()
            .find(|check| check.column_ids.contains(&column_id))
    }

    /// `keep_index` picks the secondary indexes the write maintains.
    pub(crate) fn dml_table(
        &self,
        arena: &mut (dyn MetaArena + '_),
        keep_index: impl Fn(&IndexMeta) -> bool,
    ) -> Result<DmlTable, DatabaseError> {
        let mut index_exprs = Vec::with_capacity(self.indexes.len());
        for &index_meta in self.indexes() {
            let index = arena.index(index_meta);
            if matches!(index.ty, IndexType::PrimaryKey { .. }) || !keep_index(index) {
                continue;
            }
            let len = index.column_ids.len();
            let mut exprs = Vec::with_capacity(len);
            for i in 0..len {
                let column_id = arena.index(index_meta).column_ids[i];
                let (position, column_ref) = self
                    .get_column_by_id(&column_id)
                    .ok_or_else(|| DatabaseError::column_not_found(column_id.to_string()))?;
                let expr = ScalarExpression::column_expr(column_ref, position);
                exprs.push(arena.alloc_expression(expr));
            }
            index_exprs.push((index_meta, exprs));
        }

        Ok(DmlTable {
            table_id: self.id,
            columns: self.column_refs.clone(),
            serializers: self
                .column_refs
                .iter()
                .map(|column| arena.column(*column).datatype().serializable())
                .collect(),
            primary_key_indices: self.primary_key_indices.clone(),
            columns_len: self.columns_len(),
            index_exprs,
            checks: Vec::new(),
        })
    }

    /// Add a column to the table catalog.
    pub(crate) fn add_column(
        &mut self,
        mut col: ColumnCatalog,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<ColumnId, DatabaseError> {
        if self.column_idxs.contains_key(col.name()) {
            return Err(DatabaseError::DuplicateColumn(col.name().to_string()));
        }
        let max_existing_id = self.columns.keys().max().copied();
        let col_id = max_existing_id
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(DatabaseError::OverFlow)?;

        col.summary_mut().relation = ColumnRelation::Table {
            table_id: self.id,
            column_id: col_id,
        };

        self.column_idxs
            .insert(col.name().to_string(), (col_id, self.column_refs.len()));
        self.columns.insert(col_id, self.column_refs.len());
        let column_ref = arena.alloc_column(col);
        self.column_refs.push(column_ref);

        Ok(col_id)
    }

    pub(crate) fn add_index_meta(
        &mut self,
        name: String,
        column_ids: Vec<ColumnId>,
        value_ty: Vec<IndexValType>,
        ty: IndexType,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<IndexMetaRef, DatabaseError> {
        for index in self.indexes.iter() {
            if arena.index(*index).name == name {
                return Err(DatabaseError::DuplicateIndex(name));
            }
        }

        let index_id = self
            .indexes
            .last()
            .map(|index| arena.index(*index).id + 1)
            .unwrap_or(0);
        let index = IndexMeta {
            id: index_id,
            column_ids,
            table_id: self.id,
            pk_ty: self.primary_key_type.clone(),
            value_ty,
            name,
            ty,
        };
        let index_ref = arena.alloc_index(index);
        self.indexes.push(index_ref);
        Ok(index_ref)
    }

    pub fn new(
        id: TableId,
        name: TableName,
        columns: Vec<ColumnCatalog>,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<TableCatalog, DatabaseError> {
        if columns.is_empty() {
            return Err(DatabaseError::ColumnsEmpty);
        }
        let mut table_catalog = TableCatalog {
            id,
            name,
            column_idxs: BTreeMap::new(),
            columns: BTreeMap::new(),
            column_refs: vec![],
            indexes: vec![],
            primary_keys: vec![],
            primary_key_indices: Default::default(),
            primary_key_type: LogicalType::SqlNull,
            checks: Vec::new(),
        };
        for col_catalog in columns.into_iter() {
            let _ = table_catalog.add_column(col_catalog, arena).unwrap();
        }
        let (primary_keys, primary_key_indices) =
            Self::build_primary_keys(&table_catalog.column_refs, arena);

        table_catalog.primary_key_type = Self::build_primary_key_type(&primary_keys, arena)?;
        table_catalog.primary_keys = primary_keys;
        table_catalog.primary_key_indices = primary_key_indices;

        Ok(table_catalog)
    }

    fn build_primary_key_type(
        primary_keys: &[(usize, ColumnRef)],
        arena: &(impl MetaArena + ?Sized),
    ) -> Result<LogicalType, DatabaseError> {
        LogicalType::from_key_types(
            primary_keys
                .iter()
                .map(|(_, column)| Ok(arena.column(*column).datatype().clone())),
        )
    }

    pub(crate) fn reload<I, I2>(
        id: TableId,
        name: TableName,
        column_catalogs: I,
        indexes: I2,
        checks: Vec<CheckConstraint>,
        arena: &mut (impl MetaArena + ?Sized),
    ) -> Result<TableCatalog, DatabaseError>
    where
        I: Iterator<Item = ColumnCatalog>,
        I2: Iterator<Item = IndexMeta>,
    {
        let (lower_bound, _) = column_catalogs.size_hint();
        let mut column_idxs = BTreeMap::new();
        let mut columns = BTreeMap::new();
        let mut column_refs = Vec::with_capacity(lower_bound);

        for (i, column_catalog) in column_catalogs.enumerate() {
            let column_id = column_catalog.id().ok_or(DatabaseError::invalid_column(
                "column does not belong to table".to_string(),
            ))?;

            column_idxs.insert(column_catalog.name().to_string(), (column_id, i));
            columns.insert(column_id, i);
            column_refs.push(arena.alloc_column(column_catalog));
        }
        let indexes = indexes.map(|index| arena.alloc_index(index)).collect();
        let (primary_keys, primary_key_indices) = Self::build_primary_keys(&column_refs, arena);
        let primary_key_type = Self::build_primary_key_type(&primary_keys, arena)?;

        Ok(TableCatalog {
            id,
            name,
            column_idxs,
            columns,
            column_refs,
            indexes,
            primary_keys,
            primary_key_indices,
            primary_key_type,
            checks,
        })
    }

    pub(crate) fn transplant_to_table_arena(
        &self,
        source_arena: &PlanArena,
    ) -> Result<TableCatalog, DatabaseError> {
        let column_catalogs = self
            .columns()
            .map(|column| source_arena.column(*column).clone())
            .collect_vec();
        let index_metas = self
            .indexes()
            .map(|index| source_arena.index(*index).clone())
            .collect_vec();

        source_arena.materialize_expressions_into_table_arena();
        Self::reload(
            self.id,
            self.name.clone(),
            column_catalogs.into_iter(),
            index_metas.into_iter(),
            self.checks.clone(),
            source_arena.table_arena_cell().borrow_mut(),
        )
    }

    fn build_primary_keys(
        columns: &[ColumnRef],
        arena: &(impl MetaArena + ?Sized),
    ) -> (Vec<(usize, ColumnRef)>, Vec<usize>) {
        let mut primary_keys = Vec::new();
        let mut primary_key_indices = Vec::new();

        for (i, column) in columns
            .iter()
            .enumerate()
            .filter_map(|(i, column)| {
                arena
                    .column(*column)
                    .desc()
                    .primary()
                    .map(|primary_index| (primary_index, i))
            })
            .sorted_by_key(|(primary_index, _)| *primary_index)
            .map(|(_, i)| (i, columns[i]))
        {
            primary_key_indices.push(i);
            primary_keys.push((i, column));
        }

        (primary_keys, primary_key_indices)
    }
}

impl TableMeta {
    pub(crate) fn new(table_name: TableName, id: TableId, is_view: bool) -> Self {
        TableMeta {
            table_name,
            id,
            is_view,
        }
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::catalog::ColumnDesc;
    use crate::planner::TableArenaCell;
    use crate::types::LogicalType;

    fn build_table_catalog(
        name: &str,
        columns: Vec<ColumnCatalog>,
    ) -> (TableArenaCell, TableCatalog) {
        let table_arena = TableArenaCell::default();
        let table_catalog =
            TableCatalog::new(0, name.to_string(), columns, table_arena.borrow_mut()).unwrap();
        (table_arena, table_catalog)
    }

    #[test]
    // | a (Int32) | b (Bool) |
    // |-----------|----------|
    // | 1         | true     |
    // | 2         | false    |
    fn test_table_catalog() {
        let col0 = ColumnCatalog::new(
            "a".into(),
            false,
            ColumnDesc::new(LogicalType::Integer, None, false, None).unwrap(),
        );
        let col1 = ColumnCatalog::new(
            "b".into(),
            false,
            ColumnDesc::new(LogicalType::Boolean, None, false, None).unwrap(),
        );
        let col_catalogs = vec![col0, col1];
        let (table_arena, table_catalog) = build_table_catalog("test", col_catalogs);

        assert!(table_catalog.contains_column("a"));
        assert!(table_catalog.contains_column("b"));
        assert!(!table_catalog.contains_column("c"));

        let col_a_id = table_catalog.get_column_id_by_name("a").unwrap();
        let col_b_id = table_catalog.get_column_id_by_name("b").unwrap();
        assert!(col_a_id < col_b_id);

        let column_catalog = table_arena
            .borrow()
            .column(table_catalog.get_column_by_id(col_a_id).unwrap().1);
        assert_eq!(column_catalog.name(), "a");
        assert_eq!(*column_catalog.datatype(), LogicalType::Integer,);

        let column_catalog = table_arena
            .borrow()
            .column(table_catalog.get_column_by_id(col_b_id).unwrap().1);
        assert_eq!(column_catalog.name(), "b");
        assert_eq!(*column_catalog.datatype(), LogicalType::Boolean,);
    }

    #[test]
    fn test_add_column_generates_id_after_existing_columns() {
        for _ in 0..256 {
            let (table_arena, mut table_catalog) = build_table_catalog(
                "test",
                vec![
                    ColumnCatalog::new(
                        "id".into(),
                        false,
                        ColumnDesc::new(LogicalType::Integer, None, false, None).unwrap(),
                    ),
                    ColumnCatalog::new(
                        "name".into(),
                        true,
                        ColumnDesc::new(
                            LogicalType::Varchar(None, crate::types::CharLengthUnits::Characters),
                            None,
                            false,
                            None,
                        )
                        .unwrap(),
                    ),
                ],
            );
            let max_existing_id = table_catalog
                .columns()
                .filter_map(|column| table_arena.borrow().column(*column).id())
                .max()
                .unwrap();
            let new_id = table_catalog
                .add_column(
                    ColumnCatalog::new(
                        "age".into(),
                        true,
                        ColumnDesc::new(LogicalType::Integer, None, false, None).unwrap(),
                    ),
                    table_arena.borrow_mut(),
                )
                .unwrap();

            assert!(new_id > max_existing_id);
        }
    }
}
// GRCOV_EXCL_STOP
