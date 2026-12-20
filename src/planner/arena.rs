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
use crate::catalog::{ColumnCatalog, ColumnRef, SourceId, TableCatalog, TableId, TableName};
use crate::db::Param;
use crate::errors::DatabaseError;
use crate::expression::visitor_mut::ExprVisitorMut;
use crate::expression::ScalarExpression;
use crate::maybe_async::{MaybeSend, MaybeSync};
use crate::planner::operator::scalar_query_init::ScalarQueryInitOperator;
use crate::planner::operator::visitor_mut::{
    walk_mut_operator, ChildrenVisitMut, OperatorExprVisitorMut, OperatorVisitorMut,
};
use crate::planner::operator::{Operator, PhysicalOption};
use crate::planner::{LogicalPlan, ScalarQueryRef};
use crate::storage::{NameMapping, TableCache, ViewCache};
use crate::types::index::{IndexMeta, IndexMetaRef};
use crate::types::tuple::Schema;
use crate::types::value::{DataValue, Utf8Type};
use crate::types::{CharLengthUnits, LogicalType};
use std::cell::UnsafeCell;
use std::collections::HashSet;
use std::fmt;
use std::mem;

struct ScalarQueryRelocator {
    source_arena: usize,
    target_arena: usize,
}

impl ScalarQueryRelocator {
    fn relocate(&self, reference: &mut ScalarQueryRef) {
        if reference.arena_id == self.source_arena {
            reference.arena_id = self.target_arena;
        }
    }
}

impl<A: MetaArena + ?Sized> ExprVisitorMut<A> for ScalarQueryRelocator {
    fn visit_outer_param(
        &mut self,
        reference: &mut ScalarQueryRef,
        _ty: &mut LogicalType,
        _arena: &mut A,
    ) -> Result<(), DatabaseError> {
        self.relocate(reference);
        Ok(())
    }

    fn visit_outer_value(
        &mut self,
        reference: &mut ScalarQueryRef,
        _ty: &mut LogicalType,
        _arena: &mut A,
    ) -> Result<(), DatabaseError> {
        self.relocate(reference);
        Ok(())
    }

    fn visit_init_value(
        &mut self,
        reference: &mut ScalarQueryRef,
        _ty: &mut LogicalType,
        _arena: &mut A,
    ) -> Result<(), DatabaseError> {
        self.relocate(reference);
        Ok(())
    }
}

struct ScalarQueryPlanRelocator<'a, A: ?Sized> {
    references: ScalarQueryRelocator,
    arena: &'a mut A,
}

impl<'a, A: MetaArena + ?Sized> OperatorVisitorMut<'a> for ScalarQueryPlanRelocator<'_, A> {
    fn visit_operator(
        &mut self,
        operator: &'a mut Operator,
        physical_option: Option<&'a mut PhysicalOption>,
        children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        OperatorExprVisitorMut::new(&mut self.references, self.arena).visit_operator(
            operator,
            physical_option,
            &mut ChildrenVisitMut::empty(),
        )?;
        walk_mut_operator(self, operator, children)
    }

    fn visit_scalar_query_init(
        &mut self,
        op: &'a mut ScalarQueryInitOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        for (reference, _) in &mut op.param_bindings {
            self.references.relocate(reference);
        }
        Ok(())
    }
}

pub struct TableArena {
    dummy_columns: [ColumnCatalog; DUMMY_COLUMN_COUNT],
    columns: Vec<TableArenaColumn>,
    indexes: Vec<TableArenaIndex>,
    expressions: Vec<TableArenaExpression>,
    source_count: usize,
    pub(crate) names: NameMapping,
    pub(crate) tables: TableCache,
    pub(crate) views: ViewCache,
    scalar_query_count: usize,
    version: usize,
}

struct TableArenaColumn {
    catalog: ColumnCatalog,
    live: bool,
}

struct TableArenaIndex {
    meta: IndexMeta,
    live: bool,
}

struct TableArenaExpression {
    expression: ArenaExpr,
    live: bool,
}

pub struct TableArenaCell {
    value: UnsafeCell<TableArena>,
}

// SAFETY: table arena mutation is only exposed through database APIs that require
// `&mut Database`; read execution only borrows already-loaded metadata.
unsafe impl Send for TableArenaCell {}
unsafe impl Sync for TableArenaCell {}

#[derive(Debug, Clone)]
pub struct PlanArena<'a> {
    table_arena: &'a TableArenaCell,
    #[cfg(debug_assertions)]
    table_arena_version: usize,
    allocated_columns_len: usize,
    temp_table_id: usize,
    arena_id: usize,
    scalar_query_count: usize,
    columns: Vec<ColumnCatalog>,
    indexes: Vec<IndexMeta>,
    expressions: Vec<ArenaExpr>,
    source_count: usize,
    plans: Vec<LogicalPlan>,
}

#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq, Ord, PartialOrd)]
pub struct ExprRef {
    pos: usize,
}

#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub(crate) struct PlanRef {
    pos: usize,
}

impl ExprRef {
    pub(crate) fn new(pos: usize) -> Self {
        Self { pos }
    }

    pub(crate) fn pos(self) -> usize {
        self.pos
    }
}

impl fmt::Display for ExprRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#expr{}", self.pos)
    }
}

#[derive(Debug, Clone)]
struct ArenaExpr {
    expression: ScalarExpression,
    param: Option<usize>,
}

impl ArenaExpr {
    fn new(expression: ScalarExpression) -> Self {
        Self {
            expression,
            param: None,
        }
    }

    fn has_parameter(expression: &ScalarExpression) -> bool {
        matches!(expression, ScalarExpression::Constant(value) if value.has_parameter())
    }
}

/// Mutable expression access that invalidates a parameter slot when its expression changes.
pub struct ArenaExprMut<'a> {
    expr: &'a mut ArenaExpr,
}

impl std::ops::Deref for ArenaExprMut<'_> {
    type Target = ScalarExpression;

    fn deref(&self) -> &Self::Target {
        &self.expr.expression
    }
}

impl std::ops::DerefMut for ArenaExprMut<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.expr.param = None;
        &mut self.expr.expression
    }
}

pub trait MetaArena: MaybeSend + MaybeSync {
    fn table_arena_cell<'a>(&self) -> &'a TableArenaCell
    where
        Self: 'a,
    {
        panic!("arena is not associated with a table catalog")
    }

    fn expression_mut(&mut self, _expr: ExprRef) -> ArenaExprMut<'_> {
        panic!("parent expressions are immutable")
    }

    fn has_bound_params(&self) -> bool {
        false
    }

    fn bound_param(&self, _id: usize) -> Option<&DataValue> {
        None
    }

    fn arena_id(&self) -> usize;

    fn alloc_scalar_query_ref(&mut self, is_outer_value: bool) -> ScalarQueryRef;

    fn reserve_scalar_query_ref(&mut self, reference: ScalarQueryRef);

    fn scalar_query_count(&self) -> usize;

    fn init_value(&self, _reference: ScalarQueryRef) -> Option<&DataValue> {
        None
    }

    fn alloc_dummy(&mut self, name: &str) -> ColumnRef {
        self.table_arena_cell().borrow().alloc_dummy(name)
    }

    fn same_column(&self, left: ColumnRef, right: ColumnRef) -> bool {
        left == right || self.column(left).summary() == self.column(right).summary()
    }

    fn clone_column(&self, column: ColumnRef) -> ColumnCatalog {
        self.column(column).clone()
    }

    fn alloc_column(&mut self, column: ColumnCatalog) -> ColumnRef;

    fn alloc_index(&mut self, index: IndexMeta) -> IndexMetaRef;

    fn alloc_expression(&mut self, expression: ScalarExpression) -> ExprRef;

    fn alloc_columns<I>(&mut self, columns: I) -> Schema
    where
        Self: Sized,
        I: IntoIterator<Item = ColumnCatalog>,
    {
        columns
            .into_iter()
            .map(|column| self.alloc_column(column))
            .collect()
    }

    fn column(&self, column: ColumnRef) -> &ColumnCatalog;

    fn index(&self, index: IndexMetaRef) -> &IndexMeta;

    fn expression(&self, expression: ExprRef) -> &ScalarExpression;

    fn find_column(&self, column: &ColumnCatalog) -> Option<ColumnRef>;

    fn find_index(&self, index: &IndexMeta) -> Option<IndexMetaRef>;

    fn alloc_source(&mut self) -> SourceId;

    fn table(&self, table_id: TableId) -> Option<&TableCatalog>;

    fn table_name(&self, table_id: TableId) -> Option<&str> {
        self.table(table_id).map(|table| table.name().as_str())
    }
}

impl<A: MetaArena + ?Sized> MetaArena for Box<A> {
    fn table_arena_cell<'a>(&self) -> &'a TableArenaCell
    where
        Self: 'a,
    {
        (**self).table_arena_cell()
    }
    fn has_bound_params(&self) -> bool {
        (**self).has_bound_params()
    }
    fn bound_param(&self, id: usize) -> Option<&DataValue> {
        (**self).bound_param(id)
    }
    fn arena_id(&self) -> usize {
        (**self).arena_id()
    }
    fn alloc_scalar_query_ref(&mut self, is_outer_value: bool) -> ScalarQueryRef {
        (**self).alloc_scalar_query_ref(is_outer_value)
    }
    fn reserve_scalar_query_ref(&mut self, reference: ScalarQueryRef) {
        (**self).reserve_scalar_query_ref(reference)
    }
    fn scalar_query_count(&self) -> usize {
        (**self).scalar_query_count()
    }
    fn init_value(&self, reference: ScalarQueryRef) -> Option<&DataValue> {
        (**self).init_value(reference)
    }
    fn alloc_column(&mut self, column: ColumnCatalog) -> ColumnRef {
        (**self).alloc_column(column)
    }
    fn alloc_index(&mut self, index: IndexMeta) -> IndexMetaRef {
        (**self).alloc_index(index)
    }
    fn alloc_expression(&mut self, expr: ScalarExpression) -> ExprRef {
        (**self).alloc_expression(expr)
    }
    fn expression_mut(&mut self, expr: ExprRef) -> ArenaExprMut<'_> {
        (**self).expression_mut(expr)
    }
    fn column(&self, column: ColumnRef) -> &ColumnCatalog {
        (**self).column(column)
    }
    fn index(&self, index: IndexMetaRef) -> &IndexMeta {
        (**self).index(index)
    }
    fn expression(&self, expr: ExprRef) -> &ScalarExpression {
        (**self).expression(expr)
    }
    fn find_column(&self, column: &ColumnCatalog) -> Option<ColumnRef> {
        (**self).find_column(column)
    }
    fn find_index(&self, index: &IndexMeta) -> Option<IndexMetaRef> {
        (**self).find_index(index)
    }
    fn alloc_source(&mut self) -> SourceId {
        (**self).alloc_source()
    }
    fn table(&self, table_id: TableId) -> Option<&TableCatalog> {
        (**self).table(table_id)
    }
}

/// Owns the metadata and scalar-query cache for one statement execution.
pub struct ExecMetaArena<A> {
    parent: A,
    init_values: Vec<Option<(ScalarQueryRef, DataValue)>>,
}

impl<A: MetaArena> ExecMetaArena<A> {
    pub(crate) fn new(parent: A) -> Self {
        let mut init_values = Vec::new();
        init_values.resize_with(parent.scalar_query_count(), || None);
        Self {
            parent,
            init_values,
        }
    }

    fn reserve_init_value(&mut self, reference: ScalarQueryRef) {
        if self.init_values.len() <= reference.pos {
            self.init_values.resize_with(reference.pos + 1, || None);
        }
    }

    pub(crate) fn into_parent(self) -> A {
        self.parent
    }

    pub(crate) fn parent(&self) -> &A {
        &self.parent
    }

    pub(crate) fn parent_mut(&mut self) -> &mut A {
        &mut self.parent
    }

    /// Drops the scalar-query results of the previous execution.
    pub(crate) fn reset(&mut self) {
        self.init_values.clear();
        self.init_values
            .resize_with(self.parent.scalar_query_count(), || None);
    }

    pub(crate) fn set_init_value(&mut self, reference: ScalarQueryRef, value: DataValue) {
        let slot = &mut self.init_values[reference.pos];
        debug_assert!(
            slot.as_ref().is_none_or(|(stored, _)| *stored == reference),
            "scalar query {reference} shares a slot with {:?}",
            slot.as_ref().map(|(stored, _)| *stored)
        );
        *slot = Some((reference, value));
    }

    pub(crate) fn take_outer_values(&mut self) -> Vec<(ScalarQueryRef, DataValue)> {
        self.init_values
            .iter_mut()
            .filter(|slot| {
                slot.as_ref()
                    .is_some_and(|(reference, _)| reference.is_outer_value)
            })
            .filter_map(Option::take)
            .collect()
    }

    pub(crate) fn restore_outer_values(&mut self, values: Vec<(ScalarQueryRef, DataValue)>) {
        for (reference, value) in values {
            self.set_init_value(reference, value);
        }
    }
}

impl<A: MetaArena> MetaArena for ExecMetaArena<A> {
    fn arena_id(&self) -> usize {
        self.parent.arena_id()
    }
    fn alloc_scalar_query_ref(&mut self, is_outer_value: bool) -> ScalarQueryRef {
        let reference = self.parent.alloc_scalar_query_ref(is_outer_value);
        self.reserve_init_value(reference);
        reference
    }
    fn reserve_scalar_query_ref(&mut self, reference: ScalarQueryRef) {
        self.parent.reserve_scalar_query_ref(reference);
        self.reserve_init_value(reference);
    }
    fn scalar_query_count(&self) -> usize {
        self.parent.scalar_query_count()
    }
    fn init_value(&self, reference: ScalarQueryRef) -> Option<&DataValue> {
        let (stored, value) = self.init_values.get(reference.pos)?.as_ref()?;
        debug_assert_eq!(*stored, reference, "scalar query slot collision");
        Some(value)
    }
    fn table_arena_cell<'a>(&self) -> &'a TableArenaCell
    where
        Self: 'a,
    {
        self.parent.table_arena_cell()
    }
    fn has_bound_params(&self) -> bool {
        self.parent.has_bound_params()
    }
    fn bound_param(&self, id: usize) -> Option<&DataValue> {
        self.parent.bound_param(id)
    }
    fn expression_mut(&mut self, expr: ExprRef) -> ArenaExprMut<'_> {
        self.parent.expression_mut(expr)
    }
    fn alloc_column(&mut self, column: ColumnCatalog) -> ColumnRef {
        self.parent.alloc_column(column)
    }
    fn alloc_index(&mut self, index: IndexMeta) -> IndexMetaRef {
        self.parent.alloc_index(index)
    }
    fn alloc_expression(&mut self, expression: ScalarExpression) -> ExprRef {
        self.parent.alloc_expression(expression)
    }
    fn column(&self, column: ColumnRef) -> &ColumnCatalog {
        self.parent.column(column)
    }
    fn index(&self, index: IndexMetaRef) -> &IndexMeta {
        self.parent.index(index)
    }
    fn expression(&self, expr: ExprRef) -> &ScalarExpression {
        self.parent.expression(expr)
    }
    fn find_column(&self, column: &ColumnCatalog) -> Option<ColumnRef> {
        self.parent.find_column(column)
    }
    fn find_index(&self, index: &IndexMeta) -> Option<IndexMetaRef> {
        self.parent.find_index(index)
    }
    fn alloc_source(&mut self) -> SourceId {
        self.parent.alloc_source()
    }
    fn table(&self, table_id: TableId) -> Option<&TableCatalog> {
        self.parent.table(table_id)
    }
}

const DUMMY_COLUMN_NAMES: [&str; DUMMY_COLUMN_COUNT] = [
    "TABLE",
    "VIEW",
    "PLAN",
    "FIELD",
    "TYPE",
    "LEN",
    "NULL",
    "Key",
    "DEFAULT",
    "INSERTED",
    "UPDATED",
    "DELETED",
    "STATISTICS_META_PATH",
    "ADD COLUMN SUCCESS",
    "CHANGE COLUMN SUCCESS",
    "DROP COLUMN SUCCESS",
    "ADD CONSTRAINT SUCCESS",
    "DROP CONSTRAINT SUCCESS",
    "CREATE TABLE SUCCESS",
    "CREATE INDEX SUCCESS",
    "CREATE VIEW SUCCESS",
    "DROP TABLE SUCCESS",
    "DROP VIEW SUCCESS",
    "DROP INDEX SUCCESS",
    "TRUNCATE TABLE SUCCESS",
    "COPY FROM SOURCE",
    "COPY TO TARGET",
    "RENAME TABLE SUCCESS",
];
const DUMMY_COLUMN_COUNT: usize = 28;
const DUMMY_COLUMN_BASE: usize = usize::MAX - DUMMY_COLUMN_COUNT + 1;

impl TableArenaCell {
    pub(crate) fn new(value: TableArena) -> Self {
        Self {
            value: UnsafeCell::new(value),
        }
    }

    pub(crate) fn borrow(&self) -> &TableArena {
        unsafe { &*self.value.get() }
    }

    #[allow(clippy::mut_from_ref)]
    pub(crate) fn borrow_mut(&self) -> &mut TableArena {
        unsafe { &mut *self.value.get() }
    }
}

impl Default for TableArenaCell {
    fn default() -> Self {
        Self::new(TableArena::default())
    }
}

impl Default for TableArena {
    fn default() -> Self {
        Self {
            dummy_columns: std::array::from_fn(|i| {
                ColumnCatalog::new_dummy(DUMMY_COLUMN_NAMES[i].to_string())
            }),
            columns: Vec::new(),
            indexes: Vec::new(),
            expressions: Vec::new(),
            source_count: 0,
            names: NameMapping::default(),
            tables: TableCache::default(),
            views: ViewCache::default(),
            scalar_query_count: 0,
            version: 0,
        }
    }
}

impl fmt::Debug for TableArenaCell {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.borrow().fmt(f)
    }
}

impl TableArena {
    pub(crate) fn insert_table(&mut self, table: TableCatalog) {
        self.names.insert_table(&mut self.tables, table);
    }

    pub(crate) fn insert_view(&mut self, view_id: TableId, view: View) {
        self.names.insert_view(&mut self.views, view_id, view);
    }

    pub(crate) fn is_staged(&self) -> bool {
        self.tables.is_staged()
    }

    pub(crate) fn stage(&mut self) {
        self.names.stage();
        self.tables.stage();
        self.views.stage();
    }

    pub(crate) fn finish(&mut self, merge: bool) {
        self.names.finish(merge);
        self.tables.finish(merge);
        self.views.finish(merge);
    }

    pub(crate) fn alloc_dummy(&self, name: &str) -> ColumnRef {
        DUMMY_COLUMN_NAMES
            .iter()
            .position(|dummy_name| *dummy_name == name)
            .map(|index| ColumnRef::new(DUMMY_COLUMN_BASE + index))
            .unwrap_or_else(|| panic!("unknown dummy column: {name}"))
    }

    pub fn alloc_column(&mut self, column: ColumnCatalog) -> ColumnRef {
        <Self as MetaArena>::alloc_column(self, column)
    }

    pub fn alloc_index(&mut self, index: IndexMeta) -> IndexMetaRef {
        <Self as MetaArena>::alloc_index(self, index)
    }

    pub fn alloc_expression(&mut self, expression: ScalarExpression) -> ExprRef {
        <Self as MetaArena>::alloc_expression(self, expression)
    }

    pub(crate) fn column(&self, column: ColumnRef) -> &ColumnCatalog {
        <Self as MetaArena>::column(self, column)
    }

    pub(crate) fn index(&self, index: IndexMetaRef) -> &IndexMeta {
        <Self as MetaArena>::index(self, index)
    }

    fn dummy_column(&self, column: ColumnRef) -> Option<&ColumnCatalog> {
        column
            .pos()
            .checked_sub(DUMMY_COLUMN_BASE)
            .and_then(|index| self.dummy_columns.get(index))
    }

    pub(crate) fn columns_len(&self) -> usize {
        self.columns.len()
    }

    pub(crate) fn indexes_len(&self) -> usize {
        self.indexes.len()
    }

    pub(crate) fn live_columns_len(&self) -> usize {
        self.columns.iter().filter(|column| column.live).count()
    }

    pub(crate) fn version(&self) -> usize {
        self.version
    }

    pub(crate) fn recycle_unreferenced_positions(&mut self, live_columns: HashSet<usize>) {
        let mut changed = false;

        for (pos, column) in self.columns.iter_mut().enumerate() {
            let live = live_columns.contains(&pos);
            if column.live != live {
                column.live = live;
                changed = true;
            }
        }

        if changed {
            self.increment_version();
        }
    }

    fn increment_version(&mut self) {
        self.version = self
            .version
            .checked_add(1)
            .expect("TableArena version overflow");
    }
}

impl fmt::Debug for TableArena {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableArena")
            .field("columns_len", &self.live_columns_len())
            .field("slots_len", &self.columns_len())
            .field("indexes_len", &self.indexes_len())
            .field("version", &self.version())
            .finish()
    }
}

impl MetaArena for TableArena {
    fn arena_id(&self) -> usize {
        0
    }
    fn alloc_scalar_query_ref(&mut self, is_outer_value: bool) -> ScalarQueryRef {
        let reference = ScalarQueryRef {
            is_outer_value,
            arena_id: 0,
            pos: self.scalar_query_count,
        };
        self.scalar_query_count += 1;
        reference
    }
    fn reserve_scalar_query_ref(&mut self, reference: ScalarQueryRef) {
        assert_eq!(reference.arena_id, 0);
        self.scalar_query_count = self.scalar_query_count.max(reference.pos + 1);
    }
    fn scalar_query_count(&self) -> usize {
        self.scalar_query_count
    }
    fn alloc_column(&mut self, column: ColumnCatalog) -> ColumnRef {
        if let Some(column_ref) = self.find_column(&column) {
            return column_ref;
        }

        if let Some((pos, slot)) = self
            .columns
            .iter_mut()
            .enumerate()
            .find(|(_, column)| !column.live)
        {
            *slot = TableArenaColumn {
                catalog: column,
                live: true,
            };
            self.increment_version();
            return ColumnRef::new(pos);
        }

        let pos = self.columns.len();
        self.columns.push(TableArenaColumn {
            catalog: column,
            live: true,
        });
        self.increment_version();
        ColumnRef::new(pos)
    }

    fn alloc_index(&mut self, index: IndexMeta) -> IndexMetaRef {
        if let Some(index_ref) = self.find_index(&index) {
            return index_ref;
        }

        if let Some((pos, slot)) = self
            .indexes
            .iter_mut()
            .enumerate()
            .find(|(_, index)| !index.live)
        {
            *slot = TableArenaIndex {
                meta: index,
                live: true,
            };
            self.increment_version();
            return IndexMetaRef::new(pos);
        }

        let pos = self.indexes.len();
        self.indexes.push(TableArenaIndex {
            meta: index,
            live: true,
        });
        self.increment_version();
        IndexMetaRef::new(pos)
    }

    fn alloc_expression(&mut self, expression: ScalarExpression) -> ExprRef {
        let expression = ArenaExpr::new(expression);
        if let Some((pos, slot)) = self
            .expressions
            .iter_mut()
            .enumerate()
            .find(|(_, expression)| !expression.live)
        {
            *slot = TableArenaExpression {
                expression,
                live: true,
            };
            self.increment_version();
            return ExprRef::new(pos);
        }
        let pos = self.expressions.len();
        self.expressions.push(TableArenaExpression {
            expression,
            live: true,
        });
        self.increment_version();
        ExprRef::new(pos)
    }

    fn column(&self, column: ColumnRef) -> &ColumnCatalog {
        if let Some(column) = self.dummy_column(column) {
            return column;
        }
        let column = &self.columns[column.pos()];
        if !column.live {
            panic!("accessing recycled TableArena column");
        }
        &column.catalog
    }

    fn index(&self, index: IndexMetaRef) -> &IndexMeta {
        let index = &self.indexes[index.pos()];
        if !index.live {
            panic!("accessing recycled TableArena index");
        }
        &index.meta
    }

    fn expression(&self, expression: ExprRef) -> &ScalarExpression {
        let expression = &self.expressions[expression.pos()];
        assert!(expression.live, "accessing recycled TableArena expression");
        &expression.expression.expression
    }

    fn find_column(&self, column: &ColumnCatalog) -> Option<ColumnRef> {
        self.columns
            .iter()
            .position(|candidate| candidate.live && candidate.catalog == *column)
            .map(ColumnRef::new)
    }

    fn find_index(&self, index: &IndexMeta) -> Option<IndexMetaRef> {
        self.indexes
            .iter()
            .position(|candidate| candidate.live && candidate.meta == *index)
            .map(IndexMetaRef::new)
    }

    fn alloc_source(&mut self) -> SourceId {
        self.source_count += 1;
        self.source_count - 1
    }

    fn table(&self, table_id: TableId) -> Option<&TableCatalog> {
        self.tables.get(&table_id)
    }
}

impl<'a> PlanArena<'a> {
    pub fn new(table_arena: &'a TableArenaCell) -> Self {
        #[cfg(debug_assertions)]
        let table_arena_version = table_arena.borrow().version();
        Self {
            table_arena,
            #[cfg(debug_assertions)]
            table_arena_version,
            allocated_columns_len: 0,
            temp_table_id: 0,
            arena_id: table_arena.borrow().arena_id() + 1,
            scalar_query_count: table_arena.borrow().scalar_query_count,
            columns: Vec::new(),
            indexes: Vec::new(),
            expressions: Vec::new(),
            source_count: 0,
            plans: Vec::new(),
        }
    }

    fn arena_expression(&self, expression: ExprRef) -> &ArenaExpr {
        self.assert_table_arena_unchanged();
        let table_arena = self.table_arena.borrow();
        let persistent_len = table_arena.expressions.len();
        if expression.pos() < persistent_len {
            let slot = &table_arena.expressions[expression.pos()];
            assert!(slot.live, "accessing recycled TableArena expression");
            &slot.expression
        } else {
            &self.expressions[expression.pos() - persistent_len]
        }
    }

    pub(crate) fn expression_end(&self) -> usize {
        self.table_arena.borrow().expressions.len() + self.expressions.len()
    }

    pub(crate) fn parameter_expressions(&mut self) -> Vec<ExprRef> {
        let base = self.expression_end() - self.expressions.len();
        let mut parameters = Vec::new();
        for (offset, expr) in self.expressions.iter_mut().enumerate() {
            expr.param = if ArenaExpr::has_parameter(&expr.expression) {
                let slot = parameters.len();
                parameters.push(ExprRef::new(base + offset));
                Some(slot)
            } else {
                None
            };
        }
        parameters
    }

    pub(crate) fn table_arena_cell(&self) -> &'a TableArenaCell {
        self.table_arena
    }

    fn append_expressions_to_table_arena(&self, table_arena: &mut TableArena) {
        for expression in &self.expressions {
            table_arena.expressions.push(TableArenaExpression {
                expression: expression.clone(),
                live: true,
            });
        }
    }

    pub(crate) fn materialize_expressions_into_table_arena(&self) {
        self.assert_table_arena_unchanged();
        if self.expressions.is_empty() {
            return;
        }

        let table_arena = self.table_arena.borrow_mut();
        self.append_expressions_to_table_arena(table_arena);
        table_arena.increment_version();
    }

    /// Moves scalar definitions with a cached plan into the persistent namespace.
    pub(crate) fn materialize_scalar_queries(
        &mut self,
        plan: &mut LogicalPlan,
    ) -> Result<(), DatabaseError> {
        self.assert_table_arena_unchanged();
        let target = self.table_arena.borrow_mut();
        let references = ScalarQueryRelocator {
            source_arena: self.arena_id,
            target_arena: target.arena_id(),
        };
        target.scalar_query_count = self.scalar_query_count;
        ScalarQueryPlanRelocator {
            references,
            arena: self,
        }
        .visit_plan(plan)
    }

    pub(crate) fn materialize_into_table_arena(&self) {
        self.assert_table_arena_unchanged();

        let table_arena = self.table_arena.borrow_mut();
        // PlanArena column refs are encoded as a contiguous suffix after the
        // TableArena slots that existed when the plan was built. For cached
        // view plans we preserve those refs verbatim by appending this suffix
        // into TableArena at the same positions. This deliberately skips the
        // dead-slot reuse path used by ordinary table metadata allocation:
        // a little short-term slack is cheaper than remapping every ColumnRef
        // embedded in a view plan, and recycle_unreferenced can reclaim the
        // older dead slots for future non-view allocations.
        for column in &self.columns {
            table_arena.columns.push(TableArenaColumn {
                catalog: column.clone(),
                live: true,
            });
        }
        for index in &self.indexes {
            table_arena.indexes.push(TableArenaIndex {
                meta: index.clone(),
                live: true,
            });
        }
        self.append_expressions_to_table_arena(table_arena);
        table_arena.source_count += self.source_count;
        if !self.columns.is_empty() || !self.indexes.is_empty() || !self.expressions.is_empty() {
            table_arena.increment_version();
        }
    }

    #[cfg(debug_assertions)]
    fn assert_table_arena_unchanged(&self) {
        let current_version = self.table_arena.borrow().version();
        if current_version != self.table_arena_version {
            panic!("TableArena was modified while PlanArena is still active");
        }
    }

    #[cfg(not(debug_assertions))]
    fn assert_table_arena_unchanged(&self) {}

    pub(crate) fn clone_column(&self, column: ColumnRef) -> ColumnCatalog {
        self.column(column).clone()
    }

    pub(crate) fn same_column(&self, left: ColumnRef, right: ColumnRef) -> bool {
        left == right || self.column(left).summary() == self.column(right).summary()
    }

    pub(crate) fn nullable_for_join(
        &mut self,
        column: ColumnRef,
        nullable: bool,
    ) -> Option<ColumnRef> {
        // A join can only make a column nullable; it never removes existing NULLs.
        let source = self.column(column);
        if !nullable || source.nullable() {
            return None;
        }
        let mut joined = source.clone();
        joined.set_nullable(true);
        joined.set_in_join(true);
        Some(self.alloc_column(joined))
    }

    pub(crate) fn alloc_column(&mut self, column: ColumnCatalog) -> ColumnRef {
        <Self as MetaArena>::alloc_column(self, column)
    }

    pub(crate) fn allocated_columns_len(&self) -> usize {
        self.allocated_columns_len
    }

    pub fn alloc_index(&mut self, index: IndexMeta) -> IndexMetaRef {
        <Self as MetaArena>::alloc_index(self, index)
    }

    pub(crate) fn temp_table(&mut self) -> TableName {
        let table_name = format!("_temp_table_{}_", self.temp_table_id);
        self.temp_table_id += 1;
        table_name
    }

    pub(crate) fn alloc_plan(&mut self, plan: LogicalPlan) -> PlanRef {
        let plan_ref = PlanRef {
            pos: self.plans.len(),
        };
        self.plans.push(plan);
        plan_ref
    }

    pub(crate) fn plan(&self, plan_ref: PlanRef) -> &LogicalPlan {
        &self.plans[plan_ref.pos]
    }

    pub(crate) fn alloc_expression(&mut self, expression: ScalarExpression) -> ExprRef {
        <Self as MetaArena>::alloc_expression(self, expression)
    }

    pub(crate) fn expression(&self, expression_ref: ExprRef) -> &ScalarExpression {
        <Self as MetaArena>::expression(self, expression_ref)
    }

    pub(crate) fn expression_mut(&mut self, expression_ref: ExprRef) -> ArenaExprMut<'_> {
        self.assert_table_arena_unchanged();
        let persistent_len = self.table_arena.borrow().expressions.len();
        assert!(
            expression_ref.pos() >= persistent_len,
            "persistent expressions are immutable"
        );
        ArenaExprMut {
            expr: &mut self.expressions[expression_ref.pos() - persistent_len],
        }
    }

    pub fn column(&self, column: ColumnRef) -> &ColumnCatalog {
        <Self as MetaArena>::column(self, column)
    }

    #[allow(clippy::should_implement_trait)]
    pub fn index(&self, index: IndexMetaRef) -> &IndexMeta {
        <Self as MetaArena>::index(self, index)
    }
}

impl MetaArena for PlanArena<'_> {
    fn arena_id(&self) -> usize {
        self.arena_id
    }
    fn alloc_scalar_query_ref(&mut self, is_outer_value: bool) -> ScalarQueryRef {
        let reference = ScalarQueryRef {
            is_outer_value,
            arena_id: self.arena_id,
            pos: self.scalar_query_count,
        };
        self.scalar_query_count += 1;
        reference
    }
    fn reserve_scalar_query_ref(&mut self, reference: ScalarQueryRef) {
        if reference.arena_id == self.arena_id {
            self.scalar_query_count = self.scalar_query_count.max(reference.pos + 1);
        } else {
            assert_eq!(reference.arena_id, 0);
            assert!(reference.pos < self.table_arena.borrow().scalar_query_count);
        }
    }
    fn scalar_query_count(&self) -> usize {
        self.scalar_query_count
    }
    fn table_arena_cell<'a>(&self) -> &'a TableArenaCell
    where
        Self: 'a,
    {
        self.table_arena
    }
    fn expression_mut(&mut self, expr: ExprRef) -> ArenaExprMut<'_> {
        PlanArena::expression_mut(self, expr)
    }

    fn alloc_column(&mut self, column: ColumnCatalog) -> ColumnRef {
        self.assert_table_arena_unchanged();
        self.allocated_columns_len += 1;

        if let Some(column_ref) = self.find_column(&column) {
            return column_ref;
        }

        let pos = self.table_arena.borrow().columns_len() + self.columns.len();
        self.columns.push(column);
        ColumnRef::new(pos)
    }

    fn alloc_index(&mut self, index: IndexMeta) -> IndexMetaRef {
        self.assert_table_arena_unchanged();

        if let Some(index_ref) = self.find_index(&index) {
            return index_ref;
        }

        let pos = self.table_arena.borrow().indexes_len() + self.indexes.len();
        self.indexes.push(index);
        IndexMetaRef::new(pos)
    }

    fn alloc_expression(&mut self, expression: ScalarExpression) -> ExprRef {
        self.assert_table_arena_unchanged();
        let pos = self.table_arena.borrow().expressions.len() + self.expressions.len();
        self.expressions.push(ArenaExpr::new(expression));
        ExprRef::new(pos)
    }

    fn column(&self, column: ColumnRef) -> &ColumnCatalog {
        self.assert_table_arena_unchanged();
        let table_arena = self.table_arena.borrow();
        if let Some(column) = table_arena.dummy_column(column) {
            return column;
        }
        let table_columns_len = table_arena.columns_len();
        if column.pos() < table_columns_len {
            table_arena.column(column)
        } else {
            &self.columns[column.pos() - table_columns_len]
        }
    }

    fn index(&self, index: IndexMetaRef) -> &IndexMeta {
        self.assert_table_arena_unchanged();
        let table_arena = self.table_arena.borrow();
        let table_indexes_len = table_arena.indexes_len();
        if index.pos() < table_indexes_len {
            table_arena.index(index)
        } else {
            &self.indexes[index.pos() - table_indexes_len]
        }
    }
    fn expression(&self, expression: ExprRef) -> &ScalarExpression {
        &self.arena_expression(expression).expression
    }

    fn find_column(&self, column: &ColumnCatalog) -> Option<ColumnRef> {
        self.assert_table_arena_unchanged();
        let table_arena = self.table_arena.borrow();
        if column.is_persistent_table_column() {
            if let Some(column_ref) = table_arena.find_column(column) {
                return Some(column_ref);
            }
        }
        let table_columns_len = table_arena.columns_len();
        self.columns
            .iter()
            .position(|candidate| candidate == column)
            .map(|offset| ColumnRef::new(table_columns_len + offset))
    }

    fn find_index(&self, index: &IndexMeta) -> Option<IndexMetaRef> {
        self.assert_table_arena_unchanged();
        let table_arena = self.table_arena.borrow();
        if let Some(index_ref) = table_arena.find_index(index) {
            return Some(index_ref);
        }
        let table_indexes_len = table_arena.indexes_len();
        self.indexes
            .iter()
            .position(|candidate| candidate == index)
            .map(|offset| IndexMetaRef::new(table_indexes_len + offset))
    }

    fn alloc_source(&mut self) -> SourceId {
        self.assert_table_arena_unchanged();
        self.source_count += 1;
        self.table_arena.borrow().source_count + self.source_count - 1
    }

    fn table(&self, table_id: TableId) -> Option<&TableCatalog> {
        self.table_arena.borrow().table(table_id)
    }
}

/// Execution-local parameter values and temporary expressions over an immutable plan arena.
pub(crate) struct ParamArena<'a> {
    parent: PlanArena<'a>,
    parameter_expressions: Vec<ExprRef>,
    expressions: Vec<(Option<usize>, ArenaExpr)>,
    parameter_count: usize,
    parent_end: usize,
    scalar_query_count: usize,
}

impl<'a> ParamArena<'a> {
    pub(crate) fn new(parent: PlanArena<'a>, parameter_expressions: Vec<ExprRef>) -> Self {
        Self {
            parameter_count: parameter_expressions.len(),
            parent_end: parent.expression_end(),
            scalar_query_count: parent.scalar_query_count,
            expressions: Vec::with_capacity(parameter_expressions.len()),
            parameter_expressions,
            parent,
        }
    }

    pub(crate) fn bind(&mut self, params: &[(usize, Param<'_>)]) -> Result<(), DatabaseError> {
        let parent = &self.parent;
        // Keep the parameter slots of the previous execution and overwrite their values.
        self.expressions.truncate(self.parameter_count);
        self.scalar_query_count = parent.scalar_query_count;
        for (slot, &expr_ref) in self.parameter_expressions.iter().enumerate() {
            debug_assert_eq!(parent.arena_expression(expr_ref).param, Some(slot));
            let ScalarExpression::Constant(DataValue::Parameter { id, ty }) =
                parent.expression(expr_ref)
            else {
                unreachable!("parameter expression must be a single parameter constant");
            };
            let id = *id;
            let source = params
                .iter()
                .find_map(|(candidate, value)| (*candidate == id).then_some(value))
                .ok_or_else(|| DatabaseError::parameter_not_found(format!("${id}")))?;
            if self.expressions.len() == slot {
                self.expressions.push((
                    Some(id),
                    ArenaExpr::new(ScalarExpression::Constant(DataValue::Null)),
                ));
            }
            let (_, expr) = &mut self.expressions[slot];
            match expr {
                ArenaExpr {
                    expression: ScalarExpression::Constant(value),
                    param: None,
                } => {
                    // Overwrite the previous execution's value, reusing its buffer.
                    match (&mut *value, source) {
                        (value, Param::Value(source)) => value.clone_from(source),
                        (
                            DataValue::Utf8 {
                                value,
                                ty: utf8_ty,
                                unit,
                            },
                            Param::Str(source),
                        ) => {
                            (*source).clone_into(value.to_mut());
                            *utf8_ty = Utf8Type::Variable(None);
                            *unit = CharLengthUnits::Characters;
                        }
                        (DataValue::Binary { value, len }, Param::Bytes(source)) => {
                            (*source).clone_into(value.to_mut());
                            *len = None;
                        }
                        (value, source) => *value = source.to_value(),
                    }
                    if value.logical_type() != *ty {
                        *value = mem::replace(value, DataValue::Null).cast(ty)?;
                    }
                }
                _ => {
                    *expr = ArenaExpr::new(ScalarExpression::Constant(source.to_value().cast(ty)?))
                }
            }
        }
        Ok(())
    }

    pub(crate) fn plan_arena(&self) -> &PlanArena<'a> {
        &self.parent
    }
}

impl MetaArena for ParamArena<'_> {
    fn arena_id(&self) -> usize {
        self.plan_arena().arena_id() + 1
    }
    fn alloc_scalar_query_ref(&mut self, is_outer_value: bool) -> ScalarQueryRef {
        let reference = ScalarQueryRef {
            is_outer_value,
            arena_id: self.arena_id(),
            pos: self.scalar_query_count,
        };
        self.scalar_query_count += 1;
        reference
    }
    fn reserve_scalar_query_ref(&mut self, reference: ScalarQueryRef) {
        if reference.arena_id == self.arena_id() {
            self.scalar_query_count = self.scalar_query_count.max(reference.pos + 1);
        }
    }
    fn scalar_query_count(&self) -> usize {
        self.scalar_query_count
    }
    fn table_arena_cell<'a>(&self) -> &'a TableArenaCell
    where
        Self: 'a,
    {
        self.plan_arena().table_arena_cell()
    }
    fn has_bound_params(&self) -> bool {
        true
    }
    fn bound_param(&self, id: usize) -> Option<&DataValue> {
        for (slot, expr) in &self.expressions {
            let Some(slot) = slot else {
                return None;
            };
            if *slot == id {
                if let ScalarExpression::Constant(value) = &expr.expression {
                    return Some(value);
                }
            }
        }
        None
    }
    fn column(&self, column: ColumnRef) -> &ColumnCatalog {
        self.plan_arena().column(column)
    }
    fn index(&self, index: IndexMetaRef) -> &IndexMeta {
        self.plan_arena().index(index)
    }
    fn find_column(&self, column: &ColumnCatalog) -> Option<ColumnRef> {
        self.plan_arena().find_column(column)
    }
    fn find_index(&self, index: &IndexMeta) -> Option<IndexMetaRef> {
        self.plan_arena().find_index(index)
    }
    fn expression(&self, expr: ExprRef) -> &ScalarExpression {
        if expr.pos() < self.parent_end {
            let parent = self.plan_arena().arena_expression(expr);
            return match parent.param {
                Some(slot) => &self.expressions[slot].1.expression,
                None => &parent.expression,
            };
        }
        &self.expressions[self.parameter_count + expr.pos() - self.parent_end]
            .1
            .expression
    }
    fn expression_mut(&mut self, expr: ExprRef) -> ArenaExprMut<'_> {
        let expr = if expr.pos() < self.parent_end {
            self.parent
                .arena_expression(expr)
                .param
                .expect("parent expressions are immutable")
        } else {
            self.parameter_count + expr.pos() - self.parent_end
        };
        ArenaExprMut {
            expr: &mut self.expressions[expr].1,
        }
    }
    fn alloc_expression(&mut self, expression: ScalarExpression) -> ExprRef {
        let id = ExprRef::new(self.parent_end + self.expressions.len() - self.parameter_count);
        self.expressions.push((None, ArenaExpr::new(expression)));
        id
    }
    fn alloc_column(&mut self, _: ColumnCatalog) -> ColumnRef {
        unreachable!("ParamArena cannot allocate catalog columns")
    }
    fn alloc_index(&mut self, _: IndexMeta) -> IndexMetaRef {
        unreachable!("ParamArena cannot allocate catalog indexes")
    }
    fn alloc_source(&mut self) -> SourceId {
        unreachable!("ParamArena cannot allocate sources")
    }
    fn table(&self, table_id: TableId) -> Option<&TableCatalog> {
        self.plan_arena().table(table_id)
    }
}

// GRCOV_EXCL_START
#[cfg(test)]
#[maybe_async]
mod tests {
    use super::*;
    use crate::catalog::{ColumnCatalog, ColumnDesc};
    use crate::planner::Childrens;
    use crate::types::index::{IndexMeta, IndexType, IndexedColumn};
    use crate::types::LogicalType;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    fn new_bound<'a>(
        parent: &PlanArena<'a>,
        parameter_expressions: &[ExprRef],
        params: &[(usize, DataValue)],
    ) -> Result<ParamArena<'a>, DatabaseError> {
        let params = params
            .iter()
            .map(|(id, value)| (*id, Param::Value(value.clone())))
            .collect::<Vec<_>>();
        let mut arena = ParamArena::new(parent.clone(), parameter_expressions.to_vec());
        arena.bind(&params)?;
        Ok(arena)
    }

    #[test]
    fn sorting_moves_only_outer_results() {
        let catalog = TableArenaCell::default();
        let mut plan = PlanArena::new(&catalog);
        let init = plan.alloc_scalar_query_ref(false);
        let param = plan.alloc_scalar_query_ref(false);
        let result = plan.alloc_scalar_query_ref(true);
        let mut arena = ExecMetaArena::new(plan);
        arena.set_init_value(init, DataValue::Int32(7));
        arena.set_init_value(param, DataValue::Int32(3));
        arena.set_init_value(result, DataValue::Null);
        let values = arena.take_outer_values();
        assert_eq!(values, vec![(result, DataValue::Null)]);
        assert_eq!(arena.init_value(init), Some(&DataValue::Int32(7)));
        assert_eq!(arena.init_value(param), Some(&DataValue::Int32(3)));
        assert_eq!(arena.init_value(result), None);
        arena.restore_outer_values(values);
        assert_eq!(arena.init_value(result), Some(&DataValue::Null));
    }

    #[test]
    fn materializing_scalar_references_preserves_shared_catalog_ids() -> Result<(), DatabaseError> {
        use crate::planner::operator::project::ProjectOperator;
        let catalog = TableArenaCell::default();
        let persistent = catalog.borrow_mut().alloc_scalar_query_ref(false);
        let mut arena = PlanArena::new(&catalog);
        let param = arena.alloc_scalar_query_ref(false);
        let result = arena.alloc_scalar_query_ref(true);
        let constant = arena.alloc_scalar_query_ref(false);
        let exprs = [
            ScalarExpression::OuterParam {
                id: param,
                ty: LogicalType::Integer,
            },
            ScalarExpression::OuterValue {
                id: result,
                ty: LogicalType::Integer,
            },
            ScalarExpression::InitValue {
                id: constant,
                ty: LogicalType::Integer,
            },
            ScalarExpression::InitValue {
                id: persistent,
                ty: LogicalType::Integer,
            },
        ]
        .into_iter()
        .map(|expr| arena.alloc_expression(expr))
        .collect::<Vec<_>>();
        let input = LogicalPlan::new(
            Operator::Project(ProjectOperator::new(exprs.clone())),
            Childrens::Only(Box::new(LogicalPlan::new(Operator::Dummy, Childrens::None))),
        );
        let source = arena.alloc_expression(ScalarExpression::Constant(DataValue::Int32(5)));
        let mut plan = ScalarQueryInitOperator::build(
            input,
            LogicalPlan::new(Operator::Dummy, Childrens::None),
            exprs[1],
            vec![(param, source)],
        );
        arena.materialize_scalar_queries(&mut plan)?;
        let expected_param = ScalarQueryRef {
            arena_id: 0,
            pos: 1,
            is_outer_value: false,
        };
        let expected_result = ScalarQueryRef {
            arena_id: 0,
            pos: 2,
            is_outer_value: true,
        };
        assert!(
            matches!(arena.expression(exprs[0]), ScalarExpression::OuterParam { id, .. } if *id == expected_param)
        );
        assert!(
            matches!(arena.expression(exprs[1]), ScalarExpression::OuterValue { id, .. } if *id == expected_result)
        );
        assert!(
            matches!(arena.expression(exprs[2]), ScalarExpression::InitValue { id, .. } if id.arena_id == 0 && id.pos == 3)
        );
        assert!(
            matches!(arena.expression(exprs[3]), ScalarExpression::InitValue { id, .. } if *id == persistent)
        );
        let Operator::ScalarQueryInit(op) = &plan.operator else {
            unreachable!()
        };
        assert_eq!(op.param_bindings[0].0, expected_param);
        arena.reserve_scalar_query_ref(expected_result);
        arena.reserve_scalar_query_ref(constant);
        let mut view = ExecMetaArena::new(arena);
        let allocated = view.alloc_scalar_query_ref(true);
        view.reserve_scalar_query_ref(allocated);
        view.set_init_value(allocated, DataValue::Null);
        assert_eq!(view.init_value(allocated), Some(&DataValue::Null));
        assert_eq!(view.arena_id(), 1);
        Ok(())
    }

    #[test]
    fn scalar_query_namespaces_follow_arena_parent() -> Result<(), DatabaseError> {
        let root = TableArenaCell::default();
        let catalog = root.borrow_mut().alloc_scalar_query_ref(false);
        assert_eq!(
            catalog,
            ScalarQueryRef {
                is_outer_value: false,
                arena_id: 0,
                pos: 0
            }
        );
        let mut plan = PlanArena::new(&root);
        let local = plan.alloc_scalar_query_ref(false);
        assert_eq!(
            local,
            ScalarQueryRef {
                is_outer_value: false,
                arena_id: 1,
                pos: 1
            }
        );
        assert_ne!(catalog, local);
        let mut params = new_bound(&plan, &[], &[])?;
        assert_eq!(params.arena_id(), 2);
        let param_local = params.alloc_scalar_query_ref(false);
        params.reserve_scalar_query_ref(param_local);
        params.reserve_scalar_query_ref(local);
        assert_eq!(
            param_local,
            ScalarQueryRef {
                is_outer_value: false,
                arena_id: 2,
                pos: 2
            }
        );
        let mut view = ExecMetaArena::new(params);
        view.set_init_value(catalog, DataValue::Int32(11));
        assert_eq!(view.arena_id(), 2);
        assert_eq!(view.init_value(catalog), Some(&DataValue::Int32(11)));
        assert_eq!(view.init_value(local), None);
        assert_eq!(view.init_value(param_local), None);
        view.set_init_value(local, DataValue::Null);
        assert_eq!(view.init_value(local), Some(&DataValue::Null));
        view.set_init_value(local, DataValue::Int32(33));
        assert_eq!(view.init_value(catalog), Some(&DataValue::Int32(11)));
        assert_eq!(view.init_value(local), Some(&DataValue::Int32(33)));
        let reference = view.alloc_scalar_query_ref(true);
        view.reserve_scalar_query_ref(reference);
        assert_eq!(reference.arena_id, 2);
        assert_eq!(reference.pos, param_local.pos + 1);
        Ok(())
    }

    fn column(name: &str) -> ColumnCatalog {
        ColumnCatalog::new(
            name.to_string(),
            true,
            ColumnDesc::new(LogicalType::Integer, None, false, None).unwrap(),
        )
    }

    fn table_column(name: &str, is_temp: bool) -> ColumnCatalog {
        let mut column = column(name);
        if is_temp {
            column.set_source(0, 0, true);
        } else {
            column.set_table(0, 1);
        }
        column
    }

    fn index_meta(name: &str) -> IndexMeta {
        IndexMeta {
            id: 1,
            columns: vec![IndexedColumn { id: 1, position: 0 }],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into()],
            name: name.to_string(),
            ty: IndexType::Normal,
        }
    }

    #[test]
    fn arena_expression_tracks_parameter_mutations() -> Result<(), DatabaseError> {
        let root = TableArenaCell::default();
        let mut parent = PlanArena::new(&root);
        let id = parent.alloc_expression(ScalarExpression::Constant(DataValue::Int32(1)));
        assert_eq!(parent.arena_expression(id).param, None);
        *parent.expression_mut(id) = ScalarExpression::Constant(DataValue::Parameter {
            id: 1,
            ty: LogicalType::Integer,
        });
        let parameter_expressions = parent.parameter_expressions();
        assert_eq!(parent.arena_expression(id).param, Some(0));
        {
            let bound = new_bound(&parent, &parameter_expressions, &[(1, DataValue::Int32(7))])?;
            assert_eq!(
                bound.expression(id),
                &ScalarExpression::Constant(DataValue::Int32(7))
            );
        }
        *parent.expression_mut(id) = ScalarExpression::Constant(DataValue::Int32(2));
        assert_eq!(parent.arena_expression(id).param, None);
        let parameter_expressions = parent.parameter_expressions();
        let bound = new_bound(&parent, &parameter_expressions, &[])?;
        assert!(std::ptr::eq(
            bound.expression(id),
            bound.plan_arena().expression(id)
        ));
        Ok(())
    }

    #[test]
    fn arena_expression_updates_flag_on_unwind() {
        let mut expression = ArenaExpr::new(ScalarExpression::Constant(DataValue::Int32(1)));
        let result = catch_unwind(AssertUnwindSafe(|| {
            let mut value = ArenaExprMut {
                expr: &mut expression,
            };
            *value = ScalarExpression::Constant(DataValue::Parameter {
                id: 1,
                ty: LogicalType::Integer,
            });
            panic!("test mutation unwind");
        }));
        assert!(result.is_err());
        assert!(ArenaExpr::has_parameter(&expression.expression));
        assert_eq!(expression.param, None);
    }

    #[test]
    fn param_arena_slots_are_dense_and_temporaries_follow() -> Result<(), DatabaseError> {
        let root = TableArenaCell::default();
        let mut parent = PlanArena::new(&root);
        let first = parent.alloc_expression(ScalarExpression::Constant(DataValue::Parameter {
            id: 1,
            ty: LogicalType::Integer,
        }));
        let middle = parent.alloc_expression(ScalarExpression::Constant(DataValue::Int32(99)));
        let second = parent.alloc_expression(ScalarExpression::Constant(DataValue::Parameter {
            id: 2,
            ty: LogicalType::Integer,
        }));
        let parameters = parent.parameter_expressions();
        assert_eq!(parameters, [first, second]);
        assert_eq!(parent.arena_expression(first).param, Some(0));
        assert_eq!(parent.arena_expression(middle).param, None);
        assert_eq!(parent.arena_expression(second).param, Some(1));

        let mut bound = new_bound(
            &parent,
            &parameters,
            &[(1, DataValue::Int32(3)), (2, DataValue::Int32(8))],
        )?;
        assert_eq!(
            bound.expression(first),
            &ScalarExpression::Constant(DataValue::Int32(3))
        );
        assert_eq!(
            bound.expression(second),
            &ScalarExpression::Constant(DataValue::Int32(8))
        );
        assert!(std::ptr::eq(
            bound.expression(middle),
            bound.plan_arena().expression(middle)
        ));
        let temporary = bound.alloc_expression(ScalarExpression::Constant(DataValue::Int32(42)));
        assert_eq!(temporary.pos(), parent.expression_end());
        assert_eq!(
            bound.expression(temporary),
            &ScalarExpression::Constant(DataValue::Int32(42))
        );
        *bound.expression_mut(second) = ScalarExpression::Constant(DataValue::Int32(9));
        *bound.expression_mut(temporary) = ScalarExpression::Constant(DataValue::Int32(43));
        let next = bound.alloc_expression(ScalarExpression::Constant(DataValue::Int32(44)));
        assert_eq!(next.pos(), temporary.pos() + 1);
        assert_eq!(
            bound.expression(next),
            &ScalarExpression::Constant(DataValue::Int32(44))
        );
        assert_eq!(
            bound.expression(second),
            &ScalarExpression::Constant(DataValue::Int32(9))
        );
        assert_eq!(
            bound.expression(temporary),
            &ScalarExpression::Constant(DataValue::Int32(43))
        );
        Ok(())
    }

    #[test]
    fn param_arena_keeps_allocations_local() -> Result<(), DatabaseError> {
        let root = TableArenaCell::default();
        let mut parent = PlanArena::new(&root);
        let parameter = parent.alloc_expression(ScalarExpression::Constant(DataValue::Parameter {
            id: 1,
            ty: LogicalType::Integer,
        }));
        let constant = parent.alloc_expression(ScalarExpression::Constant(DataValue::Int32(20)));
        let parent_column = parent.alloc_column(column("parent"));
        let parent_index = parent.alloc_index(index_meta("parent"));
        let parameter_expressions = parent.parameter_expressions();
        let mut first = new_bound(&parent, &parameter_expressions, &[(1, DataValue::Int32(3))])?;
        let second = new_bound(&parent, &parameter_expressions, &[(1, DataValue::Int32(8))])?;
        assert!(std::ptr::eq(
            first.expression(constant),
            first.plan_arena().expression(constant)
        ));
        assert_eq!(
            first.expression(parameter),
            &ScalarExpression::Constant(DataValue::Int32(3))
        );
        assert_eq!(
            second.expression(parameter),
            &ScalarExpression::Constant(DataValue::Int32(8))
        );
        assert!(catch_unwind(AssertUnwindSafe(|| {
            let _ = first.expression_mut(constant);
        }))
        .is_err());
        *first.expression_mut(parameter) = ScalarExpression::Constant(DataValue::Int32(99));
        assert_eq!(
            first.expression(parameter),
            &ScalarExpression::Constant(DataValue::Int32(99))
        );
        assert_eq!(
            second.expression(parameter),
            &ScalarExpression::Constant(DataValue::Int32(8))
        );
        assert_eq!(
            parent.expression(constant),
            &ScalarExpression::Constant(DataValue::Int32(20))
        );
        assert_eq!(second.expression(constant), parent.expression(constant));
        let added = first.alloc_expression(ScalarExpression::Constant(DataValue::Int32(42)));
        assert_eq!(added.pos(), parent.expression_end());
        assert_eq!(
            first.expression(added),
            &ScalarExpression::Constant(DataValue::Int32(42))
        );
        *first.expression_mut(added) = ScalarExpression::Constant(DataValue::Int32(43));
        assert_eq!(
            first.expression(added),
            &ScalarExpression::Constant(DataValue::Int32(43))
        );
        assert!(std::ptr::eq(
            first.column(parent_column),
            first.plan_arena().column(parent_column)
        ));
        assert!(std::ptr::eq(
            first.index(parent_index),
            first.plan_arena().index(parent_index)
        ));
        assert_eq!(first.find_column(&column("parent")), Some(parent_column));
        assert_eq!(first.find_index(&index_meta("parent")), Some(parent_index));
        assert!(first.find_column(&column("local")).is_none());
        assert!(first.find_index(&index_meta("local")).is_none());
        Ok(())
    }

    #[test]
    fn table_arena_reuses_recycled_slot() {
        let arena = crate::planner::TableArenaCell::default();
        let first = arena.borrow_mut().alloc_column(column("a"));
        let second = arena.borrow_mut().alloc_column(column("b"));

        arena
            .borrow_mut()
            .recycle_unreferenced_positions([first.pos()].into_iter().collect());
        let reused = arena.borrow_mut().alloc_column(column("c"));

        assert_eq!(reused, second);
        assert_eq!(arena.borrow().column(reused).name(), "c");
        assert_eq!(arena.borrow().columns_len(), 2);
        assert_eq!(arena.borrow().live_columns_len(), 2);
    }

    #[test]
    fn plan_arena_reuses_only_persistent_table_columns_from_table_arena() {
        let table_arena = crate::planner::TableArenaCell::default();
        let persistent = table_column("a", false);
        let temp = table_column("b", true);

        let persistent_ref = table_arena.borrow_mut().alloc_column(persistent.clone());
        let temp_table_ref = table_arena.borrow_mut().alloc_column(temp.clone());

        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);
        assert_eq!(plan_arena.alloc_column(persistent), persistent_ref);

        let temp_plan_ref = plan_arena.alloc_column(temp);
        assert_ne!(temp_plan_ref, temp_table_ref);
        assert!(temp_plan_ref.pos() >= table_arena.borrow().columns_len());
    }

    #[test]
    fn materializing_plan_arena_preserves_local_column_positions() {
        let table_arena = crate::planner::TableArenaCell::default();
        let first = table_arena.borrow_mut().alloc_column(column("a"));
        let second = table_arena.borrow_mut().alloc_column(column("b"));
        table_arena
            .borrow_mut()
            .recycle_unreferenced_positions([first.pos()].into_iter().collect());

        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);
        let local = plan_arena.alloc_column(column("c"));
        assert_eq!(local.pos(), 2);

        plan_arena.materialize_into_table_arena();

        assert_eq!(table_arena.borrow().columns_len(), 3);
        assert_eq!(table_arena.borrow().column(local).name(), "c");
        assert_eq!(table_arena.borrow().column(first).name(), "a");
        assert_eq!(second.pos(), 1);
    }

    #[test]
    fn arena_default_alloc_columns_dummy_debug_and_index_paths() {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);

        let schema = MetaArena::alloc_columns(&mut plan_arena, [column("a"), column("b")]);
        assert_eq!(schema.len(), 2);
        assert_eq!(plan_arena.allocated_columns_len(), 2);
        assert_eq!(plan_arena.column(schema[0]).name(), "a");

        let dummy = plan_arena.alloc_dummy("TABLE");
        assert_eq!(plan_arena.column(dummy).name(), "TABLE");
        assert!(format!("{table_arena:?}").contains("columns_len"));
        assert_eq!(plan_arena.temp_table().to_string(), "_temp_table_0_");

        let first_index = plan_arena.alloc_index(index_meta("idx_a"));
        assert_eq!(plan_arena.alloc_index(index_meta("idx_a")), first_index);
        assert_eq!(plan_arena.index(first_index).name, "idx_a");

        plan_arena.materialize_into_table_arena();
        let mut second_plan_arena = crate::planner::PlanArena::new(&table_arena);
        assert_eq!(
            second_plan_arena.alloc_index(index_meta("idx_a")),
            first_index
        );
    }

    #[test]
    fn table_arena_index_reuse_and_recycled_access_guards() {
        let mut arena = crate::planner::TableArena::default();
        let first_column = arena.alloc_column(column("a"));
        let first_index = arena.alloc_index(index_meta("idx_a"));

        arena.columns[first_column.pos()].live = false;
        arena.indexes[first_index.pos()].live = false;

        let column_panic = catch_unwind(AssertUnwindSafe(|| {
            let _ = arena.column(first_column);
        }));
        assert!(column_panic.is_err());

        let index_panic = catch_unwind(AssertUnwindSafe(|| {
            let _ = arena.index(first_index);
        }));
        assert!(index_panic.is_err());

        assert_eq!(arena.alloc_column(column("b")), first_column);
        assert_eq!(arena.alloc_index(index_meta("idx_b")), first_index);
    }

    #[test]
    fn plan_arena_detects_table_arena_mutation_in_debug_builds() {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);

        table_arena.borrow_mut().alloc_column(column("late"));

        let result = catch_unwind(AssertUnwindSafe(|| {
            plan_arena.alloc_column(column("plan"));
        }));

        if cfg!(debug_assertions) {
            assert!(result.is_err());
        } else {
            assert!(result.is_ok());
        }
    }
}
// GRCOV_EXCL_STOP
