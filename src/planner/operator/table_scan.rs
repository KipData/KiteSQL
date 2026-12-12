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

use super::{Operator, SortOption};
use crate::catalog::{ColumnRef, TableCatalog, TableId};
use crate::errors::DatabaseError;
use crate::expression::ScalarExpression;
use crate::planner::operator::sort::SortField;
use crate::planner::MetaArena;
use crate::planner::{fmt_explain_list, fmt_table, Childrens, Explain, ExprRef, LogicalPlan};
use crate::storage::{Bounds, TupleDeserializers};
use crate::types::index::IndexInfo;
use crate::types::visitor::TypeDisplayVisitor;
use kite_sql_serde_macros::ReferenceSerialization;

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct TableScanOperator {
    pub(crate) table_id: TableId,
    pub(crate) deserializers: TupleDeserializers,
    // Support push down limit.
    pub(crate) limit: Bounds,

    // Support push down predicate.
    // If pre_where is simple predicate, for example:  a > 1 then can calculate directly when read data.
    pub(crate) index_infos: Vec<IndexInfo>,
    pub(crate) with_pk: bool,
    pub(crate) predicate: Option<ExprRef>,
}

impl TableScanOperator {
    pub(crate) fn columns(&self) -> impl Iterator<Item = ColumnRef> + '_ {
        self.deserializers
            .read_columns()
            .map(|column| column.column)
    }

    pub fn build(
        table_catalog: &TableCatalog,
        with_pk: bool,
        arena: &mut (dyn MetaArena + '_),
    ) -> Result<LogicalPlan, DatabaseError> {
        // Read all columns of the table by default; column pruning narrows them.
        let deserializers = TupleDeserializers::new(table_catalog, &*arena, with_pk);
        let mut index_infos = Vec::with_capacity(table_catalog.indexes.len());

        for index_ref in table_catalog.indexes.iter().copied() {
            let index = arena.index(index_ref);
            let has_prefix = index.has_prefix();
            let column_ids = index.column_ids.clone();
            let mut sort_fields = Vec::with_capacity(column_ids.len());
            for (position, col_id) in column_ids.iter().enumerate() {
                let (_, column_ref) = table_catalog.get_column_by_id(col_id).ok_or_else(|| {
                    DatabaseError::column_not_found(format!("index column id: {col_id} not found"))
                })?;
                sort_fields.push(SortField {
                    expr: arena
                        .alloc_expression(ScalarExpression::column_expr(column_ref, position)),
                    asc: true,
                    nulls_first: false,
                })
            }

            index_infos.push(IndexInfo {
                meta: index_ref,
                sort_option: if has_prefix {
                    SortOption::None
                } else {
                    SortOption::OrderBy {
                        fields: sort_fields,
                        ignore_prefix_len: 0,
                    }
                },
                lookup: None,
                residual_predicate: None,
                covered: false,
                cover_mapping: None,
                sort_elimination_hint: None,
                stream_aggregate_hint: None,
            });
        }

        Ok(LogicalPlan::new(
            Operator::TableScan(TableScanOperator {
                index_infos,
                table_id: table_catalog.id(),
                deserializers,
                limit: (None, None),
                with_pk,
                predicate: None,
            }),
            Childrens::None,
        ))
    }
}

impl Explain for TableScanOperator {
    fn fmt<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        type_visitor: &dyn TypeDisplayVisitor,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.write_str("TableScan ")?;
        fmt_table(self.table_id, arena, f)?;
        f.write_str(" -> [")?;
        fmt_explain_list(self.columns(), ", ", arena, type_visitor, f)?;
        f.write_str("]")?;
        if let Some(predicate) = self.predicate {
            write!(f, ", Filter: {}", predicate.explain(arena, type_visitor))?;
        }
        let (offset, limit) = self.limit;
        if let Some(limit) = limit {
            write!(f, ", Limit: {limit}")?;
        }
        if let Some(offset) = offset {
            write!(f, ", Offset: {offset}")?;
        }
        Ok(())
    }
}
