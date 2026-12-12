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

use crate::catalog::TableId;
use crate::planner::MetaArena;
use crate::planner::{fmt_explain_list, fmt_table, Explain};
use crate::types::index::IndexMetaRef;
use crate::types::visitor::TypeDisplayVisitor;
use kite_sql_serde_macros::ReferenceSerialization;
use ordered_float::OrderedFloat;

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct AnalyzeOperator {
    pub table_id: TableId,
    pub index_metas: Vec<IndexMetaRef>,
    pub histogram_buckets: Option<usize>,
    pub hll_precision: Option<u8>,
    pub statistics_relative_error: Option<OrderedFloat<f64>>,
}

impl Explain for AnalyzeOperator {
    fn fmt<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        type_visitor: &dyn TypeDisplayVisitor,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.write_str("Analyze ")?;
        fmt_table(self.table_id, arena, f)?;
        f.write_str(" -> [")?;
        fmt_explain_list(&self.index_metas, ", ", arena, type_visitor, f)?;
        f.write_str("]")
    }
}
