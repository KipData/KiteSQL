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

use crate::catalog::{ColumnRef, TableId};
use crate::planner::{fmt_table, Explain, MetaArena};
use crate::types::visitor::TypeDisplayVisitor;
use kite_sql_serde_macros::ReferenceSerialization;

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct DeleteOperator {
    pub table_id: TableId,
    // FIXME
    // for column pruning
    pub primary_keys: Vec<ColumnRef>,
}

impl Explain for DeleteOperator {
    fn fmt<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        _type_visitor: &dyn TypeDisplayVisitor,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.write_str("Delete ")?;
        fmt_table(self.table_id, arena, f)
    }
}
