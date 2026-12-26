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

use crate::catalog::{ColumnCatalog, TableId, TableName};
use crate::iter_ext::Itertools;
use crate::planner::ExprRef;
use crate::types::constraint::ForeignKeyAction;
use crate::types::index::{IndexId, IndexValType, IndexedColumn};
use kite_sql_serde_macros::ReferenceSerialization;
use std::fmt;
use std::fmt::Formatter;

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct UniqueKey {
    pub column_positions: Vec<usize>,
    pub index_val_ty: Vec<IndexValType>,
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct CheckDef {
    pub name: String,
    pub expr: ExprRef,
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub enum ConstraintDef {
    Check(CheckDef),
    ForeignKey(ForeignKeyDef),
}

impl ConstraintDef {
    pub fn name(&self) -> &str {
        match self {
            ConstraintDef::Check(check) => &check.name,
            ConstraintDef::ForeignKey(foreign_key) => &foreign_key.name,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct IndexDef {
    pub name: String,
    pub column_positions: Vec<usize>,
    pub index_val_ty: Vec<IndexValType>,
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct ForeignKeyDef {
    pub name: String,
    pub columns: Vec<IndexedColumn>,
    pub parent_table: Option<(TableId, TableName)>,
    pub parent_index_id: IndexId,
    pub index: Option<IndexDef>,
    pub on_delete: ForeignKeyAction,
    pub on_update: ForeignKeyAction,
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct CreateTableOperator {
    /// Table name to insert to
    pub table_name: TableName,
    /// List of columns of the table
    pub columns: Vec<ColumnCatalog>,
    /// Bound composite or prefixed unique keys.
    pub composite_unique_keys: Vec<UniqueKey>,
    pub indexes: Vec<IndexDef>,
    pub checks: Vec<CheckDef>,
    pub foreign_keys: Vec<ForeignKeyDef>,
    pub if_not_exists: bool,
}

impl fmt::Display for CreateTableOperator {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        let columns = self
            .columns
            .iter()
            .map(|column| column.name().to_string())
            .join(", ");
        write!(
            f,
            "Create {} -> [{}], If Not Exists: {}",
            self.table_name, columns, self.if_not_exists
        )?;

        Ok(())
    }
}
