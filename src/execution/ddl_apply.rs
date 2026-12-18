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
use crate::catalog::{TableCatalog, TableId, TableName};
use crate::optimizer::core::histogram::HistogramMeta;
use crate::optimizer::core::statistics_meta::IndexStatistics;
use crate::types::constraint::{ForeignKeyRef, ReferencedByUpdate};
use crate::types::index::IndexId;
use crate::types::ColumnId;

pub(crate) enum DDLApply {
    UpsertTable {
        table: TableCatalog,
        clear_statistics: bool,
    },
    DropTable {
        name: TableName,
    },
    /// The table keeps its id, so its statistics stay valid.
    RenameTable {
        old_name: TableName,
        table: TableCatalog,
    },
    UpsertView {
        id: TableId,
        view: View,
    },
    DropView {
        name: TableName,
    },
    UpsertIndexStatistics {
        table_id: TableId,
        index_id: IndexId,
        meta: IndexStatistics,
    },
    RemoveIndexStatistics {
        table_id: TableId,
        index_id: IndexId,
    },
    UpsertColumnStatistics {
        table_id: TableId,
        column_id: ColumnId,
        meta: HistogramMeta,
    },
    ReferencedBy {
        table_id: TableId,
        referenced_by: Vec<ForeignKeyRef>,
    },
}

impl DDLApply {
    pub(crate) fn upsert_table(table: TableCatalog, clear_statistics: bool) -> Self {
        Self::UpsertTable {
            table,
            clear_statistics,
        }
    }

    pub(crate) fn referenced_by((table_id, referenced_by): ReferencedByUpdate) -> Self {
        Self::ReferencedBy {
            table_id,
            referenced_by,
        }
    }

    pub(crate) fn upsert_view(id: TableId, view: View) -> Self {
        Self::UpsertView { id, view }
    }
}
