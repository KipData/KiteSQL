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
use crate::errors::DatabaseError;
use crate::planner::ExprRef;
use crate::planner::MetaArena;
use crate::types::value::DataValue;
use crate::types::CharLengthUnits;
use crate::types::{ColumnId, LogicalType};
use kite_sql_serde_macros::ReferenceSerialization;
use std::borrow::Cow;
use std::fmt;
use std::hash::Hash;
use std::io::Read;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub struct ColumnRef {
    pos: usize,
}

#[derive(Debug, Clone, Hash, Eq, PartialEq, ReferenceSerialization)]
pub struct ColumnCatalog {
    summary: ColumnSummary,
    nullable: bool,
    desc: ColumnDesc,
    in_join: bool,
}

pub type SourceId = usize;

#[derive(Debug, Clone, Hash, Eq, PartialEq, Ord, PartialOrd)]
pub enum ColumnRelation {
    None,
    /// A column of a stored table.
    Table {
        table_id: TableId,
        column_id: ColumnId,
    },
    /// A column of a FROM item other than a stored table: an alias, a derived table, a CTE,
    /// VALUES or a view. Every binding of an item gets its own `source_id`, and the arena keeps
    /// its name.
    Source {
        source_id: SourceId,
        column_id: ColumnId,
        is_temp: bool,
    },
}

#[derive(Debug, Clone, Hash, Eq, PartialEq, Ord, PartialOrd, ReferenceSerialization)]
pub struct ColumnSummary {
    pub name: String,
    pub relation: ColumnRelation,
}

impl ColumnRelation {
    /// Whether both belong to the same table or FROM item.
    pub(crate) fn same_relation(&self, other: &Self) -> bool {
        match (self, other) {
            (
                ColumnRelation::Table { table_id, .. },
                ColumnRelation::Table {
                    table_id: other, ..
                },
            ) => table_id == other,
            (
                ColumnRelation::Source { source_id, .. },
                ColumnRelation::Source {
                    source_id: other, ..
                },
            ) => source_id == other,
            _ => false,
        }
    }
}

impl ColumnRef {
    pub(crate) fn new(pos: usize) -> Self {
        Self { pos }
    }

    pub(crate) fn pos(self) -> usize {
        self.pos
    }
}

impl fmt::Display for ColumnRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.pos)
    }
}

impl ColumnCatalog {
    pub fn new(column_name: String, nullable: bool, column_desc: ColumnDesc) -> ColumnCatalog {
        ColumnCatalog {
            summary: ColumnSummary {
                name: column_name,
                relation: ColumnRelation::None,
            },
            nullable,
            desc: column_desc,
            in_join: false,
        }
    }

    pub(crate) fn new_dummy(column_name: String) -> ColumnCatalog {
        ColumnCatalog {
            summary: ColumnSummary {
                name: column_name,
                relation: ColumnRelation::None,
            },
            nullable: true,
            // SAFETY: default expr must not be [`ScalarExpression::ColumnRef`]
            desc: ColumnDesc::new(
                LogicalType::Varchar(None, CharLengthUnits::Characters),
                None,
                false,
                None,
            )
            .unwrap(),
            in_join: false,
        }
    }

    pub(crate) fn summary(&self) -> &ColumnSummary {
        &self.summary
    }

    pub fn summary_mut(&mut self) -> &mut ColumnSummary {
        &mut self.summary
    }

    pub fn id(&self) -> Option<ColumnId> {
        match &self.summary.relation {
            ColumnRelation::None => None,
            ColumnRelation::Table { column_id, .. } | ColumnRelation::Source { column_id, .. } => {
                Some(*column_id)
            }
        }
    }

    pub(crate) fn table_id(&self) -> Option<TableId> {
        match &self.summary.relation {
            ColumnRelation::Table { table_id, .. } => Some(*table_id),
            _ => None,
        }
    }

    pub fn name(&self) -> &str {
        &self.summary.name
    }

    pub fn full_name(&self, arena: &(impl MetaArena + ?Sized)) -> String {
        let name = self.name();
        match &self.summary.relation {
            ColumnRelation::None => name.to_string(),
            ColumnRelation::Table { table_id, .. } => match arena.table_name(*table_id) {
                Some(table_name) => format!("{table_name}.{name}"),
                None => format!("#{table_id}.{name}"),
            },
            ColumnRelation::Source { source_id, .. } => format!("#{source_id}.{name}"),
        }
    }

    pub(crate) fn is_persistent_table_column(&self) -> bool {
        matches!(self.summary.relation, ColumnRelation::Table { .. })
    }

    pub fn set_name(&mut self, name: String) {
        self.summary.name = name;
    }

    pub fn set_table(&mut self, table_id: TableId, column_id: ColumnId) {
        self.summary.relation = ColumnRelation::Table {
            table_id,
            column_id,
        };
    }

    pub fn set_source(&mut self, source_id: SourceId, column_id: ColumnId, is_temp: bool) {
        self.summary.relation = ColumnRelation::Source {
            source_id,
            column_id,
            is_temp,
        };
    }

    pub fn in_join(&self) -> bool {
        self.in_join
    }

    pub fn nullable(&self) -> bool {
        self.nullable
    }

    pub(crate) fn set_nullable(&mut self, nullable: bool) {
        self.nullable = nullable;
    }

    pub(crate) fn set_in_join(&mut self, in_join: bool) {
        self.in_join = in_join;
    }

    pub fn datatype(&self) -> &LogicalType {
        &self.desc.column_datatype
    }

    /// The type as the column definition spelled it, when the dialect kept it.
    pub fn declared_type(&self) -> Option<&str> {
        self.desc.extensions.declared_type.as_deref()
    }

    pub(crate) fn default_value(
        &self,
        arena: &(dyn MetaArena + '_),
    ) -> Result<Option<DataValue>, DatabaseError> {
        self.desc
            .default
            .as_ref()
            .map(|expr| {
                arena
                    .expression(*expr)
                    .eval::<[DataValue]>(arena, None)
                    .map(Cow::into_owned)
            })
            .transpose()
    }

    pub(crate) fn desc(&self) -> &ColumnDesc {
        &self.desc
    }

    pub(crate) fn desc_mut(&mut self) -> &mut ColumnDesc {
        &mut self.desc
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::{ColumnCatalog, ColumnDesc};
    use crate::errors::DatabaseError;
    use crate::planner::PlanArena;
    use crate::types::LogicalType;

    #[test]
    fn test_same_column_ignores_nullable_and_desc() -> Result<(), DatabaseError> {
        let mut left = ColumnCatalog::new(
            "c1".to_string(),
            false,
            ColumnDesc::new(LogicalType::Integer, None, false, None)?,
        );
        let mut right = ColumnCatalog::new(
            "c1".to_string(),
            true,
            ColumnDesc::new(LogicalType::Bigint, None, false, None)?,
        );
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let left_ref = arena.alloc_column(left.clone());
        let right_ref = arena.alloc_column(right.clone());

        assert_ne!(left_ref, right_ref);
        assert!(arena.same_column(left_ref, right_ref));

        left.set_name("c2".to_string());
        right.set_name("c3".to_string());
        let left_ref = arena.alloc_column(left);
        let right_ref = arena.alloc_column(right);
        assert!(!arena.same_column(left_ref, right_ref));
        Ok(())
    }
}
// GRCOV_EXCL_STOP

/// The descriptor of a column.
#[derive(Debug, Clone, PartialEq, Eq, Hash, ReferenceSerialization)]
pub struct ColumnDesc {
    pub(crate) column_datatype: LogicalType,
    primary: Option<usize>,
    is_unique: bool,
    pub(crate) default: Option<ExprRef>,
    /// Kept only in the table's own column record; see [`ColumnExtensions`].
    pub(crate) extensions: ColumnExtensions,
}

/// Column metadata stored only in the table's column record, as tagged records after the
/// column's own encoding (see [`TableCodec::decode_column`](crate::storage::table_codec::TableCodec::decode_column)).
///
/// Records written before this existed are simply absent, so catalogs written by earlier
/// versions decode with every extension unset, and earlier versions ignore the records.
/// Every other encoding of a column, such as the ones plans and views carry, leaves the
/// extensions out entirely.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct ColumnExtensions {
    /// The column type as the column definition spelled it, when the dialect keeps it (see
    /// [`DataTypeMapper::declared_column_type`](crate::parser::generic::DataTypeMapper::declared_column_type)).
    pub(crate) declared_type: Option<Arc<str>>,
}

impl ColumnExtensions {
    const DECLARED_TYPE: u8 = 1;

    /// Appends one `{tag: u8}{len: u32 LE}{payload}` record per extension that is set.
    pub(crate) fn write_records(&self, out: &mut Vec<u8>) -> Result<(), DatabaseError> {
        if let Some(declared_type) = &self.declared_type {
            Self::write_record(out, Self::DECLARED_TYPE, declared_type.as_bytes())?;
        }
        Ok(())
    }

    fn write_record(out: &mut Vec<u8>, tag: u8, payload: &[u8]) -> Result<(), DatabaseError> {
        let len = u32::try_from(payload.len())
            .map_err(|_| DatabaseError::InvalidValue("column extension too long".into()))?;
        out.push(tag);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(payload);
        Ok(())
    }

    /// Reads the records that follow a column's encoding; unknown tags are skipped, so a
    /// later version can add records that this one ignores.
    pub(crate) fn read_records(reader: &mut impl Read) -> Result<Self, DatabaseError> {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes)?;
        let mut extensions = ColumnExtensions::default();
        let mut rest = bytes.as_slice();
        while let Some((&tag, after_tag)) = rest.split_first() {
            let invalid = || DatabaseError::InvalidValue("malformed column extension".into());
            let len_bytes: [u8; 4] = after_tag.get(..4).ok_or_else(invalid)?.try_into().unwrap();
            let len = u32::from_le_bytes(len_bytes) as usize;
            let payload = after_tag.get(4..4 + len).ok_or_else(invalid)?;
            if tag == Self::DECLARED_TYPE {
                let text = std::str::from_utf8(payload).map_err(|_| invalid())?;
                extensions.declared_type = Some(text.into());
            }
            rest = &after_tag[4 + len..];
        }
        Ok(extensions)
    }
}

impl ColumnDesc {
    pub fn new(
        column_datatype: LogicalType,
        primary: Option<usize>,
        is_unique: bool,
        default: Option<ExprRef>,
    ) -> Result<ColumnDesc, DatabaseError> {
        Ok(ColumnDesc {
            column_datatype,
            primary,
            is_unique,
            default,
            extensions: ColumnExtensions::default(),
        })
    }

    pub(crate) fn primary(&self) -> Option<usize> {
        self.primary
    }

    pub(crate) fn is_primary(&self) -> bool {
        self.primary.is_some()
    }

    pub(crate) fn set_primary(&mut self, is_primary: Option<usize>) {
        self.primary = is_primary
    }

    pub(crate) fn is_unique(&self) -> bool {
        self.is_unique
    }

    pub(crate) fn set_unique(&mut self) {
        self.is_unique = true
    }
}
