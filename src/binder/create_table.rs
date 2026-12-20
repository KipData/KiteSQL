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

use super::{is_valid_identifier, Binder};
use crate::catalog::{ColumnCatalog, TableName};
use crate::dialect::SqlDialect;
use crate::errors::DatabaseError;
use crate::planner::operator::create_table::{
    CheckDef, CreateTableOperator, ForeignKeyDef, IndexKey, UniqueKey,
};
use crate::planner::operator::Operator;
use crate::planner::{Childrens, LogicalPlan};
use crate::storage::StorageTransaction;
use crate::types::LogicalType;

impl<T: StorageTransaction, A: AsRef<[(usize, LogicalType)]>, D: SqlDialect>
    Binder<'_, '_, T, A, D>
{
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn bind_create_table(
        &mut self,
        table_name: TableName,
        columns: Vec<ColumnCatalog>,
        composite_unique_keys: Vec<UniqueKey>,
        indexes: Vec<IndexKey>,
        checks: Vec<CheckDef>,
        foreign_keys: Vec<ForeignKeyDef>,
        if_not_exists: bool,
    ) -> Result<LogicalPlan, DatabaseError> {
        check_create_columns(&columns)?;

        Ok(LogicalPlan::new(
            Operator::CreateTable(CreateTableOperator {
                table_name,
                columns,
                composite_unique_keys,
                indexes,
                checks,
                foreign_keys,
                if_not_exists,
            }),
            Childrens::None,
        ))
    }
}

pub(crate) fn check_create_columns(columns: &[ColumnCatalog]) -> Result<(), DatabaseError> {
    for (i, column) in columns.iter().enumerate() {
        if columns[..i]
            .iter()
            .any(|other| other.name() == column.name())
        {
            return Err(DatabaseError::DuplicateColumn(column.name().to_string()));
        }
        if !is_valid_identifier(column.name()) {
            return Err(DatabaseError::invalid_column(
                "illegal column naming".to_string(),
            ));
        }
    }

    if columns.iter().filter(|col| col.desc().is_primary()).count() == 0 {
        return Err(DatabaseError::invalid_table(
            "the primary key field must exist and have at least one".to_string(),
        ));
    }
    Ok(())
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::binder::BinderContext;
    use crate::catalog::ColumnDesc;
    use crate::storage::Storage;
    use crate::types::index::IndexValType;
    use crate::types::value::DataValue;
    use crate::types::CharLengthUnits;
    use crate::types::LogicalType;

    #[test]
    async fn test_create_bind() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let transaction = storage.transaction()?;
        let names = crate::storage::NameMapping::default();
        let table_cache = crate::storage::TableCache::default();
        let view_cache = crate::storage::ViewCache::default();
        let scala_functions = Default::default();
        let table_functions = Default::default();
        let aggregate_functions = Default::default();
        let dialect = crate::dialect::GenericSqlDialect::new();

        let sql = "create table t1 (id int primary key default 5 null, \
                   name varchar(10) null, unique (name, id), unique (name(3)))";
        let mut binder = Binder::new(
            BinderContext::new(
                &names,
                &table_cache,
                &view_cache,
                &transaction,
                &scala_functions,
                &table_functions,
                &aggregate_functions,
                &dialect,
            ),
            &[],
            None,
        );
        let stmt = crate::parser::generic::parse_sql(sql).unwrap();
        let stmt = stmt.into_iter().next().unwrap();
        let table_arena = crate::planner::TableArenaCell::default();
        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);
        let plan1 = binder.bind(&stmt, &mut plan_arena).unwrap();

        let name_ty = LogicalType::Varchar(Some(10), CharLengthUnits::Characters);
        match plan1.operator {
            Operator::CreateTable(op) => {
                assert_eq!(op.table_name, "t1");
                assert_eq!(
                    op.composite_unique_keys,
                    vec![
                        UniqueKey {
                            column_positions: vec![1, 0],
                            index_val_ty: vec![name_ty.clone().into(), LogicalType::Integer.into()],
                        },
                        UniqueKey {
                            column_positions: vec![1],
                            index_val_ty: vec![IndexValType::new(name_ty, Some(3))?],
                        },
                    ]
                );
                let id = &op.columns[0];
                assert_eq!(id.name(), "id");
                assert!(!id.nullable());
                assert_eq!(id.desc().primary(), Some(0));
                assert_eq!(id.datatype(), &LogicalType::Integer);
                assert_eq!(id.default_value(&plan_arena)?, Some(DataValue::Int32(5)));
                assert_eq!(op.columns[1].name(), "name");
                assert!(op.columns[1].nullable());
                assert_eq!(
                    op.columns[1].desc(),
                    &ColumnDesc::new(
                        LogicalType::Varchar(Some(10), CharLengthUnits::Characters),
                        None,
                        false,
                        None
                    )?
                );
            }
            _ => unreachable!(),
        }

        Ok(())
    }
}
// GRCOV_EXCL_STOP
