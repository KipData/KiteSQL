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

use crate::binder::copy::FileFormat;
use crate::errors::DatabaseError;
use crate::execution::dml::foreign_key::check_parents;
use crate::execution::dml::insert::Identity;
use crate::execution::{ExecBuilder, ExecContext, ExecNode, ExecutorNode, WriteExecutor};
use crate::iter_ext::Itertools;
use crate::planner::operator::copy_from_file::CopyFromFileOperator;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::constraint::CheckConstraint;
use crate::types::tuple::{Tuple, TupleImpl};
use crate::types::tuple_builder::TupleBuilder;
use std::fs::File;
use std::io::BufReader;

pub struct CopyFromFile<'a> {
    op: &'a CopyFromFileOperator,
}

impl<'a> WriteExecutor<'a> for CopyFromFile<'a> {
    type Input = &'a CopyFromFileOperator;

    fn into_executor<B: ExecBuilder>(
        op: Self::Input,
        _arena: &mut B,
        _plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        ExecNode::CopyFromFile(Box::new(CopyFromFile { op }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for CopyFromFile<'a> {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        _arena: &mut ExecContext<'_, 'a, '_, T>,
        _plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        let op = self.op;
        let column_types = op
            .schema_ref
            .iter()
            .map(|column| plan_arena.column(*column).datatype().clone())
            .collect_vec();
        let serializers = column_types
            .iter()
            .map(|ty| ty.serializable())
            .collect_vec();
        let table = arena
            .table_cache()
            .get(&op.table_id)
            .ok_or(DatabaseError::TableNotFound)?;

        let file = File::open(&op.source.path)?;
        let mut buf_reader = BufReader::new(file);
        let mut reader = match &op.source.format {
            FileFormat::Csv {
                delimiter,
                quote,
                escape,
                header,
            } => csv::ReaderBuilder::new()
                .delimiter(*delimiter as u8)
                .quote(*quote as u8)
                .escape(escape.map(|c| c as u8))
                .has_headers(*header)
                .from_reader(&mut buf_reader),
        };

        let column_count = op.schema_ref.len();
        let mut identity = Identity::load(
            arena,
            plan_arena,
            table.id(),
            &op.schema_ref,
            op.identity_zero_generates,
        )
        .await?;
        let tuple_builder = TupleBuilder::new(column_types, None)
            .with_empty_as_null(identity.as_ref().map(Identity::position));

        let mut record = csv::StringRecord::new();
        let mut chunk = TupleImpl::from(Tuple::new(None, Vec::with_capacity(column_count)));
        while reader.read_record(&mut record)? {
            if !(record.len() == column_count
                || record.len() == column_count + 1 && record.get(column_count) == Some(""))
            {
                return Err(DatabaseError::MisMatch("columns", "values"));
            }

            tuple_builder.build_with_row(chunk.output_mut(), record.iter().take(column_count))?;
            if let Some(identity) = identity.as_mut() {
                identity.fill_row(&mut chunk)?;
            }
            CheckConstraint::check_row(&op.checks, plan_arena, &chunk)?;
            check_parents(arena, plan_arena, table, table.foreign_keys(), &chunk).await?;

            chunk.set_pk(Some(Tuple::primary_projection(
                table.primary_key_indices(),
                &chunk,
            )));
            let mut state = arena.local_state(plan_arena);
            let (transaction, table_codec) = state.transaction_codec_mut();
            transaction
                .append_tuple(table_codec, table.id(), &chunk, &serializers, false)
                .await?;
        }
        Identity::save(identity, arena, plan_arena).await?;

        arena.finish();
        Ok(())
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::binder::copy::ExtSource;
    use crate::catalog::{ColumnCatalog, ColumnDesc};
    use crate::db::{CatalogKind, DataBaseBuilder};
    use crate::errors::DatabaseError;
    use crate::storage::Storage;
    use crate::types::CharLengthUnits;
    use crate::types::LogicalType;
    use std::io::Write;
    use tempfile::TempDir;

    #[test]
    async fn read_csv() -> Result<(), DatabaseError> {
        let csv = "1,1.5,one\n2,2.5,two\n";

        let mut file = tempfile::NamedTempFile::new().expect("failed to create temp file");
        write!(file, "{csv}").expect("failed to write file");

        let tmp_dir = TempDir::new()?;
        let mut db = DataBaseBuilder::path(tmp_dir.path())
            .build_in_memory()
            .await?;
        db.ddl("create table test_copy (a int primary key, b float, c varchar(10))")
            .await?;
        db.load(CatalogKind::Table("test_copy".to_string())).await?;

        fn test_column(
            name: &str,
            ty: LogicalType,
            primary_key: Option<usize>,
        ) -> Result<ColumnCatalog, DatabaseError> {
            let mut column = ColumnCatalog::new(
                name.to_string(),
                false,
                ColumnDesc::new(ty, primary_key, false, None)?,
            );
            column.set_table(0, 1);
            Ok(column)
        }

        let mut plan_arena = crate::planner::PlanArena::new(db.state.table_arena());
        let columns = vec![
            plan_arena.alloc_column(test_column("a", LogicalType::Integer, Some(0))?),
            plan_arena.alloc_column(test_column("b", LogicalType::Float, None)?),
            plan_arena.alloc_column(test_column(
                "c",
                LogicalType::Varchar(Some(10), CharLengthUnits::Characters),
                None,
            )?),
        ];

        let op = CopyFromFileOperator {
            table_id: 0,
            checks: Vec::new(),
            source: ExtSource {
                path: file.path().into(),
                format: FileFormat::Csv {
                    delimiter: ',',
                    quote: '"',
                    escape: None,
                    header: false,
                },
            },
            schema_ref: columns,
            identity_zero_generates: false,
        };

        let transaction = db.storage.transaction()?;
        let mut executor = crate::execution::execute_input_mut::<_, CopyFromFile>(
            &op,
            db.state.table_cache(),
            plan_arena,
            &transaction,
        );

        assert!(executor.next_tuple().await?.is_none());
        drop(executor);
        transaction.commit().await?;

        let mut iter = db.run("select count(*) from test_copy").await?;
        let count = iter
            .next_tuple(|_, tuple| tuple[0].to_string())
            .await?
            .expect("count row");
        assert_eq!(count, "2");
        iter.done().await?;

        Ok(())
    }
}
// GRCOV_EXCL_STOP
