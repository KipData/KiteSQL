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

use super::*;
// GRCOV_EXCL_START
#[cfg(test)]
use crate::planner::operator::{PhysicalOption, PlanImpl, RowCountOption, SortOption};
// GRCOV_EXCL_STOP
use crate::planner::ParamArena;
// GRCOV_EXCL_START
#[cfg(test)]
use crate::types::index::IndexLookup;
// GRCOV_EXCL_STOP
use crate::types::LogicalType;

#[derive(Debug, Clone)]
pub enum Param<'a> {
    Value(DataValue),
    Str(&'a str),
    Bytes(&'a [u8]),
}

impl Param<'_> {
    pub(crate) fn to_value(&self) -> DataValue {
        match self {
            Param::Value(value) => value.clone(),
            Param::Str(value) => DataValue::from(value.to_string()),
            Param::Bytes(value) => DataValue::from(value.to_vec()),
        }
    }
}

impl From<DataValue> for Param<'_> {
    fn from(value: DataValue) -> Self {
        Param::Value(value)
    }
}

impl<'a> From<&'a str> for Param<'a> {
    fn from(value: &'a str) -> Self {
        Param::Str(value)
    }
}

impl<'a> From<&'a [u8]> for Param<'a> {
    fn from(value: &'a [u8]) -> Self {
        Param::Bytes(value)
    }
}

/// A bound and optimized plan with its executor tree, reused by every execution.
pub struct Program<'p> {
    pub(crate) executor: Executor<'p>,
    pub(crate) arena: ExecMetaArena<ParamArena<'p>>,
}

#[maybe_async]
impl<'p> Program<'p> {
    /// Runs the program with `params` in `transaction`. The returned iterator borrows the
    /// program until the execution ends.
    pub async fn execute<'a, 'txn, 'v, S: Storage, D: SqlDialect>(
        &'a mut self,
        transaction: &'a mut Transaction<'txn, S, D>,
        params: impl AsRef<[(usize, Param<'v>)]>,
    ) -> Result<ProgramIter<'a, 'p, S::TransactionType<'txn>>, DatabaseError>
    where
        'txn: 'p,
        'p: 'a,
    {
        transaction.check_aborted()?;
        self.bind(transaction.state.table_arena(), params.as_ref())?;
        if transaction.read_only && !self.read_only() {
            return Err(DatabaseError::UnsupportedStmt(
                "cannot write in a read-only transaction".into(),
            ));
        }
        let writes = !self.read_only();
        let savepoint = statement_savepoint(transaction.state.dialect(), self.executor.plan(), &transaction.inner);
        let arena = match start_execution_inner(
            transaction.state.table_cache(),
            transaction.state.functions(),
            transaction.state.cte_max_recursion_depth(),
            &mut transaction.inner,
            &mut self.executor,
            &mut self.arena,
            savepoint,
        )
        .await
        {
            Ok(arena) => arena,
            Err(err) => {
                transaction.aborted |= writes && !savepoint;
                return Err(err);
            }
        };
        Ok(ProgramIter {
            guard: TransactionGuard {
                arena,
                active: true,
                aborted: (writes && !savepoint).then_some(&mut transaction.aborted),
                statement_savepoint: savepoint,
            },
            program: self,
        })
    }

    fn bind(
        &mut self,
        table_arena: &TableArenaCell,
        params: &[(usize, Param<'_>)],
    ) -> Result<(), DatabaseError> {
        if !std::ptr::eq(
            self.arena.parent().plan_arena().table_arena_cell(),
            table_arena,
        ) {
            return Err(DatabaseError::UnsupportedStmt(
                "plan belongs to another database".into(),
            ));
        }
        self.arena.parent_mut().bind(params)?;
        self.arena.reset();
        Ok(())
    }

    pub(crate) fn read_only(&self) -> bool {
        self.executor.plan().command_type().is_read_only()
    }
}

impl<S: Storage, D: SqlDialect> Database<S, D> {
    /// Prepares SQL with explicit positional parameter types into a program.
    /// Parameter values are supplied separately for each execution.
    pub fn program_sql(
        &self,
        sql: &str,
        params: &[(usize, LogicalType)],
    ) -> Result<Program<'_>, DatabaseError> {
        let statement = self.state.parse_statement(sql)?;
        let transaction = self
            .storage
            .transaction_with_isolation(self.transaction_isolation, true)?;
        self.state.prepare_plan(&statement, params, &transaction)
    }
}

impl<'db, S: Storage, D: SqlDialect> Transaction<'db, S, D> {
    pub fn program_sql(
        &self,
        sql: &str,
        params: &[(usize, LogicalType)],
    ) -> Result<Program<'db>, DatabaseError> {
        let statement = self.state.parse_statement(sql)?;
        self.state.prepare_plan(&statement, params, &self.inner)
    }
}

impl<S: Storage, D: SqlDialect> State<S, D> {
    pub(crate) fn prepare_plan<'a, 'txn>(
        &'a self,
        statement: &Statement,
        params: &[(usize, LogicalType)],
        transaction: &S::TransactionType<'txn>,
    ) -> Result<Program<'a>, DatabaseError>
    where
        S: 'txn,
    {
        if matches!(
            crate::binder::command_type(statement)?,
            crate::binder::CommandType::DDL | crate::binder::CommandType::Analyze
        ) {
            return Err(DatabaseError::UnsupportedStmt(
                "DDL and ANALYZE require ddl/analyze".into(),
            ));
        }
        self.prepare_plan_with(params, transaction, |binder, arena| {
            binder.bind(statement, arena)
        })
    }

    pub(crate) fn prepare_plan_with<
        'a,
        T: StorageTransaction,
        A: AsRef<[(usize, LogicalType)]>,
        F,
    >(
        &'a self,
        params: A,
        transaction: &T,
        build: F,
    ) -> Result<Program<'a>, DatabaseError>
    where
        F: for<'bind> FnOnce(
            &mut Binder<'bind, '_, T, A, D>,
            &mut PlanArena<'a>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        let (plan, mut arena) = self.build_plan(params, transaction, build)?;
        let parameter_expressions = arena.parameter_expressions();
        Ok(Program {
            executor: Executor::new(plan, &arena),
            arena: ExecMetaArena::new(ParamArena::new(arena, parameter_expressions)),
        })
    }
}

/// Rows of one execution of a [`Program`], which it borrows until the execution ends.
pub struct ProgramIter<'a, 'p, T: StorageTransaction + 'p> {
    guard: TransactionGuard<'a, 'p, T>,
    program: &'a mut Program<'p>,
}

#[maybe_async]
impl<'a, 'p, T: StorageTransaction + 'p> ProgramIter<'a, 'p, T> {
    #[inline]
    pub fn schema<R>(&self, f: impl FnOnce(&SchemaView<'_, '_>) -> R) -> R {
        let Program { executor, arena } = &*self.program;
        f(&SchemaView::new(&executor.schema, arena))
    }

    #[inline]
    pub async fn next_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, 'a>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError> {
        let Program { executor, arena } = &mut *self.program;
        self.guard.next_tuple(executor, arena, f).await
    }

    #[inline]
    pub async fn done(mut self) -> Result<(), DatabaseError> {
        while self.next_tuple(|_, _| ()).await?.is_some() {}
        Ok(())
    }
}

impl<T: StorageTransaction> Drop for ProgramIter<'_, '_, T> {
    fn drop(&mut self) {
        self.guard.finish(Some(&mut self.program.executor.buffer));
    }
}

#[maybe_async]
impl<'a, 'p, T: StorageTransaction + 'p> TxnResultIter<'a> for ProgramIter<'a, 'p, T> {
    async fn next_txn_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, 'a>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError> {
        ProgramIter::next_tuple(self, f).await
    }
}

#[maybe_async]
impl<'p, T: StorageTransaction + 'p> ResultIter for ProgramIter<'_, 'p, T> {
    fn schema<R>(&self, f: impl FnOnce(&SchemaView<'_, '_>) -> R) -> R {
        ProgramIter::schema(self, f)
    }

    async fn next_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, '_>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError> {
        ProgramIter::next_tuple(self, f).await
    }

    async fn done(self) -> Result<(), DatabaseError> {
        ProgramIter::done(self).await
    }
}

// GRCOV_EXCL_START
#[cfg(test)]
#[maybe_async]
mod tests {
    use super::*;
    use crate::catalog::{ColumnCatalog, ColumnDesc};
    use crate::execution::dql::index_scan::IndexScan;
    use crate::execution::ExecArena;
    use crate::expression::range_detacher::{Range, RangeValue};
    use crate::expression::{BinaryOperator, ScalarExpression};
    use crate::planner::operator::filter::FilterOperator;
    use crate::planner::operator::sort::SortField;
    use crate::planner::operator::table_scan::TableScanOperator;
    use crate::planner::{Childrens, LogicalPlan, TableArenaCell};
    use crate::types::index::{IndexInfo, IndexMeta, IndexType, IndexedColumn};
    use crate::types::tuple::TupleLike;
    use crate::types::value::DataValue;
    use crate::types::{CharLengthUnits, LogicalType};
    use std::borrow::Cow;
    use std::ops::Bound;

    #[test]
    async fn prepare_caches_scalar_output_schema() -> Result<(), DatabaseError> {
        let db = DataBaseBuilder::path(".").build_in_memory().await?;
        let mut plan = db.program_sql(
            "select (($1 * 3 + 7) % 97) + ($1 / 2)",
            &[(1, LogicalType::Bigint)],
        )?;
        let mut tx = db.new_transaction(false)?;
        for (value, expected) in [(7, 31_i64), (23, 87_i64)] {
            let mut iter = plan
                .execute(&mut tx, [(1, DataValue::Int64(value).into())])
                .await?;
            iter.schema(|schema| {
                assert_eq!(schema.len(), 1);
                assert_eq!(
                    schema.iter().next().unwrap().datatype(),
                    &LogicalType::Bigint
                );
            });
            assert_eq!(
                iter.next_tuple(|_, row| row.clone()).await?.unwrap(),
                vec![DataValue::Int64(expected)]
            );
            assert!(iter.next_tuple(|_, _| ()).await?.is_none());
            iter.done().await?;
        }
        let mut iter = plan
            .execute(&mut tx, [(1, DataValue::Int64(7).into())])
            .await?;
        assert_eq!(
            iter.next_tuple(|_, row| row.clone()).await?.unwrap(),
            vec![DataValue::Int64(31)]
        );
        iter.done().await?;
        tx.commit().await?;
        Ok(())
    }

    #[test]
    async fn try_cast_of_parameter_is_not_folded() -> Result<(), DatabaseError> {
        let db = DataBaseBuilder::path(".").build_in_memory().await?;
        let mut plan = db.program_sql(
            "select try_cast($1 as int)",
            &[(1, LogicalType::Varchar(None, CharLengthUnits::Characters))],
        )?;
        let mut tx = db.new_transaction(false)?;
        for (value, expected) in [("12", DataValue::Int32(12)), ("x", DataValue::Null)] {
            let mut iter = plan
                .execute(&mut tx, [(1, DataValue::from(value.to_string()).into())])
                .await?;
            assert_eq!(
                iter.next_tuple(|_, row| row.value_at(0).clone()).await?,
                Some(expected)
            );
            iter.done().await?;
        }
        tx.commit().await?;
        Ok(())
    }

    #[test]
    async fn specialize_selected_index_and_preserve_plan_metadata() -> Result<(), DatabaseError> {
        let table_arena = TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let mut column = ColumnCatalog::new(
            "id".into(),
            false,
            ColumnDesc::new(LogicalType::Integer, None, false, None)?,
        );
        column.set_table(0, 1);
        let column = arena.alloc_column(column);
        let col_expr = arena.alloc_expression(ScalarExpression::column_expr(column, 0));
        let meta = arena.alloc_index(IndexMeta {
            id: 1,
            columns: vec![IndexedColumn { id: 1, position: 0 }],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into()],
            name: "pk".into(),
            ty: IndexType::PrimaryKey { is_multiple: false },
        });
        let original = Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Excluded(DataValue::Int32(5).into()),
        };
        let expected = Range::Scope {
            min: Bound::Included(DataValue::Int32(3).into()),
            max: Bound::Excluded(DataValue::Int32(5).into()),
        };
        let sort = SortOption::OrderBy {
            fields: vec![SortField::new(col_expr, true, false)],
            ignore_prefix_len: 0,
        };
        let tables = TableCache::default();
        let context = &tables;
        let storage = crate::storage::new_test_storage().await;
        let transaction = storage.transaction()?;
        for (lookup, has_residual, parameter, should_change) in [
            (
                IndexLookup::Static(original.clone()),
                true,
                DataValue::Int32(5),
                true,
            ),
            (
                IndexLookup::Static(original.clone()),
                false,
                DataValue::Int32(5),
                false,
            ),
            (IndexLookup::Probe, true, DataValue::Int32(5), false),
            (
                IndexLookup::Static(original.clone()),
                true,
                DataValue::Int32(i32::MIN),
                false,
            ),
            (
                IndexLookup::Static(original.clone()),
                true,
                DataValue::Null,
                false,
            ),
        ] {
            let left = arena.alloc_expression(ScalarExpression::Constant(parameter));
            let right = arena.alloc_expression(ScalarExpression::Constant(DataValue::Int32(2)));
            let boundary = arena.alloc_expression(ScalarExpression::Binary {
                op: BinaryOperator::Minus,
                left_expr: left,
                right_expr: right,
                evaluator: None,
                ty: LogicalType::Integer,
            });
            let predicate = arena.alloc_expression(ScalarExpression::Binary {
                op: BinaryOperator::GtEq,
                left_expr: col_expr,
                right_expr: boundary,
                evaluator: None,
                ty: LogicalType::Boolean,
            });
            let index = IndexInfo {
                meta,
                lookup: Some(lookup),
                residual_predicate: has_residual.then_some(predicate),
                sort_option: sort.clone(),
                covered: false,
                cover_mapping: None,
                sort_elimination_hint: None,
                stream_aggregate_hint: None,
            };
            let mut other = index.clone();
            other.meta = arena.alloc_index(IndexMeta {
                id: 2,
                columns: vec![IndexedColumn { id: 1, position: 0 }],
                table_id: 0,
                pk_ty: LogicalType::Integer,
                value_ty: vec![LogicalType::Integer.into()],
                name: "other".into(),
                ty: IndexType::Normal,
            });
            let mut scan = LogicalPlan::new(
                Operator::TableScan(TableScanOperator {
                    table_id: 0,
                    deserializers: crate::storage::deserializers_for_test(vec![column]),
                    limit: (None, None),
                    index_infos: vec![index.clone(), other.clone()],
                    with_pk: false,
                    predicate: None,
                }),
                Childrens::None,
            );
            scan.physical_option = Some(PhysicalOption::new(
                PlanImpl::IndexScan(Box::new(index.clone())),
                sort.clone(),
                RowCountOption::Unknown,
            ));
            let filter = FilterOperator {
                predicate,
                having: false,
                is_optimized: true,
            };
            let plan = LogicalPlan::new(
                Operator::Filter(filter.clone()),
                Childrens::Only(Box::new(scan)),
            );
            let mut expected_index = index.clone();
            if should_change {
                expected_index.lookup = Some(IndexLookup::Static(expected.clone()));
            }
            let Childrens::Only(scan) = plan.childrens.as_ref() else {
                panic!("expected scan")
            };
            let Operator::TableScan(_) = &scan.operator else {
                panic!("expected table scan")
            };
            let Some(PhysicalOption {
                plan: PlanImpl::IndexScan(info),
                ..
            }) = &scan.physical_option
            else {
                panic!("expected index scan")
            };
            if !matches!(info.lookup, Some(IndexLookup::Static(_))) {
                continue;
            }
            let mut exec_buffer = crate::execution::ExecBuffer::default();
            let functions = (
                &Default::default(),
                &Default::default(),
                &Default::default(),
            );
            let mut exec_arena = ExecArena::new(context, functions, &transaction);
            let mut execution_arena =
                crate::execution::ExecContext::new(&mut exec_buffer, &mut exec_arena);
            let mut ranges = Cow::Owned(Range::Dummy);
            IndexScan::bind_ranges(
                info,
                info.lookup.as_ref().expect("lookup"),
                &mut execution_arena,
                &mut arena,
                &mut ranges,
            )?;
            let expected_range = match &expected_index.lookup {
                Some(IndexLookup::Static(range)) => range,
                _ => unreachable!(),
            };
            if let IndexLookup::Static(original) = index.lookup.as_ref().unwrap() {
                let want = if should_change {
                    expected_range
                } else {
                    original
                };
                assert_eq!(&*ranges, want);
            }
            assert_eq!(
                scan.physical_option.as_ref().unwrap().plan,
                PlanImpl::IndexScan(Box::new(index.clone()))
            );
            assert_eq!(scan.physical_option.as_ref().unwrap().sort_option(), &sort);
            assert_eq!(plan.operator, Operator::Filter(filter));
            assert_eq!(
                arena.expression(boundary),
                &ScalarExpression::Binary {
                    op: BinaryOperator::Minus,
                    left_expr: left,
                    right_expr: right,
                    evaluator: None,
                    ty: LogicalType::Integer,
                }
            );
        }
        Ok(())
    }

    #[test]
    async fn parameter_order_dependent_predicates_remain_correct() -> Result<(), DatabaseError> {
        fn has_filter(plan: &LogicalPlan) -> bool {
            matches!(
                &plan.operator,
                Operator::Filter(_)
                    | Operator::TableScan(TableScanOperator {
                        predicate: Some(_),
                        ..
                    })
            ) || plan.childrens.iter().any(has_filter)
        }

        let mut db = DataBaseBuilder::path(".")
            .histogram_buckets(2)
            .build_in_memory()
            .await?;
        db.ddl("create table parameter_order(id int primary key)")
            .await?;
        db.run("insert into parameter_order values(1),(2),(3),(4)")
            .await?
            .done()
            .await?;
        db.analyze("parameter_order").await?;
        let mut tx = db.new_transaction(false)?;

        let mut lower_bounds = db.program_sql(
            "select id from parameter_order where id >= $1 and id >= $2 order by id",
            &[(1, LogicalType::Integer), (2, LogicalType::Integer)],
        )?;
        assert!(has_filter(lower_bounds.executor.plan()));
        let mut iter = lower_bounds
            .execute(
                &mut tx,
                [
                    (1, DataValue::Int32(3).into()),
                    (2, DataValue::Int32(1).into()),
                ],
            )
            .await?;
        let mut rows = Vec::new();
        while iter
            .next_tuple(|_, row| rows.push(row.value_at(0).clone()))
            .await?
            .is_some()
        {}
        iter.done().await?;
        assert_eq!(rows, vec![DataValue::Int32(3), DataValue::Int32(4)]);

        let mut equalities = db.program_sql(
            "select id from parameter_order where id = $1 and id = $2",
            &[(1, LogicalType::Integer), (2, LogicalType::Integer)],
        )?;
        let mut iter = equalities
            .execute(
                &mut tx,
                [
                    (1, DataValue::Int32(2).into()),
                    (2, DataValue::Int32(2).into()),
                ],
            )
            .await?;
        assert_eq!(
            iter.next_tuple(|_, row| row.value_at(0).clone()).await?,
            Some(DataValue::Int32(2))
        );
        assert!(iter.next_tuple(|_, _| ()).await?.is_none());
        iter.done().await?;

        let mut iter = equalities
            .execute(
                &mut tx,
                [
                    (1, DataValue::Int32(2).into()),
                    (2, DataValue::Int32(3).into()),
                ],
            )
            .await?;
        assert!(iter.next_tuple(|_, _| ()).await?.is_none());
        iter.done().await?;

        let mut unions = db.program_sql(
            "select id from parameter_order where (id=$1 or id=$2) and id>$3 order by id",
            &[
                (1, LogicalType::Integer),
                (2, LogicalType::Integer),
                (3, LogicalType::Integer),
            ],
        )?;
        for (first, second, lower, expected) in [
            (
                DataValue::Int32(1),
                DataValue::Int32(4),
                DataValue::Int32(2),
                vec![DataValue::Int32(4)],
            ),
            (
                DataValue::Int32(4),
                DataValue::Int32(1),
                DataValue::Int32(0),
                vec![DataValue::Int32(1), DataValue::Int32(4)],
            ),
            (
                DataValue::Int32(2),
                DataValue::Int32(2),
                DataValue::Int32(0),
                vec![DataValue::Int32(2)],
            ),
            (
                DataValue::Null,
                DataValue::Int32(3),
                DataValue::Int32(0),
                vec![DataValue::Int32(3)],
            ),
            (
                DataValue::Int32(1),
                DataValue::Int32(4),
                DataValue::Null,
                vec![],
            ),
        ] {
            let mut iter = unions
                .execute(
                    &mut tx,
                    [(1, first.into()), (2, second.into()), (3, lower.into())],
                )
                .await?;
            let mut rows = Vec::new();
            while iter
                .next_tuple(|_, row| rows.push(row.value_at(0).clone()))
                .await?
                .is_some()
            {}
            iter.done().await?;
            assert_eq!(rows, expected);
        }
        Ok(())
    }

    #[test]
    async fn repeated_execution_and_null_do_not_stale_parameters() -> Result<(), DatabaseError> {
        let db = DataBaseBuilder::path(".").build_in_memory().await?;
        let mut plan = db.program_sql(
            "values ($1 + $2), ($2)",
            &[(1, LogicalType::Integer), (2, LogicalType::Integer)],
        )?;
        let mut tx = db.new_transaction(false)?;
        for (value, expected) in [
            (DataValue::Null, DataValue::Null),
            (DataValue::Int32(3), DataValue::Int32(13)),
        ] {
            let mut iter = plan
                .execute(
                    &mut tx,
                    [(1, DataValue::Int32(10).into()), (2, value.clone().into())],
                )
                .await?;
            assert_eq!(
                iter.next_tuple(|_, row| row.value_at(0).clone()).await?,
                Some(expected)
            );
            assert_eq!(
                iter.next_tuple(|_, row| row.value_at(0).clone()).await?,
                Some(value)
            );
            assert!(iter.next_tuple(|_, _| ()).await?.is_none());
            iter.done().await?;
        }

        assert!(matches!(
            plan.execute(&mut tx, [(1, DataValue::Int32(10).into())]).await,
            Err(DatabaseError::ParametersNotFound { name, .. }) if name == "$2"
        ));
        let mut iter = plan
            .execute(
                &mut tx,
                [
                    (1, DataValue::Int32(10).into()),
                    (2, DataValue::Int32(4).into()),
                ],
            )
            .await?;
        assert_eq!(
            iter.next_tuple(|_, row| row.value_at(0).clone()).await?,
            Some(DataValue::Int32(14))
        );
        iter.done().await?;

        Ok(())
    }

    fn index_range(plan: &LogicalPlan) -> Option<&Range> {
        plan.physical_option
            .as_ref()
            .and_then(|option| match &option.plan {
                PlanImpl::IndexScan(info) => match &info.lookup {
                    Some(IndexLookup::Static(range)) => Some(range),
                    _ => None,
                },
                _ => None,
            })
            .or_else(|| plan.childrens.iter().find_map(index_range))
    }

    #[test]
    async fn null_parameters_empty_index_ranges() -> Result<(), DatabaseError> {
        let mut db = DataBaseBuilder::path(".")
            .histogram_buckets(2)
            .build_in_memory()
            .await?;
        db.ddl("create table t(w int, k int, primary key(w,k))")
            .await?;
        db.run("insert into t values(1,1),(1,2),(2,1),(2,2),(2,4)")
            .await?
            .done()
            .await?;
        db.analyze("t").await?;
        let ty = LogicalType::Integer;
        let mut tx = db.new_transaction(false)?;
        // A NULL bound used to reach storage as a NULL key: the composite scope below became
        // `(2, NULL) .. (2, 5)`, an inverted range, and `w < NULL` scanned every row.
        for (sql, params) in [
            (
                "select k from t where w = $1 and k < $2 and k >= $3",
                vec![
                    (1, DataValue::Int32(2).into()),
                    (2, DataValue::Int32(5).into()),
                    (3, DataValue::Null.into()),
                ],
            ),
            (
                "select k from t where w < $1",
                vec![(1, DataValue::Null.into())],
            ),
            (
                "select k from t where w = $1",
                vec![(1, DataValue::Null.into())],
            ),
        ] {
            let mut plan = db.program_sql(
                sql,
                &(1..=params.len())
                    .map(|id| (id, ty.clone()))
                    .collect::<Vec<_>>(),
            )?;
            assert!(index_range(plan.executor.plan()).is_some(), "{sql}");
            let mut iter = plan.execute(&mut tx, &params).await?;
            assert!(iter.next_tuple(|_, _| ()).await?.is_none(), "{sql}");
            iter.done().await?;
        }

        Ok(())
    }

    #[test]
    async fn composite_index_ranges_bind_for_each_execution() -> Result<(), DatabaseError> {
        let mut db = DataBaseBuilder::path(".")
            .histogram_buckets(2)
            .build_in_memory()
            .await?;
        db.ddl("create table t(w int, k int, primary key(w,k))")
            .await?;
        db.run("insert into t values(1,1),(1,2),(1,3),(2,1),(2,2),(2,4)")
            .await?
            .done()
            .await?;
        db.analyze("t").await?;
        let mut tx = db.new_transaction(false)?;
        let mut plan = db.program_sql(
            "select k from t where w=$1 and k >= $2 and k < $3 order by k",
            &[
                (1, LogicalType::Integer),
                (2, LogicalType::Integer),
                (3, LogicalType::Integer),
            ],
        )?;
        assert!(index_range(plan.executor.plan()).is_some());
        let mut iter = plan
            .execute(
                &mut tx,
                [
                    (1, DataValue::Int32(2).into()),
                    (2, DataValue::Int32(2).into()),
                    (3, DataValue::Int32(5).into()),
                ],
            )
            .await?;
        let mut rows = Vec::new();
        while iter
            .next_tuple(|_, row| rows.push(row.value_at(0).clone()))
            .await?
            .is_some()
        {}
        iter.done().await?;
        assert_eq!(rows, vec![DataValue::Int32(2), DataValue::Int32(4)]);
        let mut iter = plan
            .execute(
                &mut tx,
                [
                    (1, DataValue::Int32(1).into()),
                    (2, DataValue::Int32(1).into()),
                    (3, DataValue::Int32(2).into()),
                ],
            )
            .await?;
        assert_eq!(
            iter.next_tuple(|_, row| row.value_at(0).clone()).await?,
            Some(DataValue::Int32(1))
        );
        assert!(iter.next_tuple(|_, _| ()).await?.is_none());
        iter.done().await?;

        // The lower bound is computed only after binding; it must still be
        // intersected with the prepared upper bound instead of scanning the
        // whole equality prefix and filtering rows afterwards.
        let mut plan = db.program_sql(
            "select k from t where w=$1 and k<$2 and k>=($3-20)",
            &[
                (1, LogicalType::Integer),
                (2, LogicalType::Integer),
                (3, LogicalType::Integer),
            ],
        )?;
        plan.arena.parent_mut().bind(&[
            (1, DataValue::Int32(2).into()),
            (2, DataValue::Int32(5).into()),
            (3, DataValue::Int32(22).into()),
        ])?;
        fn find_scan(plan: &LogicalPlan) -> Option<&LogicalPlan> {
            matches!(plan.operator, Operator::TableScan(_))
                .then_some(plan)
                .or_else(|| plan.childrens.iter().find_map(find_scan))
        }
        let scan = find_scan(plan.executor.plan()).expect("table scan");
        let Operator::TableScan(_) = &scan.operator else {
            unreachable!()
        };
        let Some(PhysicalOption {
            plan: PlanImpl::IndexScan(info),
            ..
        }) = &scan.physical_option
        else {
            panic!("expected index scan")
        };
        // `$3 - 20` is computed when the range is bound, so the whole predicate is the range.
        fn has_filter(plan: &LogicalPlan) -> bool {
            matches!(
                &plan.operator,
                Operator::Filter(_)
                    | Operator::TableScan(TableScanOperator {
                        predicate: Some(_),
                        ..
                    })
            ) || plan.childrens.iter().any(has_filter)
        }
        assert!(matches!(
            &info.lookup,
            Some(IndexLookup::Static(Range::Scope {
                min: Bound::Included(RangeValue::Computed(_)),
                ..
            }))
        ));
        assert!(info.residual_predicate.is_none());
        assert!(!has_filter(plan.executor.plan()));
        let tables = TableCache::default();
        let context = &tables;
        let storage = crate::storage::new_test_storage().await;
        let transaction = storage.transaction()?;
        let mut exec_buffer = crate::execution::ExecBuffer::default();
        let functions = (
            &Default::default(),
            &Default::default(),
            &Default::default(),
        );
        let mut exec_arena = ExecArena::new(context, functions, &transaction);
        let mut execution_arena =
            crate::execution::ExecContext::new(&mut exec_buffer, &mut exec_arena);
        let mut ranges = Cow::Owned(Range::Dummy);
        IndexScan::bind_ranges(
            info,
            info.lookup.as_ref().expect("lookup"),
            &mut execution_arena,
            &mut plan.arena,
            &mut ranges,
        )?;
        assert_eq!(
            &*ranges,
            &Range::Scope {
                min: Bound::Included(
                    DataValue::Tuple(vec![DataValue::Int32(2), DataValue::Int32(2),]).into()
                ),
                max: Bound::Excluded(
                    DataValue::Tuple(vec![DataValue::Int32(2), DataValue::Int32(5),]).into()
                ),
            }
        );

        // The computed bound follows each execution's parameters, and a NULL one matches nothing.
        let mut tx = db.new_transaction(false)?;
        for (lower, expected) in [
            (DataValue::Int32(22), vec![2, 4]),
            (DataValue::Int32(24), vec![4]),
            (DataValue::Null, vec![]),
        ] {
            let mut iter = plan
                .execute(
                    &mut tx,
                    [
                        (1, DataValue::Int32(2).into()),
                        (2, DataValue::Int32(5).into()),
                        (3, lower.into()),
                    ],
                )
                .await?;
            let mut rows = Vec::new();
            while let Some(k) = iter.next_tuple(|_, row| row.value_at(0).clone()).await? {
                rows.push(k);
            }
            let expected = expected
                .into_iter()
                .map(DataValue::Int32)
                .collect::<Vec<_>>();
            assert_eq!(rows, expected);
        }
        Ok(())
    }

    #[test]
    async fn rerun_rebuilds_materialized_subquery() -> Result<(), DatabaseError> {
        let mut db = DataBaseBuilder::path(".").build_in_memory().await?;
        db.ddl("create table t1 (c1 int primary key, name varchar)")
            .await?;
        db.ddl("create table t2 (c1 int primary key, name varchar)")
            .await?;
        db.run("insert into t1 values (0, 'a'), (1, 'b'), (2, 'c'), (3, 'd')")
            .await?
            .done()
            .await?;
        let mut plan =
            db.program_sql("select c1 from t1 where name in (select name from t2)", &[])?;

        // Each execution runs in its own transaction and must see what the previous one missed.
        for (insert, expected) in [
            ("insert into t2 values (0, 'b')", vec![1]),
            ("insert into t2 values (1, 'd')", vec![1, 3]),
        ] {
            db.run(insert).await?.done().await?;
            let mut tx = db.new_transaction(true)?;
            let mut iter = plan.execute(&mut tx, []).await?;
            let mut rows = Vec::new();
            while let Some(c1) = iter.next_tuple(|_, row| row.value_at(0).clone()).await? {
                rows.push(c1);
            }
            iter.done().await?;
            tx.commit().await?;
            let expected = expected
                .into_iter()
                .map(DataValue::Int32)
                .collect::<Vec<_>>();
            assert_eq!(rows, expected);
        }
        Ok(())
    }
}
// GRCOV_EXCL_STOP
