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
use crate::execution::{
    build_read, DDLApply, ExecBuilder, ExecContext, ExecNode, ExecutorNode, WriteExecutor,
};
use crate::iter_ext::Itertools;
use crate::optimizer::core::histogram::{
    HistogramBuilder, HistogramMetaBuilder, DEFAULT_HLL_PRECISION,
    DEFAULT_STATISTICS_RELATIVE_ERROR,
};
use crate::optimizer::core::statistics_meta::IndexStatistics;
use crate::planner::operator::analyze::AnalyzeOperator;
use crate::planner::LogicalPlan;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::{table_codec::TableCodec, StorageTransaction};
use crate::types::index::{IndexId, IndexMetaRef};
use crate::types::tuple::TupleLike;
use crate::types::value::{DataValue, Utf8Type};
use crate::types::{CharLengthUnits, ColumnId};
use ordered_float::OrderedFloat;
use std::borrow::Cow;
use std::fmt::{self, Formatter};
use std::mem;

const DEFAULT_NUM_OF_BUCKETS: usize = 10;

pub struct Analyze<'a> {
    table_id: TableId,
    input: ExecNode<'a>,
    // Set once the statement ran; cleared when the executor is reset.
    done: bool,
    histogram_buckets: Option<usize>,
    hll_precision: Option<u8>,
    statistics_relative_error: Option<OrderedFloat<f64>>,
}

impl<'a> WriteExecutor<'a> for Analyze<'a> {
    type Input = (&'a AnalyzeOperator, &'a LogicalPlan);

    fn into_executor<B: ExecBuilder>(
        (
            AnalyzeOperator {
                table_id,
                histogram_buckets,
                hll_precision,
                statistics_relative_error,
                ..
            },
            input_plan,
        ): Self::Input,
        arena: &mut B,
        plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let input = build_read(arena, plan_arena, input_plan);
        ExecNode::Analyze(Box::new(Analyze {
            table_id: *table_id,
            input,
            done: false,
            histogram_buckets: *histogram_buckets,
            hll_precision: *hll_precision,
            statistics_relative_error: *statistics_relative_error,
        }))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for Analyze<'a> {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        self.done = false;
        self.input.reset(arena, plan_arena).await
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        if mem::replace(&mut self.done, true) {
            arena.finish();
            return Ok(());
        }
        let input = &mut self.input;

        let hll_precision = self.hll_precision.unwrap_or(DEFAULT_HLL_PRECISION);
        let relative_error = self
            .statistics_relative_error
            .map_or(DEFAULT_STATISTICS_RELATIVE_ERROR, |error| error.0);
        let table = arena
            .table_cache()
            .get(&self.table_id)
            .ok_or(DatabaseError::TableNotFound)?;
        let (mut columns, mut builders) = {
            let columns = table
                .columns()
                .enumerate()
                .map(|(position, column)| {
                    let column = plan_arena.column(*column);
                    let Some(column_id) = column.id() else {
                        return Err(DatabaseError::invalid_column(column.name()));
                    };
                    Ok((
                        column_id,
                        position,
                        HistogramMetaBuilder::new(hll_precision)?,
                    ))
                })
                .collect::<Result<Vec<_>, DatabaseError>>()?;
            let indexes = table
                .indexes()
                .map(|&index_ref| {
                    let index = plan_arena.index(index_ref);
                    let index_id = index.id;
                    let builder = HistogramBuilder::new(index, relative_error, hll_precision)?;
                    Ok(State {
                        index_id,
                        index: index_ref,
                        prefix_index: index.has_prefix().then_some(index_ref),
                        builder,
                        histogram_buckets: self.histogram_buckets,
                    })
                })
                .collect::<Result<Vec<_>, DatabaseError>>()?;
            (columns, indexes)
        };

        while input.next_tuple(arena, plan_arena).await? {
            let tuple = arena.take_tuple();
            for (_, position, builder) in &mut columns {
                builder.append(tuple.value_at(*position));
            }
            for State {
                index,
                builder,
                prefix_index,
                ..
            } in builders.iter_mut()
            {
                let columns = &plan_arena.index(*index).columns;
                let value = match columns.as_slice() {
                    [column] => Cow::Borrowed(tuple.value_at(column.position)),
                    _ => Cow::Owned(DataValue::Tuple(
                        columns
                            .iter()
                            .map(|column| tuple.value_at(column.position).clone())
                            .collect(),
                    )),
                };
                let key = match prefix_index {
                    Some(index) => plan_arena.index(*index).truncate_key(value)?,
                    None => value.into_owned(),
                };
                builder.append(key)?;
            }
        }
        let mut state = arena.local_state(plan_arena);
        let (transaction, table_codec, ddl_apply) = state.write_transaction_codec_ddl_apply_mut();
        let values = Self::persist_statistics(
            self.table_id,
            table.name(),
            columns,
            builders,
            ddl_apply,
            transaction,
            table_codec,
            plan_arena,
        )
        .await?;

        arena.produce(crate::types::tuple::Tuple::new(None, values).into());
        Ok(())
    }
}

struct State {
    index_id: IndexId,
    prefix_index: Option<IndexMetaRef>,
    index: IndexMetaRef,
    builder: HistogramBuilder,
    histogram_buckets: Option<usize>,
}

#[maybe_async]
impl<'a> Analyze<'a> {
    #[allow(clippy::too_many_arguments)]
    async fn persist_statistics<U: StorageTransaction>(
        table_id: TableId,
        table_name: &str,
        columns: Vec<(ColumnId, usize, HistogramMetaBuilder)>,
        builders: Vec<State>,
        applies: &mut Vec<DDLApply>,
        transaction: &mut U,
        table_codec: &mut TableCodec,
        plan_arena: &(dyn MetaArena + '_),
    ) -> Result<Vec<DataValue>, DatabaseError> {
        let mut values = Vec::with_capacity(builders.len());
        for (column_id, _, builder) in columns {
            let meta = builder.build();
            transaction
                .save_column_statistics(table_codec, table_id, column_id, &meta, plan_arena)
                .await?;
            applies.push(DDLApply::UpsertColumnStatistics {
                table_id,
                column_id,
                meta,
            });
        }

        for State {
            index_id,
            builder,
            histogram_buckets,
            ..
        } in builders
        {
            let (histogram, sketch, top_n) =
                builder.build(histogram_buckets.unwrap_or(DEFAULT_NUM_OF_BUCKETS))?;
            let meta = IndexStatistics::new(histogram, sketch, top_n);

            // Re-analysis can write fewer buckets than the previous histogram.
            transaction
                .remove_index_statistics(table_codec, table_id, index_id)
                .await?;
            transaction.save_index_statistics(table_codec, table_id, meta.clone(), plan_arena)?;
            applies.push(DDLApply::UpsertIndexStatistics {
                table_id,
                index_id,
                meta,
            });
            values.push(DataValue::Utf8 {
                value: format!("{table_name}/{index_id}").into(),
                ty: Utf8Type::Variable(None),
                unit: CharLengthUnits::Characters,
            });
        }

        Ok(values)
    }
}

impl fmt::Display for AnalyzeOperator {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        let indexes = self.index_metas.iter().join(", ");

        write!(f, "Analyze {} -> [{}]", self.table_id, indexes)?;

        Ok(())
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod test {
    use crate::db::{CatalogKind, DataBaseBuilder, Database};
    use crate::errors::DatabaseError;
    use crate::execution::dml::analyze::DEFAULT_NUM_OF_BUCKETS;
    use crate::expression::range_detacher::Range;
    use crate::iter_ext::Itertools;
    use crate::optimizer::core::cm_sketch::COUNT_MIN_SKETCH_STORAGE_PAGE_LEN;
    use crate::optimizer::core::histogram::{HistogramMetaBuilder, DEFAULT_HLL_PRECISION};
    use crate::optimizer::core::statistics_meta::StatisticMetaLoader;
    use crate::storage::table_codec::TableCodec;
    use crate::storage::{InnerIter, Storage, StorageTransaction};
    use crate::types::value::DataValue;
    use std::ops::Bound;
    use tempfile::TempDir;

    #[test]
    async fn test_analyze() -> Result<(), DatabaseError> {
        test_column_and_index_statistics_roundtrip().await?;
        test_meta_loader_uses_cache().await?;
        test_meta_loader_negative_cache().await?;
        test_clean_expired_index().await?;
        test_hll_precision_is_configurable().await?;
        test_statistics_relative_error_is_configurable().await?;

        Ok(())
    }

    async fn test_hll_precision_is_configurable() -> Result<(), DatabaseError> {
        let (rows, distinct) = (1000, 500);
        let ndv_with = |precision: u8| -> Result<usize, DatabaseError> {
            let mut builder = HistogramMetaBuilder::new(precision)?;
            for i in 0..rows {
                builder.append(&DataValue::Int32(i % distinct));
            }
            Ok(builder.build().distinct_values_len())
        };
        let (coarse, default) = (ndv_with(4)?, ndv_with(DEFAULT_HLL_PRECISION)?);
        // Precision 4 has 16 registers, so its estimate must differ from the default sketch.
        assert_ne!(coarse, default);

        let values = (0..rows)
            .map(|i| format!("({i}, {})", i % distinct))
            .join(", ");
        for (builder, expected) in [
            (DataBaseBuilder::path("."), default),
            (DataBaseBuilder::path(".").hll_precision(4), coarse),
        ] {
            let mut kite_sql = builder.build_in_memory().await?;
            kite_sql
                .ddl("create table t1 (id int primary key, a int)")
                .await?;
            kite_sql.ddl("create index idx_a on t1 (a)").await?;
            kite_sql
                .run(format!("insert into t1 values {values}"))
                .await?
                .done()
                .await?;
            kite_sql.analyze("t1").await?;

            let table_name = "t1".to_string();
            let table_id = kite_sql
                .state
                .names()
                .table(kite_sql.state.table_cache(), "t1")
                .unwrap()
                .id();
            let a_id = *kite_sql
                .state
                .names()
                .table(kite_sql.state.table_cache(), &table_name)
                .unwrap()
                .get_column_id_by_name("a")
                .unwrap();
            let loader = StatisticMetaLoader::new(kite_sql.state.meta_cache());
            let column = loader.load_column(table_id, a_id).unwrap();
            assert_eq!(column.distinct_values_len(), expected);
            let index = loader.load(table_id, 1)?.unwrap();
            assert_eq!(index.histogram().distinct_values_len(), expected);
        }
        Ok(())
    }

    async fn test_statistics_relative_error_is_configurable() -> Result<(), DatabaseError> {
        // Count-Min width is next_power_of_two(2 / error): 0.001 -> 2048, 0.01 -> 256,
        // and error_bound(n) = ceil(2n / width).
        for (builder, width) in [
            (DataBaseBuilder::path("."), 2048),
            (
                DataBaseBuilder::path(".").statistics_relative_error(0.01),
                256,
            ),
        ] {
            let mut kite_sql = builder.build_in_memory().await?;
            kite_sql.ddl("create table t1 (a int primary key)").await?;
            let values = (0..DEFAULT_NUM_OF_BUCKETS)
                .map(|i| format!("({i})"))
                .join(", ");
            kite_sql
                .run(format!("insert into t1 values {values}"))
                .await?
                .done()
                .await?;
            kite_sql.analyze("t1").await?;

            let table_id = kite_sql
                .state
                .names()
                .table(kite_sql.state.table_cache(), "t1")
                .unwrap()
                .id();
            let loader = StatisticMetaLoader::new(kite_sql.state.meta_cache());
            let index = loader.load(table_id, 0)?.unwrap();
            assert_eq!(index.sketch().error_bound(width), 2);
        }
        Ok(())
    }

    async fn create_table<S: Storage>(
        database: &mut Database<S>,
        sql: &str,
    ) -> Result<(), DatabaseError> {
        database.ddl(sql).await
    }

    async fn create_index<S: Storage>(
        database: &mut Database<S>,
        sql: &str,
    ) -> Result<(), DatabaseError> {
        database.ddl(sql).await
    }

    async fn test_column_and_index_statistics_roundtrip() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let buckets = 10;
        let storage = crate::storage::new_test_storage().await;
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .histogram_buckets(buckets)
            .build_with_storage(storage.clone())?;

        create_table(
            &mut kite_sql,
            "create table t1 (a int primary key, b int, c varchar)",
        )
        .await?;
        create_index(&mut kite_sql, "create index b_index on t1 (b)").await?;
        create_index(&mut kite_sql, "create index p_index on t1 (a, b)").await?;

        // Keep this fixture independent of the default histogram bucket count.
        for i in 0..101 {
            kite_sql
                .run(format!("insert into t1 values({i}, {}, NULL)", i % 20))
                .await?
                .done()
                .await?;
        }
        kite_sql.analyze("t1").await?;

        let table_name = "t1".to_string();
        let table_id = kite_sql
            .state
            .names()
            .table(kite_sql.state.table_cache(), "t1")
            .unwrap()
            .id();
        let loader = StatisticMetaLoader::new(kite_sql.state.meta_cache());

        let table = kite_sql
            .state
            .names()
            .table(kite_sql.state.table_cache(), &table_name)
            .unwrap();
        let a_id = *table.get_column_id_by_name("a").unwrap();
        let b_id = *table.get_column_id_by_name("b").unwrap();
        let c_id = *table.get_column_id_by_name("c").unwrap();
        let statistics_meta_pk_index = loader.load(table_id, 0)?.unwrap();
        assert_eq!(statistics_meta_pk_index.index_id(), 0);
        assert_eq!(statistics_meta_pk_index.histogram().values_len(), 101);
        assert_eq!(statistics_meta_pk_index.histogram().buckets_len(), buckets);

        let statistics_meta_b_index = loader.load(table_id, 1)?.unwrap();
        assert_eq!(statistics_meta_b_index.index_id(), 1);
        assert_eq!(statistics_meta_b_index.histogram().values_len(), 101);
        assert_eq!(statistics_meta_b_index.histogram().buckets_len(), buckets);

        let statistics_meta_p_index = loader.load(table_id, 2)?.unwrap();
        assert_eq!(statistics_meta_p_index.index_id(), 2);
        assert_eq!(statistics_meta_p_index.histogram().values_len(), 101);
        assert_eq!(statistics_meta_p_index.histogram().buckets_len(), buckets);
        for (column, distinct) in [(a_id, 101), (b_id, 20)] {
            let meta = loader.load_column(table_id, column).unwrap();
            assert_eq!(meta.values_len(), 101);
            assert_eq!(meta.distinct_values_len(), distinct);
            assert_eq!(meta.buckets_len(), 0);
        }
        let unindexed = loader.load_column(table_id, c_id).unwrap();
        assert_eq!(unindexed.values_len(), 0);
        assert_eq!(unindexed.null_count(), 101);
        assert_eq!(unindexed.distinct_values_len(), 0);
        let expected_frequency = loader.collect_count(
            table_id,
            1,
            &Range::Eq(DataValue::Int32(7).into()),
            &mut Vec::new(),
        )?;

        // Reload the stored parts instead of reusing ANALYZE's in-memory cache.
        drop(kite_sql);
        let mut reopened =
            DataBaseBuilder::path(temp_dir.path()).build_with_storage(storage.clone())?;
        reopened
            .load(CatalogKind::Table(table_name.clone()))
            .await?;
        let loader = StatisticMetaLoader::new(reopened.state.meta_cache());
        for index in 0..=2 {
            let meta = loader.load(table_id, index)?.unwrap();
            assert_eq!(meta.index_id(), index);
            assert_eq!(meta.histogram().values_len(), 101);
            assert_eq!(meta.histogram().buckets_len(), buckets);
        }
        assert_eq!(
            loader.collect_count(
                table_id,
                1,
                &Range::Eq(DataValue::Int32(7).into()),
                &mut Vec::new()
            )?,
            expected_frequency
        );
        assert_eq!(
            loader
                .load_column(table_id, a_id)
                .unwrap()
                .distinct_values_len(),
            101
        );
        assert_eq!(
            loader
                .load_column(table_id, b_id)
                .unwrap()
                .distinct_values_len(),
            20
        );
        assert_eq!(
            loader.load_column(table_id, c_id).unwrap().null_count(),
            101
        );
        reopened.ddl("drop index t1.b_index").await?;
        let loader = StatisticMetaLoader::new(reopened.state.meta_cache());
        assert!(loader.load(table_id, 1)?.is_none());
        assert_eq!(
            loader
                .load_column(table_id, b_id)
                .unwrap()
                .distinct_values_len(),
            20
        );
        let tx = reopened.storage.transaction()?;
        assert!(tx
            .index_statistics(
                &mut TableCodec::default(),
                0,
                1,
                reopened.state.table_arena().borrow_mut()
            )
            .await?
            .is_none());
        assert_eq!(
            tx.column_statistics(
                &mut TableCodec::default(),
                0,
                b_id,
                reopened.state.table_arena().borrow_mut()
            )
            .await?
            .unwrap()
            .distinct_values_len(),
            20
        );
        drop(tx);
        reopened.ddl("alter table t1 drop column c").await?;
        let tx = reopened.storage.transaction()?;
        assert!(tx
            .column_statistics(
                &mut TableCodec::default(),
                0,
                c_id,
                reopened.state.table_arena().borrow_mut()
            )
            .await?
            .is_none());
        assert!(tx
            .column_statistics(
                &mut TableCodec::default(),
                0,
                a_id,
                reopened.state.table_arena().borrow_mut()
            )
            .await?
            .is_some());
        drop(tx);
        let mut iter = reopened
            .run("select a from t1 where b=7 order by a")
            .await?;
        let mut rows = Vec::new();
        while iter
            .next_tuple(|_, row| rows.push(row[0].clone()))
            .await?
            .is_some()
        {}
        iter.done().await?;
        assert_eq!(rows, [7, 27, 47, 67, 87].map(DataValue::Int32));

        // Re-analysis must remove stale buckets when the sample shrinks to zero.
        reopened.run("delete from t1").await?.done().await?;
        reopened.analyze("t1").await?;
        let mut codec = TableCodec::default();
        let mut tx = reopened.storage.transaction()?;
        let stored = tx
            .index_statistics(
                &mut codec,
                table_id,
                2,
                reopened.state.table_arena().borrow_mut(),
            )
            .await?
            .unwrap();
        assert_eq!(stored.histogram().buckets_len(), 0);
        assert_eq!(stored.histogram().values_len(), 0);

        // A missing root must not publish partially reconstructed statistics.
        codec.with_index_statistics(
            0,
            2,
            None,
            reopened.state.table_arena().borrow(),
            |key, _| tx.remove(key),
        )?;
        tx.commit().await?;
        drop(reopened);
        let mut reopened =
            DataBaseBuilder::path(temp_dir.path()).build_with_storage(storage.clone())?;
        assert!(
            matches!(reopened.load(CatalogKind::Table(table_name)).await,
            Err(DatabaseError::InvalidValue(message)) if message == "statistics meta is incomplete")
        );
        assert!(reopened.state.meta_cache().indexes.is_empty());
        assert!(reopened.state.meta_cache().columns.is_empty());
        Ok(())
    }

    async fn test_meta_loader_uses_cache() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        create_table(&mut kite_sql, "create table t1 (a int primary key, b int)").await?;
        create_index(&mut kite_sql, "create index b_index on t1 (b)").await?;

        for i in 0..DEFAULT_NUM_OF_BUCKETS + 1 {
            kite_sql
                .run(format!("insert into t1 values({i}, {i})"))
                .await?
                .done()
                .await?;
        }
        kite_sql.analyze("t1").await?;

        let table_id = kite_sql
            .state
            .names()
            .table(kite_sql.state.table_cache(), "t1")
            .unwrap()
            .id();
        let loader = StatisticMetaLoader::new(kite_sql.state.meta_cache());
        assert!(loader.load(table_id, 1)?.is_some());
        assert_eq!(
            loader
                .collect_count(
                    table_id,
                    1,
                    &Range::Eq(DataValue::Int32(7).into()),
                    &mut Vec::new()
                )?
                .map(|(rows, _)| rows),
            Some(1)
        );
        let mut transaction = kite_sql.storage.transaction()?;
        let mut table_codec = TableCodec::default();
        let keys: Vec<Vec<u8>> = table_codec
            .with_index_statistics_bound(0, 1, async |min, max, pool| {
                let mut iter = transaction
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?;
                let mut keys = Vec::new();
                while let Some((key, _)) = iter.try_next().await? {
                    keys.push(key.to_vec());
                }
                Ok(keys)
            })
            .await?;
        for key in keys {
            transaction.remove(&key)?;
        }

        let loader = StatisticMetaLoader::new(kite_sql.state.meta_cache());
        assert!(loader.load(table_id, 1)?.is_some());
        assert_eq!(
            loader
                .collect_count(
                    table_id,
                    1,
                    &Range::Eq(DataValue::Int32(7).into()),
                    &mut Vec::new()
                )?
                .map(|(rows, _)| rows),
            Some(1)
        );

        Ok(())
    }

    async fn test_meta_loader_negative_cache() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        create_table(&mut kite_sql, "create table t1 (a int primary key, b int)").await?;
        create_index(&mut kite_sql, "create index b_index on t1 (b)").await?;

        let table_id = kite_sql
            .state
            .names()
            .table(kite_sql.state.table_cache(), "t1")
            .unwrap()
            .id();
        let loader = StatisticMetaLoader::new(kite_sql.state.meta_cache());
        assert!(loader.load(table_id, 1)?.is_none());

        assert!(!kite_sql
            .state
            .meta_cache()
            .indexes
            .contains_key(&(table_id, 1)));

        Ok(())
    }

    async fn test_clean_expired_index() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        create_table(&mut kite_sql, "create table t1 (a int primary key, b int)").await?;
        create_index(&mut kite_sql, "create index b_index on t1 (b)").await?;
        create_index(&mut kite_sql, "create index p_index on t1 (a, b)").await?;

        for i in 0..DEFAULT_NUM_OF_BUCKETS + 1 {
            kite_sql
                .run(format!("insert into t1 values({i}, {i})"))
                .await?
                .done()
                .await?;
        }
        kite_sql.analyze("t1").await?;

        let count = {
            let transaction = kite_sql.storage.transaction()?;
            let mut table_codec = TableCodec::default();
            table_codec
                .with_statistics_bound(0, async |min, max, pool| {
                    let mut iter = transaction
                        .range(Bound::Included(min), Bound::Included(max), pool)
                        .await?;
                    let mut count = 0;
                    while iter.try_next().await?.is_some() {
                        count += 1;
                    }
                    Ok(count)
                })
                .await?
        };
        assert!(count > 3);

        kite_sql.ddl("alter table t1 drop column b").await?;
        kite_sql.analyze("t1").await?;

        let transaction = kite_sql.storage.transaction()?;
        let mut table_codec = TableCodec::default();
        let keys = table_codec
            .with_statistics_bound(0, async |min, max, pool| {
                let mut iter = transaction
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?;
                let mut keys = 0;
                while iter.try_next().await?.is_some() {
                    keys += 1;
                }
                Ok(keys)
            })
            .await?;
        let table_id = kite_sql
            .state
            .names()
            .table(kite_sql.state.table_cache(), "t1")
            .unwrap()
            .id();
        let loader = StatisticMetaLoader::new(kite_sql.state.meta_cache());
        let index_statistics = loader.load(table_id, 0)?.unwrap();
        let expected_keys = 2
            + 1
            + index_statistics
                .sketch()
                .storage_page_count(COUNT_MIN_SKETCH_STORAGE_PAGE_LEN)
            + 1
            + index_statistics.histogram().buckets_len();
        assert_eq!(keys, expected_keys);
        drop(transaction);
        kite_sql.ddl("drop table t1").await?;
        assert!(kite_sql.state.meta_cache().columns.is_empty());
        assert!(kite_sql.state.meta_cache().indexes.is_empty());
        let transaction = kite_sql.storage.transaction()?;
        table_codec
            .with_statistics_bound(0, async |min, max, pool| {
                assert!(transaction
                    .range(Bound::Included(min), Bound::Included(max), pool)
                    .await?
                    .try_next()
                    .await?
                    .is_none());
                Ok(())
            })
            .await?;
        Ok(())
    }
}
// GRCOV_EXCL_STOP
