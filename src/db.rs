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

mod program;
mod session;
pub use crate::ast::Statement;
use crate::binder::{Binder, BinderContext};
use crate::dialect::{DynDialect, GenericSqlDialect, SqlDialect};
use crate::errors::DatabaseError;
pub use crate::execution::Executor;
use crate::execution::{DDLApply, ExecArena, ExecBuffer, TxnPtr};
use crate::expression::function::aggregate::AggFunctionImpl;
use crate::expression::function::scala::ScalarFunctionImpl;
use crate::expression::function::table::{
    ArcTableFunctionImpl, TableFunctionCatalog, TableFunctionImpl,
};
use crate::expression::function::FunctionRegistry;
use crate::expression::window::WindowFunctionKind;
use crate::function::abs::Abs;
use crate::function::char_length::CharLength;
use crate::function::concat_ws::ConcatWs;
#[cfg(feature = "time")]
use crate::function::current_date::CurrentDate;
#[cfg(feature = "time")]
use crate::function::current_timestamp::CurrentTimeStamp;
use crate::function::lower::Lower;
use crate::function::numbers::Numbers;
use crate::function::octet_length::OctetLength;
use crate::function::upper::Upper;
use crate::maybe_async::MaybeSend;
use crate::optimizer::core::hll;
use crate::optimizer::core::statistics_meta::StatisticMetaLoader;
use crate::optimizer::heuristic::batch::HepBatchStrategy;
use crate::optimizer::heuristic::optimizer::HepOptimizerPipeline;
use crate::optimizer::rule::implementation::ImplementationRuleImpl;
use crate::optimizer::rule::normalization::NormalizationRuleImpl;
#[cfg(feature = "orm")]
use crate::orm::{FromQueryRow, FromTxnRow};
use crate::planner::operator::Operator;
use crate::planner::{ExecMetaArena, LogicalPlan, MetaArena, PlanArena, TableArenaCell};
use crate::serdes::ReferenceDecodeContext;
#[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
use crate::storage::lmdb::{LmdbConfig, LmdbStorage};
#[cfg(not(feature = "async"))]
use crate::storage::memory::MemoryStorage;
#[cfg(all(not(target_arch = "wasm32"), feature = "rocksdb"))]
use crate::storage::rocksdb::{OptimisticRocksStorage, RocksStorage, StorageConfig};
use crate::storage::table_codec::TableCodec;
use crate::storage::{
    CheckpointableStorage, NameMapping, StatisticsMetaCache, Storage, StorageTransaction,
    TableCache, TransactionIsolationLevel, ViewCache,
};
use crate::types::constraint::ReferencedByUpdate;
use crate::types::tuple::{Schema, SchemaView, TupleImpl};
use crate::types::value::DataValue;
use crate::types::LogicalType;
use ordered_float::OrderedFloat;
pub use program::{Param, Program, ProgramIter};
pub use session::{Session, SessionIter};
use std::borrow::Cow;
use std::collections::HashSet;
use std::marker::PhantomData;
use std::mem;
use std::ops::Deref;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

/// Metadata arena, and the executor with the arena it runs in.
pub(crate) struct OwnedPtr<T>(*mut T);

// SAFETY: `OwnedPtr` owns its value like `Box<T>`.
unsafe impl<T: Send> Send for OwnedPtr<T> {}
// SAFETY: as for `Send`.
unsafe impl<T: Sync> Sync for OwnedPtr<T> {}

impl<T> OwnedPtr<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(Box::into_raw(Box::new(value)))
    }

    pub(crate) fn get(&self) -> *mut T {
        self.0
    }

    /// # Safety
    /// No reference obtained through [`get`](Self::get) may still be in use.
    pub(crate) unsafe fn into_inner(self) -> T {
        let this = std::mem::ManuallyDrop::new(self);
        *Box::from_raw(this.0)
    }
}

impl<T> Drop for OwnedPtr<T> {
    fn drop(&mut self) {
        // SAFETY: `self.0` comes from `Box::into_raw` and is freed only here or in `into_inner`.
        drop(unsafe { Box::from_raw(self.0) });
    }
}

pub(crate) type Execution<'a, 'p, A, T> = (ExecMetaArena<A>, (Executor<'p>, ExecArena<'p, 'a, T>));

pub(crate) type ScalaFunctions = FunctionRegistry<Arc<dyn ScalarFunctionImpl>>;
pub(crate) type TableFunctions = FunctionRegistry<TableFunctionCatalog>;
pub(crate) type AggFunctions = FunctionRegistry<Arc<dyn AggFunctionImpl>>;
pub(crate) type FunctionRegistries<'a> = (&'a ScalaFunctions, &'a TableFunctions, &'a AggFunctions);

pub enum CatalogKind {
    Table(crate::catalog::TableName),
    View(crate::catalog::TableName),
    ScalarFunction(Arc<dyn ScalarFunctionImpl>),
    TableFunction(Arc<dyn TableFunctionImpl>),
    AggFunction(Arc<dyn AggFunctionImpl>),
}

#[maybe_async]
pub(crate) trait BindSource {
    type Iter: ResultIter;
    type Transaction: StorageTransaction;

    type Storage: Storage;
    type Dialect: SqlDialect;

    /// `read_only` lets a fresh transaction use the storage's read path; executors
    /// that already hold a transaction ignore it.
    async fn execute<F>(self, read_only: bool, build: F) -> Result<Self::Iter, DatabaseError>
    where
        F: for<'s> FnOnce(
                &'s State<Self::Storage, Self::Dialect>,
                &Self::Transaction,
            ) -> Result<(Executor<'s>, PlanArena<'s>), DatabaseError>
            + MaybeSend;

    #[cfg(feature = "orm")]
    fn explain<A, F>(self, params: A, build: F) -> Result<String, DatabaseError>
    where
        A: AsRef<[(usize, LogicalType)]>,
        F: for<'bind> FnOnce(
            &mut Binder<'bind, '_, Self::Transaction, A, Self::Dialect>,
            &mut PlanArena<'_>,
        ) -> Result<LogicalPlan, DatabaseError>;
}

/// Builder for creating a [`Database`] instance.
///
/// The builder wires together storage, built-in functions and optional runtime
/// features before the database is opened.
pub struct DataBaseBuilder<D: SqlDialect = GenericSqlDialect> {
    #[cfg(all(
        not(target_arch = "wasm32"),
        any(feature = "rocksdb", feature = "lmdb")
    ))]
    path: PathBuf,
    histogram_buckets: Option<usize>,
    hll_precision: Option<u8>,
    statistics_relative_error: Option<f64>,
    transaction_isolation: Option<TransactionIsolationLevel>,
    cte_max_recursion_depth: Option<usize>,
    dialect: D,
    #[cfg(all(not(target_arch = "wasm32"), feature = "rocksdb"))]
    storage_config: StorageConfig,
    #[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
    lmdb_config: LmdbConfig,
}

impl DataBaseBuilder {
    /// Creates a builder rooted at the given database path.
    ///
    /// Built-in scalar functions and table functions are registered
    /// automatically.
    pub fn path(path: impl Into<PathBuf> + Send) -> Self {
        #[cfg(all(
            not(target_arch = "wasm32"),
            any(feature = "rocksdb", feature = "lmdb")
        ))]
        let path = path.into();
        #[cfg(not(all(
            not(target_arch = "wasm32"),
            any(feature = "rocksdb", feature = "lmdb")
        )))]
        let _ = path;

        DataBaseBuilder {
            #[cfg(all(
                not(target_arch = "wasm32"),
                any(feature = "rocksdb", feature = "lmdb")
            ))]
            path,
            histogram_buckets: None,
            hll_precision: None,
            statistics_relative_error: None,
            transaction_isolation: None,
            cte_max_recursion_depth: None,
            dialect: GenericSqlDialect::new(),
            #[cfg(all(not(target_arch = "wasm32"), feature = "rocksdb"))]
            storage_config: Default::default(),
            #[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
            lmdb_config: Default::default(),
        }
    }
}

impl DataBaseBuilder {
    /// Sets the SQL parser recursion limit of the default [`GenericSqlDialect`]. Unset uses
    /// the parser's default limit. Higher limits may require a larger thread stack for
    /// deeply nested SQL.
    pub fn parser_recursion_limit(mut self, limit: usize) -> Self {
        self.dialect = GenericSqlDialect::new().with_recursion_limit(limit);
        self
    }
}

impl<D: SqlDialect> DataBaseBuilder<D> {
    /// Sets the maximum histogram bucket count used by `ANALYZE` (default: 10).
    /// The actual count is limited by the number of non-NULL samples.
    pub fn histogram_buckets(mut self, buckets: usize) -> Self {
        self.histogram_buckets = Some(buckets);
        self
    }

    /// Sets the HyperLogLog precision `p` used by `ANALYZE` to estimate column NDV.
    ///
    /// Each sketch has `2^p` registers (one byte each) with a standard error of
    /// about `1.04 / sqrt(2^p)`. Valid range is 4..=26; unset uses 14
    /// (16 KiB, ~0.81% error).
    pub fn hll_precision(mut self, precision: u8) -> Self {
        self.hll_precision = Some(precision);
        self
    }

    /// Sets the relative error `ε` of the quantile (KLL) and frequency
    /// (Count-Min) sketches built by `ANALYZE`.
    ///
    /// Sketch size grows roughly as `1 / ε` (Count-Min width is
    /// `next_power_of_two(2 / ε)`). Must be in `(0, 1)`; unset uses 0.001.
    pub fn statistics_relative_error(mut self, relative_error: f64) -> Self {
        self.statistics_relative_error = Some(relative_error);
        self
    }

    /// Sets the transaction isolation level used by database-created transactions.
    pub fn transaction_isolation(mut self, isolation: TransactionIsolationLevel) -> Self {
        self.transaction_isolation = Some(isolation);
        self
    }

    /// Sets how many times the recursive part of a `WITH RECURSIVE` query may run before the
    /// query fails, as MySQL's `cte_max_recursion_depth`. Unset never stops a recursive query, as
    /// PostgreSQL and SQLite.
    pub fn cte_max_recursion_depth(mut self, depth: usize) -> Self {
        self.cte_max_recursion_depth = Some(depth);
        self
    }

    /// Sets the SQL dialect used to parse and bind statements, [`GenericSqlDialect`] by default.
    pub fn dialect<T: SqlDialect>(self, dialect: T) -> DataBaseBuilder<T> {
        DataBaseBuilder {
            #[cfg(all(
                not(target_arch = "wasm32"),
                any(feature = "rocksdb", feature = "lmdb")
            ))]
            path: self.path,
            histogram_buckets: self.histogram_buckets,
            hll_precision: self.hll_precision,
            statistics_relative_error: self.statistics_relative_error,
            transaction_isolation: self.transaction_isolation,
            cte_max_recursion_depth: self.cte_max_recursion_depth,
            dialect,
            #[cfg(all(not(target_arch = "wasm32"), feature = "rocksdb"))]
            storage_config: self.storage_config,
            #[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
            lmdb_config: self.lmdb_config,
        }
    }

    /// Enables or disables RocksDB statistics collection.
    #[cfg(all(
        not(target_arch = "wasm32"),
        any(feature = "rocksdb", feature = "lmdb")
    ))]
    pub fn storage_statistics(mut self, enable: bool) -> Self {
        #[cfg(feature = "rocksdb")]
        {
            self.storage_config.enable_statistics = enable;
        }
        #[cfg(feature = "lmdb")]
        {
            self.lmdb_config.enable_statistics = enable;
        }
        self
    }

    #[cfg(all(
        not(target_arch = "wasm32"),
        any(feature = "rocksdb", feature = "lmdb")
    ))]
    pub fn sync(mut self, enable: bool) -> Self {
        #[cfg(feature = "rocksdb")]
        {
            self.storage_config.sync = enable;
        }
        #[cfg(feature = "lmdb")]
        {
            self.lmdb_config
                .flags
                .set(lmdb::EnvironmentFlags::NO_SYNC, !enable);
        }
        self
    }

    /// Sets the LMDB map size in bytes.
    #[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
    pub fn lmdb_map_size(mut self, map_size: usize) -> Self {
        self.lmdb_config.map_size = map_size;
        self
    }

    /// Sets the LMDB environment flags.
    #[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
    pub fn lmdb_flags(mut self, flags: lmdb::EnvironmentFlags) -> Self {
        self.lmdb_config.flags = flags;
        self
    }

    /// Enables or disables LMDB `NO_SYNC`.
    #[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
    pub fn lmdb_no_sync(mut self, enable: bool) -> Self {
        self.lmdb_config
            .flags
            .set(lmdb::EnvironmentFlags::NO_SYNC, enable);
        self
    }

    /// Sets the maximum number of LMDB readers.
    #[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
    pub fn lmdb_max_readers(mut self, max_readers: u32) -> Self {
        self.lmdb_config.max_readers = Some(max_readers);
        self
    }

    /// Sets the maximum number of LMDB named databases.
    #[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
    pub fn lmdb_max_dbs(mut self, max_dbs: u32) -> Self {
        self.lmdb_config.max_dbs = Some(max_dbs);
        self
    }

    /// Builds a database using a custom storage implementation.
    pub fn build_with_storage<T: Storage>(
        self,
        storage: T,
    ) -> Result<Database<T, D>, DatabaseError> {
        Self::_build::<T>(
            storage,
            self.histogram_buckets,
            self.hll_precision,
            self.statistics_relative_error,
            self.transaction_isolation,
            self.cte_max_recursion_depth,
            self.dialect,
        )
    }

    /// Builds a database for the current target platform.
    #[cfg(all(target_arch = "wasm32", feature = "wasm"))]
    pub fn build(self) -> Result<Database<MemoryStorage, D>, DatabaseError> {
        let storage = MemoryStorage::new();

        Self::_build::<MemoryStorage>(
            storage,
            self.histogram_buckets,
            self.hll_precision,
            self.statistics_relative_error,
            self.transaction_isolation,
            self.cte_max_recursion_depth,
            self.dialect,
        )
    }

    /// Builds a RocksDB-backed database.
    #[cfg(all(not(target_arch = "wasm32"), feature = "rocksdb"))]
    pub fn build_rocksdb(self) -> Result<Database<RocksStorage, D>, DatabaseError> {
        let storage = RocksStorage::with_config(self.path, self.storage_config)?;

        Self::_build::<RocksStorage>(
            storage,
            self.histogram_buckets,
            self.hll_precision,
            self.statistics_relative_error,
            self.transaction_isolation,
            self.cte_max_recursion_depth,
            self.dialect,
        )
    }

    /// Builds an in-memory database.
    ///
    /// This is convenient for tests, examples and temporary workloads.
    #[cfg(not(feature = "async"))]
    pub fn build_in_memory(self) -> Result<Database<MemoryStorage, D>, DatabaseError> {
        let storage = MemoryStorage::new();

        Self::_build::<MemoryStorage>(
            storage,
            self.histogram_buckets,
            self.hll_precision,
            self.statistics_relative_error,
            self.transaction_isolation,
            self.cte_max_recursion_depth,
            self.dialect,
        )
    }

    /// Builds a LMDB-backed database.
    #[cfg(all(not(target_arch = "wasm32"), feature = "lmdb"))]
    pub fn build_lmdb(self) -> Result<Database<LmdbStorage, D>, DatabaseError> {
        let storage = LmdbStorage::with_config(self.path, self.lmdb_config)?;

        Self::_build::<LmdbStorage>(
            storage,
            self.histogram_buckets,
            self.hll_precision,
            self.statistics_relative_error,
            self.transaction_isolation,
            self.cte_max_recursion_depth,
            self.dialect,
        )
    }

    #[cfg(all(not(target_arch = "wasm32"), feature = "rocksdb"))]
    /// Builds a RocksDB-backed database that uses optimistic transactions.
    #[cfg(all(not(target_arch = "wasm32"), feature = "rocksdb"))]
    pub fn build_optimistic(self) -> Result<Database<OptimisticRocksStorage, D>, DatabaseError> {
        let storage = OptimisticRocksStorage::with_config(self.path, self.storage_config)?;

        Self::_build::<OptimisticRocksStorage>(
            storage,
            self.histogram_buckets,
            self.hll_precision,
            self.statistics_relative_error,
            self.transaction_isolation,
            self.cte_max_recursion_depth,
            self.dialect,
        )
    }

    fn _build<T: Storage>(
        storage: T,
        histogram_buckets: Option<usize>,
        hll_precision: Option<u8>,
        statistics_relative_error: Option<f64>,
        transaction_isolation: Option<TransactionIsolationLevel>,
        cte_max_recursion_depth: Option<usize>,
        dialect: D,
    ) -> Result<Database<T, D>, DatabaseError> {
        if matches!(histogram_buckets, Some(0)) {
            return Err(DatabaseError::InvalidValue(
                "histogram buckets must be >= 1".to_string(),
            ));
        }
        // Reject out-of-range values when the database opens, not at the first ANALYZE.
        if let Some(precision) = hll_precision {
            if !(hll::MIN_PRECISION..=hll::MAX_PRECISION).contains(&precision) {
                return Err(DatabaseError::InvalidValue(format!(
                    "hll precision must be between {} and {}, got {precision}",
                    hll::MIN_PRECISION,
                    hll::MAX_PRECISION
                )));
            }
        }
        if let Some(relative_error) = statistics_relative_error {
            if !(relative_error > 0.0 && relative_error < 1.0) {
                return Err(DatabaseError::InvalidValue(format!(
                    "statistics relative error must be in (0, 1), got {relative_error}"
                )));
            }
        }
        let transaction_isolation =
            transaction_isolation.unwrap_or_else(|| storage.default_transaction_isolation());
        storage.validate_transaction_isolation(transaction_isolation)?;
        let meta_cache = StatisticsMetaCache::default();
        let table_arena = TableArenaCell::default();

        let mut state = State {
            scala_functions: Default::default(),
            table_functions: Default::default(),
            aggregate_functions: Default::default(),
            meta_cache,
            table_arena,
            optimizer_pipeline: optimizer_pipeline(),
            histogram_buckets,
            hll_precision,
            statistics_relative_error: statistics_relative_error.map(OrderedFloat),
            cte_max_recursion_depth,
            dialect,
            _p: Default::default(),
        };

        for ty in Abs::types() {
            state.load_scalar_function(Abs::new(ty))?;
        }
        state.load_scalar_function(CharLength::new("char_length".to_lowercase()))?;
        state.load_scalar_function(CharLength::new("character_length".to_lowercase()))?;
        state.load_scalar_function(ConcatWs::new())?;
        #[cfg(feature = "time")]
        state.load_scalar_function(CurrentDate::new())?;
        #[cfg(feature = "time")]
        state.load_scalar_function(CurrentTimeStamp::new())?;
        state.load_scalar_function(Lower::new())?;
        state.load_scalar_function(OctetLength::new())?;
        state.load_scalar_function(Upper::new())?;
        state.load_table_function(Numbers::new())?;

        Ok(Database {
            storage,
            transaction_isolation,
            state,
        })
    }
}

fn optimizer_pipeline() -> HepOptimizerPipeline {
    HepOptimizerPipeline::builder()
        .before_batch(
            "Column Pruning",
            HepBatchStrategy::once_topdown(),
            &[NormalizationRuleImpl::ColumnPruning],
        )
        .before_batch(
            "Simplify Filter",
            HepBatchStrategy::fix_point_topdown(10),
            &[NormalizationRuleImpl::SimplifyFilter],
        )
        .before_batch(
            "Constant Calculation",
            HepBatchStrategy::once_topdown(),
            &[NormalizationRuleImpl::ConstantCalculation],
        )
        .before_batch(
            "Predicate Pushdown",
            HepBatchStrategy::fix_point_topdown(30),
            &[
                NormalizationRuleImpl::PropagateFilterConstants,
                NormalizationRuleImpl::PropagateJoinConstants,
                NormalizationRuleImpl::PushPredicateThroughJoin,
                NormalizationRuleImpl::PushJoinPredicateIntoScan,
            ],
        )
        .before_batch(
            "Limit Pushdown",
            HepBatchStrategy::fix_point_topdown(10),
            &[
                NormalizationRuleImpl::LimitProjectTranspose,
                NormalizationRuleImpl::PushLimitThroughJoin,
            ],
        )
        .before_batch(
            "TopK",
            HepBatchStrategy::fix_point_topdown(1),
            &[
                NormalizationRuleImpl::MinMaxToTopK,
                NormalizationRuleImpl::TopK,
            ],
        )
        .before_batch(
            "Collapse Project",
            HepBatchStrategy::fix_point_bottomup(10),
            &[NormalizationRuleImpl::EliminateProject],
        )
        .before_batch(
            "Combine Operators",
            HepBatchStrategy::fix_point_topdown(10),
            &[
                NormalizationRuleImpl::CollapseGroupByAgg,
                NormalizationRuleImpl::CombineFilter,
            ],
        )
        .before_batch(
            "Predicate Into Scan",
            HepBatchStrategy::fix_point_topdown(10),
            &[NormalizationRuleImpl::PushPredicateIntoScan],
        )
        .before_batch(
            "Guard Mark Apply",
            HepBatchStrategy::fix_point_topdown(1),
            &[NormalizationRuleImpl::GuardMarkApply],
        )
        .after_batch(
            "Greedy Join Reorder",
            HepBatchStrategy::once_topdown(),
            &[NormalizationRuleImpl::GreedyJoinReorder],
        )
        .after_batch(
            "Parameterize Mark Apply",
            HepBatchStrategy::fix_point_topdown(1),
            &[
                NormalizationRuleImpl::ParameterizeMarkApply,
                NormalizationRuleImpl::ParameterizeInnerJoin,
            ],
        )
        // Only discard predicates after parameterization has chosen the final
        // lookup. A Probe must not inherit residuals from a replaced static range.
        .after_batch(
            "Eliminate Index Filter",
            HepBatchStrategy::fix_point_topdown(1),
            &[NormalizationRuleImpl::EliminateIndexFilter],
        )
        .after_batch(
            "Materialize Mark Apply",
            HepBatchStrategy::fix_point_bottomup(1),
            &[NormalizationRuleImpl::MaterializeMarkApply],
        )
        .after_batch(
            "Collapse Project",
            HepBatchStrategy::fix_point_bottomup(10),
            &[NormalizationRuleImpl::EliminateProject],
        )
        .after_batch(
            "Expression Remapper",
            HepBatchStrategy::once_topdown(),
            &[NormalizationRuleImpl::EvaluatorBind],
        )
        .after_batch(
            "Limit Into Scan",
            HepBatchStrategy::fix_point_topdown(10),
            &[NormalizationRuleImpl::PushLimitIntoTableScan],
        )
        .after_batch(
            "Skip Residual Filter Columns",
            HepBatchStrategy::once_topdown(),
            &[NormalizationRuleImpl::SkipResidualFilterColumns],
        )
        .after_batch(
            "Map Project Columns",
            HepBatchStrategy::fix_point_topdown(1),
            &[NormalizationRuleImpl::MapProjectColumns],
        )
        .implementations(&[
            // DQL
            ImplementationRuleImpl::SimpleAggregate,
            ImplementationRuleImpl::GroupByAggregate,
            ImplementationRuleImpl::Dummy,
            ImplementationRuleImpl::Filter,
            ImplementationRuleImpl::HashJoin,
            ImplementationRuleImpl::Limit,
            ImplementationRuleImpl::Projection,
            ImplementationRuleImpl::MarkApply,
            ImplementationRuleImpl::ScalarSubquery,
            ImplementationRuleImpl::SeqScan,
            ImplementationRuleImpl::IndexScan,
            ImplementationRuleImpl::FunctionScan,
            ImplementationRuleImpl::Sort,
            ImplementationRuleImpl::TopK,
            ImplementationRuleImpl::Values,
            ImplementationRuleImpl::Window,
            // DML
            ImplementationRuleImpl::Analyze,
            #[cfg(feature = "copy")]
            ImplementationRuleImpl::CopyFromFile,
            #[cfg(feature = "copy")]
            ImplementationRuleImpl::CopyToFile,
            ImplementationRuleImpl::Delete,
            ImplementationRuleImpl::Insert,
            ImplementationRuleImpl::Update,
            // DDL
            ImplementationRuleImpl::AddColumn,
            ImplementationRuleImpl::ChangeColumn,
            ImplementationRuleImpl::CreateTable,
            ImplementationRuleImpl::DropColumn,
            ImplementationRuleImpl::DropTable,
            ImplementationRuleImpl::Truncate,
        ])
        .build()
}

fn statement_stamp<T: StorageTransaction>(
    transaction: &mut T,
    plan: &LogicalPlan,
) -> Result<u64, DatabaseError> {
    let scans_and_writes = match &plan.operator {
        Operator::Project(_) => return statement_stamp(transaction, plan.childrens.only()),
        Operator::Insert(_) => !matches!(plan.childrens.only().operator, Operator::Values(_)),
        Operator::Update(_)
        | Operator::AddColumn(_)
        | Operator::ChangeColumn(_)
        | Operator::DropColumn(_)
        | Operator::CreateIndex(_)
        | Operator::Analyze(_) => true,
        _ => false,
    };
    if scans_and_writes {
        transaction.next_statement_stamp()
    } else {
        Ok(0)
    }
}

#[maybe_async]
async fn start_execution<'a, 'p, T: StorageTransaction + 'p, A: MetaArena + 'p>(
    table_cache: &'p TableCache,
    functions: FunctionRegistries<'p>,
    cte_max_recursion_depth: Option<usize>,
    transaction: &'a mut T,
    mut executor: Executor<'p>,
    plan_arena: A,
) -> Result<Execution<'a, 'p, A, T>, DatabaseError>
where
    'p: 'a,
{
    let mut plan_arena = ExecMetaArena::new(plan_arena);
    let arena = start_execution_inner(
        table_cache,
        functions,
        cte_max_recursion_depth,
        transaction,
        &mut executor,
        &mut plan_arena,
        false,
    )
    .await?;

    Ok((plan_arena, (executor, arena)))
}

#[maybe_async]
async fn start_execution_inner<'a, 'p, T: StorageTransaction + 'p, A: MetaArena + 'p>(
    table_cache: &'p TableCache,
    functions: FunctionRegistries<'p>,
    cte_max_recursion_depth: Option<usize>,
    transaction: &'a mut T,
    executor: &mut Executor<'p>,
    plan_arena: &mut ExecMetaArena<A>,
    statement_savepoint: bool,
) -> Result<ExecArena<'p, 'a, T>, DatabaseError>
where
    'p: 'a,
{
    if statement_savepoint {
        return start_execution_with_savepoint(
            table_cache,
            functions,
            cte_max_recursion_depth,
            transaction,
            executor,
            plan_arena,
        )
        .await;
    }
    let stamp = statement_stamp(transaction, executor.plan())?;
    let iters = executor.buffer.iter_slots(executor.iters());
    let mut arena = ExecArena::new(table_cache, functions, transaction)
        .with_iters(iters)
        .with_cte_max_recursion_depth(cte_max_recursion_depth);
    executor.buffer.set_statement_stamp(stamp);
    executor.start(&mut arena, plan_arena).await?;

    Ok(arena)
}

/// Separate from [`start_execution_inner`] so the common path keeps a small future; nested
/// scalar queries otherwise overflow the default test stack when the savepoint error path is
/// compiled into every execution.
#[inline(never)]
#[maybe_async]
async fn start_execution_with_savepoint<'a, 'p, T: StorageTransaction + 'p, A: MetaArena + 'p>(
    table_cache: &'p TableCache,
    functions: FunctionRegistries<'p>,
    cte_max_recursion_depth: Option<usize>,
    transaction: &'a mut T,
    executor: &mut Executor<'p>,
    plan_arena: &mut ExecMetaArena<A>,
) -> Result<ExecArena<'p, 'a, T>, DatabaseError>
where
    'p: 'a,
{
    transaction.savepoint()?;
    let stamp = statement_stamp(transaction, executor.plan())?;
    let iters = executor.buffer.iter_slots(executor.iters());
    let mut arena = ExecArena::new(table_cache, functions, transaction)
        .with_iters(iters)
        .with_cte_max_recursion_depth(cte_max_recursion_depth);
    executor.buffer.set_statement_stamp(stamp);
    if let Err(err) = executor.start(&mut arena, plan_arena).await {
        arena.release_iters(Some(&mut executor.buffer));
        arena.transaction_mut().rollback_to_savepoint()?;
        return Err(err);
    }
    Ok(arena)
}

/// Whether a write statement run inside an explicit transaction takes a storage savepoint so that
/// a failure undoes only that statement (see [`SqlDialect::statement_atomicity`]).
///
/// Requires both the dialect opt-in and [`StorageTransaction::supports_savepoints`]; otherwise
/// a failed write still aborts the transaction (#462).
pub(crate) fn statement_savepoint(
    dialect: &impl SqlDialect,
    plan: &LogicalPlan,
    txn: &impl StorageTransaction,
) -> bool {
    let writes_rows = match &plan.operator {
        Operator::Insert(_) | Operator::Update(_) | Operator::Delete(_) => true,
        #[cfg(feature = "copy")]
        Operator::CopyFromFile(_) => true,
        _ => false,
    };
    writes_rows && dialect.statement_atomicity() && txn.supports_savepoints()
}

pub(crate) struct State<S, D> {
    scala_functions: ScalaFunctions,
    table_functions: TableFunctions,
    aggregate_functions: AggFunctions,
    meta_cache: StatisticsMetaCache,
    table_arena: TableArenaCell,
    optimizer_pipeline: HepOptimizerPipeline,
    histogram_buckets: Option<usize>,
    hll_precision: Option<u8>,
    statistics_relative_error: Option<OrderedFloat<f64>>,
    cte_max_recursion_depth: Option<usize>,
    dialect: D,
    _p: PhantomData<S>,
}

impl<S: Storage, D: SqlDialect> State<S, D> {
    pub(crate) fn dialect(&self) -> &D {
        &self.dialect
    }

    fn scala_functions(&self) -> &ScalaFunctions {
        &self.scala_functions
    }
    fn table_functions(&self) -> &TableFunctions {
        &self.table_functions
    }
    fn aggregate_functions(&self) -> &AggFunctions {
        &self.aggregate_functions
    }
    pub(crate) fn cte_max_recursion_depth(&self) -> Option<usize> {
        self.cte_max_recursion_depth
    }

    pub(crate) fn functions(&self) -> FunctionRegistries<'_> {
        (
            self.scala_functions(),
            self.table_functions(),
            self.aggregate_functions(),
        )
    }
    pub(crate) fn meta_cache(&self) -> &StatisticsMetaCache {
        &self.meta_cache
    }
    pub(crate) fn names(&self) -> &NameMapping {
        &self.table_arena.borrow().names
    }
    pub(crate) fn table_cache(&self) -> &TableCache {
        &self.table_arena.borrow().tables
    }
    pub(crate) fn view_cache(&self) -> &ViewCache {
        &self.table_arena.borrow().views
    }
    pub(crate) fn table_arena(&self) -> &TableArenaCell {
        &self.table_arena
    }

    fn load_scalar_function(
        &mut self,
        function: Arc<dyn ScalarFunctionImpl>,
    ) -> Result<(), DatabaseError> {
        let summary = function.summary();
        summary.check_name()?;
        summary.check_arg_types()?;
        // The binder resolves a call as an aggregate before it does as a scalar function.
        if self.aggregate_functions.contains_name(&summary.name) {
            return Err(DatabaseError::InvalidValue(format!(
                "function `{}` is already an aggregate function",
                summary.name
            )));
        }
        self.scala_functions
            .insert(function.summary().clone(), function);
        Ok(())
    }

    fn load_aggregate_function(
        &mut self,
        function: Arc<dyn AggFunctionImpl>,
    ) -> Result<(), DatabaseError> {
        let summary = function.summary();
        summary.check_name()?;
        summary.check_arg_types()?;
        // A built-in aggregate or window function would be bound instead, and the aggregate
        // would be bound instead of a scalar function.
        let name = &summary.name;
        if WindowFunctionKind::from_name(name).is_some() {
            return Err(DatabaseError::InvalidValue(format!(
                "function `{name}` is a built-in aggregate or window function"
            )));
        }
        if self.scala_functions.contains_name(name) {
            return Err(DatabaseError::InvalidValue(format!(
                "function `{name}` is already a scalar function"
            )));
        }
        // An operator on the result reads it by the declared type.
        if *function.return_type() == LogicalType::Any {
            return Err(DatabaseError::InvalidValue(format!(
                "aggregate function `{name}` must declare a return type other than ANY"
            )));
        }
        self.aggregate_functions
            .insert(function.summary().clone(), function);
        Ok(())
    }

    fn load_table_function(
        &mut self,
        function: Arc<dyn TableFunctionImpl>,
    ) -> Result<(), DatabaseError> {
        function.summary().check_name()?;
        function.summary().check_arg_types()?;
        let summary = function.summary().clone();
        let mut schema = Schema::new();
        function.output_schema_into(self.table_arena.borrow_mut(), &mut schema);
        self.table_functions.insert(
            summary,
            TableFunctionCatalog {
                schema,
                inner: ArcTableFunctionImpl(function),
            },
        );
        Ok(())
    }

    fn recycle_table_arena(&mut self) -> Result<(), DatabaseError> {
        debug_assert!(!self.table_arena.borrow().is_staged());
        let mut live_columns = HashSet::new();
        {
            let mut live = |column: &crate::catalog::ColumnRef| {
                live_columns.insert(column.pos());
            };

            let table_arena = self.table_arena.borrow();
            for table in table_arena.tables.values() {
                for column in table.columns() {
                    live(column);
                }
            }
            for view in table_arena.views.values() {
                view.visit_column_refs(table_arena, &mut live)?;
            }

            for function in self.table_functions.values() {
                for column in &function.schema {
                    live(column);
                }
            }
        }
        self.table_arena
            .borrow_mut()
            .recycle_unreferenced_positions(live_columns);
        Ok(())
    }

    pub(crate) fn build_plan<'a, T: StorageTransaction, A: AsRef<[(usize, LogicalType)]>, F>(
        &'a self,
        params: A,
        transaction: &T,
        build: F,
    ) -> Result<(LogicalPlan, PlanArena<'a>), DatabaseError>
    where
        F: for<'bind> FnOnce(
            &mut Binder<'bind, '_, T, A, D>,
            &mut PlanArena<'a>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        let mut arena = PlanArena::new(self.table_arena());
        let mut binder = Binder::new(
            BinderContext::new(
                self.names(),
                self.table_cache(),
                self.view_cache(),
                transaction,
                self.scala_functions(),
                self.table_functions(),
                self.aggregate_functions(),
                self.dialect(),
            ),
            &params,
            None,
        );
        let source_plan = build(&mut binder, &mut arena)?;
        drop(binder);
        let mut plan = self.optimizer_pipeline.instantiate(source_plan).find_best(
            Some(&StatisticMetaLoader::new(self.meta_cache())),
            &mut arena,
        )?;

        if let Operator::Analyze(op) = &mut plan.operator {
            if op.histogram_buckets.is_none() {
                op.histogram_buckets = self.histogram_buckets;
            }
            if op.hll_precision.is_none() {
                op.hll_precision = self.hll_precision;
            }
            if op.statistics_relative_error.is_none() {
                op.statistics_relative_error = self.statistics_relative_error;
            }
        }
        plan.populate_output_schema_recursive(&mut arena);

        Ok((plan, arena))
    }
}

#[maybe_async]
impl<S: Storage, D: SqlDialect> State<S, D> {
    pub(crate) async fn execute<'a, 'p, 'txn, A: MetaArena + 'p>(
        &'p self,
        transaction: &'a mut S::TransactionType<'txn>,
        executor: Executor<'p>,
        plan_arena: A,
    ) -> Result<Execution<'a, 'p, A, S::TransactionType<'txn>>, DatabaseError>
    where
        S: 'txn,
        'txn: 'p,
        'p: 'a,
    {
        self.execute_with_savepoint(transaction, executor, plan_arena, false)
            .await
    }

    pub(crate) async fn execute_with_savepoint<'a, 'p, 'txn, A: MetaArena + 'p>(
        &'p self,
        transaction: &'a mut S::TransactionType<'txn>,
        mut executor: Executor<'p>,
        plan_arena: A,
        statement_savepoint: bool,
    ) -> Result<Execution<'a, 'p, A, S::TransactionType<'txn>>, DatabaseError>
    where
        S: 'txn,
        'txn: 'p,
        'p: 'a,
    {
        let mut plan_arena = ExecMetaArena::new(plan_arena);
        let arena = start_execution_inner(
            self.table_cache(),
            self.functions(),
            self.cte_max_recursion_depth,
            transaction,
            &mut executor,
            &mut plan_arena,
            statement_savepoint,
        )
        .await?;
        Ok((plan_arena, (executor, arena)))
    }

    pub(crate) async fn execute_mut<'a, 'txn, A, F>(
        &'a mut self,
        transaction: &'a mut S::TransactionType<'txn>,
        params: A,
        build: F,
    ) -> Result<Execution<'a, 'a, PlanArena<'a>, S::TransactionType<'txn>>, DatabaseError>
    where
        S: 'txn,
        A: AsRef<[(usize, LogicalType)]>,
        F: for<'bind> FnOnce(
            &mut Binder<'bind, '_, S::TransactionType<'txn>, A, D>,
            &mut PlanArena<'a>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        let State {
            scala_functions,
            table_functions,
            aggregate_functions,
            meta_cache,
            table_arena,
            optimizer_pipeline,
            histogram_buckets,
            hll_precision,
            statistics_relative_error,
            cte_max_recursion_depth,
            dialect,
            ..
        } = self;
        let arena = table_arena.borrow();
        let table_cache = &arena.tables;
        let mut plan_arena = PlanArena::new(table_arena);
        let mut binder = Binder::new(
            BinderContext::new(
                &arena.names,
                table_cache,
                &arena.views,
                transaction,
                scala_functions,
                table_functions,
                aggregate_functions,
                dialect,
            ),
            &params,
            None,
        );
        let source_plan = build(&mut binder, &mut plan_arena)?;
        drop(binder);
        let mut plan = optimizer_pipeline
            .instantiate(source_plan)
            .find_best(Some(&StatisticMetaLoader::new(meta_cache)), &mut plan_arena)?;

        if let Operator::Analyze(op) = &mut plan.operator {
            if op.histogram_buckets.is_none() {
                op.histogram_buckets = *histogram_buckets;
            }
            if op.hll_precision.is_none() {
                op.hll_precision = *hll_precision;
            }
            if op.statistics_relative_error.is_none() {
                op.statistics_relative_error = *statistics_relative_error;
            }
        }

        plan.populate_output_schema_recursive(&mut plan_arena);
        let executor = Executor::new(plan, &plan_arena);
        start_execution(
            table_cache,
            (scala_functions, table_functions, aggregate_functions),
            *cte_max_recursion_depth,
            transaction,
            executor,
            plan_arena,
        )
        .await
    }
}

/// Main database handle for executing SQL and creating transactions.
pub struct Database<S: Storage, D: SqlDialect = GenericSqlDialect> {
    pub(crate) storage: S,
    pub(crate) transaction_isolation: TransactionIsolationLevel,
    pub(crate) state: State<S, D>,
}

impl<S: Storage> Database<S, DynDialect> {
    /// Selects a registered dialect for subsequent SQL parsing and binding.
    /// Returns `false` and leaves the dialect unchanged if `name` is not registered.
    pub fn switch_dialect(&mut self, name: &str) -> bool {
        self.state.dialect.switch(name)
    }
}

impl DDLApply {
    fn apply_to<S: Storage, D: SqlDialect>(
        self,
        state: &mut State<S, D>,
        plan_arena: &mut PlanArena,
    ) -> Result<bool, DatabaseError> {
        let mut catalog_changed = false;
        match self {
            DDLApply::UpsertTable {
                table,
                clear_statistics,
            } => {
                let table = table.transplant_to_table_arena(plan_arena)?;
                if clear_statistics {
                    state.meta_cache.remove_table(table.id());
                }
                state.table_arena.borrow_mut().insert_table(table);
                catalog_changed = true;
            }
            DDLApply::RenameTable { old_name, table } => {
                let table = table.transplant_to_table_arena(plan_arena)?;
                let arena = state.table_arena.borrow_mut();
                arena.names.remove(&old_name);
                arena.insert_table(table);
                catalog_changed = true;
            }
            DDLApply::DropTable { name } => {
                let arena = state.table_arena.borrow_mut();
                if let Some(meta) = arena.names.remove(&name) {
                    arena.tables.remove(&meta.id);
                    state.meta_cache.remove_table(meta.id);
                }
                catalog_changed = true;
            }
            DDLApply::UpsertView { id, view } => {
                plan_arena.materialize_into_table_arena();
                state.table_arena.borrow_mut().insert_view(id, view);
                catalog_changed = true;
            }
            DDLApply::DropView { name } => {
                let arena = state.table_arena.borrow_mut();
                if let Some(meta) = arena.names.remove(&name) {
                    arena.views.remove(&meta.id);
                }
                catalog_changed = true;
            }
            DDLApply::UpsertIndexStatistics {
                table_id,
                index_id,
                meta,
            } => {
                state.meta_cache.indexes.insert((table_id, index_id), meta);
            }
            DDLApply::RemoveIndexStatistics { table_id, index_id } => {
                state.meta_cache.indexes.remove(&(table_id, index_id));
            }
            DDLApply::UpsertColumnStatistics {
                table_id,
                column_id,
                meta,
            } => {
                state.meta_cache.columns.insert((table_id, column_id), meta);
            }
            DDLApply::ReferencedBy(update) => {
                let (ReferencedByUpdate::Add(table_id, _)
                | ReferencedByUpdate::Remove(table_id, _)) = update;
                let table_arena = state.table_arena.borrow_mut();
                if let Some(mut table) = table_arena.tables.get(&table_id).cloned() {
                    match update {
                        ReferencedByUpdate::Add(_, reference) => table.add_referenced_by(reference),
                        ReferencedByUpdate::Remove(_, reference) => {
                            table.drop_referenced_by(&reference)
                        }
                    }
                    table_arena.tables.insert(table_id, table);
                }
                catalog_changed = true;
            }
        }
        Ok(catalog_changed)
    }
}

#[maybe_async]
impl<S: Storage, D: SqlDialect> Database<S, D> {
    pub(crate) async fn execute_mut<A, F>(
        &mut self,
        context: &str,
        params: A,
        build: F,
    ) -> Result<(), DatabaseError>
    where
        A: AsRef<[(usize, LogicalType)]> + Copy,
        F: for<'a, 'txn, 'bind> FnOnce(
            &mut Binder<'bind, '_, S::TransactionType<'txn>, A, D>,
            &mut PlanArena<'a>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        self.execute_mut_with(context, params, [build], ()).await
    }

    pub(crate) async fn execute_mut_with<A, I, F, C>(
        &mut self,
        context: &str,
        params: A,
        builds: I,
        consume: C,
    ) -> Result<C::Output, DatabaseError>
    where
        A: AsRef<[(usize, LogicalType)]> + Copy,
        I: IntoIterator<Item = F>,
        F: for<'a, 'txn, 'bind> FnOnce(
            &mut Binder<'bind, '_, S::TransactionType<'txn>, A, D>,
            &mut PlanArena<'a>,
        ) -> Result<LogicalPlan, DatabaseError>,
        C: ConsumeMut<S>,
    {
        let transaction = OwnedPtr::new(
            self.storage
                .transaction_with_isolation(self.transaction_isolation, false)?,
        );
        self.state.table_arena.borrow_mut().stage();
        self.state.meta_cache.stage();
        let state = TxnPtr::new(std::ptr::from_mut(&mut self.state));
        let mut catalog_changed = false;
        let result = async {
            let mut builds = builds.into_iter().peekable();
            let mut consume = Some(consume);
            let mut result = None;
            while let Some(build) = builds.next() {
                let (plan_arena, executor) = unsafe {
                    (&mut *state.get())
                        .execute_mut(&mut *transaction.get(), params, build)
                        .await?
                };
                let mut iter = TransactionIter::new(plan_arena, executor);
                if builds.peek().is_none() {
                    if let Some(consume) = consume.take() {
                        result = Some(consume.consume(&mut iter).await?);
                    }
                }
                let (mut plan_arena, apply) = iter.done_with_ddl_apply().await?;
                for apply in apply {
                    catalog_changed |=
                        unsafe { apply.apply_to(&mut *state.get(), &mut plan_arena) }?;
                }
            }
            let result = result.ok_or(DatabaseError::EmptyStatement)?;
            unsafe { transaction.into_inner() }.commit().await?;
            Ok::<_, DatabaseError>(result)
        }
        .await;

        self.state.table_arena.borrow_mut().finish(result.is_ok());
        self.state.meta_cache.finish(result.is_ok());
        if catalog_changed {
            self.state.recycle_table_arena()?;
        }
        result.map_err(|err| err.with_sql_context(context))
    }

    pub async fn analyze(&mut self, table_name: impl AsRef<str>) -> Result<(), DatabaseError> {
        let context = "ANALYZE";
        let table_name = table_name.as_ref();
        self.execute_mut(context, &[], move |binder, arena| {
            binder.bind_analyze(table_name, arena)
        })
        .await
    }

    pub async fn load(&mut self, kind: CatalogKind) -> Result<(), DatabaseError> {
        match kind {
            CatalogKind::ScalarFunction(function) => self.state.load_scalar_function(function),
            CatalogKind::AggFunction(function) => self.state.load_aggregate_function(function),
            CatalogKind::TableFunction(function) => {
                self.state.load_table_function(function)?;
                self.state.recycle_table_arena()?;
                Ok(())
            }
            CatalogKind::Table(name) => {
                let transaction = self.storage.transaction_with_isolation(
                    self.storage.default_transaction_isolation(),
                    true,
                )?;
                let mut table_codec = TableCodec::default();
                let mut decode = ReferenceDecodeContext::with_functions(
                    &self.state.scala_functions,
                    &self.state.table_functions,
                    &self.state.aggregate_functions,
                );
                let mut pending = Vec::new();
                let mut next = Some(name);
                while let Some(name) = next {
                    let table = transaction
                        .load_table(
                            &mut table_codec,
                            self.state.table_arena.borrow_mut(),
                            &name,
                            &mut decode,
                        )
                        .await?
                        .ok_or(DatabaseError::TableNotFound)?;
                    pending.extend(
                        table
                            .foreign_keys()
                            .map(|foreign_key| foreign_key.parent_table_id)
                            .chain(table.referenced_by().iter().map(|r| r.table_id)),
                    );
                    let mut indexes = Vec::new();
                    let mut columns = Vec::new();
                    for index in table.indexes() {
                        let index_id = self.state.table_arena.borrow().index(*index).id;
                        if let Some(meta) = transaction
                            .index_statistics(
                                &mut table_codec,
                                table.id(),
                                index_id,
                                self.state.table_arena.borrow_mut(),
                            )
                            .await?
                        {
                            indexes.push((index_id, meta));
                        }
                    }
                    for column in table.columns() {
                        let column_id = {
                            let table_arena = self.state.table_arena.borrow();
                            let column = table_arena.column(*column);
                            column
                                .id()
                                .ok_or_else(|| DatabaseError::invalid_column(column.name()))?
                        };
                        if let Some(meta) = transaction
                            .column_statistics(
                                &mut table_codec,
                                table.id(),
                                column_id,
                                self.state.table_arena.borrow_mut(),
                            )
                            .await?
                        {
                            columns.push((column_id, meta));
                        }
                    }
                    let table_id = table.id();
                    self.state.meta_cache.remove_table(table_id);
                    self.state
                        .meta_cache
                        .indexes
                        .extend(indexes.into_iter().map(|(id, meta)| ((table_id, id), meta)));
                    self.state
                        .meta_cache
                        .columns
                        .extend(columns.into_iter().map(|(id, meta)| ((table_id, id), meta)));
                    self.state.table_arena.borrow_mut().insert_table(table);
                    next = None;
                    while let Some(related) = pending.pop() {
                        if !self
                            .state
                            .table_arena
                            .borrow()
                            .tables
                            .contains_key(&related)
                        {
                            let name = transaction.table_name(&mut table_codec, related).await?;
                            next = Some(name.ok_or(DatabaseError::TableNotFound)?);
                            break;
                        }
                    }
                }
                self.state.recycle_table_arena()?;
                Ok(())
            }
            CatalogKind::View(name) => {
                let transaction = self.storage.transaction_with_isolation(
                    self.storage.default_transaction_isolation(),
                    true,
                )?;
                let mut table_codec = TableCodec::default();
                let (view_id, view) = transaction
                    .load_view(
                        &mut table_codec,
                        &self.state.table_arena,
                        &self.state.scala_functions,
                        &self.state.table_functions,
                        &self.state.aggregate_functions,
                        name.clone(),
                    )
                    .await?
                    .ok_or(DatabaseError::ViewNotFound)?;
                self.state
                    .table_arena
                    .borrow_mut()
                    .insert_view(view_id, view);
                self.state.recycle_table_arena()?;
                Ok(())
            }
        }
    }

    /// Opens a new explicit transaction.
    ///
    /// Statements executed through the returned transaction share the same
    /// transactional context until [`Transaction::commit`] is called.
    /// A `read_only` transaction rejects statements that write; on LMDB it runs
    /// alongside the single writer instead of waiting for it.
    pub fn new_transaction(&self, read_only: bool) -> Result<Transaction<'_, S, D>, DatabaseError> {
        let transaction = self
            .storage
            .transaction_with_isolation(self.transaction_isolation, read_only)?;

        Ok(Transaction {
            inner: transaction,
            state: &self.state,
            read_only,
            aborted: false,
        })
    }

    /// Returns storage-engine-specific metrics when supported.
    ///
    /// To enable metrics collection when the underlying storage supports it,
    /// configure the database with [`DataBaseBuilder::storage_statistics(true)`](crate::db::DataBaseBuilder::storage_statistics)
    /// during construction. If metrics collection is not enabled, this returns
    /// `None`.
    #[inline]
    pub fn storage_metrics(&self) -> Option<S::Metrics> {
        self.storage.metrics()
    }

    #[inline]
    pub fn transaction_isolation(&self) -> TransactionIsolationLevel {
        self.transaction_isolation
    }
}

#[maybe_async]
pub trait ConsumeMut<S: Storage> {
    type Output;

    async fn consume<'a>(
        self,
        iter: &mut TransactionIter<'a, 'a, S::TransactionType<'a>, PlanArena<'a>>,
    ) -> Result<Self::Output, DatabaseError>;
}

#[maybe_async]
impl<S: Storage> ConsumeMut<S> for () {
    type Output = ();

    async fn consume<'a>(
        self,
        _: &mut TransactionIter<'a, 'a, S::TransactionType<'a>, PlanArena<'a>>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }
}

#[maybe_async]
impl<'a, S: Storage, D: SqlDialect> BindSource for &'a Database<S, D> {
    type Iter = DatabaseIter<'a, S>;
    type Transaction = S::TransactionType<'a>;

    type Storage = S;
    type Dialect = D;

    async fn execute<F>(self, read_only: bool, build: F) -> Result<Self::Iter, DatabaseError>
    where
        F: for<'s> FnOnce(
                &'s State<S, D>,
                &Self::Transaction,
            ) -> Result<(Executor<'s>, PlanArena<'s>), DatabaseError>
            + MaybeSend,
    {
        let transaction = OwnedPtr::new(
            self.storage
                .transaction_with_isolation(self.transaction_isolation, read_only)?,
        );
        // SAFETY: the transaction stays boxed, and so in place, until the iterator is gone.
        let tx = unsafe { &mut *transaction.get() };
        let (executor, arena) = build(&self.state, tx)?;
        let (arena, executor) = self.state.execute(tx, executor, arena).await?;
        Ok(DatabaseIter {
            inner: Some(OwnedPtr::new(TransactionIter::new(arena, executor))),
            transaction: Some(transaction),
        })
    }

    #[cfg(feature = "orm")]
    fn explain<A, F>(self, params: A, build: F) -> Result<String, DatabaseError>
    where
        A: AsRef<[(usize, LogicalType)]>,
        F: for<'bind> FnOnce(
            &mut Binder<'bind, '_, Self::Transaction, A, Self::Dialect>,
            &mut PlanArena<'_>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        let transaction = self
            .storage
            .transaction_with_isolation(self.transaction_isolation, true)?;
        let (plan, mut arena) = self.state.build_plan(params, &transaction, build)?;
        Ok(plan.explain(&mut arena, self.state.dialect().type_visitor(), 0))
    }
}

impl<S, D> Database<S, D>
where
    S: CheckpointableStorage,
    D: SqlDialect,
{
    /// Creates an online consistent checkpoint in `path`.
    ///
    /// The target path must not exist or must be an empty directory.
    #[inline]
    pub fn checkpoint<P: AsRef<Path>>(&self, path: P) -> Result<(), DatabaseError> {
        self.storage.create_checkpoint(path)
    }
}

/// A result row, lent to the callback of an iterator's `next_tuple`.
///
/// It reads as a [`TupleImpl`] without copying. Its strings and binaries may point into the
/// transaction's reads, so values leave the row copied out of those through [`ResultRow::take`],
/// [`ResultRow::take_values`], [`ResultRow::take_value`] or `clone`, or lent for `'txn` through
/// [`ResultRow::take_txn_value`]. `'txn` lasts as long as [`TransactionIter`] or `ProgramIter`
/// borrows its transaction, and only the callback for [`DatabaseIter`] or through
/// [`ResultIter`].
#[derive(Debug)]
pub struct ResultRow<'r, 'txn> {
    tuple: &'r mut TupleImpl,
    _txn: PhantomData<&'txn ()>,
}

impl<'r, 'txn> ResultRow<'r, 'txn> {
    pub fn new(tuple: &'r mut TupleImpl) -> Self {
        Self {
            tuple,
            _txn: PhantomData,
        }
    }

    /// Lends `row` after copying its values out of the transaction's reads, so nothing it hands
    /// out borrows the transaction, whatever `'txn` is.
    #[doc(hidden)]
    pub fn materialized(row: &'r mut ResultRow<'_, '_>) -> Self {
        row.tuple.materialize();
        Self::new(&mut *row.tuple)
    }

    /// Takes the whole row, leaving it empty.
    pub fn take(&mut self) -> TupleImpl {
        let mut tuple = mem::take(self.tuple);
        tuple.materialize();
        tuple
    }

    /// Takes every value of the row, leaving it empty.
    pub fn take_values(&mut self) -> Vec<DataValue> {
        let mut values = self.tuple.take_values();
        values.iter_mut().for_each(DataValue::materialize);
        values
    }

    /// Takes the value at `index`, leaving NULL in its place.
    pub fn take_value(&mut self, index: usize) -> Option<DataValue> {
        let mut value = mem::replace(self.tuple.get_mut(index)?, DataValue::Null);
        value.materialize();
        Some(value)
    }

    /// Takes the value at `index` without copying its strings and binaries, leaving NULL in its
    /// place.
    pub fn take_txn_value(&mut self, index: usize) -> Option<TxnValue<'txn>> {
        let value = mem::replace(self.tuple.get_mut(index)?, DataValue::Null);
        Some(TxnValue {
            value,
            _txn: PhantomData,
        })
    }
}

impl Deref for ResultRow<'_, '_> {
    type Target = TupleImpl;

    fn deref(&self) -> &TupleImpl {
        self.tuple
    }
}

/// A value taken from a [`ResultRow`] without copying. Its strings and binaries may still point
/// into the transaction's reads, which stay valid for `'txn`.
#[derive(Debug)]
pub struct TxnValue<'txn> {
    value: DataValue,
    _txn: PhantomData<&'txn ()>,
}

impl<'txn> TxnValue<'txn> {
    pub fn is_null(&self) -> bool {
        self.value.is_null()
    }

    pub fn cast(self, ty: &LogicalType) -> Result<Self, DatabaseError> {
        Ok(Self {
            value: self.value.cast(ty)?,
            _txn: PhantomData,
        })
    }

    pub fn into_str(self) -> Result<Cow<'txn, str>, DataValue> {
        match self.value {
            // SAFETY: a mapped value comes from the transaction borrowed for `'txn`, which cannot
            // end before `'txn` does.
            DataValue::Utf8 { value, .. } => Ok(unsafe { value.into_cow() }),
            value => Err(value),
        }
    }

    pub fn into_bytes(self) -> Result<Cow<'txn, [u8]>, DataValue> {
        match self.value {
            // SAFETY: as in `into_str`.
            DataValue::Binary { value, .. } => Ok(unsafe { value.into_cow() }),
            value => Err(value),
        }
    }

    pub fn into_value(self) -> DataValue {
        let mut value = self.value;
        value.materialize();
        value
    }
}

/// A result iterator that borrows its transaction for `'txn`, such as [`TransactionIter`], so its
/// rows lend values for as long.
#[maybe_async]
pub trait TxnResultIter<'txn>: ResultIter {
    /// Like [`ResultIter::next_tuple`], but the row lends values for `'txn`. The iterators' own
    /// `next_tuple` does the same; this is for code generic over them.
    async fn next_txn_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, 'txn>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError>;

    #[cfg(feature = "orm")]
    fn txn_orm<T>(self) -> TxnOrmIter<'txn, Self, T>
    where
        Self: Sized,
        T: FromTxnRow<'txn>,
    {
        TxnOrmIter::new(self)
    }
}

/// Common interface for result iterators returned by database execution APIs.
#[maybe_async]
pub trait ResultIter {
    /// Borrows the output schema for the current result set.
    fn schema<R>(&self, f: impl FnOnce(&SchemaView<'_, '_>) -> R) -> R;

    /// Advances to the next row and runs `f` while the executor row slot is borrowed.
    async fn next_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, '_>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError>;

    /// Finishes consuming the iterator and flushes any remaining work.
    async fn done(self) -> Result<(), DatabaseError>;

    #[cfg(feature = "orm")]
    /// Converts this iterator into a typed ORM iterator.
    ///
    /// This is available when the `orm` feature is enabled and the target type
    /// implements `FromQueryRow`, which is typically generated by
    /// `#[derive(Model)]` or `#[derive(Projection)]`.
    fn orm<T>(self) -> OrmIter<Self, T>
    where
        Self: Sized,
        T: FromQueryRow,
    {
        OrmIter::new(self)
    }
}

#[maybe_async]
#[cfg(feature = "orm")]
#[sync_only]
pub trait AsyncIter: Iterator {}

#[maybe_async]
#[cfg(feature = "orm")]
#[async_only]
pub trait AsyncIter {
    type Item;

    /// Reads the next item, or `None` once the rows run out.
    async fn next(&mut self) -> Option<Self::Item>;
}

#[cfg(feature = "orm")]
/// Typed adapter over a [`ResultIter`] that yields ORM models instead of raw tuples.
pub struct OrmIter<I, T> {
    inner: I,
    _marker: PhantomData<T>,
}

#[maybe_async]
#[cfg(feature = "orm")]
impl<I, T> OrmIter<I, T>
where
    I: ResultIter,
    T: FromQueryRow,
{
    fn new(inner: I) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }

    /// Borrows the schema of the underlying result set.
    pub fn schema<R>(&self, f: impl FnOnce(&SchemaView<'_, '_>) -> R) -> R {
        self.inner.schema(f)
    }

    /// Finishes the underlying raw iterator.
    pub async fn done(self) -> Result<(), DatabaseError> {
        self.inner.done().await
    }
}

#[maybe_async]
#[cfg(feature = "orm")]
impl<I, T> AsyncIter for OrmIter<I, T>
where
    I: ResultIter + MaybeSend,
    T: FromQueryRow + MaybeSend,
{
    #[async_only]
    type Item = Result<T, DatabaseError>;

    /// Reads the next model.
    #[async_only]
    async fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .next_tuple(|schema, tuple| T::from_query_row(schema, tuple))
            .await
            .transpose()
            .map(|row| row.and_then(std::convert::identity))
    }
}

#[maybe_async]
#[cfg(feature = "orm")]
#[sync_only]
impl<I, T> Iterator for OrmIter<I, T>
where
    I: ResultIter,
    T: FromQueryRow,
{
    type Item = Result<T, DatabaseError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .next_tuple(|schema, tuple| T::from_query_row(schema, tuple))
            .transpose()
            .map(|row| row.and_then(std::convert::identity))
    }
}

#[cfg(feature = "orm")]
pub struct TxnOrmIter<'txn, I, T> {
    inner: I,
    _marker: PhantomData<(&'txn (), T)>,
}

#[maybe_async]
#[cfg(feature = "orm")]
impl<'txn, I, T> TxnOrmIter<'txn, I, T>
where
    I: TxnResultIter<'txn>,
    T: FromTxnRow<'txn>,
{
    fn new(inner: I) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }

    pub async fn done(self) -> Result<(), DatabaseError> {
        self.inner.done().await
    }
}

#[maybe_async]
#[cfg(feature = "orm")]
impl<'txn, I, T> AsyncIter for TxnOrmIter<'txn, I, T>
where
    I: TxnResultIter<'txn> + MaybeSend,
    T: FromTxnRow<'txn> + MaybeSend,
{
    #[async_only]
    type Item = Result<T, DatabaseError>;

    /// Reads the next model.
    #[async_only]
    async fn next(&mut self) -> Option<Self::Item> {
        // Boxed as `dyn Future + Send` here, where `I: TxnResultIter<'txn>` holds: inside the
        // future of `next` the compiler loses that bound when it checks `Send`.
        let row: std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send + '_>> = Box::pin(
            self.inner
                .next_txn_tuple(|schema, row| T::from_txn_row(schema, row)),
        );
        row.await
            .transpose()
            .map(|row| row.and_then(std::convert::identity))
    }
}

#[maybe_async]
#[cfg(feature = "orm")]
#[sync_only]
impl<'txn, I, T> Iterator for TxnOrmIter<'txn, I, T>
where
    I: TxnResultIter<'txn>,
    T: FromTxnRow<'txn>,
{
    type Item = Result<T, DatabaseError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .next_txn_tuple(|schema, row| T::from_txn_row(schema, row))
            .transpose()
            .map(|row| row.and_then(std::convert::identity))
    }
}

/// Raw result iterator returned by database execution APIs.
pub struct DatabaseIter<'a, S: Storage + 'a> {
    // Dropped before `transaction`, which it borrows; `done` takes both out.
    pub(crate) inner: Option<OwnedPtr<TransactionIter<'a, 'a, S::TransactionType<'a>>>>,
    pub(crate) transaction: Option<OwnedPtr<S::TransactionType<'a>>>,
}

#[maybe_async]
impl<'a, S: Storage> DatabaseIter<'a, S> {
    fn inner(&self) -> &TransactionIter<'a, 'a, S::TransactionType<'a>> {
        let inner = self.inner.as_ref().expect("iterator still running");
        // SAFETY: `inner` is owned by `self`, and shared here as `self` is.
        unsafe { &*inner.get() }
    }

    fn inner_mut(&mut self) -> &mut TransactionIter<'a, 'a, S::TransactionType<'a>> {
        let inner = self.inner.as_ref().expect("iterator still running");
        // SAFETY: `inner` is owned by `self`, which is borrowed mutably.
        unsafe { &mut *inner.get() }
    }

    #[inline]
    pub fn schema<R>(&self, f: impl FnOnce(&SchemaView<'_, '_>) -> R) -> R {
        self.inner().schema(f)
    }

    #[inline]
    pub async fn next_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, '_>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError> {
        self.inner_mut().next_tuple(f).await
    }

    #[inline]
    pub async fn done(mut self) -> Result<(), DatabaseError> {
        if let Some(inner) = self.inner.take() {
            // SAFETY: taken out of `self`, so this is the only owner left.
            unsafe { inner.into_inner() }.done().await?;
        }
        if let Some(transaction) = self.transaction.take() {
            // SAFETY: the iterator that borrowed the transaction is gone.
            unsafe { transaction.into_inner() }.commit().await?;
        }
        Ok(())
    }
}

#[maybe_async]
impl<S: Storage> ResultIter for DatabaseIter<'_, S> {
    fn schema<R>(&self, f: impl FnOnce(&SchemaView<'_, '_>) -> R) -> R {
        DatabaseIter::schema(self, f)
    }

    async fn next_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, '_>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError> {
        DatabaseIter::next_tuple(self, f).await
    }

    async fn done(self) -> Result<(), DatabaseError> {
        DatabaseIter::done(self).await
    }
}

/// Explicit transaction handle created by [`Database::new_transaction`].
///
/// A failed write statement aborts the transaction; it then only accepts a rollback. Dialects
/// that opt into [`SqlDialect::statement_atomicity`] undo only the failed statement and leave
/// the transaction open when the storage [`supports_savepoints`](StorageTransaction::supports_savepoints).
pub struct Transaction<'a, S: Storage + 'a, D: SqlDialect = GenericSqlDialect> {
    pub(crate) inner: S::TransactionType<'a>,
    pub(crate) state: &'a State<S, D>,
    read_only: bool,
    pub(crate) aborted: bool,
}

#[maybe_async]
impl<'txn, S: Storage, D: SqlDialect> Transaction<'txn, S, D> {
    /// Commits the current transaction.
    pub async fn commit(self) -> Result<(), DatabaseError> {
        self.check_aborted()?;
        self.inner.commit().await?;

        Ok(())
    }

    pub fn is_aborted(&self) -> bool {
        self.aborted
    }

    pub(crate) fn check_aborted(&self) -> Result<(), DatabaseError> {
        if self.aborted {
            return Err(DatabaseError::TransactionAborted);
        }
        Ok(())
    }
}

#[maybe_async]
impl<'a, 'txn, S: Storage, D: SqlDialect> BindSource for &'a mut Transaction<'txn, S, D> {
    type Iter = TransactionIter<'a, 'a, S::TransactionType<'txn>>;
    type Transaction = S::TransactionType<'txn>;

    type Storage = S;
    type Dialect = D;

    async fn execute<F>(self, _read_only: bool, build: F) -> Result<Self::Iter, DatabaseError>
    where
        F: for<'s> FnOnce(
                &'s State<S, D>,
                &Self::Transaction,
            ) -> Result<(Executor<'s>, PlanArena<'s>), DatabaseError>
            + MaybeSend,
    {
        self.check_aborted()?;
        let (executor, arena) = build(self.state, &self.inner)?;
        if self.read_only && !executor.plan().command_type().is_read_only() {
            return Err(DatabaseError::UnsupportedStmt(
                "cannot write in a read-only transaction".into(),
            ));
        }
        let writes = !executor.plan().command_type().is_read_only();
        let savepoint = statement_savepoint(self.state.dialect(), executor.plan(), &self.inner);
        let (arena, executor) =
            match self
                .state
                .execute_with_savepoint(&mut self.inner, executor, arena, savepoint)
                .await
            {
                Ok(execution) => execution,
                Err(err) => {
                    self.aborted |= writes && !savepoint;
                    return Err(err);
                }
            };
        Ok(TransactionIter::new(arena, executor)
            .statement_savepoint(savepoint)
            .abort_on_error((writes && !savepoint).then_some(&mut self.aborted)))
    }

    #[cfg(feature = "orm")]
    fn explain<A, F>(self, params: A, build: F) -> Result<String, DatabaseError>
    where
        A: AsRef<[(usize, LogicalType)]>,
        F: for<'bind> FnOnce(
            &mut Binder<'bind, '_, Self::Transaction, A, Self::Dialect>,
            &mut PlanArena<'_>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        let (plan, mut arena) = self.state.build_plan(params, &self.inner, build)?;
        Ok(plan.explain(&mut arena, self.state.dialect().type_visitor(), 0))
    }
}

struct TransactionGuard<'a, 'p, T: StorageTransaction + 'p> {
    arena: ExecArena<'p, 'a, T>,
    active: bool,
    aborted: Option<&'a mut bool>,
    statement_savepoint: bool,
}

impl<T: StorageTransaction> TransactionGuard<'_, '_, T> {
    #[inline]
    fn finish(&mut self, buffer: Option<&mut ExecBuffer>) {
        if !self.active {
            return;
        }
        self.active = false;
        self.arena.release_iters(buffer);
    }

    fn release_statement_savepoint(&mut self) -> Result<(), DatabaseError> {
        if !self.statement_savepoint {
            return Ok(());
        }
        self.statement_savepoint = false;
        self.arena.transaction_mut().release_savepoint()
    }

    fn rollback_statement_savepoint(&mut self) -> Result<(), DatabaseError> {
        if !self.statement_savepoint {
            return Ok(());
        }
        self.statement_savepoint = false;
        self.arena.transaction_mut().rollback_to_savepoint()
    }
}

#[maybe_async]
impl<'p, T: StorageTransaction + 'p> TransactionGuard<'_, 'p, T> {
    /// Pulls the next row of `executor`, finishing the execution once the rows run out
    /// or the execution fails.
    ///
    /// The row lends values for `'txn`, which the caller must not let outlive the transaction.
    #[inline]
    async fn next_tuple<'txn, A: MetaArena + 'p, R>(
        &mut self,
        executor: &mut Executor<'p>,
        plan_arena: &mut ExecMetaArena<A>,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, 'txn>) -> R,
    ) -> Result<Option<R>, DatabaseError> {
        if !self.active {
            return Ok(None);
        }
        match executor.next_tuple(&mut self.arena, plan_arena).await {
            Ok(true) => {
                let schema = SchemaView::new(&executor.schema, plan_arena);
                Ok(Some(f(
                    &schema,
                    &mut ResultRow::new(executor.buffer.result_mut()),
                )))
            }
            Ok(false) => {
                self.finish(Some(&mut executor.buffer));
                self.release_statement_savepoint()?;
                Ok(None)
            }
            Err(err) => {
                self.finish(Some(&mut executor.buffer));
                if self.statement_savepoint {
                    self.rollback_statement_savepoint()?;
                } else if let Some(aborted) = self.aborted.as_deref_mut() {
                    *aborted = true;
                }
                Err(err)
            }
        }
    }
}

impl<T: StorageTransaction> Drop for TransactionGuard<'_, '_, T> {
    fn drop(&mut self) {
        self.finish(None);
        let _ = self.release_statement_savepoint();
    }
}

/// Raw result iterator returned by transaction execution APIs.
///
/// `'a` borrows the transaction, `'p` the plan its [`Executor`] runs.
pub struct TransactionIter<'a, 'p, T: StorageTransaction + 'p, A: MetaArena + 'p = PlanArena<'p>> {
    // Drop execution before the metadata arena it borrows from, and before the
    // executor, whose plan the storage iterators in the guard may borrow.
    guard: TransactionGuard<'a, 'p, T>,
    executor: Executor<'p>,
    plan_arena: ExecMetaArena<A>,
}

#[maybe_async]
impl<'a, 'p, T: StorageTransaction + 'p, A: MetaArena + 'p> TransactionIter<'a, 'p, T, A> {
    pub(crate) fn new(
        plan_arena: ExecMetaArena<A>,
        (executor, arena): (Executor<'p>, ExecArena<'p, 'a, T>),
    ) -> Self {
        Self {
            guard: TransactionGuard {
                arena,
                active: true,
                aborted: None,
                statement_savepoint: false,
            },
            executor,
            plan_arena,
        }
    }

    pub(crate) fn abort_on_error(mut self, aborted: Option<&'a mut bool>) -> Self {
        self.guard.aborted = aborted;
        self
    }

    pub(crate) fn statement_savepoint(mut self, enabled: bool) -> Self {
        self.guard.statement_savepoint = enabled;
        self
    }

    #[inline]
    pub fn schema<R>(&self, f: impl FnOnce(&SchemaView<'_, '_>) -> R) -> R {
        f(&SchemaView::new(&self.executor.schema, &self.plan_arena))
    }

    /// Advances to the next row and runs `f` on it. The iterator borrows its transaction for
    /// `'a`, so the row lends values for as long (see [`ResultRow::take_txn_value`]).
    #[inline]
    pub async fn next_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, 'a>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError> {
        self.guard
            .next_tuple(&mut self.executor, &mut self.plan_arena, f)
            .await
    }

    #[inline]
    pub async fn done(mut self) -> Result<(), DatabaseError> {
        while self.next_tuple(|_, _| ()).await?.is_some() {}
        Ok(())
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> TransactionIter<'a, 'a, T, PlanArena<'a>> {
    async fn done_with_ddl_apply(
        mut self,
    ) -> Result<(PlanArena<'a>, Vec<DDLApply>), DatabaseError> {
        while self.next_tuple(|_, _| ()).await?.is_some() {}
        let Self {
            mut guard,
            plan_arena,
            ..
        } = self;
        let ddl_apply = guard.arena.take_ddl_apply();
        drop(guard);
        Ok((plan_arena.into_parent(), ddl_apply))
    }
}

#[maybe_async]
impl<'p, T: StorageTransaction + 'p, A: MetaArena + 'p> ResultIter
    for TransactionIter<'_, 'p, T, A>
{
    fn schema<R>(&self, f: impl FnOnce(&SchemaView<'_, '_>) -> R) -> R {
        TransactionIter::schema(self, f)
    }

    async fn next_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, '_>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError> {
        TransactionIter::next_tuple(self, f).await
    }

    async fn done(self) -> Result<(), DatabaseError> {
        TransactionIter::done(self).await
    }
}

#[maybe_async]
impl<'a, 'p, T: StorageTransaction + 'p, A: MetaArena + 'p> TxnResultIter<'a>
    for TransactionIter<'a, 'p, T, A>
{
    async fn next_txn_tuple<R: MaybeSend>(
        &mut self,
        f: impl FnOnce(&SchemaView<'_, '_>, &mut ResultRow<'_, 'a>) -> R + MaybeSend,
    ) -> Result<Option<R>, DatabaseError> {
        TransactionIter::next_tuple(self, f).await
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
pub(crate) mod test {
    use crate::binder::{Binder, BinderContext};
    use crate::catalog::{ColumnCatalog, ColumnDesc};
    use crate::db::{optimizer_pipeline, CatalogKind, DataBaseBuilder, DatabaseError, ResultIter};
    use crate::execution::dql::projection::Projection;
    use crate::execution::execute_input;
    use crate::expression::{AliasType, BinaryOperator, ScalarExpression};
    use crate::optimizer::core::statistics_meta::StatisticMetaLoader;
    use crate::planner::operator::join::{JoinCondition, JoinOperator, JoinType};
    use crate::planner::operator::project::ProjectOperator;
    use crate::planner::operator::table_scan::TableScanOperator;
    use crate::planner::operator::values::ValuesOperator;
    use crate::planner::operator::Operator;
    use crate::planner::{Childrens, ExprRef, LogicalPlan, PlanArena, TableArenaCell};
    #[cfg(feature = "rocksdb")]
    use crate::storage::TransactionIsolationLevel;
    use crate::storage::{
        table_codec::TableCodec, NameMapping, StatisticsMetaCache, Storage, StorageTransaction,
        TableCache,
    };
    use crate::types::tuple::{Tuple, TupleImpl};
    use crate::types::value::DataValue;
    use crate::types::LogicalType;
    use chrono::{Datelike, Local};
    #[cfg(feature = "rocksdb")]
    use std::io::ErrorKind;
    #[cfg(feature = "unsafe_txdb_checkpoint")]
    use std::sync::atomic::AtomicUsize;
    #[cfg(feature = "unsafe_txdb_checkpoint")]
    use std::sync::atomic::Ordering;
    #[cfg(feature = "unsafe_txdb_checkpoint")]
    use std::sync::Arc;
    #[cfg(feature = "unsafe_txdb_checkpoint")]
    use std::thread;
    #[cfg(feature = "unsafe_txdb_checkpoint")]
    use std::time::Duration;
    use tempfile::TempDir;

    fn table_id(name: &str) -> crate::catalog::TableId {
        name.bytes()
            .fold(0, |id, byte| id << 8 | crate::catalog::TableId::from(byte))
    }

    fn literal_input(
        name: &str,
        values: &[i32],
        position: usize,
        arena: &mut PlanArena,
    ) -> Result<(LogicalPlan, ExprRef), DatabaseError> {
        let mut column = ColumnCatalog::new(
            name.into(),
            false,
            ColumnDesc::new(LogicalType::Integer, None, false, None)?,
        );
        column.set_table(table_id(name), 0);
        let column = arena.alloc_column(column);
        let key = arena.alloc_expression(ScalarExpression::column_expr(column, position));
        let rows = values
            .iter()
            .map(|value| {
                arena.alloc_expression(ScalarExpression::Constant(DataValue::Int32(*value)))
            })
            .collect();
        Ok((
            LogicalPlan::new(
                Operator::Values(ValuesOperator {
                    rows,
                    row_count: values.len(),
                    schema_ref: vec![column],
                }),
                Childrens::None,
            ),
            key,
        ))
    }

    #[test]
    async fn late_project_collapse_preserves_oriented_columns_and_aliases(
    ) -> Result<(), DatabaseError> {
        for alias in [false, true] {
            let tables = TableArenaCell::default();
            let mut arena = PlanArena::new(&tables);
            let (left, large) = literal_input("large", &[1, 2, 3, 4], 0, &mut arena)?;
            let (right, small) = literal_input("small", &[99], 1, &mut arena)?;
            let join =
                JoinOperator::build(left, right, JoinCondition::None, JoinType::Cross, false);
            let output = if alias {
                arena.alloc_expression(ScalarExpression::Alias {
                    expr: large,
                    alias: AliasType::Name("wanted".into()),
                })
            } else {
                large
            };
            // Repeating the selected column must not lose an output slot.
            let mut plan = LogicalPlan::new(
                Operator::Project(ProjectOperator::new(vec![output, output, small])),
                Childrens::Only(Box::new(join)),
            );
            let schema = plan.output_schema(&mut arena).clone();
            let cache = StatisticsMetaCache::default();
            let loader = StatisticMetaLoader::new(&cache);
            let mut plan = optimizer_pipeline()
                .instantiate(plan)
                .find_best(Some(&loader), &mut arena)?;
            plan.populate_output_schema_recursive(&mut arena);
            assert_eq!(plan.output_schema(&mut arena), &schema);
            let Childrens::Only(join) = plan.childrens.as_ref() else {
                unreachable!()
            };
            assert!(
                matches!(join.operator, Operator::Join(_)),
                "restore Project should be collapsed"
            );
            let Childrens::Twins { left, right } = join.childrens.as_ref() else {
                unreachable!()
            };
            assert_eq!(left.estimated_rows(), Some(1));
            assert_eq!(right.estimated_rows(), Some(4));
            let Operator::Project(project) = &plan.operator else {
                unreachable!()
            };
            let Childrens::Only(input) = plan.childrens.as_ref() else {
                unreachable!()
            };
            let storage = crate::storage::new_test_storage().await;
            let transaction = storage.transaction()?;
            let table_cache = TableCache::default();
            let context = &table_cache;
            let mut executor =
                execute_input::<_, Projection>((project, input), context, arena, &transaction);
            for value in [1, 2, 3, 4] {
                assert_eq!(
                    executor.next_tuple().await?.cloned().unwrap(),
                    vec![
                        DataValue::Int32(value),
                        DataValue::Int32(value),
                        DataValue::Int32(99)
                    ]
                );
            }
            assert!(executor.next_tuple().await?.is_none());
        }
        Ok(())
    }

    #[test]
    async fn late_project_collapse_inlines_computed_output() -> Result<(), DatabaseError> {
        let tables = TableArenaCell::default();
        let mut arena = PlanArena::new(&tables);
        let (left, large) = literal_input("large", &[1, 2, 3, 4], 0, &mut arena)?;
        let (right, small) = literal_input("small", &[99], 1, &mut arena)?;
        let join = JoinOperator::build(left, right, JoinCondition::None, JoinType::Cross, false);
        let ten = arena.alloc_expression(ScalarExpression::Constant(DataValue::Int32(10)));
        let computed = arena.alloc_expression(ScalarExpression::Binary {
            op: BinaryOperator::Plus,
            left_expr: large,
            right_expr: ten,
            evaluator: None,
            ty: LogicalType::Integer,
        });
        let mut plan = LogicalPlan::new(
            Operator::Project(ProjectOperator::new(vec![computed, small])),
            Childrens::Only(Box::new(join)),
        );
        let schema = plan.output_schema(&mut arena).clone();
        let cache = StatisticsMetaCache::default();
        let loader = StatisticMetaLoader::new(&cache);
        let mut plan = optimizer_pipeline()
            .instantiate(plan)
            .find_best(Some(&loader), &mut arena)?;
        plan.populate_output_schema_recursive(&mut arena);
        assert_eq!(plan.output_schema(&mut arena), &schema);
        let Childrens::Only(child) = plan.childrens.as_ref() else {
            unreachable!()
        };
        assert!(
            matches!(child.operator, Operator::Join(_)),
            "computed expressions should be substituted into the output Project"
        );
        let Operator::Project(project) = &plan.operator else {
            unreachable!()
        };
        let Childrens::Only(input) = plan.childrens.as_ref() else {
            unreachable!()
        };
        let storage = crate::storage::new_test_storage().await;
        let transaction = storage.transaction()?;
        let table_cache = TableCache::default();
        let context = &table_cache;
        let mut executor =
            execute_input::<_, Projection>((project, input), context, arena, &transaction);
        for value in [11, 12, 13, 14] {
            assert_eq!(
                executor.next_tuple().await?.cloned().unwrap(),
                vec![DataValue::Int32(value), DataValue::Int32(99)]
            );
        }
        assert!(executor.next_tuple().await?.is_none());
        Ok(())
    }

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn database_handles_are_send_sync() {
        #[cfg(feature = "async")]
        assert_send_sync::<super::Database<crate::storage::TestStorage>>();
        #[cfg(feature = "rocksdb")]
        assert_send_sync::<super::Database<crate::storage::rocksdb::RocksStorage>>();
        #[cfg(feature = "lmdb")]
        assert_send_sync::<super::Database<crate::storage::lmdb::LmdbStorage>>();
    }

    #[test]
    async fn scalar_query_view_references_survive_catalog_reload() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        {
            let mut db = DataBaseBuilder::path(".").build_with_storage(storage.clone())?;
            db.ddl("create view scalar_a as select (select 11) as v")
                .await?;
            db.ddl("create view scalar_b as select (select 22) as v")
                .await?;
            db.ddl("create view scalar_nested as select (select (select 33)) as v")
                .await?;
        }

        let mut db = DataBaseBuilder::path(".").build_with_storage(storage)?;
        // Loading in a different order must preserve the saved initialization references.
        for name in ["scalar_b", "scalar_a", "scalar_nested"] {
            db.load(CatalogKind::View(name.into())).await?;
        }
        let sql = "select a.v, b.v, c.v, (select 44) from scalar_a a \
                   cross join scalar_b b cross join scalar_nested c";
        let mut iter = db.run(sql).await?;
        assert_eq!(
            iter.next_tuple(|_, row| row.clone()).await?.unwrap(),
            vec![
                DataValue::Int32(11),
                DataValue::Int32(22),
                DataValue::Int32(33),
                DataValue::Int32(44),
            ]
        );
        assert!(iter.next_tuple(|_, _| ()).await?.is_none());
        iter.done().await?;

        // New definitions must not reuse references registered by the loaded views.
        db.ddl("create view scalar_new as select (select 55) as v")
            .await?;
        let mut iter = db
            .run("select a.v, b.v from scalar_a a cross join scalar_new b")
            .await?;
        assert_eq!(
            iter.next_tuple(|_, row| row.clone()).await?.unwrap(),
            vec![DataValue::Int32(11), DataValue::Int32(55)]
        );
        iter.done().await?;
        Ok(())
    }

    #[cfg(feature = "time")]
    #[test]
    async fn function_default_survives_table_reload() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        {
            let mut db = DataBaseBuilder::path(".").build_with_storage(storage.clone())?;
            db.ddl("create table t (id int primary key, v timestamp default current_timestamp)")
                .await?;
        }

        let mut db = DataBaseBuilder::path(".").build_with_storage(storage)?;
        db.load(CatalogKind::Table("t".into())).await?;
        db.run("insert into t (id) values (1)")
            .await?
            .done()
            .await?;
        let mut iter = db.run("select v from t").await?;
        assert_eq!(
            iter.next_tuple(|_, row| matches!(row[0], DataValue::Time64(..)))
                .await?,
            Some(true),
        );
        iter.done().await
    }

    pub(crate) async fn build_table<T: StorageTransaction>(
        names: &mut NameMapping,
        table_cache: &mut TableCache,
        transaction: &mut T,
        plan_arena: &mut PlanArena<'_>,
    ) -> Result<(), DatabaseError> {
        let columns = vec![
            ColumnCatalog::new(
                "c1".to_string(),
                false,
                ColumnDesc::new(LogicalType::Integer, Some(0), false, None).unwrap(),
            ),
            ColumnCatalog::new(
                "c2".to_string(),
                false,
                ColumnDesc::new(LogicalType::Boolean, None, false, None).unwrap(),
            ),
            ColumnCatalog::new(
                "c3".to_string(),
                false,
                ColumnDesc::new(LogicalType::Integer, None, false, None).unwrap(),
            ),
        ];
        let mut table_codec = TableCodec::default();
        if let Some(table) = transaction
            .create_table(
                &mut table_codec,
                plan_arena,
                "t1".to_string(),
                columns,
                &[],
                &[],
                false,
            )
            .await?
        {
            let table = table.transplant_to_table_arena(plan_arena)?;
            names.insert_table(table_cache, table);
        }

        Ok(())
    }

    async fn next_tuple_owned<I: ResultIter>(
        iter: &mut I,
    ) -> Result<Option<TupleImpl>, DatabaseError> {
        iter.next_tuple(|_, tuple| tuple.clone()).await
    }

    async fn next_values<I: ResultIter>(iter: &mut I) -> Result<Option<TupleImpl>, DatabaseError> {
        iter.next_tuple(|_, tuple| tuple.clone()).await
    }

    async fn read_single_i32<I>(mut iter: I) -> Result<i32, DatabaseError>
    where
        I: ResultIter,
    {
        let value = match iter
            .next_tuple(|_, tuple| match (tuple.len(), tuple.get(0)) {
                (1, Some(DataValue::Int32(value))) => *value,
                _ => panic!("expected a single Int32 column, got {tuple:?}"),
            })
            .await?
        {
            Some(value) => value,
            None => panic!("expected one result row"),
        };
        iter.done().await?;
        Ok(value)
    }

    #[cfg(feature = "unsafe_txdb_checkpoint")]
    fn query_i32<S: Storage>(
        database: &crate::db::Database<S>,
        sql: &str,
    ) -> Result<i32, DatabaseError> {
        let mut iter = database.run(sql)?;
        let value = match iter.next_tuple(|_, tuple| match (tuple.len(), tuple.get(0)) {
            (1, Some(DataValue::Int32(value))) => *value,
            _ => panic!("expected a single Int32 column, got {tuple:?}"),
        })? {
            Some(value) => value,
            None => panic!("expected one result row for query: {sql}"),
        };
        iter.done()?;
        Ok(value)
    }

    #[cfg(not(feature = "async"))]
    #[test]
    async fn rejected_not_null_update_preserves_memory_index() -> Result<(), DatabaseError> {
        let mut db = DataBaseBuilder::path(".").build_in_memory().await?;
        db.ddl("create table t(id int primary key, b int not null unique, c int)")
            .await?;
        db.run("insert into t values (1, 10, null)")
            .await?
            .done()
            .await?;

        let result = db
            .run("update t set b = c where id = 1")
            .await?
            .done()
            .await;
        assert!(
            matches!(result, Err(DatabaseError::NotNull { column: Some(name), .. }) if name == "b")
        );

        let query = "select id from t where b = 10";
        let mut explain = db.run(format!("explain {query}")).await?;
        assert_eq!(
            explain
                .next_tuple(|_, row| row[0].to_string().contains("IndexScan By uk_b_index"))
                .await?,
            Some(true),
        );
        explain.done().await?;
        assert_eq!(read_single_i32(db.run(query).await?).await?, 1);
        Ok(())
    }

    #[test]
    async fn test_check_constraint_rejections() -> Result<(), DatabaseError> {
        let mut db = DataBaseBuilder::path(".").build_in_memory().await?;
        for (sql, expected) in [
            (
                "create table t(id int primary key, v int check (v in (select 1)))",
                "subqueries",
            ),
            (
                "create table t(id int primary key, v int check (v > (select 1)))",
                "subqueries",
            ),
            (
                "create table t(id int primary key, v int check (count(v) > 0))",
                "aggregate functions",
            ),
            (
                "create table t(id int primary key, v int, check (v > 0) not enforced)",
                "NOT ENFORCED",
            ),
        ] {
            let err = db.ddl(sql).await.unwrap_err();
            assert!(err.to_string().contains(expected), "{sql}: {err}");
        }

        // A rejected UPDATE leaves the row and its index entries as they were.
        db.ddl("create table t(id int primary key, b int unique check (b < 100), c int)")
            .await?;
        db.run("insert into t values (1, 10, 1000)")
            .await?
            .done()
            .await?;
        let result = db
            .run("update t set b = c where id = 1")
            .await?
            .done()
            .await;
        assert!(matches!(result, Err(DatabaseError::CheckViolation(name)) if name == "t_chk_1"));
        assert_eq!(
            read_single_i32(db.run("select id from t where b = 10").await?).await?,
            1
        );
        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_foreign_keys_load_related_tables() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let violation = |result: Result<(), DatabaseError>| match result {
            Err(DatabaseError::ForeignKeyViolation(name)) => name,
            other => panic!("expected a foreign key violation, got {other:?}"),
        };
        {
            let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
            kite_sql.ddl("create table users (id int primary key)")?;
            kite_sql.ddl(
                "create table orders (id int primary key, user_id int references users(id), index (user_id))",
            )?;
            kite_sql.run("insert into users values (1), (2)")?.done()?;
            kite_sql.run("insert into orders values (10, 1)")?.done()?;
            kite_sql.ddl("alter table orders rename to purchases")?;
        }
        {
            let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
            kite_sql.load(CatalogKind::Table("users".to_string()))?;
            assert_eq!(
                violation(
                    kite_sql
                        .run("delete from users where id = 1")
                        .and_then(|iter| iter.done())
                ),
                "orders_fk_1"
            );
        }
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.load(CatalogKind::Table("purchases".to_string()))?;
        assert_eq!(
            violation(
                kite_sql
                    .run("insert into purchases values (11, 3)")
                    .and_then(|iter| iter.done())
            ),
            "orders_fk_1"
        );
        kite_sql.run("delete from users where id = 2")?.done()?;
        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_foreign_key_child_insert_conflicts_with_parent_delete() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.ddl("create table users (id int primary key)")?;
        kite_sql.ddl(
            "create table orders (id int primary key, user_id int references users(id), index (user_id))",
        )?;
        kite_sql.run("insert into users values (1)")?.done()?;

        let mut insert_child = kite_sql.new_transaction(false)?;
        let mut delete_parent = kite_sql.new_transaction(false)?;
        insert_child
            .run("insert into orders values (10, 1)")?
            .done()?;
        let deleted = delete_parent
            .run("delete from users where id = 1")
            .and_then(|iter| iter.done())
            .and_then(|_| delete_parent.commit());
        let inserted = insert_child.commit();
        assert!(deleted.is_err() || inserted.is_err());
        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_rocksdb_index_meta_survives_reopen() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        {
            let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
            kite_sql.ddl("create table t (id int primary key, v int)")?;
        }
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.load(CatalogKind::Table("t".to_string()))?;
        kite_sql.ddl("create index i_v on t (v)")?;
        assert!(matches!(
            kite_sql.ddl("create index i_v on t (v)"),
            Err(DatabaseError::DuplicateIndex(name)) if name == "i_v"
        ));
        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_foreign_key_on_update_cascade_survives_reopen() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        {
            let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
            kite_sql.ddl("create table parents (id int primary key)")?;
            kite_sql.ddl(
                "create table children (id int primary key, \
                 pid int references parents(id) on update cascade, index (pid))",
            )?;
            kite_sql.run("insert into parents values (1)")?.done()?;
            kite_sql
                .run("insert into children values (10, 1)")?
                .done()?;
        }

        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.load(CatalogKind::Table("parents".to_string()))?;
        kite_sql.load(CatalogKind::Table("children".to_string()))?;
        kite_sql
            .run("update parents set id = 2 where id = 1")?
            .done()?;
        let mut count = kite_sql.run("select count(*) from children where pid = 2")?;
        assert_eq!(
            count.next_tuple(|_, row| row.clone())?.unwrap(),
            vec![DataValue::Int64(1)]
        );
        count.done()?;
        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_check_constraints_survive_reopen() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let violation = |result: Result<(), DatabaseError>| match result {
            Err(DatabaseError::CheckViolation(name)) => name,
            other => panic!("expected a check violation, got {other:?}"),
        };
        {
            let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
            kite_sql.ddl(
                "create table t_check (id int primary key, memo varchar, \
                 name varchar check (char_length(name) > 1), \
                 v int constraint v_positive check (v > 0))",
            )?;
            kite_sql
                .run("insert into t_check values (1, 'm', 'ab', 1)")?
                .done()?;
        }

        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.load(CatalogKind::Table("t_check".to_string()))?;
        // The checks still read the right columns after an earlier column is dropped.
        kite_sql.ddl("alter table t_check drop column memo")?;
        assert_eq!(
            violation(
                kite_sql
                    .run("insert into t_check values (2, 'ab', 0)")
                    .and_then(|iter| iter.done())
            ),
            "v_positive"
        );
        assert_eq!(
            violation(
                kite_sql
                    .run("update t_check set name = 'a' where id = 1")
                    .and_then(|iter| iter.done())
            ),
            "t_check_chk_1"
        );
        kite_sql
            .run("insert into t_check values (2, 'ab', 2)")?
            .done()?;

        // Dropping `name` drops the check that reads only it; the rest survive a reopen.
        kite_sql.ddl("alter table t_check drop column name")?;
        drop(kite_sql);
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.load(CatalogKind::Table("t_check".to_string()))?;
        assert_eq!(
            violation(
                kite_sql
                    .run("insert into t_check values (3, 0)")
                    .and_then(|iter| iter.done())
            ),
            "v_positive"
        );
        kite_sql.run("insert into t_check values (3, 3)")?.done()?;

        // Checks added and dropped by ALTER TABLE survive a reopen as well.
        kite_sql.ddl("alter table t_check add constraint id_small check (id < 10)")?;
        kite_sql.ddl("alter table t_check drop constraint v_positive")?;
        drop(kite_sql);
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.load(CatalogKind::Table("t_check".to_string()))?;
        assert_eq!(
            violation(
                kite_sql
                    .run("insert into t_check values (10, 1)")
                    .and_then(|iter| iter.done())
            ),
            "id_small"
        );
        kite_sql.run("insert into t_check values (4, 0)")?.done()?;

        Ok(())
    }

    #[test]
    async fn test_run_sql() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut database = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;
        database
            .ddl("create table t1(c1 int primary key, c2 boolean, c3 int)")
            .await?;

        let mut iter = database.run("select * from t1").await?;
        while iter
            .next_tuple(|_, tuple| {
                println!("{tuple:#?}");
            })
            .await?
            .is_some()
        {}
        iter.done().await?;
        Ok(())
    }

    /// use [CurrentDate](crate::function::current_date::CurrentDate) on this case
    #[test]
    async fn test_udf() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;
        let mut iter = kite_sql.run("select current_date()").await?;

        iter.schema(|schema| {
            assert_eq!(schema.len(), 1);
            let column = schema.get(0).unwrap();
            assert_eq!(column.name(), "current_date()");
            assert_eq!(column.datatype(), &LogicalType::Date);
        });
        assert_eq!(
            next_tuple_owned(&mut iter).await?.unwrap(),
            Tuple::new(
                None,
                vec![DataValue::Date32(Local::now().num_days_from_ce())]
            )
        );
        assert!(iter.next_tuple(|_, _| ()).await?.is_none());

        Ok(())
    }

    /// use [Numbers](crate::function::numbers::Numbers) on this case
    #[test]
    async fn test_udtf() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;
        let mut iter = kite_sql.run(
            "SELECT * FROM (select * from table(numbers(10)) a ORDER BY number LIMIT 5) OFFSET 3",
        ).await?;

        iter.schema(|schema| {
            assert_eq!(schema.len(), 1);
            let column = schema.get(0).unwrap();
            assert_eq!(column.name(), "number");
            assert_eq!(column.datatype(), &LogicalType::Integer);
        });
        assert_eq!(
            next_tuple_owned(&mut iter).await?.unwrap(),
            Tuple::new(None, vec![DataValue::Int32(3)])
        );
        assert_eq!(
            next_tuple_owned(&mut iter).await?.unwrap(),
            Tuple::new(None, vec![DataValue::Int32(4)])
        );
        Ok(())
    }

    #[test]
    async fn test_join_on_alias_right_key_is_localized() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        kite_sql
            .ddl("CREATE TABLE onecolumn (id INT PRIMARY KEY, x INT NULL)")
            .await?;
        kite_sql
            .ddl("CREATE TABLE empty (e_id INT PRIMARY KEY, x INT)")
            .await?;

        let stmt = kite_sql.state.parse_statement(
            "SELECT * FROM onecolumn AS a(aid, x) JOIN empty AS b(bid, y) ON a.x = b.y",
        )?;
        let transaction = kite_sql.storage.transaction()?;
        let mut binder = Binder::new(
            BinderContext::new(
                kite_sql.state.names(),
                kite_sql.state.table_cache(),
                kite_sql.state.view_cache(),
                &transaction,
                kite_sql.state.scala_functions(),
                kite_sql.state.table_functions(),
                kite_sql.state.aggregate_functions(),
                kite_sql.state.dialect(),
            ),
            &[],
            None,
        );
        let mut source_plan_arena = PlanArena::new(kite_sql.state.table_arena());
        let source_plan = binder.bind(&stmt, &mut source_plan_arena)?;
        let (best_plan, best_plan_arena) =
            kite_sql
                .state
                .build_plan([], &transaction, |binder, arena| binder.bind(&stmt, arena))?;

        let join_plan = match source_plan.operator {
            Operator::Project(_) => source_plan.childrens.pop_only(),
            Operator::Join(_) => source_plan,
            _ => unreachable!("expected a join plan"),
        };
        let Operator::Join(join_op) = join_plan.operator else {
            unreachable!("expected join operator");
        };
        let JoinCondition::On { on, filter } = join_op.on else {
            unreachable!("expected join condition");
        };
        assert!(filter.is_none());
        assert_eq!(on.len(), 1);
        let ScalarExpression::ColumnRef {
            position: left_position,
            ..
        } = source_plan_arena.expression(on[0].0.unpack_alias(&source_plan_arena))
        else {
            unreachable!("expected left join key column ref");
        };
        let ScalarExpression::ColumnRef {
            position: right_position,
            ..
        } = source_plan_arena.expression(on[0].1.unpack_alias(&source_plan_arena))
        else {
            unreachable!("expected right join key column ref");
        };
        assert_eq!(*left_position, 1);
        assert_eq!(*right_position, 1);

        let join_plan = match best_plan.operator {
            Operator::Project(_) => best_plan.childrens.pop_only(),
            Operator::Join(_) => best_plan,
            _ => unreachable!("expected a join plan"),
        };
        let Operator::Join(join_op) = join_plan.operator else {
            unreachable!("expected join operator");
        };
        let JoinCondition::On { on, .. } = join_op.on else {
            unreachable!("expected join condition");
        };
        let ScalarExpression::ColumnRef {
            position: right_position,
            ..
        } = best_plan_arena.expression(on[0].1.unpack_alias(&best_plan_arena))
        else {
            unreachable!("expected right join key column ref");
        };
        assert_eq!(*right_position, 1);

        Ok(())
    }

    #[test]
    async fn test_join_on_with_right_filter_keeps_localized_key() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        kite_sql
            .ddl("CREATE TABLE onecolumn (id INT PRIMARY KEY, x INT NULL)")
            .await?;
        kite_sql
            .ddl("CREATE TABLE twocolumn (t_id INT PRIMARY KEY, x INT NULL, y INT NULL)")
            .await?;

        let stmt = kite_sql.state.parse_statement(
            "SELECT o.x, t.y FROM onecolumn o INNER JOIN twocolumn t ON (o.x=t.x AND t.y=53)",
        )?;
        let transaction = kite_sql.storage.transaction()?;
        let mut binder = Binder::new(
            BinderContext::new(
                kite_sql.state.names(),
                kite_sql.state.table_cache(),
                kite_sql.state.view_cache(),
                &transaction,
                kite_sql.state.scala_functions(),
                kite_sql.state.table_functions(),
                kite_sql.state.aggregate_functions(),
                kite_sql.state.dialect(),
            ),
            &[],
            None,
        );
        let mut source_plan_arena = PlanArena::new(kite_sql.state.table_arena());
        let source_plan = binder.bind(&stmt, &mut source_plan_arena)?;
        let (best_plan, best_plan_arena) =
            kite_sql
                .state
                .build_plan([], &transaction, |binder, arena| binder.bind(&stmt, arena))?;

        let join_plan = match source_plan.operator {
            Operator::Project(_) => source_plan.childrens.pop_only(),
            Operator::Join(_) => source_plan,
            _ => unreachable!("expected a join plan"),
        };
        let Operator::Join(join_op) = join_plan.operator else {
            unreachable!("expected join operator");
        };
        let JoinCondition::On { on, filter } = join_op.on else {
            unreachable!("expected join condition");
        };
        assert_eq!(on.len(), 1);
        let ScalarExpression::ColumnRef {
            position: left_position,
            ..
        } = source_plan_arena.expression(on[0].0.unpack_alias(&source_plan_arena))
        else {
            unreachable!("expected left join key column ref");
        };
        let ScalarExpression::ColumnRef {
            position: right_position,
            ..
        } = source_plan_arena.expression(on[0].1.unpack_alias(&source_plan_arena))
        else {
            unreachable!("expected right join key column ref");
        };
        assert_eq!(*left_position, 1);
        assert_eq!(*right_position, 1);
        let Some(filter) = filter else {
            unreachable!("expected join filter");
        };
        let mut referenced_columns = Vec::new();
        filter.all_referenced_columns(&source_plan_arena, |_, column, _| {
            referenced_columns.push(*column);
            true
        })?;
        assert_eq!(referenced_columns.len(), 1);
        assert_eq!(source_plan_arena.column(referenced_columns[0]).name(), "y");

        let join_plan = match best_plan.operator {
            Operator::Project(_) => best_plan.childrens.pop_only(),
            Operator::Join(_) => best_plan,
            _ => unreachable!("expected a join plan"),
        };
        let Operator::Join(join_op) = join_plan.operator else {
            unreachable!("expected join operator");
        };
        let JoinCondition::On { on, filter } = join_op.on else {
            unreachable!("expected join condition");
        };
        assert_eq!(on.len(), 1);
        assert!(filter.is_none());
        let ScalarExpression::ColumnRef {
            position: left_position,
            ..
        } = best_plan_arena.expression(on[0].0.unpack_alias(&best_plan_arena))
        else {
            unreachable!("expected left join key column ref");
        };
        let ScalarExpression::ColumnRef {
            position: right_position,
            ..
        } = best_plan_arena.expression(on[0].1.unpack_alias(&best_plan_arena))
        else {
            unreachable!("expected right join key column ref");
        };
        assert_eq!(*left_position, 0);
        assert_eq!(*right_position, 0);

        Ok(())
    }

    #[test]
    async fn test_join_on_with_right_filter_keeps_localized_key_with_data(
    ) -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        kite_sql
            .ddl("CREATE TABLE onecolumn (id INT PRIMARY KEY, x INT NULL)")
            .await?;
        kite_sql
            .ddl("CREATE TABLE twocolumn (t_id INT PRIMARY KEY, x INT NULL, y INT NULL)")
            .await?;
        kite_sql
            .run("INSERT INTO onecolumn(id, x) VALUES (0, 44), (1, NULL), (2, 42)")
            .await?
            .done()
            .await?;
        kite_sql
            .run(
                "INSERT INTO twocolumn(t_id, x, y) VALUES (0,44,51), (1,NULL,52), (2,42,53), (3,45,45)",
            ).await?
            .done().await?;

        let stmt = kite_sql.state.parse_statement(
            "SELECT o.x, t.y FROM onecolumn o INNER JOIN twocolumn t ON (o.x=t.x AND t.y=53)",
        )?;
        let transaction = kite_sql.storage.transaction()?;
        let (best_plan, best_plan_arena) =
            kite_sql
                .state
                .build_plan([], &transaction, |binder, arena| binder.bind(&stmt, arena))?;
        let join_plan = match best_plan.operator {
            Operator::Project(_) => best_plan.childrens.pop_only(),
            Operator::Join(_) => best_plan,
            _ => unreachable!("expected a join plan"),
        };
        let Operator::Join(join_op) = join_plan.operator else {
            unreachable!("expected join operator");
        };
        let JoinCondition::On { on, filter } = join_op.on else {
            unreachable!("expected join condition");
        };
        assert_eq!(on.len(), 1);
        assert!(filter.is_none());
        let ScalarExpression::ColumnRef {
            position: left_position,
            ..
        } = best_plan_arena.expression(on[0].0.unpack_alias(&best_plan_arena))
        else {
            unreachable!("expected left join key column ref");
        };
        let ScalarExpression::ColumnRef {
            position: right_position,
            ..
        } = best_plan_arena.expression(on[0].1.unpack_alias(&best_plan_arena))
        else {
            unreachable!("expected right join key column ref");
        };
        assert_eq!(*left_position, 0);
        assert_eq!(*right_position, 0);
        let (_, mut right_child) = join_plan.childrens.pop_twins();
        if matches!(right_child.operator, Operator::Project(_)) {
            right_child = right_child.childrens.pop_only();
        }
        let Operator::TableScan(TableScanOperator {
            predicate: Some(predicate),
            ..
        }) = right_child.operator
        else {
            unreachable!("expected pushed-down filter on right child");
        };
        let ScalarExpression::Binary {
            left_expr,
            right_expr,
            ..
        } = best_plan_arena.expression(predicate)
        else {
            unreachable!("expected binary filter predicate");
        };
        let ScalarExpression::ColumnRef {
            position: filter_position,
            ..
        } = best_plan_arena.expression(left_expr.unpack_alias(&best_plan_arena))
        else {
            unreachable!("expected filter column ref");
        };
        assert_eq!(*filter_position, 1);
        assert!(matches!(
            best_plan_arena.expression(*right_expr),
            ScalarExpression::Constant(DataValue::Int32(53))
        ));

        Ok(())
    }

    #[test]
    async fn test_prepare_statment() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .histogram_buckets(2)
            .build_in_memory()
            .await?;

        kite_sql
            .ddl("create table t1 (a int primary key, b int)")
            .await?;
        kite_sql
            .run("insert into t1 values(0, 0)")
            .await?
            .done()
            .await?;
        kite_sql
            .run("insert into t1 values(1, 1)")
            .await?
            .done()
            .await?;
        kite_sql
            .run("insert into t1 values(2, 2)")
            .await?
            .done()
            .await?;
        kite_sql.analyze("t1").await?;
        let mut tx = kite_sql.new_transaction(false)?;

        // Filter
        {
            let mut statement = kite_sql.program_sql(
                "explain select * from t1 where b > $1",
                &[(1, LogicalType::Integer)],
            )?;

            let mut iter = statement
                .execute(&mut tx, &[(1, DataValue::Int32(0).into())])
                .await?;

            let row = next_tuple_owned(&mut iter).await?.unwrap();
            let plan = row[0].utf8().unwrap();
            assert_eq!(
                plan,
                "Projection [t1.a, t1.b] [Project => (Sort Option: Follow)] TableScan t1 -> [t1.a, t1.b], Filter: (t1.b > 0) [SeqScan => (Sort Option: None)]"
            );
        }
        // Aggregate
        {
            let mut statement = kite_sql.program_sql(
                "explain select a + $1, max(b + $2) from t1 where b > $3 group by a + $1",
                &[
                    (1, LogicalType::Integer),
                    (2, LogicalType::Integer),
                    (3, LogicalType::Integer),
                ],
            )?;

            let mut iter = statement
                .execute(
                    &mut tx,
                    &[
                        (1, DataValue::Int32(0).into()),
                        (2, DataValue::Int32(0).into()),
                        (3, DataValue::Int32(1).into()),
                        (4, DataValue::Int32(0).into()),
                    ],
                )
                .await?;
            let row = next_tuple_owned(&mut iter).await?.unwrap();
            let plan = row[0].utf8().unwrap();
            assert_eq!(
                plan,
                "Projection [(t1.a + $1), Max((t1.b + $2))] [Project => (Sort Option: Follow)] Aggregate [Max((t1.b + 0))] -> Group By [(t1.a + 0)] [HashAggregate => (Sort Option: None)] TableScan t1 -> [t1.a, t1.b], Filter: (t1.b > 1) [SeqScan => (Sort Option: None)]"
            );
        }
        {
            let mut statement = kite_sql.program_sql("explain select *, $1 from (select * from t1 where b > $2) as l left join (select * from t1 where a > $3) on l.a > $4", &[(1, LogicalType::Integer), (2, LogicalType::Integer), (3, LogicalType::Integer), (4, LogicalType::Integer)])?;

            let mut iter = statement
                .execute(
                    &mut tx,
                    &[
                        (1, DataValue::Int32(9).into()),
                        (2, DataValue::Int32(0).into()),
                        (3, DataValue::Int32(1).into()),
                        (4, DataValue::Int32(0).into()),
                    ],
                )
                .await?;
            let row = next_tuple_owned(&mut iter).await?.unwrap();
            let plan = row[0].utf8().unwrap();
            assert_eq!(
                plan,
                "Projection [#0.a, #0.b, t1.a, t1.b, 9] [Project => (Sort Option: Follow)] LeftOuter Join Where (#0.a > 0) [NestLoopJoin => (Sort Option: None)] Projection [(t1.a) as (#0.a), (t1.b) as (#0.b)] [Project => (Sort Option: Follow)] TableScan t1 -> [t1.a, t1.b], Filter: (t1.b > 0) [SeqScan => (Sort Option: None)] Projection [t1.a, t1.b] [Project => (Sort Option: Follow)] TableScan t1 -> [t1.a, t1.b] [IndexScan By pk_index => ($3, +inf) => (Sort Option: OrderBy: (t1.a Asc Nulls Last) ignore_prefix_len: 0)]"
            );
        }

        Ok(())
    }

    /// A parameter whose type does not cast into the column type exactly still selects the
    /// rows its predicate does: its index range holds every match and the Filter stays.
    #[test]
    async fn test_prepare_range_casts_parameter() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;
        kite_sql
            .ddl("create table t1 (a int primary key, b int)")
            .await?;
        let values = (-2..=1000).map(|a| format!("({a}, 0)")).collect::<Vec<_>>();
        kite_sql
            .run(format!("insert into t1 values {}", values.join(", ")))
            .await?
            .done()
            .await?;
        kite_sql.analyze("t1").await?;
        let mut tx = kite_sql.new_transaction(false)?;

        let double = |value: f64| (LogicalType::Double, DataValue::from(value));
        let int = |value: i32| (LogicalType::Integer, DataValue::Int32(value));
        let varchar = LogicalType::Varchar(None, crate::types::CharLengthUnits::Characters);
        let (range, range_filter, filter) = ((true, false), (true, true), (false, true));
        // (predicate, parameter, rows, (whether an index range, whether a Filter))
        let cases = [
            ("a = $1", int(1), vec![1], range),
            ("a > $1 - 1 and a < 4", int(2), vec![2, 3], range),
            ("a = $1", double(1.5), vec![], range_filter),
            ("a > $1 and a < 4", double(1.5), vec![2, 3], range_filter),
            ("a < $1 and a > -5", double(-1.5), vec![-2], range_filter),
            ("a = $1 + 0.5", int(1), vec![], range_filter),
            (
                "a = $1",
                (LogicalType::Bigint, DataValue::Int64(2)),
                vec![2],
                range_filter,
            ),
            // Out of the INT range or NaN, the greatest float: the range ends at MAX or MIN.
            ("a = $1", double(1e10), vec![], range_filter),
            (
                "a < $1 and a > 998",
                double(1e10),
                vec![999, 1000],
                range_filter,
            ),
            (
                "a > $1 and a < 1",
                double(-1e10),
                vec![-2, -1, 0],
                range_filter,
            ),
            ("a > $1", double(f64::NAN), vec![], range_filter),
            (
                "a < $1 and a > 998",
                double(f64::NAN),
                vec![999, 1000],
                range_filter,
            ),
            (
                "a < $1 + 0.5 and a > 998",
                double(1e10),
                vec![999, 1000],
                range_filter,
            ),
            (
                "a = $1",
                (LogicalType::Bigint, DataValue::Int64(1 << 40)),
                vec![],
                range_filter,
            ),
            // Text does not keep the order of integers.
            (
                "a = $1",
                (varchar, DataValue::from("1".to_string())),
                vec![1],
                filter,
            ),
        ];
        for (predicate, (ty, value), expected, (is_range, is_filter)) in cases {
            let sql = format!("select a from t1 where {predicate}");
            for sql in [format!("explain {sql}"), sql] {
                let mut statement = kite_sql.program_sql(&sql, &[(1, ty.clone())])?;
                let mut iter = statement
                    .execute(&mut tx, &[(1, value.clone().into())])
                    .await?;
                let mut rows = Vec::new();
                while let Some(row) = next_tuple_owned(&mut iter).await? {
                    match row.get(0) {
                        Some(DataValue::Int32(value)) => rows.push(*value),
                        Some(DataValue::Utf8 { value: plan, .. }) => assert_eq!(
                            (plan.contains("IndexScan"), plan.contains("Filter")),
                            (is_range, is_filter),
                            "{plan}"
                        ),
                        row => panic!("unexpected row {row:?}"),
                    }
                }
                iter.done().await?;
                if !sql.starts_with("explain") {
                    assert_eq!(rows, expected, "{predicate} with {value}");
                }
            }
        }

        Ok(())
    }

    #[test]
    async fn test_run_multi_statement() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        kite_sql
            .ddl("create table t_multi (a int primary key, b int)")
            .await?;

        let mut iter = kite_sql.run(
            "insert into t_multi values(0, 0); insert into t_multi values(1, 1); select * from t_multi order by a",
        ).await?;
        assert_eq!(
            next_values(&mut iter).await?.unwrap(),
            vec![DataValue::Int32(0), DataValue::Int32(0)]
        );
        assert_eq!(
            next_values(&mut iter).await?.unwrap(),
            vec![DataValue::Int32(1), DataValue::Int32(1)]
        );
        assert!(iter.next_tuple(|_, _| ()).await?.is_none());
        iter.done().await?;

        Ok(())
    }

    #[test]
    async fn test_run_multi_statement_disallow_ddl() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        let err = match kite_sql
            .run("create table t_multi_ddl (a int primary key); select 1")
            .await
        {
            Ok(_) => panic!("multi-statement execution with DDL should be rejected"),
            Err(err) => err,
        };
        match err {
            DatabaseError::UnsupportedStmt(msg) => {
                assert!(msg.contains("DDL and ANALYZE"));
            }
            other => panic!("unexpected error type: {other:?}"),
        }

        Ok(())
    }

    #[test]
    async fn test_bind_error_with_span() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        kite_sql
            .ddl("create table t_bind_span(id int primary key)")
            .await?;

        let err = match kite_sql
            .run("select id, missing_col from t_bind_span")
            .await
        {
            Ok(_) => panic!("expected bind error"),
            Err(err) => err,
        };
        println!("{err}");

        match err {
            DatabaseError::ColumnNotFound { span, .. }
            | DatabaseError::InvalidColumn { span, .. } => {
                let span = span.expect("bind error should include span");
                assert_eq!(span.line, 1);
                assert!(span.start >= 12);
                assert!(span.end > span.start);
                assert!(span
                    .highlight
                    .as_deref()
                    .is_some_and(|h| h.contains("missing_col")));
            }
            other => panic!("unexpected error type: {other:?}"),
        }

        Ok(())
    }

    #[test]
    async fn test_bind_function_error_with_span() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        kite_sql
            .ddl("create table t_bind_fn_span(id int primary key)")
            .await?;

        let err = match kite_sql
            .run("select missing_fn(id) from t_bind_fn_span")
            .await
        {
            Ok(_) => panic!("expected function bind error"),
            Err(err) => err,
        };
        println!("{err}");

        match err {
            DatabaseError::FunctionNotFound { span, .. } => {
                let span = span.expect("function bind error should include span");
                assert_eq!(span.line, 1);
                assert!(span.start >= 8);
                assert!(span.end > span.start);
                assert!(span
                    .highlight
                    .as_deref()
                    .is_some_and(|h| h.contains("missing_fn(id)")));
            }
            other => panic!("unexpected error type: {other:?}"),
        }

        Ok(())
    }

    /// A failed multi-action ALTER TABLE leaves both the catalog and storage as they were.
    #[cfg(feature = "rocksdb")]
    #[test]
    fn failed_multi_action_alter_table_changes_nothing() -> Result<(), DatabaseError> {
        fn column_count<I: ResultIter>(iter: I) -> Result<usize, DatabaseError> {
            let len = iter.schema(|schema| schema.len());
            iter.done()?;
            Ok(len)
        }

        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        {
            let mut db = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
            db.ddl("create table t (id int primary key, v int)")?;
            db.run("insert into t values (1, null)")?.done()?;
            assert!(matches!(
                db.ddl("alter table t rename to t2, add column w int default 0, alter column v set not null"),
                Err(DatabaseError::NotNull { .. })
            ));
            assert_eq!(column_count(db.run("select * from t")?)?, 2);
            assert!(db.run("select * from t2").is_err());
        }

        let mut db = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        db.load(CatalogKind::Table("t".into()))?;
        assert_eq!(column_count(db.run("select * from t")?)?, 2);
        assert!(matches!(
            db.load(CatalogKind::Table("t2".into())),
            Err(DatabaseError::TableNotFound)
        ));
        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_transaction_sql() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;

        kite_sql.ddl("create table t1 (a int primary key, b int)")?;

        let mut tx_1 = kite_sql.new_transaction(false)?;
        let mut tx_2 = kite_sql.new_transaction(false)?;

        tx_1.run("insert into t1 values(0, 0)")?.done()?;
        tx_1.run("insert into t1 values(1, 1)")?.done()?;

        assert!(tx_2.run("insert into t1 values(0, 0)")?.done().is_err());
        assert!(matches!(
            tx_2.run("insert into t1 values(3, 3)"),
            Err(DatabaseError::TransactionAborted)
        ));
        drop(tx_2);
        let mut tx_2 = kite_sql.new_transaction(false)?;
        tx_2.run("insert into t1 values(3, 3)")?.done()?;

        let mut iter_1 = tx_1.run("select * from t1")?;
        let mut iter_2 = tx_2.run("select * from t1")?;

        assert_eq!(
            next_values(&mut iter_1)?.unwrap(),
            vec![DataValue::Int32(0), DataValue::Int32(0)]
        );
        assert_eq!(
            next_values(&mut iter_1)?.unwrap(),
            vec![DataValue::Int32(1), DataValue::Int32(1)]
        );

        assert_eq!(
            next_values(&mut iter_2)?.unwrap(),
            vec![DataValue::Int32(3), DataValue::Int32(3)]
        );
        drop(iter_1);
        drop(iter_2);

        tx_1.commit()?;
        tx_2.commit()?;

        let mut tx_3 = kite_sql.new_transaction(false)?;
        let res = tx_3.run("create table t2 (a int primary key, b int)");
        assert!(res.is_err());

        Ok(())
    }

    #[test]
    async fn test_transaction_run_multi_statement() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .build_in_memory()
            .await?;

        kite_sql
            .ddl("create table t_multi_tx (a int primary key, b int)")
            .await?;

        let mut tx = kite_sql.new_transaction(false)?;
        let mut iter = tx.run(
            "insert into t_multi_tx values(0, 0); insert into t_multi_tx values(1, 1); select * from t_multi_tx order by a",
        ).await?;
        assert_eq!(
            next_values(&mut iter).await?.unwrap(),
            vec![DataValue::Int32(0), DataValue::Int32(0)]
        );
        assert_eq!(
            next_values(&mut iter).await?.unwrap(),
            vec![DataValue::Int32(1), DataValue::Int32(1)]
        );
        assert!(iter.next_tuple(|_, _| ()).await?.is_none());
        iter.done().await?;
        tx.commit().await?;

        let mut check_iter = kite_sql.run("select count(*) from t_multi_tx").await?;
        assert_eq!(
            next_values(&mut check_iter).await?.unwrap(),
            vec![DataValue::Int64(2)]
        );
        check_iter.done().await?;

        Ok(())
    }

    async fn ids<I: ResultIter>(mut iter: I) -> Result<Vec<i32>, DatabaseError> {
        let mut ids = Vec::new();
        while let Some(row) = next_values(&mut iter).await? {
            match row[0] {
                DataValue::Int32(id) => ids.push(id),
                ref value => panic!("unexpected id {value:?}"),
            }
        }
        iter.done().await?;
        Ok(ids)
    }

    #[cfg(feature = "async")]
    pub(crate) async fn rollback_db(
        _path: &std::path::Path,
    ) -> Result<crate::db::Database<crate::storage::TestStorage>, DatabaseError> {
        DataBaseBuilder::path(".").build_in_memory().await
    }

    #[cfg(all(not(feature = "async"), feature = "rocksdb"))]
    pub(crate) fn rollback_db(
        path: &std::path::Path,
    ) -> Result<crate::db::Database<crate::storage::rocksdb::RocksStorage>, DatabaseError> {
        DataBaseBuilder::path(path).build_rocksdb()
    }

    #[cfg(any(feature = "async", feature = "rocksdb"))]
    #[test]
    async fn test_failed_write_aborts_transaction() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = rollback_db(temp_dir.path()).await?;
        kite_sql
            .ddl("create table t_abort (id int primary key, v int)")
            .await?;
        kite_sql
            .run("insert into t_abort values (1, 10)")
            .await?
            .done()
            .await?;

        let mut tx = kite_sql.new_transaction(false)?;
        assert!(tx
            .run("select 10 / (1 - id) from t_abort")
            .await?
            .done()
            .await
            .is_err());
        assert!(tx.run("insert into t_missing values (1)").await.is_err());
        assert!(!tx.is_aborted());

        let result = tx
            .run("insert into t_abort values (2, 20), (3, 30), (1, 99)")
            .await?
            .done()
            .await;
        assert!(matches!(result, Err(DatabaseError::DuplicatePrimaryKey)));
        assert!(tx.is_aborted());
        assert!(matches!(
            tx.run("select id from t_abort").await,
            Err(DatabaseError::TransactionAborted)
        ));
        assert!(matches!(
            tx.commit().await,
            Err(DatabaseError::TransactionAborted)
        ));

        assert_eq!(
            ids(kite_sql.run("select id from t_abort order by id").await?).await?,
            [1]
        );

        Ok(())
    }

    #[cfg(any(feature = "async", feature = "rocksdb"))]
    #[test]
    async fn test_failed_program_write_aborts_transaction() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = rollback_db(temp_dir.path()).await?;
        kite_sql
            .ddl("create table t_abort_program (id int primary key, v int)")
            .await?;

        let mut tx = kite_sql.new_transaction(false)?;
        let mut insert = tx.program_sql(
            "insert into t_abort_program values ($1, 0)",
            &[(1, LogicalType::Integer)],
        )?;
        insert
            .execute(&mut tx, [(1, DataValue::Int32(1).into())])
            .await?
            .done()
            .await?;
        assert!(insert
            .execute(&mut tx, [(1, DataValue::Int32(1).into())])
            .await?
            .done()
            .await
            .is_err());
        assert!(tx.is_aborted());
        assert!(matches!(
            insert
                .execute(&mut tx, [(1, DataValue::Int32(2).into())])
                .await,
            Err(DatabaseError::TransactionAborted)
        ));
        drop(insert);
        assert!(matches!(
            tx.commit().await,
            Err(DatabaseError::TransactionAborted)
        ));

        assert_eq!(
            ids(kite_sql.run("select id from t_abort_program").await?).await?,
            Vec::<i32>::new()
        );

        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_autocommit_read_drops_iterator_before_transaction() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_optimistic()?;

        kite_sql.ddl("create table t_iter_drop (a int primary key, b int)")?;

        let mut tx = kite_sql.new_transaction(false)?;
        tx.run("insert into t_iter_drop values (0, 0), (1, 1)")?
            .done()?;

        let mut iter = kite_sql.run("select * from t_iter_drop")?;
        assert!(iter.next_tuple(|_, _| ())?.is_none());

        tx.commit()?;

        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_exhausted_database_iter_releases_mdl_guard() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_optimistic()?;

        kite_sql.ddl("create table t_iter_guard (a int primary key, b int)")?;
        kite_sql
            .run("insert into t_iter_guard values (0, 0), (1, 1)")?
            .done()?;

        let mut iter = kite_sql.run("select * from t_iter_guard order by a")?;
        assert_eq!(
            next_values(&mut iter)?.unwrap(),
            vec![DataValue::Int32(0), DataValue::Int32(0)]
        );
        assert_eq!(
            next_values(&mut iter)?.unwrap(),
            vec![DataValue::Int32(1), DataValue::Int32(1)]
        );
        assert!(iter.next_tuple(|_, _| ())?.is_none());
        iter.done()?;

        kite_sql.ddl("drop table t_iter_guard")?;

        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_rocksdb_defaults_to_repeatable_read() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;

        assert_eq!(
            kite_sql.transaction_isolation(),
            TransactionIsolationLevel::RepeatableRead
        );

        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_repeatable_read_keeps_transaction_snapshot() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .transaction_isolation(TransactionIsolationLevel::RepeatableRead)
            .build_rocksdb()?;

        kite_sql.ddl("create table t_rr (a int primary key, b int)")?;
        kite_sql.run("insert into t_rr values (1, 10)")?.done()?;

        let mut reader = kite_sql.new_transaction(false)?;
        let mut writer = kite_sql.new_transaction(false)?;

        assert_eq!(
            read_single_i32(reader.run("select b from t_rr where a = 1")?)?,
            10
        );

        writer.run("update t_rr set b = 20 where a = 1")?.done()?;
        writer.commit()?;

        assert_eq!(
            read_single_i32(reader.run("select b from t_rr where a = 1")?)?,
            10
        );
        reader.commit()?;

        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_optimistic_transaction_sql() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_optimistic()?;

        kite_sql.ddl("create table t1 (a int primary key, b int)")?;

        let mut tx_1 = kite_sql.new_transaction(false)?;
        let mut tx_2 = kite_sql.new_transaction(false)?;

        tx_1.run("insert into t1 values(0, 0)")?.done()?;
        tx_1.run("insert into t1 values(1, 1)")?.done()?;

        tx_2.run("insert into t1 values(0, 0)")?.done()?;
        tx_2.run("insert into t1 values(3, 3)")?.done()?;

        let mut iter_1 = tx_1.run("select * from t1")?;
        let mut iter_2 = tx_2.run("select * from t1")?;

        assert_eq!(
            next_values(&mut iter_1)?.unwrap(),
            vec![DataValue::Int32(0), DataValue::Int32(0)]
        );
        assert_eq!(
            next_values(&mut iter_1)?.unwrap(),
            vec![DataValue::Int32(1), DataValue::Int32(1)]
        );

        assert_eq!(
            next_values(&mut iter_2)?.unwrap(),
            vec![DataValue::Int32(0), DataValue::Int32(0)]
        );
        assert_eq!(
            next_values(&mut iter_2)?.unwrap(),
            vec![DataValue::Int32(3), DataValue::Int32(3)]
        );
        drop(iter_1);
        drop(iter_2);

        tx_1.commit()?;

        assert!(tx_2.commit().is_err());

        let mut tx_3 = kite_sql.new_transaction(false)?;
        let res = tx_3.run("create table t2 (a int primary key, b int)");
        assert!(res.is_err());

        Ok(())
    }

    #[test]
    async fn test_invalid_histogram_buckets() {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let result = DataBaseBuilder::path(temp_dir.path())
            .histogram_buckets(0)
            .build_in_memory()
            .await;

        assert!(matches!(
            result,
            Err(DatabaseError::InvalidValue(message)) if message == "histogram buckets must be >= 1"
        ));
    }

    #[test]
    async fn test_invalid_statistics_relative_error() {
        for relative_error in [0.0, 1.0, -0.5, f64::NAN] {
            let result = DataBaseBuilder::path(".")
                .statistics_relative_error(relative_error)
                .build_in_memory()
                .await;
            assert!(matches!(
                result,
                Err(DatabaseError::InvalidValue(message))
                    if message == format!("statistics relative error must be in (0, 1), got {relative_error}")
            ));
        }
    }

    #[test]
    async fn test_invalid_hll_precision() {
        for precision in [3, 27] {
            let result = DataBaseBuilder::path(".")
                .hll_precision(precision)
                .build_in_memory()
                .await;
            assert!(matches!(
                result,
                Err(DatabaseError::InvalidValue(message))
                    if message == format!("hll precision must be between 4 and 26, got {precision}")
            ));
        }
    }

    #[test]
    async fn cte_max_recursion_depth_stops_a_recursive_query() -> Result<(), DatabaseError> {
        // The recursive part runs three times: twice for a row and once to find no more.
        let sql = "with recursive c(n) as (select 1 union all select n + 1 from c where n < 3) \
                   select max(n) from c";
        let unlimited = DataBaseBuilder::path(".").build_in_memory().await?;
        assert_eq!(read_single_i32(unlimited.run(sql).await?).await?, 3);

        let db = DataBaseBuilder::path(".")
            .cte_max_recursion_depth(3)
            .build_in_memory()
            .await?;
        assert_eq!(read_single_i32(db.run(sql).await?).await?, 3);

        let db = DataBaseBuilder::path(".")
            .cte_max_recursion_depth(2)
            .build_in_memory()
            .await?;
        let result = match db.run(sql).await {
            Ok(iter) => read_single_i32(iter).await,
            Err(err) => Err(err),
        };
        assert!(matches!(result, Err(DatabaseError::RecursionTooDeep(2))));
        let mut program = db.program_sql(sql, &[])?;
        let mut tx = db.new_transaction(false)?;
        let result = match program.execute(&mut tx, &[]).await {
            Ok(mut iter) => next_tuple_owned(&mut iter).await,
            Err(err) => Err(err),
        };
        assert!(matches!(result, Err(DatabaseError::RecursionTooDeep(2))));
        Ok(())
    }

    #[test]
    async fn parser_recursion_limit_applies_to_sql_frontends() -> Result<(), DatabaseError> {
        let expression = format!("{}7{}", "(".repeat(8), ")".repeat(8));
        let sql = format!("select {expression}");
        let default = DataBaseBuilder::path(".").build_in_memory().await?;
        assert_eq!(read_single_i32(default.run(&sql).await?).await?, 7);
        assert_eq!(default.prepare_all(&sql)?.len(), 1);

        let mut db = DataBaseBuilder::path(".")
            .parser_recursion_limit(256)
            .build_in_memory()
            .await?;
        assert_eq!(db.prepare_all(&sql)?.len(), 1);
        assert_eq!(read_single_i32(db.run(&sql).await?).await?, 7);
        db.ddl(format!("create view deep_view as {sql}")).await?;
        assert_eq!(
            read_single_i32(db.run("select * from deep_view").await?).await?,
            7
        );
        struct FirstRow;
        impl<S: Storage> crate::db::ConsumeMut<S> for FirstRow {
            type Output = TupleImpl;

            async fn consume<'a>(
                self,
                iter: &mut crate::db::TransactionIter<
                    'a,
                    'a,
                    S::TransactionType<'a>,
                    PlanArena<'a>,
                >,
            ) -> Result<TupleImpl, DatabaseError> {
                Ok(iter.next_tuple(|_, row| row.clone()).await?.unwrap())
            }
        }
        assert_eq!(db.run_mut(&sql, FirstRow).await?, vec![DataValue::Int32(7)]);
        let mut tx = db.new_transaction(false)?;
        let mut program = db.program_sql(&sql, &[])?;
        let mut iter = program.execute(&mut tx, []).await?;
        assert_eq!(
            iter.next_tuple(|_, row| row.clone()).await?.unwrap(),
            vec![DataValue::Int32(7)]
        );
        iter.done().await?;
        let mut iter = tx.run(&sql).await?;
        assert_eq!(
            iter.next_tuple(|_, row| row.clone()).await?.unwrap(),
            vec![DataValue::Int32(7)]
        );
        iter.done().await?;
        let mut program = tx.program_sql(&sql, &[])?;
        let mut iter = program.execute(&mut tx, []).await?;
        assert_eq!(
            iter.next_tuple(|_, row| row.clone()).await?.unwrap(),
            vec![DataValue::Int32(7)]
        );
        iter.done().await?;
        tx.commit().await?;

        let low = DataBaseBuilder::path(".")
            .parser_recursion_limit(4)
            .build_in_memory()
            .await?;
        assert!(low.run("select 1").await.is_ok());
        assert!(low
            .prepare_all(&sql)
            .unwrap_err()
            .to_string()
            .contains("recursion limit exceeded"));
        assert!(low
            .run(&sql)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("recursion limit exceeded"));
        let zero = DataBaseBuilder::path(".")
            .parser_recursion_limit(0)
            .build_in_memory()
            .await?;
        assert!(matches!(
            zero.prepare_all("select 1"),
            Err(DatabaseError::InvalidValue(message)) if message == "parser recursion limit must be >= 1"
        ));
        Ok(())
    }

    #[cfg(feature = "unsafe_txdb_checkpoint")]
    #[test]
    fn test_checkpoint_restores_snapshot() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let live_path = temp_dir.path().join("live");
        let checkpoint_path = temp_dir.path().join("checkpoint");
        let mut kite_sql = DataBaseBuilder::path(&live_path).build_rocksdb()?;

        kite_sql.ddl("create table t_checkpoint (id int primary key, v int)")?;
        kite_sql
            .run("insert into t_checkpoint values (1, 10), (2, 20)")?
            .done()?;

        kite_sql.checkpoint(&checkpoint_path)?;

        kite_sql
            .run("insert into t_checkpoint values (3, 30)")?
            .done()?;

        let mut snapshot = DataBaseBuilder::path(&checkpoint_path).build_rocksdb()?;
        snapshot.load(CatalogKind::Table("t_checkpoint".to_string()))?;
        assert_eq!(
            query_i32(&snapshot, "select count(*) from t_checkpoint")?,
            2
        );
        assert_eq!(
            query_i32(&kite_sql, "select count(*) from t_checkpoint")?,
            3
        );

        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn optimistic_checkpoint_restores_rows_indexes_and_scalar_views() -> Result<(), DatabaseError> {
        let directory = TempDir::new()?;
        let live_path = directory.path().join("live");
        let snapshot_path = directory.path().join("snapshot");
        let mut database = DataBaseBuilder::path(&live_path).build_optimistic()?;
        database.ddl("create table checkpoint_rows(id int primary key, v int unique)")?;
        database
            .run("insert into checkpoint_rows values(1,10),(2,20)")?
            .done()?;
        database.ddl(
            "create view checkpoint_view as select (select max(v) from checkpoint_rows) as v",
        )?;
        database.checkpoint(&snapshot_path)?;
        database
            .run("update checkpoint_rows set v=30 where id=2")?
            .done()?;
        database
            .run("insert into checkpoint_rows values(3,40)")?
            .done()?;
        let mut snapshot = DataBaseBuilder::path(&snapshot_path).build_optimistic()?;
        snapshot.load(CatalogKind::Table("checkpoint_rows".into()))?;
        snapshot.load(CatalogKind::View("checkpoint_view".into()))?;
        let mut rows = snapshot.run("select id,v from checkpoint_rows order by id")?;
        assert_eq!(
            rows.next_tuple(|_, row| row.clone())?.unwrap(),
            vec![DataValue::Int32(1), DataValue::Int32(10)]
        );
        assert_eq!(
            rows.next_tuple(|_, row| row.clone())?.unwrap(),
            vec![DataValue::Int32(2), DataValue::Int32(20)]
        );
        assert!(rows.next_tuple(|_, _| ())?.is_none());
        rows.done()?;
        assert_eq!(
            read_single_i32(snapshot.run("select id from checkpoint_rows where v=20")?)?,
            2
        );
        assert_eq!(
            read_single_i32(snapshot.run("select v from checkpoint_view")?)?,
            20
        );
        assert_eq!(
            read_single_i32(database.run("select v from checkpoint_view")?)?,
            40
        );
        assert!(matches!(
            snapshot
                .run("insert into checkpoint_rows values(4,20)")?
                .done(),
            Err(DatabaseError::DuplicateUniqueValue)
        ));
        let occupied = directory.path().join("occupied");
        std::fs::write(&occupied, b"keep")?;
        assert!(
            matches!(database.checkpoint(&occupied), Err(DatabaseError::IO(ref err)) if err.kind() == ErrorKind::AlreadyExists)
        );
        assert_eq!(std::fs::read(&occupied)?, b"keep");
        drop(snapshot);
        let mut reopened = DataBaseBuilder::path(&snapshot_path).build_optimistic()?;
        reopened.load(CatalogKind::Table("checkpoint_rows".into()))?;
        let mut count = reopened.run("select count(*) from checkpoint_rows")?;
        assert_eq!(
            count.next_tuple(|_, row| row.clone())?.unwrap(),
            vec![DataValue::Int64(2)]
        );
        count.done()?;
        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_checkpoint_rejects_non_empty_target_dir() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let live_path = temp_dir.path().join("live");
        let checkpoint_path = temp_dir.path().join("checkpoint");
        let kite_sql = DataBaseBuilder::path(&live_path).build_rocksdb()?;

        std::fs::create_dir(&checkpoint_path)?;
        std::fs::write(checkpoint_path.join("stale.txt"), b"stale")?;

        let err = kite_sql
            .checkpoint(&checkpoint_path)
            .expect_err("checkpoint should reject non-empty directories");
        assert!(matches!(
            err,
            DatabaseError::IO(ref io_err) if io_err.kind() == ErrorKind::AlreadyExists
        ));

        Ok(())
    }

    #[cfg(feature = "rocksdb")]
    #[cfg(not(feature = "unsafe_txdb_checkpoint"))]
    #[test]
    fn test_checkpoint_requires_unsafe_feature() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let live_path = temp_dir.path().join("live");
        let checkpoint_path = temp_dir.path().join("checkpoint");
        let mut kite_sql = DataBaseBuilder::path(&live_path).build_rocksdb()?;

        kite_sql.ddl("create table t_checkpoint_disabled (id int primary key, v int)")?;

        let err = kite_sql
            .checkpoint(&checkpoint_path)
            .expect_err("checkpoint should require the unsafe feature");
        assert!(matches!(err, DatabaseError::UnsupportedStmt(_)));

        Ok(())
    }

    #[cfg(feature = "unsafe_txdb_checkpoint")]
    #[test]
    fn test_checkpoint_during_concurrent_writes() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let live_path = temp_dir.path().join("live");
        let checkpoint_path = temp_dir.path().join("checkpoint");
        let mut kite_sql = DataBaseBuilder::path(&live_path).build_rocksdb()?;

        kite_sql.ddl("create table t_checkpoint_concurrent (id int primary key, v int)")?;
        let kite_sql = Arc::new(std::sync::Mutex::new(kite_sql));

        let inserted = Arc::new(AtomicUsize::new(0));
        let writer_db = Arc::clone(&kite_sql);
        let writer_inserted = Arc::clone(&inserted);
        let writer = thread::spawn(move || -> Result<usize, DatabaseError> {
            for i in 0..64 {
                writer_db
                    .lock()
                    .unwrap()
                    .run(format!(
                        "insert into t_checkpoint_concurrent values ({i}, {i})"
                    ))?
                    .done()?;
                writer_inserted.store(i + 1, Ordering::SeqCst);

                if i >= 8 {
                    thread::sleep(Duration::from_millis(2));
                }
            }

            Ok(64)
        });

        while inserted.load(Ordering::SeqCst) < 8 {
            thread::yield_now();
        }

        kite_sql.lock().unwrap().checkpoint(&checkpoint_path)?;

        let total = writer.join().expect("writer thread should not panic")?;
        let mut snapshot = DataBaseBuilder::path(&checkpoint_path).build_rocksdb()?;
        snapshot.load(CatalogKind::Table("t_checkpoint_concurrent".to_string()))?;
        let snapshot_count = query_i32(&snapshot, "select count(*) from t_checkpoint_concurrent")?;
        let consistent_count = query_i32(
            &snapshot,
            "select count(*) from t_checkpoint_concurrent where id = v",
        )?;

        assert!(snapshot_count >= 8);
        assert!(snapshot_count <= total as i32);
        assert_eq!(snapshot_count, consistent_count);
        assert_eq!(
            query_i32(
                &kite_sql.lock().unwrap(),
                "select count(*) from t_checkpoint_concurrent",
            )?,
            total as i32
        );

        Ok(())
    }
}
// GRCOV_EXCL_STOP
