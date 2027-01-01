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

use crate::errors::DatabaseError;
use crate::storage::{
    CheckpointableStorage, InnerIter, Storage, StorageTransaction, TransactionIsolationLevel,
};
use crate::types::serialize::BytesPool;
use rocksdb::{
    checkpoint::Checkpoint,
    statistics::{StatsLevel, Ticker},
    DBPinnableSlice, DBRawIteratorWithThreadMode, OptimisticTransactionDB,
    OptimisticTransactionOptions, Options, ReadOptions, SliceTransform, SnapshotWithThreadMode,
    TransactionDB, TransactionOptions, WriteOptions,
};
use std::collections::Bound;
use std::fmt::{self, Display, Formatter};
use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;

// Table data keys are `{table_hash(8)}{type_tag(1)}...`, so use hash+type as prefix.
const ROCKSDB_FIXED_PREFIX_LEN: usize = 9;
const ROCKSDB_BLOOM_BITS_PER_KEY: f64 = 10.0;
const ROCKSDB_MEMTABLE_PREFIX_BLOOM_RATIO: f64 = 0.10;

/// A lightweight snapshot of key RocksDB runtime indicators for tuning and diagnostics.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RocksDbMetrics {
    pub block_cache_hit: Option<u64>,
    pub block_cache_miss: Option<u64>,
    pub block_cache_data_hit: Option<u64>,
    pub block_cache_data_miss: Option<u64>,
    pub block_cache_index_hit: Option<u64>,
    pub block_cache_index_miss: Option<u64>,
    pub block_cache_filter_hit: Option<u64>,
    pub block_cache_filter_miss: Option<u64>,
    pub stall_micros: Option<u64>,
    pub compaction_pending_bytes: Option<u64>,
    pub write_amp: Option<f64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageConfig {
    pub enable_statistics: bool,
    pub sync: bool,
}

fn write_options(sync: bool) -> WriteOptions {
    let mut options = WriteOptions::default();
    options.set_sync(sync);
    options
}

impl RocksDbMetrics {
    #[inline]
    pub fn block_cache_hit_rate(&self) -> Option<f64> {
        let hit = self.block_cache_hit?;
        let miss = self.block_cache_miss?;
        let total = hit + miss;
        if total == 0 {
            return None;
        }

        Some(hit as f64 / total as f64)
    }

    #[inline]
    pub fn delta_since(&self, base: &Self) -> Self {
        Self {
            block_cache_hit: subtract_optional_u64(self.block_cache_hit, base.block_cache_hit),
            block_cache_miss: subtract_optional_u64(self.block_cache_miss, base.block_cache_miss),
            block_cache_data_hit: subtract_optional_u64(
                self.block_cache_data_hit,
                base.block_cache_data_hit,
            ),
            block_cache_data_miss: subtract_optional_u64(
                self.block_cache_data_miss,
                base.block_cache_data_miss,
            ),
            block_cache_index_hit: subtract_optional_u64(
                self.block_cache_index_hit,
                base.block_cache_index_hit,
            ),
            block_cache_index_miss: subtract_optional_u64(
                self.block_cache_index_miss,
                base.block_cache_index_miss,
            ),
            block_cache_filter_hit: subtract_optional_u64(
                self.block_cache_filter_hit,
                base.block_cache_filter_hit,
            ),
            block_cache_filter_miss: subtract_optional_u64(
                self.block_cache_filter_miss,
                base.block_cache_filter_miss,
            ),
            stall_micros: subtract_optional_u64(self.stall_micros, base.stall_micros),
            compaction_pending_bytes: self.compaction_pending_bytes,
            write_amp: self.write_amp,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        [
            self.block_cache_hit,
            self.block_cache_miss,
            self.block_cache_data_hit,
            self.block_cache_data_miss,
            self.block_cache_index_hit,
            self.block_cache_index_miss,
            self.block_cache_filter_hit,
            self.block_cache_filter_miss,
            self.stall_micros,
            self.compaction_pending_bytes,
        ]
        .into_iter()
        .flatten()
        .all(|value| value == 0)
    }
}

impl Display for RocksDbMetrics {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        writeln!(f, "<RocksDB Metrics>")?;
        writeln!(
            f,
            "block_cache_hit={} block_cache_miss={} block_cache_hit_rate={}",
            format_optional_u64(self.block_cache_hit),
            format_optional_u64(self.block_cache_miss),
            format_optional_pct(self.block_cache_hit_rate()),
        )?;
        writeln!(
            f,
            "block_cache_data_hit={} block_cache_data_miss={} block_cache_index_hit={} block_cache_index_miss={} block_cache_filter_hit={} block_cache_filter_miss={}",
            format_optional_u64(self.block_cache_data_hit),
            format_optional_u64(self.block_cache_data_miss),
            format_optional_u64(self.block_cache_index_hit),
            format_optional_u64(self.block_cache_index_miss),
            format_optional_u64(self.block_cache_filter_hit),
            format_optional_u64(self.block_cache_filter_miss),
        )?;
        write!(
            f,
            "stall_micros={} pending_compaction_bytes={} write_amp={}",
            format_optional_u64(self.stall_micros),
            format_optional_u64(self.compaction_pending_bytes),
            format_optional_f64(self.write_amp),
        )
    }
}

#[derive(Clone)]
pub struct OptimisticRocksStorage {
    pub inner: Arc<OptimisticTransactionDB>,
    options: Arc<Options>,
    config: StorageConfig,
}

impl OptimisticRocksStorage {
    pub fn new(path: impl Into<PathBuf> + Send) -> Result<Self, DatabaseError> {
        Self::with_config(path, StorageConfig::default())
    }

    pub fn with_config(
        path: impl Into<PathBuf> + Send,
        config: StorageConfig,
    ) -> Result<Self, DatabaseError> {
        let options = Arc::new(default_opts(config)?);
        let storage = OptimisticTransactionDB::open(options.as_ref(), path.into())?;

        Ok(OptimisticRocksStorage {
            inner: Arc::new(storage),
            options,
            config,
        })
    }
}

#[derive(Clone)]
pub struct RocksStorage {
    pub inner: Arc<TransactionDB<rocksdb::MultiThreaded>>,
    options: Arc<Options>,
    config: StorageConfig,
}

impl RocksStorage {
    pub fn new(path: impl Into<PathBuf> + Send) -> Result<Self, DatabaseError> {
        Self::with_config(path, StorageConfig::default())
    }

    pub fn with_config(
        path: impl Into<PathBuf> + Send,
        config: StorageConfig,
    ) -> Result<Self, DatabaseError> {
        let options = Arc::new(default_opts(config)?);
        let txn_opts = rocksdb::TransactionDBOptions::default();
        let storage = TransactionDB::<rocksdb::MultiThreaded>::open(
            options.as_ref(),
            &txn_opts,
            path.into(),
        )?;

        Ok(RocksStorage {
            inner: Arc::new(storage),
            options,
            config,
        })
    }
}

fn collect_metrics(
    options: &Options,
    int_property: impl Fn(&str) -> Result<Option<u64>, rocksdb::Error>,
) -> RocksDbMetrics {
    let block_cache_hit = Some(options.get_ticker_count(Ticker::BlockCacheHit));
    let block_cache_miss = Some(options.get_ticker_count(Ticker::BlockCacheMiss));
    let block_cache_data_hit = Some(options.get_ticker_count(Ticker::BlockCacheDataHit));
    let block_cache_data_miss = Some(options.get_ticker_count(Ticker::BlockCacheDataMiss));
    let block_cache_index_hit = Some(options.get_ticker_count(Ticker::BlockCacheIndexHit));
    let block_cache_index_miss = Some(options.get_ticker_count(Ticker::BlockCacheIndexMiss));
    let block_cache_filter_hit = Some(options.get_ticker_count(Ticker::BlockCacheFilterHit));
    let block_cache_filter_miss = Some(options.get_ticker_count(Ticker::BlockCacheFilterMiss));
    let stall_micros = Some(options.get_ticker_count(Ticker::StallMicros));
    let compaction_pending_bytes = int_property("rocksdb.estimate-pending-compaction-bytes")
        .ok()
        .flatten();
    let write_amp = read_write_amp(options.get_statistics().as_deref());

    RocksDbMetrics {
        block_cache_hit,
        block_cache_miss,
        block_cache_data_hit,
        block_cache_data_miss,
        block_cache_index_hit,
        block_cache_index_miss,
        block_cache_filter_hit,
        block_cache_filter_miss,
        stall_micros,
        compaction_pending_bytes,
        write_amp,
    }
}

fn read_write_amp(stats: Option<&str>) -> Option<f64> {
    if let Some(stats) = stats {
        for line in stats.lines() {
            if line.to_ascii_lowercase().contains("write amplification") {
                if let Some(number) = parse_last_f64(line) {
                    return Some(number);
                }
            }
        }
    }

    None
}

fn parse_last_f64(input: &str) -> Option<f64> {
    input
        .split(|c: char| !(c.is_ascii_digit() || c == '.' || c == '-'))
        .filter(|token| !token.is_empty() && *token != "." && *token != "-" && *token != "-.")
        .rev()
        .find_map(|token| token.parse::<f64>().ok())
}

fn format_optional_u64(value: Option<u64>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "n/a".to_string())
}

fn format_optional_f64(value: Option<f64>) -> String {
    value
        .map(|v| format!("{v:.3}"))
        .unwrap_or_else(|| "n/a".to_string())
}

fn format_optional_pct(value: Option<f64>) -> String {
    value
        .map(|v| format!("{:.2}%", v * 100.0))
        .unwrap_or_else(|| "n/a".to_string())
}

fn subtract_optional_u64(lhs: Option<u64>, rhs: Option<u64>) -> Option<u64> {
    match (lhs, rhs) {
        (Some(lhs), Some(rhs)) => Some(lhs.saturating_sub(rhs)),
        (Some(lhs), None) => Some(lhs),
        _ => None,
    }
}

fn default_opts(config: StorageConfig) -> Result<Options, DatabaseError> {
    let mut bb = rocksdb::BlockBasedOptions::default();
    bb.set_block_cache(&rocksdb::Cache::new_lru_cache(40 * 1_024 * 1_024));
    bb.set_bloom_filter(ROCKSDB_BLOOM_BITS_PER_KEY, true);
    bb.set_whole_key_filtering(false);

    // Let repeated seeks skip long runs of deleted keys without waiting for compaction.
    let mut opts =
        Options::default().get_options_from_string("min_tombstones_for_range_conversion=256")?;
    opts.set_block_based_table_factory(&bb);
    opts.create_if_missing(true);
    if config.enable_statistics {
        opts.enable_statistics();
        opts.set_statistics_level(StatsLevel::ExceptDetailedTimers);
    }
    opts.set_memtable_prefix_bloom_ratio(ROCKSDB_MEMTABLE_PREFIX_BLOOM_RATIO);
    opts.set_prefix_extractor(SliceTransform::create_fixed_prefix(
        ROCKSDB_FIXED_PREFIX_LEN,
    ));
    Ok(opts)
}

fn prepare_checkpoint_dir(path: &Path) -> Result<(), DatabaseError> {
    match fs::metadata(path) {
        Ok(metadata) => {
            if !metadata.is_dir() {
                return Err(io::Error::new(
                    ErrorKind::AlreadyExists,
                    format!(
                        "checkpoint target path '{}' already exists and is not a directory",
                        path.display()
                    ),
                )
                .into());
            }

            if fs::read_dir(path)?.next().is_some() {
                return Err(io::Error::new(
                    ErrorKind::AlreadyExists,
                    format!(
                        "checkpoint target directory '{}' must be empty",
                        path.display()
                    ),
                )
                .into());
            }

            fs::remove_dir(path)?;
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

fn cleanup_failed_checkpoint_dir(path: &Path) -> Result<(), DatabaseError> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

#[cfg(not(feature = "unsafe_txdb_checkpoint"))]
fn unsupported_transactiondb_checkpoint_error() -> DatabaseError {
    DatabaseError::UnsupportedStmt(
        "rocksdb TransactionDB checkpoint is disabled; enable the `unsafe_txdb_checkpoint` feature to opt in to the current implementation".to_string()
    )
}

impl Storage for OptimisticRocksStorage {
    type Metrics = RocksDbMetrics;

    type TransactionType<'a>
        = OptimisticRocksTransaction<'a>
    where
        Self: 'a;

    fn transaction_with_isolation(
        &self,
        isolation: TransactionIsolationLevel,
        _read_only: bool,
    ) -> Result<Self::TransactionType<'_>, DatabaseError> {
        self.validate_transaction_isolation(isolation)?;
        // The transaction keeps a snapshot, so a write to a key committed by someone
        // else after the transaction began fails instead of overwriting it. Reads use
        // a snapshot taken after this one, which can only cause a spurious conflict,
        // never a lost update.
        let mut txn_opts = OptimisticTransactionOptions::default();
        txn_opts.set_snapshot(true);
        let tx = self
            .inner
            .transaction_opt(&write_options(self.config.sync), &txn_opts);
        Ok(OptimisticRocksTransaction {
            db: self.inner.as_ref(),
            tx,
            snapshot: self.inner.snapshot(),
            statements: 0,
        })
    }

    fn default_transaction_isolation(&self) -> TransactionIsolationLevel {
        TransactionIsolationLevel::RepeatableRead
    }

    fn metrics(&self) -> Option<Self::Metrics> {
        if !self.config.enable_statistics {
            return None;
        }

        Some(collect_metrics(self.options.as_ref(), |name| {
            self.inner.property_int_value(name)
        }))
    }
}

impl Storage for RocksStorage {
    type Metrics = RocksDbMetrics;

    type TransactionType<'a>
        = RocksTransaction<'a>
    where
        Self: 'a;

    fn transaction_with_isolation(
        &self,
        isolation: TransactionIsolationLevel,
        _read_only: bool,
    ) -> Result<Self::TransactionType<'_>, DatabaseError> {
        self.validate_transaction_isolation(isolation)?;
        // The transaction keeps a snapshot, so a write to a key committed by someone
        // else after the transaction began fails instead of overwriting it. Reads use
        // a snapshot taken after this one, which can only cause a spurious conflict,
        // never a lost update.
        let mut txn_opts = TransactionOptions::default();
        txn_opts.set_snapshot(true);
        let tx = self
            .inner
            .transaction_opt(&write_options(self.config.sync), &txn_opts);
        Ok(RocksTransaction {
            db: self.inner.as_ref(),
            tx,
            snapshot: self.inner.snapshot(),
            statements: 0,
        })
    }

    fn default_transaction_isolation(&self) -> TransactionIsolationLevel {
        TransactionIsolationLevel::RepeatableRead
    }

    fn metrics(&self) -> Option<Self::Metrics> {
        if !self.config.enable_statistics {
            return None;
        }

        Some(collect_metrics(self.options.as_ref(), |name| {
            self.inner.property_int_value(name)
        }))
    }
}

impl CheckpointableStorage for OptimisticRocksStorage {
    fn create_checkpoint<P: AsRef<Path>>(&self, path: P) -> Result<(), DatabaseError> {
        let path = path.as_ref();
        prepare_checkpoint_dir(path)?;

        let checkpoint = Checkpoint::new(self.inner.as_ref())?;
        if let Err(err) = checkpoint.create_checkpoint(path) {
            cleanup_failed_checkpoint_dir(path)?;
            return Err(err.into());
        }

        Ok(())
    }
}

impl CheckpointableStorage for RocksStorage {
    fn create_checkpoint<P: AsRef<Path>>(&self, path: P) -> Result<(), DatabaseError> {
        let path = path.as_ref();
        prepare_checkpoint_dir(path)?;

        #[cfg(feature = "unsafe_txdb_checkpoint")]
        {
            let checkpoint =
                rocksdb::checkpoint::TransactionDBCheckpoint::new(self.inner.as_ref())?;
            if let Err(err) = checkpoint.create_checkpoint(path) {
                cleanup_failed_checkpoint_dir(path)?;
                return Err(err.into());
            }

            Ok(())
        }

        #[cfg(not(feature = "unsafe_txdb_checkpoint"))]
        {
            Err(unsupported_transactiondb_checkpoint_error())
        }
    }
}

pub struct OptimisticRocksTransaction<'db> {
    db: &'db OptimisticTransactionDB,
    tx: rocksdb::Transaction<'db, OptimisticTransactionDB>,
    snapshot: SnapshotWithThreadMode<'db, OptimisticTransactionDB>,
    statements: u64,
}

pub struct RocksTransaction<'db> {
    db: &'db TransactionDB<rocksdb::MultiThreaded>,
    tx: rocksdb::Transaction<'db, TransactionDB<rocksdb::MultiThreaded>>,
    snapshot: SnapshotWithThreadMode<'db, TransactionDB<rocksdb::MultiThreaded>>,
    statements: u64,
}

extern "C" {
    fn rocksdb_snapshot_get_sequence_number(snapshot: *const std::ffi::c_void) -> u64;
}

fn statement_stamp<D: rocksdb::DBAccess>(
    db: &D,
    statements: &mut u64,
) -> Result<u64, DatabaseError> {
    const STATEMENT_BITS: u32 = 12;
    *statements += 1;
    // SAFETY: the snapshot is created on `db`, only read, and released before returning.
    let sequence = unsafe {
        let snapshot = db.create_snapshot();
        let sequence = rocksdb_snapshot_get_sequence_number(snapshot.cast());
        db.release_snapshot(snapshot);
        sequence
    };
    if *statements >= 1 << STATEMENT_BITS || sequence >= 1 << (u64::BITS - STATEMENT_BITS) {
        return Err(DatabaseError::InvalidValue(
            "statement stamps exhausted".into(),
        ));
    }
    Ok((sequence << STATEMENT_BITS) | *statements)
}

fn build_read_options<D: rocksdb::DBAccess>(
    snapshot: &SnapshotWithThreadMode<'_, D>,
) -> ReadOptions {
    let mut read_opts = ReadOptions::default();
    read_opts.set_snapshot(snapshot);
    read_opts
}

#[macro_export]
macro_rules! impl_transaction {
    ($tx:ident, $iter:ident) => {
        impl<'storage> StorageTransaction for $tx<'storage> {
            type BorrowedBytes<'a>
                = DBPinnableSlice<'a>
            where
                Self: 'a;

            type IterType<'iter>
                = $iter<'storage, 'iter>
            where
                Self: 'iter;

            type RevIterType<'iter>
                = $iter<'storage, 'iter>
            where
                Self: 'iter;

            type PointCursor<'a>
                = ()
            where
                Self: 'a;

            fn point_cursor(&self) -> Result<Self::PointCursor<'_>, DatabaseError> {
                Ok(())
            }

            fn next_statement_stamp(&mut self) -> Result<u64, DatabaseError> {
                statement_stamp(self.db, &mut self.statements)
            }

            #[inline]
            fn get_borrowed<'a>(
                &'a self,
                key: &[u8],
            ) -> Result<Option<Self::BorrowedBytes<'a>>, DatabaseError> {
                let read_opts = build_read_options(&self.snapshot);
                Ok(self.tx.get_pinned_opt(key, &read_opts)?)
            }

            #[inline]
            fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), DatabaseError> {
                self.tx.put(key, value)?;

                Ok(())
            }

            #[inline]
            fn remove(&mut self, key: &[u8]) -> Result<(), DatabaseError> {
                self.tx.delete(key)?;

                Ok(())
            }

            fn supports_savepoints(&self) -> bool {
                true
            }

            fn savepoint(&mut self) -> Result<(), DatabaseError> {
                self.tx.set_savepoint();
                Ok(())
            }

            fn rollback_to_savepoint(&mut self) -> Result<(), DatabaseError> {
                self.tx.rollback_to_savepoint()?;
                Ok(())
            }

            fn release_savepoint(&mut self) -> Result<(), DatabaseError> {
                // rocksdb's C API exposes set/rollback but not pop for transactions; leaving the
                // marker is correct, and commit discards the stack.
                Ok(())
            }

            // Tips: rocksdb has weak support for `Include` and `Exclude`, so precision will be lost
            #[inline]
            fn range<'a, 'key>(
                &'a self,
                min: Bound<&'key [u8]>,
                max: Bound<&'key [u8]>,
                _: &mut BytesPool,
            ) -> Result<Self::IterType<'a>, DatabaseError> {
                let mut read_opts = build_read_options(&self.snapshot);
                set_prefix_same_as_start(&mut read_opts, min, max);
                set_iterate_upper_bound(&mut read_opts, max);

                let mut iter = self.tx.raw_iterator_opt(read_opts);
                match &min {
                    Bound::Included(bytes) => iter.seek(*bytes),
                    Bound::Excluded(bytes) => {
                        iter.seek(*bytes);
                        if iter.key() == Some(*bytes) {
                            iter.next();
                        }
                    }
                    Bound::Unbounded => iter.seek_to_first(),
                }

                Ok($iter {
                    iter,
                    step: Step::Current(Direction::Forward),
                })
            }

            #[inline]
            fn range_rev<'a, 'key>(
                &'a self,
                min: Bound<&'key [u8]>,
                max: Bound<&'key [u8]>,
                _: &mut BytesPool,
            ) -> Result<Self::RevIterType<'a>, DatabaseError> {
                let mut read_opts = build_read_options(&self.snapshot);
                set_prefix_same_as_start(&mut read_opts, min, max);
                set_iterate_lower_bound(&mut read_opts, min);

                let mut iter = self.tx.raw_iterator_opt(read_opts);
                match &max {
                    Bound::Included(bytes) => iter.seek_for_prev(*bytes),
                    Bound::Excluded(bytes) => {
                        iter.seek_for_prev(*bytes);
                        if iter.key() == Some(*bytes) {
                            iter.prev();
                        }
                    }
                    Bound::Unbounded => iter.seek_to_last(),
                }

                Ok($iter {
                    iter,
                    step: Step::Current(Direction::Reverse),
                })
            }

            fn commit(self) -> Result<(), DatabaseError> {
                self.tx.commit()?;
                Ok(())
            }
        }
    };
}

impl_transaction!(RocksTransaction, RocksIter);
impl_transaction!(OptimisticRocksTransaction, OptimisticRocksIter);

pub struct OptimisticRocksIter<'txn, 'iter> {
    iter: DBRawIteratorWithThreadMode<'iter, rocksdb::Transaction<'txn, OptimisticTransactionDB>>,
    step: Step,
}

impl InnerIter for OptimisticRocksIter<'_, '_> {
    #[inline]
    fn try_next(&mut self) -> Result<Option<crate::storage::KeyValueRef<'_>>, DatabaseError> {
        next(&mut self.iter, &mut self.step)
    }
}

pub struct RocksIter<'txn, 'iter> {
    iter: DBRawIteratorWithThreadMode<
        'iter,
        rocksdb::Transaction<'txn, TransactionDB<rocksdb::MultiThreaded>>,
    >,
    step: Step,
}

impl InnerIter for RocksIter<'_, '_> {
    #[inline]
    fn try_next(&mut self) -> Result<Option<crate::storage::KeyValueRef<'_>>, DatabaseError> {
        next(&mut self.iter, &mut self.step)
    }
}

#[inline]
fn set_prefix_same_as_start(read_opts: &mut ReadOptions, min: Bound<&[u8]>, max: Bound<&[u8]>) {
    let same_prefix = if let (
        Bound::Included(min_bytes) | Bound::Excluded(min_bytes),
        Bound::Included(max_bytes) | Bound::Excluded(max_bytes),
    ) = (min, max)
    {
        let len = min_bytes
            .iter()
            .zip(max_bytes.iter())
            .take_while(|(x, y)| x == y)
            .count();
        len >= ROCKSDB_FIXED_PREFIX_LEN
    } else {
        false
    };
    if same_prefix {
        read_opts.set_prefix_same_as_start(true);
    } else {
        // A range across prefixes must not seek by the prefix bloom filters, which skip keys
        // of other prefixes still in the memtable.
        read_opts.set_total_order_seek(true);
    }
}

#[inline]
fn set_iterate_lower_bound(read_opts: &mut ReadOptions, lower: Bound<&[u8]>) {
    match lower {
        Bound::Included(bytes) => read_opts.set_iterate_lower_bound(bytes),
        Bound::Excluded(bytes) => {
            let mut inclusive_lower = Vec::with_capacity(bytes.len() + 1);
            inclusive_lower.extend_from_slice(bytes);
            inclusive_lower.push(0);
            read_opts.set_iterate_lower_bound(inclusive_lower);
        }
        Bound::Unbounded => {}
    }
}

#[inline]
fn set_iterate_upper_bound(read_opts: &mut ReadOptions, upper: Bound<&[u8]>) {
    match upper {
        Bound::Included(bytes) => {
            let mut exclusive_upper = Vec::with_capacity(bytes.len() + 1);
            exclusive_upper.extend_from_slice(bytes);
            exclusive_upper.push(0);
            read_opts.set_iterate_upper_bound(exclusive_upper);
        }
        Bound::Excluded(bytes) => read_opts.set_iterate_upper_bound(bytes),
        Bound::Unbounded => {}
    }
}

#[derive(Clone, Copy)]
enum Step {
    Current(Direction),
    Advance(Direction),
    Done,
}

#[derive(Clone, Copy)]
enum Direction {
    Forward,
    Reverse,
}

#[inline]
fn next<'a, D: rocksdb::DBAccess>(
    iter: &'a mut DBRawIteratorWithThreadMode<'_, D>,
    step: &mut Step,
) -> Result<Option<crate::storage::KeyValueRef<'a>>, DatabaseError> {
    let direction = match *step {
        Step::Current(direction) => direction,
        Step::Advance(Direction::Forward) => {
            iter.next();
            Direction::Forward
        }
        Step::Advance(Direction::Reverse) => {
            iter.prev();
            Direction::Reverse
        }
        Step::Done => return Ok(None),
    };
    match iter.item() {
        Some(item) => {
            *step = Step::Advance(direction);
            Ok(Some(item))
        }
        None => {
            *step = Step::Done;
            iter.status()?;
            Ok(None)
        }
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
mod test {
    use crate::catalog::{ColumnCatalog, ColumnDesc, TableName};
    use crate::db::{CatalogKind, DataBaseBuilder};
    use crate::errors::DatabaseError;
    use crate::expression::range_detacher::Range;
    use crate::planner::{PlanArena, TableArenaCell};
    use crate::storage::rocksdb::{OptimisticRocksStorage, RocksStorage};
    use crate::storage::table_codec::TableCodec;
    use crate::storage::{
        IndexImplEnum, IndexImplParams, IndexIter, IndexIterState, IndexScanView, InnerIter, Iter,
        IterBounds, PrimaryKeyIndexImpl, Storage, StorageTransaction, TupleMapping,
    };
    use crate::types::index::IndexType;
    use crate::types::serialize::BytesPool;
    use crate::types::tuple::Tuple;
    use crate::types::value::DataValue;
    use crate::types::LogicalType;
    use std::collections::Bound;
    use tempfile::TempDir;

    #[test]
    fn test_parse_write_amp_from_stats_line() {
        assert_eq!(
            super::parse_last_f64("Cumulative writes: 89 writes, Write Amplification: 1.72"),
            Some(1.72)
        );
        assert_eq!(super::parse_last_f64("no numeric token"), None);
    }

    #[test]
    fn test_collect_rocksdb_metrics_snapshot() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path())
            .storage_statistics(true)
            .build_rocksdb()?;
        kite_sql.ddl("create table t_metrics (a int primary key, b int)")?;
        kite_sql.load(CatalogKind::Table("t_metrics".to_string()))?;
        kite_sql
            .run("insert into t_metrics values (1, 10), (2, 20), (3, 30)")?
            .done()?;
        kite_sql
            .run("select * from t_metrics where a = 2")?
            .done()?;

        let metrics = kite_sql.storage_metrics().unwrap();
        let _ = metrics.block_cache_hit_rate();

        Ok(())
    }

    #[test]
    fn explicit_transaction_does_not_rescan_own_writes() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        crate::storage::check_explicit_transaction_does_not_rescan_own_writes(
            crate::db::DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?,
        )?;
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        crate::storage::check_explicit_transaction_does_not_rescan_own_writes(
            crate::db::DataBaseBuilder::path(temp_dir.path()).build_optimistic()?,
        )
    }

    // Two transactions read the same key, then both write it back. Under the default
    // repeatable-read isolation the second commit must not silently overwrite the first.
    fn check_no_lost_update<S: Storage>(storage: &S) -> Result<(), DatabaseError> {
        let mut setup = storage.transaction()?;
        setup.set(b"k", b"0")?;
        setup.commit()?;

        let mut first = storage.transaction()?;
        let mut second = storage.transaction()?;
        assert_eq!(
            first.get_borrowed(b"k")?.as_ref().map(|v| v.as_ref()),
            Some(&b"0"[..])
        );
        assert_eq!(
            second.get_borrowed(b"k")?.as_ref().map(|v| v.as_ref()),
            Some(&b"0"[..])
        );

        first.set(b"k", b"1")?;
        first.commit()?;
        let second_result = second.set(b"k", b"1").and_then(|()| second.commit());
        assert!(second_result.is_err(), "lost update was committed");
        Ok(())
    }

    #[test]
    fn test_rocksdb_rejects_lost_update() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        check_no_lost_update(&RocksStorage::new(temp_dir.path())?)?;
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        check_no_lost_update(&OptimisticRocksStorage::new(temp_dir.path())?)
    }

    fn check_range_across_prefixes(
        storage: &impl Storage,
        flush: impl Fn(),
    ) -> Result<(), DatabaseError> {
        let key = |tag: u8, i: u8| [0, 0, 0, 0, 0, 0, 0, 0, tag, i];
        for tag in *b"08" {
            let mut transaction = storage.transaction()?;
            for i in 0..10 {
                transaction.set(&key(tag, i), b"v")?;
            }
            transaction.commit()?;
            flush();
        }
        let mut transaction = storage.transaction()?;
        let mut pool = BytesPool::default();
        let (start, end) = (key(b'0', 5), key(b'8', 4));
        {
            let mut iter =
                transaction.range(Bound::Included(&start), Bound::Included(&end), &mut pool)?;
            let mut forward = 0;
            while iter.try_next()?.is_some() {
                forward += 1;
            }
            let mut iter =
                transaction.range_rev(Bound::Included(&start), Bound::Included(&end), &mut pool)?;
            let mut reverse = 0;
            while iter.try_next()?.is_some() {
                reverse += 1;
            }
            assert_eq!((forward, reverse), (10, 10));
        }
        transaction.remove_range(
            Bound::Included(&key(b'0', 0)),
            Bound::Included(&key(b'8', 9)),
            &mut pool,
        )?;
        let mut iter = transaction.range(Bound::Unbounded, Bound::Unbounded, &mut pool)?;
        assert!(iter.try_next()?.is_none());
        Ok(())
    }

    #[test]
    fn test_rocksdb_range_across_prefixes() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let storage = RocksStorage::new(temp_dir.path())?;
        check_range_across_prefixes(&storage, || storage.inner.flush().unwrap())?;
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let storage = OptimisticRocksStorage::new(temp_dir.path())?;
        check_range_across_prefixes(&storage, || storage.inner.flush().unwrap())
    }

    #[test]
    fn test_rocksdb_remove_range() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let storage = RocksStorage::new(temp_dir.path())?;
        let mut transaction = storage.transaction()?;
        crate::storage::check_remove_range(&mut transaction)
    }

    #[test]
    fn test_rocksdb_range_rev_matches_range() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let storage = RocksStorage::new(temp_dir.path().join("pessimistic"))?;
        let mut transaction = storage.transaction()?;
        crate::storage::check_range_rev_matches_range(&mut transaction)?;

        let storage = crate::storage::rocksdb::OptimisticRocksStorage::new(
            temp_dir.path().join("optimistic"),
        )?;
        let mut transaction = storage.transaction()?;
        crate::storage::check_range_rev_matches_range(&mut transaction)
    }

    #[test]
    fn test_rocksdb_range_uses_iterate_upper_bound() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let storage = RocksStorage::new(temp_dir.path())?;
        let mut transaction = storage.transaction()?;

        transaction.set(b"a", b"1")?;
        transaction.set(b"b", b"2")?;
        transaction.set(b"b\0", b"3")?;
        transaction.set(b"c", b"4")?;

        let mut pool = BytesPool::default();
        let mut inclusive_iter =
            transaction.range(Bound::Included(b"a"), Bound::Included(b"b"), &mut pool)?;
        let mut inclusive_keys = Vec::new();
        while let Some((key, _)) = inclusive_iter.try_next()? {
            inclusive_keys.push(key.to_vec());
        }
        assert_eq!(inclusive_keys, vec![b"a".to_vec(), b"b".to_vec()]);

        let mut exclusive_iter =
            transaction.range(Bound::Included(b"a"), Bound::Excluded(b"b"), &mut pool)?;
        let mut exclusive_keys = Vec::new();
        while let Some((key, _)) = exclusive_iter.try_next()? {
            exclusive_keys.push(key.to_vec());
        }
        assert_eq!(exclusive_keys, vec![b"a".to_vec()]);

        Ok(())
    }

    #[test]
    fn test_in_rocksdb_storage_works_with_data() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let storage = RocksStorage::new(temp_dir.path())?;
        let mut transaction = storage.transaction()?;
        let mut names = crate::storage::NameMapping::default();
        let mut table_cache = crate::storage::TableCache::default();
        let mut table_codec = TableCodec::default();
        let table_arena = TableArenaCell::default();
        let mut plan_arena = PlanArena::new(&table_arena);
        let source_columns = vec![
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
        ];
        if let Some(table) = transaction.create_table(
            &mut table_codec,
            &mut plan_arena,
            "test".to_string(),
            source_columns,
            &[],
            &[],
            false,
        )? {
            let table = table.transplant_to_table_arena(&plan_arena)?;
            names.insert_table(&mut table_cache, table);
        }
        let plan_arena = PlanArena::new(&table_arena);
        let table_name: TableName = "test".to_string();

        let table_catalog = transaction.table(&names, &table_cache, "test")?;
        assert!(table_catalog.is_some());
        assert!(table_catalog.unwrap().get_column_id_by_name("c1").is_some());

        transaction.append_tuple(
            &mut table_codec,
            0,
            &Tuple::new(
                Some(DataValue::Int32(1)),
                vec![DataValue::Int32(1), DataValue::Boolean(true)],
            )
            .into(),
            &[
                LogicalType::Integer.serializable(),
                LogicalType::Boolean.serializable(),
            ],
            false,
        )?;
        transaction.append_tuple(
            &mut table_codec,
            0,
            &Tuple::new(
                Some(DataValue::Int32(2)),
                vec![DataValue::Int32(2), DataValue::Boolean(true)],
            )
            .into(),
            &[
                LogicalType::Integer.serializable(),
                LogicalType::Boolean.serializable(),
            ],
            false,
        )?;

        let read_column = names
            .table(&table_cache, &table_name)
            .unwrap()
            .columns()
            .next()
            .copied()
            .unwrap();
        let read_columns = vec![read_column];

        let deserializers = crate::storage::project_deserializers_for_test(
            &names,
            &table_cache,
            "test",
            &read_columns,
            &plan_arena,
            true,
        );
        let mut iter = transaction.read(
            &mut table_codec,
            &deserializers,
            names.table(&table_cache, "test").unwrap().id(),
            (Some(1), Some(1)),
        )?;

        let option_1 =
            crate::storage::next_tuple_for_test(|codec, tuple| iter.next_tuple_into(codec, tuple))?;
        assert_eq!(option_1.unwrap().pk, Some(DataValue::Int32(2)));

        let option_2 =
            crate::storage::next_tuple_for_test(|codec, tuple| iter.next_tuple_into(codec, tuple))?;
        assert_eq!(option_2, None);

        Ok(())
    }

    #[test]
    fn test_index_iter_pk() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;

        kite_sql.ddl("create table t1 (a int primary key)")?;
        kite_sql.load(CatalogKind::Table("t1".to_string()))?;
        kite_sql
            .run("insert into t1 (a) values (0), (1), (2), (3), (4)")?
            .done()?;
        let transaction = kite_sql.storage.transaction()?;

        let table_name: TableName = "t1".to_string();
        let table = transaction
            .table(
                kite_sql.state.names(),
                kite_sql.state.table_cache(),
                &table_name,
            )?
            .unwrap()
            .clone();
        let plan_arena = PlanArena::new(kite_sql.state.table_arena());
        let index_meta = table
            .indexes()
            .copied()
            .find(|index| {
                matches!(
                    plan_arena.index(*index).ty,
                    IndexType::PrimaryKey { is_multiple: false }
                )
            })
            .ok_or(DatabaseError::InvalidIndex)?;
        let tuple_ids = vec![
            DataValue::Int32(0),
            DataValue::Int32(2),
            DataValue::Int32(3),
            DataValue::Int32(4),
        ];
        let ranges = [
            Range::Eq(DataValue::Int32(0).into()),
            Range::Scope {
                min: Bound::Included(DataValue::Int32(2).into()),
                max: Bound::Included(DataValue::Int32(4).into()),
            },
        ];
        let deserializers = crate::storage::TupleDeserializers::new(&table, &plan_arena, false);
        let mut iter: IndexIter<'_, _> = IndexIter {
            bounds: IterBounds::new(0, None),
            params: IndexImplParams {
                index_meta,
                meta_arena: plan_arena.table_arena_cell().borrow(),
                table_id: table.id(),
                deserializers: &deserializers,
                tx: &transaction,
                cursor: None,
                with_pk: true,
                reverse: false,
            },
            range_pos: 0,
            state: IndexIterState::Init,
            inner: IndexImplEnum::PrimaryKey(PrimaryKeyIndexImpl),
        };
        let range = Range::SortedRanges(ranges.to_vec());
        let mut result = Vec::new();

        while let Some(tuple) = crate::storage::next_tuple_for_test(|codec, tuple| {
            iter.next_tuple_into(
                IndexScanView {
                    range: &range,
                    cover_mapping: None,
                },
                &mut Default::default(),
                codec,
                tuple,
            )
        })? {
            result.push(tuple.pk.unwrap());
        }

        assert_eq!(result, tuple_ids);

        Ok(())
    }

    #[test]
    fn test_read_by_index() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.ddl("create table t1 (a int primary key, b int unique)")?;
        kite_sql.load(CatalogKind::Table("t1".to_string()))?;
        kite_sql
            .run("insert into t1 (a, b) values (0, 0), (1, 1), (2, 2), (3, 4)")?
            .done()?;
        let transaction = kite_sql.storage.transaction().unwrap();

        let table = transaction
            .table(kite_sql.state.names(), kite_sql.state.table_cache(), "t1")?
            .unwrap()
            .clone();
        let plan_arena = PlanArena::new(kite_sql.state.table_arena());
        {
            let deserializers = crate::storage::project_deserializers_for_test(
                kite_sql.state.names(),
                kite_sql.state.table_cache(),
                "t1",
                &table.columns().cloned().collect::<Vec<_>>(),
                &plan_arena,
                true,
            );
            let range = Range::Scope {
                min: Bound::Excluded(DataValue::Int32(0).into()),
                max: Bound::Unbounded,
            };
            let mut iter = transaction
                .read_by_index(
                    &plan_arena,
                    kite_sql
                        .state
                        .names()
                        .table(kite_sql.state.table_cache(), "t1")
                        .unwrap()
                        .id(),
                    (Some(0), Some(1)),
                    table.indexes[0],
                    false,
                    true,
                    &deserializers,
                    false,
                )
                .unwrap();

            while let Some(tuple) = crate::storage::next_tuple_for_test(|codec, tuple| {
                iter.next_tuple_into(
                    IndexScanView {
                        range: &range,
                        cover_mapping: None,
                    },
                    &mut Default::default(),
                    codec,
                    tuple,
                )
            })? {
                assert_eq!(tuple.pk, Some(DataValue::Int32(1)));
                assert_eq!(tuple.values, vec![DataValue::Int32(1), DataValue::Int32(1)])
            }
        }
        // projection
        {
            let mut columns: Vec<_> = table.columns().cloned().collect();
            let _ = columns.pop();

            let deserializers = crate::storage::project_deserializers_for_test(
                kite_sql.state.names(),
                kite_sql.state.table_cache(),
                "t1",
                &columns,
                &plan_arena,
                true,
            );
            let range = Range::Scope {
                min: Bound::Excluded(DataValue::Int32(3).into()),
                max: Bound::Unbounded,
            };
            let mut iter = transaction
                .read_by_index(
                    &plan_arena,
                    kite_sql
                        .state
                        .names()
                        .table(kite_sql.state.table_cache(), "t1")
                        .unwrap()
                        .id(),
                    (Some(0), Some(1)),
                    table.indexes[0],
                    false,
                    true,
                    &deserializers,
                    false,
                )
                .unwrap();

            while let Some(tuple) = crate::storage::next_tuple_for_test(|codec, tuple| {
                iter.next_tuple_into(
                    IndexScanView {
                        range: &range,
                        cover_mapping: None,
                    },
                    &mut Default::default(),
                    codec,
                    tuple,
                )
            })? {
                assert_eq!(tuple.pk, Some(DataValue::Int32(3)));
                assert_eq!(tuple.values, vec![DataValue::Int32(3)])
            }
        }

        Ok(())
    }

    #[test]
    fn test_secondary_index_exclusive_range_skips_equal_prefix() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.ddl("create table t1 (id int primary key, c1 int)")?;
        kite_sql.load(CatalogKind::Table("t1".to_string()))?;
        kite_sql
            .run("insert into t1 values (0, 0), (1, 1), (2, 2), (9, 9), (10, 10)")?
            .done()?;
        kite_sql.ddl("create index idx_c1 on t1(c1)")?;
        kite_sql.load(CatalogKind::Table("t1".to_string()))?;

        let transaction = kite_sql.storage.transaction()?;
        let table = transaction
            .table(kite_sql.state.names(), kite_sql.state.table_cache(), "t1")?
            .unwrap()
            .clone();
        let plan_arena = PlanArena::new(kite_sql.state.table_arena());
        let (_, c1_column) = table
            .get_column_by_name("c1")
            .ok_or_else(|| DatabaseError::column_not_found("c1"))?;
        let idx_c1 = *table
            .indexes
            .iter()
            .find(|index| plan_arena.index(**index).name == "idx_c1")
            .ok_or(DatabaseError::InvalidIndex)?;

        let c1_ranges = [Range::Scope {
            min: Bound::Excluded(DataValue::Int32(0).into()),
            max: Bound::Excluded(DataValue::Int32(10).into()),
        }];
        let deserializers = crate::storage::project_deserializers_for_test(
            kite_sql.state.names(),
            kite_sql.state.table_cache(),
            "t1",
            &[c1_column],
            &plan_arena,
            false,
        );
        let range = Range::SortedRanges(c1_ranges.to_vec());
        let mapping = TupleMapping::cover(plan_arena.index(idx_c1), &deserializers, None);
        let mut iter = transaction.read_by_index(
            &plan_arena,
            kite_sql
                .state
                .names()
                .table(kite_sql.state.table_cache(), "t1")
                .unwrap()
                .id(),
            (None, None),
            idx_c1,
            false,
            false,
            &deserializers,
            true,
        )?;

        let mut values = Vec::new();
        while let Some(tuple) = crate::storage::next_tuple_for_test(|codec, tuple| {
            iter.next_tuple_into(
                IndexScanView {
                    range: &range,
                    cover_mapping: mapping.as_ref(),
                },
                &mut Default::default(),
                codec,
                tuple,
            )
        })? {
            values.push(tuple.values[0].clone());
        }
        assert_eq!(
            values,
            vec![
                DataValue::Int32(1),
                DataValue::Int32(2),
                DataValue::Int32(9),
            ]
        );

        Ok(())
    }

    #[test]
    fn test_read_by_index_cover() -> Result<(), DatabaseError> {
        let temp_dir = TempDir::new().expect("unable to create temporary working directory");
        let mut kite_sql = DataBaseBuilder::path(temp_dir.path()).build_rocksdb()?;
        kite_sql.ddl("create table t1 (a int primary key, b int unique)")?;
        kite_sql.load(CatalogKind::Table("t1".to_string()))?;
        kite_sql
            .run("insert into t1 (a, b) values (0, 0), (1, 1), (2, 2), (3, 4)")?
            .done()?;
        kite_sql.ddl("create index idx_b_a on t1(b, a)")?;
        kite_sql.load(CatalogKind::Table("t1".to_string()))?;

        let mut transaction = kite_sql.storage.transaction().unwrap();
        let table = transaction
            .table(kite_sql.state.names(), kite_sql.state.table_cache(), "t1")?
            .unwrap()
            .clone();
        let plan_arena = PlanArena::new(kite_sql.state.table_arena());
        let columns_vec: Vec<_> = table.columns().cloned().collect();
        let a_cover_column = *columns_vec
            .iter()
            .find(|column| plan_arena.column(**column).name() == "a")
            .unwrap();
        let b_cover_column = *columns_vec
            .iter()
            .find(|column| plan_arena.column(**column).name() == "b")
            .unwrap();
        let unique_index = *table
            .indexes
            .iter()
            .find(|index| matches!(plan_arena.index(**index).ty, IndexType::Unique))
            .unwrap();
        let b_column = table
            .columns()
            .cloned()
            .find(|column| plan_arena.column(*column).name() == "b")
            .unwrap();
        let columns = vec![b_column];

        // ensure cover mapping can reorder index values to match scan order
        let composite_index = *table
            .indexes
            .iter()
            .find(|index| plan_arena.index(**index).name == "idx_b_a")
            .unwrap();
        let reordered_columns = vec![a_cover_column, b_cover_column];
        let a_id = plan_arena.column(a_cover_column).id().unwrap();
        let b_id = plan_arena.column(b_cover_column).id().unwrap();
        let cover_mapping = vec![
            plan_arena
                .index(composite_index)
                .column_ids()
                .position(|id| id == a_id)
                .unwrap(),
            plan_arena
                .index(composite_index)
                .column_ids()
                .position(|id| id == b_id)
                .unwrap(),
        ];

        let deserializers = crate::storage::project_deserializers_for_test(
            kite_sql.state.names(),
            kite_sql.state.table_cache(),
            "t1",
            &reordered_columns,
            &plan_arena,
            false,
        );
        let range = Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Unbounded,
        };
        let mapping = TupleMapping::cover(
            plan_arena.index(composite_index),
            &deserializers,
            Some(&cover_mapping),
        );
        let mut iter = transaction.read_by_index(
            &plan_arena,
            kite_sql
                .state
                .names()
                .table(kite_sql.state.table_cache(), "t1")
                .unwrap()
                .id(),
            (None, None),
            composite_index,
            false,
            false,
            &deserializers,
            true,
        )?;
        let first_tuple = crate::storage::next_tuple_for_test(|codec, tuple| {
            iter.next_tuple_into(
                IndexScanView {
                    range: &range,
                    cover_mapping: mapping.as_ref(),
                },
                &mut Default::default(),
                codec,
                tuple,
            )
        })?
        .unwrap();
        assert_eq!(
            first_tuple.values,
            vec![DataValue::Int32(0), DataValue::Int32(0)]
        );
        drop(iter);

        // An identity prefix projection still skips the remaining key fields;
        // omitted mapping must not widen the output back to the full index.
        let deserializers = crate::storage::project_deserializers_for_test(
            kite_sql.state.names(),
            kite_sql.state.table_cache(),
            "t1",
            &[b_cover_column],
            &plan_arena,
            false,
        );
        let range = Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Unbounded,
        };
        let mapping = TupleMapping::cover(plan_arena.index(composite_index), &deserializers, None);
        let mut iter = transaction.read_by_index(
            &plan_arena,
            kite_sql
                .state
                .names()
                .table(kite_sql.state.table_cache(), "t1")
                .unwrap()
                .id(),
            (None, None),
            composite_index,
            false,
            false,
            &deserializers,
            true,
        )?;
        for value in [0, 1, 2, 4] {
            let tuple = crate::storage::next_tuple_for_test(|codec, tuple| {
                iter.next_tuple_into(
                    IndexScanView {
                        range: &range,
                        cover_mapping: mapping.as_ref(),
                    },
                    &mut Default::default(),
                    codec,
                    tuple,
                )
            })?
            .unwrap();
            assert_eq!(tuple.values, vec![DataValue::Int32(value)]);
        }
        assert!(crate::storage::next_tuple_for_test(|codec, tuple| {
            iter.next_tuple_into(
                IndexScanView {
                    range: &range,
                    cover_mapping: mapping.as_ref(),
                },
                &mut Default::default(),
                codec,
                tuple,
            )
        })?
        .is_none());
        drop(iter);

        let target_pk = DataValue::Int32(3);
        let covered_value = DataValue::Int32(4);
        let covered_ranges = [Range::Eq(covered_value.clone().into())];
        let mut table_codec = TableCodec::default();
        transaction.remove_tuple(&mut table_codec, 0, &target_pk)?;

        let deserializers = crate::storage::project_deserializers_for_test(
            kite_sql.state.names(),
            kite_sql.state.table_cache(),
            "t1",
            &columns,
            &plan_arena,
            false,
        );
        let range = Range::SortedRanges(covered_ranges.to_vec());
        let mapping = TupleMapping::cover(plan_arena.index(unique_index), &deserializers, None);
        let mut iter = transaction.read_by_index(
            &plan_arena,
            kite_sql
                .state
                .names()
                .table(kite_sql.state.table_cache(), "t1")
                .unwrap()
                .id(),
            (Some(0), Some(1)),
            unique_index,
            false,
            false,
            &deserializers,
            true,
        )?;

        let mut tuples = Vec::new();
        while let Some(tuple) = crate::storage::next_tuple_for_test(|codec, tuple| {
            iter.next_tuple_into(
                IndexScanView {
                    range: &range,
                    cover_mapping: mapping.as_ref(),
                },
                &mut Default::default(),
                codec,
                tuple,
            )
        })? {
            tuples.push(tuple);
        }

        assert_eq!(tuples.len(), 1);
        assert_eq!(tuples[0].pk, None);
        assert_eq!(tuples[0].values, vec![covered_value]);

        // primary key index should ignore covered-deserializer hint and still return rows
        let pk_index = *table
            .indexes
            .iter()
            .find(|index| plan_arena.index(**index).name == "pk_index")
            .unwrap();
        let pk_columns = vec![a_cover_column];
        let deserializers = crate::storage::project_deserializers_for_test(
            kite_sql.state.names(),
            kite_sql.state.table_cache(),
            "t1",
            &pk_columns,
            &plan_arena,
            false,
        );
        let range = Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Unbounded,
        };
        let mapping = TupleMapping::cover(plan_arena.index(pk_index), &deserializers, Some(&[0]));
        let mut iter = transaction.read_by_index(
            &plan_arena,
            kite_sql
                .state
                .names()
                .table(kite_sql.state.table_cache(), "t1")
                .unwrap()
                .id(),
            (None, None),
            pk_index,
            false,
            false,
            &deserializers,
            true,
        )?;
        let mut row_count = 0;
        while let Some(tuple) = crate::storage::next_tuple_for_test(|codec, tuple| {
            iter.next_tuple_into(
                IndexScanView {
                    range: &range,
                    cover_mapping: mapping.as_ref(),
                },
                &mut Default::default(),
                codec,
                tuple,
            )
        })? {
            assert_eq!(tuple.values.len(), 1);
            row_count += 1;
        }
        assert_eq!(row_count, 3);

        Ok(())
    }
}
// GRCOV_EXCL_STOP
