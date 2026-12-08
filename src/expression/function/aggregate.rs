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
use crate::execution::dql::aggregate::AggArgs;
use crate::expression::function::FunctionSummary;
use crate::types::value::DataValue;
use crate::types::LogicalType;
use std::borrow::Cow;
use std::fmt::{Debug, Formatter};
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::Arc;

/// A user-defined aggregate function, registered with `CatalogKind::AggFunction`.
///
/// # Examples
///
/// ```ignore
/// /// `product(n)`: the product of the non-NULL values.
/// #[derive(Debug)]
/// struct Product(FunctionSummary, LogicalType);
///
/// struct ProductState(Option<i64>);
///
/// impl AggFunctionImpl for Product {
///     fn summary(&self) -> &FunctionSummary {
///         &self.0
///     }
///
///     fn return_type(&self) -> &LogicalType {
///         &self.1
///     }
///
///     fn accumulator(&self, _constants: &[DataValue]) -> Box<dyn AggregateState> {
///         Box::new(ProductState(None))
///     }
/// }
///
/// impl AggregateState for ProductState {
///     fn update(&mut self, args: AggregateArgs<'_>) -> Result<(), DatabaseError> {
///         if let Some(value) = args.get(0)?.i64() {
///             self.0 = Some(self.0.unwrap_or(1) * value);
///         }
///         Ok(())
///     }
///
///     fn evaluate(&self) -> Result<DataValue, DatabaseError> {
///         Ok(self.0.map_or(DataValue::Null, DataValue::Int64))
///     }
///
///     fn reset(&mut self) {
///         self.0 = None;
///     }
/// }
///
/// let summary = FunctionSummary {
///     name: "product".into(),
///     arg_types: vec![LogicalType::Bigint],
///     variadic: false,
/// };
/// kite_sql.load(CatalogKind::AggFunction(Arc::new(Product(summary, LogicalType::Bigint))))?;
/// ```
pub trait AggFunctionImpl: Debug + Send + Sync {
    fn summary(&self) -> &FunctionSummary;

    /// The type of the result, which must not be `ANY`; a result of another type is cast to it.
    fn return_type(&self) -> &LogicalType;

    /// The state of one group. `constants` are the call's arguments after its row arguments,
    /// such as a separator.
    fn accumulator(&self, constants: &[DataValue]) -> Box<dyn AggregateState>;

    /// How many of a call's `args` arguments vary by row. `my_concat(x, ';')` with 1 reads `x`
    /// from each row, and passes `';'` to `accumulator`, so it must be a constant.
    fn row_args(&self, args: usize) -> usize {
        args
    }

    /// Whether a `SEPARATOR` clause gives the last argument, as in `group_concat()`.
    fn takes_separator(&self) -> bool {
        false
    }

    /// Whether the result depends on the order of the input, so an `ORDER BY` in the call is kept.
    fn order_sensitive(&self) -> bool {
        false
    }
}

/// The state a user-defined aggregate keeps for one group.
pub trait AggregateState: Send {
    /// Adds a row's arguments, cast to the declared parameter types. NULL arguments are passed
    /// too, so an aggregate that ignores NULLs, as `count(x)` does, must skip them itself. They
    /// are lent for this call only; clone a value to keep it, which copies it out of the storage
    /// it was read from.
    fn update(&mut self, args: AggregateArgs<'_>) -> Result<(), DatabaseError>;

    /// The result for the rows added so far, cast to the declared return type if it has another
    /// type. A window aggregate reads it after each peer group, so it must not consume the state.
    fn evaluate(&self) -> Result<DataValue, DatabaseError>;

    /// Clears the state for the next group.
    fn reset(&mut self);
}

/// The arguments of one row passed to [`AggregateState::update`]. Each is computed from the row
/// when it is read, so read it once and keep the [`AggregateArg`].
#[derive(Clone, Copy)]
pub struct AggregateArgs<'a> {
    args: &'a AggArgs<'a>,
    len: usize,
}

impl<'a> AggregateArgs<'a> {
    /// The first `len` arguments of `args`.
    pub(crate) fn new(args: &'a AggArgs<'a>, len: usize) -> Self {
        Self { args, len }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn get(&self, index: usize) -> Result<AggregateArg<'a>, DatabaseError> {
        if index >= self.len {
            return Err(DatabaseError::InvalidValue(format!(
                "aggregate argument {index} is out of range for {} arguments",
                self.len
            )));
        }
        self.args.get(index).map(AggregateArg)
    }
}

pub struct AggregateArg<'a>(Cow<'a, DataValue>);

impl Deref for AggregateArg<'_> {
    type Target = DataValue;

    fn deref(&self) -> &DataValue {
        &self.0
    }
}

impl Debug for AggregateArg<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Debug::fmt(&*self.0, f)
    }
}

#[derive(Clone)]
pub struct ArcAggFunctionImpl(pub Arc<dyn AggFunctionImpl>);

impl Deref for ArcAggFunctionImpl {
    type Target = dyn AggFunctionImpl;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

impl Debug for ArcAggFunctionImpl {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.summary().name)
    }
}

impl PartialEq for ArcAggFunctionImpl {
    fn eq(&self, other: &Self) -> bool {
        self.summary() == other.summary()
    }
}

impl Eq for ArcAggFunctionImpl {}

impl Hash for ArcAggFunctionImpl {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.summary().hash(state);
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, feature = "parser", not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::db::{CatalogKind, DataBaseBuilder, Database};
    use crate::storage::Storage;
    use crate::types::CharLengthUnits;

    /// `joined(x, sep)`: the non-NULL `x` of each row in input order, joined with the constant
    /// `sep`, which a `SEPARATOR` clause can give.
    #[derive(Debug)]
    struct Joined(FunctionSummary, LogicalType);

    struct JoinedState {
        separator: String,
        values: Vec<String>,
    }

    impl AggFunctionImpl for Joined {
        fn summary(&self) -> &FunctionSummary {
            &self.0
        }

        fn return_type(&self) -> &LogicalType {
            &self.1
        }

        fn accumulator(&self, constants: &[DataValue]) -> Box<dyn AggregateState> {
            Box::new(JoinedState {
                separator: constants[0].utf8().unwrap_or_default().to_string(),
                values: Vec::new(),
            })
        }

        fn row_args(&self, _args: usize) -> usize {
            1
        }

        fn takes_separator(&self) -> bool {
            true
        }

        fn order_sensitive(&self) -> bool {
            true
        }
    }

    impl AggregateState for JoinedState {
        fn update(&mut self, args: AggregateArgs<'_>) -> Result<(), DatabaseError> {
            assert_eq!(args.len(), 1, "only the row argument reaches `update`");
            self.values.extend(args.get(0)?.utf8().map(str::to_string));
            Ok(())
        }

        fn evaluate(&self) -> Result<DataValue, DatabaseError> {
            Ok(if self.values.is_empty() {
                DataValue::Null
            } else {
                DataValue::from(self.values.join(&self.separator))
            })
        }

        fn reset(&mut self) {
            self.values.clear();
        }
    }

    fn joined() -> Arc<Joined> {
        joined_as(
            "joined",
            LogicalType::Varchar(None, CharLengthUnits::Characters),
        )
    }

    fn joined_as(name: &str, return_type: LogicalType) -> Arc<Joined> {
        let varchar = LogicalType::Varchar(None, CharLengthUnits::Characters);
        Arc::new(Joined(
            FunctionSummary {
                name: name.into(),
                arg_types: vec![varchar.clone(), varchar],
                variadic: false,
            },
            return_type,
        ))
    }

    async fn query<S: Storage>(
        db: &Database<S>,
        sql: &str,
    ) -> Result<Vec<Vec<DataValue>>, DatabaseError> {
        let mut iter = db.run(sql).await?;
        let mut rows = Vec::new();
        while let Some(row) = iter.next_tuple(|_, row| row.take_values()).await? {
            rows.push(row);
        }
        iter.done().await?;
        Ok(rows)
    }

    fn text(value: &str) -> DataValue {
        DataValue::from(value.to_string())
    }

    #[test]
    async fn user_defined_aggregate() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let mut db = DataBaseBuilder::path(".").build_with_storage(storage.clone())?;
        db.load(CatalogKind::AggFunction(joined())).await?;
        db.ddl("create table t (id int primary key, g int, x varchar, n int)")
            .await?;
        db.run(
            "insert into t values \
             (1, 1, 'a', 3), (2, 1, 'b', 2), (3, 2, 'c', 5), (4, 2, null, null), (5, 2, 'd', 4)",
        )
        .await?
        .done()
        .await?;

        // One order for every call: the input is sorted below the aggregate.
        assert_eq!(
            query(
                &db,
                "select g, joined(x order by n desc separator '-') from t group by g order by g",
            )
            .await?,
            vec![
                vec![DataValue::Int32(1), text("a-b")],
                vec![DataValue::Int32(2), text("c-d")],
            ]
        );
        // Different orders: each accumulator sorts its rows. The separator comes by position or
        // from `SEPARATOR`.
        assert_eq!(
            query(
                &db,
                "select joined(x, '|' order by id), joined(x order by n separator '+') from t",
            )
            .await?,
            vec![vec![text("a|b|c|d"), text("b+a+d+c")]]
        );
        // A window reads the state after each row without resetting it.
        let rows = query(
            &db,
            "select joined(x, ',') over (partition by g order by id) from t order by id",
        )
        .await?;
        assert_eq!(
            rows.into_iter().flatten().collect::<Vec<_>>(),
            ["a", "a,b", "c", "c", "c,d"].map(text)
        );
        for sql in [
            "select joined(distinct x, ',') from t",
            // The separator is read once, so it must not vary by row.
            "select joined(x, x) from t",
            "select count(x separator ',') from t",
        ] {
            assert!(query(&db, sql).await.is_err(), "{sql}");
        }

        // A parameter binds the separator of each execution.
        let varchar = LogicalType::Varchar(None, CharLengthUnits::Characters);
        for sql in [
            "select joined(x, $1 order by id) from t",
            "select group_concat(x, $1 order by id) from t",
        ] {
            let mut program = db.program_sql(sql, &[(1, varchar.clone())])?;
            for (separator, expected) in [(";", "a;b;c;d"), ("-", "a-b-c-d")] {
                let mut tx = db.new_transaction(true)?;
                let mut iter = program
                    .execute(&mut tx, &[(1, text(separator).into())])
                    .await?;
                let row = iter.next_tuple(|_, row| row.take_values()).await?;
                iter.done().await?;
                assert_eq!(row, Some(vec![text(expected)]), "{sql} with {separator:?}");
            }
        }

        // The binder would not call these, or could not read their result.
        for (name, return_type) in [
            ("sum", varchar.clone()),
            ("upper", varchar.clone()),
            ("Joined", varchar.clone()),
            ("joined_any", LogicalType::Any),
        ] {
            let function = CatalogKind::AggFunction(joined_as(name, return_type));
            assert!(db.load(function).await.is_err(), "{name}");
        }
        // The result is cast to the return type, so text that is not a number is an error.
        db.load(CatalogKind::AggFunction(joined_as(
            "joined_int",
            LogicalType::Bigint,
        )))
        .await?;
        assert!(query(&db, "select joined_int(x, ',') + 1 from t")
            .await
            .is_err());

        // A view keeps the aggregate by its signature, so it loads once the aggregate is
        // registered again.
        db.ddl(
            "create view v as \
             select g, joined(x order by id desc separator '/') as s from t group by g",
        )
        .await?;
        let mut db = DataBaseBuilder::path(".").build_with_storage(storage)?;
        db.load(CatalogKind::Table("t".into())).await?;
        assert!(db.load(CatalogKind::View("v".into())).await.is_err());
        db.load(CatalogKind::AggFunction(joined())).await?;
        db.load(CatalogKind::View("v".into())).await?;
        assert_eq!(
            query(&db, "select g, s from v order by g").await?,
            vec![
                vec![DataValue::Int32(1), text("b/a")],
                vec![DataValue::Int32(2), text("d/c")],
            ]
        );
        Ok(())
    }

    /// `kept(x)`: hands a clone of each `x` to a sink that outlives the query.
    #[cfg(all(feature = "lmdb", not(feature = "async")))]
    #[derive(Debug)]
    struct Kept(
        FunctionSummary,
        LogicalType,
        Arc<std::sync::Mutex<Vec<DataValue>>>,
    );

    #[cfg(all(feature = "lmdb", not(feature = "async")))]
    struct KeptState(Arc<std::sync::Mutex<Vec<DataValue>>>);

    #[cfg(all(feature = "lmdb", not(feature = "async")))]
    impl AggFunctionImpl for Kept {
        fn summary(&self) -> &FunctionSummary {
            &self.0
        }

        fn return_type(&self) -> &LogicalType {
            &self.1
        }

        fn accumulator(&self, _constants: &[DataValue]) -> Box<dyn AggregateState> {
            Box::new(KeptState(self.2.clone()))
        }
    }

    #[cfg(all(feature = "lmdb", not(feature = "async")))]
    impl AggregateState for KeptState {
        fn update(&mut self, args: AggregateArgs<'_>) -> Result<(), DatabaseError> {
            let value = args.get(0)?;
            assert!(
                args.get(1).is_err(),
                "only the row argument reaches `update`"
            );
            self.0.lock().unwrap().push(DataValue::clone(&value));
            Ok(())
        }

        fn evaluate(&self) -> Result<DataValue, DatabaseError> {
            Ok(DataValue::Int32(self.0.lock().unwrap().len() as i32))
        }

        fn reset(&mut self) {}
    }

    /// LMDB lends the strings a scan reads straight from its memory map, so `update` sees them
    /// without a copy. A clone the state keeps is a copy, still readable once the transaction
    /// has ended; a debug build asserts that no mapped value is read after that.
    #[cfg(all(feature = "lmdb", not(feature = "async")))]
    #[test]
    async fn kept_arguments_outlive_the_transaction() -> Result<(), DatabaseError> {
        let dir = tempfile::TempDir::new().expect("unable to create a temporary directory");
        let mut db = DataBaseBuilder::path(dir.path()).build_lmdb()?;
        let sink = Arc::new(std::sync::Mutex::new(Vec::new()));
        let varchar = LogicalType::Varchar(None, CharLengthUnits::Characters);
        db.load(CatalogKind::AggFunction(Arc::new(Kept(
            FunctionSummary {
                name: "kept".into(),
                arg_types: vec![varchar],
                variadic: false,
            },
            LogicalType::Integer,
            sink.clone(),
        ))))
        .await?;
        db.ddl("create table t (id int primary key, x varchar)")
            .await?;
        db.run("insert into t values (1, 'mapped-a'), (2, 'mapped-b')")
            .await?
            .done()
            .await?;

        assert_eq!(
            query(&db, "select kept(x) from t").await?,
            vec![vec![DataValue::Int32(2)]]
        );
        let kept = sink.lock().unwrap();
        assert_eq!(*kept, vec![text("mapped-a"), text("mapped-b")]);
        Ok(())
    }
}
// GRCOV_EXCL_STOP
