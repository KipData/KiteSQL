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
use crate::expression::function::FunctionSummary;
use crate::types::value::DataValue;
use crate::types::LogicalType;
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
///     fn update(&mut self, args: &[DataValue]) -> Result<(), DatabaseError> {
///         if let Some(value) = args[0].i64() {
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
    /// Adds a row's arguments, cast to the declared parameter types. The values are owned, so the
    /// state may keep them.
    fn update(&mut self, args: &[DataValue]) -> Result<(), DatabaseError>;

    /// The result for the rows added so far. A window aggregate reads it after each peer group,
    /// so it must not consume the state.
    fn evaluate(&self) -> Result<DataValue, DatabaseError>;

    /// Clears the state for the next group.
    fn reset(&mut self);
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
        fn update(&mut self, args: &[DataValue]) -> Result<(), DatabaseError> {
            assert_eq!(args.len(), 1, "only the row argument reaches `update`");
            self.values.extend(args[0].utf8().map(str::to_string));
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
        let varchar = LogicalType::Varchar(None, CharLengthUnits::Characters);
        Arc::new(Joined(
            FunctionSummary {
                name: "joined".into(),
                arg_types: vec![varchar.clone(), varchar.clone()],
                variadic: false,
            },
            varchar,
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
                "select g, joined(x separator '-' order by n desc) from t group by g order by g",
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
                "select joined(x, '|' order by id), joined(x separator '+' order by n) from t",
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

        // A view keeps the aggregate by its signature, so it loads once the aggregate is
        // registered again.
        db.ddl(
            "create view v as \
             select g, joined(x separator '/' order by id desc) as s from t group by g",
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
}
// GRCOV_EXCL_STOP
