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

use crate::ast::Statement;
use crate::errors::DatabaseError;
use crate::expression::agg::AggKind;
#[cfg(feature = "parser")]
use crate::parser::generic::SqlParser;
#[cfg(feature = "sqlite-parser")]
use crate::parser::sqlite;
use crate::types::LogicalType;
#[cfg(feature = "parser")]
use sqlparser::dialect::GenericDialect;
use std::fmt::Debug;

pub const DIALECT_GENERIC: &str = "generic";
pub const DIALECT_SQLITE: &str = "sqlite";

/// SQL dialect trait: how SQL text becomes KiteSQL statements, and how they are typed.
///
/// [`parse`](Self::parse) owns the syntax: a dialect may use any parser and rewrite the
/// statements before returning them. The other methods customize binding and have
/// default implementations that keep the built-in behavior.
pub trait SqlDialect: Debug + Send + Sync + 'static {
    /// Returns the unique name of this dialect.
    fn name(&self) -> &str;

    /// Parses SQL text into KiteSQL statements.
    ///
    /// A dialect built on sqlparser can delegate to [`SqlParser`].
    fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError>;

    /// Returns the type both operands of a comparison are cast to before comparing.
    ///
    /// Called by the binder for `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN` lists and `BETWEEN`
    /// with the operand types. Return `Some(type)` to cast every operand to `type`, or
    /// `None` to keep the built-in coercion.
    ///
    /// The default implementation returns `None` for all types.
    fn comparison_type(&self, _left: &LogicalType, _right: &LogicalType) -> Option<LogicalType> {
        None
    }

    /// Returns the text of a boolean in `CAST(.. AS CHAR)` or `CAST(.. AS VARCHAR)`.
    ///
    /// Called by the binder, so the text is fixed when the statement is bound. Return
    /// `Some(text)` to override the text, or `None` to keep the built-in `'true'`/`'false'`.
    ///
    /// The default implementation returns `None`.
    fn boolean_text(&self, _value: bool) -> Option<&'static str> {
        None
    }

    /// Whether `BEGIN` in a [`Session`](crate::db::Session) that already has a transaction
    /// open commits that transaction and opens a new one.
    ///
    /// The default implementation returns `false`, which rejects such a `BEGIN` and leaves the
    /// open transaction as it was.
    fn begin_commits_active_transaction(&self) -> bool {
        false
    }

    /// Whether NULLs sort first for an `ORDER BY` key written without `NULLS FIRST` or
    /// `NULLS LAST`; `asc` is the key's direction.
    ///
    /// Called by the binder for query, set operation and window `ORDER BY` keys. MySQL and
    /// SQLite sort NULLs first ascending and last descending (`asc`); PostgreSQL does the
    /// reverse (`!asc`).
    ///
    /// The default implementation returns `false`, so NULLs sort last in both directions.
    fn nulls_first(&self, _asc: bool) -> bool {
        false
    }

    /// Returns the types `left + right` is computed in and returns, given the operand types.
    ///
    /// Called by the binder. Both operands are cast to [`ComputeTypes::compute`] and added as
    /// values of that type, and the sum is cast to [`ComputeTypes::result`]. MySQL, for example,
    /// adds integers as `BIGINT`. A cast the engine does not support fails the statement.
    ///
    /// The default implementation keeps the built-in types.
    fn plus_types(&self, _left: &LogicalType, _right: &LogicalType) -> ComputeTypes {
        ComputeTypes::default()
    }

    /// Returns the types `left - right` is computed in and returns, as [`Self::plus_types`].
    fn minus_types(&self, _left: &LogicalType, _right: &LogicalType) -> ComputeTypes {
        ComputeTypes::default()
    }

    /// Returns the types `left * right` is computed in and returns, as [`Self::plus_types`].
    fn multiply_types(&self, _left: &LogicalType, _right: &LogicalType) -> ComputeTypes {
        ComputeTypes::default()
    }

    /// Returns the types `left / right` is computed in and returns, as [`Self::plus_types`].
    /// MySQL, for example, divides exact values as `DECIMAL`, so `7 / 2` is `3.5000`, not `3`.
    fn divide_types(&self, _left: &LogicalType, _right: &LogicalType) -> ComputeTypes {
        ComputeTypes::default()
    }

    /// Returns the types `left % right` is computed in and returns, as [`Self::plus_types`].
    fn modulo_types(&self, _left: &LogicalType, _right: &LogicalType) -> ComputeTypes {
        ComputeTypes::default()
    }

    /// Returns the types the aggregate `kind` reads and returns, given the type `arg` of the value
    /// it aggregates (its first argument).
    ///
    /// Called by the binder for aggregate and window aggregate calls. The value is cast to
    /// [`ComputeTypes::compute`] and aggregated as a value of that type, and the result is cast
    /// to [`ComputeTypes::result`]. MySQL, for example, sums an `INT` as a `DECIMAL`, so that
    /// the sum does not overflow, and returns its average as a `DECIMAL` with a scale of 4. A cast
    /// the engine does not support fails the statement.
    ///
    /// The default implementation keeps the built-in types.
    fn aggregate_types(&self, _kind: AggKind, _arg: &LogicalType) -> ComputeTypes {
        ComputeTypes::default()
    }
}

/// The types an operator or aggregate is computed in and returns, chosen by a [`SqlDialect`].
/// The default keeps the built-in types.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ComputeTypes {
    /// The type the operands, or the aggregated value, are cast to; `None` keeps their types.
    pub compute: Option<LogicalType>,
    /// The type the result is cast to; `None` keeps the type it is computed in.
    pub result: Option<LogicalType>,
}

/// Standard SQL behavior with no customizations; the default dialect.
///
/// Parses with sqlparser's generic dialect, so it needs the `parser` feature.
#[derive(Debug, Default)]
pub struct GenericSqlDialect {
    recursion_limit: Option<usize>,
}

impl GenericSqlDialect {
    pub fn new() -> Self {
        Self::default()
    }

    /// Limits how deeply nested the parsed SQL may be; unset uses sqlparser's default.
    /// Higher limits may require a larger thread stack for deeply nested SQL.
    pub fn with_recursion_limit(mut self, limit: usize) -> Self {
        self.recursion_limit = Some(limit);
        self
    }
}

impl SqlDialect for GenericSqlDialect {
    fn name(&self) -> &str {
        DIALECT_GENERIC
    }

    #[cfg(feature = "parser")]
    fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
        let mut parser = SqlParser::new(&GenericDialect {});
        if let Some(limit) = self.recursion_limit {
            if limit == 0 {
                return Err(DatabaseError::InvalidValue(
                    "parser recursion limit must be >= 1".to_string(),
                ));
            }
            parser = parser.with_recursion_limit(limit);
        }
        parser.parse(sql)
    }

    #[cfg(not(feature = "parser"))]
    fn parse(&self, _: &str) -> Result<Vec<Statement>, DatabaseError> {
        Err(DatabaseError::UnsupportedStmt(
            "parsing SQL with `GenericSqlDialect` requires the `parser` feature".to_string(),
        ))
    }
}

/// SQLite syntax, parsed with SQLite's own grammar (`sqlite3-parser`).
///
/// Statements are typed and run with KiteSQL's semantics.
#[cfg(feature = "sqlite-parser")]
#[derive(Debug, Default)]
pub struct SqliteDialect;

#[cfg(feature = "sqlite-parser")]
impl SqlDialect for SqliteDialect {
    fn name(&self) -> &str {
        DIALECT_SQLITE
    }

    fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
        sqlite::parse_sql(sql)
    }
}

/// A dialect chosen at runtime from a set of registered dialects.
///
/// Pass it to [`DataBaseBuilder::dialect`](crate::db::DataBaseBuilder::dialect) when the dialect
/// is only known at runtime; the default stays [`GenericSqlDialect`]. It starts with
/// [`GenericSqlDialect`] registered and current; [`register`](Self::register) adds dialects and
/// [`switch`](Self::switch) changes the current one. Every [`SqlDialect`] hook forwards to
/// [`current`](Self::current).
#[derive(Debug)]
pub struct DynDialect {
    dialects: Vec<Box<dyn SqlDialect>>,
    current: usize,
}

impl DynDialect {
    /// Creates a set containing only the generic dialect, which is current.
    pub fn new() -> Self {
        Self {
            dialects: vec![Box::new(GenericSqlDialect::new())],
            current: 0,
        }
    }

    /// Registers a dialect under its [`SqlDialect::name`], replacing any with the same name.
    pub fn register<D: SqlDialect + Send + Sync + 'static>(&mut self, dialect: D) {
        let dialect = Box::new(dialect);
        match self
            .dialects
            .iter()
            .position(|registered| registered.name() == dialect.name())
        {
            Some(index) => self.dialects[index] = dialect,
            None => self.dialects.push(dialect),
        }
    }

    /// Makes the dialect registered as `name` current; returns `false` if there is none.
    pub fn switch(&mut self, name: &str) -> bool {
        match self
            .dialects
            .iter()
            .position(|dialect| dialect.name() == name)
        {
            Some(index) => {
                self.current = index;
                true
            }
            None => false,
        }
    }

    /// Returns the current dialect.
    pub fn current(&self) -> &dyn SqlDialect {
        self.dialects[self.current].as_ref()
    }
}

impl Default for DynDialect {
    fn default() -> Self {
        Self::new()
    }
}

impl SqlDialect for DynDialect {
    fn name(&self) -> &str {
        self.current().name()
    }

    fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
        self.current().parse(sql)
    }

    fn comparison_type(&self, left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
        self.current().comparison_type(left, right)
    }

    fn boolean_text(&self, value: bool) -> Option<&'static str> {
        self.current().boolean_text(value)
    }

    fn begin_commits_active_transaction(&self) -> bool {
        self.current().begin_commits_active_transaction()
    }

    fn nulls_first(&self, asc: bool) -> bool {
        self.current().nulls_first(asc)
    }

    fn plus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().plus_types(left, right)
    }

    fn minus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().minus_types(left, right)
    }

    fn multiply_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().multiply_types(left, right)
    }

    fn divide_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().divide_types(left, right)
    }

    fn modulo_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().modulo_types(left, right)
    }

    fn aggregate_types(&self, kind: AggKind, arg: &LogicalType) -> ComputeTypes {
        self.current().aggregate_types(kind, arg)
    }
}

#[cfg(all(test, feature = "parser", not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::ast::{Expr, Value, ValueWithSpan};
    use crate::db::{DataBaseBuilder, Database};
    use crate::parser::generic::DataTypeMapper;
    use crate::storage::Storage;
    use crate::types::value::DataValue;
    use sqlparser::ast::DataType;

    #[derive(Debug)]
    struct TestDialect;

    impl DataTypeMapper for TestDialect {
        fn map_data_type(
            &self,
            data_type: &DataType,
        ) -> Option<Result<LogicalType, DatabaseError>> {
            matches!(data_type, DataType::Custom(name, _) if name.to_string() == "test_int")
                .then_some(Ok(LogicalType::Integer))
        }
    }

    impl SqlDialect for TestDialect {
        fn name(&self) -> &str {
            "test"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            let mut statements = SqlParser::new(&GenericDialect {})
                .with_type_mapper(self)
                .parse(sql)?;
            // Rewrites every `LIMIT n` to `LIMIT 1`.
            for statement in statements.iter_mut() {
                if let Statement::Query(query) = statement {
                    if let Some(limit) = query.limit.as_mut().and_then(|limit| limit.limit.as_mut())
                    {
                        *limit = Expr::Value(ValueWithSpan {
                            value: Value::Number("1".to_string()),
                            span: Default::default(),
                        });
                    }
                }
            }
            Ok(statements)
        }
    }

    pub(super) async fn query<S: Storage, D: SqlDialect>(
        db: &Database<S, D>,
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

    #[test]
    async fn custom_dialect_maps_types_and_rewrites() -> Result<(), DatabaseError> {
        let mut generic = DataBaseBuilder::path(".").build_in_memory().await?;
        assert!(generic
            .ddl("create table t1 (id test_int primary key)")
            .await
            .is_err());

        let mut db = DataBaseBuilder::path(".")
            .dialect(TestDialect)
            .build_in_memory()
            .await?;
        db.ddl("create table t1 (id test_int primary key)").await?;
        db.run("insert into t1 values (1), (2)")
            .await?
            .done()
            .await?;
        let iter = db.run("select id from t1").await?;
        iter.schema(|schema| assert_eq!(schema.get(0).unwrap().datatype(), &LogicalType::Integer));
        iter.done().await?;
        assert_eq!(query(&db, "select id from t1 limit 10").await?.len(), 1);

        Ok(())
    }

    #[test]
    async fn dyn_dialect_switches_at_runtime() -> Result<(), DatabaseError> {
        let mut dialect = DynDialect::new();
        assert_eq!(dialect.name(), DIALECT_GENERIC);
        assert!(!dialect.switch("test"));
        dialect.register(TestDialect);
        assert!(dialect.switch("test"));

        let db = DataBaseBuilder::path(".")
            .dialect(dialect)
            .build_in_memory()
            .await?;
        assert_eq!(
            query(&db, "select cast(7 as test_int) limit 10").await?,
            vec![vec![DataValue::Int32(7)]]
        );

        Ok(())
    }

    #[test]
    async fn database_switches_dialect_after_build() -> Result<(), DatabaseError> {
        let mut dialect = DynDialect::new();
        dialect.register(TestDialect);
        let mut db = DataBaseBuilder::path(".")
            .dialect(dialect)
            .build_in_memory()
            .await?;

        let sql = "select cast(7 as test_int)";
        assert!(query(&db, sql).await.is_err());
        assert!(db.switch_dialect("test"));
        assert_eq!(query(&db, sql).await?, vec![vec![DataValue::Int32(7)]]);

        Ok(())
    }

    #[derive(Debug)]
    struct CoercionDialect;

    impl SqlDialect for CoercionDialect {
        fn name(&self) -> &str {
            "test_coercion"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn comparison_type(&self, left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
            let is_text =
                |ty: &LogicalType| matches!(ty, LogicalType::Char(..) | LogicalType::Varchar(..));
            ((left.is_numeric() && is_text(right)) || (is_text(left) && right.is_numeric()))
                .then_some(LogicalType::Double)
        }

        fn boolean_text(&self, value: bool) -> Option<&'static str> {
            Some(if value { "1" } else { "0" })
        }
    }

    #[test]
    async fn comparison_type_and_boolean_text() -> Result<(), DatabaseError> {
        let generic = DataBaseBuilder::path(".").build_in_memory().await?;
        let custom = DataBaseBuilder::path(".")
            .dialect(CoercionDialect)
            .build_in_memory()
            .await?;
        let sql = "select 10 < '9', 10 = '10.0', 10 in ('9', '10.0'), 10 between '9' and '11', \
                   cast(true as varchar), cast(1 = 0 as char(5)), \
                   cast(cast(null as boolean) as varchar) is null";
        let text = |rows: Vec<Vec<DataValue>>| -> Vec<String> {
            rows[0].iter().map(ToString::to_string).collect()
        };

        assert_eq!(
            text(query(&generic, sql).await?),
            ["true", "false", "false", "false", "true", "false", "true"]
        );
        assert_eq!(
            text(query(&custom, sql).await?),
            ["false", "true", "true", "true", "1", "0", "true"]
        );

        Ok(())
    }

    #[derive(Debug)]
    struct NullOrderDialect;

    impl SqlDialect for NullOrderDialect {
        fn name(&self) -> &str {
            "test_null_order"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn nulls_first(&self, asc: bool) -> bool {
            asc
        }
    }

    #[test]
    async fn nulls_first_sets_the_default_null_order() -> Result<(), DatabaseError> {
        let mut generic = DataBaseBuilder::path(".").build_in_memory().await?;
        let mut custom = DataBaseBuilder::path(".")
            .dialect(NullOrderDialect)
            .build_in_memory()
            .await?;
        let ddl = "create table t (id int primary key, n int)";
        generic.ddl(ddl).await?;
        custom.ddl(ddl).await?;
        let sql = "insert into t values (1, 2), (2, null), (3, 1)";
        generic.run(sql).await?.done().await?;
        custom.run(sql).await?.done().await?;
        let ids = |rows: Vec<Vec<DataValue>>| -> Vec<String> {
            rows.iter().map(|row| row[0].to_string()).collect()
        };
        for (sql, expected_generic, expected_custom) in [
            (
                "select id from t order by n",
                ["3", "1", "2"],
                ["2", "3", "1"],
            ),
            (
                "select id from t order by n desc",
                ["1", "3", "2"],
                ["1", "3", "2"],
            ),
            // An explicit NULLS FIRST or LAST is kept.
            (
                "select id from t order by n nulls last",
                ["3", "1", "2"],
                ["3", "1", "2"],
            ),
            (
                "select id from t order by n desc nulls first",
                ["2", "1", "3"],
                ["2", "1", "3"],
            ),
            (
                "select n from t union all select null as n order by n limit 3",
                ["1", "2", "NULL"],
                ["NULL", "NULL", "1"],
            ),
            (
                "select id, row_number() over (order by n) from t order by 2",
                ["3", "1", "2"],
                ["2", "3", "1"],
            ),
        ] {
            assert_eq!(ids(query(&generic, sql).await?), expected_generic, "{sql}");
            assert_eq!(ids(query(&custom, sql).await?), expected_custom, "{sql}");
        }

        Ok(())
    }

    /// Types aggregates as MySQL does: `SUM` and `AVG` of exact values are computed as `DECIMAL`,
    /// `AVG` returned with 4 more digits of scale.
    #[derive(Debug)]
    struct ExactAggregateDialect;

    impl SqlDialect for ExactAggregateDialect {
        fn name(&self) -> &str {
            "test_exact_aggregate"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn aggregate_types(&self, kind: AggKind, arg: &LogicalType) -> ComputeTypes {
            let scale = match arg {
                ty if ty.is_signed_numeric() || ty.is_unsigned_numeric() => 0,
                LogicalType::Decimal(_, scale) => scale.unwrap_or(0),
                _ => return ComputeTypes::default(),
            };
            let compute = Some(LogicalType::Decimal(None, Some(scale)));
            match kind {
                AggKind::Sum => ComputeTypes {
                    compute,
                    result: None,
                },
                AggKind::Avg => ComputeTypes {
                    compute,
                    result: Some(LogicalType::Decimal(None, Some(scale + 4))),
                },
                _ => ComputeTypes::default(),
            }
        }
    }

    /// Compares `MIN` arguments as text, returns `COUNT` as text, and returns `AVG` as a type a
    /// `DOUBLE` cannot be cast to.
    #[derive(Debug)]
    struct TextAggregateDialect;

    impl SqlDialect for TextAggregateDialect {
        fn name(&self) -> &str {
            "test_text_aggregate"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn aggregate_types(&self, kind: AggKind, _arg: &LogicalType) -> ComputeTypes {
            let text = LogicalType::Varchar(None, crate::types::CharLengthUnits::Characters);
            match kind {
                AggKind::Min => ComputeTypes {
                    compute: Some(text),
                    result: None,
                },
                AggKind::Count => ComputeTypes {
                    compute: None,
                    result: Some(text),
                },
                AggKind::Avg => ComputeTypes {
                    compute: None,
                    result: Some(LogicalType::Tuple(vec![LogicalType::Integer])),
                },
                _ => ComputeTypes::default(),
            }
        }
    }

    #[cfg(feature = "decimal")]
    #[test]
    async fn aggregate_types_cast_the_value_and_the_result() -> Result<(), DatabaseError> {
        use rust_decimal::Decimal;

        let storage = crate::storage::new_test_storage().await;
        let mut generic = DataBaseBuilder::path(".").build_in_memory().await?;
        let mut custom = DataBaseBuilder::path(".")
            .dialect(ExactAggregateDialect)
            .build_with_storage(storage.clone())?;
        for sql in [
            "create table t (id int primary key, n int, d decimal(10, 2), f double)",
            "create table big (id int primary key, n int)",
            "create table wide (id int primary key, n bigint)",
        ] {
            generic.ddl(sql).await?;
            custom.ddl(sql).await?;
        }
        for sql in [
            "insert into t values (1, 1, 1.25, 0.5), (2, 2, 2.50, 1.5), (3, 2, null, null)",
            "insert into big values (1, 2147483647), (2, 1)",
            "insert into wide values (1, 1), (2, 18014398509481984)",
        ] {
            generic.run(sql).await?.done().await?;
            custom.run(sql).await?.done().await?;
        }
        let decimal = |value: &str| DataValue::Decimal(value.parse::<Decimal>().unwrap());

        let sql =
            "select count(*), count(d), sum(n), avg(n), sum(d), avg(d), sum(f), avg(f) from t";
        assert_eq!(
            query(&generic, sql).await?,
            vec![vec![
                DataValue::Int64(3),
                DataValue::Int64(2),
                DataValue::Int32(5),
                DataValue::Float64((5.0 / 3.0).into()),
                decimal("3.75"),
                // A DECIMAL is averaged exactly.
                decimal("1.875"),
                DataValue::Float64(2.0.into()),
                DataValue::Float64(1.0.into()),
            ]]
        );
        // A DOUBLE argument keeps the built-in types.
        assert_eq!(
            query(&custom, sql).await?,
            vec![vec![
                DataValue::Int64(3),
                DataValue::Int64(2),
                decimal("5"),
                decimal("1.6667"),
                decimal("3.75"),
                decimal("1.875"),
                DataValue::Float64(2.0.into()),
                DataValue::Float64(1.0.into()),
            ]]
        );
        assert_eq!(
            query(&custom, "select avg(distinct n), count(distinct n) from t").await?,
            vec![vec![decimal("1.5"), DataValue::Int64(2)]]
        );
        assert_eq!(
            query(
                &custom,
                "select sum(n) over (order by id) from t order by id"
            )
            .await?,
            vec![vec![decimal("1")], vec![decimal("3")], vec![decimal("5")]]
        );
        assert_eq!(
            query(&custom, "select avg(n) from t where id > 10").await?,
            vec![vec![DataValue::Null]]
        );

        // An INTEGER sum overflows; a DECIMAL one does not.
        let sql = "select sum(n), avg(n) from big";
        assert!(matches!(
            query(&generic, sql).await,
            Err(DatabaseError::OverFlow)
        ));
        assert_eq!(
            query(&custom, sql).await?,
            vec![vec![decimal("2147483648"), decimal("1073741824")]]
        );

        // (1 + 2^54) / 2 needs more digits than a DOUBLE has; a DECIMAL average keeps them.
        let sql = "select avg(n) from wide";
        assert_eq!(
            query(&generic, sql).await?,
            vec![vec![DataValue::Float64(9007199254740992.0.into())]]
        );
        assert_eq!(
            query(&custom, sql).await?,
            vec![vec![decimal("9007199254740992.5")]]
        );

        // The type is fixed when the view is bound, so another dialect reads the same type.
        custom
            .ddl("create view v as select avg(n) as a from t")
            .await?;
        let mut reader = DataBaseBuilder::path(".").build_with_storage(storage)?;
        reader
            .load(crate::db::CatalogKind::Table("t".into()))
            .await?;
        reader
            .load(crate::db::CatalogKind::View("v".into()))
            .await?;
        assert_eq!(
            query(&reader, "select a from v").await?,
            vec![vec![decimal("1.6667")]]
        );

        Ok(())
    }

    #[test]
    async fn aggregate_types_take_any_supported_cast() -> Result<(), DatabaseError> {
        let mut db = DataBaseBuilder::path(".")
            .dialect(TextAggregateDialect)
            .build_in_memory()
            .await?;
        db.ddl("create table t (id int primary key, n int)").await?;
        db.run("insert into t values (1, 9), (2, 10)")
            .await?
            .done()
            .await?;
        // As text, '10' sorts before '9'.
        assert_eq!(
            query(&db, "select min(n), max(n), count(n) from t").await?,
            vec![vec![
                DataValue::from("10".to_string()),
                DataValue::Int32(10),
                DataValue::from("2".to_string()),
            ]]
        );
        assert!(query(&db, "select avg(n) from t").await.is_err());

        Ok(())
    }

    #[derive(Debug)]
    struct ExactArithmeticDialect;

    impl SqlDialect for ExactArithmeticDialect {
        fn name(&self) -> &str {
            "test_exact_arithmetic"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn plus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
            exact_arithmetic(left, right, None)
        }

        fn minus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
            exact_arithmetic(left, right, None)
        }

        fn multiply_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
            exact_arithmetic(left, right, None)
        }

        fn divide_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
            exact_arithmetic(left, right, Some(4))
        }

        fn modulo_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
            exact_arithmetic(left, right, None)
        }

        fn aggregate_types(&self, kind: AggKind, arg: &LogicalType) -> ComputeTypes {
            if kind == AggKind::Avg && arg.is_signed_numeric() {
                ComputeTypes {
                    compute: Some(LogicalType::Decimal(None, None)),
                    result: Some(LogicalType::Decimal(None, Some(4))),
                }
            } else {
                ComputeTypes::default()
            }
        }
    }

    /// Computes arithmetic on exact values in `DECIMAL`, and rounds the result to `scale`.
    fn exact_arithmetic(
        left: &LogicalType,
        right: &LogicalType,
        scale: Option<u8>,
    ) -> ComputeTypes {
        let exact = |ty: &LogicalType| {
            ty.is_signed_numeric()
                || ty.is_unsigned_numeric()
                || matches!(ty, LogicalType::Decimal(..))
        };
        if !(exact(left) && exact(right)) {
            return ComputeTypes::default();
        }
        ComputeTypes {
            compute: Some(LogicalType::Decimal(None, None)),
            result: scale.map(|scale| LogicalType::Decimal(None, Some(scale))),
        }
    }

    #[cfg(feature = "decimal")]
    #[test]
    async fn arithmetic_and_avg_return_types() -> Result<(), DatabaseError> {
        let mut generic = DataBaseBuilder::path(".").build_in_memory().await?;
        let mut custom = DataBaseBuilder::path(".")
            .dialect(ExactArithmeticDialect)
            .build_in_memory()
            .await?;
        let ddl = "create table t (id int primary key, n int)";
        generic.ddl(ddl).await?;
        custom.ddl(ddl).await?;
        let sql = "insert into t values (1, 1), (2, 2), (3, 2), (4, null)";
        generic.run(sql).await?.done().await?;
        custom.run(sql).await?.done().await?;
        // Trailing zeros of a DECIMAL are not significant here.
        let text = |rows: Vec<Vec<DataValue>>| -> Vec<String> {
            rows[0]
                .iter()
                .map(|value| match value {
                    DataValue::Decimal(decimal) => decimal.normalize().to_string(),
                    value => value.to_string(),
                })
                .collect()
        };
        let sql = "select 7 / 2, 1 / 3, 10 % 3, 2 * 3 - 1, 1.5 + 1";
        assert_eq!(
            text(query(&generic, sql).await?),
            ["3", "0", "1", "5", "2.5"]
        );
        // `1.5` is a DOUBLE literal, so the dialect keeps the engine's type for it.
        assert_eq!(
            text(query(&custom, sql).await?),
            ["3.5", "0.3333", "1", "5", "2.5"]
        );

        let sql = "select avg(n), avg(id), avg(n * 1.0) from t";
        assert_eq!(
            text(query(&generic, sql).await?),
            ["1.6666666666666667", "2.5", "1.6666666666666667"]
        );
        assert_eq!(
            text(query(&custom, sql).await?),
            ["1.6667", "2.5", "1.6666666666666667"]
        );
        assert_eq!(
            text(query(&custom, "select avg(n) from t where id > 10").await?),
            ["NULL"]
        );

        Ok(())
    }

    /// Adds as `BIGINT`, returns a difference as text, and returns a quotient as a type an
    /// `INTEGER` cannot be cast to.
    #[derive(Debug)]
    struct CastOperatorDialect;

    impl SqlDialect for CastOperatorDialect {
        fn name(&self) -> &str {
            "test_cast_operator"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn plus_types(&self, _left: &LogicalType, _right: &LogicalType) -> ComputeTypes {
            ComputeTypes {
                compute: Some(LogicalType::Bigint),
                result: None,
            }
        }

        fn minus_types(&self, _left: &LogicalType, _right: &LogicalType) -> ComputeTypes {
            ComputeTypes {
                compute: None,
                result: Some(LogicalType::Varchar(
                    None,
                    crate::types::CharLengthUnits::Characters,
                )),
            }
        }

        fn divide_types(&self, _left: &LogicalType, _right: &LogicalType) -> ComputeTypes {
            ComputeTypes {
                compute: None,
                result: Some(LogicalType::Tuple(vec![LogicalType::Integer])),
            }
        }
    }

    #[test]
    async fn operator_types_cast_the_operands_and_the_result() -> Result<(), DatabaseError> {
        let generic = DataBaseBuilder::path(".").build_in_memory().await?;
        let custom = DataBaseBuilder::path(".")
            .dialect(CastOperatorDialect)
            .build_in_memory()
            .await?;

        // An INTEGER sum overflows; a BIGINT one does not.
        let sql = "select 2147483647 + 1";
        assert!(matches!(
            query(&generic, sql).await,
            Err(DatabaseError::OverFlow)
        ));
        assert_eq!(
            query(&custom, sql).await?,
            vec![vec![DataValue::Int64(2147483648)]]
        );
        assert_eq!(
            query(&custom, "select 5 - 2, 3 * 4").await?,
            vec![vec![DataValue::from("3".to_string()), DataValue::Int32(12)]]
        );
        assert!(query(&custom, "select 6 / 3").await.is_err());

        Ok(())
    }

    /// Each statement in SQLite syntax, and the same statement in the generic dialect's.
    #[cfg(feature = "sqlite-parser")]
    const SQLITE_CASES: &[(&str, &str)] = &[
        (
            "create table t (id integer primary key, v varchar(10), n int)",
            "",
        ),
        ("create index t_n on t (n)", ""),
        (
            "insert into t values (1, 'a''b', 10), (2, 'b', null), (3, 'c', 30)",
            "",
        ),
        (
            "insert or replace into t values (3, 'c', 31)",
            "insert overwrite t values (3, 'c', 31)",
        ),
        ("update t set n = n + 1 where id = 1", ""),
        (
            "select id, v from t where n is not null order by id desc",
            "",
        ),
        (
            "select v, count(*) from t group by v having count(*) > 0 order by 1",
            "",
        ),
        ("select concat_ws('-', id, v, n) from t order by id", ""),
        (
            "select group_concat(v, ';'), group_concat(n, null), group_concat(distinct n) from t",
            "select group_concat(v separator ';'), group_concat(n separator null), \
             group_concat(distinct n) from t",
        ),
        (
            "select id, group_concat(v, '-') over (order by id) from t order by id",
            "select id, group_concat(v separator '-') over (order by id) from t order by id",
        ),
        (
            "select group_concat(v order by n desc), group_concat(v, ';' order by id desc) from t",
            "select group_concat(v order by n desc), group_concat(v order by id desc separator ';') \
             from t",
        ),
        (
            "select substr(v, 1, 1), trim(v, 'a'), ltrim('  x') from t order by id",
            "select substring(v from 1 for 1), trim('a' from v), trim(leading ' ' from '  x') \
             from t order by id",
        ),
        (
            "select id from t where n between 10 and 40 or v like 'b%' order by id",
            "",
        ),
        ("select id from t where n is null", ""),
        (
            "select a.id, b.v from t a join t b using (id) \
             where not exists (select 1 from t c where c.id > a.id)",
            "",
        ),
        (
            "select t.id from t, t as u where t.id = u.id order by 1",
            "",
        ),
        (
            "with c(x) as (select id from t) select x from c order by x limit 2 offset 1",
            "",
        ),
        (
            "select id, row_number() over (order by id desc) from t order by id",
            "",
        ),
        (
            "select cast(n as bigint) from t where id in (select id from t where n > 10)",
            "",
        ),
        ("select id from t union all select n from t order by 1", ""),
        ("select x'0a', true, 1 = 1", ""),
        ("alter table t add column m int", ""),
        ("alter table t rename column m to k", ""),
        ("alter table t drop column k", ""),
        ("delete from t where id = 2", ""),
        ("select * from t order by id", ""),
    ];

    #[cfg(feature = "sqlite-parser")]
    #[test]
    async fn sqlite_dialect_matches_generic() -> Result<(), DatabaseError> {
        let mut generic = DataBaseBuilder::path(".").build_in_memory().await?;
        let mut sqlite = DataBaseBuilder::path(".")
            .dialect(SqliteDialect)
            .build_in_memory()
            .await?;
        for (sqlite_sql, generic_sql) in SQLITE_CASES {
            let generic_sql = if generic_sql.is_empty() {
                sqlite_sql
            } else {
                generic_sql
            };
            if sqlite_sql.starts_with("create") || sqlite_sql.starts_with("alter") {
                generic.ddl(generic_sql).await?;
                sqlite.ddl(sqlite_sql).await?;
            } else {
                let expected = query(&generic, generic_sql).await?;
                assert_eq!(query(&sqlite, sqlite_sql).await?, expected, "{sqlite_sql}");
            }
        }
        // SQLite syntax KiteSQL does not support is rejected instead of misread.
        for sql in [
            "create table typeless (x)",
            "select 1 collate nocase",
            "pragma foo",
            // As in SQLite, DISTINCT allows no separator.
            "select group_concat(distinct v, ';') from t",
            "select group_concat(v, ';', 'x') from t",
            "select abs(n order by id) from t",
            "select group_concat(v order by id) over () from t",
        ] {
            assert!(sqlite.run(sql).await.is_err(), "{sql}");
        }
        Ok(())
    }

    #[cfg(feature = "sqlite-parser")]
    #[test]
    async fn database_switches_between_generic_and_sqlite() -> Result<(), DatabaseError> {
        let mut dialect = DynDialect::new();
        dialect.register(SqliteDialect);
        let mut db = DataBaseBuilder::path(".")
            .dialect(dialect)
            .build_in_memory()
            .await?;
        let one = vec![vec![DataValue::Int32(1)]];
        // Only the generic grammar has `SUBSTRING(.. FROM .. FOR ..)`;
        // only SQLite's has `[..]` quoting and postfix `NOTNULL`.
        let generic_sql = "select id from t where substring(v from 2 for 1) = 'y'";
        let sqlite_sql = "select [id] from t where substr(v, 2, 1) = 'y' and v notnull";

        // Both dialects share one catalog, so a table created in one is visible in the other.
        db.ddl("create table t (id int primary key, v varchar)")
            .await?;
        db.run("insert into t values (1, 'abc')")
            .await?
            .done()
            .await?;
        assert!(query(&db, generic_sql).await?.is_empty());
        assert!(db.run(sqlite_sql).await.is_err());

        assert!(db.switch_dialect(DIALECT_SQLITE));
        assert!(db.run(generic_sql).await.is_err());
        db.run("insert or replace into t values (1, 'xyz')")
            .await?
            .done()
            .await?;
        assert_eq!(query(&db, sqlite_sql).await?, one);

        assert!(db.switch_dialect(DIALECT_GENERIC));
        assert_eq!(query(&db, generic_sql).await?, one);

        Ok(())
    }
}
