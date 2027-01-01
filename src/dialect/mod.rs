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
use crate::types::value::DataValue;
use crate::types::visitor::{DefaultTypeVisitor, TypeDisplayVisitor};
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

    /// Returns the value of the number literal `text`, or `None` to read it the built-in way
    /// (the narrowest of `INTEGER`, `BIGINT` and `DOUBLE` that holds it).
    ///
    /// Called by the binder for each number in a statement, with a leading minus sign when the
    /// literal has one. MySQL, for example, reads `1.5` as an exact `DECIMAL` rather than a
    /// `DOUBLE`.
    ///
    /// The default implementation returns `None`.
    fn number_literal(&self, _text: &str) -> Option<Result<DataValue, DatabaseError>> {
        None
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

    /// Returns the visitor `DESCRIBE` and `EXPLAIN` write column and cast types with.
    ///
    /// Called by the binder for each `DESCRIBE` and `EXPLAIN`. A visitor without state can be
    /// returned as `&MyVisitor`. Result column names keep
    /// KiteSQL's own type names.
    ///
    /// The default implementation returns [`DefaultTypeVisitor`], which writes KiteSQL's own
    /// type names.
    fn type_visitor(&self) -> &'static dyn TypeDisplayVisitor {
        &DefaultTypeVisitor
    }

    /// Whether inserting 0 into an identity column generates the next value, as NULL does
    /// (as in MySQL without `NO_AUTO_VALUE_ON_ZERO`).
    ///
    /// The default implementation returns `false`, which stores the 0.
    fn identity_zero_generates(&self) -> bool {
        false
    }

    /// Whether a FOREIGN KEY creates the index of the child it needs, as in MySQL, when no
    /// index of the child is led by its columns.
    ///
    /// Called by the binder for FOREIGN KEY in CREATE TABLE and ALTER TABLE ADD CONSTRAINT. The
    /// index is named `index_name` of `FOREIGN KEY index_name (..)`, or `{columns}_index`
    /// without one, and is a plain index: dropping the foreign key keeps it.
    ///
    /// The default implementation returns `false`, which rejects such a foreign key and an
    /// index name in FOREIGN KEY.
    fn foreign_key_creates_index(&self) -> bool {
        false
    }

    /// When `true`, a failed INSERT / UPDATE / DELETE / COPY FROM inside an explicit
    /// transaction undoes only that statement if the storage
    /// [`supports_savepoints`](crate::storage::StorageTransaction::supports_savepoints),
    /// leaving the transaction open (as in MySQL).
    ///
    /// The default is `false`: a failed write aborts the transaction
    /// ([`DatabaseError::TransactionAborted`](crate::errors::DatabaseError::TransactionAborted)).
    /// On storages without native savepoints the hook has no effect and that abort
    /// behaviour still applies.
    fn statement_atomicity(&self) -> bool {
        false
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

/// The object-safe form of [`SqlDialect`], which [`DynDialect`] stores its dialects as.
///
/// The engine uses [`SqlDialect`] only through generics, so its hooks need not be callable
/// through a trait object. Every dialect implements this trait through the blanket
/// implementation, and each method forwards to the [`SqlDialect`] hook of the same name without
/// the `erased_` prefix. A hook that cannot be called through a trait object, such as a generic
/// method, gets an object-safe counterpart here.
pub trait ErasedSqlDialect: Debug + Send + Sync + 'static {
    fn erased_name(&self) -> &str;
    fn erased_parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError>;
    fn erased_comparison_type(
        &self,
        left: &LogicalType,
        right: &LogicalType,
    ) -> Option<LogicalType>;
    fn erased_boolean_text(&self, value: bool) -> Option<&'static str>;
    fn erased_begin_commits_active_transaction(&self) -> bool;
    fn erased_nulls_first(&self, asc: bool) -> bool;
    fn erased_number_literal(&self, text: &str) -> Option<Result<DataValue, DatabaseError>>;
    fn erased_plus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes;
    fn erased_minus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes;
    fn erased_multiply_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes;
    fn erased_divide_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes;
    fn erased_modulo_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes;
    fn erased_aggregate_types(&self, kind: AggKind, arg: &LogicalType) -> ComputeTypes;
    fn erased_type_visitor(&self) -> &'static dyn TypeDisplayVisitor;
    fn erased_identity_zero_generates(&self) -> bool;
    fn erased_foreign_key_creates_index(&self) -> bool;
    fn erased_statement_atomicity(&self) -> bool;
}

impl<D: SqlDialect> ErasedSqlDialect for D {
    fn erased_name(&self) -> &str {
        self.name()
    }

    fn erased_parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
        self.parse(sql)
    }

    fn erased_comparison_type(
        &self,
        left: &LogicalType,
        right: &LogicalType,
    ) -> Option<LogicalType> {
        self.comparison_type(left, right)
    }

    fn erased_boolean_text(&self, value: bool) -> Option<&'static str> {
        self.boolean_text(value)
    }

    fn erased_begin_commits_active_transaction(&self) -> bool {
        self.begin_commits_active_transaction()
    }

    fn erased_nulls_first(&self, asc: bool) -> bool {
        self.nulls_first(asc)
    }

    fn erased_number_literal(&self, text: &str) -> Option<Result<DataValue, DatabaseError>> {
        self.number_literal(text)
    }

    fn erased_plus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.plus_types(left, right)
    }

    fn erased_minus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.minus_types(left, right)
    }

    fn erased_multiply_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.multiply_types(left, right)
    }

    fn erased_divide_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.divide_types(left, right)
    }

    fn erased_modulo_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.modulo_types(left, right)
    }

    fn erased_aggregate_types(&self, kind: AggKind, arg: &LogicalType) -> ComputeTypes {
        self.aggregate_types(kind, arg)
    }

    fn erased_type_visitor(&self) -> &'static dyn TypeDisplayVisitor {
        self.type_visitor()
    }

    fn erased_identity_zero_generates(&self) -> bool {
        self.identity_zero_generates()
    }

    fn erased_foreign_key_creates_index(&self) -> bool {
        self.foreign_key_creates_index()
    }

    fn erased_statement_atomicity(&self) -> bool {
        self.statement_atomicity()
    }
}

/// A dialect chosen at runtime from a set of registered dialects.
///
/// Pass it to [`DataBaseBuilder::dialect`](crate::db::DataBaseBuilder::dialect) when the dialect
/// is only known at runtime; the default stays [`GenericSqlDialect`]. It starts with
/// [`GenericSqlDialect`] registered and current; [`register`](Self::register) adds dialects and
/// [`switch`](Self::switch) changes the current one. Every [`SqlDialect`] hook forwards to
/// [`current`](Self::current), through [`ErasedSqlDialect`].
#[derive(Debug)]
pub struct DynDialect {
    dialects: Vec<Box<dyn ErasedSqlDialect>>,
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
            .position(|registered| registered.erased_name() == dialect.name())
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
            .position(|dialect| dialect.erased_name() == name)
        {
            Some(index) => {
                self.current = index;
                true
            }
            None => false,
        }
    }

    /// Returns the current dialect.
    pub fn current(&self) -> &dyn ErasedSqlDialect {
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
        self.current().erased_name()
    }

    fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
        self.current().erased_parse(sql)
    }

    fn comparison_type(&self, left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
        self.current().erased_comparison_type(left, right)
    }

    fn boolean_text(&self, value: bool) -> Option<&'static str> {
        self.current().erased_boolean_text(value)
    }

    fn begin_commits_active_transaction(&self) -> bool {
        self.current().erased_begin_commits_active_transaction()
    }

    fn nulls_first(&self, asc: bool) -> bool {
        self.current().erased_nulls_first(asc)
    }

    fn number_literal(&self, text: &str) -> Option<Result<DataValue, DatabaseError>> {
        self.current().erased_number_literal(text)
    }

    fn plus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().erased_plus_types(left, right)
    }

    fn minus_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().erased_minus_types(left, right)
    }

    fn multiply_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().erased_multiply_types(left, right)
    }

    fn divide_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().erased_divide_types(left, right)
    }

    fn modulo_types(&self, left: &LogicalType, right: &LogicalType) -> ComputeTypes {
        self.current().erased_modulo_types(left, right)
    }

    fn aggregate_types(&self, kind: AggKind, arg: &LogicalType) -> ComputeTypes {
        self.current().erased_aggregate_types(kind, arg)
    }

    fn type_visitor(&self) -> &'static dyn TypeDisplayVisitor {
        self.current().erased_type_visitor()
    }

    fn identity_zero_generates(&self) -> bool {
        self.current().erased_identity_zero_generates()
    }

    fn foreign_key_creates_index(&self) -> bool {
        self.current().erased_foreign_key_creates_index()
    }

    fn statement_atomicity(&self) -> bool {
        self.current().erased_statement_atomicity()
    }
}

#[cfg(all(test, feature = "parser", not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::ast::{Expr, Value, ValueWithSpan};
    use crate::db::{DataBaseBuilder, Database};
    use crate::parser::DataTypeMapper;
    use crate::storage::{Storage, StorageTransaction};
    use crate::types::value::DataValue;
    use sqlparser::ast::DataType;

    #[derive(Debug)]
    struct TestDialect;

    impl DataTypeMapper<DataType> for TestDialect {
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

    #[derive(Debug)]
    struct ZeroGeneratesDialect;

    impl SqlDialect for ZeroGeneratesDialect {
        fn name(&self) -> &str {
            "zero_generates"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn identity_zero_generates(&self) -> bool {
            true
        }
    }

    #[test]
    async fn identity_zero_generates_and_the_counter_persists() -> Result<(), DatabaseError> {
        let storage = crate::storage::new_test_storage().await;
        let mut db = DataBaseBuilder::path(".")
            .dialect(ZeroGeneratesDialect)
            .build_with_storage(storage.clone())?;
        db.ddl("create table t (id int primary key auto_increment, v int)")
            .await?;
        db.run("insert into t values (0, 1), (0, 2)")
            .await?
            .done()
            .await?;
        db.run("delete from t where id = 2").await?.done().await?;

        let mut reopened = DataBaseBuilder::path(".")
            .dialect(ZeroGeneratesDialect)
            .build_with_storage(storage)?;
        reopened
            .load(crate::db::CatalogKind::Table("t".into()))
            .await?;
        reopened
            .run("insert into t values (0, 3)")
            .await?
            .done()
            .await?;
        assert_eq!(
            query(&reopened, "select id, v from t order by id").await?,
            vec![
                vec![DataValue::Int32(1), DataValue::Int32(1)],
                vec![DataValue::Int32(3), DataValue::Int32(3)],
            ]
        );
        Ok(())
    }

    #[derive(Debug)]
    struct ForeignKeyIndexDialect;

    impl SqlDialect for ForeignKeyIndexDialect {
        fn name(&self) -> &str {
            "foreign_key_index"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn foreign_key_creates_index(&self) -> bool {
            true
        }
    }

    #[test]
    async fn foreign_key_creates_the_child_index() -> Result<(), DatabaseError> {
        let mut db = DataBaseBuilder::path(".")
            .dialect(ForeignKeyIndexDialect)
            .build_in_memory()
            .await?;
        let needs_it = |result: Result<(), DatabaseError>, foreign_key: &str| {
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains(&format!("foreign key `{foreign_key}` needs it")),
                "{error}"
            );
        };
        db.ddl("create table p (id int primary key)").await?;
        db.run("insert into p values (1), (2), (3)")
            .await?
            .done()
            .await?;

        // Without an index led by its columns, the foreign key creates `{columns}_index`, or the
        // index named in FOREIGN KEY.
        db.ddl("create table c (id int primary key, pid int references p(id))")
            .await?;
        db.ddl(
            "create table c_named (id int primary key, pid int, \
             foreign key fk_idx (pid) references p(id))",
        )
        .await?;
        needs_it(db.ddl("drop index c.pid_index").await, "c_fk_1");
        // Rows inserted later are written to it, so a parent delete finds them.
        db.run("insert into c values (1, 3)").await?.done().await?;
        assert!(matches!(
            db.run("delete from p where id = 3").await?.done().await,
            Err(DatabaseError::ForeignKeyViolation(name)) if name == "c_fk_1"
        ));
        needs_it(db.ddl("drop index c_named.fk_idx").await, "c_named_fk_1");

        // An index that is already there is used, and the index name is ignored.
        db.ddl(
            "create table c_own (id int primary key, pid int, index own (pid), \
             foreign key unused (pid) references p(id))",
        )
        .await?;
        needs_it(db.ddl("drop index c_own.own").await, "c_own_fk_1");
        assert!(db.ddl("drop index c_own.unused").await.is_err());

        // ALTER TABLE fills the created index with the rows already in the table, which a
        // parent delete then finds.
        db.ddl("create table c_alter (id int primary key, pid int)")
            .await?;
        db.run("insert into c_alter values (1, 1), (2, null)")
            .await?
            .done()
            .await?;
        db.ddl("alter table c_alter add foreign key (pid) references p(id)")
            .await?;
        assert!(matches!(
            db.run("delete from p where id = 1").await?.done().await,
            Err(DatabaseError::ForeignKeyViolation(name)) if name == "c_alter_fk_1"
        ));
        db.run("delete from p where id = 2").await?.done().await?;

        // The index stays after the foreign key is dropped.
        db.ddl("alter table c_alter drop constraint c_alter_fk_1")
            .await?;
        db.ddl("drop index c_alter.pid_index").await?;

        // A foreign key on two columns creates a composite index.
        db.ddl("create table p_pair (a int, b int, primary key (a, b))")
            .await?;
        db.ddl("create table c_pair (id int primary key, a int, b int)")
            .await?;
        db.ddl("alter table c_pair add foreign key (a, b) references p_pair(a, b)")
            .await?;
        needs_it(db.ddl("drop index c_pair.a_b_index").await, "c_pair_fk_1");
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
    struct TypeNameDialect;

    struct UpperTypes;

    impl crate::types::visitor::TypeDisplayVisitor for UpperTypes {
        fn visit_integer(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("INT")
        }

        fn visit_varchar(
            &self,
            len: Option<u32>,
            _unit: crate::types::CharLengthUnits,
            f: &mut std::fmt::Formatter<'_>,
        ) -> std::fmt::Result {
            match len {
                Some(len) => write!(f, "VARCHAR({len})"),
                None => f.write_str("TEXT"),
            }
        }
    }

    impl SqlDialect for TypeNameDialect {
        fn name(&self) -> &str {
            "test_type_names"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn type_visitor(&self) -> &'static dyn crate::types::visitor::TypeDisplayVisitor {
            &UpperTypes
        }
    }

    #[test]
    async fn type_visitor_names_types_in_describe_and_explain() -> Result<(), DatabaseError> {
        let mut dialect = DynDialect::new();
        dialect.register(TypeNameDialect);
        assert!(dialect.switch("test_type_names"));
        let mut db = DataBaseBuilder::path(".")
            .dialect(dialect)
            .build_in_memory()
            .await?;
        db.ddl("create table t (id int primary key, v varchar(20), b bigint)")
            .await?;

        let types = query(&db, "describe t")
            .await?
            .into_iter()
            .map(|mut row| row.swap_remove(1))
            .collect::<Vec<_>>();
        // Types the visitor does not override keep KiteSQL's own names.
        assert_eq!(
            types,
            vec![
                DataValue::from("INT".to_string()),
                DataValue::from("VARCHAR(20)".to_string()),
                DataValue::from(LogicalType::Bigint.to_string()),
            ]
        );

        let plan = query(&db, "explain select cast(b as int) from t").await?;
        let DataValue::Utf8 { value, .. } = &plan[0][0] else {
            unreachable!()
        };
        assert!(value.contains("cast (t.b as INT)"), "{value}");

        // Result column names keep KiteSQL's own type names.
        let iter = db.run("select cast(b as int) from t").await?;
        iter.schema(|schema| assert_eq!(schema.get(0).unwrap().name(), "cast (t.b as Integer)"));
        iter.done().await?;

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
    struct BigintLiteralDialect;

    impl SqlDialect for BigintLiteralDialect {
        fn name(&self) -> &str {
            "test_bigint_literal"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn number_literal(&self, text: &str) -> Option<Result<DataValue, DatabaseError>> {
            text.parse::<i64>().ok().map(|v| Ok(DataValue::Int64(v)))
        }
    }

    #[test]
    async fn number_literal_types_numbers() -> Result<(), DatabaseError> {
        let generic = DataBaseBuilder::path(".").build_in_memory().await?;
        let custom = DataBaseBuilder::path(".")
            .dialect(BigintLiteralDialect)
            .build_in_memory()
            .await?;
        let sql = "select 7, -7, 1.5";
        assert_eq!(
            query(&generic, sql).await?,
            vec![vec![
                DataValue::Int32(7),
                DataValue::Int32(-7),
                DataValue::Float64(1.5.into())
            ]]
        );
        // The dialect reads integers; other numbers keep the built-in reading.
        assert_eq!(
            query(&custom, sql).await?,
            vec![vec![
                DataValue::Int64(7),
                DataValue::Int64(-7),
                DataValue::Float64(1.5.into())
            ]]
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

    /// Types arithmetic and aggregates as MySQL does: exact values are computed as `DECIMAL`, a
    /// quotient rounded to a scale of 4, and an `AVG` with 4 more digits of scale than its value.
    #[derive(Debug)]
    struct MySqlTypesDialect;

    /// The scale of an exact value, or `None` for another.
    fn exact_scale(ty: &LogicalType) -> Option<u8> {
        match ty {
            ty if ty.is_signed_numeric() || ty.is_unsigned_numeric() => Some(0),
            LogicalType::Decimal(_, scale) => Some(scale.unwrap_or(0)),
            _ => None,
        }
    }

    /// Exact `left` and `right` are computed as `DECIMAL`, and the result rounded to `scale`.
    fn exact_arithmetic(
        left: &LogicalType,
        right: &LogicalType,
        scale: Option<u8>,
    ) -> ComputeTypes {
        if exact_scale(left).is_none() || exact_scale(right).is_none() {
            return ComputeTypes::default();
        }
        ComputeTypes {
            compute: Some(LogicalType::Decimal(None, None)),
            result: scale.map(|scale| LogicalType::Decimal(None, Some(scale))),
        }
    }

    impl SqlDialect for MySqlTypesDialect {
        fn name(&self) -> &str {
            "test_mysql_types"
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
            let Some(scale) = exact_scale(arg) else {
                return ComputeTypes::default();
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

    #[cfg(feature = "decimal")]
    #[test]
    async fn compute_types_follow_mysql() -> Result<(), DatabaseError> {
        use rust_decimal::Decimal;

        let decimal = |value: &str| DataValue::Decimal(value.parse::<Decimal>().unwrap());
        let storage = crate::storage::new_test_storage().await;
        let mut db = DataBaseBuilder::path(".")
            .dialect(MySqlTypesDialect)
            .build_with_storage(storage.clone())?;
        db.ddl("create table t (id int primary key, n int, d decimal(10, 2))")
            .await?;
        db.run("insert into t values (1, 1, 1.25), (2, 2, 2.50), (3, 2147483647, null)")
            .await?
            .done()
            .await?;

        // `1.5` is a DOUBLE, so `1.5 + 1` keeps the built-in type.
        assert_eq!(
            query(&db, "select 7 / 2, 1 / 3, 10 % 3, 2147483647 + 1, 1.5 + 1").await?,
            vec![vec![
                decimal("3.5"),
                decimal("0.3333"),
                decimal("1"),
                decimal("2147483648"),
                DataValue::Float64(2.5.into()),
            ]]
        );
        // The INT sum is a DECIMAL, so it does not overflow.
        let sql = "select sum(n), avg(n), sum(d), avg(d) from t";
        assert_eq!(
            query(&db, sql).await?,
            vec![vec![
                decimal("2147483650"),
                decimal("715827883.3333"),
                decimal("3.75"),
                decimal("1.875"),
            ]]
        );

        // The types are fixed when the view is bound, so another dialect reads the same ones.
        db.ddl("create view v as select avg(n) as a, 7 / 2 as q from t")
            .await?;
        let mut reader = DataBaseBuilder::path(".").build_with_storage(storage)?;
        reader
            .load(crate::db::CatalogKind::Table("t".into()))
            .await?;
        reader
            .load(crate::db::CatalogKind::View("v".into()))
            .await?;
        assert_eq!(
            query(&reader, "select a, q from v").await?,
            vec![vec![decimal("715827883.3333"), decimal("3.5")]]
        );

        Ok(())
    }

    /// Casts that are not numeric: adds as `BIGINT`, returns a difference, a `COUNT` and the
    /// values `MIN` compares as text, and returns a quotient and an `AVG` as a type a number
    /// cannot be cast to.
    #[derive(Debug)]
    struct CastTypesDialect;

    impl SqlDialect for CastTypesDialect {
        fn name(&self) -> &str {
            "test_cast_types"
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
                result: Some(text()),
            }
        }

        fn divide_types(&self, _left: &LogicalType, _right: &LogicalType) -> ComputeTypes {
            ComputeTypes {
                compute: None,
                result: Some(LogicalType::Tuple(vec![LogicalType::Integer])),
            }
        }

        fn aggregate_types(&self, kind: AggKind, _arg: &LogicalType) -> ComputeTypes {
            match kind {
                AggKind::Min => ComputeTypes {
                    compute: Some(text()),
                    result: None,
                },
                AggKind::Count => ComputeTypes {
                    compute: None,
                    result: Some(text()),
                },
                AggKind::Avg => ComputeTypes {
                    compute: None,
                    result: Some(LogicalType::Tuple(vec![LogicalType::Integer])),
                },
                _ => ComputeTypes::default(),
            }
        }
    }

    fn text() -> LogicalType {
        LogicalType::Varchar(None, crate::types::CharLengthUnits::Characters)
    }

    #[test]
    async fn compute_types_take_any_supported_cast() -> Result<(), DatabaseError> {
        let mut db = DataBaseBuilder::path(".")
            .dialect(CastTypesDialect)
            .build_in_memory()
            .await?;
        db.ddl("create table t (id int primary key, n int)").await?;
        db.run("insert into t values (1, 9), (2, 10)")
            .await?
            .done()
            .await?;

        // An INTEGER sum would overflow; `*` and `MAX` keep the built-in types.
        assert_eq!(
            query(&db, "select 2147483647 + 1, 5 - 2, 3 * 4").await?,
            vec![vec![
                DataValue::Int64(2147483648),
                DataValue::from("3".to_string()),
                DataValue::Int32(12),
            ]]
        );
        // As text, '10' sorts before '9'.
        assert_eq!(
            query(&db, "select min(n), max(n), count(n) from t").await?,
            vec![vec![
                DataValue::from("10".to_string()),
                DataValue::Int32(10),
                DataValue::from("2".to_string()),
            ]]
        );
        for sql in ["select 6 / 3", "select avg(n) from t"] {
            assert!(query(&db, sql).await.is_err(), "{sql}");
        }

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
        ("alter table t rename to t2", ""),
        ("select * from t2 order by id", ""),
        ("alter table t2 rename to t", ""),
        ("delete from t where id = 2", ""),
        ("select * from t order by id", ""),
        (
            "create table ai (id integer primary key autoincrement, v varchar(10))",
            "create table ai (id integer primary key auto_increment, v varchar(10))",
        ),
        ("insert into ai (v) values ('a'), ('b')", ""),
        ("insert into ai values (null, 'c')", ""),
        ("insert into ai (v) values ('d') returning id, v as w", ""),
        ("select id, v from ai order by id", ""),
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
        // As in SQLite, AUTOINCREMENT needs an INTEGER PRIMARY KEY.
        for sql in [
            "create table bad (id int primary key autoincrement)",
            "create table bad (id integer primary key on conflict replace autoincrement)",
        ] {
            assert!(sqlite.ddl(sql).await.is_err(), "{sql}");
        }
        Ok(())
    }

    #[derive(Debug)]
    struct AtomicDialect;

    impl SqlDialect for AtomicDialect {
        fn name(&self) -> &str {
            "atomic"
        }

        fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
            GenericSqlDialect::new().parse(sql)
        }

        fn statement_atomicity(&self) -> bool {
            true
        }
    }

    #[cfg(all(feature = "rocksdb", not(feature = "async")))]
    type Rows = Vec<Vec<DataValue>>;

    #[cfg(all(feature = "rocksdb", not(feature = "async")))]
    async fn transaction_rows<S: Storage, D: SqlDialect>(
        tx: &mut crate::db::Transaction<'_, S, D>,
        sql: &str,
    ) -> Result<Rows, DatabaseError> {
        let mut iter = tx.run(sql).await?;
        let mut rows = Vec::new();
        while let Some(row) = iter.next_tuple(|_, row| row.take_values()).await? {
            rows.push(row);
        }
        Ok(rows)
    }

    /// Runs three failing statements in one transaction and returns what it holds afterwards:
    /// every `(id, v)` row, then the ids found through the unique index on `v`.
    #[cfg(all(feature = "rocksdb", not(feature = "async")))]
    async fn after_failed_statements<S: Storage, D: SqlDialect>(
        db: &mut Database<S, D>,
    ) -> Result<(Rows, Rows), DatabaseError> {
        db.ddl("create table t (id int primary key, v int)").await?;
        db.ddl("create unique index t_v on t (v)").await?;
        db.run("insert into t values (1, 10)").await?.done().await?;

        let mut tx = db.new_transaction(false)?;
        // Fails on its third row, a duplicate primary key.
        assert!(tx
            .run("insert into t values (2, 20), (3, 30), (1, 99)")
            .await?
            .done()
            .await
            .is_err());
        assert!(!tx.is_aborted());
        tx.run("insert into t values (4, 40), (5, 50)")
            .await?
            .done()
            .await?;
        // Fails on the last row (id 5): division by zero, after rewriting row and index of id 4.
        assert!(tx
            .run("update t set v = 1000 / (v - 50) where id > 3")
            .await?
            .done()
            .await
            .is_err());
        assert!(!tx.is_aborted());
        // Fails on its second row after deleting the first.
        assert!(tx
            .run("delete from t where 10 / (5 - id) > 0")
            .await?
            .done()
            .await
            .is_err());
        assert!(!tx.is_aborted());
        tx.commit().await?;

        let mut tx = db.new_transaction(true)?;
        let rows = transaction_rows(&mut tx, "select id, v from t order by id").await?;
        let mut by_index = Vec::new();
        for v in [10, 20, 30, 40, 50, -100] {
            by_index.extend(
                transaction_rows(&mut tx, &format!("select id from t where v = {v}")).await?,
            );
        }
        Ok((rows, by_index))
    }

    async fn assert_failed_write_aborts<S: Storage, D: SqlDialect>(
        db: &mut Database<S, D>,
    ) -> Result<(), DatabaseError> {
        db.ddl("create table t (id int primary key, v int)").await?;
        db.run("insert into t values (1, 10)").await?.done().await?;
        let mut tx = db.new_transaction(false)?;
        assert!(tx
            .run("insert into t values (2, 20), (3, 30), (1, 99)")
            .await?
            .done()
            .await
            .is_err());
        assert!(tx.is_aborted());
        assert!(matches!(
            tx.run("select id from t").await,
            Err(DatabaseError::TransactionAborted)
        ));
        Ok(())
    }

    /// Storages without native savepoints ignore `statement_atomicity` and keep #462.
    #[test]
    async fn statement_atomicity_ignored_without_storage_savepoints() -> Result<(), DatabaseError> {
        let mut atomic = DataBaseBuilder::path(".")
            .dialect(AtomicDialect)
            .build_in_memory()
            .await?;
        assert_failed_write_aborts(&mut atomic).await?;

        let mut generic = DataBaseBuilder::path(".").build_in_memory().await?;
        assert_failed_write_aborts(&mut generic).await?;

        // Default StorageTransaction savepoint methods reject when unsupported.
        let storage = crate::storage::new_test_storage().await;
        let mut txn = storage.transaction()?;
        assert!(!txn.supports_savepoints());
        assert!(txn.savepoint().is_err());
        assert!(txn.rollback_to_savepoint().is_err());
        assert!(txn.release_savepoint().is_err());
        Ok(())
    }

    #[cfg(all(feature = "rocksdb", not(feature = "async")))]
    #[test]
    fn statement_atomicity_on_rocksdb() -> Result<(), DatabaseError> {
        let dir = tempfile::TempDir::new().expect("unable to create a temporary directory");
        let mut db = DataBaseBuilder::path(dir.path())
            .dialect(AtomicDialect)
            .build_rocksdb()?;
        let (rows, by_index) = after_failed_statements(&mut db)?;
        let ids: Vec<_> = rows.iter().map(|row| row[0].clone()).collect();
        assert_eq!(
            ids,
            [1, 4, 5].map(DataValue::Int32).to_vec(),
            "rows: {rows:?}"
        );
        assert_eq!(by_index.len(), 3);

        // Without the dialect opt-in, RocksDB still aborts on a failed write (#462).
        let dir = tempfile::TempDir::new().expect("unable to create a temporary directory");
        let mut generic = DataBaseBuilder::path(dir.path()).build_rocksdb()?;
        assert_failed_write_aborts(&mut generic)?;

        // Prepared programs take the same savepoint around a failed write.
        let dir = tempfile::TempDir::new().expect("unable to create a temporary directory");
        let mut db = DataBaseBuilder::path(dir.path())
            .dialect(AtomicDialect)
            .build_rocksdb()?;
        db.ddl("create table p (id int primary key)")?;
        db.run("insert into p values (1)")?.done()?;
        let mut insert = db.program_sql(
            "insert into p values ($1)",
            &[(1, crate::types::LogicalType::Integer)],
        )?;
        let mut tx = db.new_transaction(false)?;
        assert!(insert
            .execute(&mut tx, [(1, DataValue::Int32(1).into())])?
            .done()
            .is_err());
        assert!(!tx.is_aborted());
        insert
            .execute(&mut tx, [(1, DataValue::Int32(2).into())])?
            .done()?;
        tx.commit()?;
        let mut tx = db.new_transaction(true)?;
        let rows = transaction_rows(&mut tx, "select id from p order by id")?;
        assert_eq!(
            rows,
            [[1], [2]].map(|ids| ids.map(DataValue::Int32).to_vec()).to_vec()
        );

        // DynDialect forwards statement_atomicity to the current dialect.
        let mut dialect = DynDialect::new();
        dialect.register(AtomicDialect);
        assert!(dialect.switch("atomic"));
        assert!(dialect.statement_atomicity());
        Ok(())
    }

    #[cfg(all(feature = "lmdb", not(feature = "async")))]
    #[test]
    fn statement_atomicity_ignored_on_lmdb() -> Result<(), DatabaseError> {
        let dir = tempfile::TempDir::new().expect("unable to create a temporary directory");
        let mut db = DataBaseBuilder::path(dir.path())
            .dialect(AtomicDialect)
            .build_lmdb()?;
        assert_failed_write_aborts(&mut db)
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
