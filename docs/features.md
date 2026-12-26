## Features
### Shell

Run the local interactive shell with:

```bash
cargo run --bin kitesql-shell
```

Use a custom data directory:

```bash
cargo run --bin kitesql-shell -- --path ./tmp/kitesql-shell-data
```

Run a one-shot SQL check:

```bash
cargo run --bin kitesql-shell -- -e "select current_timestamp"
```

In interactive mode, end SQL statements with `;`; an empty line also executes the buffered statement.

Built-in metacommands:

- `.help`
- `.quit`
- `.tables`
- `.views`
- `.schema <name>`

### PG Wire: 

run `cargo run --features="net"` to start service

### ORM Mapping: `features = ["orm"]`
See [the ORM guide](../src/orm/README.md) for the full ORM guide, including:

- `#[derive(Model)]` usage and supported attributes
- CRUD, DDL, and migration helpers
- typed query builder APIs
- public ORM structs, enums, and traits
- related `ResultIter::orm::<M>()` integration

### Async API on S3: `features = ["slatedb-s3"]`
With the `async` feature, the storage traits, the executor and the database API compile as async from the same source; the sync build is unchanged. The `slatedb-s3` feature adds `SlateDbStorage`, which keeps the data in an S3 bucket through [SlateDB](https://slatedb.io), an LSM tree on object storage, and runs on tokio. Any process that opens the bucket path sees the same database.

```rust
use kite_sql::db::{AsyncIter, DataBaseBuilder};
use kite_sql::storage::slatedb::{S3Config, SlateDbStorage};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Credentials and region come from the `AWS_*` environment variables.
    let config = S3Config::new("my-bucket");
    let storage = SlateDbStorage::open_s3("kitesql/demo", &config, Default::default()).await?;
    let mut database = DataBaseBuilder::path(".").build_with_storage(storage.clone())?;

    database.migrate::<User>().await?;
    database.insert(&User { id: 1, name: "Alice".to_string(), age: Some(18) }).await?;
    let mut users = database.fetch::<User>().await?;
    while let Some(user) = users.next().await {
        println!("{:?}", user?);
    }
    users.done().await?;

    drop(database);
    // Flushes what is still in memory to S3.
    storage.close().await?;
    Ok(())
}
```

`async` excludes the sync storages (`rocksdb`, `lmdb`) and the shell, Python and Wasm bindings: pick one path per build. The full example is [async_s3](../examples/async_s3.rs):
```bash
KITESQL_S3_BUCKET=my-bucket AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
cargo run --example async_s3 --no-default-features --features slatedb-s3,orm
```

A reopened database loads its tables with `database.load(CatalogKind::Table(name))` before
querying them, as `async_s3` does.

By default a commit waits until its write is durable in S3. `storage.await_durable(false)` makes
it return once the write is applied in memory; a crash may then lose the latest commits.
Writes gather in memory and go to S3 in one WAL write every `SlateDbOptions::flush_interval`,
100ms by default: a shorter interval lowers the latency of durable commits, a longer one saves
PUT requests.

Reads that miss the block cache cost an S3 request each, so the cache size decides how fast
queries run. `SlateDbCacheOptions` sizes the memory cache and adds a local disk tier:
```rust
use kite_sql::storage::slatedb::{
    S3Config, SlateDbCacheOptions, SlateDbDiskCache, SlateDbOptions, SlateDbStorage,
};
use std::time::Duration;

let options = SlateDbOptions {
    cache: SlateDbCacheOptions {
        memory_bytes: Some(4 << 30),
        disk: Some(SlateDbDiskCache {
            dir: "./slatedb-cache".into(),
            // The cache files grow as they fill, so a large capacity costs nothing up front.
            capacity_bytes: 64 << 30,
        }),
        // Keep the blocks compactions write, which otherwise leave the cache.
        cache_compaction_output: true,
    },
    flush_interval: Some(Duration::from_millis(50)),
};
let storage = SlateDbStorage::open_s3("kitesql/demo", &S3Config::new("my-bucket"), options).await?;
```
`SlateDbScanOptions` sets how scans read SST blocks: 256KiB per request, 4 requests in flight and
cached blocks by default.

### Spill-backed Aggregation: `features = ["spill"]`

The native-only `spill` feature bounds memory usage for large grouped
aggregations. It is not enabled by default and cannot be combined with `wasm`.

For SQL, place the optimizer hint immediately after `SELECT`:

```sql
SELECT /*+ FORCE_AGG_SPILL */ user_id, COUNT(*)
FROM orders
GROUP BY user_id
ORDER BY user_id;
```

For ORM queries, enable both `orm` and `spill`, then call `force_spill()` before
building the projection and aggregate plan:

```rust,ignore
let grouped = database.bind(|ctx| {
    ctx.from::<Order>()?
        .force_spill()?
        .project_tuple(|e| {
            Ok(vec![e.column(Order::user_id())?, e.count_all()?])
        })?
        .group_by(|e| e.column(Order::user_id()))?
        .order_by(Order::user_id())?
        .finish()
})?;
```

KiteSQL still reuses an already ordered input when possible. Otherwise it adds
an external sort on the group keys and executes a streaming aggregate. The
hint is intended for grouped aggregates or `DISTINCT`; an aggregate without
group keys already uses constant-size accumulator state.

### Nested-loop Join Hint

Use `FORCE_NEST_LOOP_JOIN` to select the nested-loop implementation for joins
in the current `SELECT` query block:

```sql
SELECT /*+ FORCE_NEST_LOOP_JOIN */ orders.id, users.name
FROM orders
JOIN users ON orders.user_id = users.id;
```

ORM queries can select the same implementation before adding joins:

```rust,ignore
let joined = database.bind(|ctx| {
    ctx.from::<Order>()?
        .force_nested_loop()
        .inner_join::<User, _>(|e| {
            e.column(Order::user_id())?.eq(e.column(User::id())?)
        })?
        .finish()
})?;
```

It avoids Hash Join's build-side tuple materialization, but may perform
substantially more work on large inputs.

### User-Defined Function: `features = ["macros"]`
```rust
scala_function!(TestFunction::test(LogicalType::Integer, LogicalType::Integer) -> LogicalType::Integer => |v1: DataValue, v2: DataValue| {
    let value = binary_create(Cow::Owned(LogicalType::Integer), BinaryOperator::Plus)?
        .binary_eval(Cow::Owned(v1), &v2)?;
    unary_create(Cow::Owned(LogicalType::Integer), UnaryOperator::Minus)?.unary_eval(&value)
});

let mut kite_sql = DataBaseBuilder::path("./data").build_rocksdb()?;
kite_sql.load(CatalogKind::ScalarFunction(TestFunction::new()))?;
```

A trailing `, ...` lets the last parameter repeat one or more times, and the closure then
receives every argument in one `Vec<DataValue>`. A `LogicalType::Any` parameter accepts an
argument of any type and passes it uncast.
```rust
// count_non_null(value, ...): how many arguments, of any type, are not NULL
scala_function!(CountNonNull::count_non_null(LogicalType::Any, ...) -> LogicalType::Integer => |values: Vec<DataValue>| {
    Ok(DataValue::Int32(values.iter().filter(|value| !value.is_null()).count() as i32))
});
```

### User-Defined Table Function: `features = ["macros"]`
```rust
table_function!(MyTableFunction::test_numbers(LogicalType::Integer) -> [c1: LogicalType::Integer, c2: LogicalType::Integer] => (|v1: DataValue| {
    let num = v1.i32().unwrap();

    Ok(Box::new((0..num)
        .map(|i| Ok(Tuple::new(None, vec![
            DataValue::Int32(i),
            DataValue::Int32(i),
        ])))) as TableFunctionIter)
}));

let mut kite_sql = DataBaseBuilder::path("./data").build_rocksdb()?;
kite_sql.load(CatalogKind::TableFunction(MyTableFunction::new()))?;
```

### Optimizer
- RBO
- CBO based on RBO(Physical Selection)

### Executor
- Volcano

### MVCC Transaction
- Pessimistic (Default)
- Optimistic
- Isolation level: repeatable read; every statement in a transaction reads the snapshot taken when it began
- SQL transaction control through `Database::session()`: `BEGIN`/`START TRANSACTION`, `COMMIT` and `ROLLBACK` as statements; nested `BEGIN` follows the dialect, and `SET autocommit` is accepted by a dialect that parses it (`SqlParser::with_set_autocommit()`)

### Checkpoint
KiteSQL exposes checkpoint as a storage capability rather than a full backup workflow. A checkpoint only creates a consistent local snapshot directory; compressing, uploading, retaining, and pruning backups should stay in application code.

Support matrix:
- `build_optimistic()` supports `Database::checkpoint(...)` through RocksDB's safe checkpoint API.
- `build_rocksdb()` requires Cargo feature `unsafe_txdb_checkpoint`, which uses RocksDB's `TransactionDB` checkpoint API.
- `build_lmdb()` and `build_in_memory()` do not currently expose checkpoint support.

Opt in for `TransactionDB` checkpoint support:
```bash
cargo check --features unsafe_txdb_checkpoint
```

Minimal usage:
```rust
use kite_sql::db::DataBaseBuilder;
use kite_sql::errors::DatabaseError;

fn main() -> Result<(), DatabaseError> {
    let database = DataBaseBuilder::path("./data").build_rocksdb()?;

    database.checkpoint("./backup/checkpoint-2026-03-29")?;

    Ok(())
}
```

If `unsafe_txdb_checkpoint` is not enabled, `build_rocksdb()` returns an explicit error instead of attempting the experimental implementation.

### Field options
- [not] null
- unique
- primary key
- check
- references

### Constraints
- CHECK: column or table `CHECK (expr)`, optionally named. INSERT, UPDATE, REPLACE and COPY FROM reject a row the check finds FALSE; NULL passes.
- FOREIGN KEY: column `REFERENCES parent [(col)]` or table `[CONSTRAINT name] FOREIGN KEY (cols) REFERENCES parent [(cols)]`, in CREATE TABLE or `ALTER TABLE ADD`.
  - It references the parent's primary key or a unique key of the same types, and the child needs an index led by its columns, such as `INDEX (cols)`.
  - A child row needs its parent row unless a key column is NULL.
  - `ON DELETE`: `RESTRICT` / `NO ACTION` (the default) rejects deleting a referenced parent row, `CASCADE` deletes the children as well, and `SET NULL` / `SET DEFAULT` set the child key, which cannot be in the primary key.
  - `ON UPDATE`, run when UPDATE changes a referenced parent key: `RESTRICT` / `NO ACTION` (the default) rejects the change, `CASCADE` gives the children the new key, and `SET NULL` / `SET DEFAULT` set the child key as in `ON DELETE`. None of them can change a child primary key column. REPLACE treats them as `RESTRICT`.
  - Self-referencing foreign keys support `ON UPDATE CASCADE` between distinct rows. An update that leaves a row referencing its own old key fails. Self-referencing `ON UPDATE SET NULL` and `SET DEFAULT` are unsupported.
  - `MATCH FULL` and `DEFERRABLE` are not supported.

### Supports index type
- PrimaryKey
- Unique
- Normal
- Composite
- Prefix: `col(n)` in `UNIQUE` constraints and `CREATE INDEX` indexes the first `n` characters of a string or the first `n` bytes of a binary value. Other types and primary key prefixes are rejected. Prefix indexes cannot cover queries; equality candidates are checked against the full row.

### Supports multiple primary key types
- Tinyint
- UTinyint
- Smallint
- USmallint
- Integer
- UInteger
- Bigint
- UBigint
- Char
- Varchar

### DDL
- Begin (Server only)
- Commit (Server only)
- Rollback (Server only)
- Create
    - [x] Table
    - [x] Index: Unique\Normal\Composite
    - [x] View
- Drop
    - [x] Table
    - [x] Index
      - Tips: `Drop Index table_name.index_name`
    - [x] View
- Alert
    - [x] Add Column
    - [x] Drop Column
- [x] Truncate

### DQL
- [x] Select
    - SeqScan
    - IndexScan
    - FunctionScan
- [x] Where
- [x] Distinct
- [x] Alias
- [x] Aggregation: 
  - count()
  - sum()
  - avg()
  - min()
  - max()
- [x] SubQuery[select/from/where]
- [x] Join: 
  - Inner
  - Left
  - Right
  - Full
  - Cross (Natural\Using)
- [x] Exists
- [x] Group By
- [x] Having
- [x] Window functions:
  - `row_number()`, `rank()`, `dense_rank()`
  - `count()`, `sum()`, `avg()`, `min()`, `max()` with `OVER`
  - `PARTITION BY` and window `ORDER BY` with the default frame
  - Explicit frames, named windows, and `QUALIFY` are not yet supported
- [x] Order By
- [x] Limit
- [x] Show Tables
- [x] Explain
- [x] Describe
- [x] Union
- [x] EXCEPT
- [x] INTERSECT

### DML
- [x] Insert
- [x] Insert Overwrite
- [x] Update
- [x] Delete
- [x] Analyze
- [x] Copy To
- [x] Copy From

### DataTypes
- Invalid
- SqlNull
- Boolean
- Tinyint
- UTinyint
- Smallint
- USmallint
- Integer
- UInteger
- Bigint
- UBigint
- Float
- Double
- Char
- Varchar
- Date
- DateTime
- Time
- TimeStamp
- Tuple

### Custom SQL Dialects

KiteSQL supports pluggable SQL dialects through the `SqlDialect` trait. A dialect parses SQL text into KiteSQL's own syntax tree (`kite_sql::ast`), so it may use any parser, and customizes how statements are typed. A `Database` parses and binds statements with its current dialect. The default is `GenericSqlDialect`, the standard behaviour, which parses with sqlparser and needs the `parser` feature.

#### Using a Custom Dialect

With the `sqlite-parser` feature, `SqliteDialect` parses SQLite syntax with SQLite's own grammar (`sqlite3-parser`); statements still run with KiteSQL's semantics, and SQLite syntax KiteSQL does not support is rejected.

Pass a dialect type to the builder when it is fixed at compile time:

```rust
use kite_sql::db::DataBaseBuilder;

let db = DataBaseBuilder::path("./my_db")
    .dialect(MyDialect::new())
    .build_rocksdb()?;
```

To pick the dialect at runtime, for example from configuration, opt in to `DynDialect`. It starts with the generic dialect registered and current, and forwards every hook to the current one:

```rust
use kite_sql::db::DataBaseBuilder;
use kite_sql::dialect::DynDialect;

let mut dialect = DynDialect::new();
dialect.register(MyDialect::new());
assert!(dialect.switch("my_dialect"));

let db = DataBaseBuilder::path("./my_db")
    .dialect(dialect)
    .build_rocksdb()?;
```

After opening a database with `DynDialect`, use `db.switch_dialect(name)` with mutable access to select another registered dialect for subsequent statements.

#### Implementing a Custom Dialect

Implement the `SqlDialect` trait to customize behavior. A dialect built on sqlparser can parse with `kite_sql::parser::generic::SqlParser`, and one built on SQLite's grammar with `kite_sql::parser::sqlite::SqliteParser`. Both take the mappers in `kite_sql::parser`, implemented for the parser's own syntax tree types: `DataTypeMapper` maps data types and `ColumnOptionMapper` accepts or rejects column options. The dialect may also rewrite the returned statements:

```rust
use kite_sql::ast::Statement;
use kite_sql::dialect::SqlDialect;
use kite_sql::errors::DatabaseError;
use kite_sql::parser::generic::SqlParser;
use kite_sql::parser::DataTypeMapper;
use kite_sql::types::LogicalType;
use sqlparser::ast::DataType;
use sqlparser::dialect::GenericDialect;

#[derive(Debug)]
struct MyDialect;

// Optional: map custom data types
impl DataTypeMapper<DataType> for MyDialect {
    fn map_data_type(&self, data_type: &DataType) -> Option<Result<LogicalType, DatabaseError>> {
        match data_type {
            DataType::Custom(name, _) if name.to_string() == "MY_TYPE" => {
                Some(Ok(LogicalType::Integer))
            }
            _ => None,
        }
    }
}

impl SqlDialect for MyDialect {
    fn name(&self) -> &str {
        "my_dialect"
    }

    fn parse(&self, sql: &str) -> Result<Vec<Statement>, DatabaseError> {
        let statements = SqlParser::new(&GenericDialect {})
            .with_type_mapper(self)
            .parse(sql)?;
        // Optional: rewrite the statements before they are bound
        Ok(statements)
    }
}
```

The `SqlDialect` trait methods:

- `name()` — Returns the dialect's unique identifier
- `parse()` — Parses SQL text into KiteSQL statements; the dialect rejects syntax it does not support and may rewrite the statements
- `comparison_type()` — Optional hook to pick the type both operands of a comparison (`=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`) are cast to
- `boolean_text()` — Optional hook to choose the text of a boolean in `CAST(.. AS CHAR)` or `CAST(.. AS VARCHAR)` (default `'true'`/`'false'`)
- `begin_commits_active_transaction()` — Optional hook to make `BEGIN` in a `Session` commit the open transaction and start a new one (default: rejected)
- `type_visitor()` — Optional hook returning a `TypeDisplayVisitor` (`kite_sql::types::visitor`) that writes the type names `DESCRIBE` and `EXPLAIN` show; override only the `visit_*` methods of the types to rename (default: KiteSQL's own names, such as `Integer`). Result column names keep KiteSQL's names

`DataTypeMapper::map_data_type()` maps types inside expressions (`CAST`, typed literals); `map_column_type()` maps the types of column definitions and defaults to `map_data_type()`. `ColumnOptionMapper::map_column_option()` gets each column option with its table, column and type, and returns whether to skip it or convert it as KiteSQL does; SQLite's `INTEGER PRIMARY KEY AUTOINCREMENT` does not reach it: the SQLite parser converts it to an identity primary key itself.

By default, the `GenericSqlDialect` is used, which provides standard SQL behavior with no custom transformations.
