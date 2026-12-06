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

//! KiteSQL is a high-performance SQL database
//! that can be embedded in Rust code with RocksDB, LMDB, or in-memory storage,
//! making it possible to call SQL just like calling a function.
//! It supports most of the syntax of SQL 2016.
//!
//! Native storage backends are feature-gated:
//! - `rocksdb` is enabled by default
//! - `lmdb` is optional
//!
//! KiteSQL provides thread-safe API: [`DataBase::run`](db::Database::run) for running SQL
//!
//! KiteSQL uses [`DataBaseBuilder`](db::DataBaseBuilder) for instance construction,
//! configuration in builder mode
//!
//! Support type
//! - SqlNull
//! - Boolean
//! - Tinyint
//! - UTinyint
//! - Smallint
//! - USmallint
//! - Integer
//! - UInteger
//! - Bigint
//! - UBigint
//! - Float
//! - Double
//! - Char
//! - Varchar
//! - Date
//! - DateTime
//! - Time
//! - Tuple
//!
//! support optimistic transaction with the
//! [`Database::new_transaction`](db::Database::new_transaction) method.
//!
//! support UDF (User-Defined Function) so that users can customize internal calculation functions
//! with [`Database::load`](db::Database::load) and [`CatalogKind`](db::CatalogKind)
//!
//! # Examples
//!
//! ```ignore
//! use kite_sql::db::DataBaseBuilder;
//! use kite_sql::errors::DatabaseError;
//! use kite_sql::orm::OrmQueryResultExt;
//! use kite_sql::Model;
//!
//! #[derive(Default, Debug, PartialEq, Model)]
//! #[model(table = "my_struct")]
//! struct MyStruct {
//!     #[model(primary_key)]
//!     pub c1: i32,
//!     pub c2: String,
//! }
//!
//! #[cfg(feature = "orm")]
//! fn main() -> Result<(), DatabaseError> {
//!     let database = DataBaseBuilder::path("./hello_world").build_rocksdb()?;
//!     // Or: let database = DataBaseBuilder::path("./hello_world").build_lmdb()?;
//!
//!     database.create_table_if_not_exists::<MyStruct>()?;
//!     database.insert(&MyStruct {
//!         c1: 0,
//!         c2: "zero".to_string(),
//!     })?;
//!     database.insert(&MyStruct {
//!         c1: 1,
//!         c2: "one".to_string(),
//!     })?;
//!
//!     let rows = database
//!         .bind(|ctx| {
//!             ctx.from::<MyStruct>()?
//!                 .filter(|e| e.column(MyStruct::c1())?.gte(1))?
//!                 .project_scalars((MyStruct::c1(), MyStruct::c2()))
//!         })?
//!         .project_tuple::<(i32, String)>();
//!
//!     for row in rows {
//!         println!("{:?}", row?);
//!     }
//!     database.drop_table::<MyStruct>()?;
//!
//!     Ok(())
//! }
//! ```
#![allow(unused_doc_comments)]
extern crate core;
// Puts `#[maybe_async]` in scope everywhere in the crate, test modules included.
#[macro_use]
extern crate kite_sql_serde_macros;

#[cfg(all(feature = "spill", feature = "wasm", not(clippy)))]
compile_error!("features `spill` and `wasm` are mutually exclusive");
#[cfg(all(feature = "async", any(feature = "rocksdb", feature = "lmdb")))]
compile_error!("feature `async` is mutually exclusive with the sync storages `rocksdb` and `lmdb`");
#[cfg(all(
    feature = "async",
    any(feature = "python", feature = "shell", feature = "wasm")
))]
compile_error!("features `python`, `shell` and `wasm` use the sync API and exclude `async`");
#[cfg(all(feature = "spill", target_arch = "wasm32"))]
compile_error!("feature `spill` is not supported on wasm32 targets");

pub mod ast;
pub mod binder;
pub mod catalog;
pub mod db;
pub mod diagnostics;
pub mod dialect;
pub mod errors;
pub mod execution;
pub mod expression;
mod function;
pub(crate) mod iter_ext;
#[cfg(feature = "macros")]
pub mod macros;
mod maybe_async;
mod optimizer;
#[cfg(feature = "orm")]
pub mod orm;
pub mod parser;
pub mod planner;
#[cfg(all(not(target_arch = "wasm32"), feature = "python"))]
pub mod python;
pub mod serdes;
pub mod storage;
pub mod types;
#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
pub mod wasm;

#[cfg(feature = "orm")]
pub use kite_sql_serde_macros::Model;
#[cfg(feature = "orm")]
pub use kite_sql_serde_macros::Projection;
