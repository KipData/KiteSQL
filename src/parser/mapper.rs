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

//! Hooks a dialect gives a parser to take syntax KiteSQL does not have, whichever parser it
//! uses. Each parser passes its own syntax tree node: a dialect implements a mapper for the
//! node type of the parser it uses.

use crate::ast::{ColumnOption, Ident, ObjectName};
use crate::errors::DatabaseError;
use crate::types::LogicalType;

/// Maps data types, of the parser's type `T`, to KiteSQL types while statements are converted.
///
/// Return `Some(Ok(type))` to override the built-in mapping, `Some(Err(..))` to reject the
/// type, or `None` to use the built-in mapping.
pub trait DataTypeMapper<T: ?Sized> {
    /// Maps a type inside an expression, such as `CAST(.. AS type)` and typed string literals.
    fn map_data_type(&self, _data_type: &T) -> Option<Result<LogicalType, DatabaseError>> {
        None
    }

    /// Maps the type of a column definition, in `CREATE TABLE` and `ALTER TABLE`.
    ///
    /// The default implementation delegates to [`map_data_type`](Self::map_data_type).
    fn map_column_type(&self, data_type: &T) -> Option<Result<LogicalType, DatabaseError>> {
        self.map_data_type(data_type)
    }
}

/// The column a column option belongs to, passed to [`ColumnOptionMapper`].
///
/// The names are as the statement writes them; the binder folds them to lower case.
#[derive(Debug, Clone, Copy)]
pub struct ColumnOptionContext<'a> {
    pub table: &'a ObjectName,
    /// The column's name; the new name in `CHANGE COLUMN`.
    pub column: &'a Ident,
    pub data_type: &'a LogicalType,
}

/// What [`ColumnOptionMapper`] does with a column option.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnOptionMapping {
    /// Converts the option as KiteSQL does, which rejects options KiteSQL does not support.
    BuiltIn,
    /// Leaves the option out of the statement.
    Skip,
    /// Uses `option` instead. In `MODIFY COLUMN` and `CHANGE COLUMN` it must be `NULL`,
    /// `NOT NULL` or `DEFAULT`.
    Map(ColumnOption),
}

/// Sees each column option, of the parser's type `O`, of `CREATE TABLE` and `ALTER TABLE`
/// before it is converted.
///
/// A dialect can accept options KiteSQL does not support by skipping them or mapping them to
/// KiteSQL's; an error rejects the statement. Options a parser rejects itself, such as SQLite's
/// `PRIMARY KEY AUTOINCREMENT`, which it converts itself, are not passed.
pub trait ColumnOptionMapper<O: ?Sized> {
    fn map_column_option(
        &self,
        _context: &ColumnOptionContext<'_>,
        _option: &O,
    ) -> Result<ColumnOptionMapping, DatabaseError> {
        Ok(ColumnOptionMapping::BuiltIn)
    }
}
