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
use crate::planner::MetaArena;
use crate::serdes::{ReferenceDecodeContext, ReferenceSerialization};
use crate::storage::StorageTransaction;
use crate::types::{CharLengthUnits, LogicalType};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::io::{Read, Write};
use std::ops::Deref;

/// Writes the name of each [`LogicalType`], as `DESCRIBE` and `EXPLAIN` show it.
///
/// Every method writes KiteSQL's own name by default, so an implementation overrides only
/// the types it names differently. A dialect returns one from
/// [`SqlDialect::type_visitor`](crate::dialect::SqlDialect::type_visitor).
pub trait TypeDisplayVisitor: Send + Sync {
    fn visit_null(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SqlNull")
    }

    fn visit_boolean(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Boolean")
    }

    fn visit_tinyint(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Tinyint")
    }

    fn visit_utinyint(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UTinyint")
    }

    fn visit_smallint(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Smallint")
    }

    fn visit_usmallint(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("USmallint")
    }

    fn visit_integer(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Integer")
    }

    fn visit_uinteger(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UInteger")
    }

    fn visit_bigint(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Bigint")
    }

    fn visit_ubigint(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UBigint")
    }

    fn visit_float(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Float")
    }

    fn visit_double(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Double")
    }

    fn visit_char(
        &self,
        len: u32,
        unit: CharLengthUnits,
        f: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        write!(f, "Char({len}, {unit})")
    }

    fn visit_varchar(
        &self,
        len: Option<u32>,
        unit: CharLengthUnits,
        f: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        write!(f, "Varchar({len:?}, {unit})")
    }

    fn visit_varbinary(&self, len: Option<u32>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Varbinary({len:?})")
    }

    fn visit_date(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Date")
    }

    fn visit_datetime(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DateTime")
    }

    fn visit_time(&self, precision: Option<u64>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Time({precision:?})")
    }

    fn visit_timestamp(
        &self,
        precision: Option<u64>,
        zone: bool,
        f: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        write!(f, "TimeStamp({precision:?}, {zone:?})")
    }

    fn visit_decimal(
        &self,
        precision: Option<u8>,
        scale: Option<u8>,
        f: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        write!(f, "Decimal({precision:?}, {scale:?})")
    }

    /// Writes each element type through this visitor, so overriding an element's type
    /// also changes how it is written inside a tuple.
    fn visit_tuple(&self, types: &[LogicalType], f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("(")?;
        for (index, ty) in types.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            ty.accept(self, f)?;
        }
        f.write_str(")")
    }

    fn visit_any(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Any")
    }
}

/// Writes KiteSQL's own type names; [`LogicalType`]'s `Display` uses it.
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultTypeVisitor;

impl TypeDisplayVisitor for DefaultTypeVisitor {}

/// The visitor a `DESCRIBE` or `EXPLAIN` writes types with, taken from the dialect when the
/// statement is bound.
///
/// It is not part of the plan: every two compare equal and hash alike, it encodes to nothing
/// and decodes to [`DefaultTypeVisitor`]. Neither statement can be stored in a view, so no
/// plan that carries one is encoded.
#[derive(Clone, Copy)]
pub struct TypeVisitorRef(&'static dyn TypeDisplayVisitor);

impl TypeVisitorRef {
    pub fn new(visitor: &'static dyn TypeDisplayVisitor) -> Self {
        Self(visitor)
    }
}

impl Default for TypeVisitorRef {
    fn default() -> Self {
        Self(&DefaultTypeVisitor)
    }
}

impl Deref for TypeVisitorRef {
    type Target = dyn TypeDisplayVisitor;

    fn deref(&self) -> &Self::Target {
        self.0
    }
}

impl fmt::Debug for TypeVisitorRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TypeVisitorRef")
    }
}

impl PartialEq for TypeVisitorRef {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for TypeVisitorRef {}

impl Hash for TypeVisitorRef {
    fn hash<H: Hasher>(&self, _: &mut H) {}
}

impl ReferenceSerialization for TypeVisitorRef {
    fn encode<W: Write, A: MetaArena + ?Sized>(
        &self,
        _writer: &mut W,
        _is_direct: bool,
        _arena: &A,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn decode<T: StorageTransaction, R: Read, A: MetaArena + ?Sized>(
        _reader: &mut R,
        _context: Option<&mut ReferenceDecodeContext<'_, T>>,
        _arena: &mut A,
    ) -> Result<Self, DatabaseError> {
        Ok(Self::default())
    }
}

/// A [`LogicalType`] written by a [`TypeDisplayVisitor`]; see [`LogicalType::display_with`].
pub struct TypeDisplay<'a, V: ?Sized> {
    ty: &'a LogicalType,
    visitor: &'a V,
}

impl<V: TypeDisplayVisitor + ?Sized> fmt::Display for TypeDisplay<'_, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.ty.accept(self.visitor, f)
    }
}

impl LogicalType {
    /// Writes this type with the visitor method of its variant.
    pub fn accept<V: TypeDisplayVisitor + ?Sized>(
        &self,
        visitor: &V,
        f: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        match self {
            LogicalType::SqlNull => visitor.visit_null(f),
            LogicalType::Boolean => visitor.visit_boolean(f),
            LogicalType::Tinyint => visitor.visit_tinyint(f),
            LogicalType::UTinyint => visitor.visit_utinyint(f),
            LogicalType::Smallint => visitor.visit_smallint(f),
            LogicalType::USmallint => visitor.visit_usmallint(f),
            LogicalType::Integer => visitor.visit_integer(f),
            LogicalType::UInteger => visitor.visit_uinteger(f),
            LogicalType::Bigint => visitor.visit_bigint(f),
            LogicalType::UBigint => visitor.visit_ubigint(f),
            LogicalType::Float => visitor.visit_float(f),
            LogicalType::Double => visitor.visit_double(f),
            LogicalType::Char(len, unit) => visitor.visit_char(*len, *unit, f),
            LogicalType::Varchar(len, unit) => visitor.visit_varchar(*len, *unit, f),
            LogicalType::Varbinary(len) => visitor.visit_varbinary(*len, f),
            LogicalType::Date => visitor.visit_date(f),
            LogicalType::DateTime => visitor.visit_datetime(f),
            LogicalType::Time(precision) => visitor.visit_time(*precision, f),
            LogicalType::TimeStamp(precision, zone) => {
                visitor.visit_timestamp(*precision, *zone, f)
            }
            LogicalType::Decimal(precision, scale) => visitor.visit_decimal(*precision, *scale, f),
            LogicalType::Tuple(types) => visitor.visit_tuple(types, f),
            LogicalType::Any => visitor.visit_any(f),
        }
    }

    /// Displays this type as `visitor` writes it.
    pub fn display_with<'a, V: TypeDisplayVisitor + ?Sized>(
        &'a self,
        visitor: &'a V,
    ) -> TypeDisplay<'a, V> {
        TypeDisplay { ty: self, visitor }
    }
}

impl fmt::Display for LogicalType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.accept(&DefaultTypeVisitor, f)
    }
}

// GRCOV_EXCL_START
#[cfg(test)]
mod tests {
    use super::TypeDisplayVisitor;
    use crate::types::LogicalType;
    use std::fmt;

    struct IntAsInt;

    impl TypeDisplayVisitor for IntAsInt {
        fn visit_integer(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("INT")
        }
    }

    #[test]
    fn tuple_elements_use_the_visitor() {
        let ty = LogicalType::Tuple(vec![LogicalType::Integer, LogicalType::Bigint]);
        assert_eq!(ty.display_with(&IntAsInt).to_string(), "(INT, Bigint)");
        assert_eq!(ty.to_string(), "(Integer, Bigint)");
    }
}
// GRCOV_EXCL_STOP
