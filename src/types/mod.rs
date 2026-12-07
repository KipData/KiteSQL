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

pub mod bitset;
pub mod cast_safety;
pub mod evaluator;
pub mod index;
pub mod mapped;
pub mod serialize;
pub mod tuple;
pub mod tuple_builder;
pub mod value;

#[cfg(feature = "time")]
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
#[cfg(feature = "decimal")]
use rust_decimal::Decimal;
use std::any::TypeId;
use std::borrow::Cow;
use std::cmp;

use crate::errors::DatabaseError;
use kite_sql_serde_macros::ReferenceSerialization;

pub type ColumnId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CharLengthUnits {
    Characters,
    Octets,
}

impl std::fmt::Display for CharLengthUnits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Characters => write!(f, "CHARACTERS"),
            Self::Octets => write!(f, "OCTETS"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, ReferenceSerialization)]
pub enum LogicalType {
    SqlNull,
    Boolean,
    Tinyint,
    UTinyint,
    Smallint,
    USmallint,
    Integer,
    UInteger,
    Bigint,
    UBigint,
    Float,
    Double,
    Char(u32, CharLengthUnits),
    Varchar(Option<u32>, CharLengthUnits),
    Date,
    DateTime,
    Time(Option<u64>),
    TimeStamp(Option<u64>, bool),
    // decimal (precision, scale)
    Decimal(Option<u8>, Option<u8>),
    Tuple(Vec<LogicalType>),
    Varbinary(Option<u32>),
    /// Only valid as a function parameter type: accepts an argument of any type,
    /// which is passed to the function without a cast.
    Any,
}

impl LogicalType {
    pub(crate) fn from_key_types(
        mut key_types: impl ExactSizeIterator<Item = Result<Self, DatabaseError>>,
    ) -> Result<Self, DatabaseError> {
        if key_types.len() == 1 {
            key_types.next().ok_or(DatabaseError::InvalidIndex)?
        } else {
            key_types.collect::<Result<_, _>>().map(Self::Tuple)
        }
    }

    pub(crate) fn as_slice(&self) -> &[Self] {
        match self {
            Self::Tuple(types) => types,
            ty => std::slice::from_ref(ty),
        }
    }

    pub fn type_trans<T: 'static>() -> Option<LogicalType> {
        let type_id = TypeId::of::<T>();

        #[cfg(feature = "decimal")]
        if type_id == TypeId::of::<Decimal>() {
            return Some(LogicalType::Decimal(None, None));
        }

        if type_id == TypeId::of::<bool>() {
            Some(LogicalType::Boolean)
        } else if type_id == TypeId::of::<i8>() {
            Some(LogicalType::Tinyint)
        } else if type_id == TypeId::of::<i16>() {
            Some(LogicalType::Smallint)
        } else if type_id == TypeId::of::<i32>() {
            Some(LogicalType::Integer)
        } else if type_id == TypeId::of::<i64>() {
            Some(LogicalType::Bigint)
        } else if type_id == TypeId::of::<u8>() {
            Some(LogicalType::UTinyint)
        } else if type_id == TypeId::of::<u16>() {
            Some(LogicalType::USmallint)
        } else if type_id == TypeId::of::<u32>() {
            Some(LogicalType::UInteger)
        } else if type_id == TypeId::of::<u64>() {
            Some(LogicalType::UBigint)
        } else if type_id == TypeId::of::<f32>() {
            Some(LogicalType::Float)
        } else if type_id == TypeId::of::<f64>() {
            Some(LogicalType::Double)
        } else if type_id == TypeId::of::<Vec<u8>>() {
            Some(LogicalType::Varbinary(None))
        } else if type_id == TypeId::of::<String>() {
            Some(LogicalType::Varchar(None, CharLengthUnits::Characters))
        } else {
            #[cfg(feature = "time")]
            {
                if type_id == TypeId::of::<NaiveDate>() {
                    return Some(LogicalType::Date);
                }
                if type_id == TypeId::of::<NaiveDateTime>() {
                    return Some(LogicalType::DateTime);
                }
                if type_id == TypeId::of::<NaiveTime>() {
                    return Some(LogicalType::Time(Some(0)));
                }
            }
            None
        }
    }

    pub fn raw_len(&self) -> Option<usize> {
        match self {
            LogicalType::SqlNull => Some(0),
            LogicalType::Boolean => Some(1),
            LogicalType::Tinyint => Some(1),
            LogicalType::UTinyint => Some(1),
            LogicalType::Smallint => Some(2),
            LogicalType::USmallint => Some(2),
            LogicalType::Integer => Some(4),
            LogicalType::UInteger => Some(4),
            LogicalType::Bigint => Some(8),
            LogicalType::UBigint => Some(8),
            LogicalType::Float => Some(4),
            LogicalType::Double => Some(8),
            /// Note: The non-fixed length type's raw_len is None e.g. Varchar
            LogicalType::Varchar(_, _) | LogicalType::Varbinary(_) => None,
            LogicalType::Char(len, unit) => match unit {
                CharLengthUnits::Characters => None,
                CharLengthUnits::Octets => Some(*len as usize),
            },
            LogicalType::Decimal(_, _) => Some(16),
            LogicalType::Date => Some(4),
            LogicalType::DateTime => Some(8),
            LogicalType::Time(_) => Some(4),
            LogicalType::TimeStamp(_, _) => Some(8),
            LogicalType::Tuple(_) | LogicalType::Any => unreachable!(),
        }
    }

    pub fn fixed_encoded_len(&self) -> Option<usize> {
        let payload = match self {
            LogicalType::Boolean | LogicalType::Tinyint | LogicalType::UTinyint => 1,
            LogicalType::Smallint | LogicalType::USmallint => 2,
            LogicalType::Integer
            | LogicalType::UInteger
            | LogicalType::Float
            | LogicalType::Date => 4,
            LogicalType::Bigint
            | LogicalType::UBigint
            | LogicalType::Double
            | LogicalType::DateTime => 8,
            LogicalType::Time(_) => 12,
            LogicalType::TimeStamp(..) => 17,
            #[cfg(feature = "decimal")]
            LogicalType::Decimal(..) => 16,
            _ => return None,
        };
        Some(1 + payload) // One-byte variant tag.
    }

    pub fn numeric() -> Vec<LogicalType> {
        vec![
            LogicalType::Tinyint,
            LogicalType::UTinyint,
            LogicalType::Smallint,
            LogicalType::USmallint,
            LogicalType::Integer,
            LogicalType::UInteger,
            LogicalType::Bigint,
            LogicalType::UBigint,
            LogicalType::Float,
            LogicalType::Double,
        ]
    }

    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            LogicalType::Tinyint
                | LogicalType::UTinyint
                | LogicalType::Smallint
                | LogicalType::USmallint
                | LogicalType::Integer
                | LogicalType::UInteger
                | LogicalType::Bigint
                | LogicalType::UBigint
                | LogicalType::Float
                | LogicalType::Double
                | LogicalType::Decimal(_, _)
        )
    }

    pub fn is_signed_numeric(&self) -> bool {
        matches!(
            self,
            LogicalType::Tinyint
                | LogicalType::Smallint
                | LogicalType::Integer
                | LogicalType::Bigint
        )
    }

    pub fn is_unsigned_numeric(&self) -> bool {
        matches!(
            self,
            LogicalType::UTinyint
                | LogicalType::USmallint
                | LogicalType::UInteger
                | LogicalType::UBigint
        )
    }

    /// Widens an unsigned type to a signed type for negation.
    pub fn unsigned_negation_type(&self) -> Option<LogicalType> {
        match self {
            LogicalType::UTinyint => Some(LogicalType::Smallint),
            LogicalType::USmallint => Some(LogicalType::Integer),
            LogicalType::UInteger | LogicalType::UBigint => Some(LogicalType::Bigint),
            _ => None,
        }
    }

    pub fn is_floating_point_numeric(&self) -> bool {
        matches!(self, LogicalType::Float | LogicalType::Double)
    }

    pub fn max_logical_type<'a>(
        left: &'a LogicalType,
        right: &'a LogicalType,
    ) -> Result<Cow<'a, LogicalType>, DatabaseError> {
        if left == right {
            return Ok(Cow::Borrowed(left));
        }
        match (left, right) {
            // SqlNull type can be cast to anything
            (LogicalType::SqlNull, _) => return Ok(Cow::Borrowed(right)),
            (_, LogicalType::SqlNull) => return Ok(Cow::Borrowed(left)),
            (LogicalType::Tuple(types_0), LogicalType::Tuple(types_1)) => {
                if types_0.len() != types_1.len() {
                    return Err(DatabaseError::Incomparable(left.clone(), right.clone()));
                }
                let types = types_0
                    .iter()
                    .zip(types_1)
                    .map(|(ty_0, ty_1)| Ok(Self::max_logical_type(ty_0, ty_1)?.into_owned()))
                    .collect::<Result<_, DatabaseError>>()?;
                return Ok(Cow::Owned(LogicalType::Tuple(types)));
            }
            _ => {}
        }
        if left.is_numeric() && right.is_numeric() {
            return LogicalType::combine_numeric_types(left, right);
        }
        #[cfg(feature = "time")]
        {
            if matches!(
                (left, right),
                (LogicalType::Date, LogicalType::Varchar(..))
                    | (LogicalType::Varchar(..), LogicalType::Date)
            ) {
                return Ok(Cow::Owned(LogicalType::Date));
            }
            if matches!(
                (left, right),
                (LogicalType::Date, LogicalType::DateTime)
                    | (LogicalType::DateTime, LogicalType::Date)
            ) {
                return Ok(Cow::Owned(LogicalType::DateTime));
            }
            if matches!(
                (left, right),
                (LogicalType::DateTime, LogicalType::Varchar(..))
                    | (LogicalType::Varchar(..), LogicalType::DateTime)
            ) {
                return Ok(Cow::Owned(LogicalType::DateTime));
            }
        }
        if matches!(left, LogicalType::Varbinary(_)) && !matches!(right, LogicalType::Tuple(_))
            || matches!(right, LogicalType::Varbinary(_)) && !matches!(left, LogicalType::Tuple(_))
        {
            return Ok(Cow::Owned(LogicalType::Varbinary(None)));
        }
        if (left.is_numeric() && matches!(right, LogicalType::Char(..) | LogicalType::Varchar(..)))
            || (right.is_numeric()
                && matches!(left, LogicalType::Char(..) | LogicalType::Varchar(..)))
        {
            return Ok(Cow::Owned(LogicalType::Varchar(
                None,
                CharLengthUnits::Characters,
            )));
        }
        if let (LogicalType::Char(..), LogicalType::Varchar(..))
        | (LogicalType::Varchar(..), LogicalType::Char(..))
        | (LogicalType::Char(..), LogicalType::Char(..))
        | (LogicalType::Varchar(..), LogicalType::Varchar(..)) = (left, right)
        {
            return Ok(Cow::Owned(LogicalType::Varchar(
                None,
                CharLengthUnits::Characters,
            )));
        }
        Err(DatabaseError::Incomparable(left.clone(), right.clone()))
    }

    fn combine_numeric_types<'a>(
        left: &'a LogicalType,
        right: &'a LogicalType,
    ) -> Result<Cow<'a, LogicalType>, DatabaseError> {
        if left == right {
            return Ok(Cow::Borrowed(left));
        }
        if left.is_signed_numeric() && right.is_unsigned_numeric() {
            // this method is symmetric
            // arrange it so the left type is smaller
            // to limit the number of options we need to check
            return LogicalType::combine_numeric_types(right, left);
        }

        if LogicalType::can_implicit_cast(left, right) {
            return Ok(Cow::Borrowed(right));
        }
        if LogicalType::can_implicit_cast(right, left) {
            return Ok(Cow::Borrowed(left));
        }
        // we can't cast implicitly either way and types are not equal
        // this happens when left is signed and right is unsigned
        // e.g. INTEGER and UINTEGER
        // in this case we need to upcast to make sure the types fit
        match (left, right) {
            (LogicalType::Bigint, _) | (_, LogicalType::UBigint) => {
                Ok(Cow::Owned(LogicalType::Double))
            }
            (LogicalType::Integer, _) | (_, LogicalType::UInteger) => {
                Ok(Cow::Owned(LogicalType::Bigint))
            }
            (LogicalType::Smallint, _) | (_, LogicalType::USmallint) => {
                Ok(Cow::Owned(LogicalType::Integer))
            }
            (LogicalType::Tinyint, _) | (_, LogicalType::UTinyint) => {
                Ok(Cow::Owned(LogicalType::Smallint))
            }
            (
                LogicalType::Decimal(precision_0, scale_0),
                LogicalType::Decimal(precision_1, scale_1),
            ) => {
                let fn_option = |num_0: &Option<u8>, num_1: &Option<u8>| match (num_0, num_1) {
                    (Some(num_0), Some(num_1)) => Some(*cmp::max(num_0, num_1)),
                    (Some(num), None) | (None, Some(num)) => Some(*num),
                    (None, None) => None,
                };
                Ok(Cow::Owned(LogicalType::Decimal(
                    fn_option(precision_0, precision_1),
                    fn_option(scale_0, scale_1),
                )))
            }
            _ => Err(DatabaseError::Incomparable(left.clone(), right.clone())),
        }
    }

    pub(crate) fn unbounded(&self) -> Option<Cow<'_, LogicalType>> {
        let owned = |ty: LogicalType| Some(Cow::Owned(ty));
        match self {
            LogicalType::SqlNull
            | LogicalType::Boolean
            | LogicalType::Tinyint
            | LogicalType::UTinyint
            | LogicalType::Smallint
            | LogicalType::USmallint
            | LogicalType::Integer
            | LogicalType::UInteger
            | LogicalType::Bigint
            | LogicalType::UBigint
            | LogicalType::Float
            | LogicalType::Double
            | LogicalType::Date
            | LogicalType::DateTime
            | LogicalType::Tuple(_)
            | LogicalType::Varchar(None, CharLengthUnits::Characters)
            | LogicalType::Varbinary(None)
            | LogicalType::Time(None)
            | LogicalType::TimeStamp(None, _)
            | LogicalType::Decimal(None, None)
            | LogicalType::Any => Some(Cow::Borrowed(self)),
            LogicalType::Char(..) => None,
            LogicalType::Varchar(..) => {
                owned(LogicalType::Varchar(None, CharLengthUnits::Characters))
            }
            LogicalType::Varbinary(Some(_)) => owned(LogicalType::Varbinary(None)),
            LogicalType::Time(Some(_)) => owned(LogicalType::Time(None)),
            LogicalType::TimeStamp(Some(_), zone) => owned(LogicalType::TimeStamp(None, *zone)),
            LogicalType::Decimal(..) => owned(LogicalType::Decimal(None, None)),
        }
    }

    pub(crate) fn is_unbounded(&self) -> bool {
        self.unbounded().is_some_and(|ty| ty.as_ref() == self)
    }

    pub fn can_implicit_cast(from: &LogicalType, to: &LogicalType) -> bool {
        if from == to {
            return true;
        }
        match from {
            LogicalType::SqlNull => true,
            LogicalType::Boolean => false,
            LogicalType::Tinyint => matches!(
                to,
                LogicalType::Smallint
                    | LogicalType::Integer
                    | LogicalType::Bigint
                    | LogicalType::Float
                    | LogicalType::Double
                    | LogicalType::Decimal(_, _)
            ),
            LogicalType::UTinyint => matches!(
                to,
                LogicalType::USmallint
                    | LogicalType::UInteger
                    | LogicalType::UBigint
                    | LogicalType::Smallint
                    | LogicalType::Integer
                    | LogicalType::Bigint
                    | LogicalType::Float
                    | LogicalType::Double
                    | LogicalType::Decimal(_, _)
            ),
            LogicalType::Smallint => matches!(
                to,
                LogicalType::Integer
                    | LogicalType::Bigint
                    | LogicalType::Float
                    | LogicalType::Double
                    | LogicalType::Decimal(_, _)
            ),
            LogicalType::USmallint => matches!(
                to,
                LogicalType::UInteger
                    | LogicalType::UBigint
                    | LogicalType::Integer
                    | LogicalType::Bigint
                    | LogicalType::Float
                    | LogicalType::Double
                    | LogicalType::Decimal(_, _)
            ),
            LogicalType::Integer => matches!(
                to,
                LogicalType::Bigint
                    | LogicalType::Float
                    | LogicalType::Double
                    | LogicalType::Decimal(_, _)
            ),
            LogicalType::UInteger => matches!(
                to,
                LogicalType::UBigint
                    | LogicalType::Bigint
                    | LogicalType::Float
                    | LogicalType::Double
                    | LogicalType::Decimal(_, _)
            ),
            LogicalType::Bigint => matches!(
                to,
                LogicalType::Float | LogicalType::Double | LogicalType::Decimal(_, _)
            ),
            LogicalType::UBigint => matches!(
                to,
                LogicalType::Float | LogicalType::Double | LogicalType::Decimal(_, _)
            ),
            LogicalType::Float => matches!(to, LogicalType::Double | LogicalType::Decimal(_, _)),
            LogicalType::Double => matches!(to, LogicalType::Decimal(_, _)),
            // CHAR does not keep trailing spaces, so any CHAR fits an unbounded VARCHAR.
            LogicalType::Char(..) => matches!(to, LogicalType::Varchar(None, _)),
            LogicalType::Varchar(..) | LogicalType::Varbinary(..) => false,
            LogicalType::Date => matches!(
                to,
                LogicalType::DateTime | LogicalType::Varchar(..) | LogicalType::Char(..)
            ),
            LogicalType::DateTime | LogicalType::TimeStamp(_, _) => matches!(
                to,
                LogicalType::Date
                    | LogicalType::Time(..)
                    | LogicalType::Varchar(..)
                    | LogicalType::Char(..)
            ),
            LogicalType::Time(..) => {
                matches!(to, LogicalType::Varchar(..) | LogicalType::Char(..))
            }
            LogicalType::Decimal(_, _) | LogicalType::Tuple(_) | LogicalType::Any => false,
        }
    }
}

impl std::fmt::Display for LogicalType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LogicalType::SqlNull => write!(f, "SqlNull")?,
            LogicalType::Boolean => write!(f, "Boolean")?,
            LogicalType::Tinyint => write!(f, "Tinyint")?,
            LogicalType::UTinyint => write!(f, "UTinyint")?,
            LogicalType::Smallint => write!(f, "Smallint")?,
            LogicalType::USmallint => write!(f, "USmallint")?,
            LogicalType::Integer => write!(f, "Integer")?,
            LogicalType::UInteger => write!(f, "UInteger")?,
            LogicalType::Bigint => write!(f, "Bigint")?,
            LogicalType::UBigint => write!(f, "UBigint")?,
            LogicalType::Float => write!(f, "Float")?,
            LogicalType::Double => write!(f, "Double")?,
            LogicalType::Char(len, units) => write!(f, "Char({len}, {units})")?,
            LogicalType::Varchar(len, units) => write!(f, "Varchar({len:?}, {units})")?,
            LogicalType::Varbinary(len) => write!(f, "Varbinary({len:?})")?,
            LogicalType::Date => write!(f, "Date")?,
            LogicalType::DateTime => write!(f, "DateTime")?,
            LogicalType::TimeStamp(precision, zone) => {
                write!(f, "TimeStamp({precision:?}, {zone:?})")?
            }
            LogicalType::Time(precision) => write!(f, "Time({precision:?})")?,
            LogicalType::Decimal(precision, scale) => {
                write!(f, "Decimal({precision:?}, {scale:?})")?
            }
            LogicalType::Tuple(types) => {
                write!(f, "(")?;
                let mut first = true;
                for ty in types {
                    if !first {
                        write!(f, ", ")?;
                    }
                    first = false;
                    write!(f, "{ty}")?;
                }
                write!(f, ")")?
            }
            LogicalType::Any => write!(f, "Any")?,
        }

        Ok(())
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
pub(crate) mod test {
    use crate::errors::DatabaseError;
    use crate::serdes::ReferenceSerialization;
    use crate::storage::TestTransaction;
    use crate::types::CharLengthUnits;
    use crate::types::LogicalType;
    #[cfg(feature = "time")]
    use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
    #[cfg(feature = "decimal")]
    use rust_decimal::Decimal;
    use std::borrow::Cow;
    use std::io::{Cursor, Seek, SeekFrom};

    #[test]
    #[cfg(feature = "spill")]
    fn fixed_encoded_len_matches_values() -> Result<(), DatabaseError> {
        use crate::execution::spill::SpillCodec;
        use crate::types::value::DataValue;

        for ty in [
            LogicalType::Boolean,
            LogicalType::Tinyint,
            LogicalType::UTinyint,
            LogicalType::Smallint,
            LogicalType::USmallint,
            LogicalType::Integer,
            LogicalType::UInteger,
            LogicalType::Bigint,
            LogicalType::UBigint,
            LogicalType::Float,
            LogicalType::Double,
            LogicalType::Date,
            LogicalType::DateTime,
            LogicalType::Time(Some(3)),
            LogicalType::TimeStamp(Some(6), true),
            #[cfg(feature = "decimal")]
            LogicalType::Decimal(None, None),
        ] {
            assert_eq!(
                ty.fixed_encoded_len(),
                Some(DataValue::init(&ty).encoded_len()?),
                "{ty:?}"
            );
        }
        for ty in [
            LogicalType::SqlNull,
            LogicalType::Varchar(None, CharLengthUnits::Characters),
            LogicalType::Char(2, CharLengthUnits::Octets),
            LogicalType::Varbinary(None),
            LogicalType::Tuple(vec![LogicalType::Integer]),
        ] {
            assert_eq!(ty.fixed_encoded_len(), None);
        }
        Ok(())
    }

    #[test]
    fn test_char_length_units_display() {
        assert_eq!(CharLengthUnits::Characters.to_string(), "CHARACTERS");
        assert_eq!(CharLengthUnits::Octets.to_string(), "OCTETS");
    }

    #[test]
    fn test_logical_type_type_trans() {
        assert_eq!(
            LogicalType::type_trans::<bool>(),
            Some(LogicalType::Boolean)
        );
        assert_eq!(LogicalType::type_trans::<i8>(), Some(LogicalType::Tinyint));
        assert_eq!(
            LogicalType::type_trans::<i16>(),
            Some(LogicalType::Smallint)
        );
        assert_eq!(LogicalType::type_trans::<i32>(), Some(LogicalType::Integer));
        assert_eq!(LogicalType::type_trans::<i64>(), Some(LogicalType::Bigint));
        assert_eq!(LogicalType::type_trans::<u8>(), Some(LogicalType::UTinyint));
        assert_eq!(
            LogicalType::type_trans::<u16>(),
            Some(LogicalType::USmallint)
        );
        assert_eq!(
            LogicalType::type_trans::<u32>(),
            Some(LogicalType::UInteger)
        );
        assert_eq!(LogicalType::type_trans::<u64>(), Some(LogicalType::UBigint));
        assert_eq!(LogicalType::type_trans::<f32>(), Some(LogicalType::Float));
        assert_eq!(LogicalType::type_trans::<f64>(), Some(LogicalType::Double));
        assert_eq!(
            LogicalType::type_trans::<String>(),
            Some(LogicalType::Varchar(None, CharLengthUnits::Characters))
        );
        assert_eq!(
            LogicalType::type_trans::<Vec<u8>>(),
            Some(LogicalType::Varbinary(None))
        );

        #[cfg(feature = "decimal")]
        assert_eq!(
            LogicalType::type_trans::<Decimal>(),
            Some(LogicalType::Decimal(None, None))
        );
        #[cfg(feature = "time")]
        {
            assert_eq!(
                LogicalType::type_trans::<NaiveDate>(),
                Some(LogicalType::Date)
            );
            assert_eq!(
                LogicalType::type_trans::<NaiveDateTime>(),
                Some(LogicalType::DateTime)
            );
            assert_eq!(
                LogicalType::type_trans::<NaiveTime>(),
                Some(LogicalType::Time(Some(0)))
            );
        }
    }

    #[test]
    fn test_logical_type_raw_len() {
        let fixed = vec![
            (LogicalType::SqlNull, Some(0)),
            (LogicalType::Boolean, Some(1)),
            (LogicalType::Tinyint, Some(1)),
            (LogicalType::UTinyint, Some(1)),
            (LogicalType::Smallint, Some(2)),
            (LogicalType::USmallint, Some(2)),
            (LogicalType::Integer, Some(4)),
            (LogicalType::UInteger, Some(4)),
            (LogicalType::Bigint, Some(8)),
            (LogicalType::UBigint, Some(8)),
            (LogicalType::Float, Some(4)),
            (LogicalType::Double, Some(8)),
            (LogicalType::Char(4, CharLengthUnits::Octets), Some(4)),
            (LogicalType::Decimal(None, None), Some(16)),
            (LogicalType::Date, Some(4)),
            (LogicalType::DateTime, Some(8)),
            (LogicalType::Time(None), Some(4)),
            (LogicalType::TimeStamp(None, false), Some(8)),
        ];
        for (ty, len) in fixed {
            assert_eq!(ty.raw_len(), len);
        }

        assert_eq!(
            LogicalType::Char(4, CharLengthUnits::Characters).raw_len(),
            None
        );
        assert_eq!(
            LogicalType::Varchar(Some(4), CharLengthUnits::Octets).raw_len(),
            None
        );
    }

    #[test]
    #[should_panic]
    fn test_logical_type_raw_len_tuple_panics() {
        let _ = LogicalType::Tuple(vec![LogicalType::Integer]).raw_len();
    }

    #[test]
    fn test_logical_type_numeric_helpers() {
        assert_eq!(
            LogicalType::numeric(),
            vec![
                LogicalType::Tinyint,
                LogicalType::UTinyint,
                LogicalType::Smallint,
                LogicalType::USmallint,
                LogicalType::Integer,
                LogicalType::UInteger,
                LogicalType::Bigint,
                LogicalType::UBigint,
                LogicalType::Float,
                LogicalType::Double,
            ]
        );

        for ty in LogicalType::numeric() {
            assert!(ty.is_numeric());
        }
        assert!(LogicalType::Decimal(None, None).is_numeric());
        assert!(!LogicalType::Boolean.is_numeric());
        assert!(LogicalType::Integer.is_signed_numeric());
        assert!(!LogicalType::UInteger.is_signed_numeric());
        assert!(LogicalType::UInteger.is_unsigned_numeric());
        assert!(!LogicalType::Integer.is_unsigned_numeric());
        assert!(LogicalType::Float.is_floating_point_numeric());
        assert!(LogicalType::Double.is_floating_point_numeric());
        assert!(!LogicalType::Bigint.is_floating_point_numeric());
    }

    #[test]
    fn test_logical_type_max_logical_type() -> Result<(), DatabaseError> {
        let integer = LogicalType::Integer;
        assert!(matches!(
            LogicalType::max_logical_type(&integer, &integer)?,
            Cow::Borrowed(LogicalType::Integer)
        ));
        assert_eq!(
            LogicalType::max_logical_type(&LogicalType::SqlNull, &LogicalType::Boolean)?.as_ref(),
            &LogicalType::Boolean
        );
        assert_eq!(
            LogicalType::max_logical_type(&LogicalType::Boolean, &LogicalType::SqlNull)?.as_ref(),
            &LogicalType::Boolean
        );
        assert!(LogicalType::max_logical_type(
            &LogicalType::Tuple(vec![LogicalType::Integer, LogicalType::Bigint]),
            &LogicalType::Tuple(vec![LogicalType::Integer])
        )
        .is_err());
        assert!(LogicalType::max_logical_type(
            &LogicalType::Tuple(vec![LogicalType::Integer]),
            &LogicalType::Tuple(vec![LogicalType::Integer, LogicalType::Bigint])
        )
        .is_err());

        let numeric_cases = vec![
            (
                LogicalType::Integer,
                LogicalType::Bigint,
                LogicalType::Bigint,
            ),
            (
                LogicalType::UInteger,
                LogicalType::Bigint,
                LogicalType::Bigint,
            ),
            (
                LogicalType::UTinyint,
                LogicalType::Smallint,
                LogicalType::Smallint,
            ),
            (
                LogicalType::Decimal(Some(4), Some(1)),
                LogicalType::Decimal(None, Some(2)),
                LogicalType::Decimal(Some(4), Some(2)),
            ),
            (
                LogicalType::Tinyint,
                LogicalType::Tinyint,
                LogicalType::Tinyint,
            ),
            (
                LogicalType::Bigint,
                LogicalType::UInteger,
                LogicalType::Bigint,
            ),
            (
                LogicalType::Integer,
                LogicalType::USmallint,
                LogicalType::Integer,
            ),
            (
                LogicalType::Smallint,
                LogicalType::UTinyint,
                LogicalType::Smallint,
            ),
            (
                LogicalType::Decimal(None, None),
                LogicalType::Decimal(None, None),
                LogicalType::Decimal(None, None),
            ),
            (
                LogicalType::Decimal(None, Some(1)),
                LogicalType::Decimal(None, Some(2)),
                LogicalType::Decimal(None, Some(2)),
            ),
        ];
        for (left, right, expected) in numeric_cases {
            assert_eq!(
                LogicalType::max_logical_type(&left, &right)?.as_ref(),
                &expected
            );
        }
        assert!(matches!(
            LogicalType::max_logical_type(&LogicalType::Bigint, &LogicalType::UBigint),
            Err(DatabaseError::Incomparable(..))
        ));
        assert!(matches!(
            LogicalType::max_logical_type(&LogicalType::Integer, &LogicalType::UInteger),
            Err(DatabaseError::Incomparable(..))
        ));
        assert!(matches!(
            LogicalType::max_logical_type(&LogicalType::Tinyint, &LogicalType::UTinyint),
            Err(DatabaseError::Incomparable(..))
        ));

        assert_eq!(
            LogicalType::combine_numeric_types(&LogicalType::Bigint, &LogicalType::Boolean)?
                .as_ref(),
            &LogicalType::Double
        );
        assert_eq!(
            LogicalType::combine_numeric_types(&LogicalType::Integer, &LogicalType::Boolean)?
                .as_ref(),
            &LogicalType::Bigint
        );
        assert_eq!(
            LogicalType::combine_numeric_types(&LogicalType::Smallint, &LogicalType::Boolean)?
                .as_ref(),
            &LogicalType::Integer
        );
        assert_eq!(
            LogicalType::combine_numeric_types(&LogicalType::Tinyint, &LogicalType::Boolean)?
                .as_ref(),
            &LogicalType::Smallint
        );

        assert_eq!(
            LogicalType::max_logical_type(
                &LogicalType::Char(2, CharLengthUnits::Characters),
                &LogicalType::Varchar(Some(8), CharLengthUnits::Octets)
            )?,
            Cow::Owned(LogicalType::Varchar(None, CharLengthUnits::Characters))
        );
        for numeric in [
            LogicalType::Integer,
            LogicalType::Bigint,
            LogicalType::Double,
        ] {
            for string in [
                LogicalType::Char(2, CharLengthUnits::Characters),
                LogicalType::Varchar(Some(8), CharLengthUnits::Octets),
            ] {
                for (left, right) in [(&numeric, &string), (&string, &numeric)] {
                    assert_eq!(
                        LogicalType::max_logical_type(left, right)?,
                        Cow::Owned(LogicalType::Varchar(None, CharLengthUnits::Characters))
                    );
                }
            }
        }
        #[cfg(feature = "time")]
        {
            assert_eq!(
                LogicalType::max_logical_type(
                    &LogicalType::Date,
                    &LogicalType::Varchar(None, CharLengthUnits::Characters)
                )?,
                Cow::Owned(LogicalType::Date)
            );
            assert_eq!(
                LogicalType::max_logical_type(&LogicalType::Date, &LogicalType::DateTime)?,
                Cow::Owned(LogicalType::DateTime)
            );
            assert_eq!(
                LogicalType::max_logical_type(
                    &LogicalType::DateTime,
                    &LogicalType::Varchar(None, CharLengthUnits::Characters)
                )?,
                Cow::Owned(LogicalType::DateTime)
            );
        }

        assert!(matches!(
            LogicalType::max_logical_type(&LogicalType::Boolean, &LogicalType::Date),
            Err(DatabaseError::Incomparable(..))
        ));

        Ok(())
    }

    #[test]
    fn test_logical_type_can_implicit_cast() {
        let castable = vec![
            (LogicalType::Integer, LogicalType::Integer),
            (LogicalType::SqlNull, LogicalType::Boolean),
            (LogicalType::Tinyint, LogicalType::Smallint),
            (LogicalType::Tinyint, LogicalType::Decimal(None, None)),
            (LogicalType::UTinyint, LogicalType::Integer),
            (LogicalType::UTinyint, LogicalType::Decimal(None, None)),
            (LogicalType::Smallint, LogicalType::Bigint),
            (LogicalType::Smallint, LogicalType::Decimal(None, None)),
            (LogicalType::USmallint, LogicalType::Bigint),
            (LogicalType::USmallint, LogicalType::Decimal(None, None)),
            (LogicalType::Integer, LogicalType::Double),
            (LogicalType::UInteger, LogicalType::Double),
            (LogicalType::Bigint, LogicalType::Decimal(None, None)),
            (LogicalType::UBigint, LogicalType::Decimal(None, None)),
            (LogicalType::Float, LogicalType::Decimal(None, None)),
            (LogicalType::Double, LogicalType::Decimal(None, None)),
            (LogicalType::Date, LogicalType::DateTime),
            (
                LogicalType::Date,
                LogicalType::Char(10, CharLengthUnits::Characters),
            ),
            (
                LogicalType::DateTime,
                LogicalType::Varchar(None, CharLengthUnits::Characters),
            ),
            (LogicalType::TimeStamp(None, false), LogicalType::Date),
            (
                LogicalType::Time(None),
                LogicalType::Char(8, CharLengthUnits::Characters),
            ),
            (
                LogicalType::Char(1, CharLengthUnits::Characters),
                LogicalType::Varchar(None, CharLengthUnits::Characters),
            ),
        ];
        for (from, to) in castable {
            assert!(LogicalType::can_implicit_cast(&from, &to), "{from} -> {to}");
        }

        let not_castable = vec![
            (LogicalType::Boolean, LogicalType::Integer),
            (LogicalType::Tinyint, LogicalType::UTinyint),
            (LogicalType::UTinyint, LogicalType::Tinyint),
            (LogicalType::Smallint, LogicalType::USmallint),
            (LogicalType::USmallint, LogicalType::Smallint),
            (
                LogicalType::Char(5, CharLengthUnits::Characters),
                LogicalType::Varchar(Some(3), CharLengthUnits::Characters),
            ),
            (
                LogicalType::Varchar(None, CharLengthUnits::Characters),
                LogicalType::Integer,
            ),
            (LogicalType::Decimal(None, None), LogicalType::Double),
            (
                LogicalType::Tuple(vec![LogicalType::Integer]),
                LogicalType::Integer,
            ),
        ];
        for (from, to) in not_castable {
            assert!(
                !LogicalType::can_implicit_cast(&from, &to),
                "{from} -> {to}"
            );
        }
    }

    #[test]
    fn test_logical_type_display() {
        let cases = vec![
            (LogicalType::SqlNull, "SqlNull"),
            (LogicalType::Boolean, "Boolean"),
            (LogicalType::Tinyint, "Tinyint"),
            (LogicalType::UTinyint, "UTinyint"),
            (LogicalType::Smallint, "Smallint"),
            (LogicalType::USmallint, "USmallint"),
            (LogicalType::Integer, "Integer"),
            (LogicalType::UInteger, "UInteger"),
            (LogicalType::Bigint, "Bigint"),
            (LogicalType::UBigint, "UBigint"),
            (LogicalType::Float, "Float"),
            (LogicalType::Double, "Double"),
            (
                LogicalType::Char(4, CharLengthUnits::Characters),
                "Char(4, CHARACTERS)",
            ),
            (
                LogicalType::Varchar(Some(4), CharLengthUnits::Octets),
                "Varchar(Some(4), OCTETS)",
            ),
            (LogicalType::Date, "Date"),
            (LogicalType::DateTime, "DateTime"),
            (
                LogicalType::TimeStamp(Some(3), true),
                "TimeStamp(Some(3), true)",
            ),
            (LogicalType::Time(Some(3)), "Time(Some(3))"),
            (
                LogicalType::Decimal(Some(4), Some(2)),
                "Decimal(Some(4), Some(2))",
            ),
            (
                LogicalType::Tuple(vec![
                    LogicalType::Integer,
                    LogicalType::Varchar(None, CharLengthUnits::Characters),
                ]),
                "(Integer, Varchar(None, CHARACTERS))",
            ),
        ];

        for (ty, expected) in cases {
            assert_eq!(ty.to_string(), expected);
        }
    }

    #[test]
    fn test_logic_type_serialization() -> Result<(), DatabaseError> {
        fn fn_assert(
            cursor: &mut Cursor<Vec<u8>>,
            logical_type: LogicalType,
        ) -> Result<(), DatabaseError> {
            let mut arena = crate::planner::TableArena::default();
            logical_type.encode(cursor, false, &arena)?;

            cursor.seek(SeekFrom::Start(0))?;
            assert_eq!(
                LogicalType::decode::<TestTransaction, _, _>(cursor, None, &mut arena,)?,
                logical_type
            );
            cursor.seek(SeekFrom::Start(0))?;

            Ok(())
        }

        let mut cursor = Cursor::new(Vec::new());

        fn_assert(&mut cursor, LogicalType::SqlNull)?;
        fn_assert(&mut cursor, LogicalType::Boolean)?;
        fn_assert(&mut cursor, LogicalType::Tinyint)?;
        fn_assert(&mut cursor, LogicalType::UTinyint)?;
        fn_assert(&mut cursor, LogicalType::Smallint)?;
        fn_assert(&mut cursor, LogicalType::USmallint)?;
        fn_assert(&mut cursor, LogicalType::Integer)?;
        fn_assert(&mut cursor, LogicalType::UInteger)?;
        fn_assert(&mut cursor, LogicalType::Bigint)?;
        fn_assert(&mut cursor, LogicalType::UBigint)?;
        fn_assert(&mut cursor, LogicalType::Float)?;
        fn_assert(&mut cursor, LogicalType::Double)?;
        fn_assert(
            &mut cursor,
            LogicalType::Char(42, CharLengthUnits::Characters),
        )?;
        fn_assert(&mut cursor, LogicalType::Char(42, CharLengthUnits::Octets))?;
        fn_assert(
            &mut cursor,
            LogicalType::Varchar(Some(42), CharLengthUnits::Characters),
        )?;
        fn_assert(
            &mut cursor,
            LogicalType::Varchar(None, CharLengthUnits::Characters),
        )?;
        fn_assert(
            &mut cursor,
            LogicalType::Varchar(Some(42), CharLengthUnits::Octets),
        )?;
        fn_assert(
            &mut cursor,
            LogicalType::Varchar(None, CharLengthUnits::Octets),
        )?;
        fn_assert(&mut cursor, LogicalType::Varbinary(Some(8)))?;
        fn_assert(&mut cursor, LogicalType::Varbinary(None))?;
        fn_assert(&mut cursor, LogicalType::Date)?;
        fn_assert(&mut cursor, LogicalType::DateTime)?;
        fn_assert(&mut cursor, LogicalType::Time(Some(3)))?;
        fn_assert(&mut cursor, LogicalType::Time(None))?;
        fn_assert(&mut cursor, LogicalType::TimeStamp(Some(3), true))?;
        fn_assert(&mut cursor, LogicalType::TimeStamp(Some(3), false))?;
        fn_assert(&mut cursor, LogicalType::TimeStamp(None, true))?;
        fn_assert(&mut cursor, LogicalType::TimeStamp(None, false))?;
        fn_assert(&mut cursor, LogicalType::Decimal(Some(4), Some(2)))?;
        fn_assert(&mut cursor, LogicalType::Decimal(Some(4), None))?;
        fn_assert(&mut cursor, LogicalType::Decimal(None, Some(2)))?;
        fn_assert(&mut cursor, LogicalType::Decimal(None, None))?;
        fn_assert(&mut cursor, LogicalType::Tuple(vec![LogicalType::Integer]))?;

        Ok(())
    }
}
// GRCOV_EXCL_STOP
