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
use crate::types::{CharLengthUnits, LogicalType};
#[cfg(feature = "time")]
use sqlparser::ast::TimezoneInfo;
use sqlparser::ast::{BinaryLength, CharacterLength, DataType, ExactNumberInfo};
use std::cmp;

fn char_length(
    length: Option<CharacterLength>,
    max_name: &str,
) -> Result<(Option<u64>, CharLengthUnits), DatabaseError> {
    match length {
        None => Ok((None, CharLengthUnits::Characters)),
        Some(CharacterLength::IntegerLength { length, unit }) => Ok((
            Some(length),
            match unit {
                Some(sqlparser::ast::CharLengthUnits::Octets) => CharLengthUnits::Octets,
                _ => CharLengthUnits::Characters,
            },
        )),
        Some(CharacterLength::Max) => Err(DatabaseError::UnsupportedStmt(format!(
            "{max_name}(MAX) is not supported"
        ))),
    }
}

#[cfg(feature = "time")]
fn timestamp_precision(precision: u64) -> Result<u64, DatabaseError> {
    if precision > 9 {
        return Err(DatabaseError::UnsupportedStmt(
            "timestamp's precision must be at most 9".to_string(),
        ));
    }
    Ok(precision)
}

#[cfg(not(feature = "time"))]
fn time_feature() -> Result<LogicalType, DatabaseError> {
    Err(DatabaseError::UnsupportedStmt(
        "time types require the `time` feature".to_string(),
    ))
}

/// The built-in mapping of a sqlparser data type.
pub(crate) fn logical_type(data_type: DataType) -> Result<LogicalType, DatabaseError> {
    Ok(match data_type {
        DataType::Char(length) | DataType::Character(length) => {
            let (len, unit) = char_length(length, "CHAR")?;
            LogicalType::Char(cmp::max(len.unwrap_or(1), 1) as u32, unit)
        }
        DataType::CharVarying(length)
        | DataType::CharacterVarying(length)
        | DataType::Varchar(length)
        | DataType::Nvarchar(length) => {
            let (len, unit) = match length {
                Some(CharacterLength::Max) => (None, CharLengthUnits::Characters),
                length => char_length(length, "VARCHAR")?,
            };
            LogicalType::Varchar(len.map(|len| len as u32), unit)
        }
        DataType::Varbinary(length) => LogicalType::Varbinary(match length {
            Some(BinaryLength::IntegerLength { length }) => Some(u32::try_from(length)?),
            None | Some(BinaryLength::Max) => None,
        }),
        DataType::Blob(length) | DataType::Bytes(length) => {
            LogicalType::Varbinary(length.map(u32::try_from).transpose()?)
        }
        DataType::Bytea | DataType::TinyBlob | DataType::MediumBlob | DataType::LongBlob => {
            LogicalType::Varbinary(None)
        }
        DataType::String(_)
        | DataType::Text
        | DataType::TinyText
        | DataType::MediumText
        | DataType::LongText => LogicalType::Varchar(None, CharLengthUnits::Characters),
        DataType::Float(_) | DataType::Float4 | DataType::Float32 | DataType::Real => {
            LogicalType::Float
        }
        DataType::Double(_) | DataType::DoublePrecision | DataType::Float8 | DataType::Float64 => {
            LogicalType::Double
        }
        DataType::TinyInt(_) => LogicalType::Tinyint,
        DataType::TinyIntUnsigned(_) | DataType::UTinyInt => LogicalType::UTinyint,
        DataType::SmallInt(_) | DataType::Int2(_) => LogicalType::Smallint,
        DataType::SmallIntUnsigned(_) | DataType::Int2Unsigned(_) | DataType::USmallInt => {
            LogicalType::USmallint
        }
        DataType::Int(_)
        | DataType::Integer(_)
        | DataType::Int4(_)
        | DataType::Int32
        | DataType::MediumInt(_) => LogicalType::Integer,
        DataType::IntUnsigned(_)
        | DataType::MediumIntUnsigned(_)
        | DataType::IntegerUnsigned(_)
        | DataType::Int4Unsigned(_)
        | DataType::Unsigned
        | DataType::UnsignedInteger
        | DataType::UInt32 => LogicalType::UInteger,
        DataType::BigInt(_) | DataType::Int8(_) | DataType::Int64 => LogicalType::Bigint,
        DataType::BigIntUnsigned(_)
        | DataType::Int8Unsigned(_)
        | DataType::UBigInt
        | DataType::UInt64 => LogicalType::UBigint,
        DataType::Boolean | DataType::Bool => LogicalType::Boolean,
        #[cfg(feature = "time")]
        DataType::Date => LogicalType::Date,
        // A DATETIME has no fractional seconds, so DATETIME(p) with p > 0 is the zoneless
        // TIMESTAMP(p), which keeps p digits.
        #[cfg(feature = "time")]
        DataType::Datetime(None | Some(0)) => LogicalType::DateTime,
        #[cfg(feature = "time")]
        DataType::Datetime(Some(precision)) => {
            LogicalType::TimeStamp(Some(timestamp_precision(precision)?), false)
        }
        #[cfg(feature = "time")]
        DataType::Time(precision, info) => {
            // A TIME is packed into 32 bits, which holds at most 4 fractional digits.
            if !matches!(precision, Some(0..=4) | None) {
                return Err(DatabaseError::UnsupportedStmt(
                    "time's precision must be at most 4".to_string(),
                ));
            }
            if !matches!(info, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) {
                return Err(DatabaseError::UnsupportedStmt(
                    "time's zone is not supported".to_string(),
                ));
            }
            LogicalType::Time(precision)
        }
        #[cfg(feature = "time")]
        DataType::Timestamp(precision, info) => {
            let precision = precision.map(timestamp_precision).transpose()?;
            let zone = matches!(info, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz);
            LogicalType::TimeStamp(precision, zone)
        }
        #[cfg(not(feature = "time"))]
        DataType::Date | DataType::Datetime(_) | DataType::Time(..) | DataType::Timestamp(..) => {
            return time_feature()
        }
        DataType::Decimal(info)
        | DataType::DecimalUnsigned(info)
        | DataType::Dec(info)
        | DataType::DecUnsigned(info)
        | DataType::Numeric(info) => decimal(info)?,
        other => {
            return Err(DatabaseError::UnsupportedStmt(format!(
                "unsupported data type: {other}"
            )))
        }
    })
}

#[cfg(feature = "decimal")]
fn decimal(info: ExactNumberInfo) -> Result<LogicalType, DatabaseError> {
    Ok(match info {
        ExactNumberInfo::None => LogicalType::Decimal(None, None),
        ExactNumberInfo::Precision(p) => LogicalType::Decimal(Some(p as u8), None),
        ExactNumberInfo::PrecisionAndScale(p, s) => {
            LogicalType::Decimal(Some(p as u8), Some(s as u8))
        }
    })
}

#[cfg(not(feature = "decimal"))]
fn decimal(_: ExactNumberInfo) -> Result<LogicalType, DatabaseError> {
    Err(DatabaseError::UnsupportedStmt(
        "DECIMAL requires the `decimal` feature".to_string(),
    ))
}

// GRCOV_EXCL_START
#[cfg(test)]
mod tests {
    use super::logical_type;
    use crate::errors::DatabaseError;
    use crate::types::{CharLengthUnits, LogicalType};
    #[cfg(feature = "decimal")]
    use sqlparser::ast::ExactNumberInfo;
    #[cfg(feature = "time")]
    use sqlparser::ast::TimezoneInfo;
    use sqlparser::ast::{CharacterLength, DataType};

    #[test]
    fn maps_unsigned_widths_and_validates_precision() -> Result<(), DatabaseError> {
        for (sql, expected) in [
            (DataType::TinyIntUnsigned(None), LogicalType::UTinyint),
            (DataType::SmallIntUnsigned(None), LogicalType::USmallint),
            (DataType::UnsignedInteger, LogicalType::UInteger),
            (DataType::UInt64, LogicalType::UBigint),
        ] {
            assert_eq!(logical_type(sql)?, expected);
        }
        assert_eq!(
            logical_type(DataType::Varchar(Some(CharacterLength::Max)))?,
            LogicalType::Varchar(None, CharLengthUnits::Characters)
        );
        assert!(matches!(
            logical_type(DataType::Char(Some(CharacterLength::Max))),
            Err(DatabaseError::UnsupportedStmt(_))
        ));
        for (sql, expected) in [
            (DataType::Bool, LogicalType::Boolean),
            (DataType::MediumInt(Some(8)), LogicalType::Integer),
            (DataType::MediumIntUnsigned(None), LogicalType::UInteger),
            (
                DataType::TinyText,
                LogicalType::Varchar(None, CharLengthUnits::Characters),
            ),
            (
                DataType::MediumText,
                LogicalType::Varchar(None, CharLengthUnits::Characters),
            ),
            (
                DataType::LongText,
                LogicalType::Varchar(None, CharLengthUnits::Characters),
            ),
            (DataType::TinyBlob, LogicalType::Varbinary(None)),
            (DataType::MediumBlob, LogicalType::Varbinary(None)),
            (DataType::LongBlob, LogicalType::Varbinary(None)),
            (
                DataType::Nvarchar(Some(CharacterLength::Max)),
                LogicalType::Varchar(None, CharLengthUnits::Characters),
            ),
        ] {
            assert_eq!(logical_type(sql)?, expected);
        }
        #[cfg(feature = "time")]
        {
            assert_eq!(
                logical_type(DataType::Time(Some(4), TimezoneInfo::None))?,
                LogicalType::Time(Some(4))
            );
            assert_eq!(
                logical_type(DataType::Timestamp(Some(6), TimezoneInfo::WithTimeZone))?,
                LogicalType::TimeStamp(Some(6), true)
            );
            for (sql, expected) in [
                (
                    DataType::Time(Some(2), TimezoneInfo::WithoutTimeZone),
                    LogicalType::Time(Some(2)),
                ),
                (DataType::Datetime(None), LogicalType::DateTime),
                (DataType::Datetime(Some(0)), LogicalType::DateTime),
                (
                    DataType::Datetime(Some(6)),
                    LogicalType::TimeStamp(Some(6), false),
                ),
                (
                    DataType::Timestamp(Some(0), TimezoneInfo::None),
                    LogicalType::TimeStamp(Some(0), false),
                ),
                (
                    DataType::Timestamp(Some(2), TimezoneInfo::None),
                    LogicalType::TimeStamp(Some(2), false),
                ),
                (
                    DataType::Timestamp(Some(9), TimezoneInfo::Tz),
                    LogicalType::TimeStamp(Some(9), true),
                ),
                (
                    DataType::Timestamp(None, TimezoneInfo::WithoutTimeZone),
                    LogicalType::TimeStamp(None, false),
                ),
            ] {
                assert_eq!(logical_type(sql)?, expected);
            }
            for sql in [
                DataType::Time(Some(5), TimezoneInfo::None),
                DataType::Time(None, TimezoneInfo::WithTimeZone),
                DataType::Time(None, TimezoneInfo::Tz),
                DataType::Timestamp(Some(10), TimezoneInfo::None),
                DataType::Datetime(Some(10)),
            ] {
                assert!(matches!(
                    logical_type(sql),
                    Err(DatabaseError::UnsupportedStmt(_))
                ));
            }
        }
        #[cfg(feature = "decimal")]
        {
            assert_eq!(
                logical_type(DataType::Numeric(ExactNumberInfo::Precision(12)))?,
                LogicalType::Decimal(Some(12), None)
            );
            assert_eq!(
                logical_type(DataType::Dec(ExactNumberInfo::PrecisionAndScale(12, 3)))?,
                LogicalType::Decimal(Some(12), Some(3))
            );
        }
        Ok(())
    }
}
// GRCOV_EXCL_STOP
