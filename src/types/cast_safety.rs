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

//! What a cast keeps of its values, for rewrites that move a cast from one side of a
//! comparison to the other, e.g. `CAST(c AS DOUBLE) = 1.5` into a range on `c`.

use crate::errors::DatabaseError;
use crate::types::value::DataValue;
use crate::types::LogicalType;
use std::cmp::Ordering;
use std::collections::Bound;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastSafety {
    /// Same type; values are unchanged.
    Identity,
    /// Every value converts, distinct values stay distinct and keep their order, e.g.
    /// INT -> BIGINT, INT -> DOUBLE.
    Lossless,
    /// Distinct values stay distinct but lose their order, e.g. INT -> VARCHAR
    /// (`10 > 9`, but `'10' < '9'`).
    Injective,
    /// Every value converts and the order is kept, but values may merge, e.g.
    /// BIGINT -> DOUBLE (values beyond 2^53).
    Monotonic,
    /// No guarantee, e.g. VARCHAR -> INT (`'01'` and `'1'` merge).
    Lossy,
}

impl CastSafety {
    /// Whether `CAST(x) = CAST(y)` implies `x = y`.
    pub fn is_injective(self) -> bool {
        matches!(self, Self::Identity | Self::Lossless | Self::Injective)
    }

    /// Whether `x < y` implies `CAST(x) <= CAST(y)`.
    pub fn preserves_order(self) -> bool {
        matches!(self, Self::Identity | Self::Lossless | Self::Monotonic)
    }
}

/// Where a value lands after a cast, relative to the value before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastFit {
    Exact,
    Below,
    Above,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CastBounds {
    /// The values `x` with `CAST(x) >= value` lie above (or at, if included) this bound.
    pub ge: Bound<DataValue>,
    /// The values `x` with `CAST(x) <= value` lie below (or at, if included) this bound.
    pub le: Bound<DataValue>,
}

impl LogicalType {
    pub fn cast_safety(&self, to: &LogicalType) -> CastSafety {
        use LogicalType::*;

        if self == to {
            return CastSafety::Identity;
        }
        let lossless = match (self, to) {
            (SqlNull, _)
            | (Float, Double)
            | (Decimal(..), Decimal(..))
            | (Date, DateTime)
            // CHAR does not keep trailing spaces, so any string fits an unbounded VARCHAR.
            | (Char(..) | Varchar(..), Varchar(None, _)) => true,
            // For integers, implicit casts are exactly the widening ones.
            (from, to) if from.is_integer() && to.is_integer() => {
                LogicalType::can_implicit_cast(from, to)
            }
            (from, Decimal(..)) => from.is_integer(),
            // Integers that fit the mantissa.
            (Tinyint | UTinyint | Smallint | USmallint, Float)
            | (Tinyint | UTinyint | Smallint | USmallint | Integer | UInteger, Double) => true,
            // Integers that do not, rounded to the nearest float.
            (Integer | UInteger | Bigint | UBigint, Float) | (Bigint | UBigint, Double) => {
                return CastSafety::Monotonic
            }
            (from, Varchar(None, _)) if from.is_integer() => return CastSafety::Injective,
            _ => false,
        };
        if lossless {
            CastSafety::Lossless
        } else {
            CastSafety::Lossy
        }
    }

    pub(crate) fn is_integer(&self) -> bool {
        self.is_signed_numeric() || self.is_unsigned_numeric()
    }

    fn integer_range(&self) -> Option<(i128, i128)> {
        Some(match self {
            LogicalType::Tinyint => (i8::MIN.into(), i8::MAX.into()),
            LogicalType::UTinyint => (u8::MIN.into(), u8::MAX.into()),
            LogicalType::Smallint => (i16::MIN.into(), i16::MAX.into()),
            LogicalType::USmallint => (u16::MIN.into(), u16::MAX.into()),
            LogicalType::Integer => (i32::MIN.into(), i32::MAX.into()),
            LogicalType::UInteger => (u32::MIN.into(), u32::MAX.into()),
            LogicalType::Bigint => (i64::MIN.into(), i64::MAX.into()),
            LogicalType::UBigint => (u64::MIN.into(), u64::MAX.into()),
            _ => return None,
        })
    }

    /// `value`, within [`integer_range`](Self::integer_range), as a value of this type.
    fn integer_value(&self, value: i128) -> DataValue {
        match self {
            LogicalType::Tinyint => DataValue::Int8(value as i8),
            LogicalType::UTinyint => DataValue::UInt8(value as u8),
            LogicalType::Smallint => DataValue::Int16(value as i16),
            LogicalType::USmallint => DataValue::UInt16(value as u16),
            LogicalType::Integer => DataValue::Int32(value as i32),
            LogicalType::UInteger => DataValue::UInt32(value as u32),
            LogicalType::Bigint => DataValue::Int64(value as i64),
            _ => DataValue::UInt64(value as u64),
        }
    }
}

impl DataValue {
    /// Casts `self` to `domain`, where the predicate compares it, then to `to`, and reports
    /// where the result lands cast back to `domain`.
    pub fn cast_fit(
        self,
        to: &LogicalType,
        domain: &LogicalType,
    ) -> Result<(DataValue, CastFit), DatabaseError> {
        let value = self.cast(domain)?;
        // NaN, the greatest float, casts to 0 for an integer.
        if value.is_nan() && to.is_integer() {
            return Err(DatabaseError::InvalidValue(format!(
                "NaN does not cast to {to}"
            )));
        }
        let fitted = value.clone().cast(to)?;
        let fit = match value.partial_cmp(&fitted.clone().cast(domain)?) {
            Some(Ordering::Equal) => CastFit::Exact,
            Some(Ordering::Greater) => CastFit::Below,
            Some(Ordering::Less) => CastFit::Above,
            None => {
                return Err(DatabaseError::InvalidValue(format!(
                    "{value} is not comparable after a cast to {to}"
                )))
            }
        };
        Ok((fitted, fit))
    }

    pub fn cast_saturating(self, to: &LogicalType) -> Result<DataValue, DatabaseError> {
        let Some((min, max)) = to
            .integer_range()
            .filter(|_| self.logical_type().is_numeric())
        else {
            return self.cast(to);
        };
        if self.is_nan() {
            return Ok(to.integer_value(max));
        }
        let zero = DataValue::Int8(0).cast(&self.logical_type())?;
        let above_zero = self.partial_cmp(&zero) == Some(Ordering::Greater);
        // A numeric cast to an integer fails only out of its range.
        Ok(self
            .cast(to)
            .unwrap_or_else(|_| to.integer_value(if above_zero { max } else { min })))
    }

    fn is_nan(&self) -> bool {
        match self {
            DataValue::Float32(value) => value.is_nan(),
            DataValue::Float64(value) => value.is_nan(),
            _ => false,
        }
    }

    pub fn cast_bounds(
        self,
        to: &LogicalType,
        domain: &LogicalType,
    ) -> Result<CastBounds, DatabaseError> {
        let safety = to.cast_safety(domain);
        if !safety.preserves_order() {
            return Err(DatabaseError::InvalidValue(format!(
                "{to} does not keep its order in {domain}"
            )));
        }
        let value = self.cast(domain)?;
        if safety.is_injective() {
            match value.clone().cast_fit(to, domain) {
                Ok((fitted, fit)) => {
                    let (ge, le) = match fit {
                        CastFit::Exact => {
                            (Bound::Included(fitted.clone()), Bound::Included(fitted))
                        }
                        CastFit::Below => {
                            (Bound::Excluded(fitted.clone()), Bound::Included(fitted))
                        }
                        CastFit::Above => {
                            (Bound::Included(fitted.clone()), Bound::Excluded(fitted))
                        }
                    };
                    return Ok(CastBounds { ge, le });
                }
                // Out of an integer `to` or NaN: searched for below.
                Err(_) if to.is_integer() => (),
                Err(err) => return Err(err),
            }
        }
        let Some((min, max)) = to.integer_range() else {
            return Err(DatabaseError::InvalidValue(format!(
                "{to} values may merge in {domain}"
            )));
        };
        // E.g. BIGINT x in DOUBLE, `value` 2^53 (2^53 + 1 rounds to 2^53):
        //   x                2^53 - 1   2^53   2^53 + 1   2^53 + 2
        //   CAST(x) vs value <          =      =          >
        // `first(false)` is 2^53, `first(true)` 2^53 + 2, so `ge` 2^53 and `le` 2^53 + 1.
        let first = |strict: bool| {
            let past = |integer: i128| {
                let cast = to.integer_value(integer).cast(domain)?;
                Ok::<_, DatabaseError>(match cast.partial_cmp(&value) {
                    Some(Ordering::Greater) => true,
                    Some(Ordering::Equal) => !strict,
                    _ => false,
                })
            };
            if !past(max)? {
                return Ok(None);
            }
            let (mut low, mut high) = (min, max);
            while low < high {
                let middle = low + (high - low) / 2;
                if past(middle)? {
                    high = middle;
                } else {
                    low = middle + 1;
                }
            }
            Ok::<_, DatabaseError>(Some(low))
        };
        let ge = match first(false)? {
            Some(integer) => Bound::Included(to.integer_value(integer)),
            None => Bound::Excluded(to.integer_value(max)),
        };
        let le = match first(true)? {
            Some(integer) if integer > min => Bound::Included(to.integer_value(integer - 1)),
            Some(_) => Bound::Excluded(to.integer_value(min)),
            None => Bound::Included(to.integer_value(max)),
        };
        Ok(CastBounds { ge, le })
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
mod test {
    use super::{CastBounds, CastFit, CastSafety};
    use crate::errors::DatabaseError;
    use crate::types::value::DataValue;
    use crate::types::{CharLengthUnits, LogicalType};
    use std::collections::Bound;

    #[test]
    fn cast_safety_and_fit() -> Result<(), DatabaseError> {
        use LogicalType::*;

        let varchar = Varchar(None, CharLengthUnits::Characters);
        for (from, to, expected) in [
            (Integer, Integer, CastSafety::Identity),
            (Tinyint, Bigint, CastSafety::Lossless),
            (Integer, Double, CastSafety::Lossless),
            (Bigint, Double, CastSafety::Monotonic),
            (Integer, Float, CastSafety::Monotonic),
            (Bigint, Integer, CastSafety::Lossy),
            (Integer, varchar.clone(), CastSafety::Injective),
            (varchar.clone(), Integer, CastSafety::Lossy),
            (
                Char(4, CharLengthUnits::Characters),
                varchar.clone(),
                CastSafety::Lossless,
            ),
        ] {
            assert_eq!(from.cast_safety(&to), expected, "{from} -> {to}");
        }

        let double = |value: f64| DataValue::from(value);
        for (value, to, domain, expected) in [
            (
                double(1.0),
                Integer,
                Double,
                (DataValue::Int32(1), CastFit::Exact),
            ),
            (
                double(1.5),
                Integer,
                Double,
                (DataValue::Int32(1), CastFit::Below),
            ),
            (
                double(-1.5),
                Integer,
                Double,
                (DataValue::Int32(-1), CastFit::Above),
            ),
            (
                DataValue::from("01".to_string()),
                Integer,
                varchar.clone(),
                (DataValue::Int32(1), CastFit::Above),
            ),
        ] {
            assert_eq!(
                value.clone().cast_fit(&to, &domain)?,
                expected,
                "{value} -> {to}"
            );
        }
        assert!(double(1e10).cast_fit(&Integer, &Double).is_err());
        assert!(double(f64::NAN).cast_fit(&Integer, &Double).is_err());

        for (value, expected) in [
            (double(1.5), DataValue::Int32(1)),
            (double(1e10), DataValue::Int32(i32::MAX)),
            (double(-1e10), DataValue::Int32(i32::MIN)),
            (double(f64::NAN), DataValue::Int32(i32::MAX)),
            (DataValue::Int64(-(1 << 40)), DataValue::Int32(i32::MIN)),
        ] {
            assert_eq!(
                value.clone().cast_saturating(&Integer)?,
                expected,
                "{value}"
            );
        }
        assert_eq!(
            DataValue::Int64(-1).cast_saturating(&UInteger)?,
            DataValue::UInt32(0)
        );
        Ok(())
    }

    #[test]
    fn cast_bounds_bound_the_values_comparing_at_least_or_at_most() -> Result<(), DatabaseError> {
        use LogicalType::*;

        let double = |value: f64| DataValue::from(value);
        let (int, bigint) = (DataValue::Int32, DataValue::Int64);
        let bounds = |ge, le| CastBounds { ge, le };
        let two_53 = 1_i64 << 53;
        for (value, to, expected) in [
            (
                double(1.5),
                Integer,
                bounds(Bound::Excluded(int(1)), Bound::Included(int(1))),
            ),
            // Out of range or NaN, the greatest float: searched for.
            (
                double(1e10),
                Integer,
                bounds(
                    Bound::Excluded(int(i32::MAX)),
                    Bound::Included(int(i32::MAX)),
                ),
            ),
            (
                double(f64::NAN),
                Integer,
                bounds(
                    Bound::Excluded(int(i32::MAX)),
                    Bound::Included(int(i32::MAX)),
                ),
            ),
            // BIGINT values merge in DOUBLE: 2^53 + 1 rounds to 2^53.
            (
                double(1.5),
                Bigint,
                bounds(Bound::Included(bigint(2)), Bound::Included(bigint(1))),
            ),
            (
                double(two_53 as f64),
                Bigint,
                bounds(
                    Bound::Included(bigint(two_53)),
                    Bound::Included(bigint(two_53 + 1)),
                ),
            ),
        ] {
            assert_eq!(
                value.clone().cast_bounds(&to, &Double)?,
                expected,
                "{value} -> {to}"
            );
        }
        // Text does not keep the order of integers.
        let varchar = Varchar(None, CharLengthUnits::Characters);
        assert!(DataValue::from("1".to_string())
            .cast_bounds(&Integer, &varchar)
            .is_err());
        Ok(())
    }
}
// GRCOV_EXCL_STOP
