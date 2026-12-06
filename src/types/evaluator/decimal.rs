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
use crate::types::evaluator::cast::{to_char, to_varbinary, to_varchar};
use crate::types::evaluator::DataValue;
use crate::types::CharLengthUnits;
use ordered_float::OrderedFloat;
use rust_decimal::prelude::ToPrimitive;
use std::hint;

macro_rules! decimal_binary {
    ($name:ident, $body:expr) => {
        pub fn $name(left: &DataValue, right: &DataValue) -> Result<DataValue, DatabaseError> {
            Ok(match (left, right) {
                (DataValue::Decimal(v1), DataValue::Decimal(v2)) => $body(v1, v2),
                (DataValue::Decimal(_), DataValue::Null)
                | (DataValue::Null, DataValue::Decimal(_))
                | (DataValue::Null, DataValue::Null) => DataValue::Null,
                _ => unsafe { hint::unreachable_unchecked() },
            })
        }
    };
}

decimal_binary!(
    decimal_plus_binary_eval,
    |v1: &rust_decimal::Decimal, v2: &rust_decimal::Decimal| DataValue::Decimal(v1 + v2)
);
decimal_binary!(
    decimal_minus_binary_eval,
    |v1: &rust_decimal::Decimal, v2: &rust_decimal::Decimal| DataValue::Decimal(v1 - v2)
);

crate::define_cast_evaluator!(decimal_to_float_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::Float32(OrderedFloat(value.to_f32().ok_or_else(|| {
        crate::types::evaluator::cast::cast_fail(
            crate::types::LogicalType::Decimal(None, None),
            crate::types::LogicalType::Float,
        )
    })?)))
});
crate::define_cast_evaluator!(decimal_to_double_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::Float64(OrderedFloat(value.to_f64().ok_or_else(|| {
        crate::types::evaluator::cast::cast_fail(
            crate::types::LogicalType::Decimal(None, None),
            crate::types::LogicalType::Double,
        )
    })?)))
});
crate::define_cast_evaluator!(decimal_to_decimal_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::Decimal(value))
});
crate::define_cast_evaluator!(
    decimal_to_char_cast_eval {
        len: u32,
        unit: CharLengthUnits
    },
    DataValue::Decimal(value) => |this| to_char(value.to_string(), this.len, this.unit)
);
crate::define_cast_evaluator!(
    decimal_to_varchar_cast_eval {
        len: Option<u32>,
        unit: CharLengthUnits
    },
    DataValue::Decimal(value) => |this| to_varchar(value.to_string(), this.len, this.unit)
);
crate::define_cast_evaluator!(
    decimal_to_varbinary_cast_eval { len: Option<u32> },
    DataValue::Decimal(value) => |this| to_varbinary(value.to_string().into_bytes(), this.len)
);
crate::define_cast_evaluator!(decimal_to_tinyint_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::Int8(crate::decimal_to_int_cast!(value, i8)))
});
crate::define_cast_evaluator!(decimal_to_smallint_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::Int16(crate::decimal_to_int_cast!(value, i16)))
});
crate::define_cast_evaluator!(decimal_to_integer_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::Int32(crate::decimal_to_int_cast!(value, i32)))
});
crate::define_cast_evaluator!(decimal_to_bigint_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::Int64(crate::decimal_to_int_cast!(value, i64)))
});
crate::define_cast_evaluator!(decimal_to_utinyint_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::UInt8(crate::decimal_to_int_cast!(value, u8)))
});
crate::define_cast_evaluator!(decimal_to_usmallint_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::UInt16(crate::decimal_to_int_cast!(value, u16)))
});
crate::define_cast_evaluator!(decimal_to_uinteger_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::UInt32(crate::decimal_to_int_cast!(value, u32)))
});
crate::define_cast_evaluator!(decimal_to_ubigint_cast_eval, DataValue::Decimal(value) => {
    Ok(DataValue::UInt64(crate::decimal_to_int_cast!(value, u64)))
});
decimal_binary!(
    decimal_multiply_binary_eval,
    |v1: &rust_decimal::Decimal, v2: &rust_decimal::Decimal| DataValue::Decimal(v1 * v2)
);
pub fn decimal_divide_binary_eval(
    left: &DataValue,
    right: &DataValue,
) -> Result<DataValue, DatabaseError> {
    Ok(match (left, right) {
        (DataValue::Decimal(_), DataValue::Decimal(v2)) if v2.is_zero() => {
            crate::diagnostics::division_by_zero()?;
            DataValue::Null
        }
        (DataValue::Decimal(v1), DataValue::Decimal(v2)) => {
            DataValue::Decimal(v1.checked_div(*v2).ok_or(DatabaseError::OverFlow)?)
        }
        (DataValue::Decimal(_), DataValue::Null)
        | (DataValue::Null, DataValue::Decimal(_))
        | (DataValue::Null, DataValue::Null) => DataValue::Null,
        _ => unsafe { hint::unreachable_unchecked() },
    })
}
decimal_binary!(
    decimal_gt_binary_eval,
    |v1: &rust_decimal::Decimal, v2: &rust_decimal::Decimal| DataValue::Boolean(v1 > v2)
);
decimal_binary!(
    decimal_gt_eq_binary_eval,
    |v1: &rust_decimal::Decimal, v2: &rust_decimal::Decimal| DataValue::Boolean(v1 >= v2)
);
decimal_binary!(
    decimal_lt_binary_eval,
    |v1: &rust_decimal::Decimal, v2: &rust_decimal::Decimal| DataValue::Boolean(v1 < v2)
);
decimal_binary!(
    decimal_lt_eq_binary_eval,
    |v1: &rust_decimal::Decimal, v2: &rust_decimal::Decimal| DataValue::Boolean(v1 <= v2)
);
decimal_binary!(
    decimal_eq_binary_eval,
    |v1: &rust_decimal::Decimal, v2: &rust_decimal::Decimal| DataValue::Boolean(v1 == v2)
);
decimal_binary!(
    decimal_not_eq_binary_eval,
    |v1: &rust_decimal::Decimal, v2: &rust_decimal::Decimal| DataValue::Boolean(v1 != v2)
);
pub fn decimal_mod_binary_eval(
    left: &DataValue,
    right: &DataValue,
) -> Result<DataValue, DatabaseError> {
    Ok(match (left, right) {
        // As for integers, the remainder by zero is NULL.
        (DataValue::Decimal(_), DataValue::Decimal(v2)) if v2.is_zero() => {
            crate::diagnostics::modulo_by_zero();
            DataValue::Null
        }
        (DataValue::Decimal(v1), DataValue::Decimal(v2)) => {
            DataValue::Decimal(v1.checked_rem(*v2).ok_or(DatabaseError::OverFlow)?)
        }
        (DataValue::Decimal(_), DataValue::Null)
        | (DataValue::Null, DataValue::Decimal(_))
        | (DataValue::Null, DataValue::Null) => DataValue::Null,
        _ => unsafe { hint::unreachable_unchecked() },
    })
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod test {
    use super::*;
    use crate::types::value::Utf8Type;
    use crate::types::CharLengthUnits;
    use rust_decimal::Decimal;

    #[test]
    fn test_decimal_cast_evaluators() {
        let value = DataValue::Decimal(Decimal::new(125, 1));

        assert_eq!(
            decimal_to_float_cast_eval(value.clone()).unwrap(),
            DataValue::Float32(OrderedFloat(12.5))
        );
        assert_eq!(
            decimal_to_double_cast_eval(value.clone()).unwrap(),
            DataValue::Float64(OrderedFloat(12.5))
        );
        assert_eq!(
            decimal_to_decimal_cast_eval(value.clone()).unwrap(),
            DataValue::Decimal(Decimal::new(125, 1))
        );
        assert_eq!(
            decimal_to_char_cast_eval(4, CharLengthUnits::Characters, value.clone()).unwrap(),
            DataValue::Utf8 {
                value: "12.5".into(),
                ty: Utf8Type::Fixed(4),
                unit: CharLengthUnits::Characters,
            }
        );
        assert_eq!(
            decimal_to_varchar_cast_eval(Some(4), CharLengthUnits::Characters, value.clone())
                .unwrap(),
            DataValue::Utf8 {
                value: "12.5".into(),
                ty: Utf8Type::Variable(Some(4)),
                unit: CharLengthUnits::Characters,
            }
        );
        assert_eq!(
            decimal_to_tinyint_cast_eval(value.clone()).unwrap(),
            DataValue::Int8(12)
        );
        assert_eq!(
            decimal_to_smallint_cast_eval(value.clone()).unwrap(),
            DataValue::Int16(12)
        );
        assert_eq!(
            decimal_to_integer_cast_eval(value.clone()).unwrap(),
            DataValue::Int32(12)
        );
        assert_eq!(
            decimal_to_bigint_cast_eval(value.clone()).unwrap(),
            DataValue::Int64(12)
        );
        assert_eq!(
            decimal_to_utinyint_cast_eval(value.clone()).unwrap(),
            DataValue::UInt8(12)
        );
        assert_eq!(
            decimal_to_usmallint_cast_eval(value.clone()).unwrap(),
            DataValue::UInt16(12)
        );
        assert_eq!(
            decimal_to_uinteger_cast_eval(value.clone()).unwrap(),
            DataValue::UInt32(12)
        );
        assert_eq!(
            decimal_to_ubigint_cast_eval(value.clone()).unwrap(),
            DataValue::UInt64(12)
        );
    }

    #[test]
    fn test_decimal_binary_evaluators() {
        let left = DataValue::Decimal(Decimal::new(55, 1));
        let right = DataValue::Decimal(Decimal::new(20, 1));

        let cases = vec![
            (
                decimal_plus_binary_eval(&left, &right).unwrap(),
                DataValue::Decimal(Decimal::new(75, 1)),
            ),
            (
                decimal_minus_binary_eval(&left, &right).unwrap(),
                DataValue::Decimal(Decimal::new(35, 1)),
            ),
            (
                decimal_multiply_binary_eval(&left, &right).unwrap(),
                DataValue::Decimal(Decimal::new(1100, 2)),
            ),
            (
                decimal_divide_binary_eval(&left, &right).unwrap(),
                DataValue::Decimal(Decimal::new(275, 2)),
            ),
            (
                decimal_gt_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(true),
            ),
            (
                decimal_gt_eq_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(true),
            ),
            (
                decimal_lt_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(false),
            ),
            (
                decimal_lt_eq_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(false),
            ),
            (
                decimal_eq_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(false),
            ),
            (
                decimal_not_eq_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(true),
            ),
            (
                decimal_mod_binary_eval(&left, &right).unwrap(),
                DataValue::Decimal(Decimal::new(15, 1)),
            ),
        ];
        for (actual, expected) in cases {
            assert_eq!(actual, expected);
        }

        assert_eq!(
            decimal_plus_binary_eval(&left, &DataValue::Null).unwrap(),
            DataValue::Null
        );
        assert_eq!(
            decimal_plus_binary_eval(&DataValue::Null, &right).unwrap(),
            DataValue::Null
        );
        assert_eq!(
            decimal_plus_binary_eval(&DataValue::Null, &DataValue::Null).unwrap(),
            DataValue::Null
        );
    }
}
// GRCOV_EXCL_STOP
