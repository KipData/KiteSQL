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
use crate::types::evaluator::DataValue;
#[cfg(feature = "decimal")]
use crate::types::LogicalType;
#[cfg(feature = "decimal")]
use rust_decimal::prelude::FromPrimitive;
use std::hint;
pub fn float32_minus_unary_eval(value: &DataValue) -> DataValue {
    match value {
        DataValue::Float32(value) => DataValue::Float32(-value),
        DataValue::Null => DataValue::Null,
        _ => unsafe { hint::unreachable_unchecked() },
    }
}

macro_rules! float32_binary {
    ($name:ident, $body:expr) => {
        pub fn $name(left: &DataValue, right: &DataValue) -> Result<DataValue, DatabaseError> {
            Ok(match (left, right) {
                (DataValue::Float32(v1), DataValue::Float32(v2)) => $body(v1, v2),
                (DataValue::Float32(_), DataValue::Null)
                | (DataValue::Null, DataValue::Float32(_))
                | (DataValue::Null, DataValue::Null) => DataValue::Null,
                _ => unsafe { hint::unreachable_unchecked() },
            })
        }
    };
}

float32_binary!(
    float32_plus_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        DataValue::Float32(*v1 + *v2)
    }
);
float32_binary!(
    float32_minus_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        DataValue::Float32(*v1 - *v2)
    }
);
float32_binary!(
    float32_multiply_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        DataValue::Float32(*v1 * *v2)
    }
);
float32_binary!(
    float32_divide_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        if v2.0 == 0.0 && crate::diagnostics::float_division_by_zero() {
            DataValue::Null
        } else {
            DataValue::Float64(ordered_float::OrderedFloat(v1.0 as f64 / v2.0 as f64))
        }
    }
);
float32_binary!(
    float32_gt_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        DataValue::Boolean(v1 > v2)
    }
);
float32_binary!(
    float32_gt_eq_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        DataValue::Boolean(v1 >= v2)
    }
);
float32_binary!(
    float32_lt_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        DataValue::Boolean(v1 < v2)
    }
);
float32_binary!(
    float32_lt_eq_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        DataValue::Boolean(v1 <= v2)
    }
);
float32_binary!(
    float32_eq_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        DataValue::Boolean(v1 == v2)
    }
);
float32_binary!(
    float32_not_eq_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        DataValue::Boolean(v1 != v2)
    }
);
float32_binary!(
    float32_mod_binary_eval,
    |v1: &ordered_float::OrderedFloat<f32>, v2: &ordered_float::OrderedFloat<f32>| {
        if v2.0 == 0.0 && crate::diagnostics::float_division_by_zero() {
            DataValue::Null
        } else {
            DataValue::Float32(*v1 % *v2)
        }
    }
);

crate::define_float_cast_evaluators!(Float32, Float32, f32, LogicalType::Float, from_f32);

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod test {
    use super::*;
    use crate::types::value::Utf8Type;
    use crate::types::CharLengthUnits;
    use ordered_float::OrderedFloat;
    #[cfg(feature = "decimal")]
    use rust_decimal::Decimal;

    #[test]
    fn test_float32_cast_evaluators() {
        let value = DataValue::Float32(OrderedFloat(1.5));

        assert_eq!(
            float32_to_float_cast_eval(value.clone()).unwrap(),
            DataValue::Float32(OrderedFloat(1.5))
        );
        assert_eq!(
            float32_to_double_cast_eval(value.clone()).unwrap(),
            DataValue::Float64(OrderedFloat(1.5))
        );
        assert_eq!(
            float32_to_tinyint_cast_eval(value.clone()).unwrap(),
            DataValue::Int8(1)
        );
        assert_eq!(
            float32_to_smallint_cast_eval(value.clone()).unwrap(),
            DataValue::Int16(1)
        );
        assert_eq!(
            float32_to_integer_cast_eval(value.clone()).unwrap(),
            DataValue::Int32(1)
        );
        assert_eq!(
            float32_to_bigint_cast_eval(value.clone()).unwrap(),
            DataValue::Int64(1)
        );
        assert_eq!(
            float32_to_utinyint_cast_eval(value.clone()).unwrap(),
            DataValue::UInt8(1)
        );
        assert_eq!(
            float32_to_usmallint_cast_eval(value.clone()).unwrap(),
            DataValue::UInt16(1)
        );
        assert_eq!(
            float32_to_uinteger_cast_eval(value.clone()).unwrap(),
            DataValue::UInt32(1)
        );
        assert_eq!(
            float32_to_ubigint_cast_eval(value.clone()).unwrap(),
            DataValue::UInt64(1)
        );
        assert_eq!(
            float32_to_char_cast_eval(3, CharLengthUnits::Characters, value.clone()).unwrap(),
            DataValue::Utf8 {
                value: "1.5".into(),
                ty: Utf8Type::Fixed(3),
                unit: CharLengthUnits::Characters,
            }
        );
        assert_eq!(
            float32_to_varchar_cast_eval(Some(3), CharLengthUnits::Characters, value.clone())
                .unwrap(),
            DataValue::Utf8 {
                value: "1.5".into(),
                ty: Utf8Type::Variable(Some(3)),
                unit: CharLengthUnits::Characters,
            }
        );
        #[cfg(feature = "decimal")]
        assert_eq!(
            float32_to_decimal_cast_eval(None, Some(1), value.clone()).unwrap(),
            DataValue::Decimal(Decimal::new(15, 1))
        );
    }

    #[test]
    fn test_float32_unary_and_binary_evaluators() {
        let left = DataValue::Float32(OrderedFloat(5.5));
        let right = DataValue::Float32(OrderedFloat(2.0));

        assert_eq!(
            float32_minus_unary_eval(&left),
            DataValue::Float32(OrderedFloat(-5.5))
        );
        assert_eq!(float32_minus_unary_eval(&DataValue::Null), DataValue::Null);

        let cases = vec![
            (
                float32_plus_binary_eval(&left, &right).unwrap(),
                DataValue::Float32(OrderedFloat(7.5)),
            ),
            (
                float32_minus_binary_eval(&left, &right).unwrap(),
                DataValue::Float32(OrderedFloat(3.5)),
            ),
            (
                float32_multiply_binary_eval(&left, &right).unwrap(),
                DataValue::Float32(OrderedFloat(11.0)),
            ),
            (
                float32_divide_binary_eval(&left, &right).unwrap(),
                DataValue::Float64(OrderedFloat(2.75)),
            ),
            (
                float32_gt_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(true),
            ),
            (
                float32_gt_eq_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(true),
            ),
            (
                float32_lt_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(false),
            ),
            (
                float32_lt_eq_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(false),
            ),
            (
                float32_eq_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(false),
            ),
            (
                float32_not_eq_binary_eval(&left, &right).unwrap(),
                DataValue::Boolean(true),
            ),
            (
                float32_mod_binary_eval(&left, &right).unwrap(),
                DataValue::Float32(OrderedFloat(1.5)),
            ),
        ];
        for (actual, expected) in cases {
            assert_eq!(actual, expected);
        }

        assert_eq!(
            float32_plus_binary_eval(&left, &DataValue::Null).unwrap(),
            DataValue::Null
        );
        assert_eq!(
            float32_plus_binary_eval(&DataValue::Null, &right).unwrap(),
            DataValue::Null
        );
        assert_eq!(
            float32_plus_binary_eval(&DataValue::Null, &DataValue::Null).unwrap(),
            DataValue::Null
        );
    }
}
// GRCOV_EXCL_STOP
