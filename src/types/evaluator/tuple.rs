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
use crate::types::evaluator::CastEvaluatorRef;
use crate::types::evaluator::DataValue;
use std::cmp::Ordering;
use std::hint;

fn element_cmp(v1: &DataValue, v2: &DataValue) -> Option<Ordering> {
    match (v1, v2) {
        (DataValue::Null, _) | (_, DataValue::Null) => None,
        (DataValue::Tuple(v1), DataValue::Tuple(v2)) => tuple_cmp(v1, v2),
        (v1, v2) => v1.partial_cmp(v2),
    }
}

fn tuple_eq(v1: &[DataValue], v2: &[DataValue]) -> Option<bool> {
    if v1.len() != v2.len() {
        return Some(false);
    }
    let mut unknown = false;
    for (v1, v2) in v1.iter().zip(v2) {
        match element_cmp(v1, v2) {
            Some(Ordering::Equal) => {}
            Some(_) => return Some(false),
            None => unknown = true,
        }
    }
    (!unknown).then_some(true)
}

fn tuple_cmp(v1: &[DataValue], v2: &[DataValue]) -> Option<Ordering> {
    for (v1, v2) in v1.iter().zip(v2) {
        match element_cmp(v1, v2)? {
            Ordering::Equal => {}
            order => return Some(order),
        }
    }
    Some(v1.len().cmp(&v2.len()))
}
pub fn tuple_eq_binary_eval(
    left: &DataValue,
    right: &DataValue,
) -> Result<DataValue, DatabaseError> {
    Ok(match (left, right) {
        (DataValue::Tuple(v1), DataValue::Tuple(v2)) => {
            tuple_eq(v1, v2).map_or(DataValue::Null, DataValue::Boolean)
        }
        (DataValue::Null, DataValue::Tuple(_))
        | (DataValue::Tuple(_), DataValue::Null)
        | (DataValue::Null, DataValue::Null) => DataValue::Null,
        _ => return Err(DatabaseError::InvalidType),
    })
}
pub fn tuple_not_eq_binary_eval(
    left: &DataValue,
    right: &DataValue,
) -> Result<DataValue, DatabaseError> {
    Ok(match (left, right) {
        (DataValue::Tuple(v1), DataValue::Tuple(v2)) => {
            tuple_eq(v1, v2).map_or(DataValue::Null, |eq| DataValue::Boolean(!eq))
        }
        (DataValue::Null, DataValue::Tuple(_))
        | (DataValue::Tuple(_), DataValue::Null)
        | (DataValue::Null, DataValue::Null) => DataValue::Null,
        _ => return Err(DatabaseError::InvalidType),
    })
}

macro_rules! tuple_order_binary {
    ($name:ident, $is_order:ident) => {
        pub fn $name(left: &DataValue, right: &DataValue) -> Result<DataValue, DatabaseError> {
            Ok(match (left, right) {
                (DataValue::Tuple(v1), DataValue::Tuple(v2)) => tuple_cmp(v1, v2)
                    .map(|order| DataValue::Boolean(order.$is_order()))
                    .unwrap_or(DataValue::Null),
                (DataValue::Null, DataValue::Tuple(_))
                | (DataValue::Tuple(_), DataValue::Null)
                | (DataValue::Null, DataValue::Null) => DataValue::Null,
                _ => return Err(DatabaseError::InvalidType),
            })
        }
    };
}

tuple_order_binary!(tuple_gt_binary_eval, is_gt);
tuple_order_binary!(tuple_gt_eq_binary_eval, is_ge);
tuple_order_binary!(tuple_lt_binary_eval, is_lt);
tuple_order_binary!(tuple_lt_eq_binary_eval, is_le);

pub(crate) fn eval_tuple_cast(
    element_evaluators: &[CastEvaluatorRef],
    value: DataValue,
) -> Result<DataValue, DatabaseError> {
    match value {
        DataValue::Null => Ok(DataValue::Null),
        DataValue::Tuple(values) => {
            let mut casted = Vec::with_capacity(values.len());

            for (value, evaluator) in values.into_iter().zip(element_evaluators.iter()) {
                casted.push(evaluator.eval(value)?);
            }

            Ok(DataValue::Tuple(casted))
        }
        _ => unsafe { hint::unreachable_unchecked() },
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod test {
    use super::*;
    use crate::types::evaluator::cast_create;
    use crate::types::CharLengthUnits;
    use crate::types::LogicalType;

    fn tuple(values: Vec<DataValue>) -> DataValue {
        DataValue::Tuple(values)
    }

    #[test]
    fn test_tuple_binary_evaluators() {
        let left = tuple(vec![DataValue::Int32(1), DataValue::Int32(2)]);
        let same = tuple(vec![DataValue::Int32(1), DataValue::Int32(2)]);
        let greater = tuple(vec![DataValue::Int32(1), DataValue::Int32(3)]);
        let shorter_lower = tuple(vec![DataValue::Int32(1)]);
        let shorter_upper = tuple(vec![DataValue::Int32(1)]);
        let incomparable = tuple(vec![DataValue::Int32(1), DataValue::Boolean(true)]);

        assert_eq!(
            tuple_eq_binary_eval(&left, &same).unwrap(),
            DataValue::Boolean(true)
        );
        assert_eq!(
            tuple_not_eq_binary_eval(&left, &greater).unwrap(),
            DataValue::Boolean(true)
        );
        assert_eq!(
            tuple_gt_binary_eval(&greater, &left).unwrap(),
            DataValue::Boolean(true)
        );
        assert_eq!(
            tuple_gt_eq_binary_eval(&left, &same).unwrap(),
            DataValue::Boolean(true)
        );
        assert_eq!(
            tuple_lt_binary_eval(&left, &greater).unwrap(),
            DataValue::Boolean(true)
        );
        assert_eq!(
            tuple_lt_eq_binary_eval(&left, &same).unwrap(),
            DataValue::Boolean(true)
        );
        assert_eq!(
            tuple_lt_binary_eval(&shorter_lower, &left).unwrap(),
            DataValue::Boolean(true)
        );
        assert_eq!(
            tuple_lt_binary_eval(&shorter_upper, &left).unwrap(),
            DataValue::Boolean(true)
        );
        assert_eq!(
            tuple_lt_binary_eval(&incomparable, &left).unwrap(),
            DataValue::Null
        );
    }

    #[test]
    fn test_tuple_comparison_with_null() {
        let row = tuple(vec![DataValue::Int32(1), DataValue::Int32(2)]);
        let null = DataValue::Null;
        for compare in [
            tuple_not_eq_binary_eval
                as fn(&DataValue, &DataValue) -> Result<DataValue, DatabaseError>,
            tuple_eq_binary_eval,
            tuple_gt_binary_eval,
            tuple_gt_eq_binary_eval,
            tuple_lt_binary_eval,
            tuple_lt_eq_binary_eval,
        ] {
            assert_eq!(compare(&row, &null).unwrap(), DataValue::Null);
            assert_eq!(compare(&null, &row).unwrap(), DataValue::Null);
            assert_eq!(compare(&null, &null).unwrap(), DataValue::Null);
            assert!(matches!(
                compare(&row, &DataValue::Boolean(true)),
                Err(DatabaseError::InvalidType)
            ));
        }
    }

    #[test]
    fn test_tuple_cast_eval() {
        let evaluator = cast_create(
            &LogicalType::Tuple(vec![
                LogicalType::Integer,
                LogicalType::Varchar(None, CharLengthUnits::Characters),
            ]),
            &LogicalType::Tuple(vec![LogicalType::Bigint, LogicalType::Integer]),
        )
        .unwrap();

        assert_eq!(
            evaluator
                .eval(DataValue::Tuple(vec![
                    DataValue::Int32(1),
                    DataValue::Utf8 {
                        value: "2".into(),
                        ty: crate::types::value::Utf8Type::Variable(None),
                        unit: CharLengthUnits::Characters,
                    },
                ],))
                .unwrap(),
            DataValue::Tuple(vec![DataValue::Int64(1), DataValue::Int32(2)])
        );
        assert_eq!(evaluator.eval(DataValue::Null).unwrap(), DataValue::Null);
    }
}
// GRCOV_EXCL_STOP
