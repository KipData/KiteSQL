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
use crate::execution::dql::aggregate::sum::{text_as_number, SumAccumulator};
use crate::execution::dql::aggregate::{Accumulator, AggArgs};
use crate::execution::hash::FxHashSet;
use crate::expression::BinaryOperator;
use crate::types::evaluator::binary_create;
use crate::types::value::DataValue;
use crate::types::LogicalType;
use std::borrow::Cow;
use std::mem;

pub struct AvgAccumulator {
    distinct_values: Option<FxHashSet<DataValue>>,
    inner: Option<SumAccumulator>,
    count: usize,
    /// `DOUBLE`, or a `DECIMAL` chosen by the dialect.
    #[cfg_attr(not(feature = "decimal"), allow(dead_code))]
    ty: LogicalType,
    result: DataValue,
}

impl AvgAccumulator {
    /// An `AVG` whose result has type `ty`: `DOUBLE`, or `DECIMAL` to average exactly.
    pub fn new(distinct: bool, ty: &LogicalType) -> Self {
        Self {
            distinct_values: distinct.then(FxHashSet::default),
            inner: None,
            count: 0,
            ty: ty.clone(),
            result: DataValue::Null,
        }
    }
}

impl Accumulator for AvgAccumulator {
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError> {
        let value = args.value()?;
        let value = value.as_ref();
        if !value.is_null() {
            if let Some(values) = &mut self.distinct_values {
                // SAFETY: an executor resets its accumulators before it runs again.
                if !values.insert(unsafe { value.clone_in_txn() }) {
                    return Ok(());
                }
            }
            let value = text_as_number(value);
            let acc = if let Some(ref mut inner) = self.inner {
                inner
            } else {
                self.inner
                    .get_or_insert(SumAccumulator::new(Cow::Owned(value.logical_type()))?)
            };
            acc.update_value(&AggArgs::from_value(&value))?;
            self.count += 1;
            self.result = DataValue::Null;
        }

        Ok(())
    }

    fn evaluate(&mut self) -> Result<(), DatabaseError> {
        if !self.result.is_null() {
            return Ok(());
        }
        let Some(acc) = &self.inner else {
            return Ok(());
        };
        if self.count == 0 {
            return Ok(());
        }
        #[cfg(feature = "decimal")]
        if let LogicalType::Decimal(_, scale) = &self.ty {
            // Sum and divide exactly, then round to the result's scale.
            let exact = LogicalType::Decimal(None, None);
            let value = acc.result().clone().cast(&exact)?;
            let quantity = DataValue::Int64(self.count as i64).cast(&exact)?;
            let evaluator = binary_create(Cow::Owned(exact), BinaryOperator::Divide)?;
            let mut result = evaluator.binary_eval(Cow::Borrowed(&value), &quantity)?;
            if let DataValue::Decimal(decimal) = &mut result {
                DataValue::decimal_round_f(scale, decimal);
            }
            self.result = result;
            return Ok(());
        }
        // AVG returns Double even when ordinary integer division truncates.
        let value = acc.result().clone().cast(&LogicalType::Double)?;
        let quantity = DataValue::Float64((self.count as f64).into());
        let evaluator = binary_create(Cow::Owned(LogicalType::Double), BinaryOperator::Divide)?;
        self.result = evaluator.binary_eval(Cow::Borrowed(&value), &quantity)?;
        Ok(())
    }

    fn result(&self) -> &DataValue {
        &self.result
    }

    fn take_result(&mut self) -> DataValue {
        mem::replace(&mut self.result, DataValue::Null)
    }

    fn reset(&mut self) {
        if let Some(values) = &mut self.distinct_values {
            values.clear();
        }
        self.inner = None;
        self.count = 0;
        self.result = DataValue::Null;
    }
}

// GRCOV_EXCL_START
#[cfg(test)]
#[maybe_async]
mod tests {
    use super::*;

    #[test]
    fn invalidate_cached_result_after_update() -> Result<(), DatabaseError> {
        let mut accumulator = AvgAccumulator::new(false, &LogicalType::Double);
        accumulator.update_value(&AggArgs::from_value(&DataValue::Int32(2)))?;
        accumulator.evaluate()?;
        let first = accumulator.result().clone();

        accumulator.update_value(&AggArgs::from_value(&DataValue::Int32(4)))?;
        accumulator.evaluate()?;
        let second = accumulator.result().clone();

        assert_ne!(first, second);
        accumulator.evaluate()?;
        assert_eq!(&second, accumulator.result());
        assert_eq!(accumulator.take_result(), second);
        Ok(())
    }

    #[test]
    fn distinct_values_ignore_nulls_and_update_cached_result() -> Result<(), DatabaseError> {
        let mut accumulator = AvgAccumulator::new(true, &LogicalType::Double);
        accumulator.update_value(&AggArgs::from_value(&DataValue::Null))?;
        accumulator.evaluate()?;
        assert_eq!(accumulator.result(), &DataValue::Null);

        for value in [1, 0, 2, 2] {
            accumulator.update_value(&AggArgs::from_value(&DataValue::Int32(value)))?;
        }
        accumulator.evaluate()?;
        assert_eq!(accumulator.result(), &DataValue::Float64(1.0.into()));

        accumulator.update_value(&AggArgs::from_value(&DataValue::Int32(2)))?;
        accumulator.update_value(&AggArgs::from_value(&DataValue::Null))?;
        accumulator.evaluate()?;
        assert_eq!(accumulator.result(), &DataValue::Float64(1.0.into()));

        accumulator.update_value(&AggArgs::from_value(&DataValue::Int32(3)))?;
        accumulator.evaluate()?;
        assert_eq!(accumulator.take_result(), DataValue::Float64(1.5.into()));
        Ok(())
    }

    #[test]
    fn empty_and_unsigned_results() -> Result<(), DatabaseError> {
        let mut empty = AvgAccumulator::new(false, &LogicalType::Double);
        empty.evaluate()?;
        assert_eq!(empty.result(), &DataValue::Null);
        assert_eq!(empty.take_result(), DataValue::Null);

        let mut accumulator = AvgAccumulator::new(false, &LogicalType::Double);
        accumulator.update_value(&AggArgs::from_value(&DataValue::UInt32(2)))?;
        accumulator.update_value(&AggArgs::from_value(&DataValue::UInt32(4)))?;
        accumulator.evaluate()?;
        assert_eq!(accumulator.take_result(), DataValue::Float64(3.0.into()));
        Ok(())
    }

    #[cfg(feature = "decimal")]
    #[test]
    fn decimal_result_is_exact_and_rounded_to_scale() -> Result<(), DatabaseError> {
        use rust_decimal::Decimal;

        let mut accumulator = AvgAccumulator::new(false, &LogicalType::Decimal(None, Some(4)));
        for value in [1, 2, 2] {
            accumulator.update_value(&AggArgs::from_value(&DataValue::Int32(value)))?;
        }
        accumulator.evaluate()?;
        assert_eq!(
            accumulator.take_result(),
            DataValue::Decimal(Decimal::new(16667, 4))
        );

        // Without a scale the quotient is kept as computed.
        let mut accumulator = AvgAccumulator::new(false, &LogicalType::Decimal(None, None));
        for value in [1, 4] {
            accumulator.update_value(&AggArgs::from_value(&DataValue::Int32(value)))?;
        }
        accumulator.evaluate()?;
        assert_eq!(
            accumulator.take_result(),
            DataValue::Decimal(Decimal::new(25, 1))
        );
        Ok(())
    }
}
// GRCOV_EXCL_STOP
