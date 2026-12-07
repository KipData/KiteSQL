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
use crate::execution::dql::aggregate::{Accumulator, AggArgs};
use crate::types::evaluator::CastEvaluatorRef;
use crate::types::value::DataValue;
use std::mem;

pub struct CastAccumulator {
    inner: Box<dyn Accumulator>,
    cast: CastEvaluatorRef,
    result: DataValue,
}

impl CastAccumulator {
    pub fn new(inner: Box<dyn Accumulator>, cast: CastEvaluatorRef) -> Self {
        Self {
            inner,
            cast,
            result: DataValue::Null,
        }
    }
}

impl Accumulator for CastAccumulator {
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError> {
        self.inner.update_value(args)
    }

    fn evaluate(&mut self) -> Result<(), DatabaseError> {
        self.inner.evaluate()?;
        self.result = self.cast.eval(self.inner.result().clone())?;
        Ok(())
    }

    fn result(&self) -> &DataValue {
        &self.result
    }

    fn take_result(&mut self) -> DataValue {
        mem::replace(&mut self.result, DataValue::Null)
    }

    fn reset(&mut self) {
        self.inner.reset();
        self.result = DataValue::Null;
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::execution::dql::aggregate::sum::SumAccumulator;
    use crate::types::evaluator::cast::cast_create;
    use crate::types::LogicalType;
    use std::borrow::Cow;

    /// A sum of `INTEGER` values whose result is cast to `ty`.
    fn sum_as(ty: &LogicalType) -> Result<CastAccumulator, DatabaseError> {
        Ok(CastAccumulator::new(
            Box::new(SumAccumulator::new(Cow::Owned(LogicalType::Integer))?),
            cast_create(&LogicalType::Integer, ty)?,
        ))
    }

    fn update(accumulator: &mut CastAccumulator, value: i32) -> Result<(), DatabaseError> {
        accumulator.update_value(&AggArgs::from_value(&DataValue::Int32(value)))
    }

    #[test]
    fn casts_the_result() -> Result<(), DatabaseError> {
        let mut accumulator = sum_as(&LogicalType::Bigint)?;
        update(&mut accumulator, 1)?;
        update(&mut accumulator, 2)?;
        accumulator.evaluate()?;
        assert_eq!(accumulator.result(), &DataValue::Int64(3));
        assert_eq!(accumulator.take_result(), DataValue::Int64(3));
        assert_eq!(accumulator.result(), &DataValue::Null);
        Ok(())
    }

    #[test]
    fn keeps_the_inner_state_across_evaluations() -> Result<(), DatabaseError> {
        // As a window does: the result is read after each peer group, and the rows go on.
        let mut accumulator = sum_as(&LogicalType::Bigint)?;
        update(&mut accumulator, 1)?;
        accumulator.evaluate()?;
        assert_eq!(accumulator.result(), &DataValue::Int64(1));
        update(&mut accumulator, 2)?;
        accumulator.evaluate()?;
        assert_eq!(accumulator.result(), &DataValue::Int64(3));
        Ok(())
    }

    #[test]
    fn casts_no_rows_to_null_and_resets() -> Result<(), DatabaseError> {
        let mut accumulator = sum_as(&LogicalType::Bigint)?;
        accumulator.evaluate()?;
        assert_eq!(accumulator.take_result(), DataValue::Null);

        update(&mut accumulator, 5)?;
        accumulator.evaluate()?;
        accumulator.reset();
        assert_eq!(accumulator.result(), &DataValue::Null);
        update(&mut accumulator, 7)?;
        accumulator.evaluate()?;
        assert_eq!(accumulator.take_result(), DataValue::Int64(7));
        Ok(())
    }

    #[test]
    fn reports_a_failed_cast() -> Result<(), DatabaseError> {
        let mut accumulator = sum_as(&LogicalType::Tinyint)?;
        update(&mut accumulator, 100)?;
        update(&mut accumulator, 100)?;
        assert!(accumulator.evaluate().is_err());
        Ok(())
    }
}
// GRCOV_EXCL_STOP
