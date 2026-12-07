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
use crate::execution::hash::FxHashSet;
use crate::expression::BinaryOperator;
use crate::types::evaluator::{binary_create, BinaryEvaluatorRef};
use crate::types::value::DataValue;
use crate::types::LogicalType;
use std::borrow::Cow;
use std::mem;

/// Text in a numeric aggregate is read as its longest numeric prefix (0 without one), as SQLite does.
pub(crate) fn text_as_number(value: &DataValue) -> Cow<'_, DataValue> {
    match value {
        DataValue::Utf8 { value: text, .. } => {
            Cow::Owned(DataValue::Float64(numeric_prefix(text).into()))
        }
        _ => Cow::Borrowed(value),
    }
}

fn numeric_prefix(text: &str) -> f64 {
    let text = text.trim_start();
    let bytes = text.as_bytes();
    let digits = |mut i: usize| {
        while bytes.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        i
    };
    let start = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    let mut end = digits(start);
    let mut has_digits = end > start;
    if bytes.get(end) == Some(&b'.') {
        let fraction = digits(end + 1);
        has_digits |= fraction > end + 1;
        end = fraction;
    }
    if !has_digits {
        return 0.0;
    }
    if matches!(bytes.get(end), Some(b'e' | b'E')) {
        let sign = end + 1 + usize::from(matches!(bytes.get(end + 1), Some(b'+' | b'-')));
        let exponent = digits(sign);
        if exponent > sign {
            end = exponent;
        }
    }
    text[..end].parse().unwrap_or(0.0)
}

pub struct SumAccumulator {
    result: DataValue,
    evaluator: BinaryEvaluatorRef,
}

impl SumAccumulator {
    pub fn new(ty: Cow<'_, LogicalType>) -> Result<Self, DatabaseError> {
        // The binder does not restrict SUM/AVG argument types, so `binary_create`
        // decides: types without `+` (e.g. VARCHAR) return an error instead of
        // panicking, and `sum(null)` uses the SqlNull evaluator.
        Ok(Self {
            result: DataValue::Null,
            evaluator: binary_create(ty, BinaryOperator::Plus)?,
        })
    }
}

impl Accumulator for SumAccumulator {
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError> {
        let value = args.value()?;
        let value = value.as_ref();
        if !value.is_null() {
            let value = text_as_number(value);
            if self.result.is_null() {
                self.result = value.into_owned();
            } else {
                self.result = self
                    .evaluator
                    .binary_eval(Cow::Borrowed(&self.result), &value)?;
            }
        }

        Ok(())
    }

    fn result(&self) -> &DataValue {
        &self.result
    }

    fn take_result(&mut self) -> DataValue {
        mem::replace(&mut self.result, DataValue::Null)
    }

    fn reset(&mut self) {
        self.result = DataValue::Null;
    }
}

pub struct DistinctSumAccumulator {
    distinct_values: FxHashSet<DataValue>,
    inner: SumAccumulator,
}

impl DistinctSumAccumulator {
    pub fn new(ty: &LogicalType) -> Result<Self, DatabaseError> {
        Ok(Self {
            distinct_values: FxHashSet::default(),
            inner: SumAccumulator::new(Cow::Borrowed(ty))?,
        })
    }
}

impl Accumulator for DistinctSumAccumulator {
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError> {
        let value = args.value()?;
        let value = value.as_ref();
        if !self.distinct_values.contains(value) {
            // SAFETY: an executor resets its accumulators before it runs again.
            self.distinct_values.insert(unsafe { value.clone_in_txn() });
            self.inner.update_value(&AggArgs::from_value(value))?;
        }

        Ok(())
    }

    fn result(&self) -> &DataValue {
        self.inner.result()
    }

    fn take_result(&mut self) -> DataValue {
        self.inner.take_result()
    }

    fn reset(&mut self) {
        self.distinct_values.clear();
        self.inner.reset();
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;

    #[test]
    fn text_reads_its_numeric_prefix() {
        for (text, expected) in [
            ("10", 10.0),
            (" -1.5e2x", -150.0),
            ("+.5", 0.5),
            ("3.", 3.0),
            ("7e", 7.0),
            ("true", 0.0),
            (".", 0.0),
            ("", 0.0),
        ] {
            assert_eq!(numeric_prefix(text), expected, "{text:?}");
        }
    }

    #[test]
    fn sum_results() -> Result<(), DatabaseError> {
        let mut accumulator = SumAccumulator::new(Cow::Borrowed(&LogicalType::Integer))?;
        for value in [DataValue::Null, 2.into(), 3.into()] {
            accumulator.update_value(&AggArgs::from_value(&value))?;
        }
        assert_eq!(accumulator.result(), &DataValue::Int32(5));
        assert_eq!(accumulator.take_result(), DataValue::Int32(5));
        Ok(())
    }

    #[test]
    fn distinct_sum_results() -> Result<(), DatabaseError> {
        let mut accumulator = DistinctSumAccumulator::new(&LogicalType::Integer)?;
        for value in [DataValue::Null, 2.into(), 2.into(), 3.into()] {
            accumulator.update_value(&AggArgs::from_value(&value))?;
        }
        assert_eq!(accumulator.result(), &DataValue::Int32(5));
        assert_eq!(accumulator.take_result(), DataValue::Int32(5));
        Ok(())
    }
}
// GRCOV_EXCL_STOP
