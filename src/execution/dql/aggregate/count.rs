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
use crate::types::value::DataValue;
use std::mem;

pub struct CountAccumulator {
    result: DataValue,
}

impl CountAccumulator {
    pub fn new() -> Self {
        Self {
            result: DataValue::Int64(0),
        }
    }
}

impl Accumulator for CountAccumulator {
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError> {
        let value = args.value()?;
        let value = value.as_ref();
        if !value.is_null() {
            let DataValue::Int64(result) = &mut self.result else {
                unreachable!()
            };
            *result += 1;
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
        self.result = DataValue::Int64(0);
    }
}

pub struct DistinctCountAccumulator {
    distinct_values: FxHashSet<DataValue>,
    result: DataValue,
}

impl DistinctCountAccumulator {
    pub fn new() -> Self {
        Self {
            distinct_values: FxHashSet::default(),
            result: DataValue::Int64(0),
        }
    }
}

impl Accumulator for DistinctCountAccumulator {
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError> {
        let value = args.value()?;
        let value = value.as_ref();
        if !value.is_null() && !self.distinct_values.contains(value) {
            // SAFETY: an executor resets its accumulators before it runs again.
            self.distinct_values.insert(unsafe { value.clone_in_txn() });
            self.result = DataValue::Int64(self.distinct_values.len() as i64);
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
        self.distinct_values.clear();
        self.result = DataValue::Int64(0);
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;

    #[test]
    fn count_results() -> Result<(), DatabaseError> {
        let mut accumulator = CountAccumulator::new();
        for value in [DataValue::Null, 1.into(), 1.into()] {
            accumulator.update_value(&AggArgs::from_value(&value))?;
        }
        assert_eq!(accumulator.result(), &DataValue::Int64(2));
        assert_eq!(accumulator.take_result(), DataValue::Int64(2));
        Ok(())
    }

    #[test]
    fn distinct_count_results() -> Result<(), DatabaseError> {
        let mut accumulator = DistinctCountAccumulator::new();
        for value in [DataValue::Null, 1.into(), 1.into(), 2.into()] {
            accumulator.update_value(&AggArgs::from_value(&value))?;
        }
        assert_eq!(accumulator.result(), &DataValue::Int64(2));
        assert_eq!(accumulator.take_result(), DataValue::Int64(2));
        Ok(())
    }
}
// GRCOV_EXCL_STOP
