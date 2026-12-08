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
use crate::expression::function::aggregate::{AggregateArgs, AggregateState, ArcAggFunctionImpl};
use crate::types::value::DataValue;
use std::mem;

/// Runs a user-defined aggregate's state as an accumulator.
pub struct UdfAccumulator {
    function: ArcAggFunctionImpl,
    state: Box<dyn AggregateState>,
    /// How many leading arguments it reads from each row; the state took the rest when created.
    row_args: usize,
    result: DataValue,
}

impl UdfAccumulator {
    pub fn new(
        function: ArcAggFunctionImpl,
        state: Box<dyn AggregateState>,
        row_args: usize,
    ) -> Self {
        Self {
            function,
            state,
            row_args,
            result: DataValue::Null,
        }
    }
}

impl Accumulator for UdfAccumulator {
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError> {
        // The state reads the arguments without copying them, and only through a reference, so
        // it keeps one only by cloning it, which copies it.
        self.state.update(AggregateArgs::new(args, self.row_args))
    }

    fn evaluate(&mut self) -> Result<(), DatabaseError> {
        let result = self.state.evaluate()?;
        let ty = self.function.return_type();
        self.result = if result.is_null() || result.logical_type() == *ty {
            result
        } else {
            let found = result.logical_type();
            result.cast(ty).map_err(|err| {
                DatabaseError::InvalidValue(format!(
                    "aggregate function `{}` returned {found}, which does not cast to its return type {ty}: {err}",
                    self.function.summary().name
                ))
            })?
        };
        Ok(())
    }

    fn result(&self) -> &DataValue {
        &self.result
    }

    fn take_result(&mut self) -> DataValue {
        mem::replace(&mut self.result, DataValue::Null)
    }

    fn reset(&mut self) {
        self.state.reset();
        self.result = DataValue::Null;
    }
}
