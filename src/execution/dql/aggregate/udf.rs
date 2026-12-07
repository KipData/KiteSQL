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
use crate::expression::function::aggregate::AggregateState;
use crate::types::value::DataValue;
use std::mem;

/// Runs a user-defined aggregate's state as an accumulator.
pub struct UdfAccumulator {
    state: Box<dyn AggregateState>,
    /// How many leading arguments it reads from each row; the state took the rest when created.
    row_args: usize,
    args: Vec<DataValue>,
    result: DataValue,
}

impl UdfAccumulator {
    pub fn new(state: Box<dyn AggregateState>, row_args: usize) -> Self {
        Self {
            state,
            row_args,
            args: Vec::new(),
            result: DataValue::Null,
        }
    }
}

impl Accumulator for UdfAccumulator {
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError> {
        self.args.clear();
        for index in 0..self.row_args {
            let mut arg = args.get(index)?.into_owned();
            // The state may keep the value past this row, and past the transaction.
            arg.materialize();
            self.args.push(arg);
        }
        self.state.update(&self.args)
    }

    fn evaluate(&mut self) -> Result<(), DatabaseError> {
        self.result = self.state.evaluate()?;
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
