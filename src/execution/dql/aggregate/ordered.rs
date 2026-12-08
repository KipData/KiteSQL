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
use crate::execution::dql::sort::compare_sort_values;
use crate::expression::agg::AggOrder;
use crate::types::value::DataValue;
use std::cmp::Ordering;

/// An aggregate with `ORDER BY`: keeps a group's rows, and passes them to the inner accumulator
/// sorted by their order keys when the group closes.
pub struct OrderedAccumulator {
    inner: Box<dyn Accumulator>,
    /// How many leading arguments the inner accumulator reads from each row.
    row_args: usize,
    order_by: Vec<AggOrder>,
    /// `group_concat(x, ';' ORDER BY k1, k2)` reads only `x`, so it keeps `[x, k1, k2]` for each
    /// row in turn.
    rows: Vec<DataValue>,
    order: Vec<usize>,
}

impl OrderedAccumulator {
    pub fn new(inner: Box<dyn Accumulator>, row_args: usize, order_by: Vec<AggOrder>) -> Self {
        Self {
            inner,
            row_args,
            order_by,
            rows: Vec::new(),
            order: Vec::new(),
        }
    }
}

impl Accumulator for OrderedAccumulator {
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError> {
        let order_keys = args.len() - self.order_by.len()..args.len();
        for index in (0..self.row_args).chain(order_keys) {
            // SAFETY: an executor resets its accumulators, which keep the rows, before it runs
            // again.
            self.rows
                .push(unsafe { DataValue::own_in_txn(args.get(index)?) });
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<(), DatabaseError> {
        let width = self.row_args + self.order_by.len();
        let row = |index: usize| &self.rows[index * width..][..width];
        self.order.clear();
        self.order.extend(0..self.rows.len() / width);
        // The sort is stable, so rows with equal order keys keep their input order.
        self.order.sort_by(|lhs, rhs| {
            row(*lhs)[self.row_args..]
                .iter()
                .zip(&row(*rhs)[self.row_args..])
                .zip(&self.order_by)
                .map(|((lhs, rhs), order)| {
                    compare_sort_values(lhs, rhs, order.asc, order.nulls_first)
                })
                .find(|ordering| ordering.is_ne())
                .unwrap_or(Ordering::Equal)
        });
        for index in &self.order {
            self.inner
                .update_value(&AggArgs::Values(&row(*index)[..self.row_args]))?;
        }
        self.rows.clear();
        self.inner.evaluate()
    }

    fn result(&self) -> &DataValue {
        self.inner.result()
    }

    fn take_result(&mut self) -> DataValue {
        self.inner.take_result()
    }

    fn reset(&mut self) {
        self.rows.clear();
        self.inner.reset();
    }
}
