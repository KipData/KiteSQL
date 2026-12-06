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
use crate::execution::dql::aggregate::Accumulator;
use crate::execution::hash::FxHashSet;
use crate::expression::agg::{GroupConcatOptions, GroupConcatOrder};
use crate::types::value::{DataValue, Utf8Type};
use crate::types::CharLengthUnits;
use std::cmp::Ordering;
use std::fmt::Write;
use std::mem;

/// `group_concat()`: non-NULL values joined with a separator (`,` by default), in input order or
/// sorted by the `ORDER BY` keys; NULL when there are none.
pub struct GroupConcatAccumulator {
    distinct_values: Option<FxHashSet<DataValue>>,
    separator: String,
    order_by: Vec<GroupConcatOrder>,
    /// With an `ORDER BY`: each value's text and its sort keys, in input order.
    rows: Vec<(String, Vec<DataValue>)>,
    result: DataValue,
}

impl GroupConcatAccumulator {
    pub fn new(distinct: bool) -> Self {
        Self {
            distinct_values: distinct.then(FxHashSet::default),
            separator: GroupConcatOptions::DEFAULT_SEPARATOR.to_string(),
            order_by: Vec::new(),
            rows: Vec::new(),
            result: DataValue::Null,
        }
    }

    pub fn with_options(distinct: bool, options: &GroupConcatOptions) -> Self {
        Self {
            separator: options.separator.clone(),
            order_by: options.order_by.clone(),
            ..Self::new(distinct)
        }
    }

    fn utf8(text: String) -> DataValue {
        DataValue::Utf8 {
            value: text.into(),
            ty: Utf8Type::Variable(None),
            unit: CharLengthUnits::Characters,
        }
    }

    /// Orders two rows' sort keys as a query's `ORDER BY` does.
    fn compare_keys(
        order_by: &[GroupConcatOrder],
        left: &[DataValue],
        right: &[DataValue],
    ) -> Ordering {
        for ((left, right), order) in left.iter().zip(right).zip(order_by) {
            let ordering = match (left.is_null(), right.is_null()) {
                (true, true) => Ordering::Equal,
                (true, false) if order.nulls_first => Ordering::Less,
                (true, false) => Ordering::Greater,
                (false, true) if order.nulls_first => Ordering::Greater,
                (false, true) => Ordering::Less,
                (false, false) => {
                    let ordering = left.partial_cmp(right).unwrap_or(Ordering::Equal);
                    if order.asc {
                        ordering
                    } else {
                        ordering.reverse()
                    }
                }
            };
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        Ordering::Equal
    }

    /// Whether `value` has not been seen before, for DISTINCT; always true otherwise.
    fn is_new(&mut self, value: &DataValue) -> bool {
        let Some(values) = &mut self.distinct_values else {
            return true;
        };
        // SAFETY: an executor resets its accumulators before it runs again.
        values.insert(unsafe { value.clone_in_txn() })
    }

    fn append(&mut self, value: &DataValue) {
        match &mut self.result {
            DataValue::Utf8 { value: text, .. } => {
                let text = text.to_mut();
                text.push_str(&self.separator);
                let _ = write!(text, "{value}");
            }
            result => *result = Self::utf8(value.to_string()),
        }
    }
}

impl Accumulator for GroupConcatAccumulator {
    fn update_value(&mut self, value: &DataValue) -> Result<(), DatabaseError> {
        // Without an ORDER BY the argument is the value itself; with one, it is a tuple of the
        // value followed by one key per ORDER BY entry.
        let (value, keys) = match value {
            DataValue::Tuple(values) if !self.order_by.is_empty() => match values.split_first() {
                Some((value, keys)) if keys.len() == self.order_by.len() => (value, keys),
                _ => {
                    return Err(DatabaseError::InvalidValue(format!(
                        "group_concat() expects its value and {} sort key(s), got {value}",
                        self.order_by.len()
                    )))
                }
            },
            _ if !self.order_by.is_empty() => {
                return Err(DatabaseError::InvalidValue(format!(
                    "group_concat() with ORDER BY expects its value and sort keys, got {value}"
                )))
            }
            value => (value, &[][..]),
        };
        if value.is_null() || !self.is_new(value) {
            return Ok(());
        }
        if self.order_by.is_empty() {
            self.append(value);
            return Ok(());
        }
        // SAFETY: an executor resets its accumulators before it runs again.
        let keys = keys
            .iter()
            .map(|key| unsafe { key.clone_in_txn() })
            .collect();
        self.rows.push((value.to_string(), keys));
        Ok(())
    }

    fn evaluate(&mut self) -> Result<(), DatabaseError> {
        if self.order_by.is_empty() || self.rows.is_empty() {
            return Ok(());
        }
        // A stable sort keeps rows with equal keys in input order.
        let order_by = &self.order_by;
        self.rows
            .sort_by(|(_, left), (_, right)| Self::compare_keys(order_by, left, right));
        let mut text = String::new();
        for (i, (value, _)) in self.rows.iter().enumerate() {
            if i > 0 {
                text.push_str(&self.separator);
            }
            text.push_str(value);
        }
        self.result = Self::utf8(text);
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
        self.rows.clear();
        self.result = DataValue::Null;
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::GroupConcatAccumulator;
    use crate::errors::DatabaseError;
    use crate::execution::dql::aggregate::Accumulator;
    use crate::expression::agg::{GroupConcatOptions, GroupConcatOrder};
    use crate::types::value::{DataValue, Utf8Type};
    use crate::types::CharLengthUnits;

    fn text(value: &str) -> DataValue {
        DataValue::Utf8 {
            value: value.to_string().into(),
            ty: Utf8Type::Variable(None),
            unit: CharLengthUnits::Characters,
        }
    }

    fn result(accumulator: &mut GroupConcatAccumulator) -> Result<String, DatabaseError> {
        accumulator.evaluate()?;
        Ok(accumulator.result().to_string())
    }

    fn options(separator: &str, order_by: &[(bool, bool)]) -> GroupConcatOptions {
        GroupConcatOptions {
            separator: separator.to_string(),
            order_by: order_by
                .iter()
                .map(|&(asc, nulls_first)| GroupConcatOrder { asc, nulls_first })
                .collect(),
        }
    }

    #[test]
    fn test_group_concat_separator_and_distinct() -> Result<(), DatabaseError> {
        let mut accumulator = GroupConcatAccumulator::with_options(true, &options("|", &[]));
        for value in [text("x"), DataValue::Null, text("y"), text("x"), text("z")] {
            accumulator.update_value(&value)?;
        }
        assert_eq!(result(&mut accumulator)?, "x|y|z");

        accumulator.reset();
        assert!(accumulator.result().is_null());
        accumulator.update_value(&text("x"))?;
        assert_eq!(result(&mut accumulator)?, "x");
        Ok(())
    }

    #[test]
    fn test_group_concat_order_by() -> Result<(), DatabaseError> {
        let row = |value: DataValue, key: DataValue| DataValue::Tuple(vec![value, key]);
        let rows = [
            row(text("c"), DataValue::Int32(3)),
            row(text("a"), DataValue::Int32(1)),
            row(DataValue::Null, DataValue::Int32(0)),
            row(text("n"), DataValue::Null),
            row(text("b"), DataValue::Int32(1)),
        ];
        for (order, expected) in [
            ((true, false), "a-b-c-n"),
            ((false, false), "c-a-b-n"),
            ((true, true), "n-a-b-c"),
            ((false, true), "n-c-a-b"),
        ] {
            let mut accumulator =
                GroupConcatAccumulator::with_options(false, &options("-", &[order]));
            for value in &rows {
                accumulator.update_value(value)?;
            }
            assert_eq!(result(&mut accumulator)?, expected, "{order:?}");
        }

        // DISTINCT applies to the value; the first row of a duplicate keeps its key.
        let mut accumulator =
            GroupConcatAccumulator::with_options(true, &options(",", &[(true, false)]));
        for value in [
            row(text("x"), DataValue::Int32(2)),
            row(text("y"), DataValue::Int32(1)),
            row(text("x"), DataValue::Int32(0)),
        ] {
            accumulator.update_value(&value)?;
        }
        assert_eq!(result(&mut accumulator)?, "y,x");

        // No rows, or only NULL values, is NULL.
        accumulator.reset();
        accumulator.update_value(&row(DataValue::Null, DataValue::Int32(1)))?;
        accumulator.evaluate()?;
        assert!(accumulator.result().is_null());

        assert!(accumulator.update_value(&text("not a tuple")).is_err());
        Ok(())
    }
}
// GRCOV_EXCL_STOP
