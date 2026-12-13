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
use crate::types::tuple::Tuple;
use crate::types::value::{DataValue, Utf8Type};
use crate::types::CharLengthUnits;
use crate::types::LogicalType;

pub struct TupleBuilder<'a> {
    column_types: Vec<LogicalType>,
    pk_indices: Option<&'a [usize]>,
    empty_as_null: Option<usize>,
}

impl<'a> TupleBuilder<'a> {
    pub fn new(column_types: Vec<LogicalType>, pk_indices: Option<&'a [usize]>) -> Self {
        TupleBuilder {
            column_types,
            pk_indices,
            empty_as_null: None,
        }
    }

    /// Reads an empty field of column `column` as NULL instead of casting it.
    pub fn with_empty_as_null(mut self, column: Option<usize>) -> Self {
        self.empty_as_null = column;
        self
    }

    pub fn build_result(message: String) -> Tuple {
        let values = vec![DataValue::Utf8 {
            value: message.into(),
            ty: Utf8Type::Variable(None),
            unit: CharLengthUnits::Characters,
        }];

        Tuple::new(None, values)
    }

    pub fn build_result_into(tuple: &mut Tuple, message: String) {
        tuple.pk = None;
        tuple.values.clear();
        tuple.values.push(DataValue::Utf8 {
            value: message.into(),
            ty: Utf8Type::Variable(None),
            unit: CharLengthUnits::Characters,
        });
    }

    pub fn build_with_row<'b>(
        &self,
        tuple: &mut Tuple,
        row: impl IntoIterator<Item = &'b str>,
    ) -> Result<(), DatabaseError> {
        tuple.pk = None;
        tuple.values.clear();

        for (i, value) in row.into_iter().enumerate() {
            if value.is_empty() && self.empty_as_null == Some(i) {
                tuple.values.push(DataValue::Null);
                continue;
            }
            tuple.values.push(
                DataValue::Utf8 {
                    value: value.to_string().into(),
                    ty: Utf8Type::Variable(None),
                    unit: CharLengthUnits::Characters,
                }
                .cast(&self.column_types[i])?,
            );
        }
        if tuple.values.len() != self.column_types.len() {
            return Err(DatabaseError::MisMatch("types", "values"));
        }

        tuple.pk = self
            .pk_indices
            .map(|indices| Tuple::primary_projection(indices, tuple.values.as_slice()));

        Ok(())
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;

    #[test]
    fn test_tuple_builder_result_helpers_and_build_with_row() {
        let tuple = TupleBuilder::build_result("ok".to_string());
        assert_eq!(tuple.pk, None);
        assert_eq!(tuple.values, vec![DataValue::from("ok".to_string())]);

        let mut tuple = Tuple::new(Some(DataValue::Int32(1)), vec![DataValue::Int32(1)]);
        TupleBuilder::build_result_into(&mut tuple, "done".to_string());
        assert_eq!(tuple.pk, None);
        assert_eq!(tuple.values, vec![DataValue::from("done".to_string())]);

        let pk_indices = [0, 1];
        let builder = TupleBuilder::new(
            vec![
                LogicalType::Integer,
                LogicalType::Varchar(None, CharLengthUnits::Characters),
            ],
            Some(&pk_indices),
        );
        builder.build_with_row(&mut tuple, ["7", "kite"]).unwrap();
        assert_eq!(
            tuple.pk,
            Some(DataValue::Tuple(vec![
                DataValue::Int32(7),
                DataValue::from("kite".to_string())
            ]))
        );
        assert_eq!(
            tuple.values,
            vec![DataValue::Int32(7), DataValue::from("kite".to_string())]
        );

        assert!(matches!(
            builder.build_with_row(&mut tuple, ["7"]),
            Err(DatabaseError::MisMatch("types", "values"))
        ));
    }
}
// GRCOV_EXCL_STOP
