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
use crate::expression::function::scala::FuncMonotonicity;
use crate::expression::function::scala::ScalarFunctionImpl;
use crate::expression::function::FunctionSummary;
use crate::planner::ExprRef;
use crate::planner::MetaArena;
use crate::types::tuple::Input;
use crate::types::value::DataValue;
use crate::types::CharLengthUnits;
use crate::types::LogicalType;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct OctetLength {
    summary: FunctionSummary,
}

impl OctetLength {
    pub(crate) fn new() -> Arc<Self> {
        let function_name = "octet_length".to_string();
        let arg_types = vec![LogicalType::Varchar(None, CharLengthUnits::Characters)];
        Arc::new(Self {
            summary: FunctionSummary {
                name: function_name.into(),
                arg_types,
                variadic: false,
            },
        })
    }
}
impl ScalarFunctionImpl for OctetLength {
    #[allow(unused_variables, clippy::redundant_closure_call)]
    fn eval(
        &self,
        exprs: &[ExprRef],
        arena: &(dyn MetaArena + '_),
        tuples: Option<&dyn Input>,
    ) -> Result<DataValue, DatabaseError> {
        let mut value = arena.expression(exprs[0]).eval(arena, tuples)?;
        // SQL: the length of NULL is NULL, not 0.
        if value.is_null() {
            return Ok(DataValue::Null);
        }
        if !matches!(value.logical_type(), LogicalType::Varchar(_, _)) {
            value = std::borrow::Cow::Owned(
                value
                    .into_owned()
                    .cast(&LogicalType::Varchar(None, CharLengthUnits::Characters))?,
            );
        }
        let mut length: i64 = 0;
        if let DataValue::Utf8 { value, ty, unit } = value.as_ref() {
            length = value.len() as i64;
        }
        Ok(DataValue::Int64(length))
    }

    fn monotonicity(&self) -> Option<FuncMonotonicity> {
        todo!()
    }

    // Must match what `eval` produces (see char_length).
    fn return_type(&self) -> &LogicalType {
        &LogicalType::Bigint
    }

    fn summary(&self) -> &FunctionSummary {
        &self.summary
    }
}
