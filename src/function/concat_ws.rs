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

const VARCHAR: LogicalType = LogicalType::Varchar(None, CharLengthUnits::Characters);

/// `concat_ws(sep, value, ...)`: joins the non-NULL values of any type with `sep`.
/// The result is NULL if `sep` is NULL, and an empty string if every value is NULL.
#[derive(Debug)]
pub(crate) struct ConcatWs {
    summary: FunctionSummary,
}

impl ConcatWs {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            summary: FunctionSummary {
                name: "concat_ws".into(),
                arg_types: vec![VARCHAR, LogicalType::Any],
                variadic: true,
            },
        })
    }
}

impl ScalarFunctionImpl for ConcatWs {
    fn eval(
        &self,
        exprs: &[ExprRef],
        arena: &(dyn MetaArena + '_),
        tuples: Option<&dyn Input>,
    ) -> Result<DataValue, DatabaseError> {
        let sep = arena.expression(exprs[0]).eval(arena, tuples)?;
        let Some(sep) = sep.utf8() else {
            return Ok(DataValue::Null);
        };
        let mut result = String::new();
        let mut first = true;
        for expr in &exprs[1..] {
            let value = arena.expression(*expr).eval(arena, tuples)?;
            if value.is_null() {
                continue;
            }
            if !first {
                result.push_str(sep);
            }
            first = false;
            match value.utf8() {
                Some(value) => result.push_str(value),
                None => {
                    let value = value.into_owned().cast(&VARCHAR)?;
                    result.push_str(value.utf8().unwrap_or_default());
                }
            }
        }
        Ok(DataValue::from(result))
    }

    fn monotonicity(&self) -> Option<FuncMonotonicity> {
        None
    }

    fn return_type(&self) -> &LogicalType {
        &VARCHAR
    }

    fn summary(&self) -> &FunctionSummary {
        &self.summary
    }
}
