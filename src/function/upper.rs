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
pub(crate) struct Upper {
    summary: FunctionSummary,
}

impl Upper {
    #[allow(unused_mut)]
    pub(crate) fn new() -> Arc<Self> {
        let function_name = "upper".to_string();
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
impl ScalarFunctionImpl for Upper {
    #[allow(unused_variables, clippy::redundant_closure_call)]
    fn eval(
        &self,
        exprs: &[ExprRef],
        arena: &(dyn MetaArena + '_),
        tuples: Option<&dyn Input>,
    ) -> Result<DataValue, DatabaseError> {
        let mut value = arena.expression(exprs[0]).eval(arena, tuples)?;
        if !matches!(value.logical_type(), LogicalType::Varchar(_, _)) {
            value = std::borrow::Cow::Owned(
                value
                    .into_owned()
                    .cast(&LogicalType::Varchar(None, CharLengthUnits::Characters))?,
            );
        }
        Ok(match value.as_ref() {
            DataValue::Utf8 { value, ty, unit } => DataValue::Utf8 {
                value: value.to_uppercase().into(),
                ty: ty.clone(),
                unit: *unit,
            },
            _ => value.into_owned(),
        })
    }

    fn monotonicity(&self) -> Option<FuncMonotonicity> {
        todo!()
    }

    fn return_type(&self) -> &LogicalType {
        &LogicalType::Varchar(None, CharLengthUnits::Characters)
    }

    fn summary(&self) -> &FunctionSummary {
        &self.summary
    }
}
