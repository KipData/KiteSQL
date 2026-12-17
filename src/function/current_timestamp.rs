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
use crate::types::LogicalType;
use chrono::Utc;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct CurrentTimeStamp {
    summary: FunctionSummary,
}

impl CurrentTimeStamp {
    #[allow(unused_mut)]
    pub(crate) fn new() -> Arc<Self> {
        let function_name = "current_timestamp".to_string();

        Arc::new(Self {
            summary: FunctionSummary {
                name: function_name.into(),
                arg_types: Vec::new(),
                variadic: false,
            },
        })
    }
}
impl ScalarFunctionImpl for CurrentTimeStamp {
    #[allow(unused_variables, clippy::redundant_closure_call)]
    fn eval(
        &self,
        _: &[ExprRef],
        _: &(dyn MetaArena + '_),
        _: Option<&dyn Input>,
    ) -> Result<DataValue, DatabaseError> {
        Ok(DataValue::Time64(Utc::now().timestamp(), 0, false))
    }

    fn monotonicity(&self) -> Option<FuncMonotonicity> {
        todo!()
    }

    fn return_type(&self) -> &LogicalType {
        &LogicalType::TimeStamp(None, false)
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn summary(&self) -> &FunctionSummary {
        &self.summary
    }
}
