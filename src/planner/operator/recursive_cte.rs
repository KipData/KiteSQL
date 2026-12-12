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

use crate::planner::operator::Operator;
use crate::planner::MetaArena;
use crate::planner::{fmt_explain_list, Childrens, Explain, LogicalPlan};
use crate::types::tuple::Schema;
use crate::types::visitor::TypeDisplayVisitor;
use kite_sql_serde_macros::ReferenceSerialization;

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct RecursiveCteOperator {
    pub schema_ref: Schema,
}

impl RecursiveCteOperator {
    pub fn build(schema_ref: Schema, anchor: LogicalPlan, recursive: LogicalPlan) -> LogicalPlan {
        LogicalPlan::new(
            Operator::RecursiveCte(Self { schema_ref }),
            Childrens::Twins {
                left: Box::new(anchor),
                right: Box::new(recursive),
            },
        )
    }
}

impl Explain for RecursiveCteOperator {
    fn fmt<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        type_visitor: &dyn TypeDisplayVisitor,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.write_str("Recursive CTE: [")?;
        fmt_explain_list(&self.schema_ref, ", ", arena, type_visitor, f)?;
        f.write_str("]")
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct RecursiveScanOperator {
    pub schema_ref: Schema,
}

impl Explain for RecursiveScanOperator {
    fn fmt<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        type_visitor: &dyn TypeDisplayVisitor,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.write_str("Recursive Scan: [")?;
        fmt_explain_list(&self.schema_ref, ", ", arena, type_visitor, f)?;
        f.write_str("]")
    }
}
