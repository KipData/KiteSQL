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

#[derive(Debug, PartialEq, Eq, Copy, Clone, Hash, ReferenceSerialization)]
pub enum SetMembershipKind {
    Except,
    Intersect,
}

impl SetMembershipKind {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Except => "Except",
            Self::Intersect => "Intersect",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct SetMembershipOperator {
    pub kind: SetMembershipKind,
    pub left_schema_ref: Schema,
    // mainly use `left_schema` as output and `right_schema` for `column pruning`
    pub _right_schema_ref: Schema,
}

impl SetMembershipOperator {
    pub fn build(
        kind: SetMembershipKind,
        left_schema_ref: Schema,
        right_schema_ref: Schema,
        left_plan: LogicalPlan,
        right_plan: LogicalPlan,
    ) -> LogicalPlan {
        LogicalPlan::new(
            Operator::SetMembership(SetMembershipOperator {
                kind,
                left_schema_ref,
                _right_schema_ref: right_schema_ref,
            }),
            Childrens::Twins {
                left: Box::new(left_plan),
                right: Box::new(right_plan),
            },
        )
    }
}

impl Explain for SetMembershipOperator {
    fn fmt<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        type_visitor: &dyn TypeDisplayVisitor,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(f, "{}: [", self.kind.name())?;
        fmt_explain_list(&self.left_schema_ref, ", ", arena, type_visitor, f)?;
        f.write_str("]")
    }
}
