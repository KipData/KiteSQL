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

use crate::planner::MetaArena;
use crate::planner::{fmt_explain_list, Explain, ExprRef};
use crate::types::visitor::TypeDisplayVisitor;
use kite_sql_serde_macros::ReferenceSerialization;

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct ProjectOperator {
    pub exprs: Vec<(Option<usize>, ExprRef)>,
}

impl ProjectOperator {
    pub fn new(exprs: impl IntoIterator<Item = ExprRef>) -> Self {
        Self {
            exprs: exprs.into_iter().map(|expr| (None, expr)).collect(),
        }
    }
}

impl Explain for ProjectOperator {
    fn fmt<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        type_visitor: &dyn TypeDisplayVisitor,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.write_str("Projection [")?;
        fmt_explain_list(
            self.exprs.iter().map(|(_, expr)| expr),
            ", ",
            arena,
            type_visitor,
            f,
        )?;
        f.write_str("]")
    }
}
