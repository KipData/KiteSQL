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
use crate::expression::function::{FunctionArgs, FunctionSummary};
use crate::expression::TypeCast;
use crate::planner::ExprRef;
use crate::planner::MetaArena;
use crate::types::tuple::Input;
use crate::types::value::DataValue;
use crate::types::LogicalType;
use kite_sql_serde_macros::ReferenceSerialization;
use std::borrow::Cow;
use std::fmt::Debug;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::Arc;

/// for `datafusion`
/// - `None` unknown monotonicity or non-monotonicity
/// - `Some(true)` monotonically increasing
/// - `Some(false)` monotonically decreasing
pub type FuncMonotonicity = Vec<Option<bool>>;

#[derive(Debug, Clone)]
pub struct ArcScalarFunctionImpl(pub Arc<dyn ScalarFunctionImpl>);

impl Deref for ArcScalarFunctionImpl {
    type Target = dyn ScalarFunctionImpl;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

#[derive(Debug, Clone, ReferenceSerialization)]
pub struct ScalarFunction {
    pub(crate) args: Vec<ExprRef>,
    pub(crate) inner: ArcScalarFunctionImpl,
}

impl PartialEq for ScalarFunction {
    fn eq(&self, other: &Self) -> bool {
        self.summary() == other.summary()
    }
}

impl Eq for ScalarFunction {}

impl Hash for ScalarFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.summary().hash(state);
    }
}
pub trait ScalarFunctionImpl: Debug + Send + Sync {
    fn eval(
        &self,
        args: &[ExprRef],
        arena: &(dyn MetaArena + '_),
        tuple: Option<&dyn Input>,
    ) -> Result<DataValue, DatabaseError>;

    // TODO: Exploiting monotonicity when optimizing `ScalarFunctionImpl::monotonicity()`
    fn monotonicity(&self) -> Option<FuncMonotonicity>;

    fn return_type(&self) -> &LogicalType;

    fn summary(&self) -> &FunctionSummary;

    /// Whether the function takes its arguments as they are, of any type, instead of by the
    /// parameter types in its [`summary`](Self::summary).
    ///
    /// Such a function is resolved only when no overload of the same name accepts the
    /// arguments by their declared types. Its arguments are not cast, so
    /// [`eval`](Self::eval) handles every argument type, and its summary only identifies it
    /// (for example when a plan is decoded). The default implementation returns `false`.
    fn accepts_any_args(&self) -> bool {
        false
    }

    /// Whether a function that [`accepts_any_args`](Self::accepts_any_args) takes `n`
    /// arguments, for example `n >= 1` for a variadic function.
    ///
    /// The default implementation accepts the number of parameters in its summary.
    fn accepts_arity(&self, n: usize) -> bool {
        self.summary().arg_types.len() == n
    }

    /// Returns the result type of a call with arguments of `arg_types`.
    ///
    /// Only called for a function that [`accepts_any_args`](Self::accepts_any_args), whose
    /// result type may depend on its arguments. The default implementation returns
    /// [`return_type`](Self::return_type).
    fn return_type_for(&self, _arg_types: &[LogicalType]) -> LogicalType {
        self.return_type().clone()
    }
}

impl FunctionArgs for Arc<dyn ScalarFunctionImpl> {
    fn accepts_any_args(&self) -> bool {
        ScalarFunctionImpl::accepts_any_args(self.as_ref())
    }

    fn accepts_arity(&self, n: usize) -> bool {
        ScalarFunctionImpl::accepts_arity(self.as_ref(), n)
    }
}

impl ScalarFunction {
    pub fn summary(&self) -> &FunctionSummary {
        self.inner.summary()
    }

    /// Returns the result type of this call.
    pub(crate) fn return_type<A: MetaArena + ?Sized>(&self, arena: &A) -> Cow<'_, LogicalType> {
        if !self.inner.accepts_any_args() {
            return Cow::Borrowed(self.inner.return_type());
        }
        let arg_types = self
            .args
            .iter()
            .map(|arg| arg.return_type(arena).into_owned())
            .collect::<Vec<_>>();
        Cow::Owned(self.inner.return_type_for(&arg_types))
    }
}
