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

mod avg;
mod cast;
mod count;
mod group_concat;
pub mod hash_agg;
mod min_max;
mod ordered;
pub mod simple_agg;
pub mod stream_agg;
pub mod stream_distinct;
mod sum;
mod total;
mod udf;

use crate::errors::DatabaseError;
use crate::execution::dql::aggregate::avg::AvgAccumulator;
use crate::execution::dql::aggregate::cast::CastAccumulator;
use crate::execution::dql::aggregate::count::{CountAccumulator, DistinctCountAccumulator};
use crate::execution::dql::aggregate::group_concat::GroupConcatAccumulator;
use crate::execution::dql::aggregate::min_max::MinMaxAccumulator;
use crate::execution::dql::aggregate::ordered::OrderedAccumulator;
use crate::execution::dql::aggregate::sum::{DistinctSumAccumulator, SumAccumulator};
use crate::execution::dql::aggregate::total::TotalAccumulator;
use crate::execution::dql::aggregate::udf::UdfAccumulator;
use crate::expression::agg::{AggKind, AggOrder};
use crate::expression::ScalarExpression;
use crate::expression::TypeCast;
use crate::maybe_async::MaybeSend;
use crate::planner::ExprRef;
use crate::planner::MetaArena;
use crate::types::evaluator::cast::cast_create;
use crate::types::tuple::{Tuple, TupleImpl};
use crate::types::value::DataValue;
use std::borrow::Cow;
use std::slice;

pub enum AggArgs<'a> {
    /// The aggregate's argument expressions over the input row.
    Row {
        exprs: &'a [ExprRef],
        row: &'a TupleImpl,
        arena: &'a (dyn MetaArena + 'a),
    },
    Values(&'a [DataValue]),
}

impl<'a> AggArgs<'a> {
    pub fn from_value(value: &'a DataValue) -> Self {
        Self::Values(slice::from_ref(value))
    }

    pub fn len(&self) -> usize {
        match self {
            AggArgs::Row { exprs, .. } => exprs.len(),
            AggArgs::Values(values) => values.len(),
        }
    }

    pub fn get(&self, index: usize) -> Result<Cow<'a, DataValue>, DatabaseError> {
        match self {
            AggArgs::Row { exprs, row, arena } => {
                arena.expression(exprs[index]).eval(*arena, Some(*row))
            }
            AggArgs::Values(values) => Ok(Cow::Borrowed(&values[index])),
        }
    }

    /// The value the aggregate folds, its first argument.
    pub fn value(&self) -> Result<Cow<'a, DataValue>, DatabaseError> {
        self.get(0)
    }
}

/// Tips: Idea for sqlrs
/// An accumulator represents a stateful object that lives throughout the evaluation of multiple
/// rows and generically accumulates values.
pub trait Accumulator: MaybeSend {
    /// updates the accumulator's state from the arguments of one input row.
    fn update_value(&mut self, args: &AggArgs<'_>) -> Result<(), DatabaseError>;

    /// evaluates its result based on its current state.
    fn evaluate(&mut self) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn result(&self) -> &DataValue;

    fn take_result(&mut self) -> DataValue;

    fn reset(&mut self);
}

pub(crate) fn create_accumulator<A: MetaArena + ?Sized>(
    kind: AggKind,
    ty: &crate::types::LogicalType,
    distinct: bool,
    args: &[ExprRef],
    order_by: &[AggOrder],
    arena: &A,
) -> Result<Box<dyn Accumulator>, DatabaseError> {
    let args = &args[..args.len() - order_by.len()];
    let row_args = kind.row_args(args.len());
    // The type the aggregate computes, which differs from `ty` when a dialect casts its result.
    // A user-defined aggregate, which may take no arguments, computes `ty`.
    let computed = match &kind {
        AggKind::Udf(_) => ty.clone(),
        kind => kind.return_type(&args[0].return_type(arena)),
    };
    let accumulator: Box<dyn Accumulator> = match (kind, distinct) {
        (AggKind::Count, false) => Box::new(CountAccumulator::new()),
        (AggKind::Count, true) => Box::new(DistinctCountAccumulator::new()),
        (AggKind::Sum, false) => Box::new(SumAccumulator::new(Cow::Borrowed(&computed))?),
        (AggKind::Sum, true) => Box::new(DistinctSumAccumulator::new(&computed)?),
        (AggKind::Min, _) => Box::new(MinMaxAccumulator::new(false)),
        (AggKind::Max, _) => Box::new(MinMaxAccumulator::new(true)),
        (AggKind::Avg, distinct) => Box::new(AvgAccumulator::new(distinct)),
        (AggKind::Total, distinct) => Box::new(TotalAccumulator::new(distinct)),
        (AggKind::GroupConcat, distinct) => {
            let separator = match args.get(1).map(|arg| arena.expression(*arg)) {
                None => ",".to_string(),
                // A NULL separator joins the values with nothing between them, as in SQLite.
                Some(ScalarExpression::Constant(DataValue::Null)) => String::new(),
                Some(ScalarExpression::Constant(separator)) => separator.to_string(),
                Some(_) => {
                    return Err(DatabaseError::UnsupportedStmt(
                        "the group_concat() separator must be a constant".to_string(),
                    ))
                }
            };
            Box::new(GroupConcatAccumulator::new(distinct, separator))
        }
        (AggKind::Udf(function), _) => {
            let constants = args[row_args..]
                .iter()
                .map(|arg| match arena.expression(*arg) {
                    ScalarExpression::Constant(value) => Ok(value.clone()),
                    _ => Err(DatabaseError::UnsupportedStmt(format!(
                        "the arguments of {}() after its row arguments must be constants",
                        function.summary().name
                    ))),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Box::new(UdfAccumulator::new(
                function.accumulator(&constants),
                row_args,
            ))
        }
    };
    let accumulator = if computed == *ty {
        accumulator
    } else {
        Box::new(CastAccumulator::new(
            accumulator,
            cast_create(&computed, ty)?,
        ))
    };
    Ok(if order_by.is_empty() {
        accumulator
    } else {
        Box::new(OrderedAccumulator::new(
            accumulator,
            row_args,
            order_by.to_vec(),
        ))
    })
}

#[inline]
pub(crate) fn push_accumulators(
    accs: &mut Vec<Box<dyn Accumulator>>,
    exprs: &[ExprRef],
    arena: &(dyn MetaArena + '_),
) -> Result<(), DatabaseError> {
    for expr in exprs {
        let ScalarExpression::AggCall {
            kind,
            ty,
            distinct,
            args,
            order_by,
        } = arena.expression(*expr)
        else {
            unreachable!("push_accumulators called with non-aggregate expression {expr}")
        };
        accs.push(create_accumulator(
            kind.clone(),
            ty,
            *distinct,
            args,
            order_by,
            arena,
        )?);
    }
    Ok(())
}

pub(crate) fn prepare_accumulators(
    accs: &mut Vec<Box<dyn Accumulator>>,
    exprs: &[ExprRef],
    arena: &(dyn MetaArena + '_),
) -> Result<(), DatabaseError> {
    if accs.is_empty() {
        return push_accumulators(accs, exprs, arena);
    }
    for acc in accs {
        acc.reset();
    }
    Ok(())
}

pub(crate) fn update_accumulators(
    accs: &mut [Box<dyn Accumulator>],
    agg_calls: &[ExprRef],
    row: &TupleImpl,
    arena: &(dyn MetaArena + '_),
) -> Result<(), DatabaseError> {
    for (acc, expr) in accs.iter_mut().zip(agg_calls.iter()) {
        acc.update_value(&AggArgs::Row {
            exprs: aggregate_args(*expr, arena),
            row,
            arena,
        })?;
    }
    Ok(())
}

pub(crate) fn aggregate_row_args<'a>(
    agg_call: ExprRef,
    arena: &'a (dyn MetaArena + '_),
) -> impl Iterator<Item = &'a ExprRef> {
    let ScalarExpression::AggCall {
        kind,
        args,
        order_by,
        ..
    } = arena.expression(agg_call)
    else {
        unreachable!()
    };
    let order_keys = args.len() - order_by.len();
    args[..kind.row_args(order_keys)]
        .iter()
        .chain(&args[order_keys..])
}

pub(crate) fn aggregate_args<'a>(
    agg_call: ExprRef,
    arena: &'a (dyn MetaArena + '_),
) -> &'a [ExprRef] {
    let ScalarExpression::AggCall { args, .. } = arena.expression(agg_call) else {
        unreachable!()
    };
    args
}

pub(crate) fn write_aggregate_output(
    output: &mut Tuple,
    accs: &mut [Box<dyn Accumulator>],
    group_keys: impl IntoIterator<Item = DataValue>,
) -> Result<(), DatabaseError> {
    let group_keys = group_keys.into_iter();
    output.pk = None;
    output.values.clear();
    output.values.reserve(accs.len() + group_keys.size_hint().0);
    for acc in accs {
        acc.evaluate()?;
        output.values.push(acc.take_result());
    }
    output.values.extend(group_keys);
    Ok(())
}
