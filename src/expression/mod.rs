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

use self::agg::{AggKind, AggOrder};
use crate::catalog::{ColumnCatalog, ColumnDesc, ColumnRef};
use crate::errors::DatabaseError;
use crate::expression::function::scala::ScalarFunction;
use crate::expression::function::table::TableFunction;
use crate::expression::visitor::{walk_expr, ExprVisitor};
use crate::expression::visitor_mut::ExprVisitorMut;
use crate::planner::operator::sort::SortField;
use crate::planner::{Explain, ExprRef, MetaArena, ScalarQueryRef};
use crate::types::evaluator::{
    binary_create, cast_create, unary_create, BinaryEvaluatorRef, CastEvaluatorRef,
    UnaryEvaluatorRef,
};
use crate::types::value::DataValue;
use crate::types::visitor::{DefaultTypeVisitor, TypeDisplayVisitor};
use crate::types::{CharLengthUnits, LogicalType};
use kite_sql_serde_macros::ReferenceSerialization;
#[cfg(feature = "decimal")]
use rust_decimal::Decimal;
use std::borrow::Cow;
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::hash::Hash;
use std::sync::Arc;

pub mod agg;
mod eq_col;
mod evaluator;
pub mod function;
pub mod range_detacher;
pub mod simplify;
pub mod visitor;
pub mod visitor_mut;
pub mod window;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrimWhereField {
    Both,
    Leading,
    Trailing,
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub enum AliasType {
    Name(String),
    /// The output column the alias stands for; only its identity matters.
    Column(ColumnRef),
}

/// ScalarExpression represnet all scalar expression in SQL.
/// SELECT a+1, b FROM t1.
/// a+1 -> ScalarExpression::Unary(a + 1)
/// b   -> ScalarExpression::ColumnRef()
#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub enum ScalarExpression {
    Constant(DataValue),
    OuterParam {
        id: ScalarQueryRef,
        ty: LogicalType,
    },
    OuterValue {
        id: ScalarQueryRef,
        ty: LogicalType,
    },
    InitValue {
        id: ScalarQueryRef,
        ty: LogicalType,
    },
    ColumnRef {
        column: ColumnRef,
        position: usize,
    },
    InputRef {
        position: usize,
        ty: LogicalType,
    },
    Alias {
        expr: ExprRef,
        alias: AliasType,
    },
    TypeCast {
        expr: ExprRef,
        ty: LogicalType,
        evaluator: Option<CastEvaluatorRef>,
        /// `TRY_CAST`: a failed conversion yields NULL.
        is_try: bool,
    },
    IsNull {
        negated: bool,
        expr: ExprRef,
    },
    Unary {
        op: UnaryOperator,
        expr: ExprRef,
        evaluator: Option<UnaryEvaluatorRef>,
        ty: LogicalType,
    },
    Binary {
        op: BinaryOperator,
        left_expr: ExprRef,
        right_expr: ExprRef,
        evaluator: Option<BinaryEvaluatorRef>,
        ty: LogicalType,
    },
    AggCall {
        distinct: bool,
        kind: AggKind,
        args: Vec<ExprRef>,
        /// The directions of the order keys at the end of `args`; empty when the order
        /// cannot change the result.
        order_by: Vec<AggOrder>,
        ty: LogicalType,
    },
    In {
        negated: bool,
        expr: ExprRef,
        args: Vec<ExprRef>,
        evaluator: Option<BinaryEvaluatorRef>,
    },
    Between {
        negated: bool,
        expr: ExprRef,
        left_expr: ExprRef,
        right_expr: ExprRef,
        left_evaluator: Option<BinaryEvaluatorRef>,
        right_evaluator: Option<BinaryEvaluatorRef>,
    },
    SubString {
        expr: ExprRef,
        for_expr: Option<ExprRef>,
        from_expr: Option<ExprRef>,
    },
    Position {
        expr: ExprRef,
        in_expr: ExprRef,
    },
    Trim {
        expr: ExprRef,
        trim_what_expr: Option<ExprRef>,
        trim_where: Option<TrimWhereField>,
    },
    // Temporary expression used for expression substitution
    Empty,
    Tuple(Vec<ExprRef>),
    ScalaFunction(ScalarFunction),
    TableFunction(TableFunction),
    If {
        condition: ExprRef,
        left_expr: ExprRef,
        right_expr: ExprRef,
        ty: LogicalType,
    },
    IfNull {
        left_expr: ExprRef,
        right_expr: ExprRef,
        ty: LogicalType,
    },
    NullIf {
        left_expr: ExprRef,
        right_expr: ExprRef,
        ty: LogicalType,
    },
    Coalesce {
        exprs: Vec<ExprRef>,
        ty: LogicalType,
    },
    CaseWhen {
        operand_expr: Option<ExprRef>,
        expr_pairs: Vec<(ExprRef, ExprRef)>,
        else_expr: Option<ExprRef>,
        ty: LogicalType,
    },
    WindowCall(window::WindowCall),
}

impl From<DataValue> for ScalarExpression {
    fn from(value: DataValue) -> Self {
        ScalarExpression::Constant(value)
    }
}

macro_rules! impl_scalar_expression_from_data_value {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl From<$ty> for ScalarExpression {
                fn from(value: $ty) -> Self {
                    ScalarExpression::Constant(DataValue::from(value))
                }
            }
        )+
    };
}

impl_scalar_expression_from_data_value!(
    bool,
    i8,
    i16,
    i32,
    i64,
    u8,
    u16,
    u32,
    u64,
    f32,
    f64,
    String,
    Option<bool>,
    Option<i8>,
    Option<i16>,
    Option<i32>,
    Option<i64>,
    Option<u8>,
    Option<u16>,
    Option<u32>,
    Option<u64>,
    Option<f32>,
    Option<f64>,
    Option<String>,
);
#[cfg(feature = "decimal")]
impl_scalar_expression_from_data_value!(Decimal, Option<Decimal>);

impl From<&str> for ScalarExpression {
    fn from(value: &str) -> Self {
        ScalarExpression::Constant(DataValue::from(value.to_string()))
    }
}

impl From<Option<&str>> for ScalarExpression {
    fn from(value: Option<&str>) -> Self {
        ScalarExpression::Constant(value.map(str::to_string).into())
    }
}

impl From<Arc<str>> for ScalarExpression {
    fn from(value: Arc<str>) -> Self {
        ScalarExpression::Constant(DataValue::from(value.to_string()))
    }
}

impl From<Option<Arc<str>>> for ScalarExpression {
    fn from(value: Option<Arc<str>>) -> Self {
        ScalarExpression::Constant(value.map(|value| value.to_string()).into())
    }
}

#[cfg(feature = "time")]
mod chrono_scalar_expression {
    use super::ScalarExpression;
    use crate::types::value::DataValue;
    use chrono::{NaiveDate, NaiveDateTime, NaiveTime};

    impl From<NaiveDate> for ScalarExpression {
        fn from(value: NaiveDate) -> Self {
            ScalarExpression::Constant(DataValue::from(&value))
        }
    }

    impl From<Option<NaiveDate>> for ScalarExpression {
        fn from(value: Option<NaiveDate>) -> Self {
            ScalarExpression::Constant(DataValue::from(value.as_ref()))
        }
    }

    impl From<NaiveDateTime> for ScalarExpression {
        fn from(value: NaiveDateTime) -> Self {
            ScalarExpression::Constant(DataValue::from(&value))
        }
    }

    impl From<Option<NaiveDateTime>> for ScalarExpression {
        fn from(value: Option<NaiveDateTime>) -> Self {
            ScalarExpression::Constant(DataValue::from(value.as_ref()))
        }
    }

    impl From<NaiveTime> for ScalarExpression {
        fn from(value: NaiveTime) -> Self {
            ScalarExpression::Constant(DataValue::from(&value))
        }
    }

    impl From<Option<NaiveTime>> for ScalarExpression {
        fn from(value: Option<NaiveTime>) -> Self {
            ScalarExpression::Constant(DataValue::from(value.as_ref()))
        }
    }
}

pub struct BindEvaluator;

impl<A: MetaArena + ?Sized> ExprVisitorMut<A> for BindEvaluator {
    fn visit_type_cast(
        &mut self,
        expr: &mut ExprRef,
        ty: &mut LogicalType,
        evaluator: &mut Option<CastEvaluatorRef>,
        _is_try: bool,
        arena: &mut A,
    ) -> Result<(), DatabaseError> {
        self.visit(expr, arena)?;
        let from = expr.return_type(arena);
        *evaluator = if from.as_ref() == ty {
            None
        } else {
            Some(cast_create(from.as_ref(), ty)?)
        };

        Ok(())
    }

    fn visit_unary(
        &mut self,
        op: &'_ mut UnaryOperator,
        expr: &mut ExprRef,
        evaluator: &mut Option<UnaryEvaluatorRef>,
        _ty: &mut LogicalType,
        arena: &mut A,
    ) -> Result<(), DatabaseError> {
        self.visit(expr, arena)?;

        if let Some(target_ty) = expr.return_type(arena).unsigned_negation_type() {
            *expr = (*expr).type_cast(Cow::Owned(target_ty), false, arena)?;
        }
        *evaluator = Some(unary_create(expr.return_type(arena), *op)?);

        Ok(())
    }

    fn visit_binary(
        &mut self,
        op: &'_ mut BinaryOperator,
        left_expr: &mut ExprRef,
        right_expr: &mut ExprRef,
        evaluator: &mut Option<BinaryEvaluatorRef>,
        _ty: &mut LogicalType,
        arena: &mut A,
    ) -> Result<(), DatabaseError> {
        self.visit(left_expr, arena)?;
        self.visit(right_expr, arena)?;

        let left_ty = left_expr.return_type(arena).into_owned();
        let right_ty = right_expr.return_type(arena).into_owned();
        let ty = LogicalType::max_logical_type(&left_ty, &right_ty)?.into_owned();
        *left_expr = left_expr.type_cast(Cow::Borrowed(&ty), false, arena)?;
        *right_expr = right_expr.type_cast(Cow::Borrowed(&ty), false, arena)?;

        *evaluator = Some(binary_create(Cow::Owned(ty), *op)?);

        Ok(())
    }

    fn visit_in(
        &mut self,
        _negated: bool,
        expr: &mut ExprRef,
        args: &mut [ExprRef],
        evaluator: &mut Option<BinaryEvaluatorRef>,
        arena: &mut A,
    ) -> Result<(), DatabaseError> {
        self.visit(expr, arena)?;
        let mut ty = expr.return_type(arena).into_owned();
        for arg in args.iter_mut() {
            self.visit(arg, arena)?;
            ty = LogicalType::max_logical_type(&ty, &arg.return_type(arena))?.into_owned();
        }
        *expr = expr.type_cast(Cow::Borrowed(&ty), false, arena)?;
        for arg in args.iter_mut() {
            *arg = arg.type_cast(Cow::Borrowed(&ty), false, arena)?;
        }
        *evaluator = Some(binary_create(Cow::Owned(ty), BinaryOperator::Eq)?);

        Ok(())
    }

    fn visit_between(
        &mut self,
        _negated: bool,
        expr: &mut ExprRef,
        left_expr: &mut ExprRef,
        right_expr: &mut ExprRef,
        left_evaluator: &mut Option<BinaryEvaluatorRef>,
        right_evaluator: &mut Option<BinaryEvaluatorRef>,
        arena: &mut A,
    ) -> Result<(), DatabaseError> {
        self.visit(expr, arena)?;
        self.visit(left_expr, arena)?;
        self.visit(right_expr, arena)?;

        let ty =
            LogicalType::max_logical_type(&expr.return_type(arena), &left_expr.return_type(arena))?
                .into_owned();
        let ty = LogicalType::max_logical_type(&ty, &right_expr.return_type(arena))?.into_owned();
        for operand in [&mut *expr, &mut *left_expr, &mut *right_expr] {
            *operand = operand.type_cast(Cow::Borrowed(&ty), false, arena)?;
        }
        *left_evaluator = Some(binary_create(Cow::Borrowed(&ty), BinaryOperator::GtEq)?);
        *right_evaluator = Some(binary_create(Cow::Owned(ty), BinaryOperator::LtEq)?);

        Ok(())
    }
}

#[derive(Default)]
pub struct HasCountStar {
    pub value: bool,
}

impl ExprVisitor<dyn MetaArena + '_> for HasCountStar {
    fn visit_agg(
        &mut self,
        _distinct: bool,
        _kind: &AggKind,
        args: &[ExprRef],
        _order_by: &[AggOrder],
        _ty: &LogicalType,
        arena: &(dyn MetaArena + '_),
    ) -> Result<(), DatabaseError> {
        if args.len() == 1 {
            if let ScalarExpression::Constant(value) = arena.expression(args[0]) {
                self.value = matches!(value.utf8(), Some("*"));
            }
        }
        Ok(())
    }

    fn visit(&mut self, expr: ExprRef, arena: &(dyn MetaArena + '_)) -> Result<(), DatabaseError> {
        if !self.value {
            walk_expr(self, expr, arena)?;
        }
        Ok(())
    }
}

pub trait TypeCast: Sized {
    fn return_type<'a, A: MetaArena + ?Sized>(&'a self, arena: &'a A) -> Cow<'a, LogicalType>;

    fn into_expr<A: MetaArena + ?Sized>(
        self,
        ty: LogicalType,
        evaluator: CastEvaluatorRef,
        is_try: bool,
        arena: &mut A,
    ) -> Self;

    fn type_cast<A: MetaArena + ?Sized>(
        self,
        ty: Cow<'_, LogicalType>,
        is_try: bool,
        arena: &mut A,
    ) -> Result<Self, DatabaseError> {
        let from = self.return_type(arena);
        if from.as_ref() == ty.as_ref() {
            return Ok(self);
        }
        let evaluator = cast_create(from.as_ref(), ty.as_ref())?;
        Ok(self.into_expr(ty.into_owned(), evaluator, is_try, arena))
    }
}

impl TypeCast for ScalarExpression {
    fn return_type<'a, A: MetaArena + ?Sized>(&'a self, arena: &'a A) -> Cow<'a, LogicalType> {
        match self {
            ScalarExpression::Constant(value) => Cow::Owned(value.logical_type()),
            ScalarExpression::ColumnRef { column, .. } => {
                Cow::Borrowed(arena.column(*column).datatype())
            }
            ScalarExpression::Binary { ty, .. }
            | ScalarExpression::Unary { ty, .. }
            | ScalarExpression::TypeCast { ty, .. }
            | ScalarExpression::AggCall { ty, .. }
            | ScalarExpression::If { ty, .. }
            | ScalarExpression::IfNull { ty, .. }
            | ScalarExpression::NullIf { ty, .. }
            | ScalarExpression::Coalesce { ty, .. }
            | ScalarExpression::CaseWhen { ty, .. }
            | ScalarExpression::WindowCall(window::WindowCall {
                function: window::WindowFunction { ty, .. },
                ..
            }) => Cow::Borrowed(ty),
            ScalarExpression::IsNull { .. }
            | ScalarExpression::In { .. }
            | ScalarExpression::Between { .. } => Cow::Owned(LogicalType::Boolean),
            ScalarExpression::SubString { .. } | ScalarExpression::Trim { .. } => {
                Cow::Owned(LogicalType::Varchar(None, CharLengthUnits::Characters))
            }
            ScalarExpression::Position { .. } => Cow::Owned(LogicalType::Integer),
            ScalarExpression::Alias { expr, .. } => expr.return_type(arena),
            ScalarExpression::InitValue { ty, .. }
            | ScalarExpression::OuterValue { ty, .. }
            | ScalarExpression::OuterParam { ty, .. }
            | ScalarExpression::InputRef { ty, .. } => Cow::Borrowed(ty),
            ScalarExpression::Empty | ScalarExpression::TableFunction(_) => unreachable!(),
            ScalarExpression::Tuple(exprs) => Cow::Owned(LogicalType::Tuple(
                exprs
                    .iter()
                    .map(|expr| expr.return_type(arena).into_owned())
                    .collect(),
            )),
            ScalarExpression::ScalaFunction(ScalarFunction { inner, .. }) => {
                Cow::Borrowed(inner.return_type())
            }
        }
    }

    fn into_expr<A: MetaArena + ?Sized>(
        self,
        ty: LogicalType,
        evaluator: CastEvaluatorRef,
        is_try: bool,
        arena: &mut A,
    ) -> Self {
        ScalarExpression::TypeCast {
            expr: arena.alloc_expression(self),
            ty,
            evaluator: Some(evaluator),
            is_try,
        }
    }
}

impl TypeCast for ExprRef {
    fn return_type<'a, A: MetaArena + ?Sized>(&'a self, arena: &'a A) -> Cow<'a, LogicalType> {
        arena.expression(*self).return_type(arena)
    }

    fn into_expr<A: MetaArena + ?Sized>(
        self,
        ty: LogicalType,
        evaluator: CastEvaluatorRef,
        is_try: bool,
        arena: &mut A,
    ) -> Self {
        arena.alloc_expression(ScalarExpression::TypeCast {
            expr: self,
            ty,
            evaluator: Some(evaluator),
            is_try,
        })
    }
}

impl ScalarExpression {
    pub fn column_expr(column: ColumnRef, position: usize) -> ScalarExpression {
        ScalarExpression::ColumnRef { column, position }
    }
}

impl Explain for ExprRef {
    fn fmt<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        type_visitor: &dyn TypeDisplayVisitor,
        f: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        fn write_exprs<A: MetaArena + ?Sized>(
            exprs: &[ExprRef],
            arena: &A,
            type_visitor: &dyn TypeDisplayVisitor,
            f: &mut fmt::Formatter<'_>,
        ) -> fmt::Result {
            for (index, expr) in exprs.iter().enumerate() {
                if index > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{}", expr.explain(arena, type_visitor))?;
            }
            Ok(())
        }

        match arena.expression(*self) {
            ScalarExpression::Constant(value) => write!(f, "{value}"),
            ScalarExpression::InitValue { id, .. } => write!(f, "InitValue({id})"),
            ScalarExpression::OuterValue { id, .. } => write!(f, "OuterValue({id})"),
            ScalarExpression::OuterParam { id, .. } => write!(f, "OuterParam({id})"),
            ScalarExpression::ColumnRef { column, .. } => {
                Explain::fmt(column, arena, type_visitor, f)
            }
            ScalarExpression::InputRef { position, .. } => write!(f, "#{position}"),
            ScalarExpression::Alias { alias, expr } => match alias {
                AliasType::Name(alias) => f.write_str(alias),
                AliasType::Column(column) => {
                    write!(f, "({}) as (", expr.explain(arena, type_visitor))?;
                    Explain::fmt(column, arena, type_visitor, f)?;
                    f.write_str(")")
                }
            },
            ScalarExpression::TypeCast {
                expr, ty, is_try, ..
            } => {
                write!(
                    f,
                    "{} ({} as {})",
                    if *is_try { "try_cast" } else { "cast" },
                    expr.explain(arena, type_visitor),
                    ty.display_with(type_visitor)
                )
            }
            ScalarExpression::IsNull { expr, negated } => write!(
                f,
                "{} {}",
                expr.explain(arena, type_visitor),
                if *negated { "is not null" } else { "is null" }
            ),
            ScalarExpression::Unary { expr, op, .. } => {
                write!(f, "{}{}", op, expr.explain(arena, type_visitor))
            }
            ScalarExpression::Binary {
                left_expr,
                right_expr,
                op,
                ..
            } => write!(
                f,
                "({} {op} {})",
                left_expr.explain(arena, type_visitor),
                right_expr.explain(arena, type_visitor)
            ),
            ScalarExpression::AggCall {
                args,
                kind,
                distinct,
                order_by,
                ..
            } => {
                match kind {
                    AggKind::Udf(function) => write!(f, "{}(", function.summary().name)?,
                    kind => write!(f, "{kind:?}(")?,
                }
                if kind.allow_distinct() && *distinct {
                    f.write_str("distinct ")?;
                }
                let (args, order_keys) = args.split_at(args.len() - order_by.len());
                write_exprs(args, arena, type_visitor, f)?;
                for (index, (order_key, order)) in order_keys.iter().zip(order_by).enumerate() {
                    f.write_str(if index > 0 { ", " } else { " order by " })?;
                    let field = SortField::new(*order_key, order.asc, order.nulls_first);
                    write!(f, "{}", field.explain(arena, type_visitor))?;
                }
                f.write_str(")")
            }
            ScalarExpression::WindowCall(window) => {
                write!(f, "{}(", window.function.kind.name())?;
                write_exprs(&window.function.args, arena, type_visitor, f)?;
                f.write_str(") over (")?;
                let mut has_spec = false;
                if !window.spec.partition_by.is_empty() {
                    f.write_str("partition by ")?;
                    write_exprs(&window.spec.partition_by, arena, type_visitor, f)?;
                    has_spec = true;
                }
                if !window.spec.order_by.is_empty() {
                    if has_spec {
                        f.write_str(" ")?;
                    }
                    f.write_str("order by ")?;
                    for (index, field) in window.spec.order_by.iter().enumerate() {
                        if index > 0 {
                            f.write_str(", ")?;
                        }
                        write!(f, "{}", field.explain(arena, type_visitor))?;
                    }
                }
                f.write_str(")")
            }
            ScalarExpression::In {
                args,
                negated,
                expr,
                ..
            } => {
                write!(
                    f,
                    "{} {} (",
                    expr.explain(arena, type_visitor),
                    if *negated { "not in" } else { "in" }
                )?;
                write_exprs(args, arena, type_visitor, f)?;
                f.write_str(")")
            }
            ScalarExpression::Between {
                expr,
                left_expr,
                right_expr,
                negated,
                ..
            } => write!(
                f,
                "{} {} [{}, {}]",
                expr.explain(arena, type_visitor),
                if *negated { "not between" } else { "between" },
                left_expr.explain(arena, type_visitor),
                right_expr.explain(arena, type_visitor)
            ),
            ScalarExpression::SubString {
                expr,
                for_expr,
                from_expr,
            } => {
                write!(f, "substring({}", expr.explain(arena, type_visitor))?;
                if let Some(from_expr) = from_expr {
                    write!(f, ", from: {}", from_expr.explain(arena, type_visitor))?;
                }
                if let Some(for_expr) = for_expr {
                    write!(f, ", for: {}", for_expr.explain(arena, type_visitor))?;
                }
                f.write_str(")")
            }
            ScalarExpression::Position { expr, in_expr } => write!(
                f,
                "position({} in {})",
                expr.explain(arena, type_visitor),
                in_expr.explain(arena, type_visitor)
            ),
            ScalarExpression::Trim {
                expr,
                trim_what_expr,
                trim_where,
            } => {
                let trim_what = trim_what_expr
                    .as_ref()
                    .map(|expr| expr.explain(arena, type_visitor).to_string())
                    .unwrap_or_else(|| " ".to_string());

                f.write_str("trim(")?;
                match trim_where {
                    Some(TrimWhereField::Both) => write!(f, "both '{trim_what}' from")?,
                    Some(TrimWhereField::Leading) => write!(f, "leading '{trim_what}' from")?,
                    Some(TrimWhereField::Trailing) => write!(f, "trailing '{trim_what}' from")?,
                    None if !trim_what.is_empty() => write!(f, "'{trim_what}' from")?,
                    None => {}
                }
                write!(f, " {})", expr.explain(arena, type_visitor))
            }
            ScalarExpression::Empty => unreachable!(),
            ScalarExpression::Tuple(args) => {
                f.write_str("(")?;
                write_exprs(args, arena, type_visitor, f)?;
                f.write_str(")")
            }
            ScalarExpression::ScalaFunction(ScalarFunction { args, inner }) => {
                write!(f, "{}(", inner.summary().name)?;
                write_exprs(args, arena, type_visitor, f)?;
                f.write_str(")")
            }
            ScalarExpression::TableFunction(TableFunction { args, catalog }) => {
                write!(f, "{}(", catalog.inner.summary().name)?;
                write_exprs(args, arena, type_visitor, f)?;
                f.write_str(")")
            }
            ScalarExpression::If {
                condition,
                left_expr,
                right_expr,
                ..
            } => write!(
                f,
                "if {} ({}, {})",
                condition.explain(arena, type_visitor),
                left_expr.explain(arena, type_visitor),
                right_expr.explain(arena, type_visitor)
            ),
            ScalarExpression::IfNull {
                left_expr,
                right_expr,
                ..
            }
            | ScalarExpression::NullIf {
                left_expr,
                right_expr,
                ..
            } => write!(
                f,
                "ifnull({}, {})",
                left_expr.explain(arena, type_visitor),
                right_expr.explain(arena, type_visitor)
            ),
            ScalarExpression::Coalesce { exprs, .. } => {
                f.write_str("coalesce(")?;
                write_exprs(exprs, arena, type_visitor, f)?;
                f.write_str(")")
            }
            ScalarExpression::CaseWhen {
                operand_expr,
                expr_pairs,
                else_expr,
                ..
            } => {
                f.write_str("case ")?;
                if let Some(operand_expr) = operand_expr {
                    write!(f, "{} ", operand_expr.explain(arena, type_visitor))?;
                }
                for (index, (when_expr, then_expr)) in expr_pairs.iter().enumerate() {
                    if index > 0 {
                        f.write_str(" ")?;
                    }
                    write!(
                        f,
                        "when {} then {}",
                        when_expr.explain(arena, type_visitor),
                        then_expr.explain(arena, type_visitor)
                    )?;
                }
                f.write_str(" ")?;
                if let Some(else_expr) = else_expr {
                    write!(f, "else {} ", else_expr.explain(arena, type_visitor))?;
                }
                f.write_str("end")
            }
        }
    }
}

impl ExprRef {
    pub fn asc(self) -> SortField {
        SortField::from(self).asc()
    }

    pub fn desc(self) -> SortField {
        SortField::from(self).desc()
    }

    pub fn nulls_first(self) -> SortField {
        SortField::from(self).nulls_first()
    }

    pub fn nulls_last(self) -> SortField {
        SortField::from(self).nulls_last()
    }

    pub(crate) fn eq_ignore_colref_pos<A: MetaArena + ?Sized>(
        self,
        other: ExprRef,
        arena: &A,
    ) -> bool {
        eq_col::eq_ignore_colref_pos(self, other, arena)
    }

    pub(crate) fn clone_expression<A: MetaArena + ?Sized>(
        self,
        arena: &mut A,
    ) -> Result<ExprRef, DatabaseError> {
        let mut cloned = self;
        crate::expression::visitor_mut::ExprCloner.visit(&mut cloned, arena)?;
        Ok(cloned)
    }

    pub fn unpack_alias(self, arena: &(impl MetaArena + ?Sized)) -> ExprRef {
        if let ScalarExpression::Alias { expr, .. } = arena.expression(self) {
            expr.unpack_alias(arena)
        } else {
            self
        }
    }

    pub fn unpack_alias_ref<A: MetaArena + ?Sized>(self, arena: &A) -> &ScalarExpression {
        arena.expression(self.unpack_alias(arena))
    }

    pub fn any_referenced_column(
        self,
        arena: &(dyn MetaArena + '_),
        mut predicate: impl FnMut(&(dyn MetaArena + '_), &ColumnRef) -> bool,
    ) -> Result<bool, DatabaseError> {
        struct ColumnRefVisitor<'a, 'arena, F> {
            f: &'a mut F,
            any: bool,
            arena: &'a (dyn MetaArena + 'arena),
        }

        impl<F: FnMut(&(dyn MetaArena + '_), &ColumnRef) -> bool> ExprVisitor<dyn MetaArena + '_>
            for ColumnRefVisitor<'_, '_, F>
        {
            fn visit(
                &mut self,
                expr: ExprRef,
                arena: &(dyn MetaArena + '_),
            ) -> Result<(), DatabaseError> {
                if !self.any {
                    walk_expr(self, expr, arena)?;
                }
                Ok(())
            }

            fn visit_column_ref(&mut self, col: &ColumnRef, _: usize) -> Result<(), DatabaseError> {
                self.any = (self.f)(self.arena, col);
                Ok(())
            }
        }

        let mut visitor = ColumnRefVisitor {
            f: &mut predicate,
            any: false,
            arena,
        };
        visitor.visit(self, arena)?;
        Ok(visitor.any)
    }

    pub fn all_referenced_columns(
        self,
        arena: &(dyn MetaArena + '_),
        mut predicate: impl FnMut(&(dyn MetaArena + '_), &ColumnRef, usize) -> bool,
    ) -> Result<bool, DatabaseError> {
        struct ColumnRefVisitor<'a, 'arena, F> {
            f: &'a mut F,
            all: bool,
            arena: &'a (dyn MetaArena + 'arena),
        }

        impl<F: FnMut(&(dyn MetaArena + '_), &ColumnRef, usize) -> bool>
            ExprVisitor<dyn MetaArena + '_> for ColumnRefVisitor<'_, '_, F>
        {
            fn visit(
                &mut self,
                expr: ExprRef,
                arena: &(dyn MetaArena + '_),
            ) -> Result<(), DatabaseError> {
                if self.all {
                    walk_expr(self, expr, arena)?;
                }
                Ok(())
            }

            fn visit_column_ref(
                &mut self,
                col: &ColumnRef,
                position: usize,
            ) -> Result<(), DatabaseError> {
                self.all = (self.f)(self.arena, col, position);
                Ok(())
            }
        }

        let mut visitor = ColumnRefVisitor {
            f: &mut predicate,
            all: true,
            arena,
        };
        visitor.visit(self, arena)?;
        Ok(visitor.all)
    }

    pub fn has_agg_call(self, arena: &(dyn MetaArena + '_)) -> Result<bool, DatabaseError> {
        struct AggCallChecker {
            has_agg: bool,
        }
        impl ExprVisitor<dyn MetaArena + '_> for AggCallChecker {
            fn visit(
                &mut self,
                expr: ExprRef,
                arena: &(dyn MetaArena + '_),
            ) -> Result<(), DatabaseError> {
                if self.has_agg {
                    return Ok(());
                }
                walk_expr(self, expr, arena)
            }
            fn visit_agg(
                &mut self,
                _distinct: bool,
                _kind: &AggKind,
                args: &[ExprRef],
                _order_by: &[AggOrder],
                _ty: &LogicalType,
                arena: &(dyn MetaArena + '_),
            ) -> Result<(), DatabaseError> {
                for arg in args {
                    self.visit(*arg, arena)?;
                }
                self.has_agg = true;
                Ok(())
            }
        }
        let mut checker = AggCallChecker { has_agg: false };
        checker.visit(self, arena)?;
        Ok(checker.has_agg)
    }

    pub fn has_window_call(self, arena: &(dyn MetaArena + '_)) -> Result<bool, DatabaseError> {
        struct WindowCallChecker(bool);

        impl ExprVisitor<dyn MetaArena + '_> for WindowCallChecker {
            fn visit(
                &mut self,
                expr: ExprRef,
                arena: &(dyn MetaArena + '_),
            ) -> Result<(), DatabaseError> {
                if !self.0 {
                    walk_expr(self, expr, arena)?;
                }
                Ok(())
            }

            fn visit_window(
                &mut self,
                _window: &window::WindowCall,
                _arena: &(dyn MetaArena + '_),
            ) -> Result<(), DatabaseError> {
                self.0 = true;
                Ok(())
            }
        }

        let mut checker = WindowCallChecker(false);
        checker.visit(self, arena)?;
        Ok(checker.0)
    }

    pub fn output_name<A: MetaArena + ?Sized>(self, arena: &A) -> String {
        self.explain(arena, &DefaultTypeVisitor).to_string()
    }

    pub fn output_column_ref<A: MetaArena + ?Sized>(self, arena: &mut A) -> ColumnRef {
        match arena.expression(self) {
            ScalarExpression::ColumnRef { column, .. } => *column,
            ScalarExpression::Alias {
                alias: AliasType::Column(column),
                ..
            } => *column,
            _ => {
                let output_name = self.output_name(arena);
                let return_type = self.return_type(arena).into_owned();
                let column = ColumnCatalog::new(
                    output_name,
                    true,
                    // SAFETY: default expr must not be [`ScalarExpression::ColumnRef`]
                    ColumnDesc::new(return_type, None, false, None).unwrap(),
                );
                arena.alloc_column(column)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ReferenceSerialization)]
pub enum UnaryOperator {
    Plus,
    Minus,
    Not,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ReferenceSerialization)]
pub enum BinaryOperator {
    Plus,
    Minus,
    Multiply,
    Divide,

    Modulo,
    StringConcat,

    Gt,
    Lt,
    GtEq,
    LtEq,
    Spaceship,
    Eq,
    NotEq,
    Like(Option<char>),
    NotLike(Option<char>),

    And,
    Or,
}

impl fmt::Display for BinaryOperator {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        let like_op = |f: &mut Formatter, escape_char: &Option<char>| {
            if let Some(escape_char) = escape_char {
                write!(f, "(escape: {escape_char})")?;
            }
            Ok(())
        };

        match self {
            BinaryOperator::Plus => write!(f, "+"),
            BinaryOperator::Minus => write!(f, "-"),
            BinaryOperator::Multiply => write!(f, "*"),
            BinaryOperator::Divide => write!(f, "/"),
            BinaryOperator::Modulo => write!(f, "mod"),
            BinaryOperator::StringConcat => write!(f, "&"),
            BinaryOperator::Gt => write!(f, ">"),
            BinaryOperator::Lt => write!(f, "<"),
            BinaryOperator::GtEq => write!(f, ">="),
            BinaryOperator::LtEq => write!(f, "<="),
            BinaryOperator::Spaceship => write!(f, "<=>"),
            BinaryOperator::Eq => write!(f, "="),
            BinaryOperator::NotEq => write!(f, "!="),
            BinaryOperator::And => write!(f, "&&"),
            BinaryOperator::Or => write!(f, "||"),
            BinaryOperator::Like(escape_char) => {
                write!(f, "like")?;
                like_op(f, escape_char)
            }
            BinaryOperator::NotLike(escape_char) => {
                write!(f, "not like")?;
                like_op(f, escape_char)
            }
        }
    }
}

impl fmt::Display for UnaryOperator {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        match self {
            UnaryOperator::Plus => write!(f, "+"),
            UnaryOperator::Minus => write!(f, "-"),
            UnaryOperator::Not => write!(f, "!"),
        }
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod test {
    use crate::catalog::{ColumnCatalog, ColumnDesc};
    use crate::db::test::build_table;
    use crate::db::{ScalaFunctions, TableFunctions};
    use crate::errors::DatabaseError;
    use crate::expression::agg::AggKind;
    use crate::expression::function::scala::{
        ArcScalarFunctionImpl, ScalarFunction, ScalarFunctionImpl,
    };
    use crate::expression::function::table::{
        ArcTableFunctionImpl, TableFunction, TableFunctionCatalog, TableFunctionImpl,
    };
    use crate::expression::window::{WindowCall, WindowFunction, WindowFunctionKind, WindowSpec};
    use crate::expression::TrimWhereField;
    use crate::expression::{AliasType, BinaryOperator, ScalarExpression, UnaryOperator};
    use crate::function::current_date::CurrentDate;
    use crate::function::numbers::Numbers;
    use crate::planner::operator::sort::SortField;
    use crate::planner::{ExprRef, MetaArena, PlanArena, TableArenaCell};
    use crate::serdes::{ReferenceDecodeContext, ReferenceSerialization};
    use crate::storage::TestTransaction;
    use crate::storage::{Storage, StorageTransaction};
    use crate::types::evaluator::{binary_create, cast_create, unary_create};
    use crate::types::value::{DataValue, Utf8Type};
    use crate::types::CharLengthUnits;
    use crate::types::LogicalType;
    use std::borrow::Cow;
    use std::io::{Cursor, Seek, SeekFrom};

    #[test]
    async fn test_serialization() -> Result<(), DatabaseError> {
        fn fn_assert(
            cursor: &mut Cursor<Vec<u8>>,
            expr: ScalarExpression,
            drive: Option<&mut ReferenceDecodeContext<'_, TestTransaction>>,
            arena: &mut (dyn MetaArena + '_),
        ) -> Result<(), DatabaseError> {
            let expr = arena.alloc_expression(expr);
            expr.encode(cursor, false, arena)?;

            cursor.seek(SeekFrom::Start(0))?;
            let decoded = ExprRef::decode(cursor, drive, arena)?;
            assert!(
                decoded.eq_ignore_colref_pos(expr, arena),
                "decoded expression does not match: decoded={decoded:?}, expected={expr:?}",
            );
            cursor.seek(SeekFrom::Start(0))?;

            Ok(())
        }

        let storage = crate::storage::new_test_storage().await;
        let mut transaction = storage.transaction()?;
        let mut names = crate::storage::NameMapping::default();
        let mut table_cache = crate::storage::TableCache::default();
        let table_arena = TableArenaCell::default();
        let mut scala_functions = ScalaFunctions::default();
        let current_date = CurrentDate::new();
        scala_functions.insert(current_date.summary().clone(), current_date);
        let mut table_functions = TableFunctions::default();
        let aggregate_functions = Default::default();
        let numbers = Numbers::new();
        let mut schema = Vec::new();
        numbers.output_schema_into(table_arena.borrow_mut(), &mut schema);
        table_functions.insert(
            numbers.summary().clone(),
            TableFunctionCatalog {
                schema,
                inner: ArcTableFunctionImpl(numbers),
            },
        );
        let mut plan_arena = PlanArena::new(&table_arena);
        build_table(
            &mut names,
            &mut table_cache,
            &mut transaction,
            &mut plan_arena,
        )
        .await?;
        let mut plan_arena = PlanArena::new(&table_arena);

        let mut cursor = Cursor::new(Vec::new());
        let c3_column = {
            let table = transaction.table(&names, &table_cache, "t1")?.unwrap();
            table.get_column_by_name("c3").unwrap().1
        };
        let mut context = ReferenceDecodeContext::with_functions(
            &scala_functions,
            &table_functions,
            &aggregate_functions,
        );
        let empty = plan_arena.alloc_expression(ScalarExpression::Empty);

        fn_assert(
            &mut cursor,
            ScalarExpression::Constant(DataValue::Null),
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Constant(DataValue::Int32(42)),
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Constant(DataValue::Utf8 {
                value: "hello".into(),
                ty: Utf8Type::Variable(None),
                unit: CharLengthUnits::Characters,
            }),
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::column_expr(c3_column, 0),
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::column_expr(
                plan_arena.alloc_column(ColumnCatalog::new(
                    "c4".to_string(),
                    false,
                    ColumnDesc::new(LogicalType::Boolean, None, false, None)?,
                )),
                1,
            ),
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Alias {
                expr: empty,
                alias: AliasType::Name("Hello".to_string()),
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Alias {
                expr: empty,
                alias: AliasType::Column(c3_column),
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::TypeCast {
                expr: empty,
                ty: LogicalType::Integer,
                evaluator: Some(cast_create(&LogicalType::Integer, &LogicalType::Integer)?),
                is_try: false,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::TypeCast {
                expr: empty,
                ty: LogicalType::Integer,
                evaluator: Some(cast_create(&LogicalType::Integer, &LogicalType::Integer)?),
                is_try: true,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::IsNull {
                negated: true,
                expr: empty,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Unary {
                op: UnaryOperator::Plus,
                expr: empty,
                evaluator: Some(unary_create(
                    Cow::Owned(LogicalType::Boolean),
                    UnaryOperator::Not,
                )?),
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Unary {
                op: UnaryOperator::Plus,
                expr: empty,
                evaluator: None,
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Binary {
                op: BinaryOperator::Plus,
                left_expr: empty,
                right_expr: empty,
                evaluator: Some(
                    binary_create(Cow::Owned(LogicalType::Integer), BinaryOperator::Plus).unwrap(),
                ),
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Binary {
                op: BinaryOperator::Plus,
                left_expr: empty,
                right_expr: empty,
                evaluator: None,
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::AggCall {
                distinct: true,
                kind: AggKind::Avg,
                args: vec![empty],
                order_by: Vec::new(),
                ty: LogicalType::Double,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::In {
                negated: true,
                expr: empty,
                args: vec![empty],
                evaluator: None,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Between {
                negated: true,
                expr: empty,
                left_expr: empty,
                right_expr: empty,
                left_evaluator: None,
                right_evaluator: None,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::SubString {
                expr: empty,
                for_expr: Some(empty),
                from_expr: Some(empty),
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::SubString {
                expr: empty,
                for_expr: None,
                from_expr: Some(empty),
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::SubString {
                expr: empty,
                for_expr: None,
                from_expr: None,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Position {
                expr: empty,
                in_expr: empty,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Trim {
                expr: empty,
                trim_what_expr: Some(empty),
                trim_where: Some(TrimWhereField::Both),
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Trim {
                expr: empty,
                trim_what_expr: None,
                trim_where: Some(TrimWhereField::Both),
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Trim {
                expr: empty,
                trim_what_expr: None,
                trim_where: None,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Empty,
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Tuple(vec![empty]),
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::ScalaFunction(ScalarFunction {
                args: vec![empty],
                inner: ArcScalarFunctionImpl(CurrentDate::new()),
            }),
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::TableFunction(TableFunction {
                args: vec![empty],
                catalog: TableFunctionCatalog {
                    schema: Vec::new(),
                    inner: ArcTableFunctionImpl(Numbers::new()),
                },
            }),
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::If {
                condition: empty,
                left_expr: empty,
                right_expr: empty,
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::IfNull {
                left_expr: empty,
                right_expr: empty,
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::NullIf {
                left_expr: empty,
                right_expr: empty,
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::Coalesce {
                exprs: vec![empty],
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::CaseWhen {
                operand_expr: Some(empty),
                expr_pairs: vec![(empty, empty)],
                else_expr: Some(empty),
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        let one = plan_arena.alloc_expression(ScalarExpression::Constant(1.into()));
        let two = plan_arena.alloc_expression(ScalarExpression::Constant(2.into()));
        let three = plan_arena.alloc_expression(ScalarExpression::Constant(3.into()));
        fn_assert(
            &mut cursor,
            ScalarExpression::CaseWhen {
                operand_expr: None,
                expr_pairs: vec![(empty, empty)],
                else_expr: Some(empty),
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::CaseWhen {
                operand_expr: None,
                expr_pairs: vec![(empty, empty)],
                else_expr: None,
                ty: LogicalType::Integer,
            },
            Some(&mut context),
            &mut plan_arena,
        )?;
        fn_assert(
            &mut cursor,
            ScalarExpression::WindowCall(WindowCall {
                function: WindowFunction {
                    kind: WindowFunctionKind::Aggregate(AggKind::Sum),
                    args: vec![one],
                    ty: LogicalType::Integer,
                },
                spec: WindowSpec {
                    partition_by: vec![two],
                    order_by: vec![SortField::from(three).desc()],
                },
            }),
            Some(&mut context),
            &mut plan_arena,
        )?;

        Ok(())
    }
}
// GRCOV_EXCL_STOP
