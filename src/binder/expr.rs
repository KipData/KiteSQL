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

use crate::ast::OrderByExpr;
use crate::dialect::SqlDialect;
use crate::errors::DatabaseError;
use crate::expression;
use crate::expression::agg::{AggKind, AggOrder};

use super::{Binder, BinderContext, BoundScalarQuery, QueryBindStep, SubQueryType};
use crate::dialect::ComputeTypes;
use crate::expression::function::aggregate::ArcAggFunctionImpl;
use crate::expression::function::scala::{ArcScalarFunctionImpl, ScalarFunction};
use crate::expression::function::table::TableFunction;
use crate::expression::function::FunctionSummary;
use crate::expression::simplify::ConstantCalculator;
use crate::expression::visitor_mut::ExprVisitorMut;
use crate::expression::{AliasType, ScalarExpression, TypeCast};
use crate::planner::operator::mark_apply::MarkApplyQuantifier;
use crate::planner::operator::scalar_subquery::ScalarSubqueryOperator;
use crate::planner::{ExprRef, LogicalPlan, MetaArena, PlanArena};
use crate::storage::StorageTransaction;
use crate::types::evaluator::cast::cast_create;
use crate::types::value::{DataValue, Utf8Type};
use crate::types::{CharLengthUnits, LogicalType};
use std::borrow::Cow;
use std::{iter, slice};

macro_rules! try_default {
    ($table_name:expr, $column_name:expr) => {
        if let (None, "default") = ($table_name, $column_name.as_ref()) {
            return Ok(ScalarExpression::Empty);
        }
    };
}

impl<'a, T: StorageTransaction, A: AsRef<[(usize, LogicalType)]>, D: SqlDialect>
    Binder<'a, '_, T, A, D>
{
    pub(crate) fn bind_temp_table(
        &mut self,
        expr: ScalarExpression,
        sub_query: LogicalPlan,
        correlated: bool,
        arena: &mut PlanArena,
    ) -> Result<(ScalarExpression, LogicalPlan), DatabaseError> {
        let (exprs, is_tuple) = match expr {
            ScalarExpression::Tuple(exprs) => (exprs, true),
            expr => (vec![arena.alloc_expression(expr)], false),
        };
        let mut alias_exprs = Vec::with_capacity(exprs.len());
        let mut alias_refs = Vec::with_capacity(exprs.len());

        for (position, expr) in exprs.into_iter().enumerate() {
            let (alias_expr, alias_ref) = self.bind_temp_table_alias(expr, position, arena);
            // The projection evaluates against the subquery-local tuple, while a
            // correlated predicate evaluates `expr` against the combined tuple.
            // Clone the complete expression graph so position rewrites in either
            // context do not mutate the other one through shared ExprRefs.
            let projection_alias = arena.alloc_expression(alias_expr).clone_expression(arena)?;
            if !is_tuple {
                let alias_plan = Self::build_project_plan(sub_query, vec![projection_alias]);
                // An uncorrelated predicate reads the column produced by the projection.
                let predicate = if correlated { expr } else { alias_ref };
                return Ok((arena.expression(predicate).clone(), alias_plan));
            }

            alias_exprs.push(projection_alias);
            alias_refs.push(alias_ref);
        }

        let alias_plan = Self::build_project_plan(sub_query, alias_exprs);
        Ok((ScalarExpression::Tuple(alias_refs), alias_plan))
    }

    pub(crate) fn bind_temp_table_alias(
        &mut self,
        expr: ExprRef,
        position: usize,
        arena: &mut PlanArena,
    ) -> (ScalarExpression, ExprRef) {
        let output_column = expr.output_column_ref(arena);
        let mut alias_column = arena.clone_column(output_column);
        alias_column.set_source(arena.alloc_source(), 0, true);

        let alias_column = arena.alloc_column(alias_column);
        let alias_ref =
            arena.alloc_expression(ScalarExpression::column_expr(alias_column, position));
        (
            ScalarExpression::Alias {
                expr,
                alias: AliasType::Column(alias_column),
            },
            alias_ref,
        )
    }

    pub(crate) fn bind_subquery_plan<'arena, F>(
        &mut self,
        arena: &mut PlanArena<'arena>,
        build: F,
    ) -> Result<(LogicalPlan, bool), DatabaseError>
    where
        F: FnOnce(
            &mut Binder<'a, '_, T, A, D>,
            &mut PlanArena<'arena>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        let mut binder = Binder::new(self.context.fork_empty(), self.args, Some(&self.context));
        let sub_query = build(&mut binder, arena)?;
        let correlated = binder.context.has_join_outer_ref();
        Ok((sub_query, correlated))
    }

    pub(crate) fn bind_subquery_plan_with_output<'arena, F>(
        &mut self,
        value_ty: Option<&LogicalType>,
        arena: &mut PlanArena<'arena>,
        build: F,
    ) -> Result<(LogicalPlan, ScalarExpression, bool), DatabaseError>
    where
        F: FnOnce(
            &mut Binder<'a, '_, T, A, D>,
            &mut PlanArena<'arena>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        let (mut sub_query, correlated) = self.bind_subquery_plan(arena, build)?;
        let sub_query_schema = sub_query.output_schema(arena);

        let fn_check = |len: usize| {
            if sub_query_schema.len() != len {
                return Err(DatabaseError::MisMatch(
                    "expects only one expression to be returned",
                    "the expression returned by the subquery",
                ));
            }
            Ok(())
        };

        let expr = if let Some(LogicalType::Tuple(tys)) = value_ty {
            fn_check(tys.len())?;

            let columns = sub_query_schema
                .iter()
                .enumerate()
                .map(|(position, column)| {
                    arena.alloc_expression(ScalarExpression::column_expr(*column, position))
                })
                .collect::<Vec<_>>();
            ScalarExpression::Tuple(columns)
        } else {
            fn_check(1)?;

            ScalarExpression::column_expr(sub_query_schema[0], 0)
        };
        Ok((sub_query, expr, correlated))
    }

    pub(crate) fn bind_scalar_subquery_plan<'arena, F>(
        &mut self,
        arena: &mut PlanArena<'arena>,
        build: F,
    ) -> Result<ScalarExpression, DatabaseError>
    where
        F: FnOnce(
            &mut Binder<'a, '_, T, A, D>,
            &mut PlanArena<'arena>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        let mut child_context = self.context.fork_empty();
        child_context.capture_scalar_outer = true;
        let mut binder = Binder::new(child_context, self.args, Some(&self.context));
        let mut sub_query = build(&mut binder, arena)?;
        let param_bindings = binder.context.scalar_outer_bindings;
        if !param_bindings.is_empty() && self.context.capture_scalar_outer {
            return Err(DatabaseError::UnsupportedStmt(
                "nested correlated scalar queries are not supported yet".into(),
            ));
        }
        if !param_bindings.is_empty() && self.context.step_now() != QueryBindStep::Project {
            return Err(DatabaseError::UnsupportedStmt(
                "correlated scalar subqueries currently require the SELECT list".into(),
            ));
        }
        let schema = sub_query.output_schema(arena);
        if schema.len() != 1 {
            return Err(DatabaseError::MisMatch(
                "expects only one expression to be returned",
                "the expression returned by the subquery",
            ));
        }
        let ty = arena.column(schema[0]).datatype().clone();
        let id = arena.alloc_scalar_query_ref(!param_bindings.is_empty());
        let value = arena.alloc_expression(if param_bindings.is_empty() {
            ScalarExpression::InitValue { id, ty: ty.clone() }
        } else {
            ScalarExpression::OuterValue { id, ty: ty.clone() }
        });
        self.context.scalar_queries.push(BoundScalarQuery {
            value,
            step: self.context.step_now(),
            plan: ScalarSubqueryOperator::build(sub_query),
            param_bindings,
        });
        Ok(arena.expression(value).clone())
    }

    pub(crate) fn bind_exists_subquery_plan<'arena, F>(
        &mut self,
        negated: bool,
        arena: &mut PlanArena<'arena>,
        build: F,
    ) -> Result<ScalarExpression, DatabaseError>
    where
        F: FnOnce(
            &mut Binder<'a, '_, T, A, D>,
            &mut PlanArena<'arena>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        if !self.context.is_step(&QueryBindStep::Where) {
            return Err(DatabaseError::UnsupportedStmt(
                "EXISTS subqueries can only appear in `WHERE`".to_string(),
            ));
        }

        let (sub_query, correlated) = self.bind_subquery_plan(arena, build)?;
        let marker = arena.alloc_expression(ScalarExpression::Constant(DataValue::Boolean(true)));
        let (_, marker_ref) = self.bind_temp_table_alias(marker, 0, arena);
        let output_column = marker_ref.output_column_ref(arena);
        self.context.sub_query(SubQueryType::ExistsSubQuery {
            plan: sub_query,
            correlated,
            output_column,
        });
        if negated {
            Ok(ScalarExpression::Unary {
                op: expression::UnaryOperator::Not,
                expr: marker_ref,
                evaluator: None,
                ty: LogicalType::Boolean,
            })
        } else {
            Ok(ScalarExpression::column_expr(output_column, 0))
        }
    }

    pub(crate) fn bind_quantified_subquery_plan<'arena, F>(
        &mut self,
        quantifier: MarkApplyQuantifier,
        negated: bool,
        left_expr: ExprRef,
        compare_op: expression::BinaryOperator,
        arena: &mut PlanArena<'arena>,
        build: F,
    ) -> Result<ScalarExpression, DatabaseError>
    where
        F: FnOnce(
            &mut Binder<'a, '_, T, A, D>,
            &mut PlanArena<'arena>,
        ) -> Result<LogicalPlan, DatabaseError>,
    {
        let left_ty = left_expr.return_type(arena).into_owned();
        let (sub_query, column, correlated) =
            self.bind_subquery_plan_with_output(Some(&left_ty), arena, build)?;

        if !matches!(
            self.context.step_now(),
            QueryBindStep::Where | QueryBindStep::Project
        ) {
            return Err(DatabaseError::UnsupportedStmt(
                "quantified subqueries require WHERE or SELECT list".into(),
            ));
        }
        if correlated && self.context.is_step(&QueryBindStep::Project) {
            return Err(DatabaseError::UnsupportedStmt(
                "correlated quantified subqueries in SELECT are not supported yet".into(),
            ));
        }

        let (alias_expr, sub_query) = self.bind_temp_table(column, sub_query, correlated, arena)?;
        let alias_expr = arena.alloc_expression(alias_expr);
        let predicate = ScalarExpression::Binary {
            op: compare_op,
            left_expr,
            right_expr: alias_expr,
            evaluator: None,
            ty: LogicalType::Boolean,
        };
        let marker = arena.alloc_expression(ScalarExpression::Constant(DataValue::Boolean(true)));
        let (_, marker_ref) = self.bind_temp_table_alias(marker, 0, arena);
        let output_column = marker_ref.output_column_ref(arena);
        self.context.sub_query(SubQueryType::QuantifiedSubQuery {
            quantifier,
            negated,
            plan: sub_query,
            correlated,
            output_column,
            predicate,
        });

        if negated {
            Ok(ScalarExpression::Unary {
                op: expression::UnaryOperator::Not,
                expr: marker_ref,
                evaluator: None,
                ty: LogicalType::Boolean,
            })
        } else {
            Ok(ScalarExpression::column_expr(output_column, 0))
        }
    }

    pub(crate) fn bind_column_ref_by_name(
        &mut self,
        table_name: Option<&str>,
        column_name: &str,
        bind_table_name: Option<&str>,
        arena: &mut PlanArena,
    ) -> Result<ScalarExpression, DatabaseError> {
        if table_name.is_none() {
            // SELECT expressions and WHERE read input columns, not a same-named output alias.
            if bind_table_name.is_none()
                && matches!(
                    self.context.step_now(),
                    QueryBindStep::Project | QueryBindStep::Where
                )
            {
                let input = match self.context.using.get(column_name) {
                    Some(column) => Some(column.visible_expr(arena)?),
                    None => self.context.resolve_column(column_name, None, arena)?,
                };
                if let Some(input) = input {
                    return Ok(input);
                }
            }
            if let Some((_, expr)) = self
                .context
                .expr_aliases
                .iter()
                .find(|((table, column), _)| table.is_none() && column == column_name)
            {
                // ORDER BY evaluates the alias against projection output, while
                // the select expression is rewritten against projection input.
                // Keep their position-sensitive expression graphs independent.
                return Ok(ScalarExpression::Alias {
                    expr: expr.clone_expression(arena)?,
                    alias: AliasType::Name(column_name.to_string()),
                });
            }
        }
        if self.context.allow_default {
            try_default!(&table_name, column_name);
        }
        if let Some(table) = table_name.or(bind_table_name) {
            let mut is_outer = false;
            let expr = match self.context.resolve_column(column_name, Some(table), arena) {
                Ok(expr) => expr,
                Err(err @ DatabaseError::InvalidTable { .. }) => {
                    if let Some(parent) = self.parent {
                        self.context.mark_join_outer_ref();
                        is_outer = true;
                        parent.resolve_column(column_name, Some(table), arena)?
                    } else {
                        return Err(err);
                    }
                }
                Err(err) => return Err(err),
            }
            .ok_or_else(|| DatabaseError::column_not_found(column_name.to_string()))?;
            if is_outer && self.context.capture_scalar_outer {
                return self.capture_scalar_outer(expr, arena);
            }
            Ok(expr)
        } else {
            // handle col syntax
            let mut find_visible_column =
                |context: &BinderContext<'a, T, D>| -> Result<Option<ScalarExpression>, DatabaseError> {
                    match context.using.get(column_name) {
                        Some(using_column) => using_column.visible_expr(arena).map(Some),
                        None => context.resolve_column(column_name, None, arena),
                    }
                };
            let mut got_column = find_visible_column(&self.context)?;
            if got_column.is_none() {
                if let Some(parent) = self.parent {
                    self.context.mark_join_outer_ref();
                    got_column = find_visible_column(parent)?;
                    if self.context.capture_scalar_outer {
                        if let Some(expr) = got_column {
                            return self.capture_scalar_outer(expr, arena);
                        }
                    }
                }
            }
            match got_column {
                Some(column) => Ok(column),
                None => Err(DatabaseError::column_not_found(column_name.to_string())),
            }
        }
    }

    fn capture_scalar_outer(
        &mut self,
        expr: ScalarExpression,
        arena: &mut PlanArena,
    ) -> Result<ScalarExpression, DatabaseError> {
        let ty = expr.return_type(arena).into_owned();
        let id = arena.alloc_scalar_query_ref(false);
        let source = arena.alloc_expression(expr);
        self.context.scalar_outer_bindings.push((id, source));
        Ok(ScalarExpression::OuterParam { id, ty })
    }

    pub(crate) fn bind_binary_op_expr(
        &mut self,
        mut left_expr: ExprRef,
        mut right_expr: ExprRef,
        op: expression::BinaryOperator,
        arena: &mut PlanArena,
    ) -> Result<ScalarExpression, DatabaseError> {
        if matches!(
            op,
            expression::BinaryOperator::Gt
                | expression::BinaryOperator::Lt
                | expression::BinaryOperator::GtEq
                | expression::BinaryOperator::LtEq
                | expression::BinaryOperator::Eq
                | expression::BinaryOperator::NotEq
        ) {
            self.coerce_comparison_operands(
                &mut left_expr,
                slice::from_mut(&mut right_expr),
                arena,
            )?;
        }
        // The dialect may cast the operands of an arithmetic operator, and its result.
        let ComputeTypes { compute, result } = {
            let dialect = self.context.dialect;
            let left_ty = left_expr.return_type(arena);
            let right_ty = right_expr.return_type(arena);
            match op {
                expression::BinaryOperator::Plus => dialect.plus_types(&left_ty, &right_ty),
                expression::BinaryOperator::Minus => dialect.minus_types(&left_ty, &right_ty),
                expression::BinaryOperator::Multiply => dialect.multiply_types(&left_ty, &right_ty),
                expression::BinaryOperator::Divide => dialect.divide_types(&left_ty, &right_ty),
                expression::BinaryOperator::Modulo => dialect.modulo_types(&left_ty, &right_ty),
                _ => ComputeTypes::default(),
            }
        };
        if let Some(compute) = compute {
            left_expr = left_expr.type_cast(Cow::Borrowed(&compute), arena)?;
            right_expr = right_expr.type_cast(Cow::Owned(compute), arena)?;
        }
        let left_ty = left_expr.return_type(arena);
        let right_ty = right_expr.return_type(arena);
        let ty = match &op {
            expression::BinaryOperator::Plus
            | expression::BinaryOperator::Minus
            | expression::BinaryOperator::Multiply
            | expression::BinaryOperator::Modulo => {
                LogicalType::max_logical_type(&left_ty, &right_ty)?.into_owned()
            }
            expression::BinaryOperator::Divide => {
                let ty = LogicalType::max_logical_type(&left_ty, &right_ty)?.into_owned();
                if ty.is_signed_numeric()
                    || ty.is_unsigned_numeric()
                    || matches!(ty, LogicalType::Decimal(..))
                {
                    ty
                } else {
                    LogicalType::Double
                }
            }
            expression::BinaryOperator::Gt
            | expression::BinaryOperator::Lt
            | expression::BinaryOperator::GtEq
            | expression::BinaryOperator::LtEq
            | expression::BinaryOperator::Eq
            | expression::BinaryOperator::NotEq
            | expression::BinaryOperator::Like(_)
            | expression::BinaryOperator::NotLike(_)
            | expression::BinaryOperator::And
            | expression::BinaryOperator::Or => LogicalType::Boolean,
            expression::BinaryOperator::StringConcat => {
                LogicalType::Varchar(None, CharLengthUnits::Characters)
            }
            op => return Err(DatabaseError::UnsupportedStmt(format!("{op}"))),
        };

        let binary = ScalarExpression::Binary {
            op,
            left_expr,
            right_expr,
            evaluator: None,
            ty,
        };
        match result {
            Some(result) => binary.type_cast(Cow::Owned(result), arena),
            None => Ok(binary),
        }
    }

    pub(crate) fn coerce_comparison_operands(
        &self,
        left: &mut ExprRef,
        rest: &mut [ExprRef],
        arena: &mut PlanArena,
    ) -> Result<(), DatabaseError> {
        let dialect = self.context.dialect;
        let mut ty = left.return_type(arena).into_owned();
        let mut coerced = false;
        for operand in rest.iter() {
            let operand_ty = operand.return_type(arena);
            ty = match dialect.comparison_type(&ty, &operand_ty) {
                Some(dialect_ty) => {
                    coerced = true;
                    dialect_ty
                }
                None => LogicalType::max_logical_type(&ty, &operand_ty)?.into_owned(),
            };
        }
        if coerced {
            for operand in iter::once(left).chain(rest.iter_mut()) {
                *operand = operand.type_cast(Cow::Borrowed(&ty), arena)?;
            }
        }
        Ok(())
    }

    pub(crate) fn bind_cast(
        &self,
        mut expr: ScalarExpression,
        ty: LogicalType,
        arena: &mut PlanArena,
    ) -> Result<ScalarExpression, DatabaseError> {
        if matches!(ty, LogicalType::Char(..) | LogicalType::Varchar(..))
            && expr.return_type(arena).as_ref() == &LogicalType::Boolean
        {
            let dialect = self.context.dialect;
            let on_true = dialect.boolean_text(true);
            let on_false = dialect.boolean_text(false);
            if on_true.is_some() || on_false.is_some() {
                let mut branch = |value: bool, text: &str| {
                    (
                        arena.alloc_expression(value.into()),
                        arena.alloc_expression(text.into()),
                    )
                };
                let expr_pairs = vec![
                    branch(true, on_true.unwrap_or("true")),
                    branch(false, on_false.unwrap_or("false")),
                ];
                expr = ScalarExpression::CaseWhen {
                    operand_expr: Some(arena.alloc_expression(expr)),
                    expr_pairs,
                    else_expr: None,
                    ty: LogicalType::Varchar(None, CharLengthUnits::Characters),
                };
            }
        }
        expr.type_cast(Cow::Owned(ty), arena)
    }

    pub(crate) fn bind_unary_op_expr(
        &mut self,
        mut expr: ExprRef,
        op: expression::UnaryOperator,
        arena: &mut PlanArena,
    ) -> Result<ScalarExpression, DatabaseError> {
        if op == expression::UnaryOperator::Plus {
            let ty = expr.return_type(arena);
            if ty.is_numeric()
                || matches!(
                    ty.as_ref(),
                    LogicalType::SqlNull | LogicalType::Char(..) | LogicalType::Varchar(..)
                )
            {
                return Ok(arena.expression(expr).clone());
            }
            return Err(DatabaseError::UnsupportedUnaryOperator(ty.into_owned(), op));
        }
        let ty = if let expression::UnaryOperator::Not = op {
            // The boolean evaluator assumes a boolean operand, and constant folding
            // picks it from the result type, so a non-boolean operand must fail here.
            let ty = expr.return_type(arena);
            if !matches!(ty.as_ref(), LogicalType::Boolean | LogicalType::SqlNull) {
                return Err(DatabaseError::UnsupportedUnaryOperator(ty.into_owned(), op));
            }
            LogicalType::Boolean
        } else {
            let ty = expr.return_type(arena).into_owned();
            // Negate unsigned operands in a wider signed type, and declare that type, so
            // parents (casts, comparisons) see the type the value actually has.
            match ty.unsigned_negation_type() {
                Some(signed_ty) if op == expression::UnaryOperator::Minus => {
                    expr = expr.type_cast(Cow::Borrowed(&signed_ty), arena)?;
                    signed_ty
                }
                _ => ty,
            }
        };

        Ok(ScalarExpression::Unary {
            op,
            expr,
            evaluator: None,
            ty,
        })
    }

    pub(crate) fn bind_aggregate_function(
        &mut self,
        kind: AggKind,
        mut args: Vec<ExprRef>,
        is_distinct: bool,
        order_by: &[OrderByExpr],
        arena: &mut PlanArena,
    ) -> Result<ScalarExpression, DatabaseError> {
        let ty = match &kind {
            // `resolve_aggregate_function` checked and cast the arguments, and the aggregate
            // declares its result type, so the dialect casts neither.
            AggKind::Udf(function) => {
                let name = &function.summary().name;
                if is_distinct {
                    return Err(DatabaseError::UnsupportedStmt(format!(
                        "DISTINCT is not supported by the user-defined aggregate {name}()"
                    )));
                }
                // The arguments after the row arguments are read once, when the accumulator is
                // created. Folding drops the casts to the parameter types.
                let row_args = kind.row_args(args.len());
                for (index, arg) in args.iter_mut().enumerate().skip(row_args) {
                    ConstantCalculator.visit(arg, arena)?;
                    if !matches!(arena.expression(*arg), ScalarExpression::Constant(_)) {
                        return Err(DatabaseError::UnsupportedStmt(format!(
                            "argument {} of {name}() must be a constant",
                            index + 1
                        )));
                    }
                }
                function.return_type().clone()
            }
            kind => {
                match (kind, args.as_slice()) {
                    (AggKind::GroupConcat, [_, separator]) => {
                        if !matches!(arena.expression(*separator), ScalarExpression::Constant(_)) {
                            return Err(DatabaseError::UnsupportedStmt(
                                "the group_concat() separator must be a constant".to_string(),
                            ));
                        }
                    }
                    (_, [_]) => (),
                    (kind, _) => {
                        let (parameters, expected) = match kind {
                            AggKind::Count => ("number of count() parameters", "1"),
                            AggKind::Sum => ("number of sum() parameters", "1"),
                            AggKind::Min => ("number of min() parameters", "1"),
                            AggKind::Max => ("number of max() parameters", "1"),
                            AggKind::Avg => ("number of avg() parameters", "1"),
                            AggKind::Total => ("number of total() parameters", "1"),
                            AggKind::GroupConcat => {
                                ("number of group_concat() parameters", "1 or 2")
                            }
                            AggKind::Udf(_) => unreachable!("bound above"),
                        };
                        return Err(DatabaseError::MisMatch(parameters, expected));
                    }
                }
                // The dialect may cast the value the aggregate reads, its first argument, and
                // its result.
                let ComputeTypes { compute, result } = self
                    .context
                    .dialect
                    .aggregate_types(kind.clone(), &args[0].return_type(arena));
                if let Some(compute) = compute {
                    args[0] = args[0].type_cast(Cow::Owned(compute), arena)?;
                }
                let computed = kind.return_type(&args[0].return_type(arena));
                match result {
                    Some(result) => {
                        // Fails here rather than when the accumulator is built.
                        cast_create(&computed, &result)?;
                        result
                    }
                    None => computed,
                }
            }
        };
        // Only an aggregate whose result depends on the order it reads its input in keeps its
        // order keys, after its other arguments. The others' order keys are bound to check them.
        let keeps_order = match &kind {
            AggKind::GroupConcat => true,
            AggKind::Udf(function) => function.order_sensitive(),
            _ => false,
        };
        let mut orders = Vec::new();
        for order_by in order_by {
            let expr = self.bind_expr(&order_by.expr, arena)?;
            if keeps_order {
                args.push(arena.alloc_expression(expr));
                orders.push(AggOrder {
                    asc: order_by.asc.unwrap_or(true),
                    nulls_first: order_by.nulls_first.unwrap_or(false),
                });
            }
        }
        Ok(ScalarExpression::AggCall {
            distinct: is_distinct,
            kind,
            args,
            order_by: orders,
            ty,
        })
    }

    pub(crate) fn bind_function_call(
        &mut self,
        function_name: String,
        mut args: Vec<ExprRef>,
        arena: &mut PlanArena,
    ) -> Result<ScalarExpression, DatabaseError> {
        let table_function_source = std::mem::take(&mut self.table_function_source);
        match function_name.as_str() {
            "if" => {
                if args.len() != 3 {
                    return Err(DatabaseError::MisMatch("number of if() parameters", "3"));
                }
                let ty = Self::return_type(&args[1], &args[2], arena)?;
                let right_expr = args.pop().unwrap();
                let left_expr = args.pop().unwrap();
                let condition = args.pop().unwrap();

                return Ok(ScalarExpression::If {
                    condition,
                    left_expr,
                    right_expr,
                    ty,
                });
            }
            "nullif" => {
                if args.len() != 2 {
                    return Err(DatabaseError::MisMatch(
                        "number of nullif() parameters",
                        "3",
                    ));
                }
                let ty = Self::return_type(&args[0], &args[1], arena)?;
                let right_expr = args.pop().unwrap();
                let left_expr = args.pop().unwrap();

                return Ok(ScalarExpression::NullIf {
                    left_expr,
                    right_expr,
                    ty,
                });
            }
            "ifnull" => {
                if args.len() != 2 {
                    return Err(DatabaseError::MisMatch(
                        "number of ifnull() parameters",
                        "3",
                    ));
                }
                let ty = Self::return_type(&args[0], &args[1], arena)?;
                let right_expr = args.pop().unwrap();
                let left_expr = args.pop().unwrap();

                return Ok(ScalarExpression::IfNull {
                    left_expr,
                    right_expr,
                    ty,
                });
            }
            "coalesce" => {
                let mut ty = LogicalType::SqlNull;

                if !args.is_empty() {
                    ty = args[0].return_type(arena).into_owned();

                    for arg in args.iter_mut() {
                        let temp_ty = arg.return_type(arena).into_owned();

                        if temp_ty == LogicalType::SqlNull {
                            continue;
                        }
                        if ty == LogicalType::SqlNull && temp_ty != LogicalType::SqlNull {
                            ty = temp_ty;
                        } else if ty != temp_ty {
                            ty = LogicalType::max_logical_type(&ty, &temp_ty)?.into_owned();
                        }
                    }
                }
                return Ok(ScalarExpression::Coalesce { exprs: args, ty });
            }
            _ => (),
        }
        let arg_types = args.iter().map(|arg| arg.return_type(arena));
        if let Some((resolved, function)) = self
            .context
            .scala_functions
            .resolve(&function_name, &arg_types)?
        {
            let function = function.clone();
            Self::cast_function_args(&mut args, resolved, arena)?;
            return Ok(ScalarExpression::ScalaFunction(ScalarFunction {
                args,
                inner: ArcScalarFunctionImpl(function),
            }));
        }
        if let Some((resolved, function)) = self
            .context
            .table_functions
            .resolve(&function_name, &arg_types)?
        {
            if !table_function_source || !matches!(self.context.step_now(), QueryBindStep::From) {
                return Err(DatabaseError::UnsupportedStmt(format!(
                    "table function `{function_name}` can only be used as a FROM source",
                )));
            }
            let catalog = function.clone();
            Self::cast_function_args(&mut args, resolved, arena)?;
            return Ok(ScalarExpression::TableFunction(TableFunction {
                args,
                catalog,
            }));
        }

        Err(DatabaseError::function_not_found(function_name))
    }

    /// The user-defined aggregate `function_name` takes `args`, which are cast to its parameter
    /// types.
    pub(crate) fn resolve_aggregate_function(
        &self,
        function_name: &str,
        args: &mut [ExprRef],
        arena: &mut PlanArena,
    ) -> Result<Option<AggKind>, DatabaseError> {
        let arg_types = args.iter().map(|arg| arg.return_type(arena));
        let Some((resolved, function)) = self
            .context
            .aggregate_functions
            .resolve(function_name, &arg_types)?
        else {
            return Ok(None);
        };
        let function = ArcAggFunctionImpl(function.clone());
        Self::cast_function_args(args, resolved, arena)?;
        Ok(Some(AggKind::Udf(function)))
    }

    fn cast_function_args(
        args: &mut [ExprRef],
        summary: &FunctionSummary,
        arena: &mut PlanArena,
    ) -> Result<(), DatabaseError> {
        let param_types = summary.param_types(args.len());
        for (arg, param) in args.iter_mut().zip(param_types) {
            if *param != LogicalType::Any {
                *arg = arg.type_cast(Cow::Borrowed(param), arena)?;
            }
        }
        Ok(())
    }

    pub(crate) fn return_type(
        expr_1: &ExprRef,
        expr_2: &ExprRef,
        arena: &PlanArena,
    ) -> Result<LogicalType, DatabaseError> {
        let temp_ty_1 = expr_1.return_type(arena);
        let temp_ty_2 = expr_2.return_type(arena);

        match (temp_ty_1.as_ref(), temp_ty_2.as_ref()) {
            (LogicalType::SqlNull, LogicalType::SqlNull) => Ok(LogicalType::SqlNull),
            (ty, LogicalType::SqlNull) | (LogicalType::SqlNull, ty) => Ok(ty.clone()),
            (ty_1, ty_2) => Ok(LogicalType::max_logical_type(ty_1, ty_2)?.into_owned()),
        }
    }

    pub(crate) fn wildcard_expr() -> ScalarExpression {
        ScalarExpression::Constant(DataValue::Utf8 {
            value: "*".into(),
            ty: Utf8Type::Variable(None),
            unit: CharLengthUnits::Characters,
        })
    }
}
