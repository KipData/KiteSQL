#![doc = include_str!("README.md")]

use crate::binder::{
    with_query_bind_step, BindPlanFrom, BindPlanSelectList, Binder, JoinConstraintInput,
    QueryBindStep, SetOperatorKind, TableAliasInput,
};
use crate::catalog::{ColumnCatalog, ColumnRef, TableCatalog};
use crate::db::{
    AsyncIter, BindSource, Database, DatabaseIter, Executor, OrmIter, ResultIter, ResultRow,
    Transaction, TransactionIter, TxnOrmIter, TxnResultIter, TxnValue,
};
use crate::dialect::SqlDialect;
use crate::errors::DatabaseError;
pub use crate::expression::agg::AggKind;
use crate::expression::window::WindowFunctionKind;
use crate::expression::{self, AliasType, ScalarExpression, TypeCast};
use crate::maybe_async::MaybeSend;
use crate::planner::operator::alter_table::change_column::{DefaultChange, NotNullChange};
use crate::planner::operator::join::JoinType;
use crate::planner::operator::mark_apply::MarkApplyQuantifier;
use crate::planner::operator::sort::SortField;
use crate::planner::{ExprRef, LogicalPlan, PlanArena};
use crate::storage::{Storage, StorageTransaction};
use crate::types::tuple::SchemaView;
use crate::types::value::DataValue;
use crate::types::CharLengthUnits;
use crate::types::LogicalType;
#[cfg(feature = "decimal")]
use rust_decimal::Decimal;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::rc::Rc;
use std::sync::Arc;

mod ddl;
mod dml;
mod dql;

#[derive(Debug, Clone, PartialEq, Eq)]
/// Static metadata about a single model field.
///
/// This type is primarily consumed by code generated from `#[derive(Model)]`.
#[doc(hidden)]
pub struct OrmField {
    pub column: &'static str,
    pub column_index: usize,
    pub data_type: LogicalType,
    pub nullable: bool,
    pub default: Option<ScalarExpression>,
    pub primary_key: bool,
    pub unique: bool,
}

impl OrmField {
    fn to_column_catalog(&self, arena: &mut PlanArena<'_>) -> Result<ColumnCatalog, DatabaseError> {
        let default = self
            .default
            .clone()
            .map(|expr| arena.alloc_expression(expr));
        Ok(ColumnCatalog::new(
            self.column.to_string(),
            self.nullable,
            crate::catalog::ColumnDesc::new(
                self.data_type.clone(),
                self.primary_key.then_some(self.column_index),
                self.unique,
                default,
            )?,
        ))
    }
}

/// One row returned by [`Database::describe`] or [`Transaction::describe`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeColumn {
    pub field: String,
    pub data_type: String,
    pub len: String,
    pub nullable: bool,
    pub key: String,
    pub default: String,
}

impl FromQueryRow for DescribeColumn {
    fn from_query_row(
        _: &SchemaView<'_, '_>,
        tuple: &mut ResultRow<'_, '_>,
    ) -> Result<Self, DatabaseError> {
        let field = describe_text_value(take_projected_value(tuple, 0));
        let data_type = describe_text_value(take_projected_value(tuple, 1));
        let len = describe_text_value(take_projected_value(tuple, 2));
        let nullable = matches!(
            take_projected_value(tuple, 3),
            Some(DataValue::Utf8 { value, .. }) if value == "true"
        );
        let key = describe_text_value(take_projected_value(tuple, 4));
        let default = describe_text_value(take_projected_value(tuple, 5));

        Ok(Self {
            field,
            data_type,
            len,
            nullable,
            key,
            default,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Typed column handle generated for `#[derive(Model)]` query builders.
///
/// Most users obtain this through generated model accessors such as `User::id()`
/// rather than constructing it directly.
pub struct Field<M, T> {
    table: &'static str,
    column: &'static str,
    _marker: PhantomData<(M, T)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct FieldSort<M, T> {
    field: Field<M, T>,
    asc: bool,
    nulls_first: bool,
}

/// Partitioning and ordering for an ORM window expression.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WindowSpec {
    partition_by: Vec<ExprRef>,
    order_by: Vec<SortField>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct QuerySource {
    table_name: String,
    alias: Option<String>,
}

impl QuerySource {
    fn model<M: Model>() -> Self {
        Self {
            table_name: M::table_name().to_string(),
            alias: None,
        }
    }

    fn with_alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = Some(alias.into());
        self
    }
}

impl<M, T> Field<M, T> {
    #[doc(hidden)]
    pub const fn new(table: &'static str, column: &'static str) -> Self {
        Self {
            table,
            column,
            _marker: PhantomData,
        }
    }

    pub fn table_name(&self) -> &'static str {
        self.table
    }

    pub fn column_name(&self) -> &'static str {
        self.column
    }

    pub fn asc(self) -> FieldSort<M, T> {
        FieldSort::new(self).asc()
    }

    pub fn desc(self) -> FieldSort<M, T> {
        FieldSort::new(self).desc()
    }

    pub fn nulls_first(self) -> FieldSort<M, T> {
        FieldSort::new(self).nulls_first()
    }

    pub fn nulls_last(self) -> FieldSort<M, T> {
        FieldSort::new(self).nulls_last()
    }
}

impl<M, T> FieldSort<M, T> {
    fn new(field: Field<M, T>) -> Self {
        Self {
            field,
            asc: true,
            nulls_first: false,
        }
    }

    pub fn asc(mut self) -> Self {
        self.asc = true;
        self
    }

    pub fn desc(mut self) -> Self {
        self.asc = false;
        self
    }

    pub fn nulls_first(mut self) -> Self {
        self.nulls_first = true;
        self
    }

    pub fn nulls_last(mut self) -> Self {
        self.nulls_first = false;
        self
    }
}

#[doc(hidden)]
pub trait BindOrmScalar<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_scalar(
        self,
        scope: &mut ExprBindScope<'_, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<ExprRef, DatabaseError>;
}

impl<'bind, 'parent, 'arena, T, A, D, M, V> BindOrmScalar<'bind, 'parent, 'arena, T, A, D>
    for Field<M, V>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_scalar(
        self,
        scope: &mut ExprBindScope<'_, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<ExprRef, DatabaseError> {
        scope.column(self).map(CtxExpression::into_scalar)
    }
}

impl<'bind, 'parent, 'arena, T, A, D> BindOrmScalar<'bind, 'parent, 'arena, T, A, D>
    for ScalarExpression
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_scalar(
        self,
        _scope: &mut ExprBindScope<'_, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<ExprRef, DatabaseError> {
        Ok(_scope.arena.alloc_expression(self))
    }
}

impl<'bind, 'parent, 'arena, T, A, D> BindOrmScalar<'bind, 'parent, 'arena, T, A, D>
    for CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_scalar(
        self,
        _scope: &mut ExprBindScope<'_, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<ExprRef, DatabaseError> {
        Ok(self.into_scalar())
    }
}

#[doc(hidden)]
pub trait BindOrmSort<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_sort<'scope>(
        self,
        scope: &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<SortField, DatabaseError>;
}

impl<'bind, 'parent, 'arena, T, A, D, M, V> BindOrmSort<'bind, 'parent, 'arena, T, A, D>
    for Field<M, V>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_sort<'scope>(
        self,
        scope: &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<SortField, DatabaseError> {
        self.bind_scalar(scope).map(SortField::from)
    }
}

impl<'bind, 'parent, 'arena, T, A, D, M, V> BindOrmSort<'bind, 'parent, 'arena, T, A, D>
    for FieldSort<M, V>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_sort<'scope>(
        self,
        scope: &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<SortField, DatabaseError> {
        let mut sort = self.field.bind_scalar(scope).map(SortField::from)?;
        sort.asc = self.asc;
        sort.nulls_first = self.nulls_first;
        Ok(sort)
    }
}

impl<'bind, 'parent, 'arena, T, A, D> BindOrmSort<'bind, 'parent, 'arena, T, A, D>
    for ScalarExpression
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_sort<'scope>(
        self,
        scope: &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<SortField, DatabaseError> {
        Ok(SortField::from(scope.arena.alloc_expression(self)))
    }
}

impl<'bind, 'parent, 'arena, T, A, D> BindOrmSort<'bind, 'parent, 'arena, T, A, D> for SortField
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_sort<'scope>(
        self,
        _scope: &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<SortField, DatabaseError> {
        Ok(self)
    }
}

impl<'bind, 'parent, 'arena, T, A, D> BindOrmSort<'bind, 'parent, 'arena, T, A, D>
    for CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_sort<'scope>(
        self,
        _scope: &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<SortField, DatabaseError> {
        Ok(self.into_scalar().into())
    }
}

#[doc(hidden)]
pub enum OrmExpression {
    Bound(ExprRef),
    Unbound(ScalarExpression),
}

#[doc(hidden)]
pub trait IntoOrmExpression {
    fn into_orm_expression(self) -> OrmExpression;
}

impl WindowSpec {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn partition_by(mut self, expr: impl Into<ExprRef>) -> Self {
        self.partition_by.push(expr.into());
        self
    }

    pub fn order_by(mut self, field: SortField) -> Self {
        self.order_by.push(field);
        self
    }
}

impl<'bind, 'parent, 'arena, T, A, D> From<CtxExpression<'bind, 'parent, 'arena, T, A, D>>
    for ExprRef
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn from(expr: CtxExpression<'bind, 'parent, 'arena, T, A, D>) -> Self {
        expr.into_scalar()
    }
}

impl From<ExprRef> for OrmExpression {
    fn from(expr: ExprRef) -> Self {
        Self::Bound(expr)
    }
}

impl From<ScalarExpression> for OrmExpression {
    fn from(expr: ScalarExpression) -> Self {
        Self::Unbound(expr)
    }
}

impl IntoOrmExpression for ExprRef {
    fn into_orm_expression(self) -> OrmExpression {
        OrmExpression::Bound(self)
    }
}

impl<E> IntoOrmExpression for E
where
    E: Into<ScalarExpression>,
{
    fn into_orm_expression(self) -> OrmExpression {
        OrmExpression::Unbound(self.into())
    }
}

#[doc(hidden)]
pub trait BindOrmScalarList<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn bind_scalar_list(
        self,
        scope: &mut ExprBindScope<'_, 'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<Vec<ExprRef>, DatabaseError>;
}

macro_rules! impl_bind_orm_scalar_list {
    ($(($($name:ident),+)),+ $(,)?) => {
        $(
            impl<'bind, 'parent, 'arena, Tx, Args, Dialect, $($name),+> BindOrmScalarList<'bind, 'parent, 'arena, Tx, Args, Dialect>
                for ($($name,)+)
            where
                Tx: StorageTransaction,
                Args: AsRef<[(usize, LogicalType)]>,
                Dialect: SqlDialect,
                $($name: BindOrmScalar<'bind, 'parent, 'arena, Tx, Args, Dialect>,)+
            {
                #[allow(non_snake_case)]
                fn bind_scalar_list(
                    self,
                    scope: &mut ExprBindScope<'_, 'bind, 'parent, 'arena, Tx, Args, Dialect>,
                ) -> Result<Vec<ExprRef>, DatabaseError> {
                    let ($($name,)+) = self;
                    Ok(vec![
                        $($name.bind_scalar(scope)?,)+
                    ])
                }
            }
        )+
    };
}

impl_bind_orm_scalar_list!(
    (A, B),
    (A, B, C),
    (A, B, C, D),
    (A, B, C, D, E),
    (A, B, C, D, E, F),
    (A, B, C, D, E, F, G),
    (A, B, C, D, E, F, G, H),
);

macro_rules! impl_quantified_subquery_methods {
    ($($method:ident, $quantifier:ident, $negated:expr, $op:ident;)+) => {
        $(
            pub fn $method<F>(self, build: F) -> Result<Self, DatabaseError>
            where
                F: for<'scope, 'sub_bind, 'sub_parent> FnOnce(
                    &'scope mut OrmContext<'scope, 'sub_bind, 'sub_parent, 'arena, T, A, D>,
                ) -> Result<LogicalPlan, DatabaseError>,
            {
                self.quantified_subquery(
                    MarkApplyQuantifier::$quantifier,
                    $negated,
                    expression::BinaryOperator::$op,
                    build,
                )
            }
        )+
    };
}

#[allow(clippy::type_complexity)]
struct ExprBindScopeHandle<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    binder: NonNull<Binder<'bind, 'parent, T, A, D>>,
    arena: NonNull<PlanArena<'arena>>,
    _marker: PhantomData<(&'bind (), &'parent (), &'arena (), T, A, D, Rc<()>)>,
}

impl<'bind, 'parent, 'arena, T, A, D> Clone for ExprBindScopeHandle<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<'bind, 'parent, 'arena, T, A, D> Copy for ExprBindScopeHandle<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
}

impl<'bind, 'parent, 'arena, T, A, D> ExprBindScopeHandle<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn new<'ctx>(scope: &ExprBindScope<'ctx, 'bind, 'parent, 'arena, T, A, D>) -> Self {
        Self {
            binder: NonNull::new((&*scope.binder) as *const _ as *mut _).unwrap(),
            arena: NonNull::new((&*scope.arena) as *const _ as *mut _).unwrap(),
            _marker: PhantomData,
        }
    }

    fn wrap(
        self,
        expr: impl Into<OrmExpression>,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        CtxExpression {
            expr: self.bind(expr),
            scope: self,
        }
    }

    fn alloc(self, expr: ScalarExpression) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        self.wrap(expr)
    }

    fn bind(self, expr: impl Into<OrmExpression>) -> ExprRef {
        match expr.into() {
            OrmExpression::Bound(expr) => expr,
            OrmExpression::Unbound(expr) => self.arena().alloc_expression(expr),
        }
    }

    #[allow(clippy::mut_from_ref)]
    fn binder(&self) -> &mut Binder<'bind, 'parent, T, A, D> {
        // SAFETY: ExprBindScopeHandle is created only from an active ExprBindScope
        // during synchronous ORM binding. CtxExpression is !Send and !Sync, and
        // all public ORM entry points immediately normalize expressions before
        // leaving the bind/filter/project closure, so this pointer is never used
        // after its owning binder scope has ended.
        unsafe { &mut *self.binder.as_ptr() }
    }

    #[allow(clippy::mut_from_ref)]
    fn arena(&self) -> &mut PlanArena<'arena> {
        // SAFETY: See binder(); the arena pointer has the same scope-bound
        // lifetime and is accessed only through ORM expression binding methods.
        unsafe { &mut *self.arena.as_ptr() }
    }

    fn binary(
        self,
        left: ExprRef,
        op: expression::BinaryOperator,
        right: ExprRef,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binder()
            .bind_binary_op_expr(left, right, op, self.arena())
            .map(|expr| self.alloc(expr))
    }

    fn unary(
        self,
        op: expression::UnaryOperator,
        expr: ExprRef,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binder()
            .bind_unary_op_expr(expr, op, self.arena())
            .map(|expr| self.alloc(expr))
    }

    fn function(
        self,
        name: impl Into<String>,
        args: Vec<ExprRef>,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binder()
            .bind_function_call(name.into(), args, self.arena())
            .map(|expr| self.alloc(expr))
    }

    fn aggregate(
        self,
        kind: AggKind,
        args: Vec<ExprRef>,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binder()
            .bind_aggregate_function(kind, args, false, &[], self.arena())
            .map(|expr| self.alloc(expr))
    }

    fn window(
        self,
        kind: WindowFunctionKind,
        args: Vec<ExprRef>,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binder()
            .bind_window_function(kind, args, spec.partition_by, spec.order_by, self.arena())
            .map(|expr| self.alloc(expr))
    }

    fn scalar_subquery<F>(
        self,
        build: F,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError>
    where
        F: for<'scope, 'sub_bind, 'sub_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'sub_bind, 'sub_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.binder()
            .bind_scalar_subquery_plan(self.arena(), |binder, arena| {
                let mut context = OrmContext { binder, arena };
                build(&mut context)
            })
            .map(|expr| self.alloc(expr))
    }

    fn exists_subquery<F>(
        self,
        negated: bool,
        build: F,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError>
    where
        F: for<'scope, 'sub_bind, 'sub_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'sub_bind, 'sub_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.binder()
            .bind_exists_subquery_plan(negated, self.arena(), |binder, arena| {
                let mut context = OrmContext { binder, arena };
                build(&mut context)
            })
            .map(|expr| self.alloc(expr))
    }

    fn quantified_subquery<F>(
        self,
        quantifier: MarkApplyQuantifier,
        negated: bool,
        left_expr: ExprRef,
        compare_op: expression::BinaryOperator,
        build: F,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError>
    where
        F: for<'scope, 'sub_bind, 'sub_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'sub_bind, 'sub_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.binder()
            .bind_quantified_subquery_plan(
                quantifier,
                negated,
                left_expr,
                compare_op,
                self.arena(),
                |binder, arena| {
                    let mut context = OrmContext { binder, arena };
                    build(&mut context)
                },
            )
            .map(|expr| self.alloc(expr))
    }
}

/// ORM expression bound to the current query scope.
///
/// `CtxExpression` is a scope-bound ORM expression handle, not a reusable core
/// expression value. It exists so ORM code can use natural chained binding such
/// as `e.column(User::age())?.gte(18)?`. It retains the arena-backed [`ExprRef`]
/// when passed through ORM expression APIs, avoiding cloning and reallocating an
/// already-bound [`ScalarExpression`].
///
/// This type intentionally cannot be sent or shared across threads, and its
/// internal scope handle is private.
pub struct CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    expr: ExprRef,
    scope: ExprBindScopeHandle<'bind, 'parent, 'arena, T, A, D>,
}

impl<'bind, 'parent, 'arena, T, A, D> CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    pub fn into_scalar(self) -> ExprRef {
        self.expr
    }

    pub fn into_sort(self) -> SortField {
        self.into_scalar().into()
    }

    pub fn asc(self) -> SortField {
        self.into_sort().asc()
    }

    pub fn desc(self) -> SortField {
        self.into_sort().desc()
    }

    pub fn nulls_first(self) -> SortField {
        self.into_sort().nulls_first()
    }

    pub fn nulls_last(self) -> SortField {
        self.into_sort().nulls_last()
    }

    pub fn eq<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::Eq,
            self.scope.bind(right.into_orm_expression()),
        )
    }

    pub fn ne<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::NotEq,
            self.scope.bind(right.into_orm_expression()),
        )
    }

    pub fn gt<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::Gt,
            self.scope.bind(right.into_orm_expression()),
        )
    }

    pub fn gte<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::GtEq,
            self.scope.bind(right.into_orm_expression()),
        )
    }

    pub fn lt<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::Lt,
            self.scope.bind(right.into_orm_expression()),
        )
    }

    pub fn lte<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::LtEq,
            self.scope.bind(right.into_orm_expression()),
        )
    }

    pub fn like<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::Like(None),
            self.scope.bind(right.into_orm_expression()),
        )
    }

    pub fn not_like<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::NotLike(None),
            self.scope.bind(right.into_orm_expression()),
        )
    }

    pub fn and<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::And,
            self.scope.bind(right.into_orm_expression()),
        )
    }

    pub fn or<R: IntoOrmExpression>(self, right: R) -> Result<Self, DatabaseError> {
        self.scope.binary(
            self.expr,
            expression::BinaryOperator::Or,
            self.scope.bind(right.into_orm_expression()),
        )
    }

    #[allow(clippy::should_implement_trait)]
    pub fn not(self) -> Result<Self, DatabaseError> {
        self.scope.unary(expression::UnaryOperator::Not, self.expr)
    }

    pub fn is_null(self) -> Self {
        let scope = self.scope;
        let expr = ScalarExpression::IsNull {
            negated: false,
            expr: self.expr,
        };
        scope.alloc(expr)
    }

    pub fn is_not_null(self) -> Self {
        let scope = self.scope;
        let expr = ScalarExpression::IsNull {
            negated: true,
            expr: self.expr,
        };
        scope.alloc(expr)
    }

    pub fn in_list<I, E>(self, values: I) -> Result<Self, DatabaseError>
    where
        I: IntoIterator<Item = E>,
        E: IntoOrmExpression,
    {
        let scope = self.scope;
        let expr = ScalarExpression::In {
            negated: false,
            evaluator: None,
            expr: self.expr,
            args: values
                .into_iter()
                .map(|expr| scope.bind(expr.into_orm_expression()))
                .collect(),
        };
        Ok(scope.alloc(expr))
    }

    pub fn not_in_list<I, E>(self, values: I) -> Result<Self, DatabaseError>
    where
        I: IntoIterator<Item = E>,
        E: IntoOrmExpression,
    {
        let scope = self.scope;
        let expr = ScalarExpression::In {
            negated: true,
            evaluator: None,
            expr: self.expr,
            args: values
                .into_iter()
                .map(|expr| scope.bind(expr.into_orm_expression()))
                .collect(),
        };
        Ok(scope.alloc(expr))
    }

    pub fn between<L, H>(self, low: L, high: H) -> Result<Self, DatabaseError>
    where
        L: IntoOrmExpression,
        H: IntoOrmExpression,
    {
        let scope = self.scope;
        let expr = ScalarExpression::Between {
            negated: false,
            left_evaluator: None,
            right_evaluator: None,
            expr: self.expr,
            left_expr: scope.bind(low.into_orm_expression()),
            right_expr: scope.bind(high.into_orm_expression()),
        };
        Ok(scope.alloc(expr))
    }

    pub fn not_between<L, H>(self, low: L, high: H) -> Result<Self, DatabaseError>
    where
        L: IntoOrmExpression,
        H: IntoOrmExpression,
    {
        let scope = self.scope;
        let expr = ScalarExpression::Between {
            negated: true,
            left_evaluator: None,
            right_evaluator: None,
            expr: self.expr,
            left_expr: scope.bind(low.into_orm_expression()),
            right_expr: scope.bind(high.into_orm_expression()),
        };
        Ok(scope.alloc(expr))
    }

    pub fn alias(self, alias: impl Into<String>) -> Self {
        let scope = self.scope;
        let alias = alias.into();
        scope
            .binder()
            .context
            .add_alias(None, alias.clone(), self.expr);
        let expr = ScalarExpression::Alias {
            expr: self.expr,
            alias: AliasType::Name(alias),
        };
        scope.alloc(expr)
    }

    pub fn cast(self, ty: LogicalType) -> Result<Self, DatabaseError> {
        let scope = self.scope;
        Ok(scope.wrap(self.expr.type_cast(Cow::Owned(ty), false, scope.arena())?))
    }

    pub fn function<E>(
        self,
        name: impl Into<String>,
        args: impl IntoIterator<Item = E>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let scope = self.scope;
        let mut args = args
            .into_iter()
            .map(|expr| scope.bind(expr.into_orm_expression()))
            .collect::<Vec<_>>();
        args.insert(0, self.expr);
        scope.function(name, args)
    }

    fn quantified_subquery<F>(
        self,
        quantifier: MarkApplyQuantifier,
        negated: bool,
        compare_op: expression::BinaryOperator,
        build: F,
    ) -> Result<Self, DatabaseError>
    where
        F: for<'scope, 'sub_bind, 'sub_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'sub_bind, 'sub_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.scope
            .quantified_subquery(quantifier, negated, self.expr, compare_op, build)
    }

    impl_quantified_subquery_methods! {
        eq_any, Any, false, Eq;
        eq_all, All, false, Eq;
        gt_any, Any, false, Gt;
        gt_all, All, false, Gt;
        gte_any, Any, false, GtEq;
        gte_all, All, false, GtEq;
        lt_any, Any, false, Lt;
        lt_all, All, false, Lt;
        lte_any, Any, false, LtEq;
        lte_all, All, false, LtEq;
        in_subquery, Any, false, Eq;
        not_in_subquery, Any, true, Eq;
    }
}

impl<'bind, 'parent, 'arena, T, A, D> fmt::Debug for CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.expr.fmt(f)
    }
}

impl<'bind, 'parent, 'arena, T, A, D> Clone for CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn clone(&self) -> Self {
        Self {
            expr: self.expr,
            scope: self.scope,
        }
    }
}

impl<'bind, 'parent, 'arena, T, A, D> PartialEq for CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn eq(&self, other: &Self) -> bool {
        self.expr == other.expr
    }
}

impl<'bind, 'parent, 'arena, T, A, D> Eq for CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
}

impl<'bind, 'parent, 'arena, T, A, D> Hash for CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.expr.hash(state);
    }
}

impl<'bind, 'parent, 'arena, T, A, D> IntoOrmExpression
    for CtxExpression<'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn into_orm_expression(self) -> OrmExpression {
        OrmExpression::Bound(self.expr)
    }
}

#[maybe_async]
async fn bind_orm_context<'a, E, F>(
    executor: E,
    read_only: bool,
    build: F,
) -> Result<E::Iter, DatabaseError>
where
    E: BindSource,
    F: for<'ctx, 'bind, 'parent, 'arena> FnOnce(
            &'ctx mut OrmContext<
                'ctx,
                'bind,
                'parent,
                'arena,
                E::Transaction,
                &'static [(usize, LogicalType)],
                E::Dialect,
            >,
        ) -> Result<LogicalPlan, DatabaseError>
        + MaybeSend,
{
    static EMPTY_BIND_PARAMS: &[(usize, LogicalType)] = &[];
    executor
        .execute(read_only, |state, tx| {
            state
                .build_plan(EMPTY_BIND_PARAMS, tx, |binder, arena| {
                    let mut context = OrmContext { binder, arena };
                    build(&mut context)
                })
                .map(Executor::from_plan)
        })
        .await
}

fn explain_orm_context<'a, E, F>(executor: E, build: F) -> Result<String, DatabaseError>
where
    E: BindSource,
    F: for<'ctx, 'bind, 'parent, 'arena> FnOnce(
        &'ctx mut OrmContext<
            'ctx,
            'bind,
            'parent,
            'arena,
            E::Transaction,
            &'static [(usize, LogicalType)],
            E::Dialect,
        >,
    ) -> Result<LogicalPlan, DatabaseError>,
{
    static EMPTY_BIND_PARAMS: &[(usize, LogicalType)] = &[];
    executor.explain(EMPTY_BIND_PARAMS, |binder, arena| {
        let mut context = OrmContext { binder, arena };
        build(&mut context)
    })
}

/// Binder-backed ORM query context.
///
/// This context is created by [`Database::bind`] or [`Transaction::bind`]. Query construction inside
/// the closure binds directly into [`ScalarExpression`] and [`LogicalPlan`]
/// values; it does not build an ORM expression tree first.
pub struct OrmContext<'ctx, 'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    binder: &'ctx mut Binder<'bind, 'parent, T, A, D>,
    arena: &'ctx mut PlanArena<'arena>,
}

/// Narrow expression binding scope borrowed from an [`OrmContext`].
pub struct ExprBindScope<'ctx, 'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    binder: &'ctx mut Binder<'bind, 'parent, T, A, D>,
    arena: &'ctx mut PlanArena<'arena>,
}

pub struct UpdateBindScope<'ctx, 'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    binder: &'ctx mut Binder<'bind, 'parent, T, A, D>,
    arena: &'ctx mut PlanArena<'arena>,
    source_name: String,
    value_exprs: Vec<(ColumnRef, ExprRef)>,
}

impl<'ctx, 'bind, 'parent, 'arena, T, A, D> OrmContext<'ctx, 'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    pub fn from<'scope, M: Model>(
        &'scope mut self,
    ) -> Result<BindPlanFrom<'scope, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError> {
        self.from_source(QuerySource::model::<M>(), false)
    }

    pub fn from_as<'scope, M: Model>(
        &'scope mut self,
        alias: impl Into<String>,
    ) -> Result<BindPlanFrom<'scope, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError> {
        self.from_source(QuerySource::model::<M>().with_alias(alias), false)
    }

    pub fn mutate<'scope, M: Model>(
        &'scope mut self,
    ) -> Result<BindPlanFrom<'scope, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError> {
        self.from_source(QuerySource::model::<M>(), true)
    }

    pub fn mutate_as<'scope, M: Model>(
        &'scope mut self,
        alias: impl Into<String>,
    ) -> Result<BindPlanFrom<'scope, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError> {
        self.from_source(QuerySource::model::<M>().with_alias(alias), true)
    }

    #[allow(clippy::wrong_self_convention)]
    fn from_source<'scope, M: Model>(
        &'scope mut self,
        source: QuerySource,
        mutation_source: bool,
    ) -> Result<BindPlanFrom<'scope, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError> {
        if mutation_source {
            if let Ok(table_id) = self.binder.context.table_id(&source.table_name) {
                self.binder.with_pk(table_id);
            }
        }
        let plan = bind_orm_source(self.binder, source, None, self.arena);
        if mutation_source {
            self.binder.clear_with_pk();
        }
        let plan = plan?;
        self.binder
            .build_plan(self.arena)
            .from_plan(plan)
            .map(|from| from.typed())
    }

    fn set_operation<L, R>(
        &mut self,
        op: SetOperatorKind,
        all: bool,
        left: L,
        right: R,
    ) -> Result<LogicalPlan, DatabaseError>
    where
        L: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
        R: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        let left_plan = self.child_plan(left)?;
        let right_plan = self.child_plan(right)?;
        self.binder
            .bind_set_operation_plans(op, all, left_plan, right_plan, self.arena)
    }

    fn child_plan<F>(&mut self, build: F) -> Result<LogicalPlan, DatabaseError>
    where
        F: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        let mut child_binder = Binder::new(
            self.binder.context.fork(),
            self.binder.args,
            self.binder.parent,
        );
        let plan = {
            let mut context = OrmContext {
                binder: &mut child_binder,
                arena: self.arena,
            };
            build(&mut context)?
        };
        if child_binder.context.has_join_outer_ref() {
            self.binder.context.mark_join_outer_ref();
        }
        Ok(plan)
    }

    pub fn union<L, R>(
        &mut self,
        all: bool,
        left: L,
        right: R,
    ) -> Result<LogicalPlan, DatabaseError>
    where
        L: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
        R: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.set_operation(SetOperatorKind::Union, all, left, right)
    }

    pub fn except<L, R>(
        &mut self,
        all: bool,
        left: L,
        right: R,
    ) -> Result<LogicalPlan, DatabaseError>
    where
        L: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
        R: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.set_operation(SetOperatorKind::Except, all, left, right)
    }

    pub fn intersect<L, R>(
        &mut self,
        all: bool,
        left: L,
        right: R,
    ) -> Result<LogicalPlan, DatabaseError>
    where
        L: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
        R: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.set_operation(SetOperatorKind::Intersect, all, left, right)
    }

    pub fn insert_select<M, C, F>(
        &mut self,
        columns: C,
        build: F,
    ) -> Result<LogicalPlan, DatabaseError>
    where
        M: Model,
        C: IntoIterator,
        C::Item: Into<String>,
        F: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.insert_select_inner::<M, C, F>(columns, false, build)
    }

    pub fn overwrite_select<M, C, F>(
        &mut self,
        columns: C,
        build: F,
    ) -> Result<LogicalPlan, DatabaseError>
    where
        M: Model,
        C: IntoIterator,
        C::Item: Into<String>,
        F: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.insert_select_inner::<M, C, F>(columns, true, build)
    }

    fn insert_select_inner<M, C, F>(
        &mut self,
        columns: C,
        overwrite: bool,
        build: F,
    ) -> Result<LogicalPlan, DatabaseError>
    where
        M: Model,
        C: IntoIterator,
        C::Item: Into<String>,
        F: for<'scope, 'child_bind, 'child_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'child_bind, 'child_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        let input_plan = self.child_plan(build)?;
        bind_orm_insert_plan(
            self.binder,
            M::table_name(),
            columns.into_iter().map(Into::into).collect(),
            input_plan,
            overwrite,
            self.arena,
        )
    }

    pub fn truncate<M: Model>(&mut self) -> Result<LogicalPlan, DatabaseError> {
        self.binder.bind_truncate(M::table_name())
    }
}

impl<'ctx, 'bind, 'parent, 'arena, T, A, D> ExprBindScope<'ctx, 'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    fn handle(&self) -> ExprBindScopeHandle<'bind, 'parent, 'arena, T, A, D> {
        ExprBindScopeHandle::new(self)
    }

    fn wrap(
        &self,
        expr: impl Into<OrmExpression>,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        self.handle().wrap(expr)
    }

    pub fn column<M, V>(
        &self,
        field: Field<M, V>,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let scope = self.handle();
        let expr = scope.binder().bind_column_ref_by_name(
            Some(field.table),
            field.column,
            None,
            scope.arena(),
        )?;
        Ok(scope.alloc(expr))
    }

    pub fn qualified_column<M, V>(
        &self,
        relation: &str,
        field: Field<M, V>,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let scope = self.handle();
        let expr = scope.binder().bind_column_ref_by_name(
            Some(relation),
            field.column,
            None,
            scope.arena(),
        )?;
        Ok(scope.alloc(expr))
    }

    #[doc(hidden)]
    pub fn column_ref(
        &self,
        relation: &str,
        column: &str,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let scope = self.handle();
        let expr =
            scope
                .binder()
                .bind_column_ref_by_name(Some(relation), column, None, scope.arena())?;
        Ok(scope.alloc(expr))
    }

    pub fn value<V: ToDataValue>(
        &self,
        value: V,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        self.wrap(ScalarExpression::Constant(value.to_data_value()))
    }

    pub fn data_value(&self, value: DataValue) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        self.wrap(ScalarExpression::Constant(value))
    }

    /// References a positional parameter declared by `prepare`.
    pub fn param(
        &self,
        id: usize,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let ty = self
            .handle()
            .binder()
            .args
            .as_ref()
            .iter()
            .find(|(index, _)| *index == id)
            .map(|(_, ty)| ty.clone())
            .ok_or_else(|| DatabaseError::parameter_not_found(format!("${id}")))?;
        Ok(self.wrap(ScalarExpression::Constant(DataValue::Parameter { id, ty })))
    }

    pub fn alias(
        &self,
        expr: impl IntoOrmExpression,
        alias: impl Into<String>,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        self.wrap(expr.into_orm_expression()).alias(alias)
    }

    pub fn cast(
        &self,
        expr: impl IntoOrmExpression,
        ty: LogicalType,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let scope = self.handle();
        Ok(scope.wrap(scope.bind(expr.into_orm_expression()).type_cast(
            Cow::Owned(ty),
            false,
            scope.arena(),
        )?))
    }

    pub fn unary(
        &self,
        op: expression::UnaryOperator,
        expr: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let scope = self.handle();
        scope.unary(op, scope.bind(expr.into_orm_expression()))
    }

    pub fn binary(
        &self,
        left: impl IntoOrmExpression,
        op: expression::BinaryOperator,
        right: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let scope = self.handle();
        scope.binary(
            scope.bind(left.into_orm_expression()),
            op,
            scope.bind(right.into_orm_expression()),
        )
    }

    pub fn eq(
        &self,
        left: impl IntoOrmExpression,
        right: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binary(left, expression::BinaryOperator::Eq, right)
    }

    pub fn ne(
        &self,
        left: impl IntoOrmExpression,
        right: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binary(left, expression::BinaryOperator::NotEq, right)
    }

    pub fn gt(
        &self,
        left: impl IntoOrmExpression,
        right: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binary(left, expression::BinaryOperator::Gt, right)
    }

    pub fn gte(
        &self,
        left: impl IntoOrmExpression,
        right: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binary(left, expression::BinaryOperator::GtEq, right)
    }

    pub fn lt(
        &self,
        left: impl IntoOrmExpression,
        right: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binary(left, expression::BinaryOperator::Lt, right)
    }

    pub fn lte(
        &self,
        left: impl IntoOrmExpression,
        right: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binary(left, expression::BinaryOperator::LtEq, right)
    }

    pub fn and(
        &self,
        left: impl IntoOrmExpression,
        right: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binary(left, expression::BinaryOperator::And, right)
    }

    pub fn or(
        &self,
        left: impl IntoOrmExpression,
        right: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.binary(left, expression::BinaryOperator::Or, right)
    }

    pub fn is_null(
        &self,
        expr: impl IntoOrmExpression,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        self.wrap(expr.into_orm_expression()).is_null()
    }

    pub fn is_not_null(
        &self,
        expr: impl IntoOrmExpression,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        self.wrap(expr.into_orm_expression()).is_not_null()
    }

    pub fn in_list<I, E>(
        &self,
        expr: impl IntoOrmExpression,
        args: I,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D>
    where
        I: IntoIterator<Item = E>,
        E: IntoOrmExpression,
    {
        let scope = self.handle();
        let expr = ScalarExpression::In {
            negated: false,
            evaluator: None,
            expr: scope.bind(expr.into_orm_expression()),
            args: args
                .into_iter()
                .map(|expr| scope.bind(expr.into_orm_expression()))
                .collect(),
        };
        self.wrap(expr)
    }

    pub fn not_in_list<I, E>(
        &self,
        expr: impl IntoOrmExpression,
        args: I,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D>
    where
        I: IntoIterator<Item = E>,
        E: IntoOrmExpression,
    {
        let scope = self.handle();
        let expr = ScalarExpression::In {
            negated: true,
            evaluator: None,
            expr: scope.bind(expr.into_orm_expression()),
            args: args
                .into_iter()
                .map(|expr| scope.bind(expr.into_orm_expression()))
                .collect(),
        };
        self.wrap(expr)
    }

    pub fn between(
        &self,
        expr: impl IntoOrmExpression,
        low: impl IntoOrmExpression,
        high: impl IntoOrmExpression,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        let scope = self.handle();
        let expr = ScalarExpression::Between {
            negated: false,
            left_evaluator: None,
            right_evaluator: None,
            expr: scope.bind(expr.into_orm_expression()),
            left_expr: scope.bind(low.into_orm_expression()),
            right_expr: scope.bind(high.into_orm_expression()),
        };
        self.wrap(expr)
    }

    pub fn not_between(
        &self,
        expr: impl IntoOrmExpression,
        low: impl IntoOrmExpression,
        high: impl IntoOrmExpression,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D> {
        let scope = self.handle();
        let expr = ScalarExpression::Between {
            negated: true,
            left_evaluator: None,
            right_evaluator: None,
            expr: scope.bind(expr.into_orm_expression()),
            left_expr: scope.bind(low.into_orm_expression()),
            right_expr: scope.bind(high.into_orm_expression()),
        };
        self.wrap(expr)
    }

    pub fn not(
        &self,
        expr: impl IntoOrmExpression,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.unary(expression::UnaryOperator::Not, expr)
    }

    pub fn function<E>(
        &self,
        name: impl Into<String>,
        args: impl IntoIterator<Item = E>,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let scope = self.handle();
        scope.function(
            name,
            args.into_iter()
                .map(|expr| scope.bind(expr.into_orm_expression()))
                .collect(),
        )
    }

    pub fn aggregate<E>(
        &self,
        kind: AggKind,
        args: impl IntoIterator<Item = E>,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let scope = self.handle();
        scope.aggregate(
            kind,
            args.into_iter()
                .map(|expr| scope.bind(expr.into_orm_expression()))
                .collect(),
        )
    }

    fn aggregate_window(
        &self,
        kind: AggKind,
        expr: impl IntoOrmExpression,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let scope = self.handle();
        scope.window(
            WindowFunctionKind::Aggregate(kind),
            vec![scope.bind(expr.into_orm_expression())],
            spec,
        )
    }

    pub fn row_number(
        &self,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.handle()
            .window(WindowFunctionKind::RowNumber, Vec::new(), spec)
    }

    pub fn rank(
        &self,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.handle()
            .window(WindowFunctionKind::Rank, Vec::new(), spec)
    }

    pub fn dense_rank(
        &self,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.handle()
            .window(WindowFunctionKind::DenseRank, Vec::new(), spec)
    }

    pub fn count_over(
        &self,
        expr: impl IntoOrmExpression,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.aggregate_window(AggKind::Count, expr, spec)
    }

    pub fn sum_over(
        &self,
        expr: impl IntoOrmExpression,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.aggregate_window(AggKind::Sum, expr, spec)
    }

    pub fn avg_over(
        &self,
        expr: impl IntoOrmExpression,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.aggregate_window(AggKind::Avg, expr, spec)
    }

    pub fn min_over(
        &self,
        expr: impl IntoOrmExpression,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.aggregate_window(AggKind::Min, expr, spec)
    }

    pub fn max_over(
        &self,
        expr: impl IntoOrmExpression,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        self.aggregate_window(AggKind::Max, expr, spec)
    }

    pub fn count_all_over(
        &self,
        spec: WindowSpec,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let scope = self.handle();
        scope.window(
            WindowFunctionKind::Aggregate(AggKind::Count),
            vec![scope.bind(Binder::<'bind, 'parent, T, A, D>::wildcard_expr())],
            spec,
        )
    }

    pub fn count_all(
        &self,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError> {
        let scope = self.handle();
        scope.aggregate(
            AggKind::Count,
            vec![scope.bind(Binder::<'bind, 'parent, T, A, D>::wildcard_expr())],
        )
    }

    pub fn case_when<C, V, E>(
        &self,
        expr_pairs: impl IntoIterator<Item = (C, V)>,
        else_expr: Option<E>,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D>
    where
        C: IntoOrmExpression,
        V: IntoOrmExpression,
        E: IntoOrmExpression,
    {
        let scope = self.handle();
        let expr_pairs = expr_pairs
            .into_iter()
            .map(|(condition, value)| {
                (
                    scope.bind(condition.into_orm_expression()),
                    scope.bind(value.into_orm_expression()),
                )
            })
            .collect::<Vec<_>>();
        let else_expr = else_expr.map(|expr| scope.bind(expr.into_orm_expression()));
        let ty = expr_pairs
            .first()
            .map(|(_, value)| value.return_type(self.arena).into_owned())
            .or_else(|| {
                else_expr
                    .as_ref()
                    .map(|value| value.return_type(self.arena).into_owned())
            })
            .unwrap_or(LogicalType::SqlNull);
        self.wrap(ScalarExpression::CaseWhen {
            operand_expr: None,
            expr_pairs,
            else_expr,
            ty,
        })
    }

    pub fn case_value<K, V, E>(
        &self,
        operand_expr: impl IntoOrmExpression,
        expr_pairs: impl IntoIterator<Item = (K, V)>,
        else_expr: Option<E>,
    ) -> CtxExpression<'bind, 'parent, 'arena, T, A, D>
    where
        K: IntoOrmExpression,
        V: IntoOrmExpression,
        E: IntoOrmExpression,
    {
        let scope = self.handle();
        let operand_expr = scope.bind(operand_expr.into_orm_expression());
        let expr_pairs = expr_pairs
            .into_iter()
            .map(|(key, value)| {
                (
                    scope.bind(key.into_orm_expression()),
                    scope.bind(value.into_orm_expression()),
                )
            })
            .collect::<Vec<_>>();
        let else_expr = else_expr.map(|expr| scope.bind(expr.into_orm_expression()));
        let ty = expr_pairs
            .first()
            .map(|(_, value)| value.return_type(self.arena).into_owned())
            .or_else(|| {
                else_expr
                    .as_ref()
                    .map(|value| value.return_type(self.arena).into_owned())
            })
            .unwrap_or(LogicalType::SqlNull);
        self.wrap(ScalarExpression::CaseWhen {
            operand_expr: Some(operand_expr),
            expr_pairs,
            else_expr,
            ty,
        })
    }

    pub fn scalar_subquery<F>(
        &self,
        build: F,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError>
    where
        F: for<'scope, 'sub_bind, 'sub_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'sub_bind, 'sub_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.handle().scalar_subquery(build)
    }

    pub fn exists_subquery<F>(
        &self,
        negated: bool,
        build: F,
    ) -> Result<CtxExpression<'bind, 'parent, 'arena, T, A, D>, DatabaseError>
    where
        F: for<'scope, 'sub_bind, 'sub_parent> FnOnce(
            &'scope mut OrmContext<'scope, 'sub_bind, 'sub_parent, 'arena, T, A, D>,
        )
            -> Result<LogicalPlan, DatabaseError>,
    {
        self.handle().exists_subquery(negated, build)
    }
}

impl<'ctx, 'bind, 'parent, 'arena, T, A, D> UpdateBindScope<'ctx, 'bind, 'parent, 'arena, T, A, D>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    pub fn set_value<M, V, Val>(
        &mut self,
        field: Field<M, V>,
        value: Val,
    ) -> Result<(), DatabaseError>
    where
        Val: ToDataValue,
    {
        let expr = self
            .arena
            .alloc_expression(ScalarExpression::Constant(value.to_data_value()));
        self.push_assignment(field.column, expr)
    }

    pub fn set<M, V, Val>(&mut self, field: Field<M, V>, value: Val) -> Result<(), DatabaseError>
    where
        Val: ToDataValue,
    {
        self.set_value(field, value)
    }

    pub fn set_bound_expr<M, V>(
        &mut self,
        field: Field<M, V>,
        build: impl BindOrmScalar<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<(), DatabaseError> {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = ExprBindScope {
                binder: self.binder,
                arena: self.arena,
            };
            build.bind_scalar(&mut scope)?
        });
        self.push_assignment(field.column, expr?)
    }

    pub fn set_expr<M, V, E>(
        &mut self,
        field: Field<M, V>,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<(), DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = ExprBindScope {
                binder: self.binder,
                arena: self.arena,
            };
            let handle = scope.handle();
            handle.bind(build(&mut scope)?.into_orm_expression())
        });
        self.push_assignment(field.column, expr?)
    }

    fn push_assignment(
        &mut self,
        column_name: &str,
        mut expr: ExprRef,
    ) -> Result<(), DatabaseError> {
        let column =
            bind_orm_target_column(self.binder, &self.source_name, column_name, self.arena)?;
        if matches!(self.arena.expression(expr), ScalarExpression::Empty) {
            let column_catalog = self.arena.column(column);
            let default_value = column_catalog
                .default_value(self.arena)?
                .ok_or(DatabaseError::DefaultNotExist)?;
            expr = self
                .arena
                .alloc_expression(ScalarExpression::Constant(default_value));
        }
        expr = expr.type_cast(
            Cow::Owned(self.arena.column(column).datatype().clone()),
            false,
            self.arena,
        )?;
        self.value_exprs.push((column, expr));
        Ok(())
    }

    fn finish(self, table_name: &str, plan: LogicalPlan) -> Result<LogicalPlan, DatabaseError> {
        self.binder.context.allow_default = false;
        if self.value_exprs.is_empty() {
            return Err(DatabaseError::ColumnsEmpty);
        }
        self.binder
            .bind_update(table_name, self.value_exprs, plan, self.arena)
    }
}

impl<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>
    BindPlanFrom<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
    M: Model,
{
    fn model_relation_name(&self) -> Result<String, DatabaseError> {
        let table_name = M::table_name();
        self.binder
            .context
            .bind_table
            .iter()
            .rev()
            .find(|source| source.table_name == table_name)
            .map(|source| source.visible_name().to_string())
            .ok_or_else(|| DatabaseError::invalid_table(table_name))
    }

    fn expr_scope<'scope>(
        &'scope mut self,
    ) -> ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D> {
        ExprBindScope {
            binder: self.binder,
            arena: self.arena,
        }
    }

    /// Forces subsequent grouped aggregate or distinct operations to use spill-backed execution.
    pub fn force_spill(self) -> Result<Self, DatabaseError> {
        if !cfg!(feature = "spill") {
            return Err(DatabaseError::UnsupportedStmt(
                "force_spill requires the `spill` feature".to_string(),
            ));
        }
        self.binder.force_spill = true;
        Ok(self)
    }

    /// Forces subsequent joins in this query to use nested-loop execution.
    pub fn force_nested_loop(self) -> Self {
        self.binder.force_nested_loop = true;
        self
    }

    pub fn filter<E>(
        mut self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let predicate = with_query_bind_step!(self.binder, QueryBindStep::Where, {
            let mut scope = self.expr_scope();
            let handle = scope.handle();
            handle.bind(build(&mut scope)?.into_orm_expression())
        });
        let predicate = predicate?;
        self.filter_expr(predicate)
    }

    fn join_with<N: Model>(
        self,
        join_type: JoinType,
        alias: Option<String>,
        constraint: JoinConstraintInput,
    ) -> Result<Self, DatabaseError> {
        let source = match alias {
            Some(alias) => QuerySource::model::<N>().with_alias(alias),
            None => QuerySource::model::<N>(),
        };
        let (right_plan, right_context) = {
            let mut right_binder = Binder::new(
                self.binder.context.fork_empty(),
                self.binder.args,
                Some(&self.binder.context),
            );
            let right_plan =
                bind_orm_source(&mut right_binder, source, Some(join_type), self.arena)?;
            (right_plan, right_binder.context)
        };
        self.join_plan(right_plan, right_context, join_type, constraint)
    }

    fn join_on<N: Model, E>(
        mut self,
        join_type: JoinType,
        alias: Option<String>,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let source = match alias {
            Some(alias) => QuerySource::model::<N>().with_alias(alias),
            None => QuerySource::model::<N>(),
        };
        let (right_plan, right_context) = {
            let mut right_binder = Binder::new(
                self.binder.context.fork_empty(),
                self.binder.args,
                Some(&self.binder.context),
            );
            let right_plan =
                bind_orm_source(&mut right_binder, source, Some(join_type), self.arena)?;
            (right_plan, right_binder.context)
        };
        self.binder.extend(right_context, self.arena)?;
        let on = with_query_bind_step!(self.binder, QueryBindStep::From, {
            let mut scope = self.expr_scope();
            let handle = scope.handle();
            handle.bind(build(&mut scope)?.into_orm_expression())
        });
        self.plan = self.binder.bind_join_plans(
            self.plan,
            right_plan,
            join_type,
            JoinConstraintInput::On(on?),
            self.arena,
        )?;
        Ok(self)
    }

    pub fn inner_join<N: Model, E>(
        self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        self.join_on::<N, E>(JoinType::Inner, None, build)
    }

    pub fn inner_join_as<N: Model, E>(
        self,
        alias: impl Into<String>,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        self.join_on::<N, E>(JoinType::Inner, Some(alias.into()), build)
    }

    pub fn left_join<N: Model, E>(
        self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        self.join_on::<N, E>(JoinType::LeftOuter, None, build)
    }

    pub fn left_join_as<N: Model, E>(
        self,
        alias: impl Into<String>,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        self.join_on::<N, E>(JoinType::LeftOuter, Some(alias.into()), build)
    }

    pub fn right_join<N: Model, E>(
        self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        self.join_on::<N, E>(JoinType::RightOuter, None, build)
    }

    pub fn full_join<N: Model, E>(
        self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        self.join_on::<N, E>(JoinType::Full, None, build)
    }

    pub fn cross_join<N: Model>(self) -> Result<Self, DatabaseError> {
        self.join_with::<N>(JoinType::Cross, None, JoinConstraintInput::None)
    }

    fn join_using<N: Model>(
        self,
        join_type: JoinType,
        columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, DatabaseError> {
        self.join_with::<N>(
            join_type,
            None,
            JoinConstraintInput::Using(columns.into_iter().map(Into::into).collect()),
        )
    }

    pub fn inner_join_using<N: Model>(
        self,
        columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, DatabaseError> {
        self.join_using::<N>(JoinType::Inner, columns)
    }

    pub fn left_join_using<N: Model>(
        self,
        columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, DatabaseError> {
        self.join_using::<N>(JoinType::LeftOuter, columns)
    }

    pub fn right_join_using<N: Model>(
        self,
        columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, DatabaseError> {
        self.join_using::<N>(JoinType::RightOuter, columns)
    }

    pub fn full_join_using<N: Model>(
        self,
        columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, DatabaseError> {
        self.join_using::<N>(JoinType::Full, columns)
    }

    pub fn project_model(
        mut self,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    {
        let relation = self.model_relation_name()?;
        let mut select_list = Vec::with_capacity(M::fields().len());
        with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let scope = self.expr_scope();
            for field in M::fields() {
                select_list.push(
                    scope
                        .qualified_column(
                            &relation,
                            Field::<M, ()>::new(M::table_name(), field.column),
                        )?
                        .into_scalar(),
                );
            }
        })?;
        Ok(self.select_list(select_list))
    }

    pub fn project<P: Projection>(
        mut self,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    {
        let relation = self.model_relation_name()?;
        let projection = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = self.expr_scope();
            P::bind_projection(&mut scope, &relation)?
        });
        Ok(self.select_list(projection?))
    }

    pub fn project_value<E>(
        mut self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = self.expr_scope();
            let handle = scope.handle();
            handle.bind(build(&mut scope)?.into_orm_expression())
        });
        Ok(self.select_list(vec![expr?]))
    }

    pub fn project_tuple<E>(
        mut self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<Vec<E>, DatabaseError>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let exprs = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = self.expr_scope();
            let handle = scope.handle();
            build(&mut scope)?
                .into_iter()
                .map(|expr| handle.bind(expr.into_orm_expression()))
                .collect::<Vec<_>>()
        });
        Ok(self.select_list(exprs?))
    }

    pub fn project_scalar(
        mut self,
        build: impl BindOrmScalar<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = self.expr_scope();
            build.bind_scalar(&mut scope)?
        });
        Ok(self.select_list(vec![expr?]))
    }

    pub fn project_scalars(
        mut self,
        build: impl BindOrmScalarList<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    {
        let exprs = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = self.expr_scope();
            build.bind_scalar_list(&mut scope)?
        });
        Ok(self.select_list(exprs?))
    }

    pub fn group_by<E>(
        self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        self.project_model()?.group_by(build)
    }

    pub fn having<E>(
        self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        self.project_model()?.having(build)
    }

    pub fn group_by_scalar(
        self,
        build: impl BindOrmScalar<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    {
        self.project_model()?.group_by_scalar(build)
    }

    pub fn having_scalar(
        self,
        build: impl BindOrmScalar<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    {
        self.project_model()?.having_scalar(build)
    }

    pub fn order_by(
        self,
        build: impl BindOrmSort<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    {
        self.project_model()?.order_by(build)
    }

    pub fn order_by_expr(
        self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<SortField, DatabaseError>,
    ) -> Result<BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>, DatabaseError>
    {
        self.project_model()?.order_by_expr(build)
    }

    pub fn count(mut self) -> Result<LogicalPlan, DatabaseError> {
        let count = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let scope = self.expr_scope();
            let count = scope.count_all()?;
            scope.alias(count, "count").into_scalar()
        });
        self.select_list(vec![count?]).count()
    }

    pub fn exists(self) -> Result<LogicalPlan, DatabaseError> {
        self.binder.bind_limit_values(self.plan, None, Some(1))
    }

    pub fn delete(self) -> Result<LogicalPlan, DatabaseError> {
        let table_name = M::table_name();
        let table = self
            .binder
            .context
            .table(table_name)?
            .ok_or(DatabaseError::TableNotFound)?;
        let primary_keys = table
            .primary_keys()
            .iter()
            .map(|(_, column)| *column)
            .collect();
        self.binder.with_pk(table.id());
        self.binder.bind_delete(table_name, primary_keys, self.plan)
    }

    pub fn update(
        self,
        build: impl FnOnce(
            &mut UpdateBindScope<'scope_ctx, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<(), DatabaseError>,
    ) -> Result<LogicalPlan, DatabaseError> {
        let table_name = M::table_name();
        let source_name = self.model_relation_name()?;
        self.binder.context.allow_default = true;
        if let Ok(table_id) = self.binder.context.table_id(table_name) {
            self.binder.with_pk(table_id);
        }
        let mut scope = UpdateBindScope {
            binder: self.binder,
            arena: self.arena,
            source_name,
            value_exprs: Vec::new(),
        };
        build(&mut scope)?;
        scope.finish(table_name, self.plan)
    }

    pub fn finish(self) -> Result<LogicalPlan, DatabaseError> {
        self.project_model()?.finish()
    }
}

impl<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>
    BindPlanSelectList<'scope_ctx, 'bind, 'parent, 'arena, T, A, D, M>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
    M: Model,
{
    fn expr_scope<'scope>(
        &'scope mut self,
    ) -> ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D> {
        ExprBindScope {
            binder: self.binder,
            arena: self.arena,
        }
    }

    pub fn project_value<E>(
        mut self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = self.expr_scope();
            let handle = scope.handle();
            handle.bind(build(&mut scope)?.into_orm_expression())
        });
        Ok(self.set_select_list(vec![expr?]))
    }

    pub fn project_tuple<E>(
        mut self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<Vec<E>, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let exprs = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = self.expr_scope();
            let handle = scope.handle();
            build(&mut scope)?
                .into_iter()
                .map(|expr| handle.bind(expr.into_orm_expression()))
                .collect::<Vec<_>>()
        });
        Ok(self.set_select_list(exprs?))
    }

    pub fn project_scalar(
        mut self,
        build: impl BindOrmScalar<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<Self, DatabaseError> {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = self.expr_scope();
            build.bind_scalar(&mut scope)?
        });
        Ok(self.set_select_list(vec![expr?]))
    }

    pub fn project_scalars(
        mut self,
        build: impl BindOrmScalarList<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<Self, DatabaseError> {
        let exprs = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let mut scope = self.expr_scope();
            build.bind_scalar_list(&mut scope)?
        });
        Ok(self.set_select_list(exprs?))
    }

    pub fn group_by<E>(
        mut self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Agg, {
            let mut scope = self.expr_scope();
            let handle = scope.handle();
            handle.bind(build(&mut scope)?.into_orm_expression())
        });
        self.group_by_expr(expr?)
    }

    pub fn having<E>(
        mut self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<E, DatabaseError>,
    ) -> Result<Self, DatabaseError>
    where
        E: IntoOrmExpression,
    {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Having, {
            let mut scope = self.expr_scope();
            let handle = scope.handle();
            handle.bind(build(&mut scope)?.into_orm_expression())
        });
        self.having_expr(expr?)
    }

    pub fn group_by_scalar(
        mut self,
        build: impl BindOrmScalar<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<Self, DatabaseError> {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Agg, {
            let mut scope = self.expr_scope();
            build.bind_scalar(&mut scope)?
        });
        self.group_by_expr(expr?)
    }

    pub fn having_scalar(
        mut self,
        build: impl BindOrmScalar<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<Self, DatabaseError> {
        let expr = with_query_bind_step!(self.binder, QueryBindStep::Having, {
            let mut scope = self.expr_scope();
            build.bind_scalar(&mut scope)?
        });
        self.having_expr(expr?)
    }

    pub fn order_by(
        mut self,
        build: impl BindOrmSort<'bind, 'parent, 'arena, T, A, D>,
    ) -> Result<Self, DatabaseError> {
        let sort = with_query_bind_step!(self.binder, QueryBindStep::Sort, {
            let mut scope = self.expr_scope();
            build.bind_sort(&mut scope)?
        });
        self.sort_field(sort?)
    }

    pub fn order_by_expr(
        mut self,
        build: impl for<'scope> FnOnce(
            &'scope mut ExprBindScope<'scope, 'bind, 'parent, 'arena, T, A, D>,
        ) -> Result<SortField, DatabaseError>,
    ) -> Result<Self, DatabaseError> {
        let sort = with_query_bind_step!(self.binder, QueryBindStep::Sort, {
            let mut scope = self.expr_scope();
            build(&mut scope)?
        });
        self.sort_field(sort?)
    }

    pub fn count(mut self) -> Result<LogicalPlan, DatabaseError> {
        let count = with_query_bind_step!(self.binder, QueryBindStep::Project, {
            let scope = self.expr_scope();
            let count = scope.count_all()?;
            scope.alias(count, "count").into_scalar()
        });
        self.set_select_list(vec![count?])
            .aggregate_without_group()?
            .finish()
    }
}

#[doc(hidden)]
pub trait Projection {
    fn bind_projection<'ctx, 'bind, 'parent, 'arena, T, A, D>(
        scope: &mut ExprBindScope<'ctx, 'bind, 'parent, 'arena, T, A, D>,
        relation: &str,
    ) -> Result<Vec<ExprRef>, DatabaseError>
    where
        T: StorageTransaction,
        A: AsRef<[(usize, LogicalType)]>,
        D: SqlDialect;
}

fn orm_table_alias(source: &QuerySource) -> Option<TableAliasInput> {
    source.alias.as_ref().map(|alias| TableAliasInput {
        name: alias.as_str().into(),
        columns: Vec::new(),
    })
}

fn bind_orm_source<'bind, 'parent, 'arena, T, A, D>(
    binder: &mut Binder<'bind, 'parent, T, A, D>,
    source: QuerySource,
    join_type: Option<JoinType>,
    arena: &mut PlanArena<'arena>,
) -> Result<LogicalPlan, DatabaseError>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    let alias = orm_table_alias(&source);
    binder.bind_base_table_ref(join_type, source.table_name.as_str().into(), alias, arena)
}

fn bind_orm_target_column<'bind, 'parent, 'arena, T, A, D>(
    binder: &mut Binder<'bind, 'parent, T, A, D>,
    source_name: &str,
    column_name: &str,
    arena: &mut PlanArena<'arena>,
) -> Result<ColumnRef, DatabaseError>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    match binder.bind_column_ref_by_name(None, column_name, Some(source_name), arena)? {
        ScalarExpression::ColumnRef { column, .. } => Ok(column),
        _ => Err(DatabaseError::invalid_column(column_name.to_string())),
    }
}

fn bind_orm_insert_plan<'bind, 'parent, 'arena, T, A, D>(
    binder: &mut Binder<'bind, 'parent, T, A, D>,
    table_name: &str,
    columns: Vec<String>,
    mut input_plan: LogicalPlan,
    overwrite: bool,
    arena: &mut PlanArena<'arena>,
) -> Result<LogicalPlan, DatabaseError>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
{
    let input_len = input_plan.output_schema(arena).len();

    let source = binder
        .context
        .source(table_name)?
        .ok_or(DatabaseError::TableNotFound)?;
    let targets = if columns.is_empty() {
        let table_schema = source.schema();
        if input_len > table_schema.len() {
            return Err(DatabaseError::ValuesLenMismatch(
                table_schema.len(),
                input_len,
            ));
        }
        Cow::Borrowed(&table_schema[..input_len])
    } else {
        if input_len != columns.len() {
            return Err(DatabaseError::ValuesLenMismatch(columns.len(), input_len));
        }
        let mut targets = Vec::with_capacity(columns.len());
        for column_name in columns {
            let column = source
                .column(&column_name, arena)
                .ok_or_else(|| DatabaseError::column_not_found(column_name.clone()))?;
            targets.push(column);
        }
        Cow::Owned(targets)
    };

    binder.bind_insert_query(table_name, input_plan, &targets, overwrite, arena)
}

fn bind_orm_insert_model<'bind, 'parent, 'arena, T, A, D, M>(
    binder: &mut Binder<'bind, 'parent, T, A, D>,
    params: Vec<(&'static str, DataValue)>,
    arena: &mut PlanArena<'arena>,
) -> Result<LogicalPlan, DatabaseError>
where
    T: StorageTransaction,
    A: AsRef<[(usize, LogicalType)]>,
    D: SqlDialect,
    M: Model,
{
    let table_name = M::table_name();
    let source = binder
        .context
        .source_and_bind(table_name, None, None, false, arena)?
        .ok_or(DatabaseError::TableNotFound)?;
    let params = params.into_iter().collect::<BTreeMap<_, _>>();
    let mut schema_ref = Vec::with_capacity(M::fields().len());
    let mut row = Vec::with_capacity(M::fields().len());

    for field in M::fields() {
        let column = source
            .column(field.column, arena)
            .ok_or_else(|| DatabaseError::column_not_found(field.column.to_string()))?;
        let column_catalog = arena.column(column);
        let value = params
            .get(field.column)
            .ok_or_else(|| DatabaseError::parameter_not_found(field.column))?
            .clone()
            .cast(column_catalog.datatype())?;
        value.check_len(column_catalog.datatype())?;
        if matches!(value, DataValue::Null) && !column_catalog.nullable() {
            return Err(DatabaseError::not_null_column(
                column_catalog.name().to_string(),
            ));
        }
        schema_ref.push(column);
        row.push(arena.alloc_expression(ScalarExpression::Constant(value)));
    }

    binder.bind_insert_values(table_name, schema_ref, row, 1, false, arena)
}

fn describe_text_value(value: Option<DataValue>) -> String {
    match value {
        Some(DataValue::Utf8 { value, .. }) => value.into_string(),
        Some(other) => other.to_string(),
        None => String::new(),
    }
}

/// Trait implemented by ORM models.
///
/// In normal usage you should derive this trait with `#[derive(Model)]` rather
/// than implementing it by hand. The derive macro generates tuple mapping and
/// model metadata.
pub trait Model: Sized + FromQueryRow {
    /// Rust type used as the model primary key.
    ///
    /// This associated type lets APIs such as
    /// [`Database::get`](crate::orm::Database::get)
    /// infer the key type directly from the model, so callers only need to
    /// write `database.get::<User>(&id)`.
    type PrimaryKey: ToDataValue;

    /// Returns the backing table name for the model.
    fn table_name() -> &'static str;

    /// Returns metadata for every persisted field on the model.
    fn fields() -> &'static [OrmField];

    /// Returns secondary indexes declared by the model.
    fn indexes() -> &'static [(&'static str, &'static [&'static str], bool)] {
        &[]
    }

    /// Converts the model into named query parameters.
    fn params(&self) -> Vec<(&'static str, DataValue)>;

    /// Returns a reference to the current primary-key value.
    fn primary_key(&self) -> &Self::PrimaryKey;

    /// Returns metadata for the primary-key field.
    fn primary_key_field() -> &'static OrmField {
        Self::fields()
            .iter()
            .find(|field| field.primary_key)
            .expect("ORM model must define exactly one primary key field")
    }
}

/// Conversion trait from [`DataValue`] into Rust values for ORM mapping.
///
/// This trait is mainly intended for framework internals and derive-generated
/// code, but it also powers scalar projections decoded from binder-backed ORM plans.
///
/// Built-in scalar types already implement this trait, so most users only need
/// to pick the target type when decoding:
///
/// ```rust,ignore
/// let ids = database
///     .bind(|ctx| ctx.from::<User>()?.project_scalar(User::id()))?
///     .project_value::<i32>();
/// # Ok::<(), kite_sql::errors::DatabaseError>(())
/// ```
pub trait FromDataValue: Sized + MaybeSend {
    /// Returns the logical SQL type used for conversion, when one is required.
    fn logical_type() -> Option<LogicalType>;

    /// Converts a raw [`DataValue`] into `Self`.
    fn from_data_value(value: DataValue) -> Result<Self, DatabaseError>;
}

/// Conversion trait from a projected result tuple into a Rust value.
///
/// This is implemented for tuples such as `(i32, String)` by the ORM itself.
///
/// ```rust,ignore
/// let rows = database
///     .bind(|ctx| ctx.from::<User>()?.project_scalars((User::id(), User::name())))?
///     .project_tuple::<(i32, String)>();
/// # Ok::<(), kite_sql::errors::DatabaseError>(())
/// ```
pub trait FromQueryTuple: Sized + MaybeSend {
    /// Decodes one projected tuple into `Self`.
    fn from_query_tuple(tuple: &mut ResultRow<'_, '_>) -> Result<Self, DatabaseError>;
}

/// Conversion trait from a query result row into a Rust value.
///
/// `#[derive(Model)]` and `#[derive(Projection)]` generate this automatically.
pub trait FromQueryRow: Sized + MaybeSend {
    /// Decodes one result row into `Self`.
    fn from_query_row(
        schema: &SchemaView<'_, '_>,
        tuple: &mut ResultRow<'_, '_>,
    ) -> Result<Self, DatabaseError>;
}

pub trait FromTxnRow<'txn>: Sized + MaybeSend {
    fn from_txn_row(
        schema: &SchemaView<'_, '_>,
        row: &mut ResultRow<'_, 'txn>,
    ) -> Result<Self, DatabaseError>;
}

pub trait FromTxnValue<'txn>: Sized {
    fn logical_type() -> Option<LogicalType>;

    fn from_txn_value(value: TxnValue<'txn>) -> Result<Self, DatabaseError>;
}

impl<'txn, T: FromDataValue> FromTxnValue<'txn> for T {
    fn logical_type() -> Option<LogicalType> {
        T::logical_type()
    }

    fn from_txn_value(value: TxnValue<'txn>) -> Result<Self, DatabaseError> {
        T::from_data_value(value.into_value())
    }
}

macro_rules! impl_from_txn_value_for_cow {
    ($borrowed:ty, $owned:ty, $into:ident) => {
        impl<'txn> FromTxnValue<'txn> for Cow<'txn, $borrowed> {
            fn logical_type() -> Option<LogicalType> {
                <$owned as FromDataValue>::logical_type()
            }

            fn from_txn_value(value: TxnValue<'txn>) -> Result<Self, DatabaseError> {
                value
                    .$into()
                    .map_err(|value| invalid_from_data_value::<Self>(&value))
            }
        }

        impl<'txn> FromTxnValue<'txn> for Option<Cow<'txn, $borrowed>> {
            fn logical_type() -> Option<LogicalType> {
                <$owned as FromDataValue>::logical_type()
            }

            fn from_txn_value(value: TxnValue<'txn>) -> Result<Self, DatabaseError> {
                if value.is_null() {
                    return Ok(None);
                }
                Cow::from_txn_value(value).map(Some)
            }
        }
    };
}

impl_from_txn_value_for_cow!(str, String, into_str);
impl_from_txn_value_for_cow!([u8], Vec<u8>, into_bytes);

/// Typed adapter over a [`ResultIter`] that yields projected values instead of raw tuples.
///
/// This adapts a raw ORM result iterator into scalar projected values.
///
/// ```rust,ignore
/// let mut ids = database
///     .bind(|ctx| ctx.from::<User>()?.project_scalar(User::id()))?
///     .project_value::<i32>();
///
/// let first = ids.next().transpose()?;
/// ids.done()?;
/// # let _ = first;
/// # Ok::<(), kite_sql::errors::DatabaseError>(())
/// ```
pub struct ProjectValueIter<I, T> {
    inner: I,
    _marker: PhantomData<T>,
}

/// Convenience adapters for raw result iterators produced by binder-backed ORM plans.
pub trait OrmQueryResultExt: ResultIter + Sized {
    fn project_value<T: FromDataValue>(self) -> ProjectValueIter<Self, T> {
        ProjectValueIter::new(self)
    }

    fn project_tuple<T: FromQueryTuple>(self) -> ProjectTupleIter<Self, T> {
        ProjectTupleIter::new(self)
    }
}

impl<I: ResultIter> OrmQueryResultExt for I {}

#[maybe_async]
impl<I, T> ProjectValueIter<I, T>
where
    I: ResultIter,
    T: FromDataValue,
{
    fn new(inner: I) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }

    /// Finishes the underlying raw iterator explicitly.
    ///
    /// This is useful when you stop iterating early and want to release the
    /// underlying result stream.
    pub async fn done(self) -> Result<(), DatabaseError> {
        self.inner.done().await
    }
}

#[maybe_async]
impl<I, T> AsyncIter for ProjectValueIter<I, T>
where
    I: ResultIter + MaybeSend,
    T: FromDataValue + MaybeSend,
{
    #[async_only]
    type Item = Result<T, DatabaseError>;

    /// Reads the next row.
    #[async_only]
    async fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .next_tuple(|_, tuple| extract_value_from_tuple::<T>(tuple))
            .await
            .transpose()
            .map(|value| value.and_then(std::convert::identity))
    }
}

/// Typed adapter over a [`ResultIter`] that yields projected tuples.
///
/// This adapts a raw ORM result iterator into tuple projected rows.
///
/// ```rust,ignore
/// let mut rows = database
///     .bind(|ctx| ctx.from::<User>()?.project_scalars((User::id(), User::name())))?
///     .project_tuple::<(i32, String)>();
///
/// let first = rows.next().transpose()?;
/// rows.done()?;
/// # let _ = first;
/// # Ok::<(), kite_sql::errors::DatabaseError>(())
/// ```
pub struct ProjectTupleIter<I, T> {
    inner: I,
    _marker: PhantomData<T>,
}

#[maybe_async]
impl<I, T> ProjectTupleIter<I, T>
where
    I: ResultIter,
    T: FromQueryTuple,
{
    fn new(inner: I) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }

    /// Finishes the underlying raw iterator explicitly.
    ///
    /// This is useful when you stop iterating early and want to release the
    /// underlying result stream.
    pub async fn done(self) -> Result<(), DatabaseError> {
        self.inner.done().await
    }
}

#[maybe_async]
impl<I, T> AsyncIter for ProjectTupleIter<I, T>
where
    I: ResultIter + MaybeSend,
    T: FromQueryTuple + MaybeSend,
{
    #[async_only]
    type Item = Result<T, DatabaseError>;

    /// Reads the next row.
    #[async_only]
    async fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .next_tuple(|_, tuple| extract_projected_tuple::<T>(tuple))
            .await
            .transpose()
            .map(|tuple| tuple.and_then(std::convert::identity))
    }
}

#[maybe_async]
#[sync_only]
impl<I, T> Iterator for ProjectValueIter<I, T>
where
    I: ResultIter,
    T: FromDataValue,
{
    /// Each item is one projected scalar value decoded into `T`.
    type Item = Result<T, DatabaseError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .next_tuple(|_, tuple| extract_value_from_tuple::<T>(tuple))
            .transpose()
            .map(|value| value.and_then(std::convert::identity))
    }
}

#[maybe_async]
#[sync_only]
impl<I, T> Iterator for ProjectTupleIter<I, T>
where
    I: ResultIter,
    T: FromQueryTuple,
{
    /// Each item is one projected row decoded into `T`.
    type Item = Result<T, DatabaseError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .next_tuple(|_, tuple| extract_projected_tuple::<T>(tuple))
            .transpose()
            .map(|tuple| tuple.and_then(std::convert::identity))
    }
}

/// Conversion trait from Rust values into [`DataValue`] for ORM parameters.
///
/// This trait is mainly intended for framework internals and derive-generated
/// code. It is what allows model fields, filter values, and primary keys to be
/// passed into prepared ORM statements.
pub trait ToDataValue {
    /// Converts the value into a [`DataValue`].
    fn to_data_value(&self) -> DataValue;
}

/// Maps a Rust field type to the SQL column type used by ORM DDL helpers.
///
/// `#[derive(Model)]` relies on this trait to build `CREATE TABLE` statements.
/// Most built-in scalar types already implement it, and custom types can opt in
/// by implementing this trait together with [`FromDataValue`] and [`ToDataValue`].
///
/// This trait only affects ORM-generated DDL. Query decoding still goes through
/// [`FromDataValue`], and bound parameters still go through [`ToDataValue`].
pub trait ModelColumnType {
    /// Returns the core logical type used in ORM-generated DDL.
    fn logical_type() -> LogicalType;

    /// Whether this field type maps to a nullable SQL column.
    fn nullable() -> bool {
        false
    }
}

/// Marker trait for string-like model fields that support `#[model(varchar = N)]`
/// and `#[model(char = N)]`.
///
/// This is mainly used by the `Model` derive macro and usually does not need to
/// be implemented manually unless you are introducing a custom string wrapper
/// type.
pub trait StringType {}

/// Marker trait for decimal-like model fields that support precision/scale DDL attributes.
///
/// This is mainly used by the `Model` derive macro and usually does not need to
/// be implemented manually unless you are introducing a custom decimal wrapper
/// type.
pub trait DecimalType {}

#[doc(hidden)]
pub fn take_value_at<T: FromDataValue>(
    tuple: &mut ResultRow<'_, '_>,
    index: Option<usize>,
    field_name: &str,
) -> Result<T, DatabaseError> {
    let idx = index.ok_or_else(|| DatabaseError::ColumnNotFound {
        name: field_name.to_string(),
        span: None,
    })?;
    let value = tuple.take_value(idx).ok_or(DatabaseError::MisMatch(
        "the query result schema",
        "the query result tuple",
    ))?;
    let value = match T::logical_type() {
        Some(ty) => value.cast(&ty)?,
        None => value,
    };

    T::from_data_value(value)
}

#[doc(hidden)]
pub fn take_txn_value_at<'txn, T: FromTxnValue<'txn>>(
    row: &mut ResultRow<'_, 'txn>,
    index: Option<usize>,
    field_name: &str,
) -> Result<T, DatabaseError> {
    let idx = index.ok_or_else(|| DatabaseError::ColumnNotFound {
        name: field_name.to_string(),
        span: None,
    })?;
    let value = row.take_txn_value(idx).ok_or(DatabaseError::MisMatch(
        "the query result schema",
        "the query result tuple",
    ))?;
    let value = match T::logical_type() {
        Some(ty) => value.cast(&ty)?,
        None => value,
    };

    T::from_txn_value(value)
}

macro_rules! impl_from_data_value_by_method {
    ($ty:ty, $method:ident) => {
        impl FromDataValue for $ty {
            fn logical_type() -> Option<LogicalType> {
                LogicalType::type_trans::<Self>()
            }

            fn from_data_value(value: DataValue) -> Result<Self, crate::errors::DatabaseError> {
                value
                    .$method()
                    .ok_or_else(|| crate::orm::invalid_from_data_value::<Self>(&value))
            }
        }
    };
}

macro_rules! impl_to_data_value_by_clone {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl ToDataValue for $ty {
                fn to_data_value(&self) -> DataValue {
                    DataValue::from(self.clone())
                }
            }
        )+
    };
}

impl_from_data_value_by_method!(bool, bool);
impl_from_data_value_by_method!(i8, i8);
impl_from_data_value_by_method!(i16, i16);
impl_from_data_value_by_method!(i32, i32);
impl_from_data_value_by_method!(i64, i64);
impl_from_data_value_by_method!(u8, u8);
impl_from_data_value_by_method!(u16, u16);
impl_from_data_value_by_method!(u32, u32);
impl_from_data_value_by_method!(u64, u64);
impl_from_data_value_by_method!(f32, float);
impl_from_data_value_by_method!(f64, double);
#[cfg(feature = "decimal")]
impl_from_data_value_by_method!(Decimal, decimal);

impl_to_data_value_by_clone!(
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
    Vec<u8>
);
#[cfg(feature = "decimal")]
impl_to_data_value_by_clone!(Decimal);

macro_rules! impl_model_column_type {
    ($logical_type:expr; $($ty:ty),+ $(,)?) => {
        $(
            impl ModelColumnType for $ty {
                fn logical_type() -> LogicalType {
                    $logical_type
                }
            }
        )+
    };
}

impl_model_column_type!(LogicalType::Varbinary(None); Vec<u8>, Cow<'_, [u8]>);
impl_model_column_type!(LogicalType::Boolean; bool);
impl_model_column_type!(LogicalType::Tinyint; i8);
impl_model_column_type!(LogicalType::Smallint; i16);
impl_model_column_type!(LogicalType::Integer; i32);
impl_model_column_type!(LogicalType::Bigint; i64);
impl_model_column_type!(LogicalType::UTinyint; u8);
impl_model_column_type!(LogicalType::USmallint; u16);
impl_model_column_type!(LogicalType::UInteger; u32);
impl_model_column_type!(LogicalType::UBigint; u64);
impl_model_column_type!(LogicalType::Float; f32);
impl_model_column_type!(LogicalType::Double; f64);
#[cfg(feature = "decimal")]
impl_model_column_type!(LogicalType::Decimal(None, None); Decimal);
impl_model_column_type!(
    LogicalType::Varchar(None, CharLengthUnits::Characters);
    String,
    Arc<str>,
    Cow<'_, str>
);

impl StringType for String {}
impl StringType for Arc<str> {}
impl StringType for Cow<'_, str> {}
#[cfg(feature = "decimal")]
impl DecimalType for Decimal {}

#[cfg(feature = "time")]
mod chrono_orm {
    use super::{FromDataValue, ModelColumnType, ToDataValue};
    use crate::types::value::DataValue;
    use crate::types::LogicalType;
    use chrono::{NaiveDate, NaiveDateTime, NaiveTime};

    impl_from_data_value_by_method!(NaiveDate, date);
    impl_from_data_value_by_method!(NaiveDateTime, datetime);
    impl_from_data_value_by_method!(NaiveTime, time);

    impl_model_column_type!(LogicalType::Date; NaiveDate);
    impl_model_column_type!(LogicalType::DateTime; NaiveDateTime);
    impl_model_column_type!(LogicalType::Time(Some(0)); NaiveTime);

    impl ToDataValue for NaiveDate {
        fn to_data_value(&self) -> DataValue {
            DataValue::from(self)
        }
    }

    impl ToDataValue for NaiveDateTime {
        fn to_data_value(&self) -> DataValue {
            DataValue::from(self)
        }
    }

    impl ToDataValue for NaiveTime {
        fn to_data_value(&self) -> DataValue {
            DataValue::from(self)
        }
    }
}

impl FromDataValue for Vec<u8> {
    fn logical_type() -> Option<LogicalType> {
        LogicalType::type_trans::<Self>()
    }

    fn from_data_value(value: DataValue) -> Result<Self, DatabaseError> {
        if let DataValue::Binary { value, .. } = value {
            Ok(value.into_vec())
        } else {
            Err(invalid_from_data_value::<Self>(&value))
        }
    }
}

impl FromDataValue for String {
    fn logical_type() -> Option<LogicalType> {
        LogicalType::type_trans::<Self>()
    }

    fn from_data_value(value: DataValue) -> Result<Self, DatabaseError> {
        if let DataValue::Utf8 { value, .. } = value {
            Ok(value.into_string())
        } else {
            Err(invalid_from_data_value::<Self>(&value))
        }
    }
}

impl FromDataValue for Arc<str> {
    fn logical_type() -> Option<LogicalType> {
        Some(LogicalType::Varchar(None, CharLengthUnits::Characters))
    }

    fn from_data_value(value: DataValue) -> Result<Self, DatabaseError> {
        if let DataValue::Utf8 { value, .. } = value {
            Ok(value.as_str().into())
        } else {
            Err(invalid_from_data_value::<Self>(&value))
        }
    }
}

impl ToDataValue for Arc<str> {
    fn to_data_value(&self) -> DataValue {
        DataValue::from(self.to_string())
    }
}

impl ToDataValue for str {
    fn to_data_value(&self) -> DataValue {
        DataValue::from(self.to_string())
    }
}

impl ToDataValue for &str {
    fn to_data_value(&self) -> DataValue {
        DataValue::from((*self).to_string())
    }
}

impl ToDataValue for Cow<'_, str> {
    fn to_data_value(&self) -> DataValue {
        DataValue::from(self.to_string())
    }
}

impl ToDataValue for Cow<'_, [u8]> {
    fn to_data_value(&self) -> DataValue {
        DataValue::from(self.to_vec())
    }
}

impl<T: FromDataValue> FromDataValue for Option<T> {
    fn logical_type() -> Option<LogicalType> {
        T::logical_type()
    }

    fn from_data_value(value: DataValue) -> Result<Self, DatabaseError> {
        if matches!(value, DataValue::Null) {
            Ok(None)
        } else {
            T::from_data_value(value).map(Some)
        }
    }
}

impl<T: ToDataValue> ToDataValue for Option<T> {
    fn to_data_value(&self) -> DataValue {
        match self {
            Some(value) => value.to_data_value(),
            None => DataValue::Null,
        }
    }
}

impl<T: ModelColumnType> ModelColumnType for Option<T> {
    fn logical_type() -> LogicalType {
        T::logical_type()
    }

    fn nullable() -> bool {
        true
    }
}

impl<T: StringType> StringType for Option<T> {}
impl<T: DecimalType> DecimalType for Option<T> {}

macro_rules! impl_from_query_tuple {
    ($(($($name:ident),+)),+ $(,)?) => {
        $(
            impl<$($name),+> FromQueryTuple for ($($name,)+)
            where
                $($name: FromDataValue,)+
            {
                #[allow(non_snake_case)]
                fn from_query_tuple(tuple: &mut ResultRow<'_, '_>) -> Result<Self, DatabaseError> {
                    let expected_len = [$(stringify!($name)),+].len();
                    if tuple.len() != expected_len {
                        return Err(DatabaseError::MisMatch(
                            "the expected tuple projection width",
                            "the query result",
                        ));
                    }
                    let mut indexes = 0..expected_len;

                    $(
                        let $name = extract_projected_data_value::<$name>(
                            take_projected_value(
                                tuple,
                                indexes.next().expect("checked projected tuple width"),
                            ),
                            expected_len,
                        )?;
                    )+

                    Ok(($($name,)+))
                }
            }
        )+
    };
}

impl_from_query_tuple!(
    (A, B),
    (A, B, C),
    (A, B, C, D),
    (A, B, C, D, E),
    (A, B, C, D, E, F),
    (A, B, C, D, E, F, G),
    (A, B, C, D, E, F, G, H),
);

fn model_column_default(model: &OrmField) -> Option<&ScalarExpression> {
    model.default.as_ref()
}

fn catalog_column_default<'a>(
    column: &ColumnCatalog,
    arena: &'a PlanArena<'_>,
) -> Option<&'a ScalarExpression> {
    column.desc().default.map(|expr| arena.expression(expr))
}

fn model_column_type_matches_catalog(model: &OrmField, column: &ColumnCatalog) -> bool {
    model.data_type == *column.datatype()
}

fn model_column_matches_catalog(
    model: &OrmField,
    column: &ColumnCatalog,
    arena: &PlanArena<'_>,
) -> Result<bool, DatabaseError> {
    Ok(model.primary_key == column.desc().is_primary()
        && model.unique == column.desc().is_unique()
        && model.nullable == column.nullable()
        && model_column_type_matches_catalog(model, column)
        && model_column_default(model) == catalog_column_default(column, arena))
}

fn model_column_rename_compatible(
    model: &OrmField,
    column: &ColumnCatalog,
    arena: &PlanArena<'_>,
) -> Result<bool, DatabaseError> {
    Ok(model.primary_key == column.desc().is_primary()
        && model.unique == column.desc().is_unique()
        && model.nullable == column.nullable()
        && model_column_type_matches_catalog(model, column)
        && model_column_default(model) == catalog_column_default(column, arena))
}

#[maybe_async]
async fn extract_optional_model<I, M>(iter: I) -> Result<Option<M>, DatabaseError>
where
    I: ResultIter,
    M: Model,
{
    extract_optional_row(iter).await
}

#[maybe_async]
async fn extract_optional_row<I, T>(mut iter: I) -> Result<Option<T>, DatabaseError>
where
    I: ResultIter,
    T: FromQueryRow,
{
    Ok(
        match iter
            .next_tuple(|schema, tuple| T::from_query_row(schema, tuple))
            .await?
        {
            Some(row) => Some(row?),
            None => None,
        },
    )
}

fn convert_projected_value<T: FromDataValue>(value: DataValue) -> Result<T, DatabaseError> {
    let value = match T::logical_type() {
        Some(ty) => value.cast(&ty)?,
        None => value,
    };

    T::from_data_value(value)
}

fn invalid_from_data_value<T>(value: &DataValue) -> DatabaseError {
    DatabaseError::InvalidValue(format!(
        "failed to convert {} value `{value}` into {}",
        value.logical_type(),
        std::any::type_name::<T>()
    ))
}

fn take_projected_value(tuple: &mut ResultRow<'_, '_>, index: usize) -> Option<DataValue> {
    tuple.take_value(index)
}

fn extract_projected_data_value<T: FromDataValue>(
    value: Option<DataValue>,
    _expected_len: usize,
) -> Result<T, DatabaseError> {
    let value = value.ok_or(DatabaseError::MisMatch(
        "the expected tuple projection width",
        "the query result",
    ))?;
    convert_projected_value::<T>(value)
}

fn extract_value_from_tuple<T: FromDataValue>(
    tuple: &mut ResultRow<'_, '_>,
) -> Result<T, DatabaseError> {
    let value = if tuple.len() == 1 {
        take_projected_value(tuple, 0).expect("checked one projected expression")
    } else {
        return Err(DatabaseError::MisMatch(
            "one projected expression",
            "the query result",
        ));
    };

    convert_projected_value::<T>(value)
}

fn extract_projected_tuple<T: FromQueryTuple>(
    tuple: &mut ResultRow<'_, '_>,
) -> Result<T, DatabaseError> {
    T::from_query_tuple(tuple)
}

#[maybe_async]
async fn orm_analyze<E: BindSource, M: Model>(executor: E) -> Result<(), DatabaseError> {
    executor
        .execute(false, |state, tx| {
            state
                .build_plan(&[], tx, |binder, arena| {
                    binder.bind_analyze(M::table_name(), arena)
                })
                .map(Executor::from_plan)
        })
        .await?
        .done()
        .await
}

#[maybe_async]
async fn orm_insert<E: BindSource, M: Model>(executor: E, model: &M) -> Result<(), DatabaseError> {
    let params = model.params();
    executor
        .execute(false, |state, tx| {
            state
                .build_plan(&[], tx, |binder, arena| {
                    bind_orm_insert_model::<_, _, _, M>(binder, params, arena)
                })
                .map(Executor::from_plan)
        })
        .await?
        .done()
        .await
}

#[maybe_async]
async fn orm_get<E: BindSource, M: Model>(
    executor: E,
    key: &M::PrimaryKey,
) -> Result<Option<M>, DatabaseError> {
    extract_optional_model(bind_get::<_, M>(executor, key).await?).await
}

/// Binds the lookup of one `M` by primary key.
#[maybe_async]
async fn bind_get<E: BindSource, M: Model>(
    executor: E,
    key: &M::PrimaryKey,
) -> Result<E::Iter, DatabaseError> {
    let primary_key = M::primary_key_field();
    let key = key.to_data_value();
    bind_orm_context(executor, true, |ctx| {
        let plan: LogicalPlan = ctx
            .from::<M>()?
            .filter(|expr| {
                let column = expr.qualified_column(
                    M::table_name(),
                    Field::<M, ()>::new(M::table_name(), primary_key.column),
                )?;
                column.eq(expr.data_value(key))
            })?
            .finish()?;
        Ok(plan)
    })
    .await
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;

    /// Reads every row of an ORM iterator, on either path.
    #[keep_async_fn]
    trait TryCollect<T> {
        async fn try_collect(self) -> Result<Vec<T>, DatabaseError>;
    }

    impl<I, T> TryCollect<T> for I
    where
        I: AsyncIter<Item = Result<T, DatabaseError>>,
    {
        // `next` is `Iterator::next` on the sync path only.
        #[allow(clippy::while_let_on_iterator)]
        async fn try_collect(mut self) -> Result<Vec<T>, DatabaseError> {
            let mut rows = Vec::new();
            while let Some(row) = self.next().await {
                rows.push(row?);
            }
            Ok(rows)
        }
    }

    use crate::expression::BinaryOperator;
    use crate::types::tuple::{Schema, SchemaView, Tuple, TupleImpl};
    use std::sync::Arc;

    #[derive(Debug, PartialEq, Eq)]
    struct User;

    #[derive(Default, Debug, PartialEq, Eq)]
    struct OrmUnitUser {
        id: i32,
        name: String,
        age: Option<i32>,
    }

    const ORM_UNIT_USER_FIELDS: &[OrmField] = &[
        OrmField {
            column: "id",
            column_index: 0,
            data_type: LogicalType::Integer,
            nullable: false,
            default: None,
            primary_key: true,
            unique: false,
        },
        OrmField {
            column: "name",
            column_index: 1,
            data_type: LogicalType::Varchar(None, CharLengthUnits::Characters),
            nullable: false,
            default: None,
            primary_key: false,
            unique: false,
        },
        OrmField {
            column: "age",
            column_index: 2,
            data_type: LogicalType::Integer,
            nullable: true,
            default: None,
            primary_key: false,
            unique: false,
        },
    ];

    impl OrmUnitUser {
        fn id() -> Field<Self, i32> {
            Field::new("orm_unit_users", "id")
        }

        fn name() -> Field<Self, String> {
            Field::new("orm_unit_users", "name")
        }

        fn age() -> Field<Self, Option<i32>> {
            Field::new("orm_unit_users", "age")
        }
    }

    impl FromQueryRow for OrmUnitUser {
        fn from_query_row(
            schema: &SchemaView<'_, '_>,
            tuple: &mut ResultRow<'_, '_>,
        ) -> Result<Self, DatabaseError> {
            Ok(Self {
                id: take_value_at(tuple, schema.position("id"), "id")?,
                name: take_value_at(tuple, schema.position("name"), "name")?,
                age: take_value_at(tuple, schema.position("age"), "age")?,
            })
        }
    }

    impl<'txn> FromTxnRow<'txn> for OrmUnitUser {
        fn from_txn_row(
            schema: &SchemaView<'_, '_>,
            row: &mut ResultRow<'_, 'txn>,
        ) -> Result<Self, DatabaseError> {
            Self::from_query_row(schema, row)
        }
    }

    impl Model for OrmUnitUser {
        type PrimaryKey = i32;

        fn table_name() -> &'static str {
            "orm_unit_users"
        }

        fn fields() -> &'static [OrmField] {
            ORM_UNIT_USER_FIELDS
        }

        fn params(&self) -> Vec<(&'static str, DataValue)> {
            vec![
                ("id", self.id.to_data_value()),
                ("name", self.name.to_data_value()),
                ("age", self.age.to_data_value()),
            ]
        }

        fn primary_key(&self) -> &Self::PrimaryKey {
            &self.id
        }
    }

    #[derive(Default, Debug, PartialEq, Eq)]
    struct OrmUnitOrder {
        id: i32,
        user_id: i32,
        amount: i32,
    }

    const ORM_UNIT_ORDER_FIELDS: &[OrmField] = &[
        OrmField {
            column: "id",
            column_index: 0,
            data_type: LogicalType::Integer,
            nullable: false,
            default: None,
            primary_key: true,
            unique: false,
        },
        OrmField {
            column: "user_id",
            column_index: 1,
            data_type: LogicalType::Integer,
            nullable: false,
            default: None,
            primary_key: false,
            unique: false,
        },
        OrmField {
            column: "amount",
            column_index: 2,
            data_type: LogicalType::Integer,
            nullable: false,
            default: None,
            primary_key: false,
            unique: false,
        },
    ];

    impl OrmUnitOrder {
        fn id() -> Field<Self, i32> {
            Field::new("orm_unit_orders", "id")
        }

        fn user_id() -> Field<Self, i32> {
            Field::new("orm_unit_orders", "user_id")
        }

        fn amount() -> Field<Self, i32> {
            Field::new("orm_unit_orders", "amount")
        }
    }

    impl FromQueryRow for OrmUnitOrder {
        fn from_query_row(
            schema: &SchemaView<'_, '_>,
            tuple: &mut ResultRow<'_, '_>,
        ) -> Result<Self, DatabaseError> {
            Ok(Self {
                id: take_value_at(tuple, schema.position("id"), "id")?,
                user_id: take_value_at(tuple, schema.position("user_id"), "user_id")?,
                amount: take_value_at(tuple, schema.position("amount"), "amount")?,
            })
        }
    }

    impl Model for OrmUnitOrder {
        type PrimaryKey = i32;

        fn table_name() -> &'static str {
            "orm_unit_orders"
        }

        fn fields() -> &'static [OrmField] {
            ORM_UNIT_ORDER_FIELDS
        }

        fn params(&self) -> Vec<(&'static str, DataValue)> {
            vec![
                ("id", self.id.to_data_value()),
                ("user_id", self.user_id.to_data_value()),
                ("amount", self.amount.to_data_value()),
            ]
        }

        fn primary_key(&self) -> &Self::PrimaryKey {
            &self.id
        }
    }

    async fn build_orm_unit_database(
    ) -> Result<crate::db::Database<crate::storage::TestStorage>, DatabaseError> {
        let mut database = crate::db::DataBaseBuilder::path("./orm-unit-test")
            .build_in_memory()
            .await?;
        database
            .ddl("create table orm_unit_users (id int primary key, name varchar, age int null)")
            .await?;
        database
            .ddl("create table orm_unit_orders (id int primary key, user_id int, amount int)")
            .await?;

        for user in [
            OrmUnitUser {
                id: 1,
                name: "Alice".to_string(),
                age: Some(18),
            },
            OrmUnitUser {
                id: 2,
                name: "Bob".to_string(),
                age: Some(20),
            },
            OrmUnitUser {
                id: 3,
                name: "Cara".to_string(),
                age: None,
            },
        ] {
            database.insert(&user).await?;
        }

        for order in [
            OrmUnitOrder {
                id: 1,
                user_id: 1,
                amount: 100,
            },
            OrmUnitOrder {
                id: 2,
                user_id: 1,
                amount: 150,
            },
            OrmUnitOrder {
                id: 3,
                user_id: 2,
                amount: 200,
            },
        ] {
            database.insert(&order).await?;
        }

        Ok(database)
    }

    #[test]
    fn field_accessors_and_sort_build_expected_metadata() {
        let field = Field::<User, i32>::new("users", "id");
        assert_eq!(field.table_name(), "users");
        assert_eq!(field.column_name(), "id");

        let asc = Field::<User, i32>::new("users", "id").asc();
        assert_eq!(asc.field.table_name(), "users");
        assert_eq!(asc.field.column_name(), "id");
        assert!(asc.asc);
        assert!(!asc.nulls_first);

        let desc_nulls_first = Field::<User, i32>::new("users", "id").desc().nulls_first();
        assert!(!desc_nulls_first.asc);
        assert!(desc_nulls_first.nulls_first);

        let asc_nulls_last = Field::<User, i32>::new("users", "id")
            .nulls_first()
            .asc()
            .nulls_last();
        assert!(asc_nulls_last.asc);
        assert!(!asc_nulls_last.nulls_first);
    }

    #[test]
    fn describe_column_decodes_projected_tuple_values() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let arena = PlanArena::new(&table_arena);
        let schema: Schema = Vec::new();
        let schema_view = SchemaView::new(&schema, &arena);
        let mut tuple: TupleImpl = Tuple::new(
            None,
            vec![
                DataValue::from("id".to_string()),
                DataValue::from("Integer".to_string()),
                DataValue::Int32(4),
                DataValue::from("true".to_string()),
                DataValue::from("PRI".to_string()),
                DataValue::Null,
            ],
        )
        .into();

        let column = DescribeColumn::from_query_row(&schema_view, &mut ResultRow::new(&mut tuple))?;
        assert_eq!(
            column,
            DescribeColumn {
                field: "id".to_string(),
                data_type: "Integer".to_string(),
                len: "4".to_string(),
                nullable: true,
                key: "PRI".to_string(),
                default: "NULL".to_string(),
            }
        );
        assert!(tuple.iter().all(|value| matches!(value, DataValue::Null)));
        assert_eq!(describe_text_value(None), "");

        Ok(())
    }

    #[test]
    fn data_value_conversion_traits_handle_scalars_options_and_errors() -> Result<(), DatabaseError>
    {
        assert_eq!(i32::from_data_value(DataValue::Int32(7))?, 7);
        assert_eq!(
            String::from_data_value(DataValue::from("kite".to_string()))?,
            "kite"
        );
        assert_eq!(
            Arc::<str>::from_data_value(DataValue::from("sql".to_string()))?,
            Arc::<str>::from("sql")
        );
        assert_eq!(Option::<i32>::from_data_value(DataValue::Null)?, None);
        assert_eq!(
            Option::<i32>::from_data_value(DataValue::Int32(9))?,
            Some(9)
        );

        assert_eq!(
            Vec::<u8>::from_data_value(DataValue::from(vec![0, 255]))?,
            vec![0, 255]
        );
        assert_eq!(
            vec![0u8, 255].to_data_value(),
            DataValue::from(vec![0, 255])
        );
        assert_eq!(
            <Vec<u8> as ModelColumnType>::logical_type(),
            LogicalType::Varbinary(None)
        );
        assert_eq!(Option::<Vec<u8>>::from_data_value(DataValue::Null)?, None);
        assert!(Vec::<u8>::from_data_value(DataValue::Int32(1)).is_err());
        assert_eq!(true.to_data_value(), DataValue::Boolean(true));
        assert_eq!("name".to_data_value(), DataValue::from("name".to_string()));
        assert_eq!(Option::<i32>::None.to_data_value(), DataValue::Null);
        assert_eq!(Some(3i32).to_data_value(), DataValue::Int32(3));

        assert_eq!(
            <i32 as ModelColumnType>::logical_type(),
            LogicalType::Integer
        );
        assert!(!<i32 as ModelColumnType>::nullable());
        assert_eq!(
            <Option<String> as ModelColumnType>::logical_type(),
            LogicalType::Varchar(None, CharLengthUnits::Characters)
        );
        assert!(<Option<String> as ModelColumnType>::nullable());

        let err = i32::from_data_value(DataValue::from("not-int".to_string())).unwrap_err();
        assert!(err
            .to_string()
            .contains("failed to convert Varchar(None, CHARACTERS) value"));

        Ok(())
    }

    #[test]
    fn tuple_projection_helpers_cast_extract_and_report_width_mismatch() -> Result<(), DatabaseError>
    {
        let mut tuple: TupleImpl = Tuple::new(
            None,
            vec![DataValue::Int8(7), DataValue::from("seven".to_string())],
        )
        .into();
        let mut row = ResultRow::new(&mut tuple);
        assert_eq!(take_value_at::<i32>(&mut row, Some(0), "id")?, 7);
        assert!(matches!(row[0], DataValue::Null));
        assert!(matches!(
            take_value_at::<i32>(&mut row, None, "missing"),
            Err(DatabaseError::ColumnNotFound { .. })
        ));

        let mut tuple: TupleImpl = Tuple::new(
            None,
            vec![DataValue::Int32(1), DataValue::from("one".to_string())],
        )
        .into();
        let projected =
            <(i32, String) as FromQueryTuple>::from_query_tuple(&mut ResultRow::new(&mut tuple))?;
        assert_eq!(projected, (1, "one".to_string()));
        assert!(tuple.iter().all(|value| matches!(value, DataValue::Null)));

        let mut too_wide: TupleImpl =
            Tuple::new(None, vec![DataValue::Int32(1), DataValue::Int32(2)]).into();
        assert!(matches!(
            extract_value_from_tuple::<i32>(&mut ResultRow::new(&mut too_wide)),
            Err(DatabaseError::MisMatch(
                "one projected expression",
                "the query result"
            ))
        ));

        let mut too_narrow: TupleImpl = Tuple::new(None, vec![DataValue::Int32(1)]).into();
        assert!(matches!(
            <(i32, i32) as FromQueryTuple>::from_query_tuple(&mut ResultRow::new(&mut too_narrow)),
            Err(DatabaseError::MisMatch(
                "the expected tuple projection width",
                "the query result"
            ))
        ));

        Ok(())
    }

    #[test]
    async fn prepared_orm_query_reuses_plan_and_binds_each_execution() -> Result<(), DatabaseError>
    {
        let mut database = crate::db::DataBaseBuilder::path("./orm-unit-test")
            .build_in_memory()
            .await?;
        database.create_table::<OrmUnitUser>().await?;
        for (id, name) in [(1, "Alice"), (2, "Bob"), (3, "Cara")] {
            database
                .insert(&OrmUnitUser {
                    id,
                    name: name.into(),
                    age: Some(18),
                })
                .await?;
        }
        let types = [(1, LogicalType::Integer)];
        assert!(matches!(
            database.program(&types, |ctx| {
                ctx.from::<OrmUnitUser>()?
                    .filter(|e| e.column(OrmUnitUser::id())?.eq(e.param(2)?))?
                    .finish()
            }),
            Err(DatabaseError::ParametersNotFound { .. })
        ));
        let mut plan = database.program(&types, |ctx| {
            ctx.from::<OrmUnitUser>()?
                .filter(|e| e.column(OrmUnitUser::id())?.eq(e.param(1)?))?
                .finish()
        })?;
        let mut tx = database.new_transaction(false)?;
        for (id, expected) in [(1, "Alice"), (3, "Cara"), (2, "Bob")] {
            let rows = plan
                .execute(&mut tx, [(1, DataValue::Int32(id).into())])
                .await?
                .orm::<OrmUnitUser>()
                .try_collect()
                .await?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].name, expected);
        }
        let mut tx_plan = tx.program(&types, |ctx| {
            ctx.from::<OrmUnitUser>()?
                .filter(|e| e.column(OrmUnitUser::id())?.eq(e.param(1)?))?
                .finish()
        })?;
        let rows = tx_plan
            .execute(&mut tx, [(1, DataValue::Int32(2).into())])
            .await?
            .orm::<OrmUnitUser>()
            .try_collect()
            .await?;
        assert_eq!(rows[0].name, "Bob");
        tx.commit().await?;
        Ok(())
    }

    #[test]
    async fn database_and_transaction_orm_helpers_bind_expected_plans() -> Result<(), DatabaseError>
    {
        let mut database = crate::db::DataBaseBuilder::path("./orm-unit-test")
            .histogram_buckets(100)
            .build_in_memory()
            .await?;
        database
            .ddl("create table orm_unit_users (id int primary key, name varchar, age int null)")
            .await?;
        database
            .create_view("orm_unit_user_names", |ctx| {
                ctx.from::<OrmUnitUser>()?
                    .project_scalars((OrmUnitUser::id(), OrmUnitUser::name()))?
                    .finish()
            })
            .await?;

        database
            .insert(&OrmUnitUser {
                id: 1,
                name: "Alice".to_string(),
                age: Some(18),
            })
            .await?;
        database
            .insert_many([
                OrmUnitUser {
                    id: 2,
                    name: "Bob".to_string(),
                    age: Some(20),
                },
                OrmUnitUser {
                    id: 3,
                    name: "Cara".to_string(),
                    age: None,
                },
            ])
            .await?;
        database.analyze_model::<OrmUnitUser>().await?;

        assert_eq!(
            database.get::<OrmUnitUser>(&1).await?,
            Some(OrmUnitUser {
                id: 1,
                name: "Alice".to_string(),
                age: Some(18),
            })
        );
        assert_eq!(
            database
                .fetch::<OrmUnitUser>()
                .await?
                .try_collect()
                .await?
                .len(),
            3
        );
        assert!(database
            .show_views()
            .await?
            .try_collect()
            .await?
            .iter()
            .any(|view| view == "orm_unit_user_names"));
        assert!(database
            .describe::<OrmUnitUser>()
            .await?
            .try_collect()
            .await?
            .iter()
            .any(|column| column.field == "name"));

        let mut tx = database.new_transaction(false)?;
        tx.insert(&OrmUnitUser {
            id: 4,
            name: "Dora".to_string(),
            age: Some(40),
        })
        .await?;
        tx.insert_many([
            OrmUnitUser {
                id: 5,
                name: "Eve".to_string(),
                age: None,
            },
            OrmUnitUser {
                id: 6,
                name: "Finn".to_string(),
                age: Some(60),
            },
        ])
        .await?;
        tx.analyze::<OrmUnitUser>().await?;

        assert_eq!(tx.get::<OrmUnitUser>(&4).await?.unwrap().name, "Dora");
        assert_eq!(
            tx.fetch::<OrmUnitUser>().await?.try_collect().await?.len(),
            6
        );
        assert!(tx
            .show_tables()
            .await?
            .try_collect()
            .await?
            .iter()
            .any(|table| table == "orm_unit_users"));
        assert!(tx
            .show_views()
            .await?
            .try_collect()
            .await?
            .iter()
            .any(|view| view == "orm_unit_user_names"));
        assert!(tx
            .describe::<OrmUnitUser>()
            .await?
            .try_collect()
            .await?
            .iter()
            .any(|column| column.field == "age"));

        let plan = tx.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .filter(|expr| expr.column(OrmUnitUser::id())?.gte(4))?
                .project_scalar(OrmUnitUser::name())?
                .finish()
        })?;
        assert_eq!(
            plan,
            concat!(
                "Projection [orm_unit_users.name] [Project => (Sort Option: Follow)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id, orm_unit_users.name] ",
                "[IndexScan By pk_index => [4, +inf) => (Sort Option: OrderBy: ",
                "(orm_unit_users.id Asc Nulls Last) ignore_prefix_len: 0)]"
            ),
            "{plan}"
        );

        tx.commit().await?;

        Ok(())
    }

    #[test]
    async fn expression_scope_helpers_build_filter_projection_and_sort_exprs(
    ) -> Result<(), DatabaseError> {
        let database = build_orm_unit_database().await?;

        let expression_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .filter(|e| {
                    let not_null = e.is_not_null(e.column(OrmUnitUser::age())?);
                    let in_range = e.between(e.column(OrmUnitUser::age())?, 18, 25);
                    let not_bob = e.ne(e.column(OrmUnitUser::name())?, "Bob")?;
                    let not_missing = e.not(e.eq(e.column(OrmUnitUser::name())?, "Missing")?)?;
                    e.and(e.and(not_null, in_range)?, e.and(not_bob, not_missing)?)
                })?
                .project_value(|e| {
                    e.function("upper", [e.column(OrmUnitUser::name())?])?
                        .alias("upper_name")
                        .cast(LogicalType::Varchar(None, CharLengthUnits::Characters))
                })?
                .order_by_expr(|e| Ok(e.column(OrmUnitUser::age())?.desc()))?
                .finish()
        })?;
        assert_eq!(
            expression_plan,
            concat!(
                "Projection [upper_name] [Project => (Sort Option: Follow)] ",
                "Sort By orm_unit_users.age Desc Nulls Last [Sort => (Sort Option: OrderBy: (orm_unit_users.age Desc Nulls Last) ignore_prefix_len: 0)] ",
                "TableScan orm_unit_users -> [orm_unit_users.name, orm_unit_users.age], ",
                "Filter: ((orm_unit_users.age is not null && ((orm_unit_users.age >= 18) && (orm_unit_users.age <= 25))) && ((orm_unit_users.name != Bob) && !(orm_unit_users.name = Missing))) [SeqScan => (Sort Option: None)]"
            ),
            "{expression_plan}"
        );

        let list_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .filter(|e| {
                    let id = e.column(OrmUnitUser::id())?;
                    let in_list = id.clone().in_list([1, 2, 3])?;
                    let not_in_list = id.not_in_list([3])?;
                    in_list.and(not_in_list)
                })?
                .project_scalar(OrmUnitUser::id())?
                .order_by_expr(|e| Ok(e.value(1_i32).asc()))?
                .finish()
        })?;
        assert_eq!(
            list_plan,
            concat!(
                "Projection [orm_unit_users.id] [Project => (Sort Option: Follow)] ",
                "Sort By 1 Asc Nulls Last [Sort => (Sort Option: OrderBy: (1 Asc Nulls Last) ignore_prefix_len: 0)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id], Filter: (orm_unit_users.id != 3) ",
                "[IndexScan By pk_index => 1, 2, 3 Covered => (Sort Option: OrderBy: (orm_unit_users.id Asc Nulls Last) ignore_prefix_len: 0)]"
            ),
            "{list_plan}"
        );

        let nullable_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .filter(|e| {
                    let age = e.column(OrmUnitUser::age())?;
                    let outside = e.not_between(age.clone(), 10, 30);
                    let null_age = e.is_null(age);
                    e.or(outside, null_age)
                })?
                .project_scalar(OrmUnitUser::id())?
                .finish()
        })?;
        assert_eq!(
            nullable_plan,
            concat!(
                "Projection [orm_unit_users.id] [Project => (Sort Option: Follow)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id, orm_unit_users.age], ",
                "Filter: (((orm_unit_users.age < 10) || (orm_unit_users.age > 30)) || orm_unit_users.age is null) [SeqScan => (Sort Option: None)]"
            ),
            "{nullable_plan}"
        );

        Ok(())
    }

    #[test]
    async fn chained_range_and_function_helpers_preserve_values_and_null_rows(
    ) -> Result<(), DatabaseError> {
        let database = build_orm_unit_database().await?;
        let mut iter = database
            .bind(|ctx| {
                ctx.from::<OrmUnitUser>()?
                    .filter(|e| e.column(OrmUnitUser::age())?.between(18, 20))?
                    .project_tuple(|e| {
                        Ok(vec![
                            e.column(OrmUnitUser::id())?,
                            e.column(OrmUnitUser::name())?
                                .function("upper", std::iter::empty::<DataValue>())?,
                        ])
                    })?
                    .order_by_expr(|e| Ok(e.column(OrmUnitUser::id())?.asc()))?
                    .finish()
            })
            .await?
            .project_tuple::<(i32, String)>();
        assert_eq!(iter.next().await.transpose()?, Some((1, "ALICE".into())));
        assert_eq!(iter.next().await.transpose()?, Some((2, "BOB".into())));
        assert!(iter.next().await.transpose()?.is_none());
        iter.done().await?;
        let mut iter = database
            .bind(|ctx| {
                ctx.from::<OrmUnitUser>()?
                    .filter(|e| {
                        let age = e.column(OrmUnitUser::age())?;
                        age.clone().not_between(18, 20)?.or(age.is_null())
                    })?
                    .project_scalar(OrmUnitUser::id())?
                    .finish()
            })
            .await?
            .project_value::<i32>();
        assert_eq!(iter.next().await.transpose()?, Some(3));
        assert!(iter.next().await.transpose()?.is_none());
        iter.done().await?;
        Ok(())
    }

    #[test]
    async fn insert_select_maps_columns_and_rejects_invalid_targets() -> Result<(), DatabaseError> {
        let database = build_orm_unit_database().await?;
        database
            .bind(|ctx| {
                ctx.insert_select::<OrmUnitUser, _, _>(["name", "id", "age"], |ctx| {
                    ctx.from::<OrmUnitUser>()?
                        .filter(|e| e.column(OrmUnitUser::id())?.lte(2))?
                        .project_tuple(|e| {
                            Ok(vec![
                                e.column(OrmUnitUser::name())?,
                                e.binary(e.column(OrmUnitUser::id())?, BinaryOperator::Plus, 10)?,
                                e.column(OrmUnitUser::age())?,
                            ])
                        })?
                        .finish()
                })
            })
            .await?
            .done()
            .await?;
        database
            .bind(|ctx| {
                ctx.insert_select::<OrmUnitUser, _, _>(std::iter::empty::<String>(), |ctx| {
                    ctx.from::<OrmUnitUser>()?
                        .filter(|e| e.column(OrmUnitUser::id())?.eq(3))?
                        .project_tuple(|e| {
                            Ok(vec![
                                e.binary(e.column(OrmUnitUser::id())?, BinaryOperator::Plus, 20)?,
                                e.column(OrmUnitUser::name())?,
                                e.column(OrmUnitUser::age())?,
                            ])
                        })?
                        .finish()
                })
            })
            .await?
            .done()
            .await?;
        assert!(matches!(
            database
                .bind(
                    |ctx| ctx.insert_select::<OrmUnitUser, _, _>(["id", "name"], |ctx| {
                        ctx.from::<OrmUnitUser>()?
                            .project_scalar(OrmUnitUser::id())?
                            .finish()
                    })
                )
                .await,
            Err(DatabaseError::ValuesLenMismatch(2, 1))
        ));
        assert!(database
            .bind(
                |ctx| ctx.insert_select::<OrmUnitUser, _, _>(["missing"], |ctx| {
                    ctx.from::<OrmUnitUser>()?
                        .project_scalar(OrmUnitUser::id())?
                        .finish()
                })
            )
            .await
            .is_err());
        let mut iter = database
            .run("select id,name,age from orm_unit_users where id>3 order by id")
            .await?;
        let mut rows = Vec::new();
        while iter
            .next_tuple(|_, row| rows.push(row.clone()))
            .await?
            .is_some()
        {}
        iter.done().await?;
        assert_eq!(
            rows,
            vec![
                vec![
                    DataValue::Int32(11),
                    DataValue::new_utf8("Alice".into()),
                    DataValue::Int32(18)
                ],
                vec![
                    DataValue::Int32(12),
                    DataValue::new_utf8("Bob".into()),
                    DataValue::Int32(20)
                ],
                vec![
                    DataValue::Int32(23),
                    DataValue::new_utf8("Cara".into()),
                    DataValue::Null
                ],
            ]
        );
        Ok(())
    }

    #[test]
    async fn case_helpers_infer_else_types_and_preserve_null_fallbacks() -> Result<(), DatabaseError>
    {
        let database = build_orm_unit_database().await?;
        let mut rows = database
            .bind(|ctx| {
                ctx.from::<OrmUnitUser>()?
                    .project_tuple(|e| {
                        Ok(vec![
                            e.column(OrmUnitUser::id())?,
                            e.case_when(std::iter::empty::<(bool, i32)>(), Some(7)),
                            e.case_value(
                                e.column(OrmUnitUser::id())?,
                                std::iter::empty::<(i32, String)>(),
                                Some("fallback".to_string()),
                            ),
                            e.case_when([(e.column(OrmUnitUser::age())?.gt(18)?, 1)], None::<i32>),
                        ])
                    })?
                    .order_by(OrmUnitUser::id().asc())?
                    .finish()
            })
            .await?
            .project_tuple::<(i32, i32, String, Option<i32>)>();
        for expected in [
            (1, 7, "fallback".into(), None),
            (2, 7, "fallback".into(), Some(1)),
            (3, 7, "fallback".into(), None),
        ] {
            assert_eq!(rows.next().await.transpose()?, Some(expected));
        }
        assert!(rows.next().await.transpose()?.is_none());
        rows.done().await?;
        Ok(())
    }

    #[test]
    async fn grouped_orm_having_reads_the_aggregate_output() -> Result<(), DatabaseError> {
        let database = build_orm_unit_database().await?;
        let mut rows = database
            .bind(|ctx| {
                ctx.from::<OrmUnitOrder>()?
                    .project_tuple(|e| {
                        Ok(vec![e.column(OrmUnitOrder::user_id())?, e.count_all()?])
                    })?
                    .group_by(|e| e.column(OrmUnitOrder::user_id()))?
                    .having(|e| e.count_all()?.gt(1))?
                    .having(|e| e.column(OrmUnitOrder::user_id())?.eq(1))?
                    .order_by(OrmUnitOrder::user_id().asc())?
                    .finish()
            })
            .await?
            .project_tuple::<(i32, i32)>();
        assert_eq!(rows.next().await.transpose()?, Some((1, 2)));
        assert!(rows.next().await.transpose()?.is_none());
        rows.done().await?;
        assert!(matches!(
            database
                .bind(|ctx| {
                    ctx.from::<OrmUnitOrder>()?
                        .project_tuple(|e| {
                            Ok(vec![e.column(OrmUnitOrder::user_id())?, e.count_all()?])
                        })?
                        .group_by(|e| e.column(OrmUnitOrder::user_id()))?
                        .having(|e| e.column(OrmUnitOrder::amount())?.gt(100))?
                        .finish()
                })
                .await,
            Err(DatabaseError::AggMiss(_))
        ));
        Ok(())
    }

    #[test]
    async fn update_assignments_preserve_unmatched_rows() -> Result<(), DatabaseError> {
        let database = build_orm_unit_database().await?;
        assert!(matches!(
            database
                .bind(|ctx| ctx.mutate::<OrmUnitUser>()?.update(|_| Ok(())))
                .await,
            Err(DatabaseError::ColumnsEmpty)
        ));
        database
            .bind(|ctx| {
                ctx.mutate::<OrmUnitUser>()?
                    .filter(|e| e.column(OrmUnitUser::id())?.eq(1))?
                    .update(|u| {
                        u.set(OrmUnitUser::name(), "Alicia")?;
                        u.set_bound_expr(
                            OrmUnitUser::age(),
                            ScalarExpression::Constant(DataValue::Int32(25)),
                        )
                    })
            })
            .await?
            .done()
            .await?;
        let mut rows = database
            .bind(|ctx| {
                ctx.from::<OrmUnitUser>()?
                    .project_scalars((OrmUnitUser::id(), OrmUnitUser::name(), OrmUnitUser::age()))?
                    .order_by(OrmUnitUser::id().asc())?
                    .finish()
            })
            .await?
            .project_tuple::<(i32, String, Option<i32>)>();
        assert_eq!(
            rows.next().await.transpose()?,
            Some((1, "Alicia".into(), Some(25)))
        );
        assert_eq!(
            rows.next().await.transpose()?,
            Some((2, "Bob".into(), Some(20)))
        );
        assert_eq!(
            rows.next().await.transpose()?,
            Some((3, "Cara".into(), None))
        );
        assert!(rows.next().await.transpose()?.is_none());
        rows.done().await?;
        Ok(())
    }

    #[test]
    async fn query_builder_wrappers_cover_group_having_and_join_variants(
    ) -> Result<(), DatabaseError> {
        let database = build_orm_unit_database().await?;

        let grouped_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitOrder>()?
                .project_tuple(|e| {
                    Ok(vec![
                        e.column(OrmUnitOrder::user_id())?,
                        e.aggregate(AggKind::Sum, [e.column(OrmUnitOrder::amount())?])?,
                    ])
                })?
                .group_by(|e| e.column(OrmUnitOrder::user_id()))?
                .having(|e| {
                    e.aggregate(AggKind::Sum, [e.column(OrmUnitOrder::amount())?])?
                        .gte(200)
                })?
                .order_by_expr(|e| Ok(e.column(OrmUnitOrder::user_id())?.asc()))?
                .finish()
        })?;
        assert_eq!(
            grouped_plan,
            concat!(
                "Projection [orm_unit_orders.user_id, Sum(orm_unit_orders.amount)] [Project => (Sort Option: Follow)] ",
                "Sort By orm_unit_orders.user_id Asc Nulls Last [Sort => (Sort Option: OrderBy: (orm_unit_orders.user_id Asc Nulls Last) ignore_prefix_len: 0)] ",
                "Filter (Sum(orm_unit_orders.amount) >= 200), Is Having: true [Filter => (Sort Option: Follow)] ",
                "Aggregate [Sum(orm_unit_orders.amount)] -> Group By [orm_unit_orders.user_id] [HashAggregate => (Sort Option: None)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.user_id, orm_unit_orders.amount] [SeqScan => (Sort Option: None)]"
            ),
            "{grouped_plan}"
        );

        let right_join_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .right_join::<OrmUnitOrder, _>(|e| {
                    e.column(OrmUnitUser::id())?
                        .eq(e.column(OrmUnitOrder::user_id())?)
                })?
                .project_scalar(OrmUnitUser::id())?
                .finish()
        })?;
        assert_eq!(
            right_join_plan,
            concat!(
                "Projection [orm_unit_users.id] [Project => (Sort Option: Follow)] ",
                "RightOuter Join On orm_unit_users.id = orm_unit_orders.user_id [HashJoin => (Sort Option: None)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id] [SeqScan => (Sort Option: None)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.user_id] [SeqScan => (Sort Option: None)]"
            ),
            "{right_join_plan}"
        );

        let full_join_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .full_join::<OrmUnitOrder, _>(|e| {
                    e.column(OrmUnitUser::id())?
                        .eq(e.column(OrmUnitOrder::user_id())?)
                })?
                .project_scalar(OrmUnitUser::id())?
                .finish()
        })?;
        assert_eq!(
            full_join_plan,
            concat!(
                "Projection [orm_unit_users.id] [Project => (Sort Option: Follow)] ",
                "Full Join On orm_unit_users.id = orm_unit_orders.user_id [HashJoin => (Sort Option: None)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id] [SeqScan => (Sort Option: None)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.user_id] [SeqScan => (Sort Option: None)]"
            ),
            "{full_join_plan}"
        );

        let cross_join_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .cross_join::<OrmUnitOrder>()?
                .project_scalars((OrmUnitUser::id(), OrmUnitOrder::id()))?
                .finish()
        })?;
        assert_eq!(
            cross_join_plan,
            concat!(
                "Projection [orm_unit_users.id, orm_unit_orders.id] [Project => (Sort Option: Follow)] ",
                "Cross Join Nothing [NestLoopJoin => (Sort Option: None)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id] [SeqScan => (Sort Option: None)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.id] [SeqScan => (Sort Option: None)]"
            ),
            "{cross_join_plan}"
        );

        let inner_using_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .inner_join_using::<OrmUnitOrder>(["id"])?
                .project_scalar(OrmUnitUser::id())?
                .finish()
        })?;
        assert_eq!(
            inner_using_plan,
            concat!(
                "Projection [orm_unit_users.id] [Project => (Sort Option: Follow)] ",
                "IndexProbeJoin [IndexProbeJoin => (Sort Option: Follow)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.id] [SeqScan => (Sort Option: None)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id] [IndexScan By pk_index => Probe ? Covered => (Sort Option: OrderBy: (orm_unit_users.id Asc Nulls Last) ignore_prefix_len: 0)]"
            ),
            "{inner_using_plan}"
        );

        let left_using_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .left_join_using::<OrmUnitOrder>(["id"])?
                .project_scalar(OrmUnitUser::id())?
                .finish()
        })?;
        assert_eq!(
            left_using_plan,
            concat!(
                "Projection [orm_unit_users.id] [Project => (Sort Option: Follow)] ",
                "LeftOuter Join On orm_unit_users.id = orm_unit_orders.id [HashJoin => (Sort Option: None)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id] [SeqScan => (Sort Option: None)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.id] [SeqScan => (Sort Option: None)]"
            ),
            "{left_using_plan}"
        );

        let right_using_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .right_join_using::<OrmUnitOrder>(["id"])?
                .project_scalar(OrmUnitUser::id())?
                .finish()
        })?;
        assert_eq!(
            right_using_plan,
            concat!(
                "Projection [orm_unit_users.id] [Project => (Sort Option: Follow)] ",
                "RightOuter Join On orm_unit_users.id = orm_unit_orders.id [HashJoin => (Sort Option: None)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id] [SeqScan => (Sort Option: None)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.id] [SeqScan => (Sort Option: None)]"
            ),
            "{right_using_plan}"
        );

        let full_using_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .full_join_using::<OrmUnitOrder>(["id"])?
                .project_scalar(OrmUnitUser::id())?
                .finish()
        })?;
        assert_eq!(
            full_using_plan,
            concat!(
                "Projection [orm_unit_users.id] [Project => (Sort Option: Follow)] ",
                "Full Join On orm_unit_users.id = orm_unit_orders.id [HashJoin => (Sort Option: None)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id] [SeqScan => (Sort Option: None)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.id] [SeqScan => (Sort Option: None)]"
            ),
            "{full_using_plan}"
        );

        Ok(())
    }

    #[test]
    async fn query_builder_force_nested_loop_join() -> Result<(), DatabaseError> {
        let database = build_orm_unit_database().await?;

        let plan = database.explain(|ctx| {
            ctx.from::<OrmUnitUser>()?
                .force_nested_loop()
                .inner_join::<OrmUnitOrder, _>(|e| {
                    e.column(OrmUnitUser::id())?
                        .eq(e.column(OrmUnitOrder::user_id())?)
                })?
                .project_scalar(OrmUnitUser::id())?
                .finish()
        })?;
        assert_eq!(
            plan,
            concat!(
                "Projection [orm_unit_users.id] [Project => (Sort Option: Follow)] ",
                "Inner Join On orm_unit_users.id = orm_unit_orders.user_id [NestLoopJoin => (Sort Option: None)] ",
                "TableScan orm_unit_users -> [orm_unit_users.id] [SeqScan => (Sort Option: None)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.user_id] [SeqScan => (Sort Option: None)]"
            ),
            "{plan}"
        );

        Ok(())
    }

    #[cfg(feature = "spill")]
    #[test]
    async fn query_builder_force_spill_aggregate_and_distinct() -> Result<(), DatabaseError> {
        let database = build_orm_unit_database().await?;

        let plan = database.explain(|ctx| {
            ctx.from::<OrmUnitOrder>()?
                .force_spill()?
                .project_tuple(|e| {
                    Ok(vec![
                        e.column(OrmUnitOrder::user_id())?,
                        e.aggregate(AggKind::Sum, [e.column(OrmUnitOrder::amount())?])?,
                    ])
                })?
                .group_by(|e| e.column(OrmUnitOrder::user_id()))?
                .order_by_expr(|e| Ok(e.column(OrmUnitOrder::user_id())?.asc()))?
                .finish()
        })?;
        assert_eq!(
            plan,
            concat!(
                "Projection [orm_unit_orders.user_id, Sum(orm_unit_orders.amount)] [Project => (Sort Option: Follow)] ",
                "Aggregate [Sum(orm_unit_orders.amount)] -> Group By [orm_unit_orders.user_id] [StreamAggregate => (Sort Option: Follow)] ",
                "Sort By orm_unit_orders.user_id Asc Nulls Last [Sort => (Sort Option: OrderBy: (orm_unit_orders.user_id Asc Nulls Last) ignore_prefix_len: 0)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.user_id, orm_unit_orders.amount] [SeqScan => (Sort Option: None)]"
            ),
            "{plan}"
        );

        let distinct_plan = database.explain(|ctx| {
            ctx.from::<OrmUnitOrder>()?
                .force_spill()?
                .project_scalar(OrmUnitOrder::user_id())?
                .distinct()?
                .finish()
        })?;
        assert_eq!(
            distinct_plan,
            concat!(
                "Projection [orm_unit_orders.user_id] [Project => (Sort Option: Follow)] ",
                "Aggregate [] -> Group By [orm_unit_orders.user_id] [StreamDistinct => (Sort Option: Follow)] ",
                "Sort By orm_unit_orders.user_id Asc Nulls Last [Sort => (Sort Option: OrderBy: (orm_unit_orders.user_id Asc Nulls Last) ignore_prefix_len: 0)] ",
                "TableScan orm_unit_orders -> [orm_unit_orders.user_id] [SeqScan => (Sort Option: None)]"
            ),
            "{distinct_plan}"
        );

        Ok(())
    }

    #[async_only]
    #[test]
    async fn async_orm_futures_are_send() -> Result<(), DatabaseError> {
        fn assert_send<F: std::future::Future + Send>(_: F) {}

        let database = crate::db::DataBaseBuilder::path("./orm-unit-test")
            .build_in_memory()
            .await?;
        assert_send(database.insert(&OrmUnitUser::default()));
        assert_send(database.get::<OrmUnitUser>(&1));
        assert_send(database.bind(|ctx| ctx.mutate::<OrmUnitUser>()?.delete()));
        assert_send(async {
            database
                .fetch::<OrmUnitUser>()
                .await?
                .next()
                .await
                .transpose()
        });
        let mut tx = database.new_transaction(false)?;
        assert_send(async { tx.fetch::<OrmUnitUser>().await?.next().await.transpose() });
        Ok(())
    }
}
// GRCOV_EXCL_STOP
