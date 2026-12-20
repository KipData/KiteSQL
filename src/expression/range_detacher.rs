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

use crate::catalog::{ColumnRef, TableId};
use crate::errors::DatabaseError;
use crate::expression::{BinaryOperator, ScalarExpression};
use crate::iter_ext::Itertools;
use crate::planner::ExprRef;
use crate::planner::MetaArena;
use crate::planner::ScalarQueryRef;
use crate::types::cast_safety::{CastBounds, CastFit, CastSafety};
use crate::types::evaluator::binary_create;
use crate::types::index::IndexMetaRef;
use crate::types::value::{DataValue, DataValueRef};
use crate::types::{ColumnId, LogicalType};
use kite_sql_serde_macros::ReferenceSerialization;
use std::borrow::{Borrow, Cow};
use std::cmp::Ordering;
use std::collections::Bound;
use std::fmt::Formatter;
use std::{fmt, mem};

/// Used to represent binary relationships between fields and constants
/// Tips: The NotEq case is ignored because it makes expression composition very complex
/// - [`Range::Scope`]:
#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub enum Range {
    Scope {
        min: Bound<RangeValue>,
        max: Bound<RangeValue>,
    },
    Eq(RangeValue),
    Dummy,
    SortedRanges(Vec<Range>),
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub enum RangeValue {
    Value(DataValue),
    Computed(Box<ComputedValue>),
}

#[derive(PartialEq)]
pub(crate) enum RangeValueRef<'a> {
    Value(&'a DataValue),
    Computed(&'a ComputedValue),
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct ComputedValue {
    pub(crate) prefix: Option<Vec<DataValue>>,
    pub(crate) op: BinaryOperator,
    pub(crate) left: DataValue,
    pub(crate) right: DataValue,
    pub(crate) eval_ty: LogicalType,
    pub(crate) ty: LogicalType,
}

impl From<DataValue> for RangeValue {
    fn from(value: DataValue) -> Self {
        RangeValue::Value(value)
    }
}

impl RangeValue {
    const NULL: RangeValue = RangeValue::Value(DataValue::Null);

    pub(crate) fn value(&self) -> Result<&DataValue, DatabaseError> {
        match self {
            RangeValue::Value(value) => Ok(value),
            RangeValue::Computed(_) => Err(DatabaseError::InvalidValue(
                "range value used before its range is bound".to_string(),
            )),
        }
    }

    pub(crate) fn bound(bound: &Bound<RangeValue>) -> Result<Bound<&DataValue>, DatabaseError> {
        Ok(match bound {
            Bound::Included(value) => Bound::Included(value.value()?),
            Bound::Excluded(value) => Bound::Excluded(value.value()?),
            Bound::Unbounded => Bound::Unbounded,
        })
    }

    pub(crate) fn to_ref(&self) -> RangeValueRef<'_> {
        match self {
            RangeValue::Value(value) => RangeValueRef::Value(value),
            RangeValue::Computed(computed) => RangeValueRef::Computed(computed),
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = RangeValueRef<'_>> + '_ {
        let (values, computed) = match self {
            RangeValue::Value(value) => (value.as_slice(), None),
            RangeValue::Computed(computed) => (
                computed.prefix.as_deref().unwrap_or_default(),
                Some(computed.as_ref()),
            ),
        };
        values
            .iter()
            .map(RangeValueRef::Value)
            .chain(computed.map(RangeValueRef::Computed))
    }

    pub(crate) fn is_null(&self) -> bool {
        matches!(self, RangeValue::Value(value) if value.is_null())
    }

    pub(crate) fn has_parameter(&self) -> bool {
        match self {
            RangeValue::Value(value) => value.has_parameter(),
            RangeValue::Computed(_) => true,
        }
    }

    pub(crate) fn is_tuple(&self) -> bool {
        match self {
            RangeValue::Value(value) => value.is_tuple(),
            RangeValue::Computed(computed) => computed.prefix.is_some(),
        }
    }

    fn cast(self, to: &LogicalType) -> Result<Self, DatabaseError> {
        Ok(match self {
            RangeValue::Value(value) => RangeValue::Value(value.cast(to)?),
            RangeValue::Computed(mut computed) => {
                if &computed.ty != to {
                    computed.ty = to.clone();
                }
                RangeValue::Computed(computed)
            }
        })
    }

    fn prefixed(self, prefix: &[&DataValue]) -> Self {
        let mut values = prefix.iter().map(|value| (*value).clone()).collect_vec();
        match self {
            RangeValue::Value(value) => {
                values.push(value);
                RangeValue::Value(DataValue::Tuple(values))
            }
            RangeValue::Computed(mut computed) => {
                values.extend(computed.prefix.take().into_iter().flatten());
                computed.prefix = Some(values);
                RangeValue::Computed(computed)
            }
        }
    }

    fn bind_from<'p, F, G>(
        &mut self,
        template: &RangeValue,
        params: &F,
        init_values: &G,
    ) -> Result<bool, DatabaseError>
    where
        F: Fn(usize) -> Option<&'p DataValue>,
        G: Fn(ScalarQueryRef) -> Option<&'p DataValue>,
    {
        let bind = |value: &mut DataValue| match template {
            RangeValue::Value(template) => value.bind_from(template, params, init_values),
            RangeValue::Computed(computed) => computed.compute(value, params, init_values),
        };
        match self {
            RangeValue::Value(value) => bind(value),
            RangeValue::Computed(_) => {
                let mut value = DataValue::Null;
                let has_null = bind(&mut value)?;
                *self = RangeValue::Value(value);
                Ok(has_null)
            }
        }
    }

    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (RangeValue::Value(left), RangeValue::Value(right)) => left.partial_cmp(right),
            _ => None,
        }
    }
}

impl ComputedValue {
    /// Computes the value into `target`. Returns whether the result or a bound prefix value is
    /// NULL.
    fn compute<'p, F, G>(
        &self,
        target: &mut DataValue,
        params: &F,
        init_values: &G,
    ) -> Result<bool, DatabaseError>
    where
        F: Fn(usize) -> Option<&'p DataValue>,
        G: Fn(ScalarQueryRef) -> Option<&'p DataValue>,
    {
        let mut left = DataValue::Null;
        let mut right = DataValue::Null;
        left.bind_from(&self.left, params, init_values)?;
        right.bind_from(&self.right, params, init_values)?;
        let value = binary_create(Cow::Borrowed(&self.eval_ty), self.op)?
            .binary_eval(
                Cow::Owned(left.cast(&self.eval_ty)?),
                &right.cast(&self.eval_ty)?,
            )?
            // As a parameter in `DataValue::bind_from`, e.g. `a < $1 + 0.5` with a DOUBLE
            // `$1` of 1e10 on an INT column scans every row up to MAX.
            .cast_saturating(&self.ty)?;
        if value.is_null() {
            return Ok(true);
        }
        let Some(prefix) = &self.prefix else {
            *target = value;
            return Ok(false);
        };
        let fill = |values: &mut Vec<DataValue>| {
            let has_null = DataValue::bind_values_from(values, prefix, params, init_values)?;
            values.push(value);
            Ok(has_null)
        };
        match target {
            DataValue::Tuple(values) => fill(values),
            _ => {
                let mut values = Vec::with_capacity(prefix.len() + 1);
                let has_null = fill(&mut values)?;
                *target = DataValue::Tuple(values);
                Ok(has_null)
            }
        }
    }
}

impl fmt::Display for RangeValue {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        match self {
            RangeValue::Value(value) => write!(f, "{value}"),
            RangeValue::Computed(computed) => {
                let ComputedValue {
                    prefix,
                    op,
                    left,
                    right,
                    ..
                } = computed.as_ref();
                write!(f, "(")?;
                for value in prefix.iter().flatten() {
                    write!(f, "{value}, ")?;
                }
                write!(f, "{left} {op} {right})")
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, ReferenceSerialization)]
pub struct DetachedPredicate {
    pub(crate) range: Range,
    pub(crate) residual: Option<ExprRef>,
}

impl DetachedPredicate {
    fn consumed(range: Range) -> Self {
        Self {
            range,
            residual: None,
        }
    }

    fn combine_residuals<A: MetaArena + ?Sized>(
        left: Option<ExprRef>,
        right: Option<ExprRef>,
        arena: &mut A,
    ) -> Option<ExprRef> {
        match (left, right) {
            (Some(left), Some(right)) => Some(arena.alloc_expression(ScalarExpression::Binary {
                op: BinaryOperator::And,
                left_expr: left,
                right_expr: right,
                evaluator: None,
                ty: LogicalType::Boolean,
            })),
            (Some(expr), None) | (None, Some(expr)) => Some(expr),
            (None, None) => None,
        }
    }
}

struct TreeNode<T> {
    value: Option<T>,
    children: Vec<TreeNode<T>>,
}

impl<T> TreeNode<T> {
    fn new(value: Option<T>) -> Self {
        TreeNode {
            value,
            children: Vec::new(),
        }
    }

    fn add_child(&mut self, child: TreeNode<T>) {
        self.children.push(child);
    }

    fn enumeration(self, path: &mut Vec<T>, consume: &mut impl FnMut(&[T])) {
        if self.value.is_none() && self.children.is_empty() {
            consume(path);
        }
        for mut child in self.children {
            if let Some(val) = child.value.take() {
                path.push(val);
                Self::enumeration(child, path, consume);
                let _ = path.pop();
            } else {
                Self::enumeration(child, path, consume);
            }
        }
    }
}

pub(crate) enum EqRangeItem<'a> {
    Eq(&'a DataValue),
    Sorted(&'a [Range]),
}

pub(crate) trait EqRangeInput {
    fn len(&self) -> usize;
    fn get(&self, level: usize) -> Option<EqRangeItem<'_>>;
}

impl EqRangeInput for [Range] {
    fn len(&self) -> usize {
        <[Range]>::len(self)
    }

    fn get(&self, level: usize) -> Option<EqRangeItem<'_>> {
        <[Range]>::get(self, level).and_then(|range| match range {
            Range::Eq(RangeValue::Value(value)) => Some(EqRangeItem::Eq(value)),
            Range::SortedRanges(ranges) => Some(EqRangeItem::Sorted(ranges)),
            _ => None,
        })
    }
}

impl<const N: usize> EqRangeInput for [Range; N] {
    fn len(&self) -> usize {
        N
    }

    fn get(&self, level: usize) -> Option<EqRangeItem<'_>> {
        <[Range] as EqRangeInput>::get(self, level)
    }
}

impl EqRangeInput for Vec<Range> {
    fn len(&self) -> usize {
        self.as_slice().len()
    }

    fn get(&self, level: usize) -> Option<EqRangeItem<'_>> {
        <[Range] as EqRangeInput>::get(self, level)
    }
}

impl EqRangeInput for [DataValue] {
    fn len(&self) -> usize {
        <[DataValue]>::len(self)
    }

    fn get(&self, level: usize) -> Option<EqRangeItem<'_>> {
        <[DataValue]>::get(self, level).map(EqRangeItem::Eq)
    }
}

fn build_tree<I: EqRangeInput + ?Sized>(
    ranges: &I,
    current_level: usize,
) -> Option<TreeNode<&DataValue>> {
    fn build_subtree<'a, I: EqRangeInput + ?Sized>(
        ranges: &'a I,
        value: &'a DataValue,
        current_level: usize,
    ) -> Option<TreeNode<&'a DataValue>> {
        let mut child = TreeNode::new(Some(value));
        let subtree = build_tree(ranges, current_level + 1)?;
        if !subtree.children.is_empty() || current_level == ranges.len() - 1 {
            child.add_child(subtree);
        }
        Some(child)
    }

    let mut root = TreeNode::new(None);
    if current_level < ranges.len() {
        match ranges.get(current_level)? {
            EqRangeItem::Sorted(children) => {
                for child in children {
                    let Range::Eq(RangeValue::Value(value)) = child else {
                        return None;
                    };
                    root.children
                        .push(build_subtree(ranges, value, current_level)?);
                }
            }
            EqRangeItem::Eq(value) => {
                root.children
                    .push(build_subtree(ranges, value, current_level)?);
            }
        }
    }
    Some(root)
}

impl Range {
    pub(crate) fn as_slice(&self) -> &[Range] {
        match self {
            Range::SortedRanges(ranges) => ranges,
            range => std::slice::from_ref(range),
        }
    }

    pub(crate) fn bind_from<'p, F, G>(
        &mut self,
        template: &Range,
        params: &F,
        init_values: &G,
    ) -> Result<(), DatabaseError>
    where
        F: Fn(usize) -> Option<&'p DataValue>,
        G: Fn(ScalarQueryRef) -> Option<&'p DataValue>,
    {
        let has_null = match template {
            Self::Scope { min, max } => {
                let bind_bound =
                    |target: &mut Bound<RangeValue>, template: &Bound<RangeValue>| match (
                        target, template,
                    ) {
                        (Bound::Included(value), Bound::Included(template))
                        | (Bound::Excluded(value), Bound::Excluded(template)) => {
                            value.bind_from(template, params, init_values)
                        }
                        (target, Bound::Unbounded) => {
                            *target = Bound::Unbounded;
                            Ok(false)
                        }
                        (target, Bound::Included(template)) => {
                            let mut value = RangeValue::NULL;
                            let has_null = value.bind_from(template, params, init_values)?;
                            *target = Bound::Included(value);
                            Ok(has_null)
                        }
                        (target, Bound::Excluded(template)) => {
                            let mut value = RangeValue::NULL;
                            let has_null = value.bind_from(template, params, init_values)?;
                            *target = Bound::Excluded(value);
                            Ok(has_null)
                        }
                    };
                match self {
                    Self::Scope {
                        min: target_min,
                        max: target_max,
                    } => bind_bound(target_min, min)? | bind_bound(target_max, max)?,
                    _ => {
                        let (mut target_min, mut target_max) = (Bound::Unbounded, Bound::Unbounded);
                        let has_null =
                            bind_bound(&mut target_min, min)? | bind_bound(&mut target_max, max)?;
                        *self = Self::Scope {
                            min: target_min,
                            max: target_max,
                        };
                        has_null
                    }
                }
            }
            Self::Eq(template) => match self {
                Self::Eq(value) => value.bind_from(template, params, init_values)?,
                _ => {
                    let mut value = RangeValue::NULL;
                    let has_null = value.bind_from(template, params, init_values)?;
                    *self = Self::Eq(value);
                    has_null
                }
            },
            Self::SortedRanges(templates) => {
                let bind = |ranges: &mut Vec<Range>| {
                    ranges.truncate(templates.len());
                    ranges.resize_with(templates.len(), || Self::Dummy);
                    for (range, template) in ranges.iter_mut().zip(templates) {
                        range.bind_from(template, params, init_values)?;
                    }
                    Ok::<_, DatabaseError>(())
                };
                match self {
                    Self::SortedRanges(ranges) => bind(ranges)?,
                    _ => {
                        let mut ranges = Vec::with_capacity(templates.len());
                        bind(&mut ranges)?;
                        *self = Self::SortedRanges(ranges);
                    }
                }
                false
            }
            Self::Dummy => {
                *self = Self::Dummy;
                false
            }
        };
        if has_null {
            *self = Self::Dummy;
        }
        Ok(())
    }

    pub(crate) fn has_parameter(&self) -> bool {
        match self {
            Self::Scope { min, max } => [min, max].into_iter().any(|bound| match bound {
                Bound::Included(value) | Bound::Excluded(value) => value.has_parameter(),
                Bound::Unbounded => false,
            }),
            Self::Eq(value) => value.has_parameter(),
            Self::SortedRanges(ranges) => ranges.iter().any(Self::has_parameter),
            Self::Dummy => false,
        }
    }

    pub(crate) fn only_eq(&self) -> bool {
        match self {
            Range::Eq(_) => true,
            Range::SortedRanges(ranges) => ranges.iter().all(|range| range.only_eq()),
            _ => false,
        }
    }

    pub(crate) fn combining_eqs<I: EqRangeInput + ?Sized>(&self, eqs: &I) -> Option<Range> {
        fn collect_tuple_range(result_ranges: &mut Vec<Range>, tuple: &[&DataValue], range: Range) {
            fn merge_value_on_bound(
                tuple: &[&DataValue],
                bound: Bound<RangeValue>,
            ) -> Bound<RangeValue> {
                match bound {
                    Bound::Included(v) => Bound::Included(v.prefixed(tuple)),
                    Bound::Excluded(v) => Bound::Excluded(v.prefixed(tuple)),
                    Bound::Unbounded => {
                        if tuple.is_empty() {
                            return Bound::Unbounded;
                        }
                        let values = tuple.iter().map(|v| (*v).clone()).collect_vec();
                        Bound::Included(DataValue::Tuple(values).into())
                    }
                }
            }

            match range {
                Range::Scope { min, max } => result_ranges.push(Range::Scope {
                    min: merge_value_on_bound(tuple, min),
                    max: merge_value_on_bound(tuple, max),
                }),
                Range::Eq(v) => result_ranges.push(Range::Eq(v.prefixed(tuple))),
                Range::Dummy => result_ranges.push(Range::Dummy),
                Range::SortedRanges(mut ranges) => {
                    for range in &mut ranges {
                        collect_tuple_range(result_ranges, tuple, mem::replace(range, Range::Dummy))
                    }
                }
            }
        }

        let node = build_tree(eqs, 0)?;
        let mut path = Vec::with_capacity(eqs.len());
        let mut ranges = Vec::new();
        node.enumeration(&mut path, &mut |tuple| {
            collect_tuple_range(&mut ranges, tuple, self.clone());
        });
        Some(RangeDetacher::<IndexRangeColumn>::ranges2range(ranges))
    }
}

pub trait RangeColumnMatcher {
    fn matches<A: MetaArena + ?Sized>(
        &self,
        table_id: TableId,
        column_id: ColumnId,
        arena: &A,
    ) -> bool;
}

pub struct IndexRangeColumn {
    meta: IndexMetaRef,
    position: usize,
}

impl RangeColumnMatcher for IndexRangeColumn {
    fn matches<A: MetaArena + ?Sized>(
        &self,
        table_id: TableId,
        column_id: ColumnId,
        arena: &A,
    ) -> bool {
        let index = arena.index(self.meta);
        table_id == index.table_id
            && index.columns.get(self.position).map(|column| column.id) == Some(column_id)
    }
}

enum Placement {
    Before,
    After,
    Overlap,
}

pub struct RangeDetacher<
    'a,
    M: RangeColumnMatcher = IndexRangeColumn,
    A: MetaArena + ?Sized = dyn MetaArena + 'a,
> {
    column: M,
    arena: &'a mut A,
}

impl<'a, A: MetaArena + ?Sized> RangeDetacher<'a, IndexRangeColumn, A> {
    pub(crate) fn specialize_range(
        meta: IndexMetaRef,
        original: &Range,
        predicate: ExprRef,
        prefix_len: usize,
        arena: &'a mut A,
    ) -> Result<Option<Range>, DatabaseError> {
        let index = arena.index(meta);
        if prefix_len >= index.columns.len() {
            return Ok(None);
        }
        let composite = index.value_ty.len() > 1;
        let Range::Scope { min, max } = original else {
            return Ok(None);
        };
        let prefix: &[DataValue] = if composite && prefix_len > 0 {
            let (
                Bound::Included(RangeValue::Value(DataValue::Tuple(lower)))
                | Bound::Excluded(RangeValue::Value(DataValue::Tuple(lower))),
                Bound::Included(RangeValue::Value(DataValue::Tuple(upper)))
                | Bound::Excluded(RangeValue::Value(DataValue::Tuple(upper))),
            ) = (min, max)
            else {
                return Ok(None);
            };
            let (Some(lower_prefix), Some(upper_prefix)) =
                (lower.get(..prefix_len), upper.get(..prefix_len))
            else {
                return Ok(None);
            };
            if lower_prefix != upper_prefix
                || (lower.len() == prefix_len && matches!(min, Bound::Excluded(_)))
                || (upper.len() == prefix_len && matches!(max, Bound::Excluded(_)))
            {
                return Ok(None);
            }
            lower_prefix
        } else {
            &[]
        };
        let Ok(Some(detached)) = Self::for_index(meta, prefix_len, arena).detach(predicate) else {
            return Ok(None);
        };
        // Only tighten a continuous range; leave equality, disjunction and empty
        // ranges to the original lookup and residual Filter.
        if !matches!(detached.range, Range::Scope { .. }) {
            return Ok(None);
        }
        let constraint = if composite {
            let Some(range) = detached.range.combining_eqs(prefix) else {
                return Ok(None);
            };
            range
        } else {
            detached.range
        };
        Ok(
            match Self::merge_binary(BinaryOperator::And, original.clone(), constraint) {
                Ok(range) if !matches!(range, Range::Dummy) && &range != original => Some(range),
                _ => None,
            },
        )
    }

    pub(crate) fn for_index(meta: IndexMetaRef, position: usize, arena: &'a mut A) -> Self {
        Self {
            column: IndexRangeColumn { meta, position },
            arena,
        }
    }
}

impl<'a, M: RangeColumnMatcher, A: MetaArena + ?Sized> RangeDetacher<'a, M, A> {
    pub(crate) fn detach(
        &mut self,
        expr: ExprRef,
    ) -> Result<Option<DetachedPredicate>, DatabaseError> {
        let expression = self.arena.expression(expr).clone();
        Ok(match expression {
            ScalarExpression::Binary {
                left_expr,
                right_expr,
                op,
                ..
            } => {
                if let (Some(col), Some(val)) = (
                    left_expr
                        .unpack_bound_col(self.arena, false)
                        .map(|(column, _)| column),
                    self.range_val(right_expr, op),
                ) {
                    return Ok(self.new_range(op, col, val, false)?.map(|(range, exact)| {
                        // An inexact range holds every match, and the Filter keeps the rest out.
                        DetachedPredicate {
                            range,
                            residual: (!exact).then_some(expr),
                        }
                    }));
                } else if let (Some(val), Some(col)) = (
                    self.range_val(left_expr, op),
                    right_expr
                        .unpack_bound_col(self.arena, false)
                        .map(|(column, _)| column),
                ) {
                    return Ok(self.new_range(op, col, val, true)?.map(|(range, exact)| {
                        // An inexact range holds every match, and the Filter keeps the rest out.
                        DetachedPredicate {
                            range,
                            residual: (!exact).then_some(expr),
                        }
                    }));
                }

                match op {
                    BinaryOperator::And => {
                        let left = self.detach(left_expr)?;
                        let right = self.detach(right_expr)?;
                        let (range, residual) = match (left, right) {
                            (Some(left), Some(right)) => {
                                let DetachedPredicate {
                                    range: left_range,
                                    residual: left_residual,
                                } = left;
                                let DetachedPredicate {
                                    range: right_range,
                                    residual: right_residual,
                                } = right;

                                match Self::merge_binary(op, left_range, right_range) {
                                    Ok(range) => {
                                        let residual = DetachedPredicate::combine_residuals(
                                            left_residual,
                                            right_residual,
                                            self.arena,
                                        );
                                        (range, residual)
                                    }
                                    Err((left_range, _right_range)) => (left_range, Some(expr)),
                                }
                            }
                            (Some(detached), None) => {
                                let residual = DetachedPredicate::combine_residuals(
                                    detached.residual,
                                    Some(right_expr),
                                    self.arena,
                                );
                                (detached.range, residual)
                            }
                            (None, Some(detached)) => {
                                let residual = DetachedPredicate::combine_residuals(
                                    Some(left_expr),
                                    detached.residual,
                                    self.arena,
                                );
                                (detached.range, residual)
                            }
                            (None, None) => return Ok(None),
                        };
                        Some(DetachedPredicate { range, residual })
                    }
                    BinaryOperator::Or => {
                        let left = self.detach(left_expr)?;
                        let right = self.detach(right_expr)?;
                        if let (Some(left), Some(right)) = (left, right) {
                            if left.residual.is_none() && right.residual.is_none() {
                                if let Ok(range) = Self::merge_binary(op, left.range, right.range) {
                                    return Ok(Some(DetachedPredicate::consumed(range)));
                                }
                            }
                        }
                        None
                    }
                    _ => None,
                }
            }
            ScalarExpression::In {
                negated,
                expr,
                args,
                ..
            } => {
                let Some((column, ty)) = expr
                    .in_point_column(self.arena)
                    .filter(|_| !args.is_empty())
                else {
                    return Ok(None);
                };
                if !self.matches_column(column) {
                    return Ok(None);
                }
                let mut values = Vec::with_capacity(args.len());
                for arg in args {
                    let Some(value) = arg.in_point(ty, self.arena) else {
                        return Ok(None);
                    };
                    if value.is_null() {
                        // NOT IN with NULL cannot be true in a Filter; positive
                        // IN ignores NULL points but must not match NULL rows.
                        if negated {
                            return Ok(Some(DetachedPredicate::consumed(Range::Dummy)));
                        }
                    } else {
                        values.push(value.clone());
                    }
                }
                // Keep NOT IN residual, as with the old NotEq expansion.
                if negated {
                    return Ok(None);
                }
                // `in_point` keeps every value in the column's type, so they are comparable.
                values.sort_unstable_by(|left, right| left.partial_cmp(right).unwrap());
                values.dedup();
                let range = match values.len() {
                    0 => Range::Dummy,
                    1 => Range::Eq(values.pop().unwrap().into()),
                    _ => Range::SortedRanges(
                        values
                            .into_iter()
                            .map(|value| Range::Eq(value.into()))
                            .collect(),
                    ),
                };
                Some(DetachedPredicate::consumed(range))
            }
            ScalarExpression::Alias { expr, .. }
            | ScalarExpression::TypeCast {
                expr,
                is_try: false,
                ..
            } => self.detach(expr)?,
            ScalarExpression::IsNull { expr, negated, .. } => match self.arena.expression(expr) {
                ScalarExpression::ColumnRef { column, .. } => {
                    let column = *column;
                    if self.matches_column(column) {
                        return Ok(if negated {
                            Some(DetachedPredicate::consumed(Range::Scope {
                                min: Bound::Unbounded,
                                max: Bound::Excluded(RangeValue::NULL),
                            }))
                        } else {
                            Some(DetachedPredicate::consumed(Range::Eq(RangeValue::NULL)))
                        });
                    }

                    None
                }
                ScalarExpression::OuterParam { .. }
                | ScalarExpression::OuterValue { .. }
                | ScalarExpression::InitValue { .. }
                | ScalarExpression::InputRef { .. }
                | ScalarExpression::Constant(_)
                | ScalarExpression::Alias { .. }
                | ScalarExpression::TypeCast { .. }
                | ScalarExpression::IsNull { .. }
                | ScalarExpression::Unary { .. }
                | ScalarExpression::Binary { .. }
                | ScalarExpression::AggCall { .. }
                | ScalarExpression::In { .. }
                | ScalarExpression::Between { .. }
                | ScalarExpression::SubString { .. }
                | ScalarExpression::Position { .. }
                | ScalarExpression::Trim { .. }
                | ScalarExpression::ScalaFunction(_)
                | ScalarExpression::If { .. }
                | ScalarExpression::IfNull { .. }
                | ScalarExpression::NullIf { .. }
                | ScalarExpression::Coalesce { .. }
                | ScalarExpression::CaseWhen { .. }
                | ScalarExpression::WindowCall(_) => None,
                ScalarExpression::Tuple(_)
                | ScalarExpression::TableFunction(_)
                | ScalarExpression::Empty => unreachable!(),
            },
            ScalarExpression::OuterParam { .. }
            | ScalarExpression::OuterValue { .. }
            | ScalarExpression::InitValue { .. }
            | ScalarExpression::Constant(_)
            | ScalarExpression::ColumnRef { .. }
            | ScalarExpression::InputRef { .. } => None,
            // FIXME: support [RangeDetacher::_detach]
            ScalarExpression::Unary { .. }
            | ScalarExpression::Between { .. }
            | ScalarExpression::SubString { .. }
            | ScalarExpression::Position { .. }
            | ScalarExpression::Trim { .. }
            | ScalarExpression::Tuple(_)
            | ScalarExpression::AggCall { .. }
            | ScalarExpression::ScalaFunction(_)
            | ScalarExpression::If { .. }
            | ScalarExpression::IfNull { .. }
            | ScalarExpression::NullIf { .. }
            | ScalarExpression::Coalesce { .. }
            | ScalarExpression::CaseWhen { .. }
            | ScalarExpression::WindowCall(_)
            | ScalarExpression::TypeCast { is_try: true, .. } => None,
            ScalarExpression::TableFunction(_) | ScalarExpression::Empty => unreachable!(),
        })
    }

    // A bound NULL empties the range, so a value known only at execution cannot serve `<=>`,
    // which matches NULL.
    fn range_val(&self, expr: ExprRef, op: BinaryOperator) -> Option<RangeValue> {
        if let Some(value) = expr.unpack_val(self.arena) {
            return (op != BinaryOperator::Spaceship || !value.has_parameter())
                .then_some(value.into());
        }
        if op == BinaryOperator::Spaceship {
            return None;
        }
        match self.arena.expression(expr) {
            ScalarExpression::InitValue { id, ty } => Some(
                DataValue::InitValue {
                    id: *id,
                    ty: ty.clone(),
                }
                .into(),
            ),
            ScalarExpression::Binary {
                left_expr,
                right_expr,
                op:
                    value_op @ (BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo),
                ty,
                ..
            } => {
                let left = left_expr.unpack_val(self.arena)?.cast(ty).ok()?;
                let right = right_expr.unpack_val(self.arena)?.cast(ty).ok()?;
                (left.has_parameter() || right.has_parameter()).then(|| {
                    RangeValue::Computed(Box::new(ComputedValue {
                        prefix: None,
                        op: *value_op,
                        left,
                        right,
                        eval_ty: ty.clone(),
                        ty: ty.clone(),
                    }))
                })
            }
            _ => None,
        }
    }

    #[allow(clippy::result_large_err)]
    fn merge_binary(
        op: BinaryOperator,
        left_binary: Range,
        right_binary: Range,
    ) -> Result<Range, (Range, Range)> {
        fn process_exclude_bound_with_eq(
            bound: Bound<RangeValue>,
            eq: &RangeValue,
            op: BinaryOperator,
        ) -> Bound<RangeValue> {
            match bound {
                Bound::Excluded(bound_val) => {
                    if &bound_val == eq && op == BinaryOperator::Or {
                        Bound::Included(bound_val)
                    } else {
                        Bound::Excluded(bound_val)
                    }
                }
                bound => bound,
            }
        }

        fn bounds_have_parameter(bounds: &[&Bound<RangeValue>]) -> bool {
            bounds.iter().any(|bound| match bound {
                Bound::Included(value) | Bound::Excluded(value) => value.has_parameter(),
                Bound::Unbounded => false,
            })
        }

        match (left_binary, right_binary) {
            (Range::Dummy, binary) => match op {
                BinaryOperator::And => Ok(Range::Dummy),
                BinaryOperator::Or => Ok(binary),
                _ => Err((Range::Dummy, binary)),
            },
            (binary, Range::Dummy) => match op {
                BinaryOperator::And => Ok(Range::Dummy),
                BinaryOperator::Or => Ok(binary),
                _ => Err((binary, Range::Dummy)),
            },
            // e.g. c1 > 1 ? c1 < 2
            (
                Range::Scope {
                    min: left_min,
                    max: left_max,
                },
                Range::Scope {
                    min: right_min,
                    max: right_max,
                },
            ) => match op {
                BinaryOperator::And => {
                    Self::and_scope_merge(left_min, left_max, right_min, right_max)
                }
                BinaryOperator::Or => {
                    if bounds_have_parameter(&[&left_min, &left_max, &right_min, &right_max]) {
                        Err((
                            Range::Scope {
                                min: left_min,
                                max: left_max,
                            },
                            Range::Scope {
                                min: right_min,
                                max: right_max,
                            },
                        ))
                    } else {
                        Ok(Self::or_scope_merge(
                            left_min, left_max, right_min, right_max,
                        ))
                    }
                }
                _ => Err((
                    Range::Scope {
                        min: left_min,
                        max: left_max,
                    },
                    Range::Scope {
                        min: right_min,
                        max: right_max,
                    },
                )),
            },
            // e.g. c1 > 1 ? c1 = 1
            (Range::Scope { min, max }, Range::Eq(eq)) => {
                if bounds_have_parameter(&[&min, &max]) || eq.has_parameter() {
                    return Err((Range::Scope { min, max }, Range::Eq(eq)));
                }

                let unpack_bound = |bound_eq: Bound<RangeValue>| match bound_eq {
                    Bound::Included(val) | Bound::Excluded(val) => val,
                    _ => unreachable!(),
                };
                match op {
                    BinaryOperator::And => {
                        let bound_eq = Bound::Included(eq);
                        let is_less = matches!(
                            Self::bound_compared(&bound_eq, &min, false, false).unwrap_or({
                                if matches!(min, Bound::Unbounded) {
                                    Ordering::Greater
                                } else {
                                    Ordering::Less
                                }
                            }),
                            Ordering::Less
                        );

                        if is_less
                            || matches!(
                                Self::bound_compared(&bound_eq, &max, true, true),
                                Some(Ordering::Greater)
                            )
                        {
                            return Ok(Range::Dummy);
                        }
                        Ok(Range::Eq(unpack_bound(bound_eq)))
                    }
                    BinaryOperator::Or => {
                        // NULL sorts after every value, so only an unbounded `max` already covers it.
                        if eq.is_null() {
                            return Ok(if matches!(max, Bound::Unbounded) {
                                Range::Scope { min, max }
                            } else {
                                Range::SortedRanges(vec![Range::Scope { min, max }, Range::Eq(eq)])
                            });
                        }
                        let bound_eq = Bound::Excluded(eq);
                        let range = match Self::bound_compared(&bound_eq, &min, false, false) {
                            Some(Ordering::Less) => Range::SortedRanges(vec![
                                Range::Eq(unpack_bound(bound_eq)),
                                Range::Scope { min, max },
                            ]),
                            Some(Ordering::Equal) => Range::Scope {
                                min: process_exclude_bound_with_eq(
                                    min,
                                    &unpack_bound(bound_eq),
                                    op,
                                ),
                                max,
                            },
                            _ => match Self::bound_compared(&bound_eq, &max, true, true) {
                                Some(Ordering::Greater) => Range::SortedRanges(vec![
                                    Range::Scope { min, max },
                                    Range::Eq(unpack_bound(bound_eq)),
                                ]),
                                Some(Ordering::Equal) => Range::Scope {
                                    min,
                                    max: process_exclude_bound_with_eq(
                                        max,
                                        &unpack_bound(bound_eq),
                                        op,
                                    ),
                                },
                                _ => Range::Scope { min, max },
                            },
                        };
                        Ok(range)
                    }
                    _ => Err((Range::Scope { min, max }, Range::Eq(eq))),
                }
            }
            // e.g. c1 = 1 ? c1 > 1
            (Range::Eq(eq), Range::Scope { min, max }) => {
                Self::merge_binary(op, Range::Scope { min, max }, Range::Eq(eq))
                    .map_err(|(right, left)| (left, right))
            }
            // e.g. c1 > 1 ? (c1 = 1 or c1 = 2)
            (Range::Scope { min, max }, Range::SortedRanges(ranges)) => {
                if bounds_have_parameter(&[&min, &max]) || ranges.iter().any(Range::has_parameter) {
                    return Err((Range::Scope { min, max }, Range::SortedRanges(ranges)));
                }
                Self::merge_ranges(op, Range::Scope { min, max }, ranges)
            }
            // e.g. (c1 = 1 or c1 = 2) ? c1 > 1
            (Range::SortedRanges(ranges), Range::Scope { min, max }) => {
                Self::merge_binary(op, Range::Scope { min, max }, Range::SortedRanges(ranges))
                    .map_err(|(right, left)| (left, right))
            }
            // e.g. c1 = 1 ? c1 = 2
            (Range::Eq(left_val), Range::Eq(right_val)) => {
                if left_val == right_val && matches!(op, BinaryOperator::And | BinaryOperator::Or) {
                    return Ok(Range::Eq(left_val));
                }
                if left_val.has_parameter() || right_val.has_parameter() {
                    return Err((Range::Eq(left_val), Range::Eq(right_val)));
                }
                match op {
                    BinaryOperator::And => Ok(Range::Dummy),
                    BinaryOperator::Or => {
                        let (val_1, val_2) = if let Some(true) =
                            left_val.partial_cmp(&right_val).map(Ordering::is_gt)
                        {
                            (right_val, left_val)
                        } else {
                            (left_val, right_val)
                        };
                        Ok(Range::SortedRanges(vec![
                            Range::Eq(val_1),
                            Range::Eq(val_2),
                        ]))
                    }
                    _ => Err((Range::Eq(left_val), Range::Eq(right_val))),
                }
            }
            // e.g. c1 = 1 ? (c1 = 1 or c1 = 2)
            (Range::Eq(eq), Range::SortedRanges(ranges)) => {
                if eq.has_parameter() || ranges.iter().any(Range::has_parameter) {
                    return Err((Range::Eq(eq), Range::SortedRanges(ranges)));
                }
                Self::merge_ranges(op, Range::Eq(eq), ranges)
            }
            // e.g. (c1 = 1 or c1 = 2) ? c1 = 1
            (Range::SortedRanges(ranges), Range::Eq(eq)) => {
                Self::merge_binary(op, Range::Eq(eq), Range::SortedRanges(ranges))
                    .map_err(|(right, left)| (left, right))
            }
            // e.g. (c1 = 1 or c1 = 2) ? (c1 = 1 or c1 = 2)
            (Range::SortedRanges(left_ranges), Range::SortedRanges(right_ranges)) => {
                if left_ranges.iter().any(Range::has_parameter)
                    || right_ranges.iter().any(Range::has_parameter)
                {
                    return Err((
                        Range::SortedRanges(left_ranges),
                        Range::SortedRanges(right_ranges),
                    ));
                }
                Self::merge_ranges(op, Range::SortedRanges(left_ranges), right_ranges)
            }
        }
    }

    fn ranges2range(mut merged_ranges: Vec<Range>) -> Range {
        if merged_ranges.is_empty() {
            Range::Dummy
        } else if merged_ranges.len() == 1 {
            merged_ranges.pop().unwrap()
        } else {
            Range::SortedRanges(merged_ranges)
        }
    }

    #[allow(clippy::result_large_err)]
    fn merge_ranges(
        op: BinaryOperator,
        left: Range,
        mut ranges: Vec<Range>,
    ) -> Result<Range, (Range, Range)> {
        match op {
            BinaryOperator::And => Self::intersect_ranges(left, ranges),
            BinaryOperator::Or => {
                Self::union_ranges(left, &mut ranges);
                Ok(Self::ranges2range(ranges))
            }
            _ => Err((left, Range::SortedRanges(ranges))),
        }
    }

    fn placement(op: BinaryOperator, left: &Range, right: &Range) -> Option<Placement> {
        let placement = match (left, right) {
            (
                Range::Scope {
                    min: l_min,
                    max: l_max,
                },
                Range::Scope {
                    min: r_min,
                    max: r_max,
                },
            ) => Self::bound_compared(l_max, r_min, true, false)
                .is_some_and(Ordering::is_lt)
                .then_some(Placement::Before)
                .or_else(|| {
                    Self::bound_compared(l_min, r_max, false, true)
                        .is_some_and(Ordering::is_gt)
                        .then_some(Placement::After)
                }),
            (
                Range::Scope {
                    min: l_min,
                    max: l_max,
                },
                Range::Eq(r_val),
            ) => {
                let r_bound = Bound::Included(r_val);
                Self::bound_compared(l_max, &r_bound, true, false)
                    .is_some_and(Ordering::is_lt)
                    .then_some(Placement::Before)
                    .or_else(|| {
                        Self::bound_compared(l_min, &r_bound, false, true)
                            .map(Ordering::is_gt)
                            .unwrap_or_else(|| op == BinaryOperator::Or)
                            .then_some(Placement::After)
                    })
            }
            (Range::Eq(l_val), Range::Eq(r_val)) => match Self::bound_compared(
                &Bound::Included(l_val),
                &Bound::Included(r_val),
                false,
                false,
            ) {
                Some(Ordering::Less) => Some(Placement::Before),
                Some(Ordering::Greater) => Some(Placement::After),
                _ => None,
            },
            (
                Range::Eq(l_val),
                Range::Scope {
                    min: r_min,
                    max: r_max,
                },
            ) => {
                let l_bound = Bound::Included(l_val);
                Self::bound_compared(&l_bound, r_min, true, false)
                    .map(Ordering::is_lt)
                    .unwrap_or_else(|| op == BinaryOperator::Or)
                    .then_some(Placement::Before)
                    .or_else(|| {
                        Self::bound_compared(&l_bound, r_max, false, true)
                            .is_some_and(Ordering::is_gt)
                            .then_some(Placement::After)
                    })
            }
            _ => return None,
        };
        Some(placement.unwrap_or(Placement::Overlap))
    }

    #[allow(clippy::result_large_err)]
    fn intersect_ranges(left: Range, mut ranges: Vec<Range>) -> Result<Range, (Range, Range)> {
        let len = ranges.len();
        let l_ranges = match &left {
            Range::SortedRanges(l_ranges) => l_ranges.as_slice(),
            single => std::slice::from_ref(single),
        };
        let mut start = 0;
        for l_range in l_ranges {
            let mut idx = start;
            while idx < len {
                let Some(placement) = Self::placement(BinaryOperator::And, l_range, &ranges[idx])
                else {
                    ranges.truncate(len);
                    return Err((left, Range::SortedRanges(ranges)));
                };
                match placement {
                    Placement::After => {
                        idx += 1;
                        start = idx;
                    }
                    Placement::Before => break,
                    Placement::Overlap => {
                        match Self::merge_binary(
                            BinaryOperator::And,
                            l_range.clone(),
                            ranges[idx].clone(),
                        ) {
                            Ok(Range::Dummy) => (),
                            Ok(range) => ranges.push(range),
                            Err(_) => {
                                ranges.truncate(len);
                                return Err((left, Range::SortedRanges(ranges)));
                            }
                        }
                        idx += 1;
                    }
                }
            }
        }
        drop(ranges.drain(..len));
        Ok(Self::ranges2range(ranges))
    }

    fn union_ranges(binary: Range, ranges: &mut Vec<Range>) {
        match binary {
            Range::Dummy => (),
            Range::SortedRanges(l_ranges) => {
                for l_range in l_ranges {
                    Self::union_ranges(l_range, ranges);
                }
            }
            piece => Self::union_piece(piece, ranges),
        }
    }

    #[allow(unreachable_code)]
    fn union_piece(mut binary: Range, ranges: &mut Vec<Range>) {
        let mut idx = 0;
        while idx < ranges.len() {
            let Some(placement) = Self::placement(BinaryOperator::Or, &binary, &ranges[idx]) else {
                #[cfg(debug_assertions)]
                {
                    unreachable!();
                }
                ranges.clear();
                return;
            };
            match placement {
                Placement::Before => {
                    ranges.insert(idx, binary);
                    return;
                }
                Placement::After => idx += 1,
                Placement::Overlap => {
                    match Self::merge_binary(BinaryOperator::Or, binary, ranges.remove(idx)) {
                        Ok(range @ (Range::Scope { .. } | Range::Eq(_))) => binary = range,
                        Ok(range) => return Self::union_ranges(range, ranges),
                        Err(_) => return,
                    }
                }
            }
        }
        ranges.push(binary);
    }

    fn or_scope_merge(
        left_min: Bound<RangeValue>,
        left_max: Bound<RangeValue>,
        right_min: Bound<RangeValue>,
        right_max: Bound<RangeValue>,
    ) -> Range {
        if matches!(
            Self::bound_compared(&left_max, &right_min, true, false),
            Some(Ordering::Less)
        ) || matches!(
            Self::bound_compared(&right_max, &left_min, true, false),
            Some(Ordering::Less)
        ) {
            let (min_1, max_1, min_2, max_2) = if let Some(true) =
                Self::bound_compared(&left_min, &right_min, false, false).map(Ordering::is_lt)
            {
                (left_min, left_max, right_min, right_max)
            } else {
                (right_min, right_max, left_min, left_max)
            };
            return Range::SortedRanges(vec![
                Range::Scope {
                    min: min_1,
                    max: max_1,
                },
                Range::Scope {
                    min: min_2,
                    max: max_2,
                },
            ]);
        }
        let min = if let Some(true) =
            Self::bound_compared(&left_min, &right_min, false, false).map(Ordering::is_lt)
        {
            left_min
        } else {
            right_min
        };
        let max = if let Some(true) =
            Self::bound_compared(&left_max, &right_max, true, true).map(Ordering::is_gt)
        {
            left_max
        } else {
            right_max
        };
        match Self::bound_compared(&min, &max, false, true) {
            Some(Ordering::Equal) => match min {
                Bound::Included(val) => Range::Eq(val),
                Bound::Excluded(_) => Range::Dummy,
                Bound::Unbounded => Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Unbounded,
                },
            },
            _ => Range::Scope { min, max },
        }
    }

    #[allow(clippy::result_large_err)]
    fn and_scope_merge(
        left_min: Bound<RangeValue>,
        left_max: Bound<RangeValue>,
        right_min: Bound<RangeValue>,
        right_max: Bound<RangeValue>,
    ) -> Result<Range, (Range, Range)> {
        let min_order = Self::bound_compared(&left_min, &right_min, false, false);
        let max_order = Self::bound_compared(&left_max, &right_max, true, true);
        let (Some(min_order), Some(max_order)) = (min_order, max_order) else {
            return Err((
                Range::Scope {
                    min: left_min,
                    max: left_max,
                },
                Range::Scope {
                    min: right_min,
                    max: right_max,
                },
            ));
        };
        let min = match min_order {
            Ordering::Greater => left_min,
            Ordering::Less | Ordering::Equal => right_min,
        };
        let max = match max_order {
            Ordering::Less => left_max,
            Ordering::Greater | Ordering::Equal => right_max,
        };
        Ok(Self::between(min, max))
    }

    fn between(min: Bound<RangeValue>, max: Bound<RangeValue>) -> Range {
        // `bound_compared` breaks ties for bounds on the same side, not a lower against an
        // upper one: `(3, 3]` is nothing.
        if let (
            Bound::Included(low) | Bound::Excluded(low),
            Bound::Included(high) | Bound::Excluded(high),
        ) = (&min, &max)
        {
            if low.partial_cmp(high) == Some(Ordering::Equal) {
                return match (min, max) {
                    (Bound::Included(value), Bound::Included(_)) => Range::Eq(value),
                    _ => Range::Dummy,
                };
            }
        }
        match Self::bound_compared(&min, &max, false, true) {
            Some(Ordering::Greater) => Range::Dummy,
            Some(Ordering::Equal) => match min {
                Bound::Included(val) => Range::Eq(val),
                Bound::Excluded(_) => Range::Dummy,
                Bound::Unbounded => Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Unbounded,
                },
            },
            _ => Range::Scope { min, max },
        }
    }

    fn matches_column(&self, col: ColumnRef) -> bool {
        let column = self.arena.column(col);
        let (Some(column_id), Some(table_id)) = (column.id(), column.table_id()) else {
            return false;
        };

        self.column.matches(table_id, column_id, self.arena)
    }

    fn bound_compared<L: Borrow<RangeValue>, R: Borrow<RangeValue>>(
        left_bound: &Bound<L>,
        right_bound: &Bound<R>,
        left_is_upper: bool,
        right_is_upper: bool,
    ) -> Option<Ordering> {
        fn range_value_cmp(
            left: &RangeValue,
            right: &RangeValue,
            left_is_upper: bool,
            right_is_upper: bool,
        ) -> Option<Ordering> {
            match (left.is_null(), right.is_null(), left, right) {
                (true, true, ..) => Some(Ordering::Equal),
                (true, false, ..) => Some(Ordering::Greater),
                (false, true, ..) => Some(Ordering::Less),
                (_, _, RangeValue::Value(left), RangeValue::Value(right)) => DataValueRef::Value(
                    left,
                )
                .partial_cmp_with_bounds(DataValueRef::Value(right), left_is_upper, right_is_upper),
                _ => None,
            }
        }
        fn is_min_then_reverse(is_min: bool, order: Ordering) -> Ordering {
            if is_min {
                order
            } else {
                order.reverse()
            }
        }
        let is_min = !left_is_upper && !right_is_upper;
        match (left_bound, right_bound) {
            (Bound::Unbounded, Bound::Unbounded) => Some(Ordering::Equal),
            (Bound::Unbounded, _) => Some(is_min_then_reverse(!left_is_upper, Ordering::Less)),
            (_, Bound::Unbounded) => Some(is_min_then_reverse(!right_is_upper, Ordering::Greater)),
            (Bound::Included(left), Bound::Included(right)) => {
                range_value_cmp(left.borrow(), right.borrow(), left_is_upper, right_is_upper)
            }
            (Bound::Included(left), Bound::Excluded(right)) => range_value_cmp(
                left.borrow(),
                right.borrow(),
                left_is_upper,
                !right_is_upper,
            )
            .map(|order| order.then(is_min_then_reverse(is_min, Ordering::Less))),
            (Bound::Excluded(left), Bound::Excluded(right)) => range_value_cmp(
                left.borrow(),
                right.borrow(),
                !left_is_upper,
                !right_is_upper,
            ),
            (Bound::Excluded(left), Bound::Included(right)) => range_value_cmp(
                left.borrow(),
                right.borrow(),
                !left_is_upper,
                right_is_upper,
            )
            .map(|order| order.then(is_min_then_reverse(is_min, Ordering::Greater))),
        }
    }

    fn new_range(
        &mut self,
        mut op: BinaryOperator,
        col: ColumnRef,
        val: RangeValue,
        is_flip: bool,
    ) -> Result<Option<(Range, bool)>, DatabaseError> {
        if !self.matches_column(col) {
            return Ok(None);
        }
        let column = self.arena.column(col);
        if val.is_null() {
            let range = match op {
                BinaryOperator::Spaceship => Range::Eq(RangeValue::NULL),
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Gt
                | BinaryOperator::Lt
                | BinaryOperator::GtEq
                | BinaryOperator::LtEq => Range::Dummy,
                _ => return Ok(None),
            };
            return Ok(Some((range, true)));
        }
        if is_flip {
            op = match op {
                BinaryOperator::Gt => BinaryOperator::Lt,
                BinaryOperator::Lt => BinaryOperator::Gt,
                BinaryOperator::GtEq => BinaryOperator::LtEq,
                BinaryOperator::LtEq => BinaryOperator::GtEq,
                source_op => source_op,
            };
        }
        let is_eq = matches!(op, BinaryOperator::Eq | BinaryOperator::Spaceship);
        let ty = column.datatype();
        let val_ty = match &val {
            RangeValue::Value(value) => value.logical_type(),
            RangeValue::Computed(computed) => computed.ty.clone(),
        };
        // The predicate compares in `domain`, the range compares column values.
        let Ok(domain) = LogicalType::max_logical_type(ty, &val_ty).map(Cow::into_owned) else {
            return Ok(None);
        };
        let safety = ty.cast_safety(&domain);
        let (ge, le, exact) = match val {
            RangeValue::Value(value) if !value.has_parameter() => {
                if safety.preserves_order() {
                    let Ok(CastBounds { ge, le }) = value.cast_bounds(ty, &domain) else {
                        return Ok(None);
                    };
                    (ge.map(RangeValue::Value), le.map(RangeValue::Value), true)
                } else if safety.is_injective() && is_eq {
                    // Column values lose their order in `domain`, e.g. INT in text, but an
                    // equal value has to cast back exactly: `'01'` is no INT.
                    let range = match value.cast_fit(ty, &domain) {
                        Ok((value, CastFit::Exact)) => Range::Eq(RangeValue::Value(value)),
                        _ => Range::Dummy,
                    };
                    return Ok(Some((range, true)));
                } else {
                    return Ok(None);
                }
            }
            // Cast as is on binding, so exact if every value of its type casts exactly.
            // Otherwise, for column values that keep distinct and ordered in `domain`, the
            // cast lands next to the value: inclusive bounds still hold every match, and the
            // predicate stays in the Filter.
            val => {
                let exact = matches!(
                    val_ty.cast_safety(ty),
                    CastSafety::Identity | CastSafety::Lossless
                );
                if !exact && !(safety.is_injective() && safety.preserves_order()) {
                    return Ok(None);
                }
                let val = val.cast(ty)?;
                (Bound::Included(val.clone()), Bound::Included(val), exact)
            }
        };
        let op = match op {
            BinaryOperator::Gt if !exact => BinaryOperator::GtEq,
            BinaryOperator::Lt if !exact => BinaryOperator::LtEq,
            op => op,
        };
        let flip = |bound| match bound {
            Bound::Included(value) => Bound::Excluded(value),
            Bound::Excluded(value) => Bound::Included(value),
            Bound::Unbounded => Bound::Unbounded,
        };
        let not_null = if column.nullable() {
            Bound::Excluded(RangeValue::NULL)
        } else {
            Bound::Unbounded
        };
        // Column values comparing at least the value lie above `ge`, at most it below `le`.
        let range = match op {
            BinaryOperator::GtEq => Range::Scope {
                min: ge,
                max: not_null,
            },
            BinaryOperator::Gt => Range::Scope {
                min: flip(le),
                max: not_null,
            },
            BinaryOperator::LtEq => Range::Scope {
                min: Bound::Unbounded,
                max: le,
            },
            BinaryOperator::Lt => Range::Scope {
                min: Bound::Unbounded,
                max: flip(ge),
            },
            // A value known only on binding does not compare, so its point is matched here.
            BinaryOperator::Eq | BinaryOperator::Spaceship => match (ge, le) {
                (Bound::Included(ge), Bound::Included(le)) if ge == le => Range::Eq(ge),
                (min, max) => Self::between(min, max),
            },
            _ => return Ok(None),
        };
        Ok(Some((range, exact)))
    }
}

impl fmt::Display for Range {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        match self {
            Range::Scope { min, max } => {
                match min {
                    Bound::Unbounded => write!(f, "(-inf")?,
                    Bound::Included(value) => write!(f, "[{value}")?,
                    Bound::Excluded(value) => write!(f, "({value}")?,
                }

                write!(f, ", ")?;

                match max {
                    Bound::Unbounded => write!(f, "+inf)")?,
                    Bound::Included(value) => write!(f, "{value}]")?,
                    Bound::Excluded(value) => write!(f, "{value})")?,
                }

                Ok(())
            }
            Range::Eq(value) => write!(f, "{value}"),
            Range::Dummy => write!(f, "Dummy"),
            Range::SortedRanges(ranges) => {
                let ranges_str = ranges.iter().map(|range| format!("{range}")).join(", ");
                write!(f, "{ranges_str}")
            }
        }
    }
}

// GRCOV_EXCL_START
#[cfg(test)]
#[maybe_async]
pub(crate) mod test_support {
    use super::*;

    pub(crate) struct DirectRangeColumn<'a> {
        table_id: TableId,
        column_id: &'a ColumnId,
    }

    impl RangeColumnMatcher for DirectRangeColumn<'_> {
        fn matches<A: MetaArena + ?Sized>(
            &self,
            table_id: TableId,
            column_id: ColumnId,
            _arena: &A,
        ) -> bool {
            table_id == self.table_id && column_id == *self.column_id
        }
    }

    impl<'a, A: MetaArena + ?Sized> RangeDetacher<'a, DirectRangeColumn<'a>, A> {
        pub(crate) fn new(table_id: TableId, column_id: &'a ColumnId, arena: &'a mut A) -> Self {
            Self {
                column: DirectRangeColumn {
                    table_id,
                    column_id,
                },
                arena,
            }
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[allow(clippy::uninlined_format_args)]
#[maybe_async]
mod test {
    use crate::binder::test::build_t1_table;
    use crate::catalog::{ColumnCatalog, ColumnDesc, ColumnRef};
    use crate::errors::DatabaseError;
    use crate::expression::range_detacher::{IndexRangeColumn, Range, RangeDetacher};
    use crate::expression::{BinaryOperator, ScalarExpression};
    use crate::optimizer::heuristic::batch::HepBatchStrategy;
    use crate::optimizer::heuristic::optimizer::HepOptimizerPipeline;
    use crate::optimizer::rule::normalization::NormalizationRuleImpl;
    use crate::planner::operator::filter::FilterOperator;
    use crate::planner::operator::Operator;
    use crate::planner::{ExprRef, LogicalPlan, MetaArena, PlanArena, TableArenaCell};
    use crate::types::value::DataValue;
    use crate::types::LogicalType;
    use std::ops::Bound;

    fn plan_filter(
        plan: LogicalPlan,
        arena: &mut PlanArena<'_>,
    ) -> Result<Option<FilterOperator>, DatabaseError> {
        let pipeline = HepOptimizerPipeline::builder()
            .before_batch(
                "test_simplify_filter",
                HepBatchStrategy::once_topdown(),
                &[NormalizationRuleImpl::SimplifyFilter],
            )
            .build();
        let best_plan = pipeline.instantiate(plan).find_best(None, arena)?;
        if let Operator::Filter(filter_op) = best_plan.childrens.pop_only().operator {
            Ok(Some(filter_op))
        } else {
            Ok(None)
        }
    }

    fn test_column(
        arena: &mut (dyn MetaArena + '_),
        column_id: crate::types::ColumnId,
        name: &str,
        nullable: bool,
    ) -> Result<ColumnRef, DatabaseError> {
        let mut column = ColumnCatalog::new(
            name.to_string(),
            nullable,
            ColumnDesc::new(LogicalType::Integer, None, false, None)?,
        );
        column.set_table(0, column_id);
        Ok(arena.alloc_column(column))
    }

    fn cmp_predicate(
        arena: &mut (dyn MetaArena + '_),
        column: ColumnRef,
        op: BinaryOperator,
        value: i32,
    ) -> ExprRef {
        let left_expr = arena.alloc_expression(ScalarExpression::column_expr(column, 0));
        let right_expr =
            arena.alloc_expression(ScalarExpression::Constant(DataValue::Int32(value)));
        arena.alloc_expression(ScalarExpression::Binary {
            op,
            left_expr,
            right_expr,
            evaluator: None,
            ty: LogicalType::Boolean,
        })
    }

    fn and_predicate(arena: &mut (dyn MetaArena + '_), left: ExprRef, right: ExprRef) -> ExprRef {
        arena.alloc_expression(ScalarExpression::Binary {
            op: BinaryOperator::And,
            left_expr: left,
            right_expr: right,
            evaluator: None,
            ty: LogicalType::Boolean,
        })
    }

    fn point_list(
        arena: &mut PlanArena,
        column: ColumnRef,
        values: &[DataValue],
        negated: bool,
    ) -> ExprRef {
        let expr = arena.alloc_expression(ScalarExpression::column_expr(column, 0));
        let args = values
            .iter()
            .map(|value| arena.alloc_expression(ScalarExpression::Constant(value.clone())))
            .collect();
        arena.alloc_expression(ScalarExpression::In {
            negated,
            expr,
            args,
            evaluator: None,
        })
    }

    #[test]
    fn detach_in_deduplicates_points_and_never_selects_null() -> Result<(), DatabaseError> {
        let tables = TableArenaCell::default();
        let mut arena = PlanArena::new(&tables);
        let column = test_column(&mut arena, 0, "c1", true)?;
        for (values, expected) in [
            (
                vec![
                    DataValue::Int32(3),
                    DataValue::Null,
                    DataValue::Int32(1),
                    DataValue::Int32(3),
                ],
                Range::SortedRanges(vec![
                    Range::Eq(DataValue::Int32(1).into()),
                    Range::Eq(DataValue::Int32(3).into()),
                ]),
            ),
            (
                vec![DataValue::Null, DataValue::Int32(1)],
                Range::Eq(DataValue::Int32(1).into()),
            ),
            (vec![DataValue::Null], Range::Dummy),
        ] {
            let predicate = point_list(&mut arena, column, &values, false);
            let detached = RangeDetacher::new(0, &0, &mut arena)
                .detach(predicate)?
                .unwrap();
            assert_eq!(detached.range, expected);
            assert_eq!(detached.residual, None);
        }
        Ok(())
    }

    #[test]
    fn detach_not_in_keeps_residual_unless_null_proves_no_match() -> Result<(), DatabaseError> {
        for nullable in [false, true] {
            let tables = TableArenaCell::default();
            let mut arena = PlanArena::new(&tables);
            let column = test_column(&mut arena, 0, "c1", nullable)?;
            let predicate = point_list(
                &mut arena,
                column,
                &[
                    DataValue::Int32(3),
                    DataValue::Int32(1),
                    DataValue::Int32(3),
                ],
                true,
            );
            assert_eq!(
                RangeDetacher::new(0, &0, &mut arena).detach(predicate)?,
                None
            );
            let predicate = point_list(
                &mut arena,
                column,
                &[DataValue::Int32(1), DataValue::Null],
                true,
            );
            assert_eq!(
                RangeDetacher::new(0, &0, &mut arena)
                    .detach(predicate)?
                    .unwrap()
                    .range,
                Range::Dummy
            );
        }
        Ok(())
    }

    #[test]
    fn in_detachment_keeps_other_column_residual_and_intersects_bounds() -> Result<(), DatabaseError>
    {
        let tables = TableArenaCell::default();
        let mut arena = PlanArena::new(&tables);
        let column = test_column(&mut arena, 0, "c1", true)?;
        let other = test_column(&mut arena, 1, "c2", true)?;
        let points = point_list(
            &mut arena,
            column,
            &[
                DataValue::Int32(1),
                DataValue::Int32(3),
                DataValue::Int32(5),
            ],
            false,
        );
        let lower = cmp_predicate(&mut arena, column, BinaryOperator::Gt, 2);
        let limited = and_predicate(&mut arena, points, lower);
        let residual = cmp_predicate(&mut arena, other, BinaryOperator::Eq, 7);
        let combined = and_predicate(&mut arena, limited, residual);
        let detached = RangeDetacher::new(0, &0, &mut arena)
            .detach(combined)?
            .unwrap();
        assert_eq!(
            detached.range,
            Range::SortedRanges(vec![
                Range::Eq(DataValue::Int32(3).into()),
                Range::Eq(DataValue::Int32(5).into())
            ])
        );
        assert_eq!(detached.residual, Some(residual));
        assert_eq!(RangeDetacher::new(0, &1, &mut arena).detach(points)?, None);
        Ok(())
    }

    #[test]
    fn unsafe_point_lists_are_not_detached() -> Result<(), DatabaseError> {
        let tables = TableArenaCell::default();
        let mut arena = PlanArena::new(&tables);
        let column = test_column(&mut arena, 0, "c1", true)?;
        for values in [
            vec![DataValue::Int64(2147483648)],
            vec![DataValue::Parameter {
                id: 0,
                ty: LogicalType::Integer,
            }],
        ] {
            let predicate = point_list(&mut arena, column, &values, false);
            assert_eq!(
                RangeDetacher::new(0, &0, &mut arena).detach(predicate)?,
                None
            );
        }
        let predicate = point_list(&mut arena, column, &[], false);
        assert_eq!(
            RangeDetacher::new(0, &0, &mut arena).detach(predicate)?,
            None
        );
        Ok(())
    }

    #[test]
    async fn test_detach_consumes_and_predicates_with_residual() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut plan_arena = crate::planner::PlanArena::new(&table_state.table_arena);
        let plan = table_state.plan_with_arena(
            "select * from t1 where c1 > 10 and c2 > 20",
            &mut plan_arena,
        )?;
        let op = plan_filter(plan, &mut plan_arena)?.unwrap();
        let detached = RangeDetacher::new(
            table_state.table.id(),
            table_state.column_id_by_name("c1"),
            &mut plan_arena,
        )
        .detach(op.predicate)?
        .expect("c1 predicate should be consumed");

        assert_eq!(
            detached.range,
            Range::Scope {
                min: Bound::Excluded(DataValue::Int32(10).into()),
                max: Bound::Unbounded,
            }
        );
        let residual = detached.residual.expect("c2 predicate should remain");
        let residual_detached = RangeDetacher::new(
            table_state.table.id(),
            table_state.column_id_by_name("c2"),
            &mut plan_arena,
        )
        .detach(residual)?
        .expect("residual should be exactly the c2 range predicate");
        assert_eq!(
            residual_detached.range,
            Range::Scope {
                min: Bound::Excluded(DataValue::Int32(20).into()),
                max: Bound::Unbounded,
            }
        );
        assert_eq!(residual_detached.residual, None);

        Ok(())
    }

    #[test]
    fn test_detach_nullable_range_keeps_value_lower_bound() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);
        let column_id = 1;
        let column = test_column(&mut plan_arena, column_id, "c1", true)?;
        let left = cmp_predicate(&mut plan_arena, column, BinaryOperator::Gt, 0);
        let right = cmp_predicate(&mut plan_arena, column, BinaryOperator::Lt, 8);
        let predicate = and_predicate(&mut plan_arena, left, right);

        let detached = RangeDetacher::new(0, &column_id, &mut plan_arena)
            .detach(predicate)?
            .expect("nullable range predicate should be consumed");

        assert_eq!(
            detached.range,
            Range::Scope {
                min: Bound::Excluded(DataValue::Int32(0).into()),
                max: Bound::Excluded(DataValue::Int32(8).into()),
            }
        );
        assert_eq!(detached.residual, None);

        Ok(())
    }

    #[test]
    fn test_detach_nullable_single_sided_ranges() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut plan_arena = crate::planner::PlanArena::new(&table_arena);
        let column_id = 1;
        let column = test_column(&mut plan_arena, column_id, "c1", true)?;
        let cases = [
            (
                cmp_predicate(&mut plan_arena, column, BinaryOperator::Gt, 0),
                Range::Scope {
                    min: Bound::Excluded(DataValue::Int32(0).into()),
                    max: Bound::Excluded(DataValue::Null.into()),
                },
            ),
            (
                cmp_predicate(&mut plan_arena, column, BinaryOperator::GtEq, 0),
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(0).into()),
                    max: Bound::Excluded(DataValue::Null.into()),
                },
            ),
            (
                cmp_predicate(&mut plan_arena, column, BinaryOperator::Lt, 8),
                Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Excluded(DataValue::Int32(8).into()),
                },
            ),
            (
                cmp_predicate(&mut plan_arena, column, BinaryOperator::LtEq, 8),
                Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Included(DataValue::Int32(8).into()),
                },
            ),
            (
                {
                    let expr =
                        plan_arena.alloc_expression(ScalarExpression::column_expr(column, 0));
                    plan_arena.alloc_expression(ScalarExpression::IsNull {
                        negated: true,
                        expr,
                    })
                },
                Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Excluded(DataValue::Null.into()),
                },
            ),
        ];

        for (predicate, expected) in cases {
            let detached = RangeDetacher::new(0, &column_id, &mut plan_arena)
                .detach(predicate)?
                .expect("nullable single-sided predicate should be consumed");

            assert_eq!(detached.range, expected);
            assert_eq!(detached.residual, None);
        }

        Ok(())
    }

    #[test]
    async fn test_detach_consumes_complete_or_only_when_both_sides_match(
    ) -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut plan_arena = crate::planner::PlanArena::new(&table_state.table_arena);
        let plan = table_state
            .plan_with_arena("select * from t1 where c1 = 1 or c1 = 2", &mut plan_arena)?;
        let op = plan_filter(plan, &mut plan_arena)?.unwrap();
        let detached = RangeDetacher::new(
            table_state.table.id(),
            table_state.column_id_by_name("c1"),
            &mut plan_arena,
        )
        .detach(op.predicate)?
        .expect("both OR branches should be consumed");

        assert_eq!(
            detached.range,
            Range::SortedRanges(vec![
                Range::Eq(DataValue::Int32(1).into()),
                Range::Eq(DataValue::Int32(2).into()),
            ])
        );
        assert_eq!(detached.residual, None);
        Ok(())
    }

    #[test]
    async fn test_detach_does_not_partially_consume_or() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut plan_arena = crate::planner::PlanArena::new(&table_state.table_arena);
        let plan = table_state
            .plan_with_arena("select * from t1 where c1 = 1 or c2 = 2", &mut plan_arena)?;
        let op = plan_filter(plan, &mut plan_arena)?.unwrap();
        let detached = RangeDetacher::new(
            table_state.table.id(),
            table_state.column_id_by_name("c1"),
            &mut plan_arena,
        )
        .detach(op.predicate)?;

        assert_eq!(detached, None);
        Ok(())
    }

    #[test]
    async fn test_detach_ideal_cases() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut plan_arena = crate::planner::PlanArena::new(&table_state.table_arena);
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where c1 = 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = 1 => {}", range);
            assert_eq!(range, Range::Eq(DataValue::Int32(1).into()))
        }
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where c1 = 1.0", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = 1.0 => {}", range);
            assert_eq!(range, Range::Eq(DataValue::Int32(1).into()))
        }
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where c1 != 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!("c1 != 1 => {:#?}", range);
            assert_eq!(range, None)
        }
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where c1 > 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 > 1 => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Excluded(DataValue::Int32(1).into()),
                    max: Bound::Unbounded,
                }
            )
        }
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where c1 >= 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 >= 1 => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(1).into()),
                    max: Bound::Unbounded,
                }
            )
        }
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where c1 < 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 < 1 => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Excluded(DataValue::Int32(1).into()),
                }
            )
        }
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where c1 <= 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 <= 1 => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Included(DataValue::Int32(1).into()),
                }
            )
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 < 1 and c1 >= 0", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 < 1 and c1 >= 0 => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(0).into()),
                    max: Bound::Excluded(DataValue::Int32(1).into()),
                }
            )
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 < 1 or c1 >= 0", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 < 1 or c1 >= 0 => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Unbounded,
                }
            )
        }
        // and & or
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 = 1 and c1 = 0", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = 1 and c1 = 0 => c1: {}", range);
            assert_eq!(range, Range::Dummy)
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 = 1 or c1 = 0", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = 1 or c1 = 0 => c1: {}", range);
            assert_eq!(
                range,
                Range::SortedRanges(vec![
                    Range::Eq(DataValue::Int32(0).into()),
                    Range::Eq(DataValue::Int32(1).into()),
                ])
            )
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 = 1 and c1 = 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = 1 and c1 = 1 => c1: {}", range);
            assert_eq!(range, Range::Eq(DataValue::Int32(1).into()))
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 = 1 or c1 = 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = 1 or c1 = 1 => c1: {}", range);
            assert_eq!(range, Range::Eq(DataValue::Int32(1).into()))
        }

        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 > 1 and c1 = 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 > 1 and c1 = 1 => c1: {}", range);
            assert_eq!(range, Range::Dummy)
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 >= 1 and c1 = 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 >= 1 and c1 = 1 => c1: {}", range);
            assert_eq!(range, Range::Eq(DataValue::Int32(1).into()))
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 > 1 or c1 = 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 > 1 or c1 = 1 => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(1).into()),
                    max: Bound::Unbounded,
                }
            )
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 >= 1 or c1 = 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 >= 1 or c1 = 1 => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(1).into()),
                    max: Bound::Unbounded,
                }
            )
        }
        // scope
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where (c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4)",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!(
                "(c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4) => c1: {}",
                range
            );
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Excluded(DataValue::Int32(1).into()),
                    max: Bound::Excluded(DataValue::Int32(3).into()),
                }
            )
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where (c1 > 0 and c1 < 3) or (c1 > 1 and c1 < 4)",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!(
                "(c1 > 0 and c1 < 3) or (c1 > 1 and c1 < 4) => c1: {}",
                range
            );
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Excluded(DataValue::Int32(0).into()),
                    max: Bound::Excluded(DataValue::Int32(4).into()),
                }
            )
        }

        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where ((c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4)) and c1 = 0",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!(
                "((c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4)) and c1 = 0 => c1: {}",
                range
            );
            assert_eq!(range, Range::Dummy)
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where ((c1 > 0 and c1 < 3) or (c1 > 1 and c1 < 4)) and c1 = 0",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!(
                "((c1 > 0 and c1 < 3) or (c1 > 1 and c1 < 4)) and c1 = 0 => c1: {}",
                range
            );
            assert_eq!(range, Range::Dummy)
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where ((c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4)) or c1 = 0",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!(
                "((c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4)) or c1 = 0 => c1: {}",
                range
            );
            assert_eq!(
                range,
                Range::SortedRanges(vec![
                    Range::Eq(DataValue::Int32(0).into()),
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(1).into()),
                        max: Bound::Excluded(DataValue::Int32(3).into()),
                    }
                ])
            )
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where ((c1 > 0 and c1 < 3) or (c1 > 1 and c1 < 4)) or c1 = 0",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!(
                "((c1 > 0 and c1 < 3) or (c1 > 1 and c1 < 4)) or c1 = 0 => c1: {}",
                range
            );
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(0).into()),
                    max: Bound::Excluded(DataValue::Int32(4).into()),
                }
            )
        }

        {
            let plan = table_state.plan_with_arena("select * from t1 where (((c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4)) and c1 = 0) and (c1 >= 0 and c1 <= 2)", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("(((c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4)) and c1 = 0) and (c1 >= 0 and c1 <= 2) => c1: {}", range);
            assert_eq!(range, Range::Dummy)
        }
        {
            let plan = table_state.plan_with_arena("select * from t1 where (((c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4)) and c1 = 0) or (c1 >= 0 and c1 <= 2)", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("(((c1 > 0 and c1 < 3) and (c1 > 1 and c1 < 4)) and c1 = 0) or (c1 >= 0 and c1 <= 2) => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(0).into()),
                    max: Bound::Included(DataValue::Int32(2).into()),
                }
            )
        }
        // ranges and ranges
        {
            let plan = table_state.plan_with_arena("select * from t1 where ((c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) and ((c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5))", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("((c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) and ((c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5)) => c1: {}", range);
            assert_eq!(
                range,
                Range::SortedRanges(vec![
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(1).into()),
                        max: Bound::Excluded(DataValue::Int32(2).into()),
                    },
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(5).into()),
                        max: Bound::Excluded(DataValue::Int32(6).into()),
                    },
                ])
            )
        }
        {
            let plan = table_state.plan_with_arena("select * from t1 where ((c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) or ((c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5))", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("((c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) or ((c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5)) => c1: {}", range);
            assert_eq!(
                range,
                Range::SortedRanges(vec![
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(0).into()),
                        max: Bound::Excluded(DataValue::Int32(3).into()),
                    },
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(4).into()),
                        max: Bound::Excluded(DataValue::Int32(7).into()),
                    },
                ])
            )
        }
        // empty
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where true", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!("empty => c1: {:#?}", range);
            assert_eq!(range, None)
        }
        // other column
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where c2 = 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!("c2 = 1 => c1: {:#?}", range);
            assert_eq!(range, None)
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 > 1 or c2 > 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!("c1 > 1 or c2 > 1 => c1: {:#?}", range);
            assert_eq!(range, None)
        }
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 > c2 or c2 > 1", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!("c1 > c2 or c2 > 1 => c1: {:#?}", range);
            assert_eq!(range, None)
        }
        // case 1
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 = 5 or (c1 > 5 and (c1 > 6 or c1 < 8) and c1 < 12)",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!(
                "c1 = 5 or (c1 > 5 and (c1 > 6 or c1 < 8) and c1 < 12) => c1: {}",
                range
            );
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(5).into()),
                    max: Bound::Excluded(DataValue::Int32(12).into()),
                }
            )
        }
        // case 2
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where ((c2 >= -8 and -4 >= c1) or (c1 >= 0 and 5 > c2)) and ((c2 > 0 and c1 <= 1) or (c1 > -8 and c2 < -6))",
            &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!(
                "((c2 >= -8 and -4 >= c1) or (c1 >= 0 and 5 > c2)) and ((c2 > 0 and c1 <= 1) or (c1 > -8 and c2 < -6)) => c1: {:#?}",
                range
            );
            assert_eq!(range, None)
        }

        Ok(())
    }

    #[test]
    async fn test_detach_only_conjunction_can_keep_partial_range() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut plan_arena = crate::planner::PlanArena::new(&table_state.table_arena);
        let mut detach_c1 = |sql: &str| -> Result<Option<Range>, DatabaseError> {
            let plan = table_state.plan_with_arena(sql, &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            Ok(RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range))
        };

        assert_eq!(
            detach_c1("select * from t1 where c2 = 1 and c1 > 10")?,
            Some(Range::Scope {
                min: Bound::Excluded(DataValue::Int32(10).into()),
                max: Bound::Unbounded,
            })
        );
        let negated_range = Some(Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Included(DataValue::Int32(10).into()),
        });
        assert_eq!(
            detach_c1("select * from t1 where (c1 > 10) = false")?,
            negated_range.clone()
        );
        assert_eq!(
            detach_c1("select * from t1 where (c1 > 10) != true")?,
            negated_range.clone()
        );
        assert_eq!(
            detach_c1("select * from t1 where not (c1 > 10)")?,
            negated_range
        );
        assert_eq!(
            detach_c1("select * from t1 where (c1 > 10) = (c2 > 0)")?,
            None
        );
        assert_eq!(detach_c1("select * from t1 where (c1 > 10) is null")?, None);

        Ok(())
    }

    // Tips: `null` should be First
    #[test]
    async fn test_detach_null_cases() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut plan_arena = crate::planner::PlanArena::new(&table_state.table_arena);
        // eq
        {
            let plan =
                table_state.plan_with_arena("select * from t1 where c1 = null", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = null => c1: {}", range);
            assert_eq!(range, Range::Dummy)
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 = null or c1 = 1",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = null or c1 = 1 => c1: {}", range);
            assert_eq!(range, Range::Eq(DataValue::Int32(1).into()))
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 = null or c1 < 5",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = null or c1 < 5 => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Excluded(DataValue::Int32(5).into()),
                }
            )
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 = null or (c1 > 1 and c1 < 5)",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = null or (c1 > 1 and c1 < 5) => c1: {}", range);
            assert_eq!(
                range,
                Range::Scope {
                    min: Bound::Excluded(DataValue::Int32(1).into()),
                    max: Bound::Excluded(DataValue::Int32(5).into()),
                }
            )
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 = null and c1 < 5",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = null and c1 < 5 => c1: {}", range);
            assert_eq!(range, Range::Dummy)
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 = null and (c1 > 1 and c1 < 5)",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 = null and (c1 > 1 and c1 < 5) => c1: {}", range);
            assert_eq!(range, Range::Dummy)
        }
        // noteq
        {
            let plan = table_state
                .plan_with_arena("select * from t1 where c1 != null", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!("c1 != null => c1: {:#?}", range);
            assert_eq!(range, Some(Range::Dummy))
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 = null or c1 != 1",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!("c1 = null or c1 != 1 => c1: {:#?}", range);
            assert_eq!(range, None)
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 != null or c1 < 5",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!("c1 != null or c1 < 5 => c1: {:#?}", range);
            assert_eq!(
                range,
                Some(Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Excluded(DataValue::Int32(5).into()),
                })
            )
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 != null or (c1 > 1 and c1 < 5)",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range);
            println!("c1 != null or (c1 > 1 and c1 < 5) => c1: {:#?}", range);
            assert_eq!(
                range,
                Some(Range::Scope {
                    min: Bound::Excluded(DataValue::Int32(1).into()),
                    max: Bound::Excluded(DataValue::Int32(5).into()),
                })
            )
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 != null and c1 < 5",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 != null and c1 < 5 => c1: {}", range);
            assert_eq!(range, Range::Dummy)
        }
        {
            let plan = table_state.plan_with_arena(
                "select * from t1 where c1 != null and (c1 > 1 and c1 < 5)",
                &mut plan_arena,
            )?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("c1 != null and (c1 > 1 and c1 < 5) => c1: {}", range);
            assert_eq!(range, Range::Dummy)
        }
        {
            let plan = table_state.plan_with_arena("select * from t1 where (c1 = null or (c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) or ((c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5))", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("(c1 = null or (c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) or ((c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5)) => c1: {}", range);
            assert_eq!(
                range,
                Range::SortedRanges(vec![
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(0).into()),
                        max: Bound::Excluded(DataValue::Int32(3).into()),
                    },
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(4).into()),
                        max: Bound::Excluded(DataValue::Int32(7).into()),
                    }
                ])
            )
        }
        {
            let plan = table_state.plan_with_arena("select * from t1 where ((c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) or (c1 = null or (c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5))", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("((c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) or (c1 = null or (c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5)) => c1: {}", range);
            assert_eq!(
                range,
                Range::SortedRanges(vec![
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(0).into()),
                        max: Bound::Excluded(DataValue::Int32(3).into()),
                    },
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(4).into()),
                        max: Bound::Excluded(DataValue::Int32(7).into()),
                    }
                ])
            )
        }
        {
            let plan = table_state.plan_with_arena("select * from t1 where (c1 = null or (c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) and ((c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5))", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("(c1 = null or (c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) and ((c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5)) => c1: {}", range);
            assert_eq!(
                range,
                Range::SortedRanges(vec![
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(1).into()),
                        max: Bound::Excluded(DataValue::Int32(2).into()),
                    },
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(5).into()),
                        max: Bound::Excluded(DataValue::Int32(6).into()),
                    }
                ])
            )
        }
        {
            let plan = table_state.plan_with_arena("select * from t1 where ((c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) and (c1 = null or (c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5))", &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let range = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .map(|detached| detached.range)
            .unwrap();
            println!("((c1 < 2 and c1 > 0) or (c1 < 6 and c1 > 4)) and (c1 = null or (c1 < 3 and c1 > 1) or (c1 < 7 and c1 > 5)) => c1: {}", range);
            assert_eq!(
                range,
                Range::SortedRanges(vec![
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(1).into()),
                        max: Bound::Excluded(DataValue::Int32(2).into()),
                    },
                    Range::Scope {
                        min: Bound::Excluded(DataValue::Int32(5).into()),
                        max: Bound::Excluded(DataValue::Int32(6).into()),
                    }
                ])
            )
        }

        Ok(())
    }

    #[test]
    fn test_to_tuple_range_some() {
        let eqs_ranges = vec![
            Range::Eq(DataValue::Int32(1).into()),
            Range::SortedRanges(vec![
                Range::Eq(DataValue::Null.into()),
                Range::Eq(DataValue::Int32(1).into()),
                Range::Eq(DataValue::Int32(2).into()),
            ]),
            Range::SortedRanges(vec![
                Range::Eq(DataValue::Int32(1).into()),
                Range::Eq(DataValue::Int32(2).into()),
            ]),
        ];

        let range = Range::Scope {
            min: Bound::Included(DataValue::Int32(1).into()),
            max: Bound::Unbounded,
        }
        .combining_eqs(&eqs_ranges);

        assert_eq!(
            range,
            Some(Range::SortedRanges(vec![
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(2),
                        ])
                        .into()
                    )
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                },
            ]))
        );

        let range = Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Included(DataValue::Int32(1).into()),
        }
        .combining_eqs(&eqs_ranges);

        assert_eq!(
            range,
            Some(Range::SortedRanges(vec![
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                },
            ]))
        );

        let range = Range::Scope {
            min: Bound::Included(DataValue::Int32(1).into()),
            max: Bound::Included(DataValue::Int32(2).into()),
        }
        .combining_eqs(&eqs_ranges);

        assert_eq!(
            range,
            Some(Range::SortedRanges(vec![
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Null,
                            DataValue::Int32(2),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                },
                Range::Scope {
                    min: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(2),
                            DataValue::Int32(1),
                        ])
                        .into()
                    ),
                    max: Bound::Included(
                        DataValue::Tuple(vec![
                            DataValue::Int32(1),
                            DataValue::Int32(2),
                            DataValue::Int32(2),
                            DataValue::Int32(2),
                        ])
                        .into()
                    ),
                },
            ]))
        )
    }

    #[test]
    fn test_to_tuple_range_none() -> Result<(), DatabaseError> {
        let range = Range::Scope {
            min: Bound::Included(DataValue::Int32(2).into()),
            max: Bound::Unbounded,
        }
        .combining_eqs(&[
            Range::Eq(DataValue::Int32(7).into()),
            Range::Eq(DataValue::Int32(10).into()),
        ]);
        assert_eq!(
            range,
            Some(Range::Scope {
                min: Bound::Included(
                    DataValue::Tuple(vec![
                        DataValue::Int32(7),
                        DataValue::Int32(10),
                        DataValue::Int32(2)
                    ])
                    .into()
                ),
                max: Bound::Included(
                    DataValue::Tuple(vec![DataValue::Int32(7), DataValue::Int32(10)]).into()
                ),
            })
        );
        Ok(())
    }

    #[test]
    fn init_value_ranges_bind_and_drop_null_points() -> Result<(), DatabaseError> {
        use crate::planner::{MetaArena, ScalarQueryRef, TableArena};

        let mut arena = TableArena::default();
        let first = arena.alloc_scalar_query_ref(false);
        let second = arena.alloc_scalar_query_ref(false);
        let init = |id| DataValue::InitValue {
            id,
            ty: LogicalType::Bigint,
        };
        let seven = DataValue::Int32(7);
        let null = DataValue::Null;
        let get = |id: ScalarQueryRef| match id.pos {
            0 => Some(&seven),
            1 => Some(&null),
            _ => None,
        };

        let template = Range::Eq(DataValue::Tuple(vec![DataValue::Int32(1), init(first)]).into());
        assert!(template.has_parameter());
        let mut point = Range::Dummy;
        point.bind_from(&template, &|_| None, &get)?;
        assert!(!point.has_parameter());
        assert_eq!(
            point,
            Range::Eq(DataValue::Tuple(vec![DataValue::Int32(1), DataValue::Int64(7)]).into())
        );

        let null_template = Range::Eq(DataValue::Tuple(vec![DataValue::Null, init(second)]).into());
        // Rebinding into the bound point overwrites it.
        point.bind_from(&null_template, &|_| None, &get)?;
        assert_eq!(point, Range::Dummy);

        let template = Range::SortedRanges(vec![
            Range::Eq(init(first).into()),
            Range::Scope {
                min: Bound::Excluded(init(second).into()),
                max: Bound::Excluded(DataValue::Null.into()),
            },
        ]);
        let mut ranges = Range::Dummy;
        ranges.bind_from(&template, &|_| None, &get)?;
        assert_eq!(
            ranges,
            Range::SortedRanges(vec![Range::Eq(DataValue::Int64(7).into()), Range::Dummy])
        );

        let unset = Range::Eq(init(first).into());
        assert!(Range::Dummy
            .bind_from(&unset, &|_| None, &|_| None)
            .is_err());
        Ok(())
    }

    #[test]
    fn parameterized_range_union_keeps_residual_until_values_are_bound() -> Result<(), DatabaseError>
    {
        let parameter = |id| DataValue::Parameter {
            id,
            ty: LogicalType::Integer,
        };
        let left = Range::Scope {
            min: Bound::Included(parameter(1).into()),
            max: Bound::Unbounded,
        };
        let right = Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Excluded(parameter(2).into()),
        };
        assert_eq!(
            RangeDetacher::<IndexRangeColumn>::merge_binary(
                BinaryOperator::Or,
                left.clone(),
                right.clone()
            ),
            Err((left.clone(), right.clone())),
        );
        let template = Range::SortedRanges(vec![left, right]);
        let expected = |low: &DataValue, high: &DataValue| {
            Range::SortedRanges(vec![
                Range::Scope {
                    min: Bound::Included(low.clone().into()),
                    max: Bound::Unbounded,
                },
                Range::Scope {
                    min: Bound::Unbounded,
                    max: Bound::Excluded(high.clone().into()),
                },
            ])
        };
        // The second binding writes over the first, as a rerun of a prepared statement does.
        let mut ranges = Range::Dummy;
        for (low, high) in [(8, 3), (1, 9)] {
            let (low, high) = (DataValue::Int32(low), DataValue::Int32(high));
            ranges.bind_from(
                &template,
                &|id| match id {
                    1 => Some(&low),
                    2 => Some(&high),
                    _ => None,
                },
                &|_| None,
            )?;
            assert!(!ranges.has_parameter());
            assert_eq!(ranges, expected(&low, &high));
        }
        Ok(())
    }

    #[test]
    fn intersection_failure_restores_inputs_after_appending_a_match() {
        let scope = |min: DataValue, max: DataValue| Range::Scope {
            min: Bound::Included(min.into()),
            max: Bound::Included(max.into()),
        };
        let left = scope(DataValue::Int32(1), DataValue::Int32(9));
        let right = vec![
            Range::Eq(DataValue::Int32(2).into()),
            scope(
                DataValue::new_utf8("a".into()),
                DataValue::new_utf8("z".into()),
            ),
        ];
        assert_eq!(
            RangeDetacher::<IndexRangeColumn>::intersect_ranges(left.clone(), right.clone()),
            Err((left, Range::SortedRanges(right))),
        );
    }

    #[test]
    fn test_range_merge_preserves_open_closed_boundaries() {
        let gt_one = Range::Scope {
            min: Bound::Excluded(DataValue::Int32(1).into()),
            max: Bound::Unbounded,
        };
        assert_eq!(
            RangeDetacher::<IndexRangeColumn>::merge_binary(
                BinaryOperator::Or,
                gt_one.clone(),
                Range::Eq(DataValue::Int32(1).into()),
            ),
            Ok(Range::Scope {
                min: Bound::Included(DataValue::Int32(1).into()),
                max: Bound::Unbounded,
            })
        );
        assert_eq!(
            RangeDetacher::<IndexRangeColumn>::merge_binary(
                BinaryOperator::And,
                gt_one,
                Range::Eq(DataValue::Int32(1).into()),
            ),
            Ok(Range::Dummy)
        );

        let disjoint = RangeDetacher::<IndexRangeColumn>::merge_binary(
            BinaryOperator::Or,
            Range::Scope {
                min: Bound::Included(DataValue::Int32(1).into()),
                max: Bound::Included(DataValue::Int32(2).into()),
            },
            Range::Scope {
                min: Bound::Included(DataValue::Int32(4).into()),
                max: Bound::Included(DataValue::Int32(5).into()),
            },
        );
        assert_eq!(
            disjoint,
            Ok(Range::SortedRanges(vec![
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(1).into()),
                    max: Bound::Included(DataValue::Int32(2).into()),
                },
                Range::Scope {
                    min: Bound::Included(DataValue::Int32(4).into()),
                    max: Bound::Included(DataValue::Int32(5).into()),
                },
            ]))
        );

        let left = Range::Eq(
            DataValue::Parameter {
                id: 1,
                ty: LogicalType::Integer,
            }
            .into(),
        );
        let right = Range::Eq(
            DataValue::Parameter {
                id: 2,
                ty: LogicalType::Integer,
            }
            .into(),
        );
        assert_eq!(
            RangeDetacher::<IndexRangeColumn>::merge_binary(
                BinaryOperator::And,
                left.clone(),
                right.clone(),
            ),
            Err((left, right))
        );
    }

    #[test]
    fn test_combining_eqs_builds_tuple_ranges_and_rejects_non_eq_prefixes() {
        let suffix = Range::Scope {
            min: Bound::Included(DataValue::Int32(10).into()),
            max: Bound::Excluded(DataValue::Int32(20).into()),
        };
        let prefixes = [
            Range::Eq(DataValue::Int32(1).into()),
            Range::SortedRanges(vec![
                Range::Eq(DataValue::Int32(2).into()),
                Range::Eq(DataValue::Int32(3).into()),
            ]),
        ];
        let combined = suffix.combining_eqs(&prefixes).unwrap();
        let eq = |value| Range::Eq(DataValue::Int32(value).into());
        assert_eq!(
            eq(9).combining_eqs(&[
                Range::SortedRanges(vec![eq(1), eq(2)]),
                Range::SortedRanges(vec![eq(3), eq(4)]),
            ]),
            Some(Range::SortedRanges(vec![
                Range::Eq(
                    DataValue::Tuple(vec![
                        DataValue::Int32(1),
                        DataValue::Int32(3),
                        DataValue::Int32(9)
                    ])
                    .into()
                ),
                Range::Eq(
                    DataValue::Tuple(vec![
                        DataValue::Int32(1),
                        DataValue::Int32(4),
                        DataValue::Int32(9)
                    ])
                    .into()
                ),
                Range::Eq(
                    DataValue::Tuple(vec![
                        DataValue::Int32(2),
                        DataValue::Int32(3),
                        DataValue::Int32(9)
                    ])
                    .into()
                ),
                Range::Eq(
                    DataValue::Tuple(vec![
                        DataValue::Int32(2),
                        DataValue::Int32(4),
                        DataValue::Int32(9)
                    ])
                    .into()
                ),
            ]))
        );
        assert_eq!(
            suffix.combining_eqs(&[DataValue::Int32(1), DataValue::Int32(2)][..]),
            suffix.combining_eqs(&[
                Range::Eq(DataValue::Int32(1).into()),
                Range::Eq(DataValue::Int32(2).into()),
            ])
        );
        assert!(matches!(combined, Range::SortedRanges(ref ranges) if ranges.len() == 2));
        assert!(prefixes[0].only_eq());
        assert!(prefixes[1].only_eq());

        let explicit_suffix = Range::Scope {
            min: Bound::Included(DataValue::Int32(10).into()),
            max: Bound::Excluded(DataValue::Int32(20).into()),
        }
        .combining_eqs(&[Range::Eq(DataValue::Int32(1).into())]);
        assert_eq!(
            explicit_suffix,
            Some(Range::Scope {
                min: Bound::Included(
                    DataValue::Tuple(vec![DataValue::Int32(1), DataValue::Int32(10)],).into()
                ),
                max: Bound::Excluded(
                    DataValue::Tuple(vec![DataValue::Int32(1), DataValue::Int32(20)],).into()
                ),
            })
        );

        let unbounded_suffix = Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Unbounded,
        }
        .combining_eqs(&[Range::Eq(DataValue::Int32(1).into())]);
        assert_eq!(
            unbounded_suffix,
            Some(Range::Scope {
                min: Bound::Included(DataValue::Tuple(vec![DataValue::Int32(1)]).into()),
                max: Bound::Included(DataValue::Tuple(vec![DataValue::Int32(1)]).into()),
            })
        );

        let concrete = Range::Scope {
            min: Bound::Included(
                DataValue::Tuple(vec![DataValue::Int32(1), DataValue::Int32(10)]).into(),
            ),
            max: Bound::Excluded(
                DataValue::Tuple(vec![DataValue::Int32(1), DataValue::Int32(20)]).into(),
            ),
        };
        assert_eq!(
            RangeDetacher::<IndexRangeColumn>::merge_binary(
                BinaryOperator::And,
                unbounded_suffix.unwrap(),
                concrete.clone(),
            ),
            Ok(concrete)
        );

        assert!(suffix
            .combining_eqs(&[Range::Scope {
                min: Bound::Unbounded,
                max: Bound::Unbounded,
            }])
            .is_none());
        assert!(!suffix.only_eq());
    }

    /// AND over a union must intersect every piece instead of keeping the disjoint ones.
    #[test]
    async fn test_detach_and_over_or() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut plan_arena = crate::planner::PlanArena::new(&table_state.table_arena);
        let eq = |v| Range::Eq(DataValue::Int32(v).into());
        let cases = [
            ("c1 > 10 and (c1 = 1 or c1 = 20)", eq(20)),
            // `c1 > 3` must still be applied after it has been intersected with `c1 = 5`.
            (
                "c1 > 3 and (c1 = 5 or c1 = 7)",
                Range::SortedRanges(vec![eq(5), eq(7)]),
            ),
            ("(c1 = 1 or c1 = 20) and (c1 = 5 or c1 = 20)", eq(20)),
            // One `rj` overlapping several `li` must be intersected with each of them.
            (
                "(c1 = 5 or c1 = 7) and (c1 < 10 or c1 > 20)",
                Range::SortedRanges(vec![eq(5), eq(7)]),
            ),
            (
                "(c1 < 10 or c1 > 20) and (c1 = 5 or c1 = 7 or c1 = 15 or c1 = 25)",
                Range::SortedRanges(vec![eq(5), eq(7), eq(25)]),
            ),
            (
                "c1 > 3 and (c1 < 2 or c1 > 30)",
                Range::Scope {
                    min: Bound::Excluded(DataValue::Int32(30).into()),
                    max: Bound::Unbounded,
                },
            ),
            ("c1 = 1 and (c1 > 10 or c1 < 3)", eq(1)),
            (
                "(c1 > 5 or c1 < 0) and (c1 = -1 or c1 = 3 or c1 = 7)",
                Range::SortedRanges(vec![eq(-1), eq(7)]),
            ),
            ("(c1 = 1 or c1 = 2) and (c1 = 3 or c1 = 4)", Range::Dummy),
            ("c1 = 3 and (c1 between 5 and 2 or c1 > 9)", Range::Dummy),
        ];
        for (predicate, expected) in cases {
            let sql = format!("select * from t1 where {predicate}");
            let plan = table_state.plan_with_arena(&sql, &mut plan_arena)?;
            let op = plan_filter(plan, &mut plan_arena)?.unwrap();
            let detached = RangeDetacher::new(
                table_state.table.id(),
                table_state.column_id_by_name("c1"),
                &mut plan_arena,
            )
            .detach(op.predicate)?
            .expect("c1 predicate should be consumed");
            assert_eq!(detached.range, expected, "{predicate}");
            assert_eq!(detached.residual, None, "{predicate}");
        }
        Ok(())
    }
}
// GRCOV_EXCL_STOP
