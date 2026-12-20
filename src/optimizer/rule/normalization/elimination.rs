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

use crate::catalog::ColumnRef;
use crate::errors::DatabaseError;
use crate::expression::agg::AggOrder;
use crate::expression::visitor::ExprVisitor;
use crate::expression::visitor_mut::ExprVisitorMut;
use crate::expression::{AliasType, ScalarExpression};
use crate::optimizer::core::rule::NormalizationRule;
use crate::optimizer::core::statistics_meta::StatisticMetaLoader;
use crate::optimizer::plan_utils::{
    only_child_mut, predicate_scan_mut, replace_with_only_child, wrap_child_with,
};
use crate::planner::operator::join::{JoinCondition, JoinType};
use crate::planner::operator::limit::LimitOperator;
use crate::planner::operator::sort::{SortField, SortOperator};
use crate::planner::operator::table_scan::TableScanOperator;
use crate::planner::operator::visitor::{ChildrenVisit, OperatorExprVisitor, OperatorVisitor};
use crate::planner::operator::visitor_mut::{
    ChildrenVisitMut, OperatorExprVisitorMut, OperatorVisitorMut,
};
use crate::planner::operator::{Operator, PhysicalOption, PlanImpl, RowCountOption, SortOption};
use crate::planner::{Childrens, ExprRef, LogicalPlan, MetaArena, PlanArena};
use crate::types::index::{IndexLookup, IndexOrderHint};

pub struct EliminateProject;

struct Substitute<'m> {
    exprs: Option<&'m [(Option<usize>, ExprRef)]>,
    offset: usize,
}

struct OpaqueCheck {
    found: bool,
}

impl<A: MetaArena + ?Sized> ExprVisitor<A> for OpaqueCheck {
    fn visit_expression_ref(&mut self, expr: ExprRef, arena: &A) -> Result<bool, DatabaseError> {
        if self.found {
            return Ok(false);
        }
        self.found = matches!(
            arena.expression(expr),
            ScalarExpression::ScalaFunction(_) | ScalarExpression::TableFunction(_)
        );
        Ok(!self.found)
    }
}

fn contains_opaque<A: MetaArena + ?Sized>(
    exprs: impl Iterator<Item = ExprRef>,
    arena: &A,
) -> Result<bool, DatabaseError> {
    let mut check = OpaqueCheck { found: false };
    for expr in exprs {
        ExprVisitor::visit(&mut check, expr, arena)?;
        if check.found {
            break;
        }
    }
    Ok(check.found)
}

impl<A: MetaArena + ?Sized> ExprVisitorMut<A> for Substitute<'_> {
    fn visit_expression_ref(
        &mut self,
        expr: &mut ExprRef,
        arena: &mut A,
    ) -> Result<bool, DatabaseError> {
        match arena.expression(*expr) {
            ScalarExpression::ColumnRef { position, column } => {
                let (position, column) = (*position, *column);
                if let Some((_, replacement)) = self.exprs.and_then(|exprs| exprs.get(position)) {
                    // Do not revisit or mutate the replacement's input expression.
                    *expr = *replacement;
                } else if self.offset != 0 {
                    *expr = arena.alloc_expression(ScalarExpression::column_expr(
                        column,
                        position + self.offset,
                    ));
                }
                Ok(false)
            }
            ScalarExpression::Constant(_)
            | ScalarExpression::OuterParam { .. }
            | ScalarExpression::OuterValue { .. }
            | ScalarExpression::InitValue { .. }
            | ScalarExpression::Empty => Ok(false),
            _ => {
                // Reached only for a matched Project rewrite or a nonzero Cross offset.
                // Copy before changing child refs: a retained operator may share this node
                // but still require its original input positions.
                let expression = arena.expression(*expr).clone();
                *expr = arena.alloc_expression(expression);
                Ok(true)
            }
        }
    }
}

fn movable_project(plan: &LogicalPlan, arena: &PlanArena) -> Result<bool, DatabaseError> {
    let (Operator::Project(op), Childrens::Only(_)) = (&plan.operator, plan.childrens.as_ref())
    else {
        return Ok(false);
    };
    Ok(!contains_opaque(
        op.exprs.iter().map(|(_, expr)| *expr),
        arena,
    )?)
}

fn lift_cross_project(
    plan: &mut LogicalPlan,
    arena: &mut PlanArena,
) -> Result<bool, DatabaseError> {
    let Childrens::Twins { left, right } = plan.childrens.as_mut() else {
        return Ok(false);
    };
    let (input, other, from_right) = if movable_project(left, arena)? {
        (left, right, false)
    } else if movable_project(right, arena)? {
        (right, left, true)
    } else {
        return Ok(false);
    };
    let (Operator::Project(op), Childrens::Only(base)) =
        (&mut input.operator, input.childrens.as_mut())
    else {
        return Ok(false);
    };
    let offset = if from_right {
        other.output_schema(arena).len()
    } else {
        base.output_schema(arena).len()
    };
    if from_right && offset != 0 {
        let mut shift = Substitute {
            exprs: None,
            offset,
        };
        for (_, expr) in &mut op.exprs {
            ExprVisitorMut::visit(&mut shift, expr, arena)?;
        }
    }
    let identity_start = if from_right { 0 } else { offset };
    let columns = other.output_schema(arena);
    op.exprs
        .extend(columns.iter().enumerate().map(|(index, column)| {
            let expr = arena.alloc_expression(ScalarExpression::column_expr(
                *column,
                identity_start + index,
            ));
            (None, expr)
        }));
    if from_right {
        op.exprs.rotate_right(offset);
    }

    let mut project = input.take();
    **input = std::mem::replace(&mut *project.childrens, Childrens::None).pop_only();
    let mut join = plan.take();

    join.reset_output_schema_cache();

    *project.childrens = Childrens::Only(Box::new(join));
    project.physical_option = None;
    project.reset_output_schema_cache();

    *plan = project;
    Ok(true)
}

impl NormalizationRule for EliminateProject {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        if matches!(&plan.operator, Operator::Join(op)
            if op.join_type == JoinType::Cross && op.on == JoinCondition::None)
        {
            return lift_cross_project(plan, arena);
        }
        if !matches!(
            plan.operator,
            Operator::Project(_)
                | Operator::Filter(_)
                | Operator::Sort(_)
                | Operator::Limit(_)
                | Operator::TopK(_)
        ) {
            return Ok(false);
        }
        let Childrens::Only(child) = plan.childrens.as_ref() else {
            return Ok(false);
        };
        if !movable_project(child, arena)? {
            return Ok(false);
        }
        let Operator::Project(project) = &child.operator else {
            return Ok(false);
        };
        let mut check = OpaqueCheck { found: false };
        OperatorExprVisitor::new(&mut check, arena).visit_operator(
            &plan.operator,
            None,
            &mut ChildrenVisit::empty(),
        )?;
        if check.found {
            return Ok(false);
        }
        let mut substitute = Substitute {
            exprs: Some(&project.exprs),
            offset: 0,
        };
        let merge = matches!(plan.operator, Operator::Project(_));
        let schema = if let Operator::Project(op) = &plan.operator {
            Some(
                op.exprs
                    .iter()
                    .map(|(_, expr)| expr.output_column_ref(arena))
                    .collect::<Vec<_>>(),
            )
        } else {
            None
        };
        OperatorExprVisitorMut::new(&mut substitute, arena).visit_operator(
            &mut plan.operator,
            None,
            &mut ChildrenVisitMut::empty(),
        )?;
        match &mut plan.operator {
            Operator::Project(op) => {
                if let Some(schema) = schema {
                    for ((_, expr), column) in op.exprs.iter_mut().zip(schema) {
                        let current = expr.output_column_ref(arena);
                        if arena.column(current).name() != arena.column(column).name() {
                            let alias = AliasType::Name(arena.column(column).name().to_string());
                            *expr = arena
                                .alloc_expression(ScalarExpression::Alias { expr: *expr, alias });
                        }
                    }
                }
            }
            Operator::Filter(op) => op.is_optimized = false,
            _ => (),
        }
        let Childrens::Only(child) = plan.childrens.as_mut() else {
            return Ok(false);
        };
        if merge {
            replace_with_only_child(child);
        } else {
            // Lift the Project: its expressions keep the parent's output layout.
            let mut project = child.take();
            let mut parent = plan.take();

            std::mem::swap(&mut parent.childrens, &mut project.childrens);

            parent.reset_output_schema_cache();

            *project.childrens = Childrens::Only(Box::new(parent));
            project.physical_option = None;
            *plan = project;
        }
        plan.reset_output_schema_cache();
        Ok(true)
    }
}

pub struct MapProjectColumns;

struct ColumnPositions(Vec<usize>);

impl<A: MetaArena + ?Sized> ExprVisitor<A> for ColumnPositions {
    fn visit_column_ref(&mut self, _: &ColumnRef, position: usize) -> Result<(), DatabaseError> {
        self.0.push(position);
        Ok(())
    }
}

impl NormalizationRule for MapProjectColumns {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        let Operator::Project(op) = &mut plan.operator else {
            return Ok(false);
        };
        let mut reads = ColumnPositions(Vec::new());
        for (_, expr) in &op.exprs {
            reads.visit(*expr, &*arena)?;
        }
        let mut changed = false;
        for (moved, expr) in op.exprs.iter_mut().filter(|(moved, _)| moved.is_none()) {
            let mut expression = arena.expression(*expr);
            let position = loop {
                match expression {
                    ScalarExpression::ColumnRef { position, .. } => break Some(*position),
                    ScalarExpression::Alias { expr, .. } => expression = arena.expression(*expr),
                    _ => break None,
                }
            };
            if let Some(position) = position
                .filter(|position| reads.0.iter().filter(|read| *read == position).count() == 1)
            {
                *moved = Some(position);
                changed = true;
            }
        }
        Ok(changed)
    }
}

pub struct EliminateRedundantSort;

impl NormalizationRule for EliminateRedundantSort {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        let (sort_fields, topk_limit) = match &plan.operator {
            Operator::Sort(sort_op) => (sort_op.sort_fields.clone(), None),
            Operator::TopK(topk_op) => (
                topk_op.sort_fields.clone(),
                Some((topk_op.limit, topk_op.offset)),
            ),
            _ => return Ok(false),
        };

        let child = match only_child_mut(plan) {
            Some(child) => child,
            None => return Ok(false),
        };
        mark_sort_preserving_indexes(child, &sort_fields, arena)?;
        let can_remove = ensure_order(child, &sort_fields, true, arena);

        if !can_remove {
            return Ok(false);
        }

        if let Some((limit, offset)) = topk_limit {
            plan.operator = Operator::Limit(LimitOperator {
                offset,
                limit: Some(limit),
            });
            plan.physical_option = Some(PhysicalOption::new(
                PlanImpl::Limit,
                SortOption::Follow,
                RowCountOption::Unknown,
            ));
            return Ok(true);
        }

        Ok(replace_with_only_child(plan))
    }
}

pub struct EliminateIndexFilter;

impl NormalizationRule for EliminateIndexFilter {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        if let (
            Operator::TableScan(scan),
            Some(PhysicalOption {
                plan: PlanImpl::IndexScan(index_info),
                ..
            }),
        ) = (&mut plan.operator, &plan.physical_option)
        {
            if scan.predicate.is_none()
                || !matches!(index_info.lookup, Some(IndexLookup::Static(_)))
                || scan.predicate == index_info.residual_predicate
            {
                return Ok(false);
            }
            scan.predicate = index_info.residual_predicate;
            return Ok(true);
        }
        if !matches!(plan.operator, Operator::Filter(_)) {
            return Ok(false);
        }

        let residual = {
            let Some((_, physical_option)) =
                only_child_mut(plan).and_then(|child| predicate_scan_mut(child, arena))
            else {
                return Ok(false);
            };
            let Some(PhysicalOption {
                plan: PlanImpl::IndexScan(index_info),
                ..
            }) = physical_option.as_ref()
            else {
                return Ok(false);
            };
            if !matches!(index_info.lookup, Some(IndexLookup::Static(_))) {
                return Ok(false);
            }
            index_info.residual_predicate
        };

        if let Some(residual) = residual {
            let Operator::Filter(filter_op) = &mut plan.operator else {
                unreachable!("filter operator checked before residual rewrite");
            };
            if filter_op.predicate == residual {
                return Ok(false);
            }
            filter_op.predicate = residual;
            filter_op.is_optimized = false;
            return Ok(true);
        }

        Ok(replace_with_only_child(plan))
    }
}

fn mark_sort_preserving_indexes(
    plan: &mut LogicalPlan,
    required: &[SortField],
    arena: &crate::planner::PlanArena,
) -> Result<(), DatabaseError> {
    mark_order_hint(plan, required, OrderHintKind::SortElimination, arena)
}

#[derive(Copy, Clone)]
pub(crate) enum OrderHintKind {
    SortElimination,
    StreamAggregate,
}

#[derive(Copy, Clone)]
pub(crate) enum ScanOrderHint<'a> {
    SortFields(&'a [SortField]),
    GroupBy(&'a [ExprRef]),
}

impl<'a> ScanOrderHint<'a> {
    pub(crate) fn sort_fields(fields: &'a [SortField]) -> Self {
        Self::SortFields(fields)
    }

    pub(crate) fn groupby(groupby_exprs: &'a [ExprRef]) -> Self {
        Self::GroupBy(groupby_exprs)
    }
}

fn mark_order_hint(
    plan: &mut LogicalPlan,
    required: &[SortField],
    hint: OrderHintKind,
    arena: &crate::planner::PlanArena,
) -> Result<(), DatabaseError> {
    if required.is_empty() {
        return Ok(());
    }

    match &mut plan.operator {
        Operator::Filter(_)
        | Operator::Project(_)
        | Operator::Limit(_)
        | Operator::TopK(_)
        | Operator::Sort(_) => {
            if let Childrens::Only(child) = plan.childrens.as_mut() {
                mark_order_hint(child, required, hint, arena)?;
            }
        }
        Operator::TableScan(scan_op) => {
            apply_scan_order_hint(scan_op, ScanOrderHint::sort_fields(required), hint, arena)?;
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn apply_scan_order_hint(
    scan_op: &mut TableScanOperator,
    required: ScanOrderHint<'_>,
    hint: OrderHintKind,
    arena: &crate::planner::PlanArena,
) -> Result<(), DatabaseError> {
    let mut required_from_table = true;
    for index in 0..hint_len(required) {
        let expr = match required {
            ScanOrderHint::SortFields(fields) => fields[index].expr,
            ScanOrderHint::GroupBy(groupby_exprs) => groupby_exprs[index],
        };
        if !expr.all_referenced_columns(arena, |arena, column, _| {
            scan_op
                .columns()
                .any(|scan_column| arena.same_column(scan_column, *column))
        })? {
            required_from_table = false;
            break;
        }
    }
    if !required_from_table {
        return Ok(());
    }
    for index_info in scan_op.index_infos.iter_mut() {
        if hint_covers(required, &index_info.sort_option, arena)
            || (matches!(hint, OrderHintKind::SortElimination)
                && hint_covers_reversed(required, &index_info.sort_option, arena))
        {
            let covered = hint_len(required);
            match hint {
                OrderHintKind::SortElimination => {
                    if let Some(hint) = &mut index_info.sort_elimination_hint {
                        hint.merge_cover_num(covered);
                    } else {
                        index_info.sort_elimination_hint = Some(IndexOrderHint::new(covered));
                    }
                }
                OrderHintKind::StreamAggregate => {
                    if let Some(hint) = &mut index_info.stream_aggregate_hint {
                        hint.merge_cover_num(covered);
                    } else {
                        index_info.stream_aggregate_hint = Some(IndexOrderHint::new(covered));
                    }
                }
            }
        }
    }
    Ok(())
}

fn hint_len(required: ScanOrderHint<'_>) -> usize {
    match required {
        ScanOrderHint::SortFields(fields) => fields.len(),
        ScanOrderHint::GroupBy(groupby_exprs) => groupby_exprs.len(),
    }
}

fn hint_covers(
    required: ScanOrderHint<'_>,
    provided: &SortOption,
    arena: &crate::planner::PlanArena,
) -> bool {
    match required {
        ScanOrderHint::SortFields(fields) => covers(fields, provided, |required, provided| {
            sort_field_matches(required, provided, arena)
        }),
        ScanOrderHint::GroupBy(groupby_exprs) => covers(groupby_exprs, provided, |expr, field| {
            field.asc && !field.nulls_first && expr.eq_ignore_colref_pos(field.expr, arena)
        }),
    }
}

fn hint_covers_reversed(
    required: ScanOrderHint<'_>,
    provided: &SortOption,
    arena: &crate::planner::PlanArena,
) -> bool {
    match required {
        ScanOrderHint::SortFields(fields) => covers(fields, provided, |required, provided| {
            sort_field_matches_reversed(required, provided, arena)
        }),
        ScanOrderHint::GroupBy(_) => false,
    }
}

pub(crate) fn groupby_sort_fields(groupby_exprs: &[ExprRef]) -> Vec<SortField> {
    groupby_exprs
        .iter()
        .copied()
        .map(|expr| SortField::new(expr, true, false))
        .collect()
}

pub struct UseStreamAggregate;

impl NormalizationRule for UseStreamAggregate {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        let Operator::Aggregate(op) = &plan.operator else {
            return Ok(false);
        };
        if op.groupby_exprs.is_empty() {
            return Ok(false);
        }
        if !matches!(
            &plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::HashAggregate,
                ..
            })
        ) {
            return Ok(false);
        }

        let implementation = if op.is_distinct && op.agg_calls.is_empty() {
            PlanImpl::StreamDistinct
        } else {
            PlanImpl::StreamAggregate
        };
        let required = groupby_sort_fields(&op.groupby_exprs);
        let child = match only_child_mut(plan) {
            Some(child) => child,
            None => return Ok(false),
        };
        if !ensure_order(child, &required, false, arena) {
            return Ok(false);
        }

        plan.physical_option = Some(PhysicalOption::new(
            implementation,
            SortOption::Follow,
            RowCountOption::Unknown,
        ));
        Ok(true)
    }
}

pub struct ForceSpillAggregate;

impl NormalizationRule for ForceSpillAggregate {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        _: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        let (implementation, sort_fields) = match (&plan.operator, &plan.physical_option) {
            (
                Operator::Aggregate(op),
                Some(PhysicalOption {
                    plan: PlanImpl::HashAggregate,
                    ..
                }),
            ) if op.force_spill && !op.groupby_exprs.is_empty() => {
                let implementation = if op.is_distinct && op.agg_calls.is_empty() {
                    PlanImpl::StreamDistinct
                } else {
                    PlanImpl::StreamAggregate
                };
                (implementation, groupby_sort_fields(&op.groupby_exprs))
            }
            _ => return Ok(false),
        };

        if !cfg!(feature = "spill") {
            return Err(DatabaseError::UnsupportedStmt(
                "FORCE_AGG_SPILL requires the `spill` feature".to_string(),
            ));
        }

        let sort_option = SortOption::OrderBy {
            fields: sort_fields.clone(),
            ignore_prefix_len: 0,
        };
        if !wrap_child_with(plan, 0, Operator::Sort(SortOperator { sort_fields })) {
            return Ok(false);
        }
        let sort = only_child_mut(plan).expect("aggregate child was wrapped with sort");
        sort.physical_option = Some(PhysicalOption::new(
            PlanImpl::Sort,
            sort_option,
            RowCountOption::Follow,
        ));
        plan.physical_option = Some(PhysicalOption::new(
            implementation,
            SortOption::Follow,
            RowCountOption::Unknown,
        ));
        Ok(true)
    }
}

pub struct PushAggregateOrder;

impl NormalizationRule for PushAggregateOrder {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        let Operator::Aggregate(op) = &plan.operator else {
            return Ok(false);
        };
        if !matches!(
            &plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::HashAggregate
                    | PlanImpl::StreamAggregate
                    | PlanImpl::SimpleAggregate,
                ..
            })
        ) {
            return Ok(false);
        }

        let mut shared: Option<(&[ExprRef], &[AggOrder])> = None;
        for agg_call in &op.agg_calls {
            let ScalarExpression::AggCall { args, order_by, .. } = arena.expression(*agg_call)
            else {
                return Ok(false);
            };
            if order_by.is_empty() {
                continue;
            }
            let order_keys = &args[args.len() - order_by.len()..];
            match shared {
                None => shared = Some((order_keys, order_by)),
                Some((shared_order_keys, shared_order)) => {
                    if shared_order != order_by.as_slice()
                        || !shared_order_keys
                            .iter()
                            .zip(order_keys)
                            .all(|(lhs, rhs)| lhs.eq_ignore_colref_pos(*rhs, arena))
                    {
                        return Ok(false);
                    }
                }
            }
        }
        let Some((order_keys, order_by)) = shared else {
            return Ok(false);
        };
        let mut sort_fields = groupby_sort_fields(&op.groupby_exprs);
        sort_fields.extend(
            order_keys
                .iter()
                .zip(order_by)
                .map(|(order_key, order)| SortField::new(*order_key, order.asc, order.nulls_first)),
        );
        let grouped = !op.groupby_exprs.is_empty();
        let agg_calls = op.agg_calls.clone();

        let Some(child) = only_child_mut(plan) else {
            return Ok(false);
        };
        if !ensure_order(child, &sort_fields, true, arena) {
            let sort_option = Some(PhysicalOption::new(
                PlanImpl::Sort,
                SortOption::OrderBy {
                    fields: sort_fields.clone(),
                    ignore_prefix_len: 0,
                },
                RowCountOption::Follow,
            ));
            if let Operator::Sort(sort) = &mut child.operator {
                // This order replaces the one a Sort below gives, so that Sort takes it instead.
                sort.sort_fields = sort_fields;
                child.physical_option = sort_option;
            } else {
                if !wrap_child_with(plan, 0, Operator::Sort(SortOperator { sort_fields })) {
                    return Ok(false);
                }
                only_child_mut(plan)
                    .expect("aggregate child was wrapped with sort")
                    .physical_option = sort_option;
            }
        }
        // Sorted by the group keys first, each group's rows are contiguous.
        if grouped {
            plan.physical_option = Some(PhysicalOption::new(
                PlanImpl::StreamAggregate,
                SortOption::Follow,
                RowCountOption::Unknown,
            ));
        }
        for agg_call in agg_calls {
            if let ScalarExpression::AggCall { args, order_by, .. } =
                &mut *arena.expression_mut(agg_call)
            {
                args.truncate(args.len() - order_by.len());
                order_by.clear();
            }
        }
        Ok(true)
    }
}

pub(crate) fn apply_annotated_post_rules(
    plan: &mut LogicalPlan,
    arena: &mut crate::planner::PlanArena,
) -> Result<bool, DatabaseError> {
    let mut changed = false;

    if EliminateRedundantSort.apply(plan, arena, None)? {
        changed = true;
    }
    if UseStreamAggregate.apply(plan, arena, None)? {
        changed = true;
    }
    if PushAggregateOrder.apply(plan, arena, None)? {
        changed = true;
    }
    // Run last so an existing ordered child is reused before a forced spill adds a Sort.
    if ForceSpillAggregate.apply(plan, arena, None)? {
        changed = true;
    }

    Ok(changed)
}

fn ensure_order(
    plan: &mut LogicalPlan,
    required: &[SortField],
    allow_reverse: bool,
    arena: &crate::planner::PlanArena,
) -> bool {
    if let Some(PhysicalOption {
        plan: PlanImpl::IndexScan(index_info),
        sort_option,
        ..
    }) = plan.physical_option.as_mut()
    {
        if covers(required, &index_info.sort_option, |required, provided| {
            sort_field_matches(required, provided, arena)
        }) {
            return true;
        }
        let scan_limited = matches!(
            &plan.operator,
            Operator::TableScan(scan) if scan.limit != (None, None)
        );
        if allow_reverse
            && !scan_limited
            && !index_info.is_reverse()
            && covers(required, &index_info.sort_option, |required, provided| {
                sort_field_matches_reversed(required, provided, arena)
            })
        {
            index_info.reverse_order();
            *sort_option = index_info.sort_option.clone();
            return true;
        }
    }

    if let Some(physical_option) = plan.physical_option.as_ref() {
        match physical_option.sort_option() {
            SortOption::OrderBy { .. } => {
                return covers(
                    required,
                    physical_option.sort_option(),
                    |required, provided| sort_field_matches(required, provided, arena),
                );
            }
            SortOption::Follow => {
                // Limit keeps the first N rows in scan order. Reversing the scan below it
                // would keep the last N rows instead, changing the result set.
                let allow_reverse = allow_reverse && !matches!(plan.operator, Operator::Limit(_));
                if let Childrens::Only(child) = plan.childrens.as_mut() {
                    if ensure_order(child, required, allow_reverse, arena) {
                        return true;
                    }
                }
            }
            SortOption::None => {}
        }
    }

    false
}

fn sort_field_matches(
    required: &SortField,
    provided: &SortField,
    arena: &crate::planner::PlanArena,
) -> bool {
    required.asc == provided.asc
        && required.nulls_first == provided.nulls_first
        && required.expr.eq_ignore_colref_pos(provided.expr, arena)
}

fn sort_field_matches_reversed(
    required: &SortField,
    provided: &SortField,
    arena: &crate::planner::PlanArena,
) -> bool {
    required.asc != provided.asc
        && (required.nulls_first != provided.nulls_first || !expr_nullable(required.expr, arena))
        && required.expr.eq_ignore_colref_pos(provided.expr, arena)
}

fn expr_nullable(expr: ExprRef, arena: &crate::planner::PlanArena) -> bool {
    match arena.expression(expr) {
        ScalarExpression::ColumnRef { column, .. } => arena.column(*column).nullable(),
        _ => true,
    }
}

pub(crate) fn covers<T>(
    required: &[T],
    provided: &SortOption,
    mut matches: impl FnMut(&T, &SortField) -> bool,
) -> bool {
    if required.is_empty() {
        return true;
    }

    match provided {
        SortOption::OrderBy {
            fields,
            ignore_prefix_len,
        } => {
            if fields.is_empty() {
                return false;
            }
            let max_skip = (*ignore_prefix_len).min(fields.len());

            for skip in 0..=max_skip {
                if fields.len() < skip + required.len() {
                    continue;
                }
                if required
                    .iter()
                    .zip(fields.iter().skip(skip))
                    .all(|(lhs, rhs)| matches(lhs, rhs))
                {
                    return true;
                }
            }
            false
        }
        SortOption::Follow | SortOption::None => false,
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::{
        EliminateIndexFilter, EliminateProject, EliminateRedundantSort, ForceSpillAggregate,
        PushAggregateOrder, UseStreamAggregate,
    };
    use crate::binder::test::build_t1_table;
    use crate::catalog::ColumnCatalog;
    use crate::catalog::ColumnRef;
    use crate::errors::DatabaseError;
    use crate::expression::agg::{AggKind, AggOrder};
    use crate::expression::range_detacher::Range;
    use crate::expression::{BinaryOperator, ScalarExpression};
    use crate::optimizer::core::rule::NormalizationRule;
    use crate::optimizer::heuristic::batch::HepBatchStrategy;
    use crate::optimizer::heuristic::optimizer::HepOptimizerPipeline;
    use crate::optimizer::rule::normalization::NormalizationRuleImpl;
    use crate::planner::operator::aggregate::AggregateOperator;
    use crate::planner::operator::filter::FilterOperator;
    use crate::planner::operator::join::{JoinCondition, JoinOperator, JoinType};
    use crate::planner::operator::limit::LimitOperator;
    use crate::planner::operator::project::ProjectOperator;
    use crate::planner::operator::scalar_query_init::ScalarQueryInitOperator;
    use crate::planner::operator::sort::{SortField, SortOperator};
    use crate::planner::operator::table_scan::TableScanOperator;
    use crate::planner::operator::top_k::TopKOperator;
    use crate::planner::operator::values::ValuesOperator;
    use crate::planner::operator::{
        Operator, PhysicalOption, PlanImpl, RowCountOption, SortOption,
    };
    use crate::planner::{Childrens, ExprRef, LogicalPlan, MetaArena, PlanArena};
    use crate::types::index::{IndexInfo, IndexLookup, IndexMeta, IndexType, IndexedColumn};
    use crate::types::value::DataValue;
    use crate::types::ColumnId;
    use crate::types::LogicalType;
    use std::ops::Bound;
    fn column(arena: &mut PlanArena, source: ExprRef, position: usize) -> ExprRef {
        let column = source.output_column_ref(arena);
        arena.alloc_expression(ScalarExpression::column_expr(column, position))
    }

    fn column_expr(arena: &mut PlanArena, name: &str, position: usize) -> ExprRef {
        let column = arena.alloc_column(ColumnCatalog::new_dummy(name.to_string()));
        arena.alloc_expression(ScalarExpression::column_expr(column, position))
    }

    fn binary(arena: &mut PlanArena, left: ExprRef, op: BinaryOperator, value: i32) -> ExprRef {
        let right = arena.alloc_expression(ScalarExpression::Constant(DataValue::Int32(value)));
        arena.alloc_expression(ScalarExpression::Binary {
            op,
            left_expr: left,
            right_expr: right,
            evaluator: None,
            ty: if matches!(op, BinaryOperator::Gt) {
                LogicalType::Boolean
            } else {
                LogicalType::Integer
            },
        })
    }

    fn source(arena: &mut PlanArena, mut plan: LogicalPlan) -> (LogicalPlan, ExprRef) {
        let Operator::Project(op) = plan.operator else {
            unreachable!()
        };
        let expr = binary(arena, op.exprs[1].1, BinaryOperator::Plus, 1);
        let input = plan.childrens.pop_only();
        plan = LogicalPlan::new(
            Operator::Project(ProjectOperator::new(vec![expr, op.exprs[0].1])),
            Childrens::Only(Box::new(input)),
        );
        (plan, expr)
    }

    fn eliminate_projects(
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
    ) -> Result<bool, DatabaseError> {
        let original = plan.clone();
        let pipeline = HepOptimizerPipeline::builder()
            .before_batch(
                "eliminate_projects",
                HepBatchStrategy::fix_point_bottomup(10),
                &[NormalizationRuleImpl::EliminateProject],
            )
            .build();
        *plan = pipeline.instantiate(plan.take()).find_best(None, arena)?;
        Ok(*plan != original)
    }

    #[test]
    async fn substitutes_through_filter_and_sort_without_cloning_sources(
    ) -> Result<(), DatabaseError> {
        let table = build_t1_table().await?;
        let mut arena = PlanArena::new(&table.table_arena);
        let scan = table.plan_with_arena("select c1, c2 from t1", &mut arena)?;
        let (input, replacement) = source(&mut arena, scan);
        let predicate_column = column(&mut arena, replacement, 0);
        let predicate = binary(&mut arena, predicate_column, BinaryOperator::Gt, 10);
        let filter = LogicalPlan::new(
            Operator::Filter(FilterOperator {
                predicate,
                having: false,
                is_optimized: false,
            }),
            Childrens::Only(Box::new(input)),
        );
        let sort_column = column(&mut arena, replacement, 0);
        let sort = LogicalPlan::new(
            Operator::Sort(SortOperator {
                sort_fields: vec![SortField {
                    expr: sort_column,
                    asc: true,
                    nulls_first: false,
                }],
            }),
            Childrens::Only(Box::new(filter)),
        );
        let result_column = column(&mut arena, replacement, 0);
        let result = binary(&mut arena, result_column, BinaryOperator::Multiply, 2);
        let mut plan = LogicalPlan::new(
            Operator::Project(ProjectOperator::new(vec![result])),
            Childrens::Only(Box::new(sort)),
        );

        assert!(eliminate_projects(&mut plan, &mut arena)?);
        let Operator::Project(op) = &plan.operator else {
            unreachable!()
        };
        let ScalarExpression::Binary { left_expr, .. } = op.exprs[0].1.unpack_alias_ref(&arena)
        else {
            unreachable!()
        };
        assert_eq!(*left_expr, replacement);
        let Childrens::Only(sort) = plan.childrens.as_ref() else {
            unreachable!()
        };
        let Operator::Sort(op) = &sort.operator else {
            unreachable!()
        };
        assert_eq!(op.sort_fields[0].expr, replacement);
        let Childrens::Only(filter) = sort.childrens.as_ref() else {
            unreachable!()
        };
        let Operator::Filter(op) = &filter.operator else {
            unreachable!()
        };
        let ScalarExpression::Binary { left_expr, .. } = arena.expression(op.predicate) else {
            unreachable!()
        };
        assert_eq!(*left_expr, replacement);
        let Childrens::Only(scan) = filter.childrens.as_ref() else {
            unreachable!()
        };
        assert!(matches!(scan.operator, Operator::TableScan(_)));
        assert!(!eliminate_projects(&mut plan, &mut arena)?);
        Ok(())
    }

    #[test]
    async fn aggregate_preserves_input_project_and_separate_output_slots(
    ) -> Result<(), DatabaseError> {
        let table = build_t1_table().await?;
        let mut arena = PlanArena::new(&table.table_arena);
        let scan = table.plan_with_arena("select c1, c2 from t1", &mut arena)?;
        let (input, replacement) = source(&mut arena, scan);
        let arg = column(&mut arena, replacement, 0);
        let sum = arena.alloc_expression(ScalarExpression::AggCall {
            distinct: false,
            kind: AggKind::Sum,
            args: vec![arg],
            order_by: Vec::new(),
            ty: LogicalType::Integer,
        });
        let aggregate = LogicalPlan::new(
            Operator::Aggregate(AggregateOperator {
                agg_calls: vec![sum],
                groupby_exprs: vec![],
                is_distinct: false,
                force_spill: false,
            }),
            Childrens::Only(Box::new(input)),
        );
        let output = column(&mut arena, sum, 0);
        let mut plan = LogicalPlan::new(
            Operator::Project(ProjectOperator::new(vec![output])),
            Childrens::Only(Box::new(aggregate)),
        );

        let original = plan.clone();
        assert!(!eliminate_projects(&mut plan, &mut arena)?);
        assert_eq!(plan, original);
        let Operator::Project(op) = &plan.operator else {
            unreachable!()
        };
        assert_eq!(op.exprs[0].1, output);
        let Childrens::Only(aggregate) = plan.childrens.as_ref() else {
            unreachable!()
        };
        let Operator::Aggregate(op) = &aggregate.operator else {
            unreachable!()
        };
        let ScalarExpression::AggCall { args, .. } = arena.expression(op.agg_calls[0]) else {
            unreachable!()
        };
        assert_eq!(args, &[arg]);
        let Childrens::Only(input) = aggregate.childrens.as_ref() else {
            unreachable!()
        };
        let Operator::Project(op) = &input.operator else {
            unreachable!()
        };
        assert_eq!(op.exprs[0].1, replacement);
        assert!(matches!(
            input.childrens.only().operator,
            Operator::TableScan(_)
        ));
        Ok(())
    }

    #[test]
    async fn mapping_transfer_preserves_shared_source_expressions_across_plan_nodes(
    ) -> Result<(), DatabaseError> {
        let table = build_t1_table().await?;
        let mut arena = PlanArena::new(&table.table_arena);
        let scan = table.plan_with_arena("select c1, c2 from t1", &mut arena)?;
        let (input, replacement) = source(&mut arena, scan);
        let reference = column(&mut arena, replacement, 0);
        let shared = binary(&mut arena, reference, BinaryOperator::Gt, 10);
        let filter = LogicalPlan::new(
            Operator::Filter(FilterOperator {
                predicate: shared,
                having: false,
                is_optimized: false,
            }),
            Childrens::Only(Box::new(input)),
        );
        let mut plan = LogicalPlan::new(
            Operator::Project(ProjectOperator::new(vec![shared])),
            Childrens::Only(Box::new(filter)),
        );

        assert!(eliminate_projects(&mut plan, &mut arena)?);
        let Operator::Project(project) = &plan.operator else {
            unreachable!()
        };
        let Operator::Filter(filter) = &plan.childrens.only().operator else {
            unreachable!()
        };
        for rewritten in [project.exprs[0].1, filter.predicate] {
            let ScalarExpression::Binary { left_expr, .. } = rewritten.unpack_alias_ref(&arena)
            else {
                unreachable!()
            };
            assert_eq!(*left_expr, replacement);
            assert_ne!(rewritten, shared);
        }
        let ScalarExpression::Binary { left_expr, .. } = arena.expression(shared) else {
            unreachable!()
        };
        assert_eq!(*left_expr, reference);
        let ScalarExpression::Binary { left_expr, .. } = arena.expression(replacement) else {
            unreachable!()
        };
        let ScalarExpression::ColumnRef { position, .. } = left_expr.unpack_alias_ref(&arena)
        else {
            unreachable!()
        };
        assert_eq!(*position, 1);
        assert!(!eliminate_projects(&mut plan, &mut arena)?);
        Ok(())
    }

    fn values(arena: &mut PlanArena, names: &[&str]) -> LogicalPlan {
        let schema = names
            .iter()
            .map(|name| arena.alloc_column(ColumnCatalog::new_dummy(name.to_string())))
            .collect();
        LogicalPlan::new(
            Operator::Values(ValuesOperator::new(vec![], 0, schema)),
            Childrens::None,
        )
    }

    fn permutation(arena: &mut PlanArena, mut input: LogicalPlan, slots: &[usize]) -> LogicalPlan {
        let schema = input.output_schema(arena).clone();
        let exprs = slots.iter().map(|position| {
            arena.alloc_expression(ScalarExpression::column_expr(schema[*position], *position))
        });
        LogicalPlan::new(
            Operator::Project(ProjectOperator::new(exprs)),
            Childrens::Only(Box::new(input)),
        )
    }

    #[test]
    fn cross_join_composes_p4_and_p9_into_final_computations() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let outer_left = values(&mut arena, &["d2", "e2", "c5"]);
        let t3 = values(&mut arena, &["a3", "e3", "x3"]);
        let t4 = values(&mut arena, &["b4", "d4"]);
        let inner = JoinOperator::build(t3, t4, JoinCondition::None, JoinType::Inner, false);
        let t9 = values(&mut arena, &["b9", "d9"]);
        let t1 = values(&mut arena, &["a1", "e1"]);
        let cross4 = JoinOperator::build(t9, t1, JoinCondition::None, JoinType::Cross, false);
        let p4 = permutation(&mut arena, cross4, &[2, 3, 0, 1]);
        let cross9 = JoinOperator::build(inner, p4, JoinCondition::None, JoinType::Cross, false);
        let p9 = permutation(&mut arena, cross9, &[5, 6, 7, 8, 0, 1, 2, 3, 4]);
        let outer =
            JoinOperator::build(outer_left, p9, JoinCondition::None, JoinType::Cross, false);
        let mut plan = permutation(&mut arena, outer, &(0..12).collect::<Vec<_>>());
        let Operator::Project(op) = &mut plan.operator else {
            unreachable!()
        };
        for (_, expr) in &mut op.exprs {
            *expr = binary(&mut arena, *expr, BinaryOperator::Multiply, 2);
        }
        let schema = plan.output_schema(&mut arena).clone();

        assert!(eliminate_projects(&mut plan, &mut arena)?);
        assert_eq!(plan.output_schema(&mut arena), &schema);
        assert_eq!(
            plan.explain(&mut arena, &crate::types::visitor::DefaultTypeVisitor, 0)
                .matches("Projection")
                .count(),
            1
        );
        let Operator::Project(op) = &plan.operator else {
            unreachable!()
        };
        for ((_, expr), expected) in op.exprs.iter().zip([0, 1, 2, 10, 11, 8, 9, 3, 4, 5, 6, 7]) {
            let ScalarExpression::Binary { left_expr, .. } = expr.unpack_alias_ref(&arena) else {
                unreachable!()
            };
            let ScalarExpression::ColumnRef { position, .. } = left_expr.unpack_alias_ref(&arena)
            else {
                unreachable!()
            };
            assert_eq!(*position, expected);
        }
        let Childrens::Only(input) = plan.childrens.as_mut() else {
            unreachable!()
        };
        let names: Vec<_> = input
            .output_schema(&mut arena)
            .iter()
            .map(|column| arena.column(*column).name().to_string())
            .collect();
        assert_eq!(
            names,
            ["d2", "e2", "c5", "a3", "e3", "x3", "b4", "d4", "b9", "d9", "a1", "e1"]
        );
        assert!(!eliminate_projects(&mut plan, &mut arena)?);
        Ok(())
    }

    #[test]
    fn cross_join_remaps_by_new_left_width() -> Result<(), DatabaseError> {
        // (left slots, right slots, outer slots, expected positions); an empty left
        // mapping must not be treated as identity.
        type Case<'a> = (&'a [usize], Option<&'a [usize]>, &'a [usize], &'a [usize]);
        let cases: [Case; 3] = [
            (&[2], Some(&[1, 0]), &[0, 1, 2], &[2, 4, 3]),
            (&[2], None, &[0, 1, 2], &[2, 3, 4]),
            (&[], None, &[0, 1], &[3, 4]),
        ];
        for (left_slots, right_slots, outer_slots, expected) in cases {
            let table_arena = crate::planner::TableArenaCell::default();
            let mut arena = PlanArena::new(&table_arena);
            let left = values(&mut arena, &["l0", "l1", "l2"]);
            let left = permutation(&mut arena, left, left_slots);
            let right = values(&mut arena, &["r0", "r1"]);
            let right = match right_slots {
                Some(slots) => permutation(&mut arena, right, slots),
                None => right,
            };
            let cross =
                JoinOperator::build(left, right, JoinCondition::None, JoinType::Cross, false);
            let mut plan = permutation(&mut arena, cross, outer_slots);

            assert!(eliminate_projects(&mut plan, &mut arena)?);
            assert_eq!(
                plan.explain(&mut arena, &crate::types::visitor::DefaultTypeVisitor, 0)
                    .matches("Projection")
                    .count(),
                1
            );
            let Operator::Project(op) = &plan.operator else {
                unreachable!()
            };
            let positions: Vec<_> = op
                .exprs
                .iter()
                .map(|(_, expr)| match expr.unpack_alias_ref(&arena) {
                    ScalarExpression::ColumnRef { position, .. } => *position,
                    _ => unreachable!(),
                })
                .collect();
            assert_eq!(positions, expected);
            assert!(!eliminate_projects(&mut plan, &mut arena)?);
        }
        Ok(())
    }

    #[test]
    async fn cross_join_inlines_computed_right_output_without_changing_source(
    ) -> Result<(), DatabaseError> {
        let table = build_t1_table().await?;
        let mut arena = PlanArena::new(&table.table_arena);
        let scan = table.plan_with_arena("select c1, c2 from t1", &mut arena)?;
        let (right, original) = source(&mut arena, scan);
        let left = values(&mut arena, &["l0"]);
        let cross = JoinOperator::build(left, right, JoinCondition::None, JoinType::Cross, false);
        let mut plan = permutation(&mut arena, cross, &[0, 1, 2]);

        assert!(eliminate_projects(&mut plan, &mut arena)?);
        assert_eq!(
            plan.explain(&mut arena, &crate::types::visitor::DefaultTypeVisitor, 0)
                .matches("Projection")
                .count(),
            1
        );
        let Operator::Project(op) = &plan.operator else {
            unreachable!()
        };
        for (expr, expected) in [(op.exprs[1].1, 2), (original, 1)] {
            let ScalarExpression::Binary { left_expr, .. } = expr.unpack_alias_ref(&arena) else {
                unreachable!()
            };
            let ScalarExpression::ColumnRef { position, .. } = left_expr.unpack_alias_ref(&arena)
            else {
                unreachable!()
            };
            assert_eq!(*position, expected);
        }
        Ok(())
    }

    #[test]
    async fn test_collapse_project() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        let plan =
            table_state.plan_with_arena("select c1 from (select c1, c2 from t1) t", &mut arena)?;

        let pipeline = HepOptimizerPipeline::builder()
            .before_batch(
                "test_collapse_project",
                HepBatchStrategy::fix_point_bottomup(10),
                &[NormalizationRuleImpl::EliminateProject],
            )
            .build();
        let best_plan = pipeline.instantiate(plan).find_best(None, &mut arena)?;

        if let Operator::Project(op) = &best_plan.operator {
            assert_eq!(op.exprs.len(), 1);
        } else {
            unreachable!("Should be a project operator")
        }

        let scan_op = best_plan.childrens.pop_only();
        assert!(matches!(scan_op.operator, Operator::TableScan(_)));
        assert!(matches!(scan_op.childrens.as_ref(), Childrens::None));

        Ok(())
    }

    #[test]
    fn test_collapse_project_remaps_reordered_passthrough_positions() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let child = LogicalPlan::new(
            Operator::Project(ProjectOperator::new(vec![
                column_expr(&mut arena, "c2", 1),
                column_expr(&mut arena, "c1", 0),
            ])),
            Childrens::Only(Box::new(LogicalPlan::new(Operator::Dummy, Childrens::None))),
        );
        let mut plan = LogicalPlan::new(
            Operator::Project(ProjectOperator::new(vec![column_expr(&mut arena, "c2", 0)])),
            Childrens::Only(Box::new(child)),
        );

        assert!(EliminateProject.apply(&mut plan, &mut arena, None)?);

        let Operator::Project(op) = &plan.operator else {
            unreachable!("expected project");
        };
        let ScalarExpression::ColumnRef { position, .. } = op.exprs[0].1.unpack_alias_ref(&arena)
        else {
            unreachable!("expected column ref");
        };
        assert_eq!(*position, 1);
        assert!(matches!(
            plan.childrens.pop_only().operator,
            Operator::Dummy
        ));
        Ok(())
    }

    fn make_sort_field(arena: &mut crate::planner::PlanArena, name: &str) -> SortField {
        make_sort_field_with_position(arena, name, 0)
    }

    fn make_sort_field_with_position(
        arena: &mut crate::planner::PlanArena,
        name: &str,
        position: usize,
    ) -> SortField {
        let column = arena.alloc_column(ColumnCatalog::new_dummy(name.to_string()));
        SortField::new(
            arena.alloc_expression(ScalarExpression::column_expr(column, position)),
            true,
            false,
        )
    }

    fn build_plan(
        arena: &mut crate::planner::PlanArena,
        required_fields: Vec<SortField>,
        index_fields: Vec<SortField>,
        ignore_prefix_len: usize,
    ) -> LogicalPlan {
        let (index_info, index_sort_option) =
            build_index_info(arena, index_fields, ignore_prefix_len);

        let mut leaf = LogicalPlan::new(Operator::Dummy, Childrens::None);
        leaf.physical_option = Some(PhysicalOption::new(
            PlanImpl::IndexScan(Box::new(index_info)),
            index_sort_option,
            RowCountOption::Unknown,
        ));

        let predicate =
            arena.alloc_expression(ScalarExpression::Constant(DataValue::Boolean(true)));
        let mut filter = LogicalPlan::new(
            Operator::Filter(FilterOperator {
                predicate,
                is_optimized: false,
                having: false,
            }),
            Childrens::Only(Box::new(leaf)),
        );
        filter.physical_option = Some(PhysicalOption::new(
            PlanImpl::Filter,
            SortOption::Follow,
            RowCountOption::Unknown,
        ));

        LogicalPlan::new(
            Operator::Sort(SortOperator {
                sort_fields: required_fields,
            }),
            Childrens::Only(Box::new(filter)),
        )
    }

    fn build_index_info(
        arena: &mut crate::planner::PlanArena,
        index_fields: Vec<SortField>,
        ignore_prefix_len: usize,
    ) -> (IndexInfo, SortOption) {
        let len = index_fields.len();
        let sort_option = SortOption::OrderBy {
            fields: index_fields,
            ignore_prefix_len,
        };
        let meta = arena.alloc_index(IndexMeta {
            id: 1,
            columns: (1..=len as ColumnId)
                .enumerate()
                .map(|(position, id)| IndexedColumn { id, position })
                .collect(),
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into()],
            name: "idx".to_string(),
            ty: IndexType::PrimaryKey {
                is_multiple: len > 1,
            },
        });
        let index_info = IndexInfo {
            meta,
            sort_option: sort_option.clone(),
            lookup: None,
            residual_predicate: None,
            covered: false,
            cover_mapping: None,
            sort_elimination_hint: None,
            stream_aggregate_hint: None,
        };
        (index_info, sort_option)
    }

    fn build_filter_with_selected_index(
        arena: &mut crate::planner::PlanArena,
        predicate: ExprRef,
        residual: Option<ExprRef>,
    ) -> LogicalPlan {
        let column = arena.alloc_column(ColumnCatalog::new_dummy("c1".to_string()));
        let sort_field = SortField::new(
            arena.alloc_expression(ScalarExpression::column_expr(column, 0)),
            true,
            false,
        );
        let (mut index_info, sort_option) = build_index_info(arena, vec![sort_field], 0);
        index_info.lookup = Some(IndexLookup::Static(Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Unbounded,
        }));
        index_info.residual_predicate = residual;

        let mut scan = LogicalPlan::new(
            Operator::TableScan(TableScanOperator {
                table_id: 0,
                deserializers: crate::storage::deserializers_for_test(vec![column]),
                limit: (None, None),
                index_infos: vec![index_info.clone()],
                with_pk: false,
                predicate: None,
            }),
            Childrens::None,
        );
        scan.physical_option = Some(PhysicalOption::new(
            PlanImpl::IndexScan(Box::new(index_info)),
            sort_option,
            RowCountOption::Unknown,
        ));

        let mut filter = LogicalPlan::new(
            Operator::Filter(FilterOperator {
                predicate,
                is_optimized: false,
                having: false,
            }),
            Childrens::Only(Box::new(scan)),
        );
        filter.physical_option = Some(PhysicalOption::new(
            PlanImpl::Filter,
            SortOption::Follow,
            RowCountOption::Unknown,
        ));
        filter
    }

    fn build_distinct_scan_plan(
        arena: &mut crate::planner::PlanArena,
    ) -> (LogicalPlan, SortOption) {
        let c1 = arena.alloc_column(ColumnCatalog::new_dummy("c1".to_string()));
        let c1_id = 1;
        let columns = vec![c1];

        let group_expr = arena.alloc_expression(ScalarExpression::column_expr(c1, 0));
        let sort_fields = vec![SortField::new(group_expr, true, false)];
        let sort_option = SortOption::OrderBy {
            fields: sort_fields,
            ignore_prefix_len: 0,
        };
        let index_info = IndexInfo {
            meta: arena.alloc_index(IndexMeta {
                id: 1,
                columns: vec![IndexedColumn {
                    id: c1_id,
                    position: 0,
                }],
                table_id: 0,
                pk_ty: LogicalType::Integer,
                value_ty: vec![LogicalType::Integer.into()],
                name: "idx".to_string(),
                ty: IndexType::PrimaryKey { is_multiple: false },
            }),
            sort_option: sort_option.clone(),
            lookup: None,
            residual_predicate: None,
            covered: false,
            cover_mapping: None,
            sort_elimination_hint: None,
            stream_aggregate_hint: None,
        };

        let scan = LogicalPlan::new(
            Operator::TableScan(TableScanOperator {
                table_id: 0,
                deserializers: crate::storage::deserializers_for_test(columns),
                limit: (None, None),
                index_infos: vec![index_info],
                with_pk: false,
                predicate: None,
            }),
            Childrens::None,
        );

        let plan = LogicalPlan::new(
            Operator::Aggregate(AggregateOperator {
                groupby_exprs: vec![group_expr],
                agg_calls: vec![],
                is_distinct: true,
                force_spill: false,
            }),
            Childrens::Only(Box::new(scan)),
        );

        (plan, sort_option)
    }

    #[test]
    fn index_filter_elimination_preserves_residual_and_initializer() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let predicate =
            arena.alloc_expression(ScalarExpression::Constant(DataValue::Boolean(true)));
        let residual =
            arena.alloc_expression(ScalarExpression::Constant(DataValue::Boolean(false)));
        let id = arena.alloc_scalar_query_ref(false);
        let value = arena.alloc_expression(ScalarExpression::InitValue {
            id,
            ty: LogicalType::Integer,
        });
        let rule = EliminateIndexFilter;
        for residual in [None, Some(residual)] {
            for through_init in [false, true] {
                let mut plan = build_filter_with_selected_index(&mut arena, predicate, residual);
                if through_init {
                    let scan = plan.childrens.pop_only();
                    *plan.childrens = Childrens::Only(Box::new(ScalarQueryInitOperator::build(
                        scan,
                        LogicalPlan::new(Operator::Dummy, Childrens::None),
                        value,
                        vec![],
                    )));
                }
                let input = plan.childrens.only().clone();
                assert!(rule.apply(&mut plan, &mut arena, None)?);
                if let Some(residual) = residual {
                    let Operator::Filter(filter) = &plan.operator else {
                        panic!("residual predicate should keep filter")
                    };
                    assert_eq!(filter.predicate, residual);
                    assert_eq!(plan.childrens.only(), &input);
                } else {
                    assert_eq!(plan, input);
                }
                assert!(!rule.apply(&mut plan, &mut arena, None)?);
            }
        }
        Ok(())
    }

    #[test]
    fn probe_index_filter_is_not_removed_after_physical_selection() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let predicate =
            arena.alloc_expression(ScalarExpression::Constant(DataValue::Boolean(true)));
        let stale_residual =
            arena.alloc_expression(ScalarExpression::Constant(DataValue::Boolean(false)));
        let mut plan =
            build_filter_with_selected_index(&mut arena, predicate, Some(stale_residual));
        // Physical annotation must leave the full predicate available for a later
        // parameterization rule, even when a static index initially won.
        super::apply_annotated_post_rules(&mut plan, &mut arena)?;
        let Operator::Filter(filter) = &plan.operator else {
            panic!("filter removed before parameterization")
        };
        assert_eq!(filter.predicate, predicate);
        let Childrens::Only(child) = plan.childrens.as_mut() else {
            unreachable!("filter should have a scan child");
        };
        let Operator::TableScan(scan_op) = &mut child.operator else {
            unreachable!("filter child should be a table scan");
        };
        scan_op.index_infos[0].lookup = Some(IndexLookup::Probe);
        let Some(physical_option) = child.physical_option.as_mut() else {
            unreachable!("scan should have selected physical option");
        };
        let PlanImpl::IndexScan(index_info) = &mut physical_option.plan else {
            unreachable!("scan should have selected index scan");
        };
        index_info.lookup = Some(IndexLookup::Probe);

        let rule = EliminateIndexFilter;
        assert!(!rule.apply(&mut plan, &mut arena, None)?);
        let Operator::Filter(filter) = &plan.operator else {
            panic!("probe cannot discharge the static filter")
        };
        assert_eq!(filter.predicate, predicate);
        Ok(())
    }

    #[test]
    fn remove_sort_when_index_matches_order() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let sort_field = make_sort_field(&mut arena, "c1");
        let mut plan = build_plan(&mut arena, vec![sort_field.clone()], vec![sort_field], 0);
        let rule = EliminateRedundantSort;

        assert!(rule.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(plan.operator, Operator::Filter(_)));
        Ok(())
    }

    #[test]
    fn remove_topk_when_index_matches_order() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let sort_field = make_sort_field(&mut arena, "c1");
        let mut plan = build_plan(
            &mut arena,
            vec![sort_field.clone()],
            vec![sort_field.clone()],
            0,
        );
        plan.operator = Operator::TopK(TopKOperator {
            sort_fields: vec![sort_field],
            limit: 10,
            offset: Some(5),
        });
        let rule = EliminateRedundantSort;

        assert!(rule.apply(&mut plan, &mut arena, None)?);
        match plan.operator {
            Operator::Limit(limit_op) => {
                assert_eq!(limit_op.limit, Some(10));
                assert_eq!(limit_op.offset, Some(5));
            }
            _ => unreachable!("expected limit operator after removing topk"),
        }
        Ok(())
    }

    fn desc_topk_plan(
        arena: &mut crate::planner::PlanArena,
        nullable: bool,
    ) -> (LogicalPlan, SortField) {
        let mut column = ColumnCatalog::new_dummy("c1".to_string());
        column.set_nullable(nullable);
        let column = arena.alloc_column(column);
        let index_field = SortField::new(
            arena.alloc_expression(ScalarExpression::column_expr(column, 0)),
            true,
            false,
        );
        let required = SortField::new(index_field.expr, false, false);
        let mut plan = build_plan(arena, vec![required.clone()], vec![index_field], 0);
        plan.operator = Operator::TopK(TopKOperator {
            sort_fields: vec![required.clone()],
            limit: 1,
            offset: None,
        });
        (plan, required)
    }

    fn scan_is_reverse(plan: &LogicalPlan) -> bool {
        let mut plan = plan;
        loop {
            if let Some(PhysicalOption {
                plan: PlanImpl::IndexScan(info),
                ..
            }) = &plan.physical_option
            {
                return info.is_reverse();
            }
            match plan.childrens.as_ref() {
                Childrens::Only(child) => plan = child,
                _ => return false,
            }
        }
    }

    #[test]
    fn remove_desc_topk_by_reversing_non_null_index() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let (mut plan, _) = desc_topk_plan(&mut arena, false);

        assert!(EliminateRedundantSort.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(plan.operator, Operator::Limit(_)));
        assert!(scan_is_reverse(&plan));
        Ok(())
    }

    #[test]
    fn keep_desc_topk_on_nullable_index() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let (mut plan, _) = desc_topk_plan(&mut arena, true);

        assert!(!EliminateRedundantSort.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(plan.operator, Operator::TopK(_)));
        assert!(!scan_is_reverse(&plan));
        Ok(())
    }

    #[test]
    fn keep_desc_topk_when_limit_is_below() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let (mut plan, _) = desc_topk_plan(&mut arena, false);
        let Childrens::Only(filter) = plan.childrens.as_mut() else {
            unreachable!()
        };
        filter.operator = Operator::Limit(LimitOperator {
            offset: None,
            limit: Some(3),
        });
        filter.physical_option = Some(PhysicalOption::new(
            PlanImpl::Limit,
            SortOption::Follow,
            RowCountOption::Unknown,
        ));

        assert!(!EliminateRedundantSort.apply(&mut plan, &mut arena, None)?);
        assert!(!scan_is_reverse(&plan));
        Ok(())
    }

    #[test]
    fn remove_sort_when_prefix_can_be_ignored() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let c1 = make_sort_field(&mut arena, "c1");
        let c2 = make_sort_field(&mut arena, "c2");
        for lookup in [
            None,
            Some(IndexLookup::Static(Range::Eq(
                DataValue::Parameter {
                    id: 1,
                    ty: LogicalType::Integer,
                }
                .into(),
            ))),
        ] {
            let mut plan = build_plan(
                &mut arena,
                vec![c2.clone()],
                vec![c1.clone(), c2.clone()],
                1,
            );
            let Childrens::Only(filter) = plan.childrens.as_mut() else {
                panic!("expected filter")
            };
            let Childrens::Only(leaf) = filter.childrens.as_mut() else {
                panic!("expected index scan")
            };
            if let Some(PhysicalOption {
                plan: PlanImpl::IndexScan(info),
                ..
            }) = &mut leaf.physical_option
            {
                info.lookup = lookup;
            }
            super::mark_sort_preserving_indexes(&mut plan, std::slice::from_ref(&c2), &arena)?;
            assert!(EliminateRedundantSort.apply(&mut plan, &mut arena, None)?);
        }
        Ok(())
    }

    #[test]
    fn remove_topk_when_index_matches_same_column_with_different_positions(
    ) -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let required = make_sort_field_with_position(&mut arena, "no_o_id", 0);
        let provided_prefix_1 = make_sort_field_with_position(&mut arena, "no_w_id", 0);
        let provided_prefix_2 = make_sort_field_with_position(&mut arena, "no_d_id", 1);
        let provided_target = make_sort_field_with_position(&mut arena, "no_o_id", 2);

        let mut plan = build_plan(
            &mut arena,
            vec![required.clone()],
            vec![provided_prefix_1, provided_prefix_2, provided_target],
            2,
        );
        plan.operator = Operator::TopK(TopKOperator {
            sort_fields: vec![required],
            limit: 1,
            offset: None,
        });

        let rule = EliminateRedundantSort;
        assert!(rule.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(plan.operator, Operator::Limit(_)));
        Ok(())
    }

    #[test]
    fn annotate_sets_sort_hint_on_table_scan() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let column = arena.alloc_column(ColumnCatalog::new_dummy("c1".to_string()));
        let sort_field = SortField::new(
            arena.alloc_expression(ScalarExpression::column_expr(column, 0)),
            true,
            false,
        );
        let (index_info, _) = build_index_info(&mut arena, vec![sort_field.clone()], 0);

        let columns = vec![column];
        let table_scan = LogicalPlan::new(
            Operator::TableScan(TableScanOperator {
                table_id: 0,
                deserializers: crate::storage::deserializers_for_test(columns),
                limit: (None, None),
                index_infos: vec![index_info],
                with_pk: false,
                predicate: None,
            }),
            Childrens::None,
        );

        let mut plan = LogicalPlan::new(
            Operator::Sort(SortOperator {
                sort_fields: vec![sort_field],
            }),
            Childrens::Only(Box::new(table_scan)),
        );

        let sort_fields = match &plan.operator {
            Operator::Sort(sort_op) => sort_op.sort_fields.clone(),
            _ => unreachable!("expected sort operator"),
        };
        super::mark_sort_preserving_indexes(&mut plan, &sort_fields, &arena)?;

        let table_plan = plan.childrens.pop_only();
        match table_plan.operator {
            Operator::TableScan(scan_op) => assert!(
                scan_op
                    .index_infos
                    .iter()
                    .any(|info| info.sort_elimination_hint.is_some()),
                "expected sort elimination hint on at least one index"
            ),
            _ => unreachable!("expected table scan under sort"),
        }
        Ok(())
    }

    #[test]
    fn annotate_sets_stream_aggregate_hint_on_table_scan() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let (mut plan, _) = build_distinct_scan_plan(&mut arena);
        let required = match &plan.operator {
            Operator::Aggregate(op) => super::groupby_sort_fields(&op.groupby_exprs),
            _ => unreachable!("expected aggregate operator"),
        };
        if let Childrens::Only(child) = plan.childrens.as_mut() {
            super::mark_order_hint(
                child,
                &required,
                super::OrderHintKind::StreamAggregate,
                &arena,
            )?;
        }

        let child = plan.childrens.pop_only();
        let Operator::TableScan(scan_op) = child.operator else {
            unreachable!()
        };

        assert_eq!(scan_op.index_infos.len(), 1);
        assert_eq!(
            scan_op.index_infos[0]
                .stream_aggregate_hint
                .map(|hint| hint.cover_num()),
            Some(1)
        );
        Ok(())
    }

    #[test]
    fn use_stream_distinct_when_order_satisfied() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let (mut plan, sort_option) = build_distinct_scan_plan(&mut arena);
        if let Childrens::Only(child) = plan.childrens.as_mut() {
            if let Operator::TableScan(scan_op) = &child.operator {
                let index_info = scan_op.index_infos[0].clone();
                child.physical_option = Some(PhysicalOption::new(
                    PlanImpl::IndexScan(Box::new(index_info)),
                    sort_option,
                    RowCountOption::Unknown,
                ));
            }
        }
        plan.physical_option = Some(PhysicalOption::new(
            PlanImpl::HashAggregate,
            SortOption::None,
            RowCountOption::Unknown,
        ));

        let rule = UseStreamAggregate;
        assert!(rule.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(
            plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::StreamDistinct,
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn use_stream_aggregate_only_when_order_satisfied() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let (mut plan, sort_option) = build_distinct_scan_plan(&mut arena);
        let Operator::Aggregate(op) = &mut plan.operator else {
            unreachable!()
        };
        op.is_distinct = false;
        op.force_spill = true;
        let Childrens::Only(child) = plan.childrens.as_mut() else {
            unreachable!()
        };
        let Operator::TableScan(scan_op) = &child.operator else {
            unreachable!()
        };
        child.physical_option = Some(PhysicalOption::new(
            PlanImpl::IndexScan(Box::new(scan_op.index_infos[0].clone())),
            sort_option,
            RowCountOption::Unknown,
        ));
        plan.physical_option = Some(PhysicalOption::new(
            PlanImpl::HashAggregate,
            SortOption::None,
            RowCountOption::Unknown,
        ));

        let rule = UseStreamAggregate;
        assert!(rule.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(
            plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::StreamAggregate,
                ..
            })
        ));
        let force_spill = ForceSpillAggregate;
        assert!(!force_spill.apply(&mut plan, &mut arena, None)?);
        assert!(!matches!(
            plan.childrens.as_ref(),
            Childrens::Only(child) if matches!(child.operator, Operator::Sort(_))
        ));

        let (mut unordered, _) = build_distinct_scan_plan(&mut arena);
        let Operator::Aggregate(op) = &mut unordered.operator else {
            unreachable!()
        };
        op.is_distinct = false;
        unordered.physical_option = Some(PhysicalOption::new(
            PlanImpl::HashAggregate,
            SortOption::None,
            RowCountOption::Unknown,
        ));
        assert!(!rule.apply(&mut unordered, &mut arena, None)?);
        assert!(matches!(
            unordered.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::HashAggregate,
                ..
            })
        ));
        Ok(())
    }

    #[cfg(feature = "spill")]
    #[test]
    fn force_spill_distinct_sorts_unordered_input() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let (mut plan, _) = build_distinct_scan_plan(&mut arena);
        let Operator::Aggregate(op) = &mut plan.operator else {
            unreachable!()
        };
        op.force_spill = true;
        let expected_fields = super::groupby_sort_fields(&op.groupby_exprs);
        plan.physical_option = Some(PhysicalOption::new(
            PlanImpl::HashAggregate,
            SortOption::None,
            RowCountOption::Unknown,
        ));

        let rule = ForceSpillAggregate;
        assert!(rule.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(
            plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::StreamDistinct,
                ..
            })
        ));
        let Childrens::Only(sort) = plan.childrens.as_ref() else {
            unreachable!()
        };
        assert!(matches!(
            &sort.operator,
            Operator::Sort(SortOperator { sort_fields }) if sort_fields == &expected_fields
        ));
        assert!(matches!(
            sort.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::Sort,
                ..
            })
        ));
        assert!(matches!(
            sort.childrens.as_ref(),
            Childrens::Only(child) if matches!(child.operator, Operator::TableScan(_))
        ));
        Ok(())
    }

    #[test]
    fn keep_sort_when_order_not_covered() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let c1 = make_sort_field(&mut arena, "c1");
        let c2 = make_sort_field(&mut arena, "c2");
        let mut plan = build_plan(&mut arena, vec![c2.clone()], vec![c1, c2.clone()], 0);
        super::mark_sort_preserving_indexes(&mut plan, &[c2], &arena)?;
        let rule = EliminateRedundantSort;

        assert!(!rule.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(plan.operator, Operator::Sort(_)));
        Ok(())
    }

    #[test]
    fn promote_index_to_remove_sort() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = crate::planner::PlanArena::new(&table_arena);
        let column = arena.alloc_column(ColumnCatalog::new_dummy("c_first".to_string()));
        let sort_field = SortField::new(
            arena.alloc_expression(ScalarExpression::column_expr(column, 0)),
            true,
            false,
        );
        let (mut index_info, _) = build_index_info(&mut arena, vec![sort_field.clone()], 0);
        index_info.lookup = Some(IndexLookup::Static(Range::Scope {
            min: Bound::Unbounded,
            max: Bound::Unbounded,
        }));

        let columns = vec![column];

        let mut scan_plan = LogicalPlan::new(
            Operator::TableScan(TableScanOperator {
                table_id: 0,
                deserializers: crate::storage::deserializers_for_test(columns),
                limit: (None, None),
                index_infos: vec![index_info],
                with_pk: false,
                predicate: None,
            }),
            Childrens::None,
        );
        if let Operator::TableScan(scan_op) = &scan_plan.operator {
            let index_info = scan_op.index_infos[0].clone();
            scan_plan.physical_option = Some(PhysicalOption::new(
                PlanImpl::IndexScan(Box::new(index_info.clone())),
                index_info.sort_option,
                RowCountOption::Unknown,
            ));
        }

        let mut filter = LogicalPlan::new(
            Operator::Filter(FilterOperator {
                predicate: arena
                    .alloc_expression(ScalarExpression::Constant(DataValue::Boolean(true))),
                is_optimized: false,
                having: false,
            }),
            Childrens::Only(Box::new(scan_plan)),
        );
        filter.physical_option = Some(PhysicalOption::new(
            PlanImpl::Filter,
            SortOption::Follow,
            RowCountOption::Unknown,
        ));

        let mut plan = LogicalPlan::new(
            Operator::Sort(SortOperator {
                sort_fields: vec![sort_field],
            }),
            Childrens::Only(Box::new(filter)),
        );

        let sort_fields = match &plan.operator {
            Operator::Sort(sort_op) => sort_op.sort_fields.clone(),
            _ => unreachable!("expected sort operator"),
        };
        super::mark_sort_preserving_indexes(&mut plan, &sort_fields, &arena)?;
        let rule = EliminateRedundantSort;
        assert!(rule.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(plan.operator, Operator::Filter(_)));

        let table_plan = plan.childrens.pop_only();
        assert!(matches!(
            table_plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::IndexScan(_),
                ..
            })
        ));
        Ok(())
    }

    const ASC: AggOrder = AggOrder {
        asc: true,
        nulls_first: false,
    };
    const DESC: AggOrder = AggOrder {
        asc: false,
        nulls_first: false,
    };

    fn dummy_column(arena: &mut PlanArena, name: &str) -> ColumnRef {
        arena.alloc_column(ColumnCatalog::new_dummy(name.to_string()))
    }

    fn column_of(arena: &mut PlanArena, column: ColumnRef, position: usize) -> ExprRef {
        arena.alloc_expression(ScalarExpression::column_expr(column, position))
    }

    /// `group_concat(value ORDER BY order_keys)`, or `count(value)` without order keys.
    fn agg_call(
        arena: &mut PlanArena,
        value: ExprRef,
        order_keys: &[(ExprRef, AggOrder)],
    ) -> ExprRef {
        let (kind, ty) = if order_keys.is_empty() {
            (AggKind::Count, LogicalType::Bigint)
        } else {
            (
                AggKind::GroupConcat,
                LogicalType::Varchar(None, crate::types::CharLengthUnits::Characters),
            )
        };
        arena.alloc_expression(ScalarExpression::AggCall {
            distinct: false,
            kind,
            args: std::iter::once(value)
                .chain(order_keys.iter().map(|(order_key, _)| *order_key))
                .collect(),
            order_by: order_keys.iter().map(|(_, order)| *order).collect(),
            ty,
        })
    }

    fn aggregate_plan(
        agg_calls: Vec<ExprRef>,
        groupby_exprs: Vec<ExprRef>,
        implementation: PlanImpl,
    ) -> LogicalPlan {
        let input = LogicalPlan::new(Operator::Dummy, Childrens::None);
        aggregate_over(input, agg_calls, groupby_exprs, implementation)
    }

    fn aggregate_over(
        input: LogicalPlan,
        agg_calls: Vec<ExprRef>,
        groupby_exprs: Vec<ExprRef>,
        implementation: PlanImpl,
    ) -> LogicalPlan {
        let mut plan = LogicalPlan::new(
            Operator::Aggregate(AggregateOperator {
                groupby_exprs,
                agg_calls,
                is_distinct: false,
                force_spill: false,
            }),
            Childrens::Only(Box::new(input)),
        );
        plan.physical_option = Some(PhysicalOption::new(
            implementation,
            SortOption::None,
            RowCountOption::Unknown,
        ));
        plan
    }

    fn agg_order<'a>(
        arena: &'a PlanArena<'_>,
        agg_call: ExprRef,
    ) -> (&'a [ExprRef], &'a [AggOrder]) {
        let ScalarExpression::AggCall { args, order_by, .. } = arena.expression(agg_call) else {
            unreachable!()
        };
        (args, order_by)
    }

    fn sort_child(plan: &LogicalPlan) -> Option<&SortOperator> {
        match plan.childrens.as_ref() {
            Childrens::Only(child) => match &child.operator {
                Operator::Sort(sort) => Some(sort),
                _ => None,
            },
            _ => None,
        }
    }

    #[test]
    fn push_aggregate_order_sorts_by_groups_then_order_keys() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let g = column_expr(&mut arena, "g", 0);
        let x = column_expr(&mut arena, "x", 1);
        let k = dummy_column(&mut arena, "k");
        let (k_1, k_2) = (column_of(&mut arena, k, 2), column_of(&mut arena, k, 2));
        // Separately bound order keys over the same column are the same order.
        let ordered_1 = agg_call(&mut arena, x, &[(k_1, DESC)]);
        let ordered_2 = agg_call(&mut arena, g, &[(k_2, DESC)]);
        let unordered = agg_call(&mut arena, x, &[]);
        let mut plan = aggregate_plan(
            vec![ordered_1, unordered, ordered_2],
            vec![g],
            PlanImpl::HashAggregate,
        );

        assert!(PushAggregateOrder.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(
            plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::StreamAggregate,
                ..
            })
        ));
        let sort = sort_child(&plan).expect("aggregate input is sorted");
        assert_eq!(
            sort.sort_fields,
            vec![
                SortField::new(g, true, false),
                SortField::new(k_1, false, false)
            ]
        );
        let Childrens::Only(sort_plan) = plan.childrens.as_ref() else {
            unreachable!()
        };
        assert!(matches!(
            sort_plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::Sort,
                ..
            })
        ));
        // The aggregates read their input in order, so they drop their order keys.
        assert_eq!(agg_order(&arena, ordered_1), (&[x][..], &[][..]));
        assert_eq!(agg_order(&arena, ordered_2), (&[g][..], &[][..]));
        assert_eq!(agg_order(&arena, unordered), (&[x][..], &[][..]));

        assert!(!PushAggregateOrder.apply(&mut plan, &mut arena, None)?);
        Ok(())
    }

    #[test]
    fn push_aggregate_order_keeps_simple_aggregate() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let x = column_expr(&mut arena, "x", 0);
        let k = column_expr(&mut arena, "k", 1);
        let ordered = agg_call(&mut arena, x, &[(k, ASC)]);
        let mut plan = aggregate_plan(vec![ordered], vec![], PlanImpl::SimpleAggregate);

        assert!(PushAggregateOrder.apply(&mut plan, &mut arena, None)?);
        assert!(matches!(
            plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::SimpleAggregate,
                ..
            })
        ));
        assert_eq!(
            sort_child(&plan).map(|sort| &sort.sort_fields),
            Some(&vec![SortField::new(k, true, false)])
        );
        assert_eq!(agg_order(&arena, ordered), (&[x][..], &[][..]));
        Ok(())
    }

    #[test]
    fn push_aggregate_order_skips_different_orders() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let g = column_expr(&mut arena, "g", 0);
        let x = column_expr(&mut arena, "x", 1);
        let k = column_expr(&mut arena, "k", 2);
        let j = column_expr(&mut arena, "j", 3);
        let asc = agg_call(&mut arena, x, &[(k, ASC)]);
        let desc = agg_call(&mut arena, x, &[(k, DESC)]);
        let other_key = agg_call(&mut arena, x, &[(j, ASC)]);
        let longer = agg_call(&mut arena, x, &[(k, ASC), (j, ASC)]);

        for agg_calls in [vec![asc, desc], vec![asc, other_key], vec![asc, longer]] {
            let mut plan = aggregate_plan(agg_calls, vec![g], PlanImpl::HashAggregate);
            assert!(!PushAggregateOrder.apply(&mut plan, &mut arena, None)?);
            assert!(sort_child(&plan).is_none());
            assert!(matches!(
                plan.physical_option,
                Some(PhysicalOption {
                    plan: PlanImpl::HashAggregate,
                    ..
                })
            ));
        }
        // Each keeps its own order keys, to sort in its accumulator.
        assert_eq!(agg_order(&arena, asc), (&[x, k][..], &[ASC][..]));
        assert_eq!(agg_order(&arena, longer), (&[x, k, j][..], &[ASC, ASC][..]));
        Ok(())
    }

    #[test]
    fn push_aggregate_order_reuses_ordered_input() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let g = column_expr(&mut arena, "g", 0);
        let x = column_expr(&mut arena, "x", 1);
        let k = column_expr(&mut arena, "k", 2);
        let ordered = agg_call(&mut arena, x, &[(k, DESC)]);
        let mut input = LogicalPlan::new(Operator::Dummy, Childrens::None);
        input.physical_option = Some(PhysicalOption::new(
            PlanImpl::Dummy,
            SortOption::OrderBy {
                fields: vec![
                    SortField::new(g, true, false),
                    SortField::new(k, false, false),
                ],
                ignore_prefix_len: 0,
            },
            RowCountOption::Unknown,
        ));
        let mut plan = aggregate_over(input, vec![ordered], vec![g], PlanImpl::HashAggregate);

        assert!(PushAggregateOrder.apply(&mut plan, &mut arena, None)?);
        // The input already comes in that order, so no Sort is added.
        assert!(matches!(
            plan.childrens.as_ref(),
            Childrens::Only(child) if matches!(child.operator, Operator::Dummy)
        ));
        assert!(matches!(
            plan.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::StreamAggregate,
                ..
            })
        ));
        assert_eq!(agg_order(&arena, ordered), (&[x][..], &[][..]));
        Ok(())
    }

    #[test]
    fn push_aggregate_order_merges_into_sort_below() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let g = column_expr(&mut arena, "g", 0);
        let x = column_expr(&mut arena, "x", 1);
        let k = column_expr(&mut arena, "k", 2);
        let ordered = agg_call(&mut arena, x, &[(k, DESC)]);
        let below = vec![SortField::new(x, true, false)];
        let mut input = LogicalPlan::new(
            Operator::Sort(SortOperator {
                sort_fields: below.clone(),
            }),
            Childrens::Only(Box::new(LogicalPlan::new(Operator::Dummy, Childrens::None))),
        );
        input.physical_option = Some(PhysicalOption::new(
            PlanImpl::Sort,
            SortOption::OrderBy {
                fields: below,
                ignore_prefix_len: 0,
            },
            RowCountOption::Follow,
        ));
        let mut plan = aggregate_over(input, vec![ordered], vec![g], PlanImpl::HashAggregate);

        assert!(PushAggregateOrder.apply(&mut plan, &mut arena, None)?);
        let expected = vec![
            SortField::new(g, true, false),
            SortField::new(k, false, false),
        ];
        assert_eq!(
            sort_child(&plan).map(|sort| &sort.sort_fields),
            Some(&expected)
        );
        let Childrens::Only(sort) = plan.childrens.as_ref() else {
            unreachable!()
        };
        // The Sort below takes the order instead of a second Sort going on top of it.
        assert!(matches!(
            sort.childrens.as_ref(),
            Childrens::Only(child) if matches!(child.operator, Operator::Dummy)
        ));
        assert!(matches!(
            &sort.physical_option,
            Some(PhysicalOption {
                plan: PlanImpl::Sort,
                sort_option: SortOption::OrderBy { fields, .. },
                ..
            }) if fields == &expected
        ));
        Ok(())
    }

    #[test]
    fn push_aggregate_order_needs_an_ordered_aggregate() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let g = column_expr(&mut arena, "g", 0);
        let x = column_expr(&mut arena, "x", 1);
        let unordered = agg_call(&mut arena, x, &[]);
        let mut plan = aggregate_plan(vec![unordered], vec![g], PlanImpl::HashAggregate);

        assert!(!PushAggregateOrder.apply(&mut plan, &mut arena, None)?);
        assert!(sort_child(&plan).is_none());
        Ok(())
    }
}
// GRCOV_EXCL_STOP
