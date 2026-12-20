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
use crate::expression::range_detacher::{DetachedPredicate, Range, RangeDetacher};
use crate::expression::visitor_mut::{ExprVisitorMut, PositionShift};
use crate::expression::{BinaryOperator, ScalarExpression};
use crate::optimizer::core::rule::NormalizationRule;
use crate::optimizer::core::statistics_meta::StatisticMetaLoader;
use crate::optimizer::plan_utils::{predicate_scan_mut, replace_with_only_child, wrap_child_with};
use crate::planner::operator::filter::FilterOperator;
use crate::planner::operator::join::extract_join_keys;
use crate::planner::operator::join::{JoinCondition, JoinType};
use crate::planner::operator::{Operator, SortOption};
use crate::planner::{Childrens, ExprRef, LogicalPlan, MetaArena, PlanArena};
use crate::types::index::{IndexInfo, IndexLookup, IndexMeta, IndexMetaRef};
use crate::types::LogicalType;
use std::mem;
use std::ops::Bound;

const EMPTY_SCHEMA: [crate::catalog::ColumnRef; 0] = [];
type ClassifiedJoinFilters = (Option<ExprRef>, Option<ExprRef>, Option<ExprRef>, usize);

fn split_conjunctive_predicates(
    expr: ExprRef,
    arena: &mut PlanArena<'_>,
    f: &mut impl FnMut(ExprRef, &mut PlanArena<'_>) -> Result<(), DatabaseError>,
) -> Result<(), DatabaseError> {
    match arena.expression(expr) {
        ScalarExpression::Binary {
            op: BinaryOperator::And,
            left_expr,
            right_expr,
            ..
        } => {
            let (left_expr, right_expr) = (*left_expr, *right_expr);
            split_conjunctive_predicates(left_expr, arena, f)?;
            split_conjunctive_predicates(right_expr, arena, f)
        }
        _ => f(expr, arena),
    }
}

fn classify_join_filters(
    predicate: ExprRef,
    childrens: &mut Childrens,
    arena: &mut crate::planner::PlanArena,
) -> Result<ClassifiedJoinFilters, DatabaseError> {
    let (left_columns, right_columns): (
        &[crate::catalog::ColumnRef],
        &[crate::catalog::ColumnRef],
    ) = match childrens {
        Childrens::Only(left) => (left.output_schema(arena), &EMPTY_SCHEMA),
        Childrens::Twins { left, right } => (left.output_schema(arena), right.output_schema(arena)),
        Childrens::None => (&EMPTY_SCHEMA, &EMPTY_SCHEMA),
    };
    let left_len = left_columns.len();
    let append_filter = |slot: &mut Option<ExprRef>, expr, arena: &mut PlanArena<'_>| {
        *slot = Some(match slot.take() {
            Some(current) => arena.alloc_expression(ScalarExpression::Binary {
                op: BinaryOperator::And,
                left_expr: current,
                right_expr: expr,
                evaluator: None,
                ty: LogicalType::Boolean,
            }),
            None => expr,
        });
    };
    let mut left_filter = None;
    let mut right_filter = None;
    let mut common_filter = None;
    split_conjunctive_predicates(predicate, arena, &mut |expr, arena| {
        let (mut left, mut right) = (true, true);
        expr.all_referenced_columns(arena, |_, column, position| {
            let side_holds = |columns: &[ColumnRef], position: Option<usize>| {
                position.and_then(|position| columns.get(position)) == Some(column)
                    || columns.contains(column)
            };
            left = left && side_holds(left_columns, Some(position));
            right = right && side_holds(right_columns, position.checked_sub(left_len));
            left || right
        })?;
        if left {
            append_filter(&mut left_filter, expr, arena);
        } else if right {
            append_filter(&mut right_filter, expr, arena);
        } else {
            append_filter(&mut common_filter, expr, arena);
        }
        Ok(())
    })?;
    Ok((left_filter, right_filter, common_filter, left_len))
}

/// reduce filters into a filter, and then build a new LogicalFilter node with input child.
/// if filters is empty, return the input child.
fn reduce_filters(
    filters: impl IntoIterator<Item = ExprRef>,
    having: bool,
    arena: &mut PlanArena<'_>,
) -> Option<FilterOperator> {
    filters
        .into_iter()
        .reduce(|a, b| {
            arena.alloc_expression(ScalarExpression::Binary {
                op: BinaryOperator::And,
                left_expr: a,
                right_expr: b,
                evaluator: None,
                ty: LogicalType::Boolean,
            })
        })
        .map(|f| FilterOperator {
            predicate: f,
            is_optimized: false,
            having,
        })
}

/// Comments copied from Spark Catalyst PushPredicateThroughJoin
///
/// Pushes down `Filter` operators where the `condition` can be
/// evaluated using only the attributes of the left or right side of a join.  Other
/// `Filter` conditions are moved into the `condition` of the `Join`.
///
/// And also pushes down the join filter, where the `condition` can be evaluated using only the
/// attributes of the left or right side of sub query when applicable.
pub struct PushPredicateThroughJoin;

impl NormalizationRule for PushPredicateThroughJoin {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        let Operator::Filter(filter_op) = &plan.operator else {
            return Ok(false);
        };
        let (predicate, having) = (filter_op.predicate, filter_op.having);
        let Childrens::Only(join_plan) = plan.childrens.as_mut() else {
            return Ok(false);
        };
        let Some((mut applied, common)) = push_through_join(join_plan, predicate, having, arena)?
        else {
            return Ok(false);
        };
        match common {
            Some(common) => {
                plan.operator = Operator::Filter(filter(common, having));
                applied = true;
            }
            None if applied => {
                applied |= replace_with_only_child(plan);
            }
            None => {}
        }
        Ok(applied)
    }
}

fn filter(predicate: ExprRef, having: bool) -> FilterOperator {
    FilterOperator {
        predicate,
        is_optimized: false,
        having,
    }
}

fn push_through_join(
    join_plan: &mut LogicalPlan,
    predicate: ExprRef,
    having: bool,
    arena: &mut PlanArena,
) -> Result<Option<(bool, Option<ExprRef>)>, DatabaseError> {
    let join_type = match &join_plan.operator {
        Operator::Join(op) => op.join_type,
        _ => return Ok(None),
    };
    if !matches!(
        join_type,
        JoinType::Inner | JoinType::Cross | JoinType::LeftOuter | JoinType::RightOuter
    ) {
        return Ok(None);
    }
    let mut applied = false;

    let (left_filter, mut right_filter, mut common_filter, left_len) =
        classify_join_filters(predicate, join_plan.childrens.as_mut(), arena)?;

    if join_type == JoinType::Cross {
        if let Some(predicate) = common_filter {
            let Childrens::Twins { left, right } = join_plan.childrens.as_mut() else {
                return Ok(None);
            };
            let left_schema = left.output_schema(arena).clone();
            let right_schema = right.output_schema(arena).clone();
            let mut keys = Vec::new();
            let mut residual = Vec::new();
            extract_join_keys(
                predicate,
                &mut keys,
                &mut residual,
                &left_schema,
                &right_schema,
                arena,
            )?;
            if !keys.is_empty() {
                for (_, right) in &mut keys {
                    // WHERE uses joined positions; join keys use each input's local positions.
                    *right = right.clone_expression(arena)?;
                    PositionShift {
                        delta: -(left_len as isize),
                    }
                    .visit(right, arena)?;
                }
                if let Operator::Join(op) = &mut join_plan.operator {
                    op.join_type = JoinType::Inner;
                    op.on = JoinCondition::On {
                        on: keys,
                        filter: None,
                    };
                }
                common_filter = reduce_filters(residual, having, arena).map(|op| op.predicate);
                applied = true;
            }
        }
    }

    if let Some(expr) = &mut right_filter {
        if matches!(
            join_type,
            JoinType::Inner | JoinType::Cross | JoinType::RightOuter
        ) {
            PositionShift {
                delta: -(left_len as isize),
            }
            .visit(expr, arena)?;
        }
    }
    let (left, right, common) = match join_type {
        JoinType::Inner | JoinType::Cross => (left_filter, right_filter, common_filter),
        JoinType::LeftOuter => (
            left_filter,
            None,
            reduce_filters(common_filter.into_iter().chain(right_filter), having, arena)
                .map(|op| op.predicate),
        ),
        JoinType::RightOuter => (
            None,
            right_filter,
            reduce_filters(common_filter.into_iter().chain(left_filter), having, arena)
                .map(|op| op.predicate),
        ),
        _ => unreachable!(),
    };
    if let Some(left) = left {
        applied |= push_into_child(join_plan, 0, left, having, arena)?;
    }
    if let Some(right) = right {
        applied |= push_into_child(join_plan, 1, right, having, arena)?;
    }
    Ok(Some((applied, common)))
}

/// Pushes `predicate` into the `child_idx` input of `join_plan`, through it when it is a join.
fn push_into_child(
    join_plan: &mut LogicalPlan,
    child_idx: usize,
    predicate: ExprRef,
    having: bool,
    arena: &mut PlanArena,
) -> Result<bool, DatabaseError> {
    let Childrens::Twins { left, right } = join_plan.childrens.as_mut() else {
        return Ok(false);
    };
    let child = if child_idx == 0 { left } else { right };
    let remaining = match push_through_join(child, predicate, having, arena)? {
        Some((_, remaining)) => remaining,
        None => Some(predicate),
    };
    if let Some(remaining) = remaining {
        wrap_child_with(
            join_plan,
            child_idx,
            Operator::Filter(filter(remaining, having)),
        );
    }
    Ok(true)
}

pub struct PushPredicateIntoScan;

impl NormalizationRule for PushPredicateIntoScan {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        let LogicalPlan {
            operator,
            childrens,
            ..
        } = plan;
        let filter_op = match operator {
            Operator::Filter(op) => op,
            _ => return Ok(false),
        };
        let Childrens::Only(child) = childrens.as_mut() else {
            return Ok(false);
        };
        let Some((scan_op, _)) = predicate_scan_mut(child, arena) else {
            return Ok(false);
        };
        // Every residual must come from this filter for the scan to take it as its predicate.
        let fresh = scan_op.index_infos.iter().all(|info| info.lookup.is_none());

        let mut changed = false;
        for IndexInfo {
            meta,
            lookup,
            residual_predicate,
            covered,
            cover_mapping,
            sort_option,
            sort_elimination_hint: _,
            stream_aggregate_hint: _,
        } in &mut scan_op.index_infos
        {
            if lookup.is_some() {
                continue;
            }
            let index = arena.index(*meta);
            let has_prefix = index.has_prefix();
            let sort_skip = match sort_option {
                SortOption::OrderBy {
                    ignore_prefix_len, ..
                } => Some(ignore_prefix_len),
                SortOption::None if has_prefix => None,
                _ => return Err(DatabaseError::InvalidIndex),
            };
            // Uniqueness does not determine key width: UNIQUE indexes can be composite too.
            let detached = if index.columns.len() > 1 {
                let (detached, leading_eq_columns) =
                    Self::composite_range(filter_op, *meta, arena)?;
                if let Some(sort_skip) = sort_skip {
                    *sort_skip = leading_eq_columns;
                }
                detached
            } else {
                RangeDetacher::for_index(*meta, 0, arena).detach(filter_op.predicate)?
            };
            let Some(detached) = detached else {
                *lookup = None;
                *residual_predicate = None;
                continue;
            };
            // Different full values can map to the same prefix. Only a single equality
            // lookup can be used here without widening ranges or deduplicating candidates.
            if has_prefix && !matches!(detached.range, Range::Eq(_)) {
                continue;
            }
            changed = true;

            *lookup = Some(IndexLookup::Static(detached.range));
            *residual_predicate = if has_prefix {
                Some(filter_op.predicate)
            } else {
                detached.residual
            };
            let columns = scan_op
                .deserializers
                .read_columns()
                .map(|column| column.column);
            (*covered, *cover_mapping) = match index_covering(columns, *meta, arena) {
                Some(mapping) => (true, mapping),
                None => (false, None),
            };
        }

        let (predicate, having) = (filter_op.predicate, filter_op.having);
        if let Operator::TableScan(scan_op) = &mut child.operator {
            if fresh && !having {
                scan_op.predicate = Some(predicate);
                return Ok(replace_with_only_child(plan));
            }
        }
        Ok(changed)
    }
}

/// Index-only read layout when `index` holds every scanned column: a scan-to-index slot
/// mapping when their orders differ. Slots after the index columns are primary key fields,
/// which the entry's value holds.
pub(crate) fn index_covering(
    columns: impl Iterator<Item = ColumnRef>,
    index: IndexMetaRef,
    arena: &PlanArena,
) -> Option<Option<Vec<usize>>> {
    let index_meta = arena.index(index);
    if index_meta.has_prefix() {
        return None;
    }
    let mut mapping_slots = Vec::with_capacity(index_meta.columns.len());
    let mut needs_mapping = false;

    for (scan_idx, column) in columns.enumerate() {
        // Not covered once any scanned column is missing from the index.
        let idx = covering_idx(column, index_meta, arena)?;
        mapping_slots.push(idx);
        needs_mapping |= scan_idx != idx || idx >= index_meta.columns.len();
    }

    Some(needs_mapping.then_some(mapping_slots))
}

pub(crate) fn is_index_covers(
    mut columns: impl Iterator<Item = ColumnRef>,
    index: IndexMetaRef,
    arena: &PlanArena,
) -> bool {
    let index_meta = arena.index(index);
    !index_meta.has_prefix()
        && columns.all(|column| covering_idx(column, index_meta, arena).is_some())
}

fn covering_idx(column: ColumnRef, index_meta: &IndexMeta, arena: &PlanArena) -> Option<usize> {
    let id = arena.column(column).id()?;
    if let Some(idx) = index_meta
        .column_ids()
        .position(|column_id| column_id == id)
    {
        return Some(idx);
    }
    let primary_keys = arena.table(index_meta.table_id)?.primary_keys();
    let idx = primary_keys
        .iter()
        .position(|(_, pk)| arena.column(*pk).id() == Some(id))?;
    Some(index_meta.columns.len() + idx)
}

impl PushPredicateIntoScan {
    fn composite_range(
        op: &FilterOperator,
        meta: IndexMetaRef,
        arena: &mut PlanArena<'_>,
    ) -> Result<(Option<DetachedPredicate>, usize), DatabaseError> {
        let column_count = arena.index(meta).columns.len();
        let mut res = None;
        let mut eq_ranges = Vec::with_capacity(column_count);
        let mut apply_column_count = 0;
        let mut residual = Some(op.predicate);

        for position in 0..column_count {
            let Some(predicate) = residual.take() else {
                break;
            };
            let Some(detached) =
                RangeDetacher::for_index(meta, position, arena).detach(predicate)?
            else {
                residual = Some(predicate);
                break;
            };
            residual = detached.residual;

            let range = detached.range;
            apply_column_count += 1;

            if range.only_eq() {
                eq_ranges.push(range);
                continue;
            }
            res = range.combining_eqs(&eq_ranges);
            break;
        }
        let leading_eq_columns = eq_ranges.len();

        if res.is_none() {
            if let Some(range) = eq_ranges.pop() {
                res = range.combining_eqs(&eq_ranges);
            }
        }
        let range = res.map(|range| {
            if range.only_eq() && apply_column_count != column_count {
                fn eq_to_scope(range: Range) -> Range {
                    match range {
                        Range::Eq(value) if value.is_tuple() => Range::Scope {
                            min: Bound::Included(value.clone()),
                            max: Bound::Included(value),
                        },
                        Range::SortedRanges(mut ranges) => {
                            for range in ranges.iter_mut() {
                                let tmp = mem::replace(range, Range::Dummy);
                                *range = eq_to_scope(tmp);
                            }
                            Range::SortedRanges(ranges)
                        }
                        range => range,
                    }
                }
                return eq_to_scope(range);
            }
            range
        });
        Ok((
            range.map(|range| DetachedPredicate { range, residual }),
            leading_eq_columns,
        ))
    }
}

pub struct PushJoinPredicateIntoScan;

impl NormalizationRule for PushJoinPredicateIntoScan {
    fn apply(
        &self,
        plan: &mut LogicalPlan,
        arena: &mut PlanArena,
        _loader: Option<&StatisticMetaLoader<'_>>,
    ) -> Result<bool, DatabaseError> {
        let (join_type, filter_expr) = {
            let Operator::Join(join_op) = &mut plan.operator else {
                return Ok(false);
            };
            if !matches!(
                join_op.join_type,
                JoinType::Inner | JoinType::LeftOuter | JoinType::RightOuter
            ) {
                return Ok(false);
            }
            let JoinCondition::On { filter, .. } = &mut join_op.on else {
                return Ok(false);
            };
            let Some(filter_expr) = filter.take() else {
                return Ok(false);
            };
            (join_op.join_type, filter_expr)
        };

        let (left_filter, mut right_filter, common_filter, left_len) =
            classify_join_filters(filter_expr, plan.childrens.as_mut(), arena)?;

        let (push_left, push_right) = match join_type {
            JoinType::Inner => (true, true),
            JoinType::LeftOuter => (false, true),
            JoinType::RightOuter => (true, false),
            _ => (false, false),
        };

        let mut new_ops = (None, None);
        let left_remain = if push_left {
            if let Some(filter_op) = reduce_filters(left_filter, false, arena) {
                new_ops.0 = Some(Operator::Filter(filter_op));
            }
            None
        } else {
            left_filter
        };

        let right_remain = if push_right {
            if let Some(expr) = &mut right_filter {
                PositionShift {
                    delta: -(left_len as isize),
                }
                .visit(expr, arena)?;
            }
            if let Some(filter_op) = reduce_filters(right_filter, false, arena) {
                new_ops.1 = Some(Operator::Filter(filter_op));
            }
            None
        } else {
            right_filter
        };

        let mut applied = false;
        if let Some(left_op) = new_ops.0 {
            applied |= wrap_child_with(plan, 0, left_op);
        }
        if let Some(right_op) = new_ops.1 {
            applied |= wrap_child_with(plan, 1, right_op);
        }

        let mut join_filter = reduce_filters(
            common_filter
                .into_iter()
                .chain(left_remain)
                .chain(right_remain),
            false,
            arena,
        )
        .map(|op| op.predicate);
        let filter_changed = match &join_filter {
            Some(expr) => expr != &filter_expr,
            None => true,
        };

        if !filter_changed {
            join_filter = Some(filter_expr);
        } else {
            applied = true;
        }

        if let Operator::Join(join_op) = &mut plan.operator {
            match &mut join_op.on {
                JoinCondition::On { filter, .. } => *filter = join_filter,
                JoinCondition::None => {}
            }
        }

        Ok(applied)
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {

    use crate::binder::test::build_t1_table;
    use crate::catalog::{ColumnCatalog, ColumnDesc};
    use crate::errors::DatabaseError;
    use crate::expression::range_detacher::{Range, RangeDetacher};
    use crate::expression::{BinaryOperator, ScalarExpression};
    use crate::optimizer::heuristic::batch::HepBatchStrategy;
    use crate::optimizer::heuristic::optimizer::{
        HepOptimizerPipeline, HepOptimizerPipelineBuilder,
    };
    use crate::optimizer::rule::normalization::NormalizationRuleImpl;
    use crate::planner::operator::filter::FilterOperator;
    use crate::planner::operator::join::{JoinCondition, JoinType};
    use crate::planner::operator::table_scan::TableScanOperator;
    use crate::planner::operator::{Operator, SortOption};
    use crate::planner::{Childrens, ExprRef, LogicalPlan, PlanArena};
    use crate::types::index::{IndexInfo, IndexLookup, IndexMeta, IndexType, IndexedColumn};
    use crate::types::value::DataValue;
    use crate::types::LogicalType;
    use std::collections::Bound;

    fn apply_pipeline(
        plan: LogicalPlan,
        builder: HepOptimizerPipelineBuilder,
        arena: &mut PlanArena,
    ) -> Result<LogicalPlan, DatabaseError> {
        builder.build().instantiate(plan).find_best(None, arena)
    }

    fn build_test_column(
        arena: &mut PlanArena,
        id: crate::types::ColumnId,
        name: &str,
    ) -> Result<crate::catalog::ColumnRef, DatabaseError> {
        let mut column = ColumnCatalog::new(
            name.to_string(),
            false,
            ColumnDesc::new(LogicalType::Integer, None, false, None)?,
        );
        column.set_table(0, id);
        Ok(arena.alloc_column(column))
    }

    fn cmp_predicate(
        arena: &mut PlanArena,
        op: BinaryOperator,
        column: crate::catalog::ColumnRef,
        position: usize,
        value: i32,
    ) -> ExprRef {
        let left_expr = arena.alloc_expression(ScalarExpression::column_expr(column, position));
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

    fn and_predicate(arena: &mut PlanArena, left: ExprRef, right: ExprRef) -> ExprRef {
        arena.alloc_expression(ScalarExpression::Binary {
            op: BinaryOperator::And,
            left_expr: left,
            right_expr: right,
            evaluator: None,
            ty: LogicalType::Boolean,
        })
    }

    #[test]
    async fn single_pass_filter_classification_preserves_reference_semantics(
    ) -> Result<(), DatabaseError> {
        use crate::expression::AliasType;
        use crate::planner::operator::values::ValuesOperator;

        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        let left_column = build_test_column(&mut arena, 1, "left")?;
        let right_column = build_test_column(&mut arena, 2, "right")?;
        let unknown_column = build_test_column(&mut arena, 3, "unknown")?;
        let left = cmp_predicate(&mut arena, BinaryOperator::Eq, left_column, 0, 1);
        let right = cmp_predicate(&mut arena, BinaryOperator::Eq, right_column, 1, 1);
        let unknown = cmp_predicate(&mut arena, BinaryOperator::Eq, unknown_column, 2, 1);
        let common = arena.alloc_expression(ScalarExpression::Binary {
            op: BinaryOperator::Or,
            left_expr: left,
            right_expr: right,
            evaluator: None,
            ty: LogicalType::Boolean,
        });
        let constant = arena.alloc_expression(ScalarExpression::Constant(DataValue::Boolean(true)));
        let alias = arena.alloc_expression(ScalarExpression::Alias {
            expr: right,
            alias: AliasType::Column(left_column),
        });
        for right_columns in [vec![right_column], vec![left_column, right_column]] {
            let mut children = Childrens::Twins {
                left: Box::new(LogicalPlan::new(
                    Operator::Values(ValuesOperator::new(Vec::new(), 0, vec![left_column])),
                    Childrens::None,
                )),
                right: Box::new(LogicalPlan::new(
                    Operator::Values(ValuesOperator::new(Vec::new(), 0, right_columns.clone())),
                    Childrens::None,
                )),
            };
            for expr in [left, right, unknown, common, constant, alias] {
                let expected = if expr
                    .all_referenced_columns(&arena, |_, column, _| *column == left_column)?
                {
                    (Some(expr), None, None, 1)
                } else if expr
                    .all_referenced_columns(&arena, |_, column, _| right_columns.contains(column))?
                {
                    (None, Some(expr), None, 1)
                } else {
                    (None, None, Some(expr), 1)
                };
                assert_eq!(
                    super::classify_join_filters(expr, &mut children, &mut arena)?,
                    expected
                );
            }
        }
        Ok(())
    }

    #[test]
    async fn test_push_predicate_into_scan() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        // 1 - c2 < 0 => c2 > 1, directly and through scalar initialization.
        for (sql, through_init) in [
            ("select * from t1 where -(1 - c2) > 0", false),
            (
                "select * from t1 where -(1 - c2) > 0 and c1 = (select 1)",
                true,
            ),
        ] {
            let plan = table_state.plan_with_arena(sql, &mut arena)?;
            let best_plan = apply_pipeline(
                plan,
                HepOptimizerPipeline::builder()
                    .before_batch(
                        "simplify_filter",
                        HepBatchStrategy::once_topdown(),
                        &[NormalizationRuleImpl::SimplifyFilter],
                    )
                    .before_batch(
                        "test_push_predicate_into_scan",
                        HepBatchStrategy::once_topdown(),
                        &[NormalizationRuleImpl::PushPredicateIntoScan],
                    ),
                &mut arena,
            )?;

            // The filter becomes the scan's predicate unless initialization separates them.
            let mut scan = best_plan.childrens.pop_only();
            if through_init {
                scan = scan.childrens.pop_only();
                assert!(matches!(scan.operator, Operator::ScalarQueryInit(_)));
                scan = scan.childrens.pop_twins().0;
            }
            let Operator::TableScan(op) = &scan.operator else {
                panic!("expected table scan")
            };
            assert_eq!(
                op.index_infos[0].lookup,
                Some(IndexLookup::Static(Range::Scope {
                    min: Bound::Excluded(DataValue::Int32(1).into()),
                    max: Bound::Unbounded,
                }))
            );
        }

        Ok(())
    }

    #[test]
    async fn test_unique_composite_index_uses_tuple_ranges() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        let c1 = build_test_column(&mut arena, 1, "c1")?;
        let c2 = build_test_column(&mut arena, 2, "c2")?;
        let meta = arena.alloc_index(IndexMeta {
            id: 0,
            columns: vec![
                IndexedColumn { id: 1, position: 0 },
                IndexedColumn { id: 2, position: 1 },
            ],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into(); 2],
            name: "unique_c1_c2".to_string(),
            ty: IndexType::Unique,
        });
        let first_eq = cmp_predicate(&mut arena, BinaryOperator::Eq, c1, 0, 2);
        let second_eq = cmp_predicate(&mut arena, BinaryOperator::Eq, c2, 1, 3);
        let full_eq = and_predicate(&mut arena, first_eq, second_eq);
        let first_range = cmp_predicate(&mut arena, BinaryOperator::GtEq, c1, 0, 2);
        for (predicate, expected, prefix_len) in [
            (
                first_range,
                Range::Scope {
                    min: Bound::Included(DataValue::Tuple(vec![DataValue::Int32(2)]).into()),
                    max: Bound::Unbounded,
                },
                0,
            ),
            (
                first_eq,
                Range::Scope {
                    min: Bound::Included(DataValue::Tuple(vec![DataValue::Int32(2)]).into()),
                    max: Bound::Included(DataValue::Tuple(vec![DataValue::Int32(2)]).into()),
                },
                1,
            ),
            (
                full_eq,
                Range::Eq(DataValue::Tuple(vec![DataValue::Int32(2), DataValue::Int32(3)]).into()),
                2,
            ),
        ] {
            let scan = LogicalPlan::new(
                Operator::TableScan(TableScanOperator {
                    table_id: 0,
                    deserializers: crate::storage::deserializers_for_test(vec![c1, c2]),
                    limit: (None, None),
                    index_infos: vec![IndexInfo {
                        meta,
                        sort_option: SortOption::OrderBy {
                            fields: vec![],
                            ignore_prefix_len: 0,
                        },
                        lookup: None,
                        residual_predicate: None,
                        covered: false,
                        cover_mapping: None,
                        sort_elimination_hint: None,
                        stream_aggregate_hint: None,
                    }],
                    with_pk: false,
                    predicate: None,
                }),
                Childrens::None,
            );
            let plan = apply_pipeline(
                FilterOperator::build(predicate, scan, false),
                HepOptimizerPipeline::builder().before_batch(
                    "unique_composite_range",
                    HepBatchStrategy::fix_point_topdown(1),
                    &[NormalizationRuleImpl::PushPredicateIntoScan],
                ),
                &mut arena,
            )?;
            let Operator::TableScan(op) = plan.operator else {
                unreachable!()
            };
            assert_eq!(
                op.index_infos[0].lookup,
                Some(IndexLookup::Static(expected))
            );
            assert_eq!(op.index_infos[0].residual_predicate, None);
            assert!(matches!(op.index_infos[0].sort_option,
                SortOption::OrderBy { ignore_prefix_len, .. } if ignore_prefix_len == prefix_len));
            assert_eq!(arena.index(meta).ty, IndexType::Unique);
        }
        Ok(())
    }

    #[test]
    fn test_composite_range_consumes_prefix_equalities_continuously() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let c1 = build_test_column(&mut arena, 1, "c1")?;
        let c2 = build_test_column(&mut arena, 2, "c2")?;
        let c3 = build_test_column(&mut arena, 3, "c3")?;
        let c4 = build_test_column(&mut arena, 4, "c4")?;
        let index_meta = arena.alloc_index(IndexMeta {
            id: 0,
            columns: vec![
                IndexedColumn { id: 1, position: 0 },
                IndexedColumn { id: 2, position: 1 },
                IndexedColumn { id: 3, position: 2 },
            ],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into(); 3],
            name: "idx_c1_c2_c3".to_string(),
            ty: IndexType::Composite,
        });
        let c1_eq = cmp_predicate(&mut arena, BinaryOperator::Eq, c1, 0, 1);
        let c2_eq = cmp_predicate(&mut arena, BinaryOperator::Eq, c2, 1, 2);
        let c3_eq = cmp_predicate(&mut arena, BinaryOperator::Eq, c3, 2, 3);
        let c4_eq = cmp_predicate(&mut arena, BinaryOperator::Eq, c4, 3, 4);
        let left = and_predicate(&mut arena, c1_eq, c2_eq);
        let right = and_predicate(&mut arena, c3_eq, c4_eq);
        let predicate = and_predicate(&mut arena, left, right);
        let filter = FilterOperator {
            predicate,
            is_optimized: false,
            having: false,
        };
        let (detached, leading_eq_columns) =
            super::PushPredicateIntoScan::composite_range(&filter, index_meta, &mut arena)?;
        let detached = detached.expect("composite prefix should be consumed");

        assert_eq!(leading_eq_columns, 3);
        assert_eq!(
            detached.range,
            Range::Eq(
                DataValue::Tuple(vec![
                    DataValue::Int32(1),
                    DataValue::Int32(2),
                    DataValue::Int32(3),
                ],)
                .into()
            )
        );
        let residual = detached.residual.expect("c4 predicate should remain");
        let residual_detached = RangeDetacher::new(0, &4, &mut arena)
            .detach(residual)?
            .expect("residual should be the c4 predicate");
        assert_eq!(
            residual_detached.range,
            Range::Eq(DataValue::Int32(4).into())
        );
        assert_eq!(residual_detached.residual, None);

        Ok(())
    }

    #[test]
    fn test_composite_range_stops_consuming_after_first_non_equality() -> Result<(), DatabaseError>
    {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let c1 = build_test_column(&mut arena, 1, "c1")?;
        let c2 = build_test_column(&mut arena, 2, "c2")?;
        let c3 = build_test_column(&mut arena, 3, "c3")?;
        let index_meta = arena.alloc_index(IndexMeta {
            id: 0,
            columns: vec![
                IndexedColumn { id: 1, position: 0 },
                IndexedColumn { id: 2, position: 1 },
                IndexedColumn { id: 3, position: 2 },
            ],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into(); 3],
            name: "idx_c1_c2_c3".to_string(),
            ty: IndexType::Composite,
        });
        let c1_eq = cmp_predicate(&mut arena, BinaryOperator::Eq, c1, 0, 1);
        let c2_gt = cmp_predicate(&mut arena, BinaryOperator::Gt, c2, 1, 2);
        let c3_eq = cmp_predicate(&mut arena, BinaryOperator::Eq, c3, 2, 3);
        let prefix = and_predicate(&mut arena, c1_eq, c2_gt);
        let predicate = and_predicate(&mut arena, prefix, c3_eq);
        let filter = FilterOperator {
            predicate,
            is_optimized: false,
            having: false,
        };
        let (detached, leading_eq_columns) =
            super::PushPredicateIntoScan::composite_range(&filter, index_meta, &mut arena)?;
        let detached = detached.expect("composite prefix should be consumed");

        assert_eq!(leading_eq_columns, 1);
        assert_eq!(
            detached.range,
            Range::Scope {
                min: Bound::Excluded(
                    DataValue::Tuple(vec![DataValue::Int32(1), DataValue::Int32(2)],).into()
                ),
                max: Bound::Included(DataValue::Tuple(vec![DataValue::Int32(1)]).into()),
            }
        );
        let residual = detached.residual.expect("c3 predicate should remain");
        let residual_detached = RangeDetacher::new(0, &3, &mut arena)
            .detach(residual)?
            .expect("residual should be the c3 predicate");
        assert_eq!(
            residual_detached.range,
            Range::Eq(DataValue::Int32(3).into())
        );
        assert_eq!(residual_detached.residual, None);

        Ok(())
    }

    #[test]
    fn test_cover_mapping_matches_scan_order() -> Result<(), DatabaseError> {
        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let c1_id = 1;
        let c2_id = 2;
        let c3_id = 3;

        let mut c1 = ColumnCatalog::new(
            "c1".to_string(),
            false,
            ColumnDesc::new(LogicalType::Integer, Some(0), false, None)?,
        );
        c1.set_table(0, c1_id);
        let c1_ref = arena.alloc_column(c1);

        let mut c2 = ColumnCatalog::new(
            "c2".to_string(),
            false,
            ColumnDesc::new(LogicalType::Integer, None, false, None)?,
        );
        c2.set_table(0, c2_id);
        let c2_ref = arena.alloc_column(c2);

        let mut c3 = ColumnCatalog::new(
            "c3".to_string(),
            false,
            ColumnDesc::new(LogicalType::Integer, None, false, None)?,
        );
        c3.set_table(0, c3_id);

        let columns = vec![c1_ref, c2_ref];

        let index_meta_reordered = arena.alloc_index(IndexMeta {
            id: 0,
            columns: vec![
                IndexedColumn {
                    id: c2_id,
                    position: 1,
                },
                IndexedColumn {
                    id: c3_id,
                    position: 2,
                },
                IndexedColumn {
                    id: c1_id,
                    position: 0,
                },
            ],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into(); 3],
            name: "idx_c2_c3_c1".to_string(),
            ty: IndexType::Composite,
        });
        let index_meta_aligned = arena.alloc_index(IndexMeta {
            id: 1,
            columns: vec![
                IndexedColumn {
                    id: c1_id,
                    position: 0,
                },
                IndexedColumn {
                    id: c2_id,
                    position: 1,
                },
            ],
            table_id: 0,
            pk_ty: LogicalType::Integer,
            value_ty: vec![LogicalType::Integer.into(); 2],
            name: "idx_c1_c2".to_string(),
            ty: IndexType::Composite,
        });

        let scan_plan = LogicalPlan::new(
            Operator::TableScan(TableScanOperator {
                table_id: 0,
                deserializers: crate::storage::deserializers_for_test(columns),
                limit: (None, None),
                index_infos: vec![
                    IndexInfo {
                        meta: index_meta_reordered,
                        sort_option: SortOption::OrderBy {
                            fields: vec![],
                            ignore_prefix_len: 0,
                        },
                        lookup: None,
                        residual_predicate: None,
                        covered: false,
                        cover_mapping: None,
                        sort_elimination_hint: None,
                        stream_aggregate_hint: None,
                    },
                    IndexInfo {
                        meta: index_meta_aligned,
                        sort_option: SortOption::OrderBy {
                            fields: vec![],
                            ignore_prefix_len: 0,
                        },
                        lookup: None,
                        residual_predicate: None,
                        covered: false,
                        cover_mapping: None,
                        sort_elimination_hint: None,
                        stream_aggregate_hint: None,
                    },
                ],
                with_pk: false,
                predicate: None,
            }),
            Childrens::None,
        );

        let c1_gt = cmp_predicate(&mut arena, BinaryOperator::Gt, c1_ref, 0, 0);
        let c2_gt = cmp_predicate(&mut arena, BinaryOperator::Gt, c2_ref, 1, 0);
        let predicate = and_predicate(&mut arena, c1_gt, c2_gt);

        let filter_plan = LogicalPlan::new(
            Operator::Filter(FilterOperator {
                predicate,
                is_optimized: false,
                having: false,
            }),
            Childrens::Only(Box::new(scan_plan)),
        );

        let best_plan = apply_pipeline(
            filter_plan,
            HepOptimizerPipeline::builder().before_batch(
                "push_cover_mapping",
                HepBatchStrategy::once_topdown(),
                &[NormalizationRuleImpl::PushPredicateIntoScan],
            ),
            &mut arena,
        )?;

        if let Operator::TableScan(op) = &best_plan.operator {
            let index_infos = &op.index_infos;
            assert_eq!(index_infos.len(), 2);

            // verify the first index (reordered scan columns) still uses mapping
            let reordered_index = &index_infos[0];
            assert!(reordered_index.covered);
            let mapping = reordered_index.cover_mapping.as_deref();
            assert_eq!(mapping, Some(&[2, 0][..]));

            // verify the second index matches scan order exactly so mapping is omitted
            let ordered_index = &index_infos[1];
            assert!(ordered_index.covered);
            assert!(
                ordered_index.cover_mapping.is_none(),
                "mapping should be None when index/scan order already match"
            );
        } else {
            unreachable!("expected table scan");
        }

        Ok(())
    }

    #[test]
    async fn test_push_predicate_through_join_in_left_join() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        let plan = table_state.plan_with_arena(
            "select * from t1 left join t2 on c1 = c3 where c1 > 1 and c3 < 2",
            &mut arena,
        )?;

        let best_plan = apply_pipeline(
            plan,
            HepOptimizerPipeline::builder().before_batch(
                "test_push_predicate_through_join",
                HepBatchStrategy::once_topdown(),
                &[NormalizationRuleImpl::PushPredicateThroughJoin],
            ),
            &mut arena,
        )?;

        let filter_op = best_plan.childrens.pop_only();
        if let Operator::Filter(op) = &filter_op.operator {
            match arena.expression(op.predicate) {
                ScalarExpression::Binary {
                    op: BinaryOperator::Lt,
                    ty: LogicalType::Boolean,
                    ..
                } => (),
                _ => unreachable!(),
            }
        } else {
            unreachable!("Should be a filter operator")
        }

        let filter_op = filter_op.childrens.pop_only().childrens.pop_twins().0;
        if let Operator::Filter(op) = &filter_op.operator {
            match arena.expression(op.predicate) {
                ScalarExpression::Binary {
                    op: BinaryOperator::Gt,
                    ty: LogicalType::Boolean,
                    ..
                } => (),
                _ => unreachable!(),
            }
        } else {
            unreachable!("Should be a filter operator")
        }

        Ok(())
    }

    #[test]
    async fn test_push_predicate_through_join_in_right_join() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        let plan = table_state.plan_with_arena(
            "select * from t1 right join t2 on c1 = c3 where c1 > 1 and c3 < 2",
            &mut arena,
        )?;

        let best_plan = apply_pipeline(
            plan,
            HepOptimizerPipeline::builder().before_batch(
                "test_push_predicate_through_join",
                HepBatchStrategy::once_topdown(),
                &[NormalizationRuleImpl::PushPredicateThroughJoin],
            ),
            &mut arena,
        )?;

        let filter_op = best_plan.childrens.pop_only();
        if let Operator::Filter(op) = &filter_op.operator {
            match arena.expression(op.predicate) {
                ScalarExpression::Binary {
                    op: BinaryOperator::Gt,
                    ty: LogicalType::Boolean,
                    ..
                } => (),
                _ => unreachable!(),
            }
        } else {
            unreachable!("Should be a filter operator")
        }

        let filter_op = filter_op.childrens.pop_only().childrens.pop_twins().1;
        if let Operator::Filter(op) = &filter_op.operator {
            match arena.expression(op.predicate) {
                ScalarExpression::Binary {
                    op: BinaryOperator::Lt,
                    ty: LogicalType::Boolean,
                    ..
                } => (),
                _ => unreachable!(),
            }
        } else {
            unreachable!("Should be a filter operator")
        }

        Ok(())
    }

    #[test]
    async fn cross_join_without_conjunctive_keys_stays_cross() -> Result<(), DatabaseError> {
        let tables = build_t1_table().await?;
        for predicate in ["c1 = c3 or c2 = c4", "c1 < c3", "c1 > 0 and c3 < 9"] {
            let mut arena = PlanArena::new(&tables.table_arena);
            let plan = tables.plan_with_arena(
                format!("select * from t1, t2 where {predicate}"),
                &mut arena,
            )?;
            let plan = apply_pipeline(
                plan,
                HepOptimizerPipeline::builder().before_batch(
                    "cross join pushdown",
                    HepBatchStrategy::once_topdown(),
                    &[NormalizationRuleImpl::PushPredicateThroughJoin],
                ),
                &mut arena,
            )?;
            let child = plan.childrens.only();
            let join = if matches!(child.operator, Operator::Filter(_)) {
                child.childrens.only()
            } else {
                child
            };
            let Operator::Join(op) = &join.operator else {
                panic!("expected join")
            };
            assert_eq!(op.join_type, JoinType::Cross, "{predicate}");
            assert!(matches!(op.on, JoinCondition::None));
        }
        Ok(())
    }

    #[test]
    async fn test_push_predicate_through_join_in_inner_join() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        let plan = table_state.plan_with_arena(
            "select * from t1 inner join t2 on c1 = c3 where c1 > 1 and c3 < 2",
            &mut arena,
        )?;

        let best_plan = apply_pipeline(
            plan,
            HepOptimizerPipeline::builder().before_batch(
                "test_push_predicate_through_join",
                HepBatchStrategy::once_topdown(),
                &[NormalizationRuleImpl::PushPredicateThroughJoin],
            ),
            &mut arena,
        )?;

        let join_op = best_plan.childrens.pop_only();
        if let Operator::Join(_) = &join_op.operator {
        } else {
            unreachable!("Should be a filter operator")
        }

        let (left_filter_op, right_filter_op) = join_op.childrens.pop_twins();
        if let Operator::Filter(op) = &left_filter_op.operator {
            match arena.expression(op.predicate) {
                ScalarExpression::Binary {
                    op: BinaryOperator::Gt,
                    ty: LogicalType::Boolean,
                    ..
                } => (),
                _ => unreachable!(),
            }
        } else {
            unreachable!("Should be a filter operator")
        }

        if let Operator::Filter(op) = &right_filter_op.operator {
            match arena.expression(op.predicate) {
                ScalarExpression::Binary {
                    op: BinaryOperator::Lt,
                    ty: LogicalType::Boolean,
                    ..
                } => (),
                _ => unreachable!(),
            }
        } else {
            unreachable!("Should be a filter operator")
        }

        Ok(())
    }

    #[test]
    async fn test_push_join_predicate_into_scan_inner_join() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        let plan = table_state.plan_with_arena(
            "select * from t1 inner join t2 on t1.c1 = t2.c3 and t1.c1 > 1 and t2.c3 < 2",
            &mut arena,
        )?;

        let mut best_plan = apply_pipeline(
            plan,
            HepOptimizerPipeline::builder().before_batch(
                "push_join_predicate_into_scan",
                HepBatchStrategy::once_topdown(),
                &[NormalizationRuleImpl::PushJoinPredicateIntoScan],
            ),
            &mut arena,
        )?;

        if matches!(best_plan.operator, Operator::Project(_)) {
            best_plan = best_plan.childrens.pop_only();
        }

        let join_plan = best_plan;
        let join_op = match &join_plan.operator {
            Operator::Join(op) => op,
            _ => unreachable!("expected join root"),
        };

        match &join_op.on {
            JoinCondition::On { filter, .. } => assert!(
                filter.is_none(),
                "join filter should be removed after pushdown"
            ),
            JoinCondition::None => unreachable!("expected join condition"),
        }

        let (left_child, right_child) = join_plan.childrens.pop_twins();

        if let Operator::Filter(left_filter) = &left_child.operator {
            match arena.expression(left_filter.predicate) {
                ScalarExpression::Binary {
                    op: BinaryOperator::Gt,
                    ty: LogicalType::Boolean,
                    ..
                } => (),
                _ => unreachable!("left filter should be greater-than"),
            }
        } else {
            unreachable!("left child should be filter");
        }
        match left_child.childrens.pop_only().operator {
            Operator::TableScan(_) => (),
            _ => unreachable!("left filter child should be table scan"),
        }

        if let Operator::Filter(right_filter) = &right_child.operator {
            match arena.expression(right_filter.predicate) {
                ScalarExpression::Binary {
                    op: BinaryOperator::Lt,
                    ty: LogicalType::Boolean,
                    ..
                } => (),
                _ => unreachable!("right filter should be less-than"),
            }
        } else {
            unreachable!("right child should be filter");
        }
        match right_child.childrens.pop_only().operator {
            Operator::TableScan(_) => (),
            _ => unreachable!("right filter child should be table scan"),
        }

        Ok(())
    }

    #[test]
    async fn test_push_join_predicate_left_outer_preserve_left() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        let plan = table_state.plan_with_arena(
            "select * from t1 left join t2 on t1.c1 = t2.c3 and t1.c1 > 1",
            &mut arena,
        )?;

        let mut best_plan = apply_pipeline(
            plan,
            HepOptimizerPipeline::builder().before_batch(
                "push_join_predicate_into_scan",
                HepBatchStrategy::once_topdown(),
                &[NormalizationRuleImpl::PushJoinPredicateIntoScan],
            ),
            &mut arena,
        )?;

        if matches!(best_plan.operator, Operator::Project(_)) {
            best_plan = best_plan.childrens.pop_only();
        }

        let join_plan = best_plan;
        let join_op = match &join_plan.operator {
            Operator::Join(op) => op,
            _ => unreachable!("expected join root"),
        };

        assert!(matches!(join_op.join_type, JoinType::LeftOuter));

        match &join_op.on {
            JoinCondition::On { filter, .. } => assert!(
                filter.is_some(),
                "left-side predicate should remain in join filter"
            ),
            JoinCondition::None => unreachable!("expected join condition"),
        }

        let (left_child, _right_child) = join_plan.childrens.pop_twins();
        assert!(
            !matches!(left_child.operator, Operator::Filter(_)),
            "left child should not introduce new filter"
        );

        Ok(())
    }

    #[test]
    async fn test_push_join_predicate_left_outer_push_right() -> Result<(), DatabaseError> {
        let table_state = build_t1_table().await?;
        let mut arena = PlanArena::new(&table_state.table_arena);
        let plan = table_state.plan_with_arena(
            "select * from t1 left join t2 on t1.c1 = t2.c3 and t2.c3 < 2",
            &mut arena,
        )?;

        let mut best_plan = apply_pipeline(
            plan,
            HepOptimizerPipeline::builder().before_batch(
                "push_join_predicate_into_scan",
                HepBatchStrategy::once_topdown(),
                &[NormalizationRuleImpl::PushJoinPredicateIntoScan],
            ),
            &mut arena,
        )?;

        if matches!(best_plan.operator, Operator::Project(_)) {
            best_plan = best_plan.childrens.pop_only();
        }

        let join_plan = best_plan;

        let join_op = match &join_plan.operator {
            Operator::Join(op) => op,
            _ => unreachable!("expected join root"),
        };

        assert!(matches!(join_op.join_type, JoinType::LeftOuter));
        match &join_op.on {
            JoinCondition::On { filter, .. } => assert!(
                filter.is_none(),
                "right-side predicate should be pushed down"
            ),
            JoinCondition::None => unreachable!("expected join condition"),
        }

        let (_left_child, right_child) = join_plan.childrens.pop_twins();
        let filter_op = match right_child.operator {
            Operator::Filter(ref op) => op,
            _ => unreachable!("right child should be a filter"),
        };
        match arena.expression(filter_op.predicate) {
            ScalarExpression::Binary {
                op: BinaryOperator::Lt,
                ty: LogicalType::Boolean,
                ..
            } => (),
            _ => unreachable!("right filter should be less-than predicate"),
        }
        match right_child.childrens.pop_only().operator {
            Operator::TableScan(_) => (),
            _ => unreachable!("filter child should be a table scan"),
        }

        Ok(())
    }
}
// GRCOV_EXCL_STOP
