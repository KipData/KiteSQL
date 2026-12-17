// GRCOV_EXCL_START
#[cfg(test)]
use crate::planner::PlanArena;
// GRCOV_EXCL_STOP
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

use super::alter_table::change_column::DefaultChange;
use super::*;
use crate::errors::DatabaseError;
use crate::expression::visitor_mut::ExprVisitorMut;
use crate::planner::MetaArena;
use crate::planner::{Childrens, LogicalPlan};

/// One node's children. Taking the reference records that traversal was handled.
pub struct ChildrenVisitMut<'a> {
    children: Option<&'a mut Childrens>,
}

impl<'a> ChildrenVisitMut<'a> {
    pub fn new(children: &'a mut Childrens) -> Self {
        Self {
            children: Some(children),
        }
    }

    pub fn empty() -> Self {
        Self { children: None }
    }

    pub fn visit(
        &mut self,
        walk: impl FnOnce(&'a mut Childrens) -> Result<(), DatabaseError>,
    ) -> Result<(), DatabaseError> {
        if let Some(children) = self.children.take() {
            walk(children)?;
        }
        Ok(())
    }
}

pub trait OperatorVisitorMut<'a>: Sized {
    fn visit_plan(&mut self, plan: &'a mut LogicalPlan) -> Result<(), DatabaseError> {
        walk_mut_plan(self, plan)
    }

    fn visit_children(&mut self, childrens: &'a mut Childrens) -> Result<(), DatabaseError> {
        match childrens {
            Childrens::Only(child) => self.visit_plan(child),
            Childrens::Twins { left, right } => {
                self.visit_plan(left)?;
                self.visit_plan(right)
            }
            Childrens::None => Ok(()),
        }
    }

    fn visit_operator(
        &mut self,
        operator: &'a mut Operator,
        physical_option: Option<&'a mut PhysicalOption>,
        children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        walk_mut_operator(self, operator, children)?;
        if let Some(physical_option) = physical_option {
            self.visit_physical_option(physical_option)?;
        }
        Ok(())
    }

    fn visit_physical_option(
        &mut self,
        _physical_option: &'a mut PhysicalOption,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_dummy(&mut self) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_aggregate(
        &mut self,
        _op: &'a mut AggregateOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_scalar_query_init(
        &mut self,
        _op: &'a mut ScalarQueryInitOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_mark_apply(
        &mut self,
        _op: &'a mut MarkApplyOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_index_probe_join(
        &mut self,
        _op: &'a mut IndexProbeJoinOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_filter(
        &mut self,
        _op: &'a mut FilterOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_join(
        &mut self,
        _op: &'a mut JoinOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_project(
        &mut self,
        _op: &'a mut ProjectOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_scalar_subquery(
        &mut self,
        _op: &'a mut ScalarSubqueryOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_table_scan(&mut self, _op: &'a mut TableScanOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_function_scan(
        &mut self,
        _op: &'a mut FunctionScanOperator,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_sort(
        &mut self,
        _op: &'a mut SortOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_window(
        &mut self,
        _op: &'a mut window::WindowOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_limit(
        &mut self,
        _op: &'a mut LimitOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_top_k(
        &mut self,
        _op: &'a mut TopKOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_values(&mut self, _op: &'a mut ValuesOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_show_table(&mut self) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_show_view(&mut self) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_explain(&mut self, _children: &mut ChildrenVisitMut<'a>) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_describe(&mut self, _op: &'a mut DescribeOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_set_membership(
        &mut self,
        _op: &'a mut SetMembershipOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_union(
        &mut self,
        _op: &'a mut UnionOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_recursive_cte(
        &mut self,
        _op: &'a mut RecursiveCteOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_recursive_scan(
        &mut self,
        _op: &'a mut RecursiveScanOperator,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_insert(
        &mut self,
        _op: &'a mut InsertOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_update(
        &mut self,
        _op: &'a mut UpdateOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_delete(
        &mut self,
        _op: &'a mut DeleteOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_analyze(
        &mut self,
        _op: &'a mut AnalyzeOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_add_column(&mut self, _op: &'a mut AddColumnOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_change_column(
        &mut self,
        _op: &'a mut ChangeColumnOperator,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_drop_column(&mut self, _op: &'a mut DropColumnOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_add_constraint(
        &mut self,
        _op: &'a mut AddConstraintOperator,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_drop_constraint(
        &mut self,
        _op: &'a mut DropConstraintOperator,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_create_table(
        &mut self,
        _op: &'a mut CreateTableOperator,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_create_index(
        &mut self,
        _op: &'a mut CreateIndexOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_create_view(&mut self, _op: &'a mut CreateViewOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_drop_table(&mut self, _op: &'a mut DropTableOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_drop_view(&mut self, _op: &'a mut DropViewOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_drop_index(&mut self, _op: &'a mut DropIndexOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_rename_table(
        &mut self,
        _op: &'a mut RenameTableOperator,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn visit_truncate(&mut self, _op: &'a mut TruncateOperator) -> Result<(), DatabaseError> {
        Ok(())
    }

    #[cfg(feature = "copy")]
    fn visit_copy_from_file(
        &mut self,
        _op: &'a mut CopyFromFileOperator,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }

    #[cfg(feature = "copy")]
    fn visit_copy_to_file(
        &mut self,
        _op: &'a mut CopyToFileOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        Ok(())
    }
}

pub struct OperatorExprVisitorMut<'a, V, A: ?Sized> {
    visitor: &'a mut V,
    arena: &'a mut A,
}

impl<'a, V, A: ?Sized> OperatorExprVisitorMut<'a, V, A> {
    pub fn new(visitor: &'a mut V, arena: &'a mut A) -> Self {
        Self { visitor, arena }
    }
}

impl<'a, V: ExprVisitorMut<A>, A: MetaArena + ?Sized> OperatorVisitorMut<'a>
    for OperatorExprVisitorMut<'_, V, A>
{
    fn visit_values(&mut self, op: &'a mut ValuesOperator) -> Result<(), DatabaseError> {
        for expr in op.rows.iter_mut() {
            self.visitor.visit(expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_aggregate(
        &mut self,
        op: &'a mut AggregateOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        for expr in op.agg_calls.iter_mut().chain(&mut op.groupby_exprs) {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_scalar_query_init(
        &mut self,
        op: &'a mut ScalarQueryInitOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        ExprVisitorMut::visit(self.visitor, &mut op.value, self.arena)?;
        for (_, expr) in &mut op.param_bindings {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_mark_apply(
        &mut self,
        op: &'a mut MarkApplyOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        for expr in &mut op.predicates {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        if let Some(expr) = &mut op.parameterized_probe {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        if let Some(expr) = &mut op.guard {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_index_probe_join(
        &mut self,
        op: &'a mut IndexProbeJoinOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        ExprVisitorMut::visit(self.visitor, &mut op.probe, self.arena)?;
        for expr in &mut op.predicates {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_filter(
        &mut self,
        op: &'a mut FilterOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        ExprVisitorMut::visit(self.visitor, &mut op.predicate, self.arena)
    }

    fn visit_join(
        &mut self,
        op: &'a mut JoinOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        if let JoinCondition::On { on, filter } = &mut op.on {
            for (left_expr, right_expr) in on {
                ExprVisitorMut::visit(self.visitor, left_expr, self.arena)?;
                ExprVisitorMut::visit(self.visitor, right_expr, self.arena)?;
            }
            if let Some(expr) = filter {
                ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
            }
        }
        Ok(())
    }

    fn visit_project(
        &mut self,
        op: &'a mut ProjectOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        for (_, expr) in &mut op.exprs {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_table_scan(&mut self, op: &'a mut TableScanOperator) -> Result<(), DatabaseError> {
        if let Some(expr) = &mut op.predicate {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        for index_info in &mut op.index_infos {
            if let SortOption::OrderBy { fields, .. } = &mut index_info.sort_option {
                for field in fields {
                    ExprVisitorMut::visit(self.visitor, &mut field.expr, self.arena)?;
                }
            }
            if let Some(expr) = &mut index_info.residual_predicate {
                ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
            }
        }
        Ok(())
    }

    fn visit_function_scan(
        &mut self,
        op: &'a mut FunctionScanOperator,
    ) -> Result<(), DatabaseError> {
        for expr in &mut op.table_function.args {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_sort(
        &mut self,
        op: &'a mut SortOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        for field in &mut op.sort_fields {
            ExprVisitorMut::visit(self.visitor, &mut field.expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_window(
        &mut self,
        op: &'a mut window::WindowOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        for expr in op
            .sort_fields
            .iter_mut()
            .map(|field| &mut field.expr)
            .chain(
                op.functions
                    .iter_mut()
                    .flat_map(|function| &mut function.args),
            )
        {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_top_k(
        &mut self,
        op: &'a mut TopKOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        for field in &mut op.sort_fields {
            ExprVisitorMut::visit(self.visitor, &mut field.expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_update(
        &mut self,
        op: &'a mut UpdateOperator,
        _children: &mut ChildrenVisitMut<'a>,
    ) -> Result<(), DatabaseError> {
        for (_, expr) in &mut op.value_exprs {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_add_column(&mut self, op: &'a mut AddColumnOperator) -> Result<(), DatabaseError> {
        if let Some(expr) = &mut op.column.desc_mut().default {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_change_column(
        &mut self,
        op: &'a mut ChangeColumnOperator,
    ) -> Result<(), DatabaseError> {
        if let DefaultChange::Set(expr) = &mut op.default_change {
            ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
        }
        Ok(())
    }

    fn visit_create_table(&mut self, op: &'a mut CreateTableOperator) -> Result<(), DatabaseError> {
        for column in &mut op.columns {
            if let Some(expr) = &mut column.desc_mut().default {
                ExprVisitorMut::visit(self.visitor, expr, self.arena)?;
            }
        }
        Ok(())
    }
}

pub fn walk_mut_plan<'a, V: OperatorVisitorMut<'a>>(
    visitor: &mut V,
    plan: &'a mut LogicalPlan,
) -> Result<(), DatabaseError> {
    let LogicalPlan {
        operator,
        physical_option,
        childrens,
        ..
    } = plan;
    let mut children = ChildrenVisitMut::new(childrens);
    visitor.visit_operator(operator, physical_option.as_mut(), &mut children)?;
    children.visit(|children| visitor.visit_children(children))
}

pub fn walk_mut_operator<'a, V: OperatorVisitorMut<'a>>(
    visitor: &mut V,
    operator: &'a mut Operator,
    children: &mut ChildrenVisitMut<'a>,
) -> Result<(), DatabaseError> {
    match operator {
        Operator::Dummy => visitor.visit_dummy(),
        Operator::Aggregate(op) => visitor.visit_aggregate(op, children),
        Operator::ScalarQueryInit(op) => visitor.visit_scalar_query_init(op, children),
        Operator::MarkApply(op) => visitor.visit_mark_apply(op, children),
        Operator::IndexProbeJoin(op) => visitor.visit_index_probe_join(op, children),
        Operator::Filter(op) => visitor.visit_filter(op, children),
        Operator::Join(op) => visitor.visit_join(op, children),
        Operator::Project(op) => visitor.visit_project(op, children),
        Operator::ScalarSubquery(op) => visitor.visit_scalar_subquery(op, children),
        Operator::TableScan(op) => visitor.visit_table_scan(op),
        Operator::FunctionScan(op) => visitor.visit_function_scan(op),
        Operator::Sort(op) => visitor.visit_sort(op, children),
        Operator::Limit(op) => visitor.visit_limit(op, children),
        Operator::TopK(op) => visitor.visit_top_k(op, children),
        Operator::Values(op) => visitor.visit_values(op),
        Operator::ShowTable => visitor.visit_show_table(),
        Operator::ShowView => visitor.visit_show_view(),
        Operator::Explain(_) => visitor.visit_explain(children),
        Operator::Describe(op) => visitor.visit_describe(op),
        Operator::SetMembership(op) => visitor.visit_set_membership(op, children),
        Operator::Union(op) => visitor.visit_union(op, children),
        Operator::RecursiveCte(op) => visitor.visit_recursive_cte(op, children),
        Operator::RecursiveScan(op) => visitor.visit_recursive_scan(op),
        Operator::Insert(op) => visitor.visit_insert(op, children),
        Operator::Update(op) => visitor.visit_update(op, children),
        Operator::Delete(op) => visitor.visit_delete(op, children),
        Operator::Analyze(op) => visitor.visit_analyze(op, children),
        Operator::AddColumn(op) => visitor.visit_add_column(op),
        Operator::ChangeColumn(op) => visitor.visit_change_column(op),
        Operator::DropColumn(op) => visitor.visit_drop_column(op),
        Operator::AddConstraint(op) => visitor.visit_add_constraint(op),
        Operator::DropConstraint(op) => visitor.visit_drop_constraint(op),
        Operator::CreateTable(op) => visitor.visit_create_table(op),
        Operator::CreateIndex(op) => visitor.visit_create_index(op, children),
        Operator::CreateView(op) => visitor.visit_create_view(op),
        Operator::DropTable(op) => visitor.visit_drop_table(op),
        Operator::DropView(op) => visitor.visit_drop_view(op),
        Operator::DropIndex(op) => visitor.visit_drop_index(op),
        Operator::RenameTable(op) => visitor.visit_rename_table(op),
        Operator::Truncate(op) => visitor.visit_truncate(op),
        #[cfg(feature = "copy")]
        Operator::CopyFromFile(op) => visitor.visit_copy_from_file(op),
        #[cfg(feature = "copy")]
        Operator::CopyToFile(op) => visitor.visit_copy_to_file(op, children),
        Operator::Window(op) => visitor.visit_window(op, children),
    }
}

// GRCOV_EXCL_START
#[cfg(all(test, not(target_arch = "wasm32")))]
#[maybe_async]
mod tests {
    use super::*;
    use crate::planner::operator::visitor::tests::all_operators;
    use crate::planner::operator::RowCountOption;
    use crate::types::value::DataValue;

    struct IncrementConstants(usize);

    impl<A: MetaArena + ?Sized> ExprVisitorMut<A> for IncrementConstants {
        fn visit_constant(
            &mut self,
            value: &mut DataValue,
            _arena: &mut A,
        ) -> Result<(), DatabaseError> {
            if let DataValue::Int32(value) = value {
                *value += 1;
            }
            self.0 += 1;
            Ok(())
        }
    }

    #[test]
    fn visits_plan_children_and_physical_options() -> Result<(), DatabaseError> {
        struct Counter {
            operators: usize,
            physical_options: usize,
        }

        impl<'a> OperatorVisitorMut<'a> for Counter {
            fn visit_dummy(&mut self) -> Result<(), DatabaseError> {
                self.operators += 1;
                Ok(())
            }

            fn visit_physical_option(
                &mut self,
                _physical_option: &'a mut PhysicalOption,
            ) -> Result<(), DatabaseError> {
                self.physical_options += 1;
                Ok(())
            }
        }

        let mut child = LogicalPlan::new(Operator::Dummy, Childrens::None);
        child.physical_option = Some(PhysicalOption::new(
            PlanImpl::Dummy,
            SortOption::None,
            RowCountOption::Unknown,
        ));
        let mut plan = LogicalPlan::new(Operator::Dummy, Childrens::Only(Box::new(child)));
        plan.physical_option = Some(PhysicalOption::new(
            PlanImpl::Dummy,
            SortOption::None,
            RowCountOption::Unknown,
        ));

        let mut counter = Counter {
            operators: 0,
            physical_options: 0,
        };
        counter.visit_plan(&mut plan)?;
        assert_eq!(counter.operators, 2);
        assert_eq!(counter.physical_options, 2);
        Ok(())
    }

    #[test]
    fn dispatches_all_variants_and_mutates_expressions() -> Result<(), DatabaseError> {
        struct NoopVisitor;
        impl OperatorVisitorMut<'_> for NoopVisitor {}

        let table_arena = crate::planner::TableArenaCell::default();
        let mut arena = PlanArena::new(&table_arena);
        let mut operators = all_operators(&mut arena)?;
        for operator in &mut operators {
            NoopVisitor.visit_operator(operator, None, &mut ChildrenVisitMut::empty())?;
        }

        let mut counter = IncrementConstants(0);
        {
            let mut visitor = OperatorExprVisitorMut::new(&mut counter, &mut arena);
            for operator in &mut operators {
                visitor.visit_operator(operator, None, &mut ChildrenVisitMut::empty())?;
            }
        }
        assert_eq!(counter.0, 24); // Includes the Values row expression.

        Ok(())
    }
}
// GRCOV_EXCL_STOP
