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

use crate::catalog::TableId;
use crate::errors::DatabaseError;
use crate::expression::visitor::ExprVisitor;
use crate::expression::visitor_mut::ExprVisitorMut;
use crate::planner::{ExprRef, MetaArena};
use crate::types::index::{IndexId, IndexedColumn};
use crate::types::tuple::Input;
use crate::types::value::DataValue;
use crate::types::LogicalType;
use kite_sql_serde_macros::ReferenceSerialization;

pub type ConstraintId = u32;

#[derive(Debug, Clone, PartialEq, Eq, Hash, ReferenceSerialization)]
pub enum Constraint {
    Check(CheckConstraint),
    ForeignKey(ForeignKeyConstraint),
}

impl Constraint {
    pub(crate) fn id(&self) -> ConstraintId {
        match self {
            Constraint::Check(check) => check.id,
            Constraint::ForeignKey(foreign_key) => foreign_key.id,
        }
    }

    pub(crate) fn name(&self) -> &str {
        match self {
            Constraint::Check(check) => &check.name,
            Constraint::ForeignKey(foreign_key) => &foreign_key.name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, ReferenceSerialization)]
pub struct ForeignKeyConstraint {
    pub(crate) id: ConstraintId,
    pub(crate) name: String,
    pub(crate) columns: Vec<IndexedColumn>,
    pub(crate) parent_table_id: TableId,
    pub(crate) parent_index_id: IndexId,
    pub(crate) on_delete: ForeignKeyAction,
    pub(crate) on_update: ForeignKeyAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ReferenceSerialization)]
pub enum ForeignKeyAction {
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}

impl ForeignKeyConstraint {
    pub(crate) fn reads(&self, f: impl Fn(usize) -> bool) -> bool {
        self.columns.iter().any(|column| f(column.position))
    }

    pub(crate) fn drop_position(&mut self, dropped: usize) {
        IndexedColumn::drop_position(&mut self.columns, dropped);
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ReferencedByUpdate {
    Add(TableId, ForeignKeyRef),
    Remove(TableId, ForeignKeyRef),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ForeignKeyRef {
    pub(crate) table_id: TableId,
    pub(crate) constraint_id: ConstraintId,
    pub(crate) index_id: IndexId,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, ReferenceSerialization)]
pub struct CheckConstraint {
    pub(crate) id: ConstraintId,
    pub(crate) name: String,
    pub(crate) expr: ExprRef,
}

impl CheckConstraint {
    pub(crate) fn reads<A: MetaArena + ?Sized>(
        &self,
        arena: &A,
        f: impl Fn(usize) -> bool,
    ) -> Result<bool, DatabaseError> {
        struct Reads<F> {
            f: F,
            found: bool,
        }

        impl<A: MetaArena + ?Sized, F: Fn(usize) -> bool> ExprVisitor<A> for Reads<F> {
            fn visit_input_ref(
                &mut self,
                position: usize,
                _ty: &LogicalType,
            ) -> Result<(), DatabaseError> {
                self.found |= (self.f)(position);
                Ok(())
            }
        }

        let mut visitor = Reads { f, found: false };
        visitor.visit(self.expr, arena)?;
        Ok(visitor.found)
    }

    pub(crate) fn drop_position<A: MetaArena + ?Sized>(
        &self,
        dropped: usize,
        arena: &mut A,
    ) -> Result<Self, DatabaseError> {
        struct DropPosition(usize);

        impl<A: MetaArena + ?Sized> ExprVisitorMut<A> for DropPosition {
            fn visit_input_ref(
                &mut self,
                position: &mut usize,
                _ty: &mut LogicalType,
                _arena: &mut A,
            ) -> Result<(), DatabaseError> {
                if *position > self.0 {
                    *position -= 1;
                }
                Ok(())
            }
        }

        let mut expr = self.expr.clone_expression(arena)?;
        DropPosition(dropped).visit(&mut expr, arena)?;
        Ok(CheckConstraint {
            id: self.id,
            name: self.name.clone(),
            expr,
        })
    }

    pub(crate) fn check_row<T: Input + ?Sized>(
        checks: &[CheckConstraint],
        arena: &(dyn MetaArena + '_),
        row: &T,
    ) -> Result<(), DatabaseError> {
        for check in checks {
            check_expr(&check.name, check.expr, arena, row)?;
        }
        Ok(())
    }
}

pub(crate) fn check_expr<T: Input + ?Sized>(
    name: &str,
    expr: ExprRef,
    arena: &(dyn MetaArena + '_),
    row: &T,
) -> Result<(), DatabaseError> {
    let value = arena.expression(expr).eval(arena, Some(row))?;
    if matches!(value.as_ref(), DataValue::Boolean(false)) {
        return Err(DatabaseError::CheckViolation(name.to_string()));
    }
    Ok(())
}
