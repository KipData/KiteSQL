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

use super::Lower;
use super::{ident, name, object_name, qualified_name, unsupported};
use crate::ast;
use crate::errors::DatabaseError;
use crate::parser::{ColumnOptionContext, ColumnOptionMapping};
use sqlite3_parser::ast::{
    AlterTableBody, Cmd, ColumnConstraint, ColumnDefinition, CreateTableBody, Expr, InsertBody,
    Name, QualifiedName, ResolveType, SortOrder, SortedColumn, Stmt, TableConstraint,
    TransactionType,
};

impl Lower<'_> {
    pub(super) fn cmd(&self, cmd: &Cmd<'_>) -> Result<ast::Statement, DatabaseError> {
        match cmd {
            Cmd::Explain(stmt) | Cmd::ExplainQueryPlan(stmt) => self
                .statement(stmt, cmd)
                .map(|stmt| ast::Statement::Explain(Box::new(stmt))),
            Cmd::Stmt(stmt) => self.statement(stmt, cmd),
        }
    }

    fn statement(&self, stmt: &Stmt<'_>, cmd: &Cmd<'_>) -> Result<ast::Statement, DatabaseError> {
        Ok(match stmt {
            Stmt::Select(query) => ast::Statement::Query(self.select(query).map(Box::new)?),
            Stmt::Insert {
                with,
                or_conflict,
                tbl_name,
                columns,
                body,
                returning,
            } => {
                if with.is_some() {
                    return Err(unsupported("WITH before INSERT is not supported"));
                }
                let overwrite = match or_conflict {
                    None | Some(ResolveType::Abort) => false,
                    Some(ResolveType::Replace) => true,
                    Some(resolve) => {
                        return Err(unsupported(format!(
                            "INSERT OR {resolve:?} is not supported"
                        )))
                    }
                };
                let source = match body {
                    InsertBody::Select(_, Some(_)) => {
                        return Err(unsupported("INSERT ON CONFLICT is not supported"))
                    }
                    InsertBody::Select(query, None) => self.select(query)?,
                    InsertBody::DefaultValues => {
                        return Err(unsupported("INSERT DEFAULT VALUES is not supported"))
                    }
                };
                ast::Statement::Insert(Box::new(ast::Insert {
                    table_name: qualified_name(tbl_name),
                    columns: columns
                        .iter()
                        .flat_map(|names| names.iter())
                        .map(name)
                        .collect(),
                    overwrite,
                    source: Box::new(source),
                    returning: returning
                        .iter()
                        .flat_map(|columns| columns.iter())
                        .map(|column| self.result_column(column))
                        .collect::<Result<_, _>>()?,
                }))
            }
            Stmt::Update {
                with,
                or_conflict,
                tbl_name,
                sets,
                from,
                where_clause,
                returning,
                order_by,
                limit,
                ..
            } => {
                if with.is_some()
                    || !matches!(or_conflict, None | Some(ResolveType::Abort))
                    || from.is_some()
                    || returning.is_some()
                    || order_by.is_some()
                    || limit.is_some()
                {
                    return Err(unsupported("UPDATE supports only SET and WHERE"));
                }
                let assignments = sets
                    .iter()
                    .map(|set| {
                        let mut names = set.col_names.iter().map(object_name);
                        let target = match set.col_names.len() {
                            1 => ast::AssignmentTarget::ColumnName(names.next().unwrap()),
                            _ => ast::AssignmentTarget::Tuple(names.collect()),
                        };
                        Ok(ast::Assignment {
                            target,
                            value: self.expr(&set.expr)?,
                        })
                    })
                    .collect::<Result<_, DatabaseError>>()?;
                ast::Statement::Update(Box::new(ast::Update {
                    table: self.target_table(tbl_name),
                    assignments,
                    selection: where_clause
                        .as_ref()
                        .map(|item| self.expr(item))
                        .transpose()?,
                }))
            }
            Stmt::Delete {
                with,
                tbl_name,
                where_clause,
                returning,
                order_by,
                limit,
                ..
            } => {
                if with.is_some() || returning.is_some() || order_by.is_some() || limit.is_some() {
                    return Err(unsupported("DELETE supports only WHERE"));
                }
                ast::Statement::Delete(Box::new(ast::Delete {
                    table: self.target_table(tbl_name),
                    selection: where_clause
                        .as_ref()
                        .map(|item| self.expr(item))
                        .transpose()?,
                }))
            }
            Stmt::CreateTable {
                temporary,
                if_not_exists,
                tbl_name,
                body,
            } => {
                if *temporary {
                    return Err(unsupported("temporary tables are not supported"));
                }
                let CreateTableBody::ColumnsAndConstraints {
                    columns,
                    constraints,
                    ..
                } = body
                else {
                    return Err(unsupported("CREATE TABLE AS is not supported"));
                };
                let name = qualified_name(tbl_name);
                ast::Statement::CreateTable(Box::new(ast::CreateTable {
                    columns: columns
                        .iter()
                        .map(|column| self.column_def(column, &name))
                        .collect::<Result<_, _>>()?,
                    name,
                    constraints: constraints
                        .unwrap_or_default()
                        .iter()
                        .map(|constraint| {
                            self.table_constraint(constraint.name.as_ref(), &constraint.constraint)
                        })
                        .collect::<Result<_, _>>()?,
                    if_not_exists: *if_not_exists,
                }))
            }
            Stmt::CreateIndex {
                unique,
                if_not_exists,
                idx_name,
                tbl_name,
                columns,
                where_clause,
            } => {
                if where_clause.is_some() {
                    return Err(unsupported("CREATE INDEX options"));
                }
                let columns = columns
                    .iter()
                    .map(|column| {
                        if column.order == Some(SortOrder::Desc) || column.nulls.is_some() {
                            return Err(unsupported("CREATE INDEX column options"));
                        }
                        Ok(ast::IndexColumn {
                            expr: self.expr(&column.expr)?,
                            prefix_len: None,
                        })
                    })
                    .collect::<Result<_, DatabaseError>>()?;
                ast::Statement::CreateIndex(Box::new(ast::CreateIndex {
                    name: qualified_name(idx_name),
                    table_name: object_name(tbl_name),
                    columns,
                    unique: *unique,
                    if_not_exists: *if_not_exists,
                }))
            }
            Stmt::CreateView {
                temporary,
                if_not_exists,
                view_name,
                columns,
                select: query,
            } => {
                if *temporary || *if_not_exists {
                    return Err(unsupported(
                        "TEMPORARY and IF NOT EXISTS views are not supported",
                    ));
                }
                ast::Statement::CreateView(Box::new(ast::CreateView {
                    or_replace: false,
                    name: qualified_name(view_name),
                    columns: columns
                        .unwrap_or_default()
                        .iter()
                        .map(|column| name(&column.col_name))
                        .collect(),
                    query: self.select(query).map(Box::new)?,
                }))
            }
            Stmt::DropTable {
                if_exists,
                tbl_name,
            } => self.drop_object(ast::ObjectType::Table, tbl_name, *if_exists),
            Stmt::DropView {
                if_exists,
                view_name,
            } => self.drop_object(ast::ObjectType::View, view_name, *if_exists),
            Stmt::DropIndex {
                if_exists,
                idx_name,
            } => self.drop_object(ast::ObjectType::Index, idx_name, *if_exists),
            Stmt::AlterTable(table_name, body) => {
                let name = qualified_name(table_name);
                let operation = self.alter_table(&name, body)?;
                ast::Statement::AlterTable(Box::new(ast::AlterTable {
                    name,
                    operations: vec![operation],
                }))
            }
            Stmt::Analyze(Some(table_name)) => ast::Statement::Analyze {
                table_name: qualified_name(table_name),
            },
            Stmt::Analyze(None) => {
                return Err(unsupported("ANALYZE without table is not supported"))
            }
            Stmt::Begin(None | Some(TransactionType::Deferred), None) => {
                ast::Statement::StartTransaction
            }
            Stmt::Commit(None) => ast::Statement::Commit,
            Stmt::Rollback {
                tx_name: None,
                savepoint_name: None,
            } => ast::Statement::Rollback,
            _ => return Err(unsupported(cmd.to_string())),
        })
    }

    fn target_table(&self, name: &QualifiedName<'_>) -> ast::TableWithJoins {
        ast::TableWithJoins {
            relation: ast::TableFactor::Table {
                name: qualified_name(name),
                alias: name.alias.as_ref().map(|alias| ast::TableAlias {
                    name: super::name(alias),
                    columns: Vec::new(),
                }),
            },
            joins: Vec::new(),
        }
    }

    fn drop_object(
        &self,
        object_type: ast::ObjectType,
        name: &QualifiedName<'_>,
        if_exists: bool,
    ) -> ast::Statement {
        ast::Statement::Drop {
            object_type,
            name: qualified_name(name),
            if_exists,
            table: None,
        }
    }

    fn column_def(
        &self,
        column: &ColumnDefinition<'_>,
        table: &ast::ObjectName,
    ) -> Result<ast::ColumnDef, DatabaseError> {
        let data_type = match &column.col_type {
            Some(ty) => self.column_type(ty)?,
            None => {
                return Err(unsupported(format!(
                    "column `{}` needs a type",
                    column.col_name
                )))
            }
        };
        let column_name = name(&column.col_name);
        let context = ColumnOptionContext {
            table,
            column: &column_name,
            data_type: &data_type,
        };
        let mut options = Vec::with_capacity(column.constraints.len());
        for named in column.constraints.iter() {
            let constraint = &named.constraint;
            // `AUTOINCREMENT` is part of the primary key constraint, so it is not passed to the
            // mapper: skipping it would drop the primary key too.
            if let ColumnConstraint::PrimaryKey {
                auto_increment: true,
                conflict_clause,
                ..
            } = constraint
            {
                let is_integer = column
                    .col_type
                    .as_ref()
                    .is_some_and(|ty| ty.name.eq_ignore_ascii_case("integer") && ty.size.is_none());
                if conflict_clause.is_some() || !is_integer {
                    return Err(unsupported(
                        "AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
                    ));
                }
                options.push(ast::ColumnOption::PrimaryKey);
                options.push(ast::ColumnOption::Identity);
                continue;
            }
            options.push(match self.column_option_mapping(&context, constraint)? {
                ColumnOptionMapping::Skip => continue,
                ColumnOptionMapping::Map(option) => option,
                ColumnOptionMapping::BuiltIn => match constraint {
                    ColumnConstraint::PrimaryKey {
                        conflict_clause: None,
                        auto_increment: false,
                        ..
                    } => ast::ColumnOption::PrimaryKey,
                    ColumnConstraint::NotNull {
                        nullable,
                        conflict_clause: None,
                    } => {
                        if *nullable {
                            ast::ColumnOption::Null
                        } else {
                            ast::ColumnOption::NotNull
                        }
                    }
                    ColumnConstraint::Unique(None) => ast::ColumnOption::Unique,
                    ColumnConstraint::Default(value) => {
                        ast::ColumnOption::Default(self.expr(value)?)
                    }
                    ColumnConstraint::Check(expr) => {
                        ast::ColumnOption::Check(Box::new(ast::CheckConstraint {
                            name: named.name.as_ref().map(name),
                            expr: self.expr(expr)?,
                        }))
                    }
                    option => {
                        return Err(unsupported(format!(
                            "`Column` does not currently support this option: {option:?}"
                        )))
                    }
                },
            });
        }

        Ok(ast::ColumnDef {
            name: column_name,
            data_type,
            options,
            span: ast::Span::empty(),
        })
    }

    fn table_constraint(
        &self,
        constraint_name: Option<&Name<'_>>,
        constraint: &TableConstraint<'_>,
    ) -> Result<ast::TableConstraint, DatabaseError> {
        Ok(match constraint {
            TableConstraint::PrimaryKey {
                columns,
                auto_increment: false,
                conflict_clause: None,
            } => ast::TableConstraint::PrimaryKey(self.key_columns(columns)?),
            TableConstraint::Unique {
                columns,
                conflict_clause: None,
            } => ast::TableConstraint::Unique(self.key_columns(columns)?),
            TableConstraint::Check(expr, None) => {
                ast::TableConstraint::Check(Box::new(ast::CheckConstraint {
                    name: constraint_name.map(name),
                    expr: self.expr(expr)?,
                }))
            }
            constraint => {
                return Err(unsupported(format!(
                    "`CreateTable` does not currently support this constraint: {constraint:?}"
                )))
            }
        })
    }

    fn key_columns(
        &self,
        columns: &[SortedColumn<'_>],
    ) -> Result<Vec<ast::KeyColumn>, DatabaseError> {
        columns
            .iter()
            .map(|column| {
                let name = match &column.expr {
                    Expr::Id(id) => ident(id.0),
                    Expr::Name(column) => name(column),
                    _ => {
                        return Err(unsupported(
                            "only identifier columns are supported in `PRIMARY KEY/UNIQUE`",
                        ))
                    }
                };
                Ok(ast::KeyColumn {
                    name,
                    prefix_len: None,
                })
            })
            .collect()
    }

    fn alter_table(
        &self,
        table: &ast::ObjectName,
        body: &AlterTableBody<'_>,
    ) -> Result<ast::AlterTableOperation, DatabaseError> {
        Ok(match body {
            AlterTableBody::AddColumn(column) => ast::AlterTableOperation::AddColumn {
                if_not_exists: false,
                column_def: self.column_def(column, table)?,
            },
            AlterTableBody::DropColumn(column) => ast::AlterTableOperation::DropColumn {
                column_name: name(column),
                if_exists: false,
            },
            AlterTableBody::RenameColumn { old, new } => ast::AlterTableOperation::RenameColumn {
                old_column_name: name(old),
                new_column_name: name(new),
            },
            AlterTableBody::RenameTo(new_name) => ast::AlterTableOperation::RenameTable {
                new_name: ast::ObjectName(vec![name(new_name)]),
            },
            AlterTableBody::DropColumnNotNull(column) => ast::AlterTableOperation::AlterColumn {
                column_name: name(column),
                op: ast::AlterColumnOperation::DropNotNull,
            },
            AlterTableBody::SetColumnNotNull(column, None) => {
                ast::AlterTableOperation::AlterColumn {
                    column_name: name(column),
                    op: ast::AlterColumnOperation::SetNotNull,
                }
            }
            body => return Err(unsupported(format!("AlertOperation: {body:?}"))),
        })
    }
}
