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

use super::{span, unsupported, Lower};
use crate::ast;
use crate::errors::DatabaseError;
use crate::parser::{ColumnOptionContext, ColumnOptionMapping};
use crate::types::constraint::ForeignKeyAction;
use sqlparser::ast::{
    AlterColumnOperation, AlterTableOperation, Assignment, AssignmentTarget, CheckConstraint,
    ColumnDef, ColumnOption, ConstraintReferenceMatchKind, ContextModifier, CopyOption, CopySource,
    CopyTarget, CreateIndex, CreateTable, DescribeAlias, Expr, ForeignKeyConstraint, FromTable,
    FunctionArg, FunctionArgExpr, FunctionArguments, GeneratedAs, Ident, IndexColumn, IndexOption,
    IndexType, Insert, NullsDistinctOption, ObjectNamePart, ObjectType, OnInsert,
    ReferentialAction, RenameTableNameKind, Set, Spanned, SqliteOnConflict, Statement,
    TableConstraint, TableFactor, TableObject, TableWithJoins, Value,
};

use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::Token;

impl Lower<'_> {
    pub(super) fn statement(&self, statement: Statement) -> Result<ast::Statement, DatabaseError> {
        Ok(match statement {
            Statement::Query(query) => ast::Statement::Query(self.query(*query).map(Box::new)?),
            Statement::Insert(insert) => ast::Statement::Insert(self.insert(insert).map(Box::new)?),
            Statement::Update(update) => ast::Statement::Update(Box::new(ast::Update {
                table: self.target_table(update.table, "UPDATE")?,
                assignments: update
                    .assignments
                    .into_iter()
                    .map(|assignment| self.assignment(assignment))
                    .collect::<Result<_, _>>()?,
                selection: update.selection.map(|expr| self.expr(expr)).transpose()?,
            })),
            Statement::Delete(delete) => {
                let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) =
                    delete.from;
                let table = from
                    .into_iter()
                    .next()
                    .ok_or_else(|| DatabaseError::invalid_table("DELETE without FROM"))?;
                ast::Statement::Delete(Box::new(ast::Delete {
                    table: self.target_table(table, "DELETE")?,
                    selection: delete.selection.map(|expr| self.expr(expr)).transpose()?,
                }))
            }
            Statement::CreateTable(create) => {
                ast::Statement::CreateTable(self.create_table(create).map(Box::new)?)
            }
            Statement::CreateIndex(create) => {
                ast::Statement::CreateIndex(self.create_index(create).map(Box::new)?)
            }
            Statement::CreateView(create) => {
                ast::Statement::CreateView(Box::new(ast::CreateView {
                    or_replace: create.or_replace,
                    name: self.object_name(create.name)?,
                    columns: create
                        .columns
                        .into_iter()
                        .map(|column| self.ident(column.name))
                        .collect(),
                    query: self.query(*create.query).map(Box::new)?,
                }))
            }
            Statement::AlterTable(alter) => {
                let name = self.object_name(alter.name)?;
                let operations = alter
                    .operations
                    .into_iter()
                    .map(|operation| self.alter_table_operation(&name, operation))
                    .collect::<Result<_, _>>()?;
                ast::Statement::AlterTable(Box::new(ast::AlterTable { name, operations }))
            }
            Statement::RenameTable(renames) => {
                let [rename] = <[_; 1]>::try_from(renames)
                    .map_err(|_| unsupported("only renaming a single table is supported"))?;
                ast::Statement::AlterTable(Box::new(ast::AlterTable {
                    name: self.object_name(rename.old_name)?,
                    operations: vec![ast::AlterTableOperation::RenameTable {
                        new_name: self.object_name(rename.new_name)?,
                    }],
                }))
            }
            Statement::Drop {
                object_type,
                names,
                if_exists,
                table,
                ..
            } => {
                if names.len() != 1 {
                    return Err(unsupported(
                        "only Drop a single `Table`, `View` or `Index` is allowed",
                    ));
                }
                if table.is_some() && object_type != ObjectType::Index {
                    return Err(unsupported("DROP ON is only supported for INDEX"));
                }
                let object_type = match object_type {
                    ObjectType::Table => ast::ObjectType::Table,
                    ObjectType::View => ast::ObjectType::View,
                    ObjectType::Index => ast::ObjectType::Index,
                    _ => {
                        return Err(unsupported(
                            "only `Table`, `View` and `Index` are allowed to be Dropped",
                        ))
                    }
                };
                ast::Statement::Drop {
                    object_type,
                    name: self.object_name(names.into_iter().next().unwrap())?,
                    if_exists,
                    table: table.map(|table| self.object_name(table)).transpose()?,
                }
            }
            Statement::Truncate(truncate) => {
                if truncate.table_names.len() != 1 {
                    return Err(unsupported("only truncate a single table is supported"));
                }
                let target = truncate.table_names.into_iter().next().unwrap();
                ast::Statement::Truncate {
                    table_name: self.object_name(target.name)?,
                }
            }
            Statement::Analyze(analyze) => {
                let table_name = analyze
                    .table_name
                    .ok_or_else(|| unsupported("ANALYZE without table is not supported"))?;
                ast::Statement::Analyze {
                    table_name: self.object_name(table_name)?,
                }
            }
            Statement::Copy {
                source,
                to,
                target,
                options,
                ..
            } => {
                let source = match source {
                    CopySource::Table { table_name, .. } => {
                        ast::CopySource::Table(self.object_name(table_name)?)
                    }
                    CopySource::Query(query) => {
                        ast::CopySource::Query(self.query(*query).map(Box::new)?)
                    }
                };
                let path = match target {
                    CopyTarget::File { filename } => filename,
                    target => return Err(unsupported(format!("copy target: {target:?}"))),
                };
                ast::Statement::Copy(Box::new(ast::Copy {
                    source,
                    to,
                    path,
                    format: copy_format(options)?,
                }))
            }
            Statement::Explain { statement, .. } => {
                ast::Statement::Explain(self.statement(*statement).map(Box::new)?)
            }
            Statement::ExplainTable {
                describe_alias: DescribeAlias::Describe | DescribeAlias::Desc,
                table_name,
                ..
            } => ast::Statement::Describe {
                table_name: self.object_name(table_name)?,
            },
            Statement::ShowTables { .. } => ast::Statement::ShowTables,
            Statement::ShowViews { .. } => ast::Statement::ShowViews,
            Statement::StartTransaction {
                modes,
                modifier: None,
                statements,
                exception: None,
                ..
            } if modes.is_empty() && statements.is_empty() => ast::Statement::StartTransaction,
            Statement::Commit {
                chain: false,
                end: false,
                modifier: None,
            } => ast::Statement::Commit,
            Statement::Rollback {
                chain: false,
                savepoint: None,
            } => ast::Statement::Rollback,
            Statement::Set(Set::SingleAssignment {
                scope: None | Some(ContextModifier::Session),
                hivevar: false,
                variable,
                values,
            }) if self.set_autocommit
                && variable.to_string().eq_ignore_ascii_case("autocommit") =>
            {
                ast::Statement::SetAutocommit(autocommit_value(&values)?)
            }
            statement => return Err(unsupported(statement.to_string())),
        })
    }

    fn insert(&self, insert: Insert) -> Result<ast::Insert, DatabaseError> {
        let Insert {
            table,
            columns,
            overwrite,
            or,
            replace_into,
            source,
            assignments,
            format_clause,
            returning,
            on,
            ..
        } = insert;
        if let Some(on) = on {
            let clause = match on {
                OnInsert::OnConflict(_) => "ON CONFLICT",
                OnInsert::DuplicateKeyUpdate(_) => "ON DUPLICATE KEY UPDATE",
                _ => "conflict clause",
            };
            return Err(unsupported(format!("INSERT {clause} is not supported")));
        }
        if !assignments.is_empty() {
            return Err(unsupported("INSERT .. SET is not supported"));
        }
        if format_clause.is_some() {
            return Err(unsupported("INSERT .. FORMAT is not supported"));
        }
        let TableObject::TableName(table_name) = table else {
            return Err(unsupported("insert into table function is not supported"));
        };

        Ok(ast::Insert {
            table_name: self.object_name(table_name)?,
            columns: self.idents(columns),
            overwrite: overwrite || replace_into || matches!(or, Some(SqliteOnConflict::Replace)),
            source: source
                .map(|source| self.query(*source).map(Box::new))
                .transpose()?,
            returning: returning
                .into_iter()
                .flatten()
                .map(|item| self.select_item(item))
                .collect::<Result<_, _>>()?,
        })
    }

    fn target_table(
        &self,
        table: TableWithJoins,
        statement: &str,
    ) -> Result<ast::TableWithJoins, DatabaseError> {
        if !matches!(table.relation, TableFactor::Table { .. }) {
            return Err(unsupported(format!(
                "{statement} target must be a table: {:?}",
                table.relation
            )));
        }
        self.table_with_joins(table)
    }

    fn assignment(&self, assignment: Assignment) -> Result<ast::Assignment, DatabaseError> {
        Ok(ast::Assignment {
            target: match assignment.target {
                AssignmentTarget::ColumnName(name) => {
                    ast::AssignmentTarget::ColumnName(self.object_name(name)?)
                }
                AssignmentTarget::Tuple(names) => ast::AssignmentTarget::Tuple(
                    names
                        .into_iter()
                        .map(|name| self.object_name(name))
                        .collect::<Result<_, _>>()?,
                ),
            },
            value: self.expr(assignment.value)?,
        })
    }

    fn create_table(&self, create: CreateTable) -> Result<ast::CreateTable, DatabaseError> {
        let name = self.object_name(create.name)?;
        let columns = create
            .columns
            .into_iter()
            .map(|column| self.column_def(column, &name))
            .collect::<Result<_, _>>()?;
        let constraints = create
            .constraints
            .into_iter()
            .map(|constraint| self.table_constraint(constraint))
            .collect::<Result<_, _>>()?;

        Ok(ast::CreateTable {
            name,
            columns,
            constraints,
            if_not_exists: create.if_not_exists,
        })
    }

    /// What the column option mapper does with `option`.
    fn column_option_mapping(
        &self,
        context: &ColumnOptionContext<'_>,
        option: &ColumnOption,
    ) -> Result<ColumnOptionMapping, DatabaseError> {
        match self.options {
            Some(options) => options.map_column_option(context, option),
            None => Ok(ColumnOptionMapping::BuiltIn),
        }
    }

    fn column_def(
        &self,
        column: ColumnDef,
        table: &ast::ObjectName,
    ) -> Result<ast::ColumnDef, DatabaseError> {
        let column_span = span(column.span());
        let name = self.ident(column.name);
        let data_type = self.column_type(column.data_type)?;
        let context = ColumnOptionContext {
            table,
            column: &name,
            data_type: &data_type,
        };
        let mut options = Vec::with_capacity(column.options.len());
        for option in column.options {
            options.push(
                match self.column_option_mapping(&context, &option.option)? {
                    ColumnOptionMapping::Skip => continue,
                    ColumnOptionMapping::Map(option) => option,
                    ColumnOptionMapping::BuiltIn => match option.option {
                        ColumnOption::Null => ast::ColumnOption::Null,
                        ColumnOption::NotNull => ast::ColumnOption::NotNull,
                        ColumnOption::PrimaryKey(_) => ast::ColumnOption::PrimaryKey,
                        ColumnOption::Unique(unique) => {
                            check_unique_nulls(unique.nulls_distinct)?;
                            ast::ColumnOption::Unique
                        }
                        ColumnOption::Default(expr) => ast::ColumnOption::Default(self.expr(expr)?),
                        ColumnOption::Check(check) => ast::ColumnOption::Check(Box::new(
                            self.check_constraint(check, option.name)?,
                        )),
                        ColumnOption::ForeignKey(foreign_key) => ast::ColumnOption::ForeignKey(
                            Box::new(self.foreign_key_constraint(foreign_key, option.name)?),
                        ),
                        ColumnOption::DialectSpecific(tokens)
                            if matches!(
                                tokens.as_slice(),
                                [Token::Word(word)] if word.keyword == Keyword::AUTO_INCREMENT
                            ) =>
                        {
                            ast::ColumnOption::Identity
                        }
                        ColumnOption::Generated {
                            generated_as: GeneratedAs::ByDefault,
                            sequence_options,
                            generation_expr: None,
                            ..
                        } if sequence_options.as_ref().is_none_or(Vec::is_empty) => {
                            ast::ColumnOption::Identity
                        }
                        option => {
                            return Err(unsupported(format!(
                                "`Column` does not currently support this option: {option:?}"
                            )))
                        }
                    },
                },
            );
        }

        Ok(ast::ColumnDef {
            name,
            data_type,
            options,
            span: column_span,
        })
    }

    fn check_constraint(
        &self,
        check: CheckConstraint,
        option_name: Option<Ident>,
    ) -> Result<ast::CheckConstraint, DatabaseError> {
        if check.enforced == Some(false) {
            return Err(unsupported("CHECK constraints that are NOT ENFORCED"));
        }
        Ok(ast::CheckConstraint {
            name: check.name.or(option_name).map(|name| self.ident(name)),
            expr: self.expr(*check.expr)?,
        })
    }

    fn foreign_key_constraint(
        &self,
        foreign_key: ForeignKeyConstraint,
        option_name: Option<Ident>,
    ) -> Result<ast::ForeignKeyConstraint, DatabaseError> {
        let restricts = |action: Option<ReferentialAction>| {
            matches!(
                action,
                None | Some(ReferentialAction::Restrict | ReferentialAction::NoAction)
            )
        };
        let on_delete = match foreign_key.on_delete {
            Some(ReferentialAction::Cascade) => ForeignKeyAction::Cascade,
            Some(ReferentialAction::SetNull) => ForeignKeyAction::SetNull,
            Some(ReferentialAction::SetDefault) => ForeignKeyAction::SetDefault,
            _ => ForeignKeyAction::Restrict,
        };
        let on_update = match foreign_key.on_update {
            Some(ReferentialAction::Cascade) => ForeignKeyAction::Cascade,
            action if restricts(action) => ForeignKeyAction::Restrict,
            _ => {
                return Err(unsupported(
                    "foreign key ON UPDATE SET NULL and SET DEFAULT",
                ))
            }
        };
        if !matches!(
            foreign_key.match_kind,
            None | Some(ConstraintReferenceMatchKind::Simple)
        ) || foreign_key.characteristics.is_some()
        {
            return Err(unsupported("foreign key MATCH FULL/PARTIAL and DEFERRABLE"));
        }
        Ok(ast::ForeignKeyConstraint {
            name: foreign_key
                .name
                .or(option_name)
                .map(|name| self.ident(name)),
            index_name: foreign_key.index_name.map(|name| self.ident(name)),
            columns: foreign_key
                .columns
                .into_iter()
                .map(|name| self.ident(name))
                .collect(),
            foreign_table: self.object_name(foreign_key.foreign_table)?,
            referred_columns: foreign_key
                .referred_columns
                .into_iter()
                .map(|name| self.ident(name))
                .collect(),
            on_delete,
            on_update,
        })
    }

    fn change_column_options(
        &self,
        context: &ColumnOptionContext<'_>,
        options: Vec<ColumnOption>,
    ) -> Result<Vec<ast::ChangeColumnOption>, DatabaseError> {
        let mut changes = Vec::with_capacity(options.len());
        for option in options {
            changes.push(match self.column_option_mapping(context, &option)? {
                ColumnOptionMapping::Skip => continue,
                ColumnOptionMapping::Map(option) => change_column_option(option)?,
                ColumnOptionMapping::BuiltIn => match option {
                    ColumnOption::Null => ast::ChangeColumnOption::Null,
                    ColumnOption::NotNull => ast::ChangeColumnOption::NotNull,
                    ColumnOption::Default(expr) => {
                        ast::ChangeColumnOption::Default(self.expr(expr)?)
                    }
                    option => {
                        return Err(unsupported(format!(
                        "CHANGE/MODIFY COLUMN does not currently support this option: {option:?}"
                    )))
                    }
                },
            });
        }
        Ok(changes)
    }

    fn table_constraint(
        &self,
        constraint: TableConstraint,
    ) -> Result<ast::TableConstraint, DatabaseError> {
        match constraint {
            TableConstraint::PrimaryKey(primary) => self
                .key_columns(primary.columns)
                .map(ast::TableConstraint::PrimaryKey),
            TableConstraint::Unique(unique) => {
                check_unique_nulls(unique.nulls_distinct)?;
                self.key_columns(unique.columns)
                    .map(ast::TableConstraint::Unique)
            }
            TableConstraint::Index(index) => {
                if index.index_type.is_some() || !index.index_options.is_empty() {
                    return Err(unsupported("INDEX types and options"));
                }
                Ok(ast::TableConstraint::Index {
                    name: index.name.map(|name| self.ident(name)),
                    columns: self.key_columns(index.columns)?,
                })
            }
            TableConstraint::Check(check) => self
                .check_constraint(check, None)
                .map(|check| ast::TableConstraint::Check(Box::new(check))),
            TableConstraint::ForeignKey(foreign_key) => self
                .foreign_key_constraint(foreign_key, None)
                .map(|foreign_key| ast::TableConstraint::ForeignKey(Box::new(foreign_key))),
            constraint => Err(unsupported(format!(
                "this constraint is not supported: {constraint:?}"
            ))),
        }
    }

    fn alter_table_operation(
        &self,
        table: &ast::ObjectName,
        operation: AlterTableOperation,
    ) -> Result<ast::AlterTableOperation, DatabaseError> {
        Ok(match operation {
            AlterTableOperation::AddColumn {
                if_not_exists,
                column_def,
                ..
            } => ast::AlterTableOperation::AddColumn {
                if_not_exists,
                column_def: self.column_def(column_def, table)?,
            },
            AlterTableOperation::DropColumn {
                column_names,
                if_exists,
                ..
            } => {
                let [column_name] = <[Ident; 1]>::try_from(column_names)
                    .map_err(|_| unsupported("only dropping a single column is supported"))?;
                ast::AlterTableOperation::DropColumn {
                    column_name: self.ident(column_name),
                    if_exists,
                }
            }
            AlterTableOperation::AddConstraint {
                constraint,
                not_valid,
            } => {
                if not_valid {
                    return Err(unsupported("ADD CONSTRAINT ... NOT VALID"));
                }
                match constraint {
                    TableConstraint::Check(_) | TableConstraint::ForeignKey(_) => {
                        ast::AlterTableOperation::AddConstraint(self.table_constraint(constraint)?)
                    }
                    constraint => self.add_index(constraint)?,
                }
            }
            AlterTableOperation::DropConstraint {
                if_exists,
                name,
                drop_behavior: None,
            } => ast::AlterTableOperation::DropConstraint {
                name: self.ident(name),
                if_exists,
            },
            AlterTableOperation::DropForeignKey { name, .. } => {
                ast::AlterTableOperation::DropConstraint {
                    name: self.ident(name),
                    if_exists: false,
                }
            }
            AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => ast::AlterTableOperation::RenameColumn {
                old_column_name: self.ident(old_column_name),
                new_column_name: self.ident(new_column_name),
            },
            AlterTableOperation::AlterColumn { column_name, op } => {
                let op = match op {
                    AlterColumnOperation::SetDataType {
                        data_type, using, ..
                    } => {
                        if using.is_some() {
                            return Err(unsupported("ALTER COLUMN TYPE USING is not supported"));
                        }
                        ast::AlterColumnOperation::SetDataType(self.column_type(data_type)?)
                    }
                    AlterColumnOperation::SetDefault { value } => {
                        ast::AlterColumnOperation::SetDefault(self.expr(value)?)
                    }
                    AlterColumnOperation::DropDefault => ast::AlterColumnOperation::DropDefault,
                    AlterColumnOperation::SetNotNull => ast::AlterColumnOperation::SetNotNull,
                    AlterColumnOperation::DropNotNull => ast::AlterColumnOperation::DropNotNull,
                    op => {
                        return Err(unsupported(format!(
                            "unsupported alter column operation: {op:?}"
                        )))
                    }
                };
                ast::AlterTableOperation::AlterColumn {
                    column_name: self.ident(column_name),
                    op,
                }
            }
            AlterTableOperation::ModifyColumn {
                col_name,
                data_type,
                options,
                column_position,
            } => {
                if column_position.is_some() {
                    return Err(unsupported(
                        "MODIFY COLUMN does not currently support column positions",
                    ));
                }
                let column_name = self.ident(col_name);
                let data_type = self.column_type(data_type)?;
                let context = ColumnOptionContext {
                    table,
                    column: &column_name,
                    data_type: &data_type,
                };
                let options = self.change_column_options(&context, options)?;
                ast::AlterTableOperation::ModifyColumn {
                    column_name,
                    data_type,
                    options,
                }
            }
            AlterTableOperation::ChangeColumn {
                old_name,
                new_name,
                data_type,
                options,
                column_position,
            } => {
                if column_position.is_some() {
                    return Err(unsupported(
                        "CHANGE COLUMN does not currently support column positions",
                    ));
                }
                let new_name = self.ident(new_name);
                let data_type = self.column_type(data_type)?;
                let context = ColumnOptionContext {
                    table,
                    column: &new_name,
                    data_type: &data_type,
                };
                let options = self.change_column_options(&context, options)?;
                ast::AlterTableOperation::ChangeColumn {
                    old_name: self.ident(old_name),
                    new_name,
                    data_type,
                    options,
                }
            }
            AlterTableOperation::RenameTable {
                table_name: RenameTableNameKind::As(new_name) | RenameTableNameKind::To(new_name),
            } => ast::AlterTableOperation::RenameTable {
                new_name: self.object_name(new_name)?,
            },
            AlterTableOperation::DropIndex { name } => ast::AlterTableOperation::DropIndex {
                name: self.ident(name),
                if_exists: false,
            },
            AlterTableOperation::DropPrimaryKey { .. } => {
                return Err(unsupported(
                    "DROP PRIMARY KEY is not supported: the primary key is the storage key of every row",
                ))
            }
            op => return Err(unsupported(format!("AlertOperation: {op:?}"))),
        })
    }

    /// The index behind `ADD UNIQUE`, `ADD INDEX` or `ADD KEY`.
    fn add_index(
        &self,
        constraint: TableConstraint,
    ) -> Result<ast::AlterTableOperation, DatabaseError> {
        let btree_only = |index_type: &Option<IndexType>, options: &[IndexOption]| {
            index_type
                .as_ref()
                .is_none_or(|ty| matches!(ty, IndexType::BTree))
                && options
                    .iter()
                    .all(|option| matches!(option, IndexOption::Using(IndexType::BTree)))
        };
        let (name, columns, unique) = match constraint {
            TableConstraint::Unique(unique) => {
                check_unique_nulls(unique.nulls_distinct)?;
                if unique.characteristics.is_some()
                    || !btree_only(&unique.index_type, &unique.index_options)
                {
                    return Err(unsupported("ADD UNIQUE options"));
                }
                // MySQL names the index after `index_name`, else the constraint symbol.
                (unique.index_name.or(unique.name), unique.columns, true)
            }
            TableConstraint::Index(index) => {
                if !btree_only(&index.index_type, &index.index_options) {
                    return Err(unsupported("ADD INDEX options"));
                }
                (index.name, index.columns, false)
            }
            TableConstraint::PrimaryKey(_) => return Err(unsupported(
                "ADD PRIMARY KEY is not supported: the primary key is the storage key of every row",
            )),
            constraint => {
                return Err(unsupported(format!(
                    "`AlterTable` does not currently support adding this constraint: {constraint:?}"
                )))
            }
        };
        Ok(ast::AlterTableOperation::AddIndex {
            name: name.map(|name| self.ident(name)),
            columns: self.key_columns(columns)?,
            unique,
        })
    }

    fn create_index(&self, create: CreateIndex) -> Result<ast::CreateIndex, DatabaseError> {
        if create.concurrently
            || !create.include.is_empty()
            || create.nulls_distinct.is_some()
            || !create.with.is_empty()
            || create.predicate.is_some()
            || !create.alter_options.is_empty()
            || create
                .using
                .as_ref()
                .is_some_and(|ty| !matches!(ty, IndexType::BTree))
            || create
                .index_options
                .iter()
                .any(|option| !matches!(option, IndexOption::Using(IndexType::BTree)))
        {
            return Err(unsupported("CREATE INDEX options"));
        }
        let table_name = self.object_name(create.table_name)?;
        let name = create.name.ok_or(DatabaseError::InvalidIndex)?;
        let columns = create
            .columns
            .into_iter()
            .map(|column| {
                let options = &column.column.options;
                if column.operator_class.is_some()
                    || options.asc == Some(false)
                    || options.nulls_first.is_some()
                    || column.column.with_fill.is_some()
                {
                    return Err(unsupported("CREATE INDEX column options"));
                }
                Ok(match prefix_key_part(&column.column.expr) {
                    Some((ident, prefix_len)) => ast::IndexColumn {
                        expr: ast::Expr::Identifier(self.ident(ident.clone())),
                        prefix_len: Some(prefix_len),
                    },
                    None => ast::IndexColumn {
                        expr: self.expr(column.column.expr)?,
                        prefix_len: None,
                    },
                })
            })
            .collect::<Result<_, _>>()?;

        Ok(ast::CreateIndex {
            name: self.object_name(name)?,
            table_name,
            columns,
            unique: create.unique,
            if_not_exists: create.if_not_exists,
        })
    }

    fn key_columns(&self, columns: Vec<IndexColumn>) -> Result<Vec<ast::KeyColumn>, DatabaseError> {
        columns
            .into_iter()
            .map(|column| {
                let (name, prefix_len) = match column.column.expr {
                    Expr::Identifier(ident) => (ident, None),
                    expr => match prefix_key_part(&expr) {
                        Some((ident, prefix_len)) => (ident.clone(), Some(prefix_len)),
                        None => return Err(unsupported(
                            "only identifier columns are supported in `PRIMARY KEY/UNIQUE/INDEX`",
                        )),
                    },
                };
                Ok(ast::KeyColumn {
                    name: self.ident(name),
                    prefix_len,
                })
            })
            .collect()
    }
}

fn check_unique_nulls(option: NullsDistinctOption) -> Result<(), DatabaseError> {
    if option != NullsDistinctOption::None {
        return Err(unsupported("UNIQUE NULLS options"));
    }
    Ok(())
}

/// A prefix key part `col(n)` parses as a call.
fn prefix_key_part(expr: &Expr) -> Option<(&Ident, u32)> {
    let Expr::Function(func) = expr else {
        return None;
    };
    let [ObjectNamePart::Identifier(ident)] = func.name.0.as_slice() else {
        return None;
    };
    let FunctionArguments::List(list) = &func.args else {
        return None;
    };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value)))] = list.args.as_slice()
    else {
        return None;
    };
    let Value::Number(length, false) = &value.value else {
        return None;
    };
    let length = length.parse::<u32>().ok().filter(|len| *len > 0)?;
    let is_plain_call = !func.uses_odbc_syntax
        && matches!(func.parameters, FunctionArguments::None)
        && list.duplicate_treatment.is_none()
        && list.clauses.is_empty()
        && func.filter.is_none()
        && func.null_treatment.is_none()
        && func.over.is_none()
        && func.within_group.is_empty();
    is_plain_call.then_some((ident, length))
}

fn copy_format(options: Vec<CopyOption>) -> Result<ast::CopyFormat, DatabaseError> {
    let mut format = ast::CopyFormat::default();
    for option in options {
        match option {
            CopyOption::Format(name) => {
                debug_assert_eq!(name.value.to_lowercase(), "csv", "only support CSV format")
            }
            CopyOption::Delimiter(delimiter) => format.delimiter = delimiter,
            CopyOption::Header(header) => format.header = header,
            CopyOption::Quote(quote) => format.quote = quote,
            CopyOption::Escape(escape) => format.escape = Some(escape),
            option => return Err(unsupported(format!("copy option: {option:?}"))),
        }
    }
    Ok(format)
}

fn autocommit_value(values: &[Expr]) -> Result<bool, DatabaseError> {
    match values {
        [Expr::Value(value)] => match &value.value {
            Value::Number(n, _) if n == "0" => Some(false),
            Value::Number(n, _) if n == "1" => Some(true),
            Value::Boolean(value) => Some(*value),
            _ => None,
        },
        [Expr::Identifier(ident)] if ident.value.eq_ignore_ascii_case("on") => Some(true),
        [Expr::Identifier(ident)] if ident.value.eq_ignore_ascii_case("off") => Some(false),
        _ => None,
    }
    .ok_or_else(|| unsupported("autocommit must be 0, 1, ON or OFF"))
}

/// A mapped column option as a `MODIFY COLUMN` or `CHANGE COLUMN` option.
fn change_column_option(
    option: ast::ColumnOption,
) -> Result<ast::ChangeColumnOption, DatabaseError> {
    Ok(match option {
        ast::ColumnOption::Null => ast::ChangeColumnOption::Null,
        ast::ColumnOption::NotNull => ast::ChangeColumnOption::NotNull,
        ast::ColumnOption::Default(expr) => ast::ChangeColumnOption::Default(expr),
        option => {
            return Err(unsupported(format!(
                "CHANGE/MODIFY COLUMN does not currently support this option: {option:?}"
            )))
        }
    })
}

// GRCOV_EXCL_START
#[cfg(test)]
mod tests {
    use super::copy_format;
    use crate::ast;
    use crate::errors::DatabaseError;
    use crate::parser::generic::{parse_sql, Lower};
    use sqlparser::ast::{AlterTableOperation, CopyOption, Ident};

    fn assert_unsupported(err: DatabaseError, expected: &str) {
        let DatabaseError::UnsupportedStmt(message) = err else {
            panic!("expected unsupported statement, got {err:?}");
        };
        assert!(message.contains(expected), "{message}");
    }

    #[test]
    fn copy_format_reads_csv_options() -> Result<(), DatabaseError> {
        let format = copy_format(vec![
            CopyOption::Delimiter('|'),
            CopyOption::Header(true),
            CopyOption::Quote('\''),
            CopyOption::Escape('\\'),
        ])?;
        assert_eq!(
            format,
            ast::CopyFormat {
                delimiter: '|',
                quote: '\'',
                escape: Some('\\'),
                header: true,
            }
        );
        assert!(copy_format(vec![CopyOption::Null("NULL".to_string())]).is_err());
        assert_unsupported(parse_sql("copy t to stdout").unwrap_err(), "copy target");
        Ok(())
    }

    /// The operations of an `ALTER TABLE`, without spans.
    fn alter_operations(sql: &str) -> Vec<String> {
        let mut statements = parse_sql(sql).unwrap();
        let Some(ast::Statement::AlterTable(alter)) = statements.pop() else {
            panic!("expected ALTER TABLE: {sql}");
        };
        let mut operations = vec![format!("table {}", alter.name)];
        operations.extend(alter.operations.iter().map(|operation| match operation {
            ast::AlterTableOperation::RenameTable { new_name } => format!("rename to {new_name}"),
            ast::AlterTableOperation::AddIndex {
                name,
                columns,
                unique,
            } => {
                let columns = columns
                    .iter()
                    .map(|column| format!("{}{:?}", column.name, column.prefix_len))
                    .collect::<Vec<_>>();
                let name = name.as_ref().map(|name| name.value.as_str());
                format!("add index {name:?} {columns:?} unique: {unique}")
            }
            ast::AlterTableOperation::DropIndex { name, if_exists } => {
                format!("drop index {name} if exists: {if_exists}")
            }
            ast::AlterTableOperation::DropColumn { column_name, .. } => {
                format!("drop column {column_name}")
            }
            ast::AlterTableOperation::DropConstraint { name, if_exists } => {
                format!("drop constraint {name} if exists: {if_exists}")
            }
            ast::AlterTableOperation::AddConstraint(ast::TableConstraint::ForeignKey(
                foreign_key,
            )) => {
                fn names(idents: &[ast::Ident]) -> Vec<&str> {
                    idents.iter().map(|ident| ident.value.as_str()).collect()
                }
                format!(
                    "add foreign key {:?} {:?} references {} {:?}",
                    foreign_key.name.as_ref().map(|name| name.value.as_str()),
                    names(&foreign_key.columns),
                    foreign_key.foreign_table,
                    names(&foreign_key.referred_columns)
                )
            }
            operation => format!("{operation:?}"),
        }));
        operations
    }

    fn check_names(statements: Vec<ast::Statement>) -> Vec<Option<String>> {
        let [ast::Statement::CreateTable(create)] = statements.as_slice() else {
            panic!("expected a single CREATE TABLE, got {statements:?}");
        };
        let columns = create.columns.iter().flat_map(|column| &column.options);
        let tables = create.constraints.iter();
        columns
            .filter_map(|option| match option {
                ast::ColumnOption::Check(check) => Some(&**check),
                _ => None,
            })
            .chain(tables.filter_map(|constraint| match constraint {
                ast::TableConstraint::Check(check) => Some(&**check),
                _ => None,
            }))
            .map(|check| check.name.as_ref().map(|name| name.value.clone()))
            .collect()
    }

    #[test]
    fn create_table_lowers_check_constraints() -> Result<(), DatabaseError> {
        let sql = "create table t (a int check (a > 0), b int constraint b_pos check (b > 0), \
                   check (a < b), constraint a_small check (a < 10))";
        let expected = vec![
            None,
            Some("b_pos".to_string()),
            None,
            Some("a_small".to_string()),
        ];
        assert_eq!(check_names(parse_sql(sql)?), expected);
        #[cfg(feature = "sqlite-parser")]
        assert_eq!(
            check_names(crate::parser::sqlite::parse_sql(sql)?),
            expected
        );

        assert_unsupported(
            parse_sql("create table t (a int, check (a > 0) not enforced)").unwrap_err(),
            "NOT ENFORCED",
        );
        Ok(())
    }

    #[test]
    fn insert_default_values_lowers_without_source() -> Result<(), DatabaseError> {
        fn check(statements: Vec<ast::Statement>) {
            let [ast::Statement::Insert(insert)] = statements.as_slice() else {
                panic!("expected INSERT: {statements:?}");
            };
            assert!(insert.source.is_none());
            assert!(insert.columns.is_empty());
        }

        check(parse_sql("insert into t default values")?);
        #[cfg(feature = "sqlite-parser")]
        check(crate::parser::sqlite::parse_sql(
            "insert into t default values",
        )?);
        Ok(())
    }

    #[test]
    fn alter_table_lowers_each_operation() {
        let cases = [
            (
                "alter table t1 rename to t2",
                vec!["table t1", "rename to t2"],
            ),
            ("rename table t1 to t2", vec!["table t1", "rename to t2"]),
            (
                "alter table t1 add unique (c1, c2(4)), add constraint uk unique (c3)",
                vec![
                    "table t1",
                    "add index None [\"c1None\", \"c2Some(4)\"] unique: true",
                    "add index Some(\"uk\") [\"c3None\"] unique: true",
                ],
            ),
            (
                "alter table t1 drop constraint if exists uk, drop column c4",
                vec![
                    "table t1",
                    "drop constraint uk if exists: true",
                    "drop column c4",
                ],
            ),
            (
                "alter table t1 add constraint c foreign key (c1) references t2 (c1), \
                 add foreign key (c2, c3) references t3",
                vec![
                    "table t1",
                    "add foreign key Some(\"c\") [\"c1\"] references t2 [\"c1\"]",
                    "add foreign key None [\"c2\", \"c3\"] references t3 []",
                ],
            ),
        ];
        for (sql, expected) in cases {
            assert_eq!(alter_operations(sql), expected, "{sql}");
        }

        for (sql, expected) in [
            (
                "rename table t1 to t2, t3 to t4",
                "only renaming a single table",
            ),
            ("alter table t1 add primary key (c1)", "ADD PRIMARY KEY"),
        ] {
            assert_unsupported(parse_sql(sql).unwrap_err(), expected);
        }
    }

    #[test]
    fn alter_table_rejects_dropping_several_columns() {
        let operation = AlterTableOperation::DropColumn {
            has_column_keyword: true,
            column_names: vec![Ident::new("c1"), Ident::new("c2")],
            if_exists: false,
            drop_behavior: None,
        };
        assert_unsupported(
            Lower {
                types: None,
                options: None,
                set_autocommit: false,
            }
            .alter_table_operation(&ast::ObjectName(vec![ast::Ident::new("t1")]), operation)
            .unwrap_err(),
            "only dropping a single column",
        );
    }
}
// GRCOV_EXCL_STOP
