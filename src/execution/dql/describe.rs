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

use crate::catalog::{ColumnCatalog, ColumnRef, TableId};
use crate::errors::DatabaseError;
use crate::execution::{ExecBuilder, ExecContext, ExecNode, ExecutorNode, ReadExecutor};
use crate::planner::operator::describe::DescribeOperator;
use crate::planner::{ExecMetaArena, MetaArena};
use crate::storage::StorageTransaction;
use crate::types::value::{DataValue, Utf8Type};
use crate::types::visitor::{TypeDisplayVisitor, TypeVisitorRef};
use crate::types::CharLengthUnits;
use std::sync::LazyLock;

static PRIMARY_KEY_TYPE: LazyLock<DataValue> = LazyLock::new(|| DataValue::Utf8 {
    value: "PRIMARY".into(),
    ty: Utf8Type::Variable(None),
    unit: CharLengthUnits::Characters,
});

static UNIQUE_KEY_TYPE: LazyLock<DataValue> = LazyLock::new(|| DataValue::Utf8 {
    value: "UNIQUE".into(),
    ty: Utf8Type::Variable(None),
    unit: CharLengthUnits::Characters,
});

static EMPTY_KEY_TYPE: LazyLock<DataValue> = LazyLock::new(|| DataValue::Utf8 {
    value: "EMPTY".into(),
    ty: Utf8Type::Variable(None),
    unit: CharLengthUnits::Characters,
});

pub struct Describe {
    table_id: TableId,
    type_visitor: TypeVisitorRef,
    columns: Option<Vec<ColumnRef>>,
    cursor: usize,
}

impl From<&DescribeOperator> for Describe {
    fn from(op: &DescribeOperator) -> Self {
        Describe {
            table_id: op.table_id,
            type_visitor: op.type_visitor,
            columns: None,
            cursor: 0,
        }
    }
}

impl<'a> ReadExecutor<'a> for Describe {
    type Input = &'a DescribeOperator;

    fn into_executor<B: ExecBuilder>(
        input: Self::Input,
        _arena: &mut B,
        _plan_arena: &(dyn MetaArena + 'a),
    ) -> ExecNode<'a> {
        let executor = Describe::from(input);
        ExecNode::Describe(Box::new(executor))
    }
}

#[maybe_async]
impl<'a, T: StorageTransaction + 'a> ExecutorNode<'a, T> for Describe {
    async fn reset<A: MetaArena + 'a>(
        &mut self,
        _arena: &mut ExecContext<'_, 'a, '_, T>,
        _plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        self.columns = None;
        self.cursor = 0;
        Ok(())
    }

    async fn next_tuple<A: MetaArena + 'a>(
        &mut self,
        arena: &mut ExecContext<'_, 'a, '_, T>,
        plan_arena: &mut ExecMetaArena<A>,
    ) -> Result<(), DatabaseError> {
        if self.columns.is_none() {
            let table = arena
                .table_cache()
                .get(&self.table_id)
                .ok_or(DatabaseError::TableNotFound)?;
            self.columns = Some(table.columns().copied().collect());
        }

        let Some(column_ref) = self
            .columns
            .as_ref()
            .and_then(|columns| columns.get(self.cursor))
            .copied()
        else {
            arena.finish();
            return Ok(());
        };

        self.cursor += 1;
        let column = plan_arena.column(column_ref);
        let default = describe_default(column, plan_arena);

        let output = arena.output_tuple_mut();
        output.pk = None;
        output.values.clear();
        fill_describe_row(&mut output.values, column, &*self.type_visitor, default);

        arena.resume();
        Ok(())
    }
}

fn describe_default(column: &ColumnCatalog, arena: &(dyn MetaArena + '_)) -> String {
    column
        .desc()
        .default
        .as_ref()
        .map(|expr| expr.output_name(arena))
        .unwrap_or_else(|| "NULL".to_string())
}

fn fill_describe_row(
    values: &mut Vec<DataValue>,
    column: &ColumnCatalog,
    type_visitor: &dyn TypeDisplayVisitor,
    default: String,
) {
    let datatype = column.datatype();

    values.push(DataValue::Utf8 {
        value: column.name().to_string().into(),
        ty: Utf8Type::Variable(None),
        unit: CharLengthUnits::Characters,
    });
    values.push(DataValue::Utf8 {
        value: datatype.display_with(type_visitor).to_string().into(),
        ty: Utf8Type::Variable(None),
        unit: CharLengthUnits::Characters,
    });
    values.push(DataValue::Utf8 {
        value: datatype
            .raw_len()
            .map(|len| len.to_string())
            .unwrap_or_else(|| "variable".to_string())
            .into(),
        ty: Utf8Type::Variable(None),
        unit: CharLengthUnits::Characters,
    });
    values.push(DataValue::Utf8 {
        value: column.nullable().to_string().into(),
        ty: Utf8Type::Variable(None),
        unit: CharLengthUnits::Characters,
    });
    values.push(key_value(column));
    values.push(DataValue::Utf8 {
        value: default.into(),
        ty: Utf8Type::Variable(None),
        unit: CharLengthUnits::Characters,
    });
}

fn key_value(column: &ColumnCatalog) -> DataValue {
    if column.desc().is_primary() {
        PRIMARY_KEY_TYPE.clone()
    } else if column.desc().is_unique() {
        UNIQUE_KEY_TYPE.clone()
    } else {
        EMPTY_KEY_TYPE.clone()
    }
}
