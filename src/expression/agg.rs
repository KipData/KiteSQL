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

use crate::expression::function::aggregate::ArcAggFunctionImpl;
use crate::types::{CharLengthUnits, LogicalType};
use kite_sql_serde_macros::ReferenceSerialization;

#[derive(Debug, Clone, PartialEq, Eq, Hash, ReferenceSerialization)]
pub enum AggKind {
    Avg,
    Max,
    Min,
    Sum,
    Count,
    /// SQLite `total()`: a float sum that is 0.0, not NULL, over no rows.
    Total,
    /// SQLite `group_concat()`: non-NULL values joined with `,`.
    GroupConcat,
    /// A user-defined aggregate.
    Udf(ArcAggFunctionImpl),
}

impl AggKind {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        match name {
            "avg" => Some(Self::Avg),
            "max" => Some(Self::Max),
            "min" => Some(Self::Min),
            "sum" => Some(Self::Sum),
            "count" => Some(Self::Count),
            "total" => Some(Self::Total),
            "group_concat" => Some(Self::GroupConcat),
            _ => None,
        }
    }

    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Avg => "avg",
            Self::Max => "max",
            Self::Min => "min",
            Self::Sum => "sum",
            Self::Count => "count",
            Self::Total => "total",
            Self::GroupConcat => "group_concat",
            Self::Udf(function) => &function.summary().name,
        }
    }

    pub(crate) fn row_args(&self, args: usize) -> usize {
        match self {
            AggKind::GroupConcat => 1,
            AggKind::Udf(function) => function.row_args(args).min(args),
            _ => args,
        }
    }

    pub(crate) fn takes_separator(&self) -> bool {
        match self {
            AggKind::GroupConcat => true,
            AggKind::Udf(function) => function.takes_separator(),
            _ => false,
        }
    }

    pub(crate) fn return_type(&self, arg: &LogicalType) -> LogicalType {
        match self {
            Self::Count => LogicalType::Bigint,
            // Text is summed by its numeric prefix, as in SQLite.
            Self::Sum if matches!(arg, LogicalType::Varchar(..) | LogicalType::Char(..)) => {
                LogicalType::Double
            }
            Self::Sum | Self::Min | Self::Max => arg.clone(),
            // An exact average of exact values, as in PostgreSQL; others are averaged as floats.
            Self::Avg if matches!(arg, LogicalType::Decimal(..)) => {
                LogicalType::Decimal(None, None)
            }
            Self::Avg | Self::Total => LogicalType::Double,
            Self::GroupConcat => LogicalType::Varchar(None, CharLengthUnits::Characters),
            Self::Udf(function) => function.return_type().clone(),
        }
    }

    pub fn allow_distinct(&self) -> bool {
        match self {
            AggKind::Avg => true,
            AggKind::Max => false,
            AggKind::Min => false,
            AggKind::Sum => true,
            AggKind::Count => true,
            AggKind::Total => true,
            AggKind::GroupConcat => true,
            AggKind::Udf(_) => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ReferenceSerialization)]
pub struct AggOrder {
    pub asc: bool,
    pub nulls_first: bool,
}
