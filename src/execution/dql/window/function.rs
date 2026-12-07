// Copyright 2024 KipData/KiteSQL
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::errors::DatabaseError;
use crate::execution::dql::aggregate::{create_accumulator, Accumulator, AggArgs};
use crate::expression::agg::AggKind;
use crate::expression::window::WindowFunctionKind;
use crate::maybe_async::MaybeSend;
use crate::planner::ExprRef;
use crate::planner::MetaArena;
use crate::types::tuple::TupleImpl;
use crate::types::value::DataValue;
use crate::types::LogicalType;
use std::ops::Range;

pub(super) trait WindowFunction: MaybeSend {
    fn reset(&mut self) -> Result<(), DatabaseError> {
        Ok(())
    }

    fn evaluate(
        &mut self,
        rows: &mut [(usize, TupleImpl)],
        peer: Range<usize>,
        peer_start: usize,
        peer_index: usize,
        output_position: usize,
        arena: &(dyn MetaArena + '_),
    ) -> Result<(), DatabaseError>;
}

struct RowNumber;

impl WindowFunction for RowNumber {
    fn evaluate(
        &mut self,
        rows: &mut [(usize, TupleImpl)],
        peer: Range<usize>,
        _peer_start: usize,
        _peer_index: usize,
        output_position: usize,
        _arena: &(dyn MetaArena + '_),
    ) -> Result<(), DatabaseError> {
        for (row_index, row) in &mut rows[peer] {
            row[output_position] = DataValue::Int64((*row_index + 1) as i64);
        }
        Ok(())
    }
}

struct Rank {
    dense: bool,
}

impl WindowFunction for Rank {
    fn evaluate(
        &mut self,
        rows: &mut [(usize, TupleImpl)],
        peer: Range<usize>,
        peer_start: usize,
        peer_index: usize,
        output_position: usize,
        _arena: &(dyn MetaArena + '_),
    ) -> Result<(), DatabaseError> {
        let rank = if self.dense {
            peer_index + 1
        } else {
            peer_start + 1
        };
        for (_, row) in &mut rows[peer] {
            row[output_position] = DataValue::Int64(rank as i64);
        }
        Ok(())
    }
}

struct Aggregate {
    kind: AggKind,
    ty: LogicalType,
    args: Vec<ExprRef>,
    accumulator: Option<Box<dyn Accumulator>>,
}

impl WindowFunction for Aggregate {
    fn reset(&mut self) -> Result<(), DatabaseError> {
        self.accumulator = None;
        Ok(())
    }

    fn evaluate(
        &mut self,
        rows: &mut [(usize, TupleImpl)],
        peer: Range<usize>,
        _peer_start: usize,
        _peer_index: usize,
        output_position: usize,
        arena: &(dyn MetaArena + '_),
    ) -> Result<(), DatabaseError> {
        let accumulator = match &mut self.accumulator {
            Some(accumulator) => accumulator,
            accumulator => accumulator.insert(create_accumulator(
                self.kind.clone(),
                &self.ty,
                false,
                &self.args,
                &[],
                arena,
            )?),
        };
        for (_, row) in &rows[peer.clone()] {
            accumulator.update_value(&AggArgs::Row {
                exprs: &self.args,
                row,
                arena,
            })?;
        }
        accumulator.evaluate()?;
        let result = accumulator.result();
        for (_, row) in &mut rows[peer] {
            // SAFETY: the rows only pass through this execution, as the values they were read with.
            row[output_position] = unsafe { result.clone_in_txn() };
        }
        Ok(())
    }
}

pub(super) fn new(
    kind: WindowFunctionKind,
    args: Vec<ExprRef>,
    ty: LogicalType,
) -> Box<dyn WindowFunction> {
    match kind {
        WindowFunctionKind::RowNumber => Box::new(RowNumber),
        WindowFunctionKind::Rank => Box::new(Rank { dense: false }),
        WindowFunctionKind::DenseRank => Box::new(Rank { dense: true }),
        WindowFunctionKind::Aggregate(kind) => {
            assert!(
                !args.is_empty(),
                "a window aggregate takes its value as an argument"
            );
            Box::new(Aggregate {
                kind,
                ty,
                args,
                accumulator: None,
            })
        }
    }
}
