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

//! SQL parsers that turn SQL text into KiteSQL's [`ast`](crate::ast).

mod mapper;

pub use mapper::{ColumnOptionContext, ColumnOptionMapper, ColumnOptionMapping, DataTypeMapper};

#[cfg(feature = "parser")]
pub mod generic;
#[cfg(feature = "sqlite-parser")]
pub mod sqlite;
