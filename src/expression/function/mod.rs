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

use crate::errors::DatabaseError;
use crate::types::LogicalType;
use kite_sql_serde_macros::ReferenceSerialization;
use std::borrow::Borrow;
use std::sync::Arc;

pub mod scala;
pub mod table;

#[derive(Debug, Eq, PartialEq, Hash, Clone, PartialOrd, Ord, ReferenceSerialization)]
pub struct FunctionSummary {
    pub name: Arc<str>,
    pub arg_types: Vec<LogicalType>,
}

impl FunctionSummary {
    pub(crate) fn check_arg_types(&self) -> Result<(), DatabaseError> {
        for ty in &self.arg_types {
            if matches!(
                ty,
                LogicalType::Char(..)
                    | LogicalType::Varchar(Some(_), _)
                    | LogicalType::Varbinary(Some(_))
                    | LogicalType::Time(Some(_))
                    | LogicalType::TimeStamp(Some(_), _)
                    | LogicalType::Decimal(Some(_), _)
                    | LogicalType::Decimal(_, Some(_))
            ) {
                return Err(DatabaseError::InvalidValue(format!(
                    "function `{}` parameter type {ty} must not declare a length or precision",
                    self.name
                )));
            }
        }
        Ok(())
    }
}

/// Functions kept sorted by `FunctionSummary`: overloads of one name are
/// adjacent and ordered from the narrowest argument types to the widest.
#[derive(Debug)]
pub struct FunctionRegistry<V>(Vec<(FunctionSummary, V)>);

impl<V> Default for FunctionRegistry<V> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<V> FunctionRegistry<V> {
    pub(crate) fn insert(&mut self, summary: FunctionSummary, value: V) {
        match self.0.binary_search_by(|(s, _)| s.cmp(&summary)) {
            Ok(i) => self.0[i].1 = value,
            Err(i) => self.0.insert(i, (summary, value)),
        }
    }

    pub(crate) fn get(&self, summary: &FunctionSummary) -> Option<&V> {
        let i = self.0.binary_search_by(|(s, _)| s.cmp(summary)).ok()?;
        Some(&self.0[i].1)
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        self.0.iter().map(|(_, v)| v)
    }

    pub(crate) fn resolve<T, I>(
        &self,
        name: &str,
        arg_types: I,
    ) -> Result<(&FunctionSummary, &V), I>
    where
        T: Borrow<LogicalType>,
        I: ExactSizeIterator<Item = T> + Clone,
    {
        let start = self.0.partition_point(|(s, _)| s.name.as_ref() < name);
        self.0[start..]
            .iter()
            .take_while(|(s, _)| s.name.as_ref() == name)
            .find(|(s, _)| {
                s.arg_types.len() == arg_types.len()
                    && arg_types
                        .clone()
                        .zip(&s.arg_types)
                        .all(|(arg, param)| Self::accepts(arg.borrow(), param))
            })
            .map(|(s, v)| (s, v))
            .ok_or(arg_types)
    }

    /// `can_implicit_cast` limited to the narrow -> wide direction. This drops
    /// `DATETIME`/`TIMESTAMP -> DATE`, which would silently cut the time part.
    fn accepts(arg: &LogicalType, param: &LogicalType) -> bool {
        matches!(
            (arg, param),
            (LogicalType::Varchar(..), LogicalType::Varchar(None, _))
        ) || (arg <= param && LogicalType::can_implicit_cast(arg, param))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::CharLengthUnits;

    fn summary(name: &str, arg_types: Vec<LogicalType>) -> FunctionSummary {
        FunctionSummary {
            name: name.into(),
            arg_types,
        }
    }

    fn resolve(
        registry: &FunctionRegistry<&'static str>,
        arg: LogicalType,
    ) -> Option<&'static str> {
        registry.resolve("f", [arg].iter()).map(|(_, v)| *v).ok()
    }

    #[test]
    fn test_resolve_prefers_narrowest_overload() {
        let varchar = |len| LogicalType::Varchar(len, CharLengthUnits::Characters);
        let mut registry = FunctionRegistry::default();
        // Inserted out of order: the registry keeps each name group sorted.
        registry.insert(summary("f", vec![varchar(None)]), "f_varchar");
        registry.insert(summary("f", vec![LogicalType::Double]), "f_double");
        registry.insert(summary("f", vec![LogicalType::DateTime]), "f_datetime");
        registry.insert(summary("f", vec![LogicalType::Bigint]), "f_bigint");
        registry.insert(summary("g", vec![LogicalType::Tinyint]), "g_tinyint");
        registry.insert(summary("e", vec![LogicalType::Integer]), "e_integer");
        // `DATETIME -> DATE` is an implicit cast against the sort order.
        registry.insert(summary("d", vec![LogicalType::DateTime]), "d_datetime");
        registry.insert(summary("d", vec![LogicalType::Date]), "d_date");
        registry.insert(summary("c", vec![LogicalType::Date]), "c_date");

        assert_eq!(resolve(&registry, LogicalType::Bigint), Some("f_bigint"));
        assert_eq!(resolve(&registry, LogicalType::Integer), Some("f_bigint"));
        assert_eq!(resolve(&registry, LogicalType::Float), Some("f_double"));
        assert_eq!(resolve(&registry, LogicalType::Date), Some("f_datetime"));
        assert_eq!(resolve(&registry, varchar(Some(20))), Some("f_varchar"));
        assert_eq!(resolve(&registry, LogicalType::Boolean), None);
        // Other names and arities are never candidates.
        assert_eq!(resolve(&registry, LogicalType::Tinyint), Some("f_bigint"));
        assert!(registry
            .resolve("f", [LogicalType::Integer, LogicalType::Integer].iter())
            .is_err());
        assert!(registry
            .resolve("h", [LogicalType::Integer].iter())
            .is_err());
        // An exact signature is the first accepting overload.
        let d = |arg: LogicalType| registry.resolve("d", [arg].iter()).map(|(_, v)| *v).ok();
        assert_eq!(d(LogicalType::DateTime), Some("d_datetime"));
        assert_eq!(d(LogicalType::Date), Some("d_date"));
        // Casts against the sort order (lossy `DATETIME`/`TIMESTAMP -> DATE`)
        // are not used for resolution.
        let c = |arg: LogicalType| registry.resolve("c", [arg].iter()).map(|(_, v)| *v).ok();
        assert_eq!(c(LogicalType::Date), Some("c_date"));
        assert_eq!(c(LogicalType::DateTime), None);
        assert_eq!(c(LogicalType::TimeStamp(None, false)), None);

        // `get` stays an exact lookup; re-inserting a summary replaces its value.
        assert_eq!(
            registry.get(&summary("f", vec![LogicalType::Integer])),
            None
        );
        registry.insert(summary("f", vec![LogicalType::Bigint]), "f_bigint_2");
        assert_eq!(resolve(&registry, LogicalType::Integer), Some("f_bigint_2"));
        assert_eq!(registry.values().count(), 9);
    }

    #[test]
    fn test_check_arg_types_rejects_length_and_precision() {
        let check = |ty: LogicalType| summary("f", vec![ty]).check_arg_types().is_ok();
        let unit = CharLengthUnits::Characters;

        assert!(check(LogicalType::Varchar(None, unit)));
        assert!(check(LogicalType::Varbinary(None)));
        assert!(check(LogicalType::Time(None)));
        assert!(check(LogicalType::TimeStamp(None, true)));
        assert!(check(LogicalType::Decimal(None, None)));
        assert!(check(LogicalType::Bigint));

        assert!(!check(LogicalType::Char(1, unit)));
        assert!(!check(LogicalType::Varchar(Some(20), unit)));
        assert!(!check(LogicalType::Varbinary(Some(8))));
        assert!(!check(LogicalType::Time(Some(3))));
        assert!(!check(LogicalType::TimeStamp(Some(3), false)));
        assert!(!check(LogicalType::Decimal(Some(10), None)));
        assert!(!check(LogicalType::Decimal(None, Some(2))));
    }
}
