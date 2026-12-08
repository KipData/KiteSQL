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
use std::cmp::Ordering;
use std::sync::Arc;

pub mod aggregate;
pub mod scala;
pub mod table;

#[derive(Debug, Eq, PartialEq, Hash, Clone, ReferenceSerialization)]
pub struct FunctionSummary {
    pub name: Arc<str>,
    pub arg_types: Vec<LogicalType>,
    pub variadic: bool,
}

impl FunctionSummary {
    pub(crate) fn accepts_arity(&self, n: usize) -> bool {
        if self.variadic {
            n >= self.arg_types.len()
        } else {
            n == self.arg_types.len()
        }
    }

    pub(crate) fn param_types(&self, n: usize) -> impl Iterator<Item = &LogicalType> {
        let extra = if self.variadic {
            n.saturating_sub(self.arg_types.len())
        } else {
            0
        };
        self.arg_types
            .iter()
            .chain(self.arg_types.last().into_iter().cycle().take(extra))
            .take(n)
    }

    pub(crate) fn check_name(&self) -> Result<(), DatabaseError> {
        if self.name.chars().any(char::is_uppercase) {
            return Err(DatabaseError::InvalidValue(format!(
                "function `{}` must have a lowercase name",
                self.name
            )));
        }
        Ok(())
    }

    pub(crate) fn check_arg_types(&self) -> Result<(), DatabaseError> {
        if self.variadic && self.arg_types.is_empty() {
            return Err(DatabaseError::InvalidValue(format!(
                "variadic function `{}` must declare a parameter to repeat",
                self.name
            )));
        }
        for ty in &self.arg_types {
            if !ty.is_unbounded() {
                return Err(DatabaseError::InvalidValue(format!(
                    "function `{}` parameter type {ty} must not declare a length or precision",
                    self.name
                )));
            }
        }
        Ok(())
    }
}

fn cast_rank(ty: &LogicalType) -> u8 {
    match ty {
        LogicalType::SqlNull => 0,
        LogicalType::Boolean => 1,
        LogicalType::Tinyint => 2,
        LogicalType::UTinyint => 3,
        LogicalType::Smallint => 4,
        LogicalType::USmallint => 5,
        LogicalType::Integer => 6,
        LogicalType::UInteger => 7,
        LogicalType::Bigint => 8,
        LogicalType::UBigint => 9,
        LogicalType::Float => 10,
        LogicalType::Double => 11,
        LogicalType::Date => 12,
        LogicalType::Time(_) => 13,
        LogicalType::DateTime => 14,
        LogicalType::TimeStamp(..) => 15,
        LogicalType::Decimal(..) => 16,
        LogicalType::Tuple(_) => 17,
        LogicalType::Varbinary(_) => 18,
        LogicalType::Char(..) => 19,
        LogicalType::Varchar(..) => 20,
        LogicalType::Any => 21,
    }
}

fn cmp_summary(a: &FunctionSummary, b: &FunctionSummary) -> Ordering {
    a.name
        .cmp(&b.name)
        .then_with(|| {
            a.arg_types
                .iter()
                .map(cast_rank)
                .cmp(b.arg_types.iter().map(cast_rank))
        })
        .then_with(|| a.arg_types.cmp(&b.arg_types))
        .then_with(|| a.variadic.cmp(&b.variadic))
}

#[derive(Debug)]
pub struct FunctionRegistry<V>(Vec<(FunctionSummary, V)>);

impl<V> Default for FunctionRegistry<V> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<V> FunctionRegistry<V> {
    pub(crate) fn insert(&mut self, summary: FunctionSummary, value: V) {
        match self.0.binary_search_by(|(s, _)| cmp_summary(s, &summary)) {
            Ok(i) => self.0[i].1 = value,
            Err(i) => self.0.insert(i, (summary, value)),
        }
    }

    pub(crate) fn get(&self, summary: &FunctionSummary) -> Option<&V> {
        let i = self
            .0
            .binary_search_by(|(s, _)| cmp_summary(s, summary))
            .ok()?;
        Some(&self.0[i].1)
    }

    pub(crate) fn contains_name(&self, name: &str) -> bool {
        let start = self.0.partition_point(|(s, _)| s.name.as_ref() < name);
        self.0
            .get(start)
            .is_some_and(|(s, _)| s.name.as_ref() == name)
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        self.0.iter().map(|(_, v)| v)
    }

    pub(crate) fn resolve<T, I>(
        &self,
        name: &str,
        arg_types: &I,
    ) -> Result<Option<(&FunctionSummary, &V)>, DatabaseError>
    where
        T: Borrow<LogicalType>,
        I: ExactSizeIterator<Item = T> + Clone,
    {
        let start = self.0.partition_point(|(s, _)| s.name.as_ref() < name);
        let end = start + self.0[start..].partition_point(|(s, _)| s.name.as_ref() == name);
        let mut best = None;
        let mut ambiguous = false;
        let candidates = || {
            self.0[start..end].iter().filter(|(s, _)| {
                s.accepts_arity(arg_types.len())
                    && arg_types
                        .clone()
                        .zip(s.param_types(arg_types.len()))
                        .all(|(arg, param)| Self::accepts(arg.borrow(), param))
            })
        };
        for candidate in candidates() {
            let Some(current) = best else {
                best = Some(candidate);
                continue;
            };
            match (
                Self::prefers(arg_types.clone(), &current.0, &candidate.0),
                Self::prefers(arg_types.clone(), &candidate.0, &current.0),
            ) {
                // Same parameter types for this call: a fixed arity beats a variadic one.
                (true, true) => {
                    if current.0.variadic && !candidate.0.variadic {
                        best = Some(candidate);
                    }
                }
                (true, false) => (),
                (false, true) => {
                    best = Some(candidate);
                    ambiguous = false;
                }
                (false, false) => ambiguous = true,
            }
        }
        if let Some(best) = best {
            if arg_types.len() > 1
                && arg_types
                    .clone()
                    .any(|arg| *arg.borrow() == LogicalType::SqlNull)
            {
                ambiguous =
                    candidates().any(|other| !Self::prefers(arg_types.clone(), &best.0, &other.0));
            }
        }
        if ambiguous {
            return Err(DatabaseError::AmbiguousFunction(name.to_string()));
        }
        Ok(best.map(|(s, v)| (s, v)))
    }

    fn prefers<T: Borrow<LogicalType>>(
        arg_types: impl ExactSizeIterator<Item = T>,
        a: &FunctionSummary,
        b: &FunctionSummary,
    ) -> bool {
        let n = arg_types.len();
        arg_types
            .zip(a.param_types(n).zip(b.param_types(n)))
            .all(|(arg, (a, b))| {
                if *arg.borrow() == LogicalType::SqlNull {
                    cast_rank(a) >= cast_rank(b)
                } else {
                    cast_rank(a) <= cast_rank(b)
                }
            })
    }

    fn accepts(arg: &LogicalType, param: &LogicalType) -> bool {
        *param == LogicalType::Any
            || arg.unbounded().is_some_and(|ty| ty.as_ref() == param)
            || (cast_rank(arg) <= cast_rank(param) && LogicalType::can_implicit_cast(arg, param))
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
            variadic: false,
        }
    }

    fn variadic(name: &str, arg_types: Vec<LogicalType>) -> FunctionSummary {
        FunctionSummary {
            variadic: true,
            ..summary(name, arg_types)
        }
    }

    fn found(
        registry: &FunctionRegistry<&'static str>,
        name: &str,
        args: &[LogicalType],
    ) -> Option<&'static str> {
        registry
            .resolve(name, &args.iter())
            .unwrap()
            .map(|(_, v)| *v)
    }

    fn resolve(
        registry: &FunctionRegistry<&'static str>,
        arg: LogicalType,
    ) -> Option<&'static str> {
        found(registry, "f", &[arg])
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
        // `DATETIME -> DATE` is an implicit cast against the cast rank.
        registry.insert(summary("d", vec![LogicalType::DateTime]), "d_datetime");
        registry.insert(summary("d", vec![LogicalType::Date]), "d_date");
        registry.insert(summary("c", vec![LogicalType::Date]), "c_date");
        registry.insert(summary("k", vec![LogicalType::Time(None)]), "k_time");

        assert_eq!(resolve(&registry, LogicalType::Bigint), Some("f_bigint"));
        assert_eq!(resolve(&registry, LogicalType::Integer), Some("f_bigint"));
        assert_eq!(resolve(&registry, LogicalType::Float), Some("f_double"));
        assert_eq!(resolve(&registry, LogicalType::Date), Some("f_datetime"));
        assert_eq!(resolve(&registry, varchar(Some(20))), Some("f_varchar"));
        assert_eq!(resolve(&registry, LogicalType::Boolean), None);
        // Other names and arities are never candidates.
        assert_eq!(resolve(&registry, LogicalType::Tinyint), Some("f_bigint"));
        assert_eq!(
            found(
                &registry,
                "f",
                &[LogicalType::Integer, LogicalType::Integer]
            ),
            None
        );
        assert_eq!(found(&registry, "h", &[LogicalType::Integer]), None);
        // An exact signature is the first accepting overload.
        let d = |arg: LogicalType| found(&registry, "d", &[arg]);
        assert_eq!(d(LogicalType::DateTime), Some("d_datetime"));
        assert_eq!(d(LogicalType::Date), Some("d_date"));
        // Casts against the cast rank (lossy `DATETIME`/`TIMESTAMP -> DATE`/`TIME`)
        // are not used for resolution.
        let c = |arg: LogicalType| found(&registry, "c", &[arg]);
        assert_eq!(c(LogicalType::Date), Some("c_date"));
        assert_eq!(c(LogicalType::DateTime), None);
        assert_eq!(c(LogicalType::TimeStamp(None, false)), None);
        let k = |arg: LogicalType| found(&registry, "k", &[arg]);
        assert_eq!(k(LogicalType::Time(None)), Some("k_time"));
        assert_eq!(k(LogicalType::DateTime), None);
        assert_eq!(k(LogicalType::TimeStamp(None, false)), None);

        // `get` stays an exact lookup; re-inserting a summary replaces its value.
        assert_eq!(
            registry.get(&summary("f", vec![LogicalType::Integer])),
            None
        );
        registry.insert(summary("f", vec![LogicalType::Bigint]), "f_bigint_2");
        assert_eq!(resolve(&registry, LogicalType::Integer), Some("f_bigint_2"));
        assert_eq!(registry.values().count(), 10);
    }

    #[test]
    fn test_resolve_bounded_argument_to_unbounded_parameter() {
        let mut registry = FunctionRegistry::default();
        registry.insert(summary("p", vec![LogicalType::Decimal(None, None)]), "p");
        registry.insert(summary("b", vec![LogicalType::Varbinary(None)]), "b");
        registry.insert(summary("t", vec![LogicalType::Time(None)]), "t");
        registry.insert(summary("s", vec![LogicalType::TimeStamp(None, false)]), "s");
        let hit = |name: &str, arg: LogicalType| found(&registry, name, &[arg]).is_some();

        assert!(hit("p", LogicalType::Decimal(Some(10), Some(2))));
        assert!(hit("p", LogicalType::Integer));
        assert!(hit("b", LogicalType::Varbinary(Some(8))));
        assert!(hit("t", LogicalType::Time(Some(3))));
        assert!(hit("s", LogicalType::TimeStamp(Some(3), false)));
        // The time zone flag must still match.
        assert!(!hit("s", LogicalType::TimeStamp(Some(3), true)));
        assert!(!hit("s", LogicalType::TimeStamp(None, true)));

        let mut registry = FunctionRegistry::default();
        let unbounded = LogicalType::Varchar(None, CharLengthUnits::Characters);
        registry.insert(summary("v", vec![unbounded]), "v");
        // A length in octets still reaches the unbounded `VARCHAR`.
        let octets = LogicalType::Varchar(Some(8), CharLengthUnits::Octets);
        assert_eq!(found(&registry, "v", &[octets]), Some("v"));
        // `CHAR(n)` reaches `VARCHAR` by implicit cast, whatever its unit.
        let char = LogicalType::Char(3, CharLengthUnits::Octets);
        assert_eq!(found(&registry, "v", &[char]), Some("v"));
    }

    #[test]
    fn test_resolve_null_prefers_widest_overload() {
        let varchar = LogicalType::Varchar(None, CharLengthUnits::Characters);
        let mut registry = FunctionRegistry::default();
        registry.insert(summary("a", vec![LogicalType::Tinyint]), "a_tinyint");
        registry.insert(summary("a", vec![LogicalType::Integer]), "a_integer");
        registry.insert(summary("a", vec![LogicalType::Double]), "a_double");
        registry.insert(summary("n", vec![LogicalType::Bigint]), "n_bigint");
        registry.insert(
            summary("n", vec![LogicalType::Decimal(None, None)]),
            "n_decimal",
        );
        registry.insert(summary("n", vec![varchar.clone()]), "n_varchar");
        registry.insert(
            summary("r", vec![LogicalType::Double, LogicalType::Integer]),
            "r_integer",
        );
        registry.insert(
            summary("r", vec![LogicalType::Double, LogicalType::Bigint]),
            "r_bigint",
        );

        assert_eq!(
            found(&registry, "a", &[LogicalType::SqlNull]),
            Some("a_double")
        );
        // Strings rank last, so NULL favours `VARCHAR`.
        assert_eq!(
            found(&registry, "n", &[LogicalType::SqlNull]),
            Some("n_varchar")
        );
        assert_eq!(
            found(&registry, "n", &[LogicalType::Integer]),
            Some("n_bigint")
        );
        // Each position decides on its own: widest for NULL, narrowest otherwise.
        let args = [LogicalType::SqlNull, LogicalType::Integer];
        assert_eq!(found(&registry, "r", &args), Some("r_integer"));
    }

    #[test]
    fn test_resolve_reports_ambiguous_overloads() {
        let mut registry = FunctionRegistry::default();
        registry.insert(
            summary("m", vec![LogicalType::Bigint, LogicalType::Double]),
            "m_bigint_double",
        );
        registry.insert(
            summary("m", vec![LogicalType::Double, LogicalType::Bigint]),
            "m_double_bigint",
        );

        let ints = [LogicalType::Integer, LogicalType::Integer];
        assert!(matches!(
            registry.resolve("m", &ints.iter()),
            Err(DatabaseError::AmbiguousFunction(name)) if name == "m"
        ));
        // An exact or a dominating match is not ambiguous.
        let exact = [LogicalType::Bigint, LogicalType::Double];
        assert_eq!(found(&registry, "m", &exact), Some("m_bigint_double"));
        let double_first = [LogicalType::Double, LogicalType::Integer];
        assert_eq!(
            found(&registry, "m", &double_first),
            Some("m_double_bigint")
        );

        // `t(TINYINT, INTEGER)` beats `t(SMALLINT, BIGINT)` but not
        // `t(BIGINT, SMALLINT)`, so the single pass still reports it.
        let mut registry = FunctionRegistry::default();
        for (ty_0, ty_1) in [
            (LogicalType::Smallint, LogicalType::Bigint),
            (LogicalType::Bigint, LogicalType::Smallint),
            (LogicalType::Tinyint, LogicalType::Integer),
        ] {
            registry.insert(summary("t", vec![ty_0, ty_1]), "t");
        }
        let tinyints = [LogicalType::Tinyint, LogicalType::Tinyint];
        assert!(matches!(
            registry.resolve("t", &tinyints.iter()),
            Err(DatabaseError::AmbiguousFunction(_))
        ));

        // With NULL, `p(BIGINT, INT, BIGINT)` replaces `p(INT, INT, BIGINT)` as the
        // best after `p(INT, BIGINT, INT)` was seen, yet does not beat it.
        let mut registry = FunctionRegistry::default();
        for arg_types in [
            [
                LogicalType::Integer,
                LogicalType::Integer,
                LogicalType::Bigint,
            ],
            [
                LogicalType::Integer,
                LogicalType::Bigint,
                LogicalType::Integer,
            ],
            [
                LogicalType::Bigint,
                LogicalType::Integer,
                LogicalType::Bigint,
            ],
        ] {
            registry.insert(summary("p", arg_types.to_vec()), "p");
        }
        let args = [
            LogicalType::SqlNull,
            LogicalType::Integer,
            LogicalType::Integer,
        ];
        assert!(matches!(
            registry.resolve("p", &args.iter()),
            Err(DatabaseError::AmbiguousFunction(_))
        ));
        // Dropping the incomparable overload leaves a clear winner.
        let mut registry = FunctionRegistry::default();
        let int_first = [
            LogicalType::Integer,
            LogicalType::Integer,
            LogicalType::Bigint,
        ];
        registry.insert(summary("p", int_first.to_vec()), "p_integer");
        let bigint_first = [
            LogicalType::Bigint,
            LogicalType::Integer,
            LogicalType::Bigint,
        ];
        registry.insert(summary("p", bigint_first.to_vec()), "p_bigint");
        assert_eq!(found(&registry, "p", &args), Some("p_bigint"));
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
        // Without a length the unit has no meaning, so only `Characters` is kept.
        assert!(!check(LogicalType::Varchar(None, CharLengthUnits::Octets)));
        assert!(!check(LogicalType::Varchar(Some(20), unit)));
        assert!(!check(LogicalType::Varbinary(Some(8))));
        assert!(!check(LogicalType::Time(Some(3))));
        assert!(!check(LogicalType::TimeStamp(Some(3), false)));
        assert!(!check(LogicalType::Decimal(Some(10), None)));
        assert!(!check(LogicalType::Decimal(None, Some(2))));

        assert!(check(LogicalType::Any));
        assert!(variadic("f", vec![LogicalType::Any])
            .check_arg_types()
            .is_ok());
        assert!(variadic("f", vec![]).check_arg_types().is_err());
    }

    #[test]
    fn test_resolve_any_parameter() {
        let varchar = LogicalType::Varchar(None, CharLengthUnits::Characters);
        let mut registry = FunctionRegistry::default();
        registry.insert(summary("f", vec![LogicalType::Any]), "f_any");
        registry.insert(summary("f", vec![LogicalType::Bigint]), "f_bigint");
        registry.insert(
            summary("g", vec![LogicalType::Integer, LogicalType::Any]),
            "g_integer_any",
        );
        registry.insert(
            summary("g", vec![LogicalType::Any, LogicalType::Integer]),
            "g_any_integer",
        );

        // A declared type that accepts the argument beats `Any`.
        assert_eq!(resolve(&registry, LogicalType::Integer), Some("f_bigint"));
        // `Any` takes what no declared type accepts.
        assert_eq!(resolve(&registry, varchar.clone()), Some("f_any"));
        assert_eq!(resolve(&registry, LogicalType::Boolean), Some("f_any"));
        // NULL prefers the widest overload, which is `Any`.
        assert_eq!(resolve(&registry, LogicalType::SqlNull), Some("f_any"));
        // `Any` does not change the arity.
        assert_eq!(found(&registry, "f", &[]), None);

        let args = [LogicalType::Integer, varchar.clone()];
        assert_eq!(found(&registry, "g", &args), Some("g_integer_any"));
        let args = [varchar, LogicalType::Integer];
        assert_eq!(found(&registry, "g", &args), Some("g_any_integer"));
        let ints = [LogicalType::Integer, LogicalType::Integer];
        assert!(matches!(
            registry.resolve("g", &ints.iter()),
            Err(DatabaseError::AmbiguousFunction(_))
        ));
    }

    #[test]
    fn test_resolve_variadic() {
        let varchar = LogicalType::Varchar(None, CharLengthUnits::Characters);
        let mut registry = FunctionRegistry::default();
        // `c(VARCHAR, Any, ...)`: a separator and one or more values.
        registry.insert(
            variadic("c", vec![varchar.clone(), LogicalType::Any]),
            "c_variadic",
        );
        registry.insert(variadic("m", vec![LogicalType::Double]), "m_double");
        registry.insert(variadic("m", vec![LogicalType::Bigint]), "m_bigint");
        registry.insert(
            summary("m", vec![LogicalType::Bigint, LogicalType::Bigint]),
            "m_bigint_2",
        );

        let c = |args: &[LogicalType]| found(&registry, "c", args);
        assert_eq!(
            c(&[varchar.clone(), LogicalType::Integer]),
            Some("c_variadic")
        );
        assert_eq!(
            c(&[
                varchar.clone(),
                LogicalType::Integer,
                LogicalType::Double,
                LogicalType::Date
            ]),
            Some("c_variadic")
        );
        // Every declared parameter is still required and checked.
        assert_eq!(c(&[]), None);
        assert_eq!(c(std::slice::from_ref(&varchar)), None);
        assert_eq!(c(&[LogicalType::Boolean, LogicalType::Integer]), None);

        let m = |args: &[LogicalType]| found(&registry, "m", args);
        assert_eq!(m(&[]), None);
        assert_eq!(m(&[LogicalType::Integer]), Some("m_bigint"));
        // Each repeated argument must be accepted by the repeated parameter.
        assert_eq!(
            m(&[
                LogicalType::Integer,
                LogicalType::Float,
                LogicalType::Integer
            ]),
            Some("m_double")
        );
        assert_eq!(m(&[LogicalType::Integer, varchar]), None);
        // For the same parameter types, a fixed arity beats a variadic one.
        let ints = [LogicalType::Integer, LogicalType::Integer];
        assert_eq!(m(&ints), Some("m_bigint_2"));

        // Variadic and fixed summaries are distinct registry keys.
        assert_eq!(
            registry.get(&variadic("m", vec![LogicalType::Bigint])),
            Some(&"m_bigint")
        );
        assert_eq!(registry.get(&summary("m", vec![LogicalType::Bigint])), None);
    }
}
