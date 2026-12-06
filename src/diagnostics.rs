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

//! Statement diagnostics: warnings a statement raises while it still succeeds.
//!
//! Expression evaluators have no session handle, so diagnostics go to a per-thread sink.
//! Parsing a statement (`prepare_all`) clears the sink and installs the dialect's
//! [`StatementPolicy`]; whatever the statement raises while it runs is pushed here, and the
//! caller reads it back with `Database::take_diagnostics` or `Transaction::take_diagnostics`
//! once the rows are drained. With the default policy nothing is ever raised: every case
//! below stays an error, or keeps its current result.

use crate::errors::DatabaseError;
use std::cell::{Cell, RefCell};
use std::fmt;

/// Upper bound on diagnostics kept per statement; later ones are dropped.
pub const MAX_DIAGNOSTICS: usize = 65_535;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DiagnosticLevel {
    Note,
    Warning,
    Error,
}

impl fmt::Display for DiagnosticLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            DiagnosticLevel::Note => "Note",
            DiagnosticLevel::Warning => "Warning",
            DiagnosticLevel::Error => "Error",
        })
    }
}

/// What happened, independent of any dialect's code or wording.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DiagnosticKind {
    /// Division or modulo by zero evaluated to NULL.
    DivisionByZero,
    /// Raised by a dialect or an embedding application with its own code.
    Custom,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub level: DiagnosticLevel,
    /// Dialect code; 0 until a dialect maps the diagnostic (core never assigns one).
    pub code: u32,
    pub message: String,
    pub kind: DiagnosticKind,
}

impl Diagnostic {
    pub fn new(level: DiagnosticLevel, kind: DiagnosticKind, message: impl Into<String>) -> Self {
        Diagnostic {
            level,
            code: 0,
            message: message.into(),
            kind,
        }
    }

    pub fn division_by_zero() -> Self {
        Self::new(
            DiagnosticLevel::Warning,
            DiagnosticKind::DivisionByZero,
            "division by zero",
        )
    }
}

/// What division by zero evaluates to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DivisionByZero {
    /// Integer and DECIMAL division fail the statement, integer and DECIMAL modulo give NULL,
    /// and floating-point division and modulo keep IEEE results.
    #[default]
    Error,
    /// NULL with a [`DiagnosticKind::DivisionByZero`] warning, for every numeric type and for
    /// both division and modulo.
    NullWithWarning,
}

/// Per-statement evaluation choices a dialect makes (see
/// [`SqlDialect::statement_policy`](crate::dialect::SqlDialect::statement_policy)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StatementPolicy {
    pub division_by_zero: DivisionByZero,
}

thread_local! {
    static SINK: RefCell<Vec<Diagnostic>> = const { RefCell::new(Vec::new()) };
    static POLICY: Cell<StatementPolicy> = const {
        Cell::new(StatementPolicy {
            division_by_zero: DivisionByZero::Error,
        })
    };
}

/// Starts a statement on this thread: clears its diagnostics and installs `policy`.
pub(crate) fn begin_statement(policy: StatementPolicy) {
    SINK.with(|sink| sink.borrow_mut().clear());
    POLICY.with(|current| current.set(policy));
}

/// The policy of the statement running on this thread.
pub(crate) fn policy() -> StatementPolicy {
    POLICY.with(|current| current.get())
}

/// Records a diagnostic for the statement running on this thread.
pub fn push(diagnostic: Diagnostic) {
    SINK.with(|sink| {
        let mut sink = sink.borrow_mut();
        if sink.len() < MAX_DIAGNOSTICS {
            sink.push(diagnostic);
        }
    });
}

/// Removes and returns the current statement's diagnostics, as core raised them.
pub(crate) fn take() -> Vec<Diagnostic> {
    SINK.with(|sink| std::mem::take(&mut *sink.borrow_mut()))
}

/// Integer or DECIMAL division by zero: `Ok(())` means "evaluate to NULL" (a warning has
/// been recorded), `Err` fails the statement.
pub(crate) fn division_by_zero() -> Result<(), DatabaseError> {
    match policy().division_by_zero {
        DivisionByZero::Error => Err(DatabaseError::InvalidValue("division by zero".into())),
        DivisionByZero::NullWithWarning => {
            push(Diagnostic::division_by_zero());
            Ok(())
        }
    }
}

/// Integer or DECIMAL modulo by zero is NULL under every policy; it warns only under
/// [`DivisionByZero::NullWithWarning`].
pub(crate) fn modulo_by_zero() {
    if policy().division_by_zero == DivisionByZero::NullWithWarning {
        push(Diagnostic::division_by_zero());
    }
}

/// Floating-point division or modulo by zero: `true` means "evaluate to NULL" (a warning has
/// been recorded), `false` keeps the IEEE result.
pub(crate) fn float_division_by_zero() -> bool {
    if policy().division_by_zero == DivisionByZero::NullWithWarning {
        push(Diagnostic::division_by_zero());
        true
    } else {
        false
    }
}

// GRCOV_EXCL_START
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policy_raises_nothing() {
        begin_statement(StatementPolicy::default());
        assert!(division_by_zero().is_err());
        modulo_by_zero();
        assert!(!float_division_by_zero());
        assert!(take().is_empty());
    }

    #[test]
    fn null_with_warning_records_each_case() {
        begin_statement(StatementPolicy {
            division_by_zero: DivisionByZero::NullWithWarning,
        });
        assert!(division_by_zero().is_ok());
        modulo_by_zero();
        assert!(float_division_by_zero());
        assert_eq!(take(), vec![Diagnostic::division_by_zero(); 3]);
        assert!(take().is_empty());

        // The next statement starts clean, with its own policy.
        push(Diagnostic::division_by_zero());
        begin_statement(StatementPolicy::default());
        assert!(take().is_empty());
        assert_eq!(policy(), StatementPolicy::default());
    }
}
// GRCOV_EXCL_STOP
