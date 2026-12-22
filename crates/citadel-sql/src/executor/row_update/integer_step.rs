//! Assignments over integers that need no evaluator.

use crate::error::Result;
use crate::eval::resolve_scoped_param;
use crate::executor::helpers::checked_integer_value;
use crate::parser::{BinOp, Expr};
use crate::types::Value;

/// What an assignment does to its own column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum IntegerStep {
    Set(Operand),
    Add(Operand),
    Subtract(Operand),
    Multiply(Operand),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Operand {
    Literal(i64),
    Parameter(usize),
}

impl Operand {
    fn of(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Literal(Value::Integer(value)) => Some(Self::Literal(*value)),
            Expr::Parameter(number) => Some(Self::Parameter(*number)),
            _ => None,
        }
    }

    /// None for a parameter that is no integer.
    fn value(self) -> Option<i64> {
        match self {
            Self::Literal(value) => Some(value),
            Self::Parameter(number) => match resolve_scoped_param(number) {
                Ok(Value::Integer(value)) => Some(value),
                _ => None,
            },
        }
    }
}

impl IntegerStep {
    pub(super) fn of(expr: &Expr, target: &str) -> Option<Self> {
        if let Some(operand) = Operand::of(expr) {
            return Some(Self::Set(operand));
        }
        let Expr::BinaryOp { left, op, right } = expr else {
            return None;
        };
        let is_target =
            |expr: &Expr| matches!(expr, Expr::Column(name) if name.eq_ignore_ascii_case(target));
        match op {
            BinOp::Add if is_target(left) => Operand::of(right).map(Self::Add),
            BinOp::Add if is_target(right) => Operand::of(left).map(Self::Add),
            BinOp::Sub if is_target(left) => Operand::of(right).map(Self::Subtract),
            BinOp::Mul if is_target(left) => Operand::of(right).map(Self::Multiply),
            BinOp::Mul if is_target(right) => Operand::of(left).map(Self::Multiply),
            _ => None,
        }
    }

    /// Whether a column that is NULL stays so.
    pub(super) fn keeps_null(self) -> bool {
        match self {
            Self::Set(_) => false,
            Self::Add(operand) | Self::Subtract(operand) | Self::Multiply(operand) => {
                operand.value().is_some()
            }
        }
    }

    /// The new value, or None where one of the values is no integer.
    pub(super) fn apply(self, old: &Value) -> Option<Result<Value>> {
        let (step, operand): (fn(i64, i64) -> Option<i64>, _) = match self {
            Self::Set(operand) => return operand.value().map(|value| Ok(Value::Integer(value))),
            Self::Add(operand) => (i64::checked_add, operand),
            Self::Subtract(operand) => (i64::checked_sub, operand),
            Self::Multiply(operand) => (i64::checked_mul, operand),
        };
        let Value::Integer(old) = old else {
            return None;
        };
        Some(checked_integer_value(step(*old, operand.value()?)))
    }
}

#[cfg(test)]
#[path = "integer_step_tests.rs"]
mod tests;
