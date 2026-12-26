//! Conditions that say which value each column of a primary key has.

use crate::encoding::encode_key_value_into;
use crate::error::Result;
use crate::eval::resolve_scoped_param;
use crate::parser::{BinOp, Expr};
use crate::planner::{flatten_and, key_bound, KeyBound};
use crate::types::{DataType, TableSchema, Value};

/// The key of the one row that a condition can hold for.
pub(super) struct KeySource {
    /// In the order of the key.
    parts: Vec<KeyPart>,
    /// Whether the condition says nothing else, and so holds for that row.
    is_whole_condition: bool,
}

enum KeyPart {
    Literal(Value),
    Parameter(usize),
}

impl KeyPart {
    fn of(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Literal(value) => Some(Self::Literal(value.clone())),
            Expr::Parameter(number) => Some(Self::Parameter(*number)),
            _ => None,
        }
    }

    fn value(&self) -> Result<Value> {
        match self {
            Self::Literal(value) => Ok(value.clone()),
            Self::Parameter(number) => resolve_scoped_param(*number),
        }
    }
}

impl KeySource {
    /// `column_of` tells which column of the table an expression names.
    pub(super) fn find(
        table: &TableSchema,
        condition: &Expr,
        column_of: impl Fn(&Expr) -> Option<usize>,
    ) -> Option<Self> {
        let key = table.pk_indices();
        if key.is_empty() || !table.primary_key_has_binary_collation() {
            return None;
        }
        let part = |name: &Expr, value: &Expr| {
            let column = column_of(name)?;
            let at = key.iter().position(|&part| part == column)?;
            Some((at, KeyPart::of(value)?))
        };
        let mut parts: Vec<Option<KeyPart>> = key.iter().map(|_| None).collect();
        let mut is_whole_condition = true;
        for conjunct in flatten_and(condition) {
            let found = match conjunct {
                Expr::BinaryOp {
                    left,
                    op: BinOp::Eq,
                    right,
                } => part(left, right).or_else(|| part(right, left)),
                _ => None,
            };
            match found {
                Some((at, part)) if parts[at].is_none() => parts[at] = Some(part),
                _ => is_whole_condition = false,
            }
        }
        Some(Self {
            parts: parts.into_iter().collect::<Option<_>>()?,
            is_whole_condition,
        })
    }

    /// None if the condition says more than the key.
    pub(super) fn find_alone(
        table: &TableSchema,
        condition: &Expr,
        column_of: impl Fn(&Expr) -> Option<usize>,
    ) -> Option<Self> {
        Self::find(table, condition, column_of).filter(|source| source.is_whole_condition)
    }

    /// The same for the WHERE clause of a statement on this table alone.
    pub(super) fn of_statement(table: &TableSchema, where_clause: &Option<Expr>) -> Option<Self> {
        let column_of = |expr: &Expr| match expr {
            Expr::Column(name) | Expr::QualifiedColumn { column: name, .. } => {
                table.column_index(name)
            }
            _ => None,
        };
        Self::find_alone(table, where_clause.as_ref()?, column_of)
    }

    /// Puts the stored form of the key into `key`. False if the values are not those of one key,
    /// as a fraction beside integers, a NULL or the zero of a REAL key, which two keys hold.
    pub(super) fn encode_into(&self, table: &TableSchema, key: &mut Vec<u8>) -> Result<bool> {
        key.clear();
        for (part, &column) in self.parts.iter().zip(table.pk_indices()) {
            let data_type = table.columns[column].data_type;
            let input = part.value()?;
            // An integer or string already in its column's type identifies
            // one binary key. Other comparisons may require a conversion,
            // a range (e.g. the two real zeros), or an empty scan.
            let value = match (data_type, &input) {
                (DataType::Integer, Value::Integer(_)) | (DataType::Text, Value::Text(_)) => input,
                _ => match key_bound(data_type, BinOp::Eq, &input) {
                    KeyBound::Key(_, converted) => converted,
                    _ => return Ok(false),
                },
            };
            encode_key_value_into(&value, key);
        }
        Ok(true)
    }
}

#[cfg(test)]
#[path = "key_source_tests.rs"]
mod tests;
