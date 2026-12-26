//! The values of an `IN` set, found as `=` finds them.

use std::borrow::Cow;
use std::sync::{Arc, OnceLock};

use rustc_hash::{FxHashMap, FxHashSet};

use super::{collated_eq, operand_collation, resolve_literal, ColumnMap};
use crate::error::Result;
use crate::parser::Expr;
use crate::types::{Collation, DataType, Value};

/// Non-null members and the presence of NULL are needed separately for IN.
#[derive(Default)]
pub(crate) struct Members {
    pub(crate) values: FxHashSet<Value>,
    pub(crate) has_null: bool,
}

impl FromIterator<Value> for Members {
    fn from_iter<I: IntoIterator<Item = Value>>(items: I) -> Self {
        let mut members = Self::default();
        for value in items {
            match value {
                Value::Null => members.has_null = true,
                // An integer and the same real share a hash entry. Only the
                // integer can also match a date, time, timestamp or interval.
                Value::Integer(_) => {
                    members.values.replace(value);
                }
                _ => {
                    members.values.insert(value);
                }
            }
        }
        members
    }
}

/// The kinds of value in a set that `=` converts between, as `Value::beside`
/// does.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ValueKinds(u16);

impl ValueKinds {
    const DATE: u16 = 1;
    const TIME: u16 = 1 << 1;
    const TIMESTAMP: u16 = 1 << 2;
    const INTERVAL: u16 = 1 << 3;
    const TEXT: u16 = 1 << 4;
    const INTEGER: u16 = 1 << 5;
    const REAL: u16 = 1 << 6;
    const BOOLEAN: u16 = 1 << 7;
    const JSON: u16 = 1 << 8;
    const JSONB: u16 = 1 << 9;
    const CONVERTIBLE: u16 = Self::TEXT | Self::INTEGER;
    const NUMBER: u16 = Self::INTEGER | Self::REAL;
    const DOCUMENT: u16 = Self::JSON | Self::JSONB;

    pub(crate) fn add(&mut self, value: &Value) {
        self.0 |= match value {
            Value::Date(_) => Self::DATE,
            Value::Time(_) => Self::TIME,
            Value::Timestamp(_) => Self::TIMESTAMP,
            Value::Interval { .. } => Self::INTERVAL,
            Value::Text(_) => Self::TEXT,
            Value::Integer(_) => Self::INTEGER,
            Value::Real(_) => Self::REAL,
            Value::Boolean(_) => Self::BOOLEAN,
            Value::Json(_) => Self::JSON,
            Value::Jsonb(_) => Self::JSONB,
            _ => 0,
        };
    }

    /// Whether `=` between `probe` and a value of the set may convert one of
    /// them to the other's type.
    pub(crate) fn needs_coercion(self, probe: &Value) -> bool {
        let other = match probe {
            Value::Date(_) => Self::TIMESTAMP | Self::CONVERTIBLE | Self::DOCUMENT,
            Value::Timestamp(_) => Self::DATE | Self::CONVERTIBLE | Self::DOCUMENT,
            Value::Time(_) | Value::Interval { .. } => Self::CONVERTIBLE | Self::DOCUMENT,
            Value::Text(_) => !Self::TEXT,
            Value::Integer(_) => !Self::NUMBER,
            Value::Real(_) => Self::TEXT | Self::BOOLEAN | Self::DOCUMENT,
            Value::Boolean(_) => Self::TEXT | Self::NUMBER | Self::DOCUMENT,
            Value::Json(_) => !Self::JSON,
            Value::Jsonb(_) => !Self::JSONB,
            _ => 0,
        };
        self.0 & other != 0
    }

    /// Whether `=` between `probe` and a value of the set holds exactly when
    /// the two are the same value, so a hash of the raw values finds every
    /// match. Values with other forms are not; the kinds do not follow arrays.
    fn equal_as_values(self, probe: &Value) -> bool {
        let other_forms = match probe {
            Value::Interval { .. } => self.0 & Self::INTERVAL != 0,
            Value::Json(_) => self.0 & Self::JSON != 0,
            Value::Array(_) => probe.has_other_forms(),
            _ => false,
        };
        !self.needs_coercion(probe) && !other_forms
    }
}

/// The values of a set in families: those that a conversion or a collation can
/// make equal.
#[doc(hidden)]
#[derive(Clone, Debug, Default)]
pub struct ConversionFamilies {
    kinds: ValueKinds,
    /// Made for the first probe that a hash of the raw values cannot answer.
    families: OnceLock<Arc<Families>>,
}

impl ConversionFamilies {
    pub(crate) fn of(values: &FxHashSet<Value>) -> Self {
        let mut kinds = ValueKinds::default();
        for value in values {
            kinds.add(value);
        }
        Self {
            kinds,
            families: OnceLock::new(),
        }
    }

    /// Whether `probe` equals one of `values`, the set these are the families
    /// of, under `collation`. No value is NULL.
    pub(super) fn contain(
        &self,
        values: &FxHashSet<Value>,
        probe: &Value,
        collation: Option<Collation>,
    ) -> Result<bool> {
        let folds = collation.is_some() && matches!(probe, Value::Text(_));
        if !folds && self.kinds.equal_as_values(probe) {
            return Ok(values.contains(probe));
        }
        let probe_type = probe.data_type();
        let families = self
            .families
            .get_or_init(|| Arc::new(Families::beside(probe_type, values)));
        if families.probe_type == probe_type {
            any_equal(probe, families.of_probe(probe), collation)
        } else {
            any_equal(probe, values, collation)
        }
    }
}

/// The values that `IN` compares an operand with: the constants of a list, or what a subquery
/// gave.
pub(crate) struct ValueSet<'e> {
    values: Cow<'e, FxHashSet<Value>>,
    families: Cow<'e, ConversionFamilies>,
    holds_null: bool,
    /// The one that all of these comparisons are made under.
    collation: Option<Collation>,
}

impl<'e> ValueSet<'e> {
    /// The operand of an `IN` or `NOT IN`, its values and whether it is a `NOT IN`. `None` for a
    /// list with an item that is no constant or has a collation of its own.
    pub(crate) fn of(expr: &'e Expr, columns: &ColumnMap) -> Option<(&'e Expr, Self, bool)> {
        match expr {
            Expr::InList {
                expr: operand,
                list,
                negated,
            } => Some((operand, Self::of_list(operand, list, columns)?, *negated)),
            Expr::InSet {
                expr: operand,
                values,
                families,
                has_null,
                negated,
                collation,
            } => {
                let set =
                    Self::of_subquery(operand, values, families, *has_null, *collation, columns);
                Some((operand, set, *negated))
            }
            _ => None,
        }
    }

    fn of_list(operand: &Expr, items: &[Expr], columns: &ColumnMap) -> Option<Self> {
        let Members { values, has_null } =
            items.iter().map(resolve_literal).collect::<Option<_>>()?;
        Some(Self {
            families: Cow::Owned(ConversionFamilies::of(&values)),
            values: Cow::Owned(values),
            holds_null: has_null,
            collation: operand_collation(operand, columns).filter(|own| own.folds_text()),
        })
    }

    /// `x IN (SELECT y)` collates as `x = y`, which takes it from either operand, left first.
    /// `collation` is that of `y`.
    pub(super) fn of_subquery(
        operand: &Expr,
        values: &'e FxHashSet<Value>,
        families: &'e ConversionFamilies,
        holds_null: bool,
        collation: Collation,
        columns: &ColumnMap,
    ) -> Self {
        let collation = operand_collation(operand, columns).unwrap_or(collation);
        Self {
            values: Cow::Borrowed(values),
            families: Cow::Borrowed(families),
            holds_null,
            collation: collation.folds_text().then_some(collation),
        }
    }

    /// The value of `value IN` these, or of `value NOT IN` them.
    pub(crate) fn test(&self, value: &Value, negated: bool) -> Result<Value> {
        if self.values.is_empty() && !self.holds_null {
            return Ok(Value::Boolean(negated));
        }
        if value.is_null() {
            return Ok(Value::Null);
        }
        if self.families.contain(&self.values, value, self.collation)? {
            return Ok(Value::Boolean(!negated));
        }
        Ok(if self.holds_null {
            Value::Null
        } else {
            Value::Boolean(negated)
        })
    }
}

fn any_equal<'v>(
    probe: &Value,
    values: impl IntoIterator<Item = &'v Value>,
    collation: Option<Collation>,
) -> Result<bool> {
    for value in values {
        if collated_eq(probe, value, collation)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The families of a set beside probes of one type.
#[derive(Debug)]
struct Families {
    probe_type: DataType,
    /// The types of the values.
    types: Vec<DataType>,
    /// The values by what they are read as beside a probe.
    by_reading: FxHashMap<Value, Vec<Value>>,
}

impl Families {
    fn beside(probe_type: DataType, values: &FxHashSet<Value>) -> Self {
        let mut types = Vec::new();
        let mut by_reading: FxHashMap<Value, Vec<Value>> = FxHashMap::default();
        for value in values {
            let data_type = value.data_type();
            if !types.contains(&data_type) {
                types.push(data_type);
            }
            if let Some(reading) = value.beside(probe_type) {
                let family = by_reading.entry(shared_form(reading)).or_default();
                family.push(value.clone());
            }
        }
        Self {
            probe_type,
            types,
            by_reading,
        }
    }

    /// The values that can equal `probe`: each is read beside it as the probe
    /// is read beside a value of that type.
    fn of_probe<'a>(&'a self, probe: &'a Value) -> impl Iterator<Item = &'a Value> {
        self.types
            .iter()
            .filter_map(|&data_type| probe.beside(data_type))
            .filter_map(|reading| self.by_reading.get(&shared_form(reading)))
            .flatten()
    }
}

/// The form of a value that all values share which are equal to it under any
/// collation.
fn shared_form(value: Cow<'_, Value>) -> Value {
    Collation::NoCase.group_key(Collation::Rtrim.fold(value.into_owned()))
}

#[cfg(test)]
#[path = "in_set_tests.rs"]
mod tests;
