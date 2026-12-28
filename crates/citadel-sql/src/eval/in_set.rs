//! The values of an `IN` set, found as `=` finds them.

use std::borrow::Cow;
use std::sync::OnceLock;

use rustc_hash::{FxHashMap, FxHashSet};

use super::{collated_eq, operand_collation, resolve_literal, ColumnMap};
use crate::error::Result;
use crate::parser::{BinOp, Expr, QuantifiedRhs, Quantifier};
use crate::types::cache_size::{charge, value_fits};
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
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default)]
pub struct ConversionFamilies(u16);

impl ConversionFamilies {
    pub(crate) fn of(values: &FxHashSet<Value>) -> Self {
        let mut kinds = Self::default();
        for value in values {
            kinds.add(value);
        }
        kinds
    }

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

/// A lookup belongs to one immutable set for the duration of an execution.
/// Raw hash probes need no secondary table.
#[derive(Default)]
pub(super) struct Lookup(OnceLock<Box<Families>>);

impl Lookup {
    pub(super) fn is_built(&self) -> bool {
        self.0.get().is_some()
    }

    pub(super) fn fits(&self, remaining: &mut usize) -> bool {
        if !charge(remaining, size_of::<Self>()) {
            return false;
        }
        let Some(index) = self.0.get() else {
            return true;
        };
        charge(remaining, size_of::<Families>())
            && charge(remaining, index.types.capacity() * size_of::<DataType>())
            && charge(
                remaining,
                index.by_reading.capacity() * size_of::<(Value, Vec<Value>)>(),
            )
            && index.by_reading.iter().all(|(key, members)| {
                charge(remaining, members.capacity() * size_of::<Value>())
                    && value_fits(key, remaining)
                    && members.iter().all(|v| value_fits(v, remaining))
            })
    }

    fn contains(
        &self,
        values: &FxHashSet<Value>,
        probe: &Value,
        collation: Option<Collation>,
    ) -> Result<bool> {
        let probe_type = probe.data_type();
        let families = self
            .0
            .get_or_init(|| Box::new(Families::beside(probe_type, values)));
        if families.probe_type == probe_type {
            any_equal(probe, families.of_probe(probe), collation)
        } else {
            any_equal(probe, values, collation)
        }
    }
}

/// What `x IN (a, b)` or `x = ANY (array)` compares `x` with.
pub(crate) struct Listed<'e> {
    pub(crate) operand: &'e Expr,
    items: Items<'e>,
    /// For `NOT IN` and `<> ALL`.
    pub(crate) negated: bool,
}

enum Items<'e> {
    List(&'e [Expr]),
    Array(&'e Expr),
}

impl<'e> Listed<'e> {
    pub(crate) fn of(expr: &'e Expr) -> Option<Self> {
        match expr {
            Expr::InList {
                expr: operand,
                list,
                negated,
            } => Some(Self {
                operand,
                items: Items::List(list),
                negated: *negated,
            }),
            Expr::Quantified {
                left: operand,
                op,
                quantifier,
                right: QuantifiedRhs::Array(array),
            } => {
                let negated = match (op, quantifier) {
                    (BinOp::Eq, Quantifier::Any) => false,
                    (BinOp::NotEq, Quantifier::All) => true,
                    _ => return None,
                };
                Some(Self {
                    operand,
                    items: Items::Array(array),
                    negated,
                })
            }
            _ => None,
        }
    }

    /// Resolve at most `most` constant items for an index probe.
    pub(crate) fn values(&self, most: usize) -> Option<Vec<Value>> {
        self.collect(most)
    }

    // Build either the probe list or the hash set without an intermediate vector.
    fn collect<C: FromIterator<Value>>(&self, most: usize) -> Option<C> {
        match self.items {
            Items::List(items) if items.len() > most => None,
            Items::List(items) => items.iter().map(resolve_literal).collect(),
            Items::Array(array) => match resolve_literal(array)? {
                Value::Array(items) if items.len() <= most => {
                    // Nested arrays compare elements by their total order,
                    // which can equate NaNs that a hash lookup would miss.
                    if items.iter().any(|item| matches!(item, Value::Array(_))) {
                        return None;
                    }
                    Some(items.iter().cloned().collect())
                }
                _ => None,
            },
        }
    }
}

/// Values for a membership test against a constant list, an array or a subquery.
pub(crate) struct ValueSet<'e> {
    values: Cow<'e, FxHashSet<Value>>,
    kinds: ConversionFamilies,
    lookup: Lookup,
    holds_null: bool,
    /// The one that all of these comparisons are made under.
    collation: Option<Collation>,
}

impl<'e> ValueSet<'e> {
    /// Return the operand, its set and whether to negate the result.
    /// Leave dynamic or individually collated items to scalar comparison.
    pub(crate) fn of(expr: &'e Expr, columns: &ColumnMap) -> Option<(&'e Expr, Self, bool)> {
        if let Some(set) = Self::subquery(expr, columns) {
            return Some(set);
        }
        let listed = Listed::of(expr)?;
        let set = Self::of_list(&listed, columns)?;
        Some((listed.operand, set, listed.negated))
    }

    pub(super) fn subquery(expr: &'e Expr, columns: &ColumnMap) -> Option<(&'e Expr, Self, bool)> {
        let Expr::InSet {
            expr: operand,
            values,
            has_null,
            negated,
            collation,
            ..
        } = expr
        else {
            return None;
        };
        // Public statements can be edited before compilation. Derive the flags
        // once from the same members the compiled set will borrow.
        let kinds = ConversionFamilies::of(values);
        let set = Self::of_subquery(operand, values, kinds, *has_null, *collation, columns);
        Some((operand, set, *negated))
    }

    fn of_list(listed: &Listed<'_>, columns: &ColumnMap) -> Option<Self> {
        let Members { values, has_null } = listed.collect(usize::MAX)?;
        Some(Self {
            kinds: ConversionFamilies::of(&values),
            lookup: Lookup::default(),
            values: Cow::Owned(values),
            holds_null: has_null,
            collation: operand_collation(listed.operand, columns).filter(|own| own.folds_text()),
        })
    }

    /// `x IN (SELECT y)` collates as `x = y`, which takes it from either operand, left first.
    /// `collation` is that of `y`.
    pub(super) fn of_subquery(
        operand: &Expr,
        values: &'e FxHashSet<Value>,
        kinds: ConversionFamilies,
        holds_null: bool,
        collation: Collation,
        columns: &ColumnMap,
    ) -> Self {
        let collation = operand_collation(operand, columns).unwrap_or(collation);
        Self {
            values: Cow::Borrowed(values),
            kinds,
            lookup: Lookup::default(),
            holds_null,
            collation: collation.folds_text().then_some(collation),
        }
    }

    /// Evaluate membership as a SQL expression.
    pub(crate) fn test(&self, value: &Value, negated: bool) -> Result<Value> {
        Ok(self
            .test_truth(value, negated)?
            .map_or(Value::Null, Value::Boolean))
    }

    /// A row filter can use the three-valued result directly.
    pub(crate) fn test_truth(&self, value: &Value, negated: bool) -> Result<Option<bool>> {
        self.probe(value, negated, Some(&self.lookup))
    }

    pub(super) fn probe(
        &self,
        value: &Value,
        negated: bool,
        lookup: Option<&Lookup>,
    ) -> Result<Option<bool>> {
        // Even NULL is outside the empty set.
        if self.values.is_empty() && !self.holds_null {
            return Ok(Some(negated));
        }
        if value.is_null() {
            return Ok(None);
        }
        let folds = self.collation.is_some() && matches!(value, Value::Text(_));
        let found = match lookup {
            // Direct callers can edit an InSet between evaluations, including
            // replacing its members without updating the conversion flags.
            None => any_equal(value, self.values.iter(), self.collation)?,
            Some(_) if !folds && self.kinds.equal_as_values(value) => self.values.contains(value),
            Some(index) => index.contains(&self.values, value, self.collation)?,
        };
        if found {
            return Ok(Some(!negated));
        }
        Ok((!self.holds_null).then_some(negated))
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
                let family = by_reading
                    .entry(shared_form(reading).into_owned())
                    .or_default();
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
            .filter_map(|reading| self.by_reading.get(shared_form(reading).as_ref()))
            .flatten()
    }
}

/// The form of a value that all values share which are equal to it under any
/// collation.
/// Only the index owns its keys. Probes can borrow a value that is already
/// in the shared form.
fn shared_form(value: Cow<'_, Value>) -> Cow<'_, Value> {
    match value.as_ref() {
        Value::Text(text) => {
            let trimmed = Collation::Rtrim.fold_text(text);
            Cow::Owned(Value::Text(Collation::NoCase.fold_text(&trimmed).into()))
        }
        other if other.has_other_forms() => {
            Cow::Owned(Collation::NoCase.group_key(value.into_owned()))
        }
        _ => value,
    }
}

#[cfg(test)]
#[path = "in_set_tests.rs"]
mod tests;
