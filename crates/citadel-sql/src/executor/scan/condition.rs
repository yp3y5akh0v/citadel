//! A condition as one execution tests it on the stored rows of a table.

use std::borrow::Cow;
use std::sync::Arc;

use citadel::CancelToken;

use crate::encoding::{decode_key_component, decode_stored_column_raw, RawColumn, StoredRow};
use crate::error::Result;
use crate::eval::{
    comparison_holds, compile_collation, eval_binary_op_with_cancel, ordering_satisfies,
    resolve_literal, truth, CompiledExpr, EvalCtx, LikePattern, ValueSet,
};
use crate::executor::helpers::{
    decode_full_row_with_cancel, try_cached_column_default, PartialDecodeCtx,
};
use crate::parser::{BinOp, Expr, UnaryOp};
use crate::planner::{flip_op, key_bound, operands, KeyBound};
use crate::types::{Collation, DataType, TableSchema, Value};

/// A predicate compiled once per execution. NULL stays distinct from false
/// until the full predicate is evaluated so it cannot short-circuit AND.
pub(in crate::executor) enum Condition<'e> {
    Constant(Option<bool>),
    /// Each of them is true.
    All(Vec<Self>),
    /// One of them is true.
    Any(Vec<Self>),
    /// On one column, as it is stored.
    Column(StoredColumn, ColumnTest<'e>),
    /// On decoded columns.
    Expression(Box<Expression<'e>>),
}

impl<'e> Condition<'e> {
    pub(in crate::executor) fn new(
        expr: &'e Expr,
        schema: &TableSchema,
        cancel: Option<&CancelToken>,
    ) -> Result<Self> {
        let compiler = ConditionCompiler { schema, cancel };
        // A value that is another one at each read is read once, for the whole condition.
        let part = if schema.reads_volatile_default(expr) {
            compiler.decoded(expr, false)
        } else {
            compiler.part(expr, false)?
        };
        compiler.finished(part)
    }

    /// Whether the test of a row can be an error. A read may not leave out rows of such a test.
    pub(in crate::executor) fn can_fail(&self) -> bool {
        match self {
            Self::Constant(_) => false,
            Self::All(conditions) | Self::Any(conditions) => conditions.iter().any(Self::can_fail),
            Self::Column(_, test) => test.can_fail(),
            Self::Expression(_) => true,
        }
    }

    #[inline]
    pub(in crate::executor) fn passes(&self, row: &mut RowRead<'_>) -> Result<bool> {
        Ok(self.evaluate(row)? == Some(true))
    }

    /// A single comparison can read its cell directly. A compound test
    /// uses the cursor below to share a walk between all its columns.
    #[inline]
    pub(super) fn evaluate(&self, row: &mut RowRead<'_>) -> Result<Option<bool>> {
        if let Self::Column(
            StoredColumn {
                place: Place::Value(index),
                default,
            },
            ColumnTest::Compare(test),
        ) = self
        {
            if test.collation.is_none() {
                return match decode_stored_column_raw(row.value, *index)? {
                    Some(RawColumn::Null) => Ok(None),
                    Some(raw) => raw_comparison_holds(&raw, test.op, &test.with).map(Some),
                    None if default.is_null() => Ok(None),
                    None => Ok(Some(comparison_holds(default, test.op, &test.with))),
                };
            }
        }
        self.evaluate_tree(row)
    }

    fn evaluate_tree(&self, row: &mut RowRead<'_>) -> Result<Option<bool>> {
        match self {
            Self::Constant(value) => Ok(*value),
            Self::All(conditions) | Self::Any(conditions) => {
                let settling = matches!(self, Self::Any(_));
                let mut result = Some(!settling);
                for condition in conditions {
                    match condition.evaluate_tree(row)? {
                        Some(value) if value == settling => return Ok(Some(value)),
                        None => result = None,
                        _ => {}
                    }
                }
                Ok(result)
            }
            Self::Column(column, test) => test.evaluate(&row.cell(column)?, row.cancel),
            Self::Expression(expression) => expression.evaluate(row),
        }
    }

    /// Takes the expression off the end of the condition, for a reader that keeps the columns
    /// it decodes for the expression.
    pub(super) fn split_expression(self) -> (Option<Self>, Option<Box<Expression<'e>>>) {
        match self {
            Self::Expression(expression) => (None, Some(expression)),
            Self::All(mut conditions) => match conditions.pop() {
                Some(Self::Expression(expression)) => {
                    (Some(Self::All(conditions)), Some(expression))
                }
                last => {
                    conditions.extend(last);
                    (Some(Self::All(conditions)), None)
                }
            },
            stored => (Some(stored), None),
        }
    }
}

/// An expression and the columns that it reads.
pub(in crate::executor) struct Expression<'e> {
    pub(super) compiled: CompiledExpr<'e>,
    /// `None` for all.
    columns: Option<PartialDecodeCtx>,
}

impl<'e> Expression<'e> {
    /// Use the original expression when the plan has only one candidate.
    pub(super) fn once(expr: &'e Expr) -> Self {
        Self {
            compiled: CompiledExpr::Dynamic(expr, Default::default()),
            columns: None,
        }
    }

    fn decode(&self, row: &RowRead<'_>) -> Result<Vec<Value>> {
        match &self.columns {
            Some(columns) => columns.decode_with_cancel(row.key, row.value, row.cancel),
            None => decode_full_row_with_cancel(row.schema, row.key, row.value, row.cancel),
        }
    }

    fn test(&self, decoded: &[Value], row: &RowRead<'_>) -> Result<Option<bool>> {
        let ctx = EvalCtx::new(row.schema.column_map(), decoded).with_cancel(row.cancel);
        match &self.compiled {
            CompiledExpr::In {
                operand,
                set,
                negated,
            } => set.test_truth(&operand.eval(&ctx)?, *negated),
            expression => truth(&expression.eval(&ctx)?),
        }
    }

    pub(super) fn evaluate(&self, row: &RowRead<'_>) -> Result<Option<bool>> {
        self.test(&self.decode(row)?, row)
    }

    /// Decodes the columns that the expression does not read, `None` if there are none.
    pub(super) fn rest_of_row(&self, schema: &TableSchema) -> Option<PartialDecodeCtx> {
        let decoded = self.columns.as_ref()?;
        let all: Vec<usize> = (0..schema.columns.len()).collect();
        Some(PartialDecodeCtx::new(schema, &all).remaining_after(decoded))
    }

    /// The row with the columns that `rest` decodes too, or `None` where the expression does
    /// not hold.
    pub(super) fn passing_row(
        &self,
        row: &RowRead<'_>,
        rest: Option<&PartialDecodeCtx>,
    ) -> Result<Option<Vec<Value>>> {
        let mut decoded = self.decode(row)?;
        if self.test(&decoded, row)? != Some(true) {
            return Ok(None);
        }
        if let Some(rest) = rest {
            let (key, value) = (row.key, row.value);
            rest.decode_additional_into_with_cancel(key, value, &mut decoded, row.cancel)?;
        }
        Ok(Some(decoded))
    }
}

/// A stored row as a condition reads it.
pub(in crate::executor) struct RowRead<'r> {
    schema: &'r TableSchema,
    key: &'r [u8],
    value: &'r [u8],
    cells: StoredRow<'r>,
    cancel: Option<&'r CancelToken>,
}

impl<'r> RowRead<'r> {
    /// Complete a row after testing its stored columns, keeping any
    /// values the remaining expression decodes for the projection.
    pub(super) fn project(
        &self,
        projection: Option<&super::SelectScanDecoder<'_>>,
        expression: Option<&Expression<'_>>,
        rest: Option<&PartialDecodeCtx>,
    ) -> Result<Option<Vec<Value>>> {
        match (projection, expression) {
            (Some(projection), left) => {
                let filter = left.map(|expression| &expression.compiled);
                projection.read(self.key, self.value, filter, self.cancel)
            }
            (None, Some(expression)) => expression.passing_row(self, rest),
            (None, None) => {
                decode_full_row_with_cancel(self.schema, self.key, self.value, self.cancel)
                    .map(Some)
            }
        }
    }

    #[inline]
    pub(in crate::executor) fn new(
        schema: &'r TableSchema,
        key: &'r [u8],
        value: &'r [u8],
        cancel: Option<&'r CancelToken>,
    ) -> Self {
        Self {
            schema,
            key,
            value,
            cells: StoredRow::new(value),
            cancel,
        }
    }

    fn cell<'c>(&mut self, column: &'c StoredColumn) -> Result<Cell<'c>>
    where
        'r: 'c,
    {
        Ok(match column.place {
            Place::Key(component) => {
                Cell::Value(Cow::Owned(decode_key_component(self.key, component)?))
            }
            Place::Value(cell) => match self.cells.column(cell)? {
                Some(raw) => Cell::Raw(raw),
                None => Cell::Value(Cow::Borrowed(&column.default)),
            },
        })
    }
}

/// The place of a column in the stored rows of a table.
pub(in crate::executor) struct StoredColumn {
    place: Place,
    /// Its value in a row that was stored before the column existed.
    default: Value,
}

#[derive(Clone, Copy)]
enum Place {
    /// The component of the key with this number.
    Key(usize),
    /// The cell of the row with this number.
    Value(usize),
}

impl StoredColumn {
    /// `None` for a column that is computed when it is read, or whose default is.
    fn of(schema: &TableSchema, column: usize) -> Option<Self> {
        let definition = &schema.columns[column];
        if definition.is_virtual() {
            return None;
        }
        let mut key = schema.primary_key_columns.iter();
        if let Some(component) = key.position(|&part| usize::from(part) == column) {
            return Some(Self {
                place: Place::Key(component),
                default: Value::Null,
            });
        }
        let mut cells = schema.non_pk_indices().iter();
        let order = cells.position(|&at| at == column)?;
        let default = try_cached_column_default(definition, schema.is_strict(), None)?;
        Some(Self {
            place: Place::Value(usize::from(schema.encoding_positions()[order])),
            default: default.unwrap_or(Value::Null),
        })
    }
}

/// The value of a column in one row: as it is stored, or made for the row.
enum Cell<'c> {
    Raw(RawColumn<'c>),
    Value(Cow<'c, Value>),
}

impl Cell<'_> {
    fn is_null(&self) -> bool {
        match self {
            Self::Raw(raw) => matches!(raw, RawColumn::Null),
            Self::Value(value) => value.is_null(),
        }
    }

    fn text(&self) -> Option<&str> {
        match self {
            Self::Raw(RawColumn::Text(text)) => Some(text),
            Self::Raw(_) => None,
            Self::Value(value) => match value.as_ref() {
                Value::Text(text) => Some(text),
                _ => None,
            },
        }
    }

    fn value(&self) -> Result<Cow<'_, Value>> {
        Ok(match self {
            Self::Raw(raw) => Cow::Owned(raw.to_value()?),
            Self::Value(value) => Cow::Borrowed(value),
        })
    }
}

/// A test on one cell. The column's value may be NULL.
pub(in crate::executor) enum ColumnTest<'e> {
    Compare(Comparison),
    Between {
        low: Comparison,
        high: Comparison,
        negated: bool,
    },
    In {
        set: ValueSet<'e>,
        negated: bool,
    },
    Like {
        pattern: LikePattern,
        negated: bool,
    },
    IsNull {
        negated: bool,
    },
    /// The value plus or minus a constant stands in a comparison to another one.
    Shifted {
        shift: BinOp,
        by: Value,
        op: BinOp,
        with: Value,
    },
    /// A JSONB document contains this one.
    Contains {
        document: Arc<[u8]>,
        negated: bool,
    },
}

impl ColumnTest<'_> {
    fn can_fail(&self) -> bool {
        matches!(self, Self::Shifted { .. } | Self::Contains { .. })
    }

    fn evaluate(&self, cell: &Cell<'_>, cancel: Option<&CancelToken>) -> Result<Option<bool>> {
        match self {
            Self::IsNull { negated } => Ok(Some(cell.is_null() != *negated)),
            Self::In { set, negated } => {
                let value = cell.value()?;
                set.test_truth(&value, *negated)
            }
            _ if cell.is_null() => Ok(None),
            Self::Compare(comparison) => comparison.holds(cell).map(Some),
            Self::Between { low, high, negated } => {
                Ok(Some((low.holds(cell)? && high.holds(cell)?) != *negated))
            }
            Self::Like { pattern, negated } => {
                Ok(cell.text().map(|text| pattern.matches(text) != *negated))
            }
            Self::Shifted {
                shift,
                by,
                op,
                with,
            } => {
                let value = cell.value()?;
                let shifted = eval_binary_op_with_cancel(&value, *shift, by, cancel)?;
                truth(&eval_binary_op_with_cancel(&shifted, *op, with, cancel)?)
            }
            Self::Contains { document, negated } => {
                let contained = match cell {
                    Cell::Raw(RawColumn::Jsonb(stored)) => Some(
                        crate::json::jsonb_contains_bytes_with_cancel(stored, document, cancel)?,
                    ),
                    other => {
                        let document = Value::Jsonb(document.clone());
                        let (value, op) = (other.value()?, BinOp::JsonContains);
                        truth(&eval_binary_op_with_cancel(&value, op, &document, cancel)?)?
                    }
                };
                Ok(contained.map(|found| found != *negated))
            }
        }
    }
}

/// A comparison with a constant that is of the column's type, or a number beside one.
pub(in crate::executor) struct Comparison {
    op: BinOp,
    with: Value,
    /// One that folds texts.
    collation: Option<Collation>,
}

impl Comparison {
    /// Whether a value that is not NULL stands in it.
    fn holds(&self, cell: &Cell<'_>) -> Result<bool> {
        if let (Some(collation), Some(text), Value::Text(with)) =
            (self.collation, cell.text(), &self.with)
        {
            return Ok(match self.op {
                BinOp::Eq => collation.eq_text(text, with),
                BinOp::NotEq => !collation.eq_text(text, with),
                op => ordering_satisfies(op, collation.cmp_text(text, with)).unwrap_or(false),
            });
        }
        match cell {
            Cell::Raw(raw) => raw_comparison_holds(raw, self.op, &self.with),
            Cell::Value(value) => Ok(comparison_holds(value, self.op, &self.with)),
        }
    }
}

#[inline]
fn raw_comparison_holds(raw: &RawColumn<'_>, op: BinOp, with: &Value) -> Result<bool> {
    // Bounds are usually normalized to the column's own numeric type.
    // Keep mixed types and unordered reals on the general comparison path.
    let numeric = match (raw, with) {
        (RawColumn::Integer(a), Value::Integer(b)) => Some(a.cmp(b)),
        (RawColumn::Real(a), Value::Real(b)) => a.partial_cmp(b),
        _ => None,
    };
    if let Some(order) = numeric {
        return Ok(ordering_satisfies(op, order).unwrap_or(false));
    }
    Ok(match op {
        BinOp::Eq => raw.eq_value(with)?,
        BinOp::NotEq => !raw.eq_value(with)?,
        op => raw
            .cmp_value(with)?
            .and_then(|order| ordering_satisfies(op, order))
            .unwrap_or(false),
    })
}

/// A part of a condition, before the parts beside it are known.
enum Part<'e> {
    Stored(Condition<'e>),
    /// An expression and the columns that it reads.
    Decoded(CompiledExpr<'e>, Vec<usize>),
}

/// Binds a predicate to the physical layout of a table.
struct ConditionCompiler<'s> {
    schema: &'s TableSchema,
    cancel: Option<&'s CancelToken>,
}

impl ConditionCompiler<'_> {
    fn finished<'e>(&self, part: Part<'e>) -> Result<Condition<'e>> {
        let (compiled, mut read) = match part {
            Part::Stored(condition) => return Ok(condition),
            Part::Decoded(compiled, read) => (compiled, read),
        };
        read.sort_unstable();
        read.dedup();
        let columns = (read.len() < self.schema.columns.len())
            .then(|| PartialDecodeCtx::new_with_cancel(self.schema, &read, self.cancel))
            .transpose()?;
        let expression = Expression { compiled, columns };
        Ok(Condition::Expression(Box::new(expression)))
    }

    /// The part that tests `expr`, or `NOT expr` if it is `negated`.
    fn part<'e>(&self, expr: &'e Expr, negated: bool) -> Result<Part<'e>> {
        let op = match expr {
            Expr::UnaryOp {
                op: UnaryOp::Not,
                expr,
            } => return self.part(expr, !negated),
            Expr::BinaryOp {
                op: op @ (BinOp::And | BinOp::Or),
                ..
            } => *op,
            _ => {
                let stored = constant(expr, negated).or_else(|| self.column_test(expr, negated));
                return Ok(stored.map_or_else(|| self.decoded(expr, negated), Part::Stored));
            }
        };
        // What makes AND true makes each operand true, and what makes OR false makes each false.
        let all = (op == BinOp::And) != negated;
        let connecting = if all { BinOp::And } else { BinOp::Or };
        // Only adjacent expressions can share a decode. Moving a later
        // comparison before an expression can swallow an error or skip a call.
        let mut parts = Vec::new();
        for operand in operands(op, expr) {
            let part = self.part(operand, negated)?;
            match (parts.pop(), part) {
                (Some(Part::Decoded(before, mut read)), Part::Decoded(after, more)) => {
                    read.extend(more);
                    parts.push(Part::Decoded(before.connected(connecting, after), read));
                }
                (before, part) => {
                    parts.extend(before);
                    parts.push(part);
                }
            }
        }
        if parts.len() == 1 {
            return Ok(parts.remove(0));
        }
        let tests = parts
            .into_iter()
            .map(|part| self.finished(part))
            .collect::<Result<_>>()?;
        Ok(Part::Stored(if all {
            Condition::All(tests)
        } else {
            Condition::Any(tests)
        }))
    }

    fn decoded<'e>(&self, expr: &'e Expr, negated: bool) -> Part<'e> {
        let columns = self.schema.column_map();
        let compiled = CompiledExpr::compile(expr, columns);
        let compiled = if negated {
            compiled.negated()
        } else {
            compiled
        };
        Part::Decoded(compiled, columns.read_by(expr))
    }

    /// The test of `expr`, or of its opposite, if it is about one column as it is stored.
    fn column_test<'e>(&self, expr: &'e Expr, negated: bool) -> Option<Condition<'e>> {
        let columns = self.schema.column_map();
        let (column, test) = match expr {
            Expr::BinaryOp {
                left,
                op: BinOp::JsonContains,
                right,
            } => {
                let column = self.column(left)?;
                if self.schema.columns[column].data_type != DataType::Jsonb {
                    return None;
                }
                (column, contains(right, negated)?)
            }
            Expr::BinaryOp { left, op, right } => self.comparison(left, *op, right, negated)?,
            Expr::Between {
                expr: operand,
                low,
                high,
                negated: outside,
            } => {
                let column = self.column(operand)?;
                let bound = |op, bound: &Expr| {
                    let collation = compile_collation(operand, bound, columns);
                    self.compared(column, op, resolve_literal(bound)?, collation)
                };
                let test = ColumnTest::Between {
                    low: bound(BinOp::GtEq, low)?,
                    high: bound(BinOp::LtEq, high)?,
                    negated: *outside != negated,
                };
                (column, test)
            }
            Expr::InList { .. } | Expr::InSet { .. } | Expr::Quantified { .. } => {
                let (operand, set, outside) = ValueSet::of(expr, columns)?;
                let test = ColumnTest::In {
                    set,
                    negated: outside != negated,
                };
                (self.column(operand)?, test)
            }
            Expr::Like {
                expr: operand,
                pattern,
                escape,
                negated: outside,
            } => {
                let column = self.column(operand)?;
                if self.schema.columns[column].data_type != DataType::Text {
                    return None;
                }
                let test = ColumnTest::Like {
                    pattern: LikePattern::of_constants(pattern, escape.as_deref())?,
                    negated: *outside != negated,
                };
                (column, test)
            }
            Expr::IsNull(operand) => (self.column(operand)?, ColumnTest::IsNull { negated }),
            Expr::IsNotNull(operand) => {
                let test = ColumnTest::IsNull { negated: !negated };
                (self.column(operand)?, test)
            }
            // A boolean is a condition by itself, and so is a number.
            Expr::Column(_) | Expr::QualifiedColumn { .. } => {
                let column = self.column(expr)?;
                let (op, with) = match self.schema.columns[column].data_type {
                    DataType::Boolean => (BinOp::Eq, Value::Boolean(!negated)),
                    DataType::Integer | DataType::Real if negated => (BinOp::Eq, Value::Integer(0)),
                    DataType::Integer | DataType::Real => (BinOp::NotEq, Value::Integer(0)),
                    _ => return None,
                };
                let test = ColumnTest::Compare(self.compared(column, op, with, None)?);
                (column, test)
            }
            _ => return None,
        };
        Some(Condition::Column(
            StoredColumn::of(self.schema, column)?,
            test,
        ))
    }

    /// The column that `expr` names, with or without a collation of its own.
    fn column(&self, expr: &Expr) -> Option<usize> {
        match expr {
            Expr::Collate { expr, .. } => self.column(expr),
            _ => self.schema.column_map().column(expr),
        }
    }

    fn comparison<'e>(
        &self,
        left: &Expr,
        op: BinOp,
        right: &Expr,
        negated: bool,
    ) -> Option<(usize, ColumnTest<'e>)> {
        let complement = opposite(op)?;
        let op = if negated { complement } else { op };
        let (operand, op, with) = match (resolve_literal(left), resolve_literal(right)) {
            (None, Some(with)) => (left, op, with),
            (Some(with), None) => (right, flip_op(op), with),
            _ => return None,
        };
        if let Some(column) = self.column(operand) {
            let collation = compile_collation(left, right, self.schema.column_map());
            let compared = self.compared(column, op, with, collation)?;
            return Some((column, ColumnTest::Compare(compared)));
        }
        let Expr::BinaryOp {
            left: shifted,
            op: shift @ (BinOp::Add | BinOp::Sub),
            right: by,
        } = operand
        else {
            return None;
        };
        let column = self.column(shifted)?;
        let test = ColumnTest::Shifted {
            shift: *shift,
            by: resolve_literal(by)?,
            op,
            with,
        };
        is_shiftable(self.schema.columns[column].data_type).then_some((column, test))
    }

    /// The comparison of a column with `value`, as one with a value of the column's type where
    /// there is one.
    fn compared(
        &self,
        column: usize,
        op: BinOp,
        value: Value,
        collation: Option<Collation>,
    ) -> Option<Comparison> {
        let data_type = self.schema.columns[column].data_type;
        let (op, with) = match key_bound(data_type, op, &value) {
            KeyBound::Key(op, key) => (op, key),
            KeyBound::Nothing | KeyBound::Unknown => (op, value.beside(data_type)?.into_owned()),
        };
        compares_as_stored(data_type, &with).then_some(Comparison {
            op,
            with,
            collation,
        })
    }
}

/// Leave invalid constants to the evaluator. They only fail if reached.
fn constant<'e>(expr: &Expr, negated: bool) -> Option<Condition<'e>> {
    let known = truth(&resolve_literal(expr)?).ok()?;
    Some(Condition::Constant(known.map(|value| value != negated)))
}

/// The test for a document in a JSONB column.
fn contains<'e>(document: &Expr, negated: bool) -> Option<ColumnTest<'e>> {
    let document = resolve_literal(document)?;
    match document.beside(DataType::Jsonb)?.into_owned() {
        Value::Jsonb(document) => Some(ColumnTest::Contains { document, negated }),
        _ => None,
    }
}

/// Whether values of a type can be moved by a constant and compared as they are stored.
fn is_shiftable(data_type: DataType) -> bool {
    matches!(
        data_type,
        DataType::Integer | DataType::Real | DataType::Date | DataType::Time | DataType::Timestamp
    )
}

/// Whether the stored values of a type compare with `value` as they are.
fn compares_as_stored(data_type: DataType, value: &Value) -> bool {
    use DataType::{Integer, Interval, Real, Vector};
    let of = value.data_type();
    match data_type {
        Interval | Vector { .. } => false,
        Integer | Real => matches!(of, Integer | Real),
        other => of == other,
    }
}

/// The comparison that holds where `op` does not, but for a NULL. `None` for what is no
/// comparison.
fn opposite(op: BinOp) -> Option<BinOp> {
    Some(match op {
        BinOp::Eq => BinOp::NotEq,
        BinOp::NotEq => BinOp::Eq,
        BinOp::Lt => BinOp::GtEq,
        BinOp::GtEq => BinOp::Lt,
        BinOp::Gt => BinOp::LtEq,
        BinOp::LtEq => BinOp::Gt,
        _ => return None,
    })
}

#[cfg(test)]
#[path = "condition_tests.rs"]
mod tests;
