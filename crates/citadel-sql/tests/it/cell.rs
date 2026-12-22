//! Values as Citadel and SQLite both have them, for the tests that compare the two.

use citadel_sql::Value;
use rusqlite::types::ValueRef;

/// SQLite has no type for a truth value and gives 0 or 1.
#[derive(Clone, Debug)]
pub enum Cell {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
}

/// An integer is no real number. Two sums of real numbers may differ in their last digits.
impl PartialEq for Cell {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Cell::Null, Cell::Null) => true,
            (Cell::Int(a), Cell::Int(b)) => a == b,
            (Cell::Real(a), Cell::Real(b)) => (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0),
            (Cell::Text(a), Cell::Text(b)) => a == b,
            _ => false,
        }
    }
}

impl Cell {
    pub fn of(value: &Value) -> Result<Self, String> {
        Ok(match value {
            Value::Null => Cell::Null,
            Value::Integer(value) => Cell::Int(*value),
            Value::Boolean(value) => Cell::Int(i64::from(*value)),
            Value::Real(value) => Cell::Real(*value),
            Value::Text(value) => Cell::Text(value.to_string()),
            other => return Err(format!("value outside the compared types: {other:?}")),
        })
    }

    fn of_sqlite(value: ValueRef<'_>) -> Result<Self, String> {
        Ok(match value {
            ValueRef::Null => Cell::Null,
            ValueRef::Integer(value) => Cell::Int(value),
            ValueRef::Real(value) => Cell::Real(value),
            ValueRef::Text(value) => Cell::Text(String::from_utf8_lossy(value).into_owned()),
            ValueRef::Blob(_) => return Err("value outside the compared types: a blob".into()),
        })
    }
}

pub type Rows = Vec<Vec<Cell>>;

pub fn cells(rows: &[Vec<Value>]) -> Result<Rows, String> {
    rows.iter()
        .map(|row| row.iter().map(Cell::of).collect())
        .collect()
}

/// The answer of SQLite to a query.
pub fn sqlite_rows(sqlite: &rusqlite::Connection, sql: &str) -> Result<Rows, String> {
    let mut statement = sqlite.prepare(sql).map_err(|error| error.to_string())?;
    statement_rows(&mut statement, [])
}

pub fn statement_rows(
    statement: &mut rusqlite::Statement<'_>,
    parameters: impl rusqlite::Params,
) -> Result<Rows, String> {
    let columns = statement.column_count();
    let mut found = statement
        .query(parameters)
        .map_err(|error| error.to_string())?;
    let mut rows = Vec::new();
    while let Some(row) = found.next().map_err(|error| error.to_string())? {
        let cell = |at| {
            let value = row.get_ref(at).map_err(|error| error.to_string())?;
            Cell::of_sqlite(value)
        };
        rows.push((0..columns).map(cell).collect::<Result<_, _>>()?);
    }
    Ok(rows)
}
