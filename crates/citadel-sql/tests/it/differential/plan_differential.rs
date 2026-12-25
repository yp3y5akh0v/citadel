//! Differential tests against SQLite of the statements the planner has a path for.
//!
//! Each seed draws a table: its key, its indexes, its rows and how often their values
//! repeat. SQLite and Citadel hold the same rows and run the same statements, of the
//! shapes an application sends: conditions on columns, an order, a page, an aggregate, a
//! join. Citadel answers every read on each of its paths: plain, with parameters,
//! prepared, streamed, in a read-only transaction and in a writing one. Changes run
//! between the reads, and prepared reads kept from before a change run again after it.
//!
//! An order that leaves ties lets a page hold any of the tied rows, so a page is checked
//! against the whole ordered answer: the same order keys in the same places, and no row
//! the answer lacks.
//!
//! `CITADEL_SQL_PLAN_SEEDS=<n>` runs the first `n` seeds instead of the default, and
//! `<from>..<to>` those seeds, for a longer sweep or one failing seed.

use std::ops::Range;

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult, PreparedStatement, Value};
use rand::rngs::StdRng;
use rand::SeedableRng;
use rustc_hash::FxHashMap;

use crate::cell::{cells, sqlite_rows, Cell, Rows};
use crate::draw::Draw;

const DEFAULT_SEEDS: u64 = 12;
const STEPS_PER_SEED: usize = 60;
/// Prepared reads kept to run again after a change.
const KEPT_READS: usize = 6;

fn seeds() -> Range<u64> {
    let Ok(wanted) = std::env::var("CITADEL_SQL_PLAN_SEEDS") else {
        return 0..DEFAULT_SEEDS;
    };
    let seed = |text: &str| {
        text.parse()
            .expect("CITADEL_SQL_PLAN_SEEDS is <n> or <a>..<b>")
    };
    match wanted.split_once("..") {
        Some((from, to)) => seed(from)..seed(to),
        None => 0..seed(&wanted),
    }
}

impl Cell {
    fn literal(&self) -> String {
        match self {
            Cell::Null => "NULL".into(),
            Cell::Int(value) => value.to_string(),
            Cell::Real(value) => format!("{value:?}"),
            Cell::Text(value) => format!("'{value}'"),
        }
    }

    fn value(&self) -> Value {
        match self {
            Cell::Null => Value::Null,
            Cell::Int(value) => Value::Integer(*value),
            Cell::Real(value) => Value::Real(*value),
            Cell::Text(value) => Value::Text(value.as_str().into()),
        }
    }

    /// What tells two rows apart when they are counted.
    fn identity(&self) -> String {
        match self {
            Cell::Real(value) => format!("{value:.6}"),
            other => format!("{other:?}"),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Ty {
    Int,
    Real,
    Text,
    /// Text that compares without case. Which spelling stands for a group of equal ones
    /// differs between the engines, so it is grouped and folded by no statement.
    Nocase,
}

#[derive(Clone, Copy, Debug)]
struct Column {
    name: &'static str,
    ty: Ty,
    /// Holds no NULL, so a key may use it.
    required: bool,
}

const fn column(name: &'static str, ty: Ty, required: bool) -> Column {
    Column { name, ty, required }
}

/// `id`, `code` and `r` differ in every row.
const ITEMS: &[Column] = &[
    column("id", Ty::Int, true),
    column("code", Ty::Text, true),
    column("r", Ty::Real, true),
    column("g", Ty::Int, true),
    column("h", Ty::Int, true),
    column("t", Ty::Text, true),
    column("a", Ty::Int, false),
    column("b", Ty::Int, false),
    column("c", Ty::Text, false),
    column("d", Ty::Real, false),
    column("n", Ty::Nocase, false),
    column("z", Ty::Text, false),
];

const ITEM_KEYS: &[&[&str]] = &[
    &["id"],
    &["id"],
    &["id"],
    &["code"],
    &["r"],
    &["g", "id"],
    &["g", "id"],
    &["id", "g"],
    &["g", "h", "id"],
    &["t", "id"],
    &["g", "t", "id"],
    &["h", "code"],
    &["g", "r"],
];

/// `k` differs in every row.
const PARTS: &[Column] = &[
    column("k", Ty::Int, true),
    column("v", Ty::Int, true),
    column("w", Ty::Text, false),
    column("x", Ty::Int, false),
];

const PART_KEYS: &[&[&str]] = &[&["k"], &["k"], &["v", "k"], &["k", "v"]];

const ITEM_COUNTS: &[usize] = &[0, 1, 7, 60, 60, 300, 300, 300, 900, 900, 2500];
const PART_COUNTS: &[usize] = &[0, 5, 40, 40, 200, 700];

/// How many distinct values a repeating column draws from.
const SPREADS: &[usize] = &[2, 5, 12, 40, 150, 1000];

const WORDS: &[&str] = &["ash", "Ash", "ASH", "birch", "Birch", "cedar", "elm", "Elm"];

/// A view of `items` in which `g` and `h`, and `a` and `b`, have the names of each other.
const EXCHANGED: &str = "CREATE VIEW exchanged AS \
    SELECT items.id, code, r, items.h AS g, g AS h, t, b AS a, items.a AS b, c, items.d, n, z \
    FROM items WHERE items.b IS NOT NULL OR g > 1";

/// What a read of `items` can take its rows from instead: the text before its SELECT and the
/// text after its FROM.
const SOURCES: &[(&str, &str)] = &[
    ("", "(SELECT * FROM items) AS items"),
    ("", "(SELECT * FROM items WHERE b > 1) AS items"),
    ("", "exchanged AS items"),
    ("", "(SELECT * FROM exchanged WHERE a IS NOT NULL) AS items"),
    (
        "WITH some AS (SELECT * FROM items WHERE g < 9) ",
        "some AS items",
    ),
    (
        "WITH some AS (SELECT * FROM exchanged), \
         fewer AS (SELECT * FROM some WHERE a < 40) ",
        "fewer AS items",
    ),
];

/// A table as drawn for one seed.
struct Table {
    name: &'static str,
    columns: &'static [Column],
    key: &'static [&'static str],
    /// The columns of each index, for the conditions and orders that lead to it.
    indexes: Vec<Vec<&'static str>>,
    spread: FxHashMap<&'static str, usize>,
    /// One above the greatest id drawn so far.
    next_id: usize,
}

impl Table {
    fn draw(
        rng: &mut StdRng,
        name: &'static str,
        columns: &'static [Column],
        keys: &[&'static [&'static str]],
    ) -> Self {
        let spread = columns
            .iter()
            .map(|column| (column.name, rng.pick(SPREADS)))
            .collect();
        Self {
            name,
            columns,
            key: rng.pick(keys),
            indexes: Vec::new(),
            spread,
            next_id: 1,
        }
    }

    fn column(&self, name: &str) -> Column {
        *self
            .columns
            .iter()
            .find(|column| column.name == name)
            .expect("a column of the table")
    }

    fn definition(&self) -> String {
        let columns: Vec<String> = self
            .columns
            .iter()
            .map(|column| {
                let ty = match column.ty {
                    Ty::Int => "INTEGER",
                    Ty::Real => "REAL",
                    Ty::Text => "TEXT",
                    Ty::Nocase => "TEXT COLLATE NOCASE",
                };
                let required = if column.required { " NOT NULL" } else { "" };
                format!("{} {ty}{required}", column.name)
            })
            .collect();
        format!(
            "CREATE TABLE {} ({}, PRIMARY KEY ({}))",
            self.name,
            columns.join(", "),
            self.key.join(", ")
        )
    }

    /// An index over one to three columns, or over an expression, that the table's rows
    /// allow. An expression leads to no order, so its columns are not kept.
    fn index(&mut self, rng: &mut StdRng, number: usize) -> String {
        let name = format!("{}_{number}", self.name);
        if self.name == "items" && rng.one_in(9) {
            let key = rng.pick(&["LOWER(c)", "(a + b)", "CAST(a AS TEXT)"]);
            return format!("CREATE INDEX {name} ON {} ({key})", self.name);
        }
        let mut columns: Vec<&'static str> = Vec::new();
        for _ in 0..1 + rng.below(3) {
            let column = self.columns[rng.below(self.columns.len())].name;
            if column != "z" && !columns.contains(&column) {
                columns.push(column);
            }
        }
        if columns.is_empty() {
            columns.push(self.columns[0].name);
        }
        let distinct = columns
            .iter()
            .any(|column| ["id", "code", "r", "k"].contains(column));
        let unique = if distinct && rng.one_in(2) {
            "UNIQUE "
        } else {
            ""
        };
        let rows = if self.name == "items" && rng.one_in(5) {
            rng.pick(&[
                " WHERE a > 1",
                " WHERE b IS NOT NULL",
                " WHERE g = 1",
                " WHERE c IS NOT NULL",
            ])
        } else {
            ""
        };
        let sql = format!(
            "CREATE {unique}INDEX {name} ON {} ({}){rows}",
            self.name,
            columns.join(", ")
        );
        self.indexes.push(columns);
        sql
    }

    /// A value of the kind the column's rows hold; for a column whose values differ, that
    /// of some row or of one just past the last.
    fn value(&self, rng: &mut StdRng, column: Column) -> Cell {
        let id = 1 + rng.below(self.next_id + self.next_id / 8 + 1);
        self.value_for(rng, column, id)
    }

    fn value_for(&self, rng: &mut StdRng, column: Column, id: usize) -> Cell {
        if !column.required && rng.one_in(8) {
            return Cell::Null;
        }
        let drawn = rng.below(self.spread[column.name]);
        match column.name {
            "id" | "k" => Cell::Int(id as i64),
            "code" => Cell::Text(format!("k{id:05}")),
            "r" => Cell::Real(id as f64 / 4.0),
            "z" if rng.one_in(60) => Cell::Text("z".repeat(2_000 + rng.below(9_000))),
            "z" => Cell::Text("z".repeat(rng.below(40))),
            _ => match column.ty {
                Ty::Int => Cell::Int(drawn as i64 - 1),
                Ty::Real => Cell::Real(drawn as f64 / 4.0),
                Ty::Text => Cell::Text(format!("c{drawn:03}")),
                Ty::Nocase => Cell::Text(rng.pick(WORDS).into()),
            },
        }
    }

    /// The values of `count` new rows.
    fn rows(&mut self, rng: &mut StdRng, count: usize) -> String {
        let rows: Vec<String> = (0..count)
            .map(|_| {
                let id = self.next_id;
                self.next_id += 1 + usize::from(rng.one_in(4));
                let values: Vec<String> = self
                    .columns
                    .iter()
                    .map(|&column| self.value_for(rng, column, id).literal())
                    .collect();
                format!("({})", values.join(", "))
            })
            .collect();
        rows.join(", ")
    }
}

/// A statement's text with `$n` where a constant stands, and the constants.
#[derive(Default, Clone)]
struct Sql {
    text: String,
    constants: Vec<Cell>,
}

impl Sql {
    /// Keeps a constant and returns the parameter that stands for it.
    fn constant(&mut self, value: Cell) -> String {
        self.constants.push(value);
        format!("${}", self.constants.len())
    }

    /// The text with every constant written out.
    fn literal(&self) -> String {
        self.constants
            .iter()
            .enumerate()
            .rev()
            .fold(self.text.clone(), |text, (at, constant)| {
                text.replace(&format!("${}", at + 1), &constant.literal())
            })
    }

    fn values(&self) -> Vec<Value> {
        self.constants.iter().map(Cell::value).collect()
    }
}

/// One term of an ORDER BY and where the output holds it.
#[derive(Clone)]
struct Order {
    name: String,
    output: usize,
    folded: bool,
}

/// A read, the whole answer it takes its page from, and the page.
#[derive(Clone)]
struct Read {
    page: Sql,
    whole: Sql,
    order: Vec<Order>,
    skip: usize,
    take: Option<usize>,
}

/// A column as a statement names it.
#[derive(Clone, Copy)]
struct Operand<'t> {
    table: &'t Table,
    column: Column,
    qualified: bool,
}

impl Operand<'_> {
    fn sql(&self) -> String {
        if self.qualified {
            format!("{}.{}", self.table.name, self.column.name)
        } else {
            self.column.name.to_string()
        }
    }
}

fn operands(table: &Table, qualified: bool) -> Vec<Operand<'_>> {
    table
        .columns
        .iter()
        .map(|&column| Operand {
            table,
            column,
            qualified,
        })
        .collect()
}

/// A column a condition or an order names: most often one a key or an index leads with.
fn leading<'t>(rng: &mut StdRng, columns: &[Operand<'t>]) -> Operand<'t> {
    let any = rng.pick(columns);
    if rng.one_in(4) {
        return any;
    }
    let table = any.table;
    let list: &[&'static str] = if table.indexes.is_empty() || rng.one_in(2) {
        table.key
    } else {
        &table.indexes[rng.below(table.indexes.len())]
    };
    let name = list[rng.below(list.len())];
    Operand {
        column: table.column(name),
        ..any
    }
}

/// A constant compared with a column, now and then of the other number type, written as text,
/// computed, or NULL.
fn constant(rng: &mut StdRng, sql: &mut Sql, operand: Operand<'_>) -> String {
    let value = operand.table.value(rng, operand.column);
    match (operand.column.ty, &value) {
        (Ty::Int, Cell::Int(value)) if rng.one_in(16) => {
            let real = *value as f64 + rng.pick(&[0.0, 0.5, -0.5]);
            sql.constant(Cell::Real(real))
        }
        (Ty::Real, Cell::Real(value)) if rng.one_in(8) => {
            sql.constant(Cell::Int(value.floor() as i64))
        }
        (Ty::Int, Cell::Int(value)) if rng.one_in(16) => {
            let part = sql.constant(Cell::Int(value - 2));
            format!("({part} + 2)")
        }
        (Ty::Int | Ty::Real, Cell::Int(_) | Cell::Real(_)) if rng.one_in(12) => {
            sql.constant(Cell::Text(value.literal()))
        }
        _ => sql.constant(value),
    }
}

fn comparison(rng: &mut StdRng) -> &'static str {
    rng.pick(&["<", "<=", ">", ">="])
}

/// A condition on one of the expressions an index of `items` may hold.
fn expression_condition(rng: &mut StdRng, sql: &mut Sql, operand: Operand<'_>) -> String {
    let column = |name| Operand {
        column: operand.table.column(name),
        ..operand
    };
    let [a, b, c] = ["a", "b", "c"].map(|name| column(name).sql());
    let number = rng.below(12) as i64;
    match rng.below(3) {
        0 => {
            let value = sql.constant(Cell::Text(format!("c{number:03}")));
            format!("LOWER({c}) = {value}")
        }
        1 => {
            let value = sql.constant(Cell::Int(number));
            format!("({a} + {b}) = {value}")
        }
        _ => {
            let value = sql.constant(Cell::Text(number.to_string()));
            format!("CAST({a} AS TEXT) = {value}")
        }
    }
}

/// One condition on a column.
fn condition(rng: &mut StdRng, sql: &mut Sql, columns: &[Operand<'_>]) -> String {
    let operand = leading(rng, columns);
    if operand.table.name == "items" && rng.one_in(24) {
        return expression_condition(rng, sql, operand);
    }
    let name = operand.sql();
    match rng.below(24) {
        0..=8 => {
            let value = constant(rng, sql, operand);
            if rng.one_in(8) {
                format!("{value} = {name}")
            } else {
                format!("{name} = {value}")
            }
        }
        9..=13 => {
            let compare = comparison(rng);
            let value = constant(rng, sql, operand);
            if rng.one_in(8) {
                format!("{value} {compare} {name}")
            } else {
                format!("{name} {compare} {value}")
            }
        }
        14..=15 => {
            let low = constant(rng, sql, operand);
            let high = constant(rng, sql, operand);
            let not = if rng.one_in(6) { " NOT" } else { "" };
            format!("{name}{not} BETWEEN {low} AND {high}")
        }
        16..=18 => {
            let items: Vec<String> = (0..1 + rng.below(6))
                .map(|_| constant(rng, sql, operand))
                .collect();
            let not = if rng.one_in(6) { " NOT" } else { "" };
            format!("{name}{not} IN ({})", items.join(", "))
        }
        19 => format!("{name} IS NULL"),
        20 => format!("{name} IS NOT NULL"),
        21 => {
            let value = constant(rng, sql, operand);
            format!("{name} <> {value}")
        }
        22 => {
            let first = constant(rng, sql, operand);
            let other = leading(rng, columns);
            let second = constant(rng, sql, other);
            format!("({name} = {first} OR {} = {second})", other.sql())
        }
        _ => match operand.column.ty {
            Ty::Text => {
                let pattern = sql.constant(Cell::Text(format!("c{}%", rng.below(3))));
                format!("{name} LIKE {pattern}")
            }
            _ => {
                let value = constant(rng, sql, operand);
                format!("NOT ({name} = {value})")
            }
        },
    }
}

fn filter(rng: &mut StdRng, sql: &mut Sql, columns: &[Operand<'_>]) -> String {
    let count = rng.pick(&[0, 1, 1, 1, 2, 2, 2, 3, 3, 4]);
    let conditions: Vec<String> = (0..count).map(|_| condition(rng, sql, columns)).collect();
    if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    }
}

/// The columns of an ORDER BY: a key's or an index's in their order, or any; then often
/// the rest of the key, which leaves no ties.
fn order_columns<'t>(rng: &mut StdRng, columns: &[Operand<'t>]) -> Vec<Operand<'t>> {
    let any = rng.pick(columns);
    let table = any.table;
    let named = |name: &&'static str| Operand {
        column: table.column(name),
        ..any
    };
    let mut order: Vec<Operand<'t>> = match rng.below(4) {
        0 => vec![any],
        1 if !table.indexes.is_empty() => {
            let index = &table.indexes[rng.below(table.indexes.len())];
            let from = rng.below(index.len());
            index[from..].iter().map(named).collect()
        }
        _ => {
            let from = rng.below(table.key.len());
            table.key[from..].iter().map(named).collect()
        }
    };
    order.truncate(1 + rng.below(3));
    if rng.one_in(2) {
        order.extend(table.key.iter().map(named));
    }
    order
}

/// Appends the page of `order`, whose terms the output holds at `Order::output`.
fn paged(rng: &mut StdRng, body: Sql, order: &[Order]) -> Read {
    let mut whole = body;
    if !order.is_empty() {
        let descending = rng.one_in(2);
        let mixed = rng.one_in(5);
        let positions = rng.one_in(6);
        let terms: Vec<String> = order
            .iter()
            .map(|term| {
                let descending = descending != (mixed && rng.one_in(2));
                let direction = if descending { " DESC" } else { "" };
                let nulls = if rng.one_in(16) {
                    rng.pick(&[" NULLS FIRST", " NULLS LAST"])
                } else {
                    ""
                };
                let output = if positions {
                    (term.output + 1).to_string()
                } else {
                    term.name.clone()
                };
                format!("{output}{direction}{nulls}")
            })
            .collect();
        whole.text += &format!(" ORDER BY {}", terms.join(", "));
    }
    let mut page = whole.clone();
    let (mut skip, mut take) = (0, None);
    if rng.one_in(if order.is_empty() { 6 } else { 2 }) {
        let limit = rng.pick(&[0, 1, 1, 2, 3, 5, 10, 25, 100]);
        take = Some(limit);
        let bound = page.constant(Cell::Int(limit as i64));
        page.text += &format!(" LIMIT {bound}");
        if rng.one_in(3) {
            skip = rng.pick(&[0, 1, 2, 7, 30, 400]);
            let bound = page.constant(Cell::Int(skip as i64));
            page.text += &format!(" OFFSET {bound}");
        }
    }
    Read {
        page,
        whole,
        order: order.to_vec(),
        skip,
        take,
    }
}

/// The outputs and the ORDER BY of a read of rows: some columns, then those of the order
/// that are not among them.
fn ordered_outputs(
    rng: &mut StdRng,
    columns: &[Operand<'_>],
    order: &[Operand<'_>],
) -> (Vec<String>, Vec<Order>) {
    let mut outputs: Vec<String> = (0..1 + rng.below(4))
        .map(|_| {
            let operand = if rng.one_in(2) {
                leading(rng, columns)
            } else {
                rng.pick(columns)
            };
            operand.sql()
        })
        .collect();
    let terms = order
        .iter()
        .map(|operand| {
            let name = operand.sql();
            let output = outputs
                .iter()
                .position(|output| *output == name)
                .unwrap_or_else(|| {
                    outputs.push(name.clone());
                    outputs.len() - 1
                });
            Order {
                name,
                output,
                folded: operand.column.ty == Ty::Nocase,
            }
        })
        .collect();
    (outputs, terms)
}

/// An order over none, some or all of `outputs`, from the first on.
fn first_outputs(rng: &mut StdRng, outputs: &[String]) -> Vec<Order> {
    let count = rng.below(outputs.len() + 1);
    outputs[..count]
        .iter()
        .enumerate()
        .map(|(output, name)| Order {
            name: name.clone(),
            output,
            folded: false,
        })
        .collect()
}

fn rows_read(rng: &mut StdRng, items: &Table) -> Read {
    let columns = operands(items, rng.one_in(3));
    let order = if rng.one_in(4) {
        Vec::new()
    } else {
        order_columns(rng, &columns)
    };
    let (outputs, order) = ordered_outputs(rng, &columns, &order);
    let mut sql = Sql::default();
    let filter = filter(rng, &mut sql, &columns);
    sql.text = format!("SELECT {} FROM items{filter}", outputs.join(", "));
    paged(rng, sql, &order)
}

fn distinct_read(rng: &mut StdRng, items: &Table) -> Read {
    let columns: Vec<Operand<'_>> = operands(items, rng.one_in(3))
        .into_iter()
        .filter(|operand| operand.column.ty != Ty::Nocase)
        .collect();
    let mut outputs: Vec<String> = Vec::new();
    for _ in 0..1 + rng.below(2) {
        let operand = leading(rng, &columns);
        if operand.column.ty != Ty::Nocase && !outputs.contains(&operand.sql()) {
            outputs.push(operand.sql());
        }
    }
    if outputs.is_empty() {
        outputs.push("g".into());
    }
    let order = first_outputs(rng, &outputs);
    let mut sql = Sql::default();
    let filterable = operands(items, rng.one_in(3));
    let filter = filter(rng, &mut sql, &filterable);
    sql.text = format!("SELECT DISTINCT {} FROM items{filter}", outputs.join(", "));
    paged(rng, sql, &order)
}

fn aggregate(rng: &mut StdRng, columns: &[Operand<'_>]) -> String {
    let operand = leading(rng, columns);
    let name = operand.sql();
    let number = matches!(operand.column.ty, Ty::Int | Ty::Real);
    match rng.below(7) {
        0 | 1 => "COUNT(*)".into(),
        2 => format!("COUNT({name})"),
        3 if operand.column.ty != Ty::Nocase => format!("MIN({name})"),
        4 if operand.column.ty != Ty::Nocase => format!("MAX({name})"),
        5 if number => format!("SUM({name})"),
        6 if number => format!("AVG({name})"),
        _ => "COUNT(*)".into(),
    }
}

fn aggregate_read(rng: &mut StdRng, items: &Table) -> Read {
    let columns = operands(items, rng.one_in(3));
    let outputs: Vec<String> = (0..1 + rng.below(3))
        .map(|_| aggregate(rng, &columns))
        .collect();
    let mut sql = Sql::default();
    let filter = filter(rng, &mut sql, &columns);
    sql.text = format!("SELECT {} FROM items{filter}", outputs.join(", "));
    Read {
        page: sql.clone(),
        whole: sql,
        order: Vec::new(),
        skip: 0,
        take: None,
    }
}

fn grouped_read(rng: &mut StdRng, items: &Table) -> Read {
    let columns = operands(items, rng.one_in(3));
    let mut keys: Vec<String> = Vec::new();
    for _ in 0..1 + rng.below(2) {
        let operand = leading(rng, &columns);
        if operand.column.ty != Ty::Nocase && !keys.contains(&operand.sql()) {
            keys.push(operand.sql());
        }
    }
    if keys.is_empty() {
        keys.push("g".into());
    }
    let aggregates = (0..1 + rng.below(2)).map(|_| aggregate(rng, &columns));
    let outputs: Vec<String> = keys.iter().cloned().chain(aggregates).collect();
    let order = first_outputs(rng, &keys);
    let mut sql = Sql::default();
    let filter = filter(rng, &mut sql, &columns);
    let having = if rng.one_in(4) {
        let least = sql.constant(Cell::Int(rng.below(4) as i64));
        format!(" HAVING COUNT(*) > {least}")
    } else {
        String::new()
    };
    sql.text = format!(
        "SELECT {} FROM items{filter} GROUP BY {}{having}",
        outputs.join(", "),
        keys.join(", ")
    );
    paged(rng, sql, &order)
}

fn joined_read(rng: &mut StdRng, items: &Table, parts: &Table) -> Read {
    let item = operands(items, true);
    let part = operands(parts, true);
    let both: Vec<Operand<'_>> = item.iter().chain(&part).copied().collect();
    let join = rng.pick(&[
        "JOIN",
        "JOIN",
        "LEFT JOIN",
        "LEFT JOIN",
        "RIGHT JOIN",
        "FULL JOIN",
    ]);
    // Two columns that both repeat multiply the rows, so only small tables join on them.
    let conditions = [
        "items.a = parts.k",
        "items.id = parts.k",
        "parts.v = items.id",
        "items.g = parts.v",
        "items.b = parts.x",
        "items.c = parts.w",
    ];
    let small = items.next_id * parts.next_id < 20_000;
    let mut on = rng
        .pick(&conditions[..if small { conditions.len() } else { 3 }])
        .to_string();
    if rng.one_in(4) {
        on += rng.pick(&[" AND items.h = parts.v", " AND items.g = parts.x"]);
    }
    let mut sql = Sql::default();
    if rng.one_in(5) {
        on += &format!(" AND {}", condition(rng, &mut sql, &both));
    }
    let order = if rng.one_in(3) {
        Vec::new()
    } else {
        order_columns(rng, &both)
    };
    let (outputs, order) = ordered_outputs(rng, &both, &order);
    let filter = filter(rng, &mut sql, &both);
    let (first, second) = if rng.one_in(4) {
        ("parts", "items")
    } else {
        ("items", "parts")
    };
    sql.text = format!(
        "SELECT {} FROM {first} {join} {second} ON {on}{filter}",
        outputs.join(", ")
    );
    paged(rng, sql, &order)
}

fn read(rng: &mut StdRng, items: &Table, parts: &Table) -> Read {
    let mut read = match rng.below(20) {
        0..=10 => rows_read(rng, items),
        11..=12 => distinct_read(rng, items),
        13..=14 => aggregate_read(rng, items),
        15..=16 => grouped_read(rng, items),
        _ => joined_read(rng, items, parts),
    };
    if rng.one_in(2) {
        let (with, source) = rng.pick(SOURCES);
        for sql in [&mut read.page, &mut read.whole] {
            // The table stands after one of the two words.
            for word in ["FROM", "JOIN"] {
                let table = format!(" {word} items");
                sql.text = sql.text.replacen(&table, &format!(" {word} {source}"), 1);
            }
            sql.text.insert_str(0, with);
        }
    }
    read
}

/// A change to `items`.
struct Change {
    sql: Sql,
    /// The statements that make it in SQLite, where they differ. SQLite looks for a key among
    /// the rows as they stand while an UPDATE runs, so there the rows are taken out and put
    /// back with their new values.
    reference: Vec<Sql>,
}

impl Change {
    fn update(items: &Table, assignments: &[(&str, String)], filter: &str, mut sql: Sql) -> Self {
        let set_list: Vec<String> = assignments
            .iter()
            .map(|(name, value)| format!("{name} = {value}"))
            .collect();
        let new_values = items.columns.iter().map(|column| {
            let assigned = assignments.iter().find(|(name, _)| *name == column.name);
            assigned.map_or(column.name, |(_, value)| value.as_str())
        });
        let new_values = new_values.collect::<Vec<_>>().join(", ");
        let reference = [
            "DROP TABLE IF EXISTS changed".to_string(),
            format!("CREATE TEMP TABLE changed AS SELECT {new_values} FROM items{filter}"),
            format!("DELETE FROM items{filter}"),
            "INSERT INTO items SELECT * FROM changed".to_string(),
        ];
        let reference = reference.map(|text| Sql {
            text,
            constants: sql.constants.clone(),
        });
        sql.text = format!("UPDATE items SET {}{filter}", set_list.join(", "));
        Self {
            sql,
            reference: reference.to_vec(),
        }
    }
}

impl From<Sql> for Change {
    fn from(sql: Sql) -> Self {
        Self {
            reference: vec![sql.clone()],
            sql,
        }
    }
}

/// A new value for each row of an UPDATE. One made from the old value may be a key that
/// another of the rows holds.
fn assigned(rng: &mut StdRng, sql: &mut Sql, items: &Table, column: Column) -> String {
    let name = column.name;
    match (column.ty, rng.below(6)) {
        (Ty::Int, 0) => format!("{name} + 1"),
        (Ty::Int, 1) => format!("{name} - 1"),
        (Ty::Int, 2) => format!("{} - {name}", items.next_id),
        (Ty::Real, 0) => format!("{name} + 0.25"),
        (Ty::Real, 1) => format!("0.25 - {name}"),
        _ => {
            let value = items.value(rng, column);
            sql.constant(value)
        }
    }
}

/// A change to `items`. An INSERT or an UPDATE may repeat a value a unique index holds.
fn change(rng: &mut StdRng, items: &mut Table) -> Change {
    let mut sql = Sql::default();
    match rng.below(8) {
        0..=3 => {
            let columns = operands(items, rng.one_in(3));
            let names = ["id", "r", "g", "h", "t", "a", "b", "c", "d", "n", "z"];
            let mut assignments: Vec<(&str, String)> = Vec::new();
            for _ in 0..1 + rng.below(3) {
                let column = items.column(rng.pick(&names));
                if assignments.iter().all(|(name, _)| *name != column.name) {
                    let value = assigned(rng, &mut sql, items, column);
                    assignments.push((column.name, value));
                }
            }
            let filter = filter(rng, &mut sql, &columns);
            return Change::update(items, &assignments, &filter, sql);
        }
        4 | 5 => {
            let columns = operands(items, rng.one_in(3));
            let conditions = [
                condition(rng, &mut sql, &columns),
                condition(rng, &mut sql, &columns),
            ];
            sql.text = format!("DELETE FROM items WHERE {}", conditions.join(" AND "));
        }
        6 => {
            let count = 1 + rng.below(12);
            sql.text = format!("INSERT INTO items VALUES {}", items.rows(rng, count));
        }
        _ => {
            // Rows that stand already, under their own key, and new ones.
            let resume = items.next_id;
            items.next_id = 1 + rng.below(resume);
            let count = 1 + rng.below(4);
            let rows = items.rows(rng, count);
            items.next_id = items.next_id.max(resume);
            let action = rng.pick(&["NOTHING", "UPDATE SET b = excluded.b, a = items.a + 1"]);
            sql.text = format!(
                "INSERT INTO items VALUES {rows} ON CONFLICT ({}) DO {action}",
                items.key.join(", ")
            );
        }
    }
    sql.into()
}

fn text<T>(result: citadel_sql::Result<T>) -> Result<T, String> {
    result.map_err(|error| format!("error: {error}"))
}

/// Why `rows` are no page of `whole`, the answer in its order.
fn page_error(read: &Read, rows: &Rows, whole: &Rows) -> Option<String> {
    let rest = whole.len().saturating_sub(read.skip);
    let expected = read.take.map_or(rest, |take| take.min(rest));
    if rows.len() != expected {
        return Some(format!("{} rows, not {expected}", rows.len()));
    }
    let key = |row: &[Cell], term: &Order| match &row[term.output] {
        Cell::Text(value) if term.folded => Cell::Text(value.to_ascii_lowercase()),
        cell => cell.clone(),
    };
    for (at, (row, reference)) in rows
        .iter()
        .zip(&whole[read.skip.min(whole.len())..])
        .enumerate()
    {
        for term in &read.order {
            let (found, wanted) = (key(row, term), key(reference, term));
            if found != wanted {
                return Some(format!(
                    "row {at} has {found:?} in output {}, not {wanted:?}",
                    term.output + 1
                ));
            }
        }
    }
    let identity = |row: &Vec<Cell>| row.iter().map(Cell::identity).collect::<Vec<_>>();
    let mut left: FxHashMap<Vec<String>, usize> = FxHashMap::default();
    for row in whole {
        *left.entry(identity(row)).or_default() += 1;
    }
    rows.iter().find_map(|row| {
        let spare = left.get_mut(&identity(row)).filter(|count| **count > 0);
        match spare {
            Some(count) => {
                *count -= 1;
                None
            }
            None => Some(format!("{row:?} is not in the answer")),
        }
    })
}

/// SQLite and Citadel with the same tables.
struct Engines {
    database: citadel::Database,
    sqlite: rusqlite::Connection,
    setup: Vec<String>,
}

impl Engines {
    fn new(rng: &mut StdRng, items: &mut Table, parts: &mut Table) -> Self {
        let item_count = rng.pick(ITEM_COUNTS);
        let part_count = rng.pick(PART_COUNTS);
        let mut setup = vec![
            items.definition(),
            parts.definition(),
            EXCHANGED.to_string(),
        ];
        let mut indexes = Vec::new();
        for number in 0..rng.below(5) {
            indexes.push(items.index(rng, number));
        }
        for number in 0..rng.below(3) {
            indexes.push(parts.index(rng, number));
        }
        let mut rows = Vec::new();
        for (table, count) in [(items, item_count), (parts, part_count)] {
            for start in (0..count).step_by(200) {
                let values = table.rows(rng, (count - start).min(200));
                rows.push(format!("INSERT INTO {} VALUES {values}", table.name));
            }
        }
        // An index made over rows is built another way than one the rows are written to.
        if rng.one_in(2) {
            setup.extend(indexes);
            setup.extend(rows);
        } else {
            setup.extend(rows);
            setup.extend(indexes);
        }
        let database = DatabaseBuilder::new("")
            .passphrase(b"plan-differential")
            .argon2_profile(Argon2Profile::Iot)
            .create_in_memory()
            .unwrap();
        let sqlite = rusqlite::Connection::open_in_memory().unwrap();
        let connection = Connection::open(&database).unwrap();
        for sql in &setup {
            let shown = || sql.chars().take(400).collect::<String>();
            connection
                .execute(sql)
                .unwrap_or_else(|error| panic!("citadel setup {}: {error}", shown()));
            sqlite
                .execute_batch(sql)
                .unwrap_or_else(|error| panic!("sqlite setup {}: {error}", shown()));
        }
        drop(connection);
        setup.retain(|sql| !sql.starts_with("INSERT"));
        setup.push(format!("{item_count} items, {part_count} parts"));
        Self {
            database,
            sqlite,
            setup,
        }
    }
}

struct Report {
    checked: usize,
    failures: Vec<String>,
}

/// One seed's engines and what they disagree on.
struct Run<'a> {
    seed: u64,
    engines: &'a Engines,
    report: &'a mut Report,
}

impl Run<'_> {
    fn fail(&mut self, path: &str, sql: &Sql, reason: &str) {
        let plan = Connection::open(&self.engines.database)
            .and_then(|connection| connection.query(&format!("EXPLAIN {}", sql.literal())))
            .map_or_else(|error| error.to_string(), |plan| format!("{:?}", plan.rows));
        self.report.failures.push(format!(
            "seed {} {path}: {}\n  {reason}\n  with {:?}\n  plan {plan}\n  {}",
            self.seed,
            sql.text,
            sql.constants,
            self.engines.setup.join("; ")
        ));
    }

    fn check(&mut self, path: &str, read: &Read, whole: &Rows, answer: Result<Rows, String>) {
        let reason = match answer {
            Ok(rows) => page_error(read, &rows, whole),
            Err(error) => Some(error),
        };
        if let Some(reason) = reason {
            self.fail(path, &read.page, &reason);
        }
    }

    fn whole(&self, read: &Read) -> Rows {
        let sql = read.whole.literal();
        sqlite_rows(&self.engines.sqlite, &sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    fn read(&mut self, connection: &Connection<'_>, other: &Connection<'_>, read: &Read) {
        self.report.checked += 1;
        let whole = self.whole(read);
        let literal = read.page.literal();
        let values = read.page.values();
        let plain = |connection: &Connection<'_>| {
            text(connection.query(&literal)).and_then(|result| cells(&result.rows))
        };
        self.check("plain", read, &whole, plain(connection));
        let bound = text(connection.query_params(&read.page.text, &values));
        self.check(
            "parameters",
            read,
            &whole,
            bound.and_then(|result| cells(&result.rows)),
        );
        for begin in ["BEGIN READ ONLY", "BEGIN"] {
            other.execute(begin).unwrap();
            self.check(begin, read, &whole, plain(other));
            other.execute("ROLLBACK").unwrap();
        }
    }

    fn prepared(&mut self, statement: &PreparedStatement<'_, '_>, read: &Read) {
        self.report.checked += 1;
        let whole = self.whole(read);
        let values = read.page.values();
        let collected = text(statement.query_collect(&values));
        self.check(
            "prepared",
            read,
            &whole,
            collected.and_then(|result| cells(&result.rows)),
        );
        let streamed = text(statement.query(&values).and_then(|rows| rows.collect()));
        self.check(
            "streamed",
            read,
            &whole,
            streamed.and_then(|result| cells(&result.rows)),
        );
        let rest = whole.len().saturating_sub(read.skip);
        let expected = rest > 0 && read.take != Some(0);
        match statement.exists(&values) {
            Ok(exists) if exists == expected => {}
            other => self.fail("exists", &read.page, &format!("{other:?}, not {expected}")),
        }
    }

    /// Applies a change to both engines and returns whether they still agree.
    fn change(&mut self, connection: &Connection<'_>, change: &Change, with_values: bool) -> bool {
        self.report.checked += 1;
        let sqlite = &self.engines.sqlite;
        sqlite.execute_batch("BEGIN").unwrap();
        let expected = change
            .reference
            .iter()
            .try_fold(0, |_, sql| sqlite.execute(&sql.literal(), []));
        let end = expected.as_ref().map_or("ROLLBACK", |_| "COMMIT");
        sqlite.execute_batch(end).unwrap();
        let sql = &change.sql;
        let changed = if with_values {
            connection.execute_params(&sql.text, &sql.values())
        } else {
            connection.execute(&sql.literal())
        };
        // A row that breaks a unique index is refused by both, and changes neither.
        let reason = match (&changed, &expected) {
            (Ok(ExecutionResult::RowsAffected(count)), Ok(wanted)) if *count == *wanted as u64 => {
                None
            }
            (Err(_), Err(_)) => None,
            _ => Some(format!("{changed:?}, not {expected:?}")),
        };
        let rows = Sql {
            text: "SELECT * FROM items".into(),
            constants: Vec::new(),
        };
        let table = Read {
            page: rows.clone(),
            whole: rows,
            order: Vec::new(),
            skip: 0,
            take: None,
        };
        let reason = reason.or_else(|| {
            let whole = self.whole(&table);
            match text(connection.query("SELECT * FROM items")).and_then(|found| cells(&found.rows))
            {
                Ok(found) => page_error(&table, &found, &whole),
                Err(error) => Some(error),
            }
        });
        match reason {
            Some(reason) => {
                self.fail("change", sql, &reason);
                false
            }
            None => true,
        }
    }
}

/// Stops a seed at the first change the engines disagree on: every later statement would
/// start from different rows.
fn run_seed(seed: u64, report: &mut Report) {
    let mut rng = StdRng::seed_from_u64(0x91A2_0000_0000 + seed);
    let mut items = Table::draw(&mut rng, "items", ITEMS, ITEM_KEYS);
    let mut parts = Table::draw(&mut rng, "parts", PARTS, PART_KEYS);
    let engines = Engines::new(&mut rng, &mut items, &mut parts);
    let connection = Connection::open(&engines.database).unwrap();
    let other = Connection::open(&engines.database).unwrap();
    let mut run = Run {
        seed,
        engines: &engines,
        report,
    };
    let mut kept: Vec<(PreparedStatement<'_, '_>, Read)> = Vec::new();
    for _ in 0..STEPS_PER_SEED {
        if rng.one_in(6) {
            let change = change(&mut rng, &mut items);
            let with_values = rng.one_in(2);
            if !run.change(&connection, &change, with_values) {
                return;
            }
            for (statement, read) in &kept {
                run.prepared(statement, read);
            }
            continue;
        }
        let read = read(&mut rng, &items, &parts);
        run.read(&connection, &other, &read);
        match connection.prepare(&read.page.text) {
            Ok(statement) => {
                run.prepared(&statement, &read);
                if kept.len() == KEPT_READS {
                    kept.remove(0);
                }
                kept.push((statement, read));
            }
            Err(error) => run.fail("prepare", &read.page, &error.to_string()),
        }
    }
}

#[test]
fn planned_statements_match_sqlite() {
    let mut report = Report {
        checked: 0,
        failures: Vec::new(),
    };
    for seed in seeds() {
        run_seed(seed, &mut report);
    }
    assert!(report.checked > 0);
    assert!(
        report.failures.is_empty(),
        "{} disagreements in {} statements; first:\n{}",
        report.failures.len(),
        report.checked,
        report.failures[..report.failures.len().min(12)].join("\n\n")
    );
}
