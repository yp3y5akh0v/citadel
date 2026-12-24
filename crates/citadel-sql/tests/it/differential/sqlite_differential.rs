//! Differential tests against SQLite over the SQL both engines share.
//!
//! Each seed builds the same schema and rows in both engines, then compares
//! generated queries, run through Citadel's execute and prepared paths and
//! inside a write transaction, or generated data changes, applied both
//! autocommit and inside one transaction, with the tables compared after
//! every change.
//!
//! Generated SQL stays inside the shared semantics: integer and
//! binary-collated text values, divisors guarded by NULLIF, NOCASE columns
//! only in predicates, window functions whose ties share a value, and ORDER BY
//! over every output column so each result has one correct order. An aggregate in a subquery always reads a column of
//! the subquery's own source: SQLite gives one that reads only outer columns
//! to the outer query, which Citadel does not. SQLite runs without its
//! EXISTS-to-join rewrite, which returns wrong rows in 3.51.3. SQLite
//! evaluates UPDATE SET subqueries against rows the statement has already
//! changed, so they read only the other table.
//!
//! `CITADEL_SQL_DIFF_SEEDS=<n>` runs `n` seeds per test instead of the default
//! for a longer sweep.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult};
use rand::rngs::StdRng;
use rand::SeedableRng;

use crate::cell::{cells, sqlite_rows, Rows};
use crate::draw::Draw;

const DEFAULT_SEEDS: u64 = 6;

fn seeds() -> u64 {
    match std::env::var("CITADEL_SQL_DIFF_SEEDS") {
        Ok(count) => count.parse().expect("CITADEL_SQL_DIFF_SEEDS is a count"),
        Err(_) => DEFAULT_SEEDS,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Ty {
    Int,
    Text,
}

#[derive(Clone)]
struct Col {
    sql: String,
    ty: Ty,
    /// NOCASE text: comparable, but never an output value, whose spelling
    /// for case-insensitive ties differs between the engines.
    nocase: bool,
    /// A window function or a subquery that stands in output expressions like
    /// a column. Another subquery cannot read it.
    computed: bool,
}

impl Col {
    fn new(sql: String, ty: Ty) -> Self {
        Self {
            sql,
            ty,
            nocase: false,
            computed: false,
        }
    }

    fn computed(sql: String) -> Self {
        Self {
            computed: true,
            ..Self::new(sql, Ty::Int)
        }
    }
}

struct Table {
    name: &'static str,
    /// A view with the same columns, two of which have the names of each other.
    view: &'static str,
    cols: &'static [(&'static str, Ty, bool)],
}

const T1: Table = Table {
    name: "t1",
    view: "v1",
    cols: &[
        ("id", Ty::Int, false),
        ("a", Ty::Int, false),
        ("b", Ty::Int, false),
        ("c", Ty::Text, false),
        ("d", Ty::Text, true),
    ],
};

const T2: Table = Table {
    name: "t2",
    view: "v2",
    cols: &[
        ("id", Ty::Int, false),
        ("a", Ty::Int, false),
        ("e", Ty::Int, false),
        ("f", Ty::Text, false),
    ],
};

const TABLES: [&Table; 2] = [&T1, &T2];

const VIEWS: [&str; 2] = [
    "CREATE VIEW v1 AS SELECT t1.id, t1.b AS a, a AS b, c, t1.d FROM t1 \
     WHERE t1.a IS NOT NULL OR id > 9",
    "CREATE VIEW v2 AS SELECT t2.id, e AS a, a AS e, t2.f FROM t2",
];

const TEXTS: &[&str] = &["", "a", "b", "ab", "ba", "abc", "B", "A b", "b_a", "a%"];
const NOCASE_TEXTS: &[&str] = &["", "x", "X", "xy", "XY", "Xy", "y", "Y"];
const LIKE_PATTERNS: &[&str] = &["a%", "%b", "_", "%", "a_%", "%a%", "A%", "b", "%\\_%"];

const INDEXES: &[&str] = &[
    "CREATE INDEX t1_a ON t1 (a)",
    "CREATE INDEX t1_c ON t1 (c)",
    "CREATE INDEX t1_ab ON t1 (a, b)",
    "CREATE INDEX t1_d ON t1 (d)",
    "CREATE INDEX t1_b_pos ON t1 (b) WHERE a > 0",
    "CREATE INDEX t2_a ON t2 (a)",
    "CREATE INDEX t2_e_f ON t2 (e, f)",
];

fn scope(table: &Table, alias: &str) -> Vec<Col> {
    table
        .cols
        .iter()
        .map(|&(name, ty, nocase)| Col {
            nocase,
            ..Col::new(format!("{alias}.{name}"), ty)
        })
        .collect()
}

/// The columns around a subquery that it can read: `inner`, its own, hides
/// those of a table of the same name.
fn readable_beside(inner: &[Col], outer: &[Col]) -> Vec<Col> {
    let table = |col: &Col| col.sql.split('.').next().map(str::to_owned);
    let own = table(&inner[0]);
    outer
        .iter()
        .filter(|col| !col.computed && table(col) != own)
        .cloned()
        .collect()
}

fn text_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// A SELECT without its ORDER BY.
struct Core {
    sql: String,
    types: Vec<Ty>,
    /// What ORDER BY calls each output.
    outputs: Vec<String>,
    /// The columns ORDER BY can read besides its outputs: none after DISTINCT,
    /// which merges rows.
    cols: Vec<Col>,
}

struct Gen {
    rng: StdRng,
    aliases: usize,
    /// Tables a subquery may read.
    sources: &'static [&'static Table],
}

impl Gen {
    fn new(rng: StdRng) -> Self {
        Self {
            rng,
            aliases: 0,
            sources: &TABLES,
        }
    }

    fn alias(&mut self, prefix: &str) -> String {
        self.aliases += 1;
        format!("{prefix}{}", self.aliases)
    }

    fn int_literal(&mut self) -> String {
        (self.rng.below(11) as i64 - 5).to_string()
    }

    fn column(&mut self, scope: &[Col], ty: Ty, allow_nocase: bool) -> Option<String> {
        let candidates: Vec<&Col> = scope
            .iter()
            .filter(|col| col.ty == ty && (allow_nocase || !col.nocase))
            .collect();
        (!candidates.is_empty()).then(|| self.rng.pick(&candidates).sql.clone())
    }

    fn int_expr(&mut self, scope: &[Col], depth: u32) -> String {
        if depth == 0 || self.rng.one_in(3) {
            return match self.rng.below(6) {
                0 => self.int_literal(),
                1 if self.rng.one_in(3) => "NULL".into(),
                _ => self
                    .column(scope, Ty::Int, false)
                    .unwrap_or_else(|| self.int_literal()),
            };
        }
        let depth = depth - 1;
        match self.rng.below(15) {
            0 => format!(
                "({} + {})",
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            1 => format!(
                "({} - {})",
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            2 => format!(
                "({} * {})",
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            3 => format!(
                "({} / NULLIF({}, 0))",
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            4 => format!(
                "({} % NULLIF({}, 0))",
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            5 => format!("ABS({})", self.int_expr(scope, depth)),
            6 => format!(
                "COALESCE({}, {})",
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            7 => format!(
                "NULLIF({}, {})",
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            8 => format!(
                "CASE WHEN {} THEN {} ELSE {} END",
                self.predicate(scope, depth),
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            9 => format!(
                "IIF({}, {}, {})",
                self.predicate(scope, depth),
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            10 => format!("LENGTH({})", self.text_expr(scope, depth)),
            11 => format!(
                "INSTR({}, {})",
                self.text_expr(scope, depth),
                self.text_expr(scope, depth)
            ),
            12 => format!("SIGN({})", self.int_expr(scope, depth)),
            13 => format!(
                "{}({}, {})",
                self.rng.pick(&["MIN", "MAX"]),
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
            _ => format!(
                "CASE {} WHEN {} THEN {} ELSE {} END",
                self.int_expr(scope, depth),
                self.int_literal(),
                self.int_expr(scope, depth),
                self.int_expr(scope, depth)
            ),
        }
    }

    /// Binary-collated text only; NOCASE columns never become values.
    fn text_expr(&mut self, scope: &[Col], depth: u32) -> String {
        if depth == 0 || self.rng.one_in(3) {
            return match self.rng.below(6) {
                0 => text_literal(self.rng.pick(TEXTS)),
                1 if self.rng.one_in(3) => "NULL".into(),
                _ => self
                    .column(scope, Ty::Text, false)
                    .unwrap_or_else(|| text_literal(self.rng.pick(TEXTS))),
            };
        }
        let depth = depth - 1;
        match self.rng.below(10) {
            0 => format!("UPPER({})", self.text_expr(scope, depth)),
            1 => format!("LOWER({})", self.text_expr(scope, depth)),
            2 => format!(
                "({} || {})",
                self.text_expr(scope, depth),
                self.text_expr(scope, depth)
            ),
            // Starts and lengths from 0 up, whose meaning no engine disputes.
            3 => format!(
                "SUBSTR({}, {}, {})",
                self.text_expr(scope, depth),
                self.rng.below(5),
                self.rng.below(5)
            ),
            4 => format!(
                "SUBSTR({}, {})",
                self.text_expr(scope, depth),
                self.rng.below(5)
            ),
            5 => format!(
                "COALESCE({}, {})",
                self.text_expr(scope, depth),
                self.text_expr(scope, depth)
            ),
            6 => format!(
                "REPLACE({}, {}, {})",
                self.text_expr(scope, depth),
                self.text_expr(scope, 0),
                self.text_expr(scope, 0)
            ),
            7 => format!(
                "CASE WHEN {} THEN {} ELSE {} END",
                self.predicate(scope, depth),
                self.text_expr(scope, depth),
                self.text_expr(scope, depth)
            ),
            8 => format!(
                "{}({})",
                self.rng.pick(&["TRIM", "LTRIM", "RTRIM"]),
                self.text_expr(scope, depth)
            ),
            _ => format!(
                "{}({}, {})",
                self.rng.pick(&["TRIM", "LTRIM", "RTRIM"]),
                self.text_expr(scope, depth),
                text_literal(self.rng.pick(TEXTS))
            ),
        }
    }

    fn expr(&mut self, ty: Ty, scope: &[Col], depth: u32) -> String {
        match ty {
            Ty::Int => self.int_expr(scope, depth),
            Ty::Text => self.text_expr(scope, depth),
        }
    }

    fn comparison(&mut self) -> &'static str {
        self.rng.pick(&["=", "<>", "<", "<=", ">", ">="])
    }

    fn predicate(&mut self, scope: &[Col], depth: u32) -> String {
        if depth == 0 || self.rng.one_in(3) {
            return self.simple_predicate(scope);
        }
        let depth = depth - 1;
        match self.rng.below(7) {
            0 => format!("NOT ({})", self.predicate(scope, depth)),
            1 | 2 => format!(
                "({} AND {})",
                self.predicate(scope, depth),
                self.predicate(scope, depth)
            ),
            3 | 4 => format!(
                "({} OR {})",
                self.predicate(scope, depth),
                self.predicate(scope, depth)
            ),
            5 => self.exists_predicate(scope, depth),
            _ => self.in_subquery_predicate(scope, depth),
        }
    }

    fn simple_predicate(&mut self, scope: &[Col]) -> String {
        match self.rng.below(9) {
            0 => {
                let left = self.int_expr(scope, 1);
                let right = self.int_expr(scope, 1);
                format!("{left} {} {right}", self.comparison())
            }
            1 => {
                let left = self.text_expr(scope, 1);
                let right = self.text_expr(scope, 1);
                format!("{left} {} {right}", self.comparison())
            }
            2 => match self.column(scope, Ty::Text, true) {
                Some(col) if scope.iter().any(|c| c.sql == col && c.nocase) => {
                    let literal = text_literal(self.rng.pick(NOCASE_TEXTS));
                    format!("{col} {} {literal}", self.comparison())
                }
                _ => {
                    let value = self.text_expr(scope, 1);
                    format!(
                        "{value} LIKE {}",
                        text_literal(self.rng.pick(LIKE_PATTERNS))
                    )
                }
            },
            3 => {
                let ty = if self.rng.one_in(2) {
                    Ty::Int
                } else {
                    Ty::Text
                };
                let value = self.expr(ty, scope, 1);
                let not = if self.rng.one_in(2) { " NOT" } else { "" };
                format!("{value} IS{not} NULL")
            }
            4 => {
                let value = self.int_expr(scope, 1);
                let low = self.int_literal();
                let high = self.int_literal();
                let not = if self.rng.one_in(3) { " NOT" } else { "" };
                format!("{value}{not} BETWEEN {low} AND {high}")
            }
            5 => {
                let value = self.int_expr(scope, 1);
                let items: Vec<String> = (0..1 + self.rng.below(3))
                    .map(|_| {
                        if self.rng.one_in(5) {
                            "NULL".into()
                        } else {
                            self.int_literal()
                        }
                    })
                    .collect();
                let not = if self.rng.one_in(3) { " NOT" } else { "" };
                format!("{value}{not} IN ({})", items.join(", "))
            }
            6 => {
                let value = self.text_expr(scope, 1);
                let not = if self.rng.one_in(3) { " NOT" } else { "" };
                format!(
                    "{value}{not} LIKE {}",
                    text_literal(self.rng.pick(LIKE_PATTERNS))
                )
            }
            7 => match self.column(scope, Ty::Text, true) {
                Some(col) if scope.iter().any(|c| c.sql == col && c.nocase) => {
                    let items: Vec<String> = (0..1 + self.rng.below(2))
                        .map(|_| text_literal(self.rng.pick(NOCASE_TEXTS)))
                        .collect();
                    format!("{col} IN ({})", items.join(", "))
                }
                _ => {
                    let left = self.int_expr(scope, 0);
                    format!("{left} = {}", self.int_literal())
                }
            },
            _ => {
                let left = self.int_expr(scope, 0);
                let right = self.int_expr(scope, 0);
                format!("{left} {} {right}", self.comparison())
            }
        }
    }

    /// What a subquery calls its table: often a name of its own, else the
    /// name of a table, which can be the one the query around it reads.
    fn subquery_alias(&mut self) -> String {
        if self.rng.one_in(3) {
            self.rng.pick(&TABLES).name.into()
        } else {
            self.alias("s")
        }
    }

    /// A subquery over a base table that compares up to two of its columns
    /// with the outer scope. Its own filter nests at most `depth` levels.
    fn subquery_source(&mut self, outer: &[Col], depth: u32) -> (String, Vec<Col>, String) {
        let table = self.rng.pick(self.sources);
        let alias = self.subquery_alias();
        let inner = scope(table, &alias);
        let outer = readable_beside(&inner, outer);
        let mut filters = Vec::new();
        for _ in 0..self.rng.below(3) {
            if let Some(outer_col) = self.column(&outer, Ty::Int, false) {
                let inner_col = self.column(&inner, Ty::Int, false).unwrap();
                // Equal values are looked up, any other comparison is evaluated.
                let comparison = if self.rng.one_in(2) {
                    "="
                } else {
                    self.comparison()
                };
                filters.push(format!("{inner_col} {comparison} {outer_col}"));
            }
        }
        if self.rng.one_in(2) {
            filters.push(self.predicate(&inner, depth));
        }
        let from = if alias == table.name {
            alias
        } else {
            format!("{} AS {alias}", self.relation(table))
        };
        let filter = if filters.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", filters.join(" AND "))
        };
        (from, inner, filter)
    }

    fn exists_predicate(&mut self, scope: &[Col], depth: u32) -> String {
        let (from, _, filter) = self.subquery_source(scope, depth);
        let not = if self.rng.one_in(3) { "NOT " } else { "" };
        format!("{not}EXISTS (SELECT 1 FROM {from}{filter})")
    }

    fn in_subquery_predicate(&mut self, scope: &[Col], depth: u32) -> String {
        let (from, inner, filter) = self.subquery_source(scope, depth);
        let value = self.int_expr(scope, 1);
        let selected = self.int_expr(&inner, 1);
        let not = if self.rng.one_in(3) { " NOT" } else { "" };
        format!("{value}{not} IN (SELECT {selected} FROM {from}{filter})")
    }

    fn scalar_subquery(&mut self, scope: &[Col]) -> String {
        let (from, inner, filter) = self.subquery_source(scope, 1);
        let aggregate = match self.rng.below(4) {
            0 => "COUNT(*)".to_string(),
            1 => format!("SUM({})", self.int_expr(&inner, 1)),
            2 => format!("MIN({})", self.int_expr(&inner, 1)),
            _ => format!("MAX({})", self.int_expr(&inner, 1)),
        };
        // The FILTER may read the outer row, and always reads the subquery's
        // own: an aggregate that reads only outer columns belongs to the outer
        // query.
        let aggregate_filter = if self.rng.one_in(3) {
            let own = self
                .column(&inner, Ty::Int, false)
                .expect("every source has an integer column");
            let mut visible = readable_beside(&inner, scope);
            visible.extend(inner);
            format!(
                " FILTER (WHERE {own} {} {} AND {})",
                self.comparison(),
                self.int_literal(),
                self.predicate(&visible, 1)
            )
        } else {
            String::new()
        };
        format!("(SELECT {aggregate}{aggregate_filter} FROM {from}{filter})")
    }

    /// Sometimes a FILTER clause for an aggregate over `scope`.
    fn aggregate_filter(&mut self, scope: &[Col]) -> String {
        if self.rng.one_in(3) {
            format!(" FILTER (WHERE {})", self.predicate(scope, 1))
        } else {
            String::new()
        }
    }

    /// The table or its view.
    fn relation(&mut self, table: &Table) -> &'static str {
        if self.rng.one_in(4) {
            table.view
        } else {
            table.name
        }
    }

    /// FROM clause and the columns it exposes.
    fn source(&mut self) -> (String, Vec<Col>) {
        match self.rng.below(7) {
            0 | 1 => {
                let table = self.rng.pick(&TABLES);
                let alias = self.alias("q");
                let relation = self.relation(table);
                (format!("{relation} AS {alias}"), scope(table, &alias))
            }
            2 | 3 => {
                let left = self.alias("q");
                let right = self.alias("q");
                let mut cols = scope(&T1, &left);
                cols.extend(scope(&T2, &right));
                let join =
                    self.rng
                        .pick(&["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "CROSS JOIN"]);
                let on = if join == "CROSS JOIN" {
                    String::new()
                } else {
                    let key = self.rng.pick(&["a", "e", "id"]);
                    let mut on = format!(" ON {left}.a = {right}.{key}");
                    if self.rng.one_in(3) {
                        on.push_str(&format!(" AND {}", self.simple_predicate(&cols)));
                    }
                    on
                };
                let [first, second] = [&T1, &T2].map(|table| self.relation(table));
                let from = format!("{first} AS {left} {join} {second} AS {right}{on}");
                (from, cols)
            }
            4 => {
                let table = self.rng.pick(&TABLES);
                let alias = self.alias("q");
                let inner = scope(table, &alias);
                let derived = self.alias("d");
                let int_value = self.int_expr(&inner, 1);
                let text_value = self.text_expr(&inner, 1);
                let filter = self.predicate(&inner, 1);
                let from = format!(
                    "(SELECT {alias}.id AS k, {int_value} AS n, {text_value} AS t \
                     FROM {} AS {alias} WHERE {filter}) AS {derived}",
                    self.relation(table)
                );
                let cols = vec![
                    Col::new(format!("{derived}.k"), Ty::Int),
                    Col::new(format!("{derived}.n"), Ty::Int),
                    Col::new(format!("{derived}.t"), Ty::Text),
                ];
                (from, cols)
            }
            _ => {
                let left = self.alias("q");
                let right = self.alias("q");
                let mut cols = scope(&T1, &left);
                cols.extend(scope(&T1, &right));
                let [first, second] = [&T1, &T1].map(|table| self.relation(table));
                let on = format!("ON {left}.b = {right}.a");
                let from = format!("{first} AS {left} JOIN {second} AS {right} {on}");
                (from, cols)
            }
        }
    }

    /// The select list of `exprs` and what ORDER BY calls each: its alias if
    /// it gets one, else its position.
    fn select_list(&mut self, exprs: &[String]) -> (String, Vec<String>) {
        let (items, names): (Vec<String>, Vec<String>) = exprs
            .iter()
            .zip(1..)
            .map(|(expr, position)| {
                if self.rng.one_in(2) {
                    (format!("{expr} AS o{position}"), format!("o{position}"))
                } else {
                    (expr.clone(), position.to_string())
                }
            })
            .unzip();
        (items.join(", "), names)
    }

    /// ORDER BY every output column, after `first` if there is one, then
    /// possibly LIMIT and OFFSET.
    fn order_by(&mut self, first: Option<String>, outputs: Vec<String>) -> String {
        let terms: Vec<String> = first
            .into_iter()
            .chain(outputs)
            .map(|key| {
                let direction = if self.rng.one_in(2) { " DESC" } else { "" };
                let nulls = match self.rng.below(3) {
                    0 => " NULLS FIRST",
                    1 => " NULLS LAST",
                    _ => "",
                };
                format!("{key}{direction}{nulls}")
            })
            .collect();
        let mut clause = format!(" ORDER BY {}", terms.join(", "));
        if self.rng.one_in(3) {
            clause.push_str(&format!(" LIMIT {}", self.rng.below(8)));
            if self.rng.one_in(2) {
                clause.push_str(&format!(" OFFSET {}", self.rng.below(5)));
            }
        }
        clause
    }

    /// A window function every engine computes alike: rows that tie in its
    /// order share a value, and NULLs are placed explicitly.
    fn window(&mut self, scope: &[Col]) -> String {
        let nulls = self.rng.pick(&["NULLS FIRST", "NULLS LAST"]);
        match self.rng.below(5) {
            0 => "COUNT(*) OVER ()".to_string(),
            1 => format!(
                "SUM({}) OVER (PARTITION BY {})",
                self.int_expr(scope, 1),
                self.int_expr(scope, 1)
            ),
            2 => format!("RANK() OVER (ORDER BY {} {nulls})", self.int_expr(scope, 1)),
            3 => format!(
                "DENSE_RANK() OVER (ORDER BY {} DESC {nulls})",
                self.int_expr(scope, 1)
            ),
            _ => format!(
                "SUM({}) OVER (ORDER BY {} {nulls})",
                self.int_expr(scope, 1),
                self.int_expr(scope, 1)
            ),
        }
    }

    /// A window function over a grouped query's groups.
    fn aggregate_window(&mut self, scope: &[Col]) -> String {
        let nulls = self.rng.pick(&["NULLS FIRST", "NULLS LAST"]);
        match self.rng.below(3) {
            0 => "SUM(COUNT(*)) OVER ()".to_string(),
            1 => "RANK() OVER (ORDER BY COUNT(*) DESC)".to_string(),
            _ => format!(
                "DENSE_RANK() OVER (ORDER BY SUM({}) {nulls})",
                self.int_expr(scope, 1)
            ),
        }
    }

    /// Output expressions and their types. Sometimes a subquery and a window
    /// function, which may read it, stand in them like columns.
    fn outputs(&mut self, scope: &[Col], width: usize) -> (Vec<String>, Vec<Ty>) {
        let mut visible = scope.to_vec();
        if self.rng.one_in(3) {
            let subquery = Col::computed(self.scalar_subquery(scope));
            visible.extend([subquery.clone(), subquery]);
        }
        if self.rng.one_in(3) {
            let window = Col::computed(self.window(&visible));
            visible.extend([window.clone(), window]);
        }
        (0..width)
            .map(|_| {
                if self.rng.one_in(7) {
                    (self.window(scope), Ty::Int)
                } else if self.rng.one_in(6) {
                    (self.scalar_subquery(scope), Ty::Int)
                } else if self.rng.one_in(2) {
                    (self.int_expr(&visible, 2), Ty::Int)
                } else {
                    (self.text_expr(&visible, 2), Ty::Text)
                }
            })
            .unzip()
    }

    fn select_core(&mut self, types: Option<&[Ty]>) -> Core {
        let (from, cols) = self.source();
        let width = types.map_or(1 + self.rng.below(3), <[Ty]>::len);
        let (exprs, output_types) = match types {
            Some(types) => (
                types
                    .iter()
                    .map(|&ty| self.expr(ty, &cols, 2))
                    .collect::<Vec<_>>(),
                types.to_vec(),
            ),
            None => self.outputs(&cols, width),
        };
        let filter = if self.rng.one_in(5) {
            String::new()
        } else {
            format!(" WHERE {}", self.predicate(&cols, 2))
        };
        let (distinct, cols) = if types.is_none() && self.rng.one_in(4) {
            ("DISTINCT ", Vec::new())
        } else {
            ("", cols)
        };
        let (list, outputs) = self.select_list(&exprs);
        Core {
            sql: format!("SELECT {distinct}{list} FROM {from}{filter}"),
            types: output_types,
            outputs,
            cols,
        }
    }

    fn aggregate_query(&mut self) -> String {
        let (from, cols) = self.source();
        let keys: Vec<String> = (0..self.rng.below(3))
            .map(|_| {
                if self.rng.one_in(2) {
                    self.column(&cols, Ty::Int, false)
                        .unwrap_or_else(|| self.int_expr(&cols, 1))
                } else {
                    self.text_expr(&cols, 1)
                }
            })
            .collect();
        let aggregates: Vec<String> = (0..1 + self.rng.below(3))
            .map(|_| {
                let aggregate = match self.rng.below(7) {
                    0 => "COUNT(*)".to_string(),
                    1 => format!("COUNT({})", self.int_expr(&cols, 1)),
                    2 => format!("SUM({})", self.int_expr(&cols, 1)),
                    3 => format!("MIN({})", self.expr_of_any_type(&cols)),
                    4 => format!("MAX({})", self.expr_of_any_type(&cols)),
                    5 => format!("COUNT(DISTINCT {})", self.expr_of_any_type(&cols)),
                    _ => format!("AVG({})", self.int_expr(&cols, 1)),
                };
                aggregate + &self.aggregate_filter(&cols)
            })
            .collect();
        let window = self.rng.one_in(4).then(|| self.aggregate_window(&cols));
        let filter = if self.rng.one_in(3) {
            String::new()
        } else {
            format!(" WHERE {}", self.predicate(&cols, 2))
        };
        let exprs: Vec<String> = keys
            .iter()
            .chain(&aggregates)
            .chain(&window)
            .cloned()
            .collect();
        let (list, outputs) = self.select_list(&exprs);
        let mut sql = format!("SELECT {list} FROM {from}{filter}");
        if !keys.is_empty() {
            sql.push_str(&format!(" GROUP BY {}", keys.join(", ")));
            if self.rng.one_in(2) {
                let having = match self.rng.below(3) {
                    0 => format!(
                        "COUNT(*){} > {}",
                        self.aggregate_filter(&cols),
                        self.rng.below(3)
                    ),
                    1 => format!(
                        "SUM({}){} >= {}",
                        self.int_expr(&cols, 1),
                        self.aggregate_filter(&cols),
                        self.int_literal()
                    ),
                    _ => format!(
                        "MIN({}){} IS NOT NULL",
                        self.int_expr(&cols, 1),
                        self.aggregate_filter(&cols)
                    ),
                };
                sql.push_str(&format!(" HAVING {having}"));
            }
        }
        let first = self.rng.one_in(4).then(|| self.aggregate_window(&cols));
        let order = self.order_by(first, outputs);
        sql + &order
    }

    fn expr_of_any_type(&mut self, scope: &[Col]) -> String {
        if self.rng.one_in(2) {
            self.int_expr(scope, 1)
        } else {
            self.text_expr(scope, 1)
        }
    }

    /// A query. Sometimes a CTE stands in the place of the table t2.
    fn query(&mut self) -> String {
        let query = self.query_over_tables();
        if !self.rng.one_in(5) {
            return query;
        }
        let rows = self.simple_predicate(&scope(&T1, T1.name));
        format!("WITH t2 AS (SELECT id, a, b AS e, c AS f FROM t1 WHERE {rows}) {query}")
    }

    fn query_over_tables(&mut self) -> String {
        let (body, first, outputs) = match self.rng.below(6) {
            0..=2 => {
                let core = self.select_core(None);
                let first = self.rng.one_in(4).then(|| self.window(&core.cols));
                (core.sql, first, core.outputs)
            }
            3 | 4 => return self.aggregate_query(),
            _ => {
                let left = self.select_core(None);
                let right = self.select_core(Some(&left.types));
                let op = self
                    .rng
                    .pick(&["UNION", "UNION ALL", "INTERSECT", "EXCEPT"]);
                (
                    format!("{} {op} {}", left.sql, right.sql),
                    None,
                    left.outputs,
                )
            }
        };
        let order = self.order_by(first, outputs);
        body + &order
    }

    /// One data change. New rows take ids from `next_id` upward, above every
    /// id either table holds.
    fn change(&mut self, next_id: i64) -> String {
        let table = self.rng.pick(&TABLES);
        let target = scope(table, table.name);
        match self.rng.below(8) {
            0..=2 => self.update(table, &target),
            3 => format!(
                "DELETE FROM {} WHERE {}",
                table.name,
                self.predicate(&target, 2)
            ),
            4 | 5 => {
                let rows: Vec<String> = (0..1 + self.rng.below(3) as i64)
                    .map(|offset| row_literal(&mut self.rng, table, next_id + offset))
                    .collect();
                format!("INSERT INTO {} VALUES {}", table.name, rows.join(", "))
            }
            _ => {
                let source = self.rng.pick(&TABLES);
                let alias = self.alias("q");
                let cols = scope(source, &alias);
                let values: Vec<String> = table
                    .cols
                    .iter()
                    .map(|&(name, ty, _)| {
                        if name == "id" {
                            format!("{alias}.id + {next_id}")
                        } else {
                            self.expr(ty, &cols, 2)
                        }
                    })
                    .collect();
                let filter = self.predicate(&cols, 2);
                // The limit keeps the tables near their starting size.
                format!(
                    "INSERT INTO {} SELECT {} FROM {} AS {alias} WHERE {filter} \
                     ORDER BY {alias}.id LIMIT {}",
                    table.name,
                    values.join(", "),
                    source.name,
                    1 + self.rng.below(4)
                )
            }
        }
    }

    fn update(&mut self, table: &Table, target: &[Col]) -> String {
        let mut columns: Vec<(&str, Ty)> = table
            .cols
            .iter()
            .filter(|&&(name, ..)| name != "id")
            .map(|&(name, ty, _)| (name, ty))
            .collect();
        let other: &'static [&'static Table] = if table.name == T1.name {
            &[&T2]
        } else {
            &[&T1]
        };
        let saved = std::mem::replace(&mut self.sources, other);
        let assignments: Vec<String> = (0..1 + self.rng.below(2))
            .map(|_| {
                let (name, ty) = columns.remove(self.rng.below(columns.len()));
                let value = if ty == Ty::Int && self.rng.one_in(3) {
                    self.scalar_subquery(target)
                } else {
                    self.expr(ty, target, 2)
                };
                format!("{name} = {value}")
            })
            .collect();
        self.sources = saved;
        let filter = if self.rng.one_in(6) {
            String::new()
        } else {
            format!(" WHERE {}", self.predicate(target, 2))
        };
        format!(
            "UPDATE {} SET {}{filter}",
            table.name,
            assignments.join(", ")
        )
    }
}

fn citadel_query(connection: &Connection<'_>, sql: &str) -> Result<Rows, String> {
    connection
        .query(sql)
        .map_err(|error| error.to_string())
        .and_then(|result| cells(&result.rows))
}

fn citadel_prepared_query(connection: &Connection<'_>, sql: &str) -> Result<Rows, String> {
    connection
        .prepare(sql)
        .and_then(|statement| statement.query_collect(&[]))
        .map_err(|error| error.to_string())
        .and_then(|result| cells(&result.rows))
}

fn sqlite_change(sqlite: &rusqlite::Connection, sql: &str) -> Result<u64, String> {
    sqlite
        .execute(sql, [])
        .map(|count| count as u64)
        .map_err(|error| error.to_string())
}

fn citadel_change(connection: &Connection<'_>, sql: &str) -> Result<u64, String> {
    match connection.execute(sql).map_err(|error| error.to_string())? {
        ExecutionResult::RowsAffected(count) => Ok(count),
        other => Err(format!("expected a row count: {other:?}")),
    }
}

fn citadel_prepared_change(connection: &Connection<'_>, sql: &str) -> Result<u64, String> {
    connection
        .prepare(sql)
        .and_then(|statement| statement.execute(&[]))
        .map_err(|error| error.to_string())
}

/// SQLite and two Citadel databases holding the same rows: one for
/// autocommit statements, one for statements inside an explicit transaction.
struct Engines {
    autocommit: citadel::Database,
    transactional: citadel::Database,
    sqlite: rusqlite::Connection,
}

impl Engines {
    fn new(rng: &mut StdRng) -> Self {
        let create = || {
            DatabaseBuilder::new("")
                .passphrase(b"differential")
                .argon2_profile(Argon2Profile::Iot)
                .create_in_memory()
                .unwrap()
        };
        let engines = Self {
            autocommit: create(),
            transactional: create(),
            sqlite: rusqlite::Connection::open_in_memory().unwrap(),
        };
        without_exists_to_join(&engines.sqlite);
        let mut setup = vec![
            "CREATE TABLE t1 (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, b INTEGER, \
             c TEXT, d TEXT COLLATE NOCASE)"
                .to_string(),
            "CREATE TABLE t2 (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, e INTEGER, f TEXT)"
                .to_string(),
        ];
        setup.extend(VIEWS.map(String::from));
        setup.extend(
            INDEXES
                .iter()
                .filter(|_| rng.one_in(2))
                .map(|index| index.to_string()),
        );
        setup.push(insert_rows(rng, &T1, 1, 40));
        setup.push(insert_rows(rng, &T2, 1, 30));
        for database in [&engines.autocommit, &engines.transactional] {
            let connection = Connection::open(database).unwrap();
            for sql in &setup {
                connection
                    .execute(sql)
                    .unwrap_or_else(|error| panic!("citadel setup {sql}: {error}"));
            }
        }
        for sql in &setup {
            engines
                .sqlite
                .execute_batch(sql)
                .unwrap_or_else(|error| panic!("sqlite setup {sql}: {error}"));
        }
        engines
    }

    /// One above the largest id either table holds.
    fn next_id(&self) -> i64 {
        self.sqlite
            .query_row(
                "SELECT COALESCE(MAX(id), 0) + 1 FROM (SELECT id FROM t1 UNION ALL SELECT id FROM t2)",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }
}

/// SQLite 3.51.3 rewrites a WHERE EXISTS into a join that returns wrong rows:
/// it counts OFFSET against every match, and drops an outer row when the
/// subquery ORs a comparison on a NOCASE-indexed column with a correlated
/// one. The oracle runs without that rewrite.
fn without_exists_to_join(sqlite: &rusqlite::Connection) {
    const SQLITE_EXISTS_TO_JOIN: std::ffi::c_uint = 0x4000_0000;
    // SAFETY: the handle belongs to a live connection, and this operation
    // only sets which of its optimizations are off.
    let status = unsafe {
        rusqlite::ffi::sqlite3_test_control(
            rusqlite::ffi::SQLITE_TESTCTRL_OPTIMIZATIONS,
            sqlite.handle(),
            SQLITE_EXISTS_TO_JOIN,
        )
    };
    assert_eq!(status, rusqlite::ffi::SQLITE_OK);
}

fn value_literal(rng: &mut StdRng, ty: Ty, nocase: bool) -> String {
    if rng.one_in(5) {
        return "NULL".into();
    }
    match (ty, nocase) {
        (Ty::Int, _) => (rng.below(9) as i64 - 4).to_string(),
        (Ty::Text, false) => text_literal(rng.pick(TEXTS)),
        (Ty::Text, true) => text_literal(rng.pick(NOCASE_TEXTS)),
    }
}

fn row_literal(rng: &mut StdRng, table: &Table, id: i64) -> String {
    let values: Vec<String> = table
        .cols
        .iter()
        .map(|&(name, ty, nocase)| {
            if name == "id" {
                id.to_string()
            } else {
                value_literal(rng, ty, nocase)
            }
        })
        .collect();
    format!("({})", values.join(", "))
}

fn insert_rows(rng: &mut StdRng, table: &Table, first: i64, count: i64) -> String {
    let rows: Vec<String> = (first..first + count)
        .map(|id| row_literal(rng, table, id))
        .collect();
    format!("INSERT INTO {} VALUES {}", table.name, rows.join(", "))
}

#[derive(Default)]
struct Report {
    checked: usize,
    mismatches: Vec<String>,
}

impl Report {
    /// Records a disagreement and returns whether the engines agree.
    fn agree<T: PartialEq + std::fmt::Debug>(
        &mut self,
        path: &str,
        sql: &str,
        actual: &T,
        expected: &T,
    ) -> bool {
        if actual == expected {
            return true;
        }
        self.mismatches.push(format!(
            "{path}: {sql}\n  citadel: {actual:?}\n  sqlite:  {expected:?}"
        ));
        false
    }

    fn compare_query(
        &mut self,
        autocommit: &Connection<'_>,
        transaction: &Connection<'_>,
        sqlite: &rusqlite::Connection,
        sql: &str,
    ) {
        self.checked += 1;
        let expected = sqlite_rows(sqlite, sql);
        for (path, actual) in [
            ("execute", citadel_query(autocommit, sql)),
            ("prepared", citadel_prepared_query(autocommit, sql)),
            ("transaction", citadel_query(transaction, sql)),
        ] {
            self.agree(path, sql, &actual, &expected);
        }
    }

    /// Applies one change to every engine, then compares the row counts and
    /// every table. Returns whether all of them agree.
    fn compare_change(
        &mut self,
        autocommit: &Connection<'_>,
        transaction: &Connection<'_>,
        sqlite: &rusqlite::Connection,
        sql: &str,
    ) -> bool {
        self.checked += 1;
        let expected = sqlite_change(sqlite, sql);
        let execute = citadel_change(autocommit, sql);
        let prepared = citadel_prepared_change(transaction, sql);
        let counted = self.agree("execute", sql, &execute, &expected)
            & self.agree("prepared in a transaction", sql, &prepared, &expected);
        counted
            && self.compare_tables("execute", autocommit, sqlite, sql)
                & self.compare_tables("prepared in a transaction", transaction, sqlite, sql)
    }

    fn compare_tables(
        &mut self,
        path: &str,
        connection: &Connection<'_>,
        sqlite: &rusqlite::Connection,
        sql: &str,
    ) -> bool {
        TABLES.iter().fold(true, |agree, table| {
            let read = format!("SELECT * FROM {} ORDER BY id", table.name);
            let context = format!("{sql}\n  then {read}");
            let actual = citadel_query(connection, &read);
            let expected = sqlite_rows(sqlite, &read);
            self.agree(path, &context, &actual, &expected) && agree
        })
    }
}

fn run_queries(seed: u64, queries: usize, report: &mut Report) {
    let mut rng = StdRng::seed_from_u64(seed);
    let engines = Engines::new(&mut rng);
    let autocommit = Connection::open(&engines.autocommit).unwrap();
    let transaction = Connection::open(&engines.transactional).unwrap();
    transaction.execute("BEGIN").unwrap();
    let mut generator = Gen::new(rng);
    for _ in 0..queries {
        let sql = generator.query();
        report.compare_query(&autocommit, &transaction, &engines.sqlite, &sql);
    }
    transaction.execute("ROLLBACK").unwrap();
}

/// Stops a seed at its first disagreement: every later statement would start
/// from different rows.
fn run_changes(seed: u64, statements: usize, report: &mut Report) {
    let mut rng = StdRng::seed_from_u64(seed);
    let engines = Engines::new(&mut rng);
    let autocommit = Connection::open(&engines.autocommit).unwrap();
    let transaction = Connection::open(&engines.transactional).unwrap();
    transaction.execute("BEGIN").unwrap();
    let mut generator = Gen::new(rng);
    for _ in 0..statements {
        let sql = generator.change(engines.next_id());
        if !report.compare_change(&autocommit, &transaction, &engines.sqlite, &sql) {
            return;
        }
    }
    transaction.execute("COMMIT").unwrap();
    report.compare_tables(
        "committed transaction",
        &transaction,
        &engines.sqlite,
        "COMMIT",
    );
}

fn assert_clean(report: &Report) {
    assert!(report.checked > 0);
    assert!(
        report.mismatches.is_empty(),
        "{} of {} statements disagree with SQLite; first:\n{}",
        report.mismatches.len(),
        report.checked,
        report.mismatches[..report.mismatches.len().min(8)].join("\n")
    );
}

#[test]
fn generated_queries_match_sqlite() {
    let mut report = Report::default();
    for seed in 0..seeds() {
        run_queries(0xD1FF_0000 + seed, 250, &mut report);
    }
    assert_clean(&report);
}

#[test]
fn generated_changes_match_sqlite() {
    let mut report = Report::default();
    for seed in 0..seeds() {
        run_changes(0xC4A6_0000 + seed, 80, &mut report);
    }
    assert_clean(&report);
}
