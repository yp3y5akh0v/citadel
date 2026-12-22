//! UPDATE, DELETE and INSERT ... ON CONFLICT change the rows that SQLite changes, whatever
//! indexes, constraints and generated columns a table has.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult, SqlError, Value};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};

const PLAIN: &str =
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER NOT NULL, c TEXT)";

/// Of `v` only the CHECK needs a new value, of `w` the NOT NULL, and nothing needs one of `x`.
const COMPUTED: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER NOT NULL, \
     c TEXT, s INTEGER GENERATED ALWAYS AS (a + b) STORED, \
     v INTEGER GENERATED ALWAYS AS (b * 2) VIRTUAL, \
     w INTEGER NOT NULL GENERATED ALWAYS AS (nullif(b, 13)) VIRTUAL, \
     x INTEGER GENERATED ALWAYS AS (a - b) VIRTUAL, \
     CHECK (v <> 34), CHECK (a IS NULL OR a < 150))";

const INDEXES: [&str; 5] = [
    "CREATE INDEX of_a ON t (a)",
    "CREATE UNIQUE INDEX of_c ON t (c)",
    "CREATE INDEX of_b_in_part ON t (b, a) WHERE a > 20",
    "CREATE INDEX of_sum ON t (a + b)",
    "CREATE UNIQUE INDEX of_pair ON t (id, b)",
];

struct Shape {
    table: &'static str,
    indexes: &'static [&'static str],
    generated: bool,
}

const SHAPES: [Shape; 6] = [
    Shape {
        table: PLAIN,
        indexes: &[],
        generated: false,
    },
    Shape {
        table: PLAIN,
        indexes: &["CREATE INDEX of_a ON t (a)"],
        generated: false,
    },
    Shape {
        table: PLAIN,
        indexes: &INDEXES,
        generated: false,
    },
    Shape {
        table: COMPUTED,
        indexes: &[],
        generated: true,
    },
    Shape {
        table: COMPUTED,
        indexes: &INDEXES,
        generated: true,
    },
    Shape {
        table: COMPUTED,
        indexes: &["CREATE INDEX of_s ON t (s)"],
        generated: true,
    },
];

/// A statement with numbers for its parameters. SQLite writes them `?1`.
struct Change {
    sql: String,
    parameters: [i64; 2],
    returns: bool,
}

/// None of them lets a value grow without end: SQLite goes on with a float where ours overflows.
const NEW_A: [&str; 9] = [
    "a + 1",
    "2 * a % 101",
    "NULL",
    "b",
    "$1",
    "a - $2",
    "(a + b) % 500",
    "CASE WHEN a > b THEN a ELSE b END",
    "b * 1.0",
];
const NEW_B: [&str; 7] = ["b + 1", "b - $2", "a", "coalesce(a, 3)", "13", "17", "$1"];
/// No two rows ever ask for the same text, except for the last one.
const NEW_C: [&str; 5] = ["NULL", "'u' || id", "upper(c)", "c", "'one'"];

fn set_list(rng: &mut StdRng, proposed: bool) -> String {
    let mut changes: Vec<String> = [("a", &NEW_A[..]), ("b", &NEW_B), ("c", &NEW_C)]
        .iter()
        .filter_map(|(column, values)| {
            let chosen = rng.gen_ratio(1, 2);
            let value = values.choose(rng).unwrap();
            chosen.then(|| format!("{column} = {value}"))
        })
        .collect();
    if proposed && rng.gen_ratio(1, 2) || changes.is_empty() {
        let value = ["excluded.b", "b + excluded.b", "b + 1"];
        let value = value[if proposed { rng.gen_range(0..2) } else { 2 }];
        changes.retain(|change| !change.starts_with("b ="));
        changes.push(format!("b = {value}"));
    }
    changes.shuffle(rng);
    changes.join(", ")
}

fn condition(rng: &mut StdRng, shape: &Shape) -> String {
    let (from, to) = (rng.gen_range(0..80), rng.gen_range(0..80));
    match rng.gen_range(0..10 + usize::from(shape.generated)) {
        0 | 1 => format!("id = {from}"),
        2 => "id = $1".into(),
        3 => format!("id BETWEEN {} AND {}", from.min(to), from.max(to)),
        4 => format!("a < {to} AND {from} = id"),
        5 => format!("a = {to}"),
        6 => format!("c = 'k{from}'"),
        7 => format!("b >= {to}"),
        8 => format!("id IN ({from}, {to}, $2)"),
        9 => format!("a + b = {}", from + to),
        _ => format!("s < {to} OR x > {from}"),
    }
}

fn proposed_rows(rng: &mut StdRng) -> String {
    if rng.gen_ratio(1, 3) {
        return format!("($1, $2, {}, NULL)", rng.gen_range(0..60));
    }
    let row = |rng: &mut StdRng| {
        let (id, a, b) = (
            rng.gen_range(0..90),
            rng.gen_range(0..120),
            rng.gen_range(0..60),
        );
        let a = [a.to_string(), "NULL".into()][usize::from(rng.gen_ratio(1, 6))].clone();
        let c = [format!("'k{id}'"), "NULL".into()][usize::from(rng.gen_ratio(1, 6))].clone();
        format!("({id}, {a}, {b}, {c})")
    };
    let rows: Vec<String> = (0..rng.gen_range(1..4)).map(|_| row(rng)).collect();
    rows.join(", ")
}

fn change(rng: &mut StdRng, shape: &Shape) -> Change {
    let mut sql = match rng.gen_range(0..10) {
        0..=4 => {
            let set_list = set_list(rng, false);
            format!("UPDATE t SET {set_list} WHERE {}", condition(rng, shape))
        }
        5 | 6 => format!("DELETE FROM t WHERE {}", condition(rng, shape)),
        _ => {
            let (rows, set_list) = (proposed_rows(rng), set_list(rng, true));
            let unique = shape.indexes.len() == INDEXES.len() && rng.gen_ratio(1, 3);
            let target = ["id", "c"][usize::from(unique)];
            let filter = ["", " WHERE t.b < 40"][usize::from(rng.gen_ratio(1, 3))];
            format!(
                "INSERT INTO t (id, a, b, c) VALUES {rows} \
                 ON CONFLICT ({target}) DO UPDATE SET {set_list}{filter}"
            )
        }
    };
    let returning = ["", "", "*", "id, c, b AS new_b", "a + b, id"];
    let returning = returning.choose(rng).unwrap();
    if !returning.is_empty() {
        sql += &format!(" RETURNING {returning}");
    }
    Change {
        sql,
        parameters: [rng.gen_range(0..80), rng.gen_range(0..10)],
        returns: !returning.is_empty(),
    }
}

/// How many rows were changed, and those returned, in no order.
type Outcome = Result<(u64, Vec<String>), String>;

fn sorted(mut rows: Vec<String>) -> Vec<String> {
    rows.sort();
    rows
}

fn show(row: &[Value]) -> String {
    let show = |value: &Value| match value {
        Value::Null => "-".to_string(),
        value => value.to_string(),
    };
    row.iter().map(show).collect::<Vec<_>>().join(",")
}

fn in_citadel(conn: &Connection<'_>, change: &Change, prepared: bool) -> Outcome {
    let statement = conn.prepare(&change.sql).unwrap();
    let parameters = change.parameters.map(Value::Integer);
    let parameters = &parameters[..statement.param_count()];
    let result: Result<ExecutionResult, SqlError> = if !prepared {
        conn.execute_params(&change.sql, parameters)
    } else if change.returns {
        let rows = statement.query_collect(parameters);
        rows.map(ExecutionResult::Query)
    } else {
        let count = statement.execute(parameters);
        count.map(ExecutionResult::RowsAffected)
    };
    match result.map_err(|error| error.to_string())? {
        ExecutionResult::RowsAffected(count) => Ok((count, Vec::new())),
        ExecutionResult::Query(rows) => {
            let rows: Vec<String> = rows.rows.iter().map(|row| show(row)).collect();
            Ok((rows.len() as u64, sorted(rows)))
        }
        other => panic!("{}: {other:?}", change.sql),
    }
}

fn sqlite_rows(
    statement: &mut rusqlite::Statement<'_>,
    parameters: &[i64],
) -> rusqlite::Result<Vec<String>> {
    let columns = statement.column_count();
    let parameters = rusqlite::params_from_iter(parameters);
    let row = |row: &rusqlite::Row<'_>| {
        let show = |at| {
            Ok(match row.get(at)? {
                rusqlite::types::Value::Null => "-".to_string(),
                rusqlite::types::Value::Integer(value) => value.to_string(),
                rusqlite::types::Value::Text(value) => value,
                other => panic!("{other:?}"),
            })
        };
        let values: rusqlite::Result<Vec<String>> = (0..columns).map(show).collect();
        values.map(|values| values.join(","))
    };
    statement.query_map(parameters, row)?.collect()
}

fn in_sqlite(conn: &rusqlite::Connection, change: &Change) -> Outcome {
    let run = || {
        let mut statement = conn.prepare(&change.sql.replace('$', "?"))?;
        let parameters = &change.parameters[..statement.parameter_count()];
        if change.returns {
            let rows = sqlite_rows(&mut statement, parameters)?;
            return Ok((rows.len() as u64, sorted(rows)));
        }
        let changed = statement.execute(rusqlite::params_from_iter(parameters))?;
        Ok((changed as u64, Vec::new()))
    };
    run().map_err(|error: rusqlite::Error| error.to_string())
}

#[test]
fn changes_leave_the_rows_that_sqlite_leaves() {
    let (mut made, mut refused) = (0, 0);
    for (seed, shape) in (0..3).flat_map(|seed| SHAPES.iter().map(move |shape| (seed, shape))) {
        let mut rng = StdRng::seed_from_u64(seed);
        let db = DatabaseBuilder::new("")
            .passphrase(b"row-changes")
            .argon2_profile(Argon2Profile::Iot)
            .create_in_memory()
            .unwrap();
        let ours = Connection::open(&db).unwrap();
        let sqlite = rusqlite::Connection::open_in_memory().unwrap();
        let both = |sql: &str| {
            ours.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            sqlite
                .execute_batch(sql)
                .unwrap_or_else(|e| panic!("SQLite: {sql}: {e}"));
        };
        both(shape.table);
        for sql in shape.indexes {
            both(sql);
        }
        for id in 0..60 {
            let (a, b) = (id * 7 % 50, id * 3 % 40);
            let b = if b == 17 || b == 13 { 18 } else { b };
            both(&format!(
                "INSERT INTO t (id, a, b, c) VALUES ({id}, {a}, {b}, 'k{id}')"
            ));
        }
        for round in 0..80 {
            let prepared = rng.gen_ratio(1, 2);
            let count = if rng.gen_ratio(1, 2) { 1 } else { 3 };
            let changes: Vec<Change> = (0..count).map(|_| change(&mut rng, shape)).collect();
            if count > 1 {
                both("BEGIN");
            }
            let mut context = format!("seed {seed}, round {round}, {}", shape.table);
            let mut accepted = true;
            for change in &changes {
                context += &format!("\n{} with {:?}", change.sql, change.parameters);
                let found = in_citadel(&ours, change, prepared);
                let expected = in_sqlite(&sqlite, change);
                let same = match (&found, &expected) {
                    (Ok(found), Ok(expected)) => found == expected,
                    (Err(_), Err(_)) => true,
                    _ => false,
                };
                assert!(same, "{context}\n{found:?}\nSQLite: {expected:?}");
                accepted = found.is_ok();
                (made, refused) = (made + 1, refused + usize::from(!accepted));
                if !accepted {
                    break;
                }
            }
            if count > 1 {
                both(if accepted { "COMMIT" } else { "ROLLBACK" });
            }
            for all in [
                "SELECT * FROM t ORDER BY id",
                "SELECT id FROM t WHERE a = 14 ORDER BY id",
                "SELECT id FROM t WHERE c >= 'k3' ORDER BY id",
                "SELECT id FROM t WHERE a > 20 AND b > 10 ORDER BY id",
            ] {
                let rows = ours.query(all).unwrap().rows;
                let rows: Vec<String> = rows.iter().map(|row| show(row)).collect();
                let expected = sqlite_rows(&mut sqlite.prepare(all).unwrap(), &[]).unwrap();
                assert_eq!(rows, expected, "{context}\n{all}");
            }
        }
    }
    let some = made / 20..made / 2;
    assert!(some.contains(&refused), "{refused} of {made} refused");
}
