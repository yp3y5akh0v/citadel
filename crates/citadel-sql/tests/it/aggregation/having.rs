//! HAVING reads the columns of a group and, by a name that none of them has, the output
//! columns. The select list is computed for the groups that it keeps.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, SqlError, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"having")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE sales (id INTEGER NOT NULL PRIMARY KEY, region TEXT COLLATE NOCASE, \
         amount INTEGER)",
        "INSERT INTO sales VALUES (1, 'north', 10), (2, 'north', 20), (3, 'south', 5), \
         (4, 'south', 6), (5, 'west', 7)",
    ] {
        conn.execute(sql).unwrap();
    }
}

fn shown(conn: &Connection<'_>, sql: &str) -> Vec<String> {
    let rows = conn
        .query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows;
    rows.iter()
        .map(|row| {
            let values: Vec<String> = row.iter().map(ToString::to_string).collect();
            values.join("|")
        })
        .collect()
}

/// A window function runs over the groups that HAVING keeps, which takes another way through
/// the engine.
const WINDOWS: [&str; 2] = ["", ", ROW_NUMBER() OVER () AS n"];

#[test]
fn columns_and_output_columns_stand_together() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (having, expected) in [
        ("c > 1", vec!["north|2", "south|2"]),
        ("c + 1 > 2", vec!["north|2", "south|2"]),
        ("c > 1 AND region = 'north'", vec!["north|2"]),
        ("c > 1 AND place = 'north'", vec!["north|2"]),
        ("c > 1 AND SUM(amount) > 11", vec!["north|2"]),
        ("COUNT(*) = c AND MIN(amount) < 6", vec!["south|2"]),
        ("C = 1 AND Region <> 'east'", vec!["west|1"]),
        // The output column keeps the collation of the column it shows.
        ("c > 1 AND place = 'NORTH' AND amount > 0", vec!["north|2"]),
        // An aggregate computes it for each row: 10 + 20, not two times 10.
        ("c > 1 AND SUM(half * 2) > 25", vec!["north|2"]),
    ] {
        for window in WINDOWS {
            let sql = format!(
                "SELECT place, c FROM (SELECT region AS Place, COUNT(*) AS c, \
                 amount / 2 AS half{window} FROM sales GROUP BY region HAVING {having}) AS kept \
                 ORDER BY place"
            );
            assert_eq!(shown(&conn, &sql), expected, "{sql}");
        }
    }
}

#[test]
fn a_column_goes_before_an_output_column_of_its_name() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for window in WINDOWS {
        // The amount of a group is that of its first row.
        let sql = format!(
            "SELECT region, COUNT(*) AS amount{window} FROM sales GROUP BY region \
             HAVING amount > 6 ORDER BY region"
        );
        let regions: Vec<String> = shown(&conn, &sql)
            .iter()
            .map(|row| row.split('|').next().unwrap().to_owned())
            .collect();
        assert_eq!(regions, ["north", "west"], "{sql}");
    }
}

#[test]
fn the_select_list_is_computed_for_the_groups_that_stay() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // One of the three groups has one row, which divides by zero.
    let list = "region, COUNT(*) AS c, 10 / (COUNT(*) - 1) AS share";
    let error = conn
        .query(&format!("SELECT {list} FROM sales GROUP BY region"))
        .unwrap_err();
    assert!(matches!(error, SqlError::DivisionByZero), "{error}");
    for window in WINDOWS {
        for having in ["COUNT(*) > 1", "c > 1"] {
            let sql = format!(
                "SELECT region, share FROM (SELECT {list}{window} FROM sales GROUP BY region \
                 HAVING {having}) AS kept ORDER BY region"
            );
            assert_eq!(shown(&conn, &sql), ["north|10", "south|10"], "{sql}");
        }
    }
}

#[test]
fn an_output_column_has_one_value_for_having_and_for_the_answer() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for window in WINDOWS {
        let rows = |having: &str| {
            let sql =
                format!("SELECT id, RANDOM() AS r{window} FROM sales GROUP BY id HAVING {having}");
            conn.query(&sql).unwrap().rows
        };
        assert_eq!(rows("r = r").len(), 5);
        for _ in 0..50 {
            for row in rows("r > 0") {
                assert!(matches!(row[1], Value::Integer(r) if r > 0), "{row:?}");
            }
        }
    }
}

#[test]
fn a_name_of_no_column_or_of_two_output_columns_is_an_error() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for window in WINDOWS {
        let error = |list: &str, having: &str| {
            conn.query(&format!(
                "SELECT {list}{window} FROM sales GROUP BY region HAVING {having}"
            ))
            .unwrap_err()
        };
        assert!(matches!(
            error("region, COUNT(*) AS c", "d > 1"),
            SqlError::ColumnNotFound(name) if name == "d"
        ));
        assert!(matches!(
            error("MIN(id) AS c, MAX(id) AS c", "c > 1"),
            SqlError::AmbiguousColumn(name) if name == "c"
        ));
        // Its value comes after HAVING.
        assert!(matches!(
            error("region, SUM(COUNT(*)) OVER () AS total", "total > 1"),
            SqlError::ColumnNotFound(name) if name == "total"
        ));
    }
}
