//! `x IN (SELECT y ..)` holds for the rows whose `x` equals some `y`, also where a collation or a
//! conversion makes them equal.

use citadel_sql::Connection;

use crate::answers::{database, shown, INTERPRETED};

/// The types of the columns and the values in them.
const COLUMNS: &[(&str, &[&str])] = &[
    ("INTEGER", &["0", "7", "19844"]),
    ("REAL", &["0.5", "7.0"]),
    ("BOOLEAN", &["TRUE"]),
    (
        "TEXT",
        &[
            "'ash'",
            "'Ash '",
            "'7'",
            "'2024-05-01'",
            "'00:00:00'",
            "'30 days'",
            "'[1, 2]'",
        ],
    ),
    ("TEXT COLLATE NOCASE", &["'ASH'", "'elm'"]),
    ("TEXT COLLATE RTRIM", &["'ash  '", "'elm'"]),
    ("DATE", &["'2024-05-01'", "'1970-01-01'"]),
    ("TIME", &["'00:00:00'"]),
    ("TIMESTAMP", &["'2024-05-01'", "'1970-01-01 00:00:07'"]),
    ("INTERVAL", &["'1 month'", "'7 days'"]),
    ("JSON", &["'[1,2]'", "'7'", "'\"2024-05-01\"'"]),
    ("JSONB", &["'[1,2]'", "'7'", "'\"2024-05-01\"'"]),
];

/// The table of a column and the column's name in it, `v`.
fn table(column: usize) -> String {
    format!("column_{column}")
}

/// Creates a table for each of `COLUMNS`, with a row for each value and one for NULL.
fn create_columns(conn: &Connection<'_>) {
    for (column, (data_type, values)) in COLUMNS.iter().enumerate() {
        let table = table(column);
        conn.execute(&format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, v {data_type})"
        ))
        .unwrap();
        for (id, value) in values.iter().chain(&["NULL"]).enumerate() {
            conn.execute(&format!("INSERT INTO {table} VALUES ({id}, {value})"))
                .unwrap();
        }
    }
}

#[test]
fn a_value_is_in_a_subquery_when_it_equals_one_of_its_rows() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    create_columns(&conn);
    for (x, y) in (0..COLUMNS.len()).flat_map(|x| (0..COLUMNS.len()).map(move |y| (x, y))) {
        let (outer, inner) = (table(x), table(y));
        let equals_one = format!("EXISTS (SELECT 1 FROM {inner} i WHERE o.v = i.v)");
        let rows = |condition: &str| format!("SELECT id FROM {outer} o WHERE {condition}");
        let equal = shown(&conn, &rows(&equals_one));
        let unequal = shown(&conn, &rows(&format!("v IS NOT NULL AND NOT {equals_one}")));
        let all = format!("(SELECT v FROM {inner})");
        let present = format!("(SELECT v FROM {inner} WHERE v IS NOT NULL)");
        for (condition, expected) in [
            (format!("v IN {all}"), &equal),
            (format!("v = ANY {all}"), &equal),
            (format!("v NOT IN {present}"), &unequal),
            (format!("v <> ALL {present}"), &unequal),
            // An unknown value can be any.
            (format!("v NOT IN {all}"), &vec![]),
        ] {
            for prefix in ["", INTERPRETED] {
                let sql = format!("{prefix}{}", rows(&condition));
                assert_eq!(&shown(&conn, &sql), expected, "{sql}");
            }
        }
    }
}
