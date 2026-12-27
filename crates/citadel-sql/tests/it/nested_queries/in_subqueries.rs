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

/// Integer zero denotes the epoch beside a date. A real does not, even when it
/// compares equal to that integer. The order in which a subquery returns them
/// must not affect membership.
#[test]
fn in_subqueries_keep_integer_conversions_among_equal_numbers() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE offsets (id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO offsets VALUES (1), (2)").unwrap();
    for order in ["ASC", "DESC"] {
        let offsets = format!(
            "SELECT CASE id WHEN 1 THEN CAST(0 AS REAL) ELSE 0 END \
             FROM offsets ORDER BY id {order}"
        );
        for temporal in [
            "DATE '1970-01-01'",
            "TIME '00:00:00'",
            "TIMESTAMP '1970-01-01 00:00:00'",
            "INTERVAL '0 days'",
        ] {
            let eq = format!("SELECT {temporal} = 0 OR {temporal} = CAST(0 AS REAL)");
            let sql = format!("SELECT {temporal} IN ({offsets})");
            assert_eq!(shown(&conn, &sql), shown(&conn, &eq), "{sql}");
        }
    }
}

#[test]
fn in_subqueries_compare_nan_in_arrays_by_the_same_order_as_equality() {
    use citadel_sql::Value;

    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE readings (id INTEGER PRIMARY KEY, v REAL)")
        .unwrap();
    for (id, v) in [(1, f64::NAN), (2, f64::NAN), (3, -f64::NAN), (4, 1.0)] {
        conn.execute_params(
            "INSERT INTO readings VALUES ($1, $2)",
            &[Value::Integer(id), Value::Real(v)],
        )
        .unwrap();
    }
    // An array compares its elements by their total order, even though a
    // scalar NaN does not equal itself. The two signs occupy different places.
    for op in ["=", "IN"] {
        let sql = format!(
            "SELECT id FROM readings WHERE ARRAY[v] {op} \
             (SELECT ARRAY[v] FROM readings WHERE id = 1) ORDER BY id"
        );
        assert_eq!(shown(&conn, &sql), ["1", "2"], "{sql}");
    }
    let sql = "SELECT id FROM readings WHERE v IN (SELECT v FROM readings WHERE id = 1)";
    assert!(shown(&conn, sql).is_empty());
    let sql = "SELECT COUNT(DISTINCT ARRAY[v]) FROM readings";
    assert_eq!(shown(&conn, sql), ["3"]);
}
