//! `x IN (a, b)` and `x = ANY (ARRAY[a, b])` answer as `x = a OR x = b`, in every clause and in
//! every run of a prepared statement.

use citadel_sql::{Connection, Value};

use crate::answers::{database, shown, INTERPRETED};

/// Rows with values of every type, and one without any.
const TABLE: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, r REAL, s TEXT, n TEXT COLLATE NOCASE, \
     d DATE, b BOOLEAN, j JSONB)",
    "INSERT INTO t VALUES \
     (1, 0, 0.5, 'a', 'a', '2024-01-01', FALSE, '1'), \
     (2, 1, 1.0, 'A', 'A', '2024-01-02', TRUE, '\"a\"'), \
     (3, 2, 2.0, '1', '1', '1970-01-02', TRUE, '[1, 2]'), \
     (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
];

const COLUMNS: &[&str] = &["i", "r", "s", "n", "d", "b", "j"];

const LISTS: &[&[&str]] = &[
    &["1"],
    &["1", "2.0", "'0'"],
    &["1.0", "1"],
    &["1", "1.0"],
    &["'a'", "'1'", "NULL"],
    &["'x'", "'A' COLLATE NOCASE", "'1'"],
    &["DATE '2024-01-01'", "'2024-01-02'"],
    &["TRUE", "'no'"],
    &["'[1,2]'", "1.0"],
    &["NULL"],
    &["1 + 1", "ABS(-1)"],
    &["id", "0"],
];

fn setup(conn: &Connection<'_>) {
    for sql in TABLE {
        conn.execute(sql).unwrap();
    }
}

/// Conditions on `column` with a list of `items`, each beside the comparisons it stands for.
fn conditions(column: &str, items: &[&str]) -> Vec<(String, String)> {
    let compared = |op: &str, connective: &str| {
        let items = items.iter().map(|item| format!("{column} {op} {item}"));
        format!("({})", items.collect::<Vec<_>>().join(connective))
    };
    let list = items.join(", ");
    let mut conditions = vec![
        (format!("{column} IN ({list})"), compared("=", " OR ")),
        (format!("{column} NOT IN ({list})"), compared("<>", " AND ")),
    ];
    // An array has one collation, a list one for each item.
    if !list.contains("COLLATE") {
        for (op, quantifier, connective) in [
            ("=", "ANY", " OR "),
            ("<>", "ALL", " AND "),
            ("=", "ALL", " AND "),
            ("<>", "ANY", " OR "),
        ] {
            conditions.push((
                format!("{column} {op} {quantifier} (ARRAY[{list}])"),
                compared(op, connective),
            ));
        }
    }
    conditions
}

#[test]
fn a_list_answers_as_comparisons_with_its_items() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for column in COLUMNS {
        for items in LISTS {
            for (condition, spelled) in conditions(column, items) {
                for template in [
                    "SELECT id FROM t WHERE # ORDER BY id".to_owned(),
                    "SELECT id FROM t WHERE # ORDER BY r DESC LIMIT 2".to_owned(),
                    "SELECT COUNT(*), MAX(id) FROM t WHERE #".to_owned(),
                    "SELECT b, COUNT(*) FROM t WHERE # GROUP BY b ORDER BY b".to_owned(),
                    "SELECT id FROM t JOIN (SELECT 1 AS one) o ON # ORDER BY id".to_owned(),
                    format!("SELECT id FROM t GROUP BY id, {column} HAVING # ORDER BY id"),
                    "SELECT id, # FROM t ORDER BY id".to_owned(),
                ] {
                    for prefix in ["", INTERPRETED] {
                        let query = |condition: &str| {
                            format!("{prefix}{}", template.replace('#', condition))
                        };
                        let listed = query(&condition);
                        let expected = shown(&conn, &query(&spelled));
                        assert_eq!(shown(&conn, &listed), expected, "{listed}");
                    }
                }
            }
        }
    }
}

#[test]
fn a_computed_operand_keeps_the_truth_of_its_membership_test() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for items in [["2", "4"], ["2", "NULL"]] {
        for (condition, compared) in conditions("i * 2", &items) {
            let count = |test| shown(&conn, &format!("SELECT COUNT(*) FROM t WHERE {test}"));
            assert_eq!(count(&condition), count(&compared), "{condition}");
        }
    }

    // On the first row a miss is UNKNOWN, so evaluation must reach the division.
    for test in ["IN (2, NULL)", "= ANY (ARRAY[2, NULL])"] {
        let sql =
            format!("SELECT COUNT(*) FROM t WHERE i * 2 {test} AND id IS NOT NULL AND 4/i > 0");
        assert!(
            matches!(conn.query(&sql), Err(citadel_sql::SqlError::DivisionByZero)),
            "{sql}"
        );
    }
}

#[test]
fn a_prepared_list_has_the_parameters_of_each_run() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "SELECT id FROM t WHERE i * 1 IN ($1, $2) ORDER BY id",
        "SELECT id FROM t WHERE i * 1 NOT IN ($1, $2) ORDER BY r LIMIT 2",
        "SELECT COUNT(*), MAX(id) FROM t WHERE i * 1 IN ($1, $2)",
        "SELECT b, COUNT(*) FROM t WHERE i * 1 IN ($1, $2) GROUP BY b ORDER BY b",
        "SELECT id FROM t JOIN (SELECT 1 AS one) o ON i * 1 IN ($1, $2) ORDER BY id",
    ] {
        let statement = conn.prepare(sql).unwrap();
        for [first, second] in [[0, 1], [2, 2], [7, 8], [1, 0]] {
            let params = [first, second].map(Value::Integer);
            let run = statement.query_collect(&params).unwrap().rows;
            let written = sql
                .replace("$1", &first.to_string())
                .replace("$2", &second.to_string());
            assert_eq!(run, conn.query(&written).unwrap().rows, "{written}");
        }
    }
}

#[test]
fn an_item_that_fails_is_an_error_only_where_it_decides() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let answer = shown(
        &conn,
        "SELECT id FROM t WHERE id = 2 AND i * 1 IN (1, 1 / 0)",
    );
    assert_eq!(answer, ["2"]);
    assert!(conn
        .query("SELECT id FROM t WHERE id = 1 AND i * 1 IN (1, 1 / 0)")
        .is_err());
}

#[test]
fn a_condition_that_no_row_can_pass_reads_no_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (condition, read_rows) in [
        ("1 = 0", 0),
        ("i > 0 AND FALSE", 0),
        ("NULL", 0),
        ("i = NULL", 0),
        ("1 = 1 AND i > 100", 4),
    ] {
        for sql in [
            format!("SELECT * FROM t WHERE {condition}"),
            format!("SELECT MAX(r) FROM t WHERE {condition} HAVING COUNT(*) > 0"),
            format!("DELETE FROM t WHERE {condition} RETURNING id"),
        ] {
            let measured = db.measure_scans();
            assert!(shown(&conn, &sql).is_empty(), "{sql}");
            assert_eq!(measured.rows_scanned(), read_rows, "{sql}");
        }
    }
}

/// The disjunction of zero equalities is false even for a NULL probe.
#[test]
fn a_null_column_is_not_in_an_empty_subquery() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("CREATE TABLE empty (id INTEGER PRIMARY KEY)")
        .unwrap();
    for condition in [
        "i NOT IN (SELECT id FROM empty)",
        "NOT (i IN (SELECT id FROM empty))",
    ] {
        for prefix in ["", INTERPRETED] {
            let sql = format!("{prefix}SELECT id FROM t WHERE {condition} ORDER BY id");
            assert_eq!(shown(&conn, &sql), ["1", "2", "3", "4"], "{sql}");
        }
    }
}
