//! What a value means as a condition: a number is true if it is not 0, a text is the boolean
//! that it spells and JSON is what it holds. Any other value is an error, and none is true by
//! being there.

use citadel_sql::{Connection, SqlError};

use crate::answers::{database, shown, INTERPRETED};

/// Conditions on `t` that are values, and the ids of the rows that pass them.
const CONDITIONS: &[(&str, &[&str])] = &[
    ("r", &["2", "4", "5"]),
    ("NOT r", &["1"]),
    ("s", &["2", "5"]),
    ("NOT s", &["1", "4"]),
    ("j", &["2", "5"]),
    ("NOT j", &["1", "4"]),
    ("r AND s", &["2", "5"]),
    ("r OR j", &["2", "4", "5"]),
    ("s IS TRUE", &["2", "5"]),
    ("s IS NOT FALSE", &["2", "3", "5"]),
    ("j IS UNKNOWN", &["3"]),
    ("0.0", &[]),
    ("0.5", &["1", "2", "3", "4", "5"]),
    ("'false'", &[]),
    ("'on'", &["1", "2", "3", "4", "5"]),
];

/// Queries for the ids of the rows for which `#` holds, through everything that tests a row.
const READS: &[&str] = &[
    "SELECT id FROM t WHERE #",
    "SELECT id FROM t WHERE # ORDER BY s, r LIMIT 9",
    "SELECT id FROM t WHERE # ORDER BY v <-> '[0,0]'::VECTOR(2) LIMIT 9",
    "SELECT id FROM t WHERE CASE WHEN # THEN TRUE ELSE FALSE END",
    "SELECT id FROM t WHERE id IN (1, 2, 3, 4, 5) AND (#)",
    "SELECT id FROM made WHERE #",
    "SELECT id FROM made WHERE # ORDER BY s, r LIMIT 9",
    "SELECT id FROM near WHERE mark = 0 AND (#) ORDER BY v <-> '[0,0]'::VECTOR(2) LIMIT 9",
    "SELECT id FROM t JOIN (SELECT 1 AS one) o ON #",
    "SELECT id FROM t JOIN LATERAL (SELECT t.id AS k) l ON #",
    "SELECT id FROM t GROUP BY id, r, s, j HAVING #",
    "SELECT id FROM (SELECT * FROM t) d WHERE #",
    "WITH c AS (SELECT * FROM t LIMIT 9) SELECT id FROM c WHERE #",
    "WITH c AS (SELECT * FROM t LIMIT 9) SELECT MAX(id) FROM c WHERE # GROUP BY id",
    "SELECT id FROM t WHERE (#) AND EXISTS (SELECT 1 FROM t u WHERE u.id = t.id)",
    "SELECT id FROM t WHERE (SELECT # FROM t u WHERE u.id = t.id)",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE u.id = t.id AND (#))",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM seen WHERE seen.id = t.id AND (#))",
    "SELECT id FROM t WHERE EXISTS \
     (SELECT 1 FROM t u WHERE u.id = t.id AND COALESCE(NULLIF(t.id, u.id), #))",
    "SELECT (SELECT u.id FROM t u WHERE u.id = t.id) FROM t WHERE #",
    "SELECT id FROM t JOIN (SELECT 1 AS one) o ON TRUE \
     WHERE (#) AND EXISTS (SELECT 1 FROM t u WHERE u.id = t.id)",
];

/// Changes of the rows for which `#` holds.
const WRITES: &[&str] = &[
    "DELETE FROM t WHERE # RETURNING id",
    "DELETE FROM t WHERE (SELECT # FROM t u WHERE u.id = t.id) RETURNING id",
    "UPDATE t SET mark = 1 WHERE # RETURNING id",
    "UPDATE t SET mark = 1 WHERE (#) AND EXISTS (SELECT 1 FROM t u WHERE u.id = t.id) \
     RETURNING id",
];

fn setup(conn: &Connection<'_>) {
    let columns = "id INTEGER PRIMARY KEY, r REAL, s TEXT, j JSONB, d DATE, v VECTOR(2), \
                   mark INTEGER";
    let rows = [
        "(1, 0.0, 'false', 'false', '2024-01-01', '[1,1]'::VECTOR(2), 0)",
        "(2, 0.5, 'yes', 'true', '2024-01-01', '[2,2]'::VECTOR(2), 0)",
        "(3, NULL, NULL, 'null', NULL, '[3,3]'::VECTOR(2), 0)",
        "(4, 1.0, '0', '0', '2024-01-01', '[4,4]'::VECTOR(2), 0)",
        "(5, -1.0, '1', '2', '2024-01-01', '[5,5]'::VECTOR(2), 0)",
    ];
    let names = "id, r, s, j, d, v, mark";
    let insert = |table: &str, rows: &[&str]| {
        format!("INSERT INTO {table} ({names}) VALUES {}", rows.join(", "))
    };
    for sql in [
        format!("CREATE TABLE t ({columns})"),
        insert("t", &rows),
        "CREATE INDEX by_text ON t (s, r)".to_owned(),
        "CREATE VIEW seen AS SELECT * FROM t LIMIT 9".to_owned(),
        format!(
            "CREATE TABLE made ({columns}, twice INTEGER GENERATED ALWAYS AS (id * 2) VIRTUAL)"
        ),
        insert("made", &rows),
        "CREATE INDEX by_made_text ON made (s, r)".to_owned(),
        format!("CREATE TABLE near ({columns})"),
        insert("near", &rows),
        "CREATE INDEX by_place ON near USING ann (v) WITH (filters = 'mark')".to_owned(),
    ] {
        conn.execute(&sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

/// The ids that a statement gives, in their order.
fn ids(conn: &Connection<'_>, sql: &str) -> Vec<String> {
    let mut ids = shown(conn, sql);
    ids.sort();
    ids
}

#[test]
fn a_value_is_a_condition_by_its_truth_wherever_a_row_is_tested() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let queries = READS.iter().filter(|sql| sql.starts_with("SELECT"));
    let interpreted: Vec<String> = queries.map(|sql| format!("{INTERPRETED}{sql}")).collect();
    let reads = READS
        .iter()
        .copied()
        .chain(interpreted.iter().map(String::as_str));
    let templates: Vec<&str> = reads.chain(WRITES.iter().copied()).collect();
    for &(condition, expected) in CONDITIONS {
        for template in &templates {
            let sql = template.replace('#', condition);
            conn.execute("BEGIN").unwrap();
            assert_eq!(ids(&conn, &sql), expected, "{sql}");
            conn.execute("ROLLBACK").unwrap();
            if !template.ends_with("RETURNING id") {
                assert_eq!(ids(&conn, &sql), expected, "{sql} outside a transaction");
            }
        }
        let counted = format!("SELECT COUNT(*) FILTER (WHERE {condition}) FROM t");
        let count = expected.len().to_string();
        assert_eq!(shown(&conn, &counted), [count.as_str()], "{counted}");
        let counted = format!("SELECT COUNT(*) FROM t WHERE {condition}");
        assert_eq!(shown(&conn, &counted), [count], "{counted}");
    }
}

#[test]
fn a_vector_search_tests_the_rows_that_its_index_does_not_know_yet() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let nearest = "SELECT id FROM near WHERE mark = 0 AND s \
                   ORDER BY v <-> '[0,0]'::VECTOR(2) LIMIT 9";
    assert_eq!(ids(&conn, nearest), ["2", "5"]);
    // More than one of them would have the index built again.
    for (id, s, expected) in [(6, "no", &["2", "5"][..]), (7, "yes", &["2", "5", "7"])] {
        conn.execute(&format!(
            "INSERT INTO near (id, s, v, mark) VALUES ({id}, '{s}', '[1,1]'::VECTOR(2), 0)"
        ))
        .unwrap();
        assert_eq!(ids(&conn, nearest), expected);
    }
}

#[test]
fn a_recursion_goes_on_where_its_condition_holds() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for &(condition, expected) in &CONDITIONS[..5] {
        let sql = format!(
            "WITH RECURSIVE n(id, r, s, j) AS (SELECT id, r, s, j FROM t \
             UNION ALL SELECT id + 10, NULL, NULL, NULL FROM n WHERE {condition}) \
             SELECT id - 10 FROM n WHERE id > 10"
        );
        assert_eq!(ids(&conn, &sql), expected, "{sql}");
    }
}

#[test]
fn a_partial_index_has_the_rows_for_which_its_condition_holds() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, code INTEGER, r REAL, s TEXT, j JSONB)")
        .unwrap();
    for (condition, holding, others) in [
        ("r", "0.5", ["0.0", "NULL"]),
        ("s", "'yes'", ["'no'", "NULL"]),
        ("j", "'true'", ["'0'", "'null'"]),
    ] {
        conn.execute("BEGIN").unwrap();
        let index = format!("CREATE UNIQUE INDEX held ON t (code) WHERE {condition}");
        conn.execute(&index).unwrap();
        let write = |id: i64, value: &str| {
            conn.execute(&format!(
                "INSERT INTO t (id, code, {condition}) VALUES ({id}, 7, {value})"
            ))
        };
        for (id, value) in (1..).zip(others.iter().chain(&others).chain([&holding])) {
            write(id, value).unwrap_or_else(|error| panic!("{condition} {value}: {error}"));
        }
        let found = format!("SELECT id FROM t WHERE code = 7 AND {condition}");
        assert_eq!(ids(&conn, &found), ["5"], "{found}");
        let second = write(9, holding);
        assert!(
            matches!(second, Err(SqlError::UniqueViolation(_))),
            "{condition}: {second:?}"
        );
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn a_check_refuses_what_is_false_and_not_what_is_null() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, r REAL CHECK (r), s TEXT, CHECK (s))",
        "INSERT INTO t VALUES (1, 0.5, 'yes')",
    ] {
        conn.execute(sql).unwrap();
    }
    for (column, value, passes) in [
        ("r", "0.25", true),
        ("r", "NULL", true),
        ("r", "0.0", false),
        ("s", "'on'", true),
        ("s", "NULL", true),
        ("s", "'no'", false),
    ] {
        for sql in [
            format!("INSERT INTO t (id, {column}) VALUES (3, {value})"),
            format!("INSERT INTO t (id, {column}) SELECT 3, {value}"),
            format!("UPDATE t SET {column} = {value} WHERE id = 1"),
            format!("UPDATE t SET id = 3, {column} = {value}"),
            format!(
                "INSERT INTO t (id) VALUES (1) \
                 ON CONFLICT (id) DO UPDATE SET {column} = {value}"
            ),
        ] {
            conn.execute("BEGIN").unwrap();
            let written = conn.execute(&sql);
            conn.execute("ROLLBACK").unwrap();
            let as_told = match &written {
                Ok(_) => passes,
                Err(error) => !passes && matches!(error, SqlError::CheckViolation(_)),
            };
            assert!(as_told, "{sql}: {written:?}");
        }
    }
}

#[test]
fn a_value_decides_about_a_trigger_and_an_update_on_conflict() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE plain (id INTEGER PRIMARY KEY, s TEXT)",
        "CREATE TABLE fired (id INTEGER PRIMARY KEY, s TEXT)",
        "CREATE TABLE log (id INTEGER PRIMARY KEY)",
        "CREATE TRIGGER g AFTER INSERT ON fired FOR EACH ROW WHEN NEW.s \
         BEGIN INSERT INTO log VALUES (NEW.id); END",
        "CREATE TRIGGER h AFTER UPDATE ON fired FOR EACH ROW WHEN NEW.s \
         BEGIN INSERT INTO log VALUES (NEW.id + 10); END",
    ] {
        conn.execute(sql).unwrap();
    }
    for table in ["plain", "fired"] {
        for sql in [
            format!("INSERT INTO {table} VALUES (1, 'yes'), (2, 'no'), (3, NULL)"),
            format!(
                "INSERT INTO {table} VALUES (1, ''), (2, ''), (3, '') \
                 ON CONFLICT (id) DO UPDATE SET s = 'on' WHERE {table}.s"
            ),
        ] {
            conn.execute(&sql).unwrap();
        }
        let updated = format!("SELECT id FROM {table} WHERE s = 'on'");
        assert_eq!(shown(&conn, &updated), ["1"], "{updated}");
    }
    assert_eq!(shown(&conn, "SELECT id FROM log ORDER BY id"), ["1", "11"]);
}

#[test]
fn a_value_that_is_neither_true_nor_false_is_an_error() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (condition, named) in [
        ("'someday'", "TEXT"),
        ("d", "DATE"),
        ("NOT d", "DATE"),
        ("d OR id = 0", "DATE"),
        ("CAST('[1]' AS JSONB)", "JSONB"),
    ] {
        let sql = format!("SELECT id FROM t WHERE {condition}");
        let error = conn.query(&sql).unwrap_err();
        assert!(
            matches!(
                &error,
                SqlError::TypeMismatch { expected, got } if expected == "BOOLEAN" && got == named
            ),
            "{sql}: {error}"
        );
    }
}
