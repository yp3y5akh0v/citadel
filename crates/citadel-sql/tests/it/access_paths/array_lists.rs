//! `x = ANY (array)` finds its rows as `x IN (a, b)` does: by their keys, through an index or by
//! hash.

use citadel_sql::{Connection, Value};

use crate::answers::{database, shown};

const ROWS: i64 = 1_000;

fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code INTEGER, owner INTEGER, name TEXT)",
        "CREATE INDEX by_code ON items (code)",
        "CREATE INDEX by_owner ON items (owner, name)",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    let insert = conn
        .prepare("INSERT INTO items VALUES ($1, 2 * $1, $1 % 10, 'item ' || $1)")
        .unwrap();
    for id in 0..ROWS {
        insert.execute(&[Value::Integer(id)]).unwrap();
    }
    conn.execute("COMMIT").unwrap();
}

#[test]
fn an_array_is_looked_up_as_a_list_is() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (listed, compared) in [
        ("id IN (3, 5, 8)", "id = ANY (ARRAY[3, 5, 8])"),
        ("code IN (6, 7, 10)", "code = ANY (ARRAY[6, 7, 10])"),
        (
            "owner = 3 AND name IN ('item 3', 'item 13')",
            "owner = 3 AND name = ANY (ARRAY['item 3', 'item 13'])",
        ),
        (
            "id IN (3, 5) AND code > 6",
            "id = ANY (ARRAY[3, 5]) AND code > 6",
        ),
        (
            "id NOT IN (3, 5) AND id < 9",
            "id <> ALL (ARRAY[3, 5]) AND id < 9",
        ),
        ("code NOT IN (6, 7)", "code <> ALL (ARRAY[6, 7])"),
    ] {
        let explained = |condition| {
            let sql = format!("EXPLAIN SELECT id FROM items WHERE {condition}");
            shown(&conn, &sql)
        };
        assert_eq!(explained(compared), explained(listed), "{compared}");
        let answered = |condition| {
            let sql = format!("SELECT id FROM items WHERE {condition} ORDER BY id");
            shown(&conn, &sql)
        };
        assert_eq!(answered(compared), answered(listed), "{compared}");
    }
}

#[test]
fn an_array_parameter_reads_the_rows_that_it_names() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let numbers = |numbers: &[i64]| {
        let mut values: Vec<_> = numbers.iter().copied().map(Value::Integer).collect();
        values.push(Value::Null);
        [Value::Array(values.into())]
    };
    for (condition, factor) in [("id = ANY ($1)", 1), ("code = ANY ($1)", 2)] {
        let sql = format!("SELECT id FROM items WHERE {condition} ORDER BY id");
        let statement = conn.prepare(&sql).unwrap();
        for ids in [&[3, 5, 8][..], &[999, 7], &[], &[5_000]] {
            let named: Vec<i64> = ids.iter().map(|id| id * factor).collect();
            let measured = db.measure_scans();
            let rows = statement.query_collect(&numbers(&named)).unwrap().rows;
            let mut expected: Vec<i64> = ids.iter().copied().filter(|&id| id < ROWS).collect();
            expected.sort_unstable();
            let expected: Vec<_> = expected.iter().map(|&id| [Value::Integer(id)]).collect();
            assert_eq!(rows, expected, "{sql}: {named:?}");
            let read = measured.rows_scanned();
            assert!(read < 10, "{sql}: {named:?} read {read} entries");
        }
    }
}

#[test]
fn a_list_proves_that_its_operand_is_not_null() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code INTEGER)",
        "INSERT INTO items VALUES (1, 10), (2, NULL), (3, 30)",
        "CREATE INDEX with_code ON items (code) WHERE code IS NOT NULL",
    ] {
        conn.execute(sql).unwrap();
    }
    for (condition, expected, through_index) in [
        ("code IN (10, 30)", vec!["1", "3"], true),
        ("code = ANY (ARRAY[10, NULL])", vec!["1"], true),
        ("code <> ALL (ARRAY[10])", vec!["3"], false),
        ("code <> ALL (ARRAY[])", vec!["1", "2", "3"], false),
    ] {
        let sql = format!("SELECT id FROM items WHERE {condition} ORDER BY id");
        assert_eq!(shown(&conn, &sql), expected, "{sql}");
        let plan = shown(&conn, &format!("EXPLAIN {sql}")).join(" ");
        assert_eq!(plan.contains("with_code"), through_index, "{sql}: {plan}");
    }
}

#[test]
fn an_empty_or_null_array_cannot_hide_errors_in_another_conjunct() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, code INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO items VALUES (1, 0), (2, NULL)")
        .unwrap();
    conn.execute("CREATE INDEX by_code ON items (code)")
        .unwrap();
    for column in ["code", "id"] {
        for list in ["IN (NULL)", "= ANY (ARRAY[NULL])", "= ANY (ARRAY[])"] {
            let select = format!("SELECT id FROM items WHERE {column} {list}");
            let measured = db.measure_scans();
            assert!(shown(&conn, &select).is_empty(), "{select}");
            assert_eq!(measured.rows_scanned(), 0, "{select}");
        }
        for condition in [
            format!("{column} = ANY (ARRAY[NULL]) AND 1 / code > 0"),
            format!("1 / code > 0 AND {column} = ANY (ARRAY[])"),
        ] {
            let sql = format!("SELECT id FROM items WHERE {condition}");
            assert!(
                matches!(conn.query(&sql), Err(citadel_sql::SqlError::DivisionByZero)),
                "{sql}"
            );
        }
        let sql = format!("SELECT id FROM items WHERE {column} = ANY (ARRAY[]) AND 1 / code > 0");
        assert!(shown(&conn, &sql).is_empty(), "{sql}");
    }
}

#[test]
fn a_probe_must_not_discard_an_error_on_a_key_outside_the_list() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, code INTEGER, d INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 1, 4), (2, 2, 0)")
        .unwrap();
    conn.execute("CREATE INDEX by_code ON t (code)").unwrap();
    for column in ["id", "code"] {
        for guard in [
            format!("{column} IN (1, NULL) AND 4 / d > 0"),
            format!("{column} = ANY (ARRAY[1, NULL]) AND 4 / d > 0"),
            format!("4 / d > 0 AND {column} IN (1, 3)"),
            format!("4 / d > 0 AND {column} = ANY (ARRAY[1, 3])"),
        ] {
            let sql = format!("SELECT id FROM t WHERE {guard}");
            assert!(
                matches!(conn.query(&sql), Err(citadel_sql::SqlError::DivisionByZero)),
                "{sql}"
            );
        }
        // FALSE short-circuits the division even though NULL would not.
        let sql = format!("SELECT id FROM t WHERE {column} IN (1, 3) AND 4 / d > 0");
        assert_eq!(shown(&conn, &sql), ["1"], "{sql}");
    }

    conn.execute("UPDATE t SET code = NULL WHERE id = 2")
        .unwrap();
    let sql = "SELECT id FROM t WHERE code = ANY (ARRAY[1, 3]) AND 4 / d > 0";
    assert!(matches!(
        conn.query(sql),
        Err(citadel_sql::SqlError::DivisionByZero)
    ));
}

/// Beside an aggregate, the rows of a subquery are an array.
#[test]
fn an_array_of_a_subquery_compares_as_its_column_does() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER, name TEXT)",
        "INSERT INTO items VALUES (1, 1, 'A'), (2, 1, 'B'), (3, 2, 'C')",
        "CREATE TABLE tags (id INTEGER PRIMARY KEY, owner INTEGER, tag TEXT COLLATE NOCASE)",
        "INSERT INTO tags VALUES (1, 1, 'b'), (2, 2, 'd')",
    ] {
        conn.execute(sql).unwrap();
    }
    for (condition, expected) in [("IN", ["1"]), ("NOT IN", ["2"])] {
        let sql = format!(
            "SELECT owner FROM items GROUP BY owner \
             HAVING MAX(name) {condition} (SELECT tag FROM tags WHERE owner = items.owner)"
        );
        assert_eq!(shown(&conn, &sql), expected, "{sql}");
    }
}

#[test]
fn nullable_probes_keep_checked_division_and_remainder_errors() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x INTEGER)")
        .unwrap();
    conn.execute_params(
        "INSERT INTO t VALUES (1,0), (2,$1)",
        &[Value::Integer(i64::MIN)],
    )
    .unwrap();
    for op in ["/", "%"] {
        let sql = format!("SELECT id FROM t WHERE id = ANY (ARRAY[3,NULL]) AND x {op} $1 = 0");
        assert!(
            matches!(
                conn.query_params(&sql, &[Value::Integer(-1)]),
                Err(citadel_sql::SqlError::IntegerOverflow)
            ),
            "{sql}"
        );
        assert!(
            matches!(
                conn.query_params(&sql, &[Value::Integer(0)]),
                Err(citadel_sql::SqlError::DivisionByZero)
            ),
            "{sql}"
        );
    }
}

#[test]
fn excluding_a_list_preserves_rows_outside_it_and_nullable_keys() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER, code INTEGER)",
        "INSERT INTO items VALUES (1,7,10), (2,7,NULL), (3,8,30), (4,7,40)",
        "CREATE INDEX coded_owner ON items(owner) WHERE code IS NOT NULL",
    ] {
        conn.execute(sql).unwrap();
    }
    for predicate in ["id NOT IN (1,3)", "id <> ALL (ARRAY[1,3])"] {
        let sql = format!("SELECT id FROM items WHERE {predicate} ORDER BY id");
        assert_eq!(shown(&conn, &sql), ["2", "4"], "{sql}");
    }
    // An empty exclusion is true even for NULL. The partial index doesn't
    // contain row 2 and therefore cannot answer this query.
    let sql = "SELECT id FROM items WHERE owner=7 AND code <> ALL (ARRAY[])";
    let mut ids = shown(&conn, sql);
    ids.sort();
    assert_eq!(ids, ["1", "2", "4"]);
    let plan = shown(&conn, &format!("EXPLAIN {sql}")).join(" ");
    assert!(!plan.contains("coded_owner"), "{plan}");
}

#[test]
fn proving_non_null_does_not_allow_skipping_an_error() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE t(id INTEGER PRIMARY KEY, owner INTEGER NOT NULL, n INTEGER, d INTEGER)",
        "INSERT INTO t VALUES (1,1,1,1), (2,2,NULL,0)",
        "CREATE INDEX listed ON t(owner) WHERE n IS NOT NULL",
    ] {
        conn.execute(sql).unwrap();
    }
    for list in ["IN (1)", "= ANY (ARRAY[1])"] {
        let sql = format!("SELECT id FROM t WHERE owner=2 AND n {list} AND 4/d>0");
        assert!(
            matches!(conn.query(&sql), Err(citadel_sql::SqlError::DivisionByZero)),
            "{sql}"
        );
    }
    let sql = "SELECT id FROM t WHERE owner=2 AND n = ANY (5)";
    assert!(matches!(
        conn.query(sql),
        Err(citadel_sql::SqlError::TypeMismatch { .. })
    ));
}

#[test]
fn an_array_member_compares_nan_by_element_order() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE readings(id INTEGER PRIMARY KEY, reading REAL)")
        .unwrap();
    for (id, value) in [(1, f64::NAN), (2, -f64::NAN), (3, 1.0)] {
        conn.execute_params(
            "INSERT INTO readings VALUES ($1,$2)",
            &[Value::Integer(id), Value::Real(value)],
        )
        .unwrap();
    }
    conn.execute(
        "CREATE MATERIALIZED VIEW m AS SELECT id, ARRAY[reading] AS samples FROM readings",
    )
    .unwrap();
    let sample = Value::Array(vec![Value::Real(f64::NAN)].into());
    let params = [Value::Array(vec![sample].into())];
    for (table, column) in [("readings", "ARRAY[reading]"), ("m", "samples")] {
        for (op, ids) in [("= ANY", &[1][..]), ("<> ALL", &[2, 3][..])] {
            let sql = format!("SELECT id FROM {table} WHERE {column} {op} ($1) ORDER BY id");
            let rows = conn.query_params(&sql, &params).unwrap().rows;
            let expected: Vec<_> = ids.iter().map(|&id| [Value::Integer(id)]).collect();
            assert_eq!(rows, expected, "{sql}");
        }
    }
}
