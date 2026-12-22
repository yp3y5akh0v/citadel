use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult, Value};

fn create_db(dir: &std::path::Path) -> citadel::Database {
    let db_path = dir.join("test.db");
    DatabaseBuilder::new(db_path)
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap()
}

fn open_db(dir: &std::path::Path) -> citadel::Database {
    let db_path = dir.join("test.db");
    DatabaseBuilder::new(db_path)
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .open()
        .unwrap()
}

#[test]
fn vector_column_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(4))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, '[1.0, 2.5, -3.0, 0.5]'::VECTOR(4))")
        .unwrap();
    let qr = match conn.execute("SELECT v FROM t").unwrap() {
        ExecutionResult::Query(qr) => qr,
        _ => panic!("expected query result"),
    };
    let val = &qr.rows[0][0];
    match val {
        Value::Vector(v) => {
            assert_eq!(v.len(), 4);
            assert!((v[0] - 1.0).abs() < 1e-6);
            assert!((v[1] - 2.5).abs() < 1e-6);
            assert!((v[2] - (-3.0)).abs() < 1e-6);
            assert!((v[3] - 0.5).abs() < 1e-6);
        }
        other => panic!("expected Vector, got {other:?}"),
    }
}

#[test]
fn vector_persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(3))")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, '[0.1, 0.2, 0.3]'::VECTOR(3))")
            .unwrap();
    }
    let db = open_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let qr = match conn.execute("SELECT v FROM t WHERE id = 1").unwrap() {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    match &qr.rows[0][0] {
        Value::Vector(v) => assert_eq!(v.len(), 3),
        other => panic!("expected Vector, got {other:?}"),
    }
}

#[test]
fn vector_l2_distance() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(3))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, '[1.0, 0.0, 0.0]'::VECTOR(3))")
        .unwrap();
    let qr = match conn
        .execute("SELECT v <-> '[0.0, 0.0, 0.0]'::VECTOR(3) FROM t")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    match &qr.rows[0][0] {
        Value::Real(r) => assert!((*r - 1.0).abs() < 1e-6),
        other => panic!("expected Real 1.0, got {other:?}"),
    }
}

#[test]
fn vector_inner_product() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(3))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, '[1.0, 2.0, 3.0]'::VECTOR(3))")
        .unwrap();
    let qr = match conn
        .execute("SELECT v <#> '[4.0, 5.0, 6.0]'::VECTOR(3) FROM t")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    match &qr.rows[0][0] {
        Value::Real(r) => assert!((*r - (-32.0)).abs() < 1e-6),
        other => panic!("expected Real -32.0, got {other:?}"),
    }
}

#[test]
fn vector_cosine_distance_orthogonal() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(2))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, '[1.0, 0.0]'::VECTOR(2))")
        .unwrap();
    let qr = match conn
        .execute("SELECT v <=> '[0.0, 1.0]'::VECTOR(2) FROM t")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    match &qr.rows[0][0] {
        Value::Real(r) => assert!((*r - 1.0).abs() < 1e-6),
        other => panic!("expected Real 1.0, got {other:?}"),
    }
}

#[test]
fn vector_cosine_distance_parallel() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(3))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, '[1.0, 2.0, 3.0]'::VECTOR(3))")
        .unwrap();
    let qr = match conn
        .execute("SELECT v <=> '[2.0, 4.0, 6.0]'::VECTOR(3) FROM t")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    match &qr.rows[0][0] {
        Value::Real(r) => assert!(r.abs() < 1e-6),
        other => panic!("expected Real ~0.0, got {other:?}"),
    }
}

#[test]
fn vector_dim_mismatch_in_distance_errors() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(3))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, '[1.0, 2.0, 3.0]'::VECTOR(3))")
        .unwrap();
    let err = conn
        .execute("SELECT v <-> '[1.0, 2.0]'::VECTOR(2) FROM t")
        .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("dimension mismatch"), "got: {msg}");
}

#[test]
fn vector_typeof_reports_vector() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let qr = match conn
        .execute("SELECT TYPEOF('[1.0, 2.0]'::VECTOR(2))")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    match &qr.rows[0][0] {
        Value::Text(s) => assert_eq!(s.as_str(), "vector"),
        other => panic!("expected Text 'vector', got {other:?}"),
    }
}

#[test]
fn vector_zero_dim_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let err = conn
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(0))")
        .unwrap_err();
    assert!(err.to_string().contains("VECTOR dimension"), "{err}");
}

#[test]
fn vector_keys_sort_by_value_under_limit() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (v VECTOR(1) PRIMARY KEY)")
        .unwrap();
    conn.execute(
        "INSERT INTO t VALUES ('[2]'::VECTOR(1)), ('[10]'::VECTOR(1)), \
         ('[-1]'::VECTOR(1)), ('[0.5]'::VECTOR(1))",
    )
    .unwrap();
    let vector = |x: f32| vec![Value::Vector(std::sync::Arc::from([x]))];
    let rows = |sql: &str| conn.query(sql).unwrap().rows;
    // Keys hold little-endian floats, so key order puts 0.5 first and -1 last.
    assert_eq!(
        rows("SELECT v FROM t ORDER BY v LIMIT 2"),
        vec![vector(-1.0), vector(0.5)]
    );
    assert_eq!(
        rows("SELECT v FROM t ORDER BY v LIMIT 2 OFFSET 1"),
        vec![vector(0.5), vector(2.0)]
    );
}

/// Asserts that inequalities over the vectors of the table `t` that `design` makes select
/// rows by the vectors' values, in reads and in writes.
fn assert_vector_inequalities_select_by_value(design: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    for statement in design {
        conn.execute(statement).unwrap();
    }
    conn.execute(
        "INSERT INTO t VALUES (1, '[2]'::VECTOR(1), 20), (2, '[10]'::VECTOR(1), 100), \
         (3, '[-1]'::VECTOR(1), -10), (4, '[0.5]'::VECTOR(1), 5)",
    )
    .unwrap();
    let rows = |sql: &str| conn.query(sql).unwrap().rows;
    let numbers = |values: &[i64]| -> Vec<Vec<Value>> {
        values.iter().map(|&n| vec![Value::Integer(n)]).collect()
    };
    // A condition over the vectors, and the `n` of the rows it selects.
    let selections: [(&str, &[i64]); 4] = [
        ("v < '[1]'::VECTOR(1)", &[-10, 5]),
        ("v >= '[0.5]'::VECTOR(1)", &[5, 20, 100]),
        ("v > '[-1]'::VECTOR(1) AND v <= '[2]'::VECTOR(1)", &[5, 20]),
        ("v BETWEEN '[0]'::VECTOR(1) AND '[5]'::VECTOR(1)", &[5, 20]),
    ];
    for (condition, selected) in selections {
        assert_eq!(
            rows(&format!("SELECT n FROM t WHERE {condition} ORDER BY n")),
            numbers(selected),
            "{condition}"
        );
        assert_eq!(
            rows(&format!("SELECT COUNT(*) FROM t WHERE {condition}")),
            numbers(&[selected.len() as i64]),
            "{condition}"
        );
    }
    conn.execute("UPDATE t SET n = n + 1000 WHERE v > '[1]'::VECTOR(1)")
        .unwrap();
    conn.execute("DELETE FROM t WHERE v < '[0]'::VECTOR(1)")
        .unwrap();
    assert_eq!(
        rows("SELECT n FROM t ORDER BY n"),
        numbers(&[5, 1020, 1100])
    );
}

#[test]
fn vector_inequalities_select_by_value_under_a_key() {
    assert_vector_inequalities_select_by_value(&[
        "CREATE TABLE t (id INTEGER, v VECTOR(1), n INTEGER, PRIMARY KEY (v))",
    ]);
}

#[test]
fn vector_inequalities_select_by_value_under_an_index() {
    assert_vector_inequalities_select_by_value(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(1), n INTEGER)",
        "CREATE INDEX t_v ON t (v)",
    ]);
}
