//! Integration tests for the generation-keyed result cache: repeated
//! deterministic reads may be memoized, but every observable behavior must be
//! indistinguishable from fresh execution.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, PreparedStatement, Value};

fn create_db(dir: &std::path::Path) -> citadel::Database {
    DatabaseBuilder::new(dir.join("test.db"))
        .passphrase(b"result-cache")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap()
}

fn setup(conn: &Connection) {
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();
}

/// The rows a statement gives. It runs until they come from the cache, and gives the same
/// ones every time.
fn rows(statement: &PreparedStatement<'_, '_>, params: &[Value]) -> Vec<Vec<Value>> {
    let run = || statement.query_collect(params).unwrap().rows;
    let first = run();
    for _ in 0..2 {
        assert_eq!(run(), first, "{}", statement.sql());
    }
    first
}

#[test]
fn an_answer_is_kept_when_it_is_asked_for_a_second_time() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // The statement after a write transaction reloads the catalog; that scan is no query's.
    conn.query("SELECT id FROM t WHERE id = 0").unwrap();

    let from = conn.prepare("SELECT v FROM t WHERE v >= $1").unwrap();
    let scanned = |least: i64| {
        let scans = db.measure_scans();
        let rows = from.query_collect(&[Value::Integer(least)]).unwrap().rows;
        assert_eq!(rows.len() as i64, 4 - least / 10);
        scans.rows_scanned()
    };
    assert_eq!([10, 10, 10, 10].map(scanned), [3, 3, 0, 0]);
    // A question asked once leaves the kept answer, one asked again replaces it.
    assert_eq!([20, 10, 20, 20, 10].map(scanned), [3, 0, 3, 0, 3]);
}

#[test]
fn write_invalidates_cached_result() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup(&conn);

    let sum = conn.prepare("SELECT SUM(v) FROM t").unwrap();
    assert_eq!(rows(&sum, &[]), [[Value::Integer(60)]]);
    for (write, expected) in [
        ("INSERT INTO t VALUES (4, 40)", 100),
        ("UPDATE t SET v = 0 WHERE id = 1", 90),
        ("DELETE FROM t WHERE id = 4", 50),
    ] {
        conn.execute(write).unwrap();
        assert_eq!(rows(&sum, &[]), [[Value::Integer(expected)]], "{write}");
    }
}

#[test]
fn cross_connection_write_invalidates() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn1 = Connection::open(&db).unwrap();
    setup(&conn1);
    let conn2 = Connection::open(&db).unwrap();

    let sum = conn1.prepare("SELECT SUM(v) FROM t").unwrap();
    assert_eq!(rows(&sum, &[]), [[Value::Integer(60)]]);
    conn2.execute("INSERT INTO t VALUES (9, 100)").unwrap();
    assert_eq!(rows(&sum, &[]), [[Value::Integer(160)]]);
}

#[test]
fn in_txn_reads_see_own_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup(&conn);

    let sum = conn.prepare("SELECT SUM(v) FROM t").unwrap();
    assert_eq!(rows(&sum, &[]), [[Value::Integer(60)]]);

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (4, 40)").unwrap();
    // Uncommitted write must be visible; the memo must not serve 60.
    assert_eq!(rows(&sum, &[]), [[Value::Integer(100)]]);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(rows(&sum, &[]), [[Value::Integer(60)]]);
}

#[test]
fn params_key_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup(&conn);

    let over = conn
        .prepare("SELECT COUNT(*) FROM t WHERE v >= $1")
        .unwrap();
    for (param, expected) in [(10, 3), (20, 2), (30, 1), (10, 3), (20, 2)] {
        assert_eq!(
            rows(&over, &[Value::Integer(param)]),
            [[Value::Integer(expected)]],
            "param {param}"
        );
    }
}

#[test]
fn volatile_functions_bypass_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    let random = conn.prepare("SELECT RANDOM()").unwrap();
    let [a, b, c] = std::array::from_fn(|_| random.query_collect(&[]).unwrap().rows);
    assert!(
        a != b && b != c && a != c,
        "RANDOM() calls served an identical memo"
    );
}

#[test]
fn view_reads_invalidate_on_base_write() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("CREATE VIEW big AS SELECT id, v FROM t WHERE v >= 20")
        .unwrap();

    let count = conn.prepare("SELECT COUNT(*) FROM big").unwrap();
    assert_eq!(rows(&count, &[]), [[Value::Integer(2)]]);
    conn.execute("INSERT INTO t VALUES (4, 25)").unwrap();
    assert_eq!(rows(&count, &[]), [[Value::Integer(3)]]);
}

#[test]
fn cached_and_fresh_results_are_identical() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup(&conn);

    let sql = "SELECT id, v FROM t WHERE v > 5 ORDER BY v DESC LIMIT 2";
    let statement = conn.prepare(sql).unwrap();
    let kept = rows(&statement, &[]);
    let from_cache = statement.query_collect(&[]).unwrap();
    let fresh = Connection::open(&db).unwrap().query(sql).unwrap();
    assert_eq!(fresh.columns, from_cache.columns);
    assert_eq!(fresh.rows, from_cache.rows);
    assert_eq!(fresh.rows, kept);
}

#[test]
fn cte_and_window_shapes_are_cached_correctly() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup(&conn);

    let cte = conn
        .prepare("WITH big AS (SELECT v FROM t WHERE v >= 20) SELECT SUM(v) FROM big")
        .unwrap();
    assert_eq!(rows(&cte, &[]), [[Value::Integer(50)]]);
    conn.execute("INSERT INTO t VALUES (4, 40)").unwrap();
    assert_eq!(rows(&cte, &[]), [[Value::Integer(90)]]);

    let ranked = conn
        .prepare("SELECT RANK() OVER (ORDER BY v DESC) FROM t ORDER BY id")
        .unwrap();
    let ranks = [4, 3, 2, 1].map(|rank| [Value::Integer(rank)]);
    assert_eq!(rows(&ranked, &[]), ranks);
}

#[test]
fn ddl_after_caching_recompiles() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup(&conn);

    let all = conn.prepare("SELECT COUNT(*) FROM t WHERE v > 0").unwrap();
    assert_eq!(rows(&all, &[]), [[Value::Integer(3)]]);
    conn.execute("ALTER TABLE t ADD COLUMN w INTEGER").unwrap();
    conn.execute("INSERT INTO t VALUES (4, 40, 1)").unwrap();
    assert_eq!(rows(&all, &[]), [[Value::Integer(4)]]);
}

#[test]
fn a_prepared_read_does_not_keep_oversized_shared_buffers_alive() {
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let statement = conn.prepare("SELECT $1 FROM t WHERE v=10").unwrap();
    let retained = |capacity, value| {
        let mut items = Vec::with_capacity(capacity);
        items.push(Value::Integer(value));
        let data = Arc::new(items);
        let weak = Arc::downgrade(&data);
        {
            let param = Value::Array(data);
            let answer = rows(&statement, std::slice::from_ref(&param));
            assert_eq!(answer, vec![vec![param]]);
        }
        weak.upgrade().is_some()
    };
    assert!(
        retained(1, 1),
        "the control should exercise the cached plan"
    );
    assert!(
        !retained(16_384, 2),
        "a one-value result pinned an oversized shared buffer"
    );
}
