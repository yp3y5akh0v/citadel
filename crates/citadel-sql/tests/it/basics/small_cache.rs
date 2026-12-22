//! Statements on a database whose page cache holds only a few pages.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"small-cache")
        .argon2_profile(Argon2Profile::Iot)
        .cache_size(16)
        .create_in_memory()
        .unwrap()
}

/// The first value of the first row.
fn value(conn: &Connection<'_>, sql: &str) -> Value {
    conn.query(sql).unwrap().rows.remove(0).remove(0)
}

#[test]
fn rows_are_written_changed_and_deleted() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE stress (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score INTEGER NOT NULL)",
    )
    .unwrap();

    conn.execute("BEGIN").unwrap();
    for i in 0..500 {
        conn.execute(&format!(
            "INSERT INTO stress (id, name, score) VALUES ({i}, 'user_{i}', {})",
            i * 10
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    let count = "SELECT COUNT(*) FROM stress";
    assert_eq!(value(&conn, count), Value::Integer(500));

    conn.execute("UPDATE stress SET score = score + 1 WHERE id < 250")
        .unwrap();
    for (id, score) in [(0, 1), (499, 4990)] {
        let sql = format!("SELECT score FROM stress WHERE id = {id}");
        assert_eq!(value(&conn, &sql), Value::Integer(score));
    }

    conn.execute("DELETE FROM stress WHERE id >= 250").unwrap();
    assert_eq!(value(&conn, count), Value::Integer(250));
}

#[test]
fn a_join_finds_all_partners() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
        "CREATE TABLE books (id INTEGER PRIMARY KEY, author_id INTEGER NOT NULL, title TEXT NOT NULL)",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for author in 0..50 {
        conn.execute(&format!(
            "INSERT INTO authors (id, name) VALUES ({author}, 'Author_{author}')"
        ))
        .unwrap();
        for book in author * 4..author * 4 + 4 {
            conn.execute(&format!(
                "INSERT INTO books (id, author_id, title) VALUES ({book}, {author}, 'Book_{book}')"
            ))
            .unwrap();
        }
    }
    conn.execute("COMMIT").unwrap();

    let books = conn
        .query(
            "SELECT a.name, COUNT(*) FROM authors a JOIN books b ON a.id = b.author_id \
             GROUP BY a.name ORDER BY a.name LIMIT 5",
        )
        .unwrap();
    assert_eq!(books.rows.len(), 5);
    for row in &books.rows {
        assert_eq!(row[1], Value::Integer(4));
    }
}

#[test]
fn an_index_is_used_and_finds_its_rows() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE indexed (id INTEGER PRIMARY KEY, cat TEXT NOT NULL, val INTEGER NOT NULL)",
        "CREATE INDEX idx_cat ON indexed (cat)",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for i in 0..300 {
        let category = ["alpha", "beta", "gamma"][i % 3];
        conn.execute(&format!(
            "INSERT INTO indexed (id, cat, val) VALUES ({i}, '{category}', {i})"
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    let alphas = "SELECT COUNT(*) FROM indexed WHERE cat = 'alpha'";
    assert_eq!(value(&conn, alphas), Value::Integer(100));
    let plan = "EXPLAIN SELECT * FROM indexed WHERE cat = 'beta'";
    let plan = value(&conn, plan).to_string();
    assert!(plan.contains("USING INDEX"), "{plan}");
}

#[test]
fn subqueries_read_the_table_they_filter() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE scores (id INTEGER PRIMARY KEY, val INTEGER NOT NULL)",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for i in 0..100 {
        conn.execute(&format!(
            "INSERT INTO scores (id, val) VALUES ({i}, {})",
            i % 10
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    for (condition, count) in [
        ("val IN (SELECT DISTINCT val FROM scores WHERE val > 5)", 40),
        ("val > (SELECT AVG(val) FROM scores)", 50),
    ] {
        let sql = format!("SELECT COUNT(*) FROM scores WHERE {condition}");
        assert_eq!(value(&conn, &sql), Value::Integer(count));
    }
}

#[test]
fn parameters_reach_every_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE params (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .unwrap();
    let text = |i: i64| Value::Text(format!("val_{i}").into());
    for i in 0..100 {
        conn.execute_params(
            "INSERT INTO params (id, val) VALUES ($1, $2)",
            &[Value::Integer(i), text(i)],
        )
        .unwrap();
    }
    for i in 0..100 {
        let found = conn
            .query_params("SELECT val FROM params WHERE id = $1", &[Value::Integer(i)])
            .unwrap();
        assert_eq!(found.rows, [[text(i)]]);
    }
}

#[test]
fn dropping_a_table_leaves_the_others() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for t in 0..5 {
        conn.execute(&format!(
            "CREATE TABLE tbl_{t} (id INTEGER PRIMARY KEY, data TEXT NOT NULL)"
        ))
        .unwrap();
        conn.execute("BEGIN").unwrap();
        for i in 0..20 {
            conn.execute(&format!(
                "INSERT INTO tbl_{t} (id, data) VALUES ({i}, 'tbl{t}_row{i}')"
            ))
            .unwrap();
        }
        conn.execute("COMMIT").unwrap();
    }
    let count = |t| value(&conn, &format!("SELECT COUNT(*) FROM tbl_{t}"));
    for t in 0..5 {
        assert_eq!(count(t), Value::Integer(20));
    }
    conn.execute("DROP TABLE tbl_2").unwrap();
    assert!(conn.execute("SELECT * FROM tbl_2").is_err());
    for t in [0, 1, 3, 4] {
        assert_eq!(count(t), Value::Integer(20));
    }
}

#[test]
fn a_table_can_be_made_and_dropped_again_and_again() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for round in 0..20 {
        conn.execute("CREATE TABLE temp (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        for i in 0..10 {
            conn.execute(&format!("INSERT INTO temp (id, v) VALUES ({i}, {round})"))
                .unwrap();
        }
        assert_eq!(
            value(&conn, "SELECT COUNT(*) FROM temp"),
            Value::Integer(10)
        );
        conn.execute("DROP TABLE temp").unwrap();
    }
}
