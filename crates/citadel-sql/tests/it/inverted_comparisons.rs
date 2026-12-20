//! A comparison with a column is answered by no inverted index on it: a full-text, GIN or
//! vector index holds the words, paths and cells of its column, not the column's values.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, Value};

/// A table `t` of the rows 1 to 3 with `values` in turn in the column `c` of the type
/// `column`, under an index of the kind `index` on that column.
fn table(column: &str, index: &str, values: [&str; 3]) -> citadel::Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"inverted-comparison-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    conn.execute(&format!(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, c {column})"
    ))
    .unwrap();
    conn.execute(&format!("CREATE INDEX t_c ON t USING {index} (c)"))
        .unwrap();
    for (id, value) in (1..).zip(values) {
        conn.execute(&format!("INSERT INTO t VALUES ({id}, {value})"))
            .unwrap();
    }
    drop(conn);
    db
}

/// Rows of one id each.
fn ids(ids: &[i64]) -> Vec<Vec<Value>> {
    ids.iter().map(|&id| vec![Value::Integer(id)]).collect()
}

/// The ids of the rows `condition` selects: the same outside a transaction and in a
/// writing one.
fn selected(db: &citadel::Database, condition: &str) -> Vec<Vec<Value>> {
    let sql = format!("SELECT id FROM t WHERE {condition} ORDER BY id");
    let conn = Connection::open(db).unwrap();
    let outside = conn.query(&sql).unwrap().rows;
    conn.execute("BEGIN").unwrap();
    let inside = conn.query(&sql).unwrap().rows;
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(inside, outside, "{condition}");
    outside
}

#[test]
fn a_comparison_with_a_text_reads_no_index_of_its_words() {
    let db = table("TEXT", "fts", ["'quick fox'", "'lazy dog'", "'fox'"]);
    let selections: [(&str, &[i64]); 5] = [
        ("c = 'quick fox'", &[1]),
        ("c = 'fox'", &[3]),
        ("c >= 'lazy dog'", &[1, 2]),
        ("c < 'lazy dog'", &[3]),
        ("c BETWEEN 'fox' AND 'lazy dog'", &[2, 3]),
    ];
    for (condition, expected) in selections {
        assert_eq!(selected(&db, condition), ids(expected), "{condition}");
    }
}

#[test]
fn a_comparison_with_a_document_reads_no_index_of_its_paths() {
    let documents = [r#"'{"a": 1}'"#, r#"'{"a": 2}'"#, "'[1, 2]'"];
    let db = table("JSONB", "gin", documents);
    assert_eq!(selected(&db, r#"c = '{"a": 2}'::JSONB"#), ids(&[2]));
}

#[test]
fn a_comparison_with_a_vector_reads_no_index_of_its_neighbours() {
    let vectors = [
        "'[1, 0]'::VECTOR(2)",
        "'[0, 1]'::VECTOR(2)",
        "'[1, 1]'::VECTOR(2)",
    ];
    let db = table("VECTOR(2)", "ann", vectors);
    assert_eq!(selected(&db, "c = '[0, 1]'::VECTOR(2)"), ids(&[2]));
}

#[test]
fn a_write_to_the_rows_a_comparison_selects_reads_no_inverted_index() {
    let db = table("TEXT", "fts", ["'quick fox'", "'lazy dog'", "'fox'"]);
    let conn = Connection::open(&db).unwrap();
    conn.execute("UPDATE t SET c = 'red fox' WHERE c = 'fox'")
        .unwrap();
    conn.execute("DELETE FROM t WHERE c = 'lazy dog'").unwrap();
    let texts = conn.query("SELECT id, c FROM t ORDER BY id").unwrap().rows;
    let kept = [(1, "quick fox"), (3, "red fox")]
        .map(|(id, text)| vec![Value::Integer(id), Value::Text(text.into())]);
    assert_eq!(texts, kept);
}
