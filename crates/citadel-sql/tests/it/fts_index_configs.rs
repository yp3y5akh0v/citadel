//! A text search answers the same through a full-text index of any configuration as
//! through none: an index answers only the searches that read its column as it does.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, Value};

/// The rows of `docs` that hold none of the searched words.
const FILLERS: i64 = 40;

/// `docs` under a full-text index on `body` of the configuration `config`: three texts
/// the two configurations read differently, then `FILLERS` that hold none of their words.
fn docs(config: &str) -> citadel::Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"fts-config-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    let index =
        format!("CREATE INDEX docs_body ON docs USING fts (body) WITH (config = '{config}')");
    for sql in [
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)",
        &index,
        "INSERT INTO docs VALUES (1, 'the running cats'), (2, 'a cat runs'), (3, 'dogs bark')",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for id in 4..4 + FILLERS {
        conn.execute(&format!("INSERT INTO docs VALUES ({id}, 'filler {id}')"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    db
}

/// Rows of one id each.
fn ids(ids: &[i64]) -> Vec<Vec<Value>> {
    ids.iter().map(|&id| vec![Value::Integer(id)]).collect()
}

/// The ids of the rows `search` selects, and the rows the read outside a transaction
/// scans for them: a writing transaction selects the same rows.
fn found(db: &citadel::Database, search: &str) -> (Vec<Vec<Value>>, u64) {
    let sql = format!("SELECT id FROM docs WHERE {search} ORDER BY id");
    let conn = Connection::open(db).unwrap();
    let measurement = db.measure_scans();
    let outside = conn.query(&sql).unwrap().rows;
    let scanned = measurement.rows_scanned();
    drop(measurement);
    conn.execute("BEGIN").unwrap();
    let inside = conn.query(&sql).unwrap().rows;
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(inside, outside, "{search}");
    (outside, scanned)
}

#[test]
fn a_search_of_a_text_column_reads_it_as_english_under_any_index() {
    // English reads the first two texts as `run` and `cat`, and no `the` in them.
    let searches: [(&str, &[i64]); 3] = [
        ("body @@ to_tsquery('cat')", &[1, 2]),
        ("body @@ to_tsquery('simple', 'cats')", &[]),
        ("body @@ to_tsquery('simple', 'the')", &[]),
    ];
    for config in ["english", "simple"] {
        let db = docs(config);
        for (search, expected) in searches {
            assert_eq!(found(&db, search).0, ids(expected), "{config}: {search}");
        }
    }
}

#[test]
fn a_search_is_answered_by_the_index_that_reads_its_column_alike() {
    // The configuration of the index, a search, the rows it selects, and whether the index
    // answers it: a read of the table scans every row.
    let searches: [(&str, &str, &[i64], bool); 6] = [
        (
            "simple",
            "to_tsvector('simple', body) @@ to_tsquery('simple', 'cats')",
            &[1],
            true,
        ),
        (
            "simple",
            "to_tsvector('simple', body) @@ to_tsquery('simple', 'the')",
            &[1],
            true,
        ),
        (
            "english",
            "to_tsvector('english', body) @@ to_tsquery('cat')",
            &[1, 2],
            true,
        ),
        (
            "english",
            "to_tsvector(body) @@ to_tsquery('cat')",
            &[1, 2],
            true,
        ),
        (
            "english",
            "to_tsvector('simple', body) @@ to_tsquery('simple', 'cats')",
            &[1],
            false,
        ),
        (
            "simple",
            "to_tsvector(body) @@ to_tsquery('cat')",
            &[1, 2],
            false,
        ),
    ];
    let table_rows = 3 + FILLERS as u64;
    for (config, search, expected, indexed) in searches {
        let (rows, scanned) = found(&docs(config), search);
        assert_eq!(rows, ids(expected), "{config}: {search}");
        assert_eq!(
            scanned < table_rows,
            indexed,
            "{config}: {search}: {scanned} rows scanned"
        );
    }
}

#[test]
fn the_document_selects_the_matching_index_in_either_creation_order() {
    for (first, second) in [("english", "simple"), ("simple", "english")] {
        let db = docs(first);
        let conn = Connection::open(&db).unwrap();
        conn.execute(&format!(
            "CREATE INDEX other_body ON docs USING fts (body) WITH (config = '{second}')"
        ))
        .unwrap();
        // Only the document configuration changes. The same query reads the
        // English stem in both rows, but neither text contains the literal stem.
        let sql =
            "SELECT id FROM docs WHERE to_tsvector($1, docs.body) @@ to_tsquery('run') ORDER BY id";
        let stmt = conn.prepare(sql).unwrap();
        for (config, expected) in [("simple", &[][..]), ("pg_catalog.english", &[1, 2][..])] {
            let measurement = db.measure_scans();
            let rows = stmt
                .query_collect(&[Value::Text(config.into())])
                .unwrap()
                .rows;
            assert_eq!(rows, ids(expected), "{first} then {second}: {config}");
            assert!(measurement.rows_scanned() < 3 + FILLERS as u64, "{config}");
        }
        assert!(stmt.query_collect(&[Value::Null]).unwrap().rows.is_empty());
        assert!(stmt
            .query_collect(&[Value::Text("missing".into())])
            .is_err());
        assert_eq!(found(&db, "body @@ to_tsquery('cat')").0, ids(&[1, 2]));
    }
}
