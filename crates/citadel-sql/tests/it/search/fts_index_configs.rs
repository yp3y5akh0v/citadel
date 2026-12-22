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

#[test]
fn the_index_keeps_the_same_positions_as_the_document() {
    let db = docs("english");
    let conn = Connection::open(&db).unwrap();
    // The 256th occurrence of one lexeme has no position in a TSVECTOR.
    for count in [255, 256] {
        conn.execute_params(
            "UPDATE docs SET body = $1 WHERE id = 1",
            &[Value::Text(format!("{}mat", "cat ".repeat(count)).into())],
        )
        .unwrap();
        let expected = if count == 255 { ids(&[1]) } else { ids(&[]) };
        for search in [
            "body @@ phraseto_tsquery('cat mat')",
            "to_tsvector(body) @@ phraseto_tsquery('cat mat')",
        ] {
            assert_eq!(found(&db, search).0, expected, "{count}: {search}");
        }
    }
}

#[test]
fn the_index_respects_the_document_position_limit() {
    let db = docs("english");
    let conn = Connection::open(&db).unwrap();
    // Stop words consume positions too. The final term has no representable
    // position and a phrase query must report the overflow even with no hits.
    conn.execute_params(
        "UPDATE docs SET body = $1 WHERE id = 1",
        &[Value::Text(
            format!("{}zebra", "the ".repeat(16_383)).into(),
        )],
    )
    .unwrap();
    assert!(found(&db, "body @@ to_tsquery('zebra')").0.is_empty());
    for projection in ["id", "body", "count(*)"] {
        let sql =
            format!("SELECT {projection} FROM docs WHERE body @@ phraseto_tsquery('red mat')");
        assert!(conn
            .query(&sql)
            .unwrap_err()
            .to_string()
            .contains("position overflow"));
    }
}

#[test]
fn phrase_overflow_follows_rows_across_builds_updates_and_rollback() {
    for (ty, value) in [("TEXT", "$1"), ("TSVECTOR", "to_tsvector($1)")] {
        let db = docs("english");
        let conn = Connection::open(&db).unwrap();
        conn.execute("DROP TABLE docs").unwrap();
        conn.execute(&format!(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, body {ty})"
        ))
        .unwrap();
        let insert = format!("INSERT INTO docs VALUES ($2, {value})");
        let long = Value::Text(format!("{}fox", "the ".repeat(16_383)).into());
        let short = Value::Text("red fox".into());
        conn.execute_params(&insert, &[long.clone(), Value::Integer(1)])
            .unwrap();
        conn.execute_params(&insert, &[short.clone(), Value::Integer(2)])
            .unwrap();
        let sql = "SELECT id FROM docs WHERE body @@ phraseto_tsquery('red fox') ORDER BY id";
        let check_error = || {
            assert!(conn
                .query(sql)
                .unwrap_err()
                .to_string()
                .contains("position overflow"));
        };
        check_error();
        conn.execute("CREATE INDEX docs_body ON docs USING fts(body)")
            .unwrap();
        check_error();
        conn.execute("REINDEX INDEX docs_body").unwrap();
        check_error();
        conn.execute("BEGIN").unwrap();
        conn.execute("DELETE FROM docs WHERE id=1").unwrap();
        assert_eq!(conn.query(sql).unwrap().rows, ids(&[2]));
        conn.execute("ROLLBACK").unwrap();
        check_error();
        conn.execute_params(&insert, &[long, Value::Integer(3)])
            .unwrap();
        conn.execute("DELETE FROM docs WHERE id=1").unwrap();
        check_error();
        let update = format!("UPDATE docs SET body={value} WHERE id=3");
        conn.execute_params(&update, std::slice::from_ref(&short))
            .unwrap();
        assert_eq!(conn.query(sql).unwrap().rows, ids(&[2, 3]));
        // Once the last overflowing document goes away, the postings suffice again.
        let mut read = db.begin_read();
        let index = citadel_sql::TableSchema::index_table_name("docs", "docs_body");
        assert_eq!(
            read.table_get(&index, &[0]).unwrap().unwrap(),
            0_u64.to_le_bytes()
        );
    }
}

#[test]
fn an_index_without_a_position_count_cannot_answer_until_rebuilt() {
    let db = docs("english");
    let index = citadel_sql::TableSchema::index_table_name("docs", "docs_body");
    // Simulate a legacy index missing entries from an ON CONFLICT insert.
    let mut write = db.begin_write().unwrap();
    write.table_truncate(&index).unwrap();
    write.commit().unwrap();
    let sql = "body @@ to_tsquery('cat')";
    assert_eq!(found(&db, sql).0, ids(&[1, 2]));
    assert_eq!(
        found(&db, "body @@ phraseto_tsquery('cat run')").0,
        ids(&[2])
    );
    let conn = Connection::open(&db).unwrap();
    conn.execute("REINDEX INDEX docs_body").unwrap();
    let (rows, scanned) = found(&db, sql);
    assert_eq!(rows, ids(&[1, 2]));
    assert!(scanned < 3 + FILLERS as u64);
}

#[test]
fn weighted_tsvectors_keep_their_positions_in_phrase_order() {
    let db = docs("english");
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE articles (id INTEGER PRIMARY KEY, body TSVECTOR)")
        .unwrap();
    // Citadel unions positions when combining vectors. The stop word leaves
    // mat at 2, between cat at 1 (weight A) and cat at 3 (weight D).
    conn.execute(
        "INSERT INTO articles VALUES \
        (1, setweight(to_tsvector('cat'), 'A') || to_tsvector('the mat cat'))",
    )
    .unwrap();
    let sql = "SELECT id FROM articles WHERE body @@ phraseto_tsquery('cat mat')";
    assert_eq!(conn.query(sql).unwrap().rows, ids(&[1]));
    conn.execute("CREATE INDEX article_words ON articles USING fts(body)")
        .unwrap();
    assert_eq!(conn.query(sql).unwrap().rows, ids(&[1]));
}
