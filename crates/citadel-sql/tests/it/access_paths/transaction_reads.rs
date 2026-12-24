//! A query in a write transaction reads its tables the way it does on a snapshot, and it sees
//! what the transaction wrote.

use citadel::Database;
use citadel_sql::Connection;

use crate::answers::{database, shown, INTERPRETED};

/// Each document belongs to `owner`, another document, and holds `word<k>` and `common`.
fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, owner INTEGER, body TEXT, words TSVECTOR, \
         data JSONB)",
        "CREATE INDEX docs_owner ON docs (owner)",
        "CREATE INDEX docs_body ON docs USING fts (body)",
        "CREATE INDEX docs_words ON docs USING fts (words)",
        "CREATE INDEX docs_data ON docs USING gin (data)",
    ] {
        conn.execute(sql).unwrap();
    }
    let rows: Vec<String> = (0..400).map(|id| document(id, id / 4, id % 100)).collect();
    conn.execute(&format!("INSERT INTO docs VALUES {}", rows.join(", ")))
        .unwrap();
}

fn document(id: i64, owner: i64, k: i64) -> String {
    let body = format!("word{k} common");
    format!("({id}, {owner}, '{body}', to_tsvector('{body}'), '{{\"k\": {k}}}')")
}

const QUERIES: &[&str] = &[
    "SELECT owner FROM docs WHERE id = 7",
    "SELECT * FROM docs WHERE id = 7",
    "SELECT owner + 1 FROM docs WHERE id = 7 AND owner < 90",
    "SELECT id FROM docs WHERE id IN (7, 9, 300) ORDER BY id",
    "SELECT id FROM docs WHERE owner = 9 ORDER BY id",
    "SELECT id, body FROM docs WHERE id > 298 ORDER BY id LIMIT 5",
    "SELECT id, owner FROM docs WHERE owner % 10 = 1 AND id < 40",
    "SELECT id FROM docs WHERE body @@ to_tsquery('word7') ORDER BY id",
    "SELECT id, owner FROM docs WHERE body @@ to_tsquery('word7 & common') ORDER BY id",
    "SELECT id FROM docs WHERE body @@ to_tsquery('word7 <-> common') ORDER BY id",
    "SELECT id, ts_rank(words, to_tsquery('word7')) AS rank FROM docs \
     WHERE words @@ to_tsquery('word7') ORDER BY rank DESC LIMIT 9",
    "SELECT id FROM docs WHERE data @> '{\"k\": 7}'::JSONB ORDER BY id",
    "SELECT owner FROM docs",
    "SELECT DISTINCT owner FROM docs",
    "SELECT COUNT(*) FROM docs",
    "SELECT COUNT(*), MAX(id), SUM(owner) FROM docs",
    "SELECT owner, COUNT(*) FROM docs WHERE id < 20 GROUP BY owner ORDER BY owner",
    "SELECT id FROM docs d WHERE id < 40 AND EXISTS \
     (SELECT 1 FROM docs e WHERE e.id = d.owner AND e.owner = 1) ORDER BY id",
    "SELECT id, (SELECT COUNT(*) FROM docs e WHERE e.owner = d.id) FROM docs d WHERE id < 10",
    "SELECT d.id, e.body FROM docs d JOIN docs e ON e.id = d.owner WHERE d.id = 7",
    "SELECT d.id FROM LATERAL (SELECT id FROM docs WHERE owner = 9) AS d ORDER BY d.id",
];

/// The rows of a query, and how many entries its scans read.
fn measured(db: &Database, conn: &Connection<'_>, sql: &str) -> (Vec<String>, u64) {
    let scans = db.measure_scans();
    let rows = shown(conn, sql);
    (rows, scans.rows_scanned())
}

#[test]
fn a_query_reads_as_much_in_a_transaction_as_on_a_snapshot() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in QUERIES {
        // The statement after a transaction may read the catalog again.
        conn.query("SELECT 1 FROM docs WHERE id = 0").unwrap();
        let on_snapshot = measured(&db, &conn, sql);
        conn.execute("BEGIN").unwrap();
        let in_transaction = measured(&db, &conn, sql);
        conn.execute("ROLLBACK").unwrap();
        assert_eq!(in_transaction, on_snapshot, "{sql}");
    }
}

#[test]
fn a_query_sees_what_its_transaction_wrote() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let answers = || Vec::from_iter(QUERIES.iter().map(|sql| shown(&conn, sql)));
    let before = answers();
    for sql in [
        "BEGIN",
        &format!(
            "INSERT INTO docs VALUES {}, {}",
            document(500, 1000, 7),
            document(501, 1000, 8)
        ),
        "UPDATE docs SET owner = 9, body = 'word7 common', words = to_tsvector('word7 common'), \
         data = '{\"k\": 7}' WHERE id = 300",
        "UPDATE docs SET body = 'nothing', words = to_tsvector('nothing'), data = '{}' \
         WHERE id = 107",
        "DELETE FROM docs WHERE id = 7",
        &format!(
            "INSERT INTO docs VALUES {} ON CONFLICT (id) DO UPDATE SET owner = excluded.owner, \
             body = excluded.body, words = excluded.words, data = excluded.data",
            document(9, 1, 7)
        ),
    ] {
        conn.execute(sql).unwrap();
    }
    let in_transaction = answers();
    conn.execute("COMMIT").unwrap();
    let committed = answers();
    for (at, sql) in QUERIES.iter().enumerate() {
        assert_eq!(in_transaction[at], committed[at], "{sql}");
        assert_ne!(in_transaction[at], before[at], "{sql}");
    }
}

#[test]
fn a_prepared_query_reads_what_its_transaction_left() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let prepared = Vec::from_iter(QUERIES.iter().map(|sql| conn.prepare(sql).unwrap()));
    for end in ["ROLLBACK", "COMMIT"] {
        for change in [
            "BEGIN",
            "UPDATE docs SET owner = owner + 1 WHERE id < 50",
            "ALTER TABLE docs ADD COLUMN kind TEXT DEFAULT 'plain'",
            "DELETE FROM docs WHERE id = 7",
            end,
        ] {
            conn.execute(change).unwrap();
            for (sql, statement) in QUERIES.iter().zip(&prepared) {
                let answer = statement.query_collect(&[]).unwrap();
                let interpreted = conn.query(&format!("{INTERPRETED}{sql}")).unwrap();
                assert_eq!(answer.rows, interpreted.rows, "{change}: {sql}");
            }
        }
    }
}

#[test]
fn explain_names_the_index_that_a_search_uses() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for condition in [
        "body @@ to_tsquery('word7')",
        "words @@ to_tsquery('word7')",
        "data @> '{\"k\": 7}'::JSONB",
    ] {
        let sql = format!("EXPLAIN SELECT id, owner FROM docs WHERE {condition}");
        let plan = ["SEARCH TABLE docs USING INVERTED INDEX of 400 rows"];
        assert_eq!(shown(&conn, &sql), plan, "{sql}");
    }
}
