//! A column keeps its collation through whatever shows it: views, derived tables and CTEs.

use crate::answers::{database, shown};
use citadel_sql::Connection;

/// `name` holds 'a', 'A' and 'b' under the keys 1 to 3, and folds case.
const SETUP: &[&str] = &[
    "CREATE TABLE n (id INTEGER NOT NULL PRIMARY KEY, name TEXT COLLATE NOCASE)",
    "INSERT INTO n VALUES (1, 'a'), (2, 'A'), (3, 'b')",
    "CREATE VIEW merged AS SELECT id, name FROM n",
    "CREATE VIEW whole AS SELECT * FROM n",
    "CREATE VIEW page AS SELECT id, name FROM n LIMIT 9",
    "CREATE VIEW renamed (id, name) AS SELECT n.id AS x, n.name AS y FROM n",
    "CREATE VIEW nested AS SELECT * FROM page",
    "CREATE VIEW joined AS SELECT n.id, m.name FROM n JOIN merged AS m ON m.id = n.id",
    "CREATE VIEW united AS SELECT * FROM page UNION ALL SELECT id, name FROM n WHERE id > 3",
    "CREATE VIEW defined AS WITH c AS (SELECT * FROM page) SELECT id, name FROM c",
    "CREATE MATERIALIZED VIEW stored AS SELECT id, name FROM page",
];

const SOURCES: [&str; 12] = [
    "n",
    "merged",
    "whole",
    "page",
    "renamed",
    "nested",
    "joined",
    "united",
    "defined",
    "stored",
    "(SELECT * FROM page)",
    "(SELECT id, name FROM (SELECT * FROM joined) AS i)",
];

/// Each reads `$`, one of the sources above.
const QUERIES: [(&str, &str); 8] = [
    ("SELECT id FROM $ AS s WHERE name = 'B'", "3"),
    (
        "SELECT s.id FROM $ AS s JOIN (SELECT 'B' AS x) AS d ON s.name = d.x",
        "3",
    ),
    ("SELECT COUNT(DISTINCT name) FROM $ AS s", "2"),
    ("SELECT 'B' IN (SELECT name FROM $ AS s)", "TRUE"),
    (
        "SELECT COUNT(*) FROM (SELECT DISTINCT name FROM $ AS s) AS d",
        "2",
    ),
    (
        "SELECT COUNT(*) FROM (SELECT name FROM $ AS s UNION SELECT name FROM $ AS s) AS d",
        "2",
    ),
    (
        "SELECT id FROM (SELECT * FROM $ AS s) AS d WHERE name = 'B'",
        "3",
    ),
    (
        "WITH c AS (SELECT * FROM $ AS s LIMIT 9) SELECT id FROM c WHERE name = 'B'",
        "3",
    ),
];

fn setup(conn: &Connection<'_>) {
    for sql in SETUP {
        conn.execute(sql).unwrap();
    }
}

#[test]
fn a_shown_column_compares_as_the_column_behind_it() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for begin in ["BEGIN READ ONLY", "BEGIN"] {
        conn.execute(begin).unwrap();
        for source in SOURCES {
            for (query, expected) in QUERIES {
                let sql = query.replace('$', source);
                assert_eq!(shown(&conn, &sql), [expected], "{begin}: {sql}");
            }
        }
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn a_source_without_collations_leaves_those_of_the_others() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for from in [
        "json_array_elements_text(CAST('[1, 2, 3]' AS JSON)) AS e \
         JOIN n ON n.id = CAST(e.value AS INTEGER)",
        "JSON_TABLE(CAST('[1, 2, 3]' AS JSON), '$[*]' COLUMNS (x INT PATH '$')) AS j \
         JOIN n ON n.id = j.x",
        "information_schema.tables AS t JOIN n ON t.table_name = 'n'",
        "n JOIN information_schema.tables AS t ON t.table_name = 'n'",
    ] {
        let sql = format!("SELECT COUNT(*) FROM (SELECT n.name FROM {from} UNION SELECT 'B') AS d");
        assert_eq!(shown(&conn, &sql), ["2"], "{sql}");
    }
}
