//! A page ordered by several columns stops at its limit when its plan reads its rows in the
//! order of those columns in turn.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, Value};

/// A database that holds what `create` makes and the rows of `inserts`.
fn database(create: &[&str], inserts: impl Iterator<Item = String>) -> citadel::Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"order-list-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in create.iter().chain(&["BEGIN"]) {
        conn.execute(sql).unwrap();
    }
    for sql in inserts {
        conn.execute(&sql).unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    db
}

/// `pairs`: the hundred rows whose key `(a, b)` takes each `a` and each `b` from 0 to 9,
/// with `n` their place in key order.
fn pairs() -> citadel::Database {
    database(
        &["CREATE TABLE pairs (a INTEGER, b INTEGER, n INTEGER NOT NULL, PRIMARY KEY (a, b))"],
        (0..100).map(|n| format!("INSERT INTO pairs VALUES ({}, {}, {n})", n / 10, n % 10)),
    )
}

/// `items` with ids 0 to 599, each in the group `id % 3` with the rank `id * 7 % 100`, so
/// six ids share a rank, under the index `index` makes. No row sets `spare` and no index
/// holds it: a page that tests it reads rows of the table.
fn items(index: &str) -> citadel::Database {
    database(
        &[
            "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, \
             rank INTEGER NOT NULL, spare INTEGER)",
            index,
        ],
        (0..600).map(|id| {
            let (grp, rank) = (id % 3, id * 7 % 100);
            format!("INSERT INTO items (id, grp, rank) VALUES ({id}, {grp}, {rank})")
        }),
    )
}

/// The rows `sql` answers and the rows it reads: the same plain and prepared, outside a
/// transaction, in a read-only one and in a writing one.
fn read(db: &citadel::Database, sql: &str) -> (Vec<Vec<Value>>, u64) {
    let mut reads = Vec::new();
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        for prepared in [false, true] {
            let conn = Connection::open(db).unwrap();
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            let statement = prepared.then(|| conn.prepare(sql).unwrap());
            let measurement = db.measure_scans();
            let rows = match &statement {
                Some(statement) => statement.query_collect(&[]).unwrap().rows,
                None => conn.query(sql).unwrap().rows,
            };
            reads.push((rows, measurement.rows_scanned()));
            drop(measurement);
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
        }
    }
    let read = reads.pop().unwrap();
    for other in &reads {
        assert_eq!(*other, read, "{sql}");
    }
    read
}

/// Rows of integers.
fn rows<const WIDTH: usize>(rows: &[[i64; WIDTH]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| row.iter().map(|&value| Value::Integer(value)).collect())
        .collect()
}

#[test]
fn the_next_column_breaks_a_tie_between_positive_and_negative_zero() {
    // A key puts -0.0 before +0.0. SQL compares them equal, so the id decides.
    for (ddl, filter) in [
        (
            &["CREATE TABLE scores (id INTEGER NOT NULL, score REAL PRIMARY KEY)"][..],
            "",
        ),
        (
            &[
                "CREATE TABLE scores (id INTEGER PRIMARY KEY, score REAL NOT NULL)",
                "CREATE INDEX scores_by_score ON scores (score)",
            ][..],
            " WHERE score >= 0",
        ),
    ] {
        let db = database(ddl, std::iter::empty());
        let conn = Connection::open(&db).unwrap();
        for (id, score) in [(1, 0.0), (2, -0.0)] {
            conn.execute_params(
                "INSERT INTO scores VALUES ($1, $2)",
                &[Value::Integer(id), Value::Real(score)],
            )
            .unwrap();
        }
        drop(conn);
        for (order, winner) in [("score, id", 1), ("score DESC, id DESC", 2)] {
            let sql = format!("SELECT id FROM scores{filter} ORDER BY {order} LIMIT 1");
            assert_eq!(read(&db, &sql).0, rows(&[[winner]]), "{sql}");
        }
    }
}

#[test]
fn a_page_in_the_order_of_its_whole_key_reads_only_its_own_rows() {
    let db = pairs();
    let first = [[0, 0], [0, 1], [0, 2]];
    let third = [[3, 0], [3, 1]];
    let pages: [(&str, &[[i64; 2]], u64); 6] = [
        ("ORDER BY a, b LIMIT 3", &first, 3),
        (
            "ORDER BY a DESC, b DESC LIMIT 3",
            &[[9, 9], [9, 8], [9, 7]],
            3,
        ),
        ("WHERE a >= 3 ORDER BY a, b LIMIT 2", &third, 2),
        // A column held to one value sorts nothing, wherever the order names it.
        ("WHERE a = 3 ORDER BY a, b LIMIT 2", &third, 2),
        ("WHERE a = 3 ORDER BY b, a LIMIT 2", &third, 2),
        // No two rows share a key, so what an order names after the whole key decides
        // nothing.
        ("ORDER BY a, b, n DESC LIMIT 3", &first, 3),
    ];
    for (page, expected, scanned) in pages {
        let sql = format!("SELECT a, b FROM pairs {page}");
        assert_eq!(read(&db, &sql), (rows(expected), scanned), "{page}");
    }
}

#[test]
fn a_page_in_another_order_than_its_key_reads_every_row() {
    let db = pairs();
    let pages: [(&str, [[i64; 2]; 3]); 4] = [
        ("ORDER BY b, a LIMIT 3", [[0, 0], [1, 0], [2, 0]]),
        ("ORDER BY a, b DESC LIMIT 3", [[0, 9], [0, 8], [0, 7]]),
        ("ORDER BY a DESC, b LIMIT 3", [[9, 0], [9, 1], [9, 2]]),
        // `n` grows with `b` under one `a`, but it is no column of the key.
        ("ORDER BY a, n LIMIT 3", [[0, 0], [0, 1], [0, 2]]),
    ];
    for (page, expected) in pages {
        let sql = format!("SELECT a, b FROM pairs {page}");
        assert_eq!(read(&db, &sql), (rows(&expected), 100), "{page}");
    }
}

#[test]
fn a_page_in_the_order_of_an_index_column_and_then_the_key_reads_only_its_own_entries() {
    let db = items("CREATE INDEX items_rank ON items (rank)");
    // The ids 30, 130, .. 530 have the rank 10, and 73, 173, .. the rank 11.
    let next = [
        [30, 10],
        [130, 10],
        [230, 10],
        [330, 10],
        [430, 10],
        [530, 10],
        [73, 11],
        [173, 11],
    ];
    // The ids 27, 127, .. 527 have the rank 89, and 84, 184, .. 584 the rank 88.
    let last = [
        [527, 89],
        [427, 89],
        [327, 89],
        [227, 89],
        [127, 89],
        [27, 89],
        [584, 88],
        [484, 88],
    ];
    let pages: [(&str, &[[i64; 2]], u64); 5] = [
        ("rank >= 10 ORDER BY rank, id LIMIT 8", &next, 8),
        // A page that tests a column outside the index takes a batch of entries for its
        // rows.
        (
            "rank >= 10 AND spare IS NULL ORDER BY rank, id LIMIT 8",
            &next,
            32,
        ),
        ("rank < 90 ORDER BY rank DESC, id DESC LIMIT 8", &last, 8),
        // The entries of one rank come in the order of the key.
        ("rank = 10 ORDER BY rank, id LIMIT 3", &next[..3], 3),
        // Against the key's order within a rank, the 90 ranks of the range are read whole.
        (
            "rank >= 10 ORDER BY rank, id DESC LIMIT 3",
            &[[530, 10], [430, 10], [330, 10]],
            540,
        ),
    ];
    for (page, expected, scanned) in pages {
        let sql = format!("SELECT id, rank FROM items WHERE {page}");
        assert_eq!(read(&db, &sql), (rows(expected), scanned), "{page}");
    }
}

#[test]
fn an_order_that_wants_the_nulls_of_a_later_column_last_is_given_by_no_read() {
    let db = database(
        &[
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, rank INTEGER)",
            "CREATE INDEX notes_grp_rank ON notes (grp, rank)",
        ],
        [
            "(1, 1, NULL)",
            "(2, 1, 5)",
            "(3, 1, 7)",
            "(4, 2, NULL)",
            "(5, 2, 1)",
        ]
        .into_iter()
        .map(|note| format!("INSERT INTO notes VALUES {note}")),
    );
    // The index puts the note without a rank first in its group, where an ascending order
    // wants it unless it says otherwise.
    let pages: [(&str, [i64; 2], u64); 2] = [
        ("ORDER BY grp, rank LIMIT 2", [1, 2], 2),
        ("ORDER BY grp, rank NULLS LAST LIMIT 2", [2, 3], 5),
    ];
    for (page, ids, scanned) in pages {
        let sql = format!("SELECT id FROM notes WHERE grp >= 1 {page}");
        let expected = rows(&ids.map(|id| [id]));
        assert_eq!(read(&db, &sql), (expected, scanned), "{page}");
    }
}

#[test]
fn a_page_in_the_order_of_two_index_columns_reads_only_its_own_entries() {
    let db = items("CREATE INDEX items_grp_rank ON items (grp, rank)");
    // In group 1 the ids 100 and 400 have the rank 0, and 43 and 343 the rank 1.
    let first = rows(&[[100, 1, 0], [400, 1, 0], [43, 1, 1], [343, 1, 1]]);
    for condition in ["grp >= 1", "grp = 1"] {
        let sql =
            format!("SELECT id, grp, rank FROM items WHERE {condition} ORDER BY grp, rank LIMIT 4");
        assert_eq!(read(&db, &sql), (first.clone(), 4), "{condition}");
    }
}
