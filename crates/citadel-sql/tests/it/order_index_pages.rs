//! A page whose statement has no condition is read in the order of an index that gives the
//! page's order, where that costs less than a read of the table.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, Value};

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"order-index-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// `items` with ids 0 to 599, each in the group `id % 3` with the rank `id * 7 % 100`, so
/// six ids share a rank, under the indexes `indexes` make. No row sets `spare` and no
/// index holds it.
fn items(indexes: &[&str]) -> citadel::Database {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let table = "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, \
                 rank INTEGER NOT NULL, spare INTEGER)";
    for sql in [table].iter().chain(indexes).chain(&["BEGIN"]) {
        conn.execute(sql).unwrap();
    }
    for id in 0..600 {
        let (grp, rank) = (id % 3, id * 7 % 100);
        conn.execute(&format!(
            "INSERT INTO items (id, grp, rank) VALUES ({id}, {grp}, {rank})"
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    db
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

/// The first `count` ranks in order, each with no `spare`: six rows share a rank.
fn ranks_without_spare(count: i64) -> Vec<Vec<Value>> {
    (0..count)
        .map(|at| vec![Value::Integer(at / 6), Value::Null])
        .collect()
}

#[test]
fn a_zero_limit_reads_no_entries_even_with_an_offset() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    for page in [
        "ORDER BY rank LIMIT 0",
        "ORDER BY rank DESC LIMIT 0 OFFSET 100",
        "ORDER BY rank LIMIT -1 OFFSET 3",
    ] {
        let sql = format!("SELECT id, rank FROM items {page}");
        assert_eq!(read(&db, &sql), (vec![], 0), "{sql}");
    }
}

#[test]
fn a_page_in_the_order_of_an_index_reads_only_its_own_entries_under_no_condition() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    // The ids 0, 100, .. 500 have the rank 0, and 43, 143, .. the rank 1.
    let first = [
        [0, 0],
        [100, 0],
        [200, 0],
        [300, 0],
        [400, 0],
        [500, 0],
        [43, 1],
        [143, 1],
    ];
    // The ids 57, 157, .. 557 have the rank 99, and 14, 114, .. 514 the rank 98.
    let last = [
        [557, 99],
        [457, 99],
        [357, 99],
        [257, 99],
        [157, 99],
        [57, 99],
        [514, 98],
        [414, 98],
    ];
    let pages: [(&str, &[[i64; 2]], u64); 4] = [
        ("ORDER BY rank LIMIT 8", &first, 8),
        ("ORDER BY rank, id LIMIT 8", &first, 8),
        ("ORDER BY rank DESC LIMIT 8", &last, 8),
        ("ORDER BY rank LIMIT 2 OFFSET 6", &first[6..], 8),
    ];
    for (page, expected, scanned) in pages {
        let sql = format!("SELECT id, rank FROM items {page}");
        assert_eq!(read(&db, &sql), (rows(expected), scanned), "{page}");
    }
}

#[test]
fn a_page_with_a_column_outside_its_order_index_fetches_its_rows_while_they_are_few() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    // A row fetched by its key costs what twenty cost a read of the table: a page of up to
    // a twentieth of the 600 rows takes them through the index, in one batch of entries.
    let few = "SELECT rank, spare FROM items ORDER BY rank LIMIT 30";
    assert_eq!(read(&db, few), (ranks_without_spare(30), 32));
    // A longer page is cut from a read of the whole table.
    let many = "SELECT rank, spare FROM items ORDER BY rank LIMIT 31";
    assert_eq!(read(&db, many), (ranks_without_spare(31), 600));
}

#[test]
fn of_the_indexes_that_give_a_page_its_order_one_that_holds_its_columns_serves_it() {
    let db = items(&[
        "CREATE INDEX items_rank ON items (rank)",
        "CREATE INDEX items_rank_grp ON items (rank, grp)",
    ]);
    // The six ids of the rank 0 are 0, 100, .. 500, in the groups 0, 1, 2, 0, 1, 2: the
    // second index puts them in the order of their groups.
    let page = "SELECT rank, grp FROM items ORDER BY rank LIMIT 6";
    let groups = rows(&[[0, 0], [0, 0], [0, 1], [0, 1], [0, 2], [0, 2]]);
    assert_eq!(read(&db, page), (groups, 6));
}

#[test]
fn an_index_gives_a_page_no_order_it_does_not_read_every_row_in() {
    // An index of some rows only, one whose first column is another, and one whose entries
    // an expression sorts before the column.
    for index in [
        "CREATE INDEX items_rank ON items (rank) WHERE grp = 1",
        "CREATE INDEX items_grp_rank ON items (grp, rank)",
        "CREATE INDEX items_back_rank ON items ((0 - rank), rank)",
    ] {
        let db = items(&[index]);
        let page = "SELECT rank, spare FROM items ORDER BY rank LIMIT 8";
        assert_eq!(read(&db, page), (ranks_without_spare(8), 600), "{index}");
    }
}

#[test]
fn an_index_of_the_words_of_a_column_gives_a_page_no_order() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
        "CREATE INDEX notes_body ON notes USING fts (body)",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for id in 0..60 {
        conn.execute(&format!("INSERT INTO notes VALUES ({id}, 'note {id:02}')"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    // A page of two rows is short enough for an index over the sixty to serve it.
    let page = "SELECT body FROM notes ORDER BY body LIMIT 2";
    let first = ["note 00", "note 01"].map(|body| vec![Value::Text(body.into())]);
    assert_eq!(read(&db, page), (first.to_vec(), 60));
}

#[test]
fn the_table_gives_the_order_of_its_key_whatever_index_begins_with_it() {
    let db = items(&["CREATE INDEX items_id_rank ON items (id, rank)"]);
    let page = "SELECT id, spare FROM items ORDER BY id LIMIT 8";
    let first: Vec<Vec<Value>> = (0..8)
        .map(|id| vec![Value::Integer(id), Value::Null])
        .collect();
    assert_eq!(read(&db, page), (first, 8));
}

#[test]
fn explain_names_the_index_a_page_takes_its_order_from() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    let conn = Connection::open(&db).unwrap();
    // A page, whether it names the index, and whether it reads the index alone.
    for (page, ordered, covering) in [
        (
            "SELECT id, rank FROM items ORDER BY rank LIMIT 8",
            true,
            true,
        ),
        (
            "SELECT rank, spare FROM items ORDER BY rank LIMIT 30",
            true,
            false,
        ),
        (
            "SELECT rank, spare FROM items ORDER BY rank LIMIT 31",
            false,
            false,
        ),
    ] {
        let plan = conn.query(&format!("EXPLAIN {page}")).unwrap();
        let text = format!("{:?}", plan.rows);
        assert_eq!(
            text.contains("USING INDEX items_rank"),
            ordered,
            "{page}: {text}"
        );
        assert_eq!(text.contains("COVERING"), covering, "{page}: {text}");
        assert_eq!(text.contains("TOPK SCAN"), !ordered, "{page}: {text}");
    }
}
