//! A page ordered by the column an index scan reads in order takes its rows from the index
//! in that order and stops at its limit.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ReadBudget, Value};

/// How many rows `items` holds.
const ROWS: i64 = 600;

/// The id of the row whose rank is `rank`: ranks are `id * 7 % 600`, and 343 undoes the 7.
fn id_of(rank: i64) -> i64 {
    rank * 343 % ROWS
}

/// `items` with ids 0 to 599, each in the group `rank % 3` with the rank `id * 7 % 600`,
/// under the index `index` makes. A `sparse` table has no rank where the rank divides by 50.
/// No row sets `spare` and no index holds it: a page that tests it reads rows of the table.
fn database(index: &str, sparse: bool) -> citadel::Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"index-order-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE items \
         (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, rank INTEGER, spare INTEGER)",
        index,
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for id in 0..ROWS {
        let rank = id * 7 % ROWS;
        let stored = if sparse && rank % 50 == 0 {
            Value::Null
        } else {
            Value::Integer(rank)
        };
        conn.execute_params(
            "INSERT INTO items (id, grp, rank) VALUES ($1, $2, $3)",
            &[Value::Integer(id), Value::Integer(rank % 3), stored],
        )
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    db
}

/// Asserts `SELECT id FROM items WHERE <page>` answers the ids of `ranks` in their order
/// and reads `scanned` rows, plain and prepared, outside a transaction, in a read-only one
/// and in a writing one.
fn assert_page(
    db: &citadel::Database,
    page: &str,
    ranks: impl IntoIterator<Item = i64>,
    scanned: u64,
) {
    let expected: Vec<Vec<Value>> = ranks
        .into_iter()
        .map(|rank| vec![Value::Integer(id_of(rank))])
        .collect();
    let sql = format!("SELECT id FROM items WHERE {page}");
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        for prepared in [false, true] {
            let conn = Connection::open(db).unwrap();
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            let statement = prepared.then(|| conn.prepare(&sql).unwrap());
            let measurement = db.measure_scans();
            let rows = match &statement {
                Some(statement) => statement.query_collect(&[]).unwrap().rows,
                None => conn.query(&sql).unwrap().rows,
            };
            assert_eq!(rows, expected, "{page}, {begin:?}, prepared={prepared}");
            assert_eq!(
                measurement.rows_scanned(),
                scanned,
                "{page}, {begin:?}, prepared={prepared}"
            );
            drop(measurement);
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
        }
    }
}

#[test]
fn a_bounded_page_fetches_no_more_unique_entries_than_the_page_can_need() {
    let db = database("CREATE UNIQUE INDEX by_rank ON items (rank)", false);
    let conn = Connection::open(&db).unwrap();
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        for (direction, wider) in [("ASC", "rank >= 20"), ("DESC", "rank <= 22")] {
            // Both ranges start with the same three entries. The unique
            // index stores each row key as a value, and grp needs the row.
            let page = |condition: &str| {
                format!(
                "SELECT id, grp FROM items WHERE {condition} ORDER BY rank {direction} LIMIT 2 OFFSET 1"
            )
            };
            let budget = ReadBudget::new(1024, 1024);
            let expected = conn
                .query_params_bounded(&page("rank BETWEEN 20 AND 22"), &[], &budget)
                .unwrap();
            assert_eq!(expected.rows.len(), 2);
            let used = 1024 - budget.remaining();
            let exact = ReadBudget::new(1024, used);
            let rows = conn
                .query_params_bounded(&page(wider), &[], &exact)
                .unwrap();
            assert_eq!(rows.rows, expected.rows, "{begin:?} {direction}");
            assert_eq!(exact.remaining(), 0);
            assert!(conn
                .query_params_bounded(&page(wider), &[], &ReadBudget::new(1024, used - 1))
                .is_err());
        }
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn a_range_larger_than_two_batches_visits_each_entry_once_in_both_directions() {
    let db = database("CREATE UNIQUE INDEX items_rank ON items (rank)", false);
    // The row key changes width inside this range and is kept in the value
    // of the unique index. The spare column forces a fetch of the row.
    assert_page(
        &db,
        "rank >= 0 AND spare IS NULL ORDER BY rank LIMIT 600",
        0..ROWS,
        ROWS as u64,
    );
    assert_page(
        &db,
        "rank >= 0 AND spare IS NULL ORDER BY rank DESC LIMIT 600",
        (0..ROWS).rev(),
        ROWS as u64,
    );
    assert_page(
        &db,
        "rank >= 0 AND spare IS NULL ORDER BY rank",
        0..ROWS,
        ROWS as u64,
    );
}

#[test]
fn a_page_in_the_order_of_an_index_range_reads_one_batch_of_its_entries() {
    let db = database("CREATE INDEX items_rank ON items (rank)", false);
    assert_page(
        &db,
        "rank >= 100 AND spare IS NULL ORDER BY rank LIMIT 8",
        100..108,
        8,
    );
    assert_page(
        &db,
        "rank < 500 AND spare IS NULL ORDER BY rank DESC LIMIT 8",
        (492..500).rev(),
        8,
    );
    // The offset counts toward the page. Five entries of the ten suffice.
    assert_page(
        &db,
        "rank > 100 AND rank <= 110 AND spare IS NULL ORDER BY rank DESC LIMIT 3 OFFSET 2",
        (106..=108).rev(),
        5,
    );
    // The rest of a condition is tested on the rows the entries name, in their order.
    assert_page(
        &db,
        "rank >= 100 AND grp = 1 ORDER BY rank LIMIT 8",
        (100..122).step_by(3),
        22,
    );
}

/// Four of the first twelve rows pass. The next batch takes 24 entries
/// to supply the remaining eight, without repeating an entry.
#[test]
fn a_page_its_first_batch_does_not_fill_reads_on_from_where_the_batch_ended() {
    let db = database("CREATE INDEX items_rank ON items (rank)", false);
    // Neither direction reads the last entry of the first batch twice.
    assert_page(
        &db,
        "rank >= 100 AND grp = 1 ORDER BY rank LIMIT 12",
        (100..134).step_by(3),
        36,
    );
    // Backward, it ends before that entry.
    assert_page(
        &db,
        "rank < 500 AND grp = 1 ORDER BY rank DESC LIMIT 12",
        (466..=499).rev().step_by(3),
        36,
    );
}

#[test]
fn a_page_in_the_order_of_the_column_after_an_index_equality_reads_one_batch() {
    let db = database("CREATE INDEX items_grp_rank ON items (grp, rank)", false);
    assert_page(
        &db,
        "grp = 1 AND spare IS NULL ORDER BY rank LIMIT 8",
        (1..23).step_by(3),
        8,
    );
    assert_page(
        &db,
        "grp = 1 AND rank > 100 AND spare IS NULL ORDER BY rank DESC LIMIT 8",
        (577..=598).rev().step_by(3),
        8,
    );
}

/// The entries of an index hold its columns and the key: a page that reads nothing else and
/// takes them forward reads the entries of its rows and no more.
#[test]
fn a_forward_page_of_columns_its_index_holds_reads_only_its_own_entries() {
    let ranked = database("CREATE INDEX items_rank ON items (rank)", false);
    assert_page(&ranked, "rank >= 100 ORDER BY rank LIMIT 0", [], 0);
    assert_page(&ranked, "rank >= 100 ORDER BY rank LIMIT 8", 100..108, 8);
    assert_page(
        &ranked,
        "rank >= 100 ORDER BY rank LIMIT 3 OFFSET 2",
        102..105,
        5,
    );
    // The rest of a condition is tested on the entries: seven hold four even ids.
    assert_page(
        &ranked,
        "rank >= 100 AND id % 2 = 0 ORDER BY rank LIMIT 4",
        (100..108).step_by(2),
        7,
    );
    let grouped = database("CREATE INDEX items_grp_rank ON items (grp, rank)", false);
    assert_page(
        &grouped,
        "grp = 1 ORDER BY rank LIMIT 8",
        (1..23).step_by(3),
        8,
    );
    // With no order asked, the entries of one group come in the order of their ids.
    let by_group = database("CREATE INDEX items_grp ON items (grp)", false);
    assert_page(&by_group, "grp = 1 LIMIT 5", (7..92).step_by(21), 5);
    // Start after the four NULL ranks and end before rank 21.
    let sparse = database("CREATE INDEX items_grp_rank ON items (grp, rank)", true);
    assert_page(
        &sparse,
        "grp = 0 AND rank < 20 ORDER BY rank LIMIT 10",
        (3..20).step_by(3),
        6,
    );
}

/// Backward, such a page reads the entries of its rows from the end of its range down.
#[test]
fn a_backward_page_of_columns_its_index_holds_reads_only_its_own_entries() {
    let ranked = database("CREATE INDEX items_rank ON items (rank)", false);
    assert_page(
        &ranked,
        "rank < 500 ORDER BY rank DESC LIMIT 0 OFFSET 50",
        [],
        0,
    );
    assert_page(
        &ranked,
        "rank < 500 ORDER BY rank DESC LIMIT 8",
        (492..500).rev(),
        8,
    );
    assert_page(
        &ranked,
        "rank > 100 AND rank <= 110 ORDER BY rank DESC LIMIT 3 OFFSET 2",
        (106..=108).rev(),
        5,
    );
    // A page longer than its range still reads only the range.
    assert_page(
        &ranked,
        "rank > 100 AND rank <= 110 ORDER BY rank DESC LIMIT 20",
        (101..=110).rev(),
        10,
    );
    // The rest of a condition is tested on the entries: eight hold four even ids.
    assert_page(
        &ranked,
        "rank < 500 AND id % 2 = 0 ORDER BY rank DESC LIMIT 4",
        (492..=498).rev().step_by(2),
        8,
    );
    let grouped = database("CREATE INDEX items_grp_rank ON items (grp, rank)", false);
    assert_page(
        &grouped,
        "grp = 1 AND rank > 100 ORDER BY rank DESC LIMIT 8",
        (577..=598).rev().step_by(3),
        8,
    );
    // The backward read stops before the first NULL rank.
    let sparse = database("CREATE INDEX items_grp_rank ON items (grp, rank)", true);
    assert_page(
        &sparse,
        "grp = 0 AND rank < 20 ORDER BY rank DESC LIMIT 10",
        (3..=18).rev().step_by(3),
        6,
    );
}

#[test]
fn an_index_gives_no_order_to_a_page_sorted_by_another_column() {
    let db = database("CREATE INDEX items_rank ON items (rank)", false);
    // The 100 rows of the range are read whole and sorted by their ids.
    let mut ids: Vec<i64> = (500..ROWS).map(id_of).collect();
    ids.sort_unstable();
    let first: Vec<i64> = ids[..8].iter().map(|&id| id * 7 % ROWS).collect();
    assert_page(&db, "rank >= 500 ORDER BY id LIMIT 8", first, 100);
    // Nor does the table to a page sorted by a column outside its key: every row is read.
    assert_page(
        &db,
        "grp + 0 = 1 ORDER BY rank LIMIT 8",
        (1..23).step_by(3),
        600,
    );
    // The entries of one group come in id order, so all 200 have to be read.
    let grouped = database("CREATE INDEX items_grp ON items (grp)", false);
    assert_page(
        &grouped,
        "grp = 1 ORDER BY rank LIMIT 8",
        (1..23).step_by(3),
        200,
    );
}

/// The rows `sql` answers and the rows it reads.
fn read(db: &citadel::Database, sql: &str) -> (Vec<Vec<Value>>, u64) {
    let conn = Connection::open(db).unwrap();
    let measurement = db.measure_scans();
    let rows = conn.query(sql).unwrap().rows;
    (rows, measurement.rows_scanned())
}

#[test]
fn a_key_of_two_columns_orders_a_page_by_its_second_under_one_value_of_its_first() {
    let db = DatabaseBuilder::new("")
        .passphrase(b"index-order-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE pairs (a INTEGER, b INTEGER, PRIMARY KEY (a, b))")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for n in 0..100 {
        let (a, b) = (n / 10, n % 10);
        conn.execute(&format!("INSERT INTO pairs VALUES ({a}, {b})"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    let pair = |a: i64, b: i64| vec![Value::Integer(a), Value::Integer(b)];

    let last_of_three = "SELECT a, b FROM pairs WHERE a = 3 ORDER BY b DESC LIMIT 2";
    assert_eq!(read(&db, last_of_three), (vec![pair(3, 9), pair(3, 8)], 2));
    // Across the values of the first column the second comes in no order.
    let least_seconds = "SELECT a, b FROM pairs WHERE a + b = 9 ORDER BY b LIMIT 3";
    assert_eq!(
        read(&db, least_seconds),
        (vec![pair(9, 0), pair(8, 1), pair(7, 2)], 100)
    );
}

#[test]
fn an_index_in_another_collation_gives_no_order_to_a_binary_column() {
    let db = DatabaseBuilder::new("")
        .passphrase(b"index-order-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE words (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, word TEXT NOT NULL)",
        "CREATE INDEX words_folded ON words (grp, word COLLATE NOCASE)",
        "INSERT INTO words VALUES (1, 1, 'a'), (2, 1, 'B'), (3, 1, 'c')",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);
    // The index puts `a` first, the column's own order `B`.
    let first_word = "SELECT word FROM words WHERE grp = 1 ORDER BY word LIMIT 1";
    let (rows, _) = read(&db, first_word);
    assert_eq!(rows, [[Value::Text("B".into())]]);
}

#[test]
fn a_page_takes_index_order_only_where_the_index_puts_its_nulls() {
    let db = database("CREATE INDEX items_grp_rank ON items (grp, rank)", true);
    // Group 0 holds the ranks 3, 6, ..., 597 and four rows without one (where the rank
    // would divide by 50), which sort first in the index.
    let conn = Connection::open(&db).unwrap();
    fn ranked(ranks: &[i64]) -> Vec<Value> {
        ranks.iter().map(|&rank| Value::Integer(rank)).collect()
    }
    /// The four rows without a rank, then `ranks`.
    fn nulls_then(ranks: &[i64]) -> Vec<Value> {
        let mut rows = vec![Value::Null; 4];
        rows.extend(ranked(ranks));
        rows
    }
    // An order, the ranks its page answers and the rows it reads. Where the index puts the
    // NULLs as the order does (first ascending, last descending, which is also where an
    // order puts them unless it says otherwise): the entries of the page itself, which
    // hold all it reads. Otherwise all 200 entries in the group are read.
    let pages = [
        ("rank LIMIT 6", nulls_then(&[3, 6]), 6),
        ("rank NULLS FIRST LIMIT 5", nulls_then(&[3]), 5),
        ("rank DESC LIMIT 3", ranked(&[597, 594, 591]), 3),
        ("rank DESC NULLS LAST LIMIT 3", ranked(&[597, 594, 591]), 3),
        ("rank NULLS LAST LIMIT 3", ranked(&[3, 6, 9]), 200),
        ("rank DESC NULLS FIRST LIMIT 5", nulls_then(&[597]), 200),
    ];
    for (order, expected, scanned) in pages {
        let sql = format!("SELECT rank FROM items WHERE grp = 0 ORDER BY {order}");
        let measurement = db.measure_scans();
        let found: Vec<Value> = conn
            .query(&sql)
            .unwrap()
            .rows
            .into_iter()
            .map(|mut row| row.remove(0))
            .collect();
        assert_eq!(found, expected, "{order}");
        assert_eq!(measurement.rows_scanned(), scanned, "{order}");
    }
}
