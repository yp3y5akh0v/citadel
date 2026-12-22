//! A page in index order, with and without a condition on another column.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ReadBudget, SqlError, Value};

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
fn a_tie_on_the_index_prefix_prefers_the_requested_order() {
    let by_rank = "CREATE INDEX by_rank ON items (grp, rank)";
    let by_id = "CREATE INDEX by_id ON items (grp, id)";
    for indexes in [[by_rank, by_id], [by_id, by_rank]] {
        let db = items(&indexes);
        let conn = Connection::open(&db).unwrap();
        for (sql, expected, entries, index) in [
            (
                "SELECT id, rank FROM items WHERE grp = 0 ORDER BY id DESC LIMIT 3 OFFSET 1",
                rows(&[[594, 58], [591, 37], [588, 16]]),
                4,
                "by_id",
            ),
            (
                "SELECT id, rank FROM items WHERE grp = 0 ORDER BY rank, id LIMIT 3",
                rows(&[[0, 0], [300, 0], [243, 1]]),
                3,
                "by_rank",
            ),
            (
                "SELECT id, rank FROM items WHERE grp = 0 AND rank = 0 ORDER BY id LIMIT 2",
                rows(&[[0, 0], [300, 0]]),
                2,
                "by_rank",
            ),
        ] {
            assert_eq!(read(&db, sql), (expected, entries), "{sql}");
            let plan = conn.query(&format!("EXPLAIN {sql}")).unwrap();
            let text = format!("{:?}", plan.rows);
            assert!(
                text.contains(&format!("USING INDEX {index}")),
                "{sql} {text}"
            );
        }
    }
}

#[test]
fn a_filtered_page_can_fill_from_the_first_entries_in_either_order() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    // Each rank has two rows in group 1. The offset consumes the first rank.
    for (order, first, next) in [("ASC", 1, 2), ("DESC", 98, 97)] {
        let expected = rows(&[[first, 1], [first, 1], [next, 1], [next, 1]]);
        for filter in ["grp = 1", "grp BETWEEN 1 AND 1"] {
            let sql = format!(
                "SELECT rank, grp FROM items WHERE {filter} ORDER BY rank {order} LIMIT 4 OFFSET 2"
            );
            let (seen, entries) = read(&db, &sql);
            assert_eq!(seen, expected, "{sql}");
            assert!((6..=30).contains(&entries), "{sql}: {entries}");
        }
    }
}

#[test]
fn an_incomplete_filtered_page_falls_back_without_counting_a_hit_twice() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    let conn = Connection::open(&db).unwrap();
    conn.execute("UPDATE items SET spare = 7 WHERE id IN (0, 14)")
        .unwrap();
    // One match at rank 0, one at rank 98. In either order the first batch
    // sees only one of them. The table scan has to find both.
    for (order, first, last) in [("ASC", 0, 14), ("DESC", 14, 0)] {
        let sql = format!("SELECT id FROM items WHERE spare = 7 ORDER BY rank {order} LIMIT 2");
        let (seen, entries) = read(&db, &sql);
        assert_eq!(seen, rows(&[[first], [last]]), "{sql}");
        assert!((601..=630).contains(&entries), "{sql}: {entries}");
        assert_eq!(read(&db, &format!("{sql} OFFSET 1")).0, rows(&[[last]]));
    }
    // A page larger than the entire allowance cannot fill. Skip the attempt.
    let sql = "SELECT id FROM items WHERE spare = 8 ORDER BY rank LIMIT 1 OFFSET 30";
    assert_eq!(read(&db, sql), (vec![], 600));
}

#[test]
fn a_filtered_page_prefers_an_index_holding_the_filter_as_well() {
    let db = items(&[
        "CREATE INDEX items_rank ON items (rank)",
        "CREATE INDEX items_rank_grp ON items (rank, grp)",
    ]);
    let conn = Connection::open(&db).unwrap();
    let sql = "SELECT rank FROM items WHERE grp = 1 ORDER BY rank LIMIT 2";
    let plan = conn.query(&format!("EXPLAIN {sql}")).unwrap();
    let text = format!("{:?}", plan.rows);
    assert!(text.contains("USING INDEX items_rank_grp"), "{text}");
    assert!(text.contains("COVERING"), "{text}");
    // The third and fourth entries are the two matches. No row fits the budget.
    assert_eq!(read(&db, sql), (rows(&[[0], [0]]), 4));
    let page = conn
        .query_params_bounded(sql, &[], &ReadBudget::new(1, 1))
        .unwrap();
    assert_eq!(page.rows, rows(&[[0], [0]]));
}

#[test]
fn a_filtered_page_does_not_spend_a_byte_budget_on_speculation() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        let conn = Connection::open(&db).unwrap();
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        let sql = "SELECT rank FROM items WHERE grp = 9 ORDER BY rank LIMIT 2";
        let budget = ReadBudget::new(1024, 100_000);
        let scans = db.measure_scans();
        assert!(conn
            .query_params_bounded(sql, &[], &budget)
            .unwrap()
            .rows
            .is_empty());
        assert_eq!(scans.rows_scanned(), 600, "{begin:?}");
        let exact = ReadBudget::new(1024, 100_000 - budget.remaining());
        assert!(conn
            .query_params_bounded(sql, &[], &exact)
            .unwrap()
            .rows
            .is_empty());
        assert_eq!(exact.remaining(), 0);
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn a_filtered_page_preserves_arithmetic_errors_outside_the_page() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    let conn = Connection::open(&db).unwrap();
    conn.execute("UPDATE items SET grp = 9223372036854775807 WHERE id = 57")
        .unwrap();
    let sql = "SELECT rank FROM items WHERE grp + 1 > 0 ORDER BY rank LIMIT 1";
    assert!(matches!(conn.query(sql), Err(SqlError::IntegerOverflow)));
}

#[test]
fn a_filtered_page_observes_bindings_writes_and_snapshot_boundaries() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    let conn = Connection::open(&db).unwrap();
    let statement = conn
        .prepare("SELECT rank FROM items WHERE grp = $1 ORDER BY rank LIMIT $2")
        .unwrap();
    let check = |group, rank| {
        let page = statement
            .query_collect(&[Value::Integer(group), Value::Integer(1)])
            .unwrap();
        assert_eq!(page.rows, rows(&[[rank]]));
    };
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO items VALUES (610, 1, -2, NULL)")
        .unwrap();
    check(1, -2);
    check(2, 0);
    conn.execute("SAVEPOINT s").unwrap();
    conn.execute("UPDATE items SET grp = 2, rank = -5 WHERE id = 610")
        .unwrap();
    check(1, 0);
    check(2, -5);
    conn.execute("ROLLBACK TO s").unwrap();
    check(1, -2);
    conn.execute("ROLLBACK").unwrap();
    conn.execute("BEGIN READ ONLY").unwrap();
    check(1, 0);
    let other = Connection::open(&db).unwrap();
    other
        .execute("INSERT INTO items VALUES (620, 1, -1, NULL)")
        .unwrap();
    check(1, 0);
    conn.execute("ROLLBACK").unwrap();
    check(1, -1);
}

#[test]
fn a_filtered_page_rejects_incompatible_null_order_and_partial_indexes() {
    let db = items(&[
        "CREATE INDEX items_tail ON items (rank) WHERE rank > 20",
        "CREATE INDEX items_spare ON items (spare)",
    ]);
    let conn = Connection::open(&db).unwrap();
    conn.execute("UPDATE items SET spare = 9 WHERE id = 1")
        .unwrap();
    for (order, value) in [("spare NULLS LAST", 9), ("rank", 0)] {
        let column = order.split_whitespace().next().unwrap();
        let sql = format!("SELECT {column} FROM items WHERE grp = 1 ORDER BY {order} LIMIT 1");
        assert_eq!(read(&db, &sql), (rows(&[[value]]), 600));
    }
}

#[test]
fn explain_gives_both_paths_for_a_filtered_page() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    let conn = Connection::open(&db).unwrap();
    let plan = conn
        .query("EXPLAIN SELECT rank FROM items WHERE grp = 1 ORDER BY rank LIMIT 2")
        .unwrap();
    let text = format!("{:?}", plan.rows);
    assert!(text.contains("USING INDEX items_rank"), "{text}");
    assert!(text.contains("TOPK SCAN"), "{text}");
    assert!(!text.contains("COVERING"), "{text}");
}

#[test]
fn an_empty_table_page_neither_visits_nor_charges_the_first_row() {
    let db = items(&["CREATE INDEX items_rank ON items (rank)"]);
    for tail in [
        "LIMIT 0",
        "WHERE grp = 1 LIMIT -1 OFFSET 90",
        "WHERE rank > 1 ORDER BY grp, id LIMIT 0",
        "ORDER BY grp, rank DESC LIMIT 0",
    ] {
        let sql = format!("SELECT id FROM items {tail}");
        assert_eq!(read(&db, &sql), (vec![], 0), "{sql}");
        let conn = Connection::open(&db).unwrap();
        let result = conn
            .query_params_bounded(&sql, &[], &ReadBudget::new(0, 0))
            .unwrap();
        assert!(result.rows.is_empty());
        assert_eq!(result.columns, ["id"]);
    }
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
    assert_eq!(read(&db, few), (ranks_without_spare(30), 30));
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
