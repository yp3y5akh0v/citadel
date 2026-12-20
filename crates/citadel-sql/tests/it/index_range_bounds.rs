//! An index range reads the entries whose keys lie within its bounds, whatever the index
//! holds before them.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::parser::parse_sql_expr;
use citadel_sql::planner::{describe_plan, plan_select};
use citadel_sql::{Connection, ReadBudget, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"index-range-bounds")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

#[test]
fn a_unique_index_charges_only_the_entries_in_the_range() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE tags (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX by_name ON tags (name)")
        .unwrap();
    for (id, name) in [(1, "ab"), (2, "ab\0c"), (3, "ac")] {
        conn.execute_params(
            "INSERT INTO tags VALUES ($1, $2)",
            &[Value::Integer(id), Value::Text(name.into())],
        )
        .unwrap();
    }
    // An entry stores its small integer key in three bytes. The key of
    // "ab\0c" starts with all the bytes of "ab", but extends its last field.
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        for (page, expected) in [
            ("name = 'ab' ORDER BY name LIMIT 8", "ab"),
            ("name > 'ab' ORDER BY name LIMIT 1", "ab\0c"),
            ("name <= 'ab' ORDER BY name DESC LIMIT 1", "ab"),
            ("name = 'ab' ORDER BY name DESC LIMIT 1", "ab"),
            (
                "name > 'ab' AND name < 'ac' ORDER BY name DESC LIMIT 8",
                "ab\0c",
            ),
        ] {
            let sql = format!("SELECT name FROM tags WHERE {page}");
            let budget = ReadBudget::new(3, 3);
            let found = conn
                .query_params_bounded(&sql, &[], &budget)
                .unwrap_or_else(|err| panic!("{begin:?} {sql}: {err}"));
            assert_eq!(found.rows, [vec![Value::Text(expected.into())]], "{sql}");
            assert_eq!(budget.remaining(), 0, "{sql}");
            let short = ReadBudget::new(3, 2);
            assert!(
                conn.query_params_bounded(&sql, &[], &short).is_err(),
                "{sql}"
            );
        }
        let empty =
            "SELECT name FROM tags WHERE name > 'ab' AND name <= 'ab' ORDER BY name LIMIT 3";
        assert!(conn
            .query_params_bounded(empty, &[], &ReadBudget::new(0, 0))
            .unwrap()
            .rows
            .is_empty());
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

/// Creates `readings` with an index on `level` and stores `levels` under the ids 0, 1, ..;
/// a `None` is stored as NULL.
fn readings(conn: &Connection<'_>, index: &str, levels: &[Option<f64>]) {
    conn.execute("CREATE TABLE readings (id INTEGER PRIMARY KEY, level REAL, note TEXT)")
        .unwrap();
    conn.execute(index).unwrap();
    for (id, level) in levels.iter().enumerate() {
        let row = [
            Value::Integer(id as i64),
            level.map_or(Value::Null, Value::Real),
        ];
        conn.execute_params("INSERT INTO readings VALUES ($1, $2, 'read')", &row)
            .unwrap();
    }
}

/// The ids of the rows `condition` selects, read from the table's rows.
fn ids(conn: &Connection<'_>, condition: &str) -> Vec<i64> {
    let sql = format!("SELECT id, note FROM readings WHERE {condition}");
    let mut ids: Vec<i64> = conn
        .query(&sql)
        .unwrap()
        .rows
        .iter()
        .map(|row| match row[0] {
            Value::Integer(id) => id,
            ref other => panic!("{sql}: {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// The levels `condition` selects, read from the index alone.
fn levels(conn: &Connection<'_>, condition: &str) -> Vec<Value> {
    let sql = format!("SELECT level FROM readings WHERE {condition}");
    let rows = conn.query(&sql).unwrap().rows;
    rows.into_iter().map(|mut row| row.remove(0)).collect()
}

/// The numbers among `levels`, in order.
fn numbers(levels: Vec<Value>) -> Vec<f64> {
    let mut numbers: Vec<f64> = levels
        .into_iter()
        .filter_map(|level| match level {
            Value::Real(real) if !real.is_nan() => Some(real),
            _ => None,
        })
        .collect();
    numbers.sort_by(f64::total_cmp);
    numbers
}

#[test]
fn an_index_range_finds_the_numbers_under_its_bound_past_a_nan() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    // Arithmetic gives the NaN with the sign bit set, whose key sorts before every number.
    let stored = [Some(-1.5), Some(0.5), Some(2.5), Some(-f64::NAN)];
    const NAN_ROW: i64 = 3;
    for index in [
        "CREATE INDEX readings_level ON readings (level)",
        "CREATE UNIQUE INDEX readings_level ON readings (level)",
    ] {
        readings(&conn, index, &stored);
        for (condition, found, under) in [
            ("level < 1.0", [0, 1], [-1.5, 0.5]),
            ("level <= 0.5", [0, 1], [-1.5, 0.5]),
            ("level < 3.0 AND level > -1.5", [1, 2], [0.5, 2.5]),
        ] {
            // Whether the NaN itself passes a bound is another question than this one.
            let mut numbered = ids(&conn, condition);
            numbered.retain(|&id| id != NAN_ROW);
            assert_eq!(numbered, found, "{index}: {condition}");
            assert_eq!(
                numbers(levels(&conn, condition)),
                under,
                "{index}: {condition}"
            );
        }
        conn.execute("DROP TABLE readings").unwrap();
    }
}

#[test]
fn real_index_queries_match_the_filter_on_both_signs_of_nan() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let stored = [
        Some(-f64::NAN),
        Some(f64::NEG_INFINITY),
        Some(-1.0),
        Some(0.0),
        Some(1.0),
        Some(f64::INFINITY),
        Some(f64::NAN),
        None,
    ];
    for index in [
        "CREATE INDEX by_note ON readings(note)",
        "CREATE INDEX by_level ON readings(level)",
        "CREATE UNIQUE INDEX by_level ON readings(level)",
    ] {
        readings(&conn, index, &stored);
        // SQL's existing numeric order ties NaNs with any number. A strict
        // comparison rejects either sign. An inclusive one accepts both.
        for (predicate, expected) in [
            ("level < 0", vec![1, 2]),
            ("level > 0", vec![4, 5]),
            ("level <= 0", vec![0, 1, 2, 3, 6]),
            ("level >= 0", vec![0, 3, 4, 5, 6]),
            ("level BETWEEN -1.0 AND 1.0", vec![0, 2, 3, 4, 6]),
            ("level >= 1 AND level <= -1", vec![0, 6]),
            ("level > -1 AND level <= 1", vec![3, 4]),
        ] {
            assert_eq!(ids(&conn, predicate), expected, "{index}: {predicate}");
            let sql = format!("SELECT id FROM readings WHERE {predicate}");
            let mut rows = conn.prepare(&sql).unwrap().query_collect(&[]).unwrap().rows;
            rows.sort();
            let wanted: Vec<_> = expected
                .iter()
                .map(|&id| vec![Value::Integer(id)])
                .collect();
            assert_eq!(rows, wanted, "{index}: {sql}");
            let count = format!("SELECT COUNT(*) FROM readings WHERE {predicate}");
            assert_eq!(
                conn.query(&count).unwrap().rows,
                vec![vec![Value::Integer(expected.len() as i64)]],
                "{index}: {count}"
            );
        }
        conn.execute("DROP TABLE readings").unwrap();
    }
}

#[test]
fn an_index_range_with_an_upper_bound_gives_no_row_whose_column_is_null() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    readings(
        &conn,
        "CREATE INDEX readings_level ON readings (level)",
        &[Some(1.0), None, Some(2.0), None, Some(3.0)],
    );
    let reals =
        |values: &[f64]| -> Vec<Value> { values.iter().copied().map(Value::Real).collect() };
    for (condition, found, under) in [
        ("level < 3.0", vec![0, 2], reals(&[1.0, 2.0])),
        ("level <= 3.0", vec![0, 2, 4], reals(&[1.0, 2.0, 3.0])),
        ("level < 3.0 AND level >= 2.0", vec![2], reals(&[2.0])),
        ("level > 1.0", vec![2, 4], reals(&[2.0, 3.0])),
    ] {
        assert_eq!(ids(&conn, condition), found, "{condition}");
        let mut read = levels(&conn, condition);
        read.sort();
        assert_eq!(read, under, "{condition}");
        assert_eq!(
            conn.query(&format!("SELECT COUNT(*) FROM readings WHERE {condition}"))
                .unwrap()
                .rows,
            vec![vec![Value::Integer(found.len() as i64)]],
            "{condition}"
        );
    }
}

/// Creates `items` with the ids 0 to 999 (`grp` is an id's hundreds digit, `val` its last
/// two digits, `word` a text of `val`) and the indexes `indexes` name.
fn items(conn: &Connection<'_>, indexes: &[&str]) {
    conn.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, val INTEGER, \
         word TEXT)",
    )
    .unwrap();
    for index in indexes {
        conn.execute(index).unwrap();
    }
    conn.execute("BEGIN").unwrap();
    let insert = conn
        .prepare("INSERT INTO items VALUES ($1, $2, $3, $4)")
        .unwrap();
    for id in 0..1_000 {
        let val = id % 100;
        let row = [
            Value::Integer(id),
            Value::Integer(id / 100),
            Value::Integer(val),
            Value::Text(format!("w{val:02}").into()),
        ];
        insert.execute(&row).unwrap();
    }
    conn.execute("COMMIT").unwrap();
}

/// What `SELECT id FROM items WHERE {condition}` answers and how many rows it reads: alone,
/// in a read transaction and in a write transaction, each plain and prepared.
fn item_reads(db: &Database, condition: &str) -> Vec<(Vec<Vec<Value>>, u64)> {
    let sql = format!("SELECT id FROM items WHERE {condition}");
    let mut reads = Vec::new();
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
            reads.push((rows, measurement.rows_scanned()));
            drop(measurement);
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
        }
    }
    reads
}

/// How `items` is read under `condition`.
fn item_plan(conn: &Connection<'_>, condition: &str) -> String {
    let schema = conn.table_schema("items").unwrap();
    let predicate = Some(parse_sql_expr(condition).unwrap());
    describe_plan(&plan_select(&schema, &predicate), &schema)
}

#[test]
fn a_projection_from_a_base_row_preserves_the_range_and_the_rest_of_the_filter() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE parts (id INTEGER PRIMARY KEY, grp INTEGER, rank INTEGER, label TEXT)",
    )
    .unwrap();
    conn.execute("CREATE INDEX by_rank ON parts (grp, rank)")
        .unwrap();
    conn.execute(
        "INSERT INTO parts VALUES (1, 1, 4, 'd'), (2, 2, 3, 'c'), (3, 1, 3, 'C'), (4, 1, NULL, 'N')",
    ).unwrap();
    // Rows stored before the column was added get its default at decode time.
    conn.execute("ALTER TABLE parts ADD COLUMN price INTEGER DEFAULT 7")
        .unwrap();
    conn.execute("INSERT INTO parts VALUES (5, 1, 2, 'B', 9)")
        .unwrap();
    for (rest, labels) in [
        ("", vec!["B", "C", "d"]),
        (" AND label <> 'C'", vec!["B", "d"]),
        (" AND price = 7", vec!["C", "d"]),
        (" AND rank = 2", vec!["B"]),
    ] {
        let sql = format!(
            "SELECT price, label, price, rank + 1 FROM parts \
             WHERE grp = 1 AND rank BETWEEN $1 AND $1 + 2{rest}"
        );
        let bound = [Value::Integer(2)];
        let page = conn.prepare(&sql).unwrap().query_collect(&bound).unwrap();
        let expected: Vec<_> = labels
            .into_iter()
            .map(|label| {
                let (price, rank) = match label {
                    "B" => (9, 2),
                    "C" => (7, 3),
                    _ => (7, 4),
                };
                vec![
                    Value::Integer(price),
                    Value::Text(label.into()),
                    Value::Integer(price),
                    Value::Integer(rank + 1),
                ]
            })
            .collect();
        assert_eq!(page.rows, expected, "{sql}");
    }
}

#[test]
fn a_base_row_from_a_real_range_still_has_to_pass_a_strict_bound() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    readings(
        &conn,
        "CREATE INDEX readings_level ON readings (level)",
        &[Some(-f64::NAN), Some(0.0), Some(f64::NAN)],
    );
    assert_eq!(ids(&conn, "level < 1.0"), [1]);
    assert_eq!(ids(&conn, "level > -1.0"), [1]);
}

#[test]
fn a_between_plans_and_reads_as_its_two_comparisons() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    // An index that took the bounds of another column than its own would come first.
    items(
        &conn,
        &[
            "CREATE INDEX items_grp_id ON items (grp, id)",
            "CREATE INDEX items_grp_val ON items (grp, val)",
            "CREATE INDEX items_val ON items (val)",
            "CREATE INDEX items_word ON items (word)",
        ],
    );
    // A BETWEEN, the comparisons it stands for, and the plan of both.
    for (between, comparisons, plan) in [
        (
            "val BETWEEN 30 AND 32",
            "val >= 30 AND val <= 32",
            "USING INDEX items_val (val >= ?, val <= ?)",
        ),
        (
            "grp = 3 AND val BETWEEN 30 AND 32",
            "grp = 3 AND val >= 30 AND val <= 32",
            "USING INDEX items_grp_val (grp = ?, val >= ?, val <= ?)",
        ),
        (
            "val BETWEEN 30 AND 32 AND word <> 'w31'",
            "val >= 30 AND val <= 32 AND word <> 'w31'",
            "USING INDEX items_val (val >= ?, val <= ?)",
        ),
        (
            "val BETWEEN 30 AND 40 AND val BETWEEN 35 AND 50",
            "val >= 30 AND val <= 40 AND val >= 35 AND val <= 50",
            "USING INDEX items_val (val >= ?, val <= ?, val >= ?, val <= ?)",
        ),
        (
            "val BETWEEN 5 AND 1",
            "val >= 5 AND val <= 1",
            "USING INDEX items_val (val >= ?, val <= ?)",
        ),
        (
            "word BETWEEN 'w30' AND 'w32'",
            "word >= 'w30' AND word <= 'w32'",
            "USING INDEX items_word (word >= ?, word <= ?)",
        ),
        // Bounds on the key that an index of a group and the key narrows.
        (
            "grp = 3 AND id BETWEEN 310 AND 320",
            "grp = 3 AND id >= 310 AND id <= 320",
            "USING INDEX items_grp_id (grp = ?, id >= ?, id <= ?)",
        ),
        // The key alone, and a negated BETWEEN, which is no range.
        (
            "id BETWEEN 310 AND 320",
            "id >= 310 AND id <= 320",
            "USING PRIMARY KEY RANGE (id >= 310, id <= 320)",
        ),
        ("val NOT BETWEEN 1 AND 98", "val < 1 OR val > 98", ""),
    ] {
        assert_eq!(item_plan(&conn, between), plan, "{between}");
        assert_eq!(item_plan(&conn, comparisons), plan, "{comparisons}");
        assert_eq!(
            item_reads(&db, between),
            item_reads(&db, comparisons),
            "{between}"
        );
    }
}

#[test]
fn a_between_shows_a_partial_index_that_its_column_is_not_null() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    items(
        &conn,
        &["CREATE INDEX items_grp_set ON items (grp) WHERE val IS NOT NULL"],
    );
    conn.execute("UPDATE items SET val = NULL WHERE id = 331")
        .unwrap();
    for (condition, ids) in [
        ("grp = 3 AND val BETWEEN 30 AND 32", [330, 332]),
        ("grp = 3 AND val NOT BETWEEN 1 AND 98", [300, 399]),
    ] {
        assert_eq!(
            item_plan(&conn, condition),
            "USING INDEX items_grp_set (grp = ?)",
            "{condition}"
        );
        let rows: Vec<Vec<Value>> = ids.iter().map(|&id| vec![Value::Integer(id)]).collect();
        for (read, _) in item_reads(&db, condition) {
            assert_eq!(read, rows, "{condition}");
        }
    }
}

#[test]
fn a_count_over_a_between_is_answered_from_the_index_alone() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, val INTEGER, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX notes_val ON notes (val)")
        .unwrap();
    // Reading any of these rows would exceed the budget below.
    for id in 1..=5 {
        conn.execute_params(
            "INSERT INTO notes VALUES ($1, $1, $2)",
            &[Value::Integer(id), Value::Text("x".repeat(32_768).into())],
        )
        .unwrap();
    }
    for condition in ["val >= $1 AND val <= $2", "val BETWEEN $1 AND $2"] {
        let counted = conn
            .query_params_bounded(
                &format!("SELECT COUNT(*) FROM notes WHERE {condition}"),
                &[Value::Integer(2), Value::Integer(4)],
                &ReadBudget::new(128, 128),
            )
            .unwrap();
        assert_eq!(counted.rows, vec![vec![Value::Integer(3)]], "{condition}");
    }
}
