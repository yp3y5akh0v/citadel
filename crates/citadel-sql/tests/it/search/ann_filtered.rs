//! Filtered ANN: `WHERE col = v / IN (...)` pushed into the PRISM cell filter,
//! plus recheck of non-pushable predicates, validated against brute-force truth.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult, Value};

fn create_db(dir: &std::path::Path) -> citadel::Database {
    DatabaseBuilder::new(dir.join("test.db"))
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap()
}

fn open_db(dir: &std::path::Path) -> citadel::Database {
    DatabaseBuilder::new(dir.join("test.db"))
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .open()
        .unwrap()
}

const DIM: usize = 8;

/// Deterministic pseudo-random vector for row `i`.
fn vec_for(i: u64) -> Vec<f32> {
    (0..DIM)
        .map(|d| {
            let x = (i.wrapping_mul(2654435761).wrapping_add(d as u64 * 40503) % 1000) as f32;
            x / 1000.0
        })
        .collect()
}

fn vec_literal(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| format!("{x}")).collect();
    format!("'[{}]'::VECTOR({})", parts.join(", "), DIM)
}

fn l2(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| (x - y).powi(2)).sum()
}

struct Row {
    id: u64,
    category: i64,
    score: f64,
    v: Vec<f32>,
}

/// Build a table `t(id, category, score, v)` with `n` rows across `cats`
/// categories and an ANN index whose filter column is `category`.
fn seed(conn: &Connection<'_>, n: u64, cats: i64) -> Vec<Row> {
    conn.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, category INTEGER, score REAL, v VECTOR(8))",
    )
    .unwrap();
    let mut rows = Vec::new();
    for i in 1..=n {
        let category = (i as i64) % cats;
        let score = (i as f64 % 10.0) / 10.0;
        let v = vec_for(i);
        conn.execute(&format!(
            "INSERT INTO t VALUES ({i}, {category}, {score}, {})",
            vec_literal(&v)
        ))
        .unwrap();
        rows.push(Row {
            id: i,
            category,
            score,
            v,
        });
    }
    conn.execute("CREATE INDEX ix_v ON t USING ann (v) WITH (metric = 'l2', filters = 'category')")
        .unwrap();
    rows
}

fn query_ids(conn: &Connection<'_>, sql: &str) -> Vec<i64> {
    match conn.execute(sql).unwrap() {
        ExecutionResult::Query(qr) => qr
            .rows
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i,
                other => panic!("expected Integer id, got {other:?}"),
            })
            .collect(),
        _ => panic!("expected query result"),
    }
}

#[test]
fn filtered_eq_returns_only_matching_category() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let rows = seed(&conn, 300, 5);
    let q = vec_for(7);

    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category = 2 ORDER BY v <-> {} LIMIT 10",
            vec_literal(&q)
        ),
    );
    assert!(!ids.is_empty());
    for id in &ids {
        let row = rows.iter().find(|r| r.id == *id as u64).unwrap();
        assert_eq!(row.category, 2, "row {id} is not category 2");
    }
}

#[test]
fn filtered_eq_nearest_matches_brute_force() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let rows = seed(&conn, 300, 5);
    let q = vec_for(123);

    // Brute-force nearest within category 3.
    let mut cat3: Vec<&Row> = rows.iter().filter(|r| r.category == 3).collect();
    cat3.sort_by(|a, b| l2(&a.v, &q).partial_cmp(&l2(&b.v, &q)).unwrap());
    let truth_nearest = cat3[0].id as i64;

    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category = 3 ORDER BY v <-> {} LIMIT 5",
            vec_literal(&q)
        ),
    );
    assert_eq!(ids[0], truth_nearest, "nearest in category 3 mismatch");
}

#[test]
fn filtered_in_list_restricts_to_set() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let rows = seed(&conn, 300, 6);
    let q = vec_for(50);

    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category IN (1, 4) ORDER BY v <-> {} LIMIT 15",
            vec_literal(&q)
        ),
    );
    assert!(!ids.is_empty());
    for id in &ids {
        let row = rows.iter().find(|r| r.id == *id as u64).unwrap();
        assert!(
            row.category == 1 || row.category == 4,
            "row {id} category {} not in (1,4)",
            row.category
        );
    }
}

#[test]
fn pushdown_plus_recheck_residual() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let rows = seed(&conn, 400, 5);
    let q = vec_for(9);

    // category = 1 pushes into PRISM; score > 0.5 is a recheck residual.
    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category = 1 AND score > 0.5 ORDER BY v <-> {} LIMIT 10",
            vec_literal(&q)
        ),
    );
    assert!(!ids.is_empty());
    for id in &ids {
        let row = rows.iter().find(|r| r.id == *id as u64).unwrap();
        assert_eq!(row.category, 1, "row {id} not category 1");
        assert!(row.score > 0.5, "row {id} score {} not > 0.5", row.score);
    }
}

#[test]
fn absent_filter_value_returns_empty() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let _ = seed(&conn, 100, 5);
    let q = vec_for(1);

    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category = 999 ORDER BY v <-> {} LIMIT 10",
            vec_literal(&q)
        ),
    );
    assert!(ids.is_empty(), "category 999 should match no rows");
}

#[test]
fn non_pushable_predicate_still_correct_via_exact_scan() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let rows = seed(&conn, 200, 5);
    let q = vec_for(11);

    // score is not a filter column, so the ANN plan declines to the exact scan.
    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE score > 0.8 ORDER BY v <-> {} LIMIT 10",
            vec_literal(&q)
        ),
    );
    assert!(!ids.is_empty());
    for id in &ids {
        let row = rows.iter().find(|r| r.id == *id as u64).unwrap();
        assert!(row.score > 0.8, "row {id} score {} not > 0.8", row.score);
    }
}

#[test]
fn filtered_recall_matches_brute_force() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let rows = seed(&conn, 500, 4);

    let k = 10;
    let mut total_recall = 0.0_f64;
    let trials = 10;
    for t in 0..trials {
        let q = vec_for(1000 + t);
        // Brute-force top-k within category 0.
        let mut cat0: Vec<&Row> = rows.iter().filter(|r| r.category == 0).collect();
        cat0.sort_by(|a, b| l2(&a.v, &q).partial_cmp(&l2(&b.v, &q)).unwrap());
        let truth: std::collections::HashSet<i64> =
            cat0.iter().take(k).map(|r| r.id as i64).collect();

        let ids = query_ids(
            &conn,
            &format!(
                "SELECT id FROM t WHERE category = 0 ORDER BY v <-> {} LIMIT {k}",
                vec_literal(&q)
            ),
        );
        let hits = ids.iter().filter(|id| truth.contains(id)).count();
        total_recall += hits as f64 / truth.len() as f64;
    }
    let mean = total_recall / trials as f64;
    assert!(mean >= 0.9, "filtered recall@{k} = {mean:.3} below 0.9");
}

#[test]
fn filtered_index_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let rows;
    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        rows = seed(&conn, 200, 5);
    }
    let db = open_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let q = vec_for(3);
    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category = 2 ORDER BY v <-> {} LIMIT 8",
            vec_literal(&q)
        ),
    );
    assert!(!ids.is_empty());
    for id in &ids {
        let row = rows.iter().find(|r| r.id == *id as u64).unwrap();
        assert_eq!(row.category, 2, "row {id} not category 2 after reopen");
    }
}

#[test]
fn filtered_eq_real_literal_on_integer_column_matches() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn, 300, 5);
    let q = vec_for(7);

    let int_ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category = 2 ORDER BY v <-> {} LIMIT 10",
            vec_literal(&q)
        ),
    );
    let real_ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category = 2.0 ORDER BY v <-> {} LIMIT 10",
            vec_literal(&q)
        ),
    );
    assert!(!int_ids.is_empty());
    assert_eq!(int_ids, real_ids, "category = 2.0 must match category = 2");
}

#[test]
fn filtered_eq_fractional_literal_matches_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn, 100, 5);
    let q = vec_for(7);

    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category = 1.5 ORDER BY v <-> {} LIMIT 10",
            vec_literal(&q)
        ),
    );
    assert!(ids.is_empty(), "no integer category equals 1.5");
}

#[test]
fn filtered_eq_null_returns_no_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn, 100, 5);
    // Rows whose category IS NULL must not be returned by `= NULL`.
    let v = vec_for(1001);
    conn.execute(&format!(
        "INSERT INTO t VALUES (1001, NULL, 0.5, {})",
        vec_literal(&v)
    ))
    .unwrap();
    let q = vec_for(7);

    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category = NULL ORDER BY v <-> {} LIMIT 10",
            vec_literal(&q)
        ),
    );
    assert!(ids.is_empty(), "category = NULL is never true in SQL");
}

#[test]
fn filtered_in_mixed_numeric_literals_matches_both_arms() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let rows = seed(&conn, 300, 5);
    let q = vec_for(50);

    // Brute-force top-20 across categories {1, 2}.
    let mut both: Vec<&Row> = rows
        .iter()
        .filter(|r| r.category == 1 || r.category == 2)
        .collect();
    both.sort_by(|a, b| l2(&a.v, &q).partial_cmp(&l2(&b.v, &q)).unwrap());
    let truth: Vec<i64> = both.iter().take(20).map(|r| r.id as i64).collect();

    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM t WHERE category IN (1, 2.0) ORDER BY v <-> {} LIMIT 20",
            vec_literal(&q)
        ),
    );
    assert_eq!(ids, truth, "IN (1, 2.0) must cover both categories");
}

#[test]
fn filtered_eq_nocase_text_matches_across_cases() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE s (id INTEGER PRIMARY KEY, tag TEXT COLLATE NOCASE, v VECTOR(8))")
        .unwrap();
    let tags = ["Foo", "foo", "FOO", "bar", "fOo", "BAR"];
    for i in 1..=60u64 {
        let v = vec_for(i);
        conn.execute(&format!(
            "INSERT INTO s VALUES ({i}, '{}', {})",
            tags[(i % 6) as usize],
            vec_literal(&v)
        ))
        .unwrap();
    }
    conn.execute("CREATE INDEX ix_sv ON s USING ann (v) WITH (metric = 'l2', filters = 'tag')")
        .unwrap();
    let q = vec_for(3);

    let ids = query_ids(
        &conn,
        &format!(
            "SELECT id FROM s WHERE tag = 'fOO' ORDER BY v <-> {} LIMIT 60",
            vec_literal(&q)
        ),
    );
    // Every Foo-cased row (40 of 60) matches under NOCASE; no bar row does.
    assert_eq!(ids.len(), 40, "NOCASE eq must match every casing of 'foo'");
    for id in &ids {
        assert_ne!(*id as u64 % 6, 3, "row {id} is 'bar'");
        assert_ne!(*id as u64 % 6, 5, "row {id} is 'BAR'");
    }
}

/// The rows with these values in turn, each with another vector, in an index that filters by
/// all of the columns.
#[test]
fn a_filter_selects_the_rows_that_the_comparison_selects() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, r REAL, b BOOLEAN, s TEXT, \
         c TEXT COLLATE NOCASE, j JSON, i INTERVAL, v VECTOR(8))",
    )
    .unwrap();
    for id in 0..60 {
        let at = id as usize % 4;
        let row = [
            ["1", "2", "3", "NULL"][at],
            ["0.0", "-0.0", "1.5", "2.0"][at],
            ["TRUE", "FALSE", "TRUE", "NULL"][at],
            ["'ash'", "'Ash'", "'elm'", "'2'"][at],
            ["'ash'", "'Ash'", "'elm'", "NULL"][at],
            ["'[1,2]'", "'[1, 2]'", "'2'", "NULL"][at],
            ["'1 month'", "'30 days'", "'31 days'", "NULL"][at],
        ];
        let vector = vec_literal(&vec_for(id));
        conn.execute(&format!(
            "INSERT INTO t VALUES ({id}, {}, {vector})",
            row.join(", ")
        ))
        .unwrap();
    }
    let conditions = [
        "n = '2'",
        "n = 2.0",
        "n = 2.5",
        "n = 'x'",
        "n IN (1, '3', NULL)",
        "n = ANY (ARRAY[1, '3', NULL])",
        "n <> ALL (ARRAY[1, '3'])",
        "n = ALL (ARRAY[1, 1.0])",
        "r = 0",
        "r = '1.5'",
        "b = 1",
        "b = 'no'",
        "s = 'ash'",
        "s = 'ash' COLLATE NOCASE",
        "s = 2",
        "c = 'ASH'",
        "j = CAST('[1, 2]' AS JSON)",
        "j = 2",
        "i = INTERVAL '30 days'",
    ];
    let selected = |condition: &str| {
        let mut ids = query_ids(&conn, &format!("SELECT id FROM t WHERE {condition}"));
        ids.sort_unstable();
        ids
    };
    let expected = conditions.map(selected);
    conn.execute(
        "CREATE INDEX t_v ON t USING ann (v) WITH (metric = 'l2', filters = 'n, r, b, s, c, j, i')",
    )
    .unwrap();
    let near = vec_literal(&vec_for(7));
    for (condition, expected) in conditions.iter().zip(expected) {
        let sql = format!("SELECT id FROM t WHERE {condition} ORDER BY v <-> {near} LIMIT 60");
        let mut found = query_ids(&conn, &sql);
        found.sort_unstable();
        assert_eq!(found, expected, "{condition}");
    }
}

#[test]
fn a_guarded_membership_filter_applies_to_index_and_tail_before_limit() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, category INTEGER NOT NULL, v VECTOR(8))")
        .unwrap();
    conn.execute("CREATE TABLE blocked (id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO blocked VALUES (1), (2), (3), (4), (5), (6), (101)")
        .unwrap();
    let insert = |id, distance: f32| {
        conn.execute(&format!(
            "INSERT INTO t VALUES ({id}, 7, {})",
            vec_literal(&[distance; DIM])
        ))
        .unwrap();
    };
    for id in 1..=100 {
        insert(id, id as f32);
    }
    conn.execute("CREATE INDEX ix ON t USING ann (v) WITH (metric = 'l2', filters = 'category')")
        .unwrap();
    let sql = format!(
        "SELECT id FROM t WHERE category IN (7, 8) AND id NOT IN (SELECT id FROM blocked) \
                       ORDER BY v <-> {} LIMIT 3",
        vec_literal(&[0.0; DIM])
    );
    assert_eq!(query_ids(&conn, &sql), [7, 8, 9]);
    assert!(conn.ann_cache_status("t", "v").unwrap().is_some());

    insert(101, 0.5);
    insert(102, 0.75);
    assert_eq!(query_ids(&conn, &sql), [102, 7, 8]);
    assert_eq!(query_ids(&conn, &format!("{sql} OFFSET 1")), [7, 8, 9]);
    // The array changes between executions. Both the indexed rows and
    // the tail must pass it and the deferred exclusion before ranking.
    let filtered = format!(
        "SELECT id FROM t WHERE category IN (7, 8) AND id = ANY ($1) \
         AND id NOT IN (SELECT id FROM blocked) ORDER BY v <-> {} LIMIT 3",
        vec_literal(&[0.0; DIM])
    );
    let statement = conn.prepare(&filtered).unwrap();
    for (ids, expected) in [
        (&[101, 102, 1, 8, 9][..], &[102, 8, 9][..]),
        (&[2, 7, 11][..], &[7, 11][..]),
    ] {
        let mut values: Vec<_> = ids.iter().copied().map(Value::Integer).collect();
        values.push(Value::Null);
        let rows = statement
            .query_collect(&[Value::Array(values.into())])
            .unwrap()
            .rows;
        let expected: Vec<_> = expected.iter().map(|&id| [Value::Integer(id)]).collect();
        assert_eq!(rows, expected);
    }
    conn.execute("DELETE FROM blocked WHERE id = 1").unwrap();
    assert_eq!(query_ids(&conn, &sql), [102, 1, 7]);
    conn.execute("INSERT INTO t VALUES (103, 7, NULL)").unwrap();
    assert_eq!(query_ids(&conn, &sql), [103, 102, 1]);
}

#[test]
fn a_guarded_membership_filter_runs_only_when_needed() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, category INTEGER NOT NULL, v VECTOR(8))")
        .unwrap();
    let v = vec_literal(&[1.0; DIM]);
    conn.execute(&format!("INSERT INTO t VALUES (1,7,{v})"))
        .unwrap();
    conn.execute("CREATE INDEX ix ON t USING ann (v) WITH (metric = 'l2', filters = 'category')")
        .unwrap();
    let sql = |guard| {
        format!(
        "SELECT id FROM t WHERE {guard} AND id IN (SELECT 1 / (id-1) FROM t) ORDER BY v <-> {v} LIMIT 1"
    )
    };
    assert!(query_ids(&conn, &sql("category = 8")).is_empty());
    assert!(conn.ann_cache_status("t", "v").unwrap().is_some());
    for guard in [
        "category = 7",
        "category IN (8, NULL)",
        "category = 7 AND NULL",
    ] {
        assert!(
            matches!(
                conn.execute(&sql(guard)),
                Err(citadel_sql::SqlError::DivisionByZero)
            ),
            "{guard}"
        );
    }
}

#[test]
fn a_vector_filter_preserves_errors_outside_the_matching_categories() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn, 60, 3);
    let v = vec_literal(&vec_for(1));
    for condition in [
        "4/category > 0 AND category = ANY (ARRAY[1])",
        "category = ANY (ARRAY[1, NULL]) AND 4/category > 0",
        "4/category > 0 AND category IN (1, 2)",
        "4/category > 0 AND category = 1",
    ] {
        let sql = format!("SELECT id FROM t WHERE {condition} ORDER BY v <-> {v} LIMIT 10");
        assert!(
            matches!(conn.query(&sql), Err(citadel_sql::SqlError::DivisionByZero)),
            "{sql}"
        );
    }
}

#[test]
fn a_null_filter_key_still_evaluates_the_residual_in_the_index_and_tail() {
    for tail in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        seed(&conn, 60, 3);
        let v = vec_literal(&vec_for(1));
        let sql = format!(
            "SELECT id FROM t WHERE category = ANY (ARRAY[1]) AND 100/(61-id)>0 \
             ORDER BY v <-> {v} LIMIT 2"
        );
        if tail {
            assert_eq!(query_ids(&conn, &sql).len(), 2);
            assert!(conn.ann_cache_status("t", "v").unwrap().is_some());
        }
        conn.execute(&format!("INSERT INTO t VALUES (61, NULL, 0.0, {v})"))
            .unwrap();
        assert!(
            matches!(conn.query(&sql), Err(citadel_sql::SqlError::DivisionByZero)),
            "tail={tail}"
        );
    }
}
