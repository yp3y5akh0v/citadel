//! Selecting a few owners should read only their items. The answers must
//! agree with those for the same owners in a query that selects everyone.

use crate::answers::database;
use citadel_sql::{Connection, Value};

const ITEMS: i64 = 10_000;

/// Every fifth owner has no items. The next has ten, others have five.
fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE owners (id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE, wanted INTEGER)",
        "CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER, code TEXT COLLATE NOCASE, \
         amount INTEGER)",
        "CREATE INDEX items_owner ON items (owner)",
        "CREATE INDEX items_code ON items (code, amount)",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    let owners = conn
        .prepare("INSERT INTO owners VALUES ($1, $2, $3)")
        .unwrap();
    for id in 0..ITEMS / 5 {
        let code = if id % 2 == 0 { "code" } else { "CODE" };
        let wanted = id % 9 * 10;
        owners
            .execute(&[
                Value::Integer(id),
                Value::Text(format!("{code} {id}").into()),
                Value::Integer(wanted),
            ])
            .unwrap();
    }
    let items = conn
        .prepare("INSERT INTO items VALUES ($1, $2, $3, $4)")
        .unwrap();
    for id in 0..ITEMS {
        let owner = id / 5;
        let owner = if owner % 5 == 0 { owner + 1 } else { owner };
        let amount = if id % 11 == 0 {
            Value::Null
        } else {
            Value::Integer(id % 13 * 10)
        };
        items
            .execute(&[
                Value::Integer(id),
                Value::Integer(owner),
                Value::Text(format!("Code {owner}").into()),
                amount,
            ])
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
}

/// What a row `o` of `owners` gives beside its id, and the condition that it passes.
const QUERIES: &[(&str, &str)] = &[
    ("1", "EXISTS (SELECT 1 FROM items i WHERE i.owner = o.id)"),
    (
        "1",
        "NOT EXISTS (SELECT 1 FROM items i WHERE i.owner = o.id)",
    ),
    (
        "1",
        "EXISTS (SELECT 1 FROM items i WHERE i.owner = o.id AND i.amount > o.wanted)",
    ),
    (
        "1",
        "EXISTS (SELECT 1 FROM items i WHERE i.code = o.code AND i.amount = o.wanted)",
    ),
    (
        "1",
        "o.wanted IN (SELECT i.amount FROM items i WHERE i.owner = o.id)",
    ),
    (
        "1",
        "o.wanted NOT IN (SELECT i.amount FROM items i WHERE i.owner = o.id)",
    ),
    (
        "1",
        "o.wanted < (SELECT SUM(i.amount) FROM items i WHERE i.owner = o.id)",
    ),
    (
        "(SELECT SUM(i.amount) FROM items i WHERE i.owner = o.id)",
        "o.wanted > 10",
    ),
    (
        "COALESCE((SELECT SUM(i.amount) FROM items i WHERE i.code = o.code), -1)",
        "TRUE",
    ),
    (
        "(SELECT COUNT(*) FROM items i WHERE i.code = o.code)",
        "o.wanted > 10",
    ),
    (
        "(SELECT MAX(i.amount) FROM items i WHERE i.owner = o.id)",
        "EXISTS (SELECT 1 FROM items i WHERE i.code = o.code AND i.amount > 50)",
    ),
];

#[test]
fn selective_correlations_read_only_the_keys_they_need() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (column, condition) in QUERIES {
        let all = format!("SELECT o.id, {column} FROM owners o WHERE {condition} ORDER BY o.id");
        let answers = conn
            .query(&all)
            .unwrap_or_else(|err| panic!("{all}: {err}"))
            .rows;
        for size in [1, 10] {
            let filter = if size == 1 {
                "o.id = $1"
            } else {
                "o.id >= $1 AND o.id < $1 + 10"
            };
            let sql = format!(
                "SELECT o.id, {column} FROM owners o WHERE {filter} AND {condition} ORDER BY o.id"
            );
            let statement = conn.prepare(&sql).unwrap();
            for id in [0, 51, 1_999, 2_001, 51] {
                let expected: Vec<_> = answers
                    .iter()
                    .filter(
                        |row| matches!(row[0], Value::Integer(n) if (id..id + size).contains(&n)),
                    )
                    .cloned()
                    .collect();
                let measurement = db.measure_scans();
                let rows = statement
                    .query_collect(&[Value::Integer(id)])
                    .unwrap_or_else(|err| panic!("{sql} at {id}: {err}"))
                    .rows;
                assert_eq!(rows, expected, "{sql} at {id}");
                let scanned = measurement.rows_scanned();
                // One outer row, at most ten items per owner and two probes
                // (each may visit both secondary entries and table rows).
                assert!(scanned <= 41 * size as u64, "{sql} at {id} read {scanned}");
            }
        }
    }
}

#[test]
fn paged_scalars_probe_only_the_requested_keys() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let stmt = conn
        .prepare(
            "SELECT COALESCE((SELECT COUNT(*) FROM items i WHERE i.owner = o.id), -1) \
             FROM owners o ORDER BY o.id LIMIT $1 OFFSET 50",
        )
        .unwrap();
    let counts = [0, 10, 5, 5, 5, 0, 10, 5, 5, 5].map(|n| vec![Value::Integer(n)]);
    for size in [1, 10] {
        let measure = db.measure_scans();
        let rows = stmt.query_collect(&[Value::Integer(size)]).unwrap().rows;
        assert_eq!(rows, counts[..size as usize]);
        // Allow a full outer scan and both an index and a table lookup
        // for each of at most ten items per requested owner.
        let scanned = measure.rows_scanned();
        assert!(
            scanned <= (ITEMS / 5 + 20 * size) as u64,
            "page size {size} read {scanned}"
        );
    }
}

#[test]
fn selective_correlations_limit_the_rows_examined_by_writes() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let condition = "WHERE id = 51 AND EXISTS (SELECT 1 FROM items i WHERE i.owner = owners.id)";
    for change in ["UPDATE owners SET wanted = 99", "DELETE FROM owners"] {
        conn.execute("BEGIN").unwrap();
        {
            let measurement = db.measure_scans();
            let sql = format!("{change} {condition}");
            conn.execute(&sql)
                .unwrap_or_else(|err| panic!("{sql}: {err}"));
            let scanned = measurement.rows_scanned();
            assert!(scanned <= 30, "{sql} read {scanned}");
        }
        let wanted = conn
            .query("SELECT wanted FROM owners WHERE id = 51")
            .unwrap()
            .rows;
        if change.starts_with("DELETE") {
            assert!(wanted.is_empty());
        } else {
            assert_eq!(wanted, [vec![Value::Integer(99)]]);
        }
        conn.execute("ROLLBACK").unwrap();
    }
}

/// An index on a constant filter can lead to the same rows for every
/// owner. The subquery should read those rows once and group them.
#[test]
fn selective_correlations_share_a_prefix_that_does_not_depend_on_the_owner() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("DROP INDEX items_owner").unwrap();
    conn.execute("CREATE INDEX by_amount ON items (amount)")
        .unwrap();

    let sql = "SELECT o.id, (SELECT COUNT(*) FROM items i \
               WHERE i.amount = 10 AND i.owner = o.id) \
               FROM owners o WHERE o.id < 128 ORDER BY o.id";
    // The first filter names 7% of the table. An aggregate may switch
    // from random fetches to a scan. Halving the matches also exercises
    // the indexed plan. Neither shape should redo the fold for each owner.
    for end in [ITEMS, ITEMS / 2] {
        if end < ITEMS {
            conn.execute(&format!("UPDATE items SET amount = NULL WHERE id >= {end}"))
                .unwrap();
        }
        let mut counts = [0; 128];
        let mut entries = 0;
        for id in 0..end {
            if id % 11 != 0 && id % 13 == 1 {
                entries += 1;
                let group = id / 5;
                let owner = if group % 5 == 0 { group + 1 } else { group };
                if let Some(count) = counts.get_mut(owner as usize) {
                    *count += 1;
                }
            }
        }
        let expected: Vec<_> = counts
            .into_iter()
            .enumerate()
            .map(|(id, count)| vec![Value::Integer(id as i64), Value::Integer(count)])
            .collect();
        let once = {
            let meter = db.measure_scans();
            let groups = conn
                .query("SELECT owner, COUNT(*) FROM items WHERE amount = 10 GROUP BY owner")
                .unwrap();
            assert!(!groups.rows.is_empty());
            meter.rows_scanned()
        };
        let budget = if end == ITEMS {
            ITEMS as u64 + entries
        } else {
            2 * entries
        };
        assert!(
            once <= budget,
            "one fold read {once} entries for {entries} matches"
        );

        let measured = db.measure_scans();
        assert_eq!(conn.query(sql).unwrap().rows, expected);
        let read = measured.rows_scanned();
        assert!(
            read <= 128 + once,
            "read {read} entries for {entries} matches; one fold read {once}"
        );
    }
}

#[test]
fn selective_correlations_use_the_left_columns_collation() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for query in [
        "CREATE TABLE a (id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE)",
        "CREATE TABLE b (id INTEGER PRIMARY KEY, k TEXT)",
        "INSERT INTO a VALUES (1, 'a'), (2, 'A')",
        "INSERT INTO b VALUES (10, 'a'), (11, 'A')",
        "CREATE INDEX by_a ON a(k)",
        "CREATE INDEX by_b ON b(k)",
    ] {
        conn.execute(query).unwrap();
    }
    for (from, searched, id) in [("a", "b", 1), ("b", "a", 10)] {
        let query = format!(
            "SELECT (SELECT COUNT(*) FROM {searched} WHERE a.k = b.k), \
                    (SELECT COUNT(*) FROM {searched} WHERE b.k = a.k) \
             FROM {from} WHERE id = {id}"
        );
        let rows = conn.query(&query).unwrap().rows;
        assert_eq!(
            rows,
            [vec![Value::Integer(2), Value::Integer(1)]],
            "{query}"
        );
    }
}
