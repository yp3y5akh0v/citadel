//! A query on a view, a CTE or a derived table that shows columns of one table reads the table
//! the way the same query on the table would, and answers as the source run in full does.

use citadel_sql::{Connection, ExecutionResult, QueryResult, ReadBudget, Value};

use crate::answers::{database, shown};

/// `users` 1 to 64: `name` is 'user' and the id modulo 32 in a NOCASE column, so every name
/// has two users; `age` is the id modulo 50; `secret` is in no source.
fn create_users(conn: &Connection<'_>) {
    let users: Vec<String> = (1..=64)
        .map(|id| format!("({id}, 'user{}', {}, 's{id}')", id % 32, id % 50))
        .collect();
    for sql in [
        "CREATE TABLE users \
         (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, age INTEGER, secret TEXT)"
            .to_owned(),
        format!("INSERT INTO users VALUES {}", users.join(", ")),
    ] {
        conn.execute(&sql).unwrap();
    }
}

/// The sources of the queries by their names.
const SOURCES: [(&str, &str); 3] = [
    ("listed", "SELECT id, name FROM users"),
    (
        "adults",
        "SELECT id, users.name, age FROM users WHERE users.age >= 18",
    ),
    ("renamed", "SELECT id AS user_id, name AS Label FROM users"),
];

/// Makes a view of each source. A view with a LIMIT is never merged, so with `" LIMIT 1000"`
/// for `in_full` the views are run in full.
fn create_views(conn: &Connection<'_>, in_full: &str) {
    for (name, query) in SOURCES {
        conn.execute(&format!("CREATE VIEW {name} AS {query}{in_full}"))
            .unwrap();
    }
}

const QUERIES: &[&str] = &[
    // The source's own columns, under its own names.
    "SELECT * FROM listed ORDER BY id LIMIT 3",
    "SELECT * FROM renamed WHERE user_id = 2",
    "SELECT * FROM renamed ORDER BY 2 DESC, 1 LIMIT 3",
    "SELECT * FROM adults WHERE age = 18 ORDER BY id",
    "SELECT * FROM listed WHERE id = 0",
    "SELECT label FROM renamed WHERE user_id = 2",
    "SELECT r.label, r.user_id FROM renamed r WHERE r.user_id = 2",
    "SELECT renamed.label FROM renamed WHERE renamed.user_id = 2",
    "SELECT a.id FROM adults a WHERE a.age = 49",
    "SELECT user_id + 1, UPPER(label) FROM renamed WHERE user_id < 3 ORDER BY user_id",
    "SELECT user_id AS id FROM renamed WHERE user_id = 4",
    "SELECT user_id AS id FROM renamed ORDER BY id DESC LIMIT 2",
    "SELECT label AS user_id FROM renamed WHERE user_id = 6",
    "SELECT name AS age, id FROM adults ORDER BY age, id LIMIT 3",
    // Conditions, on the key and off it; the name compares without case.
    "SELECT id FROM listed WHERE id = 1 AND name = 'user1'",
    "SELECT id FROM listed WHERE name = 'USER7' ORDER BY id",
    "SELECT COUNT(*) FROM listed WHERE name = 'USER7' AND id > 10",
    "SELECT COUNT(*) FROM renamed r WHERE r.label = 'USER3'",
    "SELECT name, id FROM listed WHERE name > 'user8' ORDER BY name, id",
    "SELECT id, name FROM adults WHERE id = 5",
    "SELECT id, name FROM adults WHERE id = 30",
    "SELECT id FROM adults WHERE age >= 18 AND age < 20 ORDER BY id",
    "SELECT user_id FROM renamed WHERE label LIKE 'user1%' ORDER BY user_id",
    "SELECT user_id FROM renamed WHERE user_id BETWEEN 3 AND 5 ORDER BY user_id",
    "SELECT label, user_id FROM renamed WHERE user_id IN (1, 2, 3) ORDER BY user_id",
    "SELECT CASE WHEN user_id > 60 THEN label ELSE 'x' END FROM renamed \
     WHERE user_id > 58 ORDER BY user_id",
    // Aggregates, groups, order and limits.
    "SELECT COUNT(*) FROM adults",
    "SELECT COUNT(*), MIN(age), MAX(age) FROM adults WHERE id > 10",
    "SELECT COUNT(*) FROM renamed WHERE label IS NOT NULL",
    "SELECT MAX(user_id) FROM renamed",
    "SELECT age, COUNT(*) FROM adults GROUP BY age ORDER BY age LIMIT 5",
    "SELECT label, COUNT(*) AS n FROM renamed GROUP BY label ORDER BY label LIMIT 3",
    "SELECT user_id, label FROM renamed GROUP BY user_id, label HAVING user_id > 62 \
     ORDER BY user_id",
    "SELECT DISTINCT age FROM adults ORDER BY age LIMIT 5",
    "SELECT id FROM listed ORDER BY id LIMIT 3 OFFSET 5",
    "SELECT label FROM renamed ORDER BY user_id DESC LIMIT 2",
    "SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) FROM listed WHERE id < 4 ORDER BY id",
    "SELECT user_id, SUM(user_id) OVER (PARTITION BY label ORDER BY user_id) FROM renamed \
     WHERE user_id IN (1, 33, 2) ORDER BY user_id",
    // An output name that is also a column which the source does not show.
    "SELECT name AS secret, id FROM listed ORDER BY secret, id LIMIT 3",
    "SELECT name AS secret, COUNT(*) FROM listed GROUP BY secret ORDER BY secret LIMIT 3",
    "SELECT MAX(id) AS secret FROM listed GROUP BY name HAVING secret > 62 ORDER BY secret",
    // An output name that is the table's name for another column.
    "SELECT label AS id FROM renamed ORDER BY user_id DESC LIMIT 3",
    "SELECT DISTINCT label AS id, user_id FROM renamed ORDER BY user_id DESC LIMIT 3",
    "SELECT MAX(user_id) AS id FROM renamed GROUP BY label ORDER BY MAX(user_id) LIMIT 3",
    "SELECT label AS id, COUNT(*) FROM renamed GROUP BY id ORDER BY id LIMIT 3",
    "SELECT user_id + 1 AS n FROM renamed WHERE user_id < 4 GROUP BY user_id HAVING n > 2 \
     ORDER BY n",
    // Beside another source, and around a subquery.
    "SELECT l.name, u.age FROM listed l JOIN users u ON u.id = l.id WHERE l.id = 3",
    "SELECT id FROM listed WHERE id IN (SELECT id FROM users WHERE age > 40) ORDER BY id",
    "SELECT user_id FROM renamed r WHERE EXISTS \
     (SELECT 1 FROM users u WHERE u.id = r.user_id AND u.age > 45) ORDER BY user_id",
    "SELECT id FROM listed l WHERE EXISTS \
     (SELECT 1 FROM users u WHERE u.id = l.id AND l.secret = 's3')",
    // Inside a subquery, beside a row of the query around it.
    "SELECT u.id, (SELECT r.label FROM renamed r WHERE r.user_id = u.id) FROM users u \
     WHERE u.id < 4 ORDER BY u.id",
    "SELECT id FROM users WHERE EXISTS (SELECT 1 FROM renamed WHERE user_id = id + 60) \
     ORDER BY id",
    "SELECT id FROM users WHERE id IN (SELECT user_id FROM renamed WHERE label = 'USER5') \
     ORDER BY id",
    // A column of the table that the source does not show is not a column of the source.
    "SELECT secret FROM listed",
    "SELECT listed.secret FROM listed",
    "SELECT id FROM listed WHERE secret = 's1'",
    "SELECT id FROM listed ORDER BY secret",
    "SELECT id FROM renamed",
    "SELECT user_id FROM renamed WHERE id = 1",
    "SELECT users.id FROM listed",
    "SELECT nope FROM listed",
];

/// What every query answers after `with`, on its own and then inside one transaction.
fn answers(conn: &Connection<'_>, with: &str) -> Vec<String> {
    let ask = |place: &str| -> Vec<String> {
        QUERIES
            .iter()
            .map(|sql| format!("{place}: {sql}: {:?}", conn.query(&format!("{with}{sql}"))))
            .collect()
    };
    let mut answers = ask("alone");
    conn.execute("BEGIN").unwrap();
    answers.extend(ask("in a transaction"));
    conn.execute("ROLLBACK").unwrap();
    answers
}

#[test]
fn a_merged_source_answers_as_one_that_is_run_in_full() {
    let databases = [(); 3].map(|()| database());
    let [full, views, ctes] = databases.each_ref().map(|db| Connection::open(db).unwrap());
    for conn in [&full, &views, &ctes] {
        create_users(conn);
    }
    create_views(&full, " LIMIT 1000");
    create_views(&views, "");
    let with = SOURCES.map(|(name, query)| format!("{name} AS ({query})"));
    let with = format!("WITH {} ", with.join(", "));

    let in_full = answers(&full, "");
    for merged in [answers(&views, ""), answers(&ctes, &with)] {
        for (merged, in_full) in merged.iter().zip(&in_full) {
            assert_eq!(merged, in_full);
        }
    }
}

/// The answer of a script or a batch that is one query.
fn only(mut results: Vec<ExecutionResult>) -> QueryResult {
    match results.pop() {
        Some(ExecutionResult::Query(answer)) if results.is_empty() => answer,
        other => panic!("{other:?} after {results:?}"),
    }
}

#[test]
fn a_key_lookup_through_a_source_reads_no_other_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    create_users(&conn);
    create_views(&conn, "");
    // The statement after a write transaction reloads the catalog; that scan is not a view's.
    conn.query("SELECT id FROM users WHERE id = 0").unwrap();
    let key = |id: i64| [Value::Integer(id)];
    let row = |id: i64| {
        let name = format!("user{}", id % 32);
        vec![vec![Value::Integer(id), Value::Text(name.as_str().into())]]
    };
    for sql in [
        "SELECT id, name FROM listed WHERE id = $1",
        "SELECT a.id, a.name FROM adults AS a WHERE a.id = $1",
        "SELECT * FROM renamed WHERE user_id = $1",
        "SELECT d.k, d.name FROM (SELECT users.id AS k, name FROM users) AS d WHERE d.k = $1",
        "SELECT * FROM (SELECT * FROM renamed WHERE label IS NOT NULL) AS d WHERE user_id = $1",
        "WITH c (k, n) AS (SELECT id, name FROM adults) SELECT k, n FROM c WHERE k = $1",
    ] {
        let prepared = conn.prepare(sql).unwrap();
        let scans = db.measure_scans();
        assert_eq!(prepared.query_collect(&key(40)).unwrap().rows, row(40));
        assert_eq!(scans.rows_scanned(), 0, "prepared: {sql}");
        drop(scans);

        let scans = db.measure_scans();
        assert_eq!(conn.query_params(sql, &key(41)).unwrap().rows, row(41));
        assert_eq!(scans.rows_scanned(), 0, "submitted: {sql}");
        drop(scans);

        conn.execute("BEGIN").unwrap();
        let scans = db.measure_scans();
        assert_eq!(conn.query_params(sql, &key(42)).unwrap().rows, row(42));
        assert_eq!(scans.rows_scanned(), 0, "in a transaction: {sql}");
        let statement = sql.replace("$1", "43");
        let script = conn.execute_script(&statement);
        assert_eq!(only(script.completed).rows, row(43));
        assert_eq!(scans.rows_scanned(), 0, "as a script: {sql}");
        drop(scans);
        conn.execute("COMMIT").unwrap();

        let scans = db.measure_scans();
        assert_eq!(only(conn.execute_batch(&statement).unwrap()).rows, row(43));
        assert_eq!(scans.rows_scanned(), 0, "as a batch: {sql}");
        drop(scans);
    }
}

#[test]
fn a_change_finds_its_rows_through_a_view_by_their_key() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    create_users(&conn);
    create_views(&conn, "");
    for sql in [
        "CREATE TABLE seen (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TRIGGER relabel INSTEAD OF UPDATE ON renamed FOR EACH ROW BEGIN \
         UPDATE users SET name = NEW.label WHERE id = OLD.user_id; END",
        "CREATE TRIGGER see AFTER UPDATE ON users FOR EACH ROW BEGIN \
         INSERT INTO seen SELECT user_id, label FROM renamed WHERE user_id = NEW.id; END",
    ] {
        conn.execute(sql).unwrap();
    }
    conn.execute("BEGIN").unwrap();
    let scans = db.measure_scans();
    conn.execute("UPDATE renamed SET label = 'seven' WHERE user_id = 7")
        .unwrap();
    assert_eq!(scans.rows_scanned(), 0);
    drop(scans);
    conn.execute("COMMIT").unwrap();
    assert_eq!(shown(&conn, "SELECT * FROM seen"), ["7|seven"]);
}

#[test]
fn every_way_to_run_a_query_follows_a_view_that_another_connection_replaces() {
    const QUERY: &str = "SELECT x FROM v WHERE id = 1";
    let db = database();
    let [conn, other] = [(); 2].map(|()| Connection::open(&db).unwrap());
    let show = |column: &str| {
        let view = format!("CREATE OR REPLACE VIEW v AS SELECT id, {column} AS x FROM t");
        other.execute(&view).unwrap();
    };
    other
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
        .unwrap();
    other.execute("INSERT INTO t VALUES (1, 'a', 'b')").unwrap();
    show("a");

    let budget = ReadBudget::new(1 << 20, 1 << 20);
    let prepared = conn.prepare(QUERY).unwrap();
    let ways: [(&str, &dyn Fn() -> QueryResult); 7] = [
        ("query", &|| conn.query(QUERY).unwrap()),
        ("prepared", &|| prepared.query_collect(&[]).unwrap()),
        ("streamed", &|| {
            prepared.query(&[]).unwrap().collect().unwrap()
        }),
        ("bounded", &|| {
            conn.query_params_bounded(QUERY, &[], &budget).unwrap()
        }),
        ("script", &|| only(conn.execute_script(QUERY).completed)),
        ("bounded script", &|| {
            let script = conn.execute_script_with_read_budget(QUERY, &budget);
            only(script.completed)
        }),
        ("batch", &|| only(conn.execute_batch(QUERY).unwrap())),
    ];
    for (way, run) in ways {
        for column in ["a", "b"] {
            show(column);
            let expected = [[Value::Text(column.into())]];
            assert_eq!(run().rows, expected, "{way}: {column}");
        }
    }

    // A transaction keeps the view of its snapshot.
    show("a");
    conn.execute("BEGIN READ ONLY").unwrap();
    show("b");
    assert_eq!(shown(&conn, QUERY), ["a"]);
    conn.execute("COMMIT").unwrap();
    assert_eq!(shown(&conn, QUERY), ["b"]);
}
