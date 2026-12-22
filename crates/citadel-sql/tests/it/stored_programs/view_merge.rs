//! A query on a view that lists columns of one table reads the table the way the same query
//! on the table would, and answers as the view run in full does.

use citadel::DatabaseBuilder;
use citadel_sql::{Connection, Value};

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// `users` 1 to 64: `name` is 'user' and the id modulo 32 in a NOCASE column, so every name
/// has two users; `age` is the id modulo 50; `secret` is in no view. `listed` shows id and
/// name, `adults` also age and only the users of 18 or more, `renamed` shows id as
/// `user_id` and name as `Label`.
///
/// `in_full` ends each view's query. A view with a LIMIT is never merged, so `" LIMIT 1000"`
/// makes views that are run in full and answer as every view did before merging.
fn setup(conn: &Connection<'_>, in_full: &str) {
    let users: Vec<String> = (1..=64)
        .map(|id| format!("({id}, 'user{}', {}, 's{id}')", id % 32, id % 50))
        .collect();
    for sql in [
        "CREATE TABLE users \
         (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, age INTEGER, secret TEXT)"
            .to_owned(),
        format!("INSERT INTO users VALUES {}", users.join(", ")),
        format!("CREATE VIEW listed AS SELECT id, name FROM users{in_full}"),
        format!("CREATE VIEW adults AS SELECT id, name, age FROM users WHERE age >= 18{in_full}"),
        format!("CREATE VIEW renamed AS SELECT id AS user_id, name AS Label FROM users{in_full}"),
    ] {
        conn.execute(&sql).unwrap();
    }
}

const QUERIES: &[&str] = &[
    // The view's own columns, under its own names.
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
    // An output name that is also a column the view does not show.
    "SELECT name AS secret, id FROM listed ORDER BY secret, id LIMIT 3",
    "SELECT name AS secret, COUNT(*) FROM listed GROUP BY secret ORDER BY secret LIMIT 3",
    // Beside another source, and around a subquery.
    "SELECT l.name, u.age FROM listed l JOIN users u ON u.id = l.id WHERE l.id = 3",
    "SELECT id FROM listed WHERE id IN (SELECT id FROM users WHERE age > 40) ORDER BY id",
    "SELECT user_id FROM renamed r WHERE EXISTS \
     (SELECT 1 FROM users u WHERE u.id = r.user_id AND u.age > 45) ORDER BY user_id",
    "SELECT id FROM listed l WHERE EXISTS \
     (SELECT 1 FROM users u WHERE u.id = l.id AND l.secret = 's3')",
    // A column of the table that the view does not show is not a column of the view.
    "SELECT secret FROM listed",
    "SELECT listed.secret FROM listed",
    "SELECT id FROM listed WHERE secret = 's1'",
    "SELECT id FROM listed ORDER BY secret",
    "SELECT id FROM renamed",
    "SELECT user_id FROM renamed WHERE id = 1",
    "SELECT users.id FROM listed",
    "SELECT nope FROM listed",
];

/// What every query answers, on its own and then inside one transaction, in a database
/// whose views end with `in_full`.
fn answers(in_full: &str) -> Vec<String> {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn, in_full);
    let ask = |place: &str| -> Vec<String> {
        QUERIES
            .iter()
            .map(|sql| format!("{place}: {sql}: {:?}", conn.query(sql)))
            .collect()
    };
    let mut answers = ask("alone");
    conn.execute("BEGIN").unwrap();
    answers.extend(ask("in a transaction"));
    conn.execute("ROLLBACK").unwrap();
    answers
}

#[test]
fn a_merged_view_answers_as_the_view_run_in_full() {
    for (merged, in_full) in answers("").iter().zip(&answers(" LIMIT 1000")) {
        assert_eq!(merged, in_full);
    }
}

#[test]
fn a_key_lookup_through_a_view_reads_no_other_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn, "");
    // The statement after a write transaction reloads the catalog; that scan is not a view's.
    conn.query("SELECT id FROM users WHERE id = 0").unwrap();
    let key = |id: i64| [Value::Integer(id)];
    let row = |id: i64| {
        let name = format!("user{}", id % 32);
        vec![vec![Value::Integer(id), Value::Text(name.as_str().into())]]
    };
    for sql in [
        "SELECT id, name FROM listed WHERE id = $1",
        "SELECT id, name FROM adults WHERE id = $1",
        "SELECT * FROM renamed WHERE user_id = $1",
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
        drop(scans);
        conn.execute("COMMIT").unwrap();
    }
}
