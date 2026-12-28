//! A followed query tells of every change of its answer and of nothing else, and does not run
//! for a change that cannot matter to it.

use std::time::Duration;

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{with_read_budget, Connection, LiveQuery, ReadBudget, SqlError, Value};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};

fn database(setup: &[&str]) -> Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"live-queries")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in setup {
        run(&conn, sql);
    }
    drop(conn);
    db
}

fn run(conn: &Connection<'_>, sql: &str) {
    conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The rows of an answer, their values parted by commas and the rows by spaces.
fn show(rows: &[Vec<Value>]) -> String {
    let row = |row: &Vec<Value>| {
        let values: Vec<String> = row.iter().map(ToString::to_string).collect();
        values.join(",")
    };
    rows.iter().map(row).collect::<Vec<_>>().join(" ")
}

fn changed(query: &mut LiveQuery<'_>) -> Option<String> {
    query.poll().unwrap().map(|answer| show(&answer.rows))
}

const ACCOUNTS: [&str; 3] = [
    "CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner INTEGER, balance INTEGER, note TEXT)",
    "CREATE INDEX by_owner ON accounts (owner)",
    "INSERT INTO accounts VALUES (1, 7, 10, 'a'), (2, 8, 20, 'b'), (3, 7, 30, 'c')",
];

#[test]
fn only_a_row_that_matters_changes_an_answer() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    let sql = "SELECT id, balance FROM accounts WHERE owner = $1 ORDER BY id";
    let mut query = conn.watch(sql, &[Value::Integer(7)]).unwrap();
    assert_eq!(show(&query.answer().rows), "1,10 3,30");
    assert_eq!(changed(&mut query), None);
    for (sql, expected) in [
        ("INSERT INTO accounts VALUES (4, 8, 40, 'd')", None),
        ("UPDATE accounts SET balance = 21 WHERE id = 2", None),
        ("UPDATE accounts SET note = 'z'", None),
        (
            "UPDATE accounts SET balance = 11 WHERE id = 1",
            Some("1,11 3,30"),
        ),
        (
            "UPDATE accounts SET owner = 7 WHERE id = 2",
            Some("1,11 2,21 3,30"),
        ),
        (
            "UPDATE accounts SET owner = 9 WHERE id = 1",
            Some("2,21 3,30"),
        ),
        ("DELETE FROM accounts WHERE owner <> 7", None),
        ("UPDATE accounts SET balance = balance", None),
        ("DELETE FROM accounts WHERE id = 3", Some("2,21")),
        ("CREATE TABLE other (id INTEGER PRIMARY KEY)", None),
        (
            "INSERT INTO accounts VALUES (3, 7, 5, NULL)",
            Some("2,21 3,5"),
        ),
    ] {
        run(&conn, sql);
        assert_eq!(changed(&mut query).as_deref(), expected, "{sql}");
        assert_eq!(changed(&mut query), None, "{sql}, again");
    }
}

#[test]
fn a_change_that_cannot_matter_is_told_from_the_few_rows_it_touches() {
    let db = database(&ACCOUNTS[..1]);
    let conn = Connection::open(&db).unwrap();
    run(&conn, "BEGIN");
    let insert = conn
        .prepare("INSERT INTO accounts VALUES ($1, $1 % 10, 0, 'n')")
        .unwrap();
    for id in 0..20_000 {
        insert.execute(&[Value::Integer(id)]).unwrap();
    }
    run(&conn, "COMMIT");
    // Without an index on balance or note both queries read the whole table.
    for (sql, params, changes) in [
        (
            "SELECT COUNT(*), SUM(id) FROM accounts WHERE balance > $1",
            vec![Value::Integer(100)],
            [
                ("balance = 50", None),
                ("balance = 500", Some("1,777")),
                ("note = 'off'", None),
            ],
        ),
        (
            "SELECT COUNT(*), SUM(id) FROM accounts WHERE note",
            vec![],
            [
                ("note = 'no'", None),
                ("note = 'yes'", Some("1,777")),
                ("balance = 5", None),
            ],
        ),
    ] {
        let mut query = conn.watch(sql, &params).unwrap();
        for (change, expected) in changes {
            run(
                &conn,
                &format!("UPDATE accounts SET {change} WHERE id = 777"),
            );
            let before = db.manager().rows_scanned();
            assert_eq!(changed(&mut query).as_deref(), expected, "{sql}: {change}");
            let read = db.manager().rows_scanned() - before;
            let whole_table = read >= 20_000;
            assert_eq!(
                whole_table,
                expected.is_some(),
                "{sql}: {change}: {read} rows read"
            );
            assert!(
                whole_table || (1..1_000).contains(&read),
                "{sql}: {change}: {read}"
            );
        }
    }
}

#[test]
fn an_answer_follows_commits_and_not_open_transactions() {
    let db = database(&ACCOUNTS);
    let (reader, writer) = (
        Connection::open(&db).unwrap(),
        Connection::open(&db).unwrap(),
    );
    let mut query = reader
        .watch("SELECT SUM(balance) FROM accounts", &[])
        .unwrap();
    run(&writer, "BEGIN");
    run(&writer, "UPDATE accounts SET balance = 0");
    assert_eq!(changed(&mut query), None);
    run(&writer, "ROLLBACK");
    assert_eq!(changed(&mut query), None);
    run(&writer, "BEGIN");
    run(&writer, "UPDATE accounts SET balance = 1");
    run(&writer, "COMMIT");
    assert_eq!(changed(&mut query).as_deref(), Some("3"));
}

fn watch_balance<'db>(conn: &Connection<'db>) -> LiveQuery<'db> {
    conn.watch("SELECT balance FROM accounts WHERE id = 1", &[])
        .unwrap()
}

#[test]
fn waiting_ends_with_the_change_or_with_the_time() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    let mut query = watch_balance(&conn);
    assert!(query.wait(Duration::from_millis(5)).unwrap().is_none());
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let writer = Connection::open(&db).unwrap();
            for sql in [
                "UPDATE accounts SET balance = 99 WHERE id = 2",
                "INSERT INTO accounts VALUES (9, 9, 9, 'i')",
                "UPDATE accounts SET balance = 11 WHERE id = 1",
            ] {
                std::thread::sleep(Duration::from_millis(10));
                run(&writer, sql);
            }
        });
        let answer = query.wait(Duration::from_secs(60)).unwrap().unwrap();
        assert_eq!(show(&answer.rows), "11");
    });
}

#[test]
fn a_query_follows_its_tables_through_new_definitions() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    let sql = "SELECT * FROM accounts WHERE id = 1";
    let mut query = conn.watch(sql, &[]).unwrap();
    run(&conn, "ALTER TABLE accounts ADD level INTEGER DEFAULT 5");
    assert_eq!(changed(&mut query).as_deref(), Some("1,7,10,a,5"));
    assert_eq!(query.answer().columns.len(), 5);
    run(&conn, "DROP INDEX by_owner");
    assert_eq!(changed(&mut query), None);
    run(&conn, "UPDATE accounts SET level = 6 WHERE id = 1");
    assert_eq!(changed(&mut query).as_deref(), Some("1,7,10,a,6"));
    run(&conn, "DROP TABLE accounts");
    for _ in 0..2 {
        assert!(matches!(query.poll(), Err(SqlError::TableNotFound(_))));
    }
    run(&conn, "CREATE TABLE accounts (id INTEGER PRIMARY KEY)");
    run(&conn, "INSERT INTO accounts VALUES (1)");
    assert_eq!(changed(&mut query).as_deref(), Some("1"));
}

#[test]
fn a_query_follows_its_view_through_new_definitions() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    let show_as_x = |column: &str| {
        let shown = format!("SELECT id, {column} AS x FROM accounts");
        run(&conn, &format!("CREATE OR REPLACE VIEW v AS {shown}"));
    };
    show_as_x("balance");
    let mut query = conn.watch("SELECT x FROM v WHERE id = 1", &[]).unwrap();
    assert_eq!(show(&query.answer().rows), "10");
    show_as_x("owner");
    assert_eq!(changed(&mut query).as_deref(), Some("7"));
    run(&conn, "UPDATE accounts SET balance = 11 WHERE id = 1");
    assert_eq!(changed(&mut query), None);
    run(&conn, "UPDATE accounts SET owner = 8 WHERE id = 1");
    assert_eq!(changed(&mut query).as_deref(), Some("8"));
}

#[test]
fn only_an_answer_that_rows_decide_can_be_followed() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "SELECT CURRENT_TIMESTAMP",
        "SELECT id FROM accounts WHERE balance > random()",
        "DELETE FROM accounts",
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
    ] {
        let refused = conn.watch(sql, &[]).err();
        assert!(
            matches!(refused, Some(SqlError::Unsupported(_))),
            "{sql}: {refused:?}"
        );
    }
    let missing = conn.watch("SELECT id FROM accounts WHERE id = $1", &[]);
    assert!(matches!(
        missing.err(),
        Some(SqlError::ParameterCountMismatch {
            expected: 1,
            got: 0
        })
    ));
    let unknown = conn.watch("SELECT id FROM nothing", &[]);
    assert!(matches!(unknown.err(), Some(SqlError::TableNotFound(_))));
    assert_eq!(conn.query("SELECT id FROM accounts").unwrap().rows.len(), 3);
}

#[test]
fn ineligible_statements_are_rejected_before_reading_rows() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "EXPLAIN ANALYZE SELECT * FROM accounts",
        "WITH gone AS (DELETE FROM accounts RETURNING *) SELECT COUNT(*) FROM gone",
        "SELECT balance, random() FROM accounts",
        "SELECT * FROM accounts; DELETE FROM accounts",
    ] {
        let budget = ReadBudget::new(0, 0);
        let error = with_read_budget(&budget, || conn.watch(sql, &[])).err();
        assert!(
            matches!(error, Some(SqlError::Unsupported(_))),
            "{sql}: {error:?}"
        );
    }
    let empty = ReadBudget::new(0, 0);
    assert_budget_exceeded(with_read_budget(&empty, || {
        conn.watch("SELECT * FROM accounts", &[])
    }));
    assert_eq!(conn.query("SELECT id FROM accounts").unwrap().rows.len(), 3);
}

#[test]
fn a_redefined_view_cannot_run_an_ineligible_query_or_replace_the_last_answer() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    run(
        &conn,
        "CREATE VIEW v AS SELECT id, balance AS amount FROM accounts",
    );
    let mut watch = conn.watch("SELECT amount FROM v WHERE id=1", &[]).unwrap();
    run(
        &conn,
        "CREATE OR REPLACE VIEW v AS SELECT id, random() AS amount FROM accounts",
    );
    let empty = ReadBudget::new(0, 0);
    let error = with_read_budget(&empty, || watch.poll()).err();
    assert!(matches!(error, Some(SqlError::Unsupported(_))), "{error:?}");
    assert_eq!(show(&watch.answer().rows), "10");
    run(
        &conn,
        "CREATE OR REPLACE VIEW v AS SELECT id, owner AS amount FROM accounts",
    );
    assert_eq!(changed(&mut watch).as_deref(), Some("7"));
}

#[test]
fn a_query_follows_a_temporary_table_of_its_session() {
    let db = database(&[]);
    let conn = Connection::open(&db).unwrap();
    run(&conn, "CREATE TEMP TABLE t (id INTEGER PRIMARY KEY)");
    let mut query = conn.watch("SELECT COUNT(*) FROM t", &[]).unwrap();
    run(&conn, "INSERT INTO t VALUES (1), (2)");
    assert_eq!(changed(&mut query).as_deref(), Some("2"));
}

#[test]
fn live_handles_use_their_own_borrow_of_the_session_database() {
    let db = database(&ACCOUNTS);
    let other = database(&ACCOUNTS);
    let session = Connection::open(&db).unwrap();
    let sql = "SELECT balance FROM accounts WHERE id = $1";
    let params = [Value::Integer(1)];
    assert!(matches!(
        LiveQuery::open(&other, &session, sql, &params),
        Err(SqlError::InvalidValue(_))
    ));
    let mut query = LiveQuery::open(&db, &session, sql, &params).unwrap();
    drop(session);
    let writer = Connection::open(&db).unwrap();
    run(&writer, "UPDATE accounts SET balance = 12 WHERE id = 1");
    assert_eq!(changed(&mut query).as_deref(), Some("12"));
}

fn assert_budget_exceeded<T>(result: Result<T, SqlError>) {
    assert!(matches!(
        result,
        Err(SqlError::Storage(citadel::Error::ReadBudgetExceeded { .. }))
    ));
}

#[test]
fn live_reads_share_the_callers_budget_across_both_snapshots_and_the_select() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    let sql = "SELECT balance FROM accounts WHERE id = 1";
    let empty = ReadBudget::new(0, 0);
    assert_budget_exceeded(with_read_budget(&empty, || conn.watch(sql, &[])));
    let probe = ReadBudget::new(128, 128);
    let mut query = with_read_budget(&probe, || conn.watch(sql, &[])).unwrap();
    let size = 128 - probe.remaining();
    assert!(size > 0);
    run(&conn, "UPDATE accounts SET balance = 11 WHERE id = 1");
    // Both versions of this row fit. Reading the new answer as well does not.
    let budget = ReadBudget::new(size, size * 2);
    assert_budget_exceeded(with_read_budget(&budget, || query.wait(Duration::ZERO)));
    assert_eq!(budget.remaining(), 0);
    assert_eq!(show(&query.answer().rows), "10");
    assert_eq!(changed(&mut query).as_deref(), Some("11"));
    assert_eq!(probe.remaining(), 128 - size);
}

#[test]
fn live_comparisons_limit_overflow_reads_even_when_the_answer_is_unchanged() {
    let db = database(&["CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)"]);
    let conn = Connection::open(&db).unwrap();
    let mut query = conn
        .watch("SELECT body FROM docs WHERE id = 2", &[])
        .unwrap();
    let large = "x".repeat(citadel_core::MAX_INLINE_VALUE_SIZE + 1);
    conn.execute_params(
        "INSERT INTO docs VALUES (1, $1)",
        &[Value::Text(large.into())],
    )
    .unwrap();
    let budget = ReadBudget::new(128, 4096);
    assert_budget_exceeded(with_read_budget(&budget, || query.poll()));
    assert!(query.poll().unwrap().is_none());
    run(&conn, "DELETE FROM docs WHERE id = 1");
    assert_budget_exceeded(with_read_budget(&budget, || query.poll()));
    assert!(query.poll().unwrap().is_none());
    assert_eq!(budget.remaining(), 4096);
}

fn shop() -> Database {
    let db = database(&[
        "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, city INTEGER, age INTEGER)",
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, person INTEGER, amount INTEGER, state TEXT)",
        "CREATE INDEX people_city ON people (city)",
        "CREATE INDEX orders_person ON orders (person, amount)",
        "CREATE VIEW open_orders AS SELECT id, person, amount FROM orders WHERE state = 'open'",
        "CREATE MATERIALIZED VIEW totals AS SELECT person, SUM(amount) AS total FROM orders \
         GROUP BY person",
    ]);
    let conn = Connection::open(&db).unwrap();
    for id in 1..=60 {
        let (city, age) = (id % 5, id * 7 % 90);
        let person = format!("INSERT INTO people VALUES ({id}, 'p{id}', {city}, {age})");
        run(&conn, &person);
    }
    for id in 1..=200 {
        let (person, amount) = (id % 60 + 1, id * 13 % 100);
        let state = ["open", "done", "done"][id % 3];
        let order = format!("INSERT INTO orders VALUES ({id}, {person}, {amount}, '{state}')");
        run(&conn, &order);
    }
    run(&conn, "REFRESH MATERIALIZED VIEW totals");
    drop(conn);
    db
}

const QUERIES: [&str; 16] = [
    "SELECT * FROM people WHERE city = 2 ORDER BY id",
    "SELECT name FROM people WHERE age BETWEEN 20 AND 40 ORDER BY age, id",
    "SELECT COUNT(*) FROM people",
    "SELECT COUNT(*), MAX(age) FROM people WHERE city IN (1, 3)",
    "SELECT city, AVG(age) FROM people GROUP BY city HAVING COUNT(*) > 11 ORDER BY city",
    "SELECT id, amount FROM orders WHERE state = 'open' ORDER BY amount DESC, id LIMIT 5",
    "SELECT id FROM orders ORDER BY amount, id LIMIT 3 OFFSET 2",
    "SELECT DISTINCT state FROM orders ORDER BY state",
    "SELECT p.name, o.amount FROM people p JOIN orders o ON o.person = p.id \
     WHERE p.city = 1 AND o.amount > 80 ORDER BY o.id",
    "SELECT p.id, COUNT(o.id) FROM people p LEFT JOIN orders o ON o.person = p.id \
     AND o.state = 'open' WHERE p.age > 80 GROUP BY p.id ORDER BY p.id",
    "SELECT id FROM people WHERE EXISTS (SELECT 1 FROM orders WHERE person = people.id \
     AND amount > 95) ORDER BY id",
    "SELECT SUM(amount) FROM open_orders WHERE person < 30",
    "WITH big AS (SELECT person FROM orders WHERE amount > 90) \
     SELECT COUNT(*) FROM people WHERE id IN (SELECT person FROM big)",
    "SELECT id, SUM(amount) OVER (ORDER BY id) FROM orders WHERE person = 4 ORDER BY id",
    "SELECT id FROM people WHERE city = 0 UNION SELECT id FROM orders WHERE amount = 7 ORDER BY 1",
    "SELECT total FROM totals WHERE person = 9",
];

fn change(rng: &mut StdRng) -> String {
    let (id, other) = (rng.gen_range(1..70), rng.gen_range(1..230));
    let (small, large) = (rng.gen_range(0..6), rng.gen_range(0..100));
    let state = ["'open'", "'done'", "NULL"].choose(rng).unwrap();
    match rng.gen_range(0..12) {
        0 => format!("UPDATE people SET age = {large} WHERE id = {id}"),
        1 => format!("UPDATE people SET city = {small} WHERE id = {id}"),
        2 => format!("UPDATE people SET name = name || '!' WHERE id = {id}"),
        3 => format!("DELETE FROM people WHERE id = {id}"),
        4 => format!(
            "INSERT INTO people VALUES ({id}, 'n{id}', {small}, {large}) \
             ON CONFLICT (id) DO UPDATE SET age = excluded.age"
        ),
        5 => format!("UPDATE orders SET amount = {large} WHERE id = {other}"),
        6 => format!("UPDATE orders SET state = {state} WHERE id = {other}"),
        7 => format!("UPDATE orders SET person = {id} WHERE id = {other}"),
        8 => format!("DELETE FROM orders WHERE id = {other}"),
        9 => format!(
            "INSERT INTO orders VALUES ({other}, {id}, {large}, {state}) ON CONFLICT DO NOTHING"
        ),
        10 => format!("UPDATE orders SET amount = amount + 1 WHERE person = {id}"),
        _ => "REFRESH MATERIALIZED VIEW totals".into(),
    }
}

#[test]
fn followed_queries_agree_with_asking_again_after_every_commit() {
    let mut changes = 0;
    for seed in 0..4 {
        let mut rng = StdRng::seed_from_u64(seed);
        let db = shop();
        let conn = Connection::open(&db).unwrap();
        let ask = |sql: &str| show(&conn.query(sql).unwrap().rows);
        let mut followed: Vec<_> = QUERIES
            .iter()
            .map(|sql| (*sql, conn.watch(sql, &[]).unwrap(), ask(sql)))
            .collect();
        for round in 0..60 {
            run(&conn, "BEGIN");
            let made: Vec<String> = (0..rng.gen_range(1..4)).map(|_| change(&mut rng)).collect();
            made.iter().for_each(|sql| run(&conn, sql));
            run(&conn, "COMMIT");
            for (sql, query, known) in &mut followed {
                let shape = format!("seed {seed}, round {round}: {made:?}\n{sql}");
                let now = ask(sql);
                let expected = (now != *known).then(|| now.clone());
                assert_eq!(changed(query), expected, "{shape}");
                assert_eq!(show(&query.answer().rows), now, "{shape}");
                changes += usize::from(expected.is_some());
                *known = now;
            }
        }
    }
    assert!((200..3_000).contains(&changes), "{changes} of 3,840");
}

fn assert_interrupted<T>(result: Result<T, SqlError>) {
    assert!(matches!(
        result,
        Err(SqlError::Storage(citadel::Error::Interrupted))
    ));
}

#[test]
fn live_query_cancellation_ends_with_the_call_that_used_it() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    let old = citadel::CancelToken::new();
    let mut query = db.with_cancel_token(old.clone(), || watch_balance(&conn));
    old.cancel();
    run(&conn, "UPDATE accounts SET balance = 23 WHERE id = 1");
    assert_eq!(changed(&mut query).as_deref(), Some("23"));

    let next = citadel::CancelToken::new();
    run(&conn, "UPDATE accounts SET balance = 31 WHERE id = 1");
    db.with_cancel_token(next.clone(), || {
        assert_eq!(changed(&mut query).as_deref(), Some("31"))
    });
    next.cancel();
    run(&conn, "UPDATE accounts SET balance = 37 WHERE id = 1");
    assert_eq!(changed(&mut query).as_deref(), Some("37"));
}

#[test]
fn live_query_cancellation_keeps_the_last_answer_and_does_not_need_a_commit() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    let mut query = watch_balance(&conn);
    let before = show(&query.answer().rows);
    let cancelled = citadel::CancelToken::new();
    cancelled.cancel();
    db.with_cancel_token(cancelled.clone(), || {
        assert_interrupted(query.poll());
        assert_interrupted(query.wait(Duration::ZERO));
    });
    run(&conn, "UPDATE accounts SET balance = 23 WHERE id = 1");
    db.set_cancel(Some(cancelled));
    assert_interrupted(query.poll());
    db.set_cancel(None);
    assert_eq!(show(&query.answer().rows), before);
    assert_eq!(changed(&mut query).as_deref(), Some("23"));
}

#[test]
fn live_query_cancellation_interrupts_an_idle_wait() {
    let db = database(&ACCOUNTS);
    let conn = Connection::open(&db).unwrap();
    let mut query = watch_balance(&conn);
    let token = citadel::CancelToken::new();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(10));
            token.cancel();
        });
        db.with_cancel_token(token.clone(), || {
            assert_interrupted(query.wait(Duration::from_secs(2)));
        });
    });
    assert!(query.poll().unwrap().is_none());
}
