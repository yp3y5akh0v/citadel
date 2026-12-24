//! INSERT, UPDATE and DELETE on a view, which its INSTEAD OF triggers carry out.

use crate::answers::{database, shown};
use citadel_sql::{Connection, SqlError, Value};

/// t holds (1, 10, 'a'), (2, 20, 'B') and (3, 30, 'c'); `name` folds case. v shows all of it.
const SETUP: &[&str] = &[
    "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, name TEXT COLLATE NOCASE)",
    "CREATE TABLE log (id INTEGER NOT NULL PRIMARY KEY, total INTEGER)",
    "INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'B'), (3, 30, 'c')",
    "CREATE VIEW v AS SELECT t.id, a, name FROM t",
    "CREATE TRIGGER v_i INSTEAD OF INSERT ON v FOR EACH ROW BEGIN \
     INSERT INTO t VALUES (NEW.id, NEW.a, NEW.name); END",
    "CREATE TRIGGER v_u INSTEAD OF UPDATE ON v FOR EACH ROW BEGIN \
     UPDATE t SET a = NEW.a, name = NEW.name WHERE id = OLD.id; END",
    "CREATE TRIGGER v_d INSTEAD OF DELETE ON v FOR EACH ROW BEGIN \
     DELETE FROM t WHERE id = OLD.id; END",
];

/// Hands `check` each of `cases` with a connection that finds the tables as set up.
fn each<C>(cases: impl IntoIterator<Item = C>, check: impl Fn(&Connection<'_>, C)) {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in SETUP {
        run(&conn, sql);
    }
    for case in cases {
        run(&conn, "BEGIN");
        check(&conn, case);
        run(&conn, "ROLLBACK");
    }
}

fn run(conn: &Connection<'_>, sql: &str) {
    conn.execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

#[test]
fn an_insert_takes_its_rows_from_values_and_from_queries() {
    each(
        [
            (
                "INSERT INTO v VALUES (4, 40, 'd'), (5, (SELECT MAX(a) FROM t), 'e')",
                "4|40, 5|30",
            ),
            ("INSERT INTO v (a, id) VALUES (40, 4)", "4|40"),
            (
                "INSERT INTO v WITH c AS (SELECT 4 AS id, 40 AS a) SELECT id, a, 'd' FROM c",
                "4|40",
            ),
            // The rows are read before the first one is inserted.
            (
                "INSERT INTO v SELECT id + 3, a, name FROM v",
                "4|10, 5|20, 6|30",
            ),
            (
                "WITH c AS (SELECT 4 AS id), \
                 added AS (INSERT INTO v SELECT id, 40, 'd' FROM c RETURNING id) \
                 SELECT id FROM added",
                "4|40",
            ),
        ],
        |conn, (sql, added)| {
            run(conn, sql);
            let rows = shown(conn, "SELECT id, a FROM t WHERE id > 3 ORDER BY id");
            assert_eq!(rows.join(", "), added, "{sql}");
        },
    );
}

#[test]
fn an_insert_reads_its_parameters() {
    each([()], |conn, ()| {
        let values = [Value::Integer(4), Value::Integer(40)];
        conn.execute_params("INSERT INTO v VALUES ($1, $2 + 1, 'd')", &values)
            .unwrap();
        assert_eq!(shown(conn, "SELECT id, a FROM t WHERE id > 3"), ["4|41"]);
    });
}

#[test]
fn an_update_sets_the_values_of_subqueries() {
    each(
        [
            ("UPDATE v SET a = (SELECT MAX(a) FROM t)", "30, 30, 30"),
            (
                "UPDATE v SET a = (SELECT SUM(a) FROM t) WHERE id = 1",
                "60, 20, 30",
            ),
            // Every row is worked out before the first one changes.
            (
                "UPDATE v SET a = (SELECT SUM(b.a) FROM t AS b WHERE b.id <= v.id)",
                "10, 30, 60",
            ),
            (
                "UPDATE v SET a = CASE WHEN id > 1 THEN (SELECT 1) ELSE a END",
                "10, 1, 1",
            ),
            (
                "UPDATE v SET a = 0 WHERE a = (SELECT MIN(o.a) FROM v AS o WHERE o.id > 1)",
                "10, 0, 30",
            ),
        ],
        |conn, (sql, changed)| {
            run(conn, sql);
            let rows = shown(conn, "SELECT a FROM t ORDER BY id");
            assert_eq!(rows.join(", "), changed, "{sql}");
        },
    );
}

#[test]
fn returning_gives_the_rows_that_changed() {
    each(
        [
            (
                "INSERT INTO v VALUES (4, 40, 'd'), (5, 50, 'e') RETURNING id, a + 1",
                "4|41, 5|51",
            ),
            (
                "UPDATE v SET a = a + 1 WHERE id < 3 RETURNING id, OLD.a, NEW.a",
                "1|10|11, 2|20|21",
            ),
            ("DELETE FROM v WHERE name = 'b' RETURNING *", "2|20|B"),
            ("DELETE FROM v WHERE id > 3 RETURNING id", ""),
        ],
        |conn, (sql, rows)| assert_eq!(shown(conn, sql).join(", "), rows, "{sql}"),
    );
}

#[test]
fn a_trigger_on_columns_makes_the_updates_of_these_columns() {
    each(["id", "ID"], |conn, column| {
        run(conn, "DROP TRIGGER v_u");
        run(
            conn,
            "CREATE TRIGGER v_id INSTEAD OF UPDATE OF id ON v FOR EACH ROW BEGIN \
             UPDATE t SET id = NEW.id WHERE id = OLD.id; END",
        );
        run(
            conn,
            &format!("UPDATE v SET a = 0, {column} = 9 WHERE id = 1"),
        );
        assert_eq!(shown(conn, "SELECT id, a FROM t WHERE id > 3"), ["9|10"]);
        let error = conn.execute("UPDATE v SET a = 0").unwrap_err();
        assert!(matches!(error, SqlError::CannotModifyView(_)), "{error}");
    });
}

#[test]
fn a_trigger_compares_columns_as_the_view_does() {
    each(["OLD.name = 'b'", "NEW.name = 'b'"], |conn, condition| {
        run(conn, "DROP TRIGGER v_u");
        run(
            conn,
            &format!(
                "CREATE TRIGGER v_u INSTEAD OF UPDATE ON v FOR EACH ROW WHEN {condition} BEGIN \
                 UPDATE t SET a = NEW.a WHERE id = OLD.id; END"
            ),
        );
        run(conn, "UPDATE v SET a = 0");
        let rows = shown(conn, "SELECT a FROM t ORDER BY id");
        assert_eq!(rows, ["10", "0", "30"], "{condition}");
    });
}

#[test]
fn statement_triggers_run_before_and_after_the_rows() {
    each(
        [
            ("INSERT", "INTO v VALUES (4, 40, 'd')", "NEW", "60, 40, 100"),
            ("UPDATE", "v SET a = 0 WHERE id > 1", "OLD", "60, 50, 10"),
            ("DELETE", "FROM v WHERE id = 3", "OLD", "60, 30, 30"),
        ],
        |conn, (event, change, side, totals)| {
            run(
                conn,
                &format!(
                    "CREATE TRIGGER v_before BEFORE {event} ON v FOR EACH STATEMENT BEGIN \
                     INSERT INTO log VALUES (1, (SELECT SUM(a) FROM t)); END"
                ),
            );
            run(
                conn,
                &format!(
                    "CREATE TRIGGER v_after AFTER {event} ON v REFERENCING {side} TABLE AS r \
                     FOR EACH STATEMENT BEGIN \
                     INSERT INTO log VALUES (2, (SELECT SUM(a) FROM r)); \
                     INSERT INTO log VALUES (3, (SELECT SUM(a) FROM t)); END"
                ),
            );
            run(conn, &format!("{event} {change}"));
            let rows = shown(conn, "SELECT total FROM log ORDER BY id");
            assert_eq!(rows.join(", "), totals, "{event} {change}");
        },
    );
}

#[test]
fn what_no_trigger_can_carry_out_is_an_error() {
    each(
        [
            "INSERT INTO v VALUES (4, 40, 'd') ON CONFLICT DO NOTHING",
            "INSERT INTO v VALUES (4, 40, 'd') ON CONFLICT (id) DO UPDATE SET a = 0",
            "INSERT INTO v VALUES (1, 1)",
            "INSERT INTO v SELECT id FROM t",
            "INSERT INTO v (id, missing) VALUES (1, 2)",
            "UPDATE v SET missing = 1",
            "CREATE TRIGGER v_x BEFORE UPDATE ON v FOR EACH ROW BEGIN DELETE FROM t; END",
            "CREATE TRIGGER v_x AFTER INSERT ON v FOR EACH ROW BEGIN DELETE FROM t; END",
            "CREATE TRIGGER v_x INSTEAD OF UPDATE OF missing ON v FOR EACH ROW BEGIN \
             DELETE FROM t; END",
            "CREATE TRIGGER t_x AFTER UPDATE OF missing ON t FOR EACH ROW BEGIN DELETE FROM t; END",
        ],
        |conn, sql| {
            assert!(conn.execute(sql).is_err(), "{sql}");
            assert_eq!(shown(conn, "SELECT SUM(a) FROM t"), ["60"], "{sql}");
        },
    );
}
