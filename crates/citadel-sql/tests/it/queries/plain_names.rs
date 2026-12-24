//! A statement on one table reads `t.a` as it reads `a`: the same rows by the same plan. Only an
//! output column tells the two apart, by its name.

use crate::answers::{database, shown};
use citadel_sql::{Connection, SqlError};

fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, b INTEGER)",
        "CREATE INDEX t_a ON t (a)",
        "INSERT INTO t VALUES (1, 1, 30), (2, 2, 20), (3, 3, 10), (4, 3, 5)",
    ] {
        conn.execute(sql).unwrap();
    }
}

#[test]
fn a_qualified_column_of_one_table_is_read_as_the_plain_one() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (qualified, expected) in [
        ("SELECT t.b FROM t WHERE t.id = 2", &["20"][..]),
        ("SELECT t.a FROM t WHERE t.a = 3", &["3", "3"]),
        ("SELECT COUNT(*) FROM t WHERE t.a > 1", &["3"]),
        ("SELECT SUM(t.b) FROM t WHERE t.a > 1 AND t.b < 20", &["15"]),
        (
            "SELECT t.a, SUM(t.b) FROM t GROUP BY t.a HAVING SUM(t.b) > 15 ORDER BY t.a DESC",
            &["2|20", "1|30"],
        ),
        ("SELECT t.id FROM t ORDER BY t.b LIMIT 2", &["4", "3"]),
        ("SELECT DISTINCT t.a FROM t ORDER BY t.a", &["1", "2", "3"]),
        (
            "SELECT t.id, RANK() OVER (ORDER BY t.a DESC) FROM t ORDER BY t.id",
            &["1|4", "2|3", "3|1", "4|1"],
        ),
        (
            "SELECT t.b FROM t WHERE t.a = 1 UNION SELECT t.a FROM t WHERE t.b = 5 ORDER BY 1",
            &["3", "30"],
        ),
        (
            "WITH c AS (SELECT t.a FROM t WHERE t.b > 10 LIMIT 5) SELECT a FROM c ORDER BY a",
            &["1", "2"],
        ),
    ] {
        let plain = qualified.replace("t.", "");
        for begin in ["BEGIN READ ONLY", "BEGIN"] {
            conn.execute(begin).unwrap();
            assert_eq!(shown(&conn, qualified), expected, "{begin}: {qualified}");
            assert_eq!(shown(&conn, &plain), expected, "{begin}: {plain}");
            conn.execute("ROLLBACK").unwrap();
        }
        let [plan, plain_plan] =
            [qualified, &plain].map(|sql| shown(&conn, &format!("EXPLAIN {sql}")));
        assert_eq!(plan, plain_plan, "{qualified}");
        let [names, plain_names] = [qualified, &plain].map(|sql| conn.query(sql).unwrap().columns);
        let unqualified: Vec<String> = names.iter().map(|name| name.replace("t.", "")).collect();
        assert_eq!(unqualified, plain_names, "{qualified}");
    }
    assert_eq!(
        conn.query("SELECT t.b, t.a + 1 AS n FROM t")
            .unwrap()
            .columns,
        ["t.b", "n"]
    );
}

#[test]
fn an_alias_does_not_stand_for_a_qualified_column() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (sql, expected) in [
        (
            "SELECT b AS a FROM t ORDER BY t.a, t.id",
            &["30", "20", "10", "5"][..],
        ),
        (
            "SELECT MAX(b) AS a FROM t GROUP BY t.a ORDER BY 1",
            &["10", "20", "30"],
        ),
        (
            "SELECT MIN(b) AS a, COUNT(*) FROM t GROUP BY t.a HAVING t.a > 1 ORDER BY 1",
            &["5|2", "20|1"],
        ),
    ] {
        assert_eq!(shown(&conn, sql), expected, "{sql}");
    }
}

#[test]
fn a_statement_follows_the_schema_it_runs_on() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // The alias must not take the place of the column once that is gone.
    let grouped = "SELECT id AS b FROM t GROUP BY t.b";
    let prepared = conn.prepare(grouped).unwrap();
    assert_eq!(shown(&conn, grouped).len(), 4);
    conn.execute("ALTER TABLE t DROP COLUMN b").unwrap();
    for result in [
        conn.query(grouped).map(drop),
        prepared.query_collect(&[]).map(drop),
    ] {
        assert!(
            matches!(&result, Err(SqlError::ColumnNotFound(name)) if name == "t.b"),
            "{result:?}"
        );
    }
    conn.execute("ALTER TABLE t ADD COLUMN b INTEGER DEFAULT 7")
        .unwrap();
    assert_eq!(shown(&conn, grouped), ["1"]);
}

#[test]
fn a_cte_has_its_own_columns() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let cte = "WITH t AS (SELECT 1 AS id, 7 AS c)";
    assert_eq!(shown(&conn, &format!("{cte} SELECT t.c FROM t")), ["7"]);
    // The table t has a column b, the CTE does not.
    let result = conn.query(&format!("{cte} SELECT c AS b FROM t GROUP BY t.b"));
    assert!(
        matches!(&result, Err(SqlError::ColumnNotFound(name)) if name == "t.b"),
        "{result:?}"
    );
}

#[test]
fn a_change_reads_qualified_columns_of_its_table() {
    let changes = [
        "UPDATE t SET b = t.b + t.a WHERE t.id = 1",
        "DELETE FROM t WHERE t.b < 10",
        "INSERT INTO t VALUES (2, 0, 1) ON CONFLICT (id) \
         DO UPDATE SET b = t.b + excluded.b WHERE t.a > 1",
        "INSERT INTO t SELECT t.id + 10, t.a, t.b FROM t WHERE t.id = 3",
    ];
    let one_by_one = |conn: &Connection<'_>| {
        for sql in changes {
            conn.execute(sql).unwrap();
        }
    };
    let in_a_batch = |conn: &Connection<'_>| {
        conn.execute_batch(&changes.join("; ")).unwrap();
    };
    let in_a_script = |conn: &Connection<'_>| {
        let error = conn.execute_script(&changes.join("; ")).error;
        assert!(error.is_none(), "{error:?}");
    };
    let ways: [&dyn Fn(&Connection<'_>); 3] = [&one_by_one, &in_a_batch, &in_a_script];
    for change in ways {
        let db = database();
        let conn = Connection::open(&db).unwrap();
        setup(&conn);
        change(&conn);
        assert_eq!(
            shown(&conn, "SELECT * FROM t ORDER BY id"),
            ["1|1|31", "2|2|21", "3|3|10", "13|3|10"]
        );
    }
}
