//! JSON values compare by their content, with each other and with the SQL values beside them.

use citadel_sql::Connection;

use crate::answers::{database, shown, INTERPRETED};

/// Documents in the order of their content.
const DOCUMENTS: &[&str] = &[
    "null",
    r#""""#,
    r#""a""#,
    r#""aa""#,
    r#""b""#,
    "-256",
    "-1.5",
    "-1",
    "0",
    "1",
    "1.5",
    "2",
    "255",
    "256",
    "70000",
    "9007199254740992.0",
    "9007199254740993",
    "9007199254740994.0",
    "1e30",
    "false",
    "true",
    "[]",
    "[3]",
    "[1,2]",
    "[1,256]",
    "{}",
    r#"{"a":1}"#,
    r#"{"a":256}"#,
    r#"{"b":0}"#,
    r#"{"a":1,"b":1}"#,
];

/// What the key `k` holds in the document of each id.
const HELD: &[&str] = &[
    "7",
    "7.0",
    "8",
    r#""7""#,
    r#""n/a""#,
    "true",
    "null",
    "[7]",
    r#""2024-05-01""#,
];

/// Conditions on a JSON value beside one of another type, and the ids that pass them.
const CONDITIONS: &[(&str, &[usize])] = &[
    // A number, a boolean or a date compares with the one that the JSON value holds.
    ("v -> 'k' = 7", &[0, 1]),
    ("7 = v -> 'k'", &[0, 1]),
    ("v -> 'k' <> 7", &[2, 3, 4, 5, 6, 7, 8]),
    ("v -> 'k' > 7", &[2]),
    // Values of different kinds have no order: neither the comparison nor its opposite holds.
    ("NOT (v -> 'k' > 7)", &[0, 1]),
    ("7.5 >= v -> 'k'", &[0, 1]),
    ("v -> 'k' BETWEEN 7 AND 8", &[0, 1, 2]),
    ("v -> 'k' IN (8, 9)", &[2]),
    ("v -> 'k' NOT IN (7, 8)", &[3, 4, 5, 6, 7, 8]),
    ("v -> 'k' = TRUE", &[5]),
    ("v -> 'k' = DATE '2024-05-01'", &[8]),
    ("v -> 'k' < DATE '2025-01-01'", &[8]),
    // Text is a document.
    ("v -> 'k' = '7'", &[0]),
    (r#"v -> 'k' = '"7"'"#, &[3]),
    ("v -> 'k' = 'n/a'", &[]),
    (r#"v = '{"k": 7}'"#, &[0]),
    (r#"'{"k": 7}' = v"#, &[0]),
    (r#"v <> '{"k": 7}'"#, &[1, 2, 3, 4, 5, 6, 7, 8]),
    (r#"v IN ('{"k": 7}', '{"k": 8}', 'n/a')"#, &[0, 2]),
    (r#"v = ANY (ARRAY['{"k": 7}'])"#, &[0]),
    (r#"NULLIF(v, '{"k": 7}') IS NULL"#, &[0]),
    (r#"v IS NOT DISTINCT FROM '{"k": 7}'"#, &[0]),
    (r#"CASE v WHEN '{"k": 7}' THEN TRUE ELSE FALSE END"#, &[0]),
    (r#"v = (SELECT '{"k": 8}')"#, &[2]),
    ("v IN (SELECT body FROM texts)", &[0, 2]),
    ("EXISTS (SELECT 1 FROM texts t WHERE t.body = v)", &[0, 2]),
    (r#"v @> '{"k": 8}'"#, &[2]),
    (r#"v <@ '{"k": 8, "more": 1}'"#, &[2]),
    (r#"'{"k": 8, "more": 1}' @> v"#, &[2]),
    (
        r#"v || '{"k": 1}' = '{"k": 1}'"#,
        &[0, 1, 2, 3, 4, 5, 6, 7, 8],
    ),
];

fn numbers(numbers: impl IntoIterator<Item = usize>) -> Vec<String> {
    let numbers = numbers.into_iter();
    numbers.map(|number| number.to_string()).collect()
}

fn check(conn: &Connection<'_>, sql: &str, expected: Vec<String>) {
    assert_eq!(shown(conn, sql), expected, "{sql}");
}

/// Orders and compares `docs`, where `place` is the place of the document `v` among all.
fn check_order(conn: &Connection<'_>, column: &str) {
    let count = DOCUMENTS.len();
    for (tail, places) in [
        ("ORDER BY v", numbers(0..count)),
        ("ORDER BY v DESC", numbers((0..count).rev())),
        ("ORDER BY v LIMIT 7", numbers(0..7)),
        (
            "ORDER BY v DESC LIMIT 7 OFFSET 3",
            numbers((count - 10..count - 3).rev()),
        ),
        ("GROUP BY place, v ORDER BY v", numbers(0..count)),
    ] {
        check(conn, &format!("SELECT place FROM docs {tail}"), places);
    }
    let ends = format!("{}|{}", DOCUMENTS[0], DOCUMENTS[count - 1]);
    check(conn, "SELECT MIN(v), MAX(v) FROM docs", vec![ends]);
    let ranked = "SELECT place, ROW_NUMBER() OVER (ORDER BY v) AS rank FROM docs";
    let ranked = format!("SELECT place FROM ({ranked}) d ORDER BY rank");
    check(conn, &ranked, numbers(0..count));

    for (place, document) in DOCUMENTS.iter().enumerate() {
        for document in [format!("'{document}'::{column}"), format!("'{document}'")] {
            for (condition, places) in [
                ("v <", numbers(0..place)),
                ("v <=", numbers(0..=place)),
                ("v =", numbers([place])),
                ("v >", numbers(place + 1..count)),
                ("v >=", numbers(place..count)),
            ] {
                let sql = format!("SELECT place FROM docs WHERE {condition} {document}");
                check(conn, &format!("{sql} ORDER BY place"), places);
            }
        }
    }
}

#[test]
fn json_values_sort_by_their_content() {
    for column in ["JSONB", "JSON"] {
        for key in ["id", "v"] {
            let db = database();
            let conn = Connection::open(&db).unwrap();
            conn.execute(&format!(
                "CREATE TABLE docs (id INTEGER, place INTEGER, v {column}, PRIMARY KEY ({key}))"
            ))
            .unwrap();
            // Steps of a prime number come to every document once.
            for id in 0..DOCUMENTS.len() {
                let place = id * 101 % DOCUMENTS.len();
                let document = DOCUMENTS[place];
                conn.execute(&format!(
                    "INSERT INTO docs VALUES ({id}, {place}, '{document}')"
                ))
                .unwrap();
            }
            check_order(&conn, column);
            conn.execute("CREATE INDEX docs_v ON docs (v)").unwrap();
            check_order(&conn, column);

            conn.execute(&format!(
                "ALTER TABLE docs ADD COLUMN later {column} DEFAULT '256'"
            ))
            .unwrap();
            let all = numbers([DOCUMENTS.len()]);
            check(&conn, "SELECT COUNT(*) FROM docs WHERE later > '1'", all);
        }
    }
}

fn check_conditions(conn: &Connection<'_>) {
    for &(condition, passing) in CONDITIONS {
        for prefix in ["", INTERPRETED] {
            let sql = format!("{prefix}SELECT id FROM docs WHERE {condition} ORDER BY id");
            check(conn, &sql, numbers(passing.iter().copied()));
        }
        conn.execute("BEGIN").unwrap();
        conn.execute(&format!("DELETE FROM docs WHERE {condition}"))
            .unwrap();
        let left = numbers((0..HELD.len()).filter(|id| !passing.contains(id)));
        let after = shown(conn, "SELECT id FROM docs ORDER BY id");
        assert_eq!(after, left, "after DELETE .. {condition}");
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn a_json_value_compares_with_the_sql_value_beside_it() {
    let documents = HELD.iter().enumerate();
    let documents = documents.map(|(id, held)| format!(r#"({id}, '{{"k": {held}}}')"#));
    let documents = Vec::from_iter(documents).join(", ");
    for column in ["JSONB", "JSON"] {
        let db = database();
        let conn = Connection::open(&db).unwrap();
        for sql in [
            &format!("CREATE TABLE docs (id INTEGER PRIMARY KEY, v {column})"),
            &format!("INSERT INTO docs VALUES {documents}"),
            "CREATE TABLE texts (id INTEGER PRIMARY KEY, body TEXT)",
            r#"INSERT INTO texts VALUES (1, '{"k":7}'), (2, 'n/a'), (3, '{ "k": 8 }')"#,
        ] {
            conn.execute(sql).unwrap();
        }
        check_conditions(&conn);
        conn.execute("CREATE INDEX docs_v ON docs (v)").unwrap();
        check_conditions(&conn);
        if column == "JSONB" {
            conn.execute("CREATE INDEX docs_k ON docs USING gin (v)")
                .unwrap();
            check_conditions(&conn);
            for (condition, scan) in [
                (r#"v = '{"k": 8}'"#, "USING INDEX docs_v"),
                (r#"v @> '{"k": 8}'"#, "USING INVERTED INDEX"),
            ] {
                let explain = format!("EXPLAIN SELECT id FROM docs WHERE {condition}");
                let plan = shown(&conn, &explain);
                assert!(plan[0].contains(scan), "{explain}: {plan:?}");
            }
        }
    }
}

/// An equality joins the pairs of rows for which it holds, whatever types it compares.
#[test]
fn json_values_join_values_of_other_types() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for (table, kind, values) in [
        (
            "b",
            "JSONB",
            r#"'7', '7.0', '"7"', 'true', '{"k":1}', '"2024-05-01"', 'null'"#,
        ),
        (
            "j",
            "JSON",
            r#"'7', '7.0', '"7"', 'false', '{ "k": 1 }', '"2024-05-02"', '[]'"#,
        ),
        ("t", "TEXT", r#"'7', '"7"', 'n/a', '{"k": 1}', 'true'"#),
        ("i", "INTEGER", "7, 8, 1"),
        ("r", "REAL", "7.0, 7.5"),
        ("o", "BOOLEAN", "TRUE, FALSE"),
        ("d", "DATE", "DATE '2024-05-01', DATE '2024-05-02'"),
    ] {
        conn.execute(&format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, v {kind})"
        ))
        .unwrap();
        for (id, value) in values.split(", ").enumerate() {
            conn.execute(&format!("INSERT INTO {table} VALUES ({id}, {value})"))
                .unwrap();
        }
    }
    conn.execute(
        "CREATE VIEW mixed AS SELECT id, v FROM d UNION ALL SELECT 10 + id, v FROM b \
         UNION ALL SELECT 20 + id, v FROM i UNION ALL SELECT 30 + id, v FROM t",
    )
    .unwrap();
    let tables = ["b", "j", "t", "i", "r", "o", "d", "mixed"];
    for (left, right) in tables.iter().flat_map(|x| tables.map(|y| (*x, y))) {
        for join in ["JOIN", "LEFT JOIN"] {
            let from = format!("SELECT x.id, y.id FROM {left} x {join} {right} y ON");
            let tested = format!("{from} (x.v = y.v) IS TRUE ORDER BY x.id, y.id");
            let tested = shown(&conn, &tested);
            if ["b", "j"].contains(&left) || ["b", "j"].contains(&right) {
                assert!(tested.iter().any(|pair| !pair.contains("NULL")), "{from}");
            }
            for equality in ["x.v = y.v", "y.v = x.v"] {
                let hashed = format!("{from} {equality} ORDER BY x.id, y.id");
                check(&conn, &hashed, tested.clone());
            }
        }
    }
}

/// JSON kept as text is the document that it spells.
#[test]
fn json_texts_that_spell_one_document_are_equal() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, v JSON)",
        r#"INSERT INTO docs VALUES
           (1, '{"a": 1, "b": 2}'), (2, '{"b":2,"a":1}'), (3, '[1, 2]'), (4, '[1,2]'), (5, '[2,1]')"#,
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, expected) in [
        ("SELECT COUNT(*) FROM docs GROUP BY v ORDER BY v", "2 1 2"),
        ("SELECT COUNT(DISTINCT v) FROM docs", "3"),
        ("SELECT COUNT(*) FROM (SELECT DISTINCT v FROM docs) d", "3"),
        (
            "SELECT COUNT(*) FROM (SELECT v FROM docs UNION SELECT v FROM docs) d",
            "3",
        ),
        ("SELECT COUNT(*) FROM docs x JOIN docs y ON x.v = y.v", "9"),
        (
            "SELECT id FROM docs WHERE v = (SELECT v FROM docs WHERE id = 1) ORDER BY id",
            "1 2",
        ),
        (
            "SELECT id FROM docs WHERE v IN (SELECT v FROM docs WHERE id = 3) ORDER BY id",
            "3 4",
        ),
    ] {
        assert_eq!(shown(&conn, sql).join(" "), expected, "{sql}");
    }
}
