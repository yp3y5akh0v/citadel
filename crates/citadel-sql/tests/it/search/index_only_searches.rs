//! A full-text search that its index answers without the documents gives the rows that a read
//! of the documents gives.

use citadel_sql::Connection;

use crate::answers::{database, shown};

const SEARCHES: &[&str] = &[
    "often",
    "seldom",
    "missing",
    "often & seldom",
    "often & medium & seldom",
    "often <-> seldom",
    "seldom <-> often",
    "seldom <2> often",
    "medium <-> seldom <-> often",
    "seldom <-> often <-> medium",
    "often <-> often",
    "seldom <-> seldom",
];

/// Four words in changing order. Most documents hold `often`, and fewer hold `seldom`.
fn body(n: usize) -> String {
    const WORDS: [&str; 6] = ["often", "often", "medium", "often", "medium", "seldom"];
    let words = [1, 6, 36, 216].map(|step| WORDS[(n / step + n / 7) % WORDS.len()]);
    words.join(" ")
}

/// Compares the searches of two tables that hold the same documents, one with an index.
/// `columns` are those of the primary key `key`, and `value` gives the key of a document.
fn check(columns: &str, key: &str, value: impl Fn(usize) -> String) {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for table in ["indexed", "plain"] {
        conn.execute(&format!(
            "CREATE TABLE {table} ({columns}, words TSVECTOR, PRIMARY KEY ({key}))"
        ))
        .unwrap();
        let row = |n| format!("({}, to_tsvector('{}'))", value(n), body(n));
        let rows = Vec::from_iter((0..300).map(row)).join(", ");
        conn.execute(&format!("INSERT INTO {table} VALUES {rows}"))
            .unwrap();
    }
    conn.execute("CREATE INDEX indexed_words ON indexed USING fts (words)")
        .unwrap();

    let last = key.rsplit(", ").next().unwrap();
    for search in SEARCHES {
        for query in [
            format!("SELECT {key} FROM t WHERE found ORDER BY {key}"),
            format!("SELECT {key}, {key} AS again FROM t WHERE found ORDER BY {key}"),
            format!("SELECT {last}, {key} FROM t WHERE found ORDER BY {key} DESC LIMIT 9"),
            format!("SELECT {last}, {last} AS again FROM t WHERE found ORDER BY {key} OFFSET 2"),
            format!("SELECT {key} FROM t WHERE found AND {last} IS NOT NULL ORDER BY {key}"),
        ] {
            let query = query.replace("found", &format!("words @@ to_tsquery('{search}')"));
            let of = |table| shown(&conn, &query.replace("FROM t ", &format!("FROM {table} ")));
            let expected = of("plain");
            assert_eq!(expected.is_empty(), *search == "missing", "{query}");
            assert_eq!(of("indexed"), expected, "{columns}: {query}");
        }
    }
}

#[test]
fn an_index_answers_a_search_by_an_integer_key_as_the_documents_do() {
    check("k INTEGER", "k", |n| n.to_string());
}

#[test]
fn an_index_answers_a_search_by_any_other_key_as_the_documents_do() {
    check("k TEXT", "k", |n| format!("'key {}'", n % 7 * 100 + n / 7));
    check("k TEXT COLLATE NOCASE", "k", |n| match n % 2 {
        0 => format!("'key {n}'"),
        _ => format!("'KEY {n}'"),
    });
    check("k TEXT, part INTEGER", "k, part", |n| {
        format!("'key {}', {}", n / 4, n % 4)
    });
}
