use super::*;
use crate::schema::SchemaManager;

const SCHEMA: &[&str] = &[
    "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, plain INTEGER, indexed INTEGER, filtered INTEGER, \
     folded TEXT, code INTEGER UNIQUE, checked INTEGER CHECK (checked > 0), low INTEGER, \
     high INTEGER, parent INTEGER REFERENCES parents(id), source INTEGER, \
     doubled INTEGER GENERATED ALWAYS AS (source * 2) VIRTUAL, base INTEGER, \
     raised INTEGER GENERATED ALWAYS AS (base + 1) STORED, CHECK (low < high))",
    "CREATE TABLE children (id INTEGER PRIMARY KEY, code INTEGER REFERENCES t(code))",
    "CREATE INDEX by_indexed ON t (indexed)",
    "CREATE INDEX by_part ON t (plain) WHERE filtered = 1",
    "CREATE INDEX by_folded ON t (LOWER(folded))",
    "CREATE INDEX by_raised ON t (raised)",
];

#[test]
fn a_change_reaches_what_reads_its_columns() {
    let db = citadel::DatabaseBuilder::new("")
        .passphrase(b"changed-columns")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let connection = crate::Connection::open(&db).unwrap();
    for sql in SCHEMA {
        connection
            .execute(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    drop(connection);
    let schema = SchemaManager::load(&db).unwrap();
    let table = schema.get("t").unwrap();
    for (columns, reached) in [
        (&["source"][..], ""),
        (&["id"], "keys"),
        (&["parent"], "keys, an index"),
        (&["code"], "keys, an index"),
        (&["indexed"], "an index"),
        (&["plain"], "an index"),
        (&["filtered"], "an index"),
        (&["folded"], "an index"),
        (&["base"], "an index"),
        (&["checked"], "a check"),
        (&["low"], "a check"),
        (&["high"], "a check"),
        (&["source", "id"], "keys"),
        (&["source", "indexed", "low"], "an index, a check"),
    ] {
        let assigned = columns.iter().map(|name| table.column_index(name).unwrap());
        let changed = ChangedColumns::new(table, assigned);
        let mut indexes = table.indices.iter();
        let mut checks = table.checks();
        let found: Vec<&str> = [
            ("keys", changed.reach_keys(&schema)),
            ("an index", indexes.any(|index| changed.reach_index(index))),
            ("a check", checks.any(|(_, expr)| changed.are_read_by(expr))),
        ]
        .into_iter()
        .filter_map(|(what, reached)| reached.then_some(what))
        .collect();
        assert_eq!(found.join(", "), reached, "{columns:?}");
    }
}
