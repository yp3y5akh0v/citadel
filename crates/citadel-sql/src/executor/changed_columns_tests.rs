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
    "CREATE INDEX by_part ON t (id) WHERE filtered = 1",
    "CREATE INDEX by_folded ON t (LOWER(folded))",
    "CREATE INDEX by_raised ON t (raised)",
];

fn reached(statements: &[&str], table: &str, columns: &[&str]) -> bool {
    let db = citadel::DatabaseBuilder::new("")
        .passphrase(b"changed-columns")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let connection = crate::Connection::open(&db).unwrap();
    for sql in statements {
        connection
            .execute(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    drop(connection);
    let schema = SchemaManager::load(&db).unwrap();
    let table = schema.get(table).unwrap();
    let assigned = columns.iter().map(|name| table.column_index(name).unwrap());
    ChangedColumns::new(table, assigned).reach_beyond_the_row()
}

#[test]
fn only_columns_that_something_depends_on_reach_beyond_the_row() {
    for (columns, expected) in [
        (&["plain"][..], false),
        (&["source"], false),
        (&["plain", "source"], false),
        (&["id"], true),
        (&["indexed"], true),
        (&["plain", "indexed"], true),
        (&["filtered"], true),
        (&["folded"], true),
        (&["code"], true),
        (&["checked"], true),
        (&["low"], true),
        (&["high"], true),
        (&["parent"], true),
        (&["base"], true),
    ] {
        assert_eq!(reached(SCHEMA, "t", columns), expected, "{columns:?}");
    }
}

#[test]
fn every_change_reaches_a_vector_index() {
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, plain INTEGER, v VECTOR(3))";
    let index = "CREATE INDEX by_v ON t USING ann (v)";
    assert!(!reached(&[table], "t", &["plain"]));
    assert!(reached(&[table, index], "t", &["plain"]));
}
