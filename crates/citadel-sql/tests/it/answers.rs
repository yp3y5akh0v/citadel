//! A database in memory and its answers as text, for the tests that compare many of them.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::Connection;

/// Keeps a query from compiling, so that the interpreter runs it.
pub const INTERPRETED: &str = "WITH unused AS (SELECT 1) ";

pub fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"answers")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// The rows of a query, the values of a row separated by bars.
pub fn shown(conn: &Connection<'_>, sql: &str) -> Vec<String> {
    let rows = conn
        .query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows;
    rows.iter()
        .map(|row| {
            let values: Vec<String> = row.iter().map(ToString::to_string).collect();
            values.join("|")
        })
        .collect()
}
