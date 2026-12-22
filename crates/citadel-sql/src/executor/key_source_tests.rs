use super::*;
use crate::encoding::encode_composite_key;
use crate::eval::with_scoped_params;
use crate::parser::parse_sql_expr;
use crate::schema::SchemaManager;

#[derive(Debug, PartialEq)]
enum Found {
    /// The condition says that this is the key.
    Whole(Vec<u8>),
    /// It also says something else.
    Among(Vec<u8>),
    /// A value has to be compared with every key.
    Scan,
    Nothing,
}

use Found::{Among, Nothing, Scan, Whole};

const NULL: Value = Value::Null;

#[test]
fn a_condition_names_a_row_by_a_value_for_each_column_of_its_key() {
    let db = citadel::DatabaseBuilder::new("")
        .passphrase(b"key-source")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
        "CREATE TABLE pair (v INTEGER, b INTEGER, a TEXT, PRIMARY KEY (a, b))",
        "CREATE TABLE folded (id TEXT COLLATE NOCASE PRIMARY KEY)",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);
    let schema = SchemaManager::load(&db).unwrap();
    let find = |table: &str, condition: &str, parameter: Value| {
        let table = schema.get(table).unwrap();
        let condition = parse_sql_expr(condition).unwrap();
        let column_of = |expr: &Expr| match expr {
            Expr::Column(name) => table.column_index(name),
            _ => None,
        };
        let Some(source) = KeySource::find(table, &condition, column_of) else {
            return Nothing;
        };
        let mut key = vec![9; 3];
        let is_key = with_scoped_params(&[parameter], || source.encode_into(table, &mut key));
        if !is_key.unwrap() {
            return Scan;
        }
        match KeySource::find_alone(table, &condition, column_of) {
            Some(_) => Whole(key),
            None => Among(key),
        }
    };
    let text = || Value::Text("x".into());
    let seven = || encode_composite_key(&[Value::Integer(7)]);
    let pair = || encode_composite_key(&[text(), Value::Integer(7)]);
    for (table, condition, parameter, expected) in [
        ("t", "id = 7", NULL, Whole(seven())),
        ("t", "7 = id", NULL, Whole(seven())),
        ("t", "id = $1", Value::Integer(7), Whole(seven())),
        ("t", "id = $1", Value::Real(7.0), Whole(seven())),
        ("t", "id = $1", Value::Real(7.5), Scan),
        ("t", "id = $1", NULL, Scan),
        ("t", "id < 7", NULL, Nothing),
        ("t", "v = 7", NULL, Nothing),
        ("t", "id = v", NULL, Nothing),
        ("t", "t.id = 7", NULL, Nothing),
        ("t", "id = 7 OR v = 1", NULL, Nothing),
        ("t", "id = 7 AND v = 1", NULL, Among(seven())),
        ("t", "v = 1 AND id = 7", NULL, Among(seven())),
        ("t", "id = 7 AND id = 8", NULL, Among(seven())),
        ("pair", "b = 7", NULL, Nothing),
        ("pair", "b = 7 AND v = 1", NULL, Nothing),
        ("pair", "a = 'x' AND 7 = b", NULL, Whole(pair())),
        ("pair", "b = 7 AND a = $1", text(), Whole(pair())),
        ("pair", "b = 7 AND a = $1", NULL, Scan),
        ("pair", "b = 7 AND v = 1 AND a = 'x'", NULL, Among(pair())),
        ("folded", "id = 'a'", NULL, Nothing),
    ] {
        let found = find(table, condition, parameter.clone());
        assert_eq!(found, expected, "{table}: {condition}, {parameter:?}");
    }
}
