use super::*;
use crate::encoding::{decode_columns, encode_composite_key, encode_row};
use crate::eval::with_scoped_params;
use crate::parser::parse_sql_expr;

fn schema(statements: &[&str]) -> SchemaManager {
    let db = citadel::DatabaseBuilder::new("")
        .passphrase(b"row-update")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    for sql in statements {
        conn.execute(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    drop(conn);
    SchemaManager::load(&db).unwrap()
}

/// Compiles `SET column = expression, ...`.
fn compile(
    schema: &SchemaManager,
    table: &TableSchema,
    set_list: &[(&str, &str)],
) -> Option<RowUpdate> {
    let assignments: Vec<(usize, Expr)> = set_list
        .iter()
        .map(|(column, sql)| {
            let column = table.column_index(column).unwrap();
            (column, parse_sql_expr(sql).unwrap())
        })
        .collect();
    RowUpdate::compile(schema, table, &assignments, None)
}

#[test]
fn a_change_that_reaches_further_is_left_to_the_row_engine() {
    let schema = schema(&[
        "CREATE TABLE parents (id INTEGER PRIMARY KEY, code INTEGER UNIQUE, note TEXT)",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, plain INTEGER, indexed INTEGER UNIQUE, \
         parent INTEGER REFERENCES parents(code), source INTEGER, \
         computed INTEGER GENERATED ALWAYS AS (source * 2) VIRTUAL, \
         made INTEGER GENERATED ALWAYS AS (plain + 1) STORED, watched INTEGER, \
         CHECK (computed < 100))",
        "CREATE TABLE log (id INTEGER PRIMARY KEY)",
        "CREATE TRIGGER on_watched AFTER UPDATE OF watched ON t FOR EACH ROW BEGIN \
         INSERT INTO log VALUES (NEW.id); END",
        "CREATE TABLE vectors (id INTEGER PRIMARY KEY, plain INTEGER, v VECTOR(3))",
        "CREATE INDEX vectors_v ON vectors USING ann (v)",
    ]);
    for (table, set_list, compiled) in [
        ("t", &[("plain", "plain + 1")][..], true),
        ("t", &[("plain", "indexed"), ("indexed", "plain")], true),
        ("t", &[("plain", "id")], true),
        ("t", &[("id", "id + 1")], false),
        ("t", &[("parent", "1")], false),
        ("t", &[("plain", "1"), ("watched", "1")], false),
        // A column in no stored row is computed to read it and to check it. That of a proposed
        // row may overflow, and must not be computed before an expression asks for it.
        ("t", &[("plain", "computed")], true),
        ("t", &[("source", "1")], true),
        ("t", &[("plain", "excluded.source")], true),
        ("t", &[("plain", "excluded.computed")], false),
        ("t", &[("plain", "(SELECT 1)")], false),
        ("parents", &[("note", "'a'")], true),
        ("parents", &[("code", "1")], false),
        ("vectors", &[("plain", "1")], false),
    ] {
        let definition = schema.get(table).unwrap();
        let update = compile(&schema, definition, set_list);
        assert_eq!(update.is_some(), compiled, "{table}: {set_list:?}");
    }
}

#[test]
fn only_what_a_change_reads_is_decoded() {
    let schema = schema(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER, d TEXT, \
         e INTEGER, f INTEGER GENERATED ALWAYS AS (a + e) STORED, h INTEGER, i INTEGER, \
         v INTEGER GENERATED ALWAYS AS (h + i) VIRTUAL, \
         w INTEGER NOT NULL GENERATED ALWAYS AS (i + 1) VIRTUAL, CHECK (b < c))",
        "CREATE INDEX of_d ON t (d, id) WHERE e > 0",
    ]);
    let table = schema.get("t").unwrap();
    let names = |columns: Vec<usize>| {
        let names = columns.into_iter().map(|c| table.columns[c].name.as_str());
        names.collect::<Vec<_>>().join(" ")
    };
    let key = encode_composite_key(&[Value::Integer(1)]);
    let mut row = vec![Value::Integer(1); table.physical_non_pk_count()];
    for computed in ["v", "w"] {
        // The stored row has a NULL in the place of a column that is computed.
        let column = table.column_index(computed).unwrap();
        row[column - 1] = Value::Null;
    }
    let row = encode_row(&row);
    let read_by = |decoder: &PartialDecodeCtx| {
        let read = decoder.decode_with_cancel(&key, &row, None).unwrap();
        names((0..read.len()).filter(|&c| !read[c].is_null()).collect())
    };
    for (set_list, read, proposed, kept, made) in [
        (&[("c", "1")][..], "b", "", "b", "c"),
        (&[("a", "c + 1")], "c e", "", "e", "a f"),
        (&[("d", "'x'")], "id d e", "", "id e", "d"),
        (&[("e", "e + 1")], "id a d e", "", "id a d", "e f"),
        (&[("b", "excluded.a")], "a c", "a", "c", "b"),
        (&[("b", "v")], "c h i v", "", "c", "b"),
        // Nothing is required of v.
        (&[("h", "1")], "", "", "", "h"),
        (&[("i", "1")], "", "", "", "i w"),
    ] {
        let update = compile(&schema, table, set_list).unwrap();
        assert_eq!(read_by(&update.old), read, "{set_list:?}");
        assert_eq!(read_by(&update.proposed), proposed, "{set_list:?}");
        assert_eq!(names(update.kept.clone()), kept, "{set_list:?}");
        assert_eq!(names(update.made_columns().collect()), made, "{set_list:?}");
        let written = update.stored_columns().map(|written| written.column);
        let written = names(written.collect());
        assert_eq!(written, made.trim_end_matches(" w"), "{set_list:?}");
    }
}

#[test]
fn only_changes_that_keep_every_length_are_made_in_place() {
    let schema = schema(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, f INTEGER NOT NULL, \
         r REAL NOT NULL, b BOOLEAN NOT NULL, d DATE NOT NULL, m TIME NOT NULL, \
         s TIMESTAMP NOT NULL, i INTERVAL NOT NULL, t TEXT NOT NULL, x BLOB NOT NULL, \
         nr REAL, nb BOOLEAN)",
        "CREATE TABLE makes (id INTEGER PRIMARY KEY, a INTEGER NOT NULL, b INTEGER NOT NULL, \
         g INTEGER NOT NULL GENERATED ALWAYS AS (a * 2) STORED, \
         h INTEGER GENERATED ALWAYS AS (b * 2) STORED)",
    ]);
    let table = schema.get("t").unwrap();
    let keeps = |table: &TableSchema, set_list: &[(&str, &str)], parameters: &[Value]| {
        let update = compile(&schema, table, set_list).unwrap();
        with_scoped_params(parameters, || update.keeps_length(table))
    };
    let two = &[Value::Integer(2)][..];
    // A value of a fixed width replaces another one.
    for (column, fixed) in [
        ("f", true),
        ("r", true),
        ("b", true),
        ("d", true),
        ("m", true),
        ("s", true),
        ("i", true),
        ("t", false),
        ("x", false),
    ] {
        assert_eq!(keeps(table, &[(column, "$1")], two), fixed, "{column}");
    }
    // NULL has no width, so it has to stay where it is and come nowhere else.
    for (expr, keeps_null) in [
        ("n + 2", true),
        ("2 + n", true),
        ("n - 2", true),
        ("n * 2", true),
        ("2 * n", true),
        ("n + $1", true),
        ("$1 * n", true),
        ("2 - n", false),
        ("n / 2", false),
        ("n + f", false),
        ("2", false),
        ("$1", false),
        ("NULL", false),
    ] {
        assert_eq!(keeps(table, &[("n", expr)], two), keeps_null, "{expr}");
    }
    for parameter in [Value::Null, Value::Real(2.0), Value::Text("2".into())] {
        assert!(!keeps(table, &[("n", "n + $1")], &[parameter]));
    }
    assert!(!keeps(table, &[("n", "n + $1")], &[]));
    assert!(!keeps(table, &[("nr", "nr + 2")], two));
    assert!(!keeps(table, &[("nb", "TRUE")], two));
    assert!(!keeps(table, &[("f", "1"), ("t", "'a'")], two));

    let makes = schema.get("makes").unwrap();
    assert!(keeps(makes, &[("a", "a + 1")], two));
    assert!(!keeps(makes, &[("b", "b + 1")], two));
}

/// A row from before a column was added gets the default, whatever its type.
#[test]
fn a_default_of_another_type_rules_out_a_change_in_place() {
    let schema = schema(&["CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)"]);
    for (nullable, default, in_place) in [
        (true, None, true),
        (false, None, true),
        (true, Some("3"), true),
        (false, Some("3"), true),
        (false, Some("'7'"), false),
        (false, Some("7.0"), false),
        (false, Some("NULL"), false),
        (false, Some("3 + 4"), false),
        (true, Some("NULL"), true),
        (true, Some("'7'"), false),
    ] {
        let mut table = schema.get("t").unwrap().clone();
        table.columns[1].nullable = nullable;
        table.columns[1].default_expr = default.map(|sql| parse_sql_expr(sql).unwrap());
        let update = compile(&schema, &table, &[("v", "v + 2")]).unwrap();
        assert_eq!(update.keeps_length(&table), in_place, "{default:?}");
    }
}

#[test]
fn a_statement_leaves_no_values_in_the_scratch() {
    let schema = schema(&["CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)"]);
    let table = schema.get("t").unwrap();
    let update = compile(&schema, table, &[("a", "b || excluded.a")]).unwrap();
    let key = encode_composite_key(&[Value::Integer(1)]);
    let mut row = encode_row(&[Value::Text("a".into()), Value::Text("b".into())]);
    let mut scratch = UpdateScratch::default();
    let mut updater = RowUpdater::new(&update, table, None, &mut scratch.values);
    updater.propose(&key, &row).unwrap();
    let mut editor = RowEditor::new(&mut row, &mut scratch.editor);
    updater.change_row(&key, &mut editor).unwrap();
    let changed = decode_columns(&row, &[0]).unwrap();
    assert_eq!(changed, [Value::Text("ba".into())]);

    let hold_values = |scratch: &UpdateScratch| {
        let RowValues { old, new, proposed } = &scratch.values;
        [old, new, proposed].map(|row| row.iter().any(|value| !value.is_null()))
    };
    assert_eq!(hold_values(&scratch), [true; 3]);
    scratch.shrink();
    assert_eq!(hold_values(&scratch), [false; 3]);
}

#[test]
fn new_values_take_the_type_of_their_columns_and_are_judged_together() {
    for strict in ["", " STRICT"] {
        let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, f INTEGER NOT NULL, \
                     r REAL NOT NULL)";
        let schema = schema(&[&format!("{table}{strict}")]);
        let table = schema.get("t").unwrap();
        let key = encode_composite_key(&[Value::Integer(1)]);
        let row = encode_row(&[Value::Integer(1), Value::Integer(2), Value::Real(3.0)]);
        let change = |set_list: &[(&str, &str)]| {
            let update = compile(&schema, table, set_list).unwrap();
            let (mut values, mut scratch) = (RowValues::default(), RowEditorScratch::default());
            let mut updater = RowUpdater::new(&update, table, None, &mut values);
            let mut row = row.clone();
            updater.change_row(&key, &mut RowEditor::new(&mut row, &mut scratch))?;
            decode_columns(&row, &[0, 1, 2])
        };
        let changed = change(&[("n", "NULL"), ("r", "7")]).unwrap();
        assert_eq!(changed, [Value::Null, Value::Integer(2), Value::Real(7.0)]);
        // An integer 7 is equal to it, but is stored in another form.
        assert_eq!(changed[2].data_type(), DataType::Real);
        let missing = change(&[("f", "f + NULL")]);
        assert!(matches!(missing, Err(SqlError::NotNullViolation(name)) if name == "f"));
        // Every expression is worked out before one of the values is found missing.
        let both = change(&[("f", "NULL"), ("n", "9223372036854775807 + n")]);
        assert!(matches!(both, Err(SqlError::IntegerOverflow)));
    }
}
