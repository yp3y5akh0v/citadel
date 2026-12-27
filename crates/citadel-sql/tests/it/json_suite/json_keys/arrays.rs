use super::{
    assert_uses_index, database, duplicate, unique_violation, Connection, Value, FIRST, SAME,
};

fn equal_documents(conn: &Connection<'_>) {
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, doc JSON)")
        .unwrap();
    conn.execute(&format!(
        "INSERT INTO items VALUES (1, '{FIRST}'), (2, '{SAME}')"
    ))
    .unwrap();
}

#[test]
fn arrays_in_materialized_views_match_their_elements() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE raw_values (id INTEGER PRIMARY KEY, number REAL)")
        .unwrap();
    for (id, val) in [(1, 3.), (2, -0.0), (3, 0.), (4, 1.)] {
        conn.execute_params(
            "INSERT INTO raw_values VALUES ($1,$2)",
            &[Value::Integer(id), Value::Real(val)],
        )
        .unwrap();
    }
    conn.execute(
        "CREATE MATERIALIZED VIEW lookup AS SELECT id, ARRAY[number] AS a FROM raw_values",
    )
    .unwrap();
    let read = || {
        [
            Value::Integer(3),
            Value::Real(-0.),
            Value::Real(0.),
            Value::Integer(0),
        ]
        .into_iter()
        .map(|p| {
            let bound = Value::Array(vec![p].into());
            conn.query_params("SELECT id FROM lookup WHERE a = $1 ORDER BY id", &[bound])
                .unwrap()
                .rows
        })
        .collect::<Vec<_>>()
    };
    let plain = read();
    assert_eq!(plain[0], [vec![Value::Integer(1)]]);
    assert_eq!(plain[1], [vec![Value::Integer(2)], vec![Value::Integer(3)]]);
    conn.execute("CREATE INDEX lookup_key ON lookup(a)")
        .unwrap();
    assert_eq!(read(), plain);
    assert_uses_index(
        &conn,
        "SELECT id FROM lookup WHERE a = ARRAY[3]",
        &[],
        "lookup_key",
    );
    // A folded key contains an integer. Projection still returns the stored REAL.
    let result = conn
        .query("SELECT a FROM lookup WHERE a = ARRAY[3]")
        .unwrap();
    let Value::Array(values) = &result.rows[0][0] else {
        panic!("expected an array")
    };
    assert!(matches!(&values[0], Value::Real(x) if *x == 3.0));
}

#[test]
fn array_document_expression_keys_follow_document_equality() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    equal_documents(&conn);
    assert_eq!(
        conn.query("SELECT COUNT(DISTINCT ARRAY[doc]) FROM items")
            .unwrap()
            .rows,
        [vec![Value::Integer(1)]]
    );
    unique_violation(&conn, "CREATE UNIQUE INDEX docs_keys ON items (ARRAY[doc])");
}

#[test]
fn array_document_keys_in_materialized_views_follow_document_equality() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    equal_documents(&conn);
    conn.execute(
        "CREATE MATERIALIZED VIEW collection AS SELECT id, ARRAY[doc] AS documents FROM items",
    )
    .unwrap();
    conn.execute("CREATE INDEX by_doc ON collection (documents)")
        .unwrap();
    let sql = format!(
        "SELECT documents FROM collection \
         WHERE documents = ARRAY[CAST('{SAME}' AS JSON)] ORDER BY id"
    );
    assert_uses_index(&conn, &sql, &[], "by_doc");
    let rows = conn.query(&sql).unwrap().rows;
    assert_eq!(
        rows,
        [FIRST, SAME].map(|text| vec![Value::Array(vec![Value::Json(text.into())].into())])
    );
    unique_violation(
        &conn,
        "CREATE UNIQUE INDEX docs_keys ON collection (documents)",
    );
}

#[test]
fn array_document_keys_survive_reopen_and_rebuild() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, doc JSON)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX nested_keys ON items (ARRAY[ARRAY[doc]])")
        .unwrap();
    conn.execute(&format!("INSERT INTO items VALUES(1,'{FIRST}')"))
        .unwrap();
    drop(conn);
    let conn = Connection::open(&db).unwrap();
    let array = Value::Array(vec![Value::Json(SAME.into())].into());
    let lookup = [Value::Array(vec![array].into())];
    let query = "SELECT id FROM items WHERE ARRAY[ARRAY[doc]] = $1";
    assert_uses_index(&conn, query, &lookup, "nested_keys");
    assert_eq!(
        conn.query_params(query, &lookup).unwrap().rows,
        [vec![Value::Integer(1)]]
    );
    let insert = format!("INSERT INTO items VALUES (2,'{SAME}')");
    duplicate(&conn, &insert);
    conn.execute("REINDEX TABLE items").unwrap();
    duplicate(&conn, &insert);
    conn.execute("DELETE FROM items WHERE id=1").unwrap();
    conn.execute(&insert).unwrap();
    assert_eq!(
        conn.query("SELECT CAST(doc AS TEXT) FROM items")
            .unwrap()
            .rows,
        [vec![Value::Text(SAME.into())]]
    );
}

#[test]
fn array_keys_compare_elements_in_their_own_type() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    equal_documents(&conn);
    let key = "CASE WHEN id = 1 THEN ARRAY[doc] ELSE ARRAY[CAST(doc AS JSONB)] END";
    let sql = format!("SELECT COUNT(DISTINCT {key}) FROM items");
    assert_eq!(conn.query(&sql).unwrap().rows, [vec![Value::Integer(2)]]);
    conn.execute(&format!("CREATE UNIQUE INDEX typed ON items ({key})"))
        .unwrap();
    duplicate(&conn, &format!("INSERT INTO items VALUES (3,'{FIRST}')"));
}

#[test]
fn numeric_arrays_keep_their_physical_identity_in_a_view() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE n (id INTEGER PRIMARY KEY, v REAL)")
        .unwrap();
    for (id, v) in [(1, 0.), (2, -0.)] {
        conn.execute_params(
            "INSERT INTO n VALUES($1,$2)",
            &[Value::Integer(id), Value::Real(v)],
        )
        .unwrap();
    }
    conn.execute("CREATE MATERIALIZED VIEW both AS SELECT ARRAY[v] AS a, id FROM n")
        .unwrap();
    for x in [Value::Integer(0), Value::Real(0.), Value::Real(-0.)] {
        assert_eq!(
            conn.query_params(
                "SELECT id FROM both WHERE a = $1 ORDER BY id",
                &[Value::Array(vec![x].into())]
            )
            .unwrap()
            .rows,
            [vec![Value::Integer(1)], vec![Value::Integer(2)]]
        );
    }
    unique_violation(&conn, "CREATE UNIQUE INDEX strict_key ON both(a)");
}
