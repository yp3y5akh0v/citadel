use super::*;

fn parsed(sql: &str) -> Expr {
    parse_sql_expr(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// Columns by their name, a subquery as `?`, any other expression as `_`.
fn shown(part: Part<'_>) -> String {
    match part {
        Part::Expr(Expr::Column(name)) => name.clone(),
        Part::Expr(_) => "_".into(),
        Part::Subquery(_) => "?".into(),
    }
}

/// The parts of an expression, which are the same for a visit that may change them.
fn parts(mut expr: Expr) -> String {
    let mut parts = Vec::new();
    assert!(expr.all_parts(|part| {
        parts.push(shown(part));
        true
    }));
    let mut parts_to_change = Vec::new();
    let Ok(()) = expr.try_for_each_part_mut(&mut |part| {
        parts_to_change.push(shown(match part {
            PartMut::Expr(expr) => Part::Expr(expr),
            PartMut::Subquery(subquery) => Part::Subquery(subquery),
        }));
        Ok::<(), Infallible>(())
    });
    assert_eq!(parts_to_change, parts);
    parts.join(" ")
}

fn name_of(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column(name) => Some(name.clone()),
        _ => None,
    }
}

fn own_columns(expr: &Expr) -> Vec<String> {
    let mut names = Vec::new();
    expr.for_each(&mut |expr| names.extend(name_of(expr)));
    names
}

fn all_columns(expr: &Expr) -> Vec<String> {
    let mut names = Vec::new();
    visit_expr(expr, &mut |expr| names.extend(name_of(expr)));
    names
}

#[test]
fn every_kind_of_expression_gives_its_parts_in_the_order_they_are_written() {
    for (sql, expected) in [
        ("a", ""),
        ("1", ""),
        ("COUNT(*)", ""),
        ("a + b", "a b"),
        ("a IS DISTINCT FROM b", "a b"),
        ("-a", "a"),
        ("NOT a", "a"),
        ("a IS NULL", "a"),
        ("a IS NOT NULL", "a"),
        ("CAST(a AS TEXT)", "a"),
        ("a COLLATE NOCASE", "a"),
        ("SUBSTR(a, b, 1)", "a b _"),
        ("SUM(a) FILTER (WHERE b)", "a b"),
        ("COALESCE(a, b, c)", "a b c"),
        ("ARRAY[a, b]", "a b"),
        ("a IN (b, c)", "a b c"),
        ("a IN (SELECT b FROM t)", "a ?"),
        ("EXISTS (SELECT b FROM t)", "?"),
        ("(SELECT b FROM t)", "?"),
        ("a = ANY (SELECT b FROM t)", "a ?"),
        ("a > ALL (b)", "a b"),
        ("a BETWEEN b AND c", "a b c"),
        ("a LIKE b", "a b"),
        ("a LIKE b ESCAPE '!'", "a b _"),
        ("CASE WHEN a THEN b END", "a b"),
        (
            "CASE a WHEN b THEN c WHEN d THEN e ELSE f END",
            "a b c d e f",
        ),
        ("ROW_NUMBER() OVER ()", ""),
        (
            "SUM(a) OVER (PARTITION BY b ORDER BY c ROWS BETWEEN d PRECEDING AND e FOLLOWING)",
            "a b c d e",
        ),
    ] {
        let expr = parsed(sql);
        assert_eq!(expr.subquery().is_some(), expected.contains('?'), "{sql}");
        assert_eq!(parts(expr), expected, "{sql}");
    }
    let values = rustc_hash::FxHashSet::default();
    let in_set = Expr::InSet {
        expr: Box::new(parsed("a")),
        families: crate::eval::ConversionFamilies::of(&values),
        values,
        has_null: false,
        negated: false,
        collation: Collation::Binary,
    };
    assert_eq!(parts(in_set), "a");
}

#[test]
fn a_visit_of_the_parts_stops_at_the_first_error() {
    let mut visited = 0;
    let stopped = parsed("COALESCE(a, b, c)").try_for_each_part(&mut |part| {
        visited += 1;
        match shown(part).as_str() {
            "b" => Err("here"),
            _ => Ok(()),
        }
    });
    assert_eq!((stopped, visited), (Err("here"), 2));
}

#[test]
fn only_visit_expr_enters_subqueries() {
    let expr = parsed("a + (SELECT b FROM t WHERE c = 1) * UPPER(d)");
    assert_eq!(own_columns(&expr), ["a", "d"]);
    assert_eq!(all_columns(&expr), ["a", "b", "c", "d"]);
    let has = |wanted: &str| expr.any(&mut |expr| name_of(expr).as_deref() == Some(wanted));
    assert!(has("d"));
    assert!(!has("b"));
}

#[test]
fn what_replaces_an_expression_is_not_replaced_again() {
    let mut expr = parsed("MAX(a) + UPPER(MAX(MAX(b))) + (SELECT MAX(c) FROM t)");
    let mut replaced = Vec::new();
    expr.replace(&mut |expr| {
        let by = match expr {
            Expr::Function { name, .. } if name == "MAX" => "UPPER(MIN(y))",
            Expr::Function { name, .. } if name == "MIN" => "z",
            _ => return None,
        };
        replaced.push(expr_display_name(expr));
        Some(parsed(by))
    });
    assert_eq!(replaced, ["MAX(a)", "MAX(MAX(b))"]);
    assert_eq!(all_columns(&expr), ["y", "y", "c"]);
}

#[test]
fn every_clause_of_a_statement_is_visited() {
    for (sql, count) in [
        (
            "WITH q AS (SELECT $1) SELECT $2, a FROM (SELECT $3 AS a) AS d JOIN t ON $4 \
             WHERE $5 GROUP BY $6 HAVING $7 ORDER BY $8 LIMIT $9 OFFSET $10",
            10,
        ),
        ("SELECT $1 UNION SELECT $2 ORDER BY 1 LIMIT $3 OFFSET $4", 4),
        (
            "INSERT INTO t VALUES ($1, $2), ($3, $4) ON CONFLICT (a) DO UPDATE SET b = $5 \
             WHERE $6 RETURNING $7",
            7,
        ),
        ("INSERT INTO t SELECT $1 RETURNING $2", 2),
        ("UPDATE t SET a = $1, b = $2 WHERE $3 RETURNING $4", 4),
        ("DELETE FROM t WHERE $1 RETURNING $2", 2),
        ("EXPLAIN DELETE FROM t WHERE $1", 1),
        (
            "WITH q AS (UPDATE t SET a = $1 WHERE $2 RETURNING $3) SELECT $4 FROM q",
            4,
        ),
        ("SELECT * FROM json_each($1) WHERE $2", 2),
        (
            "SELECT * FROM t JOIN (SELECT $1 AS a) AS d ON $2 JOIN json_each($3) AS j ON $4",
            4,
        ),
        (
            "SELECT * FROM JSON_TABLE($1, '$[*]' COLUMNS (a INTEGER PATH '$')) AS j WHERE $2",
            2,
        ),
    ] {
        let statement = parse_sql(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let mut parameters = Vec::new();
        visit_statement(&statement, &mut |expr| {
            if let Expr::Parameter(number) = expr {
                parameters.push(*number);
            }
        });
        parameters.sort_unstable();
        assert_eq!(parameters, (1..=count).collect::<Vec<_>>(), "{sql}");
    }
}
