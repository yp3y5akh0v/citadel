use super::*;

#[test]
fn explain_subqueries_appends_one_line_per_subquery() {
    for (condition, count) in [
        ("1", 0),
        ("(SELECT 1)", 1),
        ("(SELECT (SELECT 1))", 1),
        ("EXISTS (SELECT 1)", 1),
        ("x = ANY (SELECT 1)", 1),
        ("x = (SELECT 1)", 1),
        ("(SELECT 1) = (SELECT 2)", 2),
        ("(SELECT 1) IN (SELECT 2)", 2),
        ("x = ANY (ARRAY[(SELECT 1), (SELECT 2)])", 2),
        ("COALESCE((SELECT 1), (SELECT 2), (SELECT 3))", 3),
        ("(SELECT 1) COLLATE NOCASE LIKE (SELECT 2)", 2),
        (
            "CASE (SELECT 1) WHEN (SELECT 2) THEN (SELECT 3) ELSE (SELECT 4) END",
            4,
        ),
    ] {
        let expr = parse_sql_expr(condition).unwrap();
        let mut lines = Vec::new();
        explain_subqueries([&expr], &mut lines);
        assert_eq!(lines, vec!["SUBQUERY"; count], "{condition}");
    }
}
