use super::*;
use crate::parser::{SelectColumn, SelectStmt};

fn empty_select(from: &str) -> SelectStmt {
    SelectStmt {
        columns: vec![SelectColumn::AllColumns],
        from: from.into(),
        from_alias: None,
        from_subquery: None,
        from_args: None,
        from_json_table: None,
        joins: vec![],
        distinct: false,
        where_clause: None,
        order_by: vec![],
        limit: None,
        offset: None,
        group_by: vec![],
        having: None,
    }
}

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
        let mut select = empty_select("t");
        select.where_clause = Some(crate::parser::parse_sql_expr(condition).unwrap());
        let mut lines = Vec::new();
        explain_subqueries(&select, &mut lines);
        assert_eq!(lines, vec!["SUBQUERY"; count], "{condition}");
    }
}
