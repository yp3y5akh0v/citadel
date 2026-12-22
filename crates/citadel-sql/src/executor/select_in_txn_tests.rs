use super::*;

fn empty_select() -> SelectStmt {
    SelectStmt {
        columns: vec![SelectColumn::AllColumns],
        from: "t".into(),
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

fn derived(alias: &str) -> Box<DerivedTable> {
    Box::new(DerivedTable {
        query: Box::new(SelectQuery {
            ctes: vec![],
            body: QueryBody::Select(Box::new(empty_select())),
            recursive: false,
        }),
        alias: alias.into(),
        lateral: false,
    })
}

#[test]
fn has_derived_in_stmt_from_subquery() {
    let mut s = empty_select();
    s.from_subquery = Some(derived("d"));
    assert!(has_derived_in_stmt(&s));
}

#[test]
fn has_derived_in_stmt_join_subquery() {
    let mut s = empty_select();
    s.joins.push(JoinClause {
        join_type: JoinType::Inner,
        table: TableRef {
            name: "t".into(),
            alias: None,
            args: None,
        },
        subquery: Some(derived("d")),
        on_clause: None,
    });
    assert!(has_derived_in_stmt(&s));
}

#[test]
fn has_derived_in_stmt_plain_select_false() {
    let s = empty_select();
    assert!(!has_derived_in_stmt(&s));
}
