use super::*;
use crate::types::{QueryResult, Value};

fn qr(columns: Vec<&str>, rows: Vec<Vec<Value>>) -> QueryResult {
    QueryResult {
        columns: columns.into_iter().map(String::from).collect(),
        rows,
    }
}

#[test]
fn apply_view_aliases_renames_in_order() {
    let mut q = qr(vec!["a", "b", "c"], vec![]);
    apply_view_aliases(&mut q, &["x".into(), "y".into(), "z".into()]);
    assert_eq!(q.columns, vec!["x", "y", "z"]);
}

#[test]
fn apply_view_aliases_partial_keeps_remaining() {
    let mut q = qr(vec!["a", "b", "c"], vec![]);
    apply_view_aliases(&mut q, &["x".into()]);
    assert_eq!(q.columns, vec!["x", "b", "c"]);
}

#[test]
fn apply_view_aliases_more_aliases_than_columns_ignored() {
    let mut q = qr(vec!["a"], vec![]);
    apply_view_aliases(&mut q, &["x".into(), "y".into(), "z".into()]);
    assert_eq!(q.columns, vec!["x"]);
}

#[test]
fn apply_view_aliases_empty_aliases_no_change() {
    let mut q = qr(vec!["a", "b"], vec![]);
    apply_view_aliases(&mut q, &[]);
    assert_eq!(q.columns, vec!["a", "b"]);
}
