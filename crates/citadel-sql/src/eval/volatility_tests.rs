use super::*;
use crate::parser::parse_sql_expr;

fn assert_volatility(expected: Volatility, expressions: &[&str]) {
    for sql in expressions {
        let expr = parse_sql_expr(sql).unwrap();
        assert_eq!(Volatility::of(&expr), expected, "{sql}");
    }
}

#[test]
fn an_expression_is_as_stable_as_its_least_stable_part() {
    assert_volatility(
        Volatility::Immutable,
        &[
            "a + $1",
            "UPPER(name)",
            "AGE(a, b)",
            "DATE('2024-01-01', '+1 month', 'floor')",
            "DATETIME(CAST(a AS DATE), 'start of month')",
            "UNIXEPOCH(1700000000, 'unixepoch')",
        ],
    );
    assert_volatility(
        Volatility::StableIfAsked,
        &[
            "DATE(a)",
            "STRFTIME('%Y', a)",
            "DATE('2024-01-01', modifier)",
            "TIMEDIFF('2024-01-01', a)",
            "a > DATE(b)",
        ],
    );
    assert_volatility(
        Volatility::Stable,
        &[
            "NOW()",
            "CURRENT_DATE",
            "LOCALTIME",
            "STATEMENT_TIMESTAMP()",
            "AGE(a)",
            "DATE()",
            "DATE('NOW')",
            "UNIXEPOCH('subsec')",
            "STRFTIME('%Y')",
            "DATE(a, 'localtime')",
            "DATETIME(a, modifier, 'utc')",
            "TIMEDIFF('now', a)",
            "a > NOW() - INTERVAL '1 day'",
        ],
    );
    assert_volatility(
        Volatility::Volatile,
        &[
            "RANDOM()",
            "CLOCK_TIMESTAMP()",
            "CASE WHEN a > NOW() THEN RANDOM() ELSE 1 END",
        ],
    );
}

#[test]
fn a_json_path_is_as_stable_as_what_is_known_of_it() {
    assert_volatility(
        Volatility::Immutable,
        &[
            "JSONB_PATH_EXISTS(j, '$.a')",
            "JSONB_PATH_EXISTS(j, CAST('$.a' AS TEXT))",
            "JSONB_PATH_EXISTS(j, '$.a' COLLATE BINARY)",
            "j @? '$.a'",
            "body @@ TO_TSQUERY('a')",
        ],
    );
    assert_volatility(
        Volatility::Stable,
        &[
            "JSONB_PATH_EXISTS_TZ(j, '$.a')",
            "JSONB_PATH_QUERY_FIRST(j, '$.time_tz()')",
            "JSONB_PATH_EXISTS(j, path)",
            "JSONB_PATH_EXISTS(j, CAST(CAST('$.a' AS TSQUERY) AS TEXT))",
            "JSONB_PATH_EXISTS(j, 'no path')",
            "j @? '$.time_tz()'",
            "j @@ path",
        ],
    );
}
