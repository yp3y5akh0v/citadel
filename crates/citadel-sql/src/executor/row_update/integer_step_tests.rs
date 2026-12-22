use super::*;
use crate::eval::{eval_expr, with_scoped_params, ColumnMap, EvalCtx};
use crate::parser::parse_sql_expr;
use crate::types::{Collation, ColumnDef, DataType};

fn step(sql: &str) -> Option<IntegerStep> {
    IntegerStep::of(&parse_sql_expr(sql).unwrap(), "v")
}

#[test]
fn a_step_sets_a_column_or_calculates_with_it() {
    use IntegerStep::{Add, Multiply, Set, Subtract};
    use Operand::{Literal, Parameter};
    for (sql, expected) in [
        ("5", Some(Set(Literal(5)))),
        ("$2", Some(Set(Parameter(2)))),
        ("v + 3", Some(Add(Literal(3)))),
        ("3 + v", Some(Add(Literal(3)))),
        ("v - $1", Some(Subtract(Parameter(1)))),
        ("v * 4", Some(Multiply(Literal(4)))),
        ("4 * v", Some(Multiply(Literal(4)))),
        ("3 - v", None),
        ("v / 2", None),
        ("w + 3", None),
        ("v + w", None),
        ("v + 1.5", None),
        ("v + 1 + 1", None),
        ("'5'", None),
        ("NULL", None),
    ] {
        assert_eq!(step(sql), expected, "{sql}");
    }
}

#[test]
fn a_step_gives_what_the_evaluator_gives() {
    let column = ColumnDef {
        name: "v".into(),
        data_type: DataType::Integer,
        nullable: true,
        position: 0,
        default_expr: None,
        default_sql: None,
        check_expr: None,
        check_sql: None,
        check_name: None,
        is_with_timezone: false,
        generated_expr: None,
        generated_sql: None,
        generated_kind: None,
        collation: Collation::Binary,
    };
    let names = ColumnMap::new(&[column]);
    let (least, greatest) = (i64::MIN, i64::MAX);
    let integers = [5, 0, greatest, greatest - 1, greatest / 2, least, least + 1];
    let others = [
        Value::Null,
        Value::Real(1.5),
        Value::Text("not numeric".into()),
    ];
    let integers = integers.into_iter().map(Value::Integer);
    let values: Vec<Value> = integers.chain(others).collect();
    let mut overflows = 0;
    for sql in [
        "7", "$1", "v + 1", "1 + v", "v - 1", "v * 2", "2 * v", "v + $1", "$1 + v", "v - $1",
        "v * $1", "$1 * v",
    ] {
        let expr = parse_sql_expr(sql).unwrap();
        let step = step(sql).unwrap();
        for (parameter, value) in values
            .iter()
            .flat_map(|parameter| values.iter().map(move |value| (parameter, value)))
        {
            let shape = format!("{sql} for {value:?} and {parameter:?}");
            with_scoped_params(std::slice::from_ref(parameter), || {
                let row = std::slice::from_ref(value);
                let evaluated = eval_expr(&expr, &EvalCtx::new(&names, row));
                let evaluated = evaluated.map_err(|error| error.to_string());
                let is_integer = |value: &Value| matches!(value, Value::Integer(_));
                let Some(result) = step.apply(value) else {
                    assert!(!is_integer(value) || !is_integer(parameter), "{shape}");
                    return;
                };
                overflows += usize::from(result.is_err());
                let result = result.map_err(|error| error.to_string());
                assert_eq!(result, evaluated, "{shape}");
            });
        }
    }
    assert!(overflows > 20, "{overflows} overflows");
}
