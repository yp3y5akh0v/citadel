use super::*;
use crate::eval::{eval_expr, EvalCtx, SetIndexes};

/// Values of all types that `=` converts between, many of them equal to another one.
fn values() -> Vec<Value> {
    use DataType::{Date, Interval, Json, Jsonb, Text, Time, Timestamp};
    let interval = |spelled: &str| Value::Text(spelled.into()).coerce_into(Interval).unwrap();
    let array = |element| Value::Array(vec![element].into());
    let mut values = vec![
        Value::Integer(0),
        Value::Integer(7),
        Value::Real(7.0),
        Value::Real(0.5),
        Value::Real(f64::NAN),
        Value::Boolean(true),
        Value::Blob(b"7".to_vec()),
        array(Value::Integer(7)),
        array(Value::Real(f64::NAN)),
        array(Value::Real(-f64::NAN)),
        array(array(Value::Real(f64::NAN))),
        array(interval("1 month")),
        array(interval("30 days")),
    ];
    for spelled in [
        "Ash",
        "ash",
        "ash ",
        "7",
        "7.0",
        "true",
        "2024-05-01",
        "2024-05-01 00:00:00",
        "00:00:00",
        "1 month",
        "30 days",
        "[1,2]",
        "[1, 2]",
        "\"2024-05-01\"",
    ] {
        let read = [Text, Date, Time, Timestamp, Interval, Json, Jsonb]
            .into_iter()
            .filter_map(|data_type| Value::Text(spelled.into()).coerce_into(data_type));
        values.extend(read);
    }
    values
}

/// Each value alone, with the others of its type, and all together.
fn sets() -> Vec<FxHashSet<Value>> {
    let values = values();
    let alone = values
        .iter()
        .map(|value| FxHashSet::from_iter([value.clone()]));
    let of_its_type = values.iter().map(|value| {
        let same_type = |other: &&Value| other.data_type() == value.data_type();
        values.iter().filter(same_type).cloned().collect()
    });
    let together = std::iter::once(values.iter().cloned().collect());
    alone.chain(of_its_type).chain(together).collect()
}

fn assert_finds(lookup: &Lookup, set: &FxHashSet<Value>, probe: &Value) {
    for collation in [None, Some(Collation::NoCase), Some(Collation::Rtrim)] {
        let members = ValueSet {
            values: Cow::Borrowed(set),
            kinds: ConversionFamilies::of(set),
            lookup: Lookup::default(),
            holds_null: false,
            collation,
        };
        let expected = Some(any_equal(probe, set, collation).unwrap());
        for index in [Some(lookup), None] {
            assert_eq!(
                members.probe(probe, false, index).unwrap(),
                expected,
                "{probe:?} under {collation:?} in {set:?}"
            );
        }
    }
}

#[test]
fn a_set_finds_every_value_that_one_of_its_own_equals() {
    let probes = values();
    for set in sets() {
        for probe in &probes {
            assert_finds(&Lookup::default(), &set, probe);
        }
    }
}

#[test]
fn a_set_finds_the_values_of_one_type_after_those_of_another() {
    let probes = values();
    for set in sets() {
        let lookup = Lookup::default();
        for probe in probes.iter().chain(probes.iter().rev()) {
            assert_finds(&lookup, &set, probe);
        }
    }
}

#[test]
fn a_set_reads_a_value_beside_each_of_its_types() {
    let read = |data_type| {
        let day = Value::Text("2024-05-01".into());
        day.coerce_into(data_type).unwrap()
    };
    let (date, timestamp) = (read(DataType::Date), read(DataType::Timestamp));
    // Whatever order a set gives its values in, some of these begin with the text.
    for text in ["a", "b", "c", "d", "e", "f", "g", "h"] {
        let set = FxHashSet::from_iter([Value::Text(text.into()), timestamp.clone()]);
        assert_finds(&Lookup::default(), &set, &date);
    }
}

#[test]
fn probes_borrow_unchanged_keys_and_preserve_grouping() {
    for value in values() {
        let expected = Collation::NoCase.group_key(Collation::Rtrim.fold(value.clone()));
        let key = shared_form(Cow::Borrowed(&value));
        assert!(key.bit_eq(&expected), "{value:?} read as {key:?}");
        if !matches!(value, Value::Text(_)) && !value.has_other_forms() {
            assert!(matches!(key, Cow::Borrowed(_)), "{value:?}");
        }
    }
}

#[test]
fn a_family_holds_only_values_that_read_alike() {
    let text = |spelled: &str| Value::Text(spelled.into());
    let set: FxHashSet<Value> = (0..1_000).map(|n| text(&format!("Name {n}"))).collect();
    let families = Families::beside(DataType::Text, &set);
    let probe = text("NAME 7");
    let found: Vec<_> = families.of_probe(&probe).collect();
    assert_eq!(found, [&text("Name 7")]);
}

#[test]
fn a_compiled_set_keeps_its_lookup_only_for_converted_probes() {
    let values = [Value::Integer(7)].into_iter().collect();
    let kinds = ConversionFamilies::of(&values);
    fn copy<T: Copy>(value: &T) -> T {
        *value
    }
    let members = ValueSet {
        values: Cow::Owned(values),
        kinds: copy(&kinds),
        lookup: Lookup::default(),
        holds_null: true,
        collation: None,
    };
    assert_eq!(
        members.test_truth(&Value::Integer(7), false).unwrap(),
        Some(true)
    );
    assert!(members.lookup.0.get().is_none());
    assert_eq!(
        members.test_truth(&Value::Text("7".into()), false).unwrap(),
        Some(true)
    );
    let first = members.lookup.0.get().unwrap().as_ref();
    assert_eq!(
        members.test_truth(&Value::Text("8".into()), false).unwrap(),
        None
    );
    assert!(std::ptr::eq(
        first,
        members.lookup.0.get().unwrap().as_ref()
    ));
}

fn membership(probe: &str, member: &str, collation: Collation) -> Expr {
    let values = [Value::Text(member.into())].into_iter().collect();
    Expr::InSet {
        expr: Box::new(Expr::Literal(Value::Text(probe.into()))),
        families: ConversionFamilies::of(&values),
        values,
        has_null: false,
        negated: false,
        collation,
    }
}

#[test]
fn direct_evaluation_sees_replaced_members_in_an_expression_and_its_clone() {
    let columns = ColumnMap::new(&[]);
    let ctx = EvalCtx::new(&columns, &[]);
    let answer = |expr: &Expr| eval_expr(expr, &ctx).unwrap();
    let mut original = membership("ASH", "ash", Collation::NoCase);
    assert_eq!(answer(&original), Value::Boolean(true));
    let mut copy = original.clone();

    let Expr::InSet { values, .. } = &mut original else {
        unreachable!()
    };
    values.clear();
    values.insert(Value::Text("elm".into()));
    assert_eq!(answer(&original), Value::Boolean(false));
    assert_eq!(answer(&copy), Value::Boolean(true));

    let Expr::InSet { values, expr, .. } = &mut copy else {
        unreachable!()
    };
    **expr = Expr::Literal(Value::Text("ELM".into()));
    values.insert(Value::Text("elm".into()));
    assert_eq!(answer(&copy), Value::Boolean(true));
    assert_eq!(answer(&original), Value::Boolean(false));
}

#[test]
fn edited_sets_use_the_current_member_types() {
    let mut set = membership("7", "seven", Collation::Binary);
    let Expr::InSet { values, .. } = &mut set else {
        unreachable!()
    };
    values.clear();
    values.insert(Value::Integer(7));
    let columns = ColumnMap::new(&[]);
    let ctx = EvalCtx::new(&columns, &[]);
    assert_eq!(eval_expr(&set, &ctx).unwrap(), Value::Boolean(true));
    let compiled = crate::eval::CompiledExpr::compile(&set, &columns);
    assert_eq!(compiled.eval(&ctx).unwrap(), Value::Boolean(true));
    let nested = Expr::Coalesce(vec![set]);
    let indexes = SetIndexes::new([&nested], &columns);
    assert_eq!(
        indexes.eval(&nested, &ctx, None).unwrap(),
        Value::Boolean(true)
    );
}

#[test]
fn repeated_evaluation_keeps_a_distinct_index_for_each_set() {
    let columns = ColumnMap::new(&[]);
    let ctx = EvalCtx::new(&columns, &[]);
    let miss = membership("ASH", "elm", Collation::NoCase);
    let hit = membership("ASH", "ash", Collation::NoCase);
    let nested = Expr::Coalesce(vec![Expr::Literal(Value::Null), hit]);
    let sets = SetIndexes::new([&miss, &nested], &columns);
    for _ in 0..2 {
        assert_eq!(sets.eval(&miss, &ctx, None).unwrap(), Value::Boolean(false));
        assert_eq!(
            sets.eval(&nested, &ctx, None).unwrap(),
            Value::Boolean(true)
        );
    }
    assert_eq!(sets.0.len(), 2);
    assert!(sets.0.iter().all(|(_, set)| set.lookup.is_built()));
}
