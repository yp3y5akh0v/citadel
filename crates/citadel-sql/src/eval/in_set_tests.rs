use super::*;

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

fn assert_finds(families: &ConversionFamilies, set: &FxHashSet<Value>, probe: &Value) {
    for collation in [None, Some(Collation::NoCase), Some(Collation::Rtrim)] {
        assert_eq!(
            families.contain(set, probe, collation).unwrap(),
            any_equal(probe, set, collation).unwrap(),
            "{probe:?} under {collation:?} in {set:?}"
        );
    }
}

#[test]
fn a_set_finds_every_value_that_one_of_its_own_equals() {
    let probes = values();
    for set in sets() {
        for probe in &probes {
            assert_finds(&ConversionFamilies::of(&set), &set, probe);
        }
    }
}

#[test]
fn a_set_finds_the_values_of_one_type_after_those_of_another() {
    let probes = values();
    for set in sets() {
        let families = ConversionFamilies::of(&set);
        for probe in probes.iter().chain(probes.iter().rev()) {
            assert_finds(&families, &set, probe);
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
        assert_finds(&ConversionFamilies::of(&set), &set, &date);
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
