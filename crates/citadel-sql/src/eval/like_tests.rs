use super::*;

/// LIKE by its definition.
fn is_like(text: &[char], pattern: &[char], escape: Option<char>) -> bool {
    match pattern {
        [] => text.is_empty(),
        [mark, literal, rest @ ..] if Some(*mark) == escape => {
            let begins = |first: &char| first.eq_ignore_ascii_case(literal);
            text.first().is_some_and(begins) && is_like(&text[1..], rest, escape)
        }
        ['%', rest @ ..] => (0..=text.len()).any(|at| is_like(&text[at..], rest, escape)),
        ['_', rest @ ..] => !text.is_empty() && is_like(&text[1..], rest, escape),
        [literal, rest @ ..] => {
            let begins = |first: &char| first.eq_ignore_ascii_case(literal);
            text.first().is_some_and(begins) && is_like(&text[1..], rest, escape)
        }
    }
}

/// Every text of these characters that is at most `most` long.
fn texts(characters: &[char], most: usize) -> Vec<Vec<char>> {
    let mut texts = vec![Vec::new()];
    let mut longest = 0;
    for _ in 0..most {
        let next = texts.len();
        for at in longest..next {
            for &character in characters {
                let mut longer = texts[at].clone();
                longer.push(character);
                texts.push(longer);
            }
        }
        longest = next;
    }
    texts
}

#[test]
fn a_pattern_matches_what_its_definition_says() {
    let texts = texts(&['a', 'B', '%', 'é'], 4);
    for escape in [None, Some('!'), Some('%'), Some('_')] {
        for pattern in self::texts(&['a', 'b', '%', '_', 'é', '!'], 4) {
            let spelled = String::from_iter(&pattern);
            let like = LikePattern::new(&spelled, escape);
            for text in &texts {
                let input = String::from_iter(text);
                let expected = is_like(text, &pattern, escape);
                let dynamic = matches_pattern(tokens(&spelled, escape), &input);
                assert_eq!(
                    (like.matches(&input), dynamic),
                    (expected, expected),
                    "{input:?} LIKE {spelled:?} ESCAPE {escape:?}"
                );
            }
        }
    }
}

#[test]
fn a_pattern_is_taken_from_texts_and_null_ones() {
    let text = |text: &str| Value::Text(text.into());
    let of = |pattern: &Value, escape: Option<&Value>| LikePattern::of(pattern, escape);
    assert_eq!(of(&Value::Null, Some(&text(""))).unwrap(), None);
    assert_eq!(of(&text("a"), Some(&Value::Null)).unwrap(), None);
    assert!(of(&text("a%"), Some(&text("!"))).unwrap().is_some());
    for (pattern, escape) in [
        (Value::Integer(1), None),
        (text("a"), Some(Value::Integer(1))),
        (text("a"), Some(text(""))),
        (text("a"), Some(text("!!"))),
        (text(&"a".repeat(MAX_PATTERN_LEN + 1)), None),
    ] {
        assert!(of(&pattern, escape.as_ref()).is_err(), "{escape:?}");
    }
}
