//! LIKE and ILIKE match ASCII letters in either case.

use super::resolve_literal;
use crate::error::{Result, SqlError};
use crate::parser::Expr;
use crate::types::Value;

const MAX_PATTERN_LEN: usize = 10_000;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Token {
    Literal(char),
    AnyCharacter,
    AnyText,
}

/// A pattern used on many rows. Dynamic patterns feed the same matcher
/// directly from their characters, without allocating a token list per row.
#[derive(Debug, PartialEq)]
pub(crate) struct LikePattern(Vec<Token>);

impl LikePattern {
    /// Leave invalid patterns to the first row that evaluates them.
    pub(crate) fn of_constants(pattern: &Expr, escape: Option<&Expr>) -> Option<Self> {
        let pattern = resolve_literal(pattern)?;
        let escape = match escape {
            Some(escape) => Some(resolve_literal(escape)?),
            None => None,
        };
        Self::of(&pattern, escape.as_ref()).ok()?
    }

    fn of(pattern: &Value, escape: Option<&Value>) -> Result<Option<Self>> {
        Ok(operands(pattern, escape)?.map(|(text, escape)| Self::new(text, escape)))
    }

    fn new(pattern: &str, escape: Option<char>) -> Self {
        Self(tokens(pattern, escape).collect())
    }

    /// The literal text before the first unescaped wildcard.
    pub(crate) fn prefix(&self) -> Option<String> {
        let prefix: String = self
            .0
            .iter()
            .map_while(|token| match token {
                Token::Literal(c) => Some(*c),
                _ => None,
            })
            .collect();
        (!prefix.is_empty()).then_some(prefix)
    }

    pub(crate) fn matches(&self, text: &str) -> bool {
        matches_pattern(self.0.iter().copied(), text)
    }
}

fn tokens(pattern: &str, escape: Option<char>) -> impl Iterator<Item = Token> + Clone + '_ {
    let mut chars = pattern.chars();
    std::iter::from_fn(move || {
        let c = chars.next()?;
        if escape == Some(c) {
            if let Some(literal) = chars.next() {
                return Some(Token::Literal(literal));
            }
        }
        Some(match c {
            '%' => Token::AnyText,
            '_' => Token::AnyCharacter,
            _ => Token::Literal(c),
        })
    })
}

/// Only the last percent sign needs a retry point. Once the following
/// segment matches, an earlier match leaves at least as much input for
/// the rest of the pattern as a later one would.
fn matches_pattern(mut pattern: impl Iterator<Item = Token> + Clone, text: &str) -> bool {
    let mut input = text.chars();
    let mut retry = None;
    loop {
        match pattern.next() {
            Some(Token::AnyText) => {
                if pattern.clone().next().is_none() {
                    return true;
                }
                retry = Some((pattern.clone(), input.clone()));
                continue;
            }
            Some(Token::AnyCharacter) if input.next().is_some() => continue,
            Some(Token::Literal(c)) if input.next().is_some_and(|t| t.eq_ignore_ascii_case(&c)) => {
                continue
            }
            None if input.as_str().is_empty() => return true,
            _ => {}
        }
        // Let the last percent sign consume one more Unicode character.
        let Some((suffix, rest)) = &mut retry else {
            return false;
        };
        if rest.next().is_none() {
            return false;
        }
        pattern = suffix.clone();
        input = rest.clone();
    }
}

pub(super) fn evaluate(
    value: &Value,
    pattern: &Value,
    escape: Option<&Value>,
    negated: bool,
) -> Result<Value> {
    if value.is_null() || pattern.is_null() {
        return Ok(Value::Null);
    }
    let text = text_of(value)?;
    let Some((pattern, escape)) = operands(pattern, escape)? else {
        return Ok(Value::Null);
    };
    Ok(Value::Boolean(
        matches_pattern(tokens(pattern, escape), text) != negated,
    ))
}

fn operands<'a>(
    pattern: &'a Value,
    escape: Option<&Value>,
) -> Result<Option<(&'a str, Option<char>)>> {
    if pattern.is_null() {
        return Ok(None);
    }
    let pattern = text_of(pattern)?;
    if pattern.len() > MAX_PATTERN_LEN {
        return Err(SqlError::InvalidValue(format!(
            "LIKE pattern too long ({} bytes, max {MAX_PATTERN_LEN})",
            pattern.len()
        )));
    }
    let escape = match escape {
        None => None,
        Some(Value::Null) => return Ok(None),
        Some(escape) => Some(single_character(text_of(escape)?)?),
    };
    Ok(Some((pattern, escape)))
}

/// The text of an operand of LIKE.
pub(super) fn text_of(value: &Value) -> Result<&str> {
    match value {
        Value::Text(text) => Ok(text),
        _ => Err(SqlError::TypeMismatch {
            expected: "TEXT".into(),
            got: value.data_type().to_string(),
        }),
    }
}

fn single_character(text: &str) -> Result<char> {
    let mut characters = text.chars();
    match (characters.next(), characters.next()) {
        (Some(character), None) => Ok(character),
        _ => Err(SqlError::InvalidValue(
            "ESCAPE must be a single character".into(),
        )),
    }
}

#[cfg(test)]
#[path = "like_tests.rs"]
mod tests;
