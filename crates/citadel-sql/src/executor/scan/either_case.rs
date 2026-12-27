//! Seek between ASCII case variants of a LIKE prefix in a binary index.
//! Decide where to resume from the last key read, so a long prefix never
//! requires enumerating all of its spellings.

use citadel_core::key::prefix_end;

use super::{ReadOrder, TableRead};
use crate::encoding::text_key_start;
use crate::error::Result;
use crate::parser::Expr;
use crate::planner::{text_within_bounds, ScanPlan};
use crate::types::TableSchema;

/// Scanning a short gap costs less than starting another range scan.
const KEYS_BEFORE_JUMP: usize = 8;

/// The start of a text in keys that begin with the same components.
pub(super) struct EitherCase {
    /// How many bytes the components take.
    offset: usize,
    /// The bytes of the text in the keys, with its letters in upper case and in lower case.
    upper: Vec<u8>,
    lower: Vec<u8>,
}

/// Where a key stands to those that hold the text.
#[derive(Debug, PartialEq)]
enum Place {
    Among,
    /// The next possible prefix in scan order differs first at this byte.
    /// Complete the prefix with the first suffix in scan order.
    Before(usize, u8),
    After,
}

impl EitherCase {
    /// The one that a pattern of `condition` asks for within the bounds of `plan`.
    pub(super) fn of(schema: &TableSchema, plan: &ScanPlan, condition: &Expr) -> Option<Self> {
        let text = text_within_bounds(schema, plan, condition)?;
        let offset = match plan {
            ScanPlan::IndexScan { prefix, .. } => prefix.len(),
            _ => 0,
        };
        Some(Self::new(offset, &text))
    }

    fn new(offset: usize, text: &str) -> Self {
        Self {
            offset,
            upper: text_key_start(&text.to_ascii_uppercase()),
            lower: text_key_start(&text.to_ascii_lowercase()),
        }
    }

    /// Passes `visit` the entries of `start..end` whose keys hold the text.
    pub(super) fn scan(
        &self,
        txn: &mut impl TableRead,
        table: &[u8],
        (start, end): (&[u8], Option<&[u8]>),
        order: ReadOrder,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut resume: Option<Vec<u8>> = None;
        loop {
            let mut next = None;
            let mut others = 0;
            let step = |key: &[u8], value: &[u8]| match self.step(key, order, &mut others) {
                None => Ok(true),
                Some(Place::Among) => visit(key, value),
                Some(Place::Before(at, letter)) => {
                    next = Some(self.bound(key, at, letter, order));
                    Ok(false)
                }
                Some(Place::After) => Ok(false),
            };
            match order {
                ReadOrder::Forward => {
                    txn.scan_range(table, resume.as_deref().unwrap_or(start), end, step)?;
                }
                ReadOrder::Backward => {
                    txn.scan_back(table, start, resume.as_deref().or(end), step)?;
                }
            }
            let Some(bound) = next else {
                return Ok(());
            };
            if bound.as_slice() <= start || end.is_some_and(|end| end <= bound.as_slice()) {
                return Ok(());
            }
            resume = Some(bound);
        }
    }

    /// No action for a short gap. Matches reset the run of unrelated keys.
    fn step(&self, key: &[u8], order: ReadOrder, skipped: &mut usize) -> Option<Place> {
        let place = self.place(key, order);
        match place {
            Place::Among => *skipped = 0,
            Place::Before(..) => {
                *skipped += 1;
                if *skipped < KEYS_BEFORE_JUMP {
                    return None;
                }
            }
            Place::After => {}
        }
        Some(place)
    }

    /// The first and last spelling in traversal order, including the text tag.
    fn spellings(&self, order: ReadOrder) -> (&[u8], &[u8]) {
        match order {
            ReadOrder::Forward => (&self.upper, &self.lower),
            ReadOrder::Backward => (&self.lower, &self.upper),
        }
    }

    fn place(&self, key: &[u8], order: ReadOrder) -> Place {
        let held = &key[self.offset..];
        let (first, last) = self.spellings(order);
        // If both variants lie behind us, advance the last letter with a
        // remaining alternative. At a gap the rest starts at its first variant.
        let mut carry = Place::After;
        for (at, (&a, &b)) in first.iter().zip(last).enumerate() {
            match held.get(at).copied() {
                Some(byte) if byte == b => {}
                Some(byte) if byte == a => carry = Place::Before(at, b),
                byte => {
                    // The end of a key precedes every byte in ascending order.
                    let past = |value| match order {
                        ReadOrder::Forward => byte > Some(value),
                        ReadOrder::Backward => byte < Some(value),
                    };
                    if past(b) {
                        return carry;
                    }
                    return Place::Before(at, if past(a) { b } else { a });
                }
            }
        }
        Place::Among
    }

    /// A forward scan includes its start. A backward scan excludes its
    /// end, so it must resume just above the entire matching prefix.
    fn bound(&self, key: &[u8], at: usize, letter: u8, order: ReadOrder) -> Vec<u8> {
        let (first, _) = self.spellings(order);
        let prefix = [&key[..self.offset + at], &[letter], &first[at + 1..]].concat();
        match order {
            ReadOrder::Forward => prefix,
            ReadOrder::Backward => prefix_end(&prefix).expect("a text tag is below 0xff"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoding::encode_composite_key;
    use crate::types::Value;

    #[test]
    fn a_jump_requires_consecutive_misses() {
        let prefix = EitherCase::new(0, "ab");
        let mut skipped = 0;
        let mut step =
            |key: &str| prefix.step(&text_key_start(key), ReadOrder::Forward, &mut skipped);
        for i in 1..KEYS_BEFORE_JUMP {
            assert_eq!(step(&format!("AF{i}")), None);
        }
        assert_eq!(step("Abcd"), Some(Place::Among));
        for i in 1..KEYS_BEFORE_JUMP {
            assert_eq!(step(&format!("AZ{i}")), None);
        }
        assert!(matches!(step("AZx"), Some(Place::Before(..))));
    }

    /// Every text of these characters that is at most three long.
    fn texts() -> Vec<String> {
        let mut texts = vec![String::new()];
        for start in 0..1 + 6 + 36 {
            for character in ['A', 'B', '[', 'a', 'b', 'é'] {
                let longer = format!("{}{character}", texts[start]);
                texts.push(longer);
            }
        }
        texts
    }

    #[test]
    fn a_key_is_followed_by_the_next_that_holds_the_text() {
        let offset = encode_composite_key(&[Value::Integer(7)]).len();
        let key = |text: &String| {
            encode_composite_key(&[Value::Integer(7), Value::Text(text.as_str().into())])
        };
        let mut keys: Vec<_> = texts().into_iter().map(|text| (key(&text), text)).collect();
        keys.sort();
        for order in [ReadOrder::Forward, ReadOrder::Backward] {
            if order == ReadOrder::Backward {
                keys.reverse();
            }
            for text in texts().iter().filter(|text| text.chars().count() < 3) {
                let wanted = EitherCase::new(offset, text);
                let begins = |other: &str| {
                    let start = other.get(..text.len());
                    start.is_some_and(|start| start.eq_ignore_ascii_case(text))
                };
                for (at, (key, _)) in keys.iter().enumerate() {
                    let expected = keys[at..].iter().find(|(_, other)| begins(other));
                    let reached = match wanted.place(key, order) {
                        Place::Among => Some(&keys[at]),
                        Place::Before(at, letter) => {
                            let bound = wanted.bound(key, at, letter, order);
                            keys.iter().find(|(key, _)| match order {
                                ReadOrder::Forward => *key >= bound,
                                ReadOrder::Backward => *key < bound,
                            })
                        }
                        Place::After => None,
                    };
                    assert_eq!(
                        reached, expected,
                        "{order:?} {text:?} from {:?}",
                        keys[at].1
                    );
                }
            }
        }
    }
}
