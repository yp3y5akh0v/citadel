//! Reads the usual forms of ISO 8601 dates and times. Whatever has another form is left to jiff.

use super::{
    days_from_civil, fraction_micros, ymd_to_days, MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MIN,
    MICROS_PER_SEC,
};

/// `YYYY-MM-DD` as days since 1970.
pub(super) fn date(text: &str) -> Option<i32> {
    Unread::all_of(text, Unread::date)
}

/// `HH:MM[:SS[.fraction]]` as microseconds since midnight.
pub(super) fn time(text: &str) -> Option<i64> {
    Unread::all_of(text, Unread::time)
}

/// A date, or a date and a time with `T` or a space between them, which `Z` or `±HH:MM` may
/// follow. Gives the microseconds since 1970 and whether there was such a zone.
pub(super) fn timestamp(text: &str) -> Option<(i64, bool)> {
    Unread::all_of(text, Unread::timestamp)
}

/// The part of a text that is still to be read.
struct Unread<'a>(&'a [u8]);

impl<'a> Unread<'a> {
    fn all_of<T>(text: &'a str, read: impl FnOnce(&mut Self) -> Option<T>) -> Option<T> {
        let mut unread = Self(text.as_bytes());
        let value = read(&mut unread)?;
        unread.0.is_empty().then_some(value)
    }

    fn skip(&mut self, byte: u8) -> Option<()> {
        self.0 = self.0.strip_prefix(&[byte])?;
        Some(())
    }

    /// A number of `N` digits.
    fn number<const N: usize>(&mut self) -> Option<i64> {
        let (digits, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        digits.iter().try_fold(0, |number, digit| {
            let is_digit = digit.is_ascii_digit();
            is_digit.then(|| 10 * number + i64::from(digit - b'0'))
        })
    }

    /// Two digits of a number below a limit.
    fn below(&mut self, limit: i64) -> Option<i64> {
        self.number::<2>().filter(|number| *number < limit)
    }

    fn date(&mut self) -> Option<i32> {
        let year = self.number::<4>().filter(|year| *year > 0)?;
        self.skip(b'-')?;
        let month = self.number::<2>()?;
        self.skip(b'-')?;
        let day = self.number::<2>()?;
        ymd_to_days(year as i32, month as u8, day as u8)
    }

    fn hours_and_minutes(&mut self) -> Option<i64> {
        let hours = self.below(24)?;
        self.skip(b':')?;
        let minutes = self.below(60)?;
        Some(hours * MICROS_PER_HOUR + minutes * MICROS_PER_MIN)
    }

    fn time(&mut self) -> Option<i64> {
        let mut micros = self.hours_and_minutes()?;
        if self.skip(b':').is_some() {
            micros += self.below(60)? * MICROS_PER_SEC;
            if self.skip(b'.').is_some() {
                micros += fraction_micros(self.nanos()?);
            }
        }
        Some(micros)
    }

    /// The digits behind a point, as many as nanoseconds have.
    fn nanos(&mut self) -> Option<i32> {
        let digits = self.0.iter().take_while(|byte| byte.is_ascii_digit());
        let (digits, rest) = self.0.split_at(digits.count());
        if !(1..=9).contains(&digits.len()) {
            return None;
        }
        self.0 = rest;
        let digits = digits.iter().map(|digit| i32::from(digit - b'0'));
        let missing = 9 - digits.len() as u32;
        Some(digits.fold(0, |number, digit| 10 * number + digit) * 10_i32.pow(missing))
    }

    fn timestamp(&mut self) -> Option<(i64, bool)> {
        let midnight = i64::from(self.date()?) * MICROS_PER_DAY;
        if self.skip(b'T').or_else(|| self.skip(b' ')).is_none() {
            return Some((midnight, false));
        }
        let shown = midnight + self.time()?;
        if self.0.is_empty() {
            return Some((shown, false));
        }
        let instant = shown - self.ahead_of_utc()?;
        // In UTC it may still be the year before, which has no number.
        let is_numbered = instant >= days_from_civil(1, 1, 1) * MICROS_PER_DAY;
        is_numbered.then_some((instant, true))
    }

    /// `Z` or `±HH:MM` in microseconds.
    fn ahead_of_utc(&mut self) -> Option<i64> {
        if self.skip(b'Z').is_some() {
            Some(0)
        } else if self.skip(b'-').is_some() {
            self.hours_and_minutes().map(|behind| -behind)
        } else {
            self.skip(b'+')?;
            self.hours_and_minutes()
        }
    }
}
