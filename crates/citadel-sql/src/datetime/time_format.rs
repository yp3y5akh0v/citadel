//! Dates and times written in a format such as `%Y-%m-%d %H:%M`.

use core::fmt::NumBuffer;

use jiff::civil::{Date, DateTime, Time};
use jiff::fmt::strtime::BrokenDownTime;
use jiff::tz::TimeZone;
use jiff::Timestamp;

use super::moment::julian_day;
use super::{
    civil_from_days, days_from_civil, is_infinity_ts, iso_week, iso_weekday, micros_to_hmsn,
    ts_split, MICROS_PER_SEC,
};
use crate::error::{Result, SqlError};

/// With `subsec` the seconds since 1970 have a fraction.
pub(super) fn format(micros: i64, format: &str, subsec: bool) -> Result<String> {
    if is_infinity_ts(micros) {
        return Err(SqlError::InvalidValue(
            "STRFTIME is not defined for infinite timestamps".into(),
        ));
    }
    let invalid = |reason: String| {
        SqlError::InvalidValue(format!("strftime: invalid format '{format}': {reason}"))
    };
    let time = BrokenDown::of(micros, subsec);
    let mut text = String::with_capacity(2 * format.len());
    let mut rest = format;
    while let Some(at) = rest.find('%') {
        let (before, directive) = rest.split_at(at);
        text.push_str(before);
        let letter = directive[1..].chars().next();
        let letter = letter.ok_or_else(|| invalid("no letter behind the last '%'".into()))?;
        if time.write(letter, &mut text).is_some() {
            rest = &directive[2..];
            continue;
        }
        let end = directive.find(|c: char| c.is_ascii_alphabetic());
        let end = end.ok_or_else(|| invalid(format!("no letter in '{directive}'")))? + 1;
        let (directive, after) = directive.split_at(end);
        text.push_str(&time.write_by_library(directive).map_err(invalid)?);
        rest = after;
    }
    text.push_str(rest);
    Ok(text)
}

struct BrokenDown {
    /// Since 1970, as the next field.
    micros: i64,
    days: i64,
    year: i64,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    fraction: u32,
    subsec: bool,
}

impl BrokenDown {
    fn of(micros: i64, subsec: bool) -> Self {
        let (days, time) = ts_split(micros);
        let (year, month, day) = civil_from_days(days.into());
        let (hour, minute, second, fraction) = micros_to_hmsn(time);
        Self {
            micros,
            days: days.into(),
            year,
            month,
            day,
            hour,
            minute,
            second,
            fraction,
            subsec,
        }
    }

    /// Monday is 1 and Sunday 7.
    fn weekday(&self) -> i64 {
        iso_weekday(self.days)
    }

    /// The first of January is 0.
    fn day_of_year(&self) -> i64 {
        self.days - days_from_civil(self.year, 1, 1)
    }

    /// The week of the year, whose first day is so many days ago. The days before the first whole
    /// week are in week 0.
    fn week(&self, days_ago: i64) -> i64 {
        (self.day_of_year() + 7 - days_ago) / 7
    }

    fn hour_of_12(&self) -> u8 {
        (self.hour + 11) % 12 + 1
    }

    /// Writes what a letter stands for. None for a directive that is left to jiff.
    fn write(&self, letter: char, text: &mut String) -> Option<()> {
        match letter {
            'd' => pad(text, self.day, 2, '0'),
            'e' => pad(text, self.day, 2, ' '),
            'f' => {
                pad(text, self.second, 2, '0');
                text.push('.');
                pad(text, self.fraction / 1000, 3, '0');
            }
            'F' => self.write_all("Y-m-d", text),
            'g' => pad(text, iso_week(self.days).0 % 100, 2, '0'),
            'G' => pad(text, iso_week(self.days).0, 4, '0'),
            'H' => pad(text, self.hour, 2, '0'),
            'I' => pad(text, self.hour_of_12(), 2, '0'),
            'j' => pad(text, self.day_of_year() + 1, 3, '0'),
            'J' => text.push_str(&with_sixteen_digits(julian_day(self.micros))),
            'k' => pad(text, self.hour, 2, ' '),
            'l' => pad(text, self.hour_of_12(), 2, ' '),
            'm' => pad(text, self.month, 2, '0'),
            'M' => pad(text, self.minute, 2, '0'),
            'p' => text.push_str(if self.hour < 12 { "AM" } else { "PM" }),
            'P' => text.push_str(if self.hour < 12 { "am" } else { "pm" }),
            'R' => self.write_all("H:M", text),
            's' if self.subsec => {
                let seconds = self.micros.div_euclid(1000) as f64 / 1000.0;
                text.push_str(&format!("{seconds:.3}"));
            }
            's' => pad(text, self.micros.div_euclid(MICROS_PER_SEC), 1, '0'),
            'S' => pad(text, self.second, 2, '0'),
            'T' => self.write_all("H:M:S", text),
            'u' => pad(text, self.weekday(), 1, '0'),
            'U' => pad(text, self.week(self.weekday() % 7), 2, '0'),
            'V' => pad(text, iso_week(self.days).1, 2, '0'),
            'w' => pad(text, self.weekday() % 7, 1, '0'),
            'W' => pad(text, self.week(self.weekday() - 1), 2, '0'),
            'Y' => pad(text, self.year, 4, '0'),
            '%' => text.push('%'),
            _ => return None,
        }
        Some(())
    }

    /// Writes what each letter stands for, and what is between them as it is.
    fn write_all(&self, letters: &str, text: &mut String) {
        for letter in letters.chars() {
            if self.write(letter, text).is_none() {
                text.push(letter);
            }
        }
    }

    /// Names of months and days, zones, padding and more.
    fn write_by_library(&self, directive: &str) -> std::result::Result<String, String> {
        let time = match Timestamp::from_microsecond(self.micros) {
            Ok(timestamp) => BrokenDownTime::from(&timestamp.to_zoned(TimeZone::UTC)),
            // Its timestamps end a day before its calendar does.
            Err(error) => {
                let time = self.on_the_calendar().ok_or_else(|| error.to_string())?;
                BrokenDownTime::from(time)
            }
        };
        time.to_string(directive).map_err(|error| error.to_string())
    }

    fn on_the_calendar(&self) -> Option<DateTime> {
        let date = Date::new(self.year.try_into().ok()?, self.month as i8, self.day as i8);
        let time = Time::new(
            self.hour as i8,
            self.minute as i8,
            self.second as i8,
            self.fraction as i32 * 1000,
        );
        Some(DateTime::from_parts(date.ok()?, time.ok()?))
    }
}

/// Writes a number with `fill` for the digits that it lacks. A minus comes on top of the width.
fn pad(text: &mut String, number: impl Into<i64>, width: usize, fill: char) {
    let number = number.into();
    let mut buffer = NumBuffer::new();
    let digits = number.unsigned_abs().format_into(&mut buffer);
    if number < 0 {
        text.push('-');
    }
    for _ in digits.len()..width {
        text.push(fill);
    }
    text.push_str(digits);
}

/// A Julian day as C's `%.16g` writes it. None is so long that its digits end before the point.
fn with_sixteen_digits(day: f64) -> String {
    let exponent = day.abs().max(1e-4).log10().floor() as i32;
    let decimals = (15 - exponent) as usize;
    let text = format!("{day:.decimals$}");
    text.trim_end_matches('0').trim_end_matches('.').into()
}
