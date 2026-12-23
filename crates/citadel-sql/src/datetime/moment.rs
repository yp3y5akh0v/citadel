//! Points in time as the date functions work with them: a time value, which modifiers move one
//! after the other.

use std::ops::Range;

use super::{
    add_months, civil_from_days, days_from_civil, infinite_timestamps_difference, instant_shown_as,
    interval_clock, is_infinity_ts, iso_weekday, local_parts, micros_to_hmsn, parse_time,
    parse_timestamp_and_zone, session_timezone, time_format, timestamp_from_parts, ts_combine,
    ts_split, txn_or_clock_micros, MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MIN, MICROS_PER_SEC,
};
use crate::error::{Result, SqlError};

/// Midnight of 2000-01-01, the day of a time that comes without one.
const DAY_OF_TIMES: i64 = 946_684_800 * MICROS_PER_SEC;
/// Milliseconds from the start of the Julian days to 1970.
const JULIAN_MILLIS_TO_1970: i64 = 210_866_760_000_000;
/// The Julian days up to the end of the year 9999.
const JULIAN_DAYS: Range<f64> = 0.0..5_373_484.5;
/// The seconds since 1970 of the same days.
const UNIX_SECONDS: Range<f64> = -210_866_760_000.0..253_402_300_800.0;

/// The Julian day of a time, with the part of the day that has passed.
pub(crate) fn julian_day(micros: i64) -> f64 {
    // A whole number of milliseconds is rounded only once, by the last division.
    let millis = micros.div_euclid(1000) + JULIAN_MILLIS_TO_1970;
    (millis as f64 + micros.rem_euclid(1000) as f64 / 1000.0) / 86_400_000.0
}

/// The whole number next to a count. One that no timestamp can hold stays far out of its range.
fn whole(count: f64) -> i128 {
    count.round().clamp(-1e20, 1e20) as i128
}

/// What a number counts that is given as a time value.
#[derive(Clone, Copy)]
pub(crate) enum Count {
    /// Seconds since 1970.
    Unix,
    /// Days since noon of -4713-11-24.
    Julian,
    /// Julian days, unless there are too many of them.
    Auto,
}

#[derive(Clone, Copy)]
pub(crate) enum Modifier {
    /// Says what the number right before it counts.
    Count(Count),
    Move(Distance),
    StartOf(Period),
    EndOf(Period),
    /// The next day with this number, or the last one. Sunday is 0.
    Weekday {
        number: i64,
        back: bool,
    },
    Ceiling,
    Floor,
    LocalTime,
    Utc,
    Subsec,
}

impl Modifier {
    pub(crate) fn parse(text: &str) -> Result<Self> {
        let name = text.to_ascii_lowercase();
        let modifier = match name.as_str() {
            "unixepoch" => Some(Self::Count(Count::Unix)),
            "julianday" => Some(Self::Count(Count::Julian)),
            "auto" => Some(Self::Count(Count::Auto)),
            "ceiling" => Some(Self::Ceiling),
            "floor" => Some(Self::Floor),
            "localtime" => Some(Self::LocalTime),
            "utc" => Some(Self::Utc),
            "subsec" | "subsecond" => Some(Self::Subsec),
            name => Self::with_argument(name),
        };
        modifier.ok_or_else(|| SqlError::InvalidValue(format!("invalid date modifier '{text}'")))
    }

    fn with_argument(text: &str) -> Option<Self> {
        if let Some(period) = text.strip_prefix("start of ") {
            Period::parse(period).map(Self::StartOf)
        } else if let Some(period) = text.strip_prefix("end of ") {
            Period::parse(period).map(Self::EndOf)
        } else if let Some(number) = text.strip_prefix("weekday ") {
            Self::weekday(number)
        } else {
            Distance::parse(text).map(Self::Move)
        }
    }

    /// The sign of a `-0` counts as well.
    fn weekday(number: &str) -> Option<Self> {
        let number: f64 = number.trim_start().parse().ok()?;
        let is_weekday = number.fract() == 0.0 && number.abs() <= 6.0;
        is_weekday.then_some(Self::Weekday {
            number: number.abs() as i64,
            back: number.is_sign_negative(),
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Period {
    Day,
    Month,
    Year,
}

impl Period {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "day" => Some(Self::Day),
            "month" => Some(Self::Month),
            "year" => Some(Self::Year),
            _ => None,
        }
    }

    /// The first day of the period that a day lies in, and that of the next one.
    fn bounds(self, day: i64) -> [i64; 2] {
        let (year, month, _) = civil_from_days(day);
        match self {
            Self::Day => [day, day + 1],
            Self::Month => {
                let first = days_from_civil(year, month, 1);
                [first, add_months(first, 1).0]
            }
            Self::Year => [year, year + 1].map(|year| days_from_civil(year, 1, 1)),
        }
    }
}

/// How far a modifier moves a moment: by months, then by days, then by a time.
#[derive(Clone, Copy)]
pub(crate) struct Distance {
    months: i64,
    days: i64,
    micros: i128,
}

impl Distance {
    fn parse(text: &str) -> Option<Self> {
        Self::of_date(text)
            .or_else(|| Self::of_clock(text))
            .or_else(|| Self::of_count(text))
    }

    /// `±YYYY-MM-DD`, alone or with a time behind it.
    fn of_date(text: &str) -> Option<Self> {
        let unsigned = text.strip_prefix(['+', '-'])?;
        let (date, clock) = match unsigned.split_once(|c: char| c.is_ascii_whitespace()) {
            Some((date, clock)) => (date, Some(clock)),
            None => (unsigned, None),
        };
        let mut fields = date.split('-');
        let mut field = |lengths: &[usize], greatest: i64| {
            let field = fields.next()?;
            let digits = field.bytes().all(|byte| byte.is_ascii_digit());
            let number: i64 = field.parse().ok()?;
            (digits && lengths.contains(&field.len()) && number <= greatest).then_some(number)
        };
        let years = field(&[4, 5], 99_999)?;
        let months = field(&[2], 11)?;
        let days = field(&[2], 30)?;
        if fields.next().is_some() {
            return None;
        }
        let micros = match clock {
            Some(clock) if clock.starts_with(['+', '-']) => return None,
            Some(clock) => interval_clock(clock).ok()?,
            None => 0,
        };
        let sign = if text.starts_with('-') { -1 } else { 1 };
        Some(Self {
            months: sign * (years * 12 + months),
            days: sign * days,
            micros: i128::from(sign * micros),
        })
    }

    /// `±HH:MM[:SS[.SSS]]`. The sign may be missing.
    fn of_clock(text: &str) -> Option<Self> {
        Some(Self {
            months: 0,
            days: 0,
            micros: interval_clock(text).ok()?.into(),
        })
    }

    /// `NNN unit`. Whole months and years move the calendar. The rest of them counts in days, 30
    /// to a month and 365 to a year.
    fn of_count(text: &str) -> Option<Self> {
        let (number, unit) = text.split_once(|c: char| c.is_ascii_whitespace())?;
        let number: f64 = number.parse().ok()?;
        let unit = unit.trim_start();
        let (months, micros) = match unit.strip_suffix('s').unwrap_or(unit) {
            "second" => (0, MICROS_PER_SEC),
            "minute" => (0, MICROS_PER_MIN),
            "hour" => (0, MICROS_PER_HOUR),
            "day" => (0, MICROS_PER_DAY),
            "month" => (1, 30 * MICROS_PER_DAY),
            "year" => (12, 365 * MICROS_PER_DAY),
            _ => return None,
        };
        let (calendar, clock) = match months {
            0 => (0.0, number),
            _ => (number.trunc(), number.fract()),
        };
        number.is_finite().then(|| Self {
            months: months * calendar.clamp(-1e9, 1e9) as i64,
            days: 0,
            micros: whole(clock * micros as f64),
        })
    }
}

/// The clock that a moment is read from.
#[derive(Clone, Copy)]
enum Clock {
    /// Its time value did not say.
    Unstated,
    Utc,
    /// That of the session's zone. How far it was ahead of UTC is known until the moment moves.
    Local {
        ahead: Option<i64>,
    },
}

#[derive(Clone, Copy)]
pub(crate) struct Moment {
    /// Microseconds since 1970 on its clock.
    micros: i64,
    clock: Clock,
    /// The days by which the last move ran past the end of a month.
    overrun: i64,
    /// Whether fractions of a second are asked for.
    subsec: bool,
}

impl Moment {
    pub(crate) fn at(micros: i64) -> Self {
        Self {
            micros,
            clock: Clock::Unstated,
            overrun: 0,
            subsec: false,
        }
    }

    pub(crate) fn at_time_of_day(micros: i64) -> Self {
        Self::at(DAY_OF_TIMES + micros)
    }

    /// The start of the transaction, on the clock of UTC.
    pub(crate) fn now() -> Self {
        Self {
            clock: Clock::Utc,
            ..Self::at(txn_or_clock_micros())
        }
    }

    /// Reads a date, a date with a time, or a time alone.
    pub(crate) fn parse(text: &str) -> Result<Self> {
        let on_its_clock = |(micros, has_zone)| {
            let clock = if has_zone {
                Clock::Utc
            } else {
                Clock::Unstated
            };
            Self {
                clock,
                ..Self::at(micros)
            }
        };
        let text = text.trim();
        // The colon of a time alone comes behind one or two digits.
        if text.find(':').is_none_or(|at| at > 2) {
            return parse_timestamp_and_zone(text).map(on_its_clock);
        }
        parse_time(text).map(Self::at_time_of_day).or_else(|error| {
            let with_a_day = parse_timestamp_and_zone(&format!("2000-01-01 {text}"));
            with_a_day.map(on_its_clock).map_err(|_| error)
        })
    }

    pub(crate) fn counted(number: f64, count: Count) -> Result<Self> {
        let is_julian = match count {
            Count::Unix => false,
            Count::Julian => true,
            Count::Auto => JULIAN_DAYS.contains(&number),
        };
        let is_in_range = match count {
            Count::Unix => !number.is_nan(),
            Count::Julian => JULIAN_DAYS.contains(&number),
            Count::Auto => is_julian || UNIX_SECONDS.contains(&number),
        };
        if !is_in_range {
            return Err(SqlError::InvalidValue(format!(
                "time value {number} is out of range"
            )));
        }
        let micros = if is_julian {
            let millis = whole(number * 86_400_000.0) - i128::from(JULIAN_MILLIS_TO_1970);
            millis * 1000
        } else {
            // Apart from their fraction the seconds are exact.
            let fraction = whole(number.fract() * MICROS_PER_SEC as f64);
            whole(number.trunc()) * i128::from(MICROS_PER_SEC) + fraction
        };
        timestamp_from_parts(0, micros).map(Self::at)
    }

    pub(crate) fn apply(&mut self, modifier: Modifier) -> Result<()> {
        let (days, time) = ts_split(self.micros);
        let (day, time) = (i64::from(days), i128::from(time));
        match modifier {
            Modifier::Count(_) => Err(SqlError::InvalidValue(
                "'unixepoch', 'julianday' and 'auto' have to follow a number directly".into(),
            )),
            Modifier::Subsec => {
                self.subsec = true;
                Ok(())
            }
            Modifier::Ceiling => {
                self.overrun = 0;
                Ok(())
            }
            Modifier::Floor => self.move_to(day - self.overrun, time),
            Modifier::LocalTime => self.show_local_time(),
            Modifier::Utc => self.show_utc(),
            Modifier::StartOf(period) => self.move_to(period.bounds(day)[0], 0),
            Modifier::EndOf(period) => self.move_to(period.bounds(day)[1], -1),
            Modifier::Weekday { number, back } => {
                let today = iso_weekday(day) % 7;
                let day = if back {
                    day - (today - number).rem_euclid(7)
                } else {
                    day + (number - today).rem_euclid(7)
                };
                self.move_to(day, time)
            }
            Modifier::Move(distance) => {
                let (day, overrun) = add_months(day, distance.months);
                let day = day + overrun + distance.days;
                self.move_to(day, time + distance.micros)?;
                self.overrun = overrun;
                Ok(())
            }
        }
    }

    /// Infinity stays where it is.
    fn move_to(&mut self, day: i64, time: i128) -> Result<()> {
        self.overrun = 0;
        if is_infinity_ts(self.micros) {
            return Ok(());
        }
        self.micros = timestamp_from_parts(day, time)?;
        if let Clock::Local { ahead } = &mut self.clock {
            *ahead = None;
        }
        Ok(())
    }

    /// Reads the moment from the clock of the session's zone.
    fn show_local_time(&mut self) -> Result<()> {
        if is_infinity_ts(self.micros) || matches!(self.clock, Clock::Local { .. }) {
            return Ok(());
        }
        let (day, time) = local_parts(self.micros)?;
        let local = ts_combine(day, time)?;
        self.clock = Clock::Local {
            ahead: Some(local - self.micros),
        };
        self.micros = local;
        Ok(())
    }

    /// Reads the moment from the clock of UTC. A time of no stated clock is one of the session's.
    fn show_utc(&mut self) -> Result<()> {
        if is_infinity_ts(self.micros) {
            return Ok(());
        }
        self.micros = match self.clock {
            Clock::Utc => self.micros,
            Clock::Local { ahead: Some(ahead) } => self.micros - ahead,
            Clock::Local { ahead: None } | Clock::Unstated => {
                instant_shown_as(self.micros, session_timezone())?
            }
        };
        self.clock = Clock::Utc;
        Ok(())
    }

    pub(crate) fn micros(&self) -> i64 {
        self.micros
    }

    pub(crate) fn has_subsec(&self) -> bool {
        self.subsec
    }

    pub(crate) fn format(&self, format: &str) -> Result<String> {
        time_format::format(self.micros, format, self.subsec)
    }
}

/// The modifier that moves `from` to `to`: as many months as fit, then days and a time.
pub(crate) fn distance_between(from: i64, to: i64) -> Result<String> {
    if is_infinity_ts(from) || is_infinity_ts(to) {
        return Err(infinite_timestamps_difference());
    }
    let (sign, direction) = if to < from { ('-', -1) } else { ('+', 1) };
    let (day, time) = ts_split(from);
    let month_of = |micros| {
        let (year, month, _) = civil_from_days(ts_split(micros).0.into());
        year * 12 + i64::from(month)
    };
    let mut months = (month_of(to) - month_of(from)) * direction;
    let rest = loop {
        let (day, overrun) = add_months(day.into(), months * direction);
        let days = i128::from(day + overrun) * i128::from(MICROS_PER_DAY);
        let rest = (i128::from(to) - days - i128::from(time)) * i128::from(direction);
        if rest >= 0 {
            break rest as i64;
        }
        months -= 1;
    };
    let (years, months, days) = (months / 12, months % 12, rest / MICROS_PER_DAY);
    let (hours, minutes, seconds, micros) = micros_to_hmsn(rest % MICROS_PER_DAY);
    let fraction = match micros % 1000 {
        0 => format!("{:03}", micros / 1000),
        _ => format!("{micros:06}"),
    };
    Ok(format!(
        "{sign}{years:04}-{months:02}-{days:02} {hours:02}:{minutes:02}:{seconds:02}.{fraction}"
    ))
}
