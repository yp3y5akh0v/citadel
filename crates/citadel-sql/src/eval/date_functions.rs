//! The date and time functions that take modifiers.

use super::intrinsic_result_type;
use crate::datetime::moment::{distance_between, julian_day, Count, Modifier, Moment};
use crate::datetime::{date_to_ts, is_infinity_ts, ts_split, ts_to_date_floor, MICROS_PER_SEC};
use crate::error::{Result, SqlError};
use crate::parser::Expr;
use crate::types::{DataType, Value};

#[derive(Clone, Copy)]
pub(super) enum DateFunction {
    Date,
    Time,
    DateTime,
    JulianDay,
    UnixEpoch,
    StrfTime,
    TimeDiff,
}

/// Whether a call reads the clock or the time zone of the session.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ClockUse {
    Never,
    /// If one of its arguments turns out to be a text that asks for it.
    IfAsked,
    Always,
}

impl DateFunction {
    pub(super) fn from_name(name: &str) -> Option<Self> {
        match name {
            "DATE" => Some(Self::Date),
            "TIME" => Some(Self::Time),
            "DATETIME" => Some(Self::DateTime),
            "JULIANDAY" => Some(Self::JulianDay),
            "UNIXEPOCH" => Some(Self::UnixEpoch),
            "STRFTIME" => Some(Self::StrfTime),
            "TIMEDIFF" => Some(Self::TimeDiff),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Date => "DATE",
            Self::Time => "TIME",
            Self::DateTime => "DATETIME",
            Self::JulianDay => "JULIANDAY",
            Self::UnixEpoch => "UNIXEPOCH",
            Self::StrfTime => "STRFTIME",
            Self::TimeDiff => "TIMEDIFF",
        }
    }

    /// Apart from what its arguments do themselves.
    pub(super) fn clock_use(self, args: &[Expr]) -> ClockUse {
        let args = match self {
            Self::TimeDiff => {
                let uses = args.iter().map(clock_use_of_time_value);
                return uses.fold(ClockUse::Never, Ord::max);
            }
            Self::StrfTime => args.get(1..).unwrap_or_default(),
            _ => args,
        };
        let Some((value, modifiers)) = args.split_first() else {
            return ClockUse::Always;
        };
        let modifiers = modifiers.iter().map(clock_use_of_modifier);
        modifiers.fold(clock_use_of_time_value(value), Ord::max)
    }

    pub(super) fn evaluate(self, args: &[Value]) -> Result<Value> {
        if args.iter().any(Value::is_null) {
            return Ok(Value::Null);
        }
        match (self, args) {
            // Dates reach further than timestamps, and 24:00:00 is a time of no day.
            (Self::Date, [value @ Value::Date(_)]) | (Self::Time, [value @ Value::Time(_)]) => {
                Ok(value.clone())
            }
            (Self::Date, args) => {
                let micros = self.moment(args)?.micros();
                Ok(Value::Date(ts_to_date_floor(micros)))
            }
            (Self::Time, args) => {
                let micros = self.moment(args)?.micros();
                Ok(if is_infinity_ts(micros) {
                    // As PostgreSQL's cast: there is no time of day at infinity.
                    Value::Null
                } else {
                    Value::Time(ts_split(micros).1)
                })
            }
            (Self::DateTime, args) => Ok(Value::Timestamp(self.moment(args)?.micros())),
            (Self::JulianDay, args) => {
                let micros = self.finite_moment(args)?.micros();
                Ok(Value::Real(julian_day(micros)))
            }
            (Self::UnixEpoch, args) => {
                let moment = self.finite_moment(args)?;
                Ok(if moment.has_subsec() {
                    Value::Real(moment.micros() as f64 / MICROS_PER_SEC as f64)
                } else {
                    Value::Integer(moment.micros().div_euclid(MICROS_PER_SEC))
                })
            }
            (Self::StrfTime, [Value::Text(format), args @ ..]) => {
                let text = self.moment(args)?.format(format)?;
                Ok(Value::Text(text.into()))
            }
            (Self::StrfTime, [format, ..]) => Err(SqlError::TypeMismatch {
                expected: "TEXT format".into(),
                got: format.data_type().to_string(),
            }),
            (Self::StrfTime, []) => {
                Err(SqlError::InvalidValue("STRFTIME requires a format".into()))
            }
            (Self::TimeDiff, [to, from]) => {
                let to = self.time_value(to, None)?.micros();
                let from = self.time_value(from, None)?.micros();
                Ok(Value::Text(distance_between(from, to)?.into()))
            }
            (Self::TimeDiff, args) => Err(SqlError::InvalidValue(format!(
                "TIMEDIFF requires 2 arguments, got {}",
                args.len()
            ))),
        }
    }

    /// What a time value and the modifiers behind it stand for. Without them that is now.
    fn moment(self, args: &[Value]) -> Result<Moment> {
        let Some((value, modifiers)) = args.split_first() else {
            return self.now();
        };
        let mut modifiers = modifiers.iter().map(parse_modifier).peekable();
        let count = modifiers.next_if_map(|modifier| match modifier {
            Ok(Modifier::Count(count)) => Ok(count),
            other => Err(other),
        });
        let mut moment = self.time_value(value, count)?;
        for modifier in modifiers {
            moment.apply(modifier?)?;
        }
        Ok(moment)
    }

    fn finite_moment(self, args: &[Value]) -> Result<Moment> {
        let moment = self.moment(args)?;
        if is_infinity_ts(moment.micros()) {
            return Err(SqlError::InvalidValue(format!(
                "{} is not defined for infinite timestamps",
                self.name()
            )));
        }
        Ok(moment)
    }

    /// The start of the transaction. DATE, TIME and DATETIME show it on the session's clock.
    fn now(self) -> Result<Moment> {
        let mut now = Moment::now();
        if matches!(self, Self::Date | Self::Time | Self::DateTime) {
            now.apply(Modifier::LocalTime)?;
        }
        Ok(now)
    }

    fn time_value(self, value: &Value, count: Option<Count>) -> Result<Moment> {
        let number = match value {
            Value::Integer(number) => Some(*number as f64),
            Value::Real(number) => Some(*number),
            Value::Text(text) if count.is_some() => finite_number(text),
            _ => None,
        };
        match (number, count) {
            (Some(number), Some(count)) => Moment::counted(number, count),
            (Some(number), None) => self.uncounted(value, number),
            (None, None | Some(Count::Auto)) => self.time_of(value),
            (None, Some(Count::Unix | Count::Julian)) => Err(SqlError::InvalidValue(
                "'unixepoch' and 'julianday' have to follow a number".into(),
            )),
        }
    }

    /// A number without a modifier that says what it counts.
    fn uncounted(self, value: &Value, number: f64) -> Result<Moment> {
        match (self, value) {
            (Self::Date | Self::DateTime, Value::Integer(_)) => {
                Moment::counted(number, Count::Unix)
            }
            _ => Err(SqlError::InvalidValue(format!(
                "{} cannot tell what a number counts: put 'unixepoch', 'julianday' or 'auto' \
                 behind it, as in DATETIME(0, 'unixepoch')",
                self.name()
            ))),
        }
    }

    fn time_of(self, value: &Value) -> Result<Moment> {
        match value {
            Value::Timestamp(micros) => Ok(Moment::at(*micros)),
            Value::Date(days) => date_to_ts(*days).map(Moment::at),
            Value::Time(micros) => Ok(Moment::at_time_of_day(*micros)),
            Value::Text(text) if is_now(text) => self.now(),
            Value::Text(text) if is_subsec(text) => {
                let mut now = self.now()?;
                now.apply(Modifier::Subsec)?;
                Ok(now)
            }
            Value::Text(text) => Moment::parse(text),
            other => Err(SqlError::TypeMismatch {
                expected: "TIMESTAMP, DATE, TIME, TEXT or a number".into(),
                got: other.data_type().to_string(),
            }),
        }
    }
}

fn is_now(text: &str) -> bool {
    text.trim().eq_ignore_ascii_case("now")
}

/// As a time value it stands for now, with fractions of a second.
fn is_subsec(text: &str) -> bool {
    let mut names = ["subsec", "subsecond"].into_iter();
    names.any(|name| text.eq_ignore_ascii_case(name))
}

fn finite_number(text: &str) -> Option<f64> {
    let number: f64 = text.trim().parse().ok()?;
    number.is_finite().then_some(number)
}

fn parse_modifier(value: &Value) -> Result<Modifier> {
    match value {
        Value::Text(text) => Modifier::parse(text),
        other => Err(SqlError::TypeMismatch {
            expected: "TEXT modifier".into(),
            got: other.data_type().to_string(),
        }),
    }
}

fn clock_use_of_time_value(expr: &Expr) -> ClockUse {
    match expr {
        Expr::Literal(Value::Text(text)) if is_now(text) || is_subsec(text) => ClockUse::Always,
        Expr::Literal(_) => ClockUse::Never,
        expr => match intrinsic_result_type(expr) {
            Some(DataType::Text) | None => ClockUse::IfAsked,
            Some(_) => ClockUse::Never,
        },
    }
}

fn clock_use_of_modifier(expr: &Expr) -> ClockUse {
    let Expr::Literal(value) = expr else {
        return ClockUse::IfAsked;
    };
    match parse_modifier(value) {
        Ok(Modifier::LocalTime | Modifier::Utc) => ClockUse::Always,
        _ => ClockUse::Never,
    }
}
