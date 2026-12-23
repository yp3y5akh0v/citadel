//! How long an expression keeps its value over the same row and parameters.

use sql_json_path::JsonPath;

use super::{intrinsic_result_type, DateFunction};
use crate::parser::{visit_expr, BinOp, Expr};
use crate::types::{DataType, Value};

/// From the most stable to the least.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Volatility {
    /// For ever.
    Immutable,
    /// For ever, unless a text turns out to ask for the clock or the session when it is read.
    StableIfAsked,
    /// During a statement: it reads the clock or the time zone of the session.
    Stable,
    /// Not even during a statement.
    Volatile,
}

impl Volatility {
    /// That of the least stable part.
    pub(crate) fn of(expr: &Expr) -> Self {
        let mut volatility = Self::Immutable;
        visit_expr(expr, &mut |part| {
            volatility = volatility.max(Self::of_part(part));
        });
        volatility
    }

    /// Apart from the expressions inside. Every function that is not immutable has to be here.
    pub(crate) fn of_part(part: &Expr) -> Self {
        if let Some(path) = PathUse::of(part) {
            return path.volatility();
        }
        let Expr::Function { name, args, .. } = part else {
            return Self::Immutable;
        };
        match name.to_ascii_uppercase().as_str() {
            "RANDOM" | "RAND" | "CLOCK_TIMESTAMP" => Self::Volatile,
            "NOW"
            | "CURRENT_TIMESTAMP"
            | "LOCALTIMESTAMP"
            | "CURRENT_DATE"
            | "CURRENT_TIME"
            | "LOCALTIME"
            | "STATEMENT_TIMESTAMP"
            | "TRANSACTION_TIMESTAMP"
            // The rules of a time zone can change with an update of the system.
            | "AT_TIMEZONE" => Self::Stable,
            // Alone it is the time up to the current date.
            "AGE" if args.len() == 1 => Self::Stable,
            name => DateFunction::from_name(name)
                .map_or(Self::Immutable, |function| function.volatility(args)),
        }
    }
}

/// Whether a part of an expression applies a SQL/JSON path.
pub(crate) fn applies_json_path(part: &Expr) -> bool {
    PathUse::of(part).is_some()
}

/// How a function or an operator applies a SQL/JSON path.
enum PathUse<'a> {
    /// In the time zone of the session.
    InSession,
    /// As the path says, which only a literal shows before it runs.
    Standard(Option<&'a str>),
}

impl<'a> PathUse<'a> {
    fn of(part: &'a Expr) -> Option<Self> {
        match part {
            Expr::Function { name, args, .. } => Self::of_call(name, args),
            Expr::BinaryOp { left, op, right } => Self::of_operator(*op, left, right),
            _ => None,
        }
    }

    fn of_call(name: &str, args: &'a [Expr]) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "JSONB_PATH_EXISTS_TZ"
            | "JSONB_PATH_MATCH_TZ"
            | "JSONB_PATH_QUERY_TZ"
            | "JSONB_PATH_QUERY_FIRST_TZ"
            | "JSONB_PATH_QUERY_ARRAY_TZ" => Some(Self::InSession),
            "JSON_EXISTS"
            | "JSON_VALUE"
            | "JSON_QUERY"
            | "JSONB_PATH_EXISTS"
            | "JSONB_PATH_MATCH"
            | "JSONB_PATH_QUERY_FIRST"
            | "JSONB_PATH_QUERY_ARRAY" => Some(Self::Standard(args.get(1).and_then(literal_text))),
            _ => None,
        }
    }

    fn of_operator(op: BinOp, left: &'a Expr, right: &'a Expr) -> Option<Self> {
        match op {
            BinOp::JsonPathExistsTz | BinOp::JsonPathMatchTz => Some(Self::InSession),
            BinOp::JsonPathExists => Some(Self::Standard(literal_text(right))),
            BinOp::JsonPathMatch if can_match_json(left, right) => {
                Some(Self::Standard(literal_text(right)))
            }
            _ => None,
        }
    }

    fn volatility(&self) -> Volatility {
        let path = match self {
            Self::Standard(Some(text)) => JsonPath::new(text).ok(),
            Self::InSession | Self::Standard(None) => None,
        };
        // Nothing is known of a path that is no literal, and one that is wrong fails when it runs.
        if path.is_some_and(|path| !path.depends_on_session_context_without_tz()) {
            Volatility::Immutable
        } else {
            Volatility::Stable
        }
    }
}

/// `@@` applies a path to JSON @@ TEXT. With other operands it searches a text or is an error.
fn can_match_json(left: &Expr, right: &Expr) -> bool {
    let is_json = |data_type| matches!(data_type, DataType::Json | DataType::Jsonb);
    intrinsic_result_type(left).is_none_or(is_json)
        && intrinsic_result_type(right).is_none_or(|data_type| data_type == DataType::Text)
}

fn literal_text(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(Value::Text(text)) => Some(text),
        Expr::Cast {
            expr,
            data_type: DataType::Text,
        }
        | Expr::Collate { expr, .. } => literal_text(expr),
        _ => None,
    }
}

#[cfg(test)]
#[path = "volatility_tests.rs"]
mod tests;
