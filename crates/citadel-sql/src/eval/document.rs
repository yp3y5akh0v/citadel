//! SQL functions whose non-null results are documents. The evaluator and
//! expression indexes must agree on whether the result is JSON or JSONB.
use citadel::CancelToken;

use super::check_args;
use crate::error::{Result, SqlError};
use crate::json;
use crate::types::{DataType, Value};

enum Operation {
    ExtractPath,
    StripNulls,
    BuildObject,
    BuildArray,
    Set,
    Insert,
    ToJson,
    RowToJson,
    Object,
}

pub(crate) struct DocumentFunction<'a> {
    name: &'a str,
    op: Operation,
    pub(crate) result_type: DataType,
}

impl<'a> DocumentFunction<'a> {
    pub(crate) fn from_name(name: &'a str) -> Option<Self> {
        use DataType::{Json, Jsonb};
        use Operation::*;
        let (op, result_type) = match name {
            "JSON_EXTRACT_PATH" => (ExtractPath, Json),
            "JSONB_EXTRACT_PATH" => (ExtractPath, Jsonb),
            "JSON_STRIP_NULLS" => (StripNulls, Json),
            "JSONB_STRIP_NULLS" => (StripNulls, Jsonb),
            "JSON_BUILD_OBJECT" => (BuildObject, Json),
            "JSONB_BUILD_OBJECT" => (BuildObject, Jsonb),
            "JSON_BUILD_ARRAY" => (BuildArray, Json),
            "JSONB_BUILD_ARRAY" => (BuildArray, Jsonb),
            "JSON_SET" => (Set, Json),
            "JSONB_SET" => (Set, Jsonb),
            "JSON_INSERT" => (Insert, Json),
            "JSONB_INSERT" => (Insert, Jsonb),
            "TO_JSON" => (ToJson, Json),
            "TO_JSONB" => (ToJson, Jsonb),
            "ROW_TO_JSON" => (RowToJson, Json),
            "ROW_TO_JSONB" => (RowToJson, Jsonb),
            "JSON_OBJECT" => (Object, Json),
            _ => return None,
        };
        Some(Self {
            name,
            op,
            result_type,
        })
    }

    pub(super) fn evaluate(self, args: &[Value], cancel: Option<&CancelToken>) -> Result<Value> {
        use Operation::*;
        let Self {
            name,
            op,
            result_type: target,
        } = self;
        match op {
            ExtractPath => {
                let Some(doc) = args.first() else {
                    return Err(SqlError::InvalidValue(format!(
                        "{name} requires at least 1 argument"
                    )));
                };
                if doc.is_null() {
                    return Ok(Value::Null);
                }
                json::fn_extract_path_with_cancel(args, target, false, cancel)
            }
            StripNulls => {
                check_args(name, args, 1)?;
                if args[0].is_null() {
                    return Ok(Value::Null);
                }
                json::fn_strip_nulls_with_cancel(&args[0], target, cancel)
            }
            BuildObject => json::fn_build_object_with_cancel(args, target, cancel),
            BuildArray => json::fn_build_array_with_cancel(args, target, cancel),
            Set | Insert => {
                if !(3..=4).contains(&args.len()) {
                    return Err(SqlError::InvalidValue(format!(
                        "{name} requires 3 or 4 arguments"
                    )));
                }
                if args[0].is_null() {
                    return Ok(Value::Null);
                }
                let flag = args.get(3).map(|v| matches!(v, Value::Boolean(true)));
                if matches!(op, Set) {
                    let create_missing = flag.unwrap_or(true);
                    json::fn_set_with_cancel(
                        &args[0],
                        &args[1],
                        &args[2],
                        create_missing,
                        target,
                        cancel,
                    )
                } else {
                    let insert_after = flag.unwrap_or(false);
                    json::fn_insert_with_cancel(
                        &args[0],
                        &args[1],
                        &args[2],
                        insert_after,
                        target,
                        cancel,
                    )
                }
            }
            ToJson | RowToJson => {
                check_args(name, args, 1)?;
                // TO_JSON is strict. ROW_TO_JSON can produce a JSON null.
                if matches!(op, ToJson) && args[0].is_null() {
                    return Ok(Value::Null);
                }
                json::fn_to_json_with_cancel(&args[0], target, cancel)
            }
            Object => json::fn_json_object_with_cancel(args, cancel),
        }
    }
}
