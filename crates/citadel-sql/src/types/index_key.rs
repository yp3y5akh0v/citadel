//! Index encoding and SQL collation are separate properties. Old indexes
//! store the original spelling. New keys use the equality of their values.

use super::{
    Collation, ColumnDef, DataType, IndexDef, IndexKey, IndexKind, SchemaReader, TableSchema, Value,
};
use crate::error::{Result, SqlError};
use crate::parser::{BinOp, Expr};

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(crate) enum KeyEncoding {
    Collated(Collation),
    ByValue,
}

impl KeyEncoding {
    pub(crate) const BINARY: Self = Self::Collated(Collation::Binary);

    pub(crate) fn collation(self) -> Collation {
        match self {
            Self::Collated(collation) => collation,
            Self::ByValue => Collation::Binary,
        }
    }
}

// Versions through 14 store JSON by spelling and arrays by type-tagged
// elements. Keep exceptions only for those older definitions. A foreign
// key lookup may be upgraded before the child's own unique indexes.
#[derive(Clone, Debug, Default)]
pub(super) struct LegacyKeys {
    json_columns: bool,
    indexes: Vec<String>,
}

impl TableSchema {
    pub(crate) fn legacy_json_columns(&self) -> bool {
        self.legacy_keys.json_columns
    }

    // Once the last old JSON column is dropped, adding another one
    // must use the current format even before the catalog is reloaded.
    pub(super) fn inherit_key_formats(&mut self, legacy: LegacyKeys) {
        self.legacy_keys = LegacyKeys {
            json_columns: legacy.json_columns && self.has_json_columns(),
            ..legacy
        };
    }

    pub(crate) fn upgrade_value_keys(&mut self) {
        self.legacy_keys = LegacyKeys::default();
    }

    /// Forget the old storage format on removal or replacement. An index
    /// created later with the same name starts with the current format.
    pub(crate) fn forget_index_format(&mut self, name: &str) {
        self.legacy_keys.indexes.retain(|n| n != name);
    }

    pub(crate) fn column_encoding(&self, column: u16) -> KeyEncoding {
        let col = &self.columns[usize::from(column)];
        if col.data_type == DataType::Json && !self.legacy_json_columns() {
            KeyEncoding::ByValue
        } else {
            KeyEncoding::Collated(col.key_collation())
        }
    }

    pub(crate) fn index_encoding(&self, index: &IndexDef, pos: usize) -> KeyEncoding {
        if index.kind == IndexKind::BTree
            && !self.legacy_keys.indexes.contains(&index.name)
            && index.keys[pos].uses_value_equality(&self.columns)
        {
            KeyEncoding::ByValue
        } else {
            // Only the collation that applies to the column is part of
            // key identity. A text collation cannot change an integer key.
            match &index.keys[pos] {
                IndexKey::Column { idx, collate } => {
                    let column = &self.columns[usize::from(*idx)];
                    KeyEncoding::Collated(collate.for_keys_of(column.data_type))
                }
                IndexKey::Expr { .. } => KeyEncoding::BINARY,
            }
        }
    }

    pub(crate) fn has_legacy_unique_key(&self) -> bool {
        (self.legacy_json_columns()
            && self
                .primary_key_columns
                .iter()
                .any(|&column| self.columns[usize::from(column)].data_type == DataType::Json))
            || self
                .indices
                .iter()
                .any(|index| index.unique && self.legacy_keys.indexes.contains(&index.name))
    }

    fn has_json_columns(&self) -> bool {
        self.columns.iter().any(|c| c.data_type == DataType::Json)
    }

    fn stores_value_keys(&self, index: &IndexDef) -> bool {
        index.kind == IndexKind::BTree
            && index
                .keys
                .iter()
                .any(|key| key.uses_value_equality(&self.columns))
    }

    /// Keep the old wire format when it describes every key. A reader
    /// unaware of value keys must reject a catalog that uses them.
    pub(super) fn uses_value_keys(&self) -> bool {
        (!self.legacy_json_columns() && self.has_json_columns())
            || self.indices.iter().any(|index| {
                !self.legacy_keys.indexes.contains(&index.name) && self.stores_value_keys(index)
            })
    }

    /// v15 appends the table's JSON format and one format per index.
    /// Each index is rebuilt as a unit, including all expression keys.
    pub(super) fn write_key_formats(&self, buf: &mut Vec<u8>) {
        buf.push(u8::from(!self.legacy_json_columns()));
        for index in &self.indices {
            buf.push(u8::from(!self.legacy_keys.indexes.contains(&index.name)));
        }
    }

    pub(super) fn read_key_formats(&mut self, version: u8, r: &mut SchemaReader<'_>) -> Result<()> {
        let mut legacy = || -> Result<bool> {
            if version <= super::SCHEMA_BEFORE_VALUE_KEYS {
                return Ok(true);
            }
            match r.u8()? {
                0 => Ok(true),
                1 => Ok(false),
                _ => Err(SqlError::InvalidValue("unknown index key format".into())),
            }
        };
        self.legacy_keys.json_columns = legacy()? && self.has_json_columns();
        for index in &self.indices {
            if legacy()? && self.stores_value_keys(index) {
                self.legacy_keys.indexes.push(index.name.clone());
            }
        }
        Ok(())
    }
}

impl IndexKey {
    fn uses_value_equality(&self, columns: &[ColumnDef]) -> bool {
        match self {
            Self::Column { idx, .. } => columns
                .get(usize::from(*idx))
                .is_some_and(|col| matches!(col.data_type, DataType::Json | DataType::Array)),
            Self::Expr { expr, .. } => needs_value_equality(expr, columns),
        }
    }
}

/// Follow possible *results*. A condition that tests a JSON column, or a
/// cast of that column to TEXT, must not change the key of a text index.
fn needs_value_equality(expr: &Expr, columns: &[ColumnDef]) -> bool {
    let needs_key = |e: &Expr| needs_value_equality(e, columns);
    match expr {
        Expr::Column(name) | Expr::QualifiedColumn { column: name, .. } => {
            columns.iter().any(|c| {
                c.name.eq_ignore_ascii_case(name)
                    && matches!(c.data_type, DataType::Json | DataType::Array)
            })
        }
        Expr::Literal(Value::Json(_) | Value::Array(_))
        | Expr::ArrayLiteral(_)
        | Expr::Cast {
            data_type: DataType::Json | DataType::Array,
            ..
        } => true,
        Expr::Collate { expr, .. } => needs_key(expr),
        Expr::Case {
            conditions,
            else_result,
            ..
        } => {
            conditions.iter().any(|(_, result)| needs_key(result))
                || else_result.as_deref().is_some_and(needs_key)
        }
        Expr::Coalesce(args) => args.iter().any(needs_key),
        Expr::Function { name, args, .. } => match name.as_str() {
            "LEAST" | "GREATEST" => args.iter().any(needs_key),
            _ => crate::eval::DocumentFunction::from_name(name)
                .is_some_and(|function| function.result_type == DataType::Json),
        },
        Expr::BinaryOp {
            op: BinOp::JsonGet | BinOp::JsonPath | BinOp::JsonDeletePath | BinOp::Sub,
            left,
            ..
        } => needs_key(left),
        Expr::BinaryOp {
            op: BinOp::Concat,
            left,
            right,
        } => needs_key(left) || needs_key(right),
        _ => false,
    }
}
