//! Bounded grid rendering for engine values.
//!
//! Formatting remains delegated to `Value::Display`; this module distinguishes NULL and
//! caps cell width without cutting UTF-8.

use citadel_sql::Value;

/// NULL placeholder, distinct from an empty text value.
pub const NULL: &str = "\u{2013}";

/// Longest cell text rendered before elision.
const MAX: usize = 96;

/// Render one bounded cell while retaining its full character count after elision.
pub fn cell(value: &Value) -> Cell {
    if matches!(value, Value::Null) {
        return Cell {
            text: NULL.to_owned(),
            elided: None,
        };
    }
    let owned;
    let full: &str = match value {
        Value::Text(s) | Value::Json(s) => s.as_str(),
        Value::Blob(bytes) if bytes.len() > (MAX - 3) / 2 => {
            // The engine renders X'…' with two uppercase hex digits per byte.
            // Encoding the rest would allocate twice the entire payload per row.
            use std::fmt::Write;
            let mut text = String::with_capacity(MAX);
            text.push_str("X'");
            for byte in &bytes[..(MAX - 2) / 2] {
                write!(&mut text, "{byte:02X}").unwrap();
            }
            return Cell {
                text,
                elided: Some(3 + bytes.len() * 2),
            };
        }
        _ => {
            owned = value.to_string();
            &owned
        }
    };
    // Character boundaries keep truncation valid for non-ASCII text.
    let count = full.chars().count();
    if count <= MAX {
        return Cell {
            text: full.to_owned(),
            elided: None,
        };
    }
    Cell {
        text: full.chars().take(MAX).collect(),
        elided: Some(count),
    }
}

/// A rendered cell, and what was left out of it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Cell {
    pub text: String,
    /// The full length in characters, present only when `text` is a prefix of it.
    pub elided: Option<usize>,
}

impl Cell {
    /// Cell text with an elision marker when truncated.
    pub fn display(&self) -> String {
        match self.elided {
            Some(_) => format!("{}\u{2026}", self.text),
            None => self.text.clone(),
        }
    }

    /// The hover text, when there is more than the cell shows.
    pub fn hover(&self) -> Option<String> {
        self.elided
            .map(|n| format!("{n} characters, showing the first {MAX}"))
    }
}

/// Limit layout work even when the selected value is much larger than the grid.
/// Copy uses the complete engine display and is formatted only on demand.
pub(crate) fn detail(value: &Value) -> (String, bool) {
    use std::fmt::{self, Write};
    const LIMIT: usize = 8192;
    #[derive(Default)]
    struct Prefix(String);
    impl fmt::Write for Prefix {
        fn write_str(&mut self, s: &str) -> fmt::Result {
            let end = s.floor_char_boundary(LIMIT - self.0.len());
            self.0.push_str(&s[..end]);
            if end < s.len() {
                Err(fmt::Error)
            } else {
                Ok(())
            }
        }
    }
    // Blob display materializes the hex encoding before the formatter runs.
    if let Value::Blob(bytes) = value {
        if bytes.len() > (LIMIT - 3) / 2 {
            let mut text = String::with_capacity(LIMIT);
            text.push_str("X'");
            for b in &bytes[..(LIMIT - 2) / 2] {
                write!(&mut text, "{b:02X}").unwrap();
            }
            return (text, true);
        }
    }
    let mut prefix = Prefix::default();
    let clipped = write!(&mut prefix, "{value}").is_err();
    (prefix.0, clipped)
}

/// Clipboard text uses the full engine display of each value. Double quotes
/// protect tabs, returns and embedded quotes. Only a database NULL is emitted
/// as bare NULL, including when a text cell contains that exact word.
pub(crate) fn clipboard_row(columns: &[String], values: &[Value]) -> String {
    fn field(out: &mut String, text: &str) {
        if text == "NULL" || text.contains(['\t', '\r', '\n', '"']) {
            out.push('"');
            out.push_str(&text.replace('"', "\"\""));
            out.push('"');
        } else {
            out.push_str(text);
        }
    }
    let mut out = String::new();
    for (i, name) in columns.iter().enumerate() {
        if i != 0 {
            out.push('\t');
        }
        field(&mut out, name);
    }
    out.push('\n');
    for (i, value) in values.iter().enumerate() {
        if i != 0 {
            out.push('\t');
        }
        if matches!(value, Value::Null) {
            out.push_str("NULL");
        } else {
            field(&mut out, &value.to_string());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn clipboard_uses_full_values_and_handles_quoted_fields() {
        let long = "α".repeat(120);
        let cells = [
            Value::Null,
            Value::Text("NULL".into()),
            Value::Text("key\t\"a\"\nb".into()),
            Value::Vector(Arc::from([1., 0.5, -3.])),
            Value::Blob(vec![0xab, 0x0f]),
            Value::Text(long.as_str().into()),
        ];
        let header = ["a", "a", "b", "c", "d", "e"].map(str::to_string);
        assert_eq!(clipboard_row(&header,&cells),format!("a\ta\tb\tc\td\te\nNULL\t\"NULL\"\t\"key\t\"\"a\"\"\nb\"\t[1,0.5,-3]\tX'AB0F'\t{long}"));
    }

    #[test]
    fn null_is_a_placeholder_not_the_word() {
        let out = cell(&Value::Null);
        assert_eq!(out.text, NULL);
        assert!(out.elided.is_none());
        // "NULL" as text is a value; the placeholder must not collide with it.
        assert_ne!(out.text, "NULL");
        assert_eq!(cell(&Value::Text("NULL".into())).text, "NULL");
    }

    #[test]
    fn an_empty_string_is_not_null() {
        assert_eq!(cell(&Value::Text("".into())).text, "");
    }

    #[test]
    fn a_long_value_is_capped_and_says_how_long_it_really_is() {
        let long = "x".repeat(500);
        let out = cell(&Value::Text(long.as_str().into()));
        assert_eq!(out.text.chars().count(), MAX);
        assert_eq!(out.elided, Some(500));
        assert!(out.display().ends_with('\u{2026}'));
        assert!(out.hover().expect("elided cells hover").contains("500"));
    }

    #[test]
    fn capping_counts_characters_not_bytes() {
        let wide = "\u{8a18}".repeat(300);
        let out = cell(&Value::Text(wide.as_str().into()));
        assert_eq!(out.text.chars().count(), MAX);
        assert_eq!(out.elided, Some(300));
    }

    #[test]
    fn bounded_blob_previews_equal_the_engine_prefix_at_the_cutoff() {
        for len in [0, 1, 45, 46, 47, 48, 1000] {
            let value = Value::Blob(vec![0xd3; len]);
            let rendered = cell(&value);
            let full = value.to_string();
            assert_eq!(rendered.text, &full[..MAX.min(full.len())]);
            assert_eq!(rendered.elided, (full.len() > MAX).then_some(full.len()));
        }
    }

    #[test]
    fn field_detail_is_an_exact_utf8_prefix_with_explicit_truncation() {
        for value in [
            Value::Text(("x".repeat(8191) + "界").into()),
            Value::Text("α".repeat(4096).into()),
            Value::Blob(vec![0xA2; 65536]),
            Value::Vector(vec![0.121f32; 8192].into()),
            Value::Null,
            Value::Integer(-123),
        ] {
            let (text, more) = detail(&value);
            let full = value.to_string();
            assert_eq!(text, &full[..full.floor_char_boundary(8192)]);
            assert_eq!(more, full.len() > text.len());
        }
    }

    #[test]
    fn formatting_is_the_engines_own() {
        for value in [
            Value::Integer(42),
            Value::Boolean(true),
            Value::Real(1.5),
            Value::Vector(Arc::from(vec![1.0f32, 2.0].as_slice())),
        ] {
            assert_eq!(cell(&value).text, value.to_string());
        }
    }
}
