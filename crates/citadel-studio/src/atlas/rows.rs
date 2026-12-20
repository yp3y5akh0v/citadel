//! Interpret explicitly named edge lists from the current SQL grid. Only the
//! returned snapshot is visible here. No database requests or inferred links.
use super::{Graph, Node, Source};
use citadel_sql::{QueryResult, Value};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Columns {
    source: usize,
    target: usize,
}

fn valid_key(s: &str) -> bool {
    s.len() <= 512 && !s.is_empty() && s.trim() == s && !s.contains(char::is_control)
}

impl Columns {
    pub fn detect(columns: &[String]) -> Option<Self> {
        let unique = |name: &str| {
            let mut ids = columns
                .iter()
                .enumerate()
                .filter(|(_, c)| c.eq_ignore_ascii_case(name))
                .map(|(i, _)| i);
            let idx = ids.next()?;
            ids.next().is_none().then_some(idx)
        };
        let mut pairs = [("source", "target"), ("src_id", "dst_id")]
            .into_iter()
            .filter_map(|(from, to)| {
                Some(Self {
                    source: unique(from)?,
                    target: unique(to)?,
                })
            });
        let pair = pairs.next()?;
        pairs.next().is_none().then_some(pair)
    }

    pub fn build(self, data: &QueryResult, selected: usize) -> Result<Graph, String> {
        // Reject mixed domains instead of merging the integer 7 with the text "7".
        let mut integers = None;
        let mut ids = HashMap::new();
        let mut nodes = Vec::new();
        let mut links = Vec::new();
        let mut seen = HashSet::new();
        let mut start = None;
        for (i, row) in data.rows.iter().enumerate() {
            let mut endpoint = |index: usize| -> Result<usize, String> {
                let value = row.get(index);
                let numeric = matches!(value, Some(Value::Integer(_)));
                let text = match value {
                    Some(Value::Integer(v)) => v.to_string(),
                    Some(Value::Text(s)) if valid_key(s) => s.to_string(),
                    _ => {
                        return Err(format!(
                        "Row {} has an invalid {}. Use integers or trimmed text up to 512 bytes.",
                        i + 1, data.columns[index]
                    ))
                    }
                };
                if *integers.get_or_insert(numeric) != numeric {
                    return Err(format!(
                        "Row {} mixes text and integer keys. Return both columns as the same type.",
                        i + 1
                    ));
                }
                let id = *ids.entry(text).or_insert_with_key(|text| {
                    let id = nodes.len();
                    nodes.push(Node::new(
                        text.clone(),
                        String::new(),
                        String::new(),
                        String::new(),
                    ));
                    id
                });
                let n = &mut nodes[id];
                if n.source_row.is_none() || i == selected {
                    n.source_row = Some(i);
                    n.scope = format!("Row {}", i + 1);
                    n.origin = data.columns[index].clone();
                }
                Ok(id)
            };
            let from = endpoint(self.source)?;
            let to = endpoint(self.target)?;
            if i == selected {
                start = Some(from);
            }
            if seen.insert((from, to)) {
                links.push((from, to));
            }
        }
        let label = if data.rows.len() == 1 { "row" } else { "rows" };
        let title = format!(
            "{} → {}   ·   {} loaded {label}",
            data.columns[self.source],
            data.columns[self.target],
            data.rows.len()
        );
        let mut g = Graph::new(title, Source::Rows, nodes);
        for (from, to) in links {
            g.link(from, to, "links to");
        }
        g.index();
        if let Some(i) = start {
            g.start_at(i);
        }
        Ok(g)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_unambiguous_pairs_are_suggested() {
        let detect = |s: &str| Columns::detect(&s.split(' ').map(String::from).collect::<Vec<_>>());
        assert_eq!(
            detect("DST_ID score src_id"),
            Some(Columns {
                source: 2,
                target: 0
            })
        );
        for invalid in [
            "src_id",
            "target version",
            "source SOURCE target",
            "source target src_id dst_id",
            "source dst_id",
        ] {
            assert_eq!(detect(invalid), None);
        }
    }
    #[test]
    fn an_invalid_key_rejects_the_snapshot_instead_of_joining_or_skipping_rows() {
        let mut data = QueryResult {
            columns: vec!["source".into(), "target".into()],
            rows: vec![vec![Value::Integer(1), Value::Integer(2)]],
        };
        let pair = Columns::detect(&data.columns).unwrap();
        for key in [
            Value::Null,
            Value::Text("2".into()),
            Value::Text("".into()),
            Value::Text("a".repeat(513).into()),
            Value::Blob(vec![2]),
        ] {
            data.rows.truncate(1);
            data.rows.push(vec![key, Value::Integer(3)]);
            assert!(pair.build(&data, 0).unwrap_err().contains("Row 2"));
        }
    }
}
