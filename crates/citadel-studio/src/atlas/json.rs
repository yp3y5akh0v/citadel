//! Offline readers. Unrelated metadata (including cached reverse links) is
//! skipped. Reconstructing the reverse index keeps the two directions consistent.

use super::{Graph, Node, Source};
use serde::de::{Error, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;
use std::fmt;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

const MAX_BYTES: u64 = 192 * 1024 * 1024;
const MAX_NODES: usize = 200_000;
const MAX_REFERENCES: usize = 2_000_000;

#[derive(Deserialize)]
struct File {
    #[serde(default, alias = "declarations")]
    nodes: Option<Entries>,
    edges: Option<usize>,
    scope: Option<String>,
}

#[derive(Deserialize)]
struct Entry {
    signature: Option<String>,
    origin: Option<String>,
    scope: Option<String>,
    to: Option<Vec<String>>,
    direct_references: Option<Vec<String>>,
    #[serde(rename = "inType")]
    in_type: Option<Vec<String>>,
}

struct Entries(BTreeMap<String, Entry>);

/// Reject duplicate identifiers instead of silently keeping the last object.
impl<'de> Deserialize<'de> for Entries {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct EntriesVisitor;
        impl<'de> Visitor<'de> for EntriesVisitor {
            type Value = Entries;
            fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt.write_str("an object keyed by node name")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Entries, A::Error> {
                let mut out = BTreeMap::new();
                let mut links = 0;
                while let Some(name) = map.next_key::<String>()? {
                    if name.trim().is_empty()
                        || name.len() > 4096
                        || name.chars().any(char::is_control)
                    {
                        return Err(A::Error::custom("empty, overlong or invalid node name"));
                    }
                    if out.len() >= MAX_NODES {
                        return Err(A::Error::custom("too many Atlas nodes"));
                    }
                    let item: Entry = map.next_value()?;
                    links += item.to.as_ref().map_or(0, Vec::len)
                        + item.direct_references.as_ref().map_or(0, Vec::len);
                    if links > MAX_REFERENCES {
                        return Err(A::Error::custom("too many Atlas links"));
                    }
                    if out.insert(name, item).is_some() {
                        return Err(A::Error::custom("duplicate Atlas node name"));
                    }
                }
                Ok(Entries(out))
            }
        }
        d.deserialize_map(EntriesVisitor)
    }
}

pub fn read(path: &Path, cancelled: &AtomicBool) -> Result<Graph, String> {
    let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let info = file.metadata().map_err(|e| e.to_string())?;
    if !info.is_file() || info.len() > MAX_BYTES {
        return Err("Choose a JSON file of at most 192 MiB.".into());
    }
    let mut bytes = Vec::with_capacity(info.len() as usize);
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err("Atlas file exceeds 192 MiB.".into());
    }
    let title = path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    parse(&bytes, title, cancelled)
}

fn parse(bytes: &[u8], title: String, cancelled: &AtomicBool) -> Result<Graph, String> {
    let check = || {
        if cancelled.load(Ordering::Acquire) {
            Err("Atlas loading cancelled.")
        } else {
            Ok(())
        }
    };
    check()?;
    let data: File =
        serde_json::from_slice(bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(bytes))
            .map_err(|e| format!("Invalid Atlas file. {e}"))?;
    let Entries(entries) = data
        .nodes
        .ok_or("Choose an Atlas graph or a declaration readback file.")?;
    if data.scope.as_ref().is_some_and(|s| s.len() > 256) {
        return Err("Atlas scope exceeds 256 bytes.".into());
    }
    let first = entries
        .values()
        .next()
        .ok_or("This file contains no nodes.")?;
    let source = if first.direct_references.is_some() {
        Source::Receipt
    } else {
        Source::Atlas
    };
    let mut nodes = Vec::with_capacity(entries.len());
    let mut refs = Vec::with_capacity(entries.len());
    for (name, item) in entries {
        check()?;
        let targets = match (source, item.to, item.direct_references) {
            (Source::Atlas, Some(list), None) | (Source::Receipt, None, Some(list)) => list,
            _ => return Err("Each node needs a consistent list of outgoing references.".into()),
        };
        let scope = item
            .scope
            .or_else(|| data.scope.clone())
            .unwrap_or_default();
        nodes.push(Node::new(
            name,
            item.origin.unwrap_or_default(),
            scope,
            item.signature.unwrap_or_default(),
        ));
        refs.push((targets, item.in_type.unwrap_or_default()));
    }
    // The BTreeMap yielded names in sorted order, so lookup needs no second
    // copy of the identifier strings.
    let mut graph = Graph::new(title, source, nodes);
    for (from, (mut targets, mut types)) in refs.into_iter().enumerate() {
        check()?;
        targets.sort_unstable();
        targets.dedup();
        types.sort_unstable();
        for name in targets {
            let Ok(to) = graph.nodes.binary_search_by(|node| node.name.cmp(&name)) else {
                if source == Source::Receipt {
                    graph.external += 1;
                    continue;
                }
                return Err("An Atlas reference points to a missing node.".into());
            };
            let kind = if types.binary_search(&name).is_ok() {
                "type reference"
            } else {
                "reference"
            };
            graph.link(from, to, kind);
        }
    }
    if data.edges.is_some_and(|count| count != graph.edges) {
        return Err("The declared link count does not match the recorded references.".into());
    }
    graph.index();
    Ok(graph)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(bytes: &[u8]) -> Result<Graph, String> {
        parse(bytes, "example.json".into(), &AtomicBool::new(false))
    }

    #[test]
    fn reconstructs_reverse_links_and_preserves_type_provenance() {
        let g=load(br#"{"nodes":{"a":{"to":["b","b"],"inType":["b"]},"b":{"to":[]}},"uses":{"a":["b"]},"edges":1}"#).unwrap();
        assert_eq!(g.edges, 1);
        assert_eq!(g.nodes[1].incoming[0].node, 0);
        assert_eq!(g.nodes[1].incoming[0].kind, "type reference");
        assert!(g.nodes[0].incoming.is_empty());
    }

    #[test]
    fn wrong_shapes_duplicate_names_dangling_targets_and_counts_are_errors() {
        for bytes in [
            r#"{}"#,
            r#"{"nodes":{}}"#,
            r#"{"nodes":{"a":{}}}"#,
            r#"{"nodes":{"a":{"to":[]},"a":{"to":[]}}}"#,
            r#"{"nodes":{"a":{"to":["missing"]}}}"#,
            r#"{"edges":1,"nodes":{"a":{"to":[]}}}"#,
        ] {
            assert!(load(bytes.as_bytes()).is_err());
        }
    }

    #[test]
    fn readback_only_connects_present_declarations() {
        let g=load(br#"{"scope":"s","declarations":{"a":{"direct_references":["b","c"]},"b":{"direct_references":[]}}}"#).unwrap();
        assert_eq!((g.source, g.edges, g.external), (Source::Receipt, 1, 1));
        assert_eq!(g.nodes[0].scope, "s");
        assert_eq!(g.nodes[0].outgoing[0].node, 1);
    }
}
