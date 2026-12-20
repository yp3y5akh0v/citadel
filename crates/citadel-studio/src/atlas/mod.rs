//! A compact, directed graph shared by local Atlas files and vault views.
//! Arrows always run from the recorded source to its target. Layout and
//! traversal never infer a link from a label, position or embedding.

mod json;
mod navigation;

pub use json::read;
pub use navigation::{Explore, Filter, Intent, Path, View};
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Source {
    Atlas,
    Receipt,
}

impl Source {
    pub fn label(self) -> &'static str {
        match self {
            Self::Atlas => "Atlas file",
            Self::Receipt => "Readback file",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Link {
    pub node: usize,
    pub kind: &'static str,
}

pub struct Node {
    pub name: String,
    pub origin: String,
    pub scope: String,
    pub detail: String,
    pub incoming: Vec<Link>,
    pub outgoing: Vec<Link>,
    searchable: String,
}

impl Node {
    fn new(name: String, origin: String, scope: String, detail: String) -> Self {
        let searchable = format!("{name}\n{origin}\n{scope}").to_lowercase();
        Self {
            name,
            origin,
            scope,
            detail,
            searchable,
            incoming: Vec::new(),
            outgoing: Vec::new(),
        }
    }

    pub fn short_name(&self) -> &str {
        self.name
            .rsplit('.')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.name)
    }
}

pub struct Graph {
    pub title: String,
    pub source: Source,
    pub nodes: Vec<Node>,
    pub edges: usize,
    /// References to names outside a single readback file are counted separately.
    pub external: usize,
    order: Vec<usize>,
}

/// A log of an action must never dump user records or a research corpus.
impl fmt::Debug for Graph {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Graph")
            .field("source", &self.source)
            .field("nodes", &self.nodes.len())
            .field("edges", &self.edges)
            .finish_non_exhaustive()
    }
}

impl Graph {
    fn new(title: String, source: Source, nodes: Vec<Node>) -> Self {
        Self {
            title,
            source,
            nodes,
            edges: 0,
            external: 0,
            order: Vec::new(),
        }
    }

    fn link(&mut self, from: usize, to: usize, kind: &'static str) {
        self.nodes[from].outgoing.push(Link { node: to, kind });
        self.nodes[to].incoming.push(Link { node: from, kind });
        self.edges += 1;
    }

    /// Lead with useful intermediate results. Name order breaks ties consistently.
    fn index(&mut self) {
        let nodes = &self.nodes;
        let mut order: Vec<_> = (0..nodes.len()).collect();
        order.sort_unstable_by_key(|&id| {
            let n = &nodes[id];
            let (a, b) = (n.incoming.len(), n.outgoing.len());
            (std::cmp::Reverse(a.min(b)), std::cmp::Reverse(a + b), id)
        });
        self.order = order;
    }
}
