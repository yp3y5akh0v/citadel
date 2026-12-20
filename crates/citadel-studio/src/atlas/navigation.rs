//! Index and history for the current Atlas. No graph work runs on idle frames.

use super::{Graph, Link};
use std::collections::VecDeque;
use std::sync::Arc;

#[derive(Default)]
pub enum View {
    #[default]
    Closed,
    Loading(String),
    Empty(String),
    Failed(String),
    Open(Box<Explore>),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Filter {
    #[default]
    All,
    Incoming,
    Outgoing,
}

#[derive(Clone, Debug)]
pub enum Intent {
    Search(String),
    Filter(Filter),
    Focus(usize),
    Back,
    Forward,
    Pin,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Path {
    /// Always starts at the pinned node, even when a link is traversed backwards.
    pub nodes: Vec<usize>,
    pub directed: bool,
}

impl Graph {
    fn route(&self, from: usize, to: usize, reverse: bool) -> Option<Vec<usize>> {
        let mut prev = vec![usize::MAX; self.nodes.len()];
        let mut todo = VecDeque::from([from]);
        prev[from] = from;
        while let Some(i) = todo.pop_front() {
            if i == to {
                let mut path = vec![to];
                let mut here = to;
                while here != from {
                    here = prev[here];
                    path.push(here);
                }
                path.reverse();
                return Some(path);
            }
            let n = &self.nodes[i];
            let back: &[Link] = if reverse { &n.incoming } else { &[] };
            for edge in n.outgoing.iter().chain(back) {
                if prev[edge.node] == usize::MAX {
                    prev[edge.node] = i;
                    todo.push_back(edge.node);
                }
            }
        }
        None
    }

    /// Prefer a dependency path. If none exists, show the shortest connection
    /// with each arrow kept in its original direction.
    pub fn path(&self, from: usize, to: usize) -> Option<Path> {
        if from >= self.nodes.len() || to >= self.nodes.len() {
            return None;
        }
        if let Some(nodes) = self.route(from, to, false) {
            return Some(Path {
                nodes,
                directed: true,
            });
        }
        self.route(from, to, true).map(|nodes| Path {
            nodes,
            directed: false,
        })
    }
}

pub struct Explore {
    pub graph: Arc<Graph>,
    pub current: usize,
    pub pinned: Option<usize>,
    pub path: Option<Path>,
    pub filter: Filter,
    pub search: String,
    pub matches: Vec<usize>,
    pub can_back: bool,
    pub can_forward: bool,
    history: Vec<usize>,
    cursor: usize,
}

impl Explore {
    pub fn new(graph: Arc<Graph>) -> Self {
        let current = graph.order[0];
        let matches = graph.order.clone();
        Self {
            graph,
            current,
            pinned: None,
            path: None,
            filter: Filter::All,
            search: String::new(),
            matches,
            can_back: false,
            can_forward: false,
            history: vec![current],
            cursor: 0,
        }
    }

    pub fn apply(&mut self, intent: Intent) {
        match intent {
            Intent::Search(text) => {
                self.search = text;
                self.refilter();
                return;
            }
            Intent::Filter(filter) => {
                self.filter = filter;
                self.search.clear();
                self.refilter();
                return;
            }
            Intent::Focus(id) if id < self.graph.nodes.len() && id != self.current => {
                self.history.truncate(self.cursor + 1);
                self.history.push(id);
                if self.history.len() > 256 {
                    self.history.remove(0);
                }
                self.cursor = self.history.len() - 1;
            }
            Intent::Back if self.cursor > 0 => self.cursor -= 1,
            Intent::Forward if self.cursor + 1 < self.history.len() => self.cursor += 1,
            Intent::Pin => {
                self.pinned = if self.pinned.is_some() {
                    None
                } else {
                    Some(self.current)
                };
                self.path = None;
                self.filter = Filter::All;
                self.search.clear();
                self.refilter();
                return;
            }
            _ => return,
        }
        self.can_back = self.cursor > 0;
        self.can_forward = self.cursor + 1 < self.history.len();
        self.current = self.history[self.cursor];
        self.path = self
            .pinned
            .filter(|id| *id != self.current)
            .and_then(|id| self.graph.path(id, self.current));
        if self.filter != Filter::All {
            self.filter = Filter::All;
            self.search.clear();
            self.refilter();
        }
    }

    fn refilter(&mut self) {
        let g = &self.graph;
        self.matches.clear();
        let q = self.search.to_lowercase();
        let terms: Vec<_> = q.split_whitespace().collect();
        let n = &g.nodes[self.current];
        let matched = |id: &usize| {
            terms
                .iter()
                .all(|word| g.nodes[*id].searchable.contains(word))
        };
        match self.filter {
            Filter::All => self.matches.extend(g.order.iter().copied().filter(matched)),
            Filter::Outgoing | Filter::Incoming => {
                let list = if self.filter == Filter::Outgoing {
                    &n.outgoing
                } else {
                    &n.incoming
                };
                self.matches
                    .extend(list.iter().map(|link| link.node).filter(matched));
                self.matches.sort_unstable();
                self.matches.dedup();
            }
        }
        if !terms.is_empty() {
            // Exact names outrank broad substring matches.
            let q = q.trim();
            if let Some(i) = self
                .matches
                .iter()
                .position(|&i| g.nodes[i].name.to_lowercase() == q)
            {
                self.matches[..=i].rotate_right(1);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::atlas::{Node, Source};

    fn example() -> Arc<Graph> {
        let mut g = Graph::new(
            "fixture".to_owned(),
            Source::Atlas,
            ["alpha", "beta", "delta", "gamma", "orphan"]
                .into_iter()
                .map(|name| {
                    Node::new(
                        name.into(),
                        "section.lean".into(),
                        "index".into(),
                        String::new(),
                    )
                })
                .collect(),
        );
        for (a, b) in [(0, 1), (1, 2), (2, 0), (3, 1)] {
            g.link(a, b, "reference");
        }
        g.index();
        Arc::new(g)
    }

    #[test]
    fn direction_and_cycles_are_handled_without_fabricating_a_proof_path() {
        let g = example();
        assert_eq!(
            g.path(0, 2),
            Some(Path {
                nodes: vec![0, 1, 2],
                directed: true
            })
        );
        assert_eq!(
            g.path(0, 3),
            Some(Path {
                nodes: vec![0, 1, 3],
                directed: false
            })
        );
        assert!(g.path(0, 4).is_none());
        assert!(g.path(5, 4).is_none());
    }

    #[test]
    fn filtering_and_backtracking_keep_the_pinned_source() {
        let mut view = Explore::new(example());
        view.apply(Intent::Focus(1));
        view.apply(Intent::Pin);
        view.apply(Intent::Filter(Filter::Incoming));
        assert_eq!(view.matches, [0, 3]);
        view.apply(Intent::Search("GaM section".into()));
        assert_eq!(view.matches, [3]);
        view.apply(Intent::Focus(3));
        assert!(!view.path.as_ref().unwrap().directed);
        view.apply(Intent::Back);
        assert_eq!(view.pinned, Some(view.current));
        assert!(view.path.is_none());
        view.apply(Intent::Focus(2));
        assert!(!view.can_forward);
        assert!(view.path.as_ref().unwrap().directed);
    }
}
