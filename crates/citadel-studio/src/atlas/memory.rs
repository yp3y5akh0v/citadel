//! Atlas snapshots use stored links, never proximity or sample offsets.
//! Carry only keys across the worker boundary and recheck the originating view.

use super::{Graph, Node, Source, View};
use crate::engine::{
    memory::{AtomView, PAGE},
    StudioError,
};
use crate::state::{Route, State};
use crate::theme::Evidence;
use citadel_mem::{AtomId, EdgeCursor};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) const LINK_LIMIT: usize = 4096;

#[derive(Debug)]
pub struct MemoryWindow {
    pub(crate) region: String,
    pub(crate) ids: Vec<AtomId>,
    first: usize,
    selected: AtomId,
    vault: u64,
    view: u64,
}

fn readable(atom: &AtomView) -> bool {
    !matches!(
        atom.evidence(),
        Evidence::Erased | Evidence::Tampered | Evidence::Missing
    )
}

impl MemoryWindow {
    pub(crate) fn capture(s: &State) -> Option<Self> {
        if !s.can_open_memory_atlas() {
            return None;
        }
        let region = s.visible_region()?;
        let atoms = &region.atoms;
        let first = s
            .selected_row
            .saturating_sub(PAGE / 2)
            .min(atoms.len().saturating_sub(PAGE));
        let ids = atoms
            .iter()
            .skip(first)
            .take(PAGE)
            .filter(|a| readable(a))
            .map(|a| a.id)
            .collect();
        Some(Self {
            region: region.name().to_owned(),
            ids,
            first,
            selected: atoms.get(s.selected_row)?.id,
            vault: s.vault_revision,
            view: s.atlas_revision.wrapping_add(1),
        })
    }

    pub(crate) fn resolve(
        &self,
        s: &State,
        reply: Result<Vec<EdgeCursor>, StudioError>,
    ) -> Option<Result<Arc<Graph>, String>> {
        if self.vault != s.vault_revision
            || self.view != s.atlas_revision
            || s.route != Route::Atlas
            || !matches!(s.atlas, View::Loading(_))
        {
            return None;
        }
        let region = s.visible_region().filter(|r| r.name() == self.region)?;
        Some(
            reply
                .map_err(|e| e.to_string())
                .and_then(|keys| self.build(&region.atoms, keys))
                .map(Arc::new),
        )
    }

    fn build(&self, atoms: &[AtomView], mut keys: Vec<EdgeCursor>) -> Result<Graph, String> {
        let count = self.ids.len();
        let title = format!(
            "{}   ·   Links among {count} loaded {}",
            self.region,
            if count == 1 { "memory" } else { "memories" }
        );
        let clipped = keys.len() > LINK_LIMIT;
        keys.truncate(LINK_LIMIT);
        let mut index = HashMap::new();
        let mut nodes = Vec::new();
        // Include link endpoints and the original selection. Do not attach a label to a key which
        // was hidden, erased or moved while the request was in flight.
        let linked: std::collections::HashSet<_> =
            keys.iter().flat_map(|k| [k.src_id, k.dst_id]).collect();
        let loaded = atoms
            .iter()
            .enumerate()
            .skip(self.first)
            .take(PAGE)
            .filter(|(_, a)| readable(a));
        let mut next = self.ids.iter();
        for (i, a) in loaded.take(count) {
            if next.next() != Some(&a.id) {
                return Err("Loaded memories changed. Reopen the graph.".into());
            }
            if !linked.contains(&a.id) && (a.id != self.selected || linked.is_empty()) {
                continue;
            }
            let detail = crate::widgets::preview(&a.text);
            let end = detail.floor_char_boundary(120);
            let name = format!("#{}  {}", a.id, &detail[..end]);
            let mut node = Node::new(
                name,
                a.created(),
                if a.evidence() == Evidence::Unverified {
                    format!("Memory #{}", a.id)
                } else {
                    format!("Memory #{}   ·   {}", a.id, a.verdict_label())
                },
                detail,
            );
            node.source_row = Some(i);
            index.insert(a.id, nodes.len());
            nodes.push(node);
        }
        if !linked.iter().all(|key| index.contains_key(key)) || next.next().is_some() {
            return Err("A link points outside the loaded selection. Reopen the graph.".into());
        }
        let mut graph = Graph::new(title, Source::Memories, nodes);
        graph.truncated = clipped;
        for k in keys {
            let kind = match k.kind {
                citadel_mem::EdgeKind::DerivedFrom => "derived from",
                citadel_mem::EdgeKind::DependsOn => "depends on",
                citadel_mem::EdgeKind::SimilarTo => "similar to",
                other => other.as_str(),
            };
            graph.link(index[&k.src_id], index[&k.dst_id], kind);
        }
        graph.index();
        if let Some(&id) = index.get(&self.selected) {
            graph.start_at(id);
        }
        Ok(graph)
    }
}
