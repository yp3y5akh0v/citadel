//! Find in loaded memory. Keep hits as row positions, never a second text index.
//! Positions are valid only until the page list or active document is replaced.

use super::{GridTab, State};
use crate::engine::memory::AtomView;
use crate::theme::Evidence;

#[derive(Clone, Debug)]
pub enum Intent {
    Open,
    Close,
    Edit(String),
    Next,
    Previous,
}

#[derive(Default)]
pub struct Find {
    pub text: String,
    pub hits: Vec<usize>,
}

impl Find {
    fn index(&mut self, rows: &[AtomView], first: usize) {
        let needle = self.text.trim().to_lowercase();
        if needle.is_empty() {
            return;
        }
        let id = needle
            .strip_prefix('#')
            .and_then(|s| s.parse::<citadel_mem::AtomId>().ok());
        self.hits
            .extend(rows.iter().enumerate().skip(first).filter_map(|(i, a)| {
                let matches = if let Some(id) = id {
                    a.id == id
                } else {
                    !matches!(
                        a.evidence(),
                        Evidence::Tampered | Evidence::Erased | Evidence::Missing
                    ) && (a.text.to_lowercase().contains(&needle)
                        || a.kind.to_lowercase().contains(&needle))
                };
                matches.then_some(i)
            }));
    }

    fn step(&self, row: usize, forward: bool) -> Option<usize> {
        if forward {
            let next = self.hits.partition_point(|&i| i <= row);
            self.hits.get(next).or_else(|| self.hits.first()).copied()
        } else {
            let end = self.hits.partition_point(|&i| i < row);
            self.hits[..end]
                .last()
                .or_else(|| self.hits.last())
                .copied()
        }
    }
}

impl State {
    pub(super) fn update_find(&mut self, region: &str, first: usize) {
        if self.find.is_none() || self.visible_region().is_none_or(|r| r.name() != region) {
            return;
        }
        if let Some(mut find) = self.find.take() {
            if first == 0 {
                find.hits.clear();
            }
            if let Some(rows) = self.visible_atoms() {
                find.index(rows, first);
            }
            self.find = Some(find);
        }
    }

    pub(super) fn find_action(&mut self, action: Intent) {
        if self.visible_region().is_none() {
            return;
        }
        if matches!(action, Intent::Open) {
            self.grid_tab = GridTab::Data;
            self.find.get_or_insert_default();
            return;
        }
        let Some(mut find) = self.find.take() else {
            return;
        };
        let selected = match action {
            Intent::Open | Intent::Close => return,
            Intent::Edit(text) => {
                find.text = text;
                find.hits.clear();
                if let Some(rows) = self.visible_atoms() {
                    find.index(rows, 0);
                }
                find.hits.first().copied()
            }
            Intent::Next => find.step(self.selected_row, true),
            Intent::Previous => find.step(self.selected_row, false),
        };
        if let Some(i) = selected {
            self.selected_row = i;
        }
        self.find = Some(find);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stepping_wraps_and_handles_the_user_selecting_a_non_match() {
        let f = Find {
            hits: vec![1, 4, 7],
            ..Default::default()
        };
        assert_eq!(f.step(5, true), Some(7));
        assert_eq!(f.step(4, false), Some(1));
        assert_eq!(f.step(1, false), Some(7));
        assert_eq!(f.step(7, true), Some(1));
        assert_eq!(Find::default().step(7, true), None);
    }
}
