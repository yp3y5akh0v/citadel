//! Expanded and compact views of objects in the open vault.

use crate::fonts::role;
use crate::glyph::Glyph;
use crate::model::Vault;
use crate::state::{Action, Doc, State};
use crate::theme::{metrics, radius};
use crate::ui;
use crate::widgets as w;
use egui::{Pos2, Rect, Ui, Vec2};

/// One object in the sidebar, and the document opening it produces.
pub(super) struct Entry {
    pub label: String,
    /// Shape summary: dimensions or row count.
    pub meta: Option<String>,
    pub doc: Doc,
}

pub(super) struct Group {
    pub header: &'static str,
    pub initially_open: bool,
    pub entries: Vec<Entry>,
}

/// Everything the open vault contains, in the order both surfaces show it.
pub(super) fn groups(vault: &Vault) -> Vec<Group> {
    vec![
        Group {
            header: "Memory regions",
            initially_open: true,
            entries: vault
                .regions
                .iter()
                .map(|r| Entry {
                    label: r.name().to_owned(),
                    // Report the region's total size, not the loaded window.
                    meta: r.facts.total.map(w::thousands),
                    doc: Doc::Region(r.name().to_owned()),
                })
                .collect(),
        },
        Group {
            header: "Tables",
            initially_open: true,
            entries: tables(vault, false),
        },
        Group {
            header: "Vector columns",
            initially_open: true,
            entries: vault
                .vectors
                .iter()
                .map(|v| Entry {
                    label: v.qualified(),
                    meta: Some(format!("{}D", v.dim)),
                    doc: Doc::Vector(v.qualified()),
                })
                .collect(),
        },
        // Keep memory-owned storage separate from user tables.
        Group {
            header: "Memory storage",
            initially_open: false,
            entries: tables(vault, true),
        },
        Group {
            header: "Vault",
            initially_open: true,
            entries: vec![
                Entry {
                    label: "Security".into(),
                    meta: None,
                    doc: Doc::Security,
                },
                // `Doc::Query` identifies the single query document.
                Entry {
                    label: "Query".into(),
                    meta: None,
                    doc: Doc::Query,
                },
            ],
        },
    ]
}

/// Partition vault tables by memory-engine ownership.
fn tables(vault: &Vault, engine_owned: bool) -> Vec<Entry> {
    vault
        .tables
        .iter()
        .filter(|t| t.engine_owned == engine_owned)
        .map(|t| Entry {
            label: t.name.clone(),
            meta: Some(w::thousands(t.rows)),
            doc: Doc::Table(t.name.clone()),
        })
        .collect()
}

/// True when this entry's document is the one on screen. Compared by identity, so two
/// regions never light up together.
fn is_open(entry: &Entry, state: &State) -> bool {
    state.active_doc() == Some(&entry.doc)
}

pub(super) fn objects(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    w::fill(ui.painter(), rect, p.ground2);
    w::hairline_right(ui.painter(), rect, p.hairline);

    // Scroll so every object remains reachable in tall collections.
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(rect));
    egui::ScrollArea::vertical()
        .auto_shrink([false; 2])
        .show(&mut child, |ui| {
            let top = ui.min_rect().top();
            let mut y = top;
            // Omit empty groups and their headers.
            for group in groups(state.vault())
                .iter()
                .filter(|g| !g.entries.is_empty())
            {
                if y > top {
                    y += 8.0;
                    let divider = Rect::from_min_size(
                        Pos2::new(rect.left() + 16., y - 3.),
                        Vec2::new(rect.width() - 32., 1.),
                    );
                    w::hairline_top(ui.painter(), divider, p.hairline_quiet);
                }
                let head = Rect::from_min_size(
                    Pos2::new(rect.left() + 8.0, y),
                    Vec2::new(rect.width() - 16.0, 34.0),
                );
                y += head.height();
                if !group_heading(ui, head, group, state) {
                    continue;
                }
                for entry in &group.entries {
                    let r = Rect::from_min_size(
                        Pos2::new(rect.left(), y),
                        Vec2::new(rect.width(), metrics::TREE_ROW_H),
                    );
                    let row = ui::tree_row(
                        ui,
                        r,
                        &entry.doc,
                        &entry.label,
                        entry.meta.as_deref(),
                        is_open(entry, state),
                        p,
                    );
                    if row.clicked() {
                        out.push(Action::OpenDoc(entry.doc.clone()));
                    }
                    y += metrics::TREE_ROW_H;
                }
            }
            // Keep artwork below the final object even in scrolling catalogs.
            let h = (rect.bottom() - y - 12.0).min(195.0);
            if h > 48.0 {
                let footer = Rect::from_min_max(
                    egui::pos2(rect.left(), rect.bottom() - h),
                    rect.right_bottom(),
                );
                super::art::garden(ui.painter(), footer, p, super::art::Garden::Footer);
            }
            ui.allocate_space(Vec2::new(rect.width(), y - top));
        });
}

fn group_heading(ui: &mut Ui, rect: Rect, group: &Group, state: &State) -> bool {
    let p = &state.palette;
    let id = egui::Id::new(("object_group", state.vault_revision, group.header));
    let mut expanded = ui
        .data(|d| d.get_temp::<bool>(id))
        .unwrap_or(group.initially_open);
    let response = ui.interact(rect, id, egui::Sense::click());
    if response.clicked() {
        expanded = !expanded;
        ui.data_mut(|d| d.insert_temp(id, expanded));
    }
    response.widget_info(|| {
        egui::WidgetInfo::selected(egui::WidgetType::Button, true, expanded, group.header)
    });
    response
        .ctx
        .accesskit_node_builder(id, |node| node.set_expanded(expanded));
    if response.hovered() {
        ui.painter().rect_filled(rect, 6.0, p.wash(12));
    }
    if response.has_focus() {
        ui::focus_ring(ui, rect, p, radius::PILL);
        response.scroll_to_me(None);
    }
    let centre = Pos2::new(rect.left() + 11.0, rect.center().y);
    if expanded {
        super::caret_down(ui.painter(), centre, p.text3);
    } else {
        let tip = egui::vec2(1.5, 0.0);
        let wing = egui::vec2(0.0, 3.5);
        ui.painter().add(egui::Shape::line(
            vec![centre - tip - wing, centre + tip, centre - tip + wing],
            egui::Stroke::new(1.3, p.text3),
        ));
    }
    w::text_left(
        ui.painter(),
        Pos2::new(rect.left() + 25.0, rect.center().y),
        group.header,
        role::section_label(),
        p.text2,
    );
    if !expanded {
        w::text_right(
            ui.painter(),
            Pos2::new(rect.right() - 8.0, rect.center().y),
            &group.entries.len().to_string(),
            role::meta(),
            p.text3,
        );
    }
    expanded
}

/// Chip side, and the pitch between chips.
const CHIP: f32 = 36.0;
const PITCH: f32 = 40.0;

/// Compact rail with one semantically marked chip per object.
pub(super) fn collapsed_objects(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    w::fill(ui.painter(), rect, p.ground2);
    w::hairline_right(ui.painter(), rect, p.hairline);

    // Scroll rather than truncating objects beyond the viewport.
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(rect));
    egui::ScrollArea::vertical()
        .auto_shrink([false; 2])
        .show(&mut child, |ui| {
            let top = ui.min_rect().top();
            let mut y = top + 12.0;
            // Dividers appear only between non-empty groups.
            for group in groups(state.vault())
                .iter()
                .filter(|g| !g.entries.is_empty())
            {
                if !group.initially_open && !group.entries.iter().any(|entry| is_open(entry, state))
                {
                    continue;
                }
                if y > top + 12.0 {
                    ui.painter().rect_filled(
                        Rect::from_min_size(Pos2::new(rect.left() + 12.0, y), Vec2::new(24.0, 1.0)),
                        0.0,
                        p.hairline,
                    );
                    y += 9.0;
                }
                for entry in &group.entries {
                    chip(
                        ui,
                        Rect::from_min_size(
                            Pos2::new(rect.center().x - CHIP * 0.5, y),
                            Vec2::splat(CHIP),
                        ),
                        entry,
                        state,
                        out,
                    );
                    y += PITCH;
                }
            }
            ui.allocate_space(Vec2::new(rect.width(), y - top));
        });
}

fn chip(ui: &mut Ui, r: Rect, entry: &Entry, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let on = is_open(entry, state);
    let response = ui.interact(r, egui::Id::new(("rail", &entry.doc)), egui::Sense::click());
    let name = ui::tree_name(&entry.doc, &entry.label, entry.meta.as_deref());
    response.widget_info(|| {
        egui::WidgetInfo::selected(egui::WidgetType::SelectableLabel, true, on, &name)
    });
    if response.has_focus() {
        response.scroll_to_me(None);
    }
    if !ui.is_rect_visible(r) {
        return;
    }
    if on || response.hovered() {
        ui.painter().rect_filled(
            r,
            egui::CornerRadius::same(radius::CONTROL),
            if on { p.wash(26) } else { p.wash(15) },
        );
    }
    Glyph::document(&entry.doc).paint(
        ui.painter(),
        r.center(),
        20.,
        if on {
            p.accent
        } else {
            ui::document_ink(&entry.doc, p)
        },
    );
    if response.has_focus() {
        ui::focus_ring(ui, r, p, radius::CONTROL);
    }

    if response.on_hover_text(name).clicked() {
        out.push(Action::OpenDoc(entry.doc.clone()));
    }
}
