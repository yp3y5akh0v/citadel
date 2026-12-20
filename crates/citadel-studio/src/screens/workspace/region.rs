//! Memory-region grid and selected-atom inspector.

use super::super::*;
use crate::engine::memory::AtomView;
use crate::fonts::role;
use crate::grid::{self, Align, Cell, Column, Row};
use crate::rail;
use crate::state::{Action, GridTab, Maintenance, State};
use crate::theme::Evidence;
use crate::ui;
use crate::widgets as w;
use egui::{Frame, Id, Margin, Modal, Pos2, Rect, RichText, Sense, Stroke, Ui, Vec2};

pub(super) fn region_pane(
    ui: &mut Ui,
    centre: Rect,
    state: &State,
    name: &str,
    show_forget_fallback: bool,
    out: &mut Vec<Action>,
) {
    let p = &state.palette;
    let vault = state.vault();
    let Some(region) = vault.region(name) else {
        return;
    };

    let bar = Rect::from_min_size(centre.min, Vec2::new(centre.width(), 56.));
    paint_toolbar(ui.painter(), bar, p);
    let verify_requested = if let Some(find) = &state.find {
        super::find::bar(ui, bar, state, find, out);
        false
    } else {
        toolbar(ui, bar, state, region, show_forget_fallback, out)
    };
    let notice = maintenance_notice(state, name);
    // Progress and results use the fixed application status area. A transient
    // row here would change the very viewport whose ids we just verified.
    let notice_h = if notice.is_some() { 34.0 } else { 0.0 };
    if let Some((message, tone)) = notice {
        paint_maintenance_notice(
            ui,
            Rect::from_min_size(
                Pos2::new(centre.left(), bar.bottom()),
                Vec2::new(centre.width(), notice_h),
            ),
            name,
            &message,
            tone,
            p,
        );
    }

    let body = Rect::from_min_max(
        Pos2::new(centre.left(), bar.bottom() + notice_h),
        centre.max,
    );

    match state.grid_tab {
        GridTab::Data | GridTab::Attestation => {
            let columns = data_columns(state.grid_tab);
            let event = grid::show(
                ui,
                body,
                &columns,
                region.atoms.len(),
                |i| {
                    let a = &region.atoms[i];
                    let mut row = Row::new(a.evidence(), cells_for(a, state.grid_tab, p));
                    if state.grid_tab == GridTab::Attestation {
                        row.rail = grid::Rail::WithStatusColumn;
                    } else if matches!(a.evidence(), Evidence::Unverified | Evidence::NotAttestable)
                    {
                        row.rail = grid::Rail::Hidden;
                    }
                    if state.grid_tab == GridTab::Attestation
                        || matches!(
                            a.evidence(),
                            Evidence::Erased | Evidence::Tampered | Evidence::Missing
                        )
                    {
                        row.tooltip(rail::tooltip(
                            a.evidence(),
                            a.verified_at.as_deref(),
                            a.scope(),
                        ))
                    } else {
                        row
                    }
                },
                state.scroll(),
                p,
            );
            report_grid(event, out);
            if verify_requested {
                out.push(Action::VerifyPage);
            }
        }
        GridTab::Structure => structure_pane(ui, body, region, p),
    }
}

fn toolbar(
    ui: &mut Ui,
    bar: Rect,
    state: &State,
    region: &crate::model::Region,
    no_details: bool,
    out: &mut Vec<Action>,
) -> bool {
    let p = &state.palette;
    let y = bar.center().y;
    let mut right = bar.right() - 14.;
    let active = match state.grid_tab {
        GridTab::Data => 0,
        GridTab::Structure => 1,
        GridTab::Attestation => 2,
    };
    let integrity = state.grid_tab == GridTab::Attestation;
    let mut verify = false;
    if integrity && !region.plaintext() {
        let rect = Rect::from_center_size(Pos2::new(right - 82., y), egui::vec2(164., 35.));
        let label = if state.maintenance == Maintenance::Verifying {
            "Checking…"
        } else {
            "Check for changes"
        };
        let mut btn = ui::Btn::new(label, ui::ButtonKind::Primary).keyed("check-memories");
        btn = if let Some(why) = state.verify_rows_blocker() {
            btn.unavailable(why)
        } else {
            btn.tip("Check each visible memory against its authentication code. Older records may cover content only.")
        };
        verify = ui::button(ui, rect, btn, p).clicked();
        right = rect.left() - 10.;
    } else if state.grid_tab == GridTab::Data {
        if no_details {
            let rect = Rect::from_center_size(Pos2::new(right - 68., y), egui::vec2(136., 34.));
            super::details::forget_button(ui, rect, state, region.plaintext(), out);
            right = rect.left() - 8.;
        }
        if ui::icon_button(
            ui,
            Rect::from_center_size(Pos2::new(right - 18., y), Vec2::splat(36.)),
            "find-memory",
            "Find in loaded memories (Ctrl+F)",
            crate::glyph::Glyph::Search,
            p,
        )
        .clicked()
        {
            out.push(Action::Find(crate::state::find::Intent::Open));
        }
        right -= 44.;
        let width = if right - bar.left() >= 380. { 88. } else { 36. };
        let rect = Rect::from_center_size(Pos2::new(right - width / 2., y), egui::vec2(width, 34.));
        let mut btn = ui::Btn::new("Links", ui::ButtonKind::Outlined)
            .icon(crate::glyph::Glyph::Atlas)
            .keyed("memory-atlas");
        btn = if state.can_open_memory_atlas() {
            btn.tip("Explore stored links in Atlas among up to 500 loaded memories near this row")
        } else {
            btn.unavailable("Select a loaded memory when the current operation finishes")
        };
        if ui::button(ui, rect, btn, p).clicked() {
            out.push(Action::OpenMemoryAtlas);
        }
        right = rect.left() - 6.;
    }

    let views = Rect::from_min_size(
        bar.min + egui::vec2(8., 0.),
        egui::vec2((right - bar.left() - 16.).clamp(0., 276.), bar.height()),
    );
    if let Some(i) = ui::view_tabs(
        ui,
        views,
        "grid_tab",
        &["Memories", "Region", "Integrity"],
        active,
        p,
    ) {
        out.push(Action::SetGridTab(
            [GridTab::Data, GridTab::Structure, GridTab::Attestation][i],
        ));
    }
    let n = region.atoms.len();
    let read = w::thousands(n as u64);
    let count = if integrity {
        format!(
            "{} visible",
            n.saturating_sub(state.scroll_row).min(state.visible_rows)
        )
    } else {
        match region.facts.total {
            Some(total) if total as usize == n => {
                format!("{read} {}", if n == 1 { "memory" } else { "memories" })
            }
            Some(total) => format!("{read} of {} loaded", w::thousands(total)),
            None => format!("{read} loaded"),
        }
    };
    let g = ui.painter().layout_no_wrap(count, role::body(), p.text3);
    if right - views.right() > g.size().x + 16. {
        ui.painter().galley(
            Pos2::new(right - 8. - g.size().x, y - g.size().y * 0.5),
            g,
            p.text3,
        );
    }
    verify
}

fn maintenance_notice(state: &State, region: &str) -> Option<(String, egui::Color32)> {
    let p = &state.palette;
    let owns_feedback = state.maintenance_region.as_deref() == Some(region);
    if owns_feedback {
        if let Some(error) = &state.maintenance_error {
            return Some((format!("Maintenance failed: {error}"), p.tampered));
        }
    }
    if state
        .vault()
        .region(region)
        .is_some_and(|visible| visible.facts.plaintext)
    {
        return Some((
            "Plaintext storage. Individual memories have no authentication code.".to_owned(),
            p.text3,
        ));
    }
    None
}

fn paint_maintenance_notice(
    ui: &mut Ui,
    rect: Rect,
    region: &str,
    message: &str,
    tone: egui::Color32,
    p: &crate::theme::Palette,
) {
    w::fill(ui.painter(), rect, p.ground2);
    w::hairline_bottom(ui.painter(), rect, p.hairline);
    ui.painter().rect_filled(
        Rect::from_min_size(rect.left_top(), Vec2::new(3.0, rect.height())),
        0.0,
        tone,
    );
    let galley = w::elide_galley(
        ui.painter(),
        message,
        role::meta(),
        (rect.width() - 28.0).max(0.0),
        p.text2,
    );
    let elided = galley.elided || galley.text() != message;
    ui.painter().galley(
        Pos2::new(rect.left() + 12.0, rect.center().y - galley.size().y * 0.5),
        galley,
        p.text2,
    );
    let response = ui.interact(
        rect,
        Id::new(("maintenance_notice", region)),
        Sense::hover(),
    );
    let accessible = message.to_owned();
    response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Label, true, &accessible));
    if elided {
        response.on_hover_text(message);
    }
}

fn data_columns(tab: GridTab) -> Vec<Column> {
    match tab {
        GridTab::Attestation => vec![
            Column::fixed("ID", 64., Align::Left),
            Column::flex("Memory", Align::Left),
            Column::fixed("Status", 125., Align::Left),
            Column::fixed("Covers", 150., Align::Left),
        ],
        _ => vec![
            Column::flex("Content", Align::Left),
            Column::fixed("Kind", 98.0, Align::Left),
            Column::fixed("Created", 167.0, Align::Left),
        ],
    }
}

fn cells_for(a: &AtomView, tab: GridTab, p: &crate::theme::Palette) -> Vec<Cell> {
    let evidence = a.evidence();
    let tone = match evidence {
        Evidence::Erased | Evidence::Missing => Some(p.text4),
        Evidence::Tampered => Some(p.tampered),
        _ => None,
    };
    let text = match evidence {
        Evidence::Tampered => "Memory failed its integrity check",
        Evidence::Erased => "Memory key erased",
        Evidence::Missing => "Memory missing",
        _ => &a.text,
    };
    match tab {
        GridTab::Attestation => vec![
            Cell::new(a.id.to_string()),
            Cell::prose(text, tone),
            Cell::prose(evidence.label(), evidence.colour(p)),
            Cell::prose(
                match evidence {
                    Evidence::Verified if a.aad_bound => "Content and origin",
                    Evidence::Verified => "Content only",
                    _ => "—",
                },
                Some(p.text3),
            ),
        ],
        _ => vec![
            Cell::prose(text, tone),
            Cell::prose(&a.kind, Some(p.text3)),
            Cell::prose(&a.created(), Some(p.text3)),
        ],
    }
}

fn structure_pane(ui: &mut Ui, rect: Rect, region: &crate::model::Region, p: &Palette) {
    let area = Rect::from_min_max(
        rect.min + egui::vec2(24., 12.),
        rect.max - egui::vec2(18., 10.),
    );
    if !area.is_positive() {
        return;
    }
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(area));
    child.set_clip_rect(area);
    egui::ScrollArea::vertical()
        .id_salt("region-facts")
        .show(&mut child, |ui| {
            ui.set_width((area.width() - 12.).clamp(120., 580.));
            ui.add_space(12.);
            ui.label(
                RichText::new(region.name())
                    .font(role::display(22.))
                    .color(p.text1),
            );
            ui.add_space(16.);
            let total = region
                .facts
                .total
                .map(w::thousands)
                .unwrap_or_else(|| "Unknown".into());
            let fields = [
                ("Dimensions", region.facts.dim.to_string()),
                ("Distance metric", region.facts.metric_label().to_owned()),
                ("Model", region.facts.model.clone()),
                ("Stored memories", total),
                ("Loaded", w::thousands(region.atoms.len() as u64)),
                (
                    "Storage",
                    if region.plaintext() {
                        "Plaintext"
                    } else {
                        "Encrypted"
                    }
                    .to_owned(),
                ),
            ];
            for (title, value) in fields {
                super::details::fact(ui, title, &value, p);
            }
        });
}

pub(super) fn forget_confirmation(ui: &mut Ui, bounds: Rect, state: &State, out: &mut Vec<Action>) {
    let Some(prompt) = &state.forget_prompt else {
        return;
    };
    let p = &state.palette;
    let width = (bounds.width() - 32.0).clamp(260.0, 460.0);
    let warning = if prompt.plaintext {
        "Citadel will permanently delete this memory. Plaintext memories have no key to destroy."
    } else {
        "Citadel will destroy the key for this memory. The encrypted bytes will remain unreadable."
    };
    let modal = Modal::new(Id::new("forget_confirmation"))
        .frame(
            Frame::new()
                .fill(p.ground3)
                .stroke(Stroke::new(1.0, p.hairline_strong))
                .corner_radius(crate::theme::radius::CARD)
                .inner_margin(Margin::same(20)),
        )
        .backdrop_color(crate::theme::Palette::tint(p.ground0, 232))
        .show(ui.ctx(), |ui| {
            ui.set_width(width - 40.);
            ui.ctx().accesskit_node_builder(ui.unique_id(), |node| {
                node.set_role(egui::accesskit::Role::Dialog);
                node.set_label(format!("Confirm forgetting memory {}", prompt.atom_id));
            });
            ui.label(
                RichText::new(format!("Forget memory #{}?", prompt.atom_id))
                    .font(role::display(21.))
                    .color(p.text1),
            );
            ui.add_space(8.0);
            ui.add(
                egui::Label::new(RichText::new(warning).font(role::body()).color(p.text2)).wrap(),
            );
            ui.add_space(18.0);
            ui.label(
                RichText::new("This action cannot be undone.")
                    .font(role::meta())
                    .color(p.tampered),
            );
            ui.add_space(14.0);

            let (_, row) = ui.allocate_space(Vec2::new(ui.available_width(), 38.0));
            let confirm = Rect::from_min_size(
                Pos2::new(row.right() - 116.0, row.top()),
                Vec2::new(116.0, 38.0),
            );
            let cancel = Rect::from_min_size(
                Pos2::new(confirm.left() - 108.0, row.top()),
                Vec2::new(96.0, 38.0),
            );
            let cancel = ui::button(ui, cancel, ui::Btn::new("Cancel", ui::ButtonKind::Ghost), p);
            let confirm = ui::button(
                ui,
                confirm,
                ui::Btn::new("Forget", ui::ButtonKind::Danger).keyed("Confirm forget"),
                p,
            );

            let focus = ui.ctx().memory(|memory| memory.focused());
            if focus != Some(cancel.id) && focus != Some(confirm.id) {
                cancel.request_focus();
            }
            (cancel.clicked(), confirm.clicked())
        });

    if modal.inner.1 {
        out.push(Action::ConfirmForget);
    } else if modal.inner.0 || modal.should_close() {
        out.push(Action::CancelForget);
    }
}
