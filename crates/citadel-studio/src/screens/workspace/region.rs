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
    let y = bar.center().y;
    let mut right = bar.right() - 14.;
    if show_forget_fallback {
        let forget = Rect::from_center_size(Pos2::new(right - 57., y), Vec2::new(114., 34.));
        super::details::forget_button(ui, forget, state, region.facts.plaintext, out);
        right = forget.left() - 8.;
    }
    let verify = Rect::from_center_size(Pos2::new(right - 55., y), Vec2::new(110., 34.));
    let label = if state.maintenance == Maintenance::Verifying {
        "Verifying…"
    } else {
        "Verify rows"
    };
    let mut btn = ui::Btn::new(label, ui::ButtonKind::Outlined).keyed("Verify visible rows");
    btn = if let Some(why) = state.verify_rows_blocker() {
        btn.unavailable(why)
    } else {
        btn.tip("Check the bytes and origin of every visible memory row")
    };
    let verify_requested = ui::button(ui, verify, btn, p).clicked();
    let active = match state.grid_tab {
        GridTab::Data => 0,
        GridTab::Structure => 1,
        GridTab::Attestation => 2,
    };
    let width = (verify.left() - bar.left() - 26.).clamp(0., 317.);
    let views = Rect::from_min_size(bar.min + egui::vec2(8., 0.), Vec2::new(width, bar.height()));
    if let Some(i) = ui::view_tabs(
        ui,
        views,
        "grid_tab",
        &["Data", "Structure", "Attestation"],
        active,
        p,
    ) {
        out.push(Action::SetGridTab(
            [GridTab::Data, GridTab::Structure, GridTab::Attestation][i],
        ));
    }
    let read = w::thousands(region.atoms.len() as u64);
    let count = match region.facts.total {
        Some(total) if total as usize == region.atoms.len() => format!("{read} atoms"),
        Some(total) => format!("{read} of {} loaded", w::thousands(total)),
        None => format!("{read} loaded"),
    };
    let g = ui.painter().layout_no_wrap(count, role::body(), p.text3);
    if verify.left() - views.right() > g.size().x + 27. {
        ui.painter().galley(
            Pos2::new(verify.left() - 18. - g.size().x, y - g.size().y * 0.5),
            g,
            p.text3,
        );
    }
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
            let event =
                grid::show(
                    ui,
                    body,
                    &columns,
                    region.atoms.len(),
                    |i| {
                        let a = &region.atoms[i];
                        Row::new(a.evidence(), cells_for(a, state.grid_tab, p)).tooltip(
                            rail::tooltip(a.evidence(), a.verified_at.as_deref(), a.scope()),
                        )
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
            "Plaintext region. Rows cannot be verified. Forget atom permanently deletes the row."
                .to_owned(),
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
            Column::fixed("Atom ID", 93., Align::Left),
            Column::fixed("Verdict", 132., Align::Left),
            Column::fixed("Key slot", 122., Align::Left),
            Column::flex("Scope", Align::Left),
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
    match tab {
        GridTab::Attestation => vec![
            Cell::new(a.id.to_string()),
            Cell::prose(evidence.label(), evidence.colour(p)),
            Cell::prose(&a.key_label(), Some(p.text2)),
            Cell::prose(a.scope(), Some(p.text3)),
        ],
        // Expose only columns returned by `AtomHit`.
        _ => vec![
            Cell::prose(&a.text, tone),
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
                ("Stored atoms", total),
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
        "This permanently deletes the row. Plaintext regions have no per-atom key to destroy."
    } else {
        "This permanently destroys the atom key. Its ciphertext remains, but the content cannot be recovered."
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
            ui.set_width(width - 40.0);
            ui.ctx().accesskit_node_builder(ui.unique_id(), |node| {
                node.set_role(egui::accesskit::Role::Dialog);
                node.set_label(format!("Confirm forgetting atom {}", prompt.atom_id));
            });
            ui.label(
                RichText::new(format!("Forget atom {}?", prompt.atom_id))
                    .font(role::section())
                    .color(p.text1),
            );
            ui.add_space(8.0);
            ui.add(
                egui::Label::new(RichText::new(warning).font(role::cell()).color(p.text2)).wrap(),
            );
            ui.add_space(18.0);
            ui.label(
                RichText::new("This action cannot be undone.")
                    .font(role::meta())
                    .color(p.tampered),
            );
            ui.add_space(14.0);

            let (_, row) = ui.allocate_space(Vec2::new(ui.available_width(), 32.0));
            let confirm = Rect::from_min_size(
                Pos2::new(row.right() - 116.0, row.top()),
                Vec2::new(116.0, 32.0),
            );
            let cancel = Rect::from_min_size(
                Pos2::new(confirm.left() - 108.0, row.top()),
                Vec2::new(96.0, 32.0),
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
