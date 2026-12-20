//! The selected memory is the primary content. Its provenance and verification
//! scope scroll with it, while the destructive action stays in a separate footer.
use super::super::inspector_empty;
use crate::engine::memory::AtomView;
use crate::fonts::role;
use crate::rail;
use crate::state::{Action, Maintenance, State};
use crate::theme::{Evidence, Palette};
use crate::ui::{self, Btn, ButtonKind};
use crate::widgets as w;
use egui::{pos2, vec2, Id, Rect, RichText, Sense, Ui};

pub(super) fn atom_inspector(ui: &mut Ui, insp: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let Some(region) = state.visible_region() else {
        inspector_empty(ui.painter(), insp, "Memory", "No region is open.", p);
        return;
    };
    if let Some(reason) = &region.facts.unreadable {
        inspector_empty(ui.painter(), insp, "Region unavailable", reason, p);
        return;
    }
    let Some(atom) = region.atoms.get(state.selected_row) else {
        let why = if region.facts.total == Some(0) {
            "This region has no memories."
        } else if region.atoms.is_empty() {
            "Loading memories…"
        } else {
            "Select a memory to read it."
        };
        inspector_empty(ui.painter(), insp, "Memory", why, p);
        return;
    };
    let head = Rect::from_min_size(insp.min, vec2(insp.width(), 56.));
    let title = format!("Memory #{}", atom.id);
    w::text_left(
        ui.painter(),
        head.left_center() + vec2(22., 0.),
        &title,
        role::display(18.),
        p.text1,
    );
    let copy = Rect::from_center_size(head.right_center() - vec2(32., 0.), vec2(34., 34.));
    if !atom.text.is_empty()
        && !matches!(
            atom.evidence(),
            Evidence::Erased | Evidence::Missing | Evidence::Tampered
        )
    {
        ui::copy(
            ui,
            copy,
            "copy-memory",
            "Copy memory text",
            || atom.text.clone(),
            p,
        );
    }
    w::hairline_bottom(ui.painter(), head, p.hairline);
    let forget = Rect::from_min_size(insp.left_bottom() + vec2(22., -52.), vec2(136., 36.));
    let foot = Rect::from_min_max(pos2(insp.left(), forget.top() - 15.), insp.max);
    w::hairline_top(ui.painter(), foot, p.hairline_quiet);
    forget_button(ui, forget, state, region.facts.plaintext, out);

    let area = Rect::from_min_max(
        head.left_bottom() + vec2(22., 0.),
        foot.right_top() - vec2(16., 0.),
    );
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(area));
    child.set_clip_rect(area);
    // Reset only on a real change of selection, not on a verification refresh.
    let selection = Id::new((state.vault_revision, region.name(), atom.id));
    let key = Id::new("inspected-atom");
    let changed = child.data_mut(|d| {
        let changed = d.get_temp::<Id>(key) != Some(selection);
        d.insert_temp(key, selection);
        changed
    });
    let mut scroll = egui::ScrollArea::vertical()
        .id_salt("memory-detail")
        .auto_shrink([false, false]);
    if changed {
        scroll = scroll.vertical_scroll_offset(0.);
    }
    scroll.show(&mut child, |ui| {
        ui.set_width(area.width() - 6.);
        ui.add_space(22.);
        let status = atom.evidence();
        if matches!(
            status,
            Evidence::Tampered | Evidence::Missing | Evidence::Erased
        ) {
            evidence(ui, atom, p);
        } else {
            ui.label(
                RichText::new(if atom.text.is_empty() {
                    "Empty memory"
                } else {
                    &atom.text
                })
                .font(role::intro())
                .color(p.text1),
            );
        }
        ui.add_space(17.);
        rule(ui, p);
        fact(ui, "Type", &atom.kind, p);
        fact(ui, "Created", &atom.created(), p);
        if atom.immutable {
            fact(ui, "Read-only", "Yes", p);
        }
        ui.add_space(7.);
        rule(ui, p);
        if state.grid_tab != crate::state::GridTab::Attestation {
            return;
        }
        if !matches!(
            status,
            Evidence::Tampered | Evidence::Missing | Evidence::Erased
        ) {
            evidence(ui, atom, p);
        }
        if atom.verified_at.is_some() {
            fact(ui, "Checked", atom.checked(), p);
        }
        if atom.key_slot.is_some() {
            fact(ui, "Key slot", &atom.key_label(), p);
        }
        if status == Evidence::Verified {
            fact(
                ui,
                "Origin bound",
                if atom.aad_bound { "Yes" } else { "No" },
                p,
            );
        }
        ui.add_space(9.);
        let (_, row) = ui.allocate_space(vec2(ui.available_width(), 40.));
        ui::disclosure(ui, row, "evidence-key", "Integrity guide", "", p);
        if ui::expanded(ui, "evidence-key") {
            legend(ui, p, state.ppp);
        }
        ui.add_space(14.);
    });
}

pub(super) fn forget_button(
    ui: &mut Ui,
    r: Rect,
    s: &State,
    plaintext: bool,
    out: &mut Vec<Action>,
) {
    let title = if s.maintenance == Maintenance::Forgetting {
        "Forgetting…"
    } else {
        "Forget memory"
    };
    let mut btn = Btn::new(title, ButtonKind::Danger).keyed("forget-memory");
    btn = if let Some(reason) = s.forget_row_blocker() {
        btn.unavailable(reason)
    } else if plaintext {
        btn.tip("Permanently delete the selected row. There is no key to erase.")
    } else {
        btn.tip("Permanently destroy the selected memory’s key.")
    };
    if ui::button(ui, r, btn, &s.palette).clicked() {
        out.push(Action::BeginForgetSelected);
    }
}

fn rule(ui: &mut Ui, p: &Palette) {
    let (_, row) = ui.allocate_space(vec2(ui.available_width(), 14.));
    w::hairline_top(ui.painter(), row, p.hairline_quiet);
}

pub(super) fn fact(ui: &mut Ui, title: &str, value: &str, p: &Palette) {
    let width = ui.available_width();
    let (_, row) = ui.allocate_space(vec2(width, 31.));
    let left = w::text_left(
        ui.painter(),
        row.left_center(),
        title,
        role::body(),
        p.text3,
    );
    let g = w::elide_galley(
        ui.painter(),
        value,
        role::chrome(),
        width - left - 12.,
        p.text1,
    );
    let elided = g.elided || g.text() != value;
    let origin = row.right_center() - vec2(g.size().x, g.size().y / 2.);
    ui.painter().galley(origin, g, p.text1);
    let text = format!("{title}  {value}");
    let response = ui.interact(row, ui.next_auto_id(), Sense::hover());
    response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Label, true, &text));
    if elided {
        response.on_hover_text(&text);
    }
}

fn evidence(ui: &mut Ui, atom: &AtomView, p: &Palette) {
    let ev = atom.evidence();
    let ink = ev.colour(p).unwrap_or(p.text2);
    let (_, row) = ui.allocate_space(vec2(ui.available_width(), 30.));
    ui.painter()
        .circle_filled(row.left_center() + vec2(5., 0.), 4.5, ink);
    w::text_left(
        ui.painter(),
        row.left_center() + vec2(19., 0.),
        ev.label(),
        role::section(),
        ink,
    );
    let detail = match ev {
        Evidence::Verified if atom.aad_bound => {
            "The content and origin match the stored authentication code."
        }
        Evidence::Verified => {
            "Citadel authenticated the content. This format does not bind its origin."
        }
        Evidence::Unverified => {
            "Check visible memories to see if their contents still match the stored authentication codes."
        }
        Evidence::Erased => "The key has been destroyed. Its ciphertext can no longer be read.",
        Evidence::Tampered => "Authentication failed. The stored content cannot be trusted.",
        Evidence::Missing => "The index points to a missing memory.",
        Evidence::NotAttestable => "This plaintext region has no authentication codes for individual memories.",
    };
    let description = if ev == Evidence::NotAttestable {
        "Not attestable — plaintext region"
    } else {
        ev.label()
    };
    w::semantic_status(
        ui,
        row,
        "memory-evidence",
        description,
        matches!(ev, Evidence::Tampered | Evidence::Missing),
    );
    ui.add_space(4.);
    ui.label(RichText::new(detail).font(role::body()).color(p.text3));
    ui.add_space(10.);
}

fn legend(ui: &mut Ui, p: &Palette, ppp: f32) {
    for ev in rail::ALL {
        let (_, row) = ui.allocate_space(vec2(ui.available_width(), 30.));
        let swatch = Rect::from_min_size(row.min + vec2(4., 5.), vec2(4., 20.));
        rail::paint(ui.painter(), swatch, ev, p, ppp);
        let context = match ev {
            Evidence::Verified => "Matches stored check",
            Evidence::Unverified => "No check this session",
            Evidence::Erased => "Cannot decrypt",
            Evidence::Tampered => "Check failed",
            Evidence::Missing => "Record unavailable",
            Evidence::NotAttestable => "Plaintext region",
        };
        w::text_left(
            ui.painter(),
            row.left_center() + vec2(19., 0.),
            ev.label(),
            role::chrome(),
            p.text2,
        );
        w::text_right(
            ui.painter(),
            row.right_center(),
            context,
            role::meta(),
            p.text3,
        );
        let accessible = format!(
            "{} {} — {context}. {}",
            rail::glyph(ev),
            ev.label(),
            ev.scope()
        );
        let response = ui.interact(
            row,
            Id::new(("evidence_legend", ev.label())),
            Sense::hover(),
        );
        response
            .widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Label, true, &accessible));
        response.on_hover_text(accessible);
    }
}
