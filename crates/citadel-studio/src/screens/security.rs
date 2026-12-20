//! Storage checks and memory checks have different scopes and separate actions.
mod passphrase;

use crate::fonts::role;
use crate::glyph::Glyph;
use crate::model::{Readback, Vault};
use crate::state::{Action, Doc, GridTab, IntegrityState, State};
use crate::theme::{Evidence, Palette};
use crate::ui::{self, Btn, ButtonKind};
use crate::widgets as w;
use egui::{pos2, vec2, Color32, Rect, RichText, Ui};
pub fn pane(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    w::fill(ui.painter(), rect, state.palette.ground1);

    let source = if state.palette_open {
        egui::scroll_area::ScrollSource::NONE
    } else {
        egui::scroll_area::ScrollSource::default()
    };
    let (output, bar_id) = ui
        .scope_builder(egui::UiBuilder::new().max_rect(rect), |ui| {
            ui.set_clip_rect(rect);
            let scroll_id = ui.make_persistent_id(egui::IdSalt::new("vault_security"));
            let bar_id = scroll_id.with("keyboard_scrollbar");
            ui.interact(rect, bar_id, egui::Sense::focusable_noninteractive())
                .widget_info(|| egui::WidgetInfo::new(egui::WidgetType::ScrollBar));
            let estimated_max = ui
                .data(|d| d.get_temp::<f32>(bar_id.with("max")))
                .unwrap_or(0.);
            let mut requested = state.pane_scroll.clamp(0.0, estimated_max);
            if !state.palette_open && ui.memory(|memory| memory.has_focus(bar_id)) {
                let page = (rect.height() - 40.0).max(40.0);
                ui.input_mut(|input| {
                    if input.consume_key(egui::Modifiers::NONE, egui::Key::ArrowUp) {
                        requested -= 40.0;
                    }
                    if input.consume_key(egui::Modifiers::NONE, egui::Key::ArrowDown) {
                        requested += 40.0;
                    }
                    if input.consume_key(egui::Modifiers::NONE, egui::Key::PageUp) {
                        requested -= page;
                    }
                    if input.consume_key(egui::Modifiers::NONE, egui::Key::PageDown) {
                        requested += page;
                    }
                    if input.consume_key(egui::Modifiers::NONE, egui::Key::Home) {
                        requested = 0.0;
                    }
                    if input.consume_key(egui::Modifiers::NONE, egui::Key::End) {
                        requested = estimated_max;
                    }
                });
                requested = requested.clamp(0.0, estimated_max);
            }
            let output = egui::ScrollArea::vertical()
                .id_salt("vault_security")
                .auto_shrink([false, false])
                .scroll_source(source)
                .vertical_scroll_offset(requested)
                .show(ui, |ui| {
                    let width = (ui.available_width() - 64.).clamp(360., 790.);
                    let mut inner = ui.available_rect_before_wrap();
                    let left = inner.center().x - width * 0.5;
                    inner.min.x = left;
                    inner.max.x = left + width;
                    ui.scope_builder(egui::UiBuilder::new().max_rect(inner), |ui| {
                        ui.spacing_mut().item_spacing.y = 0.;
                        ui.set_width(width);
                        column(ui, state, out);
                    });
                });
            (output, bar_id)
        })
        .inner;

    let max = (output.content_size.y - output.inner_rect.height()).max(0.0);
    ui.data_mut(|d| d.insert_temp(bar_id.with("max"), max));
    ui.ctx()
        .accesskit_node_builder(output.id.with(1), |node| node.set_hidden());
    if max > 0.0 {
        ui.ctx().accesskit_node_builder(bar_id, |node| {
            node.set_label("Vault security content");
            node.set_min_numeric_value(0.0);
            node.set_max_numeric_value(f64::from(max));
            node.set_numeric_value(f64::from(output.state.offset.y));
            node.set_numeric_value_step(40.0);
        });
    }

    let next = output.state.offset.y.clamp(0.0, max);
    if next != state.pane_scroll {
        out.push(Action::ScrollPane(next));
    }
}

fn row(ui: &mut Ui, h: f32) -> Rect {
    ui.allocate_space(vec2(ui.available_width(), h)).1
}

fn trailing(r: Rect, width: f32) -> Rect {
    Rect::from_center_size(r.right_center() - vec2(width / 2., 0.), vec2(width, 36.))
}

fn note(ui: &mut Ui, text: impl Into<String>, ink: Color32) {
    ui.add(
        egui::Label::new(RichText::new(text.into()).font(role::body()).color(ink))
            .wrap()
            .selectable(true),
    );
}

fn section(ui: &mut Ui, title: &str, p: &Palette) -> Rect {
    ui.add_space(18.);
    let rect = row(ui, 58.);
    w::hairline_top(ui.painter(), rect, p.hairline);
    w::text_left(
        ui.painter(),
        rect.left_center(),
        title,
        role::display(19.),
        p.text1,
    );
    ui.ctx()
        .accesskit_node_builder(ui.id().with(title), |node| {
            node.set_role(egui::accesskit::Role::Heading);
            node.set_label(title);
        });
    rect
}

fn column(ui: &mut Ui, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let vault = state.vault();
    ui.add_space(24.);
    let header = row(ui, 48.);
    w::text_left(
        ui.painter(),
        header.left_center(),
        "Vault security",
        role::display(28.),
        p.text1,
    );
    w::semantic_status(
        ui,
        header,
        "vault-security-heading",
        "Vault security",
        false,
    );
    if vault.is_demo {
        w::text_right(
            ui.painter(),
            header.right_center(),
            "Demo vault",
            role::chrome(),
            p.text3,
        );
    } else {
        passphrase::show(ui, header, state, out);
    }
    ui.add_space(18.);
    storage(ui, state, out);
    memory(ui, vault, p, out);
    details(ui, vault, p);
    audit(ui, vault, p);
    receipts(ui, vault, p);
    ui.add_space(36.);
}

fn storage(ui: &mut Ui, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let checking = matches!(state.integrity, IntegrityState::Checking);
    let (label, action) = integrity_button(&state.integrity);
    let (title, subtitle, ink) = match &state.integrity {
        IntegrityState::None => (
            "Storage integrity",
            "Check saved snapshots for damaged or altered data.".to_owned(),
            p.accent,
        ),
        IntegrityState::Checking => (
            "Checking storage…",
            "You can cancel after the current page.".to_owned(),
            p.accent,
        ),
        IntegrityState::Failed(_) => (
            "Storage check incomplete",
            "See the error below before trying again.".to_owned(),
            p.missing,
        ),
        IntegrityState::Checked(f) if f.errors.is_empty() => (
            "Storage check passed",
            format!(
                "{} page reads across saved snapshots. No errors.",
                w::thousands(f.pages_checked)
            ),
            p.verified,
        ),
        IntegrityState::Checked(f) => (
            "Storage needs attention",
            format!(
                "{} issues in {} page reads. {} signs of tampering.",
                f.errors.len(),
                w::thousands(f.pages_checked),
                f.tampered()
            ),
            if f.tampered() > 0 {
                p.tampered
            } else {
                p.missing
            },
        ),
    };
    let mut btn = Btn::new(label, ButtonKind::Outlined).keyed(if checking {
        "cancel-storage"
    } else {
        "check-storage"
    });
    if !checking {
        if let Some(why) = state.foreground_blocker() {
            btn = btn.unavailable(why);
        }
    }
    egui::Frame::new()
        .fill(Palette::tint(ink, 17))
        .corner_radius(12)
        .inner_margin(18)
        .show(ui, |ui| {
            ui.set_min_width(ui.available_width());
            let bounds = ui.available_rect_before_wrap();
            let mut text = bounds;
            text.min.x += 44.;
            text.max.x -= 160.;
            ui.scope_builder(egui::UiBuilder::new().max_rect(text), |ui| {
                ui.set_width(text.width());
                ui.label(RichText::new(title).font(role::section()).color(p.text1));
                ui.add_space(4.);
                note(ui, subtitle, p.text2);
            });
            let content =
                Rect::from_min_max(bounds.min, pos2(bounds.right(), ui.min_rect().bottom()));
            let icon = if matches!(&state.integrity, IntegrityState::Checked(f) if f.errors.is_empty()) {
                Glyph::Shield
            } else {
                Glyph::Vault
            };
            icon.paint(
                ui.painter(),
                content.left_center() + vec2(14., 0.),
                29.,
                ink,
            );
            if ui::button(ui, trailing(content, 144.), btn, p).clicked() {
                out.push(action);
            }
        });
    match &state.integrity {
        IntegrityState::Failed(e) => {
            ui.add_space(10.);
            note(ui, e.to_string(), p.missing);
        }
        IntegrityState::Checked(f) => {
            for (i, err) in f.errors.iter().enumerate() {
                ui.add_space(8.);
                let color = integrity_evidence(err.tampered)
                    .and_then(|v| v.colour(p))
                    .unwrap_or(p.missing);
                note(ui, format!("{}. {}", i + 1, err.message), color);
            }
        }
        _ => {}
    }
}

fn integrity_button(state: &IntegrityState) -> (&'static str, Action) {
    match state {
        IntegrityState::None => ("Check storage", Action::CheckIntegrity),
        IntegrityState::Checking => ("Cancel", Action::CancelQuery),
        IntegrityState::Checked(_) | IntegrityState::Failed(_) => {
            ("Check again", Action::CheckIntegrity)
        }
    }
}

fn integrity_evidence(tampered: bool) -> Option<Evidence> {
    tampered.then_some(Evidence::Tampered)
}

/// Prioritise a failed check over pending work. Only scan when opening the review.
fn review(vault: &Vault, out: &mut Vec<Action>) {
    let sealed = || vault.regions.iter().filter(|r| !r.plaintext());
    let target = sealed()
        .flat_map(|r| {
            r.atoms
                .iter()
                .enumerate()
                .map(move |(i, a)| (r, i, a.evidence()))
        })
        .min_by_key(|(_, _, e)| match e {
            Evidence::Tampered | Evidence::Missing => 0,
            Evidence::Unverified => 1,
            Evidence::Erased => 2,
            _ => 3,
        })
        .map(|(r, i, _)| (r, i))
        .or_else(|| sealed().next().map(|r| (r, 0)));
    if let Some((r, i)) = target {
        out.push(Action::OpenDoc(Doc::Region(r.name().to_owned())));
        out.push(Action::SetGridTab(GridTab::Attestation));
        out.push(Action::SelectRow(i));
        out.push(Action::ScrollTo(i.saturating_sub(2)));
    }
}

fn memory(ui: &mut Ui, vault: &Vault, p: &Palette, out: &mut Vec<Action>) {
    let header = section(ui, "Memory integrity", p);
    let c = vault.counts();
    let sealed = vault.regions.iter().any(|r| !r.plaintext());
    let alert = c.tampered + c.missing > 0;
    if sealed {
        let btn = Btn::new(
            if alert {
                "Review issues"
            } else {
                "Review memories"
            },
            ButtonKind::Outlined,
        )
        .keyed("review-memories")
        .tip("Open the first failed or unchecked memory in its region");
        if ui::button(ui, trailing(header, 168.), btn, p).clicked() {
            review(vault, out);
        }
    }
    if c.total() == 0 {
        note(
            ui,
            if sealed {
                "Open a region to load memories for individual checks."
            } else if vault.regions.is_empty() {
                "This vault has no memory regions."
            } else {
                "This vault has only plaintext regions."
            },
            p.text3,
        );
        return;
    }
    let series = [
        (Evidence::Verified, c.verified, "Passed"),
        (Evidence::Unverified, c.unverified, "Not checked"),
        (Evidence::Tampered, c.tampered, "Failed"),
        (Evidence::Missing, c.missing, "Missing"),
        (Evidence::Erased, c.erased, "Key erased"),
        (Evidence::NotAttestable, c.not_attestable, "Plaintext"),
    ];
    let unit = if c.total() == 1 { "memory" } else { "memories" };
    let summary = format!(
        "{} {unit} loaded. Each check compares a memory with its stored authentication code.",
        w::thousands(c.total().into())
    );
    note(ui, summary, p.text2);
    ui.add_space(16.);
    let bar = row(ui, 7.);
    let mut x = bar.left();
    let mut labels = Vec::new();
    for (ev, n, label) in series {
        if n == 0 {
            continue;
        }
        let width = bar.width() * n as f32 / c.total() as f32;
        let ink = ev.colour(p).unwrap_or(p.hairline_strong);
        let rect = Rect::from_min_size(pos2(x, bar.top()), vec2(width, bar.height()));
        ui.painter().rect_filled(rect, 2., ink);
        x += width;
        labels.push((ink, format!("{} {label}", w::thousands(n.into()))));
    }
    ui.add_space(10.);
    ui.horizontal_wrapped(|ui| {
        ui.spacing_mut().item_spacing = vec2(6., 6.);
        for (ink, text) in labels {
            let (_, dot) = ui.allocate_space(vec2(11., 22.));
            ui.painter().circle_filled(dot.center(), 4., ink);
            ui.label(RichText::new(text).font(role::chrome()).color(p.text1));
            ui.add_space(12.);
        }
    });
    if c.not_attestable > 0 {
        ui.add_space(6.);
        note(
            ui,
            "Plaintext memories have no individual authentication code.",
            p.text3,
        );
    }
}

fn details(ui: &mut Ui, vault: &Vault, p: &Palette) {
    section(ui, "Encryption and storage", p);
    let facts = &vault.facts;
    let root = &facts.stats.merkle_root;
    let hex = || {
        root.iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let count = w::thousands(facts.stats.total_pages as u64);
    for (label, value) in [
        ("Cipher", facts.key_file.cipher.as_str()),
        ("Key derivation", facts.key_file.kdf.as_str()),
        ("Current pages", &count),
    ] {
        let r = row(ui, 31.);
        w::text_left(ui.painter(), r.left_center(), label, role::body(), p.text2);
        w::text_left(
            ui.painter(),
            r.left_center() + vec2(180., 0.),
            value,
            role::cell(),
            p.text1,
        );
        w::semantic_status(ui, r, label, &format!("{label} {value}"), false);
    }
    let r = row(ui, 36.);
    let hash = hex();
    let label = "Default tree root";
    w::text_left(ui.painter(), r.left_center(), label, role::body(), p.text2);
    let fitted = w::elide_galley(
        ui.painter(),
        &hash,
        role::cell_compact(),
        r.width() - 230.,
        p.text1,
    );
    let shown = if fitted.elided {
        crate::model::digest_label(root)
    } else {
        hash.clone()
    };
    w::text_left(
        ui.painter(),
        r.left_center() + vec2(180., 0.),
        &shown,
        role::cell_compact(),
        p.text1,
    );
    w::semantic_status(
        ui,
        r.shrink2(vec2(40., 0.)),
        "vault-root",
        &format!("Default tree Merkle root {hash}"),
        false,
    );
    ui::copy(
        ui,
        trailing(r, 36.),
        "copy-root",
        "Copy Merkle root of the default tree",
        || hash,
        p,
    );
}

fn audit(ui: &mut Ui, vault: &Vault, p: &Palette) {
    section(ui, "Audit log", p);
    let Some(log) = &vault.facts.audit else {
        note(ui, "This vault has no audit log.", p.text3);
        return;
    };
    let status = if log.chain_links() {
        "Chain intact"
    } else {
        "Broken chain"
    };
    let entries = w::thousands(log.entries);
    let label = if log.entries == 1 { "entry" } else { "entries" };
    let segments = log.segments.len();
    let unit = if segments == 1 { "segment" } else { "segments" };
    note(
        ui,
        format!("{status}   ·   {entries} {label}   ·   {segments} {unit}"),
        if log.chain_links() {
            p.text2
        } else {
            p.tampered
        },
    );
    for seg in log.segments.iter().filter(|s| !s.chain_valid) {
        let text = match seg.break_at {
            Some(n) => format!("{} breaks at entry {}", seg.name, n),
            None => format!("{} failed its integrity check", seg.name),
        };
        ui.add_space(6.);
        note(ui, text, p.tampered);
    }
    let shortfall = log.count_shortfall();
    if shortfall > 0 {
        ui.add_space(6.);
        note(
            ui,
            format!(
                "The unauthenticated header lists {} more entries than Studio could read.",
                w::thousands(shortfall)
            ),
            p.missing,
        );
    }
}

fn tombstone_summary(count: u64) -> String {
    let unit = if count == 1 {
        "memory key slot is"
    } else {
        "memory key slots are"
    };
    format!("{count} {unit} marked erased right now. Slots can be reused.")
}

fn receipts(ui: &mut Ui, vault: &Vault, p: &Palette) {
    section(ui, "Erasure receipts", p);
    let status = vault.facts.keys.atom.map_or_else(
        || "This vault has no individual memory key store.".to_owned(),
        |keys| tombstone_summary(u64::from(keys.tombstoned)),
    );
    note(ui, status, p.text2);
    ui.add_space(6.);
    if vault.receipts.is_empty() {
        note(
            ui,
            "No erasures in this session. Studio keeps receipts only until you close the vault.",
            p.text3,
        );
        return;
    }
    note(
        ui,
        "These receipts are available until you close the vault.",
        p.text3,
    );
    for (index, entry) in vault.receipts.iter().enumerate().rev() {
        ui.add_space(12.);
        let head = row(ui, 36.);
        let unit = if entry.atoms() == 1 {
            "memory"
        } else {
            "memories"
        };
        let title = format!(
            "{}   ·   {} {unit}   ·   {}",
            entry.region,
            entry.atoms(),
            entry.issued
        );
        let fit = w::elide_galley(
            ui.painter(),
            &title,
            role::section(),
            head.width() - 50.,
            p.text1,
        );
        ui.painter().galley(
            head.left_center() - vec2(0., fit.size().y / 2.),
            fit,
            p.text1,
        );
        let readback = entry.readback();
        let sync = if entry.receipt.fsync { "yes" } else { "no" };
        let text = format!(
            "{}   ·   fsync {sync}   ·   Readback {}",
            entry.algorithm(),
            readback.label()
        );
        let caption = format!("{title}\n{text}");
        w::semantic_status(ui, head, ("erasure-receipt", index), &title, false);
        ui::copy(
            ui,
            trailing(head, 36.),
            &format!("copy-receipt-{index}"),
            "Copy receipt summary",
            || caption,
            p,
        );
        note(
            ui,
            text,
            if readback == Readback::Unconfirmed {
                p.missing
            } else {
                p.text2
            },
        );
    }
    if vault
        .receipts
        .iter()
        .any(|r| r.readback() == Readback::NotApplicable)
    {
        ui.add_space(10.);
        note(
            ui,
            "Deleting plaintext removes a row. There is no individual key to erase or read back.",
            p.text3,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integrity_button_cancels_the_walk_only_while_it_is_running() {
        let (label, action) = integrity_button(&IntegrityState::None);
        assert_eq!(label, "Check storage");
        assert!(matches!(action, Action::CheckIntegrity));

        let (label, action) = integrity_button(&IntegrityState::Checking);
        assert_eq!(label, "Cancel");
        assert!(matches!(action, Action::CancelQuery));
    }

    #[test]
    fn structural_integrity_problems_get_no_authentication_verdict() {
        assert_eq!(integrity_evidence(false), None);
        assert_eq!(integrity_evidence(true), Some(Evidence::Tampered));
    }

    #[test]
    fn tombstone_copy_does_not_claim_a_lifetime_erasure_count() {
        assert_eq!(
            tombstone_summary(0),
            "0 memory key slots are marked erased right now. Slots can be reused."
        );
        assert_eq!(
            tombstone_summary(1),
            "1 memory key slot is marked erased right now. Slots can be reused."
        );
    }
}
