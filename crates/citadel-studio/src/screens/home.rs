//! Starting a session and returning to a vault after closing its last tab.

use super::*;
use crate::glyph::Glyph;
use egui::{Align2, Id, Sense};

pub fn home(ui: &mut Ui, full: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let s = Shell::new(full);
    let body = Rect::from_min_max(s.band.left_bottom(), s.status.right_top());
    w::fill(ui.painter(), full, p.ground1);
    art::garden(ui.painter(), body, p, art::Garden::Welcome);
    band(ui, s.band, state, out);

    let status = if state.session.busy() {
        "Opening vault…".to_owned()
    } else if let Some(vault) = &state.vault {
        format!("{} is open", vault.name)
    } else {
        "No vault open".to_owned()
    };
    w::status_bar(ui, s.status, p, &[&status], &[BUILD_LABEL]);
    let ui = &mut ui.new_child(egui::UiBuilder::new().max_rect(body));
    ui.set_clip_rect(body);
    let (width, x) = entry_column(body, 628.0);
    let compact = body.height() < 630.0;
    let narrow = width < 450.0;
    let lead = if compact {
        18.0
    } else {
        ((body.height() - 522.0) * 0.34).clamp(36.0, 200.0)
    };
    let mut y = body.top() + lead;
    let title_size = if narrow {
        25.0
    } else if compact {
        35.0
    } else {
        46.0
    };
    let logo = title_size * 1.15;
    let name =
        ui.painter()
            .layout_no_wrap("Citadel Studio".into(), role::display(title_size), p.text1);
    let left = body.center().x - (logo + 14.0 + name.size().x) * 0.5;
    app_mark(
        ui.painter(),
        Pos2::new(left + logo * 0.5, y + logo * 0.5),
        logo,
        p,
    );
    ui.painter().galley(
        Pos2::new(left + logo + 14.0, y + (logo - name.size().y) * 0.5),
        name,
        p.text1,
    );
    y += logo + if compact { 16.0 } else { 25.0 };
    let sub = if narrow {
        "One local, encrypted vault."
    } else {
        "Explore tables, vectors and memory in one encrypted vault."
    };
    ui.painter().text(
        Pos2::new(body.center().x, y),
        Align2::CENTER_CENTER,
        sub,
        role::intro(),
        p.text2,
    );
    y += if compact { 26.0 } else { 46.0 };

    if let Some(vault) = &state.vault {
        let doc = if state.query_dirty {
            Doc::Query
        } else {
            State::first_doc(vault)
        };
        let r = Rect::from_min_size(Pos2::new(x, y), Vec2::new(width, 40.0));
        let label = if state.query_dirty {
            "Resume SQL draft"
        } else {
            "Return to open vault"
        };
        if ui::button(ui, r, ui::Btn::new(label, ui::ButtonKind::Outlined), p).clicked() {
            out.push(Action::OpenDoc(doc));
        }
        y += 50.0;
    }

    let gap = 14.0;
    let card_w = (width - gap) * 0.5;
    let card_h = if compact { 95.0 } else { 136.0 };
    let busy = state.session.busy();
    for (i, (title, detail, icon, action)) in [
        (
            "Open vault",
            "Choose a .cdl file",
            Glyph::Folder,
            Action::ChooseVaultToOpen,
        ),
        (
            "Create vault",
            "Start with an empty vault",
            Glyph::Create,
            Action::BeginCreate,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let r = Rect::from_min_size(
            Pos2::new(x + i as f32 * (card_w + gap), y),
            Vec2::new(card_w, card_h),
        );
        if launch_card(
            ui,
            r,
            Launch {
                title,
                detail,
                icon,
                primary: i == 0,
            },
            !busy,
            p,
        ) {
            out.push(action);
        }
    }
    y += card_h + if compact { 10.0 } else { 16.0 };

    let row_h = if compact { 35.0 } else { 44.0 };
    let tools = Rect::from_min_size(Pos2::new(x, y), Vec2::new(width, 3. * row_h));
    w::surface(
        ui.painter(),
        tools,
        p.ground2,
        Some(p.hairline),
        radius::CARD,
    );
    for (id, label, key, icon, action) in [
        (
            "demo",
            "Try a demo vault",
            "D",
            Glyph::Demo,
            Action::OpenDemoVault,
        ),
        (
            "import_sqlite",
            "Import SQLite schema",
            "I",
            Glyph::Import,
            Action::BeginImport,
        ),
        (
            "atlas",
            "Open Atlas from JSON",
            "G",
            Glyph::Atlas,
            Action::ChooseAtlas,
        ),
    ] {
        let rect = Rect::from_min_size(Pos2::new(x, y), Vec2::new(width, row_h))
            .shrink2(egui::vec2(4., 1.));
        if y > tools.top() {
            let rule = Rect::from_min_size(Pos2::new(x + 46., y), Vec2::new(width - 62., 1.));
            w::hairline_top(ui.painter(), rule, p.hairline);
        }
        let response = ui.interact(
            rect,
            Id::new(("home_row", id)),
            if busy { Sense::hover() } else { Sense::click() },
        );
        response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, !busy, label));
        let hovered = !busy && response.hovered();
        if hovered {
            ui.painter()
                .rect_filled(rect, egui::CornerRadius::same(radius::CONTROL), p.wash(18));
        }
        let mid = rect.center().y;
        let colour = match icon {
            Glyph::Import => p.syntax_function,
            Glyph::Atlas => p.syntax_number,
            _ => p.accent,
        };
        icon.paint(ui.painter(), Pos2::new(x + 24.0, mid), 19.0, colour);
        w::text_left(
            ui.painter(),
            Pos2::new(x + 46.0, mid),
            label,
            role::chrome(),
            if hovered { p.accent } else { p.text1 },
        );
        keycap(
            ui.painter(),
            Pos2::new(rect.right() - 12.0, mid),
            &state::shortcut(key),
            p,
        );
        if response.has_focus() {
            ui::focus_ring(ui, rect, p, radius::CONTROL);
        }
        if response.clicked() && !busy {
            out.push(action);
        }
        if id == "atlas" {
            response
                .on_hover_text("Explore an Atlas graph or declaration readback on this computer.");
        } else if id == "demo" {
            response.on_hover_text(
                "Try a working copy with sample data. Changes reset when you close it.",
            );
        }
        y += row_h;
    }

    if let Some(error) = state.opening_error() {
        let text = error.to_string();
        let galley = ui
            .painter()
            .layout(text.clone(), role::body(), p.tampered, width - 20.0);
        let at = Rect::from_min_size(
            Pos2::new(x, y + 6.0),
            Vec2::new(width, galley.size().y + 12.0),
        );
        ui.painter().rect_filled(
            at,
            egui::CornerRadius::same(radius::CONTROL),
            Palette::tint(p.tampered, 17),
        );
        w::semantic_status(ui, at, "home_error", &text, true);
        ui.painter()
            .galley(at.left_top() + egui::vec2(10.0, 6.0), galley, p.tampered);
        y = at.bottom() + 4.0;
    }
    y += if compact { 8.0 } else { 18.0 };
    w::hairline_top(
        ui.painter(),
        Rect::from_min_size(Pos2::new(x, y), Vec2::new(width, 1.0)),
        p.hairline,
    );
    y += if compact { 20.0 } else { 28.0 };
    Glyph::History.paint(ui.painter(), Pos2::new(x + 16.0, y), 18.0, p.text3);
    w::text_left(
        ui.painter(),
        Pos2::new(x + 36.0, y),
        "Recent vaults",
        role::chrome_strong(),
        p.text2,
    );
    y += 16.0;
    let bottom = (body.bottom() - 12.0)
        .min(body.top() + body.height() * 0.79)
        .max(y + 60.0)
        .min(body.bottom() - 4.0);
    let recent = Rect::from_min_max(Pos2::new(x, y), Pos2::new(x + width, bottom.max(y)));
    if recent.is_positive() {
        recent_vaults(ui, recent, state, out);
    }
}

struct Launch {
    title: &'static str,
    detail: &'static str,
    icon: Glyph,
    primary: bool,
}

fn launch_card(ui: &mut Ui, r: Rect, item: Launch, enabled: bool, p: &Palette) -> bool {
    let response = ui.interact(
        r,
        Id::new(("home_card", item.title)),
        if enabled {
            Sense::click()
        } else {
            Sense::hover()
        },
    );
    response
        .widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, enabled, item.title));
    let hover = enabled && response.hovered();
    let fill = if item.primary && enabled {
        if response.is_pointer_button_down_on() {
            p.focus
        } else if hover {
            Palette::lighten(p.accent_solid, 12)
        } else {
            p.accent_solid
        }
    } else if hover {
        p.select
    } else {
        p.ground4
    };
    let ink = if item.primary && enabled {
        p.on_accent
    } else {
        p.text1
    };
    let accent = if item.primary && enabled {
        ink
    } else {
        p.accent
    };
    let edge =
        (!item.primary || !enabled).then_some(if hover { p.accent } else { p.hairline_strong });
    w::surface(ui.painter(), r, fill, edge, 15);
    let tight = r.height() < 100.0 || r.width() < 200.0;
    let pad = if tight { 14.0 } else { 20.0 };
    let top = r.top() + pad + if tight { 9. } else { 16. };
    let centre = Pos2::new(r.left() + pad + if tight { 10. } else { 16. }, top);
    if !tight {
        ui.painter().rect_filled(
            Rect::from_center_size(centre, Vec2::splat(38.)),
            radius::CONTROL,
            Palette::tint(accent, 22),
        );
    }
    item.icon
        .paint(ui.painter(), centre, if tight { 21. } else { 24. }, accent);
    Glyph::Arrow.paint(
        ui.painter(),
        Pos2::new(r.right() - pad - 8.0, top),
        18.0,
        Palette::tint(accent, if hover { 255 } else { 176 }),
    );
    let tx = r.left() + pad;
    w::text_left(
        ui.painter(),
        Pos2::new(tx, r.bottom() - pad - if tight { 29. } else { 34. }),
        item.title,
        role::display(if tight { 17.0 } else { 21.0 }),
        ink,
    );
    let detail_colour = if item.primary && enabled {
        Palette::tint(ink, 222)
    } else {
        p.text3
    };
    let line = w::elide_galley(
        ui.painter(),
        item.detail,
        role::body(),
        r.width() - 2.0 * pad,
        detail_colour,
    );
    ui.painter().galley(
        Pos2::new(tx, r.bottom() - pad - line.size().y),
        line,
        detail_colour,
    );
    if response.has_focus() {
        ui::focus_ring(ui, r.expand(3.0), p, 17);
    }
    response.clicked() && enabled
}

fn recent_vaults(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let ui = &mut ui.new_child(egui::UiBuilder::new().max_rect(rect));
    ui.set_clip_rect(rect);
    egui::ScrollArea::vertical()
        .id_salt("recent_vaults")
        .auto_shrink([false, false])
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            for pf in &state.recent {
                let (_, r) = ui.allocate_space(Vec2::new(ui.available_width(), 40.0));
                let name = pf.name();
                let facts = if pf.entries == 0 {
                    format!("{} pages", w::thousands(pf.pages as u64))
                } else {
                    format!(
                        "{} key-value entries{}{} pages",
                        w::thousands(pf.entries),
                        w::SEP,
                        w::thousands(pf.pages as u64)
                    )
                };
                let path = pf.path.display().to_string();
                // Full paths provide stable identities for same-named vaults.
                let response =
                    ui.interact(r, egui::Id::new(("recent", &pf.path)), egui::Sense::click());
                if response.hovered() {
                    ui.painter()
                        .rect_filled(r, egui::CornerRadius::same(radius::PILL), p.wash(12));
                }
                Glyph::Vault.paint(
                    ui.painter(),
                    Pos2::new(r.left() + 16.0, r.center().y),
                    19.0,
                    p.text3,
                );
                let facts_w = ui
                    .painter()
                    .layout_no_wrap(facts.clone(), role::meta_mono(), p.text3)
                    .size()
                    .x;
                let room = (r.width() - 36.0 - 24.0 - facts_w - 16.0).max(40.0);
                let title = w::elide_galley(ui.painter(), &name, role::chrome(), room, p.text1);
                ui.painter().galley(
                    Pos2::new(r.left() + 36.0, r.center().y - 8.0 - title.size().y * 0.5),
                    title,
                    p.text1,
                );
                let line = w::elide_galley(ui.painter(), &path, role::meta_mono(), room, p.text3);
                ui.painter().galley(
                    Pos2::new(r.left() + 36.0, r.center().y + 8.0 - line.size().y * 0.5),
                    line,
                    p.text3,
                );
                w::text_right(
                    ui.painter(),
                    Pos2::new(r.right() - 24.0, r.center().y),
                    &facts,
                    role::meta_mono(),
                    p.text3,
                );
                if response.has_focus() {
                    ui::focus_ring(ui, r, p, radius::PILL);
                    response.scroll_to_me(Some(egui::Align::Center));
                }
                let label = format!("{name}, {facts}, not attested");
                response.widget_info(|| {
                    egui::WidgetInfo::labeled(egui::WidgetType::Button, true, &label)
                });
                if response.clicked() && !state.session.busy() {
                    out.push(Action::OpenRecent(pf.path.clone()));
                }
            }

            let note = if state.recent.is_empty() {
                "Vaults you open are listed here."
            } else {
                "Counts are read from each vault's header. Nothing is attested until a vault is \
                 unlocked."
            };
            let galley = ui.painter().layout(
                note.to_owned(),
                role::body(),
                p.text3,
                (ui.available_width() - 36.0).max(1.0),
            );
            let (_, note_rect) =
                ui.allocate_space(Vec2::new(ui.available_width(), galley.size().y + 12.0));
            ui.painter().galley(
                Pos2::new(note_rect.left() + 36.0, note_rect.top() + 4.0),
                galley,
                p.text3,
            );
            w::semantic_status(ui, note_rect, "recent_vault_note", note, false);
        });
}
