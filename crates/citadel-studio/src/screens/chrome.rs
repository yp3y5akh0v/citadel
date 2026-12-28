//! Shared title bar. A vault name is a label. Only the adjacent close control closes it.

use super::*;
use crate::glyph::Glyph;

const BAND_IDENTITY_W: f32 = 156.0;
const BAND_MENU_W: f32 = 138.0;
const BAND_MARK_SIZE: f32 = 23.0;
const BAND_MARK_GAP: f32 = 12.0;
const CONTROL: f32 = 30.0;

pub fn band(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let y = rect.center().y;
    w::fill(ui.painter(), rect, p.ground2);
    w::hairline_bottom(ui.painter(), rect, p.hairline);
    let left = rect.left() + 14.0;
    app_mark(
        ui.painter(),
        Pos2::new(left + BAND_MARK_SIZE * 0.5, y),
        BAND_MARK_SIZE,
        p,
    );
    let menu = band_menu_rect(rect, left + BAND_MARK_SIZE + BAND_MARK_GAP);
    application_menu(ui, menu, state, out);
    let start = menu.right() + 12.0;
    let end = rect.right() - crate::window::CAPTION_STRIP_W - 12.0;
    if end <= start {
        return;
    }

    let mut right = end;
    let identity = if state.vault.is_some() {
        BAND_IDENTITY_W
    } else {
        0.0
    };
    let floor = start + identity;
    if right - CONTROL > floor {
        let (icon, name) = if state.light {
            (Glyph::Moon, "Use dark theme")
        } else {
            (Glyph::Sun, "Use light theme")
        };
        let r = Rect::from_center_size(Pos2::new(right - CONTROL * 0.5, y), Vec2::splat(CONTROL));
        if icon_button(ui, r, "theme", name, icon, p).clicked() {
            out.push(Action::ToggleTheme);
        }
        right -= CONTROL + 8.0;
    }
    if state.route == Route::Workspace && right - 128.0 > floor {
        right -= 128.0;
        let r = Rect::from_min_size(Pos2::new(right, y - 15.0), Vec2::new(124.0, 30.0));
        let name = format!("Row density · {}", state.density.label());
        w::surface(ui.painter(), r, p.ground3, None, radius::CONTROL);
        let response = header_action(ui, r, "density", &name, p);
        Glyph::Rows.paint(ui.painter(), Pos2::new(r.left() + 16.0, y), 16.0, p.text3);
        w::text_left(
            ui.painter(),
            Pos2::new(r.left() + 30.0, y),
            state.density.label(),
            role::chrome(),
            p.text2,
        );
        if response
            .on_hover_text(format!("Cycle row density  {}", state::shortcut("D")))
            .clicked()
        {
            out.push(Action::CycleDensity);
        }
    }
    // Keep the centre of the field near the centre of the window and leave a
    // drag target on either side. The menu retains this action at tiny widths.
    let space = right - floor - 16.0;
    let limit = if space >= 176.0 {
        let width = space.min(380.0).min((rect.width() * 0.30).max(220.0));
        let x = (rect.center().x - width * 0.5).clamp(floor, (right - width - 8.0).max(floor));
        let r = Rect::from_min_size(Pos2::new(x, y - 16.0), Vec2::new(width, 32.0));
        let name = if state.vault_navigation_available() && width >= 280.0 {
            "Find objects and commands"
        } else {
            "Commands"
        };
        let response = ui.interact(r, egui::Id::new("command_search"), egui::Sense::click());
        response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, true, name));
        w::surface(
            ui.painter(),
            r,
            p.ground1,
            Some(if response.hovered() {
                p.accent
            } else {
                p.hairline_strong
            }),
            radius::CONTROL,
        );
        Glyph::Search.paint(ui.painter(), Pos2::new(r.left() + 16.0, y), 16.0, p.text3);
        w::text_left(
            ui.painter(),
            Pos2::new(r.left() + 30.0, y),
            name,
            role::chrome(),
            p.text3,
        );
        super::keycap(
            ui.painter(),
            Pos2::new(r.right() - 7., y),
            &state::shortcut("K"),
            p,
        );
        if response.has_focus() {
            ui::focus_ring(ui, r, p, radius::CONTROL);
        }
        if response.clicked() {
            out.push(Action::TogglePalette);
        }
        x - 10.0
    } else {
        right - 6.0
    };

    let room = limit - start;
    if let Some(vault) = &state.vault {
        if room < 62.0 {
            return;
        }
        let label = w::elide_galley(
            ui.painter(),
            &vault.name,
            role::chrome_strong(),
            room - 60.0,
            p.text1,
        );
        let at = Pos2::new(start + 24.0, y - label.size().y * 0.5);
        let close = Rect::from_center_size(
            Pos2::new(at.x + label.size().x + 18.0, y),
            Vec2::splat(26.0),
        );
        let identity = Rect::from_min_size(at, label.size());
        let badge = Rect::from_min_max(
            Pos2::new(start - 6., y - 15.),
            Pos2::new(close.right() + 3., y + 15.),
        );
        w::surface(
            ui.painter(),
            badge,
            p.wash(16),
            Some(p.wash(36)),
            radius::CONTROL,
        );
        Glyph::Vault.paint(ui.painter(), Pos2::new(start + 8.0, y), 17.0, p.accent);
        ui.painter().galley(at, label, p.text1);
        w::semantic_status(ui, identity, "vault_name", &vault.name, false);
        if state.close_vault_blocker().is_none() {
            let close_label = format!("Close vault {}  {}", vault.name, state::shortcut("Shift W"));
            if icon_button(ui, close, "close_vault", &close_label, Glyph::Close, p).clicked() {
                out.push(Action::CloseVault);
            }
        }
    } else if room > 110.0 && state.route != Route::Home {
        w::text_left(
            ui.painter(),
            Pos2::new(start, y),
            "Citadel Studio",
            role::chrome_strong(),
            p.text2,
        );
    }
}

fn header_action(ui: &mut Ui, rect: Rect, key: &str, name: &str, p: &Palette) -> egui::Response {
    let response = ui.interact(rect, egui::Id::new(("btn", key)), egui::Sense::click());
    response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, true, name));
    if response.hovered() {
        ui.painter()
            .rect_filled(rect, egui::CornerRadius::same(radius::CONTROL), p.wash(22));
    }
    if response.has_focus() {
        ui::focus_ring(ui, rect, p, radius::CONTROL);
    }
    response
}

fn icon_button(
    ui: &mut Ui,
    rect: Rect,
    key: &str,
    name: &str,
    icon: Glyph,
    p: &Palette,
) -> egui::Response {
    let response = header_action(ui, rect, key, name, p);
    icon.paint(
        ui.painter(),
        rect.center(),
        if rect.width() < 28.0 { 16.0 } else { 19.0 },
        if response.hovered() {
            p.accent
        } else {
            p.text2
        },
    );
    response.on_hover_text(name)
}

fn band_menu_rect(band: Rect, left: f32) -> Rect {
    Rect::from_min_size(
        Pos2::new(left - 4.0, band.center().y - 14.0),
        Vec2::new(BAND_MENU_W, 28.0),
    )
}

fn application_menu(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    let can_enter = state.route == Route::Home && state.foreground_blocker().is_none();
    let can_import = matches!(state.route, Route::Home | Route::Workspace)
        && state.foreground_blocker().is_none();
    let can_use_vault = state.vault_navigation_available();
    let can_close = state.close_vault_blocker().is_none();
    let workspace_shortcuts = state.route == Route::Workspace;
    let mut menu_ui = ui.new_child(egui::UiBuilder::new().max_rect(rect));
    menu_ui.set_clip_rect(rect);
    let label = |s: &str| {
        egui::RichText::new(s)
            .font(role::chrome())
            .color(state.palette.text2)
    };
    egui::MenuBar::new().ui(&mut menu_ui, |ui| {
        ui.menu_button(label("File"), |ui| {
            menu_item(ui, "Open vault…", can_enter, Action::ChooseVaultToOpen, out);
            menu_item(ui, "Create vault…", can_enter, Action::BeginCreate, out);
            menu_item(
                ui,
                "Open Atlas from JSON…",
                state.can_open_atlas(),
                Action::ChooseAtlas,
                out,
            );
            let import_label = if can_enter {
                format!("Import SQLite schema…\t{}", state::shortcut("I"))
            } else {
                "Import SQLite schema…".to_owned()
            };
            menu_item(ui, &import_label, can_import, Action::BeginImport, out);
            let demo_label = if can_enter {
                format!("Try a demo vault\t{}", state::shortcut("D"))
            } else {
                "Try a demo vault".to_owned()
            };
            menu_item(ui, &demo_label, can_enter, Action::OpenDemoVault, out);
            ui.separator();
            menu_item(
                ui,
                &format!("Close vault\t{}", state::shortcut("Shift W")),
                can_close,
                Action::CloseVault,
                out,
            );
            ui.separator();
            menu_item(ui, "Exit Citadel Studio", true, Action::RequestExit, out);
        });
        ui.menu_button(label("View"), |ui| {
            menu_item(
                ui,
                &format!("Command palette\t{}", state::shortcut("K")),
                true,
                Action::TogglePalette,
                out,
            );
            let query = if workspace_shortcuts {
                format!("Query editor\t{}", state::shortcut("N"))
            } else {
                "Query editor".to_owned()
            };
            menu_item(ui, &query, can_use_vault, Action::OpenDoc(Doc::Query), out);
            let security = if workspace_shortcuts {
                format!("Security\t{}", state::shortcut("I"))
            } else {
                "Security".to_owned()
            };
            menu_item(
                ui,
                &security,
                can_use_vault,
                Action::OpenDoc(Doc::Security),
                out,
            );
            ui.separator();
            let theme = if state.light {
                "Use dark theme"
            } else {
                "Use light theme"
            };
            let theme_label = if workspace_shortcuts {
                format!("{theme}\t{}", state::shortcut("L"))
            } else {
                theme.to_owned()
            };
            menu_item(ui, &theme_label, true, Action::ToggleTheme, out);
            let density = format!("Density: {}", state.density.label());
            let density_label = if workspace_shortcuts {
                format!("{density}\t{}", state::shortcut("D"))
            } else {
                density
            };
            menu_item(ui, &density_label, true, Action::CycleDensity, out);
        });
        ui.menu_button(label("Help"), |ui| {
            menu_item(ui, "About Citadel Studio", true, Action::ShowAbout, out);
        });
    });
}

fn menu_item(ui: &mut Ui, label: &str, enabled: bool, action: Action, out: &mut Vec<Action>) {
    if ui.add_enabled(enabled, egui::Button::new(label)).clicked() {
        out.push(action);
        ui.close();
    }
}
