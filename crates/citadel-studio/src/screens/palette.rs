//! Keyboard and pointer access to the same scoped command list.
use crate::fonts::role;
use crate::glyph::Glyph;
use crate::state::{self, Action, Command, Doc, State};
use crate::theme::{radius, Palette};
use crate::ui;
use crate::widgets as w;
use egui::{pos2, vec2, Align2, Frame, Id, Key, Modal, Rect, Ui};

const ROW_H: f32 = 42.;
const HEAD: f32 = 68.;
const FOOT: f32 = 42.;

pub fn palette(ui: &mut Ui, full: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let commands = state::commands(state);
    let n = commands.len();
    let visible = (((full.height() - HEAD - FOOT - 48.) / ROW_H).floor() as usize).clamp(1, 9);
    let width = (full.width() - 28.).clamp(280., 640.);
    let height = HEAD + FOOT + ROW_H * n.clamp(1, visible) as f32;
    let top = (full.height() * 0.16)
        .min(full.height() - height - 14.)
        .max(8.);
    let id = Id::new("command_palette");
    let area = Modal::default_area(id).anchor(Align2::CENTER_TOP, vec2(0., top));
    let modal = Modal::new(id)
        .area(area)
        .frame(Frame::NONE)
        .backdrop_color(egui::Color32::from_black_alpha(if p.is_light() {
            70
        } else {
            110
        }))
        .show(ui.ctx(), |ui| {
            let size = vec2(width, height);
            ui.set_min_size(size);
            let rect = Rect::from_min_size(ui.min_rect().min, size);
            ui.ctx().accesskit_node_builder(ui.unique_id(), |node| {
                node.set_role(egui::accesskit::Role::Dialog);
                node.set_label("Command palette");
            });
            let shadow = egui::epaint::Shadow {
                offset: [0, 12],
                blur: 42,
                spread: 3,
                color: egui::Color32::from_black_alpha(if p.is_light() { 35 } else { 95 }),
            };
            ui.painter().add(shadow.as_shape(rect, radius::PALETTE));
            w::surface(
                ui.painter(),
                rect,
                p.ground1,
                Some(p.hairline_strong),
                radius::PALETTE,
            );
            let input = Rect::from_min_size(rect.min + vec2(12., 12.), vec2(width - 24., 43.));
            let search_id = Id::new("palette_search");
            let mut query = state.palette_query.clone();
            let hint = if state.vault.is_some() {
                "Search objects and commands"
            } else {
                "Find a command"
            };
            let response = ui::search_field(
                ui,
                input,
                search_id,
                &mut query,
                "Search commands and objects",
                hint,
                p,
            );
            let changed = query != state.palette_query;
            if changed {
                out.push(Action::EditPalette(query));
            }
            let tab = ui.input(|i| i.key_pressed(Key::Tab));
            let mut row_focus = false;
            let selected = state.palette_index.min(n.saturating_sub(1));
            let rows = Rect::from_min_max(
                pos2(rect.left() + 8., rect.top() + HEAD),
                pos2(rect.right() - 8., rect.bottom() - FOOT),
            );
            let footer = Rect::from_min_max(pos2(rect.left(), rows.bottom() + 5.), rect.max);
            w::hairline_top(ui.painter(), footer, p.hairline_quiet);
            let total = match n {
                0 => "No results".to_owned(),
                1 => "1 result".to_owned(),
                _ => format!("{} of {}", selected + 1, n),
            };
            w::text_left(
                ui.painter(),
                footer.left_center() + vec2(18., 0.),
                &total,
                role::meta(),
                p.text3,
            );
            w::text_right(
                ui.painter(),
                footer.right_center() - vec2(18., 0.),
                if width >= 450. {
                    "↑ ↓  Navigate      Enter  Open      Esc  Close"
                } else {
                    "Esc  Close"
                },
                role::meta(),
                p.text3,
            );
            let mut invoked = None;
            if n == 0 {
                let empty = "No matches. Try a shorter name.";
                w::text_left(
                    ui.painter(),
                    rows.left_center() + vec2(10., 0.),
                    empty,
                    role::body(),
                    p.text3,
                );
                w::semantic_status(ui, rows, "command-empty", empty, false);
            } else {
                let mut list = ui.new_child(egui::UiBuilder::new().max_rect(rows));
                list.set_clip_rect(rows);
                list.spacing_mut().item_spacing.y = 0.;
                let scroll_id = id.with("selection");
                let moved = ui.data_mut(|data| {
                    let old = data.get_temp::<usize>(scroll_id);
                    data.insert_temp(scroll_id, selected);
                    old != Some(selected)
                });
                let mut scroll = egui::ScrollArea::vertical()
                    .id_salt("command-results")
                    .auto_shrink([false, false]);
                if moved || changed || (selected == 0 && !response.has_focus()) {
                    let first = selected
                        .saturating_sub(visible / 2)
                        .min(n.saturating_sub(visible));
                    scroll = scroll.vertical_scroll_offset(ROW_H * first as f32);
                }
                scroll.show_rows(&mut list, ROW_H, n, |ui, range| {
                    for index in range {
                        let command = &commands[index];
                        let (_, r) = ui.allocate_space(vec2(ui.available_width() - 6., ROW_H));
                        let response =
                            command_row(ui, r.shrink2(vec2(0., 1.)), command, index == selected, p);
                        if response.clicked() {
                            invoked = Some(index);
                        }
                        if response.has_focus() {
                            row_focus = true;
                            if !response.clicked() && index != selected {
                                out.push(Action::SelectCommand(index));
                            }
                        }
                    }
                });
            }
            if !tab && !row_focus && !response.has_focus() {
                response.request_focus();
            }
            if changed {
                return;
            }
            let composing = ui.input(|i| {
                i.events
                    .iter()
                    .any(|event| matches!(event, egui::Event::Ime(_)))
            });
            if composing {
                return;
            }
            if let Some(i) =
                invoked.or_else(|| ui.input(|i| i.key_pressed(Key::Enter)).then_some(selected))
            {
                if let Some(command) = commands.get(i) {
                    out.push(command.invoke());
                }
            } else if n > 0 {
                let target = ui.input(|i| {
                    if i.key_pressed(Key::ArrowDown) {
                        Some((selected + 1) % n)
                    } else if i.key_pressed(Key::ArrowUp) {
                        Some((selected + n - 1) % n)
                    } else if i.key_pressed(Key::PageDown) {
                        Some((selected + visible).min(n - 1))
                    } else if i.key_pressed(Key::PageUp) {
                        Some(selected.saturating_sub(visible))
                    } else {
                        None
                    }
                });
                if let Some(index) = target {
                    response.request_focus();
                    out.push(Action::SelectCommand(index));
                }
            }
        });
    if modal.should_close() || ui.input(|i| i.modifiers.command && i.key_pressed(Key::K)) {
        out.push(Action::TogglePalette);
    }
}

fn glyph(command: &Command, light: bool) -> Glyph {
    match &command.action {
        Action::OpenDoc(Doc::Region(_)) => Glyph::Memory,
        Action::OpenDoc(Doc::Table(_)) => Glyph::Table,
        Action::OpenDoc(Doc::Vector(_)) => Glyph::Vector,
        Action::OpenDoc(Doc::Security) | Action::VerifyPage => Glyph::Shield,
        Action::OpenDoc(Doc::Query) => Glyph::Query,
        Action::ToggleTheme if light => Glyph::Moon,
        Action::ToggleTheme => Glyph::Sun,
        Action::CycleDensity => Glyph::Rows,
        Action::BeginForgetSelected | Action::CloseVault | Action::CloseAtlas => Glyph::Close,
        Action::BeginCreate => Glyph::Create,
        Action::OpenDemoVault => Glyph::Demo,
        Action::BeginImport => Glyph::Import,
        Action::ChooseAtlas | Action::OpenMemoryAtlas | Action::OpenResultAtlas => Glyph::Atlas,
        Action::Find(_) => Glyph::Search,
        _ => Glyph::Folder,
    }
}

fn command_row(ui: &mut Ui, r: Rect, command: &Command, on: bool, p: &Palette) -> egui::Response {
    let kind = command.kind();
    let name = &command.title;
    let id = Id::new(("palette-choice", kind, name));
    let response = ui.interact(r, id, egui::Sense::click());
    let color = if on {
        p.select
    } else if response.hovered() {
        p.ground3
    } else {
        p.ground1
    };
    ui.painter().rect_filled(r, 8., color);
    if response.has_focus() {
        ui::focus_ring(ui, r, p, 8);
    }
    let ink = if on { p.accent } else { p.text2 };
    glyph(command, p.is_light()).paint(ui.painter(), r.left_center() + vec2(22., 0.), 19., ink);
    let info = if kind == "Command" {
        command.hint.clone()
    } else {
        format!("{kind}   ·   {}", command.hint)
    };
    let hint = w::elide_galley(ui.painter(), &info, role::body(), r.width() * 0.43, p.text3);
    let width = r.width() - hint.size().x - 78.;
    let label = w::elide_galley(ui.painter(), name, role::chrome(), width, p.text1);
    let elided = label.elided || hint.elided;
    ui.painter().galley(
        r.left_center() + vec2(44., -label.size().y / 2.),
        label,
        p.text1,
    );
    ui.painter().galley(
        r.right_center() - vec2(hint.size().x + 14., hint.size().y / 2.),
        hint,
        p.text3,
    );
    let desc = if info.is_empty() {
        name.clone()
    } else {
        format!("{name}, {info}")
    };
    response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, true, &desc));
    let response = response.on_hover_cursor(egui::CursorIcon::PointingHand);
    if elided {
        response.on_hover_text(desc)
    } else {
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use egui_kittest::kittest::{NodeT, Queryable};
    use egui_kittest::Harness;

    struct Fixture {
        state: State,
        installed: bool,
    }

    fn harness() -> Harness<'static, Fixture> {
        Harness::builder()
            .with_size(egui::vec2(900.0, 700.0))
            .build_ui_state(
                |ui, fixture| {
                    if !fixture.installed {
                        crate::theme::install(ui.ctx(), &fixture.state.palette);
                        fixture.installed = true;
                        ui.ctx().request_repaint();
                        return;
                    }

                    let mut actions = Vec::new();
                    palette(ui, ui.max_rect(), &fixture.state, &mut actions);
                    for action in actions {
                        state::apply(&mut fixture.state, action);
                    }
                },
                Fixture {
                    state: State::default(),
                    installed: false,
                },
            )
    }

    #[test]
    fn modal_exposes_a_real_search_input_and_traps_focus() {
        let mut harness = harness();
        harness.run();

        let dialog =
            harness.get_by_role_and_label(egui::accesskit::Role::Dialog, "Command palette");
        let search = dialog.get_by_role_and_label(
            egui::accesskit::Role::SearchInput,
            "Search commands and objects",
        );
        assert!(search.is_focused(), "opening the palette must focus search");

        for node in std::iter::once(dialog).chain(dialog.children_recursive()) {
            let accesskit = node.accesskit_node();
            assert!(
                !accesskit
                    .data()
                    .supports_action(egui::accesskit::Action::Focus)
                    || accesskit
                        .label()
                        .is_some_and(|label| !label.trim().is_empty()),
                "the modal exposes an unnamed focus stop: {node:?}"
            );
        }

        search.type_text("demo");
        harness.run();
        assert_eq!(harness.state().state.palette_query, "demo");

        harness.key_press(egui::Key::Tab);
        harness.run();
        assert!(
            harness
                .query_all_by_role(egui::accesskit::Role::Button)
                .any(|node| node.is_focused()),
            "Tab must move focus to a named command row inside the modal"
        );
    }
}
