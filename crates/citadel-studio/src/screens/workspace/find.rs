//! Moving to a hit uses the normal selection so copy and inspection keep
//! referring to the same memory.
use crate::fonts::role;
use crate::glyph::Glyph;
use crate::state::{
    find::{Find, Intent},
    Action, State,
};
use crate::{ui, widgets as w};
use egui::{pos2, vec2, Id, Key, Rect, Ui};

pub(super) fn bar(ui: &mut Ui, bar: Rect, state: &State, find: &Find, out: &mut Vec<Action>) {
    let p = &state.palette;
    let y = bar.center().y;
    let scope = w::thousands(state.visible_atoms().map_or(0, <[_]>::len) as u64);
    let loaded = format!("Find in {scope} loaded memories");
    let rect = Rect::from_min_max(
        pos2(bar.left() + 14., y - 19.),
        pos2(bar.right() - 258., y + 19.),
    );
    let id = Id::new(("find-in-region", state.vault_revision, state.active_doc()));
    let modal = state.palette_open
        || state.about_open
        || state.forget_prompt.is_some()
        || state.query_discard.is_some();
    let open = ui.ctx().read_response(id).is_none();
    let shortcut = ui.input(|i| i.modifiers.command && i.key_pressed(Key::F));
    if !modal && (open || shortcut) {
        ui.memory_mut(|m| m.request_focus(id));
    }
    // Only consume Enter for this field. Let IME and buttons handle it otherwise.
    let step = if !modal && ui.memory(|m| m.has_focus(id)) {
        ui.input_mut(|i| {
            if i.events.iter().any(|e| matches!(e, egui::Event::Ime(_))) {
                None
            } else if i.consume_key(egui::Modifiers::SHIFT, Key::Enter) {
                Some(Intent::Previous)
            } else if i.consume_key(egui::Modifiers::NONE, Key::Enter) {
                Some(Intent::Next)
            } else {
                None
            }
        })
    } else {
        None
    };
    let mut value = find.text.clone();
    let response = ui::search_field(
        ui,
        rect,
        id,
        &mut value,
        "Find in loaded memories",
        &loaded,
        p,
    );
    response.on_hover_text("Search content or kind, or type # and a memory ID. Enter moves forward. Shift+Enter moves back.");
    if value != find.text {
        out.push(Action::Find(Intent::Edit(value)));
    } else if let Some(step) = step {
        out.push(Action::Find(step));
    }
    let position = find.hits.binary_search(&state.selected_row).ok();
    let summary = if find.text.trim().is_empty() {
        format!("{scope} loaded")
    } else if find.hits.is_empty() {
        "No matches".into()
    } else if let Some(i) = position {
        format!("{} of {}", i + 1, find.hits.len())
    } else {
        format!("{} matches", find.hits.len())
    };
    let status = Rect::from_min_max(rect.right_top(), pos2(bar.right() - 136., rect.bottom()));
    let g = w::elide_galley(
        ui.painter(),
        &summary,
        role::chrome(),
        status.width() - 10.,
        p.text2,
    );
    ui.painter()
        .galley(status.center() - g.size() * 0.5, g, p.text2);
    w::semantic_status(
        ui,
        status,
        "find-scope",
        &format!("{summary} in {scope} loaded memories"),
        false,
    );
    for (i, (name, glyph, action)) in [
        ("Previous match", Glyph::Up, Intent::Previous),
        ("Next match", Glyph::Down, Intent::Next),
        ("Close find", Glyph::Close, Intent::Close),
    ]
    .into_iter()
    .enumerate()
    {
        let button = Rect::from_center_size(
            pos2(status.right() + 21. + i as f32 * 40., y),
            vec2(34., 34.),
        );
        if ui::icon_button(ui, button, name, name, glyph, p).clicked() {
            out.push(Action::Find(action));
        }
    }
}
