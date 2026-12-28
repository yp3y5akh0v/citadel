//! Shared workspace chrome around the focused document.

mod details;
mod find;
mod objects;
mod region;
mod row;
mod table;

use details::atom_inspector;
use objects::{collapsed_objects, objects};
use region::{forget_confirmation, region_pane};
use table::table_pane;

use super::*;
use crate::state::{Action, Doc, State};
use crate::theme::metrics;
use crate::ui;
use crate::widgets as w;
use egui::{Pos2, Rect, Ui, Vec2};

/// Minimum useful width of the data pane.
const CENTRE_MIN: f32 = 550.0;
/// Keep the full-width data view in a short window.
const INSPECTOR_MIN_H: f32 = 490.0;

/// How much horizontal room the side panes get at this window width.
struct Panes {
    sidebar: f32,
    inspector: f32,
}

fn panes(body: Vec2, can_inspect: bool, default_open: bool, preference: Option<bool>) -> Panes {
    let spacious = body.y >= INSPECTOR_MIN_H
        && body.x >= metrics::SIDEBAR_RAIL_W + metrics::INSPECTOR_W + CENTRE_MIN;
    let open = can_inspect && preference.unwrap_or(default_open && spacious);
    let inspector = if open { metrics::INSPECTOR_W } else { 0. };
    let sidebar = if body.x - metrics::SIDEBAR_W - inspector >= CENTRE_MIN {
        metrics::SIDEBAR_W
    } else {
        metrics::SIDEBAR_RAIL_W
    };
    Panes { sidebar, inspector }
}

pub fn workspace(ui: &mut Ui, full: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    // The workspace is unreachable without an open vault.
    if state.vault.is_none() {
        return;
    }
    let s = Shell::new(full);
    w::fill(ui.painter(), full, p.ground1);

    band(ui, s.band, state, out);

    let primary = matches!(state.active_doc(), Some(Doc::Region(_) | Doc::Vector(_)));
    let can_inspect = s.body.width() >= 900.
        && s.body.height() >= 320.
        && (primary || state.grid_data().is_some_and(|data| !data.rows.is_empty()));
    let rail_id = egui::Id::new("narrow-objects");
    let mut lanes = panes(s.body.size(), can_inspect, primary, state.details);
    let auto_rail = lanes.sidebar == metrics::SIDEBAR_RAIL_W;
    if ui.data(|d| d.get_temp::<bool>(rail_id).unwrap_or(false)) {
        lanes.sidebar = metrics::SIDEBAR_RAIL_W;
    }
    let rail = lanes.sidebar == metrics::SIDEBAR_RAIL_W;
    let nav = Rect::from_min_size(s.tabs.min, Vec2::new(lanes.sidebar, s.tabs.height()));
    w::fill(ui.painter(), nav, p.ground2);
    w::hairline_right(ui.painter(), nav, p.hairline);
    let title = if rail {
        "Expand explorer"
    } else {
        "Collapse explorer"
    };
    if !rail {
        w::text_left(
            ui.painter(),
            nav.left_center() + egui::vec2(20., 0.),
            "Explorer",
            role::display(17.),
            p.text1,
        );
    }
    let toggle = Rect::from_center_size(
        Pos2::new(nav.right() - metrics::SIDEBAR_RAIL_W / 2., nav.center().y),
        Vec2::splat(32.),
    );
    if ui::icon_button(
        ui,
        toggle,
        "toggle-explorer",
        title,
        crate::glyph::Glyph::PanelLeft,
        p,
    )
    .clicked()
    {
        if rail && auto_rail && lanes.inspector > 0. {
            out.push(Action::ShowDetails(false));
        }
        ui.data_mut(|d| d.insert_temp(rail_id, !rail));
    }
    let mut docs = Rect::from_min_max(nav.right_top(), s.tabs.right_bottom());
    if can_inspect {
        let toggle = Rect::from_min_size(
            docs.right_top() - egui::vec2(48., 0.),
            egui::vec2(48., docs.height()),
        );
        w::fill(ui.painter(), toggle, p.ground3);
        w::hairline_bottom(ui.painter(), toggle, p.hairline);
        let hidden = lanes.inspector == 0.;
        if ui::icon_button(
            ui,
            Rect::from_center_size(toggle.center(), Vec2::splat(32.)),
            "toggle-inspector",
            if hidden && !primary {
                "Inspect the selected row or double-click a row"
            } else if hidden {
                "Show details"
            } else {
                "Hide details"
            },
            crate::glyph::Glyph::PanelRight,
            p,
        )
        .clicked()
        {
            out.push(Action::ShowDetails(hidden));
        }
        docs.max.x = toggle.left();
    }
    if state.active_doc() != Some(&Doc::Query) && docs.width() >= 320. {
        if let Some(watch) = &state.watch {
            docs.max.x = watch_link(ui, docs, state, watch, out);
        }
    }
    tabs(ui, docs, state, out);

    let side = Rect::from_min_size(s.body.left_top(), Vec2::new(lanes.sidebar, s.body.height()));
    if lanes.sidebar > metrics::SIDEBAR_RAIL_W {
        objects(ui, side, state, out);
    } else {
        collapsed_objects(ui, side, state, out);
    }

    let centre_right = if lanes.inspector > 0.0 {
        let insp = inspector(ui.painter(), s.body, p);
        match state.active_doc() {
            Some(Doc::Region(_)) => atom_inspector(ui, insp, state, out),
            Some(Doc::Vector(_)) => super::vector::inspect(ui, insp, state, out),
            _ => row::inspect(ui, insp, state),
        }
        insp.left()
    } else {
        s.body.right()
    };

    let centre = Rect::from_min_max(
        Pos2::new(side.right(), s.body.top()),
        Pos2::new(centre_right, s.body.bottom()),
    );

    match state.active_doc() {
        Some(Doc::Region(name)) => {
            region_pane(ui, centre, state, name, lanes.inspector == 0.0, out)
        }
        Some(Doc::Security) => super::security::pane(ui, centre, state, out),
        Some(Doc::Query) => super::query::pane(ui, centre, state, out),
        Some(Doc::Vector(_)) => super::vector::pane(ui, centre, state, lanes.inspector == 0., out),
        Some(Doc::Table(name)) => {
            let name = name.clone();
            table_pane(ui, centre, state, &name, out)
        }
        None => {}
    }

    status(ui, s.status, state);
    if state.forget_prompt.is_some() {
        forget_confirmation(ui, full, state, out);
    }
}

/// Keep the pinned query reachable while another document has focus.
fn watch_link(
    ui: &mut Ui,
    rect: Rect,
    state: &State,
    watch: &state::QueryWatch,
    out: &mut Vec<Action>,
) -> f32 {
    use crate::glyph::Glyph;
    use state::WatchStatus;
    let p = &state.palette;
    let band = Rect::from_min_size(
        rect.right_top() - egui::vec2(146., 0.),
        Vec2::new(146., rect.height()),
    );
    w::fill(ui.painter(), band, p.ground3);
    w::hairline_bottom(ui.painter(), band, p.hairline);
    let (caption, hint) = match watch.status {
        WatchStatus::Starting => ("Starting…", "Show the opening query"),
        WatchStatus::Live { .. } => ("Live query", "Return to the latest result"),
        WatchStatus::Failed(_) => ("Stopped", "Show the query error"),
    };
    let button = ui::Btn::new(caption, ui::ButtonKind::Outlined)
        .keyed("return-to-watch")
        .icon(Glyph::Pulse)
        .tip(hint);
    if ui::button(ui, band.shrink2(egui::vec2(6., 6.)), button, p).clicked() {
        out.push(Action::OpenDoc(Doc::Query));
        out.push(Action::ShowWatch(true));
    }
    band.left()
}

const TAB_W_MAX: f32 = 236.0;
const PINNED_W: f32 = 174.;
/// Minimum tab width before the strip scrolls to preserve distinguishing title tails.
const TAB_W_MIN: f32 = 160.0;

fn tabs(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    w::fill(ui.painter(), rect, p.ground3);
    w::hairline_bottom(ui.painter(), rect, p.hairline);

    // Flowing tabs never overlap the pinned tab.
    let pinned: Vec<usize> = (0..state.docs.len())
        .filter(|i| state.docs[*i].pinned_right())
        .collect();
    let flowing: Vec<usize> = (0..state.docs.len())
        .filter(|i| !state.docs[*i].pinned_right())
        .collect();
    let right = rect.right() - pinned.len() as f32 * PINNED_W;
    let room = (right - rect.left()).max(0.0);

    let width = if flowing.is_empty() {
        TAB_W_MAX
    } else {
        (room / flowing.len() as f32).clamp(TAB_W_MIN, TAB_W_MAX)
    };
    // Scroll overflowing tabs around the focused document; at extreme widths preserve
    // only the pinned tab rather than overlapping controls.
    let fits = (room / width).floor().max(0.0) as usize;
    let first = flowing
        .iter()
        .position(|i| *i == state.active)
        .map_or(0, |at| at.saturating_sub(fits.saturating_sub(1)))
        .min(flowing.len().saturating_sub(fits));

    let mut x = rect.left();
    for &i in flowing.iter().skip(first).take(fits) {
        let r = Rect::from_min_size(Pos2::new(x, rect.top()), Vec2::new(width, rect.height()));
        x += width;
        tab(ui, r, i, state, out);
    }
    let mut px = rect.right();
    for &i in &pinned {
        px -= PINNED_W;
        let r = Rect::from_min_size(
            Pos2::new(px, rect.top()),
            Vec2::new(PINNED_W, rect.height()),
        );
        tab(ui, r, i, state, out);
    }
}

fn tab(ui: &mut Ui, r: Rect, i: usize, state: &State, out: &mut Vec<Action>) {
    let (focus, close) = ui::tab(
        ui,
        r,
        &state.docs[i],
        i == state.active,
        state.docs[i] == Doc::Query && state.query_dirty,
        &state.palette,
    );
    if close.clicked() {
        out.push(Action::CloseDoc(i));
    } else if focus.clicked() {
        out.push(Action::FocusDoc(i));
    }
}

fn status(ui: &mut Ui, rect: Rect, state: &State) {
    let p = &state.palette;
    let vault = state.vault();
    let path = if vault.is_demo {
        "Disposable demo · changes reset when closed".to_owned()
    } else {
        state
            .session
            .opened()
            .map_or_else(String::new, |o| o.path.display().to_string())
    };
    let cipher = crate::model::cipher_label(&vault.facts.key_file);
    let left = [path.as_str(), cipher.as_str()];
    // Preserve the audit log's distinction between broken and truncated histories.
    let audit = match &vault.facts.audit {
        Some(a) if !a.chain_links() => format!(
            "audit {} entries{}chain broken",
            w::thousands(a.entries),
            w::SEP
        ),
        Some(a) if a.count_shortfall() > 0 => format!(
            "audit {} entries{}count short by {}",
            w::thousands(a.entries),
            w::SEP,
            w::thousands(a.count_shortfall())
        ),
        _ => String::new(),
    };
    let mut right: Vec<&str> = Vec::new();
    let mut feedback = None;
    if let Some(Doc::Region(name)) = state.active_doc() {
        if state.maintenance_region.as_ref() == Some(name) {
            feedback = match state.maintenance {
                state::Maintenance::Verifying => Some("Checking visible memories…".to_owned()),
                state::Maintenance::Forgetting => {
                    Some("Forgetting the selected memory…".to_owned())
                }
                state::Maintenance::Idle => None,
            };
        }
        if feedback.is_none()
            && state.grid_tab == state::GridTab::Attestation
            && state.page_checked.scope > 0
            && state.page_check_belongs_to_visible_window()
        {
            feedback = Some(state.page_check_label());
        }
    }
    if let Some(info) = &feedback {
        right.push(info);
    } else if matches!(state.active_doc(), Some(Doc::Region(_)))
        && state.grid_tab == state::GridTab::Attestation
    {
        right.push("Checks cover only the memories on screen");
    } else if state.find.is_some() {
        right.push("Enter for next   ·   Shift+Enter for previous   ·   Esc to close");
    }
    if !audit.is_empty() {
        right.push(&audit);
    }
    w::status_bar(ui, rect, p, &left, &right);
}
