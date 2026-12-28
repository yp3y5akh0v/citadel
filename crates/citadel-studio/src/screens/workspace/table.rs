//! Bounded data preview and stored column definitions for a table.
use super::super::*;
use crate::engine::ColumnFacts;
use crate::fonts::role;
use crate::grid;
use crate::state::{Action, State};
use crate::widgets as w;
use egui::{pos2, vec2, Rect, Ui};

pub(super) fn table_pane(
    ui: &mut Ui,
    centre: Rect,
    state: &State,
    name: &str,
    out: &mut Vec<Action>,
) {
    let p = &state.palette;
    let Some(table) = state
        .session
        .opened()
        .and_then(|v| v.tables.iter().find(|t| t.name == name))
    else {
        return;
    };
    let bar = Rect::from_min_size(centre.min, vec2(centre.width(), 56.));
    let body = Rect::from_min_max(bar.left_bottom(), centre.max);
    paint_toolbar(ui.painter(), bar, p);
    let mode = Rect::from_min_size(bar.min + vec2(8., 0.), vec2(200., bar.height()));
    if let Some(i) = ui::view_tabs(
        ui,
        mode,
        "table-view",
        &["Rows", "Columns"],
        usize::from(state.table_structure),
        p,
    ) {
        out.push(Action::ShowTableStructure(i == 1));
    }
    let x = bar.right() - 15.;
    let primary = Rect::from_center_size(pos2(x - 60., bar.center().y), vec2(120., 34.));
    let dirty = state.query_dirty || state.query_composing;
    let (title, hint) = if dirty {
        (
            "Copy SELECT",
            "You have an SQL draft. Copy a quoted SELECT without replacing it.",
        )
    } else {
        (
            "Query table",
            "Open a SELECT in the editor without running it",
        )
    };
    let mut btn = ui::Btn::new(title, ui::ButtonKind::Outlined).tip(hint);
    if let Some(reason) = state.query_blocker().filter(|_| !dirty) {
        btn = btn.unavailable(reason);
    }
    if ui::button(ui, primary, btn, p).clicked() {
        if dirty {
            ui.ctx().copy_text(crate::engine::starter_sql(name));
        } else {
            out.push(Action::PrepareTableQuery);
        }
    }
    let rows = state
        .browse
        .as_ref()
        .filter(|b| b.table == name)
        .map(|b| &b.rows);
    let mut end = primary.left() - 10.;
    if state.table_structure {
        columns(ui, body, &table.columns, state);
        count(
            ui,
            mode.right(),
            end,
            bar.center().y,
            &format!("{} columns", table.columns.len()),
            p,
        );
        return;
    }
    match rows {
        Some(Ok(data)) => {
            let event = query::sql_rows(ui, body, state, data);
            report_grid(event, out);
            if data.rows.is_empty() {
                query::empty(
                    ui,
                    body,
                    "Empty table",
                    "Open Columns to see the schema.",
                    p,
                );
            } else {
                end = query::row_actions(ui, bar, end, data, state, out);
            }
            if state.watch.is_none() {
                let width = if end - mode.right() >= 148. {
                    128.
                } else {
                    36.
                };
                let rect = Rect::from_center_size(
                    pos2(end - width / 2., bar.center().y),
                    vec2(width, 34.),
                );
                let mut button = ui::Btn::new("Watch rows", ui::ButtonKind::Outlined)
                    .icon(crate::glyph::Glyph::Pulse)
                    .tip("Watch this table preview in the SQL editor and keep your draft");
                if let Some(reason) = state.query_blocker() {
                    button = button.unavailable(reason);
                }
                if ui::button(ui, rect, button, p).clicked() {
                    out.push(Action::WatchTable);
                }
                end = rect.left() - 8.;
            }
            let shown = w::thousands(data.rows.len() as u64);
            let total = w::thousands(table.rows);
            let status = if data.rows.len() as u64 == table.rows {
                format!("{total} rows")
            } else {
                format!("First {shown} of {total}")
            };
            count(ui, mode.right(), end, bar.center().y, &status, p);
        }
        error => {
            report_grid(grid::Event::default(), out);
            if let Some(Err(e)) = error {
                query::empty(ui, body, e.kind.headline(), &e.detail, p);
            } else {
                query::empty(ui, body, "Reading rows…", "", p);
            }
        }
    }
}

fn count(ui: &Ui, left: f32, right: f32, y: f32, value: &str, p: &Palette) {
    let text = ui
        .painter()
        .layout_no_wrap(value.into(), role::body(), p.text3);
    if right - left > text.size().x + 20. {
        ui.painter().galley(
            pos2(right - 10. - text.size().x, y - text.size().y / 2.),
            text,
            p.text3,
        );
    }
}

fn attributes(col: &ColumnFacts) -> String {
    let mut parts = Vec::new();
    if col.primary_key {
        parts.push("Primary key".to_string());
    }
    if !col.nullable {
        parts.push("Required".to_string());
    }
    if let Some(dim) = col.vector_dim {
        parts.push(format!("{dim} dimensions"));
    }
    for (label, expr) in [
        ("Default", &col.default_sql),
        ("Check", &col.check_sql),
        ("Generated", &col.generated_sql),
    ] {
        if let Some(sql) = expr {
            parts.push(format!("{label} {sql}"));
        }
    }
    if parts.is_empty() {
        "Nullable".into()
    } else {
        parts.join(w::SEP)
    }
}

fn columns(ui: &mut Ui, area: Rect, columns: &[ColumnFacts], state: &State) {
    let p = &state.palette;
    let head = Rect::from_min_size(area.min, vec2(area.width(), metrics::HEADER_H));
    w::fill(ui.painter(), head, p.ground2);
    let offsets = [
        22.,
        area.width() * 0.31,
        area.width() * 0.53,
        area.width() - 6.,
    ];
    for (&x, title) in offsets.iter().zip(["Column", "Type", "Properties"]) {
        w::text_left(
            ui.painter(),
            pos2(area.left() + x, head.center().y),
            title,
            role::column_header(),
            p.text3,
        );
    }
    let body = Rect::from_min_max(head.left_bottom(), area.max);
    if !body.is_positive() {
        return;
    }
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(body));
    child.set_clip_rect(body);
    let id = ("schema", state.vault_revision, state.active_doc());
    egui::ScrollArea::vertical()
        .id_salt(id)
        .auto_shrink([false, false])
        .show_rows(&mut child, 48., columns.len(), |ui, range| {
            for i in range {
                let col = &columns[i];
                let props = attributes(col);
                let (_, r) = ui.allocate_space(vec2(ui.available_width(), 48.));
                let tip = format!("{}  ·  {}\n{props}", col.name, col.data_type);
                let response = ui.interact(r, ui.next_auto_id(), egui::Sense::hover());
                response
                    .widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Label, true, &tip));
                if response.hovered() {
                    ui.painter().rect_filled(r, 0., p.wash(10));
                }
                response.on_hover_text(&tip);
                let cells = [
                    (&col.name, role::cell(), p.text1),
                    (&col.data_type, role::cell(), p.accent),
                    (&props, role::body(), p.text2),
                ];
                for (pair, (label, font, ink)) in offsets.windows(2).zip(cells) {
                    let g = w::elide_galley(
                        ui.painter(),
                        label,
                        font,
                        (pair[1] - pair[0] - 12.).max(0.),
                        ink,
                    );
                    ui.painter().galley(
                        pos2(area.left() + pair[0], r.center().y - g.size().y * 0.5),
                        g,
                        ink,
                    );
                }
                w::hairline_bottom(ui.painter(), r, p.hairline_quiet);
            }
        });
}
