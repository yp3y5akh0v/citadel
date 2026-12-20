//! Opt-in SQL field inspector. Retain only the selected column index in UI
//! memory, and borrow every value from the active result on each redraw.

use crate::engine::value;
use crate::fonts::role;
use crate::state::State;
use crate::theme::Palette;
use crate::ui;
use crate::widgets as w;
use citadel_sql::Value;
use egui::{pos2, vec2, Color32, Id, Rect, RichText, Sense, Ui, Vec2};

pub(super) fn inspect(ui: &mut Ui, area: Rect, state: &State) {
    let p = &state.palette;
    let Some(data) = state.grid_data() else {
        return;
    };
    let Some(row) = data.rows.get(state.selected_row) else {
        return;
    };
    let count = data.columns.len().min(row.len());
    if count == 0 {
        return;
    }
    let head = Rect::from_min_size(area.min, vec2(area.width(), 56.));
    let inset = head.shrink2(vec2(18., 0.));
    w::text_left(
        ui.painter(),
        inset.left_center(),
        &format!("Row {} of {}", state.selected_row + 1, data.rows.len()),
        role::display(18.),
        p.text1,
    );
    let cols = if count == 1 {
        "1 column".into()
    } else {
        format!("{count} columns")
    };
    w::text_right(
        ui.painter(),
        inset.right_center(),
        &cols,
        role::meta(),
        p.text3,
    );
    w::hairline_bottom(ui.painter(), head, p.hairline);

    let id = Id::new((
        "sql-fields",
        state.vault_revision,
        state.active_doc(),
        state.result.request().map(|r| r.execution),
    ));
    let mut selected = ui
        .data(|d| d.get_temp::<usize>(id))
        .unwrap_or(0)
        .min(count - 1);
    let height = (count as f32 * 48. + 4.).min(area.height() * 0.42);
    let fields = Rect::from_min_size(
        head.left_bottom() + vec2(7., 8.),
        vec2(area.width() - 14., height),
    );
    let mut list = ui.new_child(egui::UiBuilder::new().max_rect(fields));
    list.set_clip_rect(fields);
    list.spacing_mut().item_spacing.y = 0.;
    egui::ScrollArea::vertical()
        .id_salt(id.with("columns"))
        .auto_shrink([false, false])
        .show_rows(&mut list, 48., count, |ui, range| {
            for i in range {
                let (_, r) = ui.allocate_space(vec2(ui.available_width(), 48.));
                let response = ui.interact(r, Id::new(("sql-field", i)), Sense::click());
                let column = &data.columns[i];
                let v = &row[i];
                let kind = if v.is_null() {
                    "NULL".to_owned()
                } else {
                    v.data_type().to_string()
                };
                let active = selected == i;
                response.widget_info(|| {
                    egui::WidgetInfo::selected(
                        egui::WidgetType::SelectableLabel,
                        true,
                        active,
                        format!("{column}, {kind}"),
                    )
                });
                if active || response.hovered() {
                    ui.painter().rect_filled(
                        r.shrink(1.),
                        8.,
                        if active { p.select } else { p.wash(15) },
                    );
                }
                if response.has_focus() {
                    ui::focus_ring(ui, r.shrink(1.), p, 8);
                }
                let label = r.shrink2(vec2(12., 0.));
                let middle = label.left() + label.width() * 0.63;
                one_line(
                    ui,
                    Rect::from_min_max(label.min, pos2(middle - 6., label.bottom())),
                    column,
                    if active { p.accent } else { p.text1 },
                );
                w::text_right(
                    ui.painter(),
                    label.right_center(),
                    &kind,
                    role::meta_mono(),
                    p.text3,
                );
                if response
                    .on_hover_cursor(egui::CursorIcon::PointingHand)
                    .on_hover_text(column)
                    .clicked()
                {
                    selected = i;
                    ui.data_mut(|d| d.insert_temp(id, i));
                }
            }
        });
    let pane = Rect::from_min_max(pos2(area.left(), fields.bottom() + 8.), area.max);
    w::hairline_top(ui.painter(), pane, p.hairline);
    let title = Rect::from_min_size(pane.min + vec2(18., 8.), vec2(pane.width() - 78., 36.));
    one_line(ui, title, &data.columns[selected], p.text1);
    let copy = Rect::from_center_size(pos2(pane.right() - 30., title.center().y), Vec2::splat(34.));
    let v = &row[selected];
    ui::copy(
        ui,
        copy,
        "copy-field",
        "Copy full value",
        || v.to_string(),
        p,
    );
    let content = Rect::from_min_max(
        title.left_bottom() + vec2(0., 5.),
        pane.max - vec2(14., 12.),
    );
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(content));
    child.set_clip_rect(content);
    egui::ScrollArea::vertical()
        .id_salt(id.with(("value", state.selected_row, selected)))
        .show(&mut child, |ui| detail(ui, v, p));
}

fn one_line(ui: &Ui, rect: Rect, s: &str, colour: Color32) {
    let g = w::elide_galley(ui.painter(), s, role::chrome_strong(), rect.width(), colour);
    ui.painter()
        .galley(rect.left_center() - vec2(0., g.size().y / 2.), g, colour);
}

fn detail(ui: &mut Ui, v: &Value, p: &Palette) {
    if let Value::Vector(components) = v {
        let (_, plot) = ui.allocate_space(vec2(ui.available_width(), 54.));
        crate::grid::paint_strip(ui.painter(), plot, components, p);
        ui.add_space(8.);
    }
    let (text, clipped) = value::detail(v);
    if clipped {
        ui.label(
            RichText::new("Partial preview. Copy for the complete value.")
                .font(role::body())
                .color(p.text2),
        );
        ui.add_space(6.);
    }
    if text.is_empty() {
        ui.label(
            RichText::new("Empty text")
                .font(role::body())
                .color(p.text3),
        );
    } else {
        let font = if matches!(v, Value::Text(_)) {
            role::body()
        } else {
            role::cell()
        };
        ui.add(
            egui::Label::new(RichText::new(text).font(font).color(p.text1))
                .wrap()
                .selectable(true),
        );
    }
}
