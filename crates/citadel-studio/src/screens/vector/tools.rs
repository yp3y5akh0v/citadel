//! Component switching is an explicit, bounded read. Camera changes stay local.
use crate::fonts::role;
use crate::glyph::Glyph;
use crate::model::{VectorColumn, VectorSample};
use crate::state::{Action, State};
use crate::ui::{self, Btn, ButtonKind};
use crate::widgets as w;
use egui::{pos2, vec2, Id, Rect, Ui};

pub(super) fn toolbar(
    ui: &mut Ui,
    bar: Rect,
    column: &VectorColumn,
    state: &State,
    out: &mut Vec<Action>,
) {
    let p = &state.palette;
    let y = bar.center().y;
    let box_at = |x: f32, width: f32| Rect::from_min_size(pos2(x, y - 17.), vec2(width, 34.));
    let mut left = bar.left() + 16.;
    for axis in 0..2 {
        let len = if column.dim >= 1000 { 114. } else { 92. };
        let r = box_at(left, len);
        let (label, key) = if axis == 0 {
            ("X", "component-x")
        } else {
            ("Y", "component-y")
        };
        let title = format!("{label}   {}     ", column.axes[axis]);
        let mut btn = Btn::new(&title, ButtonKind::Outlined)
            .keyed(key)
            .tip("Choose a stored vector component");
        if matches!(
            column.sample,
            VectorSample::Loading | VectorSample::Unloaded
        ) {
            btn = btn.unavailable("Reading the selected components");
        }
        let response = ui::button(ui, r, btn, p);
        Glyph::Down.paint(ui.painter(), r.right_center() - vec2(17., 0.), 15., p.text2);
        let input = Id::new(("component-number", key));
        if response.clicked() {
            ui.data_mut(|d| d.remove::<String>(input));
        }
        egui::Popup::menu(&response)
            .close_behavior(egui::PopupCloseBehavior::CloseOnClickOutside)
            .width(188.)
            .frame(
                egui::Frame::new()
                    .fill(p.ground4)
                    .stroke(egui::Stroke::new(1., p.hairline_strong))
                    .inner_margin(egui::Margin::same(6))
                    .corner_radius(10),
            )
            .show(|ui| {
                ui.set_width(176.);
                ui.spacing_mut().item_spacing.y = 1.;
                let id = Id::new(("choose-component", key));
                let (_, r) = ui.allocate_space(vec2(176., 32.));
                w::text_left(
                    ui.painter(),
                    r.left_center() + vec2(10., 0.),
                    &format!("{label} component"),
                    role::section(),
                    p.text1,
                );
                let mut jump = String::new();
                if column.dim > 64 {
                    jump = ui.data(|d| d.get_temp::<String>(input)).unwrap_or_default();
                    let (_, rect) = ui.allocate_space(vec2(176., 34.));
                    let hint = format!("0 to {}", column.dim - 1);
                    let field =
                        ui::search_field(ui, rect, input, &mut jump, "Component number", &hint, p);
                    if field.changed() {
                        ui.data_mut(|d| d.insert_temp(input, jump.clone()));
                    }
                    ui.add_space(4.);
                }
                let jump = jump.trim();
                let target = jump
                    .parse::<u16>()
                    .ok()
                    .filter(|&i| u32::from(i) < column.dim);
                if !jump.is_empty() && target.is_none() {
                    let (_, r) = ui.allocate_space(vec2(176., 32.));
                    w::text_left(
                        ui.painter(),
                        r.left_center() + vec2(8., 0.),
                        "Outside this column",
                        role::body(),
                        p.text2,
                    );
                    return;
                }
                let rows = if target.is_some() {
                    1
                } else {
                    column.dim as usize
                };
                let enter = target.is_some() && ui.input(|i| i.key_pressed(egui::Key::Enter));
                egui::ScrollArea::vertical()
                    .id_salt(id.with(target.is_some()))
                    .max_height(256.)
                    .show_rows(ui, 32., rows, |ui, range| {
                        for offset in range {
                            let index = target.unwrap_or(offset as u16);
                            let (_, r) = ui.allocate_space(vec2(162., 32.));
                            let title = format!("Component {index}");
                            let option = format!("{key}-{index}");
                            let mut choice = Btn::new(&title, ButtonKind::Ghost)
                                .keyed(&option)
                                .toggled(column.axes[axis] == index);
                            let in_use = column.axes[1 - axis] == index;
                            if in_use {
                                choice = choice.unavailable("Already on the other axis");
                            }
                            if (ui::button(ui, r, choice, p).clicked() || enter) && !in_use {
                                let mut axes = column.axes;
                                axes[axis] = index;
                                out.push(Action::PlotComponents(axes));
                                ui.close();
                            }
                        }
                    });
            });
        left += len + 8.;
    }
    let x = bar.right() - 238.;
    for (i, key, label, amount) in [(0., "zoom-out", "−", 0.75), (121., "zoom-in", "+", 4. / 3.)]
    {
        if ui::button(
            ui,
            box_at(x + i, 34.),
            Btn::new(label, ButtonKind::Ghost)
                .keyed(key)
                .tip(if amount > 1. { "Zoom in" } else { "Zoom out" }),
            p,
        )
        .clicked()
        {
            let mut camera = state.camera;
            camera.zoom = (camera.zoom * amount).clamp(
                crate::state::Camera::MIN_ZOOM,
                crate::state::Camera::MAX_ZOOM,
            );
            out.push(Action::MoveCamera(camera.clamped()));
        }
    }
    ui.painter().text(
        pos2(x + 77., y),
        egui::Align2::CENTER_CENTER,
        format!("{:.0}%", state.camera.zoom * 100.),
        role::chrome(),
        p.text2,
    );
    if ui::button(
        ui,
        box_at(bar.right() - 77., 62.),
        Btn::new("Fit", ButtonKind::Outlined)
            .keyed("fit-vector")
            .tip("Reset zoom and selection"),
        p,
    )
    .clicked()
    {
        out.push(Action::ResetCamera);
    }
    let room = x - left;
    let both = room >= 172.;
    if room >= 86. {
        let mut start = if room > 320. { x - 170. } else { left + 4. };
        if both {
            let points = Btn::new("Points", ButtonKind::Ghost)
                .keyed("vector-points")
                .toggled(!state.vector_density)
                .tip("Draw each vector as a point");
            if ui::button(ui, box_at(start, 75.), points, p).clicked() {
                out.push(Action::SetVectorDensity(false));
            }
            start += 76.;
        }
        let density = Btn::new("Density", ButtonKind::Ghost)
            .keyed("vector-density")
            .toggled(state.vector_density)
            .tip("Count vectors in each cell. Click a group to zoom in.");
        if ui::button(ui, box_at(start, 75.), density, p).clicked() {
            out.push(Action::SetVectorDensity(both || !state.vector_density));
        }
    }
    if room > 320. {
        w::text_left(
            ui.painter(),
            pos2(left + 10., y),
            &format!("{} dimensions", column.dim),
            role::body(),
            p.text3,
        );
    }
}

pub(super) fn similar(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    let Some((column, i)) = state.vector().zip(state.selected_point) else {
        return;
    };
    if column.raw.get(i).and_then(|r| r.key).is_none() {
        return;
    }
    let dirty = state.query_dirty || state.query_composing;
    let mut btn = if dirty {
        Btn::new("Copy query", ButtonKind::Outlined)
            .tip("Keep your SQL draft and copy the similarity query")
    } else {
        Btn::new("Find similar", ButtonKind::Primary)
            .tip("Open a cosine distance query in the SQL editor")
    }
    .keyed("vector-neighbours");
    if let Some(reason) = state.query_blocker().filter(|_| !dirty) {
        btn = btn.unavailable(reason);
    }
    if ui::button(ui, rect, btn, &state.palette).clicked() {
        if dirty {
            if let Some(sql) = column.neighbours(i) {
                ui.ctx().copy_text(sql);
            }
        } else {
            out.push(Action::PrepareNeighbours);
        }
    }
}
