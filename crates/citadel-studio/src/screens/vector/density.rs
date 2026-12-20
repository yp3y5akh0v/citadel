//! Read the same cell counts that the renderer encodes in colour.
//! Hover uses the sample index and never stalls on a GPU readback.
use crate::cloud::density::{ramp, Grid};
use crate::fonts::role;
use crate::model::VectorColumn;
use crate::state::{Action, Camera, State};
use crate::widgets as w;
use egui::{pos2, vec2, Align2, Rect, Response, Stroke, StrokeKind, Ui};

pub(super) fn legend(ui: &Ui, foot: Rect, state: &State) {
    let p = &state.palette;
    let full = foot.width() >= 755.;
    let tile = if full { 52. } else { 19. };
    let x = foot.right() - tile * 6. - 20.;
    let y = foot.center().y;
    if full {
        w::text_right(
            ui.painter(),
            pos2(x - 14., y),
            "Vectors per cell",
            role::meta(),
            p.text3,
        );
    }
    for (i, (label, colour)) in ["1", "2–3", "4–7", "8–15", "16–31", "32+"]
        .into_iter()
        .zip(ramp(p))
        .enumerate()
    {
        let cx = x + (i as f32 + 0.5) * tile;
        let rect = Rect::from_center_size(
            pos2(cx, if full { y - 9. } else { y }),
            vec2(tile - 3., 11.),
        );
        ui.painter().rect_filled(rect, 2., colour);
        if full {
            ui.painter().text(
                pos2(cx, y + 9.),
                Align2::CENTER_CENTER,
                label,
                role::meta(),
                p.text2,
            );
        }
    }
    ui.interact(Rect::from_min_max(pos2(x,foot.top()),foot.max),egui::Id::new("density-legend"),egui::Sense::hover()).on_hover_text("Vectors per cell   ·   1, 2–3, 4–7, 8–15, 16–31, 32+\nHover for the exact count. Click a group to zoom in.");
}

pub(super) fn inspect(
    ui: &Ui,
    response: &Response,
    plot: Rect,
    state: &State,
    column: &VectorColumn,
    out: &mut Vec<Action>,
) {
    let grid = Grid::new(plot, state.camera);
    let Some(cell) = response
        .hover_pos()
        .or_else(|| response.interact_pointer_pos())
        .and_then(|p| grid.at(p))
    else {
        return;
    };
    if response.dragged() {
        return;
    }
    let mut members = grid.members(column, cell);
    let Some(first) = members.next() else {
        if response.double_clicked() {
            out.push(Action::ResetCamera);
        } else if response.clicked() {
            out.push(Action::SelectPoint(None));
        }
        return;
    };
    let mut count = 1u64;
    let mut next = None;
    let mut last = first;
    for i in members {
        if Some(last) == state.selected_point {
            next = Some(i);
        }
        count += 1;
        last = i;
    }
    let area = grid.rect(cell);
    ui.painter().rect_stroke(
        area,
        3.,
        Stroke::new(1.5, state.palette.text1),
        StrokeKind::Outside,
    );
    let zoom = count > 1 && state.camera.zoom < Camera::MAX_ZOOM;
    let hint = if count == 1 {
        super::point_summary(column, first)
    } else if zoom {
        format!(
            "{} vectors in this cell\nClick to zoom in",
            w::thousands(count)
        )
    } else {
        format!(
            "{} vectors in this cell\nClick to cycle through them",
            w::thousands(count)
        )
    };
    response
        .clone()
        .on_hover_cursor(egui::CursorIcon::PointingHand)
        .on_hover_text(hint);
    if response.clicked() {
        if zoom {
            out.push(Action::MoveCamera(
                Camera {
                    centre: state.camera.to_projection(plot, area.center()),
                    zoom: (state.camera.zoom * 4.).min(Camera::MAX_ZOOM),
                }
                .clamped(),
            ));
            out.push(Action::SelectPoint(None));
        } else {
            out.push(Action::SelectPoint(Some(next.unwrap_or(first))));
        }
    }
}
