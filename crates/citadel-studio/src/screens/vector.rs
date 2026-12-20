//! Interactive views of stored components with independently scaled axes.
mod density;
mod inspector;
mod tools;
pub(crate) use inspector::show as inspect;

use super::paint_toolbar;
use crate::fonts::role;
use crate::model::{VectorColumn, VectorSample};
use crate::state::{Action, State};
use crate::theme::Evidence;
use crate::ui::{self, Btn, ButtonKind};
use crate::widgets as w;
use egui::{pos2, vec2, Align2, Painter, Pos2, Rect, Stroke, Ui, Vec2};

pub(super) fn pane(ui: &mut Ui, rect: Rect, state: &State, compact: bool, out: &mut Vec<Action>) {
    let p = &state.palette;
    w::fill(ui.painter(), rect, p.ground1);
    let column = state.vector();
    let bar = Rect::from_min_size(rect.min, vec2(rect.width(), 56.));
    paint_toolbar(ui.painter(), bar, p);
    if let Some(column) = column {
        tools::toolbar(ui, bar, column, state, out);
    }
    let canvas = Rect::from_min_max(bar.left_bottom(), rect.max - vec2(0., 51.));
    if let Some(notice) = sample_notice(column) {
        paint_sample_notice(ui, canvas, &notice, state);
        if let Some(column) = column.filter(|c| matches!(c.sample, VectorSample::Failed(_))) {
            let r = Rect::from_center_size(canvas.center() + vec2(0., 82.), vec2(120., 36.));
            if ui::button(ui, r, Btn::new("Retry", ButtonKind::Outlined), p).clicked() {
                out.push(Action::PlotComponents(column.axes));
            }
        }
        return;
    }
    let c = column.expect("a ready vector column");
    let plot = projection_rect(canvas, None);
    axes(ui.painter(), plot, state, c);
    // Reserve the full picking radius for extrema. Off-screen points must
    // never draw over the axes or the controls while zoomed.
    crate::cloud::paint(
        ui.painter(),
        plot.expand(PICK_RADIUS),
        plot,
        state,
        &c.points,
    );
    if let Some(point) = state.selected_point.and_then(|i| c.points.get(i)) {
        marker(ui.painter(), plot, state, point);
    }
    camera_controls(ui, plot, state, c, out);
    let foot = Rect::from_min_max(canvas.left_bottom(), rect.max);
    w::hairline_top(ui.painter(), foot, p.hairline_quiet);
    let (lower, upper) = state.camera.bounds();
    let shown = c
        .index
        .count(&c.points, lower, vec2(upper.x.next_up(), upper.y.next_up()));
    if shown == 0 {
        let msg = Rect::from_center_size(plot.center(), vec2(278., 70.));
        w::surface(ui.painter(), msg, p.ground1, Some(p.hairline), 10);
        ui.painter().text(
            msg.center() - vec2(0., 11.),
            Align2::CENTER_CENTER,
            "No vectors in view",
            role::chrome_strong(),
            p.text1,
        );
        ui.painter().text(
            msg.center() + vec2(0., 12.),
            Align2::CENTER_CENTER,
            "Double-click to fit the sample",
            role::body(),
            p.text3,
        );
    }
    let total = w::thousands(c.points.len() as u64);
    let summary = if c.sampled() {
        format!(
            "{} visible   ·   {total} vectors from {} rows",
            w::thousands(shown.into()),
            w::thousands(c.total)
        )
    } else {
        format!("{} of {total} vectors in view", w::thousands(shown.into()))
    };
    let y = foot.center().y;
    let x = foot.left() + 20.;
    let selected = state.selected_point.filter(|&i| i < c.points.len());
    if let Some(i) = selected.filter(|_| compact) {
        let label = point_summary(c, i).replace('\n', "   ·   ");
        let g = w::elide_galley(
            ui.painter(),
            &label,
            role::body(),
            foot.width() - 188.,
            p.text1,
        );
        ui.painter()
            .galley(pos2(x, y - g.size().y / 2.), g, p.text1);
        tools::similar(
            ui,
            Rect::from_center_size(pos2(foot.right() - 83., y), vec2(136., 34.)),
            state,
            out,
        );
    } else {
        w::text_left(ui.painter(), pos2(x, y), &summary, role::body(), p.text2);
        if state.vector_density {
            density::legend(ui, foot, state);
        } else if foot.width() > 660. {
            w::text_right(
                ui.painter(),
                pos2(foot.right() - 20., y),
                "Scroll to zoom   ·   Drag to pan",
                role::body(),
                p.text3,
            );
        }
    }
    if c.evidence == [Evidence::NotAttestable] {
        w::semantic_status(
            ui,
            foot,
            "vector_sample_proof_notice",
            "SQL sample · no per-row attestation",
            false,
        );
    }
    w::semantic_status(ui, foot, "visible-vectors", &summary, false);
}

fn point_summary(c: &VectorColumn, i: usize) -> String {
    let name = inspector::point_name(c, i);
    match c.raw.get(i) {
        Some(row) => format!(
            "{name}\nX [{}]   {}     Y [{}]   {}",
            c.axes[0], row.xy[0], c.axes[1], row.xy[1]
        ),
        None => {
            let (x, y) = coordinate_values(&c.points[i]);
            format!(
                "{name}\n{x}   {y}  ·  {}",
                sample_evidence_label(c.points[i].evidence)
            )
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct SampleNotice {
    headline: &'static str,
    detail: String,
    alert: bool,
}

fn sample_notice(column: Option<&crate::model::VectorColumn>) -> Option<SampleNotice> {
    let Some(column) = column else {
        return Some(SampleNotice {
            headline: "Vector column unavailable",
            detail: "The selected column is no longer present in this vault.".to_owned(),
            alert: true,
        });
    };
    let qualified = column.qualified();
    match &column.sample {
        crate::model::VectorSample::Unloaded | crate::model::VectorSample::Loading => {
            Some(SampleNotice {
                headline: "Loading vector sample",
                detail: format!("Reading a bounded sample from {qualified}."),
                alert: false,
            })
        }
        crate::model::VectorSample::Failed(error) => Some(SampleNotice {
            headline: "Vector sample could not be loaded",
            detail: error.to_string(),
            alert: true,
        }),
        crate::model::VectorSample::Ready if column.points.is_empty() && column.total == 0 => {
            Some(SampleNotice {
                headline: "No vectors to plot",
                detail: format!("{qualified} has no rows."),
                alert: false,
            })
        }
        crate::model::VectorSample::Ready if column.points.is_empty() => Some(SampleNotice {
            headline: "No vectors to plot",
            detail: format!(
                "{qualified} has {} rows, but its bounded sample contains no stored vector values.",
                w::thousands(column.total)
            ),
            alert: false,
        }),
        crate::model::VectorSample::Ready => None,
    }
}

fn paint_sample_notice(ui: &mut Ui, canvas: Rect, notice: &SampleNotice, state: &State) {
    let p = &state.palette;
    let painter = ui.painter().with_clip_rect(canvas);
    let width = (canvas.width() - 64.0).clamp(0.0, 560.0);
    let headline = w::elide_galley(
        &painter,
        notice.headline,
        role::chrome_strong(),
        width,
        if notice.alert { p.tampered } else { p.text2 },
    );
    let detail = painter.layout(notice.detail.clone(), role::meta(), p.text4, width);
    let gap = 12.0;
    let block_height = headline.size().y + gap + detail.size().y;
    let top = (canvas.center().y - block_height * 0.5).max(canvas.top() + 24.0);
    let detail_top = top + headline.size().y + gap;
    painter.galley(
        Pos2::new(canvas.center().x - headline.size().x * 0.5, top),
        headline,
        if notice.alert { p.tampered } else { p.text2 },
    );
    painter.galley(
        Pos2::new(canvas.center().x - detail.size().x * 0.5, detail_top),
        detail,
        p.text4,
    );
    w::semantic_status(
        ui,
        canvas,
        "vector_sample",
        &format!("{}. {}", notice.headline, notice.detail),
        notice.alert,
    );
}

/// Resolve canvas navigation and return the resulting camera state.
fn camera_controls(
    ui: &mut Ui,
    plot: Rect,
    state: &State,
    column: &crate::model::VectorColumn,
    out: &mut Vec<Action>,
) {
    // Points at normalized extrema have a visible halo outside the center-mapping rect.
    // Receive pointer input over the full pick radius so those pixels are not dead.
    let response = ui.interact(
        plot.expand(PICK_RADIUS),
        egui::Id::new("vector_canvas"),
        canvas_sense(),
    );
    let camera = state.camera;

    if response.dragged() {
        let span = plot.size() * camera.zoom;
        let moved = crate::state::Camera {
            centre: camera.centre - response.drag_delta() / span,
            ..camera
        };
        out.push(Action::MoveCamera(moved.clamped()));
    }

    if let Some(at) = response.hover_pos() {
        let wheel = ui.input(|i| i.smooth_scroll_delta.y);
        if wheel != 0.0 && !state.palette_open {
            out.push(Action::MoveCamera(camera.zoomed_at(
                plot,
                at,
                (wheel * 0.004).exp(),
            )));
        }
    }
    if state.vector_density {
        density::inspect(ui, &response, plot, state, column, out);
    } else {
        let hit = response
            .hover_pos()
            .or_else(|| response.interact_pointer_pos())
            .and_then(|at| nearest(plot, camera, column, at));
        if let Some(i) = hit {
            let point = column.points[i];
            let screen = camera.to_screen(plot, vec2(point.x, point.y));
            ui.painter()
                .circle_stroke(screen, 8., Stroke::new(1.2, state.palette.text2));
            response.clone().on_hover_text(point_summary(column, i));
        }
        if response.double_clicked() {
            out.push(Action::ResetCamera);
        } else if response.clicked() {
            out.push(Action::SelectPoint(hit));
        }
    }
    response.widget_info(|| {
        let axes = if column.axes==[0,1] {"zero and one".to_owned()} else {format!("{} and {}",column.axes[0],column.axes[1])};
        let mode=if state.vector_density{"Density by cell. Click a group to zoom."}else{"Points. Click to select."};
        egui::WidgetInfo::labeled(
            egui::WidgetType::Other,
            true,
            format!("Raw vector components {axes}, each normalized within this sample. {mode} Drag to pan, wheel to zoom, double click empty space to reset."),
        )
    });
    response.ctx.accesskit_node_builder(response.id, |node| {
        node.set_role(egui::accesskit::Role::Canvas);
    });
}

fn format_tick(v: f64) -> String {
    if v == 0. {
        return "0".into();
    }
    if v.abs() < 0.001 || v.abs() >= 10000. {
        return format!("{v:.2e}");
    }
    format!("{v:.4}")
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_owned()
}

fn axes(painter: &Painter, plot: Rect, state: &State, column: &VectorColumn) {
    let p = &state.palette;
    let steps = if plot.width() < 620. { 4 } else { 6 };
    for i in 0..=steps {
        let t = i as f32 / steps as f32;
        let x = plot.left() + plot.width() * t;
        let y = plot.bottom() - plot.height() * t;
        let line = Stroke::new(
            1.,
            if i == 0 {
                p.hairline_strong
            } else {
                p.hairline_quiet
            },
        );
        painter.line_segment([pos2(x, plot.top()), pos2(x, plot.bottom())], line);
        painter.line_segment([pos2(plot.left(), y), pos2(plot.right(), y)], line);
        let location = state.camera.to_projection(plot, pos2(x, y));
        let [xr, yr] = column.ranges;
        if column.raw.is_empty() || xr.low != xr.high || i == steps / 2 {
            let v = if column.raw.is_empty() {
                location.x.into()
            } else {
                xr.value(location.x)
            };
            painter.text(
                pos2(x, plot.bottom() + 16.),
                Align2::CENTER_TOP,
                format_tick(v),
                role::meta_mono(),
                p.text3,
            );
        }
        if column.raw.is_empty() || yr.low != yr.high || i == steps / 2 {
            let v = if column.raw.is_empty() {
                location.y.into()
            } else {
                yr.value(1. - location.y)
            };
            painter.text(
                pos2(plot.left() - 14., y),
                Align2::RIGHT_CENTER,
                format_tick(v),
                role::meta_mono(),
                p.text3,
            );
        }
    }
}

const PLOT_INSET_X: f32 = 76.0;
const PLOT_INSET_TOP: f32 = 28.0;
const PLOT_INSET_BOTTOM: f32 = 52.0;

/// Reserve enough canvas around normalized extrema, chrome, axes, and the count chip.
fn projection_rect(canvas: Rect, reserved_top: Option<f32>) -> Rect {
    let horizontal = PLOT_INSET_X.min(canvas.width() * 0.2);
    let chrome = reserved_top.map_or(0.0, |bottom| bottom - canvas.top() + 12.0);
    let top = PLOT_INSET_TOP.max(chrome).min(canvas.height() * 0.35);
    let bottom = PLOT_INSET_BOTTOM.min(canvas.height() * 0.3);
    Rect::from_min_max(
        Pos2::new(canvas.left() + horizontal, canvas.top() + top),
        Pos2::new(canvas.right() - horizontal, canvas.bottom() - bottom),
    )
}

fn canvas_sense() -> egui::Sense {
    // Pointer-only canvas gestures are not exposed as an unusable keyboard focus stop.
    egui::Sense::CLICK | egui::Sense::DRAG
}

/// How close the pointer has to be, in points, to pick a point up.
const PICK_RADIUS: f32 = 7.0;

/// Paint selection as chrome, not as an evidence verdict.
fn marker(painter: &Painter, plot: Rect, state: &State, point: &crate::model::Projected) {
    let p = &state.palette;
    let at = state.camera.to_screen(plot, egui::vec2(point.x, point.y));
    if !state.camera.contains(vec2(point.x, point.y)) {
        return;
    }
    painter.circle_stroke(at, 13.0, egui::Stroke::new(1.4, p.accent));
    painter.circle_stroke(at, 5.0, egui::Stroke::new(1.6, p.text1));
}

/// The point nearest the pointer, within `PICK_RADIUS`.
///
/// The index supplies nearby candidates. Resolve ties by original position.
fn nearest(
    plot: Rect,
    camera: crate::state::Camera,
    column: &crate::model::VectorColumn,
    at: Pos2,
) -> Option<usize> {
    let margin = Vec2::splat(PICK_RADIUS + 0.5);
    let lo = camera.to_projection(plot, at - margin);
    let hi = camera.to_projection(plot, at + margin);
    let mut best: Option<(usize, f32)> = None;
    for i in column.index.candidates(lo, hi) {
        let point = column.points[i];
        let screen = camera.to_screen(plot, egui::vec2(point.x, point.y));
        let d = screen.distance_sq(at);
        if camera.contains(vec2(point.x, point.y))
            && d <= PICK_RADIUS * PICK_RADIUS
            && best.is_none_or(|(j, b)| d < b || (d == b && i < j))
        {
            best = Some((i, d));
        }
    }
    best.map(|(i, _)| i)
}

fn coordinate_values(point: &crate::model::Projected) -> (String, String) {
    (format!("{:.4}", point.x), format!("{:.4}", point.y))
}

fn sample_evidence_label(evidence: crate::theme::Evidence) -> &'static str {
    match evidence {
        crate::theme::Evidence::NotAttestable => "No row proof",
        other => other.label(),
    }
}

fn sample_evidence_scope(evidence: crate::theme::Evidence) -> &'static str {
    match evidence {
        crate::theme::Evidence::NotAttestable => {
            "this sampled vector row has no per-row cryptographic attestation"
        }
        other => other.scope(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pointer_only_canvas_is_not_a_keyboard_focus_stop() {
        let sense = canvas_sense();
        assert!(sense.senses_click());
        assert!(sense.senses_drag());
        assert!(!sense.is_focusable());
    }

    #[test]
    fn inspector_labels_x_as_dimension_one_and_y_as_dimension_two() {
        let point = crate::model::Projected {
            x: 0.125,
            y: 0.875,
            evidence: crate::theme::Evidence::NotAttestable,
        };

        assert_eq!(
            coordinate_values(&point),
            ("0.1250".into(), "0.8750".into())
        );
    }

    #[test]
    fn a_generic_vector_sample_does_not_claim_plaintext_region_semantics() {
        let evidence = crate::theme::Evidence::NotAttestable;
        assert_eq!(sample_evidence_label(evidence), "No row proof");
        assert_eq!(
            sample_evidence_scope(evidence),
            "this sampled vector row has no per-row cryptographic attestation"
        );
        assert_ne!(sample_evidence_scope(evidence), evidence.scope());
    }

    #[test]
    fn loading_failure_and_empty_data_have_distinct_visible_notices() {
        let mut column = crate::model::VectorColumn::unloaded("documents", "embedding", 2, 4);
        let loading = sample_notice(Some(&column)).unwrap();
        assert_eq!(loading.headline, "Loading vector sample");
        assert!(!loading.alert);

        assert!(column.begin_loading());
        column.fail_sample(crate::engine::StudioError::new(
            crate::engine::Kind::Data,
            "invalid vector bytes",
        ));
        let failed = sample_notice(Some(&column)).unwrap();
        assert_eq!(failed.headline, "Vector sample could not be loaded");
        assert!(failed.detail.contains("invalid vector bytes"));
        assert!(failed.alert);

        let empty = crate::model::VectorColumn::new("documents", "embedding", 2, 0, Vec::new());
        let empty = sample_notice(Some(&empty)).unwrap();
        assert_eq!(empty.headline, "No vectors to plot");
        assert_eq!(empty.detail, "documents.embedding has no rows.");
        assert!(!empty.alert);

        let values_missing =
            crate::model::VectorColumn::new("documents", "embedding", 2, 4, Vec::new());
        let values_missing = sample_notice(Some(&values_missing)).unwrap();
        assert!(values_missing.detail.contains("has 4 rows"));
        assert!(values_missing.detail.contains("no stored vector values"));
    }

    #[test]
    fn a_ready_nonempty_sample_reaches_the_interactive_canvas() {
        let column = crate::model::VectorColumn::new(
            "documents",
            "embedding",
            2,
            1,
            vec![crate::model::Projected {
                x: 0.5,
                y: 0.5,
                evidence: crate::theme::Evidence::NotAttestable,
            }],
        );

        assert_eq!(sample_notice(Some(&column)), None);
    }

    #[test]
    fn normalized_extrema_have_room_for_their_full_splats() {
        let canvas = Rect::from_min_size(Pos2::ZERO, Vec2::new(800.0, 600.0));
        let plot = projection_rect(canvas, None);
        let camera = crate::state::Camera::default();
        let minimum = camera.to_screen(plot, Vec2::ZERO);
        let maximum = camera.to_screen(plot, Vec2::splat(1.0));

        assert!(minimum.x - canvas.left() >= PLOT_INSET_X);
        assert!(minimum.y - canvas.top() >= PLOT_INSET_TOP);
        assert!(canvas.right() - maximum.x >= PLOT_INSET_X);
        assert!(canvas.bottom() - maximum.y >= PLOT_INSET_BOTTOM);
    }

    #[test]
    fn legend_space_is_removed_from_the_data_rect() {
        let canvas = Rect::from_min_size(Pos2::ZERO, Vec2::new(800.0, 600.0));
        let legend_bottom = canvas.top() + 50.0;
        let plot = projection_rect(canvas, Some(legend_bottom));

        assert!(plot.top() >= legend_bottom + 12.0);
    }
}
