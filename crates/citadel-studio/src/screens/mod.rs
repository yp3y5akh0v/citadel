//! Screens and shared chrome.

mod about;
mod art;
mod atlas;
mod chrome;
mod create;
mod home;
mod import;
mod palette;
pub mod query;
pub mod security;
pub mod unlock;
pub mod vector;
mod workspace;

pub use about::about;
pub use atlas::atlas;
pub use create::create;
pub use home::home;
pub use import::import;
pub use palette::palette;
pub use unlock::unlock;
pub use workspace::workspace;

/// Studio build label sourced from this crate's package version.
pub(crate) const BUILD_LABEL: &str = concat!("Citadel Studio ", env!("CARGO_PKG_VERSION"));

use crate::fonts::role;
use crate::state::{self, Action, Doc, Route, State};
use crate::theme::{metrics, radius, Palette};
use crate::ui;
use crate::widgets as w;
use egui::{Color32, Painter, Pos2, Rect, Ui, Vec2};

/// Apply viewport measurements before actions that depend on the visible rows.
fn report_grid(event: crate::grid::Event, out: &mut Vec<Action>) {
    if let Some(i) = event.clicked.or(event.selected_to) {
        out.push(Action::SelectRow(i));
    }
    out.push(Action::ReportWindow {
        visible: event.visible,
        total: event.total,
    });
    if let Some(i) = event.scrolled_to {
        out.push(Action::ScrollTo(i));
    }
}

/// The four horizontal bands every document screen has, resolved once.
pub struct Shell {
    pub band: Rect,
    pub tabs: Rect,
    pub body: Rect,
    pub status: Rect,
}

impl Shell {
    pub fn new(full: Rect) -> Self {
        let band = Rect::from_min_size(full.left_top(), Vec2::new(full.width(), metrics::BAND_H));
        let tabs = Rect::from_min_size(
            Pos2::new(full.left(), band.bottom()),
            Vec2::new(full.width(), metrics::TAB_H),
        );
        let status = Rect::from_min_size(
            Pos2::new(full.left(), full.bottom() - metrics::STATUS_H),
            Vec2::new(full.width(), metrics::STATUS_H),
        );
        let body = Rect::from_min_max(
            Pos2::new(full.left(), tabs.bottom()),
            Pos2::new(full.right(), status.top()),
        );
        Self {
            band,
            tabs,
            body,
            status,
        }
    }
}

/// The centred column an entry screen lays itself out in.
///
/// Clamped and centred within the body because platforms may violate the requested
/// minimum window size.
pub fn entry_column(body: Rect, want: f32) -> (f32, f32) {
    let w = want.min(body.width() - 48.0).max(200.0);
    (w, body.center().x - w * 0.5)
}

/// A circled plus drawn as strokes for size-independent alignment.
pub fn plus_glyph(painter: &Painter, c: Pos2, colour: Color32) {
    let stroke = egui::Stroke::new(1.6, colour);
    painter.circle_stroke(c, 8.5, stroke);
    painter.line_segment(
        [Pos2::new(c.x - 4.0, c.y), Pos2::new(c.x + 4.0, c.y)],
        stroke,
    );
    painter.line_segment(
        [Pos2::new(c.x, c.y - 4.0), Pos2::new(c.x, c.y + 4.0)],
        stroke,
    );
}

/// A disclosure chevron drawn as strokes for predictable small-size alignment.
pub fn caret_down(painter: &Painter, centre: Pos2, colour: Color32) {
    let s = 3.5;
    painter.add(egui::Shape::line(
        vec![
            Pos2::new(centre.x - s, centre.y - s * 0.5),
            Pos2::new(centre.x, centre.y + s * 0.5),
            Pos2::new(centre.x + s, centre.y - s * 0.5),
        ],
        egui::Stroke::new(1.3, colour),
    ));
}

use art::mark as app_mark;

pub use chrome::band;

/// One key/value row with an optional semantic value colour.
pub struct Field<'a> {
    pub label: &'a str,
    pub value: &'a str,
    /// Overrides the primary text ramp when the value carries a verdict of its own.
    pub colour: Option<Color32>,
}

impl<'a> Field<'a> {
    pub fn new(label: &'a str, value: &'a str) -> Self {
        Self {
            label,
            value,
            colour: None,
        }
    }

    pub fn tinted(label: &'a str, value: &'a str, colour: Color32) -> Self {
        Self {
            label,
            value,
            colour: Some(colour),
        }
    }
}

/// A fixed-order key/value list that elides values to its available width.
pub fn field_list(
    painter: &Painter,
    origin: Pos2,
    fields: &[Field<'_>],
    width: f32,
    p: &Palette,
) -> f32 {
    /// Minimum value-column offset.
    const VALUE_X: f32 = 110.0;
    const GAP: f32 = 12.0;

    // Measure labels so their values cannot overlap them.
    let value_x = fields
        .iter()
        .map(|f| {
            painter
                .layout_no_wrap(f.label.to_uppercase(), role::meta(), p.text3)
                .size()
                .x
                + GAP
        })
        .fold(VALUE_X, f32::max);

    let mut y = origin.y;
    for field in fields {
        let colour = match field.colour {
            Some(c) => c,
            None => p.text1,
        };
        let label = painter.layout_no_wrap(field.label.to_uppercase(), role::meta(), p.text3);
        let value = w::elide_galley(
            painter,
            field.value,
            role::cell_compact(),
            (width - value_x).max(40.0),
            colour,
        );

        // Different faces align by baseline rather than galley centre.
        let label_top = y - label.size().y * 0.5;
        let baseline = label_top + w::baseline_offset(&label);
        let value_top = baseline - w::baseline_offset(&value);
        painter.galley(Pos2::new(origin.x, label_top), label, p.text3);
        painter.galley(Pos2::new(origin.x + value_x, value_top), value, colour);
        y += 19.0;
    }
    y
}

/// A titled card. The only surface in the app that carries a ring.
pub fn card(painter: &Painter, rect: Rect, title: &str, p: &Palette) {
    w::surface(
        painter,
        rect,
        p.ground3,
        Some(p.hairline_strong),
        radius::CARD,
    );
    w::text_left(
        painter,
        Pos2::new(rect.left() + 16.0, rect.top() + 18.0),
        &title.to_uppercase(),
        role::section_label(),
        p.text3,
    );
}

/// Paint a toolbar strip. The caller already owns the rect, so nothing is returned.
pub fn paint_toolbar(painter: &Painter, rect: Rect, p: &Palette) {
    w::fill(painter, rect, p.ground3);
    w::hairline_bottom(painter, rect, p.hairline);
}

/// A form's cancel-and-confirm row, laid out so it stays inside its column.
///
/// Returns `(cancel, primary)`.
pub fn form_buttons(x: f32, y: f32, col_w: f32) -> (Rect, Rect) {
    const GAP: f32 = 9.0;
    const H: f32 = 32.0;
    // Preserve the primary action width before shrinking Cancel.
    let primary_w = 160.0_f32.min((col_w - GAP) * 0.6);
    let cancel_w = 120.0_f32.min((col_w - GAP - primary_w).max(0.0));
    let primary = Rect::from_min_size(Pos2::new(x + col_w - primary_w, y), Vec2::new(primary_w, H));
    let cancel = Rect::from_min_size(
        Pos2::new(primary.left() - GAP - cancel_w, y),
        Vec2::new(cancel_w, H),
    );
    (cancel, primary)
}

/// Explicit inspector empty state.
pub fn inspector_empty(painter: &Painter, rect: Rect, kind: &str, why: &str, p: &Palette) {
    let head = inspector_header(painter, rect, kind, "", p);
    let note = painter.layout(
        why.to_owned(),
        role::meta(),
        p.text4,
        rect.width() - metrics::PANE_PAD * 2.0,
    );
    painter.galley(
        Pos2::new(rect.left() + metrics::PANE_PAD, head.bottom() + 20.0),
        note,
        p.text4,
    );
}

pub fn inspector_header(painter: &Painter, rect: Rect, kind: &str, id: &str, p: &Palette) -> Rect {
    let head = Rect::from_min_size(rect.left_top(), Vec2::new(rect.width(), metrics::TOOLBAR_H));
    w::fill(painter, head, p.ground3);
    w::hairline_bottom(painter, head, p.hairline);
    let mut x = rect.left() + metrics::PANE_PAD;
    x += w::text_left(
        painter,
        Pos2::new(x, head.center().y),
        kind,
        role::section(),
        p.text1,
    );
    if !id.is_empty() {
        x += 6.0;
        w::text_left(
            painter,
            Pos2::new(x, head.center().y),
            id,
            role::cell_compact(),
            p.text1,
        );
    }
    head
}

/// A right-hand inspector pane with its left hairline.
pub fn inspector(painter: &Painter, body: Rect, p: &Palette) -> Rect {
    let rect = Rect::from_min_size(
        Pos2::new(body.right() - metrics::INSPECTOR_W, body.top()),
        Vec2::new(metrics::INSPECTOR_W, body.height()),
    );
    w::fill(painter, rect, p.ground2);
    painter.rect_filled(
        Rect::from_min_max(rect.left_top(), Pos2::new(rect.left() + 1.0, rect.bottom())),
        0.0,
        p.hairline,
    );
    rect
}
