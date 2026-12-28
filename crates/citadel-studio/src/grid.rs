//! Virtualized evidence-aware data grid.

mod viewport;

use crate::fonts::role;
use crate::rail;
use crate::theme::{metrics, Evidence, Palette};
use crate::ui;
use crate::widgets;
use egui::{Align2, Color32, Painter, Pos2, Rect, Ui, Vec2};

#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Serialize, serde::Deserialize)]
pub enum Density {
    Compact,
    Default,
    Comfortable,
}

impl Density {
    pub fn row_height(self) -> f32 {
        match self {
            Self::Compact => metrics::ROW_COMPACT,
            Self::Default => metrics::ROW_DEFAULT,
            Self::Comfortable => metrics::ROW_COMFORTABLE,
        }
    }
    /// Exhaustive on purpose: a new density must not silently inherit a font.
    pub fn cell_font(self) -> egui::FontId {
        match self {
            Self::Compact => role::cell_compact(),
            Self::Default | Self::Comfortable => role::cell(),
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Compact => "Compact",
            Self::Default => "Default",
            Self::Comfortable => "Comfort",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Align {
    Left,
    Right,
}

pub struct Column {
    /// Owned because query column names are runtime data.
    pub label: String,
    /// Fixed width, or None to take the remaining space.
    pub width: Option<f32>,
    pub align: Align,
}

impl Column {
    /// A column that takes the space left over.
    pub fn flex(label: impl Into<String>, align: Align) -> Self {
        Self {
            label: label.into(),
            width: None,
            align,
        }
    }

    pub fn fixed(label: impl Into<String>, width: f32, align: Align) -> Self {
        Self {
            label: label.into(),
            width: Some(width),
            align,
        }
    }
}

pub struct Cell {
    pub text: String,
    pub colour: Option<Color32>,
    /// Share the engine allocation and downsample only while painting.
    pub strip: Option<std::sync::Arc<[f32]>>,
    prose: bool,
}

impl Cell {
    pub fn new(s: impl Into<String>) -> Self {
        Self {
            text: s.into(),
            colour: None,
            strip: None,
            prose: false,
        }
    }
    pub fn tinted(s: impl Into<String>, c: Color32) -> Self {
        Self {
            text: s.into(),
            colour: Some(c),
            strip: None,
            prose: false,
        }
    }
    pub fn prose(text: &str, colour: Option<Color32>) -> Self {
        Self {
            text: widgets::preview(text),
            colour,
            strip: None,
            prose: true,
        }
    }

    pub fn vector(s: impl Into<String>, strip: std::sync::Arc<[f32]>) -> Self {
        Self {
            text: s.into(),
            colour: None,
            strip: Some(strip),
            prose: false,
        }
    }
}

/// Does the rail carry information that is absent from the row's text?
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rail {
    Hidden,
    Marker,
    WithStatusColumn,
}

/// One data row; selection and hover remain view state.
pub struct Row {
    pub evidence: Evidence,
    pub(crate) rail: Rail,
    pub cells: Vec<Cell>,
    /// Shown on hover when the cells cannot hold the whole value. Empty for no tooltip.
    pub tooltip: String,
}

impl Row {
    pub fn new(evidence: Evidence, cells: Vec<Cell>) -> Self {
        Self {
            evidence,
            rail: if evidence == Evidence::NotAttestable {
                Rail::Hidden
            } else {
                Rail::Marker
            },
            cells,
            tooltip: String::new(),
        }
    }

    pub fn tooltip(mut self, text: impl Into<String>) -> Self {
        self.tooltip = text.into();
        self
    }
}

/// Cell painting inputs.
struct Ink<'a> {
    align: Align,
    font: egui::FontId,
    colour: Color32,
    palette: &'a Palette,
}

fn draw_cell(painter: &Painter, bounds: (f32, f32), y: f32, cell: &Cell, ink: &Ink<'_>) {
    let Ink {
        align,
        font,
        colour,
        palette,
    } = ink;
    let (align, colour) = (*align, *colour);
    let font = font.clone();
    let (x0, x1) = bounds;
    let max_w = (x1 - x0 - metrics::CELL_PAD_X * 2.0).max(0.0);
    // Elide rather than wrap: a data row is one line tall by definition.
    let galley = widgets::elide_galley(painter, &cell.text, font, max_w, colour);
    // Vector text sits above its magnitude strip.
    let dy = if cell.strip.is_some() { -5.0 } else { 0.0 };
    let pos = match align {
        Align::Left => Pos2::new(x0 + metrics::CELL_PAD_X, y + dy - galley.size().y * 0.5),
        Align::Right => Pos2::new(
            x1 - metrics::CELL_PAD_X - galley.size().x,
            y + dy - galley.size().y * 0.5,
        ),
    };
    painter.galley(pos, galley, colour);

    if let Some(components) = &cell.strip {
        let strip = Rect::from_min_size(
            Pos2::new(x0 + metrics::CELL_PAD_X, y + 7.0),
            Vec2::new(max_w, 3.0),
        );
        paint_strip(painter, strip, components, palette);
    }
}

/// Preserve the largest component of each sign in every screen-space bucket.
fn peaks(components: &[f32], bars: usize) -> impl Iterator<Item = (f32, f32)> + '_ {
    (0..bars).map(move |i| {
        let range = (i * components.len() / bars)..((i + 1) * components.len() / bars);
        components[range]
            .iter()
            .fold((0_f32, 0_f32), |(lo, hi), &x| (lo.min(x), hi.max(x)))
    })
}

pub fn paint_strip(painter: &Painter, rect: Rect, components: &[f32], p: &Palette) {
    if components.is_empty() || !rect.is_positive() {
        return;
    }
    let peak = components
        .iter()
        .fold(0.0_f32, |a, b| a.max(b.abs()))
        .max(f32::EPSILON);
    let bars = components.len().min((rect.width() as usize).max(1));
    let width = rect.width() / bars as f32;
    let ink = Palette::tint(p.accent, 160);
    let y = rect.center().y;
    let k = rect.height() * 0.5 / peak;
    for (i, (lo, hi)) in peaks(components, bars).enumerate() {
        let x = rect.left() + i as f32 * width;
        painter.rect_filled(
            Rect::from_min_max(
                Pos2::new(x, y - (hi * k).max(0.25)),
                Pos2::new(x + width * 0.85, y + (-lo * k).max(0.25)),
            ),
            0.0,
            ink,
        );
    }
}

/// Split a grid into the shared header and body geometry.
fn split(rect: Rect) -> (Rect, Rect) {
    let header = Rect::from_min_size(rect.left_top(), Vec2::new(rect.width(), metrics::HEADER_H));
    let body = Rect::from_min_max(Pos2::new(rect.left(), header.bottom()), rect.right_bottom());
    (header, body)
}

/// Grid view state; indices are relative to the painted window.
struct View<'a> {
    density: Density,
    palette: &'a Palette,
    ppp: f32,
    /// The true index of `rows[0]`, so the gutter numbers a scrolled window correctly.
    first_index: usize,
    selected: Option<usize>,
    hovered: Option<usize>,
    widths: &'a [f32],
    across: f32,
}

/// Paint header plus rows.
fn paint(painter: &Painter, rect: Rect, columns: &[Column], rows: &[Row], view: &View<'_>) {
    let View {
        density,
        palette: p,
        ppp,
        first_index,
        selected,
        hovered,
        widths,
        across,
    } = *view;
    let left = rect.left() + metrics::GUTTER_W;
    let cells = painter.with_clip_rect(Rect::from_min_max(
        Pos2::new(left, rect.top()),
        rect.right_bottom(),
    ));
    let mut x = left - across;
    let mut bounds = Vec::new();
    for (i, &width) in widths.iter().enumerate() {
        if x >= rect.right() {
            break;
        }
        if x + width > left {
            bounds.push((i, (x, x + width)));
        }
        x += width;
    }

    let (header, _) = split(rect);
    widgets::fill(painter, header, p.ground3);
    widgets::hairline_bottom(painter, header, p.hairline);
    painter.text(
        Pos2::new(left - 8., header.center().y),
        Align2::RIGHT_CENTER,
        "#",
        role::gutter(),
        p.text4,
    );
    for &(i, bound) in &bounds {
        let col = &columns[i];
        let x = bound.0;
        cells.line_segment(
            [
                Pos2::new(x, header.top() + 10.),
                Pos2::new(x, header.bottom() - 10.),
            ],
            egui::Stroke::new(1., p.hairline_strong),
        );
        let cell = Cell::new(col.label.clone());
        draw_cell(
            &cells,
            bound,
            header.center().y,
            &cell,
            &Ink {
                align: col.align,
                font: role::column_header(),
                colour: p.text2,
                palette: p,
            },
        );
    }

    let row_h = density.row_height();
    let mut y = header.bottom();
    for (index, row) in rows.iter().enumerate() {
        let r = Rect::from_min_size(Pos2::new(rect.left(), y), Vec2::new(rect.width(), row_h));
        if r.bottom() > rect.bottom() {
            break;
        }

        if selected == Some(index) {
            widgets::fill(painter, r, p.select);
            if row.rail == Rail::Hidden {
                painter.rect_filled(
                    Rect::from_min_size(r.min, Vec2::new(3., r.height())),
                    0.,
                    p.accent,
                );
            }
        } else if hovered == Some(index) {
            widgets::fill(painter, r, p.wash(10));
        } else if row.evidence == Evidence::Tampered {
            // Use the fill tier so semantic colour does not reduce text contrast.
            widgets::fill(painter, r, Palette::tint(p.tampered, 20));
        } else if (first_index + index) % 2 == 1 {
            widgets::fill(painter, r, p.wash(5));
        }
        widgets::hairline_bottom(painter, r, p.hairline_quiet);

        // Keep the evidence rail in the sticky gutter.
        if row.rail != Rail::Hidden {
            rail::paint(painter, r, row.evidence, p, ppp);
        }
        let n = (first_index + index + 1).to_string();
        painter.text(
            Pos2::new(rect.left() + metrics::GUTTER_W - 8.0, r.center().y),
            Align2::RIGHT_CENTER,
            n,
            role::gutter(),
            p.text4,
        );

        for &(i, bound) in &bounds {
            let Some(cell) = row.cells.get(i) else {
                continue;
            };
            let col = &columns[i];
            draw_cell(
                &cells,
                bound,
                r.center().y,
                cell,
                &Ink {
                    align: col.align,
                    font: if cell.prose {
                        if density == Density::Compact {
                            role::chrome()
                        } else {
                            role::body()
                        }
                    } else {
                        density.cell_font()
                    },
                    colour: cell.colour.unwrap_or(p.text1),
                    palette: p,
                },
            );
        }
        y = r.bottom();
    }
}

/// What the user did to a grid this frame.
#[derive(Default)]
pub struct Event {
    pub total: usize,
    pub clicked: Option<usize>,
    pub inspect: bool,
    /// A wheel move that would otherwise leave the selected row off screen moves it to
    /// the nearest visible edge.
    pub selected_to: Option<usize>,
    /// How many rows fitted. Anything that reports a scope must use this, not a guess.
    pub visible: usize,
    /// New first-visible row, if the wheel or a selection move changed it.
    pub scrolled_to: Option<usize>,
}

/// Caller-owned scrolling, selection and modal state.
#[derive(Clone, Copy)]
pub struct Scroll {
    pub id: egui::Id,
    pub density: Density,
    pub selected: usize,
    pub first: usize,
    /// True while a modal owns the input, so the grid under it ignores the wheel.
    pub modal: bool,
}

/// Construct display cells only for complete rows in the current viewport.
pub fn show(
    ui: &mut Ui,
    rect: Rect,
    columns: &[Column],
    count: usize,
    row_at: impl FnMut(usize) -> Row,
    scroll: Scroll,
    p: &Palette,
) -> Event {
    let density = scroll.density;
    let ppp = ui.ctx().pixels_per_point();
    let row_h = density.row_height();
    // A borderless window reserves the far edge for native resize drags.
    let mut rect = rect;
    rect.max.x = rect
        .right()
        .min(ui.max_rect().right() - crate::window::GRIP);
    let layout = viewport::Layout::new(rect, row_h, count, columns);
    let viewport::Window {
        first,
        selected,
        across,
    } = layout.window(ui, scroll, count, p);
    let rect = layout.rect;
    let (_, body) = split(rect);
    let mut event = Event {
        total: count,
        visible: layout.visible,
        scrolled_to: (first != scroll.first).then_some(first),
        selected_to: (selected != scroll.selected).then_some(selected),
        clicked: None,
        inspect: false,
    };
    let window: Vec<_> = (first..first.saturating_add(layout.visible).min(count))
        .map(row_at)
        .collect();

    // Hit test first so hover fills paint underneath the text in one pass.
    let mut hovered = None;
    let mut focused = None;
    for (i, row) in window.iter().enumerate() {
        let r = Rect::from_min_size(
            Pos2::new(body.left(), body.top() + i as f32 * row_h),
            Vec2::new(body.width(), row_h),
        );
        if r.bottom() > body.bottom() {
            break;
        }
        let index = first + i;
        let response = ui.interact(r, egui::Id::new(("row", index)), egui::Sense::click());
        if response.hovered() {
            hovered = Some(i);
        }
        if response.clicked() {
            event.clicked = Some(index);
            event.inspect = response.double_clicked() && !scroll.modal;
        }
        if response.has_focus() {
            focused = Some(r);
        }

        // AccessKit lacks a portable grid-row role, so the node name carries the row.
        let is_selected = index == selected;
        response.widget_info(|| {
            let name = row_name(index, count, row, columns);
            egui::WidgetInfo::selected(egui::WidgetType::SelectableLabel, true, is_selected, &name)
        });

        if response.hovered() {
            if row.tooltip.is_empty() {
                response.on_hover_text(row_values(row, columns));
            } else {
                response.on_hover_text(&row.tooltip);
            }
        }
    }

    let painter = ui.painter().with_clip_rect(rect);
    paint(
        &painter,
        rect,
        columns,
        &window,
        &View {
            widths: &layout.widths,
            across,
            density,
            palette: p,
            ppp,
            first_index: first,
            selected: selected.checked_sub(first).filter(|i| *i < window.len()),
            hovered,
        },
    );

    if let Some(r) = focused {
        ui::focus_ring(ui, r, p, 0);
    }
    event
}

/// Expose each visible field once. Only a standalone rail needs an extra spoken label.
fn row_name(index: usize, total: usize, row: &Row, columns: &[Column]) -> String {
    let mut parts = vec![format!("Row {} of {}", index + 1, total)];
    for (col, cell) in columns.iter().zip(&row.cells) {
        if !cell.text.is_empty() {
            parts.push(format!("{}, {}", col.label, cell.text));
        }
    }
    if row.rail == Rail::Marker {
        parts.push(row.evidence.label().to_lowercase());
    }
    parts.join(". ")
}

fn row_values(row: &Row, columns: &[Column]) -> String {
    columns
        .iter()
        .zip(&row.cells)
        .filter(|(_, cell)| !cell.text.is_empty())
        .map(|(column, cell)| format!("{}: {}", column.label, cell.text))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn speak_only_meaningful_checks_without_repeating_the_status_column() {
        let columns = [Column::flex("Item", Align::Left)];
        let sql = Row::new(Evidence::NotAttestable, vec![Cell::new("Report")]);
        assert_eq!(row_name(0, 1, &sql, &columns), "Row 1 of 1. Item, Report");

        let mut memory = Row::new(Evidence::Tampered, vec![Cell::new("Report")]);
        assert_eq!(
            row_name(0, 1, &memory, &columns),
            "Row 1 of 1. Item, Report. check failed"
        );
        memory.rail = Rail::WithStatusColumn;
        memory.cells.push(Cell::new(memory.evidence.label()));
        let columns = [
            Column::flex("Item", Align::Left),
            Column::flex("Status", Align::Left),
        ];
        assert_eq!(
            row_name(0, 1, &memory, &columns),
            "Row 1 of 1. Item, Report. Status, Check failed"
        );
    }

    #[test]
    fn formats_only_rows_that_fit_and_never_counts_a_partial_row() {
        struct Probe;
        impl eframe::App for Probe {
            fn ui(&mut self, ui: &mut egui::Ui, _: &mut eframe::Frame) {
                for n in [0, 8] {
                    let scroll = Scroll {
                        id: egui::Id::new(("probe", n)),
                        density: Density::Default,
                        first: 1100,
                        selected: 1101,
                        modal: false,
                    };
                    let rect = Rect::from_min_size(
                        Pos2::new(0.0, if n == 0 { 0.0 } else { 65.0 }),
                        Vec2::new(
                            460.0,
                            metrics::HEADER_H + (n as f32 + 0.9) * scroll.density.row_height(),
                        ),
                    );
                    let mut calls = Vec::new();
                    let event = show(
                        ui,
                        rect,
                        &[Column::flex("id", Align::Left)],
                        2_000,
                        |index| {
                            calls.push(index);
                            Row::new(Evidence::NotAttestable, vec![Cell::new(index.to_string())])
                        },
                        scroll,
                        &Palette::DARK,
                    );
                    assert_eq!(event.visible, n);
                    assert_eq!(calls, (1100..1100 + n).collect::<Vec<_>>());
                }
            }
        }
        let mut harness = egui_kittest::Harness::builder()
            .with_size(Vec2::new(500.0, 400.0))
            .build_eframe(|cc| {
                cc.egui_ctx.set_fonts(crate::fonts::definitions());
                Probe
            });
        harness.run();
    }

    #[test]
    fn dense_vector_strips_preserve_both_signs_and_the_tail() {
        let mut xs = [0.0; 4097];
        xs[0] = -0.5;
        xs[3] = 0.75;
        xs[4096] = -1.0;
        let bars: Vec<_> = peaks(&xs, 100).collect();
        assert_eq!(bars.len(), 100);
        assert_eq!(bars[0], (-0.5, 0.75));
        assert_eq!(bars[99], (-1.0, 0.0));
    }
}
