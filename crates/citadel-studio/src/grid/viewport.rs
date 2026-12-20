//! Geometry and input for a virtual grid. Only complete rows count toward verification.

use super::{metrics, Column, Palette, Scroll};
use egui::{Id, Pos2, Rect, Sense, Ui};

const TRACK: f32 = 12.0;
const MIN_COLUMN: f32 = 132.0;

pub(super) struct Layout {
    pub rect: Rect,
    pub visible: usize,
    pub widths: Vec<f32>,
    overflow: f32,
    vertical: Option<Rect>,
    horizontal: Option<Rect>,
}

impl Layout {
    pub fn new(rect: Rect, row_h: f32, count: usize, columns: &[Column]) -> Self {
        let capacity = |h: f32| ((h - metrics::HEADER_H).max(0.0) / row_h).floor() as usize;
        let mut content = rect;
        let fixed = columns.iter().filter_map(|c| c.width).sum::<f32>();
        let flex = columns.iter().filter(|c| c.width.is_none()).count() as f32;
        let minimum = metrics::GUTTER_W + fixed + flex * MIN_COLUMN;
        // Reserving a track on one axis can make the other axis overflow.
        let needs_x = minimum
            > rect.width()
                - if count > capacity(rect.height()) {
                    TRACK
                } else {
                    0.0
                };
        if needs_x {
            content.max.y -= TRACK;
        }
        let visible = capacity(content.height());
        let needs_y = visible > 0 && count > visible;
        if needs_y {
            content.max.x -= TRACK;
        }
        let vertical = needs_y.then(|| {
            Rect::from_min_max(
                Pos2::new(content.right(), content.top() + metrics::HEADER_H),
                Pos2::new(rect.right(), content.bottom()),
            )
        });
        let horizontal = needs_x.then(|| {
            Rect::from_min_max(
                Pos2::new(content.left() + metrics::GUTTER_W, content.bottom()),
                Pos2::new(content.right(), rect.bottom()),
            )
        });
        let flex_width =
            ((content.width() - metrics::GUTTER_W - fixed) / flex.max(1.0)).max(MIN_COLUMN);
        Self {
            rect: content,
            visible,
            widths: columns
                .iter()
                .map(|c| c.width.unwrap_or(flex_width))
                .collect(),
            overflow: (minimum - content.width()).max(0.0),
            vertical,
            horizontal,
        }
    }

    pub fn window(&self, ui: &mut Ui, scroll: Scroll, count: usize, palette: &Palette) -> Window {
        let mut window = Window::following(scroll, count, self.visible);
        let mut motion = ui
            .data(|data| data.get_temp::<Motion>(scroll.id))
            .unwrap_or_default();
        if !scroll.modal && ui.rect_contains_pointer(self.rect) {
            let delta = ui.input(|i| i.smooth_scroll_delta);
            motion.across -= delta.x;
            let by = motion.rows(delta.y, scroll.density.row_height());
            if by != 0 {
                window.move_to(window.first.saturating_add_signed(by), count, self.visible);
            }
        }
        if let Some(track) = self.vertical {
            let max = count - self.visible;
            let mut offset = window.first as f32;
            Slider::vertical(track, self.visible as f32 / count as f32).interact(
                ui,
                scroll,
                max as f32,
                &mut offset,
                palette,
            );
            window.move_to(offset.round() as usize, count, self.visible);
        }
        motion.across = motion.across.clamp(0.0, self.overflow);
        if let Some(track) = self.horizontal {
            let fraction = track.width() / (track.width() + self.overflow);
            Slider::horizontal(track, fraction).interact(
                ui,
                scroll,
                self.overflow,
                &mut motion.across,
                palette,
            );
        }
        window.across = motion.across;
        ui.data_mut(|data| data.insert_temp(scroll.id, motion));
        window
    }
}

#[derive(Clone, Copy, Default)]
struct Motion {
    across: f32,
    pending: f32,
}

impl Motion {
    // Smooth touchpad events are often much smaller than half a row.
    fn rows(&mut self, delta: f32, row_h: f32) -> isize {
        self.pending -= delta;
        let rows = (self.pending / row_h).trunc();
        self.pending -= rows * row_h;
        rows as isize
    }
}

pub(super) struct Window {
    pub first: usize,
    pub selected: usize,
    pub across: f32,
}

impl Window {
    fn following(scroll: Scroll, count: usize, visible: usize) -> Self {
        let selected = scroll.selected.min(count.saturating_sub(1));
        let first = scroll
            .first
            .min(count.saturating_sub(visible))
            .min(selected)
            .max(selected.saturating_sub(visible.saturating_sub(1)));
        Self {
            first,
            selected,
            across: 0.0,
        }
    }

    fn move_to(&mut self, to: usize, count: usize, visible: usize) {
        if count == 0 || visible == 0 {
            return;
        }
        self.first = to.min(count.saturating_sub(visible));
        self.selected = self
            .selected
            .clamp(self.first, (self.first + visible).min(count) - 1);
    }
}

struct Slider {
    rect: Rect,
    axis: usize,
    size: f32,
}

impl Slider {
    fn vertical(rect: Rect, fraction: f32) -> Self {
        Self {
            rect,
            axis: 1,
            size: fraction,
        }
    }

    fn horizontal(rect: Rect, fraction: f32) -> Self {
        Self {
            rect,
            axis: 0,
            size: fraction,
        }
    }

    fn interact(&self, ui: &mut Ui, scroll: Scroll, max: f32, offset: &mut f32, p: &Palette) {
        if !self.rect.is_positive() || max <= 0.0 {
            return;
        }
        let axis = self.axis;
        let track = self.rect.size()[axis];
        let length = (track * self.size).max(24.0).min(track * 0.9);
        let travel = track - length;
        let id: Id = scroll.id.with(("track", axis));
        let response = ui.interact(
            self.rect,
            id,
            if scroll.modal {
                Sense::hover()
            } else {
                Sense::click_and_drag()
            },
        );
        let start = self.rect.min[axis];
        if !scroll.modal {
            if response.clicked() || response.drag_started() {
                response.request_focus();
            }
            ui.memory_mut(|m| {
                m.set_focus_lock_filter(
                    id,
                    egui::EventFilter {
                        horizontal_arrows: axis == 0,
                        vertical_arrows: axis == 1,
                        ..Default::default()
                    },
                )
            });
            if response.dragged() {
                *offset = (*offset + response.drag_delta()[axis] * max / travel).clamp(0.0, max);
            } else if response.clicked() {
                if let Some(pos) = response.interact_pointer_pos() {
                    let thumb = start + *offset / max * travel;
                    if !(thumb..=thumb + length).contains(&pos[axis]) {
                        *offset =
                            ((pos[axis] - start - length * 0.5) * max / travel).clamp(0.0, max);
                    }
                }
            }
        }
        if response.has_focus() && !scroll.modal && axis == 0 {
            ui.input(|i| {
                if i.key_pressed(egui::Key::ArrowLeft) {
                    *offset = (*offset - MIN_COLUMN).max(0.0);
                }
                if i.key_pressed(egui::Key::ArrowRight) {
                    *offset = (*offset + MIN_COLUMN).min(max);
                }
            });
        }
        let name = if axis == 0 {
            "Scroll columns"
        } else {
            "Scroll rows"
        };
        response.widget_info(|| {
            egui::WidgetInfo::slider(!scroll.modal, f64::from(*offset / max * 100.0), name)
        });
        let active = response.dragged() || response.hovered() || response.has_focus();
        let mut thumb = self.rect.shrink(if active { 2.0 } else { 3.0 });
        thumb.min[axis] = start + *offset / max * travel;
        thumb.max[axis] = thumb.min[axis] + length;
        ui.painter().rect_filled(self.rect, 0.0, p.ground2);
        ui.painter()
            .rect_filled(thumb, 4.0, if active { p.accent } else { p.wash(74) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::Align;
    use egui::Vec2;

    #[test]
    fn a_wide_table_keeps_all_columns_and_reserves_both_tracks() {
        let rect = Rect::from_min_size(Pos2::ZERO, Vec2::new(600.0, 320.0));
        let cols: Vec<_> = (0..12)
            .map(|_| Column::flex("column", Align::Left))
            .collect();
        let layout = Layout::new(rect, 28.0, 10, &cols);
        assert_eq!(layout.widths.len(), 12);
        assert_eq!(layout.visible, 9);
        assert!(layout.horizontal.is_some() && layout.vertical.is_some());
        assert_eq!(
            layout.widths.iter().sum::<f32>() + metrics::GUTTER_W - layout.overflow,
            layout.rect.width()
        );
    }

    #[test]
    fn sub_row_motion_is_conserved_for_precision_devices() {
        let mut motion = Motion::default();
        for _ in 0..6 {
            assert_eq!(motion.rows(-4.0, 28.0), 0);
        }
        assert_eq!(motion.rows(-5.0, 28.0), 1);
        assert_eq!(motion.rows(28.0, 28.0), 0);
        assert_eq!(motion.rows(1.0, 28.0), -1);
    }
}
