//! The editor and the result grid share the available height.

use super::{watch, State};
use crate::theme::metrics;
use egui::accesskit::{Action, ActionData};
use egui::{pos2, vec2, CursorIcon, Id, Key, Modifiers, Rect, Sense, Ui, WidgetInfo};

const HANDLE: f32 = 12.;
const MIN_EDITOR: f32 = 88.;
const STEP: f32 = 24.;

fn limits(height: f32, top: f32, watch: bool, row: f32) -> (f32, f32) {
    let strip = if watch { watch::STRIP_HEIGHT } else { 0. };
    // Leave the header, two complete rows and the horizontal scrollbar.
    let results = strip + 48. + metrics::HEADER_H + row * 2. + 12.;
    let max = (height - top - HANDLE - results).max(MIN_EDITOR);
    let initial = (height * 0.33).clamp(132., 300.).min(max);
    (initial, max)
}

pub(super) fn panes(ui: &mut Ui, rect: Rect, top: f32, state: &State) -> (Rect, Rect) {
    let (initial, max) = limits(
        rect.height(),
        top - rect.top(),
        state.watch.is_some(),
        state.density.row_height(),
    );
    let id = Id::new("sql-editor-height");
    let height = ui
        .data(|data| data.get_temp::<f32>(id))
        .unwrap_or(initial)
        .clamp(MIN_EDITOR, max);
    let bar = Rect::from_min_size(pos2(rect.left(), top + height), vec2(rect.width(), HANDLE));
    let editor = Rect::from_min_max(pos2(rect.left(), top), bar.right_top());
    let results = Rect::from_min_max(bar.left_bottom(), rect.max);
    let p = &state.palette;
    if max <= MIN_EDITOR {
        return (editor, results);
    }
    let enabled = !state.scroll().modal && !state.query_composing;
    let response = ui.interact(
        bar,
        id,
        if enabled {
            Sense::click_and_drag()
        } else {
            Sense::hover()
        },
    );
    let focused = enabled && response.has_focus();
    let active = enabled && (focused || response.dragged() || response.hovered());
    if enabled {
        if response.clicked() || response.drag_started() {
            response.request_focus();
        }
        let mut requested = height + response.drag_delta().y;
        let mut reset = response.double_clicked();
        if focused {
            ui.memory_mut(|memory| {
                memory.set_focus_lock_filter(
                    id,
                    egui::EventFilter {
                        vertical_arrows: true,
                        ..Default::default()
                    },
                )
            });
        }
        ui.input_mut(|input| {
            if focused {
                if input.consume_key(Modifiers::NONE, Key::ArrowUp) {
                    requested -= STEP;
                }
                if input.consume_key(Modifiers::NONE, Key::ArrowDown) {
                    requested += STEP;
                }
                reset |= input.consume_key(Modifiers::NONE, Key::Home);
            }
            requested += STEP * input.num_accesskit_action_requests(id, Action::Increment) as f32;
            requested -= STEP * input.num_accesskit_action_requests(id, Action::Decrement) as f32;
            for action in input.accesskit_action_requests(id, Action::SetValue) {
                if let Some(ActionData::NumericValue(value)) = action.data {
                    if value.is_finite() {
                        requested = value as f32;
                    }
                }
            }
        });
        if reset || requested != height {
            ui.data_mut(|data| {
                if reset {
                    data.remove::<f32>(id);
                } else {
                    data.insert_temp(id, requested.clamp(MIN_EDITOR, max));
                }
            });
            ui.ctx().request_repaint();
        }
    }
    response.widget_info(|| WidgetInfo::slider(enabled, f64::from(height), "SQL editor height"));
    ui.ctx().accesskit_node_builder(id, |node| {
        node.set_min_numeric_value(f64::from(MIN_EDITOR));
        node.set_max_numeric_value(f64::from(max));
        node.set_numeric_value_step(f64::from(STEP));
        node.set_description(
            "Drag or use the up and down arrows. Double-click or press Home to reset.",
        );
        if enabled {
            node.add_action(Action::SetValue);
            if height < max {
                node.add_action(Action::Increment);
            }
            if height > MIN_EDITOR {
                node.add_action(Action::Decrement);
            }
        }
    });
    let painter = ui.painter();
    painter.rect_filled(bar, 0., if active { p.select } else { p.ground2 });
    painter.rect_filled(
        Rect::from_center_size(bar.center(), vec2(48., 3.)),
        2.,
        if active { p.accent } else { p.text4 },
    );
    if enabled {
        response
            .on_hover_and_drag_cursor(CursorIcon::ResizeVertical)
            .on_hover_text("Resize editor   ·   Double-click or press Home to reset");
    }
    (editor, results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_split_reserves_space_for_a_live_result_in_each_density() {
        for row in [
            metrics::ROW_COMPACT,
            metrics::ROW_DEFAULT,
            metrics::ROW_COMFORTABLE,
        ] {
            for h in [420., 640., 880., 1760.] {
                let (initial, max) = limits(h, 56., true, row);
                assert!((MIN_EDITOR..=max).contains(&initial));
                assert!(
                    h - 56. - max - HANDLE - watch::STRIP_HEIGHT - 48. - metrics::HEADER_H - 12.
                        >= 2. * row
                );
                assert!(max < limits(h, 56., false, row).1);
            }
        }
        assert_eq!(limits(120., 56., true, 32.), (MIN_EDITOR, MIN_EDITOR));
    }
}
