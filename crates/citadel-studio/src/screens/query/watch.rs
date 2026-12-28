//! Controls for a pinned SELECT. The editor remains usable for ordinary scripts.

use super::{empty, row_count, rows, Action, Glyph, Palette, State, Statement, Summary};
use crate::engine::Kind;
use crate::fonts::role;
use crate::state::{shortcut, QueryState, QueryWatch, WatchStatus};
use crate::ui::{self, Btn, ButtonKind};
use crate::widgets as w;
use egui::{pos2, vec2, Rect, Ui, Vec2};

pub(super) fn button(
    ui: &mut Ui,
    rect: Rect,
    state: &State,
    blocked: Option<&str>,
    key: bool,
    out: &mut Vec<Action>,
) {
    let keys = shortcut("Shift Enter");
    let hint;
    let (button, action) = if let Some(watch) = &state.watch {
        let failed = matches!(watch.status, WatchStatus::Failed(_));
        let label = if failed { "Dismiss" } else { "Stop" };
        hint = format!("Close the watch and release its snapshot   ·   {keys}");
        (
            Btn::new(label, ButtonKind::Outlined)
                .icon(if failed { Glyph::Close } else { Glyph::Stop })
                .tip(&hint),
            Action::StopWatch,
        )
    } else {
        hint = format!("Pin one SELECT and follow committed changes while you work   ·   {keys}");
        let btn = Btn::new("Watch", ButtonKind::Outlined).icon(Glyph::Pulse);
        (
            if let Some(why) = blocked {
                btn.unavailable(why)
            } else {
                btn.tip(&hint)
            },
            Action::WatchQuery,
        )
    };
    if ui::button(ui, rect, button.keyed("Watch"), &state.palette).clicked()
        || (key && (state.watch.is_some() || blocked.is_none()))
    {
        out.push(action);
    }
}

pub(super) const STRIP_HEIGHT: f32 = 44.;

pub(super) fn strip(
    ui: &mut Ui,
    rect: Rect,
    state: &State,
    watch: &QueryWatch,
    out: &mut Vec<Action>,
) {
    let p = &state.palette;
    w::fill(ui.painter(), rect, p.ground2);
    w::hairline_top(ui.painter(), rect, p.hairline);
    let y = rect.center().y;
    let tab = |x, width| Rect::from_min_size(pos2(rect.left() + x, y - 15.), vec2(width, 30.));
    let label = match watch.status {
        WatchStatus::Starting => "Starting".into(),
        WatchStatus::Live { updates: 0, .. } => "Live".into(),
        WatchStatus::Live { updates, .. } if updates < 1_000 => format!("Live · {updates}"),
        WatchStatus::Live { .. } => "Live".into(),
        WatchStatus::Failed(_) => "Stopped".into(),
    };
    let live = Btn::new(&label, ButtonKind::Ghost)
        .icon(Glyph::Pulse)
        .toggled(watch.visible)
        .keyed("live-results")
        .tip("Show the pinned SELECT and its update count");
    if ui::button(ui, tab(12., 112.), live, p).clicked() {
        out.push(Action::ShowWatch(true));
    }
    let output = Btn::new("Output", ButtonKind::Ghost)
        .toggled(!watch.visible)
        .keyed("query-output")
        .tip("Show the last Run, Explain or Analyze result");
    if ui::button(ui, tab(128., 74.), output, p).clicked() {
        out.push(Action::ShowWatch(false));
    }
    let copy = Rect::from_center_size(pos2(rect.right() - 30., y), Vec2::splat(32.));
    ui::copy(
        ui,
        copy,
        "copy-watch",
        "Copy watched SQL",
        || watch.request.sql.clone(),
        p,
    );
    let sql = &watch.request.sql;
    let preview = &sql[..sql.floor_char_boundary(2048)];
    let line = preview
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with("--"))
        .unwrap_or(preview);
    let source = Rect::from_min_max(
        pos2(rect.left() + 218., rect.top()),
        pos2(copy.left() - 8., rect.bottom()),
    );
    let text = w::elide_galley(
        ui.painter(),
        line,
        role::cell(),
        source.width().max(0.),
        p.text2,
    );
    ui.painter()
        .galley(pos2(source.left(), y - text.size().y / 2.), text, p.text2);
    let response = ui.interact(source, egui::Id::new("watch-source"), egui::Sense::hover());
    response.widget_info(|| {
        egui::WidgetInfo::labeled(
            egui::WidgetType::Label,
            true,
            format!("Watched SQL · {preview}"),
        )
    });
    response.on_hover_ui(|ui| {
        ui.monospace(preview);
        if preview.len() < sql.len() {
            ui.label("Copy the watched SQL to see the full statement.");
        }
    });
}

pub(super) fn summary(state: &State, watch: &QueryWatch) -> Summary {
    match &watch.status {
        WatchStatus::Starting => Summary {
            headline: "Starting watch…".into(),
            note: None,
            failed: false,
        },
        WatchStatus::Failed(error) => Summary {
            headline: "Watch stopped".into(),
            note: Some(error.detail.clone()),
            failed: true,
        },
        WatchStatus::Live {
            answer,
            updates,
            previous_total,
        } => {
            let mut note = match updates {
                0 => "Watching for changes".to_owned(),
                1 => "1 live update".to_owned(),
                n => format!("{} live updates", w::thousands(*n)),
            };
            let delta = answer.total_rows.abs_diff(*previous_total);
            if delta > 0 {
                let sign = if answer.total_rows > *previous_total {
                    "+"
                } else {
                    "−"
                };
                note.push_str(&format!(
                    "{}{sign}{} {}",
                    w::SEP,
                    w::thousands(delta as u64),
                    rows(delta)
                ));
            }
            match &state.result {
                QueryState::Running(_) => note.push_str(&format!("{}Running…", w::SEP)),
                QueryState::Done { request, run }
                    if request.execution > watch.request.execution
                        && run.failed.is_none()
                        && run.storage_changed =>
                {
                    if let Some(Statement::Changed(n)) = run.statements.last() {
                        note.push_str(&format!(
                            "{}Last statement affected {} {}",
                            w::SEP,
                            w::thousands(*n),
                            if *n == 1 { "row" } else { "rows" }
                        ));
                    }
                }
                _ => {}
            }
            Summary {
                headline: row_count(answer.rows.len(), answer.total_rows),
                note: Some(note),
                failed: false,
            }
        }
    }
}

pub(super) fn empty_state(ui: &mut Ui, body: Rect, watch: &QueryWatch, p: &Palette) {
    match &watch.status {
        WatchStatus::Starting => empty(ui, body, "Reading the first result…", "", p),
        WatchStatus::Failed(error) if error.kind == Kind::UnsupportedStatement => {
            empty(
                ui,
                body,
                "Use one read-only SELECT",
                "Watch follows committed changes to stored rows. Use Run for other statements.",
                p,
            );
        }
        WatchStatus::Failed(error) => empty(
            ui,
            body,
            error.kind.headline(),
            "Dismiss the watch to try again.",
            p,
        ),
        WatchStatus::Live { answer, .. } if answer.rows.is_empty() => {
            empty(
                ui,
                body,
                "Waiting for matching rows",
                "Rows will appear here when a committed change matches the watched SELECT.",
                p,
            );
        }
        WatchStatus::Live { .. } => {}
    }
}
