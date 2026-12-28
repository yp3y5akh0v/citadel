//! SQL editor and result evidence.

use super::*;
mod split;
mod watch;

use crate::engine::Statement;
use crate::fonts::role;
use crate::glyph::Glyph;
use crate::grid::{self, Align, Cell, Column, Row};
use crate::state::{Action, EditorNotice, QueryState, State};
use crate::theme::{Evidence, Palette};
use crate::ui;
use crate::widgets as w;
use egui::{Align2, Frame, Margin, Modal, Pos2, Rect, RichText, Stroke, Ui, Vec2};

pub fn pane(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    w::fill(ui.painter(), rect, p.ground1);
    let bar = Rect::from_min_size(rect.min, Vec2::new(rect.width(), 56.));
    let (editor, mut results) = split::panes(ui, rect, bar.bottom(), state);
    // Consume the shortcut before TextEdit can turn it into a newline. Apply
    // any committed edit before dispatching Run, and ignore key repeats.
    let shortcut = query_shortcut(ui, state);
    sql_editor(ui, editor, state, out);
    toolbar(ui, bar, state, shortcut, out);
    if let Some(watch) = &state.watch {
        let strip =
            Rect::from_min_size(results.min, Vec2::new(results.width(), watch::STRIP_HEIGHT));
        watch::strip(ui, strip, state, watch, out);
        results.min.y = strip.bottom();
    }
    if results.is_positive() {
        result_pane(ui, results, state, out);
    }
    if let Some(destination) = state.query_discard.as_ref() {
        discard_dialog(ui, rect, state, destination, out);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shortcut {
    Run,
    Watch,
}

fn query_shortcut(ui: &mut Ui, state: &State) -> Option<Shortcut> {
    if state.palette_open
        || state.about_open
        || state.query_discard.is_some()
        || state.query_composing
    {
        return None;
    }
    ui.input_mut(|i| {
        if i.events.iter().any(|e| matches!(e, egui::Event::Ime(_))) {
            return None;
        }
        let mut request = None;
        i.events.retain(|e| {
            if let egui::Event::Key {
                key: egui::Key::Enter,
                pressed: true,
                modifiers,
                repeat,
                ..
            } = e
            {
                if modifiers.command && !modifiers.alt {
                    if !repeat {
                        request = Some(if modifiers.shift {
                            Shortcut::Watch
                        } else {
                            Shortcut::Run
                        });
                    }
                    return false;
                }
            }
            true
        });
        request
    })
}

fn toolbar(
    ui: &mut Ui,
    bar: Rect,
    state: &State,
    shortcut: Option<Shortcut>,
    out: &mut Vec<Action>,
) {
    let p = &state.palette;
    paint_toolbar(ui.painter(), bar, p);
    let running = state.result.busy();
    let blocked = state.query_blocker().or_else(|| {
        state
            .query
            .trim()
            .is_empty()
            .then_some("Enter a statement first")
    });
    let mut x = bar.left() + 16.;
    let mut control = |width| {
        let rect = Rect::from_min_size(Pos2::new(x, bar.center().y - 17.), Vec2::new(width, 34.));
        x += width + 5.;
        rect
    };
    let keys = format!("{}   ·   F5", state::shortcut("Enter"));
    let compact = bar.width() < 600.;
    let run = if running {
        ui::Btn::new("Cancel", ui::ButtonKind::Danger)
            .keyed("Run")
            .icon(Glyph::Stop)
    } else {
        let btn = ui::Btn::new("Run", ui::ButtonKind::Primary).icon(Glyph::Play);
        if let Some(why) = blocked {
            btn.unavailable(why)
        } else {
            btn.tip(&keys)
        }
    };
    if ui::button(ui, control(88.), run, p).clicked() {
        out.push(if running {
            Action::CancelQuery
        } else {
            Action::RunQuery
        });
    } else if shortcut == Some(Shortcut::Run) && blocked.is_none() {
        out.push(Action::RunQuery);
    }
    watch::button(
        ui,
        control(100.),
        state,
        blocked,
        shortcut == Some(Shortcut::Watch),
        out,
    );
    let separator = control(8.);
    let centre = separator.center();
    ui.painter().line_segment(
        [centre - egui::vec2(0., 10.), centre + egui::vec2(0., 10.)],
        Stroke::new(1., p.hairline_strong),
    );
    let format = ui::Btn::new("Format", ui::ButtonKind::Ghost)
        .icon(Glyph::Format)
        .tip("Format the SQL without running it");
    let format = if state.query_composing {
        format.unavailable("Finish composing text first")
    } else {
        format
    };
    if ui::button(ui, control(if compact { 36. } else { 97. }), format, p).clicked() {
        out.push(Action::FormatQuery);
    }
    for (key, label, tip, icon, w, action) in [
        (
            "Explain",
            "Explain",
            "Preview the query plan without executing SQL",
            Glyph::Plan,
            if compact { 36. } else { 100. },
            Action::ExplainQuery,
        ),
        (
            "Analyze",
            "Analyze (runs)",
            "Execute the statement, including any writes, and measure it",
            Glyph::Chart,
            151.,
            Action::AnalyzeQuery,
        ),
    ] {
        let btn = ui::Btn::new(label, ui::ButtonKind::Ghost)
            .keyed(key)
            .icon(icon);
        let btn = if let Some(why) = blocked {
            btn.unavailable(why)
        } else {
            btn.tip(tip)
        };
        if ui::button(ui, control(w), btn, p).clicked() {
            out.push(action);
        }
    }
    let space = bar.right() - x;
    if space > 170. {
        let mut hint = format!("Run   {keys}");
        if space > 390. {
            let action = match state.watch.as_ref().map(|watch| &watch.status) {
                None => "Watch",
                Some(state::WatchStatus::Failed(_)) => "Dismiss",
                Some(_) => "Stop",
            };
            hint.push_str(&format!(
                "       {action}   {}",
                state::shortcut("Shift Enter")
            ));
        }
        w::text_right(
            ui.painter(),
            bar.right_center() - egui::vec2(20., 0.),
            &hint,
            role::meta(),
            p.text3,
        );
    }
}

fn result_pane(ui: &mut Ui, r: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let bar = Rect::from_min_size(r.min, Vec2::new(r.width(), 48.));
    w::fill(ui.painter(), bar, p.ground1);
    w::hairline_top(ui.painter(), bar, p.hairline);
    w::hairline_bottom(ui.painter(), bar, p.hairline_quiet);
    let mut right = bar.right() - 12.;
    let data = state.query_rows();
    if let Some(rows) = data.filter(|rows| !rows.rows.is_empty()) {
        right = row_actions(ui, bar, right, rows, state, out);
    }
    let summary = summary(state);
    let semantic = summary.note.as_ref().map_or_else(
        || summary.headline.clone(),
        |note| format!("{}{}{}", summary.headline, w::SEP, note),
    );
    let status = Rect::from_min_max(bar.min, Pos2::new(right, bar.bottom()));
    let empty_state = state.visible_watch().is_none()
        && matches!(state.result, QueryState::None)
        && state.plan.is_none()
        && state.query_notice.is_none();
    let headline = if empty_state {
        "Results"
    } else {
        &summary.headline
    };
    let line = w::elide_galley(
        ui.painter(),
        headline,
        role::display(17.),
        (status.width() - 32.).max(0.),
        p.text1,
    );
    let x = bar.left() + 18.;
    let y = bar.center().y;
    let note_x = x + line.size().x + 16.;
    ui.painter()
        .galley(Pos2::new(x, y - line.size().y * 0.5), line, p.text1);
    if let Some(note) = &summary.note {
        let ink = summary.colour(p);
        let text = w::elide_galley(
            ui.painter(),
            note,
            role::body(),
            (right - note_x - 10.).max(0.),
            ink,
        );
        ui.painter()
            .galley(Pos2::new(note_x, y - text.size().y * 0.5), text, ink);
    }
    w::semantic_status(
        ui,
        status,
        ("query_result", state.query_editor_revision),
        &semantic,
        summary.failed,
    );
    ui.interact(status, egui::Id::new("query-summary"), egui::Sense::hover())
        .on_hover_text(&semantic);
    let body = Rect::from_min_max(bar.left_bottom(), r.max);
    if !body.is_positive() {
        return;
    }
    report_grid(result_grid(ui, body, state), out);
    if let Some(watch) = state.visible_watch() {
        watch::empty_state(ui, body, watch, p);
    } else if state.plan.is_none() && data.is_none_or(|d| d.rows.is_empty()) {
        if state.result.busy() {
            empty(ui, body, "Running query…", "", p);
        } else if let Some(error) = state.result.done().and_then(|r| r.failed.as_ref()) {
            empty(ui, body, error.kind.headline(), &error.detail, p);
        } else if data.is_some() {
            empty(ui, body, "No rows returned", "", p);
        } else if state.result.done().is_none() {
            empty(
                ui,
                body,
                "No results yet",
                "Run a statement to see its rows, or use Explain to inspect the plan.",
                p,
            );
        }
    }
}

pub(super) fn empty(ui: &mut Ui, body: Rect, heading: &str, note: &str, p: &Palette) {
    if body.height() < 72. || body.width() < 110. {
        return;
    }
    let c = body.center();
    let paint = ui.painter().with_clip_rect(body);
    let h = if body.height() < 136. { 0. } else { 40. };
    let y = c.y - (if note.is_empty() { 0. } else { 14. }) + h * 0.5;
    if h > 0. {
        crate::glyph::Glyph::Query.paint(&paint, Pos2::new(c.x, y - 40.), 28., p.accent);
    }
    paint.text(
        Pos2::new(c.x, y),
        Align2::CENTER_CENTER,
        heading,
        role::display(19.),
        p.text1,
    );
    if !note.is_empty() {
        let text = paint.layout(
            note.into(),
            role::body(),
            p.text3,
            (body.width() - 56.).min(570.),
        );
        paint.galley(Pos2::new(c.x - text.size().x / 2., y + 18.), text, p.text3);
    }
}

pub(super) fn row_actions(
    ui: &mut Ui,
    bar: Rect,
    right: f32,
    data: &citadel_sql::QueryResult,
    state: &State,
    out: &mut Vec<Action>,
) -> f32 {
    let Some(row) = data.rows.get(state.selected_row) else {
        return right;
    };
    let copy = Rect::from_center_size(Pos2::new(right - 18., bar.center().y), Vec2::splat(34.));
    ui::copy(
        ui,
        copy,
        "copy-row",
        "Copy selected row with column names (tab-separated)",
        || crate::engine::value::clipboard_row(&data.columns, row),
        &state.palette,
    );
    let end = copy.left() - 6.;
    if state.result_links().is_none() {
        return end;
    }
    let width = if end - bar.left() > 400. { 88. } else { 34. };
    let button = Rect::from_center_size(
        Pos2::new(end - width / 2., bar.center().y),
        Vec2::new(width, 34.),
    );
    let link = ui::Btn::new("Links", ui::ButtonKind::Outlined)
        .icon(crate::glyph::Glyph::Atlas)
        .keyed("result-links")
        .tip("Explore source → target links in the loaded rows. Duplicate pairs count once.");
    if ui::button(ui, button, link, &state.palette).clicked() {
        out.push(Action::OpenResultAtlas);
    }
    button.left() - 6.
}

fn discard_dialog(
    ui: &mut Ui,
    full: Rect,
    state: &State,
    destination: &crate::state::QueryDiscard,
    out: &mut Vec<Action>,
) {
    let p = &state.palette;
    let width = (full.width() - 24.0).clamp(260.0, 430.0);
    let consequence = match destination {
        crate::state::QueryDiscard::CloseVault => {
            "Unsaved SQL will be lost.\nContinue closing the vault?"
        }
        crate::state::QueryDiscard::Exit => "Unsaved SQL will be lost.\nContinue exiting Studio?",
        crate::state::QueryDiscard::OpenDemoVault
        | crate::state::QueryDiscard::OpenRecent(_)
        | crate::state::QueryDiscard::ChooseVaultToOpen => {
            "Unsaved SQL will be lost.\nContinue opening another vault?"
        }
        crate::state::QueryDiscard::BeginCreate => {
            "Unsaved SQL will be lost.\nContinue creating another vault?"
        }
        crate::state::QueryDiscard::BeginImport => {
            "Unsaved SQL will be lost.\nContinue to the SQLite import?"
        }
    };
    let modal = Modal::new(egui::Id::new((
        "query_discard",
        state.query_editor_revision,
    )))
    .frame(
        Frame::new()
            .fill(p.ground3)
            .stroke(Stroke::new(1.0, p.hairline_strong))
            .corner_radius(crate::theme::radius::CARD)
            .inner_margin(Margin::same(20)),
    )
    .backdrop_color(crate::theme::Palette::tint(p.ground0, 232))
    .show(ui.ctx(), |ui| {
        ui.set_width(width - 40.0);
        ui.ctx().accesskit_node_builder(ui.unique_id(), |node| {
            node.set_role(egui::accesskit::Role::Dialog);
            node.set_label("Discard the edited query?");
            node.set_description(
                "Choose Keep editing to retain the query or Discard to continue the destructive action",
            );
        });
        ui.label(
            RichText::new("Discard the edited query?")
                .font(role::section())
                .color(p.text1),
        );
        ui.add_space(8.0);
        ui.add(
            egui::Label::new(RichText::new(consequence).font(role::body()).color(p.text2)).wrap(),
        );
        ui.add_space(18.0);

        let (_, row) = ui.allocate_space(Vec2::new(ui.available_width(), 32.0));
        let discard_rect = Rect::from_min_size(
            Pos2::new(row.right() - 104.0, row.top()),
            Vec2::new(104.0, 32.0),
        );
        let keep_rect = Rect::from_min_size(
            Pos2::new(discard_rect.left() - 124.0, row.top()),
            Vec2::new(112.0, 32.0),
        );
        let keep = ui::button(
            ui,
            keep_rect,
            ui::Btn::new("Keep editing", ui::ButtonKind::Ghost),
            p,
        );
        let discard = ui::button(
            ui,
            discard_rect,
            ui::Btn::new("Discard", ui::ButtonKind::Danger),
            p,
        );
        let focus = ui.ctx().memory(|memory| memory.focused());
        if focus != Some(keep.id) && focus != Some(discard.id) {
            keep.request_focus();
        }
        (keep.clicked(), discard.clicked())
    });

    if modal.inner.1 {
        out.push(Action::ConfirmDiscardQuery);
    } else if modal.inner.0 || modal.should_close() {
        out.push(Action::CancelDiscardQuery);
    }
}

/// SQL `TextEdit` with app-owned syntax colours.
///
/// `TextEdit` preserves native caret, selection, undo, clipboard, IME and accessibility
/// semantics; the layouter changes presentation only.
fn sql_editor(ui: &mut Ui, rect: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    w::fill(ui.painter(), rect, p.ground1);
    let gutter = Rect::from_min_size(rect.left_top(), Vec2::new(GUTTER_W, rect.height()));
    w::fill(ui.painter(), gutter, p.ground0);

    // Screens read state and emit actions; egui retains edit state under this stable id.
    let mut buffer = state.query.clone();
    let text_top = rect.top() + EDITOR_PAD_Y;
    let row_h = ui.fonts_mut(|fonts| fonts.row_height(&role::cell()));
    let text_bottom = complete_editor_bottom(text_top, rect.bottom() - EDITOR_PAD_Y, row_h);
    let text = Rect::from_min_max(
        Pos2::new(gutter.right() + 8.0, text_top),
        Pos2::new(rect.right(), text_bottom),
    );
    let editor_id = state.query_editor_id();
    let desired_rows = ((text.height() / row_h).floor() as usize).max(1);

    let mut layouter = |ui: &Ui, buf: &dyn egui::TextBuffer, wrap: f32| {
        let mut job = highlight(buf.as_str(), p);
        job.wrap.max_width = wrap;
        ui.fonts_mut(|f| f.layout_job(job))
    };

    // The gutter follows the galley, so it shares the editor's scroll offset.
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(text));
    let output = egui::ScrollArea::vertical()
        .id_salt(state.query_scroll_salt())
        .auto_shrink([false; 2])
        .show(&mut child, |ui| {
            egui::TextEdit::multiline(&mut buffer)
                .id(editor_id)
                .font(role::cell())
                .frame(egui::Frame::NONE)
                .desired_width(text.width())
                // Fill the viewport when the source is short, so blank space below EOF is
                // still a real editor hit target and places the caret at the end.
                .desired_rows(desired_rows)
                // Tab indents; Escape releases focus so the editor cannot trap the keyboard.
                .lock_focus(true)
                .layouter(&mut layouter)
                .show(ui)
        })
        .inner;

    output
        .response
        .ctx
        .accesskit_node_builder(output.response.id, |node| {
            node.set_label("SQL query editor");
        });

    let ime = ui.input(|input| {
        input.events.iter().rev().find_map(|event| match event {
            egui::Event::Ime(event) => Some(event.clone()),
            _ => None,
        })
    });
    match ime {
        Some(egui::ImeEvent::Preedit { text, .. }) if !text.is_empty() => {
            if !state.query_composing {
                out.push(Action::BeginQueryComposition);
            }
            if buffer != state.query {
                out.push(Action::EditQuery(buffer));
            }
        }
        Some(egui::ImeEvent::Preedit { .. }) => {
            if buffer != state.query {
                out.push(Action::EditQuery(buffer));
            }
            if state.query_composing {
                out.push(Action::CancelQueryComposition);
            }
        }
        Some(egui::ImeEvent::Commit(_)) if state.query_composing => {
            if buffer != state.query {
                out.push(Action::EditQuery(buffer));
            }
            out.push(Action::CommitQueryComposition);
        }
        _ if state.query_composing && !output.response.has_focus() => {
            out.push(Action::CancelQueryComposition);
        }
        _ if buffer != state.query => out.push(Action::EditQuery(buffer)),
        _ => {}
    }

    // Number logical lines rather than wrapped galley rows; clip them to the gutter.
    let numbers = ui.painter().with_clip_rect(Rect::from_min_max(
        gutter.left_top(),
        Pos2::new(gutter.right(), text.bottom()),
    ));
    let mut line = 0;
    let mut new_line = true;
    for row in &output.galley.rows {
        if new_line {
            line += 1;
            numbers.text(
                Pos2::new(gutter.right() - 12.0, output.galley_pos.y + row.pos.y + 8.0),
                Align2::RIGHT_CENTER,
                line.to_string(),
                role::cell_compact(),
                p.text4,
            );
        }
        new_line = row.ends_with_newline;
    }
}

/// Width of the line-number gutter.
const GUTTER_W: f32 = 54.0;
const EDITOR_PAD_Y: f32 = 13.0;

/// End the viewport between text rows so the results divider never slices through one.
fn complete_editor_bottom(top: f32, bottom: f32, row_h: f32) -> f32 {
    let rows = ((bottom - top).max(0.0) / row_h).floor();
    (top + rows * row_h).clamp(top, bottom)
}

/// Colour a SQL source string with the palette's syntax ramp.
pub(super) fn highlight(src: &str, p: &Palette) -> egui::text::LayoutJob {
    use crate::sql::Token;
    let mut job = egui::text::LayoutJob::default();
    for (range, token) in crate::sql::tokenize(src) {
        job.append(
            &src[range],
            0.0,
            egui::TextFormat {
                font_id: role::cell(),
                color: match token {
                    Token::Keyword => p.syntax_keyword,
                    Token::Function => p.syntax_function,
                    Token::Literal => p.syntax_string,
                    Token::Number => p.syntax_number,
                    Token::Comment => p.syntax_comment,
                    Token::Plain => p.text1,
                },
                ..Default::default()
            },
        );
    }
    job
}

/// Summarize vector values as three leading and trailing components when needed.
fn summarise(v: &[f32]) -> String {
    let f = |x: &f32| format!("{x:.4}");
    // Elide only when components are hidden.
    if v.len() <= 6 {
        let all: Vec<String> = v.iter().map(f).collect();
        return format!("[{}]", all.join(", "));
    }
    let head: Vec<String> = v.iter().take(3).map(f).collect();
    let tail: Vec<String> = v.iter().rev().take(3).rev().map(f).collect();
    format!("[{}, ..., {}]", head.join(", "), tail.join(", "))
}

/// What the results bar says, read from the outcome rather than declared.
struct Summary {
    headline: String,
    note: Option<String>,
    /// Engine diagnostic, when execution failed.
    failed: bool,
}

impl Summary {
    fn colour(&self, p: &Palette) -> egui::Color32 {
        if self.failed {
            p.tampered
        } else {
            p.text3
        }
    }
}

/// Format a row count with correct singular agreement.
fn rows(n: usize) -> &'static str {
    if n == 1 {
        "row"
    } else {
        "rows"
    }
}

fn row_count(shown: usize, total: usize) -> String {
    if shown < total {
        format!(
            "showing {} of {} rows",
            w::thousands(shown as u64),
            w::thousands(total as u64)
        )
    } else {
        format!("{} {}", w::thousands(shown as u64), rows(shown))
    }
}

fn summary(state: &State) -> Summary {
    if let Some(watch) = state.visible_watch() {
        return watch::summary(state, watch);
    }
    if let Some(notice) = &state.query_notice {
        let summary = match notice {
            EditorNotice::Unchanged(note) => Summary {
                headline: "Query unchanged".to_owned(),
                note: Some(note.clone()),
                failed: false,
            },
            EditorNotice::Formatted { changed: true } => Summary {
                headline: "Query formatted".to_owned(),
                note: Some("Editor text changed; nothing was run".to_owned()),
                failed: false,
            },
            EditorNotice::Formatted { changed: false } => Summary {
                headline: "Already formatted".to_owned(),
                note: Some("Editor text was unchanged; nothing was run".to_owned()),
                failed: false,
            },
        };
        return mark_stale(state, summary);
    }
    // Explain describes a plan; Analyze also reports its execution.
    if let Some(plan) = &state.plan {
        let refresh_error = state
            .result
            .done()
            .and_then(|run| run.failed.as_ref())
            .map(|error| error.to_string());
        return mark_stale(
            state,
            Summary {
                headline: format!(
                    "{} · {} {}",
                    if plan.measured {
                        "Measured execution"
                    } else {
                        "Plan only"
                    },
                    w::thousands(plan.lines.len() as u64),
                    if plan.lines.len() == 1 {
                        "line"
                    } else {
                        "lines"
                    }
                ),
                note: Some(if let Some(error) = &refresh_error {
                    format!(
                        "Vault changed, but Studio could not refresh it{}{}",
                        w::SEP,
                        error
                    )
                } else if plan.measured {
                    "Statement executed; actual time, scanned rows, and emitted rows included"
                        .to_owned()
                } else {
                    "Statement was not executed".to_owned()
                }),
                failed: refresh_error.is_some(),
            },
        );
    }
    let summary = match &state.result {
        QueryState::None => Summary {
            headline: "No statement run yet".to_owned(),
            note: None,
            failed: false,
        },
        QueryState::Running(_) => Summary {
            headline: "Running".to_owned(),
            // Cancellation is cooperative; latency varies by execution phase.
            note: Some("Cancel stops it at the next cancellation check".to_owned()),
            failed: false,
        },
        QueryState::Done { run, .. } => {
            // Script statements committed before the first failure remain durable.
            let committed = run.statements.len();
            // Distinguish rendered rows from the engine's full result count.
            let headline = match (run.last_rows(), run.last_row_count()) {
                (Some(q), total) => row_count(q.rows.len(), total.unwrap_or(q.rows.len())),
                (None, _) => match run.statements.last() {
                    Some(Statement::Changed(n)) => {
                        format!("{} {} changed", w::thousands(*n), rows(*n as usize))
                    }
                    Some(Statement::Ok) => "Statement completed".to_owned(),
                    Some(Statement::Rows(_)) | None => "No result".to_owned(),
                },
            };
            match &run.failed {
                Some(error) if error.kind == crate::engine::Kind::Completed => Summary {
                    headline,
                    note: Some(error.to_string()),
                    failed: false,
                },
                Some(error) => Summary {
                    headline,
                    note: Some(match committed {
                        0 => error.to_string(),
                        1 => format!("stopped after 1 statement{}{}", w::SEP, error.detail),
                        n => {
                            format!("stopped after {n} statements{}{}", w::SEP, error.detail)
                        }
                    }),
                    failed: true,
                },
                None => Summary {
                    headline,
                    note: (committed > 1).then(|| format!("{committed} statements")),
                    failed: false,
                },
            }
        }
    };
    mark_stale(state, summary)
}

fn mark_stale(state: &State, mut summary: Summary) -> Summary {
    if let Some(stale) = state.stale_query_reason() {
        summary.headline = format!("Stale · {}", summary.headline);
        summary.note = Some(match summary.note {
            Some(note) => format!("{stale}{}{}", w::SEP, note),
            None => stale.to_owned(),
        });
    }
    summary
}

/// The columns and rows of the last result, named by the statement that produced them.
fn result_grid(ui: &mut Ui, rect: Rect, state: &State) -> grid::Event {
    // Plans replace stale rows and preserve the engine's own formatting.
    if let Some(plan) = state
        .plan
        .as_ref()
        .filter(|_| state.visible_watch().is_none())
    {
        let header = if plan.measured {
            "measured operation"
        } else {
            "planned operation"
        };
        return grid::show(
            ui,
            rect,
            &[Column::flex(header, Align::Left)],
            plan.lines.len(),
            |i| Row::new(Evidence::NotAttestable, vec![Cell::new(&plan.lines[i])]),
            state.scroll(),
            &state.palette,
        );
    }
    let Some(result) = state.query_rows() else {
        return grid::Event::default();
    };
    sql_rows(ui, rect, state, result)
}

/// Query and table views use the same bounded row renderer, including vector strips.
pub(super) fn sql_rows(
    ui: &mut Ui,
    rect: Rect,
    state: &State,
    result: &citadel_sql::QueryResult,
) -> grid::Event {
    let columns = result_columns(result);
    grid::show(
        ui,
        rect,
        &columns,
        result.rows.len(),
        |i| {
            Row::new(
                Evidence::NotAttestable,
                result.rows[i]
                    .iter()
                    .map(|value| cell(value, &state.palette))
                    .collect(),
            )
        },
        state.scroll(),
        &state.palette,
    )
}

/// Sample a bounded prefix so alignment stays stable while scrolling. Leave
/// room for names and long text beside short integer fields.
fn result_columns(result: &citadel_sql::QueryResult) -> Vec<Column> {
    use citadel_sql::Value;
    let mut columns: Vec<_> = result
        .columns
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let mut numeric = false;
            // The compact width fits nine digits including a sign.
            let mut compact = name.chars().take(11).count() <= 10;
            for row in result.rows.iter().take(24) {
                match row.get(i) {
                    Some(Value::Integer(n)) => {
                        numeric = true;
                        compact &= (-99_999_999..=999_999_999).contains(n);
                    }
                    Some(Value::Real(_)) => {
                        numeric = true;
                        compact = false;
                    }
                    Some(Value::Null) | None => {}
                    _ => return Column::flex(name, Align::Left),
                }
            }
            if numeric && compact {
                Column::fixed(name, 106., Align::Right)
            } else {
                Column::flex(name, if numeric { Align::Right } else { Align::Left })
            }
        })
        .collect();
    if columns.iter().all(|c| c.width.is_some()) {
        for column in &mut columns {
            column.width = None;
        }
    }
    columns
}

fn cell(value: &citadel_sql::Value, p: &Palette) -> Cell {
    use citadel_sql::Value;
    if let Value::Vector(values) = value {
        return Cell::vector(summarise(values), values.clone());
    }
    let rendered = crate::engine::value::cell(value);
    let text = if rendered.elided.is_some() {
        rendered.display()
    } else {
        rendered.text
    };
    match value {
        Value::Null => Cell::tinted(text, p.text4),
        Value::Boolean(_) => Cell::tinted(text, p.syntax_keyword),
        Value::Integer(_) | Value::Real(_) => Cell::tinted(text, p.syntax_number),
        _ => Cell::new(text),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::QueryRequest;

    #[test]
    fn sql_results_make_room_for_text_without_treating_nulls_as_numbers() {
        use citadel_sql::{QueryResult, Value::*};
        let result = QueryResult {
            columns: ["id", "source", "amount", "blank"]
                .map(str::to_owned)
                .to_vec(),
            rows: vec![
                vec![Null, Integer(1), Real(0.5), Null],
                vec![Integer(7), Text("ash".into()), Integer(2), Null],
            ],
        };
        for p in [Palette::DARK, Palette::LIGHT] {
            assert_eq!(cell(&Null, &p).colour, Some(p.text4));
            assert_eq!(cell(&Boolean(true), &p).colour, Some(p.syntax_keyword));
            assert_eq!(cell(&Integer(7), &p).colour, Some(p.syntax_number));
            assert_eq!(cell(&Text("7".into()), &p).colour, None);
        }
        let cols = result_columns(&result);
        assert!(cols[0].align == Align::Right && cols[0].width.is_some());
        assert!(cols[1].align == Align::Left && cols[1].width.is_none());
        assert!(cols[2].align == Align::Right && cols[2].width.is_none());
        assert!(cols[3].align == Align::Left && cols[3].width.is_none());
        let numeric = QueryResult {
            columns: vec!["id".into()],
            rows: vec![vec![Integer(7)]],
        };
        assert!(result_columns(&numeric)[0].width.is_none());
    }

    fn request(sql: &str, query_revision: u64) -> QueryRequest {
        QueryRequest {
            execution: 1,
            vault_revision: 0,
            query_revision,
            sql: sql.to_owned(),
        }
    }

    #[test]
    fn format_notice_does_not_hide_that_existing_rows_are_stale() {
        let state = State {
            query: "-- comment\nSELECT 2".into(),
            query_revision: 2,
            query_notice: Some(EditorNotice::Unchanged(
                "Format skipped: comments and hints must be preserved exactly".into(),
            )),
            result: QueryState::Done {
                request: request("SELECT 1", 1),
                run: Box::new(crate::engine::Run::default()),
            },
            ..State::default()
        };

        let summary = summary(&state);
        assert!(summary.headline.starts_with("Stale · Query unchanged"));
        let note = summary.note.expect("stale format notice");
        assert!(note.contains("editor changed"));
        assert!(note.contains("comments and hints"));
    }

    #[test]
    fn measured_plan_does_not_hide_a_failed_post_write_refresh() {
        let request = request("UPDATE documents SET title = 'changed'", 0);
        let state = State {
            query: request.sql.clone(),
            plan: Some(crate::engine::QueryPlan {
                lines: vec!["UPDATE documents rows=1 (actual time=0.1ms)".to_owned()],
                measured: true,
            }),
            plan_request: Some(request.clone()),
            result: QueryState::Done {
                request,
                run: Box::new(crate::engine::Run {
                    statements: Vec::new(),
                    failed: Some(crate::engine::StudioError::new(
                        crate::engine::Kind::Io,
                        "refresh failed",
                    )),
                    storage_changed: true,
                }),
            },
            ..State::default()
        };

        let summary = summary(&state);
        assert!(summary.failed);
        assert!(summary.headline.starts_with("Measured execution"));
        assert!(summary.note.is_some_and(
            |note| note.contains("could not refresh") && note.contains("refresh failed")
        ));
    }

    #[test]
    fn retained_rows_are_reported_against_the_exact_engine_total() {
        let state = State {
            query: "SELECT n".into(),
            result: QueryState::Done {
                request: request("SELECT n", 0),
                run: Box::new(crate::engine::Run {
                    statements: vec![crate::engine::Statement::Rows(
                        crate::engine::session::RowSet {
                            result: citadel_sql::QueryResult {
                                columns: vec!["n".into()],
                                rows: vec![
                                    vec![citadel_sql::Value::Integer(1)],
                                    vec![citadel_sql::Value::Integer(2)],
                                ],
                            },
                            total_rows: 2_505,
                        },
                    )],
                    failed: None,
                    storage_changed: false,
                }),
            },
            ..State::default()
        };

        assert_eq!(summary(&state).headline, "showing 2 of 2,505 rows");
    }
}
