//! Inspect the translation before creating empty tables. The source is read-only.

use super::{band, entry, query, report_grid, Shell};
use crate::fonts::role;
use crate::grid::{self, Align, Cell, Column, Row};
use crate::plan;
use crate::sqlite::SourceTable;
use crate::state::{Action, ImportProgress, Source, State};
use crate::theme::{Evidence, Palette};
use crate::ui::{self, Btn, ButtonKind};
use crate::widgets as w;
use egui::{pos2, vec2, Rect, RichText, Ui};

pub fn import(ui: &mut Ui, full: Rect, state: &State, out: &mut Vec<Action>) {
    let tables = state.source.tables();
    if tables.is_empty() {
        choose(ui, full, state, out);
        return;
    }
    let p = &state.palette;
    let shell = Shell::new(full);
    w::fill(ui.painter(), full, p.ground1);
    band(ui, shell.band, state, out);
    let body = Rect::from_min_max(shell.band.left_bottom(), full.max);
    let compact = body.width() < 700. || body.height() < 330.;
    let header_h = if compact { 48. } else { 108. };
    let footer_h = if compact { 54. } else { 88. };
    if body.height() <= header_h + footer_h || body.width() < 250. {
        return;
    }
    let header = Rect::from_min_size(body.min, vec2(body.width(), header_h));
    let footer = Rect::from_min_max(pos2(body.left(), body.bottom() - footer_h), body.max);
    let content = Rect::from_min_max(header.left_bottom(), footer.right_top());
    let mut page = ui.new_child(egui::UiBuilder::new().max_rect(body));
    page.set_clip_rect(body);
    let ui = &mut page;
    heading(ui, header, state, compact, out);
    if compact {
        source_grid(ui, content, tables, state, out);
    } else {
        let split = content.left() + (body.width() * 0.36).clamp(322., 482.);
        let list = Rect::from_min_max(content.min, pos2(split, content.bottom()));
        let detail = Rect::from_min_max(list.right_top(), content.max);
        source_grid(ui, list, tables, state, out);
        if let Some(table) = tables.get(state.import_row) {
            preview(ui, detail, table, state);
        }
    }
    actions(ui, footer, state, compact, out);
}

fn choose(ui: &mut Ui, full: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let reading = matches!(state.source, Source::Reading { .. });
    let problem = match &state.source {
        Source::Failed { error, .. } => Some(error.message().to_owned()),
        Source::Read { .. } => Some("No user tables found. Choose another SQLite file.".to_owned()),
        _ => None,
    };
    let file = state
        .source
        .path()
        .and_then(|p| p.file_name())
        .map(|s| s.to_string_lossy());
    let detail = if reading {
        format!("Reading {}…", file.as_deref().unwrap_or("SQLite schema"))
    } else {
        "Preview table definitions".to_owned()
    };
    let how = if state.vault.is_some() {
        "Review the SQL before creating empty tables in the open vault."
    } else {
        "Copy the SQL here, or open a vault first to create empty tables."
    };
    let text = format!(
        "Studio reads column types, primary keys and row counts. Your data stays in the SQLite file. {how}"
    );
    let width = if full.width() >= 570. {
        476.
    } else {
        (full.width() - 66.).max(100.)
    };
    let note = ui
        .painter()
        .layout(text.clone(), role::body(), p.text2, width);
    entry::Form {
        id: "sqlite-picker",
        heading: "Import SQLite schema",
        primary: if reading {
            "Reading…"
        } else {
            "Choose SQLite file"
        },
        submit: Action::ChooseImportSource,
        cancel: Action::CancelImport,
        blocker: reading.then_some("Waiting for SQLite"),
        progress: "Reading…",
        problem,
        height: note.size().y + 64.,
    }
    .show(ui, full, state, out, |ui, r, _| {
        let offset = if reading {
            ui.put(
                Rect::from_min_size(r.min, vec2(22., 22.)),
                egui::Spinner::new().color(p.accent),
            );
            34.
        } else {
            0.
        };
        let title = w::elide_galley(
            ui.painter(),
            &detail,
            role::section(),
            r.width() - offset,
            p.text1,
        );
        ui.painter()
            .galley(r.min + vec2(offset, 3.), title, p.text1);
        ui.painter().galley(r.min + vec2(0., 34.), note, p.text2);
        w::semantic_status(ui, r, "sqlite-source", &format!("{detail}. {text}"), false);
    });
}

fn heading(ui: &mut Ui, r: Rect, state: &State, compact: bool, out: &mut Vec<Action>) {
    let p = &state.palette;
    let left = r.left() + if compact { 12. } else { 26. };
    let y = if compact { r.center().y } else { r.top() + 36. };
    let name = state
        .source
        .path()
        .and_then(|p| p.file_name())
        .map(|s| s.to_string_lossy())
        .unwrap_or_default();
    let title = if compact {
        name.to_string()
    } else {
        format!("Schema preview   ·   {name}")
    };
    let choose = Rect::from_center_size(pos2(r.right() - 92., y), vec2(144., 36.));
    let fitted = w::elide_galley(
        ui.painter(),
        &title,
        role::display(if compact { 17. } else { 25. }),
        choose.left() - left - 12.,
        p.text1,
    );
    ui.painter()
        .galley(pos2(left, y - fitted.size().y / 2.), fitted, p.text1);
    let mut change = Btn::new("Change file", ButtonKind::Outlined);
    if state.import_progress.busy() {
        change = change.unavailable("Wait for the import to finish");
    }
    if ui::button(ui, choose, change, p).clicked() {
        out.push(Action::ChooseImportSource);
    }
    let title_r = Rect::from_min_max(r.min, pos2(choose.left(), r.bottom()));
    if let Some(path) = state.source.path() {
        let path = path.display().to_string();
        w::semantic_status(ui, title_r, "sqlite-source-name", &path, false);
        ui.interact(title_r, ui.next_auto_id(), egui::Sense::hover())
            .on_hover_text(path);
    }
    if !compact {
        let subtitle="Tables and primary keys only. Rows, indexes, defaults and other constraints stay in SQLite.";
        w::text_left(
            ui.painter(),
            pos2(left, r.bottom() - 31.),
            subtitle,
            role::body(),
            p.text2,
        );
        w::semantic_status(ui, r, "sqlite-preview", subtitle, false);
    }
    w::hairline_bottom(ui.painter(), r, p.hairline);
}

fn source_grid(
    ui: &mut Ui,
    body: Rect,
    tables: &[SourceTable],
    state: &State,
    out: &mut Vec<Action>,
) {
    let p = &state.palette;
    let columns = [
        Column::flex("Table", Align::Left),
        Column::fixed("Rows", 96., Align::Right),
        Column::fixed("Columns", 96., Align::Right),
    ];
    let event = grid::show(
        ui,
        body,
        &columns,
        tables.len(),
        |i| {
            let t = &tables[i];
            let missing = !t.columns.iter().any(|c| c.key_position > 0);
            Row::new(
                Evidence::NotAttestable,
                vec![
                    Cell::tinted(&t.name, if missing { p.missing } else { p.text1 }),
                    Cell::new(w::thousands(t.rows)),
                    Cell::new(t.columns.len().to_string()),
                ],
            )
            .tooltip(if missing {
                format!("{} needs a primary key", t.name)
            } else {
                t.name.clone()
            })
        },
        state.scroll(),
        p,
    );
    report_grid(event, out);
}

fn preview(ui: &mut Ui, rect: Rect, table: &SourceTable, state: &State) {
    let p = &state.palette;
    w::fill(ui.painter(), rect, p.ground2);
    let header = Rect::from_min_size(rect.min, vec2(rect.width(), 56.));
    let title = w::elide_galley(
        ui.painter(),
        &table.name,
        role::display(20.),
        rect.width() - 100.,
        p.text1,
    );
    ui.painter().galley(
        header.left_center() + vec2(22., -title.size().y / 2.),
        title,
        p.text1,
    );
    let sql = plan::definition(table);
    let has_key = table.columns.iter().any(|c| c.key_position > 0);
    if has_key {
        ui::copy(
            ui,
            Rect::from_center_size(header.right_center() - vec2(38., 0.), vec2(36., 36.)),
            "copy-selected-schema",
            "Copy SQL for this table",
            || sql.clone(),
            p,
        );
    }
    let area = Rect::from_min_max(
        header.left_bottom() + vec2(22., 0.),
        rect.max - vec2(12., 12.),
    );
    if !area.is_positive() {
        return;
    }
    let mut detail = ui.new_child(egui::UiBuilder::new().max_rect(area));
    detail.set_clip_rect(area);
    egui::ScrollArea::vertical()
        .id_salt(("sqlite-definition", state.import_row))
        .show(&mut detail, |ui| {
            ui.set_width(area.width() - 12.);
            if !has_key {
                ui.label(
                    RichText::new("This table needs a primary key before it can be created.")
                        .font(role::body())
                        .color(p.missing),
                );
                ui.add_space(16.);
            }
            ui.add(
                egui::Label::new(query::highlight(&sql, p))
                    .wrap()
                    .selectable(true),
            );
            ui.add_space(22.);
            let mut header = false;
            for col in &table.columns {
                if let plan::Mapping::Approximate { citadel, .. } = plan::affinity(&col.declared) {
                    if !header {
                        let (_, line) = ui.allocate_space(vec2(ui.available_width(), 16.));
                        w::hairline_top(ui.painter(), line, p.hairline);
                        ui.label(
                            RichText::new("Review type changes")
                                .font(role::section())
                                .color(p.text1),
                        );
                        ui.add_space(5.);
                        header = true;
                    }
                    let text = format!("{}   ·   {} to {}", col.name, col.declared, citadel);
                    ui.add(
                        egui::Label::new(RichText::new(text).font(role::body()).color(p.missing))
                            .wrap(),
                    );
                }
            }
        });
}

fn status(state: &State, p: &Palette) -> (String, egui::Color32) {
    match state.import_progress {
        ImportProgress::Running => return ("Creating tables…".to_owned(), p.text2),
        ImportProgress::Cancelling => return ("Stopping table creation…".to_owned(), p.text2),
        ImportProgress::Idle => {}
    }
    if let Some(err) = &state.import_error {
        let ink = if err.kind == crate::engine::Kind::Completed {
            p.missing
        } else {
            p.tampered
        };
        return (err.to_string(), ink);
    }
    if let Some(why) = state.source.blocker() {
        return (why.to_owned(), p.missing);
    }
    let tables = state.source.tables();
    let approx = plan::approximate_columns(tables);
    let destination = state.vault.as_ref().map_or_else(
        || "Preview only".to_owned(),
        |v| format!("Destination   ·   {}", v.name),
    );
    let unit = if tables.len() == 1 { "table" } else { "tables" };
    let mut text = format!("{destination}    /    {} empty {unit}", tables.len());
    if approx > 0 {
        text.push_str(&format!(
            "    /    {approx} type {} to review",
            if approx == 1 { "change" } else { "changes" }
        ));
    }
    (text, if approx > 0 { p.missing } else { p.text2 })
}

fn actions(ui: &mut Ui, r: Rect, state: &State, compact: bool, out: &mut Vec<Action>) {
    let p = &state.palette;
    w::hairline_top(ui.painter(), r, p.hairline);
    if !compact {
        let (message, ink) = status(state, p);
        let note = Rect::from_min_max(r.min + vec2(26., 4.), pos2(r.right() - 26., r.top() + 34.));
        let text = w::elide_galley(ui.painter(), &message, role::body(), note.width(), ink);
        ui.painter()
            .galley(note.left_center() - vec2(0., text.size().y / 2.), text, ink);
        w::semantic_status(
            ui,
            note,
            "import-status",
            &message,
            state.import_error.is_some(),
        );
        ui.interact(note, ui.next_auto_id(), egui::Sense::hover())
            .on_hover_text(message);
    }
    let vault = state.vault.is_some();
    let completed = state
        .import_error
        .as_ref()
        .is_some_and(|e| e.kind == crate::engine::Kind::Completed);
    let cancel = match state.import_progress {
        ImportProgress::Idle if completed => Btn::new("Back to vault", ButtonKind::Outlined),
        ImportProgress::Idle => Btn::new("Cancel", ButtonKind::Outlined),
        ImportProgress::Running => Btn::new("Stop", ButtonKind::Outlined),
        ImportProgress::Cancelling => Btn::new("Stopping…", ButtonKind::Outlined)
            .unavailable("Waiting for the transaction to roll back"),
    };
    let mut end = r.right() - if compact { 10. } else { 26. };
    let y = r.bottom() - if compact { 27. } else { 34. };
    let mut at = |width: f32| {
        let btn = Rect::from_center_size(pos2(end - width / 2., y), vec2(width, 38.));
        end -= width + 10.;
        btn
    };
    if vault && !completed {
        let mut run = Btn::new("Create tables", ButtonKind::Primary)
            .tip("Create all listed tables in the open vault");
        if let Some(reason) = state.import_blocker() {
            run = run.unavailable(reason);
        }
        if ui::button(ui, at(150.), run, p).clicked() {
            out.push(Action::RunImport);
        }
    }
    if !vault || r.width() >= 510. {
        let mut copy = Btn::new(
            "Copy all SQL",
            if vault {
                ButtonKind::Ghost
            } else {
                ButtonKind::Primary
            },
        )
        .keyed("Copy CREATE TABLE")
        .tip("Copy all table definitions as Citadel SQL");
        if let Some(reason) = state.source.blocker() {
            copy = copy.unavailable(reason);
        }
        if ui::button(ui, at(136.), copy, p).clicked() {
            ui.ctx().copy_text(plan::statements(state.source.tables()));
        }
    }
    if ui::button(ui, at(if completed { 140. } else { 94. }), cancel, p).clicked() {
        out.push(if state.import_progress == ImportProgress::Running {
            Action::CancelImportRun
        } else {
            Action::CancelImport
        });
    }
}
