//! Table browser; SQL rows carry no per-atom evidence rail.

use super::super::*;
use crate::fonts::role;
use crate::grid::{self, Align, Cell, Column, Row};
use crate::state::{Action, State};
use crate::theme::{metrics, Evidence};
use crate::widgets as w;
use egui::{Pos2, Rect, Ui, Vec2};

pub(super) fn table_pane(
    ui: &mut Ui,
    centre: Rect,
    state: &State,
    name: &str,
    out: &mut Vec<Action>,
) {
    let p = &state.palette;
    let vault = state.vault();
    let Some(table) = vault.tables.iter().find(|t| t.name == name) else {
        return;
    };

    let bar = Rect::from_min_size(
        centre.left_top(),
        Vec2::new(centre.width(), metrics::TOOLBAR_H),
    );
    paint_toolbar(ui.painter(), bar, p);
    let mut tx = bar.left() + 12.0;
    let title = w::elide_galley(
        ui.painter(),
        name,
        role::chrome(),
        (bar.width() - 150.0).max(0.0),
        p.text1,
    );
    let title_w = title.size().x;
    ui.painter().galley(
        Pos2::new(tx, bar.center().y - title.size().y * 0.5),
        title,
        p.text1,
    );
    tx += title_w + 10.0;
    w::chip(
        ui.painter(),
        Pos2::new(tx, bar.center().y),
        &format!("{} rows", w::thousands(table.rows)),
        p,
        p.text3,
        None,
        bar.right() - 12.0 - tx,
    );

    let action = Rect::from_min_size(
        Pos2::new(centre.left(), centre.bottom() - 30.0),
        Vec2::new(centre.width(), 30.0),
    );
    let body = Rect::from_min_max(
        Pos2::new(centre.left(), bar.bottom()),
        Pos2::new(centre.right(), action.top()),
    );

    let (event, browse) = browsed(ui, body, state, name);
    report_grid(event, out);
    w::fill(ui.painter(), action, p.ground3);
    w::hairline_top(ui.painter(), action, p.hairline);
    // Evidence guidance applies only to displayed data rows.
    // Count only data rows, not synthetic failure rows.
    let counted = match browse {
        Browse::Reading => "reading...".to_owned(),
        Browse::Failed => format!("{} rows, none read", w::thousands(table.rows)),
        // Distinguish rows read under the browse limit from the table total.
        Browse::Rows(n) => format!(
            "showing {} of {}",
            w::thousands(n as u64),
            w::thousands(table.rows)
        ),
    };
    let count_w = ui
        .painter()
        .layout_no_wrap(counted.clone(), role::meta_mono(), p.text3)
        .size()
        .x;
    w::text_right(
        ui.painter(),
        Pos2::new(action.right() - 12.0, action.center().y),
        &counted,
        role::meta_mono(),
        p.text3,
    );
    if matches!(browse, Browse::Rows(_)) {
        let guidance = "SQL rows have no per-row attestation.";
        let room = action.width() - count_w - 44.0;
        if room > 80.0 {
            let galley = w::elide_galley(ui.painter(), guidance, role::meta(), room, p.text4);
            ui.painter().galley(
                Pos2::new(
                    action.left() + 12.0,
                    action.center().y - galley.size().y * 0.5,
                ),
                galley,
                p.text4,
            );
        }
    }
}

/// Semantic grid state used by the footer.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Browse {
    Reading,
    /// The grid holds one synthetic row carrying the engine's message, not data.
    Failed,
    Rows(usize),
}

fn browsed(ui: &mut Ui, body: Rect, state: &State, name: &str) -> (grid::Event, Browse) {
    let Some(browsed) = state.browse.as_ref().filter(|b| b.table == name) else {
        return (grid::Event::default(), Browse::Reading);
    };
    match &browsed.rows {
        Ok(result) => (
            query::sql_rows(ui, body, state, result),
            Browse::Rows(result.rows.len()),
        ),
        Err(error) => {
            // An error must remain distinguishable from an empty table.
            let columns = [Column::flex(error.kind.headline(), Align::Left)];
            let event = grid::show(
                ui,
                body,
                &columns,
                1,
                |_| Row::new(Evidence::NotAttestable, vec![Cell::new(&error.detail)]),
                state.scroll(),
                &state.palette,
            );
            (event, Browse::Failed)
        }
    }
}
