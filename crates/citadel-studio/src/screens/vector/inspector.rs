//! The inspector uses raw stored values. Never infer an object ID from a dot.
use super::{format_tick, sample_evidence_label, sample_evidence_scope, tools};
use crate::fonts::role;
use crate::model::{ComponentRange, VectorColumn};
use crate::state::{Action, Doc, State};
use crate::theme::{Evidence, Palette};
use crate::ui::{self, Btn, ButtonKind};
use crate::widgets as w;
use egui::{pos2, vec2, Rect, RichText, Ui};

pub(super) fn point_name(column: &VectorColumn, i: usize) -> String {
    match column
        .raw
        .get(i)
        .and_then(|r| r.key)
        .zip(column.key_column.as_ref())
    {
        Some((key, name)) => format!("{name} = {key}"),
        None => format!("Sample point {}", i + 1),
    }
}

pub(crate) fn show(ui: &mut Ui, insp: Rect, state: &State, out: &mut Vec<Action>) {
    let Some(column) = state.vector() else {
        return;
    };
    let p = &state.palette;
    let point = state.selected_point.filter(|&i| i < column.points.len());
    let heading = point.map_or_else(|| "Vector sample".to_owned(), |i| point_name(column, i));
    let top = Rect::from_min_size(insp.min, vec2(insp.width(), 56.));
    let title = w::elide_galley(
        ui.painter(),
        &heading,
        role::display(18.),
        top.width() - 78.,
        p.text1,
    );
    ui.painter().galley(
        top.left_center() + vec2(21., -title.size().y / 2.),
        title,
        p.text1,
    );
    w::semantic_status(
        ui,
        top.shrink2(vec2(34., 0.)),
        "selected-vector",
        &heading,
        false,
    );
    if let Some(row) = point.and_then(|i| column.raw.get(i)) {
        ui::copy(
            ui,
            Rect::from_center_size(top.right_center() - vec2(32., 0.), vec2(34., 34.)),
            "copy-components",
            "Copy stored component values",
            || format!("{}\t{}", row.xy[0], row.xy[1]),
            p,
        );
    }
    w::hairline_bottom(ui.painter(), top, p.hairline);

    let area = Rect::from_min_max(top.left_bottom() + vec2(20., 0.), insp.max - vec2(14., 8.));
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(area));
    child.set_clip_rect(area);
    let scroll = (
        "component-inspector",
        state.vault_revision,
        state.active_doc(),
        column.axes,
        point.is_some(),
    );
    egui::ScrollArea::vertical()
        .id_salt(scroll)
        .auto_shrink([false, false])
        .show(&mut child, |ui| {
            ui.set_width(area.width() - 6.);
            content(ui, column, point, state, out);
        });
}

fn content(
    ui: &mut Ui,
    column: &VectorColumn,
    point: Option<usize>,
    state: &State,
    out: &mut Vec<Action>,
) {
    let p = &state.palette;
    ui.add_space(17.);
    ui.label(
        RichText::new(column.qualified())
            .font(role::section())
            .color(p.text1),
    );
    ui.label(
        RichText::new(format!(
            "{} vectors  ·  {} dimensions",
            w::thousands(column.points.len() as u64),
            column.dim
        ))
        .font(role::body())
        .color(p.text3),
    );
    if !column.raw.is_empty() {
        for (axis, name) in ["X", "Y"].iter().enumerate() {
            ui.add_space(18.);
            histogram(
                ui,
                &column.ranges[axis],
                &format!("{name}   ·   Component {}", column.axes[axis]),
                point
                    .and_then(|i| column.raw.get(i))
                    .map(|row| row.xy[axis]),
                p,
            );
        }
    }
    ui.add_space(17.);
    let (_, rule) = ui.allocate_space(vec2(ui.available_width(), 10.));
    w::hairline_top(ui.painter(), rule, p.hairline_quiet);
    if let Some(i) = point {
        if column.raw.get(i).is_some_and(|r| r.key.is_some()) {
            let help = format!(
                "Compare all {} components by cosine distance. Review the SQL before running it.",
                column.dim
            );
            ui.label(RichText::new(help).font(role::body()).color(p.text2));
            ui.add_space(8.);
            let (_, r) = ui.allocate_space(vec2(ui.available_width(), 38.));
            tools::similar(ui, r, state, out);
            ui.add_space(8.);
        }
        let evidence = column.points[i].evidence;
        if evidence != Evidence::NotAttestable {
            ui.label(
                RichText::new(sample_evidence_label(evidence))
                    .font(role::section())
                    .color(evidence.colour(p).unwrap_or(p.text2)),
            );
            ui.label(
                RichText::new(sample_evidence_scope(evidence))
                    .font(role::body())
                    .color(p.text3),
            );
        }
    } else if !column.points.is_empty() {
        let help = if state.vector_density {
            "Hover for the exact count. Click a group to zoom in or a single vector to inspect it."
        } else {
            "Select a point to see its stored values. The plot shows two components."
        };
        ui.label(RichText::new(help).font(role::body()).color(p.text2));
        ui.add_space(10.);
    }
    let (_, r) = ui.allocate_space(vec2(ui.available_width(), 36.));
    if ui::button(
        ui,
        r,
        Btn::new("Open source table", ButtonKind::Outlined),
        p,
    )
    .clicked()
    {
        out.push(Action::OpenDoc(Doc::Table(column.table.clone())));
    }
    ui.add_space(14.);
}

fn histogram(ui: &mut Ui, range: &ComponentRange, name: &str, selected: Option<f32>, p: &Palette) {
    let (_, rect) = ui.allocate_space(vec2(ui.available_width(), 97.));
    let title = rect.left_top() + vec2(0., 10.);
    w::text_left(ui.painter(), title, name, role::section(), p.text1);
    if let Some(v) = selected {
        w::text_right(
            ui.painter(),
            pos2(rect.right(), title.y),
            &format_tick(v.into()),
            role::cell(),
            p.accent,
        );
    }
    let peak = range.bins.iter().max().copied().unwrap_or(1).max(1) as f32;
    let width = rect.width() / range.bins.len() as f32;
    let base = rect.bottom() - 24.;
    let highlight = selected.map(|v| range.bin(v));
    for (i, &n) in range.bins.iter().enumerate() {
        let x = rect.left() + i as f32 * width;
        let height = if n == 0 {
            1.
        } else {
            (43. * n as f32 / peak).max(2.)
        };
        let ink = if highlight == Some(i) {
            p.accent
        } else if n == 0 {
            p.hairline
        } else {
            Palette::tint(p.accent, 100)
        };
        ui.painter().rect_filled(
            Rect::from_min_size(pos2(x, base - height), vec2((width - 2.).max(1.), height)),
            2.,
            ink,
        );
    }
    let (min, max) = (
        format_tick(range.low.into()),
        format_tick(range.high.into()),
    );
    w::text_left(
        ui.painter(),
        pos2(rect.left(), base + 15.),
        &min,
        role::meta(),
        p.text3,
    );
    w::text_right(
        ui.painter(),
        pos2(rect.right(), base + 15.),
        &max,
        role::meta(),
        p.text3,
    );
    let mut caption = format!("{name} from {} to {}", range.low, range.high);
    if let Some(value) = selected {
        caption.push_str(&format!(", selected {value}"));
    }
    w::semantic_status(ui, rect, name, &caption, false);
    ui.interact(rect, ui.next_auto_id(), egui::Sense::hover())
        .on_hover_text(caption);
}
