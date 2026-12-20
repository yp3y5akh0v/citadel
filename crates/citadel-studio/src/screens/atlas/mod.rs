//! Atlas file explorer. The canvas and the searchable list share one selection.

mod network;

use super::{art, band, Shell};
use crate::atlas::{Explore, Filter, Intent, View};
use crate::fonts::role;
use crate::glyph::Glyph;
use crate::state::{Action, State};
use crate::theme::{radius, Palette};
use crate::ui::{self, Btn, ButtonKind};
use crate::widgets as w;
use egui::{pos2, vec2, Align, Align2, Frame, Id, Margin, Pos2, Rect, Sense, TextEdit, Ui};

pub fn atlas(ui: &mut Ui, full: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let shell = Shell::new(full);
    w::fill(ui.painter(), full, p.ground1);
    band(ui, shell.band, state, out);
    let rect = Rect::from_min_max(shell.band.left_bottom(), shell.status.right_top());
    let toolbar = Rect::from_min_size(rect.min, vec2(rect.width(), 56.));
    w::hairline_bottom(ui.painter(), toolbar, p.hairline);
    let centre = toolbar.center().y;
    let back = Rect::from_min_size(pos2(rect.left() + 14., centre - 16.), vec2(100., 32.));
    if ui::button(
        ui,
        back,
        Btn::new("Close Atlas", ButtonKind::Outlined).tip("Return to the previous screen  ·  Esc"),
        p,
    )
    .clicked()
    {
        out.push(Action::CloseAtlas);
    }
    let available = Rect::from_min_max(toolbar.left_bottom(), rect.max);
    let title = match &state.atlas {
        View::Open(view) => view.graph.title.as_str(),
        View::Loading(file) => file.as_str(),
        _ => "Atlas",
    };
    let open = Rect::from_min_size(pos2(rect.right() - 130., centre - 16.), vec2(114., 32.));
    if state.can_open_atlas()
        && toolbar.width() > 400.
        && ui::button(ui, open, Btn::new("Open file…", ButtonKind::Ghost), p).clicked()
    {
        out.push(Action::ChooseAtlas);
    }
    if toolbar.width() > 400. {
        Glyph::Atlas.paint(
            ui.painter(),
            pos2(back.right() + 30., centre),
            23.,
            p.accent,
        );
        label(
            ui,
            Rect::from_min_max(
                pos2(back.right() + 52., toolbar.top()),
                pos2(open.left() - 10., toolbar.bottom()),
            ),
            title,
            role::display(19.),
            p.text1,
        );
    }
    if let View::Open(view) = &state.atlas {
        let graph = &view.graph;
        let count = format!("{} nodes", w::thousands(graph.nodes.len() as u64));
        let links = format!("{} links", w::thousands(graph.edges as u64));
        let external = if graph.external > 0 {
            format!("{} outside this file", w::thousands(graph.external as u64))
        } else {
            String::new()
        };
        let mut left = vec![graph.source.label(), &count, &links];
        if !external.is_empty() {
            left.push(&external);
        }
        w::status_bar(ui, shell.status, p, &left, &["Read only"]);
        let side = Rect::from_min_size(
            available.min,
            vec2(
                (available.width() * 0.22).clamp(236., 340.),
                available.height(),
            ),
        );
        sidebar(ui, side, state, view, out);
        let main = Rect::from_min_max(side.right_top(), available.max);
        if main.width() > 260. && main.height() > 180. {
            network::show(ui, main, view, p, out);
        }
    } else {
        art::garden(ui.painter(), available, p, art::Garden::Entry);
        let (heading, message, alert) = match &state.atlas {
            View::Failed(reason) => ("Couldn’t open this graph", reason.as_str(), true),
            _ => (
                "Opening Atlas…",
                "Reading the local graph and indexing connections.",
                false,
            ),
        };
        let c = available.center();
        Glyph::Atlas.paint(
            ui.painter(),
            c - vec2(0., 66.),
            38.,
            if alert { p.tampered } else { p.accent },
        );
        ui.painter().text(
            c - vec2(0., 12.),
            Align2::CENTER_CENTER,
            heading,
            role::headline(),
            p.text1,
        );
        let msg = ui.painter().layout(
            message.into(),
            role::body(),
            p.text2,
            (available.width() - 40.).clamp(100., 510.),
        );
        let r = Rect::from_min_size(pos2(c.x - msg.size().x * 0.5, c.y + 18.), msg.size());
        ui.painter().galley(r.min, msg, p.text2);
        w::semantic_status(ui, r, "atlas-progress", message, alert);
    }
}

fn label(ui: &Ui, r: Rect, text: &str, font: egui::FontId, color: egui::Color32) {
    let line = w::elide_galley(ui.painter(), text, font, r.width().max(0.), color);
    ui.painter().galley(
        pos2(r.left(), r.center().y - line.size().y * 0.5),
        line,
        color,
    );
}

fn sidebar(ui: &mut Ui, rect: Rect, state: &State, view: &Explore, out: &mut Vec<Action>) {
    let p = &state.palette;
    w::fill(ui.painter(), rect, p.ground2);
    w::hairline_right(ui.painter(), rect, p.hairline);
    let inner = rect.shrink(14.);
    let search = Rect::from_min_size(inner.min, vec2(inner.width(), 38.));
    let id = Id::new(("atlas-search", state.atlas_revision));
    w::surface(
        ui.painter(),
        search,
        p.ground1,
        Some(p.hairline_strong),
        radius::CONTROL,
    );
    Glyph::Search.paint(
        ui.painter(),
        pos2(search.left() + 18., search.center().y),
        17.,
        p.text3,
    );
    let mut query = view.search.clone();
    let field = Rect::from_min_max(search.min + vec2(33., 0.), search.max - vec2(8., 0.));
    let response = ui.put(
        field,
        TextEdit::singleline(&mut query)
            .id(id)
            .hint_text(
                egui::RichText::new("Find a node")
                    .font(role::chrome())
                    .color(p.text4),
            )
            .char_limit(256)
            .font(role::chrome())
            .text_color(p.text1)
            .frame(Frame::NONE)
            .margin(Margin::ZERO)
            .min_size(field.size())
            .vertical_align(Align::Center),
    );
    response.ctx.accesskit_node_builder(id, |n| {
        n.set_role(egui::accesskit::Role::SearchInput);
        n.set_label("Find an Atlas node");
    });
    if !state.palette_open
        && !state.about_open
        && ui.input(|i| i.modifiers.command && i.key_pressed(egui::Key::F))
    {
        response.request_focus();
    }
    if response.has_focus() {
        ui::focus_ring(ui, search, p, radius::CONTROL);
    }
    if query != view.search {
        out.push(Action::Explore(Intent::Search(query)));
    } else if response.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
        if let Some(&n) = view.matches.first() {
            out.push(Action::Explore(Intent::Focus(n)));
        }
    }

    let choices = [
        (Filter::All, "All"),
        (Filter::Incoming, "Incoming"),
        (Filter::Outgoing, "Outgoing"),
    ];
    let mut x = inner.left();
    for (filter, text) in choices {
        let width = if filter == Filter::All {
            43.
        } else {
            (inner.width() - 49.) / 2.
        };
        let r = Rect::from_min_size(pos2(x, search.bottom() + 12.), vec2(width, 28.));
        let btn = Btn::new(text, ButtonKind::Ghost).toggled(view.filter == filter);
        if ui::button(ui, r, btn, p).clicked() {
            out.push(Action::Explore(Intent::Filter(filter)));
        }
        x += width + 3.;
    }
    let count = format!("{} matches", w::thousands(view.matches.len() as u64));
    w::text_left(
        ui.painter(),
        pos2(inner.left() + 4., search.bottom() + 63.),
        &count,
        role::meta(),
        p.text3,
    );
    let area = Rect::from_min_max(
        pos2(rect.left() + 6., search.bottom() + 80.),
        rect.max - vec2(6., 8.),
    );
    if !area.is_positive() {
        return;
    }
    if view.matches.is_empty() {
        w::text_left(
            ui.painter(),
            area.min + vec2(14., 18.),
            "No matching nodes",
            role::body(),
            p.text3,
        );
        return;
    }
    let mut list = ui.new_child(egui::UiBuilder::new().max_rect(area));
    list.set_clip_rect(area);
    let key = Id::new(("atlas-list", state.atlas_revision));
    let filter_id = Id::new((
        view.filter as u8,
        &view.search,
        if view.filter == Filter::All {
            0
        } else {
            view.current
        },
    ));
    let changed = list.data_mut(|d| {
        let reset = d.get_temp::<Id>(key) != Some(filter_id);
        d.insert_temp(key, filter_id);
        reset
    });
    let mut scroll = egui::ScrollArea::vertical()
        .id_salt(key)
        .auto_shrink([false, false]);
    if changed {
        scroll = scroll.vertical_scroll_offset(0.);
    }
    scroll.show_rows(&mut list, 51., view.matches.len(), |ui, range| {
        for row in range {
            let i = view.matches[row];
            let node = &view.graph.nodes[i];
            let (_, rect) = ui.allocate_space(vec2(ui.available_width(), 51.));
            let active = i == view.current;
            let response = ui.interact(rect, Id::new(("atlas-result", i)), Sense::click());
            let name = format!(
                "{}, {} incoming, {} outgoing",
                node.name,
                node.incoming.len(),
                node.outgoing.len()
            );
            response.widget_info(|| {
                egui::WidgetInfo::selected(egui::WidgetType::SelectableLabel, true, active, &name)
            });
            if active || response.hovered() {
                ui.painter().rect_filled(
                    rect.shrink(1.),
                    8.,
                    if active { p.select } else { p.wash(14) },
                );
            }
            let inset = rect.shrink2(vec2(12., 0.));
            label(
                ui,
                inset.translate(vec2(0., -9.)),
                node.short_name(),
                role::chrome_strong(),
                if active { p.accent } else { p.text1 },
            );
            let hint = if !node.scope.is_empty() {
                &node.scope
            } else {
                &node.origin
            };
            let hint = if hint.is_empty() {
                format!("{} in  ·  {} out", node.incoming.len(), node.outgoing.len())
            } else {
                hint.clone()
            };
            label(
                ui,
                inset.translate(vec2(0., 10.)),
                &hint,
                role::meta(),
                p.text3,
            );
            if response.has_focus() {
                ui::focus_ring(ui, rect, p, radius::PILL);
            }
            if response.on_hover_text(&node.name).clicked() {
                out.push(Action::Explore(Intent::Focus(i)));
            }
        }
    });
}
