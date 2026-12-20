//! Bounded one-hop view. Large fan-outs are navigated through the virtual list.
use super::*;
use crate::atlas::{Graph, Link, Source};
use egui::{Shape, Stroke};

pub(super) fn show(ui: &mut Ui, rect: Rect, view: &Explore, p: &Palette, out: &mut Vec<Action>) {
    let top = Rect::from_min_size(rect.min, vec2(rect.width(), 52.));
    let footer_h = (rect.height() * 0.29).clamp(116., 200.);
    let footer = Rect::from_min_max(pos2(rect.left(), rect.bottom() - footer_h), rect.max);
    let board = Rect::from_min_max(top.left_bottom(), footer.right_top());
    let mut x = top.left() + 12.;
    for (name, yes, intent, width) in [
        ("Back", view.can_back, Intent::Back, 60.),
        ("Forward", view.can_forward, Intent::Forward, 76.),
    ] {
        let r = Rect::from_min_size(pos2(x, top.top() + 10.), vec2(width, 32.));
        let mut btn = Btn::new(name, ButtonKind::Ghost);
        if !yes {
            btn = btn.unavailable("No further history");
        }
        if ui::button(ui, r, btn, p).clicked() {
            out.push(Action::Explore(intent));
        }
        x += width + 4.;
    }
    let pin = Rect::from_min_size(pos2(top.right() - 118., top.top() + 9.), vec2(100., 34.));
    let title = if view.pinned.is_some() {
        "Unpin"
    } else {
        "Pin start"
    };
    let btn = Btn::new(title, ButtonKind::Outlined)
        .keyed("atlas-pin")
        .tip("Pin this node and select another to trace a path.");
    if ui::button(ui, pin, btn, p).clicked() {
        out.push(Action::Explore(Intent::Pin));
    }
    let mut limit = pin.left();
    if let Some(row) = view.graph.nodes[view.current].source_row {
        let (title, tip) = if view.graph.source == Source::Rows {
            ("Show row", "Return to a result row containing this key")
        } else {
            ("Show memory", "Return to this memory in the grid")
        };
        let reveal = Rect::from_min_size(pos2(limit - 138., pin.top()), vec2(130., pin.height()));
        if reveal.left() >= x {
            if ui::button(
                ui,
                reveal,
                Btn::new(title, ButtonKind::Outlined)
                    .keyed("atlas-show-row")
                    .tip(tip),
                p,
            )
            .clicked()
            {
                out.extend([
                    Action::CloseAtlas,
                    Action::SetGridTab(crate::state::GridTab::Data),
                    Action::SelectRow(row),
                    Action::ScrollTo(row.saturating_sub(2)),
                ]);
            }
            limit = reveal.left();
        }
    }
    if let Some(i) = view.pinned {
        label(
            ui,
            Rect::from_min_max(pos2(x + 12., top.top()), pos2(limit - 8., top.bottom())),
            &format!("From {}", view.graph.nodes[i].name),
            role::chrome_strong(),
            p.accent,
        );
    }
    if board.height() > 70. {
        draw_map(ui, board, view, p, out);
    }
    w::hairline_top(ui.painter(), footer, p.hairline);
    if let Some(i) = view.pinned {
        path(ui, footer, view, i, p, out);
    } else {
        detail(ui, footer, view, p);
    }
}

fn draw_map(ui: &mut Ui, r: Rect, v: &Explore, p: &Palette, out: &mut Vec<Action>) {
    let node = &v.graph.nodes[v.current];
    w::fill(ui.painter(), r, p.ground0);
    w::hairline_top(ui.painter(), r, p.hairline_quiet);
    let dot = p.wash(if p.is_light() { 30 } else { 23 });
    let painter = ui.painter();
    let step = (r.width() / 65.).max(22.);
    for row in 1..(r.height() / step).ceil() as usize {
        for col in 1..(r.width() / step).ceil() as usize {
            painter.circle_filled(r.min + vec2(col as f32 * step, row as f32 * step), 0.9, dot);
        }
    }
    let tight = r.height() < 310.;
    let multiline = v.graph.source == Source::Memories && !tight;
    let title_h = if tight { 34. } else { 48. };
    let middle = r.center() + vec2(0., title_h * 0.32);
    let centre = Rect::from_center_size(
        middle,
        vec2(
            (r.width() * 0.282).min(290.),
            if tight {
                60.
            } else if multiline {
                118.
            } else {
                84.
            },
        ),
    );
    let margin = (r.width() * 0.03).clamp(12., 42.);
    let width = (r.width() * 0.245).min(290.);
    let spacing = if tight {
        53.
    } else if multiline {
        104.
    } else {
        74.
    };
    let cap = (((r.height() - title_h - 8.) / spacing) as usize).clamp(1, 8);
    let h = if tight {
        44.
    } else if multiline {
        88.
    } else {
        60.
    };
    for (incoming, links, filter, x) in [
        (true, &node.incoming, Filter::Incoming, r.left() + margin),
        (
            false,
            &node.outgoing,
            Filter::Outgoing,
            r.right() - margin - width,
        ),
    ] {
        let count = links.len().min(cap);
        let direction = if incoming { "Incoming" } else { "Outgoing" };
        let heading = if count < links.len() {
            format!("{direction}  {count} of {}", links.len())
        } else {
            format!("{direction}  {}", links.len())
        };
        let heading_rect = Rect::from_center_size(
            pos2(x + width * 0.5, r.top() + title_h * 0.55),
            vec2(width, 28.),
        );
        let btn = Btn::new(&heading, ButtonKind::Ghost)
            .keyed(if incoming { "atlas-in" } else { "atlas-out" })
            .tip("Show all these links in the sidebar");
        if ui::button(ui, heading_rect, btn, p).clicked() {
            out.push(Action::Explore(Intent::Filter(filter)));
        }
        if count == 0 {
            ui.painter().text(
                pos2(x + width * 0.5, middle.y),
                Align2::CENTER_CENTER,
                "No links",
                role::meta(),
                p.text3,
            );
        }
        for (index, link) in links.iter().take(cap).enumerate() {
            let offset = (index as f32 - (count as f32 - 1.) / 2.) * spacing;
            let item =
                Rect::from_center_size(pos2(x + width / 2., middle.y + offset), vec2(width, h));
            let from = if incoming {
                item.right_center()
            } else {
                centre.right_center()
            };
            let to = if incoming {
                centre.left_center()
            } else {
                item.left_center()
            };
            let key = Id::new(("atlas-node", incoming, link.node));
            let key = if links[..index].iter().any(|other| other.node == link.node) {
                key.with(link.kind)
            } else {
                key
            };
            let response = ui.interact(item, key, Sense::click());
            let active = response.hovered() || response.has_focus();
            curve(
                ui,
                from,
                to,
                if active {
                    p.accent
                } else {
                    Palette::tint(p.accent, 110)
                },
            );
            link_tile(ui, item, &v.graph, *link, active, p);
            if response.has_focus() {
                ui::focus_ring(ui, item, p, 10);
            }
            let name = &v.graph.nodes[link.node].name;
            let hint = format!("{name}  ·  {}", link.kind);
            response.widget_info(|| {
                egui::WidgetInfo::labeled(egui::WidgetType::Button, true, hint.clone())
            });
            if response
                .on_hover_text(hint)
                .on_hover_cursor(egui::CursorIcon::PointingHand)
                .clicked()
            {
                out.push(Action::Explore(Intent::Focus(link.node)));
            }
        }
    }
    let paint = ui.painter();
    paint.rect_filled(centre.expand(5.), 16., Palette::tint(p.accent, 22));
    paint.rect_filled(centre, 12., p.accent_solid);
    let base = centre.shrink2(vec2(14., 0.));
    if multiline {
        caption(
            ui,
            base,
            node.short_name(),
            role::display(17.),
            3,
            p.on_accent,
        );
    } else {
        label(
            ui,
            base.translate(vec2(0., -11.)),
            node.short_name(),
            role::display(17.),
            p.on_accent,
        );
    }
    let summary = format!(
        "{} in   ·   {} out",
        node.incoming.len(),
        node.outgoing.len()
    );
    label(
        ui,
        base.translate(vec2(0., if multiline { 36. } else { 12. })),
        &summary,
        role::meta(),
        p.on_accent,
    );
    w::semantic_status(ui, centre, "current_node", &node.name, false);
}

/// Keep previews readable without letting a long memory enlarge the graph.
fn caption(ui: &Ui, area: Rect, text: &str, font: egui::FontId, rows: usize, color: egui::Color32) {
    let mut job =
        egui::text::LayoutJob::simple(w::preview(text), font, color, area.width().max(1.));
    job.wrap.max_rows = rows;
    job.wrap.overflow_character = Some('…');
    let galley = ui.painter().layout_job(job);
    ui.painter().with_clip_rect(area).galley(
        pos2(area.left(), area.center().y - 12. - galley.size().y / 2.),
        galley,
        color,
    );
}

fn link_tile(ui: &Ui, r: Rect, g: &Graph, link: Link, active: bool, p: &Palette) {
    let node = &g.nodes[link.node];
    let accent = match link.kind {
        "type reference" | "refines" => p.syntax_function,
        "contradicts" => p.tampered,
        _ => p.accent,
    };
    let fill = if active { p.select } else { p.ground1 };
    w::surface(
        ui.painter(),
        r,
        fill,
        Some(if active { accent } else { p.hairline_strong }),
        10,
    );
    let row = r.shrink2(vec2(12., 0.));
    let multiline = r.height() > 75.;
    if multiline {
        caption(
            ui,
            row,
            node.short_name(),
            role::chrome_strong(),
            2,
            p.text1,
        );
    } else {
        label(
            ui,
            row.translate(vec2(0., -9.)),
            node.short_name(),
            role::chrome_strong(),
            p.text1,
        );
    }
    let bottom = row.translate(vec2(0., if multiline { 23. } else { 10. }));
    ui.painter()
        .circle_filled(pos2(bottom.left() + 3., bottom.center().y), 3., accent);
    label(
        ui,
        Rect::from_min_max(bottom.min + vec2(13., 0.), bottom.max),
        link.kind,
        role::meta(),
        p.text3,
    );
}

fn curve(ui: &Ui, a: Pos2, b: Pos2, ink: egui::Color32) {
    let painter = ui.painter();
    let mid = (a.x + b.x) / 2.;
    let stroke = Stroke::new(1.55, ink);
    let end = b - vec2(3., 0.);
    let path = egui::epaint::CubicBezierShape::from_points_stroke(
        [a, pos2(mid, a.y), pos2(mid, b.y), end],
        false,
        egui::Color32::TRANSPARENT,
        stroke,
    );
    painter.add(Shape::CubicBezier(path));
    painter.add(Shape::line(
        vec![end - vec2(5., 4.), end, end - vec2(5., -4.)],
        stroke,
    ));
}

fn detail(ui: &mut Ui, r: Rect, v: &Explore, p: &Palette) {
    let n = &v.graph.nodes[v.current];
    let active = !n.detail.is_empty();
    let memory = v.graph.source == Source::Memories;
    let copy = Rect::from_min_size(pos2(r.right() - 146., r.top() + 11.), vec2(126., 32.));
    let name = if active && n.source_row.is_some() {
        "Copy preview"
    } else if active {
        "Copy signature"
    } else {
        "Copy name"
    };
    if ui::button(ui, copy, Btn::new(name, ButtonKind::Outlined), p).clicked() {
        ui.ctx().copy_text(if active {
            n.detail.clone()
        } else {
            n.name.clone()
        });
    }
    let title = Rect::from_min_max(
        r.min + vec2(22., 10.),
        pos2(copy.left() - 12., r.top() + 44.),
    );
    label(
        ui,
        title,
        if memory { &n.scope } else { &n.name },
        role::display(18.),
        p.text1,
    );
    if ui
        .interact(title, Id::new("atlas-copy-name"), Sense::click())
        .on_hover_text(format!("{}\nClick to copy name", n.name))
        .clicked()
    {
        ui.ctx().copy_text(n.name.clone());
    }
    let area = Rect::from_min_max(r.min + vec2(22., 49.), r.max - vec2(18., 9.));
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(area));
    child.set_clip_rect(area);
    egui::ScrollArea::vertical()
        .id_salt(("node-detail", v.current))
        .show(&mut child, |ui| {
            let meta = [
                if memory { "" } else { n.scope.as_str() },
                n.origin.as_str(),
            ]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("   /   ");
            if !meta.is_empty() {
                ui.label(
                    egui::RichText::new(meta)
                        .font(role::chrome())
                        .color(p.text3),
                );
                ui.add_space(3.);
            }
            if active {
                ui.label(
                    egui::RichText::new(&n.detail)
                        .font(if memory { role::body() } else { role::cell() })
                        .color(p.text2),
                );
            } else {
                ui.label(
                    egui::RichText::new(
                        "Pin this node, then choose another to trace their connection.",
                    )
                    .font(role::body())
                    .color(p.text2),
                );
            }
        });
}

fn path(ui: &mut Ui, r: Rect, v: &Explore, from: usize, p: &Palette, out: &mut Vec<Action>) {
    let title = Rect::from_min_size(r.min + vec2(20., 12.), vec2(r.width() - 155., 30.));
    let Some(path) = &v.path else {
        let message = if from == v.current {
            "Select another node to trace its connection."
        } else {
            "No connection in this graph."
        };
        label(ui, title, message, role::display(18.), p.text1);
        w::semantic_status(ui, title, "atlas-path", message, false);
        label(
            ui,
            title.translate(vec2(0., 35.)),
            &v.graph.nodes[from].name,
            role::body(),
            p.text3,
        );
        return;
    };
    let count = path.nodes.len() - 1;
    let kind = if path.directed {
        "Directed path"
    } else {
        "Connection in either direction"
    };
    let heading = format!(
        "{kind}  ·  {count} {}",
        if count == 1 { "link" } else { "links" }
    );
    label(ui, title, &heading, role::display(18.), p.text1);
    w::semantic_status(ui, title, "atlas-path", &heading, false);
    let copy = Rect::from_min_size(pos2(r.right() - 124., r.top() + 10.), vec2(106., 32.));
    let arrow = |i: usize| {
        if v.graph.nodes[path.nodes[i - 1]]
            .outgoing
            .iter()
            .any(|edge| edge.node == path.nodes[i])
        {
            " → "
        } else {
            " ← "
        }
    };
    if ui::button(ui, copy, Btn::new("Copy path", ButtonKind::Outlined), p).clicked() {
        let mut s = String::new();
        for (i, &id) in path.nodes.iter().enumerate() {
            if i > 0 {
                s.push_str(arrow(i));
            }
            s.push_str(&v.graph.nodes[id].name);
        }
        ui.ctx().copy_text(s);
    }
    let area = Rect::from_min_max(r.min + vec2(20., 50.), r.max - vec2(20., 8.));
    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(area));
    child.set_clip_rect(area);
    egui::ScrollArea::horizontal()
        .id_salt(("atlas-trace", v.current, from))
        .auto_shrink([false, false])
        .show(&mut child, |ui| {
            // Fixed step permits jumping to the middle of very long paths.
            let step = 184.;
            let (area, _) = ui.allocate_exact_size(
                vec2(step * path.nodes.len() as f32 - 32., 40.),
                Sense::hover(),
            );
            let visible = ui.clip_rect();
            let left = ((visible.left() - area.left()) / step) as usize;
            let right =
                (((visible.right() - area.left()) / step).ceil() as usize).min(path.nodes.len());
            for i in left..right {
                let id = path.nodes[i];
                let n = &v.graph.nodes[id];
                let pos = area.min + vec2(step * i as f32, 0.);
                if i > 0 {
                    ui.painter().text(
                        pos + vec2(-16., 20.),
                        Align2::CENTER_CENTER,
                        arrow(i),
                        role::body(),
                        p.text2,
                    );
                }
                let tile = Rect::from_min_size(pos, vec2(step - 32., 40.));
                let response = ui.interact(tile, Id::new(("path", id)), Sense::click());
                let hot = response.hovered() || response.has_focus();
                w::surface(
                    ui.painter(),
                    tile,
                    if hot { p.select } else { p.ground2 },
                    Some(if hot { p.accent } else { p.hairline }),
                    8,
                );
                label(
                    ui,
                    tile.shrink2(vec2(10., 0.)),
                    n.short_name(),
                    role::chrome_strong(),
                    p.text1,
                );
                response.widget_info(|| {
                    egui::WidgetInfo::labeled(egui::WidgetType::Button, true, &n.name)
                });
                if response.on_hover_text(&n.name).clicked() {
                    out.push(Action::Explore(Intent::Focus(id)));
                }
            }
        });
}
