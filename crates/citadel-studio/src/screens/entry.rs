//! A form has one scrollable body and a persistent action row. Error text,
//! expanded settings and keyboard focus all use the same viewport.
use super::{art, band, Shell};
use crate::fonts::role;
use crate::glyph::Glyph;
use crate::state::{Action, State, UnlockStage};
use crate::theme::Palette;
use crate::ui::{self, Btn, ButtonKind};
use crate::widgets as w;
use egui::{pos2, vec2, Align2, Id, Rect, Sense, Ui};

pub(super) struct Form<'a> {
    pub id: &'static str,
    pub heading: &'static str,
    pub primary: &'static str,
    pub submit: Action,
    pub cancel: Action,
    pub blocker: Option<&'a str>,
    pub progress: &'static str,
    pub problem: Option<String>,
    pub height: f32,
}

impl Form<'_> {
    pub fn show(
        self,
        ui: &mut Ui,
        full: Rect,
        s: &State,
        out: &mut Vec<Action>,
        fields: impl FnOnce(&mut Ui, Rect, &mut Vec<Action>),
    ) {
        let p = &s.palette;
        let shell = Shell::new(full);
        let body = Rect::from_min_max(shell.band.left_bottom(), full.max);
        w::fill(ui.painter(), full, p.ground0);
        art::garden(ui.painter(), body, p, art::Garden::Sheet);
        band(ui, shell.band, s, out);
        if body.height() < 130. || body.width() < 160. {
            return;
        }
        let busy = s.unlock == UnlockStage::Deriving;
        let pad = if body.width() >= 570. { 36. } else { 19. };
        let width = 548f32.min(body.width() - 28.);
        let content_w = width - 2. * pad;
        let problem = self.problem.as_deref().map(|msg| {
            ui.painter()
                .layout(msg.into(), role::body(), p.tampered, content_w)
        });
        let feedback = if let Some(g) = &problem {
            g.size().y.clamp(18., 60.) + 13.
        } else {
            0.
        };
        let buttons_h = 44.;
        let footer_h = buttons_h + 26. + feedback;
        let tight = body.height() < 650.;
        let head_h = if tight { 67. } else { 84. };
        let height = (head_h + self.height + footer_h + 17.)
            .min(body.height() - if tight { 14. } else { 30. });
        let card = Rect::from_center_size(body.center(), vec2(width, height));
        let canvas = ui.painter();
        let shadow = egui::epaint::Shadow {
            offset: [0, 9],
            blur: 34,
            spread: 2,
            color: egui::Color32::from_black_alpha(if p.is_light() { 20 } else { 60 }),
        };
        canvas.add(shadow.as_shape(card, 20));
        w::surface(canvas, card, p.ground1, Some(p.hairline), 20);
        let x = card.left() + pad;
        let y = card.top() + head_h - 34.;
        art::mark(canvas, pos2(x + 15., y), 32., p);
        w::text_left(
            canvas,
            pos2(x + 44., y),
            self.heading,
            role::display(if width < 380. { 23. } else { 30. }),
            p.text1,
        );
        let foot = card.bottom() - footer_h;
        let area = Rect::from_min_max(
            pos2(x - 4., card.top() + head_h),
            pos2(card.right() - pad + 13., foot - 12.),
        );
        if area.is_positive() {
            let mut inner = ui.new_child(egui::UiBuilder::new().max_rect(area));
            inner.set_clip_rect(area);
            inner.spacing_mut().item_spacing.y = 0.;
            egui::ScrollArea::vertical()
                .id_salt(self.id)
                .auto_shrink([false, false])
                .show(&mut inner, |ui| {
                    let start = ui.min_rect().min + vec2(4., 0.);
                    let r = Rect::from_min_size(start, vec2(content_w, self.height));
                    ui.set_min_height(self.height);
                    if busy {
                        ui.disable();
                    }
                    fields(ui, r, out);
                });
        }
        let bottom = card.bottom() - 26.;
        if let (Some(g), Some(message)) = (problem, self.problem) {
            let msg = Rect::from_min_size(pos2(x, foot), vec2(content_w, feedback - 8.));
            ui.painter()
                .with_clip_rect(msg)
                .galley(msg.min, g, p.tampered);
            w::semantic_status(ui, msg, self.id, &message, true);
            ui.interact(msg, Id::new((self.id, "detail")), Sense::hover())
                .on_hover_text(message);
        }
        if busy {
            let r = Rect::from_min_size(pos2(x, bottom - buttons_h), vec2(content_w, buttons_h));
            ui.painter().rect_filled(r, 10., p.select);
            let center = pos2(r.left() + 24., r.center().y);
            ui.put(
                Rect::from_center_size(center, vec2(20., 20.)),
                egui::Spinner::new().color(p.accent),
            );
            w::text_left(
                ui.painter(),
                center + vec2(20., 0.),
                self.progress,
                role::chrome(),
                p.text1,
            );
            w::semantic_status(ui, r, (self.id, "busy"), self.progress, false);
            return;
        }
        let cancel_w = if content_w < 320. { 78. } else { 120. };
        let cancel = Rect::from_min_size(pos2(x, bottom - buttons_h), vec2(cancel_w, buttons_h));
        let main = Rect::from_min_max(
            cancel.right_top() + vec2(12., 0.),
            pos2(card.right() - pad, bottom),
        );
        if ui::button(
            ui,
            cancel,
            Btn::new("Cancel", ButtonKind::Outlined).tip("Cancel  ·  Esc"),
            p,
        )
        .clicked()
        {
            out.push(self.cancel);
        }
        let mut btn = Btn::new(self.primary, ButtonKind::Primary);
        if let Some(reason) = self.blocker {
            btn = btn.unavailable(reason);
        }
        if ui::button(ui, main, btn, p).clicked() {
            out.push(self.submit);
        }
    }
}

/// A single target for both file selection and replacement. Keep the filename
/// visible for long paths and expose the exact path to assistive technology.
pub(super) fn destination(
    ui: &mut Ui,
    rect: Rect,
    path: Option<&std::path::Path>,
    p: &Palette,
) -> bool {
    let response = ui.interact(rect, Id::new(("btn", "Choose")), Sense::click());
    let hot = response.hovered() || response.has_focus();
    w::surface(
        ui.painter(),
        rect,
        if hot { p.select } else { p.ground0 },
        Some(if hot { p.accent } else { p.hairline_strong }),
        10,
    );
    let left = pos2(rect.left() + 22., rect.center().y);
    Glyph::Folder.paint(ui.painter(), left, 21., p.accent);
    let text = path
        .and_then(|f| f.file_name())
        .map(|v| v.to_string_lossy())
        .unwrap_or_else(|| "Choose a location".into());
    let ink = if path.is_some() { p.text1 } else { p.text3 };
    let galley = w::elide_galley(
        ui.painter(),
        &text,
        role::chrome(),
        (rect.width() - 136.).max(4.),
        ink,
    );
    ui.painter().galley(
        pos2(left.x + 19., left.y - galley.size().y / 2.),
        galley,
        ink,
    );
    let button = if path.is_some() {
        "Change…"
    } else {
        "Browse…"
    };
    ui.painter().text(
        pos2(rect.right() - 15., left.y),
        Align2::RIGHT_CENTER,
        button,
        role::chrome_strong(),
        p.accent,
    );
    if response.has_focus() {
        ui::focus_ring(ui, rect, p, 10);
    }
    let message = path
        .map(|f| f.display().to_string())
        .unwrap_or_else(|| "Choose where to save the vault".into());
    response.widget_info(|| {
        egui::WidgetInfo::labeled(egui::WidgetType::Button, ui.is_enabled(), &message)
    });
    response
        .on_hover_text(message)
        .on_hover_cursor(egui::CursorIcon::PointingHand)
        .clicked()
}

pub(super) fn caption(ui: &Ui, pos: egui::Pos2, label: &str, p: &Palette) {
    w::text_left(ui.painter(), pos, label, role::section(), p.text1);
}
