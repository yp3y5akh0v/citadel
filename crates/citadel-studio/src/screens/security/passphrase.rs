//! Keep the current and replacement credentials only for the lifetime of the form.

use super::{note, row, trailing};
use crate::screens::entry::caption;
use crate::state::{Action, RotateState, SecretField, State};
use crate::ui::{self, Btn, ButtonKind};
use egui::{vec2, Id, Rect, Ui};

pub(super) fn show(ui: &mut Ui, header: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    if state.rotate.form().is_none() {
        let mut btn = Btn::new("Change passphrase", ButtonKind::Outlined);
        if let Some(reason) = state.foreground_blocker() {
            btn = btn.unavailable(reason);
        }
        if ui::button(ui, trailing(header, 188.), btn, p).clicked() {
            out.push(Action::BeginRotate);
        }
    }
    let form = match &state.rotate {
        RotateState::Open(form) => form,
        RotateState::Closed => return,
        RotateState::Working => {
            return note(
                ui,
                "Changing the passphrase. Keep this vault open until the change finishes.",
                p.text2,
            )
        }
        RotateState::Done => {
            return note(
                ui,
                "Passphrase changed. Use the new one to open this vault.",
                p.verified,
            )
        }
        RotateState::Warning(e) => return note(ui, e.to_string(), p.missing),
        RotateState::Failed(e) => return note(ui, e.to_string(), p.tampered),
    };
    ui.add_space(8.);
    let mismatch = !form.confirm.is_empty() && form.confirm != form.next;
    for (label, value, field, placeholder, refused) in [
        (
            "Current passphrase",
            &form.current,
            SecretField::RotateCurrent,
            "Enter the current passphrase",
            false,
        ),
        (
            "New passphrase",
            &form.next,
            SecretField::RotateNext,
            "At least 12 characters",
            false,
        ),
        (
            "Confirm new passphrase",
            &form.confirm,
            SecretField::RotateConfirm,
            "Repeat the new passphrase",
            mismatch,
        ),
    ] {
        let label_rect = row(ui, 32.);
        caption(ui, label_rect.left_center(), label, p);
        let field_rect = row(ui, 42.);
        let response = ui::secret(
            ui,
            field_rect,
            ui::Secret {
                id: Id::new(("rotate-secret", label)),
                label,
                value,
                placeholder,
                refused,
                revealed: state.revealed == Some(field),
                frozen: state.palette_open,
                autofocus: field == SecretField::RotateCurrent,
            },
            p,
        );
        if let Some(value) = response.edited {
            out.push(Action::SetSecret(field, value));
        }
        if response.toggled {
            out.push(Action::ToggleReveal(field));
        }
        ui.add_space(6.);
    }
    let blocker = form.blocker().or_else(|| state.foreground_blocker());
    if let Some(why) = blocker.filter(|_| !form.confirm.is_empty()) {
        note(ui, why, if mismatch { p.tampered } else { p.text2 });
    }
    ui.add_space(10.);
    let end = row(ui, 40.);
    let send = trailing(end, 186.);
    let mut btn = Btn::new("Change passphrase", ButtonKind::Primary);
    if let Some(why) = blocker {
        btn = btn.unavailable(why);
    }
    if ui::button(ui, send, btn, p).clicked() {
        out.push(Action::SubmitRotate);
    }
    let cancel = Rect::from_center_size(send.left_center() - vec2(60., 0.), vec2(96., 36.));
    if ui::button(ui, cancel, Btn::new("Cancel", ButtonKind::Ghost), p).clicked() {
        out.push(Action::CancelRotate);
    }
}
