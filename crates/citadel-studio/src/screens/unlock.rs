//! Unlock a vault. Header facts are hints until the key has authenticated.
use super::entry;
use crate::fonts::role;
use crate::state::{Action, Preview, SecretField, State, UnlockStage};
use crate::ui;
use crate::widgets as w;
use egui::{pos2, vec2, Id, Rect, Ui};

const DETAILS: &str = "unlock-details";

fn key_file_ready(key: &citadel::KeyFileStatus) -> bool {
    matches!(key, citadel::KeyFileStatus::Present{file_id_matches:true,info,..} if !info.rotation_active)
}

pub fn unlock(ui: &mut Ui, full: Rect, state: &State, out: &mut Vec<Action>) {
    let p = &state.palette;
    let path = state
        .target
        .path(state.preview.read().map(|i| i.data_path.as_path()));
    let file = std::path::Path::new(&path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(&path);
    let rows = crate::model::preview_rows(&state.preview);
    // Surface warnings even while optional header details are folded.
    let warning = match &state.preview {
        Preview::Refused(reason) => Some(format!("Couldn’t inspect this vault. {reason}")),
        Preview::Read(info) if !key_file_ready(&info.key_file) => Some(format!(
            "Key file {}. Check the file before unlocking.",
            rows[3].1
        )),
        Preview::Read(info) if info.recovery_required => {
            Some("Vault recovery will run on open.".to_owned())
        }
        _ => None,
    };
    let details = ui::expanded(ui, DETAILS);
    let problem = state
        .opening_error()
        .map(ToString::to_string)
        .or_else(|| {
            (state.unlock == UnlockStage::Rejected)
                .then(|| "That passphrase didn’t unlock this vault. Try again.".into())
        })
        .or(warning);
    let entry = entry::Form {
        id: "unlock_vault",
        heading: "Unlock vault",
        primary: "Unlock",
        submit: Action::SubmitPassphrase,
        cancel: Action::CancelUnlock,
        blocker: state
            .passphrase
            .is_empty()
            .then_some("Enter the passphrase first"),
        progress: "Deriving the key. This step can’t be cancelled.",
        problem,
        height: 205. + if details { 161. } else { 0. },
    };
    entry.show(ui, full, state, out, |ui, r, out| {
        let title = r.min;
        let line = |text: &str, y: f32, role, color| {
            let g = w::elide_galley(ui.painter(), text, role, r.width(), color);
            ui.painter().galley(title + vec2(0., y), g, color);
        };
        line(file, 0., role::section(), p.text1);
        if path != file {
            line(&path, 22., role::body(), p.text3);
        }
        let location = Rect::from_min_size(title, vec2(r.width(), 44.));
        w::semantic_status(ui, location, "unlock-target", &path, false);
        ui.interact(location, Id::new("vault-file"), egui::Sense::hover())
            .on_hover_text(&path);
        entry::caption(ui, r.min + vec2(0., 69.), "Passphrase", p);
        let field = Rect::from_min_size(r.min + vec2(0., 84.), vec2(r.width(), 48.));
        let edit = ui::secret(
            ui,
            field,
            ui::Secret {
                id: Id::new("passphrase"),
                label: "Vault passphrase",
                value: &state.passphrase,
                placeholder: "Enter your passphrase",
                revealed: state.revealed == Some(SecretField::Unlock),
                refused: state.unlock == UnlockStage::Rejected,
                frozen: state.palette_open || state.unlock == UnlockStage::Deriving,
                autofocus: true,
            },
            p,
        );
        if let Some(next) = edit.edited {
            out.push(Action::SetSecret(SecretField::Unlock, next));
        }
        if edit.toggled {
            out.push(Action::ToggleReveal(SecretField::Unlock));
        }
        let row = Rect::from_min_size(r.min + vec2(0., 154.), vec2(r.width(), 44.));
        w::hairline_top(ui.painter(), row, p.hairline_quiet);
        let hint = if state.preview.read().is_some() {
            "Unverified header"
        } else {
            "Header unavailable"
        };
        ui::disclosure(ui, row, DETAILS, "File details", hint, p);
        if details {
            let foot = pos2(r.left(), row.bottom() + 14.);
            w::text_left(
                ui.painter(),
                foot,
                "Header values haven’t been verified.",
                role::body(),
                p.text3,
            );
            for (i, (label, (_, value))) in ["Cipher", "Format", "Contents", "Key file", "State"]
                .into_iter()
                .zip(rows)
                .enumerate()
            {
                let r = Rect::from_min_size(
                    foot + vec2(0., 14. + i as f32 * 26.),
                    vec2(r.width(), 26.),
                );
                w::text_left(ui.painter(), r.left_center(), label, role::body(), p.text3);
                let info = w::elide_galley(
                    ui.painter(),
                    &value,
                    role::chrome(),
                    r.width() - 100.,
                    p.text1,
                );
                ui.painter().galley(
                    pos2(
                        r.right() - info.size().x,
                        r.center().y - info.size().y * 0.5,
                    ),
                    info,
                    p.text1,
                );
                w::semantic_status(ui, r, ("header", i), &format!("{label} {value}"), false);
                ui.interact(r, Id::new(("vault-header", i)), egui::Sense::hover())
                    .on_hover_text(value);
            }
        }
    });
}
