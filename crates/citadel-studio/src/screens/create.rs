//! Vault creation. Only the location and the two secrets require input.

use super::entry;
use crate::fonts::role;
use crate::state::{self, Action, KdfAlgorithm, NewVault, SecretField, State, UnlockStage};
use crate::theme::Palette;
use crate::ui;
use crate::widgets as w;
use egui::{pos2, vec2, Id, Rect, Ui};

const SETTINGS: &str = "create-settings";

pub fn create(ui: &mut Ui, full: Rect, state: &State, out: &mut Vec<Action>) {
    let form = &state.new_vault;
    let settings = ui::expanded(ui, SETTINGS);
    let tight = full.height() < 800. && settings;
    let gap = if tight { 10. } else { 18. };
    let field = if tight { 40. } else { 46. };
    let intro = if full.width() < 560. { 60. } else { 46. };
    let step = field + 24. + gap;
    let height = intro + 3. * step + 42. + if settings { 146. } else { 0. };
    let entry = entry::Form {
        id: "create_vault",
        heading: "Create a vault",
        primary: "Create vault",
        cancel: Action::CancelCreate,
        submit: Action::SubmitCreate,
        blocker: form.blocker(),
        problem: state.opening_error().map(ToString::to_string),
        progress: "Creating the encrypted vault…",
        height,
    };
    entry.show(ui, full, state, out, |ui, r, out| {
        let p = &state.palette;
        let text = "Save your passphrase somewhere safe. Citadel can’t reset it.";
        let msg = ui
            .painter()
            .layout(text.into(), role::body(), p.text3, r.width());
        ui.painter().galley(r.min, msg, p.text3);
        w::semantic_status(
            ui,
            Rect::from_min_size(r.min, vec2(r.width(), intro)),
            "backup-warning",
            text,
            false,
        );
        let line = |index: usize| {
            Rect::from_min_size(
                r.min + vec2(0., intro + 24. + step * index as f32),
                vec2(r.width(), field),
            )
        };
        let location = line(0);
        entry::caption(ui, location.min - vec2(0., 15.), "Vault file", p);
        if entry::destination(ui, location, form.path.as_deref(), p) {
            out.push(Action::ChooseVaultDestination);
        }
        let mismatch = !form.confirm.is_empty() && form.passphrase != form.confirm;
        let short =
            !form.passphrase.is_empty() && form.passphrase.chars().count() < state::MIN_PASSPHRASE;
        for (i, field, caption, name, accessible, value, hint) in [
            (
                1,
                SecretField::New,
                "Passphrase",
                "PASSPHRASE",
                "New vault passphrase",
                &form.passphrase,
                "At least 12 characters",
            ),
            (
                2,
                SecretField::Confirm,
                "Confirm passphrase",
                "CONFIRM PASSPHRASE",
                "Confirm new vault passphrase",
                &form.confirm,
                "Repeat your passphrase",
            ),
        ] {
            let rect = line(i);
            let label = rect.min - vec2(0., 15.);
            entry::caption(ui, label, caption, p);
            let error = match i {
                1 if short => Some("12 characters minimum"),
                2 if mismatch => Some("Doesn’t match"),
                _ => None,
            };
            if let Some(reason) = error {
                let status = Rect::from_min_max(
                    pos2(rect.center().x, label.y - 9.),
                    pos2(rect.right(), label.y + 9.),
                );
                if rect.width() > 315. {
                    w::text_right(
                        ui.painter(),
                        status.center() + vec2(status.width() / 2., 0.),
                        reason,
                        role::meta(),
                        p.tampered,
                    );
                }
                w::semantic_status(ui, status, ("create", i), reason, true);
            }
            let edit = ui::secret(
                ui,
                rect,
                ui::Secret {
                    id: Id::new(("create_secret", name)),
                    label: accessible,
                    value,
                    placeholder: hint,
                    revealed: state.revealed == Some(field),
                    refused: i == 2 && mismatch,
                    frozen: state.palette_open || state.unlock == UnlockStage::Deriving,
                    autofocus: i == 1,
                },
                p,
            );
            if let Some(next) = edit.edited {
                out.push(Action::SetSecret(field, next));
            }
            if edit.toggled {
                out.push(Action::ToggleReveal(field));
            }
        }
        let row = Rect::from_min_size(r.min + vec2(0., intro + 3. * step), vec2(r.width(), 42.));
        w::hairline_top(ui.painter(), row, p.hairline_quiet);
        let summary = match form.kdf {
            KdfAlgorithm::Argon2id => {
                format!("Argon2id  ·  {}", state::profile_label(form.profile))
            }
            KdfAlgorithm::Pbkdf2HmacSha256 => "PBKDF2-HMAC-SHA256".into(),
        };
        ui::disclosure(ui, row, SETTINGS, "Encryption settings", &summary, p);
        if settings {
            advanced(
                ui,
                Rect::from_min_size(row.left_bottom(), vec2(r.width(), 146.)),
                form,
                p,
                out,
            );
        }
    });
}

fn advanced(ui: &mut Ui, area: Rect, form: &NewVault, p: &Palette, out: &mut Vec<Action>) {
    let row = |y| Rect::from_min_size(area.min + vec2(0., y), vec2(area.width(), 37.));
    let algorithms = state::KDFS.map(state::kdf_label);
    let active = state::KDFS
        .iter()
        .position(|k| *k == form.kdf)
        .expect("known KDF");
    if let Some(i) = ui::choices(ui, row(1.), "kdf", &algorithms, active, p) {
        out.push(Action::SetKdf(state::KDFS[i]));
    }
    let note = |ui: &Ui, y: f32, message: &str| {
        let g = w::elide_galley(ui.painter(), message, role::meta(), area.width(), p.text3);
        ui.painter().galley(area.min + vec2(0., y), g, p.text3);
    };
    note(ui, 45., state::kdf_detail(form.kdf));
    match form.kdf {
        KdfAlgorithm::Argon2id => {
            let profiles = state::PROFILES.map(state::profile_label);
            let active = state::PROFILES
                .iter()
                .position(|k| *k == form.profile)
                .expect("known profile");
            if let Some(i) = ui::choices(ui, row(73.), "profile", &profiles, active, p) {
                out.push(Action::SetArgon2Profile(state::PROFILES[i]));
            }
            note(
                ui,
                120.,
                &format!("{}   ·   AES-256-CTR", state::profile_detail(form.profile)),
            );
        }
        KdfAlgorithm::Pbkdf2HmacSha256 => {
            note(ui, 82., "600,000 iterations   ·   AES-256-CTR");
        }
    }
}
