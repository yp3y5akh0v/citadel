//! Commands are resolved by category and name. A reply from the engine can
//! change the result list between painting a row and dispatching its action.

use super::{find, shortcut, Action, Doc, Route, State};

pub struct Command {
    pub title: String,
    pub hint: String,
    pub action: Action,
}

impl Command {
    pub fn kind(&self) -> &'static str {
        match &self.action {
            Action::OpenDoc(Doc::Table(_)) => "Table",
            Action::OpenDoc(Doc::Region(_)) => "Memory",
            Action::OpenDoc(Doc::Vector(_)) => "Vector",
            _ => "Command",
        }
    }

    pub fn invoke(&self) -> Action {
        Action::PaletteRun {
            title: self.title.clone(),
            kind: self.kind(),
        }
    }

    fn rank(&self, query: &str) -> Option<usize> {
        let name = self.title.to_lowercase();
        if name == query {
            return Some(0);
        }
        if name.starts_with(query) {
            return Some(1);
        }
        if matches!(self.action, Action::BeginForgetSelected) {
            return None;
        }
        if name.contains(query) {
            return Some(2);
        }
        let prefix = match &self.action {
            Action::OpenDoc(Doc::Table(_)) => "open table",
            Action::OpenDoc(Doc::Region(_)) => "open memory region",
            Action::OpenDoc(Doc::Vector(_)) => "open vector",
            _ => return None,
        };
        if subsequence(query, &name) {
            return Some(3);
        }
        subsequence(query, &format!("{prefix} {name}")).then_some(4)
    }
}

fn subsequence(needle: &str, haystack: &str) -> bool {
    let mut chars = haystack.chars();
    needle.chars().all(|want| chars.any(|have| have == want))
}

pub fn commands(s: &State) -> Vec<Command> {
    let query = s.palette_query.trim().to_lowercase();
    let mut commands = Vec::new();
    let mut add = |title: &str, hint: String, action: Action| {
        commands.push(Command {
            title: title.to_owned(),
            hint,
            action,
        })
    };
    let workspace = s.route == Route::Workspace;
    if let Some(vault) = s.vault.as_ref().filter(|_| s.vault_navigation_available()) {
        for region in &vault.regions {
            let name = region.name();
            add(
                name,
                format!("{}D  ·  {}", region.facts.dim, region.facts.metric_label()),
                Action::OpenDoc(Doc::Region(name.to_owned())),
            );
        }
        for table in &vault.tables {
            if query.is_empty() && table.engine_owned {
                continue;
            }
            let unit = if table.rows == 1 { "row" } else { "rows" };
            add(
                &table.name,
                format!("{} {unit}", crate::widgets::thousands(table.rows)),
                Action::OpenDoc(Doc::Table(table.name.clone())),
            );
        }
        for vector in &vault.vectors {
            let name = vector.qualified();
            add(
                &name,
                format!("{}D", vector.dim),
                Action::OpenDoc(Doc::Vector(name.clone())),
            );
        }
        let key = |s: &str| {
            if workspace {
                shortcut(s)
            } else {
                String::new()
            }
        };
        add("Vault security", key("I"), Action::OpenDoc(Doc::Security));
        add("SQL query editor", key("N"), Action::OpenDoc(Doc::Query));
        if workspace
            && matches!(s.active_doc(), Some(Doc::Table(_)))
            && s.watch.is_none()
            && s.query_blocker().is_none()
        {
            add("Watch table rows", String::new(), Action::WatchTable);
        }
        if workspace && s.active_doc() == Some(&Doc::Query) {
            if s.watch.is_some() {
                add("Stop watching query", key("Shift Enter"), Action::StopWatch);
            } else if s.query_blocker().is_none() && !s.query.trim().is_empty() {
                add("Watch query", key("Shift Enter"), Action::WatchQuery);
            }
        }
        if workspace && s.visible_region().is_some() {
            add(
                "Find in loaded memories",
                shortcut("F"),
                Action::Find(find::Intent::Open),
            );
        }
        if s.result_links().is_some() {
            add(
                "Explore links in loaded rows",
                "Atlas".into(),
                Action::OpenResultAtlas,
            );
        }
        if s.can_open_memory_atlas() {
            add(
                "Explore memory links",
                "Atlas".into(),
                Action::OpenMemoryAtlas,
            );
        }
        if s.verify_rows_blocker().is_none() {
            add(
                "Check visible memories for changes",
                "Integrity".into(),
                Action::VerifyPage,
            );
        }
        if s.forget_row_blocker().is_none() {
            add(
                "Forget the selected memory",
                "Confirm first".into(),
                Action::BeginForgetSelected,
            );
        }
        if s.close_vault_blocker().is_none() {
            add("Close vault", shortcut("Shift W"), Action::CloseVault);
        }
    } else if s.route == Route::Home && s.foreground_blocker().is_none() {
        add("Open vault", String::new(), Action::ChooseVaultToOpen);
        add("Create vault", String::new(), Action::BeginCreate);
        add("Try a demo vault", shortcut("D"), Action::OpenDemoVault);
    }
    if matches!(s.route, Route::Home | Route::Workspace) && s.foreground_blocker().is_none() {
        add(
            "Import SQLite schema",
            if workspace {
                "Schema only".into()
            } else {
                shortcut("I")
            },
            Action::BeginImport,
        );
    }
    if s.route == Route::Atlas {
        add("Close Atlas", "Esc".into(), Action::CloseAtlas);
    } else if s.can_open_atlas() {
        add(
            "Open Atlas from JSON",
            if workspace {
                "Local file".into()
            } else {
                shortcut("G")
            },
            Action::ChooseAtlas,
        );
    }
    add(
        "Toggle theme",
        if workspace {
            shortcut("L")
        } else {
            "Light / dark".into()
        },
        Action::ToggleTheme,
    );
    add(
        "Change row density",
        if workspace {
            shortcut("D")
        } else {
            s.density.label().into()
        },
        Action::CycleDensity,
    );
    if query.is_empty() {
        return commands;
    }
    // Keep the catalog order within a tier, including objects with identical names.
    let mut ranked: Vec<_> = commands
        .into_iter()
        .filter_map(|c| Some((c.rank(&query)?, c)))
        .collect();
    ranked.sort_by_key(|(rank, _)| *rank);
    ranked.into_iter().map(|(_, c)| c).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_and_a_category_disambiguate_identically_named_objects() {
        let cmd = |doc| Command {
            title: "events".to_owned(),
            hint: String::new(),
            action: Action::OpenDoc(doc),
        };
        let table = cmd(Doc::Table("events".into()));
        let region = cmd(Doc::Region("events".into()));
        assert_ne!(table.kind(), region.kind());
        assert_eq!(region.rank("events"), Some(0));
        assert_eq!(region.rank("region ev"), Some(4));
        assert_eq!(table.rank("region ev"), None);
    }
}
