//! One live SELECT per session. Only owned, bounded rows cross the actor boundary.

use std::sync::Arc;

use citadel::Database;
use citadel_sql::{with_read_budget, LiveQuery, QueryResult};
use self_cell::self_cell;

use super::{query_budget, IntoStudioError, RowSet, Session, StudioError, RETAINED_QUERY_ROWS};

self_cell!(
    struct LiveCell {
        owner: Arc<Database>,
        #[not_covariant]
        dependent: LiveQuery,
    }
);

pub(super) struct Watch {
    execution: u64,
    cell: LiveCell,
}

fn preview(answer: &QueryResult) -> RowSet {
    let total_rows = answer.rows.len();
    RowSet {
        total_rows,
        result: QueryResult {
            columns: answer.columns.clone(),
            rows: answer.rows[..total_rows.min(RETAINED_QUERY_ROWS)].to_vec(),
        },
    }
}

impl Session {
    pub(in crate::engine) fn watch_point(&self) -> Option<(u64, u64)> {
        let watch = self.watch.as_ref()?;
        Some((
            watch.execution,
            self.database().manager().commit_generation(),
        ))
    }

    pub(in crate::engine) fn watch(
        &mut self,
        execution: u64,
        sql: &str,
    ) -> Result<RowSet, StudioError> {
        let cell = self
            .cell
            .with_dependent(|db, session| {
                LiveCell::try_new(Arc::clone(db), |db| {
                    with_read_budget(&query_budget(), || LiveQuery::open(db, session, sql, &[]))
                })
            })
            .map_err(IntoStudioError::into_studio)?;
        let rows = cell.with_dependent(|_, query| preview(query.answer()));
        self.watch = Some(Watch { execution, cell });
        Ok(rows)
    }

    pub(in crate::engine) fn refresh_watch(
        &mut self,
        execution: u64,
    ) -> Result<Option<RowSet>, StudioError> {
        let Some(watch) = self
            .watch
            .as_mut()
            .filter(|watch| watch.execution == execution)
        else {
            return Ok(None);
        };
        let update = watch.cell.with_dependent_mut(|_, query| {
            with_read_budget(&query_budget(), || {
                query.poll().map(|answer| answer.map(preview))
            })
        });
        if update.is_err() {
            // A failed subscription must not leave its last snapshot pinned.
            self.watch = None;
        }
        update.map_err(IntoStudioError::into_studio)
    }

    pub(in crate::engine) fn stop_watch(&mut self, execution: u64) {
        if self
            .watch
            .as_ref()
            .is_some_and(|watch| watch.execution == execution)
        {
            self.watch = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::session::DemoVault;
    use citadel_sql::Value;

    #[test]
    fn live_query_follows_the_session_and_releases_failed_or_stopped_reads() {
        let mut session = DemoVault::new();
        let run = session.run("CREATE TEMP TABLE local_items(id INTEGER PRIMARY KEY)");
        assert!(run.failed.is_none());
        let sql = "SELECT id FROM local_items ORDER BY id";
        assert_eq!(session.watch(1, sql).unwrap().total_rows, 0);
        session.run("INSERT INTO local_items VALUES (3)");
        assert!(session.refresh_watch(9).unwrap().is_none());
        session.stop_watch(9);
        let rows = session.refresh_watch(1).unwrap().unwrap();
        assert_eq!(rows.rows, vec![vec![Value::Integer(3)]]);
        assert!(session.refresh_watch(1).unwrap().is_none());
        session.stop_watch(1);
        assert!(session.watch_point().is_none());

        session.watch(2, sql).unwrap();
        session.run("DROP TABLE local_items");
        assert!(session.refresh_watch(2).is_err());
        assert!(session.watch_point().is_none());
    }

    #[test]
    fn live_query_rejects_writes_and_keeps_the_grid_bounded() {
        let mut session = DemoVault::new();
        assert!(session.watch(1, "DELETE FROM documents").is_err());
        assert!(session.watch(1, "SELECT 1; DELETE FROM documents").is_err());
        assert!(session.watch(1, "SELECT CURRENT_TIMESTAMP").is_err());
        assert!(session.watch_point().is_none());
        let rows = session
            .watch(
                2,
                "SELECT id FROM documents UNION ALL SELECT id FROM documents",
            )
            .unwrap();
        assert_eq!(rows.total_rows, 3000);
        assert_eq!(rows.rows.len(), RETAINED_QUERY_ROWS);
    }
}
