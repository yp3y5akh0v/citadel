//! The watched SELECT is pinned independently of the editable SQL and its last run.

use super::{Doc, QueryRequest, QueryState, State};
use crate::engine::{session::RowSet, Run, Statement, StudioError};
use citadel_sql::QueryResult;

pub struct QueryWatch {
    pub request: QueryRequest,
    pub status: WatchStatus,
    pub visible: bool,
}

pub enum WatchStatus {
    Starting,
    Live {
        answer: RowSet,
        updates: u64,
        previous_total: usize,
    },
    Failed(StudioError),
}

impl State {
    pub fn visible_watch(&self) -> Option<&QueryWatch> {
        self.watch.as_ref().filter(|watch| watch.visible)
    }

    pub(super) fn live_grid(&self) -> Option<&QueryWatch> {
        self.visible_watch().filter(|_| {
            self.route == super::Route::Workspace && self.active_doc() == Some(&Doc::Query)
        })
    }

    pub(crate) fn query_rows(&self) -> Option<&QueryResult> {
        if let Some(watch) = self.visible_watch() {
            return match &watch.status {
                WatchStatus::Live { answer, .. } => Some(&answer.result),
                _ => None,
            };
        }
        if self.plan.is_some() {
            return None;
        }
        self.result.done()?.last_rows()
    }

    pub(super) fn start_watch(&mut self, request: QueryRequest) {
        self.open_or_focus(Doc::Query);
        self.next_query_execution = request.execution;
        self.query_notice = None;
        self.watch = Some(QueryWatch {
            request,
            status: WatchStatus::Starting,
            visible: true,
        });
        self.reset_document_view();
    }

    pub(super) fn update_watch(
        &mut self,
        execution: u64,
        update: Result<Option<RowSet>, StudioError>,
    ) {
        let Some(watch) = self
            .watch
            .as_mut()
            .filter(|w| w.request.execution == execution)
        else {
            return;
        };
        let retained = match update {
            Ok(None) => return,
            Ok(Some(answer)) => {
                let retained = answer.rows.len();
                let (updates, previous_total) = match &watch.status {
                    WatchStatus::Starting => (0, answer.total_rows),
                    WatchStatus::Live {
                        answer, updates, ..
                    } => (updates.saturating_add(1), answer.total_rows),
                    WatchStatus::Failed(_) => return,
                };
                watch.status = WatchStatus::Live {
                    answer,
                    updates,
                    previous_total,
                };
                retained
            }
            Err(error) => {
                watch.status = WatchStatus::Failed(error);
                0
            }
        };
        if watch.visible && self.active_doc() == Some(&Doc::Query) {
            let last = retained.saturating_sub(1);
            self.selected_row = self.selected_row.min(last);
            self.scroll_row = self.scroll_row.min(last);
            self.fixture_row_count = retained;
        }
    }

    pub(super) fn show_watch(&mut self, show: bool) {
        if let Some(watch) = self.watch.as_mut().filter(|watch| watch.visible != show) {
            watch.visible = show;
            if self.active_doc() == Some(&Doc::Query) {
                self.reset_document_view();
            }
        }
    }

    pub(super) fn stop_watch(&mut self) {
        let Some(watch) = self.watch.take() else {
            return;
        };
        // Preserve a final snapshot when there is no other result to return to.
        if matches!(self.result, QueryState::None) && self.plan.is_none() {
            if let WatchStatus::Live { answer, .. } = watch.status {
                self.result = QueryState::Done {
                    request: watch.request,
                    run: Box::new(Run {
                        statements: vec![Statement::Rows(answer)],
                        ..Run::default()
                    }),
                };
            }
        }
        if watch.visible && self.active_doc() == Some(&Doc::Query) {
            self.reset_document_view();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{apply, Action};
    use citadel_sql::Value;

    fn rows(n: usize) -> RowSet {
        RowSet {
            total_rows: n,
            result: QueryResult {
                columns: vec!["id".into()],
                rows: (0..n).map(|i| vec![Value::Integer(i as i64)]).collect(),
            },
        }
    }

    #[test]
    fn a_table_live_query_leaves_its_own_result_without_editing_the_draft() {
        let mut state = State::default();
        state.docs.push(Doc::Query);
        apply(&mut state, Action::EditQuery("SELECT 42".into()));
        let request = state.query_request("SELECT * FROM items LIMIT 200".into());
        let execution = request.execution;
        state.start_watch(request);
        state.update_watch(execution, Ok(Some(rows(2))));
        state.stop_watch();
        assert_eq!(state.query, "SELECT 42");
        assert!(state.query_dirty);
        assert_eq!(state.query_rows().unwrap().rows.len(), 2);
        assert_eq!(
            state.stale_query_reason(),
            Some("result belongs to a different query")
        );
    }

    #[test]
    fn live_query_ignores_late_answers_and_keeps_the_watched_sql_pinned() {
        let mut state = State::default();
        state.docs.push(Doc::Query);
        state.query = "SELECT id FROM t".into();
        let initial = state.next_query_request();
        state.start_watch(initial.clone());
        state.update_watch(initial.execution, Ok(Some(rows(3))));
        apply(&mut state, Action::EditQuery("DELETE FROM t".into()));
        assert_eq!(state.visible_watch().unwrap().request.sql, initial.sql);
        state.selected_row = 2;
        state.update_watch(initial.execution, Ok(None));
        assert_eq!(state.selected_row, 2);
        state.update_watch(initial.execution, Ok(Some(rows(1))));
        assert_eq!(state.selected_row, 0);
        assert!(matches!(
            state.visible_watch().unwrap().status,
            WatchStatus::Live {
                updates: 1,
                previous_total: 3,
                ..
            }
        ));
        state.stop_watch();
        assert!(state.watch.is_none());
        assert_eq!(state.result.done().unwrap().last_row_count(), Some(1));
        let later = state.next_query_request();
        state.start_watch(later.clone());
        state.update_watch(initial.execution, Ok(Some(rows(9))));
        assert!(state.query_rows().is_none());
        state.update_watch(later.execution, Ok(Some(rows(2))));
        assert_eq!(state.query_rows().unwrap().rows.len(), 2);
        apply(&mut state, Action::CloseDoc(0));
        assert!(state.watch.is_none());
    }
}
