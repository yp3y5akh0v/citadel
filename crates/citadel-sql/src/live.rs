//! Queries whose answer is followed. An answer is kept with the snapshot it was read from. The
//! next look compares that snapshot with the latest one, in the tables that the query reads, and
//! runs the query again only if a row that differs between them can matter.

use std::time::{Duration, Instant};

use citadel::{CancelToken, Database};
use citadel_txn::read_txn::ReadTxn;

use crate::connection::{check_params, scoped_read_budget, Connection};
use crate::error::{Result, SqlError};
use crate::eval::with_scoped_params;
use crate::executor::watch::WatchedTable;
use crate::executor::{execute_with_admitted_read, parse_normalized, stmt_mutates};
use crate::parser::{count_params, Statement};
use crate::schema::SchemaManager;
use crate::types::{ExecutionResult, QueryResult, Value};

/// A SELECT whose answer is followed, made by [`Connection::watch`](crate::Connection::watch).
///
/// It sees what any connection has committed, and nothing that an open transaction still holds.
/// The snapshot of the last look stays pinned: pages freed by later commits are not used again
/// before the next look.
pub struct LiveQuery<'a> {
    db: &'a Database,
    schema: SchemaManager,
    sql: String,
    statement: Statement,
    params: Vec<Value>,
    tables: Vec<WatchedTable>,
    /// The generation of the schema that `statement` and `tables` belong to.
    prepared_for: u64,
    seen: ReadTxn<'a>,
    answer: QueryResult,
}

impl<'a> LiveQuery<'a> {
    /// Follow a SELECT using a separate borrow of the same database as `session`.
    ///
    /// Prefer [`Connection::watch`] when the connection already borrows the database
    /// for long enough. A handle that owns its own reference to the database can
    /// use this constructor to keep the session’s temporary table names without
    /// retaining the connection itself.
    pub fn open(
        db: &'a Database,
        session: &Connection<'_>,
        sql: &str,
        params: &[Value],
    ) -> Result<Self> {
        if db.manager().instance_id() != session.db.manager().instance_id() {
            return Err(SqlError::InvalidValue(
                "watch session belongs to a different database".into(),
            ));
        }
        let mut seen = db.begin_read();
        let mut schema = SchemaManager::load_with_read(db, &mut seen)?;
        schema.adopt_temp_aliases(&session.inner.borrow().schema);
        let (statement, tables) = prepare(db, &schema, sql, params)?;
        seen.set_read_budget(scoped_read_budget());
        let answer = answer(&mut seen, &schema, &statement, params)?;
        Ok(Self {
            db,
            tables,
            prepared_for: schema.generation(),
            schema,
            sql: sql.to_owned(),
            statement,
            params: params.to_vec(),
            seen,
            answer,
        })
    }

    /// The answer as of the last look.
    pub fn answer(&self) -> &QueryResult {
        &self.answer
    }

    /// Looks at what was committed since the last look. Returns the answer if it has changed.
    pub fn poll(&mut self) -> Result<Option<&QueryResult>> {
        Ok(self
            .look(self.db.cancel_token().as_ref())?
            .then_some(&self.answer))
    }

    /// Waits until the answer changes and returns it, or None after `timeout`.
    pub fn wait(&mut self, timeout: Duration) -> Result<Option<&QueryResult>> {
        let deadline = Instant::now().checked_add(timeout);
        let cancel = self.db.cancel_token();
        while !self.look(cancel.as_ref())? {
            let left = deadline.map_or(Duration::MAX, |deadline| {
                deadline.saturating_duration_since(Instant::now())
            });
            if left.is_zero() {
                return Ok(None);
            }
            // Cancellation does not notify the commit condition variable.
            // Only interruptible waits need to wake and check the token.
            let pause = if cancel.is_some() {
                left.min(Duration::from_millis(25))
            } else {
                left
            };
            let seen = self.seen.commit_generation();
            self.db.manager().wait_for_commit(seen, pause);
        }
        Ok(Some(&self.answer))
    }

    /// Returns whether the answer has changed.
    fn look(&mut self, cancel: Option<&CancelToken>) -> Result<bool> {
        if let Some(token) = cancel {
            token.check()?;
        }
        if self.db.manager().commit_generation() == self.seen.commit_generation() {
            return Ok(false);
        }
        // A comparison reads both snapshots. The previous one can still
        // carry the token of the call that opened or advanced this watch.
        let mut now = self.db.manager().begin_read();
        now.set_cancel(cancel.cloned());
        self.seen.set_cancel(cancel.cloned());
        self.schema.admit_read(self.db, &mut now)?;
        // A watch can outlive any one budget scope. Charge both sides of the
        // comparison and any subsequent SELECT to this call.
        let budget = scoped_read_budget();
        self.seen.set_read_budget(budget.clone());
        now.set_read_budget(budget);
        let redefined = self.schema.generation() != self.prepared_for;
        if redefined {
            (self.statement, self.tables) =
                prepare(self.db, &self.schema, &self.sql, &self.params)?;
        } else if !self.can_differ(&mut now)? {
            self.seen = now;
            return Ok(false);
        }
        let answer = answer(&mut now, &self.schema, &self.statement, &self.params)?;
        self.prepared_for = self.schema.generation();
        let changed = !same(&answer, &self.answer);
        self.seen = now;
        self.answer = answer;
        Ok(changed)
    }

    /// Whether a row that matters differs between the last snapshot and this one.
    fn can_differ(&mut self, now: &mut ReadTxn<'_>) -> Result<bool> {
        let mut concerned = false;
        for table in &self.tables {
            now.table_changes_since(&mut self.seen, table.name.as_bytes(), |row| {
                // If the condition fails on a row, running the query tells how.
                let concerns = with_scoped_params(&self.params, || table.concerns(&row));
                concerned = concerns.unwrap_or(true);
                Ok(!concerned)
            })
            .map_err(SqlError::Storage)?;
            if concerned {
                break;
            }
        }
        Ok(concerned)
    }
}

/// Establish eligibility before running the query, including after a view
/// changes. Even a read-only EXPLAIN ANALYZE would otherwise run its input.
fn prepare(
    db: &Database,
    schema: &SchemaManager,
    sql: &str,
    params: &[Value],
) -> Result<(Statement, Vec<WatchedTable>)> {
    let statement = parse_normalized(schema, sql)?;
    check_params(Some(db), count_params(&statement), params)?;
    let query = match &statement {
        Statement::Select(query) if !stmt_mutates(&statement) => query,
        _ => {
            return Err(SqlError::Unsupported(
                "a live query must be a single read-only SELECT".into(),
            ))
        }
    };
    let tables = WatchedTable::of(schema, query)?;
    Ok((statement, tables))
}

fn answer(
    snapshot: &mut ReadTxn<'_>,
    schema: &SchemaManager,
    statement: &Statement,
    params: &[Value],
) -> Result<QueryResult> {
    let run = || execute_with_admitted_read(snapshot, schema, statement, params);
    match with_scoped_params(params, run)? {
        ExecutionResult::Query(answer) => Ok(answer),
        other => unreachable!("a read gave {other:?} for an answer"),
    }
}

fn same(a: &QueryResult, b: &QueryResult) -> bool {
    let same_row = |(a, b): (&Vec<Value>, &Vec<Value>)| {
        a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.bit_eq(b))
    };
    a.columns == b.columns
        && a.rows.len() == b.rows.len()
        && a.rows.iter().zip(&b.rows).all(same_row)
}
