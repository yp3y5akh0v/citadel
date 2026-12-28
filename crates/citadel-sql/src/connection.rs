//! Public SQL connection API.

use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

fn generate_temp_id() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = (crate::datetime::now_micros() as u64) & 0xFFFF_FFFF;
    (nanos << 32) | (counter & 0xFFFF_FFFF)
}

fn temp_storage_name(temp_id: u64, user_name: &str) -> String {
    format!("__temp_{temp_id}_{}", user_name.to_ascii_lowercase())
}

use lru::LruCache;

use citadel::Database;
use citadel_txn::write_txn::{WriteTxn, WriteTxnSnapshot};

use crate::error::{Result, SqlError};
use crate::executor;
use crate::live::LiveQuery;
use crate::parser;
use crate::parser::{BeginAccessMode, Statement, TimezoneValue};
use crate::prepared::PreparedStatement;
use crate::schema::{SchemaManager, SchemaSnapshot};
use crate::types::{ExecutionResult, QueryResult, TableSchema, Value};
use crate::ReadBudget;

const DEFAULT_CACHE_CAPACITY: usize = 64;
const DEFERRED_TEMP_DROPS_CACHE_KEY: &str = "citadel-sql:internal:deferred-temp-drops:v1";
static PENDING_TEMP_DROP_QUEUES: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static READ_BUDGET_STACK: RefCell<Vec<ReadBudget>> = const { RefCell::new(Vec::new()) };
}

/// Run `f` with a shared read-materialization budget for SQL queries on this
/// thread.
///
/// While the scope is active, [`Connection::query`] and
/// [`Connection::query_params`] accept SELECT statements only and execute them
/// through a budgeted storage transaction. Opening, polling or waiting on a
/// [live query](LiveQuery) charges the current scope for that call, including
/// reads of both snapshots. Scopes nest, restore the previous budget on unwind,
/// and share the supplied budget with its clones. Worker
/// threads must enter their own scope explicitly. `f` must perform its work
/// synchronously; returning a future ends the scope before that future runs.
pub fn with_read_budget<R>(budget: &ReadBudget, f: impl FnOnce() -> R) -> R {
    struct Guard;

    impl Drop for Guard {
        fn drop(&mut self) {
            READ_BUDGET_STACK.with(|stack| {
                stack
                    .borrow_mut()
                    .pop()
                    .expect("read-budget scope stack remains balanced");
            });
        }
    }

    READ_BUDGET_STACK.with(|stack| stack.borrow_mut().push(budget.clone()));
    let _guard = Guard;
    f()
}

pub(crate) fn scoped_read_budget() -> Option<ReadBudget> {
    READ_BUDGET_STACK.with(|stack| stack.borrow().last().cloned())
}

#[cfg(test)]
thread_local! {
    static LATE_CANCEL_HOOK: RefCell<Option<citadel::CancelToken>> = const { RefCell::new(None) };
}

#[cfg(test)]
struct LateCancelGuard;

#[cfg(test)]
impl Drop for LateCancelGuard {
    fn drop(&mut self) {
        LATE_CANCEL_HOOK.with(|hook| *hook.borrow_mut() = None);
    }
}

#[cfg(test)]
fn cancel_after_statement(token: citadel::CancelToken) -> LateCancelGuard {
    LATE_CANCEL_HOOK.with(|hook| *hook.borrow_mut() = Some(token));
    LateCancelGuard
}

#[cfg(test)]
fn trip_late_cancel_hook() {
    if let Some(token) = LATE_CANCEL_HOOK.with(|hook| hook.borrow_mut().take()) {
        token.cancel();
    }
}

#[derive(Default)]
struct DeferredTempDrops {
    names: parking_lot::Mutex<Vec<String>>,
    pending: AtomicBool,
}

impl Drop for DeferredTempDrops {
    fn drop(&mut self) {
        if self.pending.load(Ordering::Acquire) {
            PENDING_TEMP_DROP_QUEUES.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Return the per-database TEMP cleanup queue. The shared SQL cache is already
/// the database-scoped rendezvous point used by independent connections, so it
/// lets a connection hand cleanup to whichever connection next releases the
/// single-writer slot.
fn deferred_temp_drops(db: &Database, create_if_missing: bool) -> Option<Arc<DeferredTempDrops>> {
    let handle = db.sql_cache_handle();
    let mut cache = handle.lock();
    if let Some(entry) = cache.get(DEFERRED_TEMP_DROPS_CACHE_KEY) {
        if let Ok(pending) = Arc::clone(entry).downcast::<DeferredTempDrops>() {
            return Some(pending);
        }
    }
    if !create_if_missing {
        return None;
    }
    let pending = Arc::new(DeferredTempDrops::default());
    cache.insert(
        DEFERRED_TEMP_DROPS_CACHE_KEY.to_owned(),
        Arc::clone(&pending) as Arc<dyn std::any::Any + Send + Sync>,
    );
    Some(pending)
}

/// Remove a drained queue from the diagnostic cache surface when nobody else
/// has already cloned it to enqueue or drain work. A missed removal is benign;
/// the global pending counter still keeps empty queues off the statement path.
fn remove_drained_temp_queue(db: &Database, pending: &Arc<DeferredTempDrops>) {
    if pending.pending.load(Ordering::Acquire) {
        return;
    }
    let handle = db.sql_cache_handle();
    let Some(mut cache) = handle.try_lock() else {
        return;
    };
    let Some(current) = cache
        .get(DEFERRED_TEMP_DROPS_CACHE_KEY)
        .map(Arc::clone)
        .and_then(|entry| entry.downcast::<DeferredTempDrops>().ok())
    else {
        return;
    };
    // `cache`, `pending`, and `current` are the three references owned here.
    // Any fourth reference can be an enqueuer which must keep this queue
    // reachable until its own drain attempt.
    if Arc::ptr_eq(&current, pending) && Arc::strong_count(pending) == 3 {
        cache.remove(DEFERRED_TEMP_DROPS_CACHE_KEY);
    }
}

/// Make one non-blocking attempt to remove every queued TEMP backing table.
///
/// The queue lock is held through the cleanup transaction, and `begin_write`
/// refuses when a writer is active, so this never waits on what it cleans up.
fn try_drain_deferred_temp_drops(db: &Database) {
    // TEMP tables are uncommon. Keep the normal statement path to one atomic
    // load rather than taking the shared cache mutex twice per statement.
    if PENDING_TEMP_DROP_QUEUES.load(Ordering::Acquire) == 0 {
        return;
    }
    let Some(pending) = deferred_temp_drops(db, false) else {
        return;
    };
    let mut names = pending.names.lock();
    if names.is_empty() {
        remove_drained_temp_queue(db, &pending);
        return;
    }
    let Ok(mut wtx) = db.begin_write() else {
        return;
    };
    // Cleanup restores an internal invariant and must not inherit the token
    // that interrupted the user operation which scheduled it.
    wtx.set_cancel(None);
    for name in names.iter() {
        match wtx.drop_table(name.as_bytes()) {
            Ok(()) | Err(citadel_core::Error::TableNotFound(_)) => {}
            Err(_) => {
                wtx.abort();
                return;
            }
        }
    }
    if wtx.commit().is_ok() {
        names.clear();
        if pending.pending.swap(false, Ordering::AcqRel) {
            PENDING_TEMP_DROP_QUEUES.fetch_sub(1, Ordering::AcqRel);
        }
        remove_drained_temp_queue(db, &pending);
    }
}

fn defer_temp_drops(db: &Database, temp_names: Vec<String>) {
    let pending = if temp_names.is_empty() {
        None
    } else {
        let pending = deferred_temp_drops(db, true).expect("TEMP cleanup queue was just created");
        let mut names = pending.names.lock();
        let was_empty = names.is_empty();
        names.extend(temp_names);
        if was_empty && !pending.pending.swap(true, Ordering::AcqRel) {
            PENDING_TEMP_DROP_QUEUES.fetch_add(1, Ordering::Release);
        }
        drop(names);
        Some(pending)
    };
    // Dropping any connection can release the writer which blocked cleanup
    // queued by a different connection, even when this connection owns no TEMP
    // tables itself.
    try_drain_deferred_temp_drops(db);
    if let Some(pending) = pending {
        remove_drained_temp_queue(db, &pending);
    }
}

#[derive(Debug)]
pub struct ScriptExecution {
    pub completed: Vec<ExecutionResult>,
    pub error: Option<SqlError>,
}

fn rewrite_show_triggers(sql: &str) -> Option<String> {
    let trimmed = sql.trim();
    let trimmed = trimmed.trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("show triggers") {
        return None;
    }
    let after = lower["show triggers".len()..].trim_start();
    let base = "SELECT trigger_name, event_object_table AS table_name, action_timing, \
                event_manipulation, action_orientation, action_statement \
                FROM information_schema.triggers";
    if after.is_empty() {
        return Some(format!("{base} ORDER BY trigger_name"));
    }
    if let Some(rest) = after.strip_prefix("on ") {
        let table = rest.trim().trim_end_matches(';').trim();
        if table.is_empty() {
            return None;
        }
        let escaped = table.replace('\'', "''");
        return Some(format!(
            "{base} WHERE LOWER(event_object_table) = LOWER('{escaped}') ORDER BY trigger_name"
        ));
    }
    None
}

fn rewrite_show_matviews(sql: &str) -> Option<String> {
    let trimmed = sql.trim();
    let trimmed = trimmed.trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower != "show materialized views" {
        return None;
    }
    Some(
        "SELECT matviewname, ispopulated, hasindexes, definition \
         FROM pg_matviews ORDER BY matviewname"
            .to_string(),
    )
}

/// Whether a statement may be refused before it starts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AtTheDoor {
    /// An ordinary statement: a tripped token stops it before it touches
    /// anything, which is the only check a statement that never enters a scan
    /// loop would otherwise get.
    Refuse,
    /// Transaction control. It still needs the current token installed, because
    /// COMMIT is refused by the transaction itself, but refusing it here would
    /// leave a cancelled connection with no way to close its transaction:
    /// ROLLBACK is the caller doing exactly what the cancel asked for.
    Admit,
}

fn is_active_txn_control(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::Commit
            | Statement::Rollback
            | Statement::Savepoint(_)
            | Statement::ReleaseSavepoint(_)
            | Statement::RollbackTo(_)
    )
}

fn is_txn_control(stmt: &Statement) -> bool {
    matches!(stmt, Statement::Begin { .. }) || is_active_txn_control(stmt)
}

/// Whether a statement is a SELECT that changes no rows.
fn is_read(stmt: &Statement) -> bool {
    matches!(stmt, Statement::Select(_)) && !executor::stmt_mutates(stmt)
}

fn try_normalize_insert(sql: &str) -> Option<(String, Vec<Value>)> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;

    while i < len && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if i + 6 > len || !bytes[i..i + 6].eq_ignore_ascii_case(b"INSERT") {
        return None;
    }
    i += 6;
    if i >= len || !bytes[i].is_ascii_whitespace() {
        return None;
    }
    while i < len && bytes[i].is_ascii_whitespace() {
        i += 1;
    }

    if i + 4 > len || !bytes[i..i + 4].eq_ignore_ascii_case(b"INTO") {
        return None;
    }
    i += 4;
    if i >= len || !bytes[i].is_ascii_whitespace() {
        return None;
    }

    let prefix_start = 0;
    let mut values_pos = None;
    let mut j = i;
    while j + 6 <= len {
        if bytes[j..j + 6].eq_ignore_ascii_case(b"VALUES")
            && (j == 0 || !bytes[j - 1].is_ascii_alphanumeric() && bytes[j - 1] != b'_')
            && (j + 6 >= len || !bytes[j + 6].is_ascii_alphanumeric() && bytes[j + 6] != b'_')
        {
            values_pos = Some(j);
            break;
        }
        j += 1;
    }
    let values_pos = values_pos?;

    let prefix = &sql[prefix_start..values_pos + 6];
    let mut pos = values_pos + 6;

    while pos < len && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if pos >= len || bytes[pos] != b'(' {
        return None;
    }
    pos += 1;

    let mut values = Vec::new();
    let mut normalized = String::with_capacity(sql.len());
    normalized.push_str(prefix);
    normalized.push_str(" (");

    loop {
        while pos < len && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos >= len {
            return None;
        }

        let param_idx = values.len() + 1;
        if param_idx > 1 {
            normalized.push_str(", ");
        }

        if bytes[pos] == b'\'' {
            pos += 1;
            let mut seg_start = pos;
            let mut s = String::new();
            loop {
                if pos >= len {
                    return None;
                }
                if bytes[pos] == b'\'' {
                    s.push_str(std::str::from_utf8(&bytes[seg_start..pos]).ok()?);
                    pos += 1;
                    if pos < len && bytes[pos] == b'\'' {
                        s.push('\'');
                        pos += 1;
                        seg_start = pos;
                    } else {
                        break;
                    }
                } else {
                    pos += 1;
                }
            }
            values.push(Value::Text(s.into()));
        } else if bytes[pos] == b'-' || bytes[pos].is_ascii_digit() {
            let start = pos;
            if bytes[pos] == b'-' {
                pos += 1;
            }
            while pos < len && bytes[pos].is_ascii_digit() {
                pos += 1;
            }
            if pos < len && bytes[pos] == b'.' {
                pos += 1;
                while pos < len && bytes[pos].is_ascii_digit() {
                    pos += 1;
                }
                let num: f64 = std::str::from_utf8(&bytes[start..pos]).ok()?.parse().ok()?;
                values.push(Value::Real(num));
            } else {
                let num: i64 = std::str::from_utf8(&bytes[start..pos]).ok()?.parse().ok()?;
                values.push(Value::Integer(num));
            }
        } else if pos + 4 <= len && bytes[pos..pos + 4].eq_ignore_ascii_case(b"NULL") {
            let after = if pos + 4 < len { bytes[pos + 4] } else { b')' };
            if !after.is_ascii_alphanumeric() && after != b'_' {
                pos += 4;
                values.push(Value::Null);
            } else {
                return None;
            }
        } else if pos + 4 <= len && bytes[pos..pos + 4].eq_ignore_ascii_case(b"TRUE") {
            let after = if pos + 4 < len { bytes[pos + 4] } else { b')' };
            if !after.is_ascii_alphanumeric() && after != b'_' {
                pos += 4;
                values.push(Value::Boolean(true));
            } else {
                return None;
            }
        } else if pos + 5 <= len && bytes[pos..pos + 5].eq_ignore_ascii_case(b"FALSE") {
            let after = if pos + 5 < len { bytes[pos + 5] } else { b')' };
            if !after.is_ascii_alphanumeric() && after != b'_' {
                pos += 5;
                values.push(Value::Boolean(false));
            } else {
                return None;
            }
        } else {
            return None;
        }

        normalized.push('$');
        normalized.push_str(&param_idx.to_string());

        while pos < len && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos >= len {
            return None;
        }

        if bytes[pos] == b',' {
            pos += 1;
        } else if bytes[pos] == b')' {
            pos += 1;
            break;
        } else {
            return None;
        }
    }

    normalized.push(')');

    while pos < len && (bytes[pos].is_ascii_whitespace() || bytes[pos] == b';') {
        pos += 1;
    }
    if pos != len {
        return None;
    }

    if values.is_empty() {
        return None;
    }

    Some((normalized, values))
}

pub(crate) struct CacheEntry {
    pub(crate) stmt: Arc<Statement>,
    pub(crate) schema_gen: u64,
    pub(crate) param_count: usize,
    pub(crate) compiled: Option<Arc<dyn executor::CompiledPlan>>,
    // Lazily proved only for literal normalization, valid for schema_gen.
    literal_bindings_safe: Option<bool>,
}

struct SavepointEntry {
    name: String,
    snapshot: Option<SavepointSnapshot>,
    timezone: SessionTimezone,
    timezone_after_commit: SessionTimezone,
}

struct SavepointSnapshot {
    wtx_snap: WriteTxnSnapshot,
    schema_snap: SchemaSnapshot,
    temp_table_names_len: usize,
}

#[derive(Clone)]
struct SessionTimezone {
    name: String,
    zone: jiff::tz::TimeZone,
    // A date belongs to both an exact instant and this zone. Keeping the entry
    // here also keeps it valid when transaction/savepoint state clones the zone.
    date_cache: Option<(i64, jiff::civil::Date)>,
}

impl SessionTimezone {
    fn new(name: String, zone: jiff::tz::TimeZone) -> Self {
        Self {
            name,
            zone,
            date_cache: None,
        }
    }

    fn utc() -> Self {
        Self::new("UTC".to_owned(), jiff::tz::TimeZone::UTC)
    }

    fn date_at(&mut self, timestamp: i64) -> jiff::civil::Date {
        if let Some((cached_timestamp, date)) = self.date_cache {
            if cached_timestamp == timestamp {
                return date;
            }
        }
        let date = jiff::Timestamp::from_microsecond(timestamp)
            .expect("SQL statement clock must be a valid timestamp")
            .to_zoned(self.zone.clone())
            .date();
        self.date_cache = Some((timestamp, date));
        date
    }
}

#[derive(Clone)]
struct TransactionTimezone {
    before: SessionTimezone,
    after_commit: SessionTimezone,
}

/// Active transaction held by a Connection. `None` outside BEGIN/COMMIT;
/// `Write` for normal BEGIN (or BEGIN READ WRITE); `Read` for BEGIN READ ONLY.
pub(crate) enum ActiveTxn<'a> {
    None,
    // A writer owns substantial mutation state. Keep it out of the inline
    // representation moved for every short-lived read statement.
    Write(Box<WriteTxn<'a>>),
    Read(citadel_txn::read_txn::ReadTxn<'a>),
}

impl<'a> ActiveTxn<'a> {
    fn is_none(&self) -> bool {
        matches!(self, ActiveTxn::None)
    }
    fn is_active(&self) -> bool {
        !self.is_none()
    }
    fn is_read_only(&self) -> bool {
        matches!(self, ActiveTxn::Read(_))
    }
    fn as_write_mut(&mut self) -> Option<&mut WriteTxn<'a>> {
        match self {
            ActiveTxn::Write(w) => Some(w.as_mut()),
            _ => None,
        }
    }
    fn replace_read_budget(&mut self, budget: Option<ReadBudget>) -> Option<ReadBudget> {
        match self {
            ActiveTxn::Write(txn) => {
                let previous = txn.read_budget().cloned();
                txn.set_read_budget(budget);
                previous
            }
            ActiveTxn::Read(txn) => {
                let previous = txn.read_budget().cloned();
                txn.set_read_budget(budget);
                previous
            }
            ActiveTxn::None => None,
        }
    }
    fn take(&mut self) -> ActiveTxn<'a> {
        std::mem::replace(self, ActiveTxn::None)
    }
}

pub(crate) struct ConnectionInner<'a> {
    pub(crate) schema: SchemaManager,
    active_txn: ActiveTxn<'a>,
    statement_txn: bool,
    savepoint_stack: Vec<SavepointEntry>,
    pub(crate) stmt_cache: LruCache<String, CacheEntry>,
    txn_start_ts: Option<i64>,
    session_timezone: SessionTimezone,
    transaction_timezone: Option<TransactionTimezone>,
    /// Namespaces TEMP tables as `__temp_<id>_<name>`. Cleaned up on Connection
    /// drop.
    temp_id: u64,
    temp_table_names: Vec<String>,
}

pub struct Connection<'a> {
    pub(crate) db: &'a Database,
    pub(crate) inner: RefCell<ConnectionInner<'a>>,
}

/// The typed JSON variants are public, so a caller can construct one without
/// going through the SQL casts. Validate at binding, once per execution even
/// for a compiled multi-row write. Recovery has no cancellation token.
#[inline]
pub(crate) fn check_params(db: Option<&Database>, expected: usize, params: &[Value]) -> Result<()> {
    if params.len() != expected {
        return Err(SqlError::ParameterCountMismatch {
            expected,
            got: params.len(),
        });
    }
    if let Some(first) = params
        .iter()
        .position(|v| matches!(v, Value::Json(_) | Value::Jsonb(_) | Value::Array(_)))
    {
        crate::json::validate_parameters(
            &params[first..],
            db.and_then(Database::cancel_token).as_ref(),
        )?;
    }
    Ok(())
}

impl<'a> Connection<'a> {
    /// Open a SQL session and load its initial schema. Loading uses a read
    /// transaction, so an already-tripped token returns `Interrupted`; later
    /// statements re-read the token at each boundary.
    pub fn open(db: &'a Database) -> Result<Self> {
        // A previous connection may have closed while another connection held
        // the single-writer slot. Opening a connection is a deterministic
        // writer-free retry point, and cleanup ignores the user token.
        try_drain_deferred_temp_drops(db);
        let mut schema = SchemaManager::load(db)?;
        executor::constraint_indexes::reconcile_constraint_indexes(db, &mut schema)?;
        let stmt_cache = LruCache::new(NonZeroUsize::new(DEFAULT_CACHE_CAPACITY).unwrap());
        let temp_id = generate_temp_id();
        Ok(Self {
            db,
            inner: RefCell::new(ConnectionInner {
                schema,
                active_txn: ActiveTxn::None,
                statement_txn: false,
                savepoint_stack: Vec::new(),
                stmt_cache,
                txn_start_ts: None,
                session_timezone: SessionTimezone::utc(),
                transaction_timezone: None,
                temp_id,
                temp_table_names: Vec::new(),
            }),
        })
    }

    /// Txn-start UTC micros inside BEGIN/COMMIT, else `None`.
    pub fn txn_start_ts(&self) -> Option<i64> {
        self.inner.borrow().txn_start_ts
    }

    /// Returns the session time-zone (IANA name or fixed offset). Default
    /// `"UTC"`.
    pub fn session_timezone(&self) -> String {
        self.inner.borrow().session_timezone.name.clone()
    }

    /// Set the session time-zone. Accepts IANA names, ISO-8601 offsets,
    /// `"UTC"`, `"Z"`.
    pub fn set_session_timezone(&self, tz: &str) -> Result<()> {
        let timezone = TimezoneValue::Named(tz.to_owned());
        self.inner
            .borrow_mut()
            .set_session_timezone_impl(&timezone, false)
    }

    pub fn execute(&self, sql: &str) -> Result<ExecutionResult> {
        self.inner.borrow_mut().execute_impl(self.db, sql)
    }

    pub fn execute_params(&self, sql: &str, params: &[Value]) -> Result<ExecutionResult> {
        self.inner
            .borrow_mut()
            .execute_params_impl(self.db, sql, params)
    }

    /// Execute one internal recovery write without inheriting the database's
    /// cancellation token. Owns and finishes its own write transaction and
    /// refuses transaction-control or read-only SQL.
    #[doc(hidden)]
    pub fn execute_params_uncancelled_recovery(
        &self,
        sql: &str,
        params: &[Value],
    ) -> Result<ExecutionResult> {
        self.inner
            .borrow_mut()
            .execute_params_uncancelled_recovery(self.db, sql, params)
    }

    /// Execute internal recovery writes atomically without inheriting the database's
    /// cancellation token. Every entry must be INSERT, UPDATE, or DELETE.
    #[doc(hidden)]
    pub fn execute_params_batch_uncancelled_recovery(
        &self,
        statements: &[(&str, &[Value])],
    ) -> Result<Vec<ExecutionResult>> {
        self.inner
            .borrow_mut()
            .execute_params_batch_uncancelled_recovery(self.db, statements)
    }

    /// Execute `;`-separated SQL statements. Stops at the first failure.
    pub fn execute_script(&self, sql: &str) -> ScriptExecution {
        self.execute_script_impl(sql, None)
    }

    /// Execute a script while sharing one storage-materialization budget across its
    /// read-only SELECT statements.
    ///
    /// Mutating and transaction-control statements retain their normal semantics. This
    /// does not rewrite SQL or impose a row limit; it refuses a read before its admitted
    /// storage materialization exceeds `budget` and returns the already-completed prefix.
    pub fn execute_script_with_read_budget(
        &self,
        sql: &str,
        budget: &ReadBudget,
    ) -> ScriptExecution {
        self.execute_script_impl(sql, Some(budget))
    }

    fn execute_script_impl(&self, sql: &str, budget: Option<&ReadBudget>) -> ScriptExecution {
        let stmts = match parser::parse_submitted_multi(sql) {
            Ok(s) => s,
            Err(e) => {
                return ScriptExecution {
                    completed: vec![],
                    error: Some(e),
                }
            }
        };
        let mut completed = Vec::with_capacity(stmts.len());
        for stmt in stmts {
            let result = {
                let mut inner = self.inner.borrow_mut();
                match budget.filter(|_| is_read(&stmt)) {
                    Some(budget) => {
                        inner.execute_bounded_read(self.db, &[], budget.clone(), |conn| {
                            conn.normalized(&stmt).map(Arc::new)
                        })
                    }
                    None => inner.with_statement_txn(self.db, &stmt, |conn| {
                        conn.dispatch(self.db, &conn.normalized(&stmt)?, &[])
                    }),
                }
            };
            match result {
                Ok(r) => completed.push(r),
                Err(e) => {
                    return ScriptExecution {
                        completed,
                        error: Some(e),
                    }
                }
            }
        }
        ScriptExecution {
            completed,
            error: None,
        }
    }

    pub fn execute_batch(&self, sql: &str) -> Result<Vec<ExecutionResult>> {
        self.inner.borrow_mut().execute_batch_impl(self.db, sql)
    }

    pub fn query(&self, sql: &str) -> Result<QueryResult> {
        self.query_params(sql, &[])
    }

    pub fn query_params(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        if let Some(budget) = scoped_read_budget() {
            return self.query_params_bounded(sql, params, &budget);
        }
        match self.execute_params(sql, params)? {
            ExecutionResult::Query(qr) => Ok(qr),
            ExecutionResult::RowsAffected(n) => Ok(QueryResult {
                columns: vec!["rows_affected".into()],
                rows: vec![vec![Value::Integer(n as i64)]],
            }),
            ExecutionResult::Ok => Ok(QueryResult {
                columns: vec![],
                rows: vec![],
            }),
        }
    }

    /// Execute a SELECT with a storage-materialization budget.
    ///
    /// `budget` is shared, so callers may reuse it across several queries that
    /// make up one logical read. An existing explicit read or write transaction
    /// is used when present; otherwise the SELECT owns one read transaction.
    /// Storage rejects an oversized row before its overflow buffer is allocated.
    pub fn query_params_bounded(
        &self,
        sql: &str,
        params: &[Value],
        budget: &ReadBudget,
    ) -> Result<QueryResult> {
        self.inner
            .borrow_mut()
            .query_params_bounded_impl(self.db, sql, params, budget.clone())
    }

    pub fn prepare(&self, sql: &str) -> Result<PreparedStatement<'_, 'a>> {
        if let Some(rewritten) = rewrite_show_triggers(sql) {
            return PreparedStatement::new(self, &rewritten);
        }
        if let Some(rewritten) = rewrite_show_matviews(sql) {
            return PreparedStatement::new(self, &rewritten);
        }
        PreparedStatement::new(self, sql)
    }

    /// Follows the answer of a SELECT, see [`LiveQuery`]. Stored rows and `params` have to decide
    /// the answer alone: a query that also reads the clock, random numbers, session settings or a
    /// system table is refused.
    pub fn watch(&self, sql: &str, params: &[Value]) -> Result<LiveQuery<'a>> {
        LiveQuery::open(self.db, self, sql, params)
    }

    pub fn tables(&self) -> Vec<String> {
        self.inner
            .borrow()
            .schema
            .table_names()
            .into_iter()
            .map(String::from)
            .collect()
    }

    /// Returns true if an explicit transaction is active (BEGIN was issued).
    pub fn in_transaction(&self) -> bool {
        self.inner.borrow().active_txn.is_active()
    }

    pub fn table_schema(&self, name: &str) -> Option<TableSchema> {
        self.inner.borrow().schema.get(name).cloned()
    }

    /// Whether the schema admitted by this session has enabled triggers.
    /// A trigger can change a table other than the target of the statement.
    pub fn has_enabled_triggers(&self) -> bool {
        self.inner.borrow().schema.all_triggers().any(|t| t.enabled)
    }

    pub fn refresh_schema(&self) -> Result<()> {
        let mut inner = self.inner.borrow_mut();
        inner.admit_schema_for_prepare(self.db)
    }

    /// Freeze the ANN index for `table.column` into a persisted segment: build
    /// off a read snapshot without the writer lock, then verify the non-ABA
    /// table stamp in a short write transaction before committing.
    /// Refused inside an explicit transaction (it owns its own txn), and for
    /// TEMP tables (their storage bypasses the DDL paths that purge segments).
    pub fn persist_ann_index(
        &self,
        table: &str,
        column: &str,
    ) -> Result<crate::executor::AnnSegmentInfo> {
        if let Some(token) = self.db.cancel_token() {
            token.check().map_err(SqlError::Storage)?;
        }
        if self.in_transaction() {
            return Err(SqlError::InvalidValue(
                "persist_ann_index: not allowed inside an explicit transaction".into(),
            ));
        }
        let mut inner = self.inner.borrow_mut();
        let lower = table.to_ascii_lowercase();
        crate::executor::persist_ann_index(self.db, &mut inner.schema, &lower, column)
    }

    /// The identity of the index currently cached for `table.column`:
    /// `(source, snapshot generation)` - `Loaded{segment_b3}` means queries are
    /// served by the persisted segment; `Built{refusal}` carries why a segment
    /// was rejected, if one was.
    pub fn ann_cache_status(
        &self,
        table: &str,
        column: &str,
    ) -> Result<Option<(crate::executor::AnnIndexSource, u64)>> {
        let inner = self.inner.borrow();
        let table_schema = inner
            .schema
            .get(&table.to_ascii_lowercase())
            .ok_or_else(|| SqlError::TableNotFound(table.to_string()))?;
        crate::executor::ann_cache_status(&inner.schema, table_schema, column)
    }
}

impl<'a> ConnectionInner<'a> {
    pub(crate) fn active_txn_is_some(&self) -> bool {
        self.active_txn.is_active()
    }

    fn jsonpath_session_context(&mut self, timestamp: i64) -> crate::json::JsonPathSessionContext {
        let date = self.session_timezone.date_at(timestamp);
        crate::json::JsonPathSessionContext {
            timezone: self.session_timezone.zone.clone(),
            date,
        }
    }

    fn set_session_timezone_impl(&mut self, value: &TimezoneValue, local: bool) -> Result<()> {
        if local && self.active_txn.is_none() {
            return Err(SqlError::NoActiveTransaction);
        }
        let timezone = match value {
            TimezoneValue::Default | TimezoneValue::Local => SessionTimezone::utc(),
            TimezoneValue::Named(tz) => {
                SessionTimezone::new(tz.trim().to_owned(), crate::datetime::resolve_timezone(tz)?)
            }
            TimezoneValue::OffsetSeconds(seconds) => SessionTimezone::new(
                crate::datetime::format_timezone_offset(*seconds),
                crate::datetime::fixed_timezone(*seconds)?,
            ),
        };
        let evaluation_noop = timezone.zone == self.session_timezone.zone;
        if self.schema.legacy_volatile_definition().is_some() {
            if evaluation_noop {
                return Ok(());
            }
            executor::reject_legacy_volatile_schema(&self.schema)?;
        }
        if let Some(definition) = self
            .schema
            .all_schemas()
            .find_map(TableSchema::session_dependent_persisted_expression)
        {
            if evaluation_noop {
                return Ok(());
            }
            return Err(SqlError::Unsupported(format!(
                "cannot change the session time zone while {definition} uses session-dependent JSON path evaluation; rewrite or drop/recreate that definition first"
            )));
        }
        self.session_timezone = timezone.clone();
        if !local {
            if let Some(transaction) = &mut self.transaction_timezone {
                transaction.after_commit = timezone;
            }
        }
        Ok(())
    }

    fn begin_timezone_transaction(&mut self) {
        debug_assert!(self.transaction_timezone.is_none());
        self.transaction_timezone = Some(TransactionTimezone {
            before: self.session_timezone.clone(),
            after_commit: self.session_timezone.clone(),
        });
    }

    fn finish_timezone_transaction(&mut self, committed: bool) {
        if let Some(transaction) = self.transaction_timezone.take() {
            self.session_timezone = if committed {
                transaction.after_commit
            } else {
                transaction.before
            };
        }
    }

    fn execute_impl(&mut self, db: &'a Database, sql: &str) -> Result<ExecutionResult> {
        if let Some(rewritten) = rewrite_show_triggers(sql).or_else(|| rewrite_show_matviews(sql)) {
            return self.execute_params_impl(db, &rewritten, &[]);
        }
        if matches!(sql.as_bytes().first(), Some(b'I' | b'i')) {
            if let Some((normalized_key, extracted)) = try_normalize_insert(sql) {
                let (stmt, _) = self.parse_ahead(db, &normalized_key)?;
                return self.with_statement_txn(db, &stmt, |conn| {
                    let gen = conn.schema.generation();
                    let bindable = match conn.stmt_cache.get_mut(&normalized_key) {
                        Some(entry) if entry.schema_gen == gen => entry
                            .literal_bindings_safe
                            .get_or_insert_with(|| !conn.schema.may_read_scoped_parameters())
                            .then(|| Arc::clone(&stmt)),
                        _ => conn.parse_and_cache(normalized_key, gen)?,
                    };
                    match bindable {
                        Some(stmt) => conn.dispatch(db, &stmt, &extracted),
                        None => conn.execute_params_impl(db, sql, &[]),
                    }
                });
            }
        }
        self.execute_params_impl(db, sql, &[])
    }

    /// Acquire the execution view before any schema-dependent planning. The
    /// same transaction is then passed to the compiled/interpreted executor.
    pub(crate) fn with_statement_txn<T>(
        &mut self,
        db: &'a Database,
        stmt: &Statement,
        run: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        if self.active_txn.is_active()
            || is_txn_control(stmt)
            || matches!(stmt, Statement::SetTimezone { .. })
        {
            return run(self);
        }
        // This operation owns a read prescan and a later short writer itself.
        if matches!(stmt, Statement::CreateIndex(index) if index.concurrently)
            || matches!(stmt, Statement::RefreshMaterializedView(refresh) if refresh.concurrently)
        {
            self.schema.admit_read(db, &mut db.begin_read())?;
            return run(self);
        }
        let mut admission_snapshot = None;
        let txn = if executor::stmt_mutates(stmt) {
            let mut wtx = db.begin_write().map_err(SqlError::Storage)?;
            admission_snapshot = self.schema.admit_write(db, &mut wtx)?;
            ActiveTxn::Write(Box::new(wtx))
        } else {
            let mut rtx = db.begin_read();
            self.schema.admit_read(db, &mut rtx)?;
            ActiveTxn::Read(rtx)
        };
        self.with_owned_statement_txn(db, stmt, txn, admission_snapshot, run)
    }

    /// Continue a prepared read on the snapshot used to select its capability.
    pub(crate) fn with_admitted_read<T>(
        &mut self,
        db: &'a Database,
        stmt: &Statement,
        rtx: citadel_txn::read_txn::ReadTxn<'a>,
        run: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        debug_assert!(self.active_txn.is_none());
        self.with_owned_statement_txn(db, stmt, ActiveTxn::Read(rtx), None, run)
    }

    fn with_owned_statement_txn<T>(
        &mut self,
        db: &'a Database,
        stmt: &Statement,
        txn: ActiveTxn<'a>,
        admission_snapshot: Option<SchemaSnapshot>,
        run: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let mutates = matches!(&txn, ActiveTxn::Write(_));
        self.active_txn = txn;
        let mut schema_snapshot = admission_snapshot
            .or_else(|| executor::stmt_mutates_schema(stmt).then(|| self.schema.save_snapshot()));
        let mut dml_snapshot =
            (mutates && schema_snapshot.is_none()).then(|| self.schema.save_dml_snapshot());
        let temp_len = self.temp_table_names.len();
        self.statement_txn = true;
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(self)));
        self.statement_txn = false;
        let owned = self.active_txn.take();
        let outcome = match outcome {
            Ok(Ok(value)) => {
                let commit = match owned {
                    ActiveTxn::Write(wtx) => {
                        let mut wtx = *wtx;
                        let manager_id = wtx.manager_id();
                        crate::executor::helpers::drain_deferred_fk_checks(&mut wtx, &self.schema)
                            .and_then(|()| executor::commit_with_ann_publication(wtx, &self.schema))
                            .map(|generation| {
                                self.schema.bind_committed_catalog(manager_id, generation);
                            })
                    }
                    ActiveTxn::Read(_) => Ok(()),
                    ActiveTxn::None => unreachable!("statement owns its transaction"),
                };
                Ok(commit.map(|()| value))
            }
            other => {
                drop(owned);
                other
            }
        };
        if !matches!(&outcome, Ok(Ok(_))) {
            if let Some(snapshot) = schema_snapshot.take() {
                self.schema.restore_snapshot(snapshot);
            } else if let Some(snapshot) = dml_snapshot.take() {
                self.schema.restore_dml_snapshot(snapshot);
            }
            self.temp_table_names.truncate(temp_len);
        }
        try_drain_deferred_temp_drops(db);
        match outcome {
            Ok(result) => result,
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    pub(crate) fn admit_schema_for_prepare(&mut self, db: &'a Database) -> Result<()> {
        // An active transaction was admitted when acquired; its local DDL and
        // savepoint snapshots already update the schema and local generation.
        if self.active_txn.is_none() {
            self.schema.admit_read(db, &mut db.begin_read())?;
        }
        Ok(())
    }

    fn execute_batch_impl(&mut self, db: &'a Database, sql: &str) -> Result<Vec<ExecutionResult>> {
        if self.active_txn.is_active() {
            return Err(SqlError::TransactionAlreadyActive);
        }
        if let Some(token) = db.cancel_token() {
            token.check().map_err(SqlError::Storage)?;
        }
        let mut stmts = parser::parse_submitted_multi(sql)?;
        if stmts.iter().any(is_txn_control) {
            return Err(SqlError::Unsupported(
                "transaction-control statements are not allowed in execute_batch".into(),
            ));
        }

        let mut wtx = db.begin_write().map_err(SqlError::Storage)?;
        let mut admission_snapshot = self.schema.admit_write(db, &mut wtx)?;
        let ts = crate::datetime::now_micros();
        self.active_txn = ActiveTxn::Write(Box::new(wtx));
        self.begin_timezone_transaction();
        self.txn_start_ts = Some(ts);

        let execution = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut results = Vec::with_capacity(stmts.len());
            for stmt in &mut stmts {
                let resolved = executor::normalize_submitted(&self.schema, stmt);
                match resolved.and_then(|()| self.dispatch(db, stmt, &[])) {
                    Ok(r) => results.push(r),
                    Err(e) => {
                        self.abort_active_txn(db);
                        return Err(e);
                    }
                }
            }

            let commit = match self.active_txn.take() {
                ActiveTxn::Write(wtx) => {
                    let mut wtx = *wtx;
                    match crate::executor::helpers::drain_deferred_fk_checks(&mut wtx, &self.schema)
                    {
                        Ok(()) => {
                            executor::commit_with_ann_publication(wtx, &self.schema).map(|_| ())
                        }
                        Err(e) => {
                            wtx.abort();
                            Err(e)
                        }
                    }
                }
                _ => Err(SqlError::NoActiveTransaction),
            };
            self.finish_timezone_transaction(commit.is_ok());
            self.reset_txn_state();
            try_drain_deferred_temp_drops(db);
            match commit {
                Ok(()) => Ok(results),
                Err(e) => {
                    self.restore_committed_schema(db)?;
                    Err(e)
                }
            }
        }));
        if matches!(&execution, Ok(Err(_))) {
            if let Some(snapshot) = admission_snapshot.take() {
                self.schema.restore_snapshot(snapshot);
            }
        }
        match execution {
            Ok(result) => result,
            Err(payload) => {
                // The batch owns the writer across every statement. If an executor bug
                // unwinds, release that writer and discard its prefix before preserving the
                // original panic for the caller.
                self.abort_active_txn(db);
                if let Some(snapshot) = admission_snapshot {
                    self.schema.restore_snapshot(snapshot);
                }
                std::panic::resume_unwind(payload)
            }
        }
    }

    fn reset_txn_state(&mut self) {
        self.clear_savepoint_state();
        self.txn_start_ts = None;
    }

    /// Takes back what a transaction that did not commit changed in the schema. Without DDL
    /// that is nothing, and the plans compiled against the schema stay valid.
    fn restore_committed_schema(&mut self, db: &Database) -> Result<()> {
        if self.schema.is_as_committed() {
            self.schema.clear_dml_dirty();
            return Ok(());
        }
        // Past the current generation: plans compiled against the definitions that go
        // away are still cached under it.
        let mut fresh = SchemaManager::load_ignoring_cancel(db)?;
        fresh.bump_generation_past(self.schema.generation());
        fresh.adopt_temp_aliases(&self.schema);
        self.schema = fresh;
        Ok(())
    }

    fn abort_active_txn(&mut self, db: &'a Database) {
        if let ActiveTxn::Write(wtx) = self.active_txn.take() {
            (*wtx).abort();
        }
        // The next statement loads a schema that cannot be read now.
        let _ = self.restore_committed_schema(db);
        self.finish_timezone_transaction(false);
        self.reset_txn_state();
        try_drain_deferred_temp_drops(db);
    }

    fn execute_params_impl(
        &mut self,
        db: &'a Database,
        sql: &str,
        params: &[Value],
    ) -> Result<ExecutionResult> {
        // Retain the cached syntax and plan in one lookup, then validate both
        // against the schema of the admitted snapshot.
        let (stmt, param_count, cached_gen, cached_plan) =
            if let Some(entry) = self.stmt_cache.get(sql) {
                (
                    Arc::clone(&entry.stmt),
                    entry.param_count,
                    entry.schema_gen,
                    entry.compiled.as_ref().map(Arc::clone),
                )
            } else {
                let (stmt, count) = self.parse_ahead(db, sql)?;
                (stmt, count, self.schema.generation(), None)
            };
        check_params(Some(db), param_count, params)?;
        self.with_statement_txn(db, &stmt, |conn| {
            let fresh;
            let (stmt, cached_plan) = if cached_gen == conn.schema.generation() {
                (&stmt, cached_plan)
            } else {
                (fresh, _) = conn.get_or_parse(sql)?;
                (&fresh, None)
            };
            if let Some(plan) = cached_plan {
                return conn.run_compiled_in_txn(db, &plan, stmt, params, false);
            }
            if let Some(plan) = executor::compile(&conn.schema, stmt) {
                if let Some(entry) = conn.stmt_cache.get_mut(sql) {
                    entry.compiled = Some(Arc::clone(&plan));
                }
                conn.run_compiled_in_txn(db, &plan, stmt, params, false)
            } else {
                conn.dispatch(db, stmt, params)
            }
        })
    }

    fn query_params_bounded_impl(
        &mut self,
        db: &'a Database,
        sql: &str,
        params: &[Value],
        budget: ReadBudget,
    ) -> Result<QueryResult> {
        let result = self.execute_bounded_read(db, params, budget, |conn| {
            let (stmt, param_count) = conn.get_or_parse(sql)?;
            check_params(Some(db), param_count, params)?;
            if !is_read(&stmt) {
                return Err(SqlError::Unsupported(
                    "bounded queries accept read-only SELECT statements only".into(),
                ));
            }
            Ok(stmt)
        })?;
        Self::bounded_query_result(result)
    }

    /// Runs the SELECT that `prepare` gives for the schema of its snapshot.
    fn execute_bounded_read(
        &mut self,
        db: &'a Database,
        params: &[Value],
        budget: ReadBudget,
        prepare: impl FnOnce(&mut Self) -> Result<Arc<Statement>>,
    ) -> Result<ExecutionResult> {
        if self.active_txn.is_active() {
            let stmt = prepare(self)?;
            let previous = self.active_txn.replace_read_budget(Some(budget));
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.dispatch(db, &stmt, params)
            }));
            self.active_txn.replace_read_budget(previous);
            return match outcome {
                Ok(result) => result,
                Err(payload) => std::panic::resume_unwind(payload),
            };
        }

        let statement_timestamp = crate::datetime::now_micros();
        let timezone = self.session_timezone.zone.clone();
        let jsonpath_context = self.jsonpath_session_context(statement_timestamp);
        let mut rtx = db.begin_read();
        self.schema.admit_read(db, &mut rtx)?;
        let stmt = prepare(self)?;
        rtx.set_read_budget(Some(budget));
        let execute = || {
            crate::eval::with_scoped_params(params, || {
                executor::execute_with_admitted_read(&mut rtx, &self.schema, &stmt, params)
            })
        };
        crate::datetime::with_session_timezone(timezone, || {
            crate::datetime::with_statement_clock(Some(statement_timestamp), || {
                crate::datetime::with_txn_clock(Some(statement_timestamp), || {
                    crate::json::with_jsonpath_session_context(jsonpath_context, execute)
                })
            })
        })
    }

    fn bounded_query_result(result: ExecutionResult) -> Result<QueryResult> {
        match result {
            ExecutionResult::Query(query) => Ok(query),
            ExecutionResult::RowsAffected(_) | ExecutionResult::Ok => Err(SqlError::Unsupported(
                "bounded SELECT did not return a query result".into(),
            )),
        }
    }

    fn execute_params_uncancelled_recovery(
        &mut self,
        db: &'a Database,
        sql: &str,
        params: &[Value],
    ) -> Result<ExecutionResult> {
        let statements = [(sql, params)];
        let mut results = self.execute_params_batch_uncancelled_recovery(db, &statements)?;
        Ok(results
            .pop()
            .expect("one recovery statement returns one result"))
    }

    fn execute_params_batch_uncancelled_recovery(
        &mut self,
        db: &'a Database,
        statements: &[(&str, &[Value])],
    ) -> Result<Vec<ExecutionResult>> {
        if self.active_txn.is_active() {
            return Err(SqlError::TransactionAlreadyActive);
        }
        try_drain_deferred_temp_drops(db);
        let mut parsed = Vec::with_capacity(statements.len());
        for &(sql, params) in statements {
            let stmt = parser::parse_submitted(sql)?;
            let expected = parser::count_params(&stmt);
            check_params(None, expected, params)?;
            if !matches!(
                stmt,
                Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)
            ) {
                return Err(SqlError::Unsupported(
                    "uncancelled recovery execution accepts only INSERT, UPDATE, or DELETE".into(),
                ));
            }
            parsed.push((stmt, params));
        }
        if parsed.is_empty() {
            return Ok(Vec::new());
        }
        let mut wtx = db.begin_write().map_err(SqlError::Storage)?;
        // `begin_write` inherits the handle token. Recovery is the exceptional
        // case: clear it before the first storage operation.
        wtx.set_cancel(None);
        let mut admission_snapshot = self.schema.admit_write(db, &mut wtx)?;
        if let Err(error) = executor::reject_legacy_volatile_schema(&self.schema) {
            drop(wtx);
            if let Some(snapshot) = admission_snapshot {
                self.schema.restore_snapshot(snapshot);
            }
            return Err(error);
        }
        let ts = crate::datetime::now_micros();
        self.active_txn = ActiveTxn::Write(Box::new(wtx));
        self.begin_timezone_transaction();
        self.txn_start_ts = Some(ts);

        let execution = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut values = Vec::with_capacity(parsed.len());
            for (stmt, params) in &parsed {
                let resolved = self.normalized(stmt);
                match resolved.and_then(|stmt| self.dispatch_clocked(db, &stmt, params)) {
                    Ok(value) => values.push(value),
                    Err(error) => {
                        if let ActiveTxn::Write(wtx) = self.active_txn.take() {
                            (*wtx).abort();
                        }
                        self.finish_timezone_transaction(false);
                        self.reset_txn_state();
                        try_drain_deferred_temp_drops(db);
                        return Err(error);
                    }
                }
            }
            let result = match self.active_txn.take() {
                ActiveTxn::Write(wtx) => {
                    let mut wtx = *wtx;
                    match crate::executor::helpers::drain_deferred_fk_checks(&mut wtx, &self.schema)
                    {
                        Ok(()) => {
                            executor::commit_with_ann_publication(wtx, &self.schema).map(|_| values)
                        }
                        Err(error) => {
                            wtx.abort();
                            Err(error)
                        }
                    }
                }
                _ => Err(SqlError::NoActiveTransaction),
            };
            self.finish_timezone_transaction(result.is_ok());
            self.reset_txn_state();
            try_drain_deferred_temp_drops(db);
            result
        }));
        if matches!(&execution, Ok(Err(_))) {
            if let Some(snapshot) = admission_snapshot.take() {
                self.schema.restore_snapshot(snapshot);
            }
        }
        match execution {
            Ok(result) => result,
            Err(payload) => {
                // Recovery ignores cancellation, not genuine
                // executor bugs. Never leave its private transaction or session
                // state reachable if a caller catches the original unwind.
                self.abort_active_txn(db);
                if let Some(snapshot) = admission_snapshot {
                    self.schema.restore_snapshot(snapshot);
                }
                std::panic::resume_unwind(payload)
            }
        }
    }

    /// `stmt` in the form it has for the current schema.
    fn normalized(&self, stmt: &Statement) -> Result<Statement> {
        let mut stmt = stmt.clone();
        executor::normalize_submitted(&self.schema, &mut stmt)?;
        Ok(stmt)
    }

    pub(crate) fn parse_and_cache(
        &mut self,
        normalized_key: String,
        gen: u64,
    ) -> Result<Option<Arc<Statement>>> {
        let stmt = Arc::new(executor::parse_normalized(&self.schema, &normalized_key)?);
        let param_count = parser::count_params(&stmt);
        let literal_bindings_safe = !self.schema.may_read_scoped_parameters();
        self.stmt_cache.put(
            normalized_key,
            CacheEntry {
                stmt: Arc::clone(&stmt),
                schema_gen: gen,
                param_count,
                compiled: None,
                literal_bindings_safe: Some(literal_bindings_safe),
            },
        );
        Ok(literal_bindings_safe.then_some(stmt))
    }

    /// The statement that `sql` was parsed as for the current schema, with the number of its
    /// parameters.
    fn known_statement(&mut self, sql: &str) -> Option<(Arc<Statement>, usize)> {
        let gen = self.schema.generation();
        let entry = self.stmt_cache.get(sql)?;
        (entry.schema_gen == gen).then(|| (Arc::clone(&entry.stmt), entry.param_count))
    }

    /// `get_or_parse` before the statement has a transaction, whose snapshot would bring the
    /// schema with it: a new statement may name what another connection has made since.
    fn parse_ahead(&mut self, db: &'a Database, sql: &str) -> Result<(Arc<Statement>, usize)> {
        if let Some(known) = self.known_statement(sql) {
            return Ok(known);
        }
        self.admit_schema_for_prepare(db)?;
        self.get_or_parse(sql)
    }

    pub(crate) fn get_or_parse(&mut self, sql: &str) -> Result<(Arc<Statement>, usize)> {
        if let Some(known) = self.known_statement(sql) {
            return Ok(known);
        }

        let gen = self.schema.generation();
        let stmt = Arc::new(executor::parse_normalized(&self.schema, sql)?);
        let param_count = parser::count_params(&stmt);

        let cacheable = !matches!(
            *stmt,
            Statement::CreateTable(_)
                | Statement::DropTable(_)
                | Statement::CreateIndex(_)
                | Statement::DropIndex(_)
                | Statement::CreateView(_)
                | Statement::DropView(_)
                | Statement::AlterTable(_)
        );

        if cacheable {
            self.stmt_cache.put(
                sql.to_string(),
                CacheEntry {
                    stmt: Arc::clone(&stmt),
                    schema_gen: gen,
                    param_count,
                    compiled: None,
                    literal_bindings_safe: None,
                },
            );
        }

        Ok((stmt, param_count))
    }

    pub(crate) fn execute_prepared(
        &mut self,
        db: &'a Database,
        stmt: &Statement,
        compiled: Option<&Arc<dyn executor::CompiledPlan>>,
        params: &[Value],
        collect: bool,
    ) -> Result<ExecutionResult> {
        if let Some(plan) = compiled {
            return self.run_compiled_in_txn(db, plan, stmt, params, collect);
        }
        self.dispatch(db, stmt, params)
    }

    fn run_compiled_in_txn(
        &mut self,
        db: &'a Database,
        plan: &Arc<dyn executor::CompiledPlan>,
        stmt: &Statement,
        params: &[Value],
        collect: bool,
    ) -> Result<ExecutionResult> {
        use executor::compile::ActiveTxnRef;
        self.guarded(db, AtTheDoor::Refuse, stmt, |conn| {
            // The guard installs and checks the current token before this
            // closure runs. A refused prepared mutation must not advance
            // the write transaction just because a savepoint is pending.
            if !conn.savepoint_stack.is_empty() && executor::stmt_mutates(stmt) {
                conn.capture_pending_snapshots()?;
            }
            // Fast collection proves that all projected and hidden expressions
            // are independent of the session scope, just like streaming.
            if collect {
                if let ActiveTxn::Read(rtx) = &mut conn.active_txn {
                    if let Some(result) = plan.try_collect(rtx, &conn.schema, stmt, params) {
                        return result.map(ExecutionResult::Query);
                    }
                }
            }
            // Only a positive compiled proof covers every interpreter fallback
            // and schema expression. Other plans retain the full statement scope.
            let context = if plan.can_skip_session_context() {
                None
            } else {
                let statement_timestamp = crate::datetime::now_micros();
                let transaction_timestamp = conn.txn_start_ts.unwrap_or(statement_timestamp);
                let timezone = conn.session_timezone.zone.clone();
                let jsonpath_context = conn.jsonpath_session_context(transaction_timestamp);
                Some((
                    statement_timestamp,
                    transaction_timestamp,
                    timezone,
                    jsonpath_context,
                ))
            };
            let schema = &conn.schema;
            let txn = match &mut conn.active_txn {
                ActiveTxn::Write(wtx) => ActiveTxnRef::Write(wtx.as_mut()),
                ActiveTxn::Read(rtx) => ActiveTxnRef::Read(rtx),
                ActiveTxn::None => {
                    return Err(SqlError::InvalidValue(
                        "compiled statement has no admitted transaction".into(),
                    ))
                }
            };
            let execute = || {
                if !plan.uses_scoped_params() {
                    plan.execute(schema, stmt, params, txn)
                } else {
                    crate::eval::with_scoped_params(params, || {
                        plan.execute(schema, stmt, params, txn)
                    })
                }
            };
            let Some((statement_timestamp, transaction_timestamp, timezone, jsonpath_context)) =
                context
            else {
                return execute();
            };
            crate::datetime::with_session_timezone(timezone, || {
                crate::datetime::with_statement_clock(Some(statement_timestamp), || {
                    if plan.needs_txn_clock() {
                        crate::datetime::with_txn_clock(Some(transaction_timestamp), || {
                            crate::json::with_jsonpath_session_context(jsonpath_context, execute)
                        })
                    } else {
                        crate::json::with_jsonpath_session_context(jsonpath_context, execute)
                    }
                })
            })
        })
    }

    /// Install and check cancellation around one statement, and refuse an
    /// explicit transaction when any mutating statement leaves a prefix. All
    /// three lanes call this; guarding one leaves the others unguarded.
    fn guarded<F>(
        &mut self,
        db: &'a Database,
        door: AtTheDoor,
        stmt: &Statement,
        run: F,
    ) -> Result<ExecutionResult>
    where
        F: FnOnce(&mut Self) -> Result<ExecutionResult>,
    {
        executor::guard_legacy_volatile_schema(&self.schema, stmt)?;
        // Retry before the statement so a tripped user token cannot strand
        // internal cleanup. If this connection owns the writer, the bounded
        // attempt simply defers until the post-statement retry below.
        try_drain_deferred_temp_drops(db);
        // Re-read per statement rather than captured at BEGIN. An explicit
        // transaction outlives many statements, so a token installed after it
        // opened would never reach it, and the token it opened with would go on
        // cancelling statements the caller has since moved past.
        let token = db.cancel_token();
        let mutates = executor::stmt_mutates(stmt);
        let explicit =
            door == AtTheDoor::Refuse && self.active_txn.is_active() && !self.statement_txn;
        if door == AtTheDoor::Refuse {
            if let Some(wtx) = self.active_txn.as_write_mut() {
                wtx.check_usable().map_err(SqlError::Storage)?;
            }
        }
        match &mut self.active_txn {
            ActiveTxn::Write(wtx) => wtx.set_cancel(token.clone()),
            ActiveTxn::Read(rtx) => rtx.set_cancel(token.clone()),
            ActiveTxn::None => {}
        }
        // At the door, because not every statement reaches a scan loop.
        if door == AtTheDoor::Refuse {
            if let Some(t) = &token {
                t.check().map_err(SqlError::Storage)?;
            }
        }
        let mutation_marker = if explicit && mutates {
            self.active_txn
                .as_write_mut()
                .map(|wtx| wtx.mutation_marker())
        } else {
            None
        };
        let timezone_before = if explicit && matches!(stmt, Statement::SetTimezone { .. }) {
            Some((
                self.session_timezone.clone(),
                self.transaction_timezone.clone(),
            ))
        } else {
            None
        };
        let mut outcome = if mutation_marker.is_some() {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(self))) {
                Ok(outcome) => outcome,
                Err(payload) => {
                    // A callback can panic between an in-place write and the
                    // transaction's mutation counter advancing. Any panic from
                    // an explicit mutator therefore poisons conservatively.
                    if let Some(wtx) = self.active_txn.as_write_mut() {
                        wtx.mark_failed();
                    }
                    std::panic::resume_unwind(payload)
                }
            }
        } else {
            run(self)
        };
        #[cfg(test)]
        trip_late_cancel_hook();
        // An explicit transaction has not committed, so a late cancel can still
        // be reported and the transaction refused. Autocommit is excluded:
        // checking after its commit would flag a write that is already durable.
        if explicit && outcome.is_ok() {
            if let Some(t) = &token {
                if let Err(err) = t.check() {
                    if let Some((timezone, transaction_timezone)) = timezone_before {
                        self.session_timezone = timezone;
                        self.transaction_timezone = transaction_timezone;
                    }
                    outcome = Err(SqlError::Storage(err));
                }
            }
        }
        // A failed statement with a changed marker left a prefix in its
        // explicit transaction. Errors before the first write remain
        // recoverable; autocommit has already committed or aborted internally.
        if let Some(marker) = mutation_marker {
            if let (Err(error), Some(wtx)) = (&outcome, self.active_txn.as_write_mut()) {
                if wtx.mutated_since(marker) {
                    executor::mark_write_statement_failed(wtx, error);
                }
            }
        }
        // COMMIT/ROLLBACK and autocommit statements may have released the
        // writer which made an earlier connection's destructor defer cleanup.
        try_drain_deferred_temp_drops(db);
        outcome
    }

    pub(crate) fn dispatch(
        &mut self,
        db: &'a Database,
        stmt: &Statement,
        params: &[Value],
    ) -> Result<ExecutionResult> {
        let door = if is_active_txn_control(stmt) {
            AtTheDoor::Admit
        } else {
            AtTheDoor::Refuse
        };
        self.with_statement_txn(db, stmt, |conn| {
            conn.guarded(db, door, stmt, |conn| {
                conn.dispatch_clocked(db, stmt, params)
            })
        })
    }

    fn dispatch_clocked(
        &mut self,
        db: &'a Database,
        stmt: &Statement,
        params: &[Value],
    ) -> Result<ExecutionResult> {
        let statement_timestamp = crate::datetime::now_micros();
        let transaction_timestamp = self.txn_start_ts.unwrap_or(statement_timestamp);
        let timezone = self.session_timezone.zone.clone();
        let jsonpath_context = self.jsonpath_session_context(transaction_timestamp);
        crate::datetime::with_session_timezone(timezone, || {
            crate::datetime::with_statement_clock(Some(statement_timestamp), || {
                crate::datetime::with_txn_clock(Some(transaction_timestamp), || {
                    crate::json::with_jsonpath_session_context(jsonpath_context, || {
                        crate::eval::with_scoped_params(params, || {
                            self.dispatch_inner(db, stmt, params)
                        })
                    })
                })
            })
        })
    }

    fn dispatch_inner(
        &mut self,
        db: &'a Database,
        stmt: &Statement,
        params: &[Value],
    ) -> Result<ExecutionResult> {
        match stmt {
            Statement::Begin { access_mode } => {
                if self.active_txn.is_active() {
                    return Err(SqlError::TransactionAlreadyActive);
                }
                let ts = crate::datetime::now_micros();
                match access_mode {
                    BeginAccessMode::ReadOnly => {
                        let mut rtx = db.begin_read();
                        self.schema.admit_read(db, &mut rtx)?;
                        self.active_txn = ActiveTxn::Read(rtx);
                    }
                    BeginAccessMode::ReadWrite | BeginAccessMode::Default => {
                        let mut wtx = db.begin_write().map_err(SqlError::Storage)?;
                        let _ = self.schema.admit_write(db, &mut wtx)?;
                        self.active_txn = ActiveTxn::Write(Box::new(wtx));
                    }
                }
                self.begin_timezone_transaction();
                self.txn_start_ts = Some(ts);
                Ok(ExecutionResult::Ok)
            }
            Statement::Commit => {
                let outcome = match self.active_txn.take() {
                    ActiveTxn::None => return Err(SqlError::NoActiveTransaction),
                    ActiveTxn::Write(wtx) => {
                        let mut wtx = *wtx;
                        match crate::executor::helpers::drain_deferred_fk_checks(
                            &mut wtx,
                            &self.schema,
                        ) {
                            Ok(()) => {
                                executor::commit_with_ann_publication(wtx, &self.schema).map(|_| ())
                            }
                            Err(e) => {
                                wtx.abort();
                                Err(e)
                            }
                        }
                    }
                    ActiveTxn::Read(_rtx) => Ok(()),
                };
                // A refused COMMIT ends the transaction as surely as a
                // successful one, so returning early would strand the frozen
                // clock, savepoint stack and rolled-back schema edits.
                self.finish_timezone_transaction(outcome.is_ok());
                self.reset_txn_state();
                match outcome {
                    Ok(()) => Ok(ExecutionResult::Ok),
                    Err(e) => {
                        self.restore_committed_schema(db)?;
                        Err(e)
                    }
                }
            }
            Statement::Rollback => {
                match self.active_txn.take() {
                    ActiveTxn::None => return Err(SqlError::NoActiveTransaction),
                    ActiveTxn::Write(wtx) => (*wtx).abort(),
                    ActiveTxn::Read(_) => {}
                }
                self.finish_timezone_transaction(false);
                self.reset_txn_state();
                self.restore_committed_schema(db)?;
                Ok(ExecutionResult::Ok)
            }
            Statement::Savepoint(name) => self.do_savepoint(name),
            Statement::ReleaseSavepoint(name) => self.do_release(name),
            Statement::RollbackTo(name) => self.do_rollback_to(name),
            Statement::SetTimezone { zone, local } => {
                self.set_session_timezone_impl(zone, *local)?;
                Ok(ExecutionResult::Ok)
            }
            Statement::CreateTable(ct) if ct.temporary => {
                if self.active_txn.is_read_only() {
                    return Err(SqlError::Unsupported(
                        "cannot execute mutating statement inside a read-only transaction".into(),
                    ));
                }
                let user_name = ct.name.clone();
                let prefixed = temp_storage_name(self.temp_id, &user_name);
                if self.schema.contains(&user_name) {
                    if ct.if_not_exists {
                        return Ok(ExecutionResult::Ok);
                    }
                    return Err(SqlError::TableAlreadyExists(user_name));
                }
                if self.active_txn.as_write_mut().is_some() {
                    self.capture_pending_snapshots()?;
                }
                let mut clone = ct.clone();
                clone.name = prefixed.clone();
                clone.temporary = false;
                let stmt_concrete = Statement::CreateTable(clone);
                let outcome = if let Some(wtx) = self.active_txn.as_write_mut() {
                    executor::execute_in_admitted_txn(
                        wtx,
                        &mut self.schema,
                        &stmt_concrete,
                        params,
                    )?
                } else {
                    executor::execute_bound(db, &mut self.schema, &stmt_concrete, params)?
                };
                self.schema
                    .register_temp_alias(&user_name, prefixed.clone());
                self.temp_table_names.push(prefixed);
                Ok(outcome)
            }
            Statement::Insert(ins) if self.active_txn.as_write_mut().is_some() => {
                self.capture_pending_snapshots()?;
                let wtx = self.active_txn.as_write_mut().unwrap();
                executor::exec_insert_in_admitted_txn(wtx, &self.schema, ins, params)
            }
            _ => {
                if self.active_txn.is_read_only() && executor::stmt_mutates(stmt) {
                    return Err(SqlError::Unsupported(
                        "cannot execute mutating statement inside a read-only transaction".into(),
                    ));
                }
                if self.active_txn.as_write_mut().is_some() && executor::stmt_mutates(stmt) {
                    self.capture_pending_snapshots()?;
                }
                let outcome = match &mut self.active_txn {
                    ActiveTxn::Write(wtx) => {
                        executor::execute_in_admitted_txn(wtx, &mut self.schema, stmt, params)?
                    }
                    ActiveTxn::Read(rtx) => {
                        executor::execute_with_admitted_read(rtx, &self.schema, stmt, params)?
                    }
                    ActiveTxn::None => executor::execute_bound(db, &mut self.schema, stmt, params)?,
                };
                if let Statement::DropTable(dt) = stmt {
                    self.schema.unregister_temp_alias(&dt.name);
                }
                Ok(outcome)
            }
        }
    }

    fn clear_savepoint_state(&mut self) {
        self.savepoint_stack.clear();
    }

    fn do_savepoint(&mut self, name: &str) -> Result<ExecutionResult> {
        if self.active_txn.as_write_mut().is_none() {
            return Err(SqlError::NoActiveTransaction);
        }

        let timezone_after_commit = self
            .transaction_timezone
            .as_ref()
            .map(|state| state.after_commit.clone())
            .unwrap_or_else(|| self.session_timezone.clone());

        self.savepoint_stack.push(SavepointEntry {
            name: name.to_string(),
            snapshot: None,
            timezone: self.session_timezone.clone(),
            timezone_after_commit,
        });

        Ok(ExecutionResult::Ok)
    }

    /// Begins the savepoints that no write has followed yet. They are the latest ones.
    fn capture_pending_snapshots(&mut self) -> Result<()> {
        let Some(wtx) = self.active_txn.as_write_mut() else {
            return Ok(());
        };
        let begun = |savepoint: &SavepointEntry| savepoint.snapshot.is_some();
        let pending = self.savepoint_stack.iter().rposition(begun);
        let pending = pending.map_or(0, |begun| begun + 1);
        for savepoint in &mut self.savepoint_stack[pending..] {
            savepoint.snapshot = Some(SavepointSnapshot {
                wtx_snap: wtx.begin_savepoint()?,
                schema_snap: self.schema.save_snapshot(),
                temp_table_names_len: self.temp_table_names.len(),
            });
        }
        Ok(())
    }

    /// The place of the latest savepoint with a name.
    fn find_savepoint(&self, name: &str) -> Result<usize> {
        if !self.active_txn.is_active() {
            return Err(SqlError::NoActiveTransaction);
        }
        self.savepoint_stack
            .iter()
            .rposition(|savepoint| savepoint.name == name)
            .ok_or_else(|| SqlError::SavepointNotFound(name.to_string()))
    }

    fn do_release(&mut self, name: &str) -> Result<ExecutionResult> {
        let at = self.find_savepoint(name)?;
        let released = self.savepoint_stack.drain(at..).next();
        let begun = released.and_then(|savepoint| savepoint.snapshot);
        if let (Some(snapshot), Some(wtx)) = (begun, self.active_txn.as_write_mut()) {
            wtx.release_savepoint(snapshot.wtx_snap);
        }
        Ok(ExecutionResult::Ok)
    }

    fn do_rollback_to(&mut self, name: &str) -> Result<ExecutionResult> {
        let at = self.find_savepoint(name)?;
        self.savepoint_stack.truncate(at + 1);
        let entry = &self.savepoint_stack[at];
        if let (Some(snapshot), Some(wtx)) = (&entry.snapshot, self.active_txn.as_write_mut()) {
            wtx.restore_snapshot(snapshot.wtx_snap.clone())?;
            self.schema.restore_snapshot(snapshot.schema_snap.clone());
            self.temp_table_names
                .truncate(snapshot.temp_table_names_len);
        }
        self.session_timezone = entry.timezone.clone();
        if let Some(transaction) = &mut self.transaction_timezone {
            transaction.after_commit = entry.timezone_after_commit.clone();
        }
        Ok(ExecutionResult::Ok)
    }
}

impl<'a> Drop for Connection<'a> {
    fn drop(&mut self) {
        let (temp_names, active_txn) = {
            let mut inner = self.inner.borrow_mut();
            (
                std::mem::take(&mut inner.temp_table_names),
                inner.active_txn.take(),
            )
        };
        // An explicit transaction owns the single-writer slot; drop it first or
        // begin_write fails and leaves TEMP tables behind. Dropping also aborts
        // uncommitted work, which is the expected close behavior.
        drop(active_txn);
        defer_temp_drops(self.db, temp_names);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use citadel::{Argon2Profile, DatabaseBuilder};

    #[test]
    fn active_transaction_layout_keeps_read_state_inline() {
        let read_bytes = std::mem::size_of::<citadel_txn::read_txn::ReadTxn<'_>>();
        let active_bytes = std::mem::size_of::<ActiveTxn<'_>>();
        assert!(active_bytes <= read_bytes + std::mem::align_of::<ActiveTxn<'_>>());
    }

    fn fresh_db(dir: &std::path::Path) -> citadel::Database {
        DatabaseBuilder::new(dir.join("t.db"))
            .passphrase(b"test-passphrase")
            .argon2_profile(Argon2Profile::Iot)
            .create()
            .unwrap()
    }

    fn compiled_skips_context(conn: &Connection<'_>, sql: &str) -> bool {
        let stmt = parser::parse_sql(sql).unwrap();
        executor::compile::compile(&conn.inner.borrow().schema, &stmt)
            .is_some_and(|plan| plan.can_skip_session_context())
    }

    #[test]
    fn compiled_update_context_proof_excludes_schema_side_effects_and_general_plans() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, d INTEGER GENERATED ALWAYS AS (a*2+1) STORED)").unwrap();
        for sql in [
            "UPDATE t SET a=a+$1 WHERE id=$2",
            "UPDATE t SET a=COALESCE(a,$1) WHERE id >= $2 RETURNING a,d",
            "SELECT a FROM t",
        ] {
            assert!(compiled_skips_context(&conn, sql), "{sql}");
        }
        for sql in [
            "UPDATE t SET id=$1 WHERE id=$2",
            "UPDATE t SET a=a+1 WHERE CURRENT_TIMESTAMP IS NOT NULL",
            "UPDATE t SET a=a+1 WHERE id=1 RETURNING CURRENT_DATE",
            "UPDATE t SET a=(SELECT 1) WHERE id=1",
            "DELETE FROM t WHERE id=1",
            "SELECT CURRENT_DATE FROM t",
            "INSERT INTO t(id,a) SELECT id,a FROM t",
        ] {
            assert!(!compiled_skips_context(&conn, sql), "{sql}");
        }
        for sql in [
            "CREATE TABLE checked (id INTEGER PRIMARY KEY, a INTEGER CHECK(a>0), b INTEGER)",
            "CREATE TABLE parent (id INTEGER PRIMARY KEY, a INTEGER UNIQUE, b INTEGER)",
            "CREATE TABLE child (id INTEGER PRIMARY KEY, a INTEGER REFERENCES parent(a), b INTEGER)",
            "CREATE TABLE indexed (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
            "CREATE INDEX a_index ON indexed(a)",
            "CREATE TABLE triggered (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
            "CREATE TABLE audit (id INTEGER PRIMARY KEY, at TIMESTAMP)",
            "CREATE TRIGGER track_update AFTER UPDATE ON triggered BEGIN INSERT INTO audit VALUES (NEW.id, CURRENT_TIMESTAMP); END",
            "CREATE TABLE defaults (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, d DATE DEFAULT CURRENT_DATE)",
        ] {
            conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        // In each table something depends on a. Only the last two have it depend on any change.
        for (table, skips_for_a, skips_for_b) in [
            ("checked", true, true),
            ("parent", false, true),
            ("child", false, true),
            ("indexed", true, true),
            ("triggered", false, false),
            ("defaults", false, false),
        ] {
            for (column, expected) in [("a", skips_for_a), ("b", skips_for_b)] {
                let sql = format!("UPDATE {table} SET {column}={column}+$1 WHERE id=$2");
                assert_eq!(compiled_skips_context(&conn, &sql), expected, "{sql}");
            }
        }
    }

    #[test]
    fn pure_prepared_update_preserves_parameters_generated_rhs_and_savepoint_fallbacks() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, d INTEGER GENERATED ALWAYS AS (a*2+b) STORED)").unwrap();
        conn.execute("INSERT INTO t(id,a,b) VALUES (1,2,10),(2,NULL,20)")
            .unwrap();
        let point = conn
            .prepare("UPDATE t SET a=a+$1,b=a WHERE id=$2 RETURNING a,b,d")
            .unwrap();
        let range = conn
            .prepare("UPDATE t SET a=COALESCE(a,0)+$1,b=a WHERE id >= $2 RETURNING a,b,d")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        let timestamp = crate::datetime::parse_timestamp("2024-01-01T00:30:00Z").unwrap();
        conn.inner.borrow_mut().txn_start_ts = Some(timestamp);
        conn.set_session_timezone("America/New_York").unwrap();
        crate::eval::with_scoped_params(&[Value::Integer(99), Value::Integer(99)], || {
            assert_eq!(
                point
                    .query_collect(&[Value::Integer(3), Value::Integer(1)])
                    .unwrap()
                    .rows,
                vec![vec![
                    Value::Integer(5),
                    Value::Integer(2),
                    Value::Integer(12)
                ]]
            );
            assert_eq!(
                crate::eval::resolve_scoped_param(1).unwrap(),
                Value::Integer(99)
            );
            assert_eq!(
                point
                    .query_collect(&[Value::Integer(3), Value::Integer(2)])
                    .unwrap()
                    .rows,
                vec![vec![Value::Null; 3]]
            );
            assert!(point
                .query_collect(&[Value::Integer(1), Value::Integer(9)])
                .unwrap()
                .rows
                .is_empty());
            // A non-integer bound declines the point key encoding and executes
            // the general RETURNING path with the same context-free predicate.
            assert!(point
                .query_collect(&[Value::Integer(1), Value::Null])
                .unwrap()
                .rows
                .is_empty());
        });
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, None);
        conn.execute("SAVEPOINT before_range").unwrap();
        conn.set_session_timezone("+05:30").unwrap();
        assert_eq!(
            range
                .query_collect(&[Value::Integer(1), Value::Integer(1)])
                .unwrap()
                .rows,
            vec![
                vec![Value::Integer(6), Value::Integer(5), Value::Integer(17)],
                vec![Value::Integer(1), Value::Null, Value::Null]
            ]
        );
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, None);
        conn.execute("ROLLBACK TO before_range").unwrap();
        assert_eq!(
            conn.query("SELECT a,b,d FROM t ORDER BY id").unwrap().rows,
            vec![
                vec![Value::Integer(5), Value::Integer(2), Value::Integer(12)],
                vec![Value::Null; 3]
            ]
        );
        conn.execute("ROLLBACK").unwrap();
        assert_eq!(
            conn.query("SELECT a,b,d FROM t ORDER BY id").unwrap().rows,
            vec![
                vec![Value::Integer(2), Value::Integer(10), Value::Integer(14)],
                vec![Value::Null, Value::Integer(20), Value::Null]
            ]
        );
    }

    #[test]
    fn prepared_context_proof_recompiles_after_added_lazy_default() {
        use jiff::civil::date;
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1,2)").unwrap();
        let sql = "UPDATE t SET a=a+$1 WHERE id=1";
        let update = conn.prepare(sql).unwrap();
        assert!(compiled_skips_context(&conn, sql));
        conn.execute("BEGIN").unwrap();
        let timestamp = crate::datetime::parse_timestamp("2024-01-01T00:30:00Z").unwrap();
        conn.inner.borrow_mut().txn_start_ts = Some(timestamp);
        conn.set_session_timezone("-12:00").unwrap();
        update.execute(&[Value::Integer(1)]).unwrap();
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, None);
        conn.execute("ALTER TABLE t ADD COLUMN day DATE DEFAULT CURRENT_DATE")
            .unwrap();
        assert!(!compiled_skips_context(&conn, sql));
        conn.set_session_timezone("+14:00").unwrap();
        update.execute(&[Value::Integer(1)]).unwrap();
        assert_eq!(
            conn.inner.borrow().session_timezone.date_cache,
            Some((timestamp, date(2024, 1, 1)))
        );
        conn.set_session_timezone("-12:00").unwrap();
        // The first post-ALTER update materializes the hidden default once.
        assert_eq!(
            conn.query("SELECT day FROM t").unwrap().rows,
            vec![vec![Value::Date(
                crate::datetime::parse_date("2024-01-01").unwrap()
            )]]
        );
        conn.execute("ROLLBACK").unwrap();
        assert!(compiled_skips_context(&conn, sql));
        conn.execute("BEGIN").unwrap();
        conn.set_session_timezone("UTC").unwrap();
        update.execute(&[Value::Integer(1)]).unwrap();
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, None);
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn compiled_insert_context_proof_excludes_side_effects_and_general_plans() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE plain (id INTEGER NOT NULL PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE generated (id INTEGER PRIMARY KEY, a INTEGER, g INTEGER GENERATED ALWAYS AS (a*2+1) STORED)").unwrap();
        for sql in [
            "INSERT INTO plain(id,val) VALUES ($1,'v')",
            "INSERT INTO generated(id,a) VALUES ($1,$2)",
        ] {
            assert!(compiled_skips_context(&conn, sql), "{sql}");
        }
        for sql in [
            "INSERT INTO plain(id,val) VALUES ($1,'v') RETURNING id",
            "INSERT INTO plain(id,val) VALUES ($1,'v') ON CONFLICT DO NOTHING",
            "INSERT INTO plain(id,val) SELECT id,val FROM plain",
            "INSERT INTO generated(id,a) VALUES ($1,LENGTH($2))",
        ] {
            assert!(!compiled_skips_context(&conn, sql), "{sql}");
        }
        for ddl in [
            "CREATE TABLE checked (id INTEGER PRIMARY KEY, a INTEGER CHECK(a>0))",
            "CREATE TABLE parent (id INTEGER PRIMARY KEY, a INTEGER)",
            "CREATE TABLE child (id INTEGER PRIMARY KEY, a INTEGER REFERENCES parent(id))",
            "CREATE TABLE indexed (id INTEGER PRIMARY KEY, a INTEGER)",
            "CREATE INDEX insert_a_index ON indexed(a)",
            "CREATE TABLE row_triggered (id INTEGER PRIMARY KEY, a INTEGER)",
            "CREATE TABLE statement_triggered (id INTEGER PRIMARY KEY, a INTEGER)",
            "CREATE TABLE insert_audit (id INTEGER PRIMARY KEY, at TIMESTAMP)",
            "CREATE TRIGGER track_row_insert AFTER INSERT ON row_triggered BEGIN INSERT INTO insert_audit VALUES (NEW.id, CURRENT_TIMESTAMP); END",
            "CREATE TRIGGER track_statement_insert AFTER INSERT ON statement_triggered FOR EACH STATEMENT BEGIN INSERT INTO insert_audit VALUES (1, CURRENT_TIMESTAMP); END",
            "CREATE TABLE defaults (id INTEGER PRIMARY KEY, a INTEGER, day DATE DEFAULT CURRENT_DATE)",
        ] {
            conn.execute(ddl).unwrap();
        }
        for table in [
            "checked",
            "parent",
            "child",
            "indexed",
            "row_triggered",
            "statement_triggered",
            "defaults",
        ] {
            let sql = format!("INSERT INTO {table}(id,a) VALUES ($1,$2)");
            assert!(!compiled_skips_context(&conn, &sql), "{sql}");
        }
        assert!(!compiled_skips_context(
            &conn,
            "INSERT INTO defaults(id,a,day) VALUES ($1,$2,DATE('2024-01-01'))"
        ));
    }

    #[test]
    fn compiled_insert_context_preserves_coercion_errors_and_savepoint_fallbacks() {
        for strict in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = fresh_db(dir.path());
            let conn = Connection::open(&db).unwrap();
            for table in ["compiled", "interpreted"] {
                conn.execute(&format!(
                    "CREATE TABLE {table} (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, g INTEGER GENERATED ALWAYS AS (a*2+1) STORED){}",
                    if strict { " STRICT" } else { "" }
                ))
                .unwrap();
            }
            let sql = "INSERT INTO compiled(id,a) VALUES ($1,$2)";
            let insert = conn.prepare(sql).unwrap();
            assert!(compiled_skips_context(&conn, sql));
            let interpreted =
                parser::parse_sql("INSERT INTO interpreted(id,a) VALUES ($1,$2)").unwrap();
            conn.execute("BEGIN").unwrap();
            conn.execute("SAVEPOINT before_inserts").unwrap();
            let cases = [
                [Value::Integer(1), Value::Integer(3)],
                [Value::Text("2".into()), Value::Text("4".into())],
                [Value::Integer(3), Value::Null],
                [Value::Integer(1), Value::Integer(9)],
                [Value::Integer(4), Value::Text("not-an-integer".into())],
                [Value::Null, Value::Integer(9)],
                [Value::Integer(4), Value::Integer(7)],
                [Value::Integer(5), Value::Integer(i64::MAX)],
                [Value::Integer(5), Value::Integer(8)],
                [Value::Real(6.0), Value::Real(4.0)],
                [Value::Integer(7), Value::Boolean(true)],
            ];
            for (index, params) in cases.iter().enumerate() {
                conn.set_session_timezone(if index % 2 == 0 { "+14:00" } else { "-12:00" })
                    .unwrap();
                let actual = crate::eval::with_scoped_params(
                    &[Value::Integer(99), Value::Integer(99)],
                    || {
                        let result = insert.execute(params).map_err(|error| error.to_string());
                        assert_eq!(
                            crate::eval::resolve_scoped_param(1).unwrap(),
                            Value::Integer(99)
                        );
                        result
                    },
                );
                // Neither the template nor any typed fallback needs context.
                assert_eq!(conn.inner.borrow().session_timezone.date_cache, None);
                let expected = conn
                    .inner
                    .borrow_mut()
                    .dispatch(&db, &interpreted, params)
                    .map(|result| match result {
                        ExecutionResult::RowsAffected(count) => count,
                        _ => panic!("expected affected row count"),
                    })
                    .map_err(|error| error.to_string());
                assert_eq!(actual, expected, "strict={strict}, case={index}");
            }
            let mut expected = vec![
                vec![Value::Integer(1), Value::Integer(3), Value::Integer(7)],
                vec![Value::Integer(3), Value::Null, Value::Null],
                vec![Value::Integer(4), Value::Integer(7), Value::Integer(15)],
                vec![Value::Integer(5), Value::Integer(8), Value::Integer(17)],
                vec![Value::Integer(6), Value::Integer(4), Value::Integer(9)],
                vec![Value::Integer(7), Value::Integer(1), Value::Integer(3)],
            ];
            // STRICT accepts canonical numeric text; ordinary coercion does not.
            if strict {
                expected.insert(
                    1,
                    vec![Value::Integer(2), Value::Integer(4), Value::Integer(9)],
                );
            }
            for table in ["compiled", "interpreted"] {
                assert_eq!(
                    conn.query(&format!("SELECT id,a,g FROM {table} ORDER BY id"))
                        .unwrap()
                        .rows,
                    expected
                );
            }
            conn.execute("ROLLBACK TO before_inserts").unwrap();
            assert!(conn
                .query("SELECT * FROM compiled")
                .unwrap()
                .rows
                .is_empty());
            assert!(conn
                .query("SELECT * FROM interpreted")
                .unwrap()
                .rows
                .is_empty());
            conn.execute("ROLLBACK").unwrap();
        }
    }

    #[test]
    fn insert_column_bindings_preserve_name_generated_and_width_error_order() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (k TEXT NOT NULL PRIMARY KEY, c INTEGER, g INTEGER GENERATED ALWAYS AS (c*2) STORED)").unwrap();
        conn.execute("BEGIN").unwrap();
        for (sql, expected) in [
            (
                "INSERT INTO t(g,missing) VALUES (1/0)",
                SqlError::ColumnNotFound("missing".into()),
            ),
            (
                "INSERT INTO t(missing,g) VALUES (1/0)",
                SqlError::ColumnNotFound("missing".into()),
            ),
            (
                "INSERT INTO t VALUES ('bad',1)",
                SqlError::CannotInsertIntoGeneratedColumn("g".into()),
            ),
            (
                "INSERT INTO t(k,g) VALUES ('bad')",
                SqlError::CannotInsertIntoGeneratedColumn("g".into()),
            ),
            (
                "INSERT INTO t(k,c) VALUES ('bad',1,1/0)",
                SqlError::InvalidValue("expected 2 values, got 3".into()),
            ),
            (
                "INSERT INTO t(k,c) VALUES ('bad')",
                SqlError::InvalidValue("expected 2 values, got 1".into()),
            ),
        ] {
            for prepared in [false, true] {
                let error = if prepared {
                    let run = conn.prepare(sql).and_then(|stmt| stmt.execute(&[]));
                    run.unwrap_err()
                } else {
                    let stmt = parser::parse_sql(sql).unwrap();
                    conn.inner
                        .borrow_mut()
                        .dispatch(&db, &stmt, &[])
                        .unwrap_err()
                };
                assert_eq!(
                    std::mem::discriminant(&error),
                    std::mem::discriminant(&expected),
                    "{sql}; prepared={prepared}: {error}"
                );
                assert_eq!(error.to_string(), expected.to_string(), "{sql}");
            }
        }
        // Metadata failures neither write a prefix nor poison the transaction.
        conn.prepare("INSERT INTO t(k,c) VALUES ($1,$2)")
            .unwrap()
            .execute(&[Value::Text("ok".into()), Value::Integer(3)])
            .unwrap();
        conn.execute("COMMIT").unwrap();
        assert_eq!(
            conn.query("SELECT k,c,g FROM t").unwrap().rows,
            vec![vec![
                Value::Text("ok".into()),
                Value::Integer(3),
                Value::Integer(6)
            ]]
        );
    }

    #[test]
    fn insert_column_bindings_reprepare_width_and_preserve_reordered_scratch() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (k TEXT NOT NULL PRIMARY KEY, c INTEGER)")
            .unwrap();
        let implicit = conn.prepare("INSERT INTO t VALUES ($1,$2)").unwrap();
        let reordered = conn.prepare("INSERT INTO t(c,k) VALUES ($1,$2)").unwrap();
        conn.execute("BEGIN").unwrap();
        implicit
            .execute(&[Value::Text("before".into()), Value::Integer(2)])
            .unwrap();
        reordered
            .execute(&[Value::Integer(3), Value::Text("before_reordered".into())])
            .unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN d INTEGER DEFAULT 7")
            .unwrap();
        let error = implicit
            .execute(&[Value::Text("bad_width".into()), Value::Integer(99)])
            .unwrap_err();
        assert!(matches!(error, SqlError::InvalidValue(message)
            if message == "expected 3 values, got 2"));
        reordered
            .execute(&[Value::Integer(10), Value::Text("prepared_a".into())])
            .unwrap();
        let stmt = parser::parse_sql("INSERT INTO t(d,k,c) VALUES ($1,$2,$3)").unwrap();
        let uncached = conn.inner.borrow_mut().dispatch(
            &db,
            &stmt,
            &[
                Value::Integer(50),
                Value::Text("uncached".into()),
                Value::Integer(20),
            ],
        );
        assert!(matches!(
            uncached.unwrap(),
            ExecutionResult::RowsAffected(1)
        ));
        reordered
            .execute(&[Value::Integer(11), Value::Text("prepared_b".into())])
            .unwrap();
        conn.execute("COMMIT").unwrap();
        let expected: Vec<_> = [
            ("before", 2, 7),
            ("before_reordered", 3, 7),
            ("prepared_a", 10, 7),
            ("prepared_b", 11, 7),
            ("uncached", 20, 50),
        ]
        .into_iter()
        .map(|(key, c, d)| {
            vec![
                Value::Text(key.into()),
                Value::Integer(c),
                Value::Integer(d),
            ]
        })
        .collect();
        assert_eq!(
            conn.query("SELECT k,c,d FROM t ORDER BY k").unwrap().rows,
            expected
        );
    }

    #[test]
    fn compiled_insert_context_recompiles_after_default_and_trigger_ddl() {
        use jiff::civil::date;
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)")
            .unwrap();
        conn.execute("CREATE TABLE audit (id INTEGER PRIMARY KEY, day DATE)")
            .unwrap();
        let sql = "INSERT INTO t(id,a) VALUES ($1,$2)";
        let insert = conn.prepare(sql).unwrap();
        assert!(compiled_skips_context(&conn, sql));
        conn.execute("BEGIN").unwrap();
        let timestamp = crate::datetime::parse_timestamp("2024-01-01T00:30:00Z").unwrap();
        conn.inner.borrow_mut().txn_start_ts = Some(timestamp);
        conn.execute("ALTER TABLE t ADD COLUMN day DATE DEFAULT CURRENT_DATE")
            .unwrap();
        assert!(!compiled_skips_context(&conn, sql));
        conn.set_session_timezone("-12:00").unwrap();
        insert
            .execute(&[Value::Integer(1), Value::Integer(2)])
            .unwrap();
        assert_eq!(
            conn.inner.borrow().session_timezone.date_cache,
            Some((timestamp, date(2023, 12, 31)))
        );
        assert_eq!(
            conn.query("SELECT day FROM t").unwrap().rows,
            vec![vec![Value::Date(
                crate::datetime::parse_date("2023-12-31").unwrap()
            )]]
        );
        conn.execute("ROLLBACK").unwrap();
        assert!(compiled_skips_context(&conn, sql));
        conn.execute("BEGIN").unwrap();
        conn.inner.borrow_mut().txn_start_ts = Some(timestamp);
        conn.execute("CREATE TRIGGER track_insert AFTER INSERT ON t BEGIN INSERT INTO audit VALUES (NEW.id,CURRENT_DATE); END").unwrap();
        assert!(!compiled_skips_context(&conn, sql));
        conn.set_session_timezone("+14:00").unwrap();
        insert
            .execute(&[Value::Integer(2), Value::Integer(3)])
            .unwrap();
        assert_eq!(
            conn.inner.borrow().session_timezone.date_cache,
            Some((timestamp, date(2024, 1, 1)))
        );
        assert_eq!(
            conn.query("SELECT day FROM audit").unwrap().rows,
            vec![vec![Value::Date(
                crate::datetime::parse_date("2024-01-01").unwrap()
            )]]
        );
        conn.execute("ROLLBACK").unwrap();
        assert!(compiled_skips_context(&conn, sql));
    }

    #[test]
    fn compiled_insert_context_recompiles_after_temp_replacement() {
        use jiff::civil::date;
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TEMPORARY TABLE replaced (id INTEGER PRIMARY KEY, a INTEGER)")
            .unwrap();
        let sql = "INSERT INTO replaced(id,a) VALUES ($1,$2)";
        let insert = conn.prepare(sql).unwrap();
        assert!(compiled_skips_context(&conn, sql));
        conn.execute("DROP TABLE replaced").unwrap();
        conn.execute("CREATE TEMPORARY TABLE replaced (id INTEGER PRIMARY KEY, a INTEGER, day DATE DEFAULT CURRENT_DATE)").unwrap();
        conn.execute("BEGIN").unwrap();
        let timestamp = crate::datetime::parse_timestamp("2024-01-01T00:30:00Z").unwrap();
        conn.inner.borrow_mut().txn_start_ts = Some(timestamp);
        conn.set_session_timezone("-12:00").unwrap();
        insert
            .execute(&[Value::Integer(1), Value::Integer(2)])
            .unwrap();
        assert_eq!(
            conn.inner.borrow().session_timezone.date_cache,
            Some((timestamp, date(2023, 12, 31)))
        );
        assert_eq!(
            conn.query("SELECT day FROM replaced").unwrap().rows,
            vec![vec![Value::Date(
                crate::datetime::parse_date("2023-12-31").unwrap()
            )]]
        );
        conn.execute("COMMIT").unwrap();
        conn.execute("DROP TABLE replaced").unwrap();
        conn.execute("CREATE TABLE replaced (id INTEGER PRIMARY KEY, a INTEGER)")
            .unwrap();
        assert!(compiled_skips_context(&conn, sql));
        conn.execute("BEGIN").unwrap();
        conn.set_session_timezone("+14:00").unwrap();
        insert
            .execute(&[Value::Integer(2), Value::Integer(3)])
            .unwrap();
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, None);
        assert_eq!(
            conn.query("SELECT id,a FROM replaced").unwrap().rows,
            vec![vec![Value::Integer(2), Value::Integer(3)]]
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn session_timezone_date_cache_tracks_exact_instants_and_local_midnight() {
        use jiff::civil::date;

        for (zone_name, instants) in [
            (
                "UTC",
                vec![
                    ("2023-12-31T23:59:59.999999Z", date(2023, 12, 31)),
                    ("2024-01-01T00:00:00Z", date(2024, 1, 1)),
                ],
            ),
            (
                "+05:30",
                vec![
                    ("2023-12-31T18:29:59.999999Z", date(2023, 12, 31)),
                    ("2023-12-31T18:30:00Z", date(2024, 1, 1)),
                ],
            ),
            (
                "America/New_York",
                vec![
                    ("2024-01-15T04:30:00Z", date(2024, 1, 14)),
                    ("2024-07-15T04:30:00Z", date(2024, 7, 15)),
                    ("2024-03-10T04:59:59.999999Z", date(2024, 3, 9)),
                    ("2024-03-10T05:00:00Z", date(2024, 3, 10)),
                    ("2024-11-03T03:59:59.999999Z", date(2024, 11, 2)),
                    ("2024-11-03T04:00:00Z", date(2024, 11, 3)),
                ],
            ),
        ] {
            let mut timezone = SessionTimezone::new(
                zone_name.to_owned(),
                crate::datetime::resolve_timezone(zone_name).unwrap(),
            );
            assert_eq!(timezone.date_cache, None);
            for (instant, expected) in instants {
                let timestamp = crate::datetime::parse_timestamp(instant).unwrap();
                assert_eq!(
                    timezone.date_at(timestamp),
                    expected,
                    "{zone_name}: {instant}"
                );
                assert_eq!(timezone.date_cache, Some((timestamp, expected)));
                assert_eq!(timezone.date_at(timestamp), expected);
                // A transaction/savepoint copy owns the same immutable zone.
                let mut restored = timezone.clone();
                assert_eq!(restored.date_cache, timezone.date_cache);
                assert_eq!(restored.date_at(timestamp), expected);
            }
        }
    }

    #[test]
    fn jsonpath_date_cache_follows_timezone_and_savepoint_restoration() {
        use jiff::civil::date;

        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE clock_items (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO clock_items VALUES (1, 0)")
            .unwrap();
        let update = conn
            .prepare(
                "UPDATE clock_items SET n = n + 1 WHERE id = 1 AND CURRENT_TIMESTAMP IS NOT NULL",
            )
            .unwrap();
        conn.execute("SET TIME ZONE '+05:30'").unwrap();
        conn.execute("BEGIN").unwrap();
        let timestamp = crate::datetime::parse_timestamp("2024-01-01T00:30:00Z").unwrap();
        conn.inner.borrow_mut().txn_start_ts = Some(timestamp);
        for _ in 0..3 {
            assert_eq!(update.execute(&[]).unwrap(), 1);
            assert_eq!(
                conn.inner.borrow().session_timezone.date_cache,
                Some((timestamp, date(2024, 1, 1)))
            );
        }

        conn.set_session_timezone("-07:00").unwrap();
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, None);
        update.execute(&[]).unwrap();
        let saved_date = Some((timestamp, date(2023, 12, 31)));
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, saved_date);
        assert!(conn.set_session_timezone("Definitely/Not_A_Zone").is_err());
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, saved_date);

        conn.execute("SAVEPOINT before_local").unwrap();
        conn.execute("SET LOCAL TIME ZONE '+10:00'").unwrap();
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, None);
        update.execute(&[]).unwrap();
        assert_eq!(
            conn.inner.borrow().session_timezone.date_cache,
            Some((timestamp, date(2024, 1, 1)))
        );
        conn.execute("ROLLBACK TO before_local").unwrap();
        assert_eq!(conn.session_timezone(), "-07:00");
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, saved_date);
        update.execute(&[]).unwrap();
        assert_eq!(conn.inner.borrow().session_timezone.date_cache, saved_date);

        conn.execute("SET LOCAL TIME ZONE '+10:00'").unwrap();
        update.execute(&[]).unwrap();
        assert_eq!(
            conn.inner.borrow().session_timezone.date_cache,
            Some((timestamp, date(2024, 1, 1)))
        );
        conn.execute("COMMIT").unwrap();
        assert_eq!(conn.txn_start_ts(), None);
        assert_eq!(conn.session_timezone(), "-07:00");
        // Compare with the statement's own clock so the autocommit assertion
        // does not depend on elapsed time or the wall clock's current value.
        let autocommit = conn
            .prepare(
                "UPDATE clock_items SET n = n + 1 WHERE id = 1 RETURNING STATEMENT_TIMESTAMP()",
            )
            .unwrap()
            .query_collect(&[])
            .unwrap();
        let Value::Timestamp(statement_timestamp) = &autocommit.rows[0][0] else {
            panic!("expected the autocommit statement timestamp");
        };
        {
            let inner = conn.inner.borrow();
            let (cached_timestamp, actual_date) = inner.session_timezone.date_cache.unwrap();
            assert_eq!(cached_timestamp, *statement_timestamp);
            assert_eq!(
                actual_date,
                jiff::Timestamp::from_microsecond(*statement_timestamp)
                    .unwrap()
                    .to_zoned(inner.session_timezone.zone.clone())
                    .date()
            );
        }

        conn.execute("BEGIN").unwrap();
        let next_timestamp = crate::datetime::parse_timestamp("2024-07-01T06:30:00Z").unwrap();
        conn.inner.borrow_mut().txn_start_ts = Some(next_timestamp);
        update.execute(&[]).unwrap();
        assert_eq!(
            conn.inner.borrow().session_timezone.date_cache,
            Some((next_timestamp, date(2024, 6, 30)))
        );
        conn.execute("SET LOCAL TIME ZONE UTC").unwrap();
        update.execute(&[]).unwrap();
        assert_eq!(
            conn.inner.borrow().session_timezone.date_cache,
            Some((next_timestamp, date(2024, 7, 1)))
        );
        conn.execute("ROLLBACK").unwrap();
        assert_eq!(conn.txn_start_ts(), None);
        assert_eq!(conn.session_timezone(), "-07:00");
    }

    #[test]
    fn prepared_jsonpath_date_cache_uses_transaction_date_across_dst_changes() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.set_session_timezone("America/New_York").unwrap();
        let prepared = conn
            .prepare(
                "SELECT CAST(JSONB_PATH_QUERY_FIRST_TZ(\
                CAST('\"12:00:00\"' AS JSONB), '$.time_tz().string()') AS TEXT), \
                CURRENT_TIMESTAMP, LOCALTIMESTAMP, CURRENT_DATE, CURRENT_TIME",
            )
            .unwrap();
        for (instant, expected_time, expected_local) in [
            (
                "2024-03-10T04:59:59.999999Z",
                "\"12:00:00-05:00\"",
                "2024-03-09 23:59:59.999999",
            ),
            (
                "2024-03-10T05:00:00Z",
                "\"12:00:00-04:00\"",
                "2024-03-10 00:00:00",
            ),
            (
                "2024-11-03T03:59:59.999999Z",
                "\"12:00:00-04:00\"",
                "2024-11-02 23:59:59.999999",
            ),
            (
                "2024-11-03T04:00:00Z",
                "\"12:00:00-05:00\"",
                "2024-11-03 00:00:00",
            ),
        ] {
            conn.execute("BEGIN READ ONLY").unwrap();
            let timestamp = crate::datetime::parse_timestamp(instant).unwrap();
            let local_timestamp = crate::datetime::parse_timestamp(expected_local).unwrap();
            let (local_date, local_time) = crate::datetime::ts_split(local_timestamp);
            conn.inner.borrow_mut().txn_start_ts = Some(timestamp);
            for _ in 0..2 {
                assert_eq!(
                    prepared.query_collect(&[]).unwrap().rows,
                    vec![vec![
                        Value::Text(expected_time.into()),
                        Value::Timestamp(timestamp),
                        Value::Timestamp(local_timestamp),
                        Value::Date(local_date),
                        Value::Time(local_time),
                    ]],
                    "{instant}"
                );
            }
            conn.execute("COMMIT").unwrap();
        }
    }

    fn install_sorting_insert_trigger(conn: &Connection<'_>) {
        conn.execute("CREATE TABLE sort_input (id INTEGER PRIMARY KEY, label TEXT)")
            .unwrap();
        conn.execute("INSERT INTO sort_input VALUES (1, 'charlie'), (2, 'alpha'), (3, 'bravo')")
            .unwrap();
        conn.execute("CREATE TABLE sort_sink (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute(
            "CREATE TRIGGER sort_after_insert AFTER INSERT ON sort_sink FOR EACH ROW \
             BEGIN SELECT label FROM sort_input ORDER BY label; END",
        )
        .unwrap();
    }

    #[test]
    fn bounded_select_rejects_overflow_before_length_or_projection_can_materialize_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        let body = "x".repeat(citadel_core::MAX_INLINE_VALUE_SIZE + 1);
        conn.execute_params(
            "INSERT INTO docs VALUES (1, $1)",
            &[Value::Text(body.clone().into())],
        )
        .unwrap();
        let budget = ReadBudget::new(body.len(), body.len() * 4);

        for sql in [
            "SELECT LENGTH(body) FROM docs WHERE id = 1",
            "SELECT id FROM docs WHERE id = 1",
        ] {
            let err = conn.query_params_bounded(sql, &[], &budget).unwrap_err();
            assert!(matches!(
                err,
                SqlError::Storage(citadel_core::Error::ReadBudgetExceeded { size, .. })
                    if size > body.len()
            ));
        }
        assert_eq!(
            budget.remaining(),
            body.len() * 4,
            "a refused row consumed the shared total"
        );
    }

    #[test]
    fn bounded_select_is_read_only_and_shares_its_total_across_calls() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO docs VALUES (1, 'abc')").unwrap();
        let probe = ReadBudget::new(128, 128);
        let before = probe.remaining();
        conn.query_params_bounded(
            "SELECT body FROM docs WHERE id = $1",
            &[Value::Integer(1)],
            &probe,
        )
        .unwrap();
        let charged = before - probe.remaining();
        assert!(charged > 0);

        let budget = ReadBudget::new(charged, charged * 2 - 1);
        conn.query_params_bounded("SELECT body FROM docs WHERE id = 1", &[], &budget)
            .unwrap();
        let err = conn
            .query_params_bounded("SELECT body FROM docs WHERE id = 1", &[], &budget)
            .unwrap_err();
        assert!(matches!(
            err,
            SqlError::Storage(citadel_core::Error::ReadBudgetExceeded { .. })
        ));

        let err = conn
            .query_params_bounded(
                "DELETE FROM docs WHERE id = 1",
                &[],
                &ReadBudget::new(128, 128),
            )
            .unwrap_err();
        assert!(matches!(err, SqlError::Unsupported(_)));
        assert_eq!(
            conn.query("SELECT COUNT(*) FROM docs").unwrap().rows[0][0],
            Value::Integer(1)
        );
    }

    #[test]
    fn bounded_script_preserves_mutations_and_stops_at_the_read_budget() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO docs VALUES (1, 'abc')").unwrap();
        conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY)")
            .unwrap();

        let probe = ReadBudget::new(128, 128);
        let before = probe.remaining();
        conn.query_params_bounded("SELECT body FROM docs", &[], &probe)
            .unwrap();
        let charged = before - probe.remaining();
        assert!(charged > 0);

        let budget = ReadBudget::new(charged, charged * 2 - 1);
        let run = conn.execute_script_with_read_budget(
            "INSERT INTO events VALUES (1); \
             SELECT body FROM docs; \
             SELECT body FROM docs;",
            &budget,
        );

        assert_eq!(run.completed.len(), 2, "the committed prefix is retained");
        assert!(matches!(
            run.error,
            Some(SqlError::Storage(
                citadel_core::Error::ReadBudgetExceeded { .. }
            ))
        ));
        assert_eq!(
            conn.query("SELECT COUNT(*) FROM events").unwrap().rows[0][0],
            Value::Integer(1),
            "a bounded read must not roll back an earlier independent write"
        );
    }

    #[test]
    fn scoped_read_budgets_nest_and_restore_the_outer_budget() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO docs VALUES (1, 'abc')").unwrap();

        let probe = ReadBudget::new(128, 128);
        let before = probe.remaining();
        conn.query_params_bounded("SELECT body FROM docs", &[], &probe)
            .unwrap();
        let charged = before - probe.remaining();
        assert!(charged > 0);
        let outer = ReadBudget::new(charged, charged * 2);
        let inner = ReadBudget::new(charged, 0);

        with_read_budget(&outer, || {
            conn.query("SELECT body FROM docs").unwrap();
            assert_eq!(outer.remaining(), charged);

            with_read_budget(&inner, || {
                let err = conn.query("SELECT body FROM docs").unwrap_err();
                assert!(matches!(
                    err,
                    SqlError::Storage(citadel_core::Error::ReadBudgetExceeded { .. })
                ));
            });
            assert_eq!(outer.remaining(), charged);

            conn.query("SELECT body FROM docs").unwrap();
        });
        assert_eq!(outer.remaining(), 0);

        conn.query("SELECT body FROM docs").unwrap();
    }

    #[test]
    fn scoped_read_budget_rejects_mutation_and_restores_after_unwind() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO docs VALUES (1, 'abc')").unwrap();
        let budget = ReadBudget::new(128, 128);

        with_read_budget(&budget, || {
            let err = conn
                .query_params("DELETE FROM docs WHERE id = 1", &[])
                .unwrap_err();
            assert!(matches!(err, SqlError::Unsupported(_)));
        });
        assert_eq!(
            conn.query("SELECT COUNT(*) FROM docs").unwrap().rows[0][0],
            Value::Integer(1)
        );

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_read_budget(&budget, || panic!("scope probe"));
        }));
        assert!(panicked.is_err());

        let result = conn
            .query_params("DELETE FROM docs WHERE id = 1", &[])
            .unwrap();
        assert_eq!(result.rows, vec![vec![Value::Integer(1)]]);
    }

    #[test]
    fn scoped_read_budget_uses_and_restores_active_transactions() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO docs VALUES (1, 'abc')").unwrap();

        let probe = ReadBudget::new(128, 128);
        let before = probe.remaining();
        conn.query_params_bounded("SELECT body FROM docs", &[], &probe)
            .unwrap();
        let charged = before - probe.remaining();
        assert!(charged > 0);

        conn.execute("BEGIN READ ONLY").unwrap();
        let too_small = ReadBudget::new(charged - 1, charged * 2);
        with_read_budget(&too_small, || {
            let err = conn.query("SELECT body FROM docs").unwrap_err();
            assert!(matches!(
                err,
                SqlError::Storage(citadel_core::Error::ReadBudgetExceeded { .. })
            ));
        });
        conn.query("SELECT body FROM docs").unwrap();
        conn.execute("COMMIT").unwrap();

        conn.execute("BEGIN").unwrap();
        let too_small = ReadBudget::new(charged - 1, charged * 2);
        with_read_budget(&too_small, || {
            let err = conn.query("SELECT body FROM docs").unwrap_err();
            assert!(matches!(
                err,
                SqlError::Storage(citadel_core::Error::ReadBudgetExceeded { .. })
            ));
        });
        let budget = ReadBudget::new(charged, charged);
        with_read_budget(&budget, || {
            conn.query("SELECT body FROM docs").unwrap();
            assert_eq!(budget.remaining(), 0);
            let err = conn
                .query(
                    "WITH removed AS (DELETE FROM docs WHERE id = 1 RETURNING *) \
                     SELECT COUNT(*) FROM removed",
                )
                .unwrap_err();
            assert!(matches!(err, SqlError::Unsupported(_)));
        });
        assert_eq!(
            conn.query("SELECT COUNT(*) FROM docs").unwrap().rows[0][0],
            Value::Integer(1)
        );
        conn.execute("INSERT INTO docs VALUES (2, 'after-read')")
            .unwrap();
        conn.execute("COMMIT").unwrap();
        assert_eq!(
            conn.query("SELECT COUNT(*) FROM docs").unwrap().rows[0][0],
            Value::Integer(2)
        );
    }

    #[test]
    fn a_refused_prepared_mutator_does_not_capture_a_pending_savepoint() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'before')").unwrap();
        let update = conn
            .prepare("UPDATE t SET value = $1 WHERE id = $2")
            .unwrap();

        conn.execute("BEGIN").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        let token = citadel::CancelToken::new();
        token.cancel();
        db.set_cancel(Some(token));
        let error = update
            .execute(&[Value::Text("after".into()), Value::Integer(1)])
            .expect_err("the prepared update ignored cancellation");
        assert!(matches!(
            error,
            SqlError::Storage(citadel_core::Error::Interrupted)
        ));
        assert!(conn.inner.borrow().savepoint_stack[0].snapshot.is_none());

        db.set_cancel(None);
        conn.execute("ROLLBACK").unwrap();
    }

    #[cfg(panic = "unwind")]
    fn assert_injected_sort_panic(payload: Box<dyn std::any::Any + Send>) {
        assert!(
            payload.is::<crate::executor::helpers::InjectedSortComparatorPanic>(),
            "the executor replaced the comparator's panic payload"
        );
    }

    /// A row is durable in the in-memory write set before its AFTER trigger
    /// runs. If that trigger's sort has a genuine comparator bug, catching the
    /// unwind must not turn the row prefix into a committable transaction.
    #[test]
    #[cfg(panic = "unwind")]
    fn an_unwinding_sort_poisons_its_explicit_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        install_sorting_insert_trigger(&conn);
        conn.execute("BEGIN").unwrap();

        let injection = crate::executor::helpers::inject_sort_comparator_panic();
        let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = conn.execute("INSERT INTO sort_sink VALUES (1)");
        }))
        .expect_err("the injected comparator panic did not surface");
        drop(injection);
        assert_injected_sort_panic(payload);

        let commit = conn
            .execute("COMMIT")
            .expect_err("the unwound row prefix remained committable");
        assert!(matches!(
            commit,
            SqlError::Storage(citadel_core::Error::TransactionFailed)
        ));

        drop(conn);
        drop(db);
        let reopened = DatabaseBuilder::new(dir.path().join("t.db"))
            .passphrase(b"test-passphrase")
            .argon2_profile(Argon2Profile::Iot)
            .open()
            .unwrap();
        let observer = Connection::open(&reopened).unwrap();
        let count = observer.query("SELECT COUNT(*) FROM sort_sink").unwrap();
        assert_eq!(count.rows[0][0], Value::Integer(0));
    }

    #[test]
    fn recovery_batch_ignores_handle_cancellation_and_finishes_its_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE recovery_sink (id INTEGER PRIMARY KEY, value INTEGER)")
            .unwrap();
        let token = citadel::CancelToken::new();
        token.cancel();
        db.set_cancel(Some(token));
        let first = [Value::Integer(1), Value::Integer(10)];
        let second = [Value::Integer(20), Value::Integer(1)];

        let result = conn.execute_params_batch_uncancelled_recovery(&[
            ("INSERT INTO recovery_sink VALUES ($1, $2)", &first),
            ("UPDATE recovery_sink SET value = $1 WHERE id = $2", &second),
        ]);
        db.set_cancel(None);
        let results = result.unwrap();

        assert_eq!(results.len(), 2);
        assert!(!conn.in_transaction());
        assert_eq!(
            conn.query("SELECT value FROM recovery_sink WHERE id = 1")
                .unwrap()
                .rows[0][0],
            Value::Integer(20)
        );
    }

    #[test]
    fn recovery_batch_rejects_ddl_before_it_can_stale_the_schema_cache() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        let error = conn
            .execute_params_batch_uncancelled_recovery(&[
                ("CREATE TABLE ghost (id INTEGER PRIMARY KEY)", &[]),
                ("INSERT INTO missing VALUES (1)", &[]),
            ])
            .unwrap_err();

        assert!(matches!(error, SqlError::Unsupported(_)));
        assert!(conn.table_schema("ghost").is_none());
        conn.execute("CREATE TABLE ghost (id INTEGER PRIMARY KEY)")
            .unwrap();
    }

    /// The recovery escape hatch owns a private transaction. A genuine
    /// executor panic must abort that transaction and restore the connection
    /// before the same panic payload is resumed to its caller.
    #[test]
    #[cfg(panic = "unwind")]
    fn an_unwinding_uncancelled_recovery_write_does_not_strand_its_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        install_sorting_insert_trigger(&conn);

        let injection = crate::executor::helpers::inject_sort_comparator_panic();
        let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ =
                conn.execute_params_uncancelled_recovery("INSERT INTO sort_sink VALUES (1)", &[]);
        }))
        .expect_err("the injected comparator panic did not surface");
        drop(injection);
        assert_injected_sort_panic(payload);

        assert!(!conn.in_transaction(), "recovery left its writer installed");
        assert!(matches!(
            conn.execute("COMMIT"),
            Err(SqlError::NoActiveTransaction)
        ));
        let count = conn.query("SELECT COUNT(*) FROM sort_sink").unwrap();
        assert_eq!(count.rows[0][0], Value::Integer(0));
    }

    #[test]
    #[cfg(panic = "unwind")]
    fn an_unwinding_batch_aborts_its_private_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        install_sorting_insert_trigger(&conn);

        let injection = crate::executor::helpers::inject_sort_comparator_panic();
        let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = conn.execute_batch("INSERT INTO sort_sink VALUES (1)");
        }))
        .expect_err("the injected comparator panic did not surface");
        drop(injection);
        assert_injected_sort_panic(payload);

        assert!(!conn.in_transaction(), "batch left its writer installed");
        assert!(matches!(
            conn.execute("COMMIT"),
            Err(SqlError::NoActiveTransaction)
        ));
        conn.execute("INSERT INTO sort_sink VALUES (2)").unwrap();
        let rows = conn.query("SELECT id FROM sort_sink").unwrap().rows;
        assert_eq!(rows, vec![vec![Value::Integer(2)]]);
    }

    /// Each new generation makes all cached plans compile again.
    #[test]
    fn only_ddl_gives_a_schema_that_is_rolled_back_a_new_generation() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)",
            "INSERT INTO t VALUES (1, 10)",
        ] {
            conn.execute(sql).unwrap();
        }
        let state = || {
            let inner = conn.inner.borrow();
            (inner.schema.generation(), inner.schema.has_dml_dirty())
        };
        for (sql, is_ddl) in [
            ("SELECT * FROM t", false),
            ("INSERT INTO t VALUES (2, 20)", false),
            ("UPDATE t SET a = a + 1", false),
            ("DELETE FROM t WHERE id = 1", false),
            ("CREATE TABLE u (id INTEGER PRIMARY KEY)", true),
            ("CREATE TEMPORARY TABLE u (id INTEGER PRIMARY KEY)", true),
            ("CREATE INDEX of_a ON t (a)", true),
            ("CREATE VIEW u AS SELECT a FROM t", true),
            ("CREATE MATERIALIZED VIEW u AS SELECT a FROM t", true),
            ("ALTER TABLE t ADD COLUMN b INTEGER DEFAULT 3", true),
            ("ALTER TABLE t RENAME TO u", true),
            ("DROP TABLE t", true),
        ] {
            let before = state();
            for sql in ["BEGIN", sql, "ROLLBACK"] {
                conn.execute(sql).unwrap();
            }
            assert_eq!(state() != before, is_ddl, "{sql}");
            assert!(conn.query("SELECT * FROM u").is_err(), "{sql}");
            let rows = conn.query("SELECT * FROM t").unwrap();
            assert_eq!(rows.columns, ["id", "a"], "{sql}");
            assert_eq!(rows.rows, [[Value::Integer(1), Value::Integer(10)]]);
        }
    }

    #[test]
    fn a_pre_cancelled_batch_stops_before_parsing_or_taking_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        let token = citadel::CancelToken::new();
        token.cancel();
        db.set_cancel(Some(token));

        let error = conn
            .execute_batch("this is deliberately not sql")
            .expect_err("the pre-cancelled batch reached the parser");
        assert!(matches!(
            error,
            SqlError::Storage(citadel_core::Error::Interrupted)
        ));
        assert!(!conn.in_transaction());

        db.set_cancel(None);
        conn.execute_batch("CREATE TABLE after_cancel (id INTEGER PRIMARY KEY)")
            .unwrap();
    }

    /// The two public executor entry points can be called without a Connection,
    /// so each must apply the same unwind poisoning on its own.
    #[test]
    #[cfg(panic = "unwind")]
    fn direct_mutating_executor_entries_poison_on_unwind() {
        for direct_insert in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = fresh_db(dir.path());
            let conn = Connection::open(&db).unwrap();
            install_sorting_insert_trigger(&conn);
            drop(conn);

            let mut schema = SchemaManager::load(&db).unwrap();
            let mut wtx = db.begin_write().unwrap();
            let stmt = parser::parse_sql("INSERT INTO sort_sink VALUES (1)").unwrap();
            let injection = crate::executor::helpers::inject_sort_comparator_panic();
            let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if direct_insert {
                    let Statement::Insert(insert) = &stmt else {
                        unreachable!("the test parsed an INSERT")
                    };
                    let _ = crate::executor::exec_insert_in_txn(&mut wtx, &schema, insert, &[]);
                } else {
                    let _ =
                        crate::executor::execute_in_admitted_txn(&mut wtx, &mut schema, &stmt, &[]);
                }
            }))
            .expect_err("the injected comparator panic did not surface");
            drop(injection);
            assert_injected_sort_panic(payload);
            assert!(matches!(
                wtx.commit(),
                Err(citadel_core::Error::TransactionFailed)
            ));
        }
    }

    #[test]
    fn a_connection_does_not_own_a_temp_table_that_a_savepoint_took_back() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        for sql in [
            "CREATE TEMPORARY TABLE kept (id INTEGER PRIMARY KEY)",
            "BEGIN",
            "SAVEPOINT s",
            "CREATE TEMPORARY TABLE taken_back (id INTEGER PRIMARY KEY)",
            "ROLLBACK TO s",
            "COMMIT",
        ] {
            conn.execute(sql).unwrap();
        }
        assert_eq!(conn.inner.borrow().temp_table_names.len(), 1);
    }

    #[test]
    fn a_tripped_token_does_not_strand_temp_storage_on_connection_drop() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TEMPORARY TABLE tmp (id INTEGER PRIMARY KEY)")
            .unwrap();
        let physical_name = conn.inner.borrow().temp_table_names[0].clone();
        conn.execute("BEGIN").unwrap();

        let token = citadel::CancelToken::new();
        token.cancel();
        db.set_cancel(Some(token));
        drop(conn);
        db.set_cancel(None);

        let observer = Connection::open(&db).unwrap();
        let err = observer
            .query(&format!("SELECT * FROM {physical_name}"))
            .expect_err("cancelled connection drop left its TEMP backing table behind");
        assert!(
            matches!(
                err,
                crate::SqlError::TableNotFound(_)
                    | crate::SqlError::Storage(citadel_core::Error::TableNotFound(_))
            ),
            "unexpected lookup error for cleaned TEMP backing table: {err:?}"
        );
    }

    #[test]
    fn deferred_temp_cleanup_drains_after_the_competing_writer_commits() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let temp_owner = Connection::open(&db).unwrap();
        temp_owner
            .execute("CREATE TEMPORARY TABLE tmp (id INTEGER PRIMARY KEY)")
            .unwrap();
        let physical_name = temp_owner.inner.borrow().temp_table_names[0].clone();

        let writer = Connection::open(&db).unwrap();
        writer.execute("BEGIN").unwrap();
        drop(temp_owner);

        writer.execute("COMMIT").unwrap();

        let mut read = db.begin_read();
        assert!(
            matches!(
                read.table_entry_count(physical_name.as_bytes()),
                Err(citadel_core::Error::TableNotFound(_))
            ),
            "COMMIT must drain the cleanup queued behind its writer slot"
        );
        drop(read);

        let observer = Connection::open(&db).unwrap();
        let err = observer
            .query(&format!("SELECT * FROM {physical_name}"))
            .expect_err("the next writer-release boundary must drain deferred TEMP cleanup");
        assert!(
            matches!(
                err,
                crate::SqlError::TableNotFound(_)
                    | crate::SqlError::Storage(citadel_core::Error::TableNotFound(_))
            ),
            "unexpected lookup error for cleaned TEMP backing table: {err:?}"
        );
    }

    #[test]
    fn a_failed_write_transaction_is_not_misreported_as_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("BEGIN").unwrap();

        let injected = {
            let mut inner = conn.inner.borrow_mut();
            let wtx = inner.active_txn.as_write_mut().unwrap();
            wtx.table_update_range(b"t", b"", |_key, _value| {
                Err::<Option<bool>, _>(citadel_core::Error::DatabaseCorrupted)
            })
            .unwrap_err()
        };
        assert!(matches!(injected, citadel_core::Error::DatabaseCorrupted));

        let next = conn.query("SELECT 1").unwrap_err();
        assert!(matches!(
            next,
            SqlError::Storage(citadel_core::Error::TransactionFailed)
        ));
        let commit = conn.execute("COMMIT").unwrap_err();
        assert!(matches!(
            commit,
            SqlError::Storage(citadel_core::Error::TransactionFailed)
        ));
        assert!(!conn.in_transaction());
    }

    /// The streaming dedup key is the whole encoded row key, so a composite primary key made
    /// every row unique and the fast path answered differently from the general one.
    #[test]
    fn distinct_agrees_across_paths_for_a_composite_pk() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE d (a INTEGER, b INTEGER, PRIMARY KEY (a, b))")
            .unwrap();
        for (a, b) in [(1, 1), (1, 2), (1, 3)] {
            conn.execute(&format!("INSERT INTO d VALUES ({a}, {b})"))
                .unwrap();
        }
        // The WHERE clause is what forces the general path, so the two must agree.
        assert_eq!(row_count(&conn, "SELECT DISTINCT a FROM d"), 1);
        assert_eq!(row_count(&conn, "SELECT DISTINCT a FROM d WHERE b > 0"), 1);
    }

    /// Joined columns were rebuilt with a hardcoded Binary collation, so any query containing
    /// a JOIN silently compared case-sensitively.
    #[test]
    fn join_preserves_column_collation() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE ca (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE)")
            .unwrap();
        conn.execute("CREATE TABLE cb (id INTEGER PRIMARY KEY, aid INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO ca VALUES (1, 'Alice')").unwrap();
        conn.execute("INSERT INTO cb VALUES (1, 1)").unwrap();

        assert_eq!(
            row_count(&conn, "SELECT name FROM ca WHERE name = 'alice'"),
            1
        );
        assert_eq!(
            row_count(
                &conn,
                "SELECT ca.name FROM ca JOIN cb ON cb.aid = ca.id WHERE ca.name = 'alice'"
            ),
            1,
            "NOCASE collation was dropped when building the joined columns"
        );
    }

    /// Value had no Vector arm in PartialEq, so a vector did not equal itself while Ord and
    /// Hash both treated the pair as identical.
    #[test]
    fn vectors_compare_equal_to_themselves() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE vt (id INTEGER PRIMARY KEY, v VECTOR(3))")
            .unwrap();
        conn.execute("INSERT INTO vt VALUES (1, '[1,2,3]'::VECTOR(3))")
            .unwrap();
        conn.execute("INSERT INTO vt VALUES (2, '[1,2,3]'::VECTOR(3))")
            .unwrap();

        let eq = conn.query("SELECT count(*) FROM vt WHERE v = v").unwrap();
        assert_eq!(
            eq.rows[0][0],
            Value::Integer(2),
            "a vector must equal itself"
        );
        // Both DISTINCT paths must agree that the two rows hold the same vector.
        assert_eq!(
            row_count(&conn, "SELECT DISTINCT v FROM vt WHERE id > 0"),
            1
        );
        assert_eq!(row_count(&conn, "SELECT DISTINCT v FROM vt"), 1);
    }

    /// A branch-rooted table with wide key gaps, so a later insert lands in a middle leaf.
    fn seeded_gapped_table(conn: &Connection) {
        // NOT NULL + fixed width, so a range UPDATE takes the in-place patch lane.
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        for i in 0..4000i64 {
            conn.execute(&format!("INSERT INTO t VALUES ({}, {})", i * 10, i))
                .unwrap();
        }
        conn.execute("COMMIT").unwrap();
    }

    fn row_count(conn: &Connection, sql: &str) -> usize {
        conn.query(sql).unwrap().rows.len()
    }

    /// SAVEPOINT advances the write txn id, so the next insert CoWs the spine to fresh page
    /// ids. An insert into a non-rightmost leaf left the last-insert cache naming the
    /// superseded ancestors, and the following cached insert re-rooted the tree from them,
    /// discarding the intervening write on an otherwise successful COMMIT.
    #[test]
    fn insert_after_savepoint_survives_a_cached_append() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        seeded_gapped_table(&conn);

        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (1000000, 1)").unwrap();
        conn.execute("SAVEPOINT sp1").unwrap();
        conn.execute("INSERT INTO t VALUES (15005, 2)").unwrap();
        conn.execute("INSERT INTO t VALUES (1000010, 3)").unwrap();
        conn.execute("COMMIT").unwrap();

        assert_eq!(row_count(&conn, "SELECT v FROM t WHERE id = 15005"), 1);
        assert_eq!(row_count(&conn, "SELECT v FROM t WHERE id = 1000000"), 1);
        assert_eq!(row_count(&conn, "SELECT v FROM t WHERE id = 1000010"), 1);
    }

    /// A middle-leaf insert rewrites the cached delete path through the newly copied page
    /// ids. If that remap were wrong, the next cached delete would propagate over superseded
    /// ancestors and re-root the tree from them.
    #[test]
    fn delete_through_a_remapped_cache_keeps_the_tree_intact() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        seeded_gapped_table(&conn);

        conn.execute("BEGIN").unwrap();
        conn.execute("DELETE FROM t WHERE id = 1000").unwrap(); // arms the delete cache
        conn.execute("SAVEPOINT sp1").unwrap(); // bumps txn_id, so the spine gets copied
        conn.execute("INSERT INTO t VALUES (25005, 999)").unwrap(); // middle leaf -> remap
        conn.execute("DELETE FROM t WHERE id = 1010").unwrap(); // same leaf -> cache hit
        conn.execute("COMMIT").unwrap();

        assert_eq!(row_count(&conn, "SELECT v FROM t WHERE id = 1000"), 0);
        assert_eq!(row_count(&conn, "SELECT v FROM t WHERE id = 1010"), 0);
        assert_eq!(row_count(&conn, "SELECT v FROM t WHERE id = 25005"), 1);
        let total = conn.query("SELECT COUNT(*) FROM t").unwrap();
        assert_eq!(total.rows[0][0], Value::Integer(3999));
    }

    /// The range update re-roots the tree outside BTree's own methods; the same cached
    /// append would otherwise revert every updated row.
    #[test]
    fn range_update_after_savepoint_survives_a_cached_append() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        seeded_gapped_table(&conn);

        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (1000000, 1)").unwrap();
        conn.execute("SAVEPOINT sp1").unwrap();
        // Sentinel no seeded row can already hold.
        conn.execute("UPDATE t SET v = -1 WHERE id BETWEEN 10000 AND 20000")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1000010, 3)").unwrap();
        conn.execute("COMMIT").unwrap();

        let updated = row_count(&conn, "SELECT id FROM t WHERE v = -1");
        assert_eq!(
            updated, 1001,
            "range update reverted after the cached append"
        );
    }

    /// The path functions take 2..=4 arguments, but the NULL short-circuit indexed [0] and [1]
    /// before the callee could reject a short list.
    #[test]
    fn jsonb_path_functions_reject_short_arg_lists() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        for f in [
            "JSONB_PATH_EXISTS",
            "JSONB_PATH_MATCH",
            "JSONB_PATH_QUERY_FIRST",
            "JSONB_PATH_QUERY_ARRAY",
            "JSONB_PATH_EXISTS_TZ",
            "JSONB_PATH_MATCH_TZ",
            "JSONB_PATH_QUERY_TZ",
            "JSONB_PATH_QUERY_FIRST_TZ",
            "JSONB_PATH_QUERY_ARRAY_TZ",
        ] {
            assert!(
                conn.query(&format!("SELECT {f}()")).is_err(),
                "{f} with 0 args"
            );
            assert!(
                conn.query(&format!("SELECT {f}('{{}}')")).is_err(),
                "{f} with 1 arg"
            );
        }
        // A well-formed call still works.
        conn.query("SELECT JSONB_PATH_EXISTS('{\"a\":1}'::JSONB, '$.a')")
            .unwrap();
    }

    #[test]
    fn strftime_rejects_bad_formats_instead_of_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        for fmt in ["%", "%E", "%O", "%:", "%-", "%_", "%1", "%#"] {
            let sql = format!("SELECT STRFTIME('{fmt}', CURRENT_TIMESTAMP)");
            assert!(conn.query(&sql).is_err(), "STRFTIME('{fmt}') should error");
        }
        conn.query("SELECT STRFTIME('%Y-%m-%d', CURRENT_TIMESTAMP)")
            .unwrap();
    }

    #[test]
    fn multibyte_timezone_offset_is_rejected_not_panicked() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        // Four BYTES but three chars, so the +HHMM split lands mid-character.
        assert!(conn.execute("SET TIME ZONE '+\u{20AC}a'").is_err());
        assert!(conn.set_session_timezone("-\u{20AC}a").is_err());
        assert_eq!(conn.session_timezone(), "UTC");
    }

    #[test]
    fn legacy_session_dependent_schema_opens_at_utc_until_remediated() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE legacy_path (id INTEGER PRIMARY KEY, j JSONB, g BOOLEAN)")
            .unwrap();

        // Simulate a catalog written before persistent-expression validation
        // existed. Current DDL deliberately cannot create this definition.
        let sql = "JSONB_PATH_EXISTS_TZ(j, '$.timestamp_tz()')";
        let mut legacy = conn.table_schema("legacy_path").unwrap();
        legacy.columns[2].generated_sql = Some(sql.into());
        legacy.columns[2].generated_expr = Some(parser::parse_sql_expr(sql).unwrap());
        legacy.columns[2].generated_kind = Some(parser::GeneratedKind::Stored);
        drop(conn);
        let mut wtx = db.begin_write().unwrap();
        SchemaManager::save_schema(&mut wtx, &legacy).unwrap();
        wtx.commit().unwrap();

        let conn = Connection::open(&db).expect("legacy vault must remain openable at UTC");
        assert_eq!(conn.session_timezone(), "UTC");
        let error = conn
            .execute("SET TIME ZONE 'America/New_York'")
            .expect_err("legacy generated expression allowed a session-zone change");
        let message = error.to_string();
        assert!(message.contains("generated column \"legacy_path.g\""));
        assert!(message.contains("rewrite or drop/recreate"));
        assert_eq!(conn.session_timezone(), "UTC");

        conn.execute("BEGIN").unwrap();
        assert!(conn.execute("SET LOCAL TIME ZONE '+10:00'").is_err());
        conn.execute("ROLLBACK").unwrap();

        conn.execute("DROP TABLE legacy_path").unwrap();
        conn.execute("SET TIME ZONE 'America/New_York'").unwrap();
        assert_eq!(conn.session_timezone(), "America/New_York");
    }

    #[test]
    fn legacy_volatile_expression_index_opens_in_drop_only_recovery_mode() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE legacy_random (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("CREATE INDEX legacy_random_idx ON legacy_random (id)")
            .unwrap();

        let mut legacy = conn.table_schema("legacy_random").unwrap();
        let index = legacy
            .indices
            .iter_mut()
            .find(|index| index.name == "legacy_random_idx")
            .unwrap();
        index.keys = vec![crate::types::IndexKey::Expr {
            expr: parser::parse_sql_expr("RANDOM()").unwrap(),
            original_sql: "RANDOM()".into(),
        }];
        drop(conn);
        let mut wtx = db.begin_write().unwrap();
        SchemaManager::save_schema(&mut wtx, &legacy).unwrap();
        wtx.commit().unwrap();

        let conn = Connection::open(&db).expect("volatile legacy catalog must remain openable");
        conn.execute("SET TIME ZONE 'UTC'")
            .expect("evaluation-equivalent connection initialization must remain safe");
        let timezone_error = conn
            .execute("SET TIME ZONE 'America/New_York'")
            .expect_err("legacy volatile catalog allowed a session-zone change");
        assert!(timezone_error
            .to_string()
            .contains("legacy catalog recovery required"));
        let error = conn
            .query("SELECT 1")
            .expect_err("unsafe legacy index was exposed to normal execution");
        let message = error.to_string();
        assert!(message.contains("legacy catalog recovery required"));
        assert!(message.contains("legacy_random_idx"));
        assert!(message.contains("volatile function RANDOM()"));
        assert!(message.contains("only DROP INDEX, DROP TABLE, or ALTER TABLE DROP COLUMN"));

        conn.execute("DROP INDEX legacy_random_idx").unwrap();
        assert_eq!(
            conn.query("SELECT 1").unwrap().rows,
            vec![vec![Value::Integer(1)]]
        );
    }

    #[test]
    fn a_connection_does_not_inherit_an_unrelated_clock_scope() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        let unrelated = crate::datetime::parse_timestamp("2000-01-01 00:00:00").unwrap();

        let actual = crate::datetime::with_txn_clock(Some(unrelated), || {
            conn.query("SELECT CURRENT_TIMESTAMP").unwrap().rows[0][0].clone()
        });

        assert_ne!(actual, Value::Timestamp(unrelated));
    }

    #[test]
    fn transaction_lifecycle_does_not_replace_an_ambient_clock_scope() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        let unrelated = crate::datetime::parse_timestamp("2000-01-01 00:00:00").unwrap();
        let expression = crate::parser::Expr::Function {
            name: "CURRENT_TIMESTAMP".into(),
            args: Vec::new(),
            distinct: false,
            filter: None,
        };
        let columns = crate::eval::ColumnMap::new(&[]);
        let direct_eval = || {
            crate::eval::eval_expr(&expression, &crate::eval::EvalCtx::new(&columns, &[])).unwrap()
        };

        crate::datetime::with_txn_clock(Some(unrelated), || {
            conn.execute("BEGIN").unwrap();
            assert_eq!(direct_eval(), Value::Timestamp(unrelated));
            assert_ne!(
                conn.query("SELECT CURRENT_TIMESTAMP").unwrap().rows[0][0],
                Value::Timestamp(unrelated)
            );
            assert_eq!(direct_eval(), Value::Timestamp(unrelated));
            conn.execute("COMMIT").unwrap();
            assert_eq!(direct_eval(), Value::Timestamp(unrelated));
        });
    }

    #[test]
    fn late_cancellation_of_complete_cascade_cannot_commit_deleted_trees() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("CREATE TABLE child (id INTEGER PRIMARY KEY, p INTEGER REFERENCES parent(id) ON DELETE CASCADE)").unwrap();
        conn.execute("INSERT INTO parent VALUES (1)").unwrap();
        conn.execute("INSERT INTO child VALUES (10, 1), (20, 1)")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        let token = citadel::CancelToken::new();
        db.set_cancel(Some(token.clone()));
        let _late_cancel = cancel_after_statement(token);
        assert!(matches!(
            conn.execute("DELETE FROM parent WHERE id = 1"),
            Err(SqlError::Storage(citadel_core::Error::Interrupted))
        ));
        db.set_cancel(None);
        assert!(conn.execute("COMMIT").is_err());
        assert_eq!(
            conn.query("SELECT id FROM parent").unwrap().rows,
            vec![vec![Value::Integer(1)]]
        );
        assert_eq!(
            conn.query("SELECT id FROM child ORDER BY id").unwrap().rows,
            vec![vec![Value::Integer(10)], vec![Value::Integer(20)]]
        );
        let index = crate::TableSchema::index_table_name("child", "__fk_child_0");
        assert_eq!(db.begin_read().table_entry_count(&index).unwrap(), 2);
    }

    #[test]
    fn late_cancellation_of_delete_returning_cannot_commit_truncated_trees() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute("CREATE INDEX n_index ON t(n)").unwrap();
        conn.execute("INSERT INTO t VALUES(1,10),(2,20)").unwrap();
        conn.execute("BEGIN").unwrap();
        let token = citadel::CancelToken::new();
        db.set_cancel(Some(token.clone()));
        let _late = cancel_after_statement(token);
        assert!(matches!(
            conn.query("DELETE FROM t RETURNING *"),
            Err(SqlError::Storage(citadel_core::Error::Interrupted))
        ));
        db.set_cancel(None);
        assert!(conn.execute("COMMIT").is_err());
        assert_eq!(
            conn.query("SELECT id FROM t WHERE n=10").unwrap().rows,
            [vec![Value::Integer(1)]]
        );
        assert_eq!(
            conn.query("SELECT id FROM t ORDER BY id").unwrap().rows,
            [vec![Value::Integer(1)], vec![Value::Integer(2)]]
        );
        assert!(db.manager().integrity_check().unwrap().is_ok());
    }

    #[test]
    fn late_cancellation_restores_a_timezone_change_before_commit() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("BEGIN").unwrap();

        let token = citadel::CancelToken::new();
        db.set_cancel(Some(token.clone()));
        let _late_cancel = cancel_after_statement(token);
        let error = conn
            .execute("SET TIME ZONE '+10:00'")
            .expect_err("the late cancellation was not observed");
        assert!(matches!(
            error,
            SqlError::Storage(citadel_core::Error::Interrupted)
        ));
        assert_eq!(conn.session_timezone(), "UTC");

        db.set_cancel(None);
        conn.execute("COMMIT").unwrap();
        assert_eq!(conn.session_timezone(), "UTC");
    }

    #[test]
    fn execute_batch_commits_all_statements() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();

        let results = conn
            .execute_batch(
                "INSERT INTO t VALUES (1, 10); \
                 INSERT INTO t VALUES (2, 20); \
                 UPDATE t SET n = n + 1 WHERE id = 1;",
            )
            .unwrap();
        assert_eq!(results.len(), 3);

        let qr = conn.query("SELECT id, n FROM t ORDER BY id").unwrap();
        assert_eq!(qr.rows.len(), 2);
        assert_eq!(qr.rows[0], vec![Value::Integer(1), Value::Integer(11)]);
        assert_eq!(qr.rows[1], vec![Value::Integer(2), Value::Integer(20)]);
    }

    #[test]
    fn execute_batch_rolls_back_whole_batch_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 100)").unwrap();

        let res =
            conn.execute_batch("INSERT INTO t VALUES (2, 20); INSERT INTO t VALUES (1, 999);");
        assert!(res.is_err());

        let qr = conn.query("SELECT id, n FROM t ORDER BY id").unwrap();
        assert_eq!(qr.rows.len(), 1);
        assert_eq!(qr.rows[0], vec![Value::Integer(1), Value::Integer(100)]);

        conn.execute("INSERT INTO t VALUES (3, 30)").unwrap();
        assert!(!conn.in_transaction());
    }

    #[test]
    fn execute_batch_rejects_txn_control() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        assert!(conn
            .execute_batch("INSERT INTO t VALUES (1); COMMIT;")
            .is_err());
        assert!(!conn.in_transaction());
    }

    #[test]
    fn execute_batch_rejected_inside_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        assert!(conn.execute_batch("INSERT INTO t VALUES (1);").is_err());
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn streamed_expression_projection_correct() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute_batch(
            "INSERT INTO t VALUES (1, 10); INSERT INTO t VALUES (2, 20); INSERT INTO t VALUES (3, 30);",
        )
        .unwrap();
        let stmt = conn.prepare("SELECT id + 1, n * 2 FROM t").unwrap();
        let qr = stmt.query_collect(&[]).unwrap();
        assert_eq!(qr.rows.len(), 3);
        assert_eq!(qr.rows[0], vec![Value::Integer(2), Value::Integer(20)]);
        assert_eq!(qr.rows[1], vec![Value::Integer(3), Value::Integer(40)]);
        assert_eq!(qr.rows[2], vec![Value::Integer(4), Value::Integer(60)]);
    }

    #[test]
    fn jsonb_contains_raw_predicate_correct() {
        let dir = tempfile::tempdir().unwrap();
        let db = fresh_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE u (id INTEGER PRIMARY KEY, data JSONB)")
            .unwrap();
        conn.execute_batch(
            "INSERT INTO u VALUES (1, '{\"role\":\"admin\",\"x\":1}'); \
             INSERT INTO u VALUES (2, '{\"role\":\"user\"}'); \
             INSERT INTO u VALUES (3, NULL); \
             INSERT INTO u VALUES (4, '{\"role\":\"admin\"}');",
        )
        .unwrap();
        let stmt = conn
            .prepare("SELECT id FROM u WHERE data @> '{\"role\":\"admin\"}'::jsonb")
            .unwrap();
        let qr = stmt.query_collect(&[]).unwrap();
        let mut ids: Vec<i64> = qr
            .rows
            .iter()
            .map(|r| match r[0] {
                Value::Integer(i) => i,
                _ => -1,
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 4]);
    }
}
