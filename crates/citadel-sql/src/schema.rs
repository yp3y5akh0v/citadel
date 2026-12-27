//! Schema manager: in-memory cache of table schemas.

use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};

use citadel::{Database, SqlCacheHandle};
use parking_lot::Mutex;

use crate::error::{Result, SqlError};
use crate::executor::normalize_query;
use crate::parser::{
    parse_sql, parse_sql_expr, parse_unresolved_multi, Expr, SelectQuery, Statement,
};
use crate::system_tables::{self, VirtualTable};
use crate::types::{ForeignKeySchemaEntry, MatviewDef, TableSchema, TriggerDef, ViewDef};

/// Reverse FK index (parent -> [(child table, fk idx)]), tagged with its generation.
type FkChildrenCache = std::cell::RefCell<Option<(u64, FxHashMap<String, Vec<(String, usize)>>)>>;

/// What stored SQL stands for in a schema generation, by its text. A new generation drops all
/// entries: the query of a view depends on the definitions of what it reads.
struct ParseMemo<T> {
    generation: u64,
    parsed: FxHashMap<String, Arc<T>>,
}

impl<T> Default for ParseMemo<T> {
    fn default() -> Self {
        Self {
            generation: 0,
            parsed: FxHashMap::default(),
        }
    }
}

impl<T> ParseMemo<T> {
    fn get(
        &mut self,
        generation: u64,
        sql: &str,
        parse: impl FnOnce(&str) -> Result<T>,
    ) -> Result<Arc<T>> {
        match self.known(generation, sql) {
            Some(parsed) => Ok(parsed),
            None => Ok(self.keep(sql, parse(sql)?)),
        }
    }

    fn known(&mut self, generation: u64, sql: &str) -> Option<Arc<T>> {
        if self.generation != generation {
            self.parsed.clear();
            self.generation = generation;
        }
        self.parsed.get(sql).map(Arc::clone)
    }

    /// Keeps what `sql` parses to in the generation that was asked for last.
    fn keep(&mut self, sql: &str, parsed: T) -> Arc<T> {
        let parsed = Arc::new(parsed);
        self.parsed.insert(sql.to_owned(), Arc::clone(&parsed));
        parsed
    }
}

const SCHEMA_TABLE: &[u8] = b"_schema";
const VIEWS_TABLE: &[u8] = b"_views";
const TRIGGERS_TABLE: &[u8] = b"_triggers";
const MATVIEWS_TABLE: &[u8] = b"_matviews";

type CatalogStamps = [Option<(citadel_core::PageId, citadel_core::TxnId)>; 4];
type CatalogVisitor<'a> = dyn FnMut(&[u8], &[u8]) -> citadel_core::Result<()> + 'a;
const CATALOGS: [&[u8]; 4] = [SCHEMA_TABLE, VIEWS_TABLE, TRIGGERS_TABLE, MATVIEWS_TABLE];

trait CatalogReader {
    fn manager_id(&self) -> u64;
    fn stamp(
        &mut self,
        table: &[u8],
    ) -> citadel_core::Result<Option<(citadel_core::PageId, citadel_core::TxnId)>>;
    fn scan(&mut self, table: &[u8], visit: &mut CatalogVisitor<'_>) -> citadel_core::Result<()>;
}

macro_rules! catalog_reader {
    ($ty:ty) => {
        impl CatalogReader for $ty {
            fn manager_id(&self) -> u64 {
                self.manager_id()
            }
            fn stamp(
                &mut self,
                table: &[u8],
            ) -> citadel_core::Result<Option<(citadel_core::PageId, citadel_core::TxnId)>> {
                self.table_root_stamp(table)
            }
            fn scan(
                &mut self,
                table: &[u8],
                visit: &mut CatalogVisitor<'_>,
            ) -> citadel_core::Result<()> {
                self.table_for_each(table, visit)
            }
        }
    };
}
catalog_reader!(citadel_txn::read_txn::ReadTxn<'_>);
catalog_reader!(citadel_txn::write_txn::WriteTxn<'_>);

fn catalog_stamps(txn: &mut impl CatalogReader) -> Result<CatalogStamps> {
    let mut stamps = [None; 4];
    for (stamp, name) in stamps.iter_mut().zip(CATALOGS) {
        *stamp = txn.stamp(name)?;
    }
    Ok(stamps)
}

/// Visits every definition in a catalog. A database that never had one has no such table.
fn for_each_definition<T>(
    txn: &mut impl CatalogReader,
    catalog: &[u8],
    parse: impl Fn(&[u8]) -> Result<T>,
    mut visit: impl FnMut(T),
) -> Result<()> {
    let mut parsed = Ok(());
    let scan = txn.scan(catalog, &mut |_, stored| {
        if parsed.is_ok() {
            parsed = parse(stored).map(&mut visit);
        }
        Ok(())
    });
    match scan {
        Ok(()) | Err(citadel_core::Error::TableNotFound(_)) => parsed,
        Err(error) => Err(error.into()),
    }
}

// A writer can prove the local schema and catalog roots before its commit
// generation is known. Keep that proof distinct from an unbound cache.
#[derive(Clone, Copy, PartialEq, Eq)]
struct CatalogBinding {
    commit_generation: Option<u64>,
    local_generation: u64,
}

/// Whether a schema load may be stopped by the database's cancel token.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cancellable {
    Yes,
    No,
}

fn schema_read(db: &Database, cancellable: Cancellable) -> citadel_txn::read_txn::ReadTxn<'_> {
    let mut rtx = db.begin_read();
    if cancellable == Cancellable::No {
        rtx.set_cancel(None);
    }
    rtx
}

thread_local! {
    /// Stack of `(alias → storage_name)` frames pushed by FOR EACH STATEMENT trigger
    /// firings so `REFERENCING NEW TABLE AS new_t` resolves while the body runs.
    static TRANSITION_TABLES: std::cell::RefCell<Vec<FxHashMap<String, String>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Borrow already-lowercase names (the common hot-path case), allocate otherwise.
fn lower_cow(name: &str) -> std::borrow::Cow<'_, str> {
    if name.bytes().any(|b| b.is_ascii_uppercase()) {
        std::borrow::Cow::Owned(name.to_ascii_lowercase())
    } else {
        std::borrow::Cow::Borrowed(name)
    }
}

fn transition_table_lookup(name_lower: &str) -> Option<String> {
    TRANSITION_TABLES.with(|cell| {
        let stack = cell.borrow();
        for frame in stack.iter().rev() {
            if let Some(storage) = frame.get(name_lower) {
                return Some(storage.clone());
            }
        }
        None
    })
}

pub(crate) fn push_transition_tables(aliases: FxHashMap<String, String>) -> TransitionGuard {
    TRANSITION_TABLES.with(|cell| cell.borrow_mut().push(aliases));
    TransitionGuard
}

pub(crate) struct TransitionGuard;
impl Drop for TransitionGuard {
    fn drop(&mut self) {
        TRANSITION_TABLES.with(|cell| {
            cell.borrow_mut().pop();
        });
    }
}

/// The definitions that DDL changes, by lowercase name.
#[derive(Clone, Default)]
struct Catalogs {
    tables: FxHashMap<String, TableSchema>,
    views: FxHashMap<String, ViewDef>,
    /// Within a `(target, timing, event)` group, triggers fire in name order.
    triggers: FxHashMap<String, Vec<TriggerDef>>,
    /// Matview catalog. Backing table shares the matview's name in `tables`; this map
    /// also gates DML rejection (matviews are read-only outside REFRESH).
    matviews: FxHashMap<String, MatviewDef>,
    /// Maps user-typed TEMP name to prefixed storage name (`__temp_<conn_id>_<name>`).
    temp_aliases: FxHashMap<String, String>,
}

/// Manages table schemas in memory, backed by the `_schema` table.
pub struct SchemaManager {
    /// Shared with the snapshots taken since the last change.
    catalogs: Arc<Catalogs>,
    virtual_tables: FxHashMap<String, VirtualTableEntry>,
    /// Each entry is leaked once via `Box::leak` so `get()` can hand out a `&TableSchema`
    /// from inside `&self` methods. Bounded by `(active triggers × transition aliases)`.
    transition_schemas: std::cell::RefCell<FxHashMap<String, &'static TableSchema>>,
    generation: u64,
    /// Persisted catalogs admitted from one exact storage snapshot. Local DDL
    /// invalidates the generation shortcut until the next admission.
    catalog_origin: Option<u64>,
    catalog_stamps: Option<CatalogStamps>,
    catalog_binding: Option<CatalogBinding>,
    /// First volatile persisted expression from a legacy catalog. Maintained
    /// with table registration/removal so executor entry points can reject in
    /// O(1) without rescanning every schema on the statement hot path.
    legacy_volatile_definition: Option<String>,
    /// Derived catalog invariant; sound writes do not rescan table metadata.
    missing_primary_key_index: Option<String>,
    missing_foreign_key_index: Option<String>,
    has_legacy_unique_keys: bool,
    /// Per-Database shared cache (e.g. ANN indexes). Cloned from the Database
    /// when the Connection opens; all Connections to the same DB share entries.
    /// Tests created via `empty()` get their own isolated cache.
    pub sql_caches: SqlCacheHandle,
    /// Tables mutated (UPDATE/DELETE/upsert/DDL) since the last commit; their
    /// shared caches are hard-invalidated on commit.
    dml_dirty_tables: std::cell::RefCell<FxHashSet<String>>,
    /// Tables touched only by pure appends, mapped to the min inserted pk; an
    /// append above the index snapshot tail-merges instead of hard-invalidating.
    dml_append_tables: std::cell::RefCell<FxHashMap<String, i64>>,
    /// Reverse FK index, rebuilt lazily whenever the schema generation changes.
    fk_children_cache: FkChildrenCache,
    /// The WHEN conditions of the triggers that fired, as parsed.
    trigger_conditions: std::cell::RefCell<ParseMemo<Expr>>,
    /// The bodies of the triggers that fired, as parsed.
    trigger_bodies: std::cell::RefCell<ParseMemo<Vec<Statement>>>,
    /// The queries of the views that were read, as parsed.
    view_queries: std::cell::RefCell<ParseMemo<SelectQuery>>,
}

#[derive(Clone)]
struct VirtualTableEntry {
    table: Arc<dyn VirtualTable>,
    columns: Option<&'static [&'static str]>,
}

/// DML since the last commit, classified for cache invalidation.
pub struct DmlDirty {
    pub mutating: Vec<String>,
    pub appends: Vec<(String, i64)>,
}

#[derive(Clone)]
pub struct SchemaSnapshot {
    catalogs: Arc<Catalogs>,
    dml_dirty_tables: FxHashSet<String>,
    dml_append_tables: FxHashMap<String, i64>,
    generation: u64,
    sql_caches: SqlCacheHandle,
    catalog_origin: Option<u64>,
    catalog_stamps: Option<CatalogStamps>,
    catalog_binding: Option<CatalogBinding>,
}

pub(crate) struct DmlSnapshot {
    dirty_tables: FxHashSet<String>,
    append_tables: FxHashMap<String, i64>,
}

impl SchemaManager {
    pub fn empty() -> Self {
        Self {
            catalogs: Arc::default(),
            virtual_tables: FxHashMap::default(),
            transition_schemas: std::cell::RefCell::new(FxHashMap::default()),
            generation: 0,
            catalog_origin: None,
            catalog_stamps: None,
            catalog_binding: None,
            legacy_volatile_definition: None,
            missing_primary_key_index: None,
            missing_foreign_key_index: None,
            has_legacy_unique_keys: false,
            sql_caches: Arc::new(Mutex::new(FxHashMap::default())),
            dml_dirty_tables: std::cell::RefCell::new(FxHashSet::default()),
            dml_append_tables: std::cell::RefCell::new(FxHashMap::default()),
            fk_children_cache: std::cell::RefCell::new(None),
            trigger_conditions: std::cell::RefCell::default(),
            trigger_bodies: std::cell::RefCell::default(),
            view_queries: std::cell::RefCell::default(),
        }
    }

    /// Mark a table mutated (UPDATE/DELETE/upsert/DDL); supersedes a pending append.
    pub fn mark_dml(&self, table_name: &str) {
        let key = lower_cow(table_name);
        // Dirty implies no pending append (mark_dml_append checks dirty first;
        // this fn removes the append entry before inserting dirty).
        if self.dml_dirty_tables.borrow().contains(key.as_ref()) {
            return;
        }
        self.dml_append_tables.borrow_mut().remove(key.as_ref());
        self.dml_dirty_tables.borrow_mut().insert(key.into_owned());
    }

    /// Mark a pure append with the smallest inserted pk; no-op if already mutating.
    pub fn mark_dml_append(&self, table_name: &str, min_pk: i64) {
        let key = lower_cow(table_name);
        if self.dml_dirty_tables.borrow().contains(key.as_ref()) {
            return;
        }
        let mut appends = self.dml_append_tables.borrow_mut();
        match appends.get_mut(key.as_ref()) {
            Some(m) => *m = (*m).min(min_pk),
            None => {
                appends.insert(key.into_owned(), min_pk);
            }
        }
    }

    /// Take the touched tables, classified into mutating vs pure-append.
    pub fn drain_dml_dirty(&self) -> DmlDirty {
        DmlDirty {
            mutating: self.dml_dirty_tables.borrow_mut().drain().collect(),
            appends: self.dml_append_tables.borrow_mut().drain().collect(),
        }
    }

    pub fn has_dml_dirty(&self) -> bool {
        !self.dml_dirty_tables.borrow().is_empty() || !self.dml_append_tables.borrow().is_empty()
    }

    /// Forget pending DML markers without invalidating downstream caches.
    /// Used on rollback (uncommitted writes leave no caches stale).
    pub fn clear_dml_dirty(&self) {
        self.dml_dirty_tables.borrow_mut().clear();
        self.dml_append_tables.borrow_mut().clear();
    }

    /// The definitions to change. Those that a snapshot still shares are copied first.
    fn catalogs_mut(&mut self) -> &mut Catalogs {
        Arc::make_mut(&mut self.catalogs)
    }

    pub fn register_temp_alias(&mut self, user_name: &str, prefixed_name: String) {
        self.catalogs_mut()
            .temp_aliases
            .insert(user_name.to_ascii_lowercase(), prefixed_name);
        self.generation += 1;
    }

    pub fn unregister_temp_alias(&mut self, user_name: &str) -> Option<String> {
        let lower = user_name.to_ascii_lowercase();
        if !self.catalogs.temp_aliases.contains_key(&lower) {
            return None;
        }
        self.generation += 1;
        self.catalogs_mut().temp_aliases.remove(&lower)
    }

    pub fn temp_alias_iter(&self) -> impl Iterator<Item = (&str, &str)> + '_ {
        self.catalogs
            .temp_aliases
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Carry TEMP aliases onto a freshly loaded manager.
    ///
    /// They live only in memory, so a reload would otherwise hide this connection's
    /// TEMP tables while their rows stay on disk under the prefixed name.
    ///
    /// An alias whose backing table is absent from the reload is dropped: a TEMP
    /// table created in a rolled-back transaction has no physical table, and
    /// keeping its alias would make that name permanently unusable.
    pub fn adopt_temp_aliases(&mut self, prior: &SchemaManager) {
        for (name, prefixed) in prior.temp_alias_iter() {
            if self.get_by_storage_name(prefixed).is_some() {
                self.catalogs_mut()
                    .temp_aliases
                    .insert(name.to_string(), prefixed.to_string());
            }
        }
    }

    pub fn resolve_temp(&self, name: &str) -> String {
        let lower = name.to_ascii_lowercase();
        if let Some(prefixed) = self.catalogs.temp_aliases.get(&lower) {
            return prefixed.clone();
        }
        name.to_string()
    }

    pub fn load(db: &Database) -> Result<Self> {
        Self::load_inner(db, Cancellable::Yes)
    }

    /// Load all SQL catalogs from an already-owned read snapshot.
    pub fn load_with_read(
        db: &Database,
        rtx: &mut citadel_txn::read_txn::ReadTxn<'_>,
    ) -> Result<Self> {
        if rtx.manager_id() != db.manager().instance_id() {
            return Err(SqlError::InvalidValue(
                "read transaction belongs to a different database manager".into(),
            ));
        }
        let generation = rtx.commit_generation();
        Self::load_catalogs(db.sql_cache_handle(), rtx, Some(generation))
    }

    /// Load one table from the caller's transaction snapshot.
    pub(crate) fn load_table(
        name: &str,
        get: impl FnOnce(&[u8], &[u8]) -> citadel_core::Result<Option<Vec<u8>>>,
    ) -> Result<Option<TableSchema>> {
        let lower = lower_cow(name);
        match get(SCHEMA_TABLE, lower.as_bytes()) {
            Ok(Some(data)) => TableSchema::deserialize(&data).map(Some),
            Ok(None) | Err(citadel_core::Error::TableNotFound(_)) => Ok(None),
            Err(error) => Err(SqlError::Storage(error)),
        }
    }

    /// Loads the schema with cancellation suspended.
    ///
    /// Restoring the schema after a transaction ends is recovery, not the
    /// caller's query: a ROLLBACK under a tripped token must not fail before
    /// replacing the schema it just rolled back.
    pub(crate) fn load_ignoring_cancel(db: &Database) -> Result<Self> {
        Self::load_inner(db, Cancellable::No)
    }

    fn load_inner(db: &Database, cancellable: Cancellable) -> Result<Self> {
        let mut rtx = schema_read(db, cancellable);
        let generation = rtx.commit_generation();
        Self::load_catalogs(db.sql_cache_handle(), &mut rtx, Some(generation))
    }

    fn load_catalogs(
        sql_caches: SqlCacheHandle,
        txn: &mut impl CatalogReader,
        generation: Option<u64>,
    ) -> Result<Self> {
        let stamps = catalog_stamps(txn)?;
        let mut catalogs = Catalogs::default();
        for_each_definition(txn, SCHEMA_TABLE, TableSchema::deserialize, |table| {
            catalogs.tables.insert(table.name.clone(), table);
        })?;
        for_each_definition(txn, VIEWS_TABLE, ViewDef::deserialize, |view| {
            catalogs.views.insert(view.name.clone(), view);
        })?;
        // Their names are the keys, so they come in the order in which they fire.
        for_each_definition(txn, TRIGGERS_TABLE, TriggerDef::deserialize, |trigger| {
            let target = trigger.target.to_ascii_lowercase();
            catalogs.triggers.entry(target).or_default().push(trigger);
        })?;
        for_each_definition(txn, MATVIEWS_TABLE, MatviewDef::deserialize, |view| {
            catalogs
                .matviews
                .insert(view.name.to_ascii_lowercase(), view);
        })?;

        let mut schema = Self {
            catalogs: Arc::new(catalogs),
            catalog_origin: Some(txn.manager_id()),
            catalog_stamps: Some(stamps),
            catalog_binding: Some(CatalogBinding {
                commit_generation: generation,
                local_generation: 0,
            }),
            sql_caches,
            ..Self::empty()
        };
        schema.refresh_table_invariants();
        system_tables::register_builtins(&mut schema);
        Ok(schema)
    }

    /// Admit an immutable read snapshot before compiling or executing SQL.
    pub(crate) fn admit_read(
        &mut self,
        db: &Database,
        rtx: &mut citadel_txn::read_txn::ReadTxn<'_>,
    ) -> Result<()> {
        let generation = rtx.commit_generation();
        self.admit_catalogs(db, rtx, generation)
    }

    /// Called immediately after acquiring the exclusive writer, before any SQL
    /// mutation. Its committed generation cannot change while the writer is held.
    pub(crate) fn admit_write(
        &mut self,
        db: &Database,
        wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    ) -> Result<Option<SchemaSnapshot>> {
        self.admit_catalogs(db, wtx, db.manager().commit_generation())?;
        crate::executor::constraint_indexes::reconcile_constraint_indexes_in_txn(wtx, self)
    }

    fn admit_catalogs(
        &mut self,
        db: &Database,
        txn: &mut impl CatalogReader,
        generation: u64,
    ) -> Result<()> {
        if txn.manager_id() != db.manager().instance_id() {
            return Err(SqlError::InvalidValue(
                "transaction belongs to a different database manager".into(),
            ));
        }
        if self.catalog_origin == Some(txn.manager_id())
            && self.catalog_binding
                == Some(CatalogBinding {
                    commit_generation: Some(generation),
                    local_generation: self.generation,
                })
        {
            return Ok(());
        }
        let stamps = catalog_stamps(txn)?;
        if self.catalog_origin != Some(txn.manager_id())
            || self.catalog_stamps != Some(stamps)
            || self
                .catalog_binding
                .is_none_or(|binding| binding.local_generation != self.generation)
        {
            let mut fresh = Self::load_catalogs(db.sql_cache_handle(), txn, Some(generation))?;
            fresh.bump_generation_past(self.generation);
            if self.catalog_origin == Some(txn.manager_id()) {
                fresh.adopt_temp_aliases(self);
                fresh.restore_dml_snapshot(self.save_dml_snapshot());
                fresh.virtual_tables.extend(
                    self.virtual_tables
                        .iter()
                        .map(|(name, table)| (name.clone(), table.clone())),
                );
            } else if self.catalog_origin.is_none() {
                // User virtual tables registered before first admission have
                // no prior database provenance. Persisted/local dirty state
                // is never carried from a different manager.
                fresh.virtual_tables.extend(
                    self.virtual_tables
                        .iter()
                        .map(|(name, table)| (name.clone(), table.clone())),
                );
            }
            *self = fresh;
        }
        self.catalog_stamps = Some(stamps);
        self.catalog_binding = Some(CatalogBinding {
            commit_generation: Some(generation),
            local_generation: self.generation,
        });
        Ok(())
    }

    /// Whether the definitions are still those of the commit that was admitted last.
    pub(crate) fn is_as_committed(&self) -> bool {
        self.catalog_binding.is_some_and(|binding| {
            binding.commit_generation.is_some() && binding.local_generation == self.generation
        })
    }

    /// Publish only the generation returned by this admitted writer's commit.
    /// A later concurrent commit must still differ when its snapshot is admitted.
    pub(crate) fn bind_committed_catalog(&mut self, manager_id: u64, generation: u64) {
        if self.catalog_origin == Some(manager_id) && self.catalog_stamps.is_some() {
            if let Some(binding) = &mut self.catalog_binding {
                if binding.local_generation == self.generation {
                    binding.commit_generation = Some(generation);
                }
            }
        }
    }

    /// A public caller can alternate caches inside one writer, whose catalog
    /// pages can change in place without a new root stamp. Compare exact
    /// persisted definitions here; Connection's admitted route skips this scan.
    pub(crate) fn admit_owned_write(
        &mut self,
        wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    ) -> Result<()> {
        self.check_writer_origin(wtx)?;
        let mut fresh = Self::load_catalogs(self.sql_caches.clone(), wtx, None)?;
        if self.catalog_origin.is_none() || self.catalog_records()? != fresh.catalog_records()? {
            fresh.bump_generation_past(self.generation);
            fresh.adopt_temp_aliases(self);
            fresh.virtual_tables.extend(
                self.virtual_tables
                    .iter()
                    .map(|(name, table)| (name.clone(), table.clone())),
            );
            fresh.restore_dml_snapshot(self.save_dml_snapshot());
            *self = fresh;
        } else {
            self.catalog_origin = fresh.catalog_origin;
            self.catalog_stamps = fresh.catalog_stamps;
        }
        self.catalog_binding = Some(CatalogBinding {
            commit_generation: None,
            local_generation: self.generation,
        });
        // The public caller owns the surrounding writer and its eventual
        // commit/rollback; backfill itself restores both snapshots on failure.
        let _ =
            crate::executor::constraint_indexes::reconcile_constraint_indexes_in_txn(wtx, self)?;
        Ok(())
    }

    fn check_writer_origin(&self, wtx: &citadel_txn::write_txn::WriteTxn<'_>) -> Result<()> {
        if self
            .catalog_origin
            .is_some_and(|origin| origin != wtx.manager_id())
        {
            return Err(SqlError::InvalidValue(
                "SQL schema belongs to a different database manager".into(),
            ));
        }
        Ok(())
    }

    fn catalog_records(&self) -> Result<[std::collections::BTreeMap<String, Vec<u8>>; 4]> {
        let mut records: [std::collections::BTreeMap<String, Vec<u8>>; 4] = Default::default();
        for (name, table) in &self.catalogs.tables {
            records[0].insert(name.clone(), table.try_serialize()?);
        }
        for (name, view) in &self.catalogs.views {
            records[1].insert(name.clone(), view.try_serialize()?);
        }
        for trigger in self.all_triggers() {
            records[2].insert(trigger.name.clone(), trigger.try_serialize()?);
        }
        for (name, view) in &self.catalogs.matviews {
            records[3].insert(name.clone(), view.try_serialize()?);
        }
        Ok(records)
    }

    pub(crate) fn bind_write_catalog(
        &mut self,
        wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    ) -> Result<()> {
        self.catalog_stamps = Some(catalog_stamps(wtx)?);
        self.catalog_binding = Some(CatalogBinding {
            commit_generation: None,
            local_generation: self.generation,
        });
        Ok(())
    }

    pub(crate) fn validate_write_catalog(
        &self,
        wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    ) -> Result<()> {
        self.check_writer_origin(wtx)?;
        let fresh = Self::load_catalogs(self.sql_caches.clone(), wtx, None)?;
        if self.catalog_records()? == fresh.catalog_records()? {
            Ok(())
        } else {
            Err(SqlError::InvalidValue("SQL schema does not match the supplied write snapshot; execute_in_txn admits a mutable schema before mutation".into()))
        }
    }

    pub(crate) fn validate_read_catalog(
        &self,
        rtx: &mut citadel_txn::read_txn::ReadTxn<'_>,
    ) -> Result<()> {
        if self.catalog_origin != Some(rtx.manager_id()) {
            return Err(SqlError::InvalidValue(
                "SQL schema belongs to a different database manager".into(),
            ));
        }
        let generation = rtx.commit_generation();
        if let Some(binding) = self.catalog_binding {
            if binding.local_generation == self.generation
                && (binding.commit_generation == Some(generation)
                    || self.catalog_stamps == Some(catalog_stamps(rtx)?))
            {
                return Ok(());
            }
        }
        let fresh = Self::load_catalogs(self.sql_caches.clone(), rtx, Some(generation))?;
        if self.catalog_records()? == fresh.catalog_records()? {
            Ok(())
        } else {
            Err(SqlError::InvalidValue("SQL schema does not match the supplied read snapshot; load that snapshot before execution".into()))
        }
    }

    pub fn get_virtual(&self, name: &str) -> Option<&Arc<dyn VirtualTable>> {
        self.virtual_tables.get(name).map(|entry| &entry.table)
    }

    pub fn register_virtual(&mut self, vt: Arc<dyn VirtualTable>) {
        let name = vt.name().to_ascii_lowercase();
        self.virtual_tables.insert(
            name,
            VirtualTableEntry {
                table: vt,
                columns: None,
            },
        );
    }

    pub(crate) fn register_builtin_virtual(
        &mut self,
        vt: Arc<dyn VirtualTable>,
        columns: &'static [&'static str],
    ) {
        let name = vt.name().to_ascii_lowercase();
        self.virtual_tables.insert(
            name,
            VirtualTableEntry {
                table: vt,
                columns: Some(columns),
            },
        );
    }

    /// Static columns belong to this registration, never merely its name.
    pub(crate) fn virtual_columns(&self, name: &str) -> Option<&'static [&'static str]> {
        self.virtual_tables
            .get(name)
            .and_then(|entry| entry.columns)
    }

    pub fn get(&self, name: &str) -> Option<&TableSchema> {
        // Hot callers pass pre-lowered names; those skip the String alloc.
        if name.bytes().any(|b| b.is_ascii_uppercase()) {
            self.get_lower(&name.to_ascii_lowercase())
        } else {
            self.get_lower(name)
        }
    }

    /// Look up a resolved physical table name.
    /// Catalog-wide operations must not apply TEMP or view shadowing again.
    pub(crate) fn get_by_storage_name(&self, name: &str) -> Option<&TableSchema> {
        self.catalogs.tables.get(lower_cow(name).as_ref())
    }

    /// Resolution precedence: transition > matview > temp alias > base table.
    fn get_lower(&self, lower: &str) -> Option<&TableSchema> {
        let Catalogs {
            tables,
            matviews,
            temp_aliases,
            ..
        } = self.catalogs.as_ref();
        if let Some(prefixed) = transition_table_lookup(lower) {
            if let Some(s) = tables.get(&prefixed) {
                return Some(s);
            }
            if let Some(&leaked) = self.transition_schemas.borrow().get(&prefixed) {
                return Some(leaked);
            }
        }
        if !matviews.is_empty() {
            if let Some(mv) = matviews.get(lower) {
                return tables.get(&mv.backing_table);
            }
        }
        if !temp_aliases.is_empty() {
            if let Some(prefixed) = temp_aliases.get(lower) {
                return tables.get(prefixed);
            }
        }
        // Table keys are registered lowercase; one canonical probe suffices.
        tables.get(lower)
    }

    pub fn register_transition_schema(&self, storage_name: String, schema: TableSchema) {
        let leaked: &'static TableSchema = Box::leak(Box::new(schema));
        self.transition_schemas
            .borrow_mut()
            .insert(storage_name, leaked);
    }

    pub fn unregister_transition_schema(&self, storage_name: &str) {
        self.transition_schemas.borrow_mut().remove(storage_name);
    }

    pub fn contains(&self, name: &str) -> bool {
        if name.bytes().any(|b| b.is_ascii_uppercase()) {
            self.contains_lower(&name.to_ascii_lowercase())
        } else {
            self.contains_lower(name)
        }
    }

    fn contains_lower(&self, lower: &str) -> bool {
        let Catalogs {
            tables,
            matviews,
            temp_aliases,
            ..
        } = self.catalogs.as_ref();
        transition_table_lookup(lower).is_some()
            || (!matviews.is_empty() && matviews.contains_key(lower))
            || (!temp_aliases.is_empty() && temp_aliases.contains_key(lower))
            || tables.contains_key(lower)
    }

    /// A false result proves schema-directed evaluation cannot observe an
    /// internal literal-binding vector. Scan all tables because FK validation
    /// can decode referenced rows; enabled trigger bodies remain conservative.
    /// Callers cache this proof alongside their existing schema generation.
    pub(crate) fn may_read_scoped_parameters(&self) -> bool {
        self.all_triggers().any(|trigger| trigger.enabled)
            || self
                .all_schemas()
                .any(TableSchema::may_read_scoped_parameters)
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) fn legacy_volatile_definition(&self) -> Option<&str> {
        self.legacy_volatile_definition.as_deref()
    }

    /// Several legacy keys can identify one value under SQL equality.
    /// Check only the target table and keep ordinary catalogs on a single branch.
    pub(crate) fn needs_key_upgrade(&self, table: &TableSchema) -> bool {
        self.has_legacy_unique_keys && table.has_legacy_unique_key()
    }

    pub(crate) fn require_current_keys(&self, table: &TableSchema) -> Result<()> {
        if self.needs_key_upgrade(table) {
            return Err(table.key_upgrade_error());
        }
        Ok(())
    }

    fn refresh_table_invariants(&mut self) {
        let tables = &self.catalogs.tables;
        self.legacy_volatile_definition = tables
            .values()
            .find_map(TableSchema::volatile_persisted_expression);
        self.has_legacy_unique_keys = tables.values().any(|table| table.has_legacy_unique_key());
        self.missing_primary_key_index = tables
            .values()
            .find(|table| {
                !table.primary_key_has_binary_collation()
                    && table.primary_key_equality_index().is_none()
            })
            .map(|table| table.name.clone());
        self.missing_foreign_key_index =
            crate::executor::constraint_indexes::first_missing_foreign_key_index(self);
    }

    pub(crate) fn missing_constraint_index(&self) -> Option<&str> {
        self.missing_primary_key_index
            .as_deref()
            .or(self.missing_foreign_key_index.as_deref())
    }

    pub fn register(&mut self, schema: TableSchema) {
        let lower = schema.name.to_ascii_lowercase();
        self.catalogs_mut().tables.insert(lower, schema);
        self.refresh_table_invariants();
        self.generation += 1;
    }

    pub fn remove(&mut self, name: &str) -> Option<TableSchema> {
        let lower = name.to_ascii_lowercase();
        let result = self.catalogs_mut().tables.remove(&lower);
        if result.is_some() {
            self.refresh_table_invariants();
            self.generation += 1;
        }
        result
    }

    pub fn table_names(&self) -> Vec<&str> {
        self.catalogs.tables.keys().map(|s| s.as_str()).collect()
    }

    pub fn all_schemas(&self) -> impl Iterator<Item = &TableSchema> {
        self.catalogs.tables.values()
    }

    pub fn get_view(&self, name: &str) -> Option<&ViewDef> {
        self.catalogs.views.get(lower_cow(name).as_ref())
    }

    /// The query that defines a view, made ready from its stored SQL once in a schema generation.
    pub(crate) fn view_query(&self, view: &ViewDef) -> Result<Arc<SelectQuery>> {
        let queries = &self.view_queries;
        let known = queries.borrow_mut().known(self.generation, &view.sql);
        if let Some(query) = known {
            return Ok(query);
        }
        let Statement::Select(mut query) = parse_sql(&view.sql)? else {
            return Err(SqlError::InvalidValue("view body is not a SELECT".into()));
        };
        // Views that read each other in a circle ask for this query again and find it as written.
        queries.borrow_mut().keep(&view.sql, (*query).clone());
        normalize_query(self, &mut query);
        Ok(queries.borrow_mut().keep(&view.sql, *query))
    }

    pub fn register_view(&mut self, view: ViewDef) {
        let lower = view.name.to_ascii_lowercase();
        self.catalogs_mut().views.insert(lower, view);
        self.generation += 1;
    }

    pub fn remove_view(&mut self, name: &str) -> Option<ViewDef> {
        let lower = name.to_ascii_lowercase();
        let result = self.catalogs_mut().views.remove(&lower);
        if result.is_some() {
            self.generation += 1;
        }
        result
    }

    pub fn view_names(&self) -> Vec<&str> {
        self.catalogs.views.keys().map(|s| s.as_str()).collect()
    }

    pub fn triggers_for(&self, target: &str) -> &[TriggerDef] {
        let triggers = &self.catalogs.triggers;
        if triggers.is_empty() {
            return &[];
        }
        triggers
            .get(lower_cow(target).as_ref())
            .map_or(&[], |group| group.as_slice())
    }

    pub fn all_triggers(&self) -> impl Iterator<Item = &TriggerDef> + '_ {
        self.catalogs.triggers.values().flatten()
    }

    /// A trigger's WHEN condition, parsed from its stored SQL once in a schema generation.
    pub(crate) fn trigger_condition(&self, sql: &str) -> Result<Arc<Expr>> {
        let mut conditions = self.trigger_conditions.borrow_mut();
        conditions.get(self.generation, sql, parse_sql_expr)
    }

    /// A trigger's body, parsed from its stored SQL once in a schema generation. Its
    /// qualified columns are as written: each firing resolves a copy.
    pub(crate) fn trigger_body(&self, sql: &str) -> Result<Arc<Vec<Statement>>> {
        let mut bodies = self.trigger_bodies.borrow_mut();
        bodies.get(self.generation, sql, parse_unresolved_multi)
    }

    pub fn register_trigger(&mut self, trig: TriggerDef) {
        let target = trig.target.to_ascii_lowercase();
        let bucket = self.catalogs_mut().triggers.entry(target).or_default();
        bucket.push(trig);
        bucket.sort_by(|a, b| a.name.cmp(&b.name));
        self.generation += 1;
    }

    pub fn remove_trigger(&mut self, name: &str) -> Option<TriggerDef> {
        let lower = name.to_ascii_lowercase();
        let mut result = None;
        for bucket in self.catalogs_mut().triggers.values_mut() {
            if let Some(pos) = bucket
                .iter()
                .position(|t| t.name.eq_ignore_ascii_case(&lower))
            {
                result = Some(bucket.remove(pos));
                break;
            }
        }
        if result.is_some() {
            self.generation += 1;
        }
        result
    }

    /// Caller is responsible for dropping the returned triggers' on-disk catalog rows.
    pub fn remove_triggers_for(&mut self, target: &str) -> Vec<TriggerDef> {
        let key = target.to_ascii_lowercase();
        let removed = self.catalogs_mut().triggers.remove(&key);
        let removed = removed.unwrap_or_default();
        if !removed.is_empty() {
            self.generation += 1;
        }
        removed
    }

    pub fn find_trigger(&self, name: &str) -> Option<(&str, &TriggerDef)> {
        let lower = name.to_ascii_lowercase();
        for (target, bucket) in &self.catalogs.triggers {
            if let Some(t) = bucket.iter().find(|t| t.name.eq_ignore_ascii_case(&lower)) {
                return Some((target.as_str(), t));
            }
        }
        None
    }

    pub fn set_trigger_enabled(&mut self, name: &str, enabled: bool) -> bool {
        let lower = name.to_ascii_lowercase();
        for bucket in self.catalogs_mut().triggers.values_mut() {
            if let Some(t) = bucket
                .iter_mut()
                .find(|t| t.name.eq_ignore_ascii_case(&lower))
            {
                t.enabled = enabled;
                self.generation += 1;
                return true;
            }
        }
        false
    }

    pub fn set_all_triggers_enabled(&mut self, target: &str, enabled: bool) -> usize {
        let key = target.to_ascii_lowercase();
        let bucket = match self.catalogs_mut().triggers.get_mut(&key) {
            Some(b) => b,
            None => return 0,
        };
        let count = bucket.len();
        for t in bucket {
            t.enabled = enabled;
        }
        if count > 0 {
            self.generation += 1;
        }
        count
    }

    pub fn ensure_triggers_table(wtx: &mut citadel_txn::write_txn::WriteTxn<'_>) -> Result<()> {
        match wtx.create_table(TRIGGERS_TABLE) {
            Ok(()) => Ok(()),
            Err(citadel_core::Error::TableAlreadyExists(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn save_trigger(
        wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
        trig: &TriggerDef,
    ) -> Result<()> {
        let data = trig.try_serialize()?;
        Self::ensure_triggers_table(wtx)?;
        let lower = trig.name.to_ascii_lowercase();
        wtx.table_insert(TRIGGERS_TABLE, lower.as_bytes(), &data)
            .map_err(crate::error::SqlError::from)?;
        Ok(())
    }

    pub fn delete_trigger(
        wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
        name: &str,
    ) -> Result<()> {
        Self::ensure_triggers_table(wtx)?;
        let lower = name.to_ascii_lowercase();
        wtx.table_delete(TRIGGERS_TABLE, lower.as_bytes())
            .map_err(crate::error::SqlError::from)?;
        Ok(())
    }

    pub fn save_view(wtx: &mut citadel_txn::write_txn::WriteTxn<'_>, view: &ViewDef) -> Result<()> {
        let lower = view.name.to_ascii_lowercase();
        let data = view.try_serialize()?;
        wtx.table_insert(VIEWS_TABLE, lower.as_bytes(), &data)?;
        Ok(())
    }

    pub fn delete_view(wtx: &mut citadel_txn::write_txn::WriteTxn<'_>, name: &str) -> Result<()> {
        let lower = name.to_ascii_lowercase();
        wtx.table_delete(VIEWS_TABLE, lower.as_bytes())
            .map_err(|e| match e {
                citadel_core::Error::TableNotFound(_) => SqlError::ViewNotFound(name.into()),
                other => SqlError::Storage(other),
            })?;
        Ok(())
    }

    pub fn ensure_views_table(wtx: &mut citadel_txn::write_txn::WriteTxn<'_>) -> Result<()> {
        match wtx.create_table(VIEWS_TABLE) {
            Ok(()) => Ok(()),
            Err(citadel_core::Error::TableAlreadyExists(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn get_matview(&self, name: &str) -> Option<&MatviewDef> {
        self.catalogs.matviews.get(lower_cow(name).as_ref())
    }

    pub fn matview_names(&self) -> Vec<&str> {
        self.catalogs.matviews.keys().map(|s| s.as_str()).collect()
    }

    pub fn all_matviews(&self) -> impl Iterator<Item = &MatviewDef> + '_ {
        self.catalogs.matviews.values()
    }

    pub fn register_matview(&mut self, mv: MatviewDef) {
        let lower = mv.name.to_ascii_lowercase();
        self.catalogs_mut().matviews.insert(lower, mv);
        self.generation += 1;
    }

    pub fn remove_matview(&mut self, name: &str) -> Option<MatviewDef> {
        let lower = name.to_ascii_lowercase();
        let removed = self.catalogs_mut().matviews.remove(&lower);
        if removed.is_some() {
            self.generation += 1;
        }
        removed
    }

    pub fn ensure_matviews_table(wtx: &mut citadel_txn::write_txn::WriteTxn<'_>) -> Result<()> {
        match wtx.create_table(MATVIEWS_TABLE) {
            Ok(()) => Ok(()),
            Err(citadel_core::Error::TableAlreadyExists(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn save_matview(
        wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
        mv: &MatviewDef,
    ) -> Result<()> {
        let data = mv.try_serialize()?;
        Self::ensure_matviews_table(wtx)?;
        let lower = mv.name.to_ascii_lowercase();
        wtx.table_insert(MATVIEWS_TABLE, lower.as_bytes(), &data)?;
        Ok(())
    }

    pub fn delete_matview(
        wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
        name: &str,
    ) -> Result<()> {
        Self::ensure_matviews_table(wtx)?;
        let lower = name.to_ascii_lowercase();
        wtx.table_delete(MATVIEWS_TABLE, lower.as_bytes())
            .map_err(crate::error::SqlError::from)?;
        Ok(())
    }

    pub fn child_fks_for(&self, parent: &str) -> Vec<(&str, &ForeignKeySchemaEntry)> {
        self.ensure_fk_children_cache();
        let cache = self.fk_children_cache.borrow();
        let Some((_, map)) = cache.as_ref() else {
            return Vec::new();
        };
        let Some(children) = map.get(parent) else {
            return Vec::new();
        };
        children
            .iter()
            .map(|(child, fk_idx)| {
                let schema = &self.catalogs.tables[child];
                (schema.name.as_str(), &schema.foreign_keys[*fk_idx])
            })
            .collect()
    }

    /// Rebuild the reverse FK index iff it is stale for the current generation.
    fn ensure_fk_children_cache(&self) {
        if matches!(self.fk_children_cache.borrow().as_ref(), Some((g, _)) if *g == self.generation)
        {
            return;
        }
        let mut map: FxHashMap<String, Vec<(String, usize)>> = FxHashMap::default();
        for (child_name, schema) in &self.catalogs.tables {
            for (fk_idx, fk) in schema.foreign_keys.iter().enumerate() {
                map.entry(fk.foreign_table.clone())
                    .or_default()
                    .push((child_name.clone(), fk_idx));
            }
        }
        *self.fk_children_cache.borrow_mut() = Some((self.generation, map));
    }

    pub fn save_schema(
        wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
        schema: &TableSchema,
    ) -> Result<()> {
        let lower = schema.name.to_ascii_lowercase();
        let data = schema.try_serialize()?;
        wtx.table_insert(SCHEMA_TABLE, lower.as_bytes(), &data)?;
        Ok(())
    }

    pub fn delete_schema(wtx: &mut citadel_txn::write_txn::WriteTxn<'_>, name: &str) -> Result<()> {
        let lower = name.to_ascii_lowercase();
        wtx.table_delete(SCHEMA_TABLE, lower.as_bytes())
            .map_err(|e| match e {
                citadel_core::Error::TableNotFound(_) => SqlError::TableNotFound(name.into()),
                other => SqlError::Storage(other),
            })?;
        Ok(())
    }

    pub fn ensure_schema_table(wtx: &mut citadel_txn::write_txn::WriteTxn<'_>) -> Result<()> {
        match wtx.create_table(SCHEMA_TABLE) {
            Ok(()) => Ok(()),
            Err(citadel_core::Error::TableAlreadyExists(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn save_snapshot(&self) -> SchemaSnapshot {
        SchemaSnapshot {
            catalogs: Arc::clone(&self.catalogs),
            dml_dirty_tables: self.dml_dirty_tables.borrow().clone(),
            dml_append_tables: self.dml_append_tables.borrow().clone(),
            generation: self.generation,
            sql_caches: self.sql_caches.clone(),
            catalog_origin: self.catalog_origin,
            catalog_stamps: self.catalog_stamps,
            catalog_binding: self.catalog_binding,
        }
    }

    pub(crate) fn save_dml_snapshot(&self) -> DmlSnapshot {
        DmlSnapshot {
            dirty_tables: self.dml_dirty_tables.borrow().clone(),
            append_tables: self.dml_append_tables.borrow().clone(),
        }
    }

    pub(crate) fn restore_dml_snapshot(&self, snap: DmlSnapshot) {
        *self.dml_dirty_tables.borrow_mut() = snap.dirty_tables;
        *self.dml_append_tables.borrow_mut() = snap.append_tables;
    }

    pub fn restore_snapshot(&mut self, snap: SchemaSnapshot) {
        // Equal generations prove nothing changed since the snapshot: restore
        // is a no-op and plans stay valid. Otherwise never rewind - a plan
        // compiled after the snapshot must not revalidate against it.
        if self.generation != snap.generation {
            self.generation = self.generation.max(snap.generation) + 1;
        }
        self.sql_caches = snap.sql_caches;
        self.catalog_origin = snap.catalog_origin;
        self.catalog_stamps = snap.catalog_stamps;
        self.catalog_binding = snap.catalog_binding;
        // Definitions that did not change are still those of the snapshot.
        if !Arc::ptr_eq(&self.catalogs, &snap.catalogs) {
            self.catalogs = snap.catalogs;
            self.refresh_table_invariants();
        }
        *self.dml_dirty_tables.borrow_mut() = snap.dml_dirty_tables;
        *self.dml_append_tables.borrow_mut() = snap.dml_append_tables;
    }

    /// Advance the generation strictly past `prior` so plans compiled against
    /// a predecessor manager can never revalidate against this one.
    pub fn bump_generation_past(&mut self, prior: u64) {
        if self.generation <= prior {
            self.generation = prior + 1;
        }
    }
}

#[cfg(test)]
#[path = "schema_tests.rs"]
mod tests;
