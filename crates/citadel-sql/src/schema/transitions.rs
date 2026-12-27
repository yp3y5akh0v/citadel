//! Transition tables are visible only inside one statement trigger. A nested
//! trigger inherits the current bindings and can shadow them until it returns.

use super::{Result, SchemaManager, SqlError, StatementState, TableSchema};
use std::cell::{RefCell, RefMut};
use std::mem;
use std::sync::Arc;

/// A trigger runs synchronously in the calling statement. Share its immutable
/// catalogs and lend it the statement's mutable caches and write set. No alias
/// is published on the connection or on another connection's thread.
pub(crate) struct TriggerScope<'a> {
    parent: RefMut<'a, StatementState>,
    body: SchemaManager,
}

impl SchemaManager {
    pub(crate) fn trigger_scope(&self) -> TriggerScope<'_> {
        let mut parent = self.statement.borrow_mut();
        let body = Self {
            catalogs: Arc::clone(&self.catalogs),
            virtual_tables: Arc::clone(&self.virtual_tables),
            transition_schemas: Default::default(),
            transition_aliases: self.transition_aliases.clone(),
            generation: self.generation,
            catalog_origin: self.catalog_origin,
            catalog_stamps: self.catalog_stamps,
            catalog_binding: self.catalog_binding,
            legacy_volatile_definition: self.legacy_volatile_definition.clone(),
            missing_primary_key_index: self.missing_primary_key_index.clone(),
            missing_foreign_key_index: self.missing_foreign_key_index.clone(),
            has_legacy_unique_keys: self.has_legacy_unique_keys,
            sql_caches: Arc::clone(&self.sql_caches),
            statement: RefCell::new(mem::take(&mut *parent)),
        };
        TriggerScope { parent, body }
    }

    /// Register the schema by its temporary storage name. The alias that
    /// exposes it to a trigger is bound only after its rows have been written.
    pub fn register_transition_schema(&self, storage_name: String, schema: TableSchema) {
        self.transition_schemas
            .borrow_mut()
            .insert(storage_name, Arc::new(schema));
    }

    pub fn unregister_transition_schema(&self, storage_name: &str) {
        self.transition_schemas.borrow_mut().remove(storage_name);
    }
}

impl TriggerScope<'_> {
    pub(crate) fn schema(&self) -> &SchemaManager {
        &self.body
    }

    pub(crate) fn bind(&mut self, alias: &str, storage: &str) -> Result<()> {
        let table = self
            .body
            .transition_schemas
            .get_mut()
            .remove(storage)
            .ok_or_else(|| SqlError::TableNotFound(storage.into()))?;
        self.body
            .transition_aliases
            .insert(alias.to_ascii_lowercase(), table);
        Ok(())
    }
}

impl Drop for TriggerScope<'_> {
    fn drop(&mut self) {
        // The parent was borrowed before moving anything. Restoration needs
        // no runtime borrow, even while unwinding a failed trigger body.
        *self.parent = mem::take(self.body.statement.get_mut());
    }
}
