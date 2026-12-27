use citadel_txn::write_txn::WriteTxn;

use crate::error::{Result, SqlError};
use crate::parser::ReindexTarget;
use crate::schema::SchemaManager;
use crate::types::{ExecutionResult, IndexDef, IndexKey, IndexKind, InvertedKind, TableSchema};

use super::constraint_indexes::{name_primary_key_duplicate, reconcile_constraint_indexes_in_txn};
use super::index_build::IndexBuildPlan;

enum Scope {
    Tables(Vec<String>),
    Index { table: String, index: String },
}

pub(super) fn exec_reindex_in_txn(
    wtx: &mut WriteTxn<'_>,
    schema: &mut SchemaManager,
    target: &ReindexTarget,
) -> Result<ExecutionResult> {
    let scope = resolve(schema, target)?;
    super::with_statement_savepoint(wtx, schema, |wtx, schema| {
        match scope {
            Scope::Tables(tables) => {
                for table in &tables {
                    reindex_table(wtx, schema, table)?;
                }
                // A primary key may now need a separate equality index.
                upgrade_child_lookups(wtx, schema)?;
                reconcile_constraint_indexes_in_txn(wtx, schema)?;
            }
            Scope::Index { table, index } => {
                let table = schema
                    .get_by_storage_name(&table)
                    .ok_or_else(|| SqlError::TableNotFound(table.clone()))?;
                let index = table
                    .index_by_name(&index)
                    .ok_or_else(|| SqlError::IndexNotFound(index.clone()))?;
                rebuild(wtx, table, index)?;
            }
        }
        Ok(ExecutionResult::Ok)
    })
}

fn resolve(schema: &SchemaManager, target: &ReindexTarget) -> Result<Scope> {
    let table = |name: &str| {
        let lower = name.to_ascii_lowercase();
        schema
            .get(&lower)
            .or_else(|| schema.get(&schema.resolve_temp(&lower)))
            .map(|table| Scope::Tables(vec![table.name.clone()]))
    };
    let index = |name: &str| {
        let lower = name.to_ascii_lowercase();
        super::ddl::find_index_in_schemas(schema, &lower).map(|(table, _)| Scope::Index {
            table,
            index: lower,
        })
    };
    match target {
        ReindexTarget::All => {
            let mut tables: Vec<String> = schema.all_schemas().map(|t| t.name.clone()).collect();
            tables.sort_unstable();
            Ok(Scope::Tables(tables))
        }
        ReindexTarget::Table(name) => {
            table(name).ok_or_else(|| SqlError::TableNotFound(name.clone()))
        }
        ReindexTarget::Index(name) => {
            index(name).ok_or_else(|| SqlError::IndexNotFound(name.clone()))
        }
        ReindexTarget::TableOrIndex(name) => table(name)
            .or_else(|| index(name))
            .ok_or_else(|| SqlError::TableNotFound(name.clone())),
    }
}

/// Upgrade type-specific keys together. The statement savepoint rolls
/// back the catalog and all new indexes if equal keys collide.
fn reindex_table(wtx: &mut WriteTxn<'_>, schema: &mut SchemaManager, name: &str) -> Result<()> {
    let mut table = schema
        .get_by_storage_name(name)
        .cloned()
        .ok_or_else(|| SqlError::TableNotFound(name.to_string()))?;
    for column in &mut table.columns {
        if let Some(fixed) = column.data_type.fixed_collation() {
            column.collation = fixed;
        }
    }
    for key in table.indices.iter_mut().flat_map(|index| &mut index.keys) {
        if let IndexKey::Column { idx, collate } = key {
            if let Some(fixed) = table.columns[*idx as usize].data_type.fixed_collation() {
                *collate = fixed;
            }
        }
    }
    table.upgrade_value_keys();
    for index in &table.indices {
        rebuild(wtx, &table, index)?;
    }
    SchemaManager::save_schema(wtx, &table)?;
    schema.register(table);
    Ok(())
}

/// An older child lookup may differ from the required one only in how
/// it spells JSON keys. Reuse it, preserving its name. A UNIQUE constraint
/// changes only when its own table is explicitly reindexed.
fn upgrade_child_lookups(wtx: &mut WriteTxn<'_>, schema: &mut SchemaManager) -> Result<()> {
    if schema.missing_constraint_index().is_none() {
        return Ok(());
    }
    let mut updated = Vec::new();
    for child in schema.all_schemas().filter(|t| !t.foreign_keys.is_empty()) {
        let mut table = None;
        for lookup in super::fk::child_indexes_to_add(schema, child, |_| false)? {
            let columns = lookup.columns_vec();
            let reusable = |index: &IndexDef| {
                !index.unique
                    && index.is_full_column_btree(&columns)
                    && index
                        .keys
                        .iter()
                        .enumerate()
                        .all(|(i, _)| index.collation_at(i) == lookup.collation_at(i))
            };
            let Some(slot) = table
                .as_ref()
                .unwrap_or(child)
                .indices
                .iter()
                .position(reusable)
            else {
                continue;
            };
            let changed = table.get_or_insert_with(|| child.clone());
            let name = changed.indices[slot].name.clone();
            changed.forget_index_format(&name);
            rebuild(wtx, changed, &changed.indices[slot])?;
        }
        if let Some(changed) = table {
            SchemaManager::save_schema(wtx, &changed)?;
            updated.push(changed);
        }
    }
    for table in updated {
        schema.register(table);
    }
    Ok(())
}

fn rebuild(wtx: &mut WriteTxn<'_>, table: &TableSchema, index: &IndexDef) -> Result<()> {
    let storage = TableSchema::index_table_name(&table.name, &index.name);
    wtx.table_truncate(&storage).map_err(SqlError::Storage)?;
    if matches!(index.kind, IndexKind::Inverted(InvertedKind::Ann { .. })) {
        super::ann_persist::purge_segment(wtx, &table.name)?;
    }
    let cancel = wtx.cancel_token().cloned();
    IndexBuildPlan::new(table, index, cancel.as_ref())?
        .build(wtx, &storage)
        .map_err(|error| name_primary_key_duplicate(table, index, error))
}
