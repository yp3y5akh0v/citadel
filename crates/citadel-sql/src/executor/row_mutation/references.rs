//! Foreign keys that name the rows a statement changes, and what becomes of the rows that
//! hold them.

use std::borrow::Cow;
use std::cell::OnceCell;
use std::rc::Rc;

use citadel_txn::write_txn::WriteTxn;
use rustc_hash::{FxHashMap, FxHashSet};

use super::store::KeyMoves;
use super::{evaluate_update, Mutation, Operation, RowChange, Target};
use crate::encoding::encode_composite_key_from_indices;
use crate::error::{Result, SqlError};
use crate::executor::fk::{check_row_reference, ReferenceKey};
use crate::executor::helpers::{
    check_cancel, fetch_child_rows, find_cascading_idx, scan_fk_index_keys, FkChildHits,
};
use crate::parser::{Expr, ReferentialAction};
use crate::schema::SchemaManager;
use crate::types::{ForeignKeySchemaEntry, IndexDef, TableSchema, Value};

/// A foreign key that names the changed table, resolved once for a statement.
pub(super) struct ChildReference<'a> {
    child: &'a TableSchema,
    fk: &'a ForeignKeySchemaEntry,
    /// The columns it names, and how the parent compares them.
    key: ReferenceKey,
    /// What a change of the child sets off. One statement always acts on it in the same way.
    target: OnceCell<Rc<Target<'a>>>,
}

/// A key that children still name after their parent gave it up.
pub(super) struct ReferenceCheck<'a> {
    reference: Rc<ChildReference<'a>>,
    key: Vec<u8>,
}

/// The children of one parent that gave up the key they name.
struct Family<'p> {
    parent: &'p RowChange,
    key: Vec<u8>,
    children: FkChildHits,
}

impl<'a> ChildReference<'a> {
    pub(super) fn all(schema: &'a SchemaManager, parent: &TableSchema) -> Result<Vec<Rc<Self>>> {
        schema
            .child_fks_for(&parent.name)
            .into_iter()
            .map(|(child, fk)| {
                Ok(Rc::new(Self {
                    child: schema
                        .get(child)
                        .ok_or_else(|| SqlError::TableNotFound(child.into()))?,
                    fk,
                    key: ReferenceKey::new(parent, fk)?,
                    target: OnceCell::new(),
                }))
            })
            .collect()
    }

    fn refers_to_itself(&self) -> bool {
        self.fk.foreign_table == self.child.name
    }

    fn action(&self, deleting: bool) -> ReferentialAction {
        if deleting {
            self.fk.on_delete
        } else {
            self.fk.on_update
        }
    }

    fn index(&self) -> Result<&'a IndexDef> {
        find_cascading_idx(self.child, self.fk, &self.key).ok_or_else(|| {
            SqlError::ForeignKeyViolation(format!(
                "no index backs the foreign key on '{}'",
                self.child.name
            ))
        })
    }

    fn child_target(&self, schema: &'a SchemaManager, deleted: bool) -> Result<Rc<Target<'a>>> {
        if let Some(target) = self.target.get() {
            return Ok(Rc::clone(target));
        }
        schema.require_current_keys(self.child)?;
        let names = || self.names().map(String::from).collect();
        let target = Rc::new(Target::new(schema, self.child, (!deleted).then(names))?);
        Ok(Rc::clone(self.target.get_or_init(|| target)))
    }

    fn names(&self) -> impl Iterator<Item = &'a str> + '_ {
        let columns = &self.child.columns;
        let own = self.fk.columns.iter();
        own.map(|&i| columns[i as usize].name.as_str())
    }

    /// Whether two rows agree in these columns, as the parent compares them.
    fn agree(&self, columns: &[u16], a: &[Value], b: &[Value]) -> bool {
        columns.iter().enumerate().all(|(position, &i)| {
            let i = i as usize;
            self.key.value_equal(position, &a[i], &b[i])
        })
    }

    /// The values of these columns in the form in which equal keys are equal bytes. A NULL is
    /// equal to nothing.
    fn compared(&self, columns: &[u16], row: &[Value]) -> Option<Vec<u8>> {
        if columns.iter().any(|&i| row[i as usize].is_null()) {
            return None;
        }
        let mut key = Vec::new();
        self.key.encode_row(columns, row, &mut key);
        Some(key)
    }

    pub(super) fn key_moves(&self, rows: &[RowChange]) -> KeyMoves {
        let columns = &self.key.columns;
        let mut moves = KeyMoves::default();
        for row in rows {
            let Some(new) = &row.new else { continue };
            if !self.agree(columns, &row.old, new) {
                let old = self.compared(columns, &row.old);
                moves.record(old, self.compared(columns, new));
            }
        }
        moves
    }

    /// The key that this row no longer has. MATCH SIMPLE: no child names a key with a NULL.
    fn key_given_up(&self, row: &RowChange) -> Option<Vec<u8>> {
        let columns = &self.key.columns;
        let kept = row
            .new
            .as_ref()
            .is_some_and(|new| self.agree(columns, &row.old, new));
        if kept || columns.iter().any(|&i| row.old[i as usize].is_null()) {
            return None;
        }
        let mut key = Vec::new();
        encode_composite_key_from_indices(columns, &row.old, &mut key);
        Some(key)
    }

    fn children_of(&self, wtx: &mut WriteTxn<'_>, key: &[u8]) -> Result<FkChildHits> {
        let mut children = FkChildHits::default();
        scan_fk_index_keys(
            wtx,
            self.child,
            self.index()?,
            &self.key,
            key,
            &mut children,
        )?;
        Ok(children)
    }

    /// Whether a row will name a key that one of the changing rows takes, and so none has yet.
    fn names_taken_key(&self, moves: &KeyMoves, row: &[Value]) -> bool {
        self.compared(&self.fk.columns, row)
            .is_some_and(|key| moves.takes(&key))
    }

    /// RESTRICT keeps a key in place while a row names it that does not change its reference in
    /// the same statement.
    pub(super) fn check_restrict(
        &self,
        wtx: &mut WriteTxn<'_>,
        parents: &[RowChange],
        deleting: bool,
    ) -> Result<()> {
        if self.action(deleting) != ReferentialAction::Restrict {
            return Ok(());
        }
        let mut changing: FxHashMap<&[u8], &RowChange> = FxHashMap::default();
        if self.refers_to_itself() {
            changing.extend(parents.iter().map(|row| (row.key.as_slice(), row)));
        }
        let lets_go = |row: &RowChange| match &row.new {
            Some(new) => !self.agree(&self.fk.columns, &row.old, new),
            None => true,
        };
        for parent in parents {
            let Some(key) = self.key_given_up(parent) else {
                continue;
            };
            let children = self.children_of(wtx, &key)?;
            let held = children
                .entries()
                .any(|(_, child)| !changing.get(child).is_some_and(|row| lets_go(row)));
            if held {
                return Err(SqlError::ForeignKeyViolation(format!(
                    "cannot change '{}': referenced by '{}'",
                    self.fk.foreign_table, self.child.name
                )));
            }
        }
        Ok(())
    }

    /// Runs the action on the children of parents that changed together. `moves` is None for
    /// deleted ones. An action that changes the children comes back as an operation of its own.
    pub(super) fn act(
        self: &Rc<Self>,
        wtx: &mut WriteTxn<'_>,
        schema: &'a SchemaManager,
        parents: &[RowChange],
        moves: Option<&KeyMoves>,
        checks: &mut Vec<ReferenceCheck<'a>>,
    ) -> Result<Option<Operation<'a>>> {
        let mut families = Vec::new();
        for parent in parents {
            check_cancel(wtx.cancel_token())?;
            let Some(key) = self.key_given_up(parent) else {
                continue;
            };
            let children = self.children_of(wtx, &key)?;
            if !children.is_empty() {
                families.push(Family {
                    parent,
                    key,
                    children,
                });
            }
        }
        if families.is_empty() {
            return Ok(None);
        }
        let null = || Expr::Literal(Value::Null);
        let reassigned = moves.map_or_else(FxHashSet::default, |m| self.reassigned(parents, m));
        match self.action(moves.is_none()) {
            ReferentialAction::NoAction | ReferentialAction::Restrict => {
                checks.extend(families.into_iter().map(|family| ReferenceCheck {
                    reference: Rc::clone(self),
                    key: family.key,
                }));
                Ok(None)
            }
            ReferentialAction::Cascade if moves.is_none() => {
                self.delete_children(wtx, schema, &families)
            }
            ReferentialAction::Cascade => {
                self.update_children(wtx, schema, &families, &reassigned, |parent, position| {
                    Expr::Literal(parent.values()[self.key.columns[position] as usize].clone())
                })
            }
            ReferentialAction::SetNull => {
                self.update_children(wtx, schema, &families, &reassigned, |_, _| null())
            }
            ReferentialAction::SetDefault => {
                self.update_children(wtx, schema, &families, &reassigned, |_, position| {
                    let column = self.fk.columns[position] as usize;
                    self.child.columns[column]
                        .default_expr
                        .clone()
                        .unwrap_or_else(null)
                })
            }
        }
    }

    /// Rows that the statement itself makes refer to a key another of its rows takes. They stay
    /// with that row instead of following the one that gave the key up.
    fn reassigned(&self, rows: &[RowChange], moves: &KeyMoves) -> FxHashSet<Vec<u8>> {
        if !self.refers_to_itself() || !moves.pass_between_rows() {
            return FxHashSet::default();
        }
        let columns = &self.fk.columns;
        rows.iter()
            .filter(|row| {
                row.new.as_ref().is_some_and(|new| {
                    !self.agree(columns, &row.old, new) && self.names_taken_key(moves, new)
                })
            })
            .map(|row| row.key.clone())
            .collect()
    }

    fn update_children(
        &self,
        wtx: &mut WriteTxn<'_>,
        schema: &'a SchemaManager,
        families: &[Family<'_>],
        reassigned: &FxHashSet<Vec<u8>>,
        value: impl Fn(&RowChange, usize) -> Expr,
    ) -> Result<Option<Operation<'a>>> {
        let mut rows = Vec::new();
        let mut set_lists = Vec::with_capacity(families.len());
        for family in families {
            let set_list: Vec<(String, Expr)> = self
                .names()
                .enumerate()
                .map(|(position, name)| (name.into(), value(family.parent, position)))
                .collect();
            for (key, old) in fetch_child_rows(wtx, self.child, &family.children)? {
                if reassigned.contains(&key) {
                    continue;
                }
                let new = evaluate_update(self.child, &set_list, &old, wtx.cancel_token())?;
                rows.push(RowChange {
                    key,
                    old,
                    new: Some(new),
                    set_list: set_lists.len(),
                });
            }
            set_lists.push(Cow::Owned(set_list));
        }
        if rows.is_empty() {
            return Ok(None);
        }
        let target = self.child_target(schema, false)?;
        let mutation = Mutation::Update(set_lists);
        Ok(Some(Operation::new(target, mutation, rows, false)))
    }

    fn delete_children(
        &self,
        wtx: &mut WriteTxn<'_>,
        schema: &'a SchemaManager,
        families: &[Family<'_>],
    ) -> Result<Option<Operation<'a>>> {
        let target = self.child_target(schema, true)?;
        if self.child.indices.len() == 1 && target.sets_off_nothing() {
            self.delete_leaf_children(wtx, schema, families)?;
            return Ok(None);
        }
        let mut rows = Vec::new();
        for family in families {
            let children = fetch_child_rows(wtx, self.child, &family.children)?;
            rows.extend(children.into_iter().map(|(key, old)| RowChange {
                key,
                old,
                new: None,
                set_list: 0,
            }));
        }
        Ok(Some(Operation::new(target, Mutation::Delete, rows, false)))
    }

    /// Leaf children have no observable row actions. Their sole backing index supplies both
    /// encoded keys without decoding.
    fn delete_leaf_children(
        &self,
        wtx: &mut WriteTxn<'_>,
        schema: &SchemaManager,
        families: &[Family<'_>],
    ) -> Result<()> {
        schema.mark_dml(&self.child.name);
        let index = self.index()?;
        let index_table = TableSchema::index_table_name(&self.child.name, &index.name);
        for Family { children, .. } in families {
            if try_truncate_leaf_children(wtx, self.child, index, &index_table, children)? {
                continue;
            }
            for (index_key, key) in children.entries() {
                check_cancel(wtx.cancel_token())?;
                wtx.table_delete(&index_table, index_key)
                    .map_err(SqlError::Storage)?;
                wtx.table_delete(self.child.name.as_bytes(), key)
                    .map_err(SqlError::Storage)?;
            }
        }
        Ok(())
    }
}

/// Checks the references that rows will hold once they change.
pub(super) fn check_new_references(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    target: &Target<'_>,
    rows: &[RowChange],
    moves: &[KeyMoves],
) -> Result<()> {
    let table = target.table;
    let mut key = Vec::new();
    for fk in &table.foreign_keys {
        let assigned = target.assigns(&fk.columns);
        let own = target.children.iter().zip(moves).find(|(child, _)| {
            child.refers_to_itself()
                && child.fk.columns == fk.columns
                && child.fk.referred_columns == fk.referred_columns
        });
        for row in rows {
            let Some(new) = &row.new else { continue };
            let mut compared = fk.columns.iter().chain(&table.primary_key_columns);
            let renewed =
                assigned || compared.any(|&i| !row.old[i as usize].bit_eq(&new[i as usize]));
            if !renewed || own.is_some_and(|(child, moves)| child.names_taken_key(moves, new)) {
                continue;
            }
            check_row_reference(wtx, schema, table, fk, new, &mut key)?;
        }
    }
    Ok(())
}

/// Checks what NO ACTION left alone, now that the statement has made all of its changes.
pub(super) fn check_kept_references(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    checks: Vec<ReferenceCheck<'_>>,
) -> Result<()> {
    let mut key = Vec::new();
    for check in checks {
        let ChildReference { child, fk, .. } = *check.reference;
        let children = check.reference.children_of(wtx, &check.key)?;
        for (_, row) in fetch_child_rows(wtx, child, &children)? {
            check_row_reference(wtx, schema, child, fk, &row, &mut key)?;
        }
    }
    Ok(())
}

/// Whether an action on one of these rows can depend on the others: RESTRICT spares a child
/// that goes with its parent, and a chain of other actions can come back to the table.
pub(super) fn act_on_each_other(
    schema: &SchemaManager,
    target: &Target<'_>,
    rows: &[RowChange],
) -> bool {
    let changes_children = |action| {
        !matches!(
            action,
            ReferentialAction::NoAction | ReferentialAction::Restrict
        )
    };
    let mut reached = Vec::new();
    for child in &target.children {
        if rows.iter().all(|row| child.key_given_up(row).is_none()) {
            continue;
        }
        let action = child.action(target.deleting());
        if action == ReferentialAction::Restrict && child.refers_to_itself() {
            return true;
        }
        if changes_children(action) {
            reached.push(child.child.name.as_str());
        }
    }
    let mut seen = FxHashSet::default();
    while let Some(table) = reached.pop() {
        if table == target.table.name {
            return true;
        }
        if !seen.insert(table) {
            continue;
        }
        for (child, fk) in schema.child_fks_for(table) {
            if changes_children(fk.on_delete) || changes_children(fk.on_update) {
                reached.push(child);
            }
        }
    }
    false
}

/// The caller has excluded child triggers, descendants and additional indexes.
/// Keep the original hit scan and its budget charges before proving coverage.
fn try_truncate_leaf_children(
    wtx: &mut WriteTxn<'_>,
    child: &TableSchema,
    index: &IndexDef,
    index_table: &[u8],
    hits: &FkChildHits,
) -> Result<bool> {
    // A non-NULL UNIQUE prefix has at most one child. For a singleton, two
    // keyed deletes already do no more tree mutations than two truncations.
    if index.unique || hits.len() < 2 {
        return Ok(false);
    }
    let count = hits.len() as u64;
    if wtx.table_entry_count(child.name.as_bytes())? != count
        || wtx.table_entry_count(index_table)? != count
    {
        return Ok(false);
    }
    // Nonunique index hits have distinct complete primary-key suffixes. Their
    // existence plus the physical entry count proves every base row is covered;
    // tombstones or unrelated rows make this proof fail. Checking existence also
    // prevents a dangling index entry from standing in for an unindexed row.
    for (_, key) in hits.entries() {
        if !wtx.table_contains_key(child.name.as_bytes(), key)? {
            return Ok(false);
        }
    }
    // Preserve the leaf-child lane's index-before-base mutation order. The
    // statement guard makes any failure after the first mutation uncommittable.
    wtx.table_truncate(index_table)?;
    wtx.table_truncate(child.name.as_bytes())?;
    Ok(true)
}

#[cfg(test)]
#[path = "references_tests.rs"]
mod tests;
