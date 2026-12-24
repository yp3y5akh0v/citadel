//! What a view, a derived table or a CTE shows of the one table behind it.

use crate::error::SqlError;
use crate::eval::ColumnMap;
use crate::executor::helpers::projected_column;
use crate::parser::*;
use crate::types::{Collation, TableSchema};

use super::has_name;

pub(super) struct Shown<'t> {
    table: &'t TableSchema,
    /// The name of each column that the source shows, and the name it has in the table.
    columns: Vec<(String, String)>,
    names: ColumnMap,
}

/// The names by which a query reads its rows.
pub(super) struct Reader<'q> {
    /// What it calls the source.
    pub(super) name: &'q str,
    /// The sources around it, whose rows it can read too.
    pub(super) around: &'q [String],
}

/// A query on the source names something that the table cannot stand in for.
pub(super) struct Unmergeable;

impl<'t> Shown<'t> {
    /// `None` unless `source` shows nothing but columns of `table`. `aliases` are the names
    /// that a view gives its first columns.
    pub(super) fn of(
        source: &SelectStmt,
        aliases: &[String],
        table: &'t TableSchema,
    ) -> Option<Self> {
        let mut columns: Vec<(String, String)> = Vec::new();
        for column in &source.columns {
            match column {
                SelectColumn::AllColumns => {
                    let stored = table.columns.iter().map(|column| &column.name);
                    columns.extend(stored.map(|name| (name.clone(), name.clone())));
                }
                SelectColumn::Expr {
                    expr: Expr::Column(name),
                    alias,
                } => {
                    table.column_index(name)?;
                    columns.push((alias.as_ref().unwrap_or(name).clone(), name.clone()));
                }
                _ => return None,
            }
        }
        for ((name, _), alias) in columns.iter_mut().zip(aliases) {
            name.clone_from(alias);
        }
        let names: Vec<_> = columns
            .iter()
            .enumerate()
            .map(|(place, (name, _))| projected_column(name.clone(), place, Collation::Binary))
            .collect();
        Some(Self {
            table,
            columns,
            names: ColumnMap::new(&names),
        })
    }

    /// Makes `query`, which reads the source, name the columns of the table. Its output keeps
    /// its names.
    pub(super) fn rename(
        &self,
        query: &mut SelectStmt,
        reader: &Reader<'_>,
    ) -> Result<(), Unmergeable> {
        let mut columns = Vec::with_capacity(query.columns.len());
        for mut column in std::mem::take(&mut query.columns) {
            match column {
                SelectColumn::AllColumns => columns.extend(self.all()),
                SelectColumn::Expr { .. } => {
                    column.try_rewrite(|expr| self.rename_in(expr, reader))?;
                    columns.push(column);
                }
                SelectColumn::AllFromOld | SelectColumn::AllFromNew => return Err(Unmergeable),
            }
        }
        query.columns = columns;
        query
            .clauses_mut()
            .try_for_each(|expr| self.rename_in(expr, reader))
    }

    fn all(&self) -> impl Iterator<Item = SelectColumn> + '_ {
        let columns = self.columns.iter();
        columns.map(|(name, column)| SelectColumn::Expr {
            expr: Expr::Column(column.clone()),
            alias: (name != column).then(|| name.clone()),
        })
    }

    fn rename_in(&self, expr: &mut Expr, reader: &Reader<'_>) -> Result<(), Unmergeable> {
        match expr {
            Expr::Column(column) => match self.names.resolve(column) {
                Ok(place) => column.clone_from(&self.columns[place].1),
                // An output column or one of a row around the query, which a column of the
                // table would hide.
                Err(SqlError::ColumnNotFound(_)) if self.table.column_index(column).is_none() => {}
                Err(_) => return Err(Unmergeable),
            },
            Expr::QualifiedColumn { table, column } if table.eq_ignore_ascii_case(reader.name) => {
                let place = self.names.resolve_qualified(table, column);
                column.clone_from(&self.columns[place.map_err(|_| Unmergeable)?].1);
            }
            Expr::QualifiedColumn { table, .. } if has_name(reader.around, table) => {}
            Expr::QualifiedColumn { .. } => return Err(Unmergeable),
            _ => {
                return expr.try_for_each_part_mut(&mut |part| match part {
                    PartMut::Expr(part) => self.rename_in(part, reader),
                    PartMut::Subquery(_) => Err(Unmergeable),
                })
            }
        }
        Ok(())
    }
}
