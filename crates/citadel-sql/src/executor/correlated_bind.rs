use super::super::join::validate_join_sources;
use super::super::select::made_columns;
use super::super::virtual_name;
use super::*;

#[derive(Default)]
struct Scope {
    columns: FxHashSet<String>,
    qualifiers: FxHashSet<String>,
    unknown_columns: bool,
}

impl Scope {
    fn add(&mut self, qualifier: &str, columns: Option<&[String]>) {
        if !qualifier.is_empty() {
            self.qualifiers.insert(qualifier.to_ascii_lowercase());
        }
        match columns {
            Some(columns) => {
                for name in columns {
                    let lower = name.to_ascii_lowercase();
                    self.columns.insert(lower.clone());
                    self.columns
                        .insert(lower.rsplit('.').next().unwrap().to_owned());
                }
            }
            None => self.unknown_columns = true,
        }
    }
}

/// The sources of the statement whose row a correlated subquery captures, in
/// the order their columns appear in that row.
#[derive(Clone)]
pub(in crate::executor) struct OuterScope {
    relations: Vec<OuterRelation>,
}

#[derive(Clone)]
struct OuterRelation {
    /// What the statement calls the source: its alias, if it has one.
    name: String,
    columns: ColumnMap,
    offset: usize,
}

impl OuterRelation {
    /// The row position and collation of the column `name`, if the source has it.
    fn column(&self, name: &str) -> Result<Option<(usize, Collation)>> {
        match self.columns.resolve(&name.to_ascii_lowercase()) {
            Ok(index) => Ok(Some((
                self.offset + index,
                self.columns.collation_at(index),
            ))),
            Err(SqlError::ColumnNotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl OuterScope {
    pub(in crate::executor) fn single(name: &str, columns: &[ColumnDef]) -> Self {
        Self::joined([(name, columns)])
    }

    /// The scope of joined sources, each as the statement calls it.
    pub(in crate::executor) fn joined<'a>(
        sources: impl IntoIterator<Item = (&'a str, &'a [ColumnDef])>,
    ) -> Self {
        let mut offset = 0;
        let relations = sources
            .into_iter()
            .map(|(name, columns)| {
                let relation = OuterRelation {
                    name: name.to_owned(),
                    columns: ColumnMap::new(columns),
                    offset,
                };
                offset += columns.len();
                relation
            })
            .collect();
        Self { relations }
    }

    /// The row position and collation of an unqualified column, if one source
    /// has it.
    pub(in crate::executor) fn bare(&self, name: &str) -> Result<Option<(usize, Collation)>> {
        let mut found = None;
        for relation in &self.relations {
            let column = relation.column(name)?;
            if found.is_some() && column.is_some() {
                return Err(SqlError::AmbiguousColumn(name.to_owned()));
            }
            found = found.or(column);
        }
        Ok(found)
    }

    /// The row position and collation of `table.column`, if a source is called
    /// `table`.
    pub(in crate::executor) fn qualified(
        &self,
        table: &str,
        column: &str,
    ) -> Result<Option<(usize, Collation)>> {
        let Some(relation) = self
            .relations
            .iter()
            .find(|relation| relation.name.eq_ignore_ascii_case(table))
        else {
            return Ok(None);
        };
        match relation.column(column)? {
            None => Err(SqlError::ColumnNotFound(format!("{table}.{column}"))),
            found => Ok(found),
        }
    }
}

struct Binder<'a> {
    schema: &'a SchemaManager,
    outer: &'a OuterScope,
    row: Option<&'a [Value]>,
    cancel: Option<citadel::CancelToken>,
    scopes: Vec<Scope>,
    ctes: Vec<FxHashMap<String, Option<Vec<String>>>>,
    /// CTEs of the statement that owns the outer row.
    caller_ctes: Option<&'a CteContext>,
    views: FxHashSet<String>,
    query_depth: usize,
    captured: Vec<usize>,
}

/// Detection and substitution use the same lexical resolution. Detection does
/// not execute source queries or change the supplied expression.
pub(super) fn bind_predicate(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    predicate: &mut Expr,
    ctx: &CorrelationCtx<'_>,
    row: Option<&[Value]>,
) -> Result<bool> {
    let outer = ctx.outer_scope();
    let captured = bind_outer(schema, ctx.ctes, predicate, &outer, row, wtx.cancel_token())?;
    Ok(captured.is_some())
}

/// Bind the `outer` row positions that `expr`'s subqueries capture, replacing
/// them with `row`'s values when a row is given. `ctes` are the CTEs visible
/// to the outer statement. Returns the captured positions, or None when no
/// subquery captures the outer row.
pub(super) fn bind_outer(
    schema: &SchemaManager,
    ctes: &CteContext,
    expr: &mut Expr,
    outer: &OuterScope,
    row: Option<&[Value]>,
    cancel: Option<&citadel::CancelToken>,
) -> Result<Option<Vec<usize>>> {
    let mut binder = Binder::new(schema, ctes, outer, row, cancel);
    binder.expr(expr)?;
    Ok(binder.captured())
}

/// Bind the `outer` row into a LATERAL query, which reads the FROM items
/// before it as an enclosing scope. Returns the positions it reads, or None
/// when it reads none.
pub(in crate::executor) fn bind_outer_query(
    schema: &SchemaManager,
    ctes: &CteContext,
    query: &mut SelectQuery,
    outer: &OuterScope,
    row: Option<&[Value]>,
    cancel: Option<&citadel::CancelToken>,
) -> Result<Option<Vec<usize>>> {
    let mut binder = Binder::new(schema, ctes, outer, row, cancel);
    binder.query(query, true)?;
    Ok(binder.captured())
}

impl<'a> Binder<'a> {
    fn new(
        schema: &'a SchemaManager,
        ctes: &'a CteContext,
        outer: &'a OuterScope,
        row: Option<&'a [Value]>,
        cancel: Option<&citadel::CancelToken>,
    ) -> Self {
        Binder {
            schema,
            outer,
            row,
            cancel: cancel.cloned(),
            scopes: Vec::new(),
            ctes: Vec::new(),
            caller_ctes: Some(ctes),
            views: FxHashSet::default(),
            query_depth: 0,
            captured: Vec::new(),
        }
    }

    fn captured(mut self) -> Option<Vec<usize>> {
        if self.captured.is_empty() {
            return None;
        }
        self.captured.sort_unstable();
        self.captured.dedup();
        Some(self.captured)
    }
}

impl Binder<'_> {
    fn relation_columns(&mut self, name: &str) -> Result<Option<Vec<String>>> {
        if name.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let lower = name.to_ascii_lowercase();
        for ctes in self.ctes.iter().rev() {
            if let Some(columns) = ctes.get(&lower) {
                return Ok(columns.clone());
            }
        }
        if let Some(cte) = self.caller_ctes.and_then(|ctes| ctes.get(&lower)) {
            return Ok(Some(cte.result.columns.clone()));
        }
        if let Some(table) = self.schema.get(&lower) {
            return Ok(Some(table.columns.iter().map(|c| c.name.clone()).collect()));
        }
        if let Some(view) = self.schema.get_view(&lower) {
            if !self.views.insert(lower.clone()) {
                return Err(SqlError::Unsupported(
                    "recursive view in correlation scope".into(),
                ));
            }
            let mut query = SelectQuery::clone(&*self.schema.view_query(view)?);
            // A stored view is a closed catalog definition, not a capture of
            // the caller's CTEs or outer-row values.
            let caller_ctes = std::mem::take(&mut self.ctes);
            let statement_ctes = self.caller_ctes.take();
            let result = self.query(&mut query, false);
            self.ctes = caller_ctes;
            self.caller_ctes = statement_ctes;
            self.views.remove(&lower);
            let mut columns = result?;
            if let Some(columns) = &mut columns {
                for (column, alias) in columns.iter_mut().zip(&view.column_aliases) {
                    column.clone_from(alias);
                }
            }
            return Ok(columns);
        }
        let registered = virtual_name(&lower);
        if self.schema.get_virtual(registered).is_some() {
            // Builtins publish their columns with the registered instance.
            // A custom source without metadata still needs qualified names to
            // distinguish its columns from an enclosing mutation row.
            return Ok(self
                .schema
                .virtual_columns(registered)
                .map(|columns| columns.iter().map(|name| (*name).to_owned()).collect()));
        }
        Err(SqlError::TableNotFound(name.to_owned()))
    }

    fn query(&mut self, query: &mut SelectQuery, visit: bool) -> Result<Option<Vec<String>>> {
        self.ctes.push(FxHashMap::default());
        for cte in &mut query.ctes {
            if query.recursive {
                let columns = if cte.column_aliases.is_empty() {
                    self.body_columns(&mut cte.body.clone())?
                } else {
                    Some(cte.column_aliases.clone())
                };
                self.ctes
                    .last_mut()
                    .unwrap()
                    .insert(cte.name.to_ascii_lowercase(), columns);
            }
            let mut columns = self.body(&mut cte.body, visit)?;
            if let Some(columns) = &mut columns {
                for (column, alias) in columns.iter_mut().zip(&cte.column_aliases) {
                    *column = alias.clone();
                }
            }
            self.ctes
                .last_mut()
                .unwrap()
                .insert(cte.name.to_ascii_lowercase(), columns);
        }
        let result = self.body(&mut query.body, visit);
        self.ctes.pop();
        result
    }

    fn body_columns(&mut self, body: &mut QueryBody) -> Result<Option<Vec<String>>> {
        match body {
            QueryBody::Compound(compound) => self.body_columns(&mut compound.left),
            _ => self.body(body, false),
        }
    }

    fn body(&mut self, body: &mut QueryBody, visit: bool) -> Result<Option<Vec<String>>> {
        match body {
            QueryBody::Select(query) => self.select_impl(query, visit),
            QueryBody::Compound(compound) => {
                let columns = self.body(&mut compound.left, visit)?;
                self.body(&mut compound.right, visit)?;
                if visit {
                    let mut scope = Scope::default();
                    scope.add("", columns.as_deref());
                    self.scopes.push(scope);
                    for order in &mut compound.order_by {
                        self.expr(&mut order.expr)?;
                    }
                    for expr in [&mut compound.limit, &mut compound.offset]
                        .into_iter()
                        .flatten()
                    {
                        self.expr(expr)?;
                    }
                    self.scopes.pop();
                }
                Ok(columns)
            }
            QueryBody::Insert(_) | QueryBody::Update(_) | QueryBody::Delete(_) => Err(
                SqlError::Unsupported("DML derived source in a mutation predicate".into()),
            ),
        }
    }

    fn derived(&mut self, derived: &mut DerivedTable, visit: bool) -> Result<Option<Vec<String>>> {
        // Non-lateral FROM items cannot capture sibling sources. Enclosing
        // query scopes remain visible, as do the mutation's outer columns.
        let sibling_scope = (!derived.lateral).then(|| self.scopes.pop().unwrap());
        let result = self.query(&mut derived.query, visit);
        if let Some(scope) = sibling_scope {
            self.scopes.push(scope);
        }
        result
    }

    fn add_source(
        &mut self,
        qualifier: &str,
        columns: Option<Vec<String>>,
        joined: bool,
        output: &mut Option<Vec<String>>,
    ) {
        self.scopes
            .last_mut()
            .unwrap()
            .add(qualifier, columns.as_deref());
        match (output.as_mut(), columns) {
            (Some(output), Some(columns)) => output.extend(columns.into_iter().map(|name| {
                if joined {
                    format!("{qualifier}.{name}")
                } else {
                    name
                }
            })),
            _ => *output = None,
        }
    }

    fn select(&mut self, query: &mut SelectStmt) -> Result<()> {
        self.select_impl(query, true).map(|_| ())
    }

    fn select_impl(&mut self, query: &mut SelectStmt, visit: bool) -> Result<Option<Vec<String>>> {
        check_cancel(self.cancel.as_ref())?;
        validate_join_sources(query)?;
        self.query_depth += 1;
        self.scopes.push(Scope::default());
        let joined = !query.joins.is_empty();
        let mut source_columns = Some(Vec::new());
        if visit {
            let args = query.from_args.iter_mut().flatten();
            let json = query.from_json_table.iter_mut();
            for expr in args.chain(json.map(|spec| &mut spec.source)) {
                self.expr(expr)?;
            }
        }
        let made = made_columns(self.schema, query, self.cancel.as_ref())?;
        let columns = match &mut query.from_subquery {
            Some(derived) => self.derived(derived, visit)?,
            None if made.is_some() => made,
            None => self.relation_columns(&query.from)?,
        };
        self.add_source(query.source_name(), columns, joined, &mut source_columns);
        for join in &mut query.joins {
            let columns = match &mut join.subquery {
                Some(derived) => self.derived(derived, visit)?,
                None => self.relation_columns(&join.table.name)?,
            };
            let name = join.table.alias.as_deref().unwrap_or(&join.table.name);
            self.add_source(name, columns, joined, &mut source_columns);
            // ON sees this join and its preceding sources, never later joins.
            if visit {
                if let Some(expr) = &mut join.on_clause {
                    self.expr(expr)?;
                }
            }
        }
        let mut output = Some(Vec::new());
        for column in &mut query.columns {
            match column {
                SelectColumn::AllColumns | SelectColumn::AllFromOld | SelectColumn::AllFromNew => {
                    match (output.as_mut(), &source_columns) {
                        (Some(output), Some(source)) => output.extend(source.iter().cloned()),
                        _ => output = None,
                    }
                }
                SelectColumn::Expr { expr, alias } => {
                    let name = alias
                        .clone()
                        .unwrap_or_else(|| super::super::helpers::expr_display_name(expr));
                    if let Some(output) = &mut output {
                        output.push(name.clone());
                    }
                    if visit {
                        self.expr(expr)?;
                        // Substitution must not rename a derived output column.
                        if self.row.is_some()
                            && alias.is_none()
                            && super::super::helpers::expr_display_name(expr) != name
                        {
                            *alias = Some(name);
                        }
                    }
                }
            }
        }
        if visit {
            for expr in [&mut query.where_clause, &mut query.limit, &mut query.offset]
                .into_iter()
                .flatten()
            {
                self.expr(expr)?;
            }
            // Output aliases are available to grouping, HAVING and ordering,
            // not to WHERE, FROM or LIMIT.
            if let Some(output) = &output {
                for name in output {
                    self.scopes
                        .last_mut()
                        .unwrap()
                        .columns
                        .insert(name.to_ascii_lowercase());
                }
            }
            for expr in &mut query.group_by {
                self.expr(expr)?;
            }
            if let Some(expr) = &mut query.having {
                self.expr(expr)?;
            }
            for order in &mut query.order_by {
                self.expr(&mut order.expr)?;
            }
        }
        self.scopes.pop();
        self.query_depth -= 1;
        Ok(output)
    }

    fn expr(&mut self, expr: &mut Expr) -> Result<()> {
        check_cancel(self.cancel.as_ref())?;
        let outer_column = if self.query_depth == 0 {
            None
        } else {
            match expr {
                Expr::Column(name) => {
                    let lower = name.to_ascii_lowercase();
                    if self
                        .scopes
                        .iter()
                        .rev()
                        .any(|scope| scope.columns.contains(&lower))
                    {
                        None
                    } else {
                        let outer = self.outer.bare(name)?;
                        if outer.is_some() && self.scopes.iter().any(|scope| scope.unknown_columns)
                        {
                            return Err(SqlError::Unsupported(format!(
                                "cannot resolve bare column '{name}' between an outer row and a source without static columns; qualify the column"
                            )));
                        }
                        outer
                    }
                }
                Expr::QualifiedColumn { table, column }
                    if !self
                        .scopes
                        .iter()
                        .rev()
                        .any(|scope| scope.qualifiers.contains(&table.to_ascii_lowercase())) =>
                {
                    self.outer.qualified(table, column)?
                }
                _ => None,
            }
        };
        if let Some((index, collation)) = outer_column {
            self.captured.push(index);
            if let Some(row) = self.row {
                let value = row.get(index).ok_or_else(|| {
                    SqlError::InvalidValue("outer correlation row does not match its schema".into())
                })?;
                *expr = Expr::BoundColumn {
                    value: value.clone(),
                    collation,
                };
            }
            return Ok(());
        }
        expr.try_for_each_part_mut(&mut |part| match part {
            PartMut::Expr(expr) => self.expr(expr),
            PartMut::Subquery(query) => self.select(query),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn predicate(sql: &str) -> Expr {
        let Statement::Update(update) =
            crate::parser::parse_sql(&format!("UPDATE outer_t SET n = 0 WHERE {sql}")).unwrap()
        else {
            panic!("expected UPDATE");
        };
        update.where_clause.unwrap()
    }

    #[test]
    fn detect_and_bind_share_lexical_sources_without_materializing_them() {
        let db = citadel::DatabaseBuilder::new("")
            .passphrase(b"test-passphrase")
            .argon2_profile(citadel::Argon2Profile::Iot)
            .create_in_memory()
            .unwrap();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE outer_t (id TEXT COLLATE NOCASE PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute("CREATE TABLE inner_t (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("CREATE VIEW named_source AS SELECT id AS n FROM inner_t")
            .unwrap();
        let schema = SchemaManager::load(&db).unwrap();
        let ctx = CorrelationCtx {
            outer_schema: schema.get("outer_t").unwrap(),
            outer_name: "outer_t",
            ctes: &CteContext::default(),
        };
        let mut txn = db.begin_write().unwrap();
        // Even view/derived discovery must not materialize catalog or data
        // values from this transaction just to classify a predicate.
        let budget = citadel_txn::ReadBudget::new(0, 0);
        txn.set_read_budget(Some(budget.clone()));
        let row = [Value::Text("AbC".into()), Value::Integer(3)];
        for (sql, expected) in [
            ("EXISTS (SELECT 1)", false),
            ("EXISTS (SELECT 1 WHERE outer_t.n > 0)", true),
            ("EXISTS (SELECT n FROM inner_t)", true),
            ("EXISTS (SELECT outer_t.id FROM inner_t AS outer_t)", false),
            (
                "EXISTS (SELECT 1 FROM inner_t i WHERE EXISTS (SELECT 1 WHERE i.id = outer_t.n))",
                true,
            ),
            (
                "EXISTS (SELECT 1 FROM inner_t i JOIN inner_t j ON j.id = outer_t.n)",
                true,
            ),
            (
                "EXISTS (SELECT COUNT(*) FROM inner_t HAVING COUNT(*) > outer_t.n)",
                true,
            ),
            (
                "EXISTS (SELECT id FROM inner_t ORDER BY outer_t.n LIMIT outer_t.n)",
                true,
            ),
            (
                "EXISTS (SELECT d.n FROM (SELECT id AS n FROM inner_t) d WHERE d.n > 0)",
                false,
            ),
            ("EXISTS (SELECT d.n FROM (SELECT outer_t.n AS n) d)", true),
            ("EXISTS (SELECT n FROM named_source)", false),
            (
                "EXISTS (SELECT value FROM json_array_elements('[1]'))",
                false,
            ),
            (
                "EXISTS (SELECT value FROM json_array_elements(outer_t.id))",
                true,
            ),
            ("EXISTS (SELECT key FROM json_object_keys('{}'))", false),
        ] {
            let mut expr = predicate(sql);
            let original = format!("{expr:?}");
            assert_eq!(
                bind_predicate(&mut txn, &schema, &mut expr, &ctx, None).unwrap(),
                expected,
                "{sql}"
            );
            assert_eq!(format!("{expr:?}"), original, "detection mutated {sql}");
            assert_eq!(
                bind_predicate(&mut txn, &schema, &mut expr, &ctx, Some(&row)).unwrap(),
                expected,
                "{sql}"
            );
        }
        assert_eq!(budget.remaining(), 0);
    }

    #[test]
    fn bound_columns_retain_implicit_collation_and_derived_output_name() {
        let db = citadel::DatabaseBuilder::new("")
            .passphrase(b"test-passphrase")
            .argon2_profile(citadel::Argon2Profile::Iot)
            .create_in_memory()
            .unwrap();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE outer_t (id TEXT COLLATE NOCASE PRIMARY KEY, n INTEGER)")
            .unwrap();
        let schema = SchemaManager::load(&db).unwrap();
        let ctx = CorrelationCtx {
            outer_schema: schema.get("outer_t").unwrap(),
            outer_name: "outer_t",
            ctes: &CteContext::default(),
        };
        let mut txn = db.begin_write().unwrap();
        let mut expr = predicate("EXISTS (SELECT id)");
        let row = [Value::Text("AbC".into()), Value::Integer(3)];
        assert!(bind_predicate(&mut txn, &schema, &mut expr, &ctx, Some(&row)).unwrap());
        let Expr::Exists { subquery, .. } = expr else {
            panic!("expected EXISTS")
        };
        assert!(matches!(&subquery.columns[0], SelectColumn::Expr {
            expr: Expr::BoundColumn { value: Value::Text(value), collation: Collation::NoCase },
            alias: Some(alias),
        } if value.as_str() == "AbC" && alias == "id"));
    }
}
