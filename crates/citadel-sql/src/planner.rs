//! Query planner: chooses between seq scan, PK lookup, or index scan.

use std::cmp::Ordering;

use crate::encoding::{encode_composite_key, keys_sort_in_sql_order};
use crate::eval::{collation_of, compile_collation, resolve_literal, truth, Listed};
use crate::parser::{BinOp, Expr};
use crate::types::{
    Collation, ColumnDef, DataType, IndexDef, IndexKey, IndexKind, InvertedKind, TableSchema, Value,
};

mod lists;
mod patterns;
pub(crate) use lists::list_probe_keys;
pub(crate) use patterns::text_within_bounds;

/// What a comparison of a column with a value says about the column's keys.
#[derive(Debug, PartialEq)]
pub(crate) enum KeyBound {
    /// It holds for the keys that stand in this comparison to this value of the column's type.
    Key(BinOp, Value),
    /// It holds for no key.
    Nothing,
    /// The keys alone do not tell.
    Unknown,
}

/// What `column op value` says about the keys of a column of type `data_type`.
pub(crate) fn key_bound(data_type: DataType, op: BinOp, value: &Value) -> KeyBound {
    if value.is_null() {
        return KeyBound::Nothing;
    }
    // An inequality selects a range of keys only where keys sort as their values compare.
    if is_range_op(op) && !keys_sort_in_sql_order(data_type, Collation::Binary) {
        return KeyBound::Unknown;
    }
    // Where no key has the value, none is equal to it.
    let without_key = match op {
        BinOp::Eq => KeyBound::Nothing,
        _ => KeyBound::Unknown,
    };
    let Some(read) = value.beside(data_type) else {
        return without_key;
    };
    match (data_type, read.as_ref()) {
        // The integers on one side of a real are those on that side of the integer next to it.
        (DataType::Integer, Value::Real(real)) => {
            let next = match op {
                BinOp::Gt | BinOp::LtEq => real.floor(),
                BinOp::GtEq | BinOp::Lt => real.ceil(),
                _ => *real,
            };
            let integer = Value::Real(next).strict_coerce(data_type);
            integer.map_or(without_key, |integer| KeyBound::Key(op, integer))
        }
        // The real next to an integer that no real holds is itself on one side of it.
        (DataType::Real, integer @ Value::Integer(i)) => {
            let nearest = Value::Real(*i as f64);
            let op = match (op, nearest.cmp(integer)) {
                (BinOp::Eq | BinOp::NotEq, Ordering::Less | Ordering::Greater) => {
                    return without_key;
                }
                (BinOp::Gt, Ordering::Greater) => BinOp::GtEq,
                (BinOp::GtEq, Ordering::Less) => BinOp::Gt,
                (BinOp::Lt, Ordering::Less) => BinOp::LtEq,
                (BinOp::LtEq, Ordering::Greater) => BinOp::Lt,
                _ => op,
            };
            key_bound(data_type, op, &nearest)
        }
        // Two keys hold a zero: a range takes both or neither.
        (DataType::Real, Value::Real(real)) if *real == 0.0 => match op {
            BinOp::Gt | BinOp::LtEq => KeyBound::Key(op, Value::Real(0.0)),
            BinOp::GtEq | BinOp::Lt => KeyBound::Key(op, Value::Real(-0.0)),
            _ => KeyBound::Unknown,
        },
        (DataType::Real, Value::Real(real)) if real.is_nan() && !is_range_op(op) => without_key,
        // FALSE is 0 and TRUE is 1.
        (DataType::Boolean, number @ (Value::Integer(_) | Value::Real(_))) if !is_range_op(op) => {
            let integer = number.strict_coerce(DataType::Integer);
            let boolean = integer.and_then(|integer| integer.strict_coerce(data_type));
            boolean.map_or(without_key, |boolean| KeyBound::Key(op, boolean))
        }
        // Keys hold the fields of a value, but SQL compares an interval by its length with
        // 30-day months ('1 month' = '30 days' < '31 days') and a JSON text by the document it
        // spells, so no key range holds exactly the rows such a comparison selects.
        (_, read) if read.data_type() == data_type && !read.has_other_forms() => {
            KeyBound::Key(op, read.clone())
        }
        _ => KeyBound::Unknown,
    }
}

/// Canonical form of an expression for symbolic-equivalence matching against expression indexes.
/// Strips table qualifiers, lowercases identifiers and function names, sorts commutative operands.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CanonicalExpr {
    Literal(String),
    Column(String),
    Function {
        name: String,
        args: Vec<CanonicalExpr>,
    },
    BinaryOp {
        op: BinOp,
        operands: Vec<CanonicalExpr>,
    },
    UnaryOp {
        op: crate::parser::UnaryOp,
        operand: Box<CanonicalExpr>,
    },
    Cast {
        expr: Box<CanonicalExpr>,
        data_type: crate::types::DataType,
    },
    Collate {
        expr: Box<CanonicalExpr>,
        collation: Collation,
    },
    Other(String),
}

fn canonicalize(expr: &Expr) -> CanonicalExpr {
    match expr {
        Expr::Literal(v) => CanonicalExpr::Literal(format!("{v:?}")),
        Expr::Column(name) => CanonicalExpr::Column(name.to_ascii_lowercase()),
        Expr::QualifiedColumn { column, .. } => CanonicalExpr::Column(column.to_ascii_lowercase()),
        Expr::Function { name, args, .. } => {
            let canon_args: Vec<CanonicalExpr> = args.iter().map(canonicalize).collect();
            CanonicalExpr::Function {
                name: name.to_ascii_lowercase(),
                args: canon_args,
            }
        }
        Expr::BinaryOp { left, op, right } => {
            let mut operands = vec![canonicalize(left), canonicalize(right)];
            if is_commutative(*op) {
                operands.sort_by_key(|e| format!("{e:?}"));
            }
            CanonicalExpr::BinaryOp { op: *op, operands }
        }
        Expr::UnaryOp { op, expr: inner } => CanonicalExpr::UnaryOp {
            op: *op,
            operand: Box::new(canonicalize(inner)),
        },
        Expr::Cast {
            expr: inner,
            data_type,
        } => CanonicalExpr::Cast {
            expr: Box::new(canonicalize(inner)),
            data_type: *data_type,
        },
        Expr::Collate {
            expr: inner,
            collation,
        } => CanonicalExpr::Collate {
            expr: Box::new(canonicalize(inner)),
            collation: *collation,
        },
        other => CanonicalExpr::Other(format!("{other:?}")),
    }
}

fn is_commutative(op: BinOp) -> bool {
    matches!(op, BinOp::Add | BinOp::Mul | BinOp::And | BinOp::Or)
}

#[derive(Debug, Clone)]
pub enum ScanPlan {
    SeqScan,
    PkLookup {
        pk_values: Vec<Value>,
        /// True when the pk equalities are the ENTIRE predicate. PkLookup is
        /// otherwise a superset prefilter: consumers must re-apply the WHERE.
        full_cover: bool,
    },
    /// One point lookup per listed key, distinct and in key order.
    PkInList {
        keys: Vec<Value>,
        /// The predicate's other conjuncts, which a found row must still pass.
        /// `None` when the list is the ENTIRE predicate.
        residual: Option<Expr>,
    },
    /// The rows whose leading key columns hold `prefix_values` and whose key column after
    /// those passes every bound of `range_conds`. A superset prefilter: consumers must
    /// re-apply the WHERE.
    PkPrefixScan {
        prefix: Vec<u8>,
        prefix_values: Vec<Value>,
        range_conds: Vec<(BinOp, Value)>,
    },
    PkRangeScan {
        start_key: Vec<u8>,
        range_conds: Vec<(BinOp, Value)>,
        num_pk_cols: usize,
        /// True when the range conds are the ENTIRE predicate. PkRangeScan is
        /// otherwise a superset prefilter: consumers must re-apply the WHERE.
        full_cover: bool,
    },
    IndexScan {
        index_name: String,
        idx_table: Vec<u8>,
        prefix: Vec<u8>,
        num_prefix_cols: usize,
        /// Bounds on the first free column, including the row key after a
        /// fully fixed, non-unique index.
        range_conds: Vec<(BinOp, Value)>,
        is_unique: bool,
        index_columns: Vec<u16>,
    },
    InvertedScan {
        kind: InvertedKind,
        idx_table: Vec<u8>,
        column_idx: u16,
        probe_entries: Vec<Vec<u8>>,
        recheck_expr: Expr,
        recheck_needed: bool,
    },
}

struct SimplePredicate {
    col_idx: usize,
    op: BinOp,
    value: Value,
    /// What it says about the column's keys.
    keys: KeyBound,
}

impl SimplePredicate {
    fn new(schema: &TableSchema, col_idx: usize, op: BinOp, value: Value) -> Self {
        let keys = key_bound(schema.columns[col_idx].data_type, op, &value);
        Self {
            col_idx,
            op,
            value,
            keys,
        }
    }
}

pub(crate) fn flatten_and(expr: &Expr) -> Vec<&Expr> {
    operands(BinOp::And, expr)
}

/// What `op` connects in `expr`, in its order: `expr` itself if that is no `op`.
pub(crate) fn operands(op: BinOp, expr: &Expr) -> Vec<&Expr> {
    fn collect<'e>(op: BinOp, expr: &'e Expr, operands: &mut Vec<&'e Expr>) {
        match expr {
            Expr::BinaryOp {
                left,
                op: connecting,
                right,
            } if *connecting == op => {
                collect(op, left, operands);
                collect(op, right, operands);
            }
            _ => operands.push(expr),
        }
    }
    if !matches!(expr, Expr::BinaryOp { op: connecting, .. } if *connecting == op) {
        return vec![expr];
    }
    let mut operands = Vec::new();
    collect(op, expr, &mut operands);
    operands
}

/// Reading a virtual or missing column may evaluate a fallible expression.
fn can_skip_column(column: &ColumnDef) -> bool {
    !column.is_virtual() && column.default_expr.is_none()
}

/// Rows an equality probe must retain to preserve short-circuit evaluation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeRows {
    Matches,
    MatchesOrNull,
}

/// A probe skips earlier tests on every row it discards. A NULL result
/// would also run later tests, even though the row cannot pass.
pub(crate) fn probe_rows(
    schema: &TableSchema,
    terms: &[&Expr],
    index: usize,
    column: usize,
    nullable_rhs: bool,
) -> Option<ProbeRows> {
    let def = &schema.columns[column];
    let safe = |expr: &&Expr| infallible_filter(schema, expr);
    if !can_skip_column(def) || !terms[..index].iter().all(safe) {
        return None;
    }
    if (!def.nullable && !nullable_rhs) || terms[index + 1..].iter().all(safe) {
        Some(ProbeRows::Matches)
    } else if nullable_rhs {
        // Even a non-null value outside this list can give UNKNOWN.
        None
    } else {
        Some(ProbeRows::MatchesOrNull)
    }
}

fn can_prune(
    schema: &TableSchema,
    terms: &[&Expr],
    index: usize,
    column: usize,
    nullable_rhs: bool,
) -> bool {
    probe_rows(schema, terms, index, column, nullable_rhs) == Some(ProbeRows::Matches)
}

/// Division and remainder by a fixed integer are total except at zero
/// and at MIN / -1 (MIN % -1 also overflows with checked arithmetic).
fn infallible_integer(schema: &TableSchema, expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Value::Integer(_)) => true,
        Expr::BinaryOp {
            left,
            op: BinOp::Div | BinOp::Mod,
            right,
        } if matches!(right.as_ref(), Expr::Literal(Value::Integer(n)) if *n != 0 && *n != -1) => {
            infallible_integer(schema, left)
        }
        _ => resolve_column_name(expr)
            .and_then(|name| schema.column_index(name))
            .is_some_and(|index| {
                let column = &schema.columns[index];
                column.data_type == DataType::Integer && can_skip_column(column)
            }),
    }
}

fn infallible_filter(schema: &TableSchema, expr: &Expr) -> bool {
    if let Some(simple) = extract_simple_predicate(expr, schema) {
        return can_skip_column(&schema.columns[simple.col_idx]);
    }
    let operand = match expr {
        Expr::BinaryOp { left, op, right } if op.is_comparison() => {
            return infallible_integer(schema, left) && infallible_integer(schema, right);
        }
        Expr::IsNull(operand) | Expr::IsNotNull(operand) => operand.as_ref(),
        Expr::Between {
            expr, low, high, ..
        } if resolve_literal(low).is_some() && resolve_literal(high).is_some() => expr.as_ref(),
        _ => match Listed::of(expr) {
            Some(list) if list.values(usize::MAX).is_some() => list.operand,
            _ => return resolve_literal(expr).is_some_and(|value| truth(&value).is_ok()),
        },
    };
    resolve_column_name(operand)
        .and_then(|name| schema.column_index(name))
        .is_some_and(|column| can_skip_column(&schema.columns[column]))
}

/// Can we skip the scan without hiding an error? FALSE ends the test
/// immediately. NULL still requires the operands on its right.
fn rejects_every_row(
    schema: &TableSchema,
    predicates: &[&Expr],
    simple: &[Option<SimplePredicate>],
) -> bool {
    let mut impossible = false;
    for (expr, comparison) in predicates.iter().zip(simple) {
        if let Some(comparison) = comparison {
            let column = &schema.columns[comparison.col_idx];
            if !can_skip_column(column) {
                return false;
            }
            impossible |= comparison.keys == KeyBound::Nothing;
            continue;
        }
        let Some(value) = resolve_literal(expr) else {
            return false;
        };
        match truth(&value) {
            Ok(Some(false)) => return true,
            Ok(Some(true)) => {}
            Ok(None) => impossible = true,
            Err(_) => return false,
        }
    }
    impossible
}

/// The condition that all of `conditions` hold; `None` when there are none.
pub(crate) fn conjunction(conditions: impl IntoIterator<Item = Expr>) -> Option<Expr> {
    conditions.into_iter().reduce(|left, right| Expr::BinaryOp {
        left: Box::new(left),
        op: BinOp::And,
        right: Box::new(right),
    })
}

fn is_range_op(op: BinOp) -> bool {
    matches!(op, BinOp::Lt | BinOp::LtEq | BinOp::Gt | BinOp::GtEq)
}

/// The comparison that `op` is with its sides exchanged.
pub(crate) fn flip_op(op: BinOp) -> BinOp {
    match op {
        BinOp::Lt => BinOp::Gt,
        BinOp::LtEq => BinOp::GtEq,
        BinOp::Gt => BinOp::Lt,
        BinOp::GtEq => BinOp::LtEq,
        other => other,
    }
}

fn resolve_column_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column(name) => Some(name.as_str()),
        Expr::QualifiedColumn { column, .. } => Some(column.as_str()),
        _ => None,
    }
}

fn extract_simple_predicate(expr: &Expr, schema: &TableSchema) -> Option<SimplePredicate> {
    match expr {
        Expr::BinaryOp { left, op, right } if *op == BinOp::Eq || is_range_op(*op) => {
            if let (Some(name), Some(val)) = (resolve_column_name(left), resolve_literal(right)) {
                let col_idx = schema.column_index(name)?;
                return Some(SimplePredicate::new(schema, col_idx, *op, val));
            }
            if let (Some(val), Some(name)) = (resolve_literal(left), resolve_column_name(right)) {
                let col_idx = schema.column_index(name)?;
                return Some(SimplePredicate::new(schema, col_idx, flip_op(*op), val));
            }
            None
        }
        _ => None,
    }
}

/// The two bounds a literal BETWEEN on a column stands for.
fn between_bounds(expr: &Expr, schema: &TableSchema) -> Option<[SimplePredicate; 2]> {
    let Expr::Between {
        expr: column,
        low,
        high,
        negated: false,
    } = expr
    else {
        return None;
    };
    let col_idx = schema.column_index(resolve_column_name(column)?)?;
    let bound = |op, value| SimplePredicate::new(schema, col_idx, op, value);
    Some([
        bound(BinOp::GtEq, resolve_literal(low)?),
        bound(BinOp::LtEq, resolve_literal(high)?),
    ])
}

impl ScanPlan {
    /// True when the plan consumed the entire WHERE. Every other plan yields
    /// a row superset: consumers must re-apply the predicate per row.
    pub fn covers_where(&self) -> bool {
        match self {
            ScanPlan::PkLookup { full_cover, .. } => *full_cover,
            ScanPlan::PkInList { residual, .. } => residual.is_none(),
            ScanPlan::PkRangeScan { full_cover, .. } => *full_cover,
            _ => false,
        }
    }
}

pub fn plan_select(schema: &TableSchema, where_clause: &Option<Expr>) -> ScanPlan {
    plan_select_ordered(schema, where_clause, false, &[])
}

pub fn plan_select_inverted(schema: &TableSchema, where_clause: &Option<Expr>) -> ScanPlan {
    plan_select_ordered(schema, where_clause, true, &[])
}

/// When two indexes serve the predicate equally well, prefer the one
/// that can stop at the page boundary. Other reads pass an empty order.
pub(crate) fn plan_select_ordered(
    schema: &TableSchema,
    where_clause: &Option<Expr>,
    allow_inverted: bool,
    order: &[u16],
) -> ScanPlan {
    let where_expr = match where_clause {
        Some(e) => e,
        None => return ScanPlan::SeqScan,
    };

    // A single term needs no heap allocation. Split an AND just once
    // and share its terms between the primary and secondary index plans.
    if !matches!(where_expr, Expr::BinaryOp { op: BinOp::And, .. }) {
        let test = extract_simple_predicate(where_expr, schema);
        return plan_terms(
            schema,
            where_expr,
            &[where_expr],
            &[test],
            allow_inverted,
            order,
        );
    }
    let predicates = flatten_and(where_expr);
    let simple: Vec<_> = predicates
        .iter()
        .map(|p| extract_simple_predicate(p, schema))
        .collect();
    plan_terms(
        schema,
        where_expr,
        &predicates,
        &simple,
        allow_inverted,
        order,
    )
}

fn plan_terms(
    schema: &TableSchema,
    where_expr: &Expr,
    predicates: &[&Expr],
    simple: &[Option<SimplePredicate>],
    allow_inverted: bool,
    order: &[u16],
) -> ScanPlan {
    if rejects_every_row(schema, predicates, simple) {
        return ScanPlan::PkInList {
            keys: Vec::new(),
            residual: None,
        };
    }

    if let Some(plan) = try_pk_lookup(schema, simple) {
        return plan;
    }

    if let Some(plan) = try_pk_in_list(schema, predicates) {
        return plan;
    }

    // The endpoints of an IN list or of a pattern are only a prefilter. Unlike
    // BETWEEN, both must still be checked, even if the reader can seek the keys.
    let mut intervals = Vec::new();
    for (index, term) in predicates.iter().enumerate() {
        if let Some(bounds) =
            between_bounds(term, schema).or_else(|| patterns::bounds(schema, predicates, index))
        {
            intervals.extend(bounds);
        } else if let Some((column, mut keys)) = lists::column_keys(schema, predicates, index) {
            let Some(high) = keys.pop() else {
                // With no possible match this filter can only be FALSE or
                // NULL. NULL must still evaluate the other conjuncts.
                if predicates.len() == 1 {
                    return ScanPlan::PkInList {
                        keys,
                        residual: None,
                    };
                }
                continue;
            };
            let low = keys.into_iter().next().unwrap_or_else(|| high.clone());
            intervals.push(SimplePredicate::new(schema, column, BinOp::GtEq, low));
            intervals.push(SimplePredicate::new(schema, column, BinOp::LtEq, high));
        }
    }
    let range_preds: Vec<&SimplePredicate> = simple
        .iter()
        .flatten()
        .filter(|p| is_range_op(p.op))
        .chain(&intervals)
        .collect();

    if let Some(plan) = try_pk_range_scan(schema, where_expr, &range_preds) {
        let narrower =
            try_narrower_pk_index(schema, where_expr, predicates, simple, &range_preds, &plan);
        return narrower.unwrap_or(plan);
    }

    if allow_inverted {
        if let Some(plan) = try_inverted_scan(schema, where_expr) {
            return plan;
        }
    }

    let mut pk_prefix = try_pk_prefix_scan(schema, simple, &range_preds);
    // A prefix that holds the whole condition leaves an index nothing to add.
    if let Some(plan) = pk_prefix.take_if(|plan| holds_condition(schema, plan, where_expr)) {
        return plan;
    }

    if let Some(plan) = try_best_index(schema, where_expr, predicates, simple, &range_preds, order)
    {
        return plan;
    }

    pk_prefix.unwrap_or(ScanPlan::SeqScan)
}

/// The source column and the tokenizer used by the document on the left of `@@`.
/// A stored TSVECTOR already contains its lexemes. The query on the right can
/// use a different configuration and says nothing about how to read the text.
fn fts_document(schema: &TableSchema, expr: &Expr) -> Option<(u16, Option<u8>)> {
    use crate::fts::TokenizerKind;
    let (column, tokenizer) = match expr {
        Expr::Function {
            name,
            args,
            distinct: false,
            filter: None,
        } if name.eq_ignore_ascii_case("to_tsvector") => match args.as_slice() {
            [column] => (column, Some(TokenizerKind::English)),
            [config, column] => {
                let Value::Text(name) = resolve_literal(config)? else {
                    return None;
                };
                (column, Some(TokenizerKind::from_name(&name).ok()?))
            }
            _ => return None,
        },
        _ => (expr, None),
    };
    let pos = schema.column_index(resolve_column_name(column)?)?;
    let config = match schema.columns[pos].data_type {
        DataType::Text => Some(tokenizer.unwrap_or(TokenizerKind::English).as_config_id()),
        DataType::TsVector if tokenizer.is_none() => None,
        _ => return None,
    };
    Some((pos as u16, config))
}

fn try_inverted_scan(schema: &TableSchema, where_expr: &Expr) -> Option<ScanPlan> {
    let Expr::BinaryOp { left, op, right } = where_expr else {
        return None;
    };
    let (col_idx, config) = match op {
        BinOp::JsonContains => (
            schema.column_index(resolve_column_name(left)?)? as u16,
            None,
        ),
        BinOp::JsonPathMatch => fts_document(schema, left)?,
        _ => return None,
    };
    let literal = resolve_literal(right)?;
    let rhs_val = literal.beside(schema.columns[usize::from(col_idx)].data_type)?;
    let (idx, kind) = schema.indices.iter().find_map(|idx| {
        let IndexKind::Inverted(kind) = idx.kind else {
            return None;
        };
        if idx.predicate_expr.is_some() || idx.column_positions_iter().next() != Some(col_idx) {
            return None;
        }
        match (kind, op) {
            (InvertedKind::Gin(_), BinOp::JsonContains) => Some((idx, kind)),
            (InvertedKind::Fts { config_id }, BinOp::JsonPathMatch)
                if config.is_none_or(|id| id == config_id) =>
            {
                Some((idx, kind))
            }
            _ => None,
        }
    })?;
    let probe_entries = extract_inverted_probe(&rhs_val, kind)?;
    if probe_entries.is_empty() {
        return None;
    }
    let recheck_needed = inverted_recheck_needed(kind, &rhs_val);
    let idx_table = TableSchema::index_table_name(&schema.name, &idx.name);
    Some(ScanPlan::InvertedScan {
        kind,
        idx_table,
        column_idx: col_idx,
        probe_entries,
        recheck_expr: where_expr.clone(),
        recheck_needed,
    })
}

fn inverted_recheck_needed(kind: InvertedKind, rhs: &Value) -> bool {
    match kind {
        InvertedKind::Gin(_) => true,
        InvertedKind::Fts { .. } => match rhs {
            Value::TsQuery(bytes) => match crate::fts::TsQueryAst::decode(bytes) {
                Ok(ast) => !fts_ast_exact_for_index(&ast),
                Err(_) => true,
            },
            _ => true,
        },
        InvertedKind::Ann { .. } => true,
    }
}

fn fts_ast_exact_for_index(ast: &crate::fts::TsQueryAst) -> bool {
    use crate::fts::TsQueryAst;
    match ast {
        TsQueryAst::Lexeme {
            prefix: false,
            weight_mask: 0,
            ..
        } => true,
        TsQueryAst::Lexeme { .. } => false,
        TsQueryAst::And(l, r) => fts_ast_exact_for_index(l) && fts_ast_exact_for_index(r),
        _ => false,
    }
}

pub(crate) fn fts_ast_is_pure_phrase(ast: &crate::fts::TsQueryAst) -> bool {
    use crate::fts::TsQueryAst;
    match ast {
        TsQueryAst::Lexeme {
            prefix: false,
            weight_mask: 0,
            ..
        } => true,
        TsQueryAst::Phrase { left, right, .. } => {
            fts_ast_is_pure_phrase(left) && fts_ast_is_pure_phrase(right)
        }
        _ => false,
    }
}

fn extract_inverted_probe(rhs: &Value, kind: InvertedKind) -> Option<Vec<Vec<u8>>> {
    use crate::types::GinOpsClass;
    match kind {
        InvertedKind::Gin(ops) => {
            let entries = crate::json::extract_gin_entries(rhs, ops).ok()?;
            let filtered: Vec<Vec<u8>> = match ops {
                GinOpsClass::JsonbOps => entries
                    .into_iter()
                    .filter(|e| !matches!(e.first(), Some(&0x01)))
                    .collect(),
                GinOpsClass::JsonbPathOps => entries,
            };
            Some(filtered)
        }
        InvertedKind::Fts { .. } => match rhs {
            Value::TsQuery(bytes) => {
                let ast = crate::fts::TsQueryAst::decode(bytes).ok()?;
                let required = fts_required_lexemes(&ast)?;
                if required.is_empty() {
                    None
                } else {
                    Some(required)
                }
            }
            _ => None,
        },
        InvertedKind::Ann { .. } => None,
    }
}

fn fts_required_lexemes(ast: &crate::fts::TsQueryAst) -> Option<Vec<Vec<u8>>> {
    let mut out: std::collections::BTreeSet<Vec<u8>> = std::collections::BTreeSet::new();
    let ok = collect_required(ast, &mut out);
    if !ok || out.is_empty() {
        None
    } else {
        Some(out.into_iter().collect())
    }
}

fn collect_required(
    ast: &crate::fts::TsQueryAst,
    out: &mut std::collections::BTreeSet<Vec<u8>>,
) -> bool {
    use crate::fts::TsQueryAst;
    match ast {
        TsQueryAst::Lexeme { prefix, .. } if *prefix => false,
        TsQueryAst::Lexeme { lexeme, .. } => {
            out.insert(lexeme.clone());
            true
        }
        TsQueryAst::And(l, r) => {
            let lo = collect_required(l, out);
            let ro = collect_required(r, out);
            lo || ro
        }
        TsQueryAst::Or(..) => false,
        TsQueryAst::Not(_) => false,
        TsQueryAst::Phrase { left, right, .. } => {
            let lo = collect_required(left, out);
            let ro = collect_required(right, out);
            lo && ro
        }
    }
}

fn try_pk_range_scan(
    schema: &TableSchema,
    where_expr: &Expr,
    range_preds: &[&SimplePredicate],
) -> Option<ScanPlan> {
    let [pk_col] = &schema.primary_key_columns[..] else {
        return None;
    };
    if !schema.primary_key_has_binary_collation() {
        return None;
    }
    let conds = key_bounds(usize::from(*pk_col), range_preds);
    if conds.is_empty() {
        return None;
    }
    let full_cover = key_range_holds(schema, where_expr, &[], Some(pk_col), &conds);
    let start_key = conds
        .iter()
        .filter(|(op, _)| matches!(op, BinOp::GtEq | BinOp::Gt))
        .map(|(_, v)| encode_composite_key(std::slice::from_ref(v)))
        .max()
        .unwrap_or_default();
    Some(ScanPlan::PkRangeScan {
        start_key,
        range_conds: conds,
        num_pk_cols: 1,
        full_cover,
    })
}

/// The column a range of index entries is bounded on. Only a non-unique
/// index always stores the row key immediately after the declared columns.
fn index_range_column<'a>(schema: &'a TableSchema, plan: &'a ScanPlan) -> Option<&'a u16> {
    let ScanPlan::IndexScan {
        num_prefix_cols,
        index_columns,
        range_conds,
        is_unique,
        ..
    } = plan
    else {
        return None;
    };
    if range_conds.is_empty() {
        return None;
    }
    if !is_unique && *num_prefix_cols == index_columns.len() {
        return schema.primary_key_columns.first();
    }
    index_columns.get(*num_prefix_cols)
}

/// True when an IndexScan's prefix+range conds consume the ENTIRE predicate,
/// each prefix column exactly once and no NULL bounds (NULL never matches).
pub fn index_scan_full_cover(schema: &TableSchema, where_expr: &Expr, plan: &ScanPlan) -> bool {
    let ScanPlan::IndexScan {
        num_prefix_cols,
        range_conds,
        index_columns,
        ..
    } = plan
    else {
        return false;
    };
    // Expression-index prefix keys have no physical column position in
    // `index_columns`, so they cannot be proven to consume a simple predicate.
    let Some(prefix) = index_columns.get(..*num_prefix_cols) else {
        return false;
    };
    let range_column = index_range_column(schema, plan);
    key_range_holds(schema, where_expr, prefix, range_column, range_conds)
}

/// Whether every row that `plan` reads passes `condition`, the one the plan was made for.
pub(crate) fn holds_condition(schema: &TableSchema, plan: &ScanPlan, condition: &Expr) -> bool {
    match plan {
        ScanPlan::IndexScan { .. } => index_scan_full_cover(schema, condition, plan),
        ScanPlan::PkPrefixScan {
            prefix_values,
            range_conds,
            ..
        } => {
            let (prefix, free) = schema.primary_key_columns.split_at(prefix_values.len());
            key_range_holds(schema, condition, prefix, free.first(), range_conds)
        }
        _ => plan.covers_where(),
    }
}

/// Whether a key range made for `condition` holds only rows that pass it. Its keys hold one
/// value in each `prefix` column, by an equality of the condition, and lie within `bounds`
/// in the column after them.
fn key_range_holds(
    schema: &TableSchema,
    condition: &Expr,
    prefix: &[u16],
    range_column: Option<&u16>,
    bounds: &[(BinOp, Value)],
) -> bool {
    let mut equalities = 0;
    let mut bounding = 0;
    let terms;
    let checks = if matches!(condition, Expr::BinaryOp { op: BinOp::And, .. }) {
        terms = flatten_and(condition);
        terms.as_slice()
    } else {
        &[condition]
    };
    for &conjunct in checks {
        let Some(simple) = extract_simple_predicate(conjunct, schema) else {
            // A literal BETWEEN on the range column is two of the bounds.
            let Some([low, _]) = between_bounds(conjunct, schema) else {
                return false;
            };
            if range_column != Some(&(low.col_idx as u16)) {
                return false;
            }
            bounding += 2;
            continue;
        };
        if simple.value.is_null() {
            return false;
        }
        let column = simple.col_idx as u16;
        if simple.op == BinOp::Eq && prefix.contains(&column) {
            equalities += 1;
        } else if is_range_op(simple.op) && range_column == Some(&column) {
            bounding += 1;
        } else {
            return false;
        }
    }
    // A column with a second equality is one too many.
    equalities == prefix.len() && bounding == bounds.len()
}

/// The bounds `range_preds` put on `column` that are bounds on its keys.
fn key_bounds(column: usize, range_preds: &[&SimplePredicate]) -> Vec<(BinOp, Value)> {
    range_preds
        .iter()
        .filter(|p| p.col_idx == column)
        .filter_map(|p| match &p.keys {
            KeyBound::Key(op, value) => Some((*op, value.clone())),
            KeyBound::Nothing | KeyBound::Unknown => None,
        })
        .collect()
}

/// Scalar columns whose binary keys represent equality without folding.
/// Used for both fixed key prefixes and disjoint list probes.
fn plain_key_column(column: &ColumnDef) -> bool {
    column.key_collation() == Collation::Binary
        && matches!(
            column.data_type,
            DataType::Integer
                | DataType::Boolean
                | DataType::Text
                | DataType::Blob
                | DataType::Date
                | DataType::Time
                | DataType::Timestamp
        )
}

/// The plan that reads the rows under a key prefix: an equality on each leading key column
/// it can take, then the bounds of the key column after those.
fn try_pk_prefix_scan(
    schema: &TableSchema,
    predicates: &[Option<SimplePredicate>],
    range_preds: &[&SimplePredicate],
) -> Option<ScanPlan> {
    let mut prefix_values = Vec::new();
    for &column in &schema.primary_key_columns {
        if schema.primary_key_columns[..prefix_values.len()].contains(&column) {
            break;
        }
        let column = column as usize;
        let Some(predicate) = predicates
            .iter()
            .flatten()
            .find(|predicate| predicate.col_idx == column && predicate.op == BinOp::Eq)
        else {
            break;
        };
        if !plain_key_column(&schema.columns[column]) {
            break;
        }
        let KeyBound::Key(_, value) = &predicate.keys else {
            break;
        };
        prefix_values.push(value.clone());
    }
    let range_column = usize::from(*schema.primary_key_columns.get(prefix_values.len())?);
    // Keys sort as the column's values compare only under its binary collation.
    let range_conds = if schema.columns[range_column].key_collation() == Collation::Binary {
        key_bounds(range_column, range_preds)
    } else {
        Vec::new()
    };
    if prefix_values.is_empty() && range_conds.is_empty() {
        return None;
    }
    Some(ScanPlan::PkPrefixScan {
        prefix: encode_composite_key(&prefix_values),
        prefix_values,
        range_conds,
    })
}

fn try_pk_lookup(schema: &TableSchema, predicates: &[Option<SimplePredicate>]) -> Option<ScanPlan> {
    let pk_cols = &schema.primary_key_columns;
    // No PK → fall through to SeqScan. An empty-key PkLookup would silently match 0 rows.
    if pk_cols.is_empty() || !schema.primary_key_has_binary_collation() {
        return None;
    }
    let mut pk_values: Vec<Option<Value>> = vec![None; pk_cols.len()];

    for pred in predicates.iter().flatten() {
        if pred.op == BinOp::Eq {
            if let Some(pk_pos) = pk_cols.iter().position(|&c| c == pred.col_idx as u16) {
                pk_values[pk_pos] = match &pred.keys {
                    KeyBound::Key(_, value) => Some(value.clone()),
                    KeyBound::Nothing | KeyBound::Unknown => None,
                };
            }
        }
    }

    if pk_values.iter().all(|v| v.is_some()) {
        let values: Vec<Value> = pk_values.into_iter().map(|v| v.unwrap()).collect();
        // A duplicated pk col would leave another unfilled and return None.
        let full_cover = predicates.len() == pk_cols.len()
            && predicates.iter().all(|s| {
                s.as_ref()
                    .is_some_and(|p| p.op == BinOp::Eq && pk_cols.contains(&(p.col_idx as u16)))
            });
        Some(ScanPlan::PkLookup {
            pk_values: values,
            full_cover,
        })
    } else {
        None
    }
}

/// A list of constants on a single-column primary key. An item no key stands for leaves
/// the list to the scan, so no comparison rule is restated here.
fn try_pk_in_list(schema: &TableSchema, predicates: &[&Expr]) -> Option<ScanPlan> {
    let [pk_col] = schema.primary_key_columns[..] else {
        return None;
    };
    if !schema.primary_key_has_binary_collation() {
        return None;
    }
    let pk_col = pk_col as usize;
    for (index, predicate) in predicates.iter().enumerate() {
        let Some(listed) = Listed::of(predicate).filter(|listed| !listed.negated) else {
            continue;
        };
        let column = resolve_column_name(listed.operand);
        if column.and_then(|name| schema.column_index(name)) != Some(pk_col) {
            continue;
        }
        let Some(values) = listed.values(usize::MAX) else {
            continue;
        };
        let Some(keys) = lists::probe_values(schema, predicates, index, pk_col, values) else {
            continue;
        };
        // The list holds for every row its keys find, so only the other conjuncts remain.
        let others = predicates
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != index)
            .map(|(_, rest)| Expr::clone(rest));
        return Some(ScanPlan::PkInList {
            keys,
            residual: conjunction(others),
        });
    }
    None
}

/// The distinct keys that equal one of `values`, in key order, or `None` when the keys do
/// not tell which equal one of them.
pub(crate) fn lookup_keys(
    data_type: DataType,
    values: impl IntoIterator<Item = Value>,
) -> Option<Vec<Value>> {
    let mut keys = Vec::new();
    for value in values {
        match key_bound(data_type, BinOp::Eq, &value) {
            KeyBound::Key(_, key) => {
                keys.push((encode_composite_key(std::slice::from_ref(&key)), key));
            }
            KeyBound::Nothing => {}
            KeyBound::Unknown => return None,
        }
    }
    keys.sort_by(|left, right| left.0.cmp(&right.0));
    keys.dedup_by(|later, earlier| later.0 == earlier.0);
    Some(keys.into_iter().map(|(_, key)| key).collect())
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct IndexScore {
    num_equality: usize,
    has_range: bool,
    is_unique: bool,
}

fn try_best_index(
    schema: &TableSchema,
    where_expr: &Expr,
    conjuncts: &[&Expr],
    predicates: &[Option<SimplePredicate>],
    range_preds: &[&SimplePredicate],
    order: &[u16],
) -> Option<ScanPlan> {
    let mut best: Option<(IndexScore, ScanPlan)> = None;
    for idx in &schema.indices {
        if !partial_predicate_implied(schema, idx, where_expr, conjuncts) {
            continue;
        }
        let candidate = if idx.is_pure_column_index() {
            try_index_scan(schema, idx, predicates, range_preds)
        } else {
            try_expr_index_scan(schema, idx, conjuncts)
        };
        let Some((score, plan)) = candidate else {
            continue;
        };
        if best.as_ref().is_none_or(|(prior, current)| {
            score > *prior
                || (score == *prior
                    && !order.is_empty()
                    && plan_sorts_by(schema, &plan, order)
                    && !plan_sorts_by(schema, current, order))
        }) {
            best = Some((score, plan));
        }
    }
    best.map(|(_, plan)| plan)
}

/// A fixed secondary-index prefix followed by the same PK bounds visits a
/// subset of the primary range. Do not trade away any primary bound merely
/// because an unrelated index has more equality predicates.
fn try_narrower_pk_index(
    schema: &TableSchema,
    where_expr: &Expr,
    conjuncts: &[&Expr],
    predicates: &[Option<SimplePredicate>],
    range_preds: &[&SimplePredicate],
    primary: &ScanPlan,
) -> Option<ScanPlan> {
    let ScanPlan::PkRangeScan {
        range_conds: primary_bounds,
        full_cover: false,
        ..
    } = primary
    else {
        return None;
    };
    let mut best = None;
    for index in &schema.indices {
        if !partial_predicate_implied(schema, index, where_expr, conjuncts) {
            continue;
        }
        let Some((mut score, mut plan)) = try_index_scan(schema, index, predicates, range_preds)
        else {
            continue;
        };
        let ScanPlan::IndexScan {
            num_prefix_cols,
            range_conds,
            is_unique,
            index_columns,
            ..
        } = &mut plan
        else {
            continue;
        };
        if *num_prefix_cols == 0 {
            continue;
        }
        // With every indexed column fixed, a non-unique entry continues
        // with the primary key. Apply the same typed bounds already proved
        // for that key by try_pk_range_scan. Unique entries can store the
        // key in their value instead.
        if !*is_unique && *num_prefix_cols == index_columns.len() {
            range_conds.clone_from(primary_bounds);
            score.has_range = true;
        }
        if range_conds != primary_bounds || !plan_preserves_pk_order(schema, &plan) {
            continue;
        }
        if best.as_ref().is_none_or(|(previous, _)| score > *previous) {
            best = Some((score, plan));
        }
    }
    best.map(|(_, plan)| plan)
}

/// The index an index scan reads, how many of its leading columns the scan holds to one
/// value each, and the scan's index columns, when the index is a B-tree over plain columns.
/// The entries of any other index come in the order of no column.
fn column_index_scan<'a>(
    schema: &'a TableSchema,
    plan: &'a ScanPlan,
) -> Option<(&'a IndexDef, usize, &'a [u16])> {
    let ScanPlan::IndexScan {
        index_name,
        num_prefix_cols,
        index_columns,
        ..
    } = plan
    else {
        return None;
    };
    let index = schema.index_by_name(index_name)?;
    (index.kind == IndexKind::BTree && index.is_pure_column_index()).then_some((
        index,
        *num_prefix_cols,
        index_columns.as_slice(),
    ))
}

/// Whether the plan's rows, read in its order, come in the order of the table's key.
pub(crate) fn plan_preserves_pk_order(schema: &TableSchema, plan: &ScanPlan) -> bool {
    plan_sorts_by(schema, plan, &schema.primary_key_columns)
}

/// How many leading key columns the plan holds to one value each. Its rows, read in key
/// order, come in the order of the key column after those.
fn key_columns_held(plan: &ScanPlan) -> usize {
    match plan {
        ScanPlan::PkLookup { pk_values, .. } => pk_values.len(),
        ScanPlan::PkPrefixScan { prefix_values, .. } => prefix_values.len(),
        _ => 0,
    }
}

/// Whether the plan's rows, read in its order, come sorted by `columns` in turn. A read of
/// the table gives the order of the key columns after those the plan holds to one value
/// each. An index scan gives the order of its index's columns after those it holds, then
/// that of the key's columns: an entry ends with its row's key. A column the plan holds
/// sorts nothing, so it may stand anywhere among `columns`, as may one they name again;
/// and no two rows share a key, so once every key column is held or named, whatever
/// follows decides nothing.
pub(crate) fn plan_sorts_by(schema: &TableSchema, plan: &ScanPlan, columns: &[u16]) -> bool {
    let key = schema.primary_key_columns.as_slice();
    let (held, first, then) = match plan {
        ScanPlan::InvertedScan { .. } => return false,
        ScanPlan::IndexScan { .. } => {
            let Some((index, prefix, index_columns)) = column_index_scan(schema, plan) else {
                return false;
            };
            let (held, free) = index_columns.split_at(prefix);
            let binary = (prefix..index_columns.len())
                .take_while(|&at| {
                    let column = &schema.columns[usize::from(index_columns[at])];
                    column.collation == Collation::Binary
                        && index.collation_at(at) == Collation::Binary
                })
                .count();
            // Entries that agree up to a column the index folds come in no column's order.
            let then = if binary == free.len() { key } else { &[] };
            (held, &free[..binary], then)
        }
        table => {
            let (held, free) = key.split_at(key_columns_held(table));
            (held, free, &[][..])
        }
    };
    let mut sorted = first.iter().chain(then);
    columns.iter().enumerate().all(|(at, column)| {
        let settled = |other: &u16| held.contains(other) || columns[..at].contains(other);
        key.iter().all(settled)
            || settled(column)
            || sorted.find(|&next| !settled(next)) == Some(column)
    })
}

/// The scans of a whole index whose entries come sorted by `columns` in turn, in the order
/// the indexes were made: each reads the table in an order no condition leads to. An index
/// of some rows only gives the order of no read, and one that does not begin with the
/// first of `columns` cannot give theirs.
pub(crate) fn order_index_scans<'a>(
    schema: &'a TableSchema,
    columns: &'a [u16],
) -> impl Iterator<Item = ScanPlan> + 'a {
    schema
        .indices
        .iter()
        .filter(move |index| {
            index.predicate_expr.is_none()
                && index.column_positions_iter().next() == columns.first().copied()
        })
        .map(move |index| ScanPlan::IndexScan {
            index_name: index.name.clone(),
            idx_table: TableSchema::index_table_name(&schema.name, &index.name),
            prefix: Vec::new(),
            num_prefix_cols: 0,
            range_conds: Vec::new(),
            is_unique: index.unique,
            index_columns: index.columns_vec(),
        })
        .filter(move |plan| plan_sorts_by(schema, plan, columns))
}

/// Proven non-NULL result types whose equality probes use typed key encoding.
/// SUBSTR of a BLOB is a BLOB: its key never equals a TEXT probe, just as the
/// row's value never equals the TEXT operand, so the index and a scan agree.
fn expression_key_type(expr: &Expr) -> Option<DataType> {
    match expr {
        Expr::Cast {
            data_type: data_type @ (DataType::Integer | DataType::Real | DataType::Text),
            ..
        } => Some(*data_type),
        Expr::Collate { expr, .. } => expression_key_type(expr),
        Expr::Function { name, .. }
            if matches!(
                name.to_ascii_uppercase().as_str(),
                "LOWER"
                    | "UPPER"
                    | "SUBSTR"
                    | "SUBSTRING"
                    | "TRIM"
                    | "LTRIM"
                    | "RTRIM"
                    | "REPLACE"
                    | "CONCAT"
                    | "TYPEOF"
                    | "HEX"
            ) =>
        {
            Some(DataType::Text)
        }
        _ => None,
    }
}

fn try_expr_index_scan(
    schema: &TableSchema,
    idx: &IndexDef,
    conjuncts: &[&Expr],
) -> Option<(IndexScore, ScanPlan)> {
    // Only equality on the first expression key supported (`WHERE LOWER(email) = ?`).
    let first_key = idx.keys.first()?;
    let key_expr = match first_key {
        IndexKey::Expr { expr, .. } => expr,
        IndexKey::Column { .. } => return None,
    };
    if crate::parser::expr_uses_parameters(key_expr) {
        return None;
    }
    let key_type = expression_key_type(key_expr)?;
    let structural_match =
        matches!(key_type, DataType::Integer | DataType::Real) || collation_of(key_expr).is_some();
    let canonical_key = canonicalize(key_expr);

    let mut matched: Option<Value> = None;
    for conj in conjuncts {
        if let Expr::BinaryOp {
            left,
            op: BinOp::Eq,
            right,
        } = conj
        {
            let (expr_side, value_side) = match (left.as_ref(), right.as_ref()) {
                (value @ (Expr::Literal(_) | Expr::Parameter(_)), other)
                | (other, value @ (Expr::Literal(_) | Expr::Parameter(_))) => (other, value),
                _ => continue,
            };
            let matches_key = if structural_match || collation_of(expr_side).is_some() {
                // Operand order can select the inherited collation.
                expr_structurally_eq(expr_side, key_expr)
            } else {
                canonicalize(expr_side) == canonical_key
            };
            if matches_key {
                let collation = idx.collation_at(0);
                let literal = resolve_literal(value_side)?;
                let KeyBound::Key(_, value) =
                    index_key_bound(key_type, collation, BinOp::Eq, &literal)
                else {
                    return None;
                };
                if matches!(value, Value::Text(_)) {
                    let comparison =
                        compile_collation(left, right, schema.column_map()).unwrap_or_default();
                    if comparison != collation {
                        continue;
                    }
                }
                matched = Some(value);
                break;
            }
        }
    }

    let value = matched?;
    let score = IndexScore {
        num_equality: 1,
        has_range: false,
        is_unique: idx.unique,
    };
    let prefix = encode_composite_key(&[value]);
    let idx_table = TableSchema::index_table_name(&schema.name, &idx.name);
    Some((
        score,
        ScanPlan::IndexScan {
            index_name: idx.name.clone(),
            idx_table,
            prefix,
            num_prefix_cols: 1,
            range_conds: vec![],
            is_unique: idx.unique,
            index_columns: vec![],
        },
    ))
}

fn partial_predicate_implied(
    schema: &TableSchema,
    idx: &IndexDef,
    where_expr: &Expr,
    conjuncts: &[&Expr],
) -> bool {
    let Some(pred) = idx.predicate_expr.as_ref() else {
        return true;
    };
    if expr_structurally_eq(pred, where_expr) {
        return true;
    }
    if conjuncts.iter().any(|c| expr_structurally_eq(pred, c)) {
        return true;
    }
    // An implicit proof says which rows can pass. It does not prove that
    // evaluating the condition on an omitted row would succeed.
    if conjuncts.len() > 1 && !conjuncts.iter().all(|term| infallible_filter(schema, term)) {
        return false;
    }
    if let Expr::IsNotNull(target) = pred {
        if let Expr::Column(col) = target.as_ref() {
            return conjuncts.iter().any(|c| conjunct_proves_not_null(c, col));
        }
    }
    false
}

fn expr_structurally_eq(a: &Expr, b: &Expr) -> bool {
    format!("{a:?}") == format!("{b:?}")
}

fn conjunct_proves_not_null(expr: &Expr, col: &str) -> bool {
    let mentions = |e: &Expr| matches!(e, Expr::Column(n) if n.eq_ignore_ascii_case(col));
    match expr {
        Expr::BinaryOp { left, op, right } if op.is_comparison() => {
            mentions(left) || mentions(right)
        }
        Expr::IsNotNull(inner)
        | Expr::Between { expr: inner, .. }
        | Expr::Like { expr: inner, .. } => mentions(inner),
        _ => {
            let listed = Listed::of(expr).filter(|listed| !listed.negated);
            listed.is_some_and(|listed| mentions(listed.operand))
        }
    }
}

/// Folded the way index keys are folded at write time (`encode_key_value_collated_into`),
/// so probe bytes match stored key bytes.
pub(crate) fn index_key_bound(
    data_type: DataType,
    coll: Collation,
    op: BinOp,
    value: &Value,
) -> KeyBound {
    match (coll, value) {
        // Canonical fields order as the lengths they hold.
        (Collation::IntervalLength, Value::Interval { .. }) => {
            KeyBound::Key(op, coll.fold(value.clone()))
        }
        _ => match key_bound(data_type, op, value) {
            KeyBound::Key(op, value) => KeyBound::Key(op, coll.fold(value)),
            other => other,
        },
    }
}

fn try_index_scan(
    schema: &TableSchema,
    idx: &IndexDef,
    predicates: &[Option<SimplePredicate>],
    range_preds: &[&SimplePredicate],
) -> Option<(IndexScore, ScanPlan)> {
    let mut used = Vec::new();
    let mut equality_values: Vec<Value> = Vec::new();
    let mut range_conds: Vec<(BinOp, Value)> = Vec::new();

    // Only a B-tree is keyed by the values of its columns: an inverted index holds what
    // they contain. Expression-key indexes go through `try_expr_index_scan`, not the
    // column path.
    if idx.kind != IndexKind::BTree || !idx.is_pure_column_index() {
        return None;
    }
    let idx_columns = idx.columns_vec();
    for (pos, &col_idx) in idx_columns.iter().enumerate() {
        // Keys are stored folded by the component collation; usable only when
        // it matches the column's comparison collation, probes fold to match.
        let coll = idx.collation_at(pos);
        if coll != schema.columns[col_idx as usize].collation {
            break;
        }
        let mut found_eq = false;
        for (i, pred) in predicates.iter().enumerate() {
            if used.contains(&i) {
                continue;
            }
            if let Some(sp) = pred {
                if sp.col_idx == col_idx as usize && sp.op == BinOp::Eq {
                    let KeyBound::Key(_, value) = index_key_bound(
                        schema.columns[col_idx as usize].data_type,
                        coll,
                        sp.op,
                        &sp.value,
                    ) else {
                        continue;
                    };
                    equality_values.push(value);
                    used.push(i);
                    found_eq = true;
                    break;
                }
            }
        }
        if !found_eq {
            for bound in range_preds.iter().filter(|p| p.col_idx == col_idx as usize) {
                let data_type = schema.columns[col_idx as usize].data_type;
                if let KeyBound::Key(op, value) =
                    index_key_bound(data_type, coll, bound.op, &bound.value)
                {
                    range_conds.push((op, value));
                }
            }
            break;
        }
    }

    if equality_values.is_empty() && range_conds.is_empty() {
        return None;
    }

    let score = IndexScore {
        num_equality: equality_values.len(),
        has_range: !range_conds.is_empty(),
        is_unique: idx.unique,
    };

    let prefix = encode_composite_key(&equality_values);
    let idx_table = TableSchema::index_table_name(&schema.name, &idx.name);

    Some((
        score,
        ScanPlan::IndexScan {
            index_name: idx.name.clone(),
            idx_table,
            prefix,
            num_prefix_cols: equality_values.len(),
            range_conds,
            is_unique: idx.unique,
            index_columns: idx_columns.clone(),
        },
    ))
}

pub fn describe_plan(plan: &ScanPlan, table_schema: &TableSchema) -> String {
    match plan {
        ScanPlan::SeqScan => String::new(),

        ScanPlan::PkLookup { pk_values, .. } => {
            let pk_cols: Vec<&str> = table_schema
                .primary_key_columns
                .iter()
                .map(|&idx| table_schema.columns[idx as usize].name.as_str())
                .collect();
            let conditions: Vec<String> = pk_cols
                .iter()
                .zip(pk_values.iter())
                .map(|(col, val)| format!("{col} = {}", format_value(val)))
                .collect();
            format!("USING PRIMARY KEY ({})", conditions.join(", "))
        }

        ScanPlan::PkInList { keys, .. } => {
            let pk_col = &table_schema.columns[table_schema.primary_key_columns[0] as usize].name;
            let listed: Vec<String> = keys.iter().map(format_value).collect();
            format!(
                "USING PRIMARY KEY LIST ({pk_col} IN ({}))",
                listed.join(", ")
            )
        }

        ScanPlan::PkPrefixScan {
            prefix_values,
            range_conds,
            ..
        } => {
            let key_column = |position: usize| {
                let column = table_schema.primary_key_columns[position];
                table_schema.columns[column as usize].name.as_str()
            };
            let equalities = prefix_values.iter().enumerate().map(|(position, value)| {
                format!("{} = {}", key_column(position), format_value(value))
            });
            let bounds = range_conds.iter().map(|(op, bound)| {
                let ranged = key_column(prefix_values.len());
                format!("{ranged} {} {}", op_symbol(*op), format_value(bound))
            });
            let conditions: Vec<String> = equalities.chain(bounds).collect();
            let kind = if prefix_values.is_empty() {
                "RANGE"
            } else {
                "PREFIX"
            };
            format!("USING PRIMARY KEY {kind} ({})", conditions.join(", "))
        }

        ScanPlan::PkRangeScan { range_conds, .. } => {
            let pk_col = &table_schema.columns[table_schema.primary_key_columns[0] as usize].name;
            let conditions: Vec<String> = range_conds
                .iter()
                .map(|(op, val)| format!("{pk_col} {} {}", op_symbol(*op), format_value(val)))
                .collect();
            format!("USING PRIMARY KEY RANGE ({})", conditions.join(", "))
        }

        ScanPlan::IndexScan {
            index_name,
            num_prefix_cols,
            range_conds,
            index_columns,
            ..
        } => {
            let mut conditions = Vec::new();
            for &col in index_columns.iter().take(*num_prefix_cols) {
                let col_idx = col as usize;
                let col_name = &table_schema.columns[col_idx].name;
                conditions.push(format!("{col_name} = ?"));
            }
            if let Some(&column) = index_range_column(table_schema, plan) {
                let col_name = &table_schema.columns[column as usize].name;
                conditions.extend(range_conds.iter().map(|(op, bound)| match bound {
                    Value::Null => format!("{col_name} IS NOT NULL"),
                    _ => format!("{col_name} {} ?", op_symbol(*op)),
                }));
            }
            if conditions.is_empty() {
                format!("USING INDEX {index_name}")
            } else {
                format!("USING INDEX {index_name} ({})", conditions.join(", "))
            }
        }

        ScanPlan::InvertedScan { .. } => "USING INVERTED INDEX".to_string(),
    }
}

fn format_value(val: &Value) -> String {
    match val {
        Value::Null => "NULL".into(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => format!("{f}"),
        Value::Text(s) => format!("'{s}'"),
        Value::Blob(_) => "BLOB".into(),
        Value::Boolean(b) => b.to_string(),
        Value::Date(d) => format!("DATE '{}'", crate::datetime::format_date(*d)),
        Value::Time(t) => format!("TIME '{}'", crate::datetime::format_time(*t)),
        Value::Timestamp(t) => format!("TIMESTAMP '{}'", crate::datetime::format_timestamp(*t)),
        Value::Interval {
            months,
            days,
            micros,
        } => format!(
            "INTERVAL '{}'",
            crate::datetime::format_interval(*months, *days, *micros)
        ),
        Value::Json(s) => format!("JSON '{s}'"),
        Value::Jsonb(_) => "JSONB '<binary>'".into(),
        Value::TsVector(_) => "TSVECTOR '<binary>'".into(),
        Value::TsQuery(_) => "TSQUERY '<binary>'".into(),
        Value::Array(_) => val.to_string(),
        Value::Vector(v) => format!("VECTOR({})", v.len()),
    }
}

fn op_symbol(op: BinOp) -> &'static str {
    match op {
        BinOp::Lt => "<",
        BinOp::LtEq => "<=",
        BinOp::Gt => ">",
        BinOp::GtEq => ">=",
        BinOp::Eq => "=",
        BinOp::NotEq => "!=",
        _ => "?",
    }
}

#[cfg(test)]
#[path = "planner_tests.rs"]
mod tests;
