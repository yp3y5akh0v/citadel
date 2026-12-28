use std::rc::Rc;

use lru::LruCache;
use rustc_hash::FxBuildHasher;

use super::{ExactKey, Expr, SubqueryValue, Value};
use crate::parser::Part;
use crate::types::cache_size::{charge, value_fits};

type Key = ExactKey<Vec<Value>>;

// Bound the estimated input and result bytes retained by one subquery.
// A single IN result may otherwise grow with every distinct outer key.
const MAX_BYTES: usize = 4 * 1024 * 1024;

struct Entry {
    expr: Rc<SubqueryValue>,
    bytes: usize,
}

pub(super) struct Memo {
    entries: LruCache<Key, Entry, FxBuildHasher>,
    bytes: usize,
}

/// Materializing IN or ANY retains its left expression with every result.
/// Charge the stored expression, including nested values and set capacity,
/// before deciding whether to keep it.
fn expression_fits(expr: &Expr, remaining: &mut usize) -> bool {
    if !charge(remaining, size_of::<Expr>()) {
        return false;
    }
    let fits = match expr {
        Expr::Literal(value) | Expr::BoundColumn { value, .. } => value_fits(value, remaining),
        Expr::Column(name) | Expr::TypedNullRecord(name) | Expr::Function { name, .. } => {
            charge(remaining, name.len())
        }
        Expr::QualifiedColumn { table, column } => {
            charge(remaining, table.len()) && charge(remaining, column.len())
        }
        Expr::InSet { values, .. } => {
            charge(
                remaining,
                values.capacity().saturating_mul(size_of::<Value>()),
            ) && values.iter().all(|v| value_fits(v, remaining))
        }
        // Window specifications and unmaterialized queries have their own plans.
        Expr::WindowFunction { .. } => false,
        _ => true,
    };
    fits && expr.all_parts(|part| match part {
        Part::Expr(child) => expression_fits(child, remaining),
        Part::Subquery(_) => false,
    })
}

impl Memo {
    pub(super) fn new() -> Self {
        // Each insertion enforces a byte budget across all keys.
        Self {
            entries: LruCache::unbounded_with_hasher(FxBuildHasher),
            bytes: 0,
        }
    }

    pub(super) fn get(&mut self, key: &Key) -> Option<Rc<SubqueryValue>> {
        self.entries.get(key).map(|entry| Rc::clone(&entry.expr))
    }

    pub(super) fn insert(&mut self, key: Key, expr: &Rc<SubqueryValue>) {
        let mut remaining = MAX_BYTES - size_of::<Key>() - size_of::<Entry>();
        if !charge(&mut remaining, key.0.capacity() * size_of::<Value>())
            || !key.0.iter().all(|v| value_fits(v, &mut remaining))
            || !expression_fits(expr.expr(), &mut remaining)
            || !expr.index_fits(&mut remaining)
        {
            if let Some(old) = self.entries.pop(&key) {
                self.bytes -= old.bytes;
            }
            return;
        }

        let bytes = MAX_BYTES - remaining;
        let entry = Entry {
            expr: Rc::clone(expr),
            bytes,
        };
        if let Some(old) = self.entries.put(key, entry) {
            self.bytes -= old.bytes;
        }
        self.bytes += bytes;
        while self.bytes > MAX_BYTES {
            let (_, old) = self.entries.pop_lru().expect("charged a cached result");
            self.bytes -= old.bytes;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(expr: Expr) -> Rc<SubqueryValue> {
        Rc::new(SubqueryValue::new(expr))
    }

    fn key(id: i64) -> Key {
        ExactKey(vec![Value::Integer(id)])
    }

    #[test]
    fn repeated_lookups_keep_the_most_recent_results_within_budget() {
        let mut memo = Memo::new();
        let expr = result(Expr::Literal(Value::Blob(vec![1; MAX_BYTES / 3])));
        memo.insert(key(1), &expr);
        let cost = memo.bytes;
        memo.insert(key(2), &expr);
        assert!(memo.get(&key(1)).is_some());
        memo.insert(key(3), &expr);
        assert!(memo.get(&key(1)).is_some());
        assert!(memo.get(&key(2)).is_none());
        assert!(memo.get(&key(3)).is_some());
        memo.insert(key(3), &expr);
        assert_eq!(memo.bytes, 2 * cost);
    }

    #[test]
    fn oversized_entries_leave_existing_results_available() {
        let mut memo = Memo::new();
        let small = result(Expr::Literal(Value::Integer(7)));
        memo.insert(key(1), &small);
        let large = Value::Array(vec![Value::Blob(vec![0; MAX_BYTES])].into());
        memo.insert(ExactKey(vec![large.clone()]), &small);
        let reserved = Vec::with_capacity(MAX_BYTES / size_of::<Value>() + 1);
        memo.insert(ExactKey(reserved), &small);
        memo.insert(key(2), &result(Expr::Literal(large)));
        assert_eq!(memo.entries.len(), 1);
        assert!(memo.get(&key(1)).is_some());
    }

    #[test]
    fn the_budget_includes_both_sides_of_a_materialized_set() {
        let large = Value::Blob(vec![0; MAX_BYTES]);
        let small = Value::Integer(7);
        for (operand, member) in [(large.clone(), small.clone()), (small, large)] {
            let values = [member].into_iter().collect();
            let expr = Expr::InSet {
                expr: Box::new(Expr::Coalesce(vec![Expr::Literal(operand)])),
                families: crate::eval::ConversionFamilies::of(&values),
                values,
                has_null: false,
                negated: false,
                collation: crate::types::Collation::Binary,
            };
            let mut memo = Memo::new();
            memo.insert(key(1), &result(expr));
            assert!(memo.entries.is_empty());
        }
    }

    #[test]
    fn growing_an_index_can_take_a_cached_result_over_budget() {
        use crate::eval::{ColumnMap, EvalCtx, InputResolver};
        struct Inputs;
        impl InputResolver for Inputs {
            fn resolve(&self, _: usize, _: &EvalCtx<'_>) -> crate::error::Result<Option<Value>> {
                unreachable!("a constant probe has no input slots")
            }
        }
        let values = [Value::Text("x".repeat(MAX_BYTES / 2).into())]
            .into_iter()
            .collect();
        let expr = result(Expr::InSet {
            expr: Box::new(Expr::Literal(Value::Text("x".into()))),
            families: crate::eval::ConversionFamilies::of(&values),
            values,
            has_null: false,
            negated: false,
            collation: crate::types::Collation::NoCase,
        });
        let mut memo = Memo::new();
        let small = result(Expr::Literal(Value::Null));
        memo.insert(key(1), &small);
        let cost = memo.bytes;
        memo.insert(key(2), &expr);
        assert!(memo.get(&key(2)).is_some());
        let columns = ColumnMap::new(&[]);
        assert_eq!(
            expr.eval(&EvalCtx::new(&columns, &[]), &Inputs).unwrap(),
            Value::Boolean(false)
        );
        assert!(expr.has_index());
        memo.insert(key(2), &expr);
        assert!(memo.get(&key(2)).is_none());
        assert!(memo.get(&key(1)).is_some());
        assert_eq!(memo.bytes, cost);
    }

    #[test]
    fn a_sparse_array_cannot_pin_an_oversized_allocation_in_the_memo() {
        let mut items = Vec::with_capacity(MAX_BYTES / size_of::<Value>() + 1);
        items.push(Value::Null);
        let expr = result(Expr::Literal(Value::Array(items.into())));
        let mut memo = Memo::new();
        memo.insert(key(1), &expr);
        assert!(memo.get(&key(1)).is_none());
        assert_eq!(memo.bytes, 0);
    }
}
