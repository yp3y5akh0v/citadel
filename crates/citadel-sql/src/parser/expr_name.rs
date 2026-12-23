//! Stable display names for expression projections.

use std::convert::Infallible;

use super::{BinOp, Expr, SelectColumn};

impl SelectColumn {
    /// Changes the column's expression by `change`. Without an alias the column keeps the
    /// name the query wrote.
    pub(crate) fn try_rewrite<E>(
        &mut self,
        change: impl FnOnce(&mut Expr) -> Result<(), E>,
    ) -> Result<(), E> {
        let Self::Expr { expr, alias } = self else {
            return Ok(());
        };
        let written = alias.is_none().then(|| expr_display_name(expr));
        change(expr)?;
        if let Some(written) = written {
            if written != expr_display_name(expr) {
                *alias = Some(written);
            }
        }
        Ok(())
    }

    /// `try_rewrite` by a change that cannot fail.
    pub(crate) fn rewrite(&mut self, change: impl FnOnce(&mut Expr)) {
        let Ok(()) = self.try_rewrite(|expr| {
            change(expr);
            Ok::<(), Infallible>(())
        });
    }
}

pub(crate) fn expr_display_name(expr: &Expr) -> String {
    match expr {
        Expr::Column(name) => name.clone(),
        Expr::QualifiedColumn { table, column } => format!("{table}.{column}"),
        Expr::Literal(v) => format!("{v}"),
        Expr::CountStar => "COUNT(*)".into(),
        Expr::Function {
            name,
            args,
            distinct,
            filter,
        } => {
            let arg_strs: Vec<String> = args.iter().map(expr_display_name).collect();
            let call = if *distinct {
                format!("{name}(DISTINCT {})", arg_strs.join(", "))
            } else if args.is_empty() && name == "COUNT" {
                "COUNT(*)".into()
            } else {
                format!("{name}({})", arg_strs.join(", "))
            };
            match filter {
                Some(filter) => format!("{call} FILTER (WHERE {})", expr_display_name(filter)),
                None => call,
            }
        }
        Expr::BinaryOp { left, op, right } => {
            format!(
                "{} {} {}",
                expr_display_name(left),
                op_symbol(op),
                expr_display_name(right)
            )
        }
        Expr::WindowFunction { name, args, .. } => {
            if args.is_empty() {
                format!("{name}()")
            } else {
                let arg_strs: Vec<String> = args.iter().map(expr_display_name).collect();
                format!("{name}({})", arg_strs.join(", "))
            }
        }
        _ => "?".into(),
    }
}

pub(crate) fn op_symbol(op: &BinOp) -> &'static str {
    match op {
        BinOp::Add => "+",
        BinOp::Sub => "-",
        BinOp::Mul => "*",
        BinOp::Div => "/",
        BinOp::Mod => "%",
        BinOp::Eq => "=",
        BinOp::NotEq => "<>",
        BinOp::Lt => "<",
        BinOp::Gt => ">",
        BinOp::LtEq => "<=",
        BinOp::GtEq => ">=",
        BinOp::And => "AND",
        BinOp::Or => "OR",
        BinOp::Concat => "||",
        BinOp::JsonGet => "->",
        BinOp::JsonGetText => "->>",
        BinOp::JsonPath => "#>",
        BinOp::JsonPathText => "#>>",
        BinOp::JsonContains => "@>",
        BinOp::JsonContainedBy => "<@",
        BinOp::JsonHasKey => "?",
        BinOp::JsonHasAnyKey => "?|",
        BinOp::JsonHasAllKeys => "?&",
        BinOp::JsonDeletePath => "#-",
        BinOp::JsonPathExists => "@?",
        BinOp::JsonPathMatch => "@@",
        BinOp::JsonPathExistsTz => "@?_tz",
        BinOp::JsonPathMatchTz => "@@_tz",
        BinOp::VectorL2 => "<->",
        BinOp::VectorInner => "<#>",
        BinOp::VectorCosine => "<=>",
    }
}
