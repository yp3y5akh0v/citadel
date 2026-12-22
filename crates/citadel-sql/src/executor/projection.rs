//! Output rows made from the stored rows of one table.

use citadel::CancelToken;

use crate::error::Result;
use crate::eval::{eval_expr, referenced_columns, ColumnMap, EvalCtx};
use crate::parser::{expr_display_name, BinOp, Expr, SelectColumn};
use crate::types::{ColumnDef, TableSchema, Value};

use super::helpers::{
    check_cancel, decode_full_row_into_with_cancel, decode_full_row_push,
    decode_full_row_with_cancel, full_row_push_eligible, PartialDecodeCtx, ProjectedDecoder,
};

pub(super) enum StreamProj {
    Identity {
        /// Push-build the full row; precomputed eligibility.
        full_push: bool,
        ctx: Option<PartialDecodeCtx>,
    },
    Columns {
        idxs: Vec<usize>,
        /// Compact path: decodes straight into the output row, no scratch.
        proj_decoder: Option<ProjectedDecoder>,
        /// Fallback partial decode; None when all columns are needed.
        ctx: Option<PartialDecodeCtx>,
        /// idxs has no repeats, so projected values can be moved out.
        unique: bool,
    },
    Exprs {
        col_map: ColumnMap,
        exprs: Vec<Expr>,
        /// Decodes only the referenced columns; None when all are needed.
        ctx: Option<PartialDecodeCtx>,
    },
}

impl StreamProj {
    /// Project an already decoded row, transferring owned values where possible.
    /// Column/expression projections retain the scratch allocation for reuse.
    pub(super) fn project_decoded(
        &self,
        row: &mut Vec<Value>,
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<Value>> {
        check_cancel(cancel)?;
        match self {
            Self::Identity { .. } => Ok(std::mem::take(row)),
            Self::Columns { idxs, unique, .. } => {
                if *unique {
                    Ok(idxs.iter().map(|&i| std::mem::take(&mut row[i])).collect())
                } else {
                    Ok(idxs.iter().map(|&i| row[i].clone()).collect())
                }
            }
            Self::Exprs { col_map, exprs, .. } => {
                let ectx = EvalCtx::new(col_map, row).with_cancel(cancel);
                exprs.iter().map(|expr| eval_expr(expr, &ectx)).collect()
            }
        }
    }
}

/// Decode `(key, value)` and project; `scratch` is reused by Columns/Exprs only.
pub(super) fn decode_and_project(
    proj: &StreamProj,
    schema: &TableSchema,
    key: &[u8],
    value: &[u8],
    scratch: &mut Vec<Value>,
    cancel: Option<&CancelToken>,
) -> Result<Vec<Value>> {
    match proj {
        StreamProj::Identity { full_push, ctx } => {
            if let Some(ctx) = ctx {
                ctx.decode_into_with_cancel(key, value, scratch, cancel)?;
                return Ok(std::mem::take(scratch));
            }
            if *full_push {
                if let Some(row) = decode_full_row_push(schema, key, value)? {
                    return Ok(row);
                }
            }
            decode_full_row_with_cancel(schema, key, value, cancel)
        }
        StreamProj::Columns {
            proj_decoder: Some(pd),
            ..
        } => pd.decode(key, value),
        StreamProj::Columns { ctx, .. } | StreamProj::Exprs { ctx, .. } => {
            match ctx {
                Some(c) => c.decode_into_with_cancel(key, value, scratch, cancel)?,
                None => decode_full_row_into_with_cancel(schema, key, value, scratch, cancel)?,
            }
            proj.project_decoded(scratch, cancel)
        }
    }
}

fn build_projection(select_cols: &[SelectColumn], columns: &[ColumnDef]) -> Option<Vec<usize>> {
    let mut out = Vec::new();
    for col in select_cols {
        match col {
            SelectColumn::AllColumns => {
                for (i, _) in columns.iter().enumerate() {
                    out.push(i);
                }
            }
            SelectColumn::AllFromOld | SelectColumn::AllFromNew => return None,
            SelectColumn::Expr { expr, .. } => match expr {
                Expr::Column(name) => {
                    let idx = columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(name))?;
                    out.push(idx);
                }
                Expr::QualifiedColumn { column, .. } => {
                    let idx = columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(column))?;
                    out.push(idx);
                }
                _ => return None,
            },
        }
    }
    Some(out)
}

pub(super) fn build_stream_proj(
    select_cols: &[SelectColumn],
    schema: &TableSchema,
) -> Option<StreamProj> {
    if let Some(idxs) = build_projection(select_cols, &schema.columns) {
        let identity =
            idxs.len() == schema.columns.len() && idxs.iter().enumerate().all(|(i, &p)| i == p);
        if identity {
            return Some(StreamProj::Identity {
                full_push: full_row_push_eligible(schema),
                ctx: schema.has_virtual_columns().then(|| {
                    PartialDecodeCtx::new(schema, &(0..schema.columns.len()).collect::<Vec<_>>())
                }),
            });
        }
        let mut needed = idxs.clone();
        needed.sort_unstable();
        needed.dedup();
        let unique = needed.len() == idxs.len();
        let proj_decoder = unique
            .then(|| ProjectedDecoder::try_new(schema, &idxs))
            .flatten();
        let ctx = proj_decoder
            .is_none()
            .then(|| {
                (needed.len() < schema.columns.len() || schema.has_virtual_columns())
                    .then(|| PartialDecodeCtx::new(schema, &needed))
            })
            .flatten();
        return Some(StreamProj::Columns {
            idxs,
            proj_decoder,
            ctx,
            unique,
        });
    }
    let exprs = build_expr_projection(select_cols)?;
    let mut needed: Vec<usize> = Vec::new();
    for e in &exprs {
        needed.extend(referenced_columns(e, &schema.columns));
    }
    needed.sort_unstable();
    needed.dedup();
    let ctx = (needed.len() < schema.columns.len() || schema.has_virtual_columns())
        .then(|| PartialDecodeCtx::new(schema, &needed));
    Some(StreamProj::Exprs {
        col_map: ColumnMap::new(&schema.columns),
        exprs,
        ctx,
    })
}

fn build_expr_projection(select_cols: &[SelectColumn]) -> Option<Vec<Expr>> {
    let mut out = Vec::with_capacity(select_cols.len());
    for col in select_cols {
        match col {
            SelectColumn::Expr { expr, .. } if is_streamable_scalar(expr) => out.push(expr.clone()),
            _ => return None,
        }
    }
    (!out.is_empty()).then_some(out)
}

fn is_streamable_scalar(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Column(_) | Expr::QualifiedColumn { .. } => true,
        Expr::BinaryOp { left, op, right } => {
            !matches!(
                op,
                BinOp::JsonPathExists
                    | BinOp::JsonPathMatch
                    | BinOp::JsonPathExistsTz
                    | BinOp::JsonPathMatchTz
            ) && is_streamable_scalar(left)
                && is_streamable_scalar(right)
        }
        Expr::UnaryOp { expr, .. } | Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            is_streamable_scalar(expr)
        }
        Expr::Between {
            expr, low, high, ..
        } => is_streamable_scalar(expr) && is_streamable_scalar(low) && is_streamable_scalar(high),
        Expr::Coalesce(args) => args.iter().all(is_streamable_scalar),
        Expr::InList { expr, list, .. } => {
            is_streamable_scalar(expr) && list.iter().all(is_streamable_scalar)
        }
        Expr::IsDistinctFrom { left, right, .. } => {
            is_streamable_scalar(left) && is_streamable_scalar(right)
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
        } => {
            operand.as_ref().is_none_or(|e| is_streamable_scalar(e))
                && conditions
                    .iter()
                    .all(|(c, r)| is_streamable_scalar(c) && is_streamable_scalar(r))
                && else_result.as_ref().is_none_or(|e| is_streamable_scalar(e))
        }
        _ => false,
    }
}

pub(super) fn projection_column_names(
    select_cols: &[SelectColumn],
    columns: &[ColumnDef],
) -> Vec<String> {
    let mut out = Vec::new();
    for col in select_cols {
        match col {
            SelectColumn::AllColumns | SelectColumn::AllFromOld | SelectColumn::AllFromNew => {
                for c in columns {
                    out.push(c.name.clone());
                }
            }
            SelectColumn::Expr { alias: Some(a), .. } => out.push(a.clone()),
            SelectColumn::Expr { expr, alias: None } => out.push(expr_display_name(expr)),
        }
    }
    out
}
