//! In-memory ANN index wrapping the PRISM engine.

use crate::prism::{Filter, Metric, PointStore, PrismConfig, PrismError, PrismIndex};
use std::collections::BinaryHeap;
use zeroize::Zeroize;

type AnnBuildRow = (u64, Vec<f32>, Vec<u32>);

/// Source plaintext; scrubbed on every exit, including error early returns.
struct SensitiveAnnRows(Vec<AnnBuildRow>);

impl Drop for SensitiveAnnRows {
    fn drop(&mut self) {
        for (_, embedding, _) in &mut self.0 {
            embedding.zeroize();
        }
    }
}

/// Multiplier for the default approximate-search beam width.
pub const OVER_FETCH: usize = 4;

/// Post-snapshot tail past this many rows rebuilds instead of brute-force merging.
pub const REBUILD_TAIL_MAX: usize = 2048;

#[derive(Debug, thiserror::Error)]
pub enum AnnError {
    #[error("ANN build requires at least one row")]
    EmptyInput,
    #[error("ANN build vector dim mismatch: expected {expected}, got {got} for row_id {row_id}")]
    DimMismatch {
        expected: u16,
        got: usize,
        row_id: u64,
    },
    #[error(
        "ANN build attribute arity mismatch: expected {expected}, got {got} for row_id {row_id}"
    )]
    AttrArityMismatch {
        expected: usize,
        got: usize,
        row_id: u64,
    },
    #[error("ANN build contains duplicate row_id {0}")]
    DuplicateRowId(u64),
    #[error("PRISM rejected the index: {0}")]
    Prism(#[from] PrismError),
}

// binary_rerank=0: the Hamming pre-filter kills recall on continuous vectors.
// sigma_high low: stay in the fast HIGH search regime.
fn prism_config(metric: Metric) -> PrismConfig {
    PrismConfig {
        metric,
        binary_rerank: 0,
        sigma_high: 0.001,
        ..PrismConfig::default()
    }
}

/// In-memory ANN index over a `(row_id, vector)` snapshot.
pub struct AnnIndex {
    prism: PrismIndex,
    /// PRISM internal id -> external row_id.
    id_map: Vec<u64>,
    /// Highest row_id in the snapshot.
    pub snapshot_max: u64,
    pub metric: Metric,
    pub dim: u16,
}

impl std::fmt::Debug for AnnIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnnIndex")
            .field("snapshot_max", &self.snapshot_max)
            .field("metric", &self.metric)
            .field("dim", &self.dim)
            .field("indexed_len", &self.id_map.len())
            .finish()
    }
}

impl AnnIndex {
    /// Build an unfiltered index from `(row_id, vector)` pairs.
    pub fn build(rows: Vec<(u64, Vec<f32>)>, metric: Metric, dim: u16) -> Result<Self, AnnError> {
        let with_attrs = rows
            .into_iter()
            .map(|(id, v)| (id, v, Vec::new()))
            .collect();
        Self::build_with_attrs(with_attrs, 0, metric, dim)
    }

    /// Build a filtered index from `(row_id, vector, attr_codes)` triples. Each
    /// attribute is a PRISM dimension; distinct tuples form the searchable cells.
    pub fn build_with_attrs(
        rows: Vec<AnnBuildRow>,
        num_attrs: usize,
        metric: Metric,
        dim: u16,
    ) -> Result<Self, AnnError> {
        let mut rows = SensitiveAnnRows(rows);
        if rows.0.is_empty() {
            return Err(AnnError::EmptyInput);
        }
        for (rid, v, a) in &rows.0 {
            if v.len() != dim as usize {
                return Err(AnnError::DimMismatch {
                    expected: dim,
                    got: v.len(),
                    row_id: *rid,
                });
            }
            if a.len() != num_attrs {
                return Err(AnnError::AttrArityMismatch {
                    expected: num_attrs,
                    got: a.len(),
                    row_id: *rid,
                });
            }
        }

        rows.0.sort_unstable_by_key(|(id, _, _)| *id);
        if let Some(duplicate) = rows.0.windows(2).find(|pair| pair[0].0 == pair[1].0) {
            return Err(AnnError::DuplicateRowId(duplicate[0].0));
        }
        let snapshot_max = rows.0.last().map(|(id, _, _)| *id).unwrap_or(0);

        let n = rows.0.len();
        let mut flat: Vec<f32> = Vec::with_capacity(n * dim as usize);
        let mut row_ids: Vec<u64> = Vec::with_capacity(n);
        // PRISM needs >=1 attribute dim; an all-zero column = one cell.
        let attr_dims = num_attrs.max(1);
        let mut attr_cols: Vec<Vec<u32>> = vec![Vec::with_capacity(n); attr_dims];
        for (rid, v, a) in &mut rows.0 {
            flat.extend_from_slice(v);
            v.zeroize();
            row_ids.push(*rid);
            if num_attrs == 0 {
                attr_cols[0].push(0);
            } else {
                for (j, &code) in a.iter().enumerate() {
                    attr_cols[j].push(code);
                }
            }
        }

        let store = PointStore::from_parts(flat, dim as usize, attr_cols)?;
        let prism = PrismIndex::build(store, prism_config(metric))?;

        // PRISM reorders points by cell; remap to external row_ids.
        let id_map: Vec<u64> = prism
            .original_ids()
            .iter()
            .map(|&old| row_ids[old as usize])
            .collect();

        Ok(Self {
            prism,
            id_map,
            snapshot_max,
            metric,
            dim,
        })
    }

    /// Reassemble from persisted parts (the ANN segment decode path). The
    /// caller is responsible for `prism.store.vectors` being in PRISM-internal
    /// (cell-reordered) order - see `segment::SegmentParts::into_index`.
    pub(crate) fn from_parts(
        prism: PrismIndex,
        id_map: Vec<u64>,
        snapshot_max: u64,
        metric: Metric,
        dim: u16,
    ) -> Self {
        Self {
            prism,
            id_map,
            snapshot_max,
            metric,
            dim,
        }
    }

    pub fn prism(&self) -> &PrismIndex {
        &self.prism
    }

    /// PRISM internal id -> external row_id.
    pub fn id_map(&self) -> &[u64] {
        &self.id_map
    }

    /// The PRISM configuration this index family builds with - part of the
    /// persisted segment's binding (a config change invalidates segments).
    pub fn active_config(metric: Metric) -> PrismConfig {
        prism_config(metric)
    }

    /// Top-k search returning `(row_id, distance)` ascending, at the default ef.
    pub fn search(&self, query: &[f32], k: usize) -> Result<Vec<(u64, f32)>, PrismError> {
        self.search_filtered_default_ef(query, k, &Filter::none())
    }

    /// Unfiltered search with an explicit beam width `ef`.
    pub fn search_with_ef(
        &self,
        query: &[f32],
        k: usize,
        ef: usize,
    ) -> Result<Vec<(u64, f32)>, PrismError> {
        self.search_filtered(query, k, ef, &Filter::none())
    }

    /// Filtered search at the default ef.
    pub fn search_filtered_default_ef(
        &self,
        query: &[f32],
        k: usize,
        filter: &Filter,
    ) -> Result<Vec<(u64, f32)>, PrismError> {
        let ef = k
            .saturating_mul(OVER_FETCH)
            .max(self.prism.config().beam_width);
        self.search_filtered(query, k, ef, filter)
    }

    /// Filtered search; `filter` dims index the `build_with_attrs` attributes
    /// (`Filter::none()` matches all).
    ///
    /// Distances use the same units as the SQL operators (`<->` = true L2,
    /// `<#>` = -dot, `<=>` = 1-cos), so callers may mix them with exact-ranked
    /// scores. PRISM reports squared L2 internally; converted here.
    pub fn search_filtered(
        &self,
        query: &[f32],
        k: usize,
        ef: usize,
        filter: &Filter,
    ) -> Result<Vec<(u64, f32)>, PrismError> {
        let sqrt_l2 = self.metric == Metric::L2;
        let outcome = self.prism.search(query, filter, k, ef)?;
        let hits = outcome.results;
        let store = self.prism.store();
        if sqrt_l2
            && hits
                .iter()
                .any(|r| r.dist < f32::MIN_POSITIVE && store.vector(r.id) != Some(query))
        {
            // A nonzero L2 distance can underflow when squared in f32. At a
            // tiny cutoff, an eligible row outside the returned set may win.
            if hits.last().is_some_and(|r| r.dist < f32::MIN_POSITIVE)
                && hits.len() < outcome.diagnostics.plan.matching_points
            {
                let eligible = (0..store.len() as u32).filter(|&id| filter.matches(store, id));
                return Ok(self.precise_l2(query, k, eligible));
            }
            return Ok(self.precise_l2(query, k, hits.iter().map(|r| r.id)));
        }
        Ok(hits
            .into_iter()
            .map(|r| {
                let dist = if sqrt_l2 { r.dist.sqrt() } else { r.dist };
                (self.id_map[r.id as usize], dist)
            })
            .collect())
    }

    fn precise_l2(
        &self,
        query: &[f32],
        k: usize,
        ids: impl Iterator<Item = u32>,
    ) -> Vec<(u64, f32)> {
        let store = self.prism.store();
        let mut best = BinaryHeap::new();
        for id in ids {
            let row = store.vector(id).expect("internal id belongs to the index");
            let squared: f64 = query
                .iter()
                .zip(row)
                .map(|(&x, &y)| {
                    let diff = f64::from(x) - f64::from(y);
                    diff * diff
                })
                .sum();
            // Nonnegative f32 bit patterns sort numerically. Break ties by
            // internal ID, as PRISM does for the ordinary search.
            let key = ((squared.sqrt() as f32).to_bits(), id);
            if best.len() < k {
                best.push(key);
            } else if let Some(mut worst) = best.peek_mut() {
                if key < *worst {
                    *worst = key;
                }
            }
        }
        best.into_sorted_vec()
            .into_iter()
            .map(|(bits, id)| (self.id_map[id as usize], f32::from_bits(bits)))
            .collect()
    }

    /// Number of indexed rows.
    pub fn indexed_len(&self) -> usize {
        self.id_map.len()
    }

    /// Estimate tail growth from the high-water mark for dense row ids.
    pub fn tail_is_stale(&self, live_max: u64) -> bool {
        self.tail_len_is_stale(live_max.saturating_sub(self.snapshot_max))
    }

    /// Sparse or shared id spaces must count actual rows beyond the snapshot.
    pub fn tail_len_is_stale(&self, rows: u64) -> bool {
        rows > REBUILD_TAIL_MAX as u64 || rows > (self.indexed_len() / 4) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_rejects_wrong_dimensions_at_any_limit() {
        let index = AnnIndex::build(vec![(9, vec![1.0, 2.0])], Metric::L2, 2).unwrap();
        let filter = Filter::eq(0, 0);
        for k in [0, 1] {
            for result in [
                index.search(&[1.0], k),
                index.search_with_ef(&[1.0], k, 1),
                index.search_filtered_default_ef(&[1.0], k, &filter),
                index.search_filtered(&[1.0], k, 1, &filter),
            ] {
                assert!(matches!(result, Err(PrismError::InvalidInput(_))));
            }
        }
    }

    #[test]
    fn search_limits_larger_than_the_index_return_all_eligible_rows() {
        let index = AnnIndex::build_with_attrs(
            vec![
                (90, vec![3.0], vec![0]),
                (17, vec![1.0], vec![1]),
                (40, vec![2.0], vec![0]),
            ],
            1,
            Metric::L2,
            1,
        )
        .unwrap();
        let filter = Filter::eq(0, 0);
        let all = [(17, 1.0), (40, 2.0), (90, 3.0)];
        let filtered = [(40, 2.0), (90, 3.0)];
        for k in [0, 1, 3, 4, usize::MAX] {
            for hits in [
                index.search(&[0.0], k),
                index.search_with_ef(&[0.0], k, usize::MAX),
            ] {
                assert_eq!(hits.unwrap(), &all[..k.min(all.len())]);
            }
            for hits in [
                index.search_filtered_default_ef(&[0.0], k, &filter),
                index.search_filtered(&[0.0], k, usize::MAX, &filter),
            ] {
                assert_eq!(hits.unwrap(), &filtered[..k.min(filtered.len())]);
            }
        }
    }

    #[test]
    fn tiny_l2_distances_select_the_right_rows_before_and_after_reopen() {
        let index = AnnIndex::build_with_attrs(
            vec![
                (1, vec![3e-30], vec![0]),
                (2, vec![1e-30], vec![0]),
                (3, vec![2e-30], vec![0]),
                (4, vec![0.0], vec![1]),
            ],
            1,
            Metric::L2,
            1,
        )
        .unwrap();
        let reopened = crate::segment::decode(&crate::segment::encode(&index))
            .unwrap()
            .into_index_embedded()
            .unwrap();
        let filter = Filter::new(vec![(0, vec![0])]);
        let truth = [(2, 1e-30), (3, 2e-30), (1, 3e-30)];
        for snapshot in [&index, &reopened] {
            for k in 1..=3 {
                assert_eq!(
                    snapshot.search_filtered(&[0.0], k, k, &filter).unwrap(),
                    &truth[..k]
                );
            }
            assert_eq!(snapshot.search(&[0.0], 1).unwrap(), [(4, 0.0)]);
        }
    }

    fn synth_rows(n: usize, dim: u16) -> Vec<(u64, Vec<f32>)> {
        (0..n)
            .map(|i| {
                let row_id = (i as u64) + 1;
                let v: Vec<f32> = (0..dim).map(|d| (i as f32 + d as f32) * 0.01).collect();
                (row_id, v)
            })
            .collect()
    }

    #[test]
    fn build_empty_input_errors() {
        let err = AnnIndex::build(Vec::new(), Metric::L2, 4).unwrap_err();
        assert!(matches!(err, AnnError::EmptyInput));
    }

    #[test]
    fn build_dim_mismatch_errors() {
        let rows = vec![(1u64, vec![1.0, 2.0])];
        let err = AnnIndex::build(rows, Metric::L2, 4).unwrap_err();
        assert!(matches!(
            err,
            AnnError::DimMismatch {
                expected: 4,
                got: 2,
                row_id: 1
            }
        ));
    }

    #[test]
    fn build_rejects_duplicate_external_row_ids() {
        let error = AnnIndex::build(
            vec![
                (7, vec![1.0, 2.0]),
                (8, vec![3.0, 4.0]),
                (7, vec![5.0, 6.0]),
            ],
            Metric::L2,
            2,
        )
        .unwrap_err();
        assert!(matches!(error, AnnError::DuplicateRowId(7)));
    }

    #[test]
    fn build_single_row_succeeds() {
        let rows = vec![(7u64, vec![0.1, 0.2, 0.3, 0.4])];
        let idx = AnnIndex::build(rows, Metric::L2, 4).unwrap();
        assert_eq!(idx.indexed_len(), 1);
        assert_eq!(idx.snapshot_max, 7);
    }

    #[test]
    fn build_small_n_succeeds() {
        let rows = synth_rows(5, 8);
        let idx = AnnIndex::build(rows, Metric::L2, 8).unwrap();
        assert_eq!(idx.indexed_len(), 5);
    }

    #[test]
    fn build_large_n_succeeds() {
        let rows = synth_rows(500, 16);
        let idx = AnnIndex::build(rows, Metric::L2, 16).unwrap();
        assert_eq!(idx.indexed_len(), 500);
    }

    #[test]
    fn search_returns_row_ids_not_internal_ids() {
        let n = 200;
        let rows = synth_rows(n, 8);
        let idx = AnnIndex::build(rows, Metric::L2, 8).unwrap();
        let hits = idx.search(&[0.5; 8], 5).expect("search");
        assert!(!hits.is_empty());
        for (rid, _d) in &hits {
            assert!(*rid >= 1 && *rid <= n as u64);
        }
    }

    #[test]
    fn snapshot_max_tracks_highest_row_id() {
        let rows = vec![
            (5u64, vec![1.0, 0.0]),
            (10u64, vec![0.0, 1.0]),
            (3u64, vec![1.0, 1.0]),
        ];
        let idx = AnnIndex::build(rows, Metric::L2, 2).unwrap();
        assert_eq!(idx.snapshot_max, 10);
    }

    #[test]
    fn sparse_tail_growth_uses_the_full_row_id_width() {
        let index = AnnIndex::build(vec![(7, vec![1.0])], Metric::L2, 1).unwrap();
        assert!(!index.tail_is_stale(7));
        assert!(index.tail_is_stale(7 + (1u64 << 32)));
    }

    #[test]
    fn cosine_metric_propagates_to_prism() {
        let rows = synth_rows(50, 16);
        let idx = AnnIndex::build(rows, Metric::Cosine, 16).unwrap();
        assert_eq!(idx.metric, Metric::Cosine);
        assert_eq!(idx.prism.config().metric, Metric::Cosine);
    }

    #[test]
    fn inner_metric_propagates_to_prism() {
        let rows = synth_rows(50, 16);
        let idx = AnnIndex::build(rows, Metric::InnerProduct, 16).unwrap();
        assert_eq!(idx.metric, Metric::InnerProduct);
        assert_eq!(idx.prism.config().metric, Metric::InnerProduct);
    }

    /// attr 0 = i % 2; row_id = i + 1.
    fn attr_rows(n: u64, dim: u16) -> Vec<(u64, Vec<f32>, Vec<u32>)> {
        (0..n)
            .map(|i| {
                let v: Vec<f32> = (0..dim).map(|d| (i as f32 + d as f32) * 0.01).collect();
                (i + 1, v, vec![(i % 2) as u32])
            })
            .collect()
    }

    #[test]
    fn build_with_attrs_filters_by_attribute() {
        let idx = AnnIndex::build_with_attrs(attr_rows(100, 8), 1, Metric::L2, 8).unwrap();
        let hits = idx
            .search_filtered(&[0.5; 8], 10, 200, &Filter::eq(0, 1))
            .expect("search");
        assert!(!hits.is_empty());
        assert!(hits.len() <= 10);
        for (rid, _) in &hits {
            // category 1 == odd i == even row_id.
            assert_eq!(rid % 2, 0, "row {rid} is not category 1");
        }
    }

    #[test]
    fn build_with_attrs_unfiltered_spans_all_cells() {
        let idx = AnnIndex::build_with_attrs(attr_rows(100, 8), 1, Metric::L2, 8).unwrap();
        let hits = idx.search_with_ef(&[0.5; 8], 10, 200).expect("search");
        assert_eq!(hits.len(), 10);
        for (rid, _) in &hits {
            assert!(*rid >= 1 && *rid <= 100);
        }
    }

    #[test]
    fn build_with_attrs_two_dims_conjunctive_filter() {
        let n = 180u64;
        let dim = 8u16;
        let rows: Vec<(u64, Vec<f32>, Vec<u32>)> = (0..n)
            .map(|i| {
                let v: Vec<f32> = (0..dim).map(|d| (i as f32 + d as f32) * 0.01).collect();
                (i + 1, v, vec![(i % 2) as u32, (i % 3) as u32])
            })
            .collect();
        let idx = AnnIndex::build_with_attrs(rows, 2, Metric::L2, dim).unwrap();
        let filter = Filter::new(vec![(0, vec![1]), (1, vec![2])]);
        let hits = idx
            .search_filtered(&[0.5; 8], 10, 200, &filter)
            .expect("search");
        assert!(!hits.is_empty());
        for (rid, _) in &hits {
            let i = rid - 1;
            assert_eq!(i % 2, 1, "row {rid} fails attr0 = 1");
            assert_eq!(i % 3, 2, "row {rid} fails attr1 = 2");
        }
    }

    #[test]
    fn build_with_attrs_arity_mismatch_errors() {
        let rows = vec![(1u64, vec![0.0; 4], vec![0u32])];
        let err = AnnIndex::build_with_attrs(rows, 2, Metric::L2, 4).unwrap_err();
        assert!(matches!(
            err,
            AnnError::AttrArityMismatch {
                expected: 2,
                got: 1,
                row_id: 1
            }
        ));
    }

    #[test]
    fn build_delegates_to_attrs_path() {
        let idx = AnnIndex::build(synth_rows(50, 8), Metric::L2, 8).unwrap();
        assert_eq!(idx.indexed_len(), 50);
        let hits = idx.search(&[0.3; 8], 5).expect("search");
        assert!(!hits.is_empty());
    }
}
