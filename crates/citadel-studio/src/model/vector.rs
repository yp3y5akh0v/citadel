//! Vector projections keep the two source values and a stable key when available.
use crate::theme::Evidence;

/// The two selected vector components in normalized 0..1 display space.
///
/// Screen proximity is not index distance.
#[derive(Clone, Copy)]
pub struct Projected {
    pub x: f32,
    pub y: f32,
    pub evidence: Evidence,
}

/// A vector column, displayed with its qualified `table.column` name.
#[derive(Clone)]
pub struct VectorColumn {
    pub table: String,
    pub column: String,
    pub dim: u32,
    /// How many rows the column holds, against however many were sampled into `points`.
    pub total: u64,
    /// Stable normalized sample shared with the GPU callback, which may outlive a frame.
    pub points: std::sync::Arc<Vec<Projected>>,
    /// Answers "how many are in view" without walking `points` every frame.
    pub index: std::sync::Arc<crate::visible::Index>,
    pub sample: VectorSample,
    pub axes: [u16; 2],
    pub raw: std::sync::Arc<[crate::engine::VectorRow]>,
    pub key_column: Option<String>,
    pub ranges: [Range; 2],
    pub evidence: Vec<Evidence>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum VectorSample {
    Unloaded,
    Loading,
    Ready,
    Failed(crate::engine::StudioError),
}

impl VectorColumn {
    /// The index is derived from the points, so the two cannot be set independently and
    /// fall out of step.
    pub fn new(table: &str, column: &str, dim: u32, total: u64, points: Vec<Projected>) -> Self {
        Self {
            table: table.to_owned(),
            column: column.to_owned(),
            dim,
            total,
            index: std::sync::Arc::new(crate::visible::Index::build(&points)),
            axes: [0, 1],
            raw: Default::default(),
            key_column: None,
            ranges: Default::default(),
            evidence: crate::rail::ALL
                .into_iter()
                .filter(|&e| points.iter().any(|p| p.evidence == e))
                .collect(),
            points: std::sync::Arc::new(points),
            sample: VectorSample::Ready,
        }
    }

    /// A catalog descriptor whose values have not been read from storage.
    pub fn unloaded(table: &str, column: &str, dim: u32, total: u64) -> Self {
        let mut column = Self::new(table, column, dim, total, Vec::new());
        column.sample = VectorSample::Unloaded;
        column
    }

    pub fn begin_loading(&mut self) -> bool {
        if self.sample != VectorSample::Unloaded {
            return false;
        }
        self.sample = VectorSample::Loading;
        true
    }

    pub fn install_sample(&mut self, sample: &crate::engine::VectorFacts) -> bool {
        if self.table != sample.table || self.column != sample.column {
            return false;
        }
        let [x, y] = [0, 1].map(|axis| Range::of(&sample.points, axis));
        let points = sample
            .points
            .iter()
            .map(|row| Projected {
                x: x.normalize(row.xy[0]),
                // Display coordinates increase downwards. Larger Y values go up.
                y: 1. - y.normalize(row.xy[1]),
                evidence: Evidence::NotAttestable,
            })
            .collect();
        *self = Self::new(
            &sample.table,
            &sample.column,
            sample.dim,
            sample.total,
            points,
        );
        self.ranges = [x, y];
        self.axes = sample.axes;
        self.raw = sample.points.clone();
        self.key_column.clone_from(&sample.key_column);
        true
    }

    pub(crate) fn request_axes(&mut self, axes: [u16; 2]) -> bool {
        if matches!(self.sample, VectorSample::Loading)
            || (axes == self.axes && !matches!(self.sample, VectorSample::Failed(_)))
            || axes[0] == axes[1]
            || axes.iter().any(|&a| u32::from(a) >= self.dim)
        {
            return false;
        }
        *self = Self::unloaded(&self.table, &self.column, self.dim, self.total);
        self.axes = axes;
        true
    }

    /// Use the actual key read with this point. The graph is a two-component
    /// view, while the engine computes cosine distance in the full vector space.
    pub fn neighbours(&self, point: usize) -> Option<String> {
        use crate::engine::ident;
        let id = self.raw.get(point)?.key?;
        let key = ident(self.key_column.as_ref()?);
        let field = ident(&self.column);
        let table = ident(&self.table);
        Some(format!("SELECT {key} AS neighbor_key,\n       {field} <=> (SELECT {field} FROM {table} WHERE {key} = {id}) AS cosine_distance\nFROM {table}\nWHERE {key} <> {id} AND {field} IS NOT NULL\nORDER BY cosine_distance, neighbor_key\nLIMIT 20;"))
    }

    pub fn fail_sample(&mut self, error: crate::engine::StudioError) {
        self.sample = VectorSample::Failed(error);
    }

    pub fn qualified(&self) -> String {
        // Keep the document key unambiguous even for delimited SQL identifiers.
        fn component(name: &str) -> std::borrow::Cow<'_, str> {
            if name.contains(['.', '"']) {
                format!("\"{}\"", name.replace('"', "\"\"")).into()
            } else {
                name.into()
            }
        }
        format!("{}.{}", component(&self.table), component(&self.column))
    }

    pub fn sampled(&self) -> bool {
        self.sample == VectorSample::Ready && self.points.len() as u64 != self.total
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Range {
    pub low: f32,
    pub high: f32,
    pub bins: [u32; 28],
}

impl Range {
    fn of(rows: &[crate::engine::VectorRow], axis: usize) -> Self {
        let Some(first) = rows.first() else {
            return Self::default();
        };
        let mut range = Self {
            low: first.xy[axis],
            high: first.xy[axis],
            ..Self::default()
        };
        for row in rows {
            range.low = range.low.min(row.xy[axis]);
            range.high = range.high.max(row.xy[axis]);
        }
        for row in rows {
            let slot = range.bin(row.xy[axis]);
            range.bins[slot] += 1;
        }
        range
    }

    pub(crate) fn bin(&self, v: f32) -> usize {
        ((self.normalize(v) * self.bins.len() as f32) as usize).min(self.bins.len() - 1)
    }

    fn normalize(&self, v: f32) -> f32 {
        // Subtract in f64 so opposite f32 extrema cannot overflow.
        if self.high == self.low {
            return 0.5;
        }
        let lo = f64::from(self.low);
        ((f64::from(v) - lo) / (f64::from(self.high) - lo)) as f32
    }

    pub fn value(&self, t: f32) -> f64 {
        let lo = f64::from(self.low);
        lo + (f64::from(self.high) - lo) * f64::from(t)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn finite_extremes_and_tiny_spans_remain_distinguishable() {
        for (lo, hi) in [
            (-f32::MAX, f32::MAX),
            (0., f32::from_bits(1)),
            (0., 1.0e-25),
        ] {
            let range = Range {
                low: lo,
                high: hi,
                ..Default::default()
            };
            assert_eq!(range.normalize(lo), 0.);
            assert_eq!(range.normalize(hi), 1.);
        }
        assert_eq!(Range::default().normalize(0.), 0.5);
    }
}
