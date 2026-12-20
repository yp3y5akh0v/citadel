//! A density cell counts projected sample centres, independent of point radius.
//! Keep the grid in logical units so monitor scale never changes a count.
use crate::model::{Projected, VectorColumn};
use crate::state::Camera;
use crate::theme::{Evidence, Palette};
use egui::{vec2, Color32, Painter, Pos2, Rect, Vec2};

pub(crate) const LEVELS: usize = 6;

/// Six powers-of-two bands. The first nonempty cell is visible on both themes.
pub(crate) fn ramp(p: &Palette) -> [Color32; LEVELS] {
    let rgb = if p.is_light() {
        [
            [183, 218, 229],
            [113, 190, 198],
            [48, 159, 160],
            [18, 126, 114],
            [8, 87, 80],
            [2, 57, 53],
        ]
    } else {
        [
            [36, 82, 102],
            [39, 118, 131],
            [42, 160, 153],
            [69, 204, 164],
            [155, 234, 166],
            [249, 241, 153],
        ]
    };
    rgb.map(|[r, g, b]| Color32::from_rgb(r, g, b))
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Grid {
    pub size: [u32; 2],
    pub scale: Vec2,
    plot: Rect,
    camera: Camera,
}

impl Grid {
    pub fn new(plot: Rect, camera: Camera) -> Self {
        // Cap storage even for unusually large offscreen render targets.
        let cells = |span: f32| (span / 16.).round().clamp(1., 512.) as u32;
        let size = [cells(plot.width()), cells(plot.height())];
        let (lo, hi) = camera.bounds();
        let scale = vec2(size[0] as f32, size[1] as f32) / (hi - lo);
        Self {
            size,
            scale,
            plot,
            camera,
        }
    }

    fn dimensions(self) -> Vec2 {
        vec2(self.size[0] as f32, self.size[1] as f32)
    }

    fn cell(self, scaled: Vec2) -> [u32; 2] {
        [
            (scaled.x as u32).min(self.size[0] - 1),
            (scaled.y as u32).min(self.size[1] - 1),
        ]
    }

    fn bin(self, p: &Projected) -> Option<[u32; 2]> {
        let xy = vec2(p.x, p.y);
        if !self.camera.contains(xy) {
            return None;
        }
        let (lo, _) = self.camera.bounds();
        Some(self.cell((xy - lo) * self.scale))
    }

    pub fn at(self, pos: Pos2) -> Option<[u32; 2]> {
        self.plot
            .contains(pos)
            .then(|| self.cell((pos - self.plot.min) / self.plot.size() * self.dimensions()))
    }

    pub fn rect(self, [x, y]: [u32; 2]) -> Rect {
        let size = self.plot.size() / self.dimensions();
        Rect::from_min_size(self.plot.min + vec2(x as f32, y as f32) * size, size)
    }

    /// Query only the spatial index cells intersecting the hovered tile. Pad the
    /// coarse query for rounding at boundaries, then use the exact bin mapping.
    pub fn members(
        self,
        column: &VectorColumn,
        cell: [u32; 2],
    ) -> impl Iterator<Item = usize> + '_ {
        let (lo, _) = self.camera.bounds();
        let offset = vec2(cell[0] as f32, cell[1] as f32);
        let pad = Vec2::splat(f32::EPSILON * 4.);
        column
            .index
            .candidates(
                lo + offset / self.scale - pad,
                lo + (offset + Vec2::splat(1.)) / self.scale + pad,
            )
            .filter(move |&i| self.bin(&column.points[i]) == Some(cell))
    }

    pub fn paint_cpu(self, painter: &Painter, points: &[Projected], p: &Palette) {
        let [nx, ny] = self.size;
        let mut bins = vec![Bin::default(); (nx * ny) as usize];
        for point in points {
            if let Some([x, y]) = self.bin(point) {
                let bin = &mut bins[(y * nx + x) as usize];
                bin.count += 1;
                bin.flags |= 1 << super::params::class_of(point.evidence);
            }
        }
        let palette = ramp(p);
        for (i, b) in bins.into_iter().enumerate().filter(|(_, b)| b.count > 0) {
            let tile = self.rect([i as u32 % nx, i as u32 / nx]);
            let colour = match b.warning() {
                Some(e) => super::params::ink(e, p),
                None => palette[(b.count.ilog2() as usize).min(LEVELS - 1)],
            };
            painter.rect_filled(tile.shrink(0.6), 2., colour);
        }
    }
}

#[derive(Default, Clone, Copy)]
struct Bin {
    count: u32,
    flags: u32,
}
impl Bin {
    fn warning(self) -> Option<Evidence> {
        [Evidence::Tampered, Evidence::Missing, Evidence::Erased]
            .into_iter()
            .find(|&e| self.flags & (1 << super::params::class_of(e)) != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn extrema_and_adjacent_floats_belong_to_exactly_one_tile() {
        let grid = Grid::new(
            Rect::from_min_size(egui::pos2(37., 81.), vec2(32., 32.)),
            Camera {
                zoom: 2.,
                ..Default::default()
            },
        );
        let axis = [
            0.25f32.next_down(),
            0.25,
            0.5f32.next_down(),
            0.5,
            0.5f32.next_up(),
            0.75,
            0.75f32.next_up(),
        ];
        let mut points = Vec::new();
        for y in axis {
            for x in axis {
                points.push(Projected {
                    x,
                    y,
                    evidence: Evidence::NotAttestable,
                })
            }
        }
        let column = VectorColumn::new("t", "v", 2, points.len() as u64, points);
        let mut all = vec![0; column.points.len()];
        for x in 0..2 {
            for y in 0..2 {
                let cell = [x, y];
                assert_eq!(grid.at(grid.rect(cell).center()), Some(cell));
                for index in grid.members(&column, cell) {
                    let point = &column.points[index];
                    assert_eq!(cell, [u32::from(point.x >= 0.5), u32::from(point.y >= 0.5)]);
                    all[index] += 1;
                }
            }
        }
        assert_eq!(grid.at(grid.plot.max), Some([1, 1]));
        for (point, count) in column.points.iter().zip(all) {
            assert_eq!(
                count,
                u32::from(grid.camera.contains(vec2(point.x, point.y)))
            );
        }
    }
}
