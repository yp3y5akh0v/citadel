//! The vector cloud, rendered by a GPU compute pass or a bounded CPU fallback.
//!
//! A compute pass rasterises bounded radial splats into weighted per-pixel coverage; a
//! fullscreen pass colour-maps the result. Atomic coverage and evidence bits keep overlap
//! deterministic instead of depending on draw order.

pub(crate) mod density;
mod device;
mod params;

use crate::model::Projected;
use crate::state::State;
use device::Resources;
use eframe::egui_wgpu::{self, wgpu, RenderState};
use egui::{Painter, Rect};
use params::Uniforms;
use std::sync::Arc;

/// Bound to the device of this window. Another window may have no compute
/// pipeline or smaller limits. Default is the portable fallback.
#[derive(Clone, Copy, Default, Debug)]
pub struct Renderer {
    max_binding: u64,
    max_groups: u32,
}

impl Renderer {
    pub fn backend(self) -> crate::gpu::VectorRendering {
        if self.max_groups == 0 {
            crate::gpu::VectorRendering::Cpu
        } else {
            crate::gpu::VectorRendering::Compute
        }
    }

    fn accepts(self, bins: (u32, u32), count: usize) -> bool {
        // Even if all points coincide, each contributes at most 256 units.
        const LIMIT: usize = ((1 << (32 - params::CLASSES)) - 1) / 256;
        if count == 0
            || count > LIMIT
            || count.div_ceil(device::WORKGROUP as usize) > self.max_groups as usize
        {
            return false;
        }
        let bytes = u64::from(bins.0)
            .saturating_mul(u64::from(bins.1))
            .saturating_mul(device::BIN_BYTES);
        // Resource growth rounds up. Checking the unrounded size alone can
        // put an otherwise legal canvas over the device's binding limit.
        bytes
            .max(device::point_bytes(count))
            .checked_next_power_of_two()
            .is_some_and(|n| n <= self.max_binding)
    }
}

/// Installs pipelines through the shared application/test wiring path.
pub fn install(render_state: &RenderState) -> Renderer {
    let rendering = crate::gpu::vector_rendering(&render_state.adapter, &render_state.device);
    if rendering == crate::gpu::VectorRendering::Compute {
        render_state
            .renderer
            .write()
            .callback_resources
            .insert(Resources::new(render_state));
        let limits = render_state.device.limits();
        Renderer {
            max_binding: limits
                .max_storage_buffer_binding_size
                .min(limits.max_buffer_size),
            max_groups: limits.max_compute_workgroups_per_dimension,
        }
    } else {
        Renderer::default()
    }
}

/// Queues every sampled point for GPU rendering.
pub fn paint(
    painter: &Painter,
    canvas: Rect,
    plot: Rect,
    state: &State,
    points: &Arc<Vec<Projected>>,
) {
    if points.is_empty() {
        return;
    }
    let density = state
        .vector_density
        .then(|| density::Grid::new(plot, state.camera));
    let mut uniforms = Uniforms::new(
        canvas,
        plot,
        painter.ctx().pixels_per_point(),
        state.camera,
        &state.palette,
        points.len() as u32,
    );
    if let Some(grid) = density {
        uniforms.set_density(grid, &state.palette);
    }
    if !state.vector_renderer.accepts(uniforms.bins(), points.len()) {
        if let Some(grid) = density {
            grid.paint_cpu(painter, points, &state.palette);
        } else {
            paint_cpu(painter, canvas, plot, state, points);
        }
        return;
    }
    painter.add(egui_wgpu::Callback::new_paint_callback(
        canvas,
        Cloud {
            points: Arc::clone(points),
            uniforms,
        },
    ));
}

/// CPU fallback for adapters that can present the egui surface but cannot run the cloud
/// compute pass. Draw best evidence first so a worse overlapping state remains visible.
fn paint_cpu(painter: &Painter, canvas: Rect, plot: Rect, state: &State, points: &[Projected]) {
    let pixels_per_point = state.ppp.max(f32::EPSILON);
    let physical = [
        (canvas.width() * pixels_per_point).max(1.0),
        (canvas.height() * pixels_per_point).max(1.0),
    ];
    let radius = params::splat_radius(physical, pixels_per_point, points.len() as u32) as f32
        / pixels_per_point;
    let painter = painter.with_clip_rect(canvas);
    for evidence in CPU_EVIDENCE_ORDER {
        let colour = params::ink(evidence, &state.palette).gamma_multiply(0.765);
        for point in points.iter().filter(|point| point.evidence == evidence) {
            let xy = egui::vec2(point.x, point.y);
            if state.camera.contains(xy) {
                let position = state.camera.to_screen(plot, xy);
                painter.circle_filled(position, radius, colour);
            }
        }
    }
}

const CPU_EVIDENCE_ORDER: [crate::theme::Evidence; 6] = [
    crate::theme::Evidence::Verified,
    crate::theme::Evidence::NotAttestable,
    crate::theme::Evidence::Unverified,
    crate::theme::Evidence::Erased,
    crate::theme::Evidence::Missing,
    crate::theme::Evidence::Tampered,
];

/// One frame's parameters. The callback may outlive the frame that queued it.
struct Cloud {
    points: Arc<Vec<Projected>>,
    uniforms: Uniforms,
}

impl egui_wgpu::CallbackTrait for Cloud {
    fn prepare(
        &self,
        device: &wgpu::Device,
        queue: &wgpu::Queue,
        _screen: &egui_wgpu::ScreenDescriptor,
        encoder: &mut wgpu::CommandEncoder,
        resources: &mut egui_wgpu::CallbackResources,
    ) -> Vec<wgpu::CommandBuffer> {
        let res = resources
            .get_mut::<Resources>()
            .expect("cloud::install did not run: the canvas has no pipeline to draw with");

        let Some(bins) = res.upload(device, queue, &self.points, &self.uniforms) else {
            // Hover, focus and selection are painted above the retained cloud.
            return Vec::new();
        };

        // Weighted coverage accumulates unless the used bins are cleared each frame.
        res.clear_bins(encoder, bins);
        {
            let mut pass = encoder.begin_compute_pass(&wgpu::ComputePassDescriptor {
                label: Some("cloud bin"),
                timestamp_writes: None,
            });
            pass.set_pipeline(&res.compute);
            pass.set_bind_group(0, res.bind(), &[]);
            let groups = self.points.len().div_ceil(device::WORKGROUP as usize);
            pass.dispatch_workgroups(groups as u32, 1, 1);
        }
        Vec::new()
    }

    fn paint(
        &self,
        _info: egui::PaintCallbackInfo,
        pass: &mut wgpu::RenderPass<'static>,
        resources: &egui_wgpu::CallbackResources,
    ) {
        let res = resources
            .get::<Resources>()
            .expect("cloud::install did not run: the canvas has no pipeline to draw with");
        pass.set_pipeline(&res.render);
        pass.set_bind_group(0, res.bind(), &[]);
        // The shader builds one clip-covering triangle and indexes bins by fragment position.
        pass.draw(0..3, 0..1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_coverage_cannot_carry_into_an_evidence_bit() {
        let gpu = Renderer {
            max_binding: 128 << 20,
            max_groups: 65535,
        };
        assert!(gpu.accepts((3840, 2160), 20000));
        assert_eq!(device::BIN_BYTES, 4);
        assert!(gpu.accepts((1, 1), 262143));
        assert!(!gpu.accepts((1, 1), 262144));
        assert!(!gpu.accepts((u32::MAX, u32::MAX), 1));
        let small = Renderer {
            max_binding: 24 << 20,
            max_groups: 1,
        };
        assert!(small.accepts((2048, 2048), 256));
        assert!(!small.accepts((2049, 2048), 256));
        assert!(!small.accepts((64, 64), 257));
        assert!(!Renderer::default().accepts((1, 1), 1));
    }

    #[test]
    fn cpu_overlap_paints_the_worst_evidence_last() {
        assert_eq!(CPU_EVIDENCE_ORDER[0], crate::theme::Evidence::Verified);
        assert_eq!(
            *CPU_EVIDENCE_ORDER.last().unwrap(),
            crate::theme::Evidence::Tampered
        );
        let mut sorted = CPU_EVIDENCE_ORDER;
        sorted.sort_by_key(|evidence| params::class_of(*evidence));
        assert_eq!(sorted.len(), crate::rail::ALL.len());
        assert!(crate::rail::ALL
            .into_iter()
            .all(|evidence| CPU_EVIDENCE_ORDER.contains(&evidence)));
    }

    #[test]
    fn cpu_and_compute_use_the_same_display_scale_radius() {
        let physical = [2_000.0, 2_000.0];
        let pixels_per_point = 2.0;
        let pixels = params::splat_radius(physical, pixels_per_point, 1_000);
        let logical = pixels as f32 / pixels_per_point;
        assert_eq!(pixels, 5);
        assert_eq!(logical, 2.5);
    }
}
