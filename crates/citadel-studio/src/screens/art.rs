//! Bundled Studio artwork. Each renderer owns one handle per texture, shared by
//! all the screens using its egui context. No file, network or vault access.

use super::Palette;
use egui::{Color32, Id, Mesh, Painter, Pos2, Rect, TextureHandle, TextureOptions, Vec2};

fn texture(painter: &Painter, name: &'static str, source: &'static [u8]) -> TextureHandle {
    let ctx = painter.ctx();
    let id = Id::new(("studio_art", name));
    if let Some(handle) = ctx.data(|d| d.get_temp::<TextureHandle>(id)) {
        return handle;
    }
    let decoded = image::load_from_memory(source)
        .expect("packaged Studio artwork")
        .into_rgba8();
    let size = [decoded.width() as usize, decoded.height() as usize];
    let pixels = egui::ColorImage::from_rgba_unmultiplied(size, decoded.as_raw());
    let handle = ctx.load_texture(name, pixels, TextureOptions::LINEAR);
    ctx.data_mut(|d| d.insert_temp(id, handle.clone()));
    handle
}

pub(super) fn mark(painter: &Painter, centre: Pos2, size: f32, p: &Palette) {
    let handle = if p.is_light() {
        texture(
            painter,
            "light-mark",
            include_bytes!("../../assets/mark-light.png"),
        )
    } else {
        texture(
            painter,
            "dark-mark",
            include_bytes!("../../assets/mark-dark.png"),
        )
    };
    painter.image(
        handle.id(),
        Rect::from_center_size(centre, Vec2::splat(size)),
        Rect::from_min_max(Pos2::ZERO, Pos2::new(1.0, 1.0)),
        Color32::WHITE,
    );
}

/// Leave the centre clear for interactive text. The frame and the navigation
/// footer sample the same artwork, at different scales and light levels.
pub(super) fn garden(painter: &Painter, rect: Rect, p: &Palette, style: Garden) {
    if !rect.is_positive() {
        return;
    }
    let handle = texture(painter, "garden", include_bytes!("../../assets/garden.jpg"));
    let mut mesh = Mesh::with_texture(handle.id());
    let alpha = if p.is_light() { 1.0 } else { 0.76 };
    let uv = match style {
        Garden::Footer => Rect::from_min_max(Pos2::new(0.59, 0.40), Pos2::new(1.0, 1.0)),
        _ => Rect::from_min_max(Pos2::ZERO, Pos2::new(1.0, 1.0)),
    };
    // Fade across a fixed set of vertices. Neither window resize nor theme
    // changes require a new image or a per-pixel CPU filter.
    const N: u32 = 16;
    for row in 0..=N {
        for column in 0..=N {
            let x = column as f32 / N as f32;
            let y = row as f32 / N as f32;
            let edge =
                ((x - 0.5).abs() * rect.width() - 264.0) / (rect.width() * 0.5 - 300.0).max(1.0);
            let sides = smooth(edge);
            let strength = match style {
                Garden::Welcome => 1.0 - (1.0 - sides * 0.94) * (1.0 - smooth((y - 0.67) / 0.33)),
                Garden::Sheet => 0.18 + 0.70 * sides.max(smooth((y - 0.5) / 0.5)),
                Garden::Entry => (sides * 0.56).max(smooth((y - 0.78) / 0.26) * 0.25),
                Garden::Footer => smooth(y) * 0.72,
            };
            let at = Vec2::new(x, y);
            let color = Palette::tint(p.garden, (255.0 * alpha * strength) as u8);
            mesh.vertices.push(egui::epaint::Vertex {
                pos: rect.min + rect.size() * at,
                uv: uv.min + uv.size() * at,
                color,
            });
            if row < N && column < N {
                let i = row * (N + 1) + column;
                let j = i + N + 1;
                mesh.indices
                    .extend_from_slice(&[i, i + 1, j, j, i + 1, j + 1]);
            }
        }
    }
    painter.add(egui::Shape::mesh(mesh));
}

fn smooth(x: f32) -> f32 {
    let x = x.clamp(0.0, 1.0);
    x * x * (3.0 - 2.0 * x)
}

pub(super) enum Garden {
    Welcome,
    Sheet,
    Entry,
    Footer,
}
