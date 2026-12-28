//! Small line icons share a 24-point coordinate system. Drawing them here keeps
//! them sharp at fractional desktop scaling without depending on a system icon font.

use crate::state::Doc;
use egui::{Color32, Painter, Pos2, Rect, Shape, Stroke, StrokeKind, Vec2};

#[derive(Clone, Copy)]
pub(crate) enum Glyph {
    Folder,
    Create,
    Arrow,
    Import,
    Demo,
    Memory,
    Table,
    Vector,
    Shield,
    Query,
    Play,
    Pulse,
    Stop,
    Format,
    Plan,
    Chart,
    Search,
    Up,
    Down,
    Sun,
    Moon,
    Rows,
    Close,
    Vault,
    History,
    Atlas,
    PanelLeft,
    PanelRight,
    Copy,
    Check,
}

impl Glyph {
    pub fn document(doc: &Doc) -> Self {
        match doc {
            Doc::Region(_) => Self::Memory,
            Doc::Table(_) => Self::Table,
            Doc::Vector(_) => Self::Vector,
            Doc::Security => Self::Shield,
            Doc::Query => Self::Query,
        }
    }

    pub fn paint(self, p: &Painter, centre: Pos2, size: f32, colour: Color32) {
        let k = size / 24.0;
        let at = |x: f32, y: f32| centre + Vec2::new(x - 12.0, y - 12.0) * k;
        let ink = Stroke::new((1.75 * k).clamp(1.2, 2.2), colour);
        let path = |points: &[(f32, f32)]| {
            p.add(Shape::line(
                points.iter().map(|&(x, y)| at(x, y)).collect(),
                ink,
            ));
        };
        let border = |a, b, c, d| {
            p.rect_stroke(
                Rect::from_min_max(at(a, b), at(c, d)),
                (3.0 * k).max(1.0),
                ink,
                StrokeKind::Middle,
            );
        };
        let ring = |x, y, r: f32| {
            p.circle_stroke(at(x, y), r * k, ink);
        };
        let dot = |x, y, r: f32| {
            p.circle_filled(at(x, y), r * k, colour);
        };
        match self {
            Self::Play => {
                p.add(Shape::convex_polygon(
                    vec![at(6., 3.), at(21., 12.), at(6., 21.)],
                    colour,
                    Stroke::NONE,
                ));
            }
            Self::Pulse => path(&[
                (1., 12.),
                (6., 12.),
                (9., 4.),
                (14., 20.),
                (17., 12.),
                (23., 12.),
            ]),
            Self::Stop => {
                p.rect_filled(Rect::from_min_max(at(5., 5.), at(19., 19.)), 2. * k, colour);
            }
            Self::Format => {
                for (x, y, end) in [
                    (3., 5., 21.),
                    (8., 10., 18.),
                    (8., 15., 21.),
                    (3., 20., 14.),
                ] {
                    path(&[(x, y), (end, y)]);
                }
            }
            Self::Plan => {
                border(3., 3., 10., 9.);
                border(14., 14., 21., 20.);
                path(&[(6.5, 9.), (6.5, 17.), (14., 17.)]);
            }
            Self::Chart => {
                path(&[(3., 3.), (3., 21.), (22., 21.)]);
                for (x, y) in [(8., 13.), (13., 5.), (18., 9.)] {
                    path(&[(x, y), (x, 17.)]);
                }
            }
            Self::Folder => {
                path(&[
                    (2., 17.),
                    (2., 5.),
                    (3., 4.),
                    (9., 4.),
                    (12., 7.),
                    (20., 7.),
                    (21., 8.),
                    (21., 10.),
                ]);
                path(&[
                    (2., 17.),
                    (3., 20.),
                    (19., 20.),
                    (20., 19.),
                    (22., 11.),
                    (21., 10.),
                    (6., 10.),
                    (5., 11.),
                    (3., 19.),
                ]);
            }
            Self::Create => {
                border(3., 3., 21., 21.);
                path(&[(7.5, 12.), (16.5, 12.)]);
                path(&[(12., 7.5), (12., 16.5)]);
            }
            Self::Arrow => {
                path(&[(4., 12.), (20., 12.)]);
                path(&[(13., 5.), (20., 12.), (13., 19.)]);
            }
            Self::Import => {
                path(&[
                    (3., 15.),
                    (3., 19.),
                    (4., 20.),
                    (20., 20.),
                    (21., 19.),
                    (21., 15.),
                ]);
                path(&[(12., 2.), (12., 15.)]);
                path(&[(6., 9.), (12., 15.), (18., 9.)]);
            }
            Self::Demo => {
                ring(12., 12., 9.5);
                p.add(Shape::convex_polygon(
                    vec![at(10., 7.5), at(17., 12.), at(10., 16.5)],
                    colour,
                    Stroke::NONE,
                ));
            }
            Self::Memory => {
                path(&[(2., 7.), (12., 2.), (22., 7.), (12., 12.), (2., 7.)]);
                for y in [12., 17.] {
                    path(&[(2., y), (12., y + 5.), (22., y)]);
                }
            }
            Self::Table => {
                border(2.5, 3.5, 21.5, 20.5);
                path(&[(2.5, 9.), (21.5, 9.)]);
                path(&[(2.5, 14.5), (21.5, 14.5)]);
                path(&[(9., 9.), (9., 20.)]);
            }
            Self::Vector => {
                for (x, y, r) in [
                    (4., 15., 2.),
                    (7., 6., 1.6),
                    (10., 11., 2.2),
                    (11., 19., 1.5),
                    (15., 5., 2.),
                    (17., 15., 1.6),
                    (20., 9., 1.8),
                ] {
                    dot(x, y, r);
                }
            }
            Self::Shield => {
                path(&[
                    (12., 2.),
                    (20., 5.),
                    (20., 12.),
                    (18., 17.),
                    (12., 22.),
                    (6., 17.),
                    (4., 12.),
                    (4., 5.),
                    (12., 2.),
                ]);
                path(&[(8., 11.), (11., 14.), (16., 9.)]);
            }
            Self::Query => {
                path(&[(3., 5.), (10., 12.), (3., 19.)]);
                path(&[(12., 19.), (22., 19.)]);
            }
            Self::Up => path(&[(5., 15.), (12., 8.), (19., 15.)]),
            Self::Down => path(&[(5., 9.), (12., 16.), (19., 9.)]),
            Self::Search => {
                ring(10., 10., 7.);
                path(&[(15., 15.), (21., 21.)]);
            }
            Self::Sun => {
                ring(12., 12., 4.);
                for i in 0..8 {
                    let (y, x) = (i as f32 * std::f32::consts::FRAC_PI_4).sin_cos();
                    let ray = Vec2::new(x, y) * k;
                    p.line_segment([centre + ray * 7., centre + ray * 10.5], ink);
                }
            }
            Self::Moon => {
                let arc = |x: f32, y: f32, r: f32, a: f32, b: f32| {
                    (0..=22).map(move |i| {
                        let (sin, cos) = (a + (b - a) * i as f32 / 22.).to_radians().sin_cos();
                        at(x + r * cos, y + r * sin)
                    })
                };
                // Separate open arcs avoid long mitres at the two narrow tips.
                p.add(Shape::line(
                    arc(12., 12., 9.5, -113.15, -336.85).collect(),
                    ink,
                ));
                p.add(Shape::line(arc(17., 7., 9.5, 66.85, 203.15).collect(), ink));
            }
            Self::Rows => {
                for y in [5., 12., 19.] {
                    path(&[(3., y), (21., y)]);
                }
            }
            Self::Close => {
                path(&[(5., 5.), (19., 19.)]);
                path(&[(5., 19.), (19., 5.)]);
            }
            Self::Vault => {
                border(3., 3., 21., 21.);
                ring(11., 12., 4.);
                dot(11., 12., 1.2);
                path(&[(17.5, 9.), (17.5, 15.)]);
            }
            Self::Atlas => {
                path(&[(6., 6.), (12., 12.), (18., 5.)]);
                path(&[(12., 12.), (6., 19.)]);
                path(&[(12., 12.), (19., 17.)]);
                for (x, y) in [(5., 5.), (19., 4.), (5., 20.), (20., 18.)] {
                    ring(x, y, 2.5);
                }
                dot(12., 12., 3.);
            }
            Self::PanelLeft | Self::PanelRight => {
                border(2.5, 4., 21.5, 20.);
                let x = if matches!(self, Self::PanelLeft) {
                    9.
                } else {
                    15.
                };
                path(&[(x, 4.), (x, 20.)]);
            }
            Self::Copy => {
                border(8., 8., 21., 21.);
                path(&[
                    (15., 5.),
                    (15., 3.),
                    (4., 3.),
                    (3., 4.),
                    (3., 15.),
                    (5., 15.),
                ]);
            }
            Self::Check => path(&[(4., 12.), (9., 17.), (20., 6.)]),
            Self::History => {
                let arc = (0..=32).map(|i| {
                    let (s, c) = (-150.0 + i as f32 * 10.0).to_radians().sin_cos();
                    at(12. + 9. * c, 12. + 9. * s)
                });
                p.add(Shape::line(arc.collect(), ink));
                path(&[(3., 2.), (3., 8.), (9., 8.)]);
                path(&[(12., 6.), (12., 12.), (16., 14.)]);
            }
        }
    }
}
