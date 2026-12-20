//! Design tokens and the egui style they produce.
//!
//! `ground1` is the data plane; higher ground tiers express chrome depth without shadow.

use egui::{Color32, CornerRadius, Stroke, Style, Visuals};

const fn hex(rgb: u32) -> Color32 {
    Color32::from_rgb(
        (rgb >> 16) as u8,
        ((rgb >> 8) & 0xff) as u8,
        (rgb & 0xff) as u8,
    )
}

/// Every colour in the application. Nothing outside this struct may name a literal.
#[derive(Clone, Copy, Debug)]
pub struct Palette {
    pub ground0: Color32,
    pub ground1: Color32,
    pub ground2: Color32,
    pub ground3: Color32,
    pub ground4: Color32,
    pub ground5: Color32,

    pub text1: Color32,
    pub text2: Color32,
    pub text3: Color32,
    pub text4: Color32,

    pub hairline_quiet: Color32,
    pub hairline: Color32,
    pub hairline_strong: Color32,
    pub stroke: Color32,

    /// Chrome only. Never means "good", never fills a grid cell.
    pub accent: Color32,
    pub accent_solid: Color32,
    pub on_accent: Color32,
    pub garden: Color32,
    pub focus: Color32,
    pub select: Color32,

    pub verified: Color32,
    pub unverified: Color32,
    pub erased: Color32,
    pub tampered: Color32,
    pub missing: Color32,

    /// SQL syntax uses a separate set of colours from the evidence rail.
    pub syntax_keyword: Color32,
    pub syntax_function: Color32,
    pub syntax_string: Color32,
    pub syntax_number: Color32,
    /// Comments meet the same legibility floor as other code text.
    pub syntax_comment: Color32,
}

impl Palette {
    pub const DARK: Self = Self {
        ground0: hex(0x07120f),
        ground1: hex(0x0d1917),
        ground2: hex(0x111f1c),
        ground3: hex(0x162622),
        ground4: hex(0x1a2d29),
        ground5: hex(0x233934),

        text1: hex(0xeaf6ef),
        text2: hex(0xc6d9d0),
        text3: hex(0xa0b6ac),
        text4: hex(0x90a79d),

        hairline_quiet: hex(0x1c302b),
        hairline: hex(0x293f39),
        hairline_strong: hex(0x365149),
        stroke: hex(0x567167),

        accent: hex(0x74e4b3),
        accent_solid: hex(0x7aefbd),
        on_accent: hex(0x062d21),
        garden: hex(0x53887c),
        focus: hex(0x57d7a4),
        select: hex(0x214a3e),

        verified: hex(0x63d796),
        unverified: hex(0xa9b8c6),
        erased: hex(0xd49ee3),
        tampered: hex(0xff908d),
        missing: hex(0xf4bb6d),

        syntax_keyword: hex(0x74e4b3),
        syntax_function: hex(0x8fcaf6),
        syntax_string: hex(0xf8d294),
        syntax_number: hex(0xccb3ff),
        syntax_comment: hex(0x89a198),
    };

    /// Light variant with semantic hues tuned for light grounds.
    pub const LIGHT: Self = Self {
        ground0: hex(0xf6faf7),
        ground1: hex(0xfcfdfb),
        ground2: hex(0xf3f7f4),
        ground3: hex(0xedf4ef),
        ground4: hex(0xffffff),
        ground5: hex(0xffffff),

        text1: hex(0x10251e),
        text2: hex(0x324d42),
        text3: hex(0x486255),
        text4: hex(0x53695f),

        hairline_quiet: hex(0xe5ede7),
        hairline: hex(0xd6e3da),
        hairline_strong: hex(0xbdd2c5),
        stroke: hex(0x92aa9d),

        accent: hex(0x056548),
        accent_solid: hex(0x075540),
        on_accent: hex(0xffffff),
        garden: hex(0xffffff),
        focus: hex(0x034735),
        select: hex(0xd9f1e4),

        verified: hex(0x14723e),
        unverified: hex(0x58667c),
        erased: hex(0x7b418a),
        tampered: hex(0xaf3238),
        missing: hex(0x8a4b03),

        // Light-theme semantic ink needs greater contrast against near-white.
        syntax_keyword: hex(0x006046),
        syntax_function: hex(0x1c527e),
        syntax_string: hex(0x88420c),
        syntax_number: hex(0x6a4096),
        syntax_comment: hex(0x5e7068),
    };

    /// Overlay that moves a surface toward its text colour.
    pub fn wash(&self, alpha: u8) -> Color32 {
        if self.is_light() {
            Color32::from_rgba_unmultiplied(0x0c, 0x3a, 0x28, alpha / 2)
        } else {
            Color32::from_rgba_unmultiplied(0xdf, 0xfa, 0xed, alpha)
        }
    }

    /// Low-opacity semantic tint suitable for a surface.
    pub fn tint(colour: Color32, alpha: u8) -> Color32 {
        Color32::from_rgba_unmultiplied(colour.r(), colour.g(), colour.b(), alpha)
    }

    /// Lifts a solid colour for pressed and hovered filled controls.
    pub fn lighten(colour: Color32, by: u8) -> Color32 {
        Color32::from_rgb(
            colour.r().saturating_add(by),
            colour.g().saturating_add(by),
            colour.b().saturating_add(by),
        )
    }

    /// True when the data plane is lighter than the text it carries.
    pub fn is_light(&self) -> bool {
        self.ground1.r() as u32 + self.ground1.g() as u32 + self.ground1.b() as u32 > 384
    }
}

/// What can be proven about one object, right now.
///
/// Five engine verdicts plus Studio's default `Unverified` state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Evidence {
    Verified,
    /// Nothing has been proven about this object yet. Everything starts here.
    #[default]
    Unverified,
    Erased,
    Tampered,
    Missing,
    NotAttestable,
}

impl Evidence {
    pub fn colour(self, p: &Palette) -> Option<Color32> {
        match self {
            Self::Verified => Some(p.verified),
            Self::Unverified => Some(p.unverified),
            Self::Erased => Some(p.erased),
            Self::Tampered => Some(p.tampered),
            Self::Missing => Some(p.missing),
            Self::NotAttestable => None,
        }
    }

    /// Human-readable state label; [`Evidence::scope`] carries its precision.
    pub fn label(self) -> &'static str {
        match self {
            Self::Verified => "Authentic",
            Self::Unverified => "Not checked",
            Self::Erased => "Key erased",
            Self::Tampered => "Tampered",
            Self::Missing => "Missing",
            Self::NotAttestable => "Not attestable",
        }
    }

    /// The scope line shown with every verdict. A bare verdict states more than was
    /// checked, so no surface prints one without this.
    pub fn scope(self) -> &'static str {
        match self {
            Self::Verified => "Checked against the stored authentication code.",
            Self::Tampered => "authentication failed against the stored MAC",
            Self::Erased => "Encrypted content is retained without a usable key.",
            Self::Missing => "referenced by the index, absent from the store",
            Self::NotAttestable => {
                "Plaintext regions have no authentication codes for individual memories."
            }
            Self::Unverified => "Run an integrity check on the visible memories.",
        }
    }
}

/// Complete mapping from engine verdicts; `None` becomes Studio's `Unverified` state.
impl From<Option<citadel_mem::AttestVerdict>> for Evidence {
    fn from(verdict: Option<citadel_mem::AttestVerdict>) -> Self {
        use citadel_mem::AttestVerdict as V;
        match verdict {
            None => Self::Unverified,
            Some(V::Authentic) => Self::Verified,
            Some(V::Tampered) => Self::Tampered,
            Some(V::KeyErased) => Self::Erased,
            Some(V::Missing) => Self::Missing,
            Some(V::PlaintextUnattested) => Self::NotAttestable,
        }
    }
}

/// Geometry, in logical points. Every value is a multiple of 4 except the 24/28/32 row
/// ladder and the 3pt rail.
pub mod metrics {
    pub const BAND_H: f32 = 46.0;
    pub const TAB_H: f32 = 44.0;
    pub const STATUS_H: f32 = 30.0;
    pub const TOOLBAR_H: f32 = 32.0;
    pub const SIDEBAR_W: f32 = 260.0;
    pub const SIDEBAR_RAIL_W: f32 = 54.0;
    pub const INSPECTOR_W: f32 = 364.0;

    pub const ROW_COMPACT: f32 = 26.0;
    pub const ROW_DEFAULT: f32 = 32.0;
    pub const ROW_COMFORTABLE: f32 = 42.0;
    pub const HEADER_H: f32 = 38.0;
    pub const TREE_ROW_H: f32 = 37.0;

    /// rail + gap + row number + checkbox, sticky, never scrolls horizontally.
    pub const GUTTER_W: f32 = 40.0;
    pub const RAIL_W: f32 = 3.0;

    pub const CELL_PAD_X: f32 = 11.0;
    /// Inset from a pane edge to its content.
    pub const PANE_PAD: f32 = 12.0;
    /// Inset from a card edge to its content. Larger than a pane so a card reads as a
    /// distinct object rather than a region of the pane behind it.
    pub const CARD_PAD: f32 = 20.0;
}

pub mod radius {
    pub const ROW: u8 = 0;
    pub const PILL: u8 = 6;
    pub const CONTROL: u8 = 9;
    pub const CARD: u8 = 12;
    pub const PALETTE: u8 = 16;
}

/// Install the fonts and the style for the palette in use.
///
/// Both egui themes get the same style because the palette, not egui's theme setting, is
/// what decides light or dark here: the theme is a user choice inside the application and
/// must not change again underneath it when the OS preference differs.
pub fn install(ctx: &egui::Context, p: &Palette) {
    ctx.set_fonts(crate::fonts::definitions());
    let s = style(p);
    ctx.set_style_of(egui::Theme::Dark, s.clone());
    ctx.set_style_of(egui::Theme::Light, s);
}

/// Builds the application-wide egui style.
pub fn style(p: &Palette) -> Style {
    // Preserve matching base-theme defaults for properties not overridden here.
    let mut visuals = if p.is_light() {
        Visuals::light()
    } else {
        Visuals::dark()
    };
    visuals.dark_mode = !p.is_light();
    visuals.weak_text_color = Some(p.text4);

    visuals.panel_fill = p.ground1;
    visuals.window_fill = p.ground4;
    visuals.extreme_bg_color = p.ground0;
    visuals.faint_bg_color = p.ground2;
    visuals.window_stroke = Stroke::new(1.0, p.hairline_strong);
    visuals.window_corner_radius = CornerRadius::same(radius::CARD);
    visuals.selection.bg_fill = p.select;
    visuals.selection.stroke = Stroke::new(1.0, p.accent);
    visuals.hyperlink_color = p.accent;

    // Keep control geometry stable across interaction states.
    for w in [
        &mut visuals.widgets.noninteractive,
        &mut visuals.widgets.inactive,
        &mut visuals.widgets.hovered,
        &mut visuals.widgets.active,
        &mut visuals.widgets.open,
    ] {
        w.corner_radius = CornerRadius::same(radius::CONTROL);
        w.bg_stroke = Stroke::NONE;
        w.expansion = 0.0;
    }

    // Plain labels inherit the primary text tier.
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0, p.text1);
    visuals.widgets.noninteractive.bg_fill = Color32::TRANSPARENT;
    visuals.widgets.noninteractive.weak_bg_fill = Color32::TRANSPARENT;

    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0, p.text2);
    visuals.widgets.inactive.bg_fill = Color32::TRANSPARENT;
    visuals.widgets.inactive.weak_bg_fill = Color32::TRANSPARENT;

    visuals.widgets.hovered.fg_stroke = Stroke::new(1.0, p.text1);
    visuals.widgets.hovered.bg_fill = p.wash(20);
    visuals.widgets.hovered.weak_bg_fill = p.wash(20);

    visuals.widgets.active.fg_stroke = Stroke::new(1.0, p.text1);
    visuals.widgets.active.bg_fill = p.wash(41);
    visuals.widgets.active.weak_bg_fill = p.wash(41);

    let mut style = Style {
        visuals,
        ..Default::default()
    };

    // Grid rows own their vertical spacing.
    style.spacing.item_spacing = egui::vec2(8.0, 0.0);
    style.spacing.button_padding = egui::vec2(8.0, 0.0);
    style.spacing.indent = 14.0;
    style.spacing.interact_size = egui::vec2(0.0, 26.0);
    style.spacing.window_margin = egui::Margin::same(0);

    style
}
