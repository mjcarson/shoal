//! The themes that come with the UI
//!
//! The first draws in the terminal's own colours, and is what the UI always looked like. Each other is a [`Palette`], spread over the roles
//! in one place, so that they differ in their colours and never in what a colour means.
//!
//! **A palette's colour that cannot be read on its background is moved towards the text until it can.** A published palette is made for
//! an editor, where a comment may be faint and yellow on white is rare. Here a hint is to be read, and a warning is yellow.
//!
//! The palettes of others are each under the MIT licence, and their main colours are as their own repositories had them on 2026-12-24:
//! Catppuccin (`catppuccin/palette`), Gruvbox (`morhetz/gruvbox`), Nord (`nordtheme/nord`), Dracula (`dracula/dracula-theme`) and
//! One Dark (Atom's `one-dark-syntax`, from its HSL). What they have no colour for is ours: some of the shades behind an entry that is
//! chosen or selected, and Dracula's bright set. The light and the high contrast theme are ours whole.

use ratatui::style::Color;

use super::depth::{READ, SEEN, contrast, parts};
use super::{Role, Theme};

/// A theme that comes with the UI
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Builtin {
    /// The terminal's own colours, for a dark one
    #[default]
    Dark,
    /// Dark on white
    Light,
    /// White on black, with every colour at 7 to 1 or more
    HighContrast,
    /// Catppuccin's darkest
    CatppuccinMocha,
    /// Catppuccin's light one
    CatppuccinLatte,
    /// Gruvbox, dark
    GruvboxDark,
    /// Gruvbox, light
    GruvboxLight,
    /// Nord
    Nord,
    /// Dracula
    Dracula,
    /// Atom's One Dark
    OneDark,
}

/// The colours a theme is made of, each as `0xrrggbb`
struct Palette {
    /// What is behind everything
    background: u32,
    /// What is read
    text: u32,
    /// What is said beside it
    muted: u32,
    /// The border of what has not the keys
    border: u32,
    /// What is behind what is over the rest
    overlay: u32,
    /// What is behind the chosen entry of a list
    chosen: u32,
    /// What is behind a selection
    selection: u32,
    /// Its red, green, yellow, blue, magenta and cyan
    hues: [u32; 6],
    /// Another of each, which only what draws many lines at once needs
    others: [u32; 6],
    /// The least contrast of a hue with the background
    least: f64,
}

/// A colour by its red, green and blue
///
/// # Arguments
///
/// * `hex` - The three, as `0xrrggbb`
fn rgb(hex: u32) -> Color {
    let [_, red, green, blue] = hex.to_be_bytes();
    Color::Rgb(red, green, blue)
}

/// A colour moved towards another no further than it must be to have a contrast with what is behind it
///
/// # Arguments
///
/// * `colour` - The colour
/// * `towards` - The other, which has that contrast
/// * `behind` - What is behind it
/// * `least` - The contrast
fn legible(colour: Color, towards: Color, behind: Color, least: f64) -> Color {
    let (Some(from), Some(to)) = (parts(colour), parts(towards)) else { return colour };
    let moved = |step: u16| {
        let part = |at: usize| (u16::from(from[at]) * (50 - step) + u16::from(to[at]) * step) / 50;
        let [red, green, blue] = [0, 1, 2].map(|at| u8::try_from(part(at)).unwrap_or(u8::MAX));
        Color::Rgb(red, green, blue)
    };
    (0..=50).map(moved).find(|moved| contrast(*moved, behind) >= least).unwrap_or(towards)
}

impl Palette {
    /// Spread the colours over the roles
    fn theme(&self) -> Theme {
        let (background, text) = (rgb(self.background), rgb(self.text));
        let [red, green, yellow, blue, magenta, cyan] = self.hues.map(|hue| legible(rgb(hue), text, background, self.least));
        let others = self.others.map(|hue| legible(rgb(hue), text, background, self.least));
        // a hint is under the keys and the completions too, which are the lighter of the two in some
        let faint = legible(rgb(self.muted), text, background, SEEN);
        let muted = legible(faint, text, rgb(self.overlay), SEEN);
        let selection = rgb(self.selection);
        let of = |role: Role| match role {
            Role::Background | Role::OnCursor | Role::OnBadge => background,
            Role::Text => text,
            Role::Muted | Role::OverlayBorder | Role::Null | Role::Punctuation => muted,
            Role::Border => legible(rgb(self.border), text, background, SEEN),
            Role::Overlay => rgb(self.overlay),
            Role::Chosen | Role::OtherTab => rgb(self.chosen),
            Role::Selection => selection,
            Role::OnSelection => legible(muted, text, selection, SEEN),
            Role::Error | Role::Refused | Role::Unknown => red,
            Role::Success | Role::InsertMode | Role::NewTab | Role::Changed | Role::Trail | Role::Characters | Role::JsonText | Role::Filter => green,
            Role::Match | Role::Keys | Role::Warning | Role::Typed | Role::Staged | Role::Marked | Role::JsonNumber | Role::PartitionKey => yellow,
            Role::NormalMode | Role::ActiveTab | Role::Directory | Role::Value => blue,
            Role::Setting | Role::Differs | Role::JsonLiteral | Role::Writes | Role::Keyword => magenta,
            Role::Focus | Role::Header | Role::Cursor | Role::Transfer | Role::Bar | Role::JsonKey | Role::SortKey => cyan,
        };
        // the terminal's black is what is drawn on the others, as the background is here
        let [red_too, green_too, yellow_too, blue_too, magenta_too, cyan_too] = others;
        let terminal = [
            background, red, green, yellow, blue, magenta, cyan, text, muted, red_too, green_too, yellow_too, blue_too, magenta_too, cyan_too, text,
        ];
        Theme { colours: Role::ALL.map(of), terminal: Some(terminal), colourless: false }
    }
}

impl Builtin {
    /// Every one, in the order they are listed
    pub const ALL: [Builtin; 10] = [
        Builtin::Dark,
        Builtin::Light,
        Builtin::HighContrast,
        Builtin::CatppuccinMocha,
        Builtin::CatppuccinLatte,
        Builtin::GruvboxDark,
        Builtin::GruvboxLight,
        Builtin::Nord,
        Builtin::Dracula,
        Builtin::OneDark,
    ];

    /// The name a config or an argument calls it by
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Builtin::Dark => "dark",
            Builtin::Light => "light",
            Builtin::HighContrast => "high-contrast",
            Builtin::CatppuccinMocha => "catppuccin-mocha",
            Builtin::CatppuccinLatte => "catppuccin-latte",
            Builtin::GruvboxDark => "gruvbox-dark",
            Builtin::GruvboxLight => "gruvbox-light",
            Builtin::Nord => "nord",
            Builtin::Dracula => "dracula",
            Builtin::OneDark => "one-dark",
        }
    }

    /// What it is, in a few words
    #[must_use]
    pub fn told(self) -> &'static str {
        match self {
            Builtin::Dark => "the terminal's own colours, for a dark one",
            Builtin::Light => "dark on white",
            Builtin::HighContrast => "white on black, every colour at 7 to 1",
            Builtin::CatppuccinLatte | Builtin::GruvboxLight => "a light palette",
            Builtin::CatppuccinMocha | Builtin::GruvboxDark | Builtin::Nord | Builtin::Dracula | Builtin::OneDark => "a dark palette",
        }
    }

    /// Find one by its name
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    ///
    /// # Errors
    ///
    /// The names there are, where this is none of them.
    pub fn named(name: &str) -> Result<Self, String> {
        let found = Self::ALL.into_iter().find(|theme| theme.name() == name);
        found.ok_or_else(|| format!("`{name}` is no theme: there are {}", Self::ALL.map(Self::name).join(", ")))
    }

    /// Its colours, on a terminal that has every one
    #[must_use]
    pub fn theme(self) -> Theme {
        let palette = match self {
            Builtin::Dark => return Theme::default(),
            Builtin::Light => Palette {
                background: 0xff_ff_ff,
                text: 0x1f_23_28,
                muted: 0x65_6d_76,
                border: 0x8c_95_9f,
                overlay: 0xec_ef_f3,
                chosen: 0xc8_dd_ff,
                selection: 0xd5_da_e1,
                hues: [0xcf_22_2e, 0x11_63_29, 0x7d_4e_00, 0x05_50_ae, 0x82_50_df, 0x1b_7c_83],
                others: [0xa4_0e_26, 0x1a_7f_37, 0x9a_67_00, 0x09_69_da, 0xbf_39_89, 0x31_92_aa],
                least: READ,
            },
            Builtin::HighContrast => Palette {
                background: 0x00_00_00,
                text: 0xff_ff_ff,
                muted: 0xc8_c8_c8,
                border: 0xa0_a0_a0,
                overlay: 0x20_20_20,
                chosen: 0x00_3c_8f,
                selection: 0x48_48_48,
                hues: [0xff_80_80, 0x5f_ff_5f, 0xff_ff_00, 0x8f_bf_ff, 0xff_9f_ff, 0x00_ff_ff],
                others: [0xff_b0_70, 0xb0_ff_b0, 0xff_ff_b0, 0xc0_dc_ff, 0xff_d0_ff, 0xb0_ff_ff],
                least: 7.0,
            },
            Builtin::CatppuccinMocha => Palette {
                background: 0x1e_1e_2e,
                text: 0xcd_d6_f4,
                muted: 0x7f_84_9c,
                border: 0x6c_70_86,
                overlay: 0x31_32_44,
                chosen: 0x45_47_5a,
                selection: 0x58_5b_70,
                hues: [0xf3_8b_a8, 0xa6_e3_a1, 0xf9_e2_af, 0x89_b4_fa, 0xf5_c2_e7, 0x94_e2_d5],
                others: [0xfa_b3_87, 0x89_d8_8b, 0xeb_d3_91, 0x74_c7_ec, 0xcb_a6_f7, 0x6b_d7_ca],
                least: READ,
            },
            Builtin::CatppuccinLatte => Palette {
                background: 0xef_f1_f5,
                text: 0x4c_4f_69,
                muted: 0x7c_7f_93,
                border: 0x9c_a0_b0,
                overlay: 0xdc_e0_e8,
                chosen: 0xcc_d0_da,
                selection: 0xc1_c5_d1,
                hues: [0xd2_0f_39, 0x40_a0_2b, 0xdf_8e_1d, 0x1e_66_f5, 0xea_76_cb, 0x17_92_99],
                others: [0xfe_64_0b, 0x49_af_3d, 0xee_a0_2d, 0x20_9f_b5, 0x88_39_ef, 0x04_a5_e5],
                least: READ,
            },
            Builtin::GruvboxDark => Palette {
                background: 0x28_28_28,
                text: 0xeb_db_b2,
                muted: 0x92_83_74,
                border: 0x7c_6f_64,
                overlay: 0x3c_38_36,
                chosen: 0x50_49_45,
                selection: 0x66_5c_54,
                hues: [0xfb_49_34, 0xb8_bb_26, 0xfa_bd_2f, 0x83_a5_98, 0xd3_86_9b, 0x8e_c0_7c],
                others: [0xfe_80_19, 0x98_97_1a, 0xd7_99_21, 0x45_85_88, 0xb1_62_86, 0x68_9d_6a],
                least: READ,
            },
            Builtin::GruvboxLight => Palette {
                background: 0xfb_f1_c7,
                text: 0x3c_38_36,
                muted: 0x7c_6f_64,
                border: 0xa8_99_84,
                overlay: 0xf2_e5_bc,
                chosen: 0xdc_cc_a8,
                selection: 0xbd_ae_93,
                hues: [0x9d_00_06, 0x79_74_0e, 0xb5_76_14, 0x07_66_78, 0x8f_3f_71, 0x42_7b_58],
                others: [0xaf_3a_03, 0x98_97_1a, 0xd7_99_21, 0x45_85_88, 0xb1_62_86, 0x68_9d_6a],
                least: READ,
            },
            Builtin::Nord => Palette {
                background: 0x2e_34_40,
                text: 0xd8_de_e9,
                muted: 0x4c_56_6a,
                border: 0x4c_56_6a,
                overlay: 0x3b_42_52,
                chosen: 0x43_4c_5e,
                selection: 0x4c_56_6a,
                hues: [0xbf_61_6a, 0xa3_be_8c, 0xeb_cb_8b, 0x81_a1_c1, 0xb4_8e_ad, 0x88_c0_d0],
                others: [0xd0_87_70, 0x8f_bc_bb, 0xe5_e9_f0, 0x5e_81_ac, 0xb4_8e_ad, 0xec_ef_f4],
                least: READ,
            },
            Builtin::Dracula => Palette {
                background: 0x28_2a_36,
                text: 0xf8_f8_f2,
                muted: 0x62_72_a4,
                border: 0x62_72_a4,
                // halfway to its current line, which is what is behind an entry
                overlay: 0x36_39_48,
                chosen: 0x44_47_5a,
                selection: 0x44_47_5a,
                hues: [0xff_55_55, 0x50_fa_7b, 0xf1_fa_8c, 0xbd_93_f9, 0xff_79_c6, 0x8b_e9_fd],
                others: [0xff_b8_6c, 0x69_ff_94, 0xff_ff_a5, 0xd6_ac_ff, 0xff_92_df, 0xa4_ff_ff],
                least: READ,
            },
            Builtin::OneDark => Palette {
                background: 0x28_2c_34,
                text: 0xab_b2_bf,
                muted: 0x82_89_97,
                border: 0x5c_63_70,
                overlay: 0x2f_34_3e,
                chosen: 0x3a_40_4b,
                selection: 0x3e_44_51,
                hues: [0xe0_6c_75, 0x98_c3_79, 0xe5_c0_7b, 0x61_af_ef, 0xc6_78_dd, 0x56_b6_c2],
                others: [0xbe_50_46, 0x98_c3_79, 0xd1_9a_66, 0x52_8b_ff, 0xc6_78_dd, 0x56_b6_c2],
                least: READ,
            },
        };
        palette.theme()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::Depth;

    /// The roles that are behind text rather than text, but for the background
    const BEHIND: [Role; 4] = [Role::Overlay, Role::Chosen, Role::Selection, Role::OtherTab];

    /// Every role of every theme has a colour, and what is read can be, on everything it is drawn on
    #[test]
    fn every_theme_can_be_read() {
        let mut faint = Vec::new();
        for builtin in Builtin::ALL {
            let theme = builtin.theme();
            let mut hold = |text: Role, behind: Role, least: f64| {
                let found = contrast(theme.colour(text), theme.colour(behind));
                if found < least {
                    faint.push(format!("{}: {} on {} is {found:.2}, not {least}", builtin.name(), text.name(), behind.name()));
                }
            };
            // the default's text is held on a dark terminal's own background, and its other colours are those the UI always had
            hold(Role::Text, Role::Background, READ);
            if builtin == Builtin::Dark {
                let own: Vec<Role> = Role::ALL.into_iter().filter(|role| theme.colour(*role) == Color::Reset).collect();
                assert_eq!(own, [Role::Background]);
                continue;
            }
            for role in Role::ALL {
                assert!(matches!(theme.colour(role), Color::Rgb(..)), "{} has no {}", builtin.name(), role.name());
            }
            let most = if builtin == Builtin::HighContrast { 7.0 } else { READ };
            for behind in BEHIND.into_iter().chain([Role::Background]) {
                hold(Role::Text, behind, most);
            }
            // the text of a cursor and of a badge is on each colour that either may be
            for behind in [Role::Cursor, Role::Staged, Role::Refused, Role::Typed] {
                hold(Role::OnCursor, behind, most);
            }
            for behind in [Role::NormalMode, Role::InsertMode, Role::ActiveTab, Role::NewTab, Role::Writes, Role::Success, Role::Warning, Role::Error] {
                hold(Role::OnBadge, behind, most);
            }
            // everything else is on the background, and some of it on a list or the keys too
            let on = [Role::OnCursor, Role::OnBadge, Role::OnSelection, Role::Background];
            for role in Role::ALL.into_iter().filter(|role| !BEHIND.contains(role) && !on.contains(role)) {
                hold(role, Role::Background, SEEN);
            }
            hold(Role::OnSelection, Role::Selection, SEEN);
            hold(Role::Muted, Role::Overlay, SEEN);
            hold(Role::Keys, Role::Overlay, SEEN);
            hold(Role::Match, Role::Chosen, SEEN);
        }
        assert!(faint.is_empty(), "{}", faint.join("\n"));
    }

    /// What marks an entry, a selection or an overlay is told from what is around it
    #[test]
    fn what_is_marked_is_seen() {
        for builtin in Builtin::ALL {
            let theme = builtin.theme();
            for (one, other) in [
                (Role::Overlay, Role::Background),
                (Role::Chosen, Role::Background),
                (Role::Selection, Role::Background),
                (Role::Chosen, Role::Overlay),
                (Role::Cursor, Role::Selection),
                (Role::Focus, Role::Border),
            ] {
                assert_ne!(theme.colour(one), theme.colour(other), "{} and {} in {}", one.name(), other.name(), builtin.name());
            }
        }
    }

    /// The parts of a query are told from each other, and none of them is taken for another role a field may have
    #[test]
    fn the_parts_of_a_query_are_told_apart() {
        let parts = [Role::Keyword, Role::Value, Role::Unknown, Role::PartitionKey, Role::SortKey, Role::Filter, Role::Text, Role::Punctuation];
        for builtin in Builtin::ALL {
            let theme = builtin.theme();
            for (at, one) in parts.into_iter().enumerate() {
                for other in &parts[at + 1..] {
                    assert_ne!(theme.colour(one), theme.colour(*other), "{} and {} in {}", one.name(), other.name(), builtin.name());
                }
            }
        }
    }

    /// Each is found by its name, and a name that is none's is refused with those there are
    #[test]
    fn a_theme_is_found_by_its_name() {
        for theme in Builtin::ALL {
            assert_eq!(Builtin::named(theme.name()), Ok(theme));
        }
        let refused = Builtin::named("solarised").expect_err("there is none");
        assert!(refused.contains("`solarised`") && Builtin::ALL.iter().all(|theme| refused.contains(theme.name())), "{refused}");
    }

    /// The user's own colour for a session that can write is over every theme's, in what the terminal has
    #[test]
    fn the_accent_is_over_every_theme() {
        let accent = Color::Rgb(255, 0, 0);
        for theme in Builtin::ALL {
            assert_eq!(theme.theme().worn(Some(accent), Depth::True).colour(Role::Writes), accent);
            assert_eq!(theme.theme().worn(Some(accent), Depth::Indexed).colour(Role::Writes), Color::Indexed(196));
            assert_eq!(theme.theme().worn(None, Depth::True), theme.theme());
        }
    }
}
