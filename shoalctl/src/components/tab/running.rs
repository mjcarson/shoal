//! How long what a tab is running has run, as it is drawn

use std::time::Duration;

/// The frames of the spinner, each a cell wide
const FRAMES: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];

/// How long each frame of the spinner is drawn for
const FRAME: Duration = Duration::from_millis(100);

/// The frame of the spinner to draw, which its time alone decides
///
/// # Arguments
///
/// * `ran` - How long the work has run
pub(super) fn spinner(ran: Duration) -> char {
    // the remainder is under the number of frames, which fits any width
    #[allow(clippy::cast_possible_truncation)]
    let at = (ran.as_millis() / FRAME.as_millis() % FRAMES.len() as u128) as usize;
    FRAMES[at]
}

/// A time as it is drawn: to a tenth of a second under a minute, and to the second past one
///
/// # Arguments
///
/// * `ran` - The time
pub(super) fn time(ran: Duration) -> String {
    // whole tenths, so a time just under a minute is never rounded up to sixty seconds
    let tenths = ran.as_millis() / 100;
    let seconds = tenths / 10;
    match seconds {
        0..60 => format!("{seconds}.{}s", tenths % 10),
        60..3_600 => format!("{}m {:02}s", seconds / 60, seconds % 60),
        _ => format!("{}h {:02}m", seconds / 3_600, seconds / 60 % 60),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A time is drawn to a tenth under a minute, and never as sixty of anything
    #[test]
    fn a_time_is_never_sixty_of_anything() {
        let drawn = |millis| time(Duration::from_millis(millis));
        assert_eq!(drawn(0), "0.0s");
        assert_eq!(drawn(3_249), "3.2s");
        assert_eq!(drawn(59_999), "59.9s");
        assert_eq!(drawn(60_000), "1m 00s");
        assert_eq!(drawn(3_599_999), "59m 59s");
        assert_eq!(drawn(3_665_000), "1h 01m");
    }
}
