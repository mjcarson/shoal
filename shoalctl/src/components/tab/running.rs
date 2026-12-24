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
pub(crate) fn spinner(ran: Duration) -> char {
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
pub(crate) fn time(ran: Duration) -> String {
    // whole tenths, so a time just under a minute is never rounded up to sixty seconds
    let tenths = ran.as_millis() / 100;
    let seconds = tenths / 10;
    match seconds {
        0..60 => format!("{seconds}.{}s", tenths % 10),
        60..3_600 => format!("{}m {:02}s", seconds / 60, seconds % 60),
        _ => format!("{}h {:02}m", seconds / 3_600, seconds / 60 % 60),
    }
}

/// A time that is over as it is drawn: finer the shorter it is, and to a tenth of a second from one on, as [`time`]
///
/// # Arguments
///
/// * `ran` - The time
pub(crate) fn took(ran: Duration) -> String {
    let micros = ran.as_micros();
    match micros {
        0..1_000 => format!("0.{:02}ms", micros / 10),
        1_000..10_000 => format!("{}.{}ms", micros / 1_000, micros / 100 % 10),
        10_000..1_000_000 => format!("{}ms", micros / 1_000),
        _ => time(ran),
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

    /// A time under a second is drawn in milliseconds, never rounded up to the next unit
    #[test]
    fn a_short_time_is_drawn_finer() {
        let drawn = |micros| took(Duration::from_micros(micros));
        let said: Vec<String> = [0, 9, 420, 999, 1_000, 3_249, 9_999, 38_700, 999_999, 1_000_000, 2_449_000].map(drawn).into();
        assert_eq!(said, ["0.00ms", "0.00ms", "0.42ms", "0.99ms", "1.0ms", "3.2ms", "9.9ms", "38ms", "999ms", "1.0s", "2.4s"]);
    }
}
