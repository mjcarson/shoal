//! A scrub's spans, windows, schedule and figures

use super::{
    due, stagger_ms, Due, GroupTally, ScrubCursor, ScrubFigures, ScrubKind, ScrubPolicy,
    ScrubRequests, ScrubShortfall, ScrubState, ScrubWindow, Span, DEFAULT_DEEP_INTERVAL,
    DEFAULT_LIGHT_INTERVAL,
};
use crate::shared::identity::GroupId;

/// An hour in milliseconds
const HOUR: u64 = 3_600_000;

/// A span is written with its unit and read back the same, and a bare number is refused
#[test]
fn a_span_reads_as_it_is_written() {
    assert_eq!(Span::parse("90s"), Ok(Span(90)));
    assert_eq!(Span::parse("30m"), Ok(Span(1800)));
    assert_eq!(Span::parse("12h"), Ok(Span(43_200)));
    assert_eq!(Span::parse("7d"), Ok(DEFAULT_DEEP_INTERVAL));
    assert_eq!(DEFAULT_LIGHT_INTERVAL.to_string(), "1d");
    assert_eq!(Span(90).to_string(), "90s");
    assert_eq!(Span(0).to_string(), "0s");
    // a number with no unit could be any unit, so it is refused
    assert!(Span::parse("600").is_err());
    assert!(Span::parse("5w").is_err());
    assert!(Span::parse("s").is_err());
    // and it round trips through a file
    let written = serde_json::to_string(&Span(600)).unwrap();
    assert_eq!(written, "\"10m\"");
    assert_eq!(serde_json::from_str::<Span>(&written).unwrap(), Span(600));
}

/// A window holds the hours from its start to its end, over midnight when it ends before it
/// starts, and the whole day when it ends where it starts
#[test]
fn a_window_holds_its_hours() {
    let night = ScrubWindow::parse("01:00-06:00").unwrap();
    assert_eq!(night, ScrubWindow { start: 1, end: 6 });
    assert_eq!(ScrubWindow::parse("01-06").unwrap(), night);
    assert!(!night.contains(0));
    assert!(night.contains(HOUR));
    assert!(night.contains(5 * HOUR + HOUR / 2));
    assert!(!night.contains(6 * HOUR));
    // a later day's hours are the same hours
    assert!(night.contains(24 * HOUR + 2 * HOUR));
    // over midnight
    let late = ScrubWindow::parse("22-02").unwrap();
    assert!(late.contains(23 * HOUR));
    assert!(late.contains(HOUR));
    assert!(!late.contains(12 * HOUR));
    // the whole day
    assert!(ScrubWindow::parse("05-05").unwrap().contains(17 * HOUR));
    // what is not a window
    assert!(ScrubWindow::parse("01:30-06:00").is_err());
    assert!(ScrubWindow::parse("01-24").is_err());
    assert!(ScrubWindow::parse("0106").is_err());
    assert_eq!(night.to_string(), "01:00-06:00");
}

/// A pool's policy is read from a configuration, every field optional, and refuses a field it
/// does not know
#[test]
fn a_policy_reads_from_a_pool() {
    let policy: ScrubPolicy = serde_json::from_str(r#"{"light": "12h", "window": "01:00-06:00"}"#).unwrap();
    assert_eq!(policy.interval_ms(ScrubKind::Light), 12 * HOUR);
    assert_eq!(policy.interval_ms(ScrubKind::Deep), DEFAULT_DEEP_INTERVAL.millis());
    assert!(policy.in_window(2 * HOUR));
    assert!(!policy.in_window(12 * HOUR));
    assert!(serde_json::from_str::<ScrubPolicy>(r#"{"often": "1d"}"#).is_err());
    // an empty policy is every default, and any hour
    let empty = ScrubPolicy::default();
    assert_eq!(empty.interval_ms(ScrubKind::Light), DEFAULT_LIGHT_INTERVAL.millis());
    assert!(empty.in_window(13 * HOUR));
    assert_eq!(serde_json::to_string(&empty).unwrap(), "{}");
}

/// A group never scrubbed begins after its stagger, a later pass an interval after the last began
/// or as it finished when it was slower, and a pass under way goes on inside its window
#[test]
fn a_pass_is_due_by_its_schedule() {
    let policy = ScrubPolicy {
        deep: Some(Span(10 * 3600)),
        ..ScrubPolicy::default()
    };
    let never = ScrubCursor::default();
    // never scrubbed: after the stagger since its leader first saw it
    assert_eq!(due(&policy, ScrubKind::Deep, &never, 0, 1000, 1000, HOUR), Due::Wait);
    assert_eq!(
        due(&policy, ScrubKind::Deep, &never, 0, 1000 + HOUR, 1000, HOUR),
        Due::Begin { request: 0, asked: false }
    );
    // under way: goes on
    let running = ScrubCursor {
        pass: 1,
        began_ms: HOUR,
        ..ScrubCursor::default()
    };
    assert_eq!(due(&policy, ScrubKind::Deep, &running, 0, 2 * HOUR, 0, 0), Due::Continue);
    // finished quickly: the next begins an interval after this one began
    let quick = ScrubCursor {
        pass: 1,
        finished: true,
        began_ms: HOUR,
        served: Some(0),
        last_ms: 2 * HOUR,
        ..ScrubCursor::default()
    };
    assert_eq!(due(&policy, ScrubKind::Deep, &quick, 0, 10 * HOUR, 0, 0), Due::Wait);
    assert_eq!(
        due(&policy, ScrubKind::Deep, &quick, 0, 11 * HOUR, 0, 0),
        Due::Begin { request: 0, asked: false }
    );
    // finished slowly: the next begins as it finished, which was past the interval
    let slow = ScrubCursor {
        last_ms: 30 * HOUR,
        ..quick
    };
    assert_eq!(due(&policy, ScrubKind::Deep, &slow, 0, 20 * HOUR, 0, 0), Due::Wait);
    assert_eq!(
        due(&policy, ScrubKind::Deep, &slow, 0, 30 * HOUR, 0, 0),
        Due::Begin { request: 0, asked: false }
    );
    // an interval of zero schedules nothing
    let off = ScrubPolicy {
        light: Some(Span(0)),
        ..ScrubPolicy::default()
    };
    assert_eq!(due(&off, ScrubKind::Light, &never, 0, u64::MAX / 2, 0, 0), Due::Wait);
}

/// An operator's request begins a pass at once, whatever the window or a pass under way, and a
/// pass it began goes on outside the window; a scheduled one waits for it
#[test]
fn an_operators_request_runs_at_once() {
    let policy = ScrubPolicy {
        light: Some(Span(0)),
        window: Some(ScrubWindow { start: 1, end: 2 }),
        ..ScrubPolicy::default()
    };
    let outside = 12 * HOUR;
    let never = ScrubCursor::default();
    assert_eq!(
        due(&policy, ScrubKind::Light, &never, 1, outside, 0, 0),
        Due::Begin { request: 1, asked: true }
    );
    // a pass under way for an older request is begun again for the newer
    let running = ScrubCursor {
        pass: 3,
        request: 1,
        asked: true,
        ..ScrubCursor::default()
    };
    assert_eq!(
        due(&policy, ScrubKind::Light, &running, 2, outside, 0, 0),
        Due::Begin { request: 2, asked: true }
    );
    // an operator's pass goes on outside the window, a scheduled one does not
    assert_eq!(due(&policy, ScrubKind::Light, &running, 1, outside, 0, 0), Due::Continue);
    let scheduled = ScrubCursor { asked: false, ..running };
    assert_eq!(due(&policy, ScrubKind::Light, &scheduled, 1, outside, 0, 0), Due::Wait);
    assert_eq!(due(&policy, ScrubKind::Light, &scheduled, 1, HOUR, 0, 0), Due::Continue);
}

/// A stagger is a share of the interval fixed by the group, never none and never past it
#[test]
fn a_stagger_spreads_groups_over_the_interval() {
    let interval = DEFAULT_LIGHT_INTERVAL.millis();
    // never none, so nothing is scrubbed the moment a leader sees it
    assert_eq!(stagger_ms(0, interval), interval / 997);
    assert!(stagger_ms(995, interval) < interval);
    assert_eq!(stagger_ms(996, interval), stagger_ms(0, interval));
    assert_ne!(stagger_ms(1, interval), stagger_ms(2, interval));
}

/// A group is pending until a finished pass serves the pool's latest request, and figures sum
/// their counters and keep the oldest finish
#[test]
fn figures_count_pending_groups_and_the_oldest_finish() {
    let requests = ScrubRequests {
        light: 0,
        deep: 2,
        ..ScrubRequests::default()
    };
    let mut state = ScrubState::default();
    state.light = ScrubCursor {
        pass: 1,
        finished: true,
        served: Some(0),
        last_ms: 500,
        ..ScrubCursor::default()
    };
    state.deep = ScrubCursor {
        pass: 2,
        request: 2,
        served: Some(1),
        last_ms: 300,
        ..ScrubCursor::default()
    };
    let mut one = ScrubFigures {
        corrupt: 2,
        ..ScrubFigures::default()
    };
    one.note_group(GroupId(7), &state, &requests);
    assert_eq!((one.light_pending, one.deep_pending), (0, 1));
    assert_eq!((one.light_last_ms, one.deep_last_ms), (Some(500), Some(300)));
    // a group never scrubbed is pending and finished at zero
    let mut two = ScrubFigures::default();
    two.note_group(GroupId(9), &ScrubState::default(), &ScrubRequests::default());
    assert_eq!((two.light_pending, two.deep_pending), (1, 1));
    one.absorb(&two);
    assert_eq!(one.corrupt, 2);
    // each group noted is counted, and the counts add up as the gauges do (item 491)
    assert_eq!(one.counted, GroupTally { count: 2, sum: 16 });
    assert_eq!((one.light_pending, one.deep_pending), (1, 2));
    assert_eq!((one.light_last_ms, one.deep_last_ms), (Some(0), Some(0)));
    // a node leading no group adds nothing to a time
    let mut three = ScrubFigures::default();
    three.absorb(&ScrubFigures { light_last_ms: Some(9), ..ScrubFigures::default() });
    assert_eq!(three.light_last_ms, Some(9));
    assert_eq!(three.deep_last_ms, None);
}

/// A light scrub's cursors that finished a pass serving the pool's first request
fn finished_light() -> ScrubState {
    // the light cursor served request one; the deep one never ran
    let mut state = ScrubState::default();
    state.light = ScrubCursor {
        pass: 1,
        finished: true,
        request: 1,
        served: Some(1),
        last_ms: 500,
        ..ScrubCursor::default()
    };
    state
}

/// Figures that noted each of some groups' cursors, one member's figures a group, summed
///
/// # Arguments
///
/// * `groups` - The groups noted, in order; one named twice is counted twice
fn noted(groups: &[GroupId]) -> ScrubFigures {
    // the pool's first light request, which every group's pass served
    let requests = ScrubRequests {
        light: 1,
        ..ScrubRequests::default()
    };
    let mut figures = ScrubFigures::default();
    for group in groups {
        // each group's leader notes it in a report of its own, and the answer adds them up
        let mut member = ScrubFigures::default();
        member.note_group(*group, &finished_light(), &requests);
        figures.absorb(&member);
    }
    figures
}

/// A scrub is served only once its figures count every group placed, each once: figures that
/// count one group twice and miss another are not served, though they count as many groups as are
/// placed and none is pending (item 491)
#[test]
fn a_scrub_is_served_only_once_every_placed_group_is_counted_once() {
    // three stripe groups placed, as the control leader's map names them
    let (a, b, c) = (GroupId(0x35c4_0564_5a09_c514), GroupId(0xb2b9_2ff6_5265_6338), GroupId(0xf00d_0000_0000_0001));
    let mut placed = GroupTally::default();
    for group in [a, b, c] {
        placed.add(group);
    }
    // every group counted once, each finished: served
    assert!(noted(&[a, b, c]).served(ScrubKind::Light, 1, &placed));
    assert!(noted(&[c, a, b]).served(ScrubKind::Light, 1, &placed), "the same groups counted in another order were not served");
    // a group counted twice where another is missed, as a lead moved between two reports leaves
    // them: the count is right and nothing is pending, and still it is not served
    let doubled = noted(&[a, a, b]);
    assert_eq!(doubled.counted.count, placed.count);
    assert_eq!(doubled.light_pending, 0);
    assert!(!doubled.served(ScrubKind::Light, 1, &placed), "{doubled:?}");
    // a group no report counts, as through a member that leads only its own: not served
    let missed = noted(&[a, b]);
    assert_eq!(missed.light_pending, 0);
    assert!(!missed.served(ScrubKind::Light, 1, &placed), "{missed:?}");
    // a group counted twice beside every other: not served
    assert!(!noted(&[a, b, c, c]).served(ScrubKind::Light, 1, &placed));
    // none counted at all: not served
    assert!(!ScrubFigures::default().served(ScrubKind::Light, 1, &placed));
    // a later request than the one the groups were judged against: not served
    assert!(!noted(&[a, b, c]).served(ScrubKind::Light, 2, &placed));
    // an answer from a node before item 491 counts none and places none, and is judged by its
    // pending groups alone, as it was
    let mut older = noted(&[a, b, c]);
    older.counted = GroupTally::default();
    assert!(older.served(ScrubKind::Light, 1, &GroupTally::default()));
}

/// A scrub of a pool with nothing placed is served at once: the map places no group, no member's
/// figures count one and none judged one against a request, so nothing is left to scrub at any
/// count of requests. Figures that judge or count a group, and a pool with groups placed, are
/// judged as before ([item 548](../../../../docs/src/appendix/resolved/empty-pool-scrub-served.md))
#[test]
fn a_scrub_of_a_pool_with_nothing_placed_is_served_at_once() {
    // no group placed, as the control leader's map places none for a pool no bucket is bound to
    let nothing = GroupTally::default();
    // nothing counted and nothing judged: served for either kind, however many requests were made
    for kind in ScrubKind::ALL {
        for requested in [1, 2, 40] {
            assert!(
                ScrubFigures::default().served(kind, requested, &nothing),
                "a {kind:?} scrub of a pool with nothing placed was not served at request {requested}"
            );
        }
    }
    // figures that judge a group against an empty tally are an answer from before item 491, which
    // counts and places none: judged by their pending groups alone, as they were
    let pending = ScrubFigures {
        deep_against: Some(1),
        deep_pending: 2,
        ..ScrubFigures::default()
    };
    assert!(!pending.served(ScrubKind::Deep, 1, &nothing), "{pending:?}");
    let finished = ScrubFigures {
        deep_against: Some(1),
        ..ScrubFigures::default()
    };
    assert!(finished.served(ScrubKind::Deep, 1, &nothing), "{finished:?}");
    assert!(!finished.served(ScrubKind::Deep, 2, &nothing), "judged against an older request: {finished:?}");
    // a pending group with no request judged is not nothing to scrub
    let unjudged = ScrubFigures {
        light_pending: 1,
        ..ScrubFigures::default()
    };
    assert!(!unjudged.served(ScrubKind::Light, 1, &nothing), "{unjudged:?}");
    // figures that count a group against an empty tally, as a member still leading a group of a
    // pool the map places none for: not served
    let mut one = GroupTally::default();
    one.add(GroupId(7));
    let counted = ScrubFigures {
        counted: one,
        ..ScrubFigures::default()
    };
    assert!(!counted.served(ScrubKind::Light, 1, &nothing), "{counted:?}");
    assert!(!noted(&[GroupId(7)]).served(ScrubKind::Light, 1, &nothing));
    // and a pool with a group placed is never served by figures that count nothing
    for kind in ScrubKind::ALL {
        assert!(!ScrubFigures::default().served(kind, 1, &one), "{kind:?}");
    }
}

/// A tally's sum wraps, and tallies add up to the tally of every group they counted, whichever
/// way they are grouped (item 491)
#[test]
fn group_tallies_add_up_wrapping() {
    // two groups whose ids overflow a sum
    let mut whole = GroupTally::default();
    whole.add(GroupId(u64::MAX));
    whole.add(GroupId(2));
    assert_eq!(whole, GroupTally { count: 2, sum: 1 });
    // the same groups counted by two members and added up
    let (mut one, mut two) = (GroupTally::default(), GroupTally::default());
    one.add(GroupId(u64::MAX));
    two.add(GroupId(2));
    one.absorb(&two);
    assert_eq!(one, whole);
    // nothing counted is empty, and anything counted is not
    assert!(GroupTally::default().is_empty());
    assert!(!whole.is_empty());
    // figures with no group noted still serialize as they did, and a tally round trips
    assert!(!serde_json::to_string(&ScrubFigures::default()).unwrap().contains("counted"));
    let figures = ScrubFigures {
        counted: whole,
        ..ScrubFigures::default()
    };
    let written = serde_json::to_string(&figures).unwrap();
    assert_eq!(serde_json::from_str::<ScrubFigures>(&written).unwrap(), figures);
}

/// Taking where the cursors stand from other figures replaces every gauge and the groups counted,
/// and keeps every counter (item 491)
#[test]
fn taking_cursors_keeps_the_counters() {
    // every member's counters, with a stale member's gauges among them
    let mut figures = ScrubFigures {
        light_passes: 4,
        scrubbed: 90,
        corrupt: 2,
        ..noted(&[GroupId(1), GroupId(2)])
    };
    figures.light_pending = 3;
    // the gauges of the members heard from lately
    let fresh = noted(&[GroupId(5)]);
    figures.take_cursors(&fresh);
    assert_eq!((figures.light_passes, figures.scrubbed, figures.corrupt), (4, 90, 2));
    assert_eq!(figures.light_pending, fresh.light_pending);
    assert_eq!(figures.deep_pending, fresh.deep_pending);
    assert_eq!((figures.light_last_ms, figures.deep_last_ms), (fresh.light_last_ms, fresh.deep_last_ms));
    assert_eq!((figures.light_against, figures.deep_against), (fresh.light_against, fresh.deep_against));
    assert_eq!(figures.counted, GroupTally { count: 1, sum: 5 });
}

/// A kind reads as an operator writes it and crosses as its byte
#[test]
fn a_kind_reads_and_crosses() {
    assert_eq!("deep".parse::<ScrubKind>(), Ok(ScrubKind::Deep));
    assert_eq!("Light".parse::<ScrubKind>(), Ok(ScrubKind::Light));
    assert!("weekly".parse::<ScrubKind>().is_err());
    for kind in ScrubKind::ALL {
        assert_eq!(ScrubKind::from_byte(kind.byte()), Some(kind));
    }
    assert_eq!(ScrubKind::from_byte(0), None);
    let mut requests = ScrubRequests::default();
    assert_eq!(requests.ask(ScrubKind::Deep), 1);
    assert_eq!(requests.ask(ScrubKind::Deep), 2);
    assert_eq!(requests.of(ScrubKind::Light), 0);
}

/// A deep pass checks a quarter of a pool's placement groups' parity, rotating, so every group's
/// is checked once every four passes; a policy of one checks every group every pass (F90)
#[test]
fn the_parity_sample_rotates() {
    let policy = ScrubPolicy::default();
    for tablet in [0u16, 7, 0x7ab] {
        for sub in 0..16u16 {
            // once in any four passes in a row
            let checked: Vec<u64> = (1..=4u64).filter(|pass| policy.checks_parity(*pass, tablet, sub)).collect();
            assert_eq!(checked.len(), 1, "tablet {tablet} group {sub}: {checked:?}");
        }
        // a quarter of a tablet's sixteen groups each pass
        let each = (0..16u16).filter(|sub| policy.checks_parity(3, tablet, *sub)).count();
        assert_eq!(each, 4);
    }
    let every = ScrubPolicy {
        parity_every: Some(1),
        ..ScrubPolicy::default()
    };
    assert!((0..16u16).all(|sub| every.checks_parity(5, 1, sub)));
}

/// A request narrowed to a target narrows only a group that has served every request before its
/// run, and one whose earlier request named another target scrubs the whole pool (item 266)
#[test]
fn a_narrowed_request_widens_over_an_unserved_one() {
    let device = super::ScrubTarget::Device(crate::shared::devices::DeviceId(uuid::Uuid::from_u128(7)));
    let other = super::ScrubTarget::Device(crate::shared::devices::DeviceId(uuid::Uuid::from_u128(8)));
    let mut requests = ScrubRequests::default();
    // one narrowed request: every group narrows to it
    assert_eq!(requests.ask_for(ScrubKind::Deep, Some(device)), 1);
    assert_eq!(requests.target_for(ScrubKind::Deep, None), Some(device));
    // a whole one, then a narrowed one before it is served: a group that served neither scrubs
    // the whole pool, and one that served the whole one narrows
    requests.ask_for(ScrubKind::Deep, None);
    assert_eq!(requests.ask_for(ScrubKind::Deep, Some(device)), 3);
    assert_eq!(requests.target_for(ScrubKind::Deep, Some(1)), None);
    assert_eq!(requests.target_for(ScrubKind::Deep, Some(2)), Some(device));
    // the same target again stays in its run; another begins one of its own
    requests.ask_for(ScrubKind::Deep, Some(device));
    assert_eq!(requests.target_for(ScrubKind::Deep, Some(2)), Some(device));
    requests.ask_for(ScrubKind::Deep, Some(other));
    assert_eq!(requests.target_for(ScrubKind::Deep, Some(2)), None);
    assert_eq!(requests.target_for(ScrubKind::Deep, Some(4)), Some(other));
    // the other kind is its own
    assert_eq!(requests.target_for(ScrubKind::Light, None), None);
}

/// A group's figures count the placement groups its last finished pass of each kind judged without
/// a holder, and a finished pass whose count is unknown; they add up as the other gauges do, are
/// taken with the cursors, leave a served scrub served, and figures with nothing short serialize as
/// they did ([F172](../../../../docs/src/features/scrub-shortfall.md))
#[test]
fn figures_count_groups_judged_short_and_passes_that_did_not_count() {
    let requests = ScrubRequests {
        light: 1,
        deep: 1,
        ..ScrubRequests::default()
    };
    // a group whose light pass judged three placement groups short, and whose deep pass finished
    // with its count unknown
    let mut short = finished_light();
    short.light.shortfall = ScrubShortfall {
        short: 0,
        counted: true,
        last: Some(3),
    };
    short.deep = ScrubCursor {
        pass: 1,
        finished: true,
        request: 1,
        served: Some(1),
        last_ms: 400,
        ..ScrubCursor::default()
    };
    // a group whose light pass reached every holder, and whose deep pass never ran
    let mut whole = finished_light();
    whole.light.shortfall.last = Some(0);
    let mut one = ScrubFigures::default();
    one.note_group(GroupId(1), &short, &requests);
    assert_eq!((one.light_short, one.light_uncounted, one.deep_short, one.deep_uncounted), (3, 0, 0, 1));
    assert_eq!((one.short(ScrubKind::Light), one.uncounted(ScrubKind::Deep)), (3, 1));
    // a cursor that never finished a pass is pending, never uncounted
    let mut two = ScrubFigures::default();
    two.note_group(GroupId(2), &whole, &requests);
    assert_eq!((two.light_short, two.light_uncounted, two.deep_short, two.deep_uncounted), (0, 0, 0, 0));
    assert_eq!(two.deep_pending, 1);
    // members' figures add up
    one.absorb(&two);
    assert_eq!((one.light_short, one.light_uncounted, one.deep_short, one.deep_uncounted), (3, 0, 0, 1));
    // a quiet member's are replaced by the members' heard from lately, and its counters kept
    let mut answer = ScrubFigures {
        light_short: 9,
        deep_uncounted: 9,
        corrupt: 4,
        ..ScrubFigures::default()
    };
    answer.take_cursors(&one);
    assert_eq!((answer.light_short, answer.light_uncounted, answer.deep_short, answer.deep_uncounted), (3, 0, 0, 1));
    assert_eq!(answer.corrupt, 4);
    // a light scrub served short of a holder is still served
    let mut placed = GroupTally::default();
    placed.add(GroupId(1));
    placed.add(GroupId(2));
    assert!(one.served(ScrubKind::Light, 1, &placed));
    // figures with nothing short write none of these, as a build before them does, and any are read
    // back
    let written = serde_json::to_string(&two).unwrap();
    for field in ["light_short", "deep_short", "light_uncounted", "deep_uncounted"] {
        assert!(!written.contains(field), "{written}");
    }
    let written = serde_json::to_string(&one).unwrap();
    assert_eq!(serde_json::from_str::<ScrubFigures>(&written).unwrap(), one);
}
