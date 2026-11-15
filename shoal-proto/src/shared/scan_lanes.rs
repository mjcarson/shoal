//! A scan's tablets dealt once to a lane a member, and a member out of tablets taking from the others'
//! ([X38](../../../docs/src/future-work/scans/copies-two-ways.md),
//! [W6](../../../docs/src/future-work/scans/distribution.md#choosing-copies))
//!
//! Every tablet a scan reads is dealt once, at its start, to a lane of one member holding a copy of it,
//! the member dealt the fewest so far taking it, so each member's lane holds an even share. A member's
//! streams read its own lane from the front; once it is empty a member takes a tablet from the back of
//! the longest other lane holding one it may read, the end that lane's own streams reach last. Which
//! copies a tablet is dealt to and taken by is [`Prefer`]'s: followers then leaders unless a scan names
//! another, so a scan leaves its groups' leaders their writes and strong reads.
//!
//! Pure: no runtime, no clock, no randomness of its own. A caller supplies the order tablets are dealt
//! in and the draw a tie is broken by, so the bench's driver deals by its run's seed and a client's by
//! its scan's id, and the same inputs deal the same lanes.
//!
//! # Invariants
//!
//! **Every tablet is dealt to exactly one lane**, and a take moves it out of the lane it is in, so a
//! tablet is held by one stream at a time.
//!
//! **A member never takes a tablet it holds no copy of**, unless the tablet has no copy anyone can ask,
//! which any member may take so its refusal says why.

use std::collections::VecDeque;

/// Which of a tablet's voter copies a scan reads it from
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Prefer {
    /// A follower, its leader only where no follower can be asked; a member out of tablets takes one
    /// it follows from anywhere before one it leads ([X38](../../../docs/src/future-work/scans/copies-two-ways.md))
    #[default]
    Followers,
    /// Its leader, a follower only where its leader cannot be asked: what preferring followers is
    /// worth is measured beside this ([W12](../../../docs/src/future-work/scans/performance.md))
    Leaders,
    /// Any copy alike, its leader as much as a follower
    Voters,
}

impl Prefer {
    /// The passes a member out of tablets takes from the others' lanes in: whether the copy it takes
    /// a tablet by must follow, must lead, or either, in order
    fn passes(self) -> &'static [Option<bool>] {
        match self {
            Prefer::Followers => &[Some(true), Some(false)],
            Prefer::Leaders => &[Some(false), Some(true)],
            Prefer::Voters => &[None],
        }
    }

    /// Whether a copy is one a tablet is dealt to first
    ///
    /// # Arguments
    ///
    /// * `holder` - The copy
    fn deals_to(self, holder: &Holder) -> bool {
        match self {
            Prefer::Followers => holder.follows,
            Prefer::Leaders => !holder.follows,
            Prefer::Voters => true,
        }
    }
}

impl std::str::FromStr for Prefer {
    type Err = String;

    /// A choice by its name
    ///
    /// # Arguments
    ///
    /// * `raw` - The name
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "followers" => Ok(Prefer::Followers),
            "leaders" => Ok(Prefer::Leaders),
            "voters" => Ok(Prefer::Voters),
            other => Err(format!("{other:?} is not followers, leaders or voters")),
        }
    }
}

/// One copy of a tablet a scan may read: the member holding it, by its index among the scan's, and
/// whether it follows, so is not the leader the scan's routes prefer for its group
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Holder {
    /// The member, by its index among the scan's
    pub member: usize,
    /// Whether its copy follows
    pub follows: bool,
}

/// What a lane holds: a tablet the scan has still to read, and the copies it may be read by
pub trait Dealt {
    /// Its copies the scan can ask, as its routes were when it was dealt; none when it can ask none
    fn holders(&self) -> &[Holder];

    /// Whether a member may take this tablet up: it holds a copy, one that follows or leads as
    /// `follows` asks when it names one; any member, when the tablet has no copy it can ask
    ///
    /// # Arguments
    ///
    /// * `member` - The member, by its index among the scan's
    /// * `follows` - Whether its copy must follow, lead, or either
    fn takeable_by(&self, member: usize, follows: Option<bool>) -> bool {
        self.holders().is_empty()
            || self
                .holders()
                .iter()
                .any(|holder| holder.member == member && follows.is_none_or(|follows| holder.follows == follows))
    }
}

/// Deal every tablet once to the lane of a member holding a copy of it, in the order given, so each
/// member's lane holds an even share
///
/// A tablet goes to the eligible member dealt the fewest so far, a tie broken by the lowest draw
/// `tie` gives the tablet and the member. Its copies [`Prefer`] deals to first are eligible, every copy
/// when it has none of them, and every member when it has no copy the scan can ask.
///
/// # Arguments
///
/// * `order` - The tablets, in the order they are dealt
/// * `holders` - Each tablet's copies the scan can ask
/// * `members` - How many members there are
/// * `prefer` - Which copies are dealt to first
/// * `tie` - The draw a tie between members is broken by, for a tablet and a member
/// * `make` - What a lane holds for a tablet and its copies
pub fn deal<T>(
    order: &[u16],
    holders: impl Fn(u16) -> Vec<Holder>,
    members: usize,
    prefer: Prefer,
    tie: impl Fn(u16, usize) -> u64,
    mut make: impl FnMut(u16, Vec<Holder>) -> T,
) -> Vec<VecDeque<T>> {
    let mut lanes: Vec<VecDeque<T>> = (0..members).map(|_| VecDeque::new()).collect();
    let mut dealt = vec![0usize; members];
    for &tablet in order {
        let holders = holders(tablet);
        // the members it may be dealt to: the copies the choice prefers, every copy else
        let mut eligible: Vec<usize> = holders
            .iter()
            .filter(|holder| prefer.deals_to(holder) && holder.member < members)
            .map(|holder| holder.member)
            .collect();
        if eligible.is_empty() {
            eligible = holders
                .iter()
                .filter(|holder| holder.member < members)
                .map(|holder| holder.member)
                .collect();
        }
        if eligible.is_empty() {
            eligible = (0..members).collect();
        }
        // the one dealt the fewest so far, a draw breaking a tie
        let Some(to) = eligible
            .into_iter()
            .min_by_key(|member| (dealt[*member], tie(tablet, *member)))
        else {
            continue;
        };
        dealt[to] += 1;
        lanes[to].push_back(make(tablet, holders));
    }
    lanes
}

/// The next tablet a member's stream reads, and whether it was another member's: the first of its own
/// lane that fits, else one it may take from the back of the longest other lane holding one that fits
///
/// The passes over the others' lanes are [`Prefer`]'s: under followers a member takes a tablet it
/// follows from any lane before one it leads. The back of a lane is what its own streams reach last;
/// lanes of one length are looked at by their member's index. `fits` narrows what a stream may take,
/// such as the tablets its own executor hosts; one that always fits takes the front of its own lane.
///
/// # Arguments
///
/// * `lanes` - Every member's lane
/// * `member` - The member, by its index among the scan's
/// * `prefer` - Which copies it takes by first
/// * `fits` - Whether the stream may read a tablet
pub fn take<T: Dealt>(
    lanes: &mut [VecDeque<T>],
    member: usize,
    prefer: Prefer,
    fits: impl Fn(&T) -> bool,
) -> Option<(T, bool)> {
    // its own share first
    if let Some(lane) = lanes.get_mut(member) {
        if let Some(at) = lane.iter().position(&fits) {
            return lane.remove(at).map(|dealt| (dealt, false));
        }
    }
    // then the others, the longest first, the lowest index breaking a tie
    let mut others: Vec<usize> = (0..lanes.len())
        .filter(|other| *other != member && !lanes[*other].is_empty())
        .collect();
    others.sort_by_key(|other| (std::cmp::Reverse(lanes[*other].len()), *other));
    for follows in prefer.passes() {
        for other in &others {
            if let Some(at) = lanes[*other]
                .iter()
                .rposition(|dealt| dealt.takeable_by(member, *follows) && fits(dealt))
            {
                return lanes[*other].remove(at).map(|dealt| (dealt, true));
            }
        }
    }
    None
}

/// How many of a scan's streams each member gets: `streams` shared out by its shards, rounded to the
/// nearest, at least one a member
///
/// # Arguments
///
/// * `streams` - How many pages the scan keeps in flight
/// * `shards` - Each member's shards
#[must_use]
pub fn share_streams(streams: usize, shards: &[usize]) -> Vec<usize> {
    let total = shards.iter().sum::<usize>().max(1);
    shards
        .iter()
        .map(|mine| ((streams * mine + total / 2) / total).max(1))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{deal, take, Dealt, Holder, Prefer};
    use std::collections::VecDeque;

    /// A tablet in a lane, for these tests
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Tablet {
        /// Its id
        id: u16,
        /// Its copies
        holders: Vec<Holder>,
    }

    impl Dealt for Tablet {
        /// Its copies
        fn holders(&self) -> &[Holder] {
            &self.holders
        }
    }

    /// A tablet and its copies, each a member and whether it follows
    ///
    /// # Arguments
    ///
    /// * `id` - The tablet
    /// * `holders` - Its copies
    fn tablet(id: u16, holders: &[(usize, bool)]) -> Tablet {
        Tablet {
            id,
            holders: holders
                .iter()
                .map(|(member, follows)| Holder {
                    member: *member,
                    follows: *follows,
                })
                .collect(),
        }
    }

    /// A member whose lane is empty takes a tablet it follows from the back of the longest other lane
    /// holding one, then one it leads only once none it follows waits anywhere, and never one it holds
    /// no copy of; a tablet it put back is its own again (X38,
    /// [W6](../../../docs/src/future-work/scans/distribution.md#acceptance-tests))
    #[test]
    fn a_member_out_of_tablets_takes_one_it_follows_before_one_it_leads() {
        let mut lanes = vec![
            VecDeque::new(),
            VecDeque::from([
                tablet(20, &[(0, false), (1, true)]),
                tablet(21, &[(0, true), (1, false)]),
                tablet(23, &[(1, true), (2, false)]),
            ]),
            VecDeque::from([tablet(22, &[(0, false), (2, true)])]),
        ];
        let mut taken = Vec::new();
        while let Some((dealt, from_another)) = take(&mut lanes, 0, Prefer::Followers, |_| true) {
            assert!(from_another, "member zero's own lane is empty");
            taken.push(dealt.id);
        }
        // the one it follows first, from the longest lane's back, then the ones it leads, longest
        // lane first; never the one it holds no copy of
        assert_eq!(taken, vec![21, 20, 22]);
        assert_eq!(lanes[1].iter().map(|dealt| dealt.id).collect::<Vec<_>>(), vec![23]);
        // put back on its own lane, a tablet is taken from its front as its own
        lanes[0].push_back(tablet(21, &[(0, true), (1, false)]));
        let (own, from_another) = take(&mut lanes, 0, Prefer::Followers, |_| true).expect("its own lane");
        assert_eq!((own.id, from_another), (21, false));
        // leaders take the other way round, and voters the back of the longest lane whatever leads
        let fresh = || {
            vec![
                VecDeque::new(),
                VecDeque::from([tablet(20, &[(0, false), (1, true)]), tablet(21, &[(0, true), (1, false)])]),
            ]
        };
        let mut led = fresh();
        assert_eq!(take(&mut led, 0, Prefer::Leaders, |_| true).map(|(dealt, _)| dealt.id), Some(20));
        let mut any = fresh();
        assert_eq!(take(&mut any, 0, Prefer::Voters, |_| true).map(|(dealt, _)| dealt.id), Some(21));
    }

    /// A stream narrowed to what its executor hosts takes the first of its own lane that fits, and from
    /// another's the last that fits
    #[test]
    fn a_stream_takes_only_what_fits_it() {
        let mut lanes = vec![
            VecDeque::from([tablet(1, &[(0, true)]), tablet(2, &[(0, true)])]),
            VecDeque::from([tablet(3, &[(0, true), (1, false)]), tablet(4, &[(0, true), (1, false)])]),
        ];
        let even = |dealt: &Tablet| dealt.id % 2 == 0;
        assert_eq!(take(&mut lanes, 0, Prefer::Followers, even).map(|(dealt, _)| dealt.id), Some(2));
        assert_eq!(take(&mut lanes, 0, Prefer::Followers, even).map(|(dealt, _)| dealt.id), Some(4));
        assert!(take(&mut lanes, 0, Prefer::Followers, even).is_none());
        assert_eq!(lanes[0].len() + lanes[1].len(), 2);
    }

    /// Every tablet is dealt once, the lanes even, each to the copy its choice prefers where one can be
    /// asked, and the same inputs deal the same lanes
    #[test]
    fn every_tablet_is_dealt_once_to_the_copies_its_choice_prefers() {
        // three members, each tablet's leader the tablet modulo three and the next two its followers
        let holders = |tablet: u16| {
            let leader = usize::from(tablet) % 3;
            (0..3)
                .map(|offset| Holder {
                    member: (leader + offset) % 3,
                    follows: offset != 0,
                })
                .collect::<Vec<_>>()
        };
        let order: Vec<u16> = (0..999).collect();
        let tie = |tablet: u16, member: usize| (u64::from(tablet) * 31 + member as u64 * 17) % 101;
        for prefer in [Prefer::Followers, Prefer::Leaders, Prefer::Voters] {
            let lanes = deal(&order, holders, 3, prefer, tie, |id, holders| Tablet { id, holders });
            let lens: Vec<usize> = lanes.iter().map(VecDeque::len).collect();
            assert_eq!(lens.iter().sum::<usize>(), order.len(), "{prefer:?}");
            assert!(lens.iter().max().unwrap() - lens.iter().min().unwrap() <= 1, "{prefer:?}: {lens:?}");
            for (member, lane) in lanes.iter().enumerate() {
                for dealt in lane {
                    let leads = usize::from(dealt.id) % 3 == member;
                    match prefer {
                        Prefer::Followers => assert!(!leads, "{} dealt to its leader", dealt.id),
                        Prefer::Leaders => assert!(leads, "{} dealt to a follower", dealt.id),
                        Prefer::Voters => {}
                    }
                }
            }
            assert_eq!(lanes, deal(&order, holders, 3, prefer, tie, |id, holders| Tablet { id, holders }));
        }
    }
}
