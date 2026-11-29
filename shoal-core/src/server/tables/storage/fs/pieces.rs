//! Where a merge's writes land in a partition in pieces, found by probing the pieces' first keys
//! ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
//!
//! A sorted partition past a record's bound is a base and the pieces its rows continue in, each piece
//! the rows from its first sort key up to the next piece's ([F133](../../../../../../docs/src/features/bounded-records.md)).
//! The map names each piece's record and size but no key of it, so a merge that rewrites only the pieces
//! its batch lands in learns where each piece begins by reading it. A write at a place lands in the last
//! piece whose first place is at or before it, the base for anything before every piece, and only a
//! piece's first place is needed for that, never its last.
//!
//! The search reads a piece only when the places left to place span it, splitting them at each piece it
//! reads, so a batch landing in few pieces reads about the logarithm of the partition's records for each.

use std::collections::BTreeMap;
use std::future::Future;

/// The first place of every piece a search read, which is all a merge needs to place its writes and cut
/// its fragments
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Probed<P> {
    /// Each piece read and its first place, ascending by piece and so by place; the base is never read
    firsts: Vec<(usize, P)>,
}

impl<P: Ord + Clone> Probed<P> {
    /// The pieces' first places a merge read every piece for, the base's left out
    ///
    /// Refuses first places that do not rise with their pieces, which no merge's cut writes: a merge of
    /// such a partition rewrites it whole.
    ///
    /// # Arguments
    ///
    /// * `firsts` - Each piece after the base and its first place, in any order
    #[must_use]
    pub(crate) fn of(mut firsts: Vec<(usize, P)>) -> Option<Self> {
        // in piece order, each piece after the base
        firsts.sort_unstable_by_key(|(piece, _)| *piece);
        let rising = firsts
            .windows(2)
            .all(|pair| pair[0].0 < pair[1].0 && pair[0].1 < pair[1].1);
        let no_base = firsts.first().is_none_or(|(piece, _)| *piece > 0);
        (rising && no_base).then_some(Probed { firsts })
    }

    /// The piece a place lands in: the read piece with the greatest first place at or before it, or the
    /// base before every one
    ///
    /// Exact for every place the search was given, since the search reads the pieces either side of the
    /// one each such place lands in.
    ///
    /// # Arguments
    ///
    /// * `place` - A place the search was given
    #[must_use]
    pub(crate) fn piece_of(&self, place: &P) -> usize {
        // how many read pieces begin at or before the place
        let at = self.firsts.partition_point(|(_, first)| first <= place);
        // the last of them, or the base when none does
        at.checked_sub(1).map_or(0, |last| self.firsts[last].0)
    }

    /// The places a fragment is cut at so each part lands in one piece: every read piece's first place
    #[must_use]
    pub(crate) fn cuts(&self) -> Vec<P> {
        // ascending, as a cut takes them
        self.firsts.iter().map(|(_, first)| first.clone()).collect()
    }

    /// The piece the part of a fragment cut at [`Probed::cuts`] lands in: the base for its rows before
    /// every cut, then the piece each cut begins
    ///
    /// # Arguments
    ///
    /// * `part` - The part's place among the cut's parts, from zero
    #[must_use]
    pub(crate) fn part_piece(&self, part: usize) -> usize {
        // the first part is before every read piece, each later one in the piece its cut begins
        part.checked_sub(1).map_or(0, |cut| self.firsts[cut].0)
    }

    /// How many pieces the search read, which its tests hold to its bound
    #[cfg(test)]
    #[must_use]
    pub(crate) fn read(&self) -> usize {
        self.firsts.len()
    }
}

/// Find which of a partition's pieces each place lands in, reading a piece's first place only when the
/// places left to place span it
///
/// Answers none when a piece it read holds no row, or the first places do not rise, since no merge's cut
/// writes either and the partition is then merged whole.
///
/// # Arguments
///
/// * `pieces` - How many records the partition is in, its base among them
/// * `places` - The places to place, ascending and distinct
/// * `probe` - Read one piece, by its place among the records from the base at zero, and answer its first
///   place, or none for a record that holds no row
pub(crate) async fn search<P, F, Fut, E>(pieces: usize, places: &[P], mut probe: F) -> Result<Option<Probed<P>>, E>
where
    P: Ord + Clone,
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = Result<Option<P>, E>>,
{
    debug_assert!(places.windows(2).all(|pair| pair[0] < pair[1]), "places are ascending and distinct");
    // the first place of every piece read, and the spans of pieces still to search with the places in them
    let mut firsts: BTreeMap<usize, P> = BTreeMap::new();
    let mut spans = vec![(0usize, pieces, 0usize, places.len())];
    while let Some((low, high, from, to)) = spans.pop() {
        // a span with no place left in it, or one piece, needs nothing read
        if from == to || high - low <= 1 {
            continue;
        }
        // its middle piece's first place, read once
        let middle = low + (high - low) / 2;
        let first = match firsts.get(&middle) {
            Some(first) => first.clone(),
            None => {
                let Some(first) = probe(middle).await? else {
                    return Ok(None);
                };
                firsts.insert(middle, first.clone());
                first
            }
        };
        // the places before it lie in the pieces below it, and the rest in it or above
        let split = from + places[from..to].partition_point(|place| *place < first);
        spans.push((middle, high, split, to));
        spans.push((low, middle, from, split));
    }
    // what was read, held to rise with its pieces
    Ok(Probed::of(firsts.into_iter().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::collections::BTreeSet;

    /// A small seeded generator, so each seed draws the same pieces and places on every run
    struct Draws(u64);

    impl Draws {
        /// The next draw below a bound
        ///
        /// # Arguments
        ///
        /// * `bound` - One past the largest draw
        fn below(&mut self, bound: u64) -> u64 {
            // splitmix64
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut mixed = self.0;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (mixed ^ (mixed >> 31)) % bound.max(1)
        }
    }

    /// The piece a place lies in by every piece's first place, the base for anything before them all
    ///
    /// # Arguments
    ///
    /// * `firsts` - Every piece's first place, the base's included
    /// * `place` - The place
    fn truth(firsts: &[u64], place: u64) -> usize {
        firsts.partition_point(|first| *first <= place).saturating_sub(1)
    }

    /// Search a partition of pieces whose first places are given, counting the pieces read
    ///
    /// # Arguments
    ///
    /// * `firsts` - Every piece's first place, the base's included
    /// * `places` - The places to place
    fn searched(firsts: &[u64], places: &[u64]) -> (Probed<u64>, usize) {
        let reads = Cell::new(0usize);
        let found = futures::executor::block_on(search::<u64, _, _, ()>(firsts.len(), places, |piece| {
            reads.set(reads.get() + 1);
            assert!(piece > 0 && piece < firsts.len(), "piece {piece} of {} was read", firsts.len());
            std::future::ready(Ok(Some(firsts[piece])))
        }))
        .expect("a search of pieces that read")
        .expect("first places that rise");
        (found, reads.get())
    }

    /// Every place lands in the last piece whose first place is at or before it, whatever the pieces and
    /// places, and the search reads no more than the logarithm of the pieces for each piece a place lands
    /// in
    #[test]
    fn every_place_lands_in_its_piece_within_its_reads() {
        for seed in 0..400 {
            let mut draws = Draws(seed);
            // a partition in 2 to 945 records, each piece's first place past the one before it
            let pieces = 2 + draws.below(944) as usize;
            let mut firsts = Vec::with_capacity(pieces);
            let mut first = draws.below(100);
            for _ in 0..pieces {
                firsts.push(first);
                first += 1 + draws.below(50);
            }
            // a few places or many, clustered at the end or spread, some before every piece and past the last
            let count = 1 + draws.below(if seed % 3 == 0 { 400 } else { 6 }) as usize;
            let span = first + 100;
            let clustered = seed % 2 == 0;
            let places: BTreeSet<u64> = (0..count)
                .map(|_| {
                    if clustered {
                        span - 1 - draws.below(120)
                    } else {
                        draws.below(span)
                    }
                })
                .collect();
            let places: Vec<u64> = places.into_iter().collect();
            let (found, reads) = searched(&firsts, &places);
            let touched: BTreeSet<usize> = places.iter().map(|place| truth(&firsts, *place)).collect();
            for place in &places {
                assert_eq!(found.piece_of(place), truth(&firsts, *place), "seed {seed}: place {place}");
            }
            // each piece a place lands in is reached down one path of the search, at most ceil(log2 n) reads
            let depth = usize::try_from(pieces.next_power_of_two().trailing_zeros()).expect("a small depth");
            assert!(
                reads <= touched.len() * depth,
                "seed {seed}: {reads} reads for {} pieces of {pieces}",
                touched.len()
            );
            assert!(reads <= pieces - 1, "seed {seed}: the base is never read and no piece twice");
            assert_eq!(found.read(), reads);
        }
    }

    /// One write at the end of a partition in 85 records reads seven pieces, not 84
    #[test]
    fn an_append_reads_the_logarithm_of_its_pieces() {
        let firsts: Vec<u64> = (0..85).map(|piece| piece * 100).collect();
        let (found, reads) = searched(&firsts, &[9_000]);
        assert_eq!(found.piece_of(&9_000), 84);
        assert_eq!(reads, 7);
    }

    /// A fragment cut at the read pieces' first places has every part in one piece: the parts holding
    /// rows land in the pieces their places do
    #[test]
    fn a_cut_fragments_parts_land_in_the_pieces_its_places_do() {
        for seed in 0..200 {
            let mut draws = Draws(seed + 1_000);
            let pieces = 2 + draws.below(200) as usize;
            let firsts: Vec<u64> = (0..pieces as u64).map(|piece| piece * 10).collect();
            let places: BTreeSet<u64> = (0..1 + draws.below(20)).map(|_| draws.below(pieces as u64 * 10 + 20)).collect();
            let places: Vec<u64> = places.into_iter().collect();
            let (found, _) = searched(&firsts, &places);
            // each place's part, the cuts it lies past
            let cuts = found.cuts();
            for place in &places {
                let part = cuts.partition_point(|cut| cut <= place);
                assert_eq!(found.part_piece(part), truth(&firsts, *place), "seed {seed}: place {place}");
            }
        }
    }

    /// A piece read with no row, or first places that do not rise, are no partition a merge's cut wrote, and
    /// leave the merge to rewrite it whole
    #[test]
    fn pieces_no_cut_wrote_are_refused() {
        let empty = futures::executor::block_on(search::<u64, _, _, ()>(8, &[5], |_| std::future::ready(Ok(None))));
        assert_eq!(empty, Ok(None));
        let falling = futures::executor::block_on(search::<u64, _, _, ()>(8, &[1, 99], |piece| {
            std::future::ready(Ok(Some(100 - piece as u64)))
        }));
        assert_eq!(falling, Ok(None));
        assert!(Probed::of(vec![(0, 1u64)]).is_none(), "the base is never read");
    }
}
