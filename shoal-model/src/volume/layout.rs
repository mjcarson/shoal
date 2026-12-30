//! The layouts the volume model runs
//!
//! W26 names three for the search: three copies on three nodes, three copies on five, and two
//! volumes sharing a pool ([W26](../../../docs/src/future-work/volumes/model.md#the-search)). An
//! attached pool is replicated, never erasure coded
//! ([W17](../../../docs/src/future-work/volumes/writer-lane.md#erasure-coding-not-in-these-gates)), so
//! every layout keeps three copies and `k + f` is two. A node is the failure domain.
//!
//! Every layout is small on purpose: three stripes of two blocks a volume, two of them in the first
//! tract and one in the second, and two placement groups, each kept by a tablet group of its own.
//! Two blocks are the least that tells a label a block from a label a unit; two tracts the least
//! that lets a takeover find one clean and one dirty; two stripes in one group the least that makes
//! a mark a group's rather than a stripe's.

use serde::{Deserialize, Serialize};

use crate::ids::NodeId;
use crate::volume::ids::{BlockIx, GroupIx, PgIx, Pos, SliceId, StripeIx, StripeRef, Tract, VolumeIx};

/// How many stripes every volume has
pub const STRIPES: u8 = 3;

/// How many blocks every stripe has
pub const BLOCKS: u8 = 2;

/// How many tracts every volume's bitmap has
pub const TRACTS: u8 = 2;

/// How many placement groups the pool has, each kept by a tablet group of the stripe table
pub const PGS: u8 = 2;

/// How many positions a placement group has: three copies
pub const WIDTH: usize = 3;

/// How many positions must hold a write before it is acknowledged past a silent one: `k + f`
pub const ACK_FLOOR: usize = 2;

/// The cluster a schedule runs on
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VolumeLayout {
    /// Three nodes of two slices each, one volume; every tablet group on all three nodes
    ThreeOnThree,
    /// Five nodes of one slice each, one volume; every tablet group on nodes 0, 3 and 4, so a
    /// partition can leave the old writer with every position of the first placement group while a
    /// majority of every tablet group stays with the new writer
    ThreeOnFive,
    /// Three on three, with two volumes sharing the pool's placement groups
    TwoVolumes,
}

impl VolumeLayout {
    /// Every layout, in the order the search runs them
    pub const ALL: [VolumeLayout; 3] = [
        VolumeLayout::ThreeOnThree,
        VolumeLayout::ThreeOnFive,
        VolumeLayout::TwoVolumes,
    ];

    /// How many nodes the cluster has
    pub fn nodes(self) -> u8 {
        match self {
            VolumeLayout::ThreeOnThree | VolumeLayout::TwoVolumes => 3,
            VolumeLayout::ThreeOnFive => 5,
        }
    }

    /// How many slices each node serves, one a device
    pub fn slices_per_node(self) -> u8 {
        match self {
            // a second device a node gives a move somewhere to go when every node holds a position
            VolumeLayout::ThreeOnThree | VolumeLayout::TwoVolumes => 2,
            VolumeLayout::ThreeOnFive => 1,
        }
    }

    /// Every node, in order
    pub fn node_ids(self) -> Vec<NodeId> {
        (0..self.nodes()).map(NodeId).collect()
    }

    /// Every slice, in order
    pub fn slices(self) -> Vec<SliceId> {
        (0..self.nodes() * self.slices_per_node())
            .map(SliceId)
            .collect()
    }

    /// The node a slice is on
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    pub fn node_of(self, slice: SliceId) -> NodeId {
        NodeId(slice.0 / self.slices_per_node())
    }

    /// How many volumes share the pool
    pub fn volumes(self) -> u8 {
        match self {
            VolumeLayout::ThreeOnThree | VolumeLayout::ThreeOnFive => 1,
            VolumeLayout::TwoVolumes => 2,
        }
    }

    /// Every volume, in order
    pub fn volume_ids(self) -> Vec<VolumeIx> {
        (0..self.volumes()).map(VolumeIx).collect()
    }

    /// Every stripe of a volume, in order
    pub fn stripe_ids(self) -> Vec<StripeIx> {
        (0..STRIPES).map(StripeIx).collect()
    }

    /// Every block of a stripe, in order
    pub fn block_ids(self) -> Vec<BlockIx> {
        (0..BLOCKS).map(BlockIx).collect()
    }

    /// Every tract of a volume, in order
    pub fn tract_ids(self) -> Vec<Tract> {
        (0..TRACTS).map(Tract).collect()
    }

    /// The tract a stripe is in: a run of whole stripes
    ///
    /// # Arguments
    ///
    /// * `stripe` - The stripe
    pub fn tract_of(self, stripe: StripeIx) -> Tract {
        Tract(stripe.0 * TRACTS / STRIPES)
    }

    /// The stripes a tract covers
    ///
    /// # Arguments
    ///
    /// * `tract` - The tract
    pub fn stripes_in(self, tract: Tract) -> Vec<StripeIx> {
        self.stripe_ids()
            .into_iter()
            .filter(|stripe| self.tract_of(*stripe) == tract)
            .collect()
    }

    /// Every placement group, in order
    pub fn pg_ids(self) -> Vec<PgIx> {
        (0..PGS).map(PgIx).collect()
    }

    /// The placement group a stripe is placed in, the same for every volume
    ///
    /// # Arguments
    ///
    /// * `stripe` - The stripe
    pub fn pg_of(self, stripe: StripeIx) -> PgIx {
        PgIx(stripe.0 % PGS)
    }

    /// Every stripe of every volume placed in a placement group
    ///
    /// # Arguments
    ///
    /// * `pg` - The placement group
    pub fn stripes_of(self, pg: PgIx) -> Vec<StripeRef> {
        let mut stripes = Vec::new();
        // every volume shares the pool's groups, so each has its own stripes in this one
        for volume in self.volume_ids() {
            for stripe in self.stripe_ids() {
                if self.pg_of(stripe) == pg {
                    stripes.push(StripeRef::new(volume, stripe));
                }
            }
        }
        stripes
    }

    /// Every tablet group of the stripe table, in order
    pub fn group_ids(self) -> Vec<GroupIx> {
        self.pg_ids().into_iter().map(|pg| self.group_of(pg)).collect()
    }

    /// The tablet group of the stripe table that keeps a placement group's state
    ///
    /// # Arguments
    ///
    /// * `pg` - The placement group
    pub fn group_of(self, pg: PgIx) -> GroupIx {
        GroupIx(pg.0)
    }

    /// The placement groups a tablet group keeps
    ///
    /// # Arguments
    ///
    /// * `group` - The tablet group
    pub fn pgs_of(self, group: GroupIx) -> Vec<PgIx> {
        self.pg_ids()
            .into_iter()
            .filter(|pg| self.group_of(*pg) == group)
            .collect()
    }

    /// A placement group's positions when the world begins
    ///
    /// # Arguments
    ///
    /// * `pg` - The placement group
    pub fn initial_positions(self, pg: PgIx) -> Vec<SliceId> {
        match (self, pg.0) {
            // each group on all three nodes, on different devices of them
            (VolumeLayout::ThreeOnThree | VolumeLayout::TwoVolumes, 0) => {
                vec![SliceId(0), SliceId(2), SliceId(4)]
            }
            (VolumeLayout::ThreeOnThree | VolumeLayout::TwoVolumes, _) => {
                vec![SliceId(3), SliceId(5), SliceId(1)]
            }
            // the first group on nodes 0 to 2, the second on nodes 2 to 4
            (VolumeLayout::ThreeOnFive, 0) => vec![SliceId(0), SliceId(1), SliceId(2)],
            (VolumeLayout::ThreeOnFive, _) => vec![SliceId(2), SliceId(3), SliceId(4)],
        }
    }

    /// The nodes every tablet group's replicas are on: the volume rows' and the stripe table's
    pub fn replicas(self) -> Vec<NodeId> {
        match self {
            VolumeLayout::ThreeOnThree | VolumeLayout::TwoVolumes => {
                vec![NodeId(0), NodeId(1), NodeId(2)]
            }
            // apart from the first placement group's positions but for node 0, so that a minority
            // side can hold every position of a stripe
            VolumeLayout::ThreeOnFive => vec![NodeId(0), NodeId(3), NodeId(4)],
        }
    }

    /// Every slice a position of a placement group may move to: one on none of the other positions'
    /// nodes, and not already a position
    ///
    /// # Arguments
    ///
    /// * `positions` - The group's positions now
    /// * `pos` - The position that moves
    pub fn move_targets(self, positions: &[SliceId], pos: Pos) -> Vec<SliceId> {
        // the nodes the other positions are on stay distinct from the arrival's
        let others: Vec<NodeId> = positions
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != usize::from(pos.0))
            .map(|(_, slice)| self.node_of(*slice))
            .collect();
        self.slices()
            .into_iter()
            .filter(|slice| !positions.contains(slice))
            .filter(|slice| !others.contains(&self.node_of(*slice)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every layout places each group on three distinct nodes, with somewhere to move each position
    #[test]
    fn every_group_is_on_three_nodes_with_a_move_target() {
        for layout in VolumeLayout::ALL {
            for pg in layout.pg_ids() {
                let positions = layout.initial_positions(pg);
                // three positions on three distinct nodes
                let mut nodes: Vec<NodeId> = positions.iter().map(|s| layout.node_of(*s)).collect();
                nodes.sort();
                nodes.dedup();
                assert_eq!(nodes.len(), WIDTH, "{layout:?} {pg:?}");
                // and every position can move somewhere
                for pos in 0..WIDTH {
                    assert!(
                        !layout.move_targets(&positions, Pos(pos as u8)).is_empty(),
                        "{layout:?} {pg:?} position {pos}"
                    );
                }
            }
            // every stripe is in a tract and a group, and two stripes share the first tract
            assert_eq!(layout.stripes_in(Tract(0)).len(), 2);
            assert_eq!(layout.stripes_in(Tract(1)).len(), 1);
        }
    }

    /// Five nodes leave a minority side that holds every position of the first group
    #[test]
    fn five_nodes_can_cut_a_group_from_its_tablet_majority() {
        let layout = VolumeLayout::ThreeOnFive;
        let side: Vec<NodeId> = layout
            .initial_positions(PgIx(0))
            .iter()
            .map(|slice| layout.node_of(*slice))
            .collect();
        // the tablet groups' replicas on that side are fewer than half
        let held = layout.replicas().iter().filter(|n| side.contains(n)).count();
        assert!(held * 2 < layout.replicas().len());
    }
}
