//! The tablet map: what every shard and every client holds of the cluster
//!
//! Built by the control thread from the applied control state on every version that moved,
//! pushed whole to every shard as an `Arc`, and handed to every subscribed client as a
//! [`TopologyFrame`] ([C4](../../../docs/src/distributed/tablet-map.md),
//! [F39](../../../docs/src/features/membership.md)). At M3 it is an ordered node list and a
//! rule rather than a table of tablets: tablet `t` belongs to `placement[t % N]` and, on that
//! node, to shard `(t / N) % shards`, which is the rule every ring is built from and the reason
//! a push is a few hundred bytes. Since [F45](../../../docs/src/features/replica-migration.md)
//! a replica set that moved is a [`DataConfiguration`] carried beside the rule: the rule is the
//! default and a configuration overrides it for exactly its tablets, so a map with no moves
//! behind it is still the list and the rule.
//!
//! # Invariants
//!
//! **A map is installed whole or not at all.** A shard holds one `Arc<TabletMap>` and swaps it
//! for a newer one between two messages; nothing ever reads a map with half its members in it,
//! and a version at or below the installed one is ignored rather than merged.
//!
//! **Admission and readiness read one function on one map.** Whether a default write is
//! accepted is [`TabletMap::write_admission`], called by the coordinator that admits it and by
//! the readiness view that reports it, on the same `Arc`; the two cannot disagree.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::conf::cluster::{BootstrapPolicy, Consistency, DurationSpec};
use super::control::migrate::{DataConfiguration, MoveRecord};
use super::control::repair::{QuarantinedCopy, RepairRecord};
use super::control::types::{ControlState, MemberHealth, MemberPhase, MemberRole};
use super::hosting::Hosting;
use super::peer::handshake::{Admission, PeerAddr, Verdict};
use super::ring::{Ring, TABLET_COUNT};
use super::shard::ShardContact;
use super::ServerError;
use crate::shared::grants::Grants;
use crate::shared::poolmap::PoolMap;
use crate::shared::pools::ObjectPolicy;
use crate::shared::identity::{ClusterId, GroupId, NodeId, ShardAddr, TableId};
use crate::shared::protocol::admin::{
    ConfiguredSet, MoveSummary, QuarantinedMember, TopologyFrame, TopologyMember,
};
use uuid::Uuid;

/// One member of the cluster, as the map carries it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MapMember {
    /// The node
    pub node: NodeId,
    /// Where clients reach it
    pub client: String,
    /// Where data peers reach it
    pub data: String,
    /// Where control peers reach it
    pub control: String,
    /// How many shards it runs
    pub shards: u16,
    /// Whether it votes
    pub role: MemberRole,
    /// Whether it is joining, up or down
    pub health: MemberHealth,
    /// Which start of it the cluster admitted
    pub incarnation: u64,
    /// The shards that have failed on it, by index
    pub shards_failed: Vec<u16>,
    /// The copies it holds that are quarantined, which reads are routed around
    /// ([F44](../../../docs/src/features/repair.md))
    #[serde(default)]
    pub quarantined: Vec<QuarantinedCopy>,
    /// Whether it is a plain member, leaving, removing or removed
    /// ([F46](../../../docs/src/features/capacity-rebalancing.md))
    #[serde(default)]
    pub phase: MemberPhase,
    /// Its share of the groups' leads against the other voters'; zero means one
    /// ([F58](../../../docs/src/features/weighted-leadership.md))
    #[serde(default)]
    pub lead_weight: u32,
}

impl MapMember {
    /// The one name C3's six-state machine gives this member
    #[must_use]
    pub const fn state_name(&self) -> &'static str {
        match self.phase {
            MemberPhase::Member => self.health.name(),
            other => other.name(),
        }
    }
}

/// Why a default write cannot be admitted right now
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuorumShortfall {
    /// How many members are up
    pub have: u32,
    /// How many the write's consistency needs
    pub need: u32,
}

/// One tablet group a shard hosts: a table over an ordered replica set, and the tablets in it
///
/// Tablets whose replicas land on the same ordered list of shard addresses share one group
/// ([F40](../../../docs/src/features/replication.md)), so at equal shard counts a node hosts
/// `nodes × shards` groups per table rather than a group per tablet - the shape the Q13 spike
/// pointed at, since per-group heartbeats do not coalesce. The leader is preferred on the
/// placement primary, which is the first member.
///
/// The identity is the hash of the table and the members the rule derived at initialization,
/// and a move keeps it: a set that moved has the same identity over different members
/// ([F45](../../../docs/src/features/replica-migration.md)).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupSpec {
    /// The group's identity, the hash of the table and the members the rule first derived
    pub id: GroupId,
    /// The table it serves
    pub table: TableId,
    /// Its members, the primary first
    pub members: Vec<ShardAddr>,
    /// The members a fresh group is initialized with: those the cluster has not tombstoned
    ///
    /// A member a recovery or an expiry tombstoned never votes again, so a group first built
    /// after one - a volatile table's after the survivor restarts - is initialized without it,
    /// or it would wait on a vote that never comes
    /// ([F49](../../../docs/src/features/backup-and-recovery.md)). The primary first.
    pub voters: Vec<ShardAddr>,
    /// The tablets it serves, ascending
    pub tablets: Vec<u16>,
    /// Which of this node's shards hosts it
    pub mine: u16,
    /// Whether this node hosts it as a learner: the destination of a move not yet published
    ///
    /// A learner's shard builds the group so the leader's replication reaches a `Raft`, and
    /// never initializes it or stands for its election
    /// ([F45](../../../docs/src/features/replica-migration.md)).
    pub learner: bool,
    /// The move the group is under, if one is not done
    pub transition: Option<Uuid>,
}

impl GroupSpec {
    /// The member on this node
    #[must_use]
    pub fn me(&self, node: NodeId) -> ShardAddr {
        ShardAddr::new(node, self.mine)
    }

    /// Whether this node's member is the placement primary: the first member that can vote
    #[must_use]
    pub fn is_primary(&self, node: NodeId) -> bool {
        self.voters
            .first()
            .is_some_and(|primary| primary.node == node && primary.shard == self.mine)
    }
}

/// The cluster as every shard holds it
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TabletMap {
    /// How many committed changes the topology has seen
    pub version: u64,
    /// The cluster, or none on a joiner that has not adopted one
    pub cluster: Option<ClusterId>,
    /// The control leader, as the node that built this map knew it
    pub leader: Option<NodeId>,
    /// Every member, by node
    pub members: BTreeMap<NodeId, MapMember>,
    /// The nodes tablets are placed over, in placement order; empty before initialization
    pub placement: Vec<NodeId>,
    /// Whether an operator initialized the placement, rather than the bootstrapper serving alone
    ///
    /// Once it has, every member coordinates the queries it is sent, placed or not
    /// ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md)).
    #[serde(default)]
    pub initialized: bool,
    /// The tables the schema serves, with their stable identities
    pub tables: Vec<(String, TableId)>,
    /// How many replicas each tablet is meant to have
    pub desired_rf: u32,
    /// What a write waits for
    pub write_consistency: Consistency,
    /// What a read is served at
    pub read_consistency: Consistency,
    /// The tables whose reads are served at a level of their own
    /// ([F41](../../../../docs/src/features/read-consistency.md))
    pub table_read_policy: BTreeMap<TableId, Consistency>,
    /// The principals allowed to change the cluster
    pub admins: Vec<String>,
    /// What each principal may do to each table, which every coordinator holds its clients to
    /// ([F77](../../../docs/src/features/authorization.md))
    ///
    /// Shard state only: a client's topology frame never carries it.
    #[serde(default)]
    pub grants: Grants,
    /// The repair operations not yet done on every group, which a group's leader drives
    /// ([F44](../../../docs/src/features/repair.md))
    #[serde(default)]
    pub repairs: Vec<RepairRecord>,
    /// The failover base every tablet group derives its timers from, in milliseconds
    ///
    /// The policy's `primary_failover_after`, carried so every node's groups miss a leader at
    /// the pace the cluster agreed rather than the pace its own file says; zero from a map
    /// built before the field existed, which leaves the node's own setting in force
    /// ([F42](../../../docs/src/features/primary-failover.md)).
    #[serde(default)]
    pub primary_failover_ms: u64,
    /// The replica sets that no longer follow the placement rule, by first tablet ascending
    /// ([F45](../../../docs/src/features/replica-migration.md))
    #[serde(default)]
    pub configurations: Vec<DataConfiguration>,
    /// The move operations not yet done, which the destination learns from and the source
    /// retires under ([F45](../../../docs/src/features/replica-migration.md))
    #[serde(default)]
    pub moves: Vec<MoveRecord>,
    /// The wire version the cluster has activated, which every member has to speak
    /// ([F48](../../../docs/src/features/rolling-compatibility.md))
    #[serde(default = "default_activated_wire")]
    pub activated_wire: u8,
    /// The backup operations not yet done, which a group's leader drives
    /// ([F49](../../../docs/src/features/backup-and-recovery.md))
    #[serde(default)]
    pub backups: Vec<crate::server::control::backup::BackupRecord>,
    /// The restore operations not yet done, which a group's leader drives
    #[serde(default)]
    pub restores: Vec<crate::server::control::backup::RestoreRecord>,
    /// The cluster this one was restored from, whose identities are refused at every door
    #[serde(default)]
    pub restored_from: Option<ClusterId>,
    /// The identities removed for good, which are refused at every door
    #[serde(default)]
    pub tombstones: Vec<NodeId>,
    /// The schema the cluster committed, by its id: a member whose build's lineage does not hold
    /// it is refused at every door ([F93](../../../docs/src/features/operations-and-the-real-cluster.md))
    #[serde(default)]
    pub schema: Option<u64>,
    /// The storage pools and bucket bindings committed at bootstrap, which every shard serves
    /// objects by ([F80](../../../docs/src/features/object-wire.md))
    ///
    /// Shard state only, as the grants are.
    #[serde(default)]
    pub objects: ObjectPolicy,
    /// Every device a pool can place on, as the control group committed them; a standalone node's
    /// own ([S5](../../../docs/src/object-storage/placement.md#the-pool-map),
    /// [F85](../../../docs/src/features/devices-and-pools.md))
    ///
    /// Shard state only, never in a client's frame: a client places nothing.
    #[serde(default)]
    pub pool_map: PoolMap,
}

/// The activated wire version a map from before F48 is read with: the floor
fn default_activated_wire() -> u8 {
    crate::shared::protocol::MIN_PEER_VERSION
}

impl Default for TabletMap {
    /// The map a node holds before its control plane has told it anything
    fn default() -> Self {
        TabletMap {
            version: 0,
            cluster: None,
            leader: None,
            members: BTreeMap::new(),
            placement: Vec::new(),
            initialized: false,
            tables: Vec::new(),
            desired_rf: 0,
            write_consistency: Consistency::Quorum,
            read_consistency: Consistency::One,
            table_read_policy: BTreeMap::new(),
            admins: Vec::new(),
            grants: Grants::default(),
            repairs: Vec::new(),
            primary_failover_ms: 0,
            configurations: Vec::new(),
            moves: Vec::new(),
            activated_wire: crate::shared::protocol::MIN_PEER_VERSION,
            backups: Vec::new(),
            restores: Vec::new(),
            restored_from: None,
            tombstones: Vec::new(),
            schema: None,
            objects: ObjectPolicy::default(),
            pool_map: PoolMap::default(),
        }
    }
}

impl TabletMap {
    /// Build the map from the applied control state
    ///
    /// Before an operator initializes a placement, the bootstrapper's map places every tablet
    /// on itself - a one node placement is exactly the standalone ring - and a joiner's places
    /// nothing, which is what "joins with no tablet authority" means.
    ///
    /// # Arguments
    ///
    /// * `state` - The applied state
    /// * `leader` - The control leader the building node knows, if any
    /// * `tables` - The tables the building node serves, used until the state records them
    #[must_use]
    pub fn from_state(
        state: &ControlState,
        leader: Option<NodeId>,
        tables: &[(String, TableId)],
    ) -> Self {
        let members = state
            .members
            .iter()
            .map(|(node, member)| {
                // a node runs fewer shards than a u16 holds; the ring refuses more
                #[allow(clippy::cast_possible_truncation)]
                let shards = member.record.shards as u16;
                (
                    *node,
                    MapMember {
                        node: *node,
                        client: member.record.client.clone(),
                        data: member.record.data.clone(),
                        control: member.record.control.clone(),
                        shards,
                        role: member.role,
                        health: member.health,
                        incarnation: member.record.incarnation,
                        shards_failed: member.shards_failed.clone(),
                        quarantined: member.quarantined.clone(),
                        phase: member.phase,
                        lead_weight: member.record.lead_weight,
                    },
                )
            })
            .collect();
        // the placement the operator committed, or the bootstrapper alone until one is
        let placement = match (&state.initialized, state.bootstrapper) {
            (Some(nodes), _) => nodes.clone(),
            (None, Some(bootstrapper)) => vec![bootstrapper],
            (None, None) => Vec::new(),
        };
        let policy = state.policy.as_ref();
        TabletMap {
            version: state.topology_version,
            cluster: state.cluster,
            leader,
            members,
            placement,
            initialized: state.initialized.is_some(),
            tables: if state.tables.is_empty() {
                tables.to_vec()
            } else {
                state.tables.clone()
            },
            desired_rf: policy.map_or(0, |policy| policy.replication_factor),
            write_consistency: policy
                .map_or(Consistency::Quorum, |policy| policy.write_consistency),
            read_consistency: policy.map_or(Consistency::One, |policy| policy.read_consistency),
            table_read_policy: state.table_read_policy.clone(),
            admins: policy.map_or_else(Vec::new, |policy| policy.admins.clone()),
            grants: policy.map_or_else(Grants::default, |policy| policy.grants.clone()),
            objects: policy.map_or_else(ObjectPolicy::default, |policy| policy.objects.clone()),
            pool_map: state.pool_map.clone(),
            repairs: state
                .repairs
                .values()
                .filter(|record| !record.is_done())
                .cloned()
                .collect(),
            // truncation cannot happen: a failover base is seconds, not weeks
            #[allow(clippy::cast_possible_truncation)]
            primary_failover_ms: policy.map_or(0, |policy| {
                policy.primary_failover_after.duration().as_millis() as u64
            }),
            configurations: state.configurations.values().cloned().collect(),
            moves: state
                .moves
                .values()
                .filter(|record| !record.is_done())
                .cloned()
                .collect(),
            activated_wire: state.activated_wire(),
            backups: state
                .backups
                .values()
                .filter(|record| !record.is_done())
                .cloned()
                .collect(),
            restores: state
                .restores
                .values()
                .filter(|record| !record.is_done())
                .cloned()
                .collect(),
            restored_from: state.restored_from,
            tombstones: state.tombstones.keys().copied().collect(),
            schema: state.schema.as_ref().map(|schema| schema.id),
        }
    }

    /// Whether a member is up, as this map has it
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    #[must_use]
    pub fn is_up(&self, node: NodeId) -> bool {
        self.members
            .get(&node)
            .is_some_and(|member| member.health == MemberHealth::Up)
    }

    /// Whether a member's copy of a tablet is quarantined for any table
    ///
    /// Routing is per tablet and not per table, so a holder with any table's copy of the tablet
    /// quarantined is routed around for every table; the refusal at the holder is exact
    /// ([F44](../../../docs/src/features/repair.md)).
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    /// * `tablet` - The tablet
    #[must_use]
    pub fn is_quarantined(&self, node: NodeId, tablet: usize) -> bool {
        // truncation cannot happen: a tablet id is twelve bits
        #[allow(clippy::cast_possible_truncation)]
        let tablet = tablet as u16;
        self.members.get(&node).is_some_and(|member| {
            member
                .quarantined
                .iter()
                .any(|copy| copy.tablets.contains(&tablet))
        })
    }

    /// The replica a node holding no copy of a tablet sends to: the first holder that is up
    ///
    /// The primary when it is up, else the next replica that is, else the primary anyway -
    /// health is routing advice, never authority, and a holder that is down gets the query
    /// refused where the link is rather than here. With `avoid` set the answer never names
    /// that node and is none rather than the primary when nobody else is up
    /// ([F42](../../../docs/src/features/primary-failover.md)).
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `avoid` - A holder not to name: the one whose link just went down
    #[must_use]
    pub fn preferred_holder(&self, tablet: usize, avoid: Option<NodeId>) -> Option<ShardAddr> {
        let replicas = self.replicas_of(tablet);
        // a holder whose copy is quarantined is passed over like one that is down
        let up = replicas
            .iter()
            .find(|replica| {
                Some(replica.node) != avoid
                    && self.is_up(replica.node)
                    && !self.is_quarantined(replica.node, tablet)
            })
            .copied();
        match (up, avoid) {
            (Some(holder), _) => Some(holder),
            (None, None) => replicas.first().copied(),
            (None, Some(_)) => None,
        }
    }

    /// Another holder for every partition of a share, when one node holds them all and is up
    ///
    /// For a forward the link never wrote: the share can go to another replica of its
    /// tablets under the same attempt and slot, since nothing was accepted, but only to one
    /// node and one shard that every partition of it lives on. A share whose partitions have
    /// no such holder in common is refused as before
    /// ([F42](../../../docs/src/features/primary-failover.md)).
    ///
    /// # Arguments
    ///
    /// * `partitions` - The partition keys the share covers, as their hashes
    /// * `me` - This node, which holds none of them or the share would not have been forwarded
    /// * `avoid` - The node the share was forwarded to
    #[must_use]
    pub fn alternate_holder(
        &self,
        partitions: &[u64],
        me: NodeId,
        avoid: NodeId,
    ) -> Option<ShardAddr> {
        let mut common: Option<Vec<ShardAddr>> = None;
        for partition in partitions {
            let tablet = Ring::tablet_of(*partition);
            // the holders of this tablet that are up and are neither the one that failed nor us
            let holders: Vec<ShardAddr> = self
                .replicas_of(tablet)
                .into_iter()
                .filter(|replica| {
                    replica.node != avoid
                        && replica.node != me
                        && self.is_up(replica.node)
                        && !self.is_quarantined(replica.node, tablet)
                })
                .collect();
            common = Some(match common {
                None => holders,
                Some(so_far) => so_far
                    .into_iter()
                    .filter(|addr| holders.contains(addr))
                    .collect(),
            });
        }
        common.and_then(|holders| holders.first().copied())
    }

    /// The level a table's reads are served at when a bundle does not say
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    #[must_use]
    pub fn read_level_of(&self, table: TableId) -> Consistency {
        self.table_read_policy
            .get(&table)
            .copied()
            .unwrap_or(self.read_consistency)
    }

    /// One member, if the map knows it
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    #[must_use]
    pub fn member(&self, node: NodeId) -> Option<&MapMember> {
        self.members.get(&node)
    }

    /// The voter a group's lead belongs with, by its members' lead weights
    ///
    /// With every voter at the same weight - a cluster that sets none - it is the placement
    /// primary, which spreads leads evenly and is where [O63](../../../docs/src/appendix/optimizations.md#o63-leadership-never-returns-to-a-groups-placement-primary)
    /// hands them back. Otherwise it is the up voter with the highest weighted rendezvous score
    /// for the group, so each voter leads about its weight's share of the groups it is in, every
    /// node reaches the same answer with nothing shared, and one voter going down moves only
    /// the leads it held ([F58](../../../docs/src/features/weighted-leadership.md)).
    ///
    /// # Arguments
    ///
    /// * `spec` - The group
    #[must_use]
    pub fn preferred_leader(&self, spec: &GroupSpec) -> Option<ShardAddr> {
        // a voter's weight, one when it sets none or is not in the map
        let weight = |node: NodeId| {
            self.members
                .get(&node)
                .map_or(1, |member| member.lead_weight.max(1))
        };
        // the rule a client routes writes by, so the two cannot drift
        // ([F74](../../../docs/src/features/client-routing.md))
        crate::shared::placement::preferred_leader(spec.id, &spec.voters, weight, |node| {
            self.is_up(node)
        })
    }

    /// Where to dial a member and who to expect there
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    #[must_use]
    pub fn peer_addr(&self, node: NodeId) -> Option<PeerAddr> {
        self.members.get(&node).map(|member| PeerAddr {
            node: Some(node),
            data: member.data.clone(),
            control: member.control.clone(),
            shards: member.shards,
        })
    }

    /// How many members are up
    #[must_use]
    pub fn up(&self) -> u32 {
        let up = self
            .members
            .values()
            .filter(|member| member.health == MemberHealth::Up)
            .count();
        u32::try_from(up).unwrap_or(u32::MAX)
    }

    /// How many members a write under the policy needs up
    ///
    /// # Arguments
    ///
    /// * `consistency` - The write's consistency
    #[must_use]
    pub fn quorum_for(&self, consistency: Consistency) -> u32 {
        let copies = self.voting_rf();
        match consistency {
            Consistency::One => 1,
            Consistency::Quorum => copies / 2 + 1,
            Consistency::All => copies.max(1),
        }
    }

    /// How many copies of a tablet can still vote: the desired factor, less every placed
    /// member the cluster has given up on - removed, or tombstoned while its sets are rebuilt
    ///
    /// A member a recovery or an expiry tombstoned is gone from every group it was in, so a
    /// quorum counted against the policy's factor would wait for copies nothing holds. After
    /// a recovery that kept one survivor of three this is one, and the survivor's writes are
    /// admitted by the quorum its groups actually have
    /// ([F49](../../../docs/src/features/backup-and-recovery.md)). A member draining under a
    /// decommission still counts: it is up and its copies vote until each set has moved; and
    /// so does a down member inside its grace, since its copies are still its.
    #[must_use]
    pub fn voting_rf(&self) -> u32 {
        let gone = self
            .placement
            .iter()
            .filter(|node| {
                self.members.get(node).is_some_and(|member| {
                    member.phase == MemberPhase::Removed
                        || (member.phase == MemberPhase::Removing && self.tombstones.contains(node))
                })
            })
            .count();
        let gone = u32::try_from(gone).unwrap_or(u32::MAX);
        self.desired_rf.saturating_sub(gone).max(1)
    }

    /// Whether a default write can be admitted right now, and if not, why
    ///
    /// The one function the coordinator and the readiness view both call. A write under the
    /// cluster's write consistency needs that many members up; a map with no placement admits
    /// nothing, since nothing owns the tablet.
    ///
    /// # Errors
    ///
    /// Says how many are up and how many are needed.
    pub fn write_admission(&self) -> Result<(), QuorumShortfall> {
        let need = self.quorum_for(self.write_consistency);
        let have = self.up();
        if self.placement.is_empty() {
            return Err(QuorumShortfall { have, need });
        }
        if have < need {
            return Err(QuorumShortfall { have, need });
        }
        Ok(())
    }

    /// How many replicas each tablet has: the desired factor or the placement's size,
    /// whichever is smaller; none before a placement
    ///
    /// ~~One under a placement~~ Since [F40](../../../docs/src/features/replication.md) a
    /// placement gives every tablet as many copies as it can up to the policy: three nodes at
    /// a factor of three hold every tablet everywhere, one node at the same factor holds one
    /// copy and reports the gap.
    #[must_use]
    pub fn active_rf(&self) -> u32 {
        crate::shared::placement::active_rf(self.desired_rf, self.placement.len())
    }

    /// The replicas of a tablet under the placement rule alone, the placement primary first
    ///
    /// Tablet `t` lives on `placement[(t + k) % N]` for `k` below the active factor, and on
    /// each of those nodes on shard `(t / N) % shards` - the same shard the primary rule picks,
    /// so a node's replica of a tablet is on the shard that would own it were the node primary
    /// ([F40](../../../docs/src/features/replication.md)). The nodes are distinct by
    /// construction, since the factor never passes the placement's size
    /// ([C4](../../../docs/src/distributed/tablet-map.md)). This is what a group's identity
    /// is minted from; what serves the tablet now is [`TabletMap::replicas_of`].
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn rule_replicas_of(&self, tablet: usize) -> Vec<ShardAddr> {
        // the rule a client routes by, so the two cannot drift
        // ([F74](../../../docs/src/features/client-routing.md))
        crate::shared::placement::rule_replicas(
            tablet,
            &self.placement_counts(),
            self.active_rf() as usize,
        )
    }

    /// The configuration overriding the rule for a tablet, if a move left one
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn configuration_of(&self, tablet: usize) -> Option<&DataConfiguration> {
        // truncation cannot happen: a tablet id is twelve bits
        #[allow(clippy::cast_possible_truncation)]
        let tablet = tablet as u16;
        self.configurations
            .iter()
            .find(|configuration| configuration.covers(tablet))
    }

    /// The move a tablet is under, if one is not done
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn move_of(&self, tablet: usize) -> Option<&MoveRecord> {
        // truncation cannot happen: a tablet id is twelve bits
        #[allow(clippy::cast_possible_truncation)]
        let tablet = tablet as u16;
        self.moves.iter().find(|record| record.covers(tablet))
    }

    /// The member learning a tablet's groups: the destination of a move not yet published
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn learner_of(&self, tablet: usize) -> Option<ShardAddr> {
        self.move_of(tablet)
            .filter(|record| !record.is_queued() && !record.is_published())
            .map(|record| record.to)
    }

    /// The replicas of a tablet, the primary first: the configuration a move left, or the rule
    ///
    /// ~~Tablet `t` lives on `placement[(t + k) % N]`~~ The rule is the default; a replica set
    /// that moved is served by the members its [`DataConfiguration`] names, on the shards it
    /// names, under the identity the rule minted
    /// ([F45](../../../docs/src/features/replica-migration.md)).
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn replicas_of(&self, tablet: usize) -> Vec<ShardAddr> {
        match self.configuration_of(tablet) {
            Some(configuration) => configuration.members.clone(),
            None => self.rule_replicas_of(tablet),
        }
    }

    /// The replica set the rule places a tablet in: the rule's members and every tablet under them
    ///
    /// What a move names: the set's tablets share a configuration and an identity per table,
    /// and are moved together ([F45](../../../docs/src/features/replica-migration.md)).
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn rule_set_of(&self, tablet: usize) -> (Vec<ShardAddr>, Vec<u16>) {
        let rule = self.rule_replicas_of(tablet);
        if rule.is_empty() {
            return (rule, Vec::new());
        }
        let tablets = (0..TABLET_COUNT)
            .filter(|other| self.rule_replicas_of(*other) == rule)
            // truncation cannot happen: a tablet id is twelve bits
            .map(|other| u16::try_from(other).unwrap_or(u16::MAX))
            .collect();
        (rule, tablets)
    }

    /// Every replica set the rule derives, keyed by the rule's members, with the tablets under it
    ///
    /// The sets a group's identity is minted from; a set that moved is still one set here,
    /// under the members the rule named, and its configuration is read beside it.
    fn rule_sets(&self) -> BTreeMap<Vec<ShardAddr>, Vec<u16>> {
        let mut sets: BTreeMap<Vec<ShardAddr>, Vec<u16>> = BTreeMap::new();
        for tablet in 0..TABLET_COUNT {
            let members = self.rule_replicas_of(tablet);
            if !members.is_empty() {
                // truncation cannot happen: a tablet id is twelve bits
                #[allow(clippy::cast_possible_truncation)]
                sets.entry(members).or_default().push(tablet as u16);
            }
        }
        sets
    }

    /// Every replica set as it is served now, with the tablets under it
    ///
    /// The rule's sets overlaid by the configurations the moves left: what a plan reads to
    /// know which members hold which set, and what a tombstone is judged against
    /// ([F46](../../../docs/src/features/capacity-rebalancing.md)). In first-tablet order.
    #[must_use]
    pub fn rule_sets_served(&self) -> Vec<(Vec<ShardAddr>, Vec<u16>)> {
        let mut sets: Vec<(Vec<ShardAddr>, Vec<u16>)> = self
            .rule_sets()
            .into_values()
            .map(|tablets| (self.replicas_of(usize::from(tablets[0])), tablets))
            .collect();
        sets.sort_by_key(|(_, tablets)| tablets[0]);
        sets
    }

    /// The groups a node hosts, one per table and replica set it holds a member of
    ///
    /// Every node computes the same groups from the same map, and a shard builds only the ones
    /// whose members name its own address. Sorted by identity, so two nodes' lists line up.
    /// A set that moved is hosted by its configuration's members under the rule's identity,
    /// and the destination of a move not yet published hosts the set's groups as a learner
    /// ([F45](../../../docs/src/features/replica-migration.md)).
    ///
    /// # Arguments
    ///
    /// * `me` - This node
    #[must_use]
    pub fn replica_groups(&self, me: NodeId) -> Vec<GroupSpec> {
        let mut groups = Vec::new();
        for (rule, tablets) in self.rule_sets() {
            // the set's tablets share one configuration and one move, since both cover whole sets
            let first = usize::from(tablets[0]);
            let members = self.replicas_of(first);
            let voters: Vec<ShardAddr> = members
                .iter()
                .filter(|member| !self.tombstones.contains(&member.node))
                .copied()
                .collect();
            let learner = self.learner_of(first).filter(|learner| learner.node == me);
            let transition = self.move_of(first).map(|record| record.op);
            // this node's member, or the learner's shard when it is the destination
            let mine = match members.iter().find(|member| member.node == me) {
                Some(member) => (member.shard, false),
                None => match learner {
                    Some(learner) => (learner.shard, true),
                    None => continue,
                },
            };
            for (_, table) in &self.tables {
                groups.push(GroupSpec {
                    id: GroupId::of(*table, &rule),
                    table: *table,
                    members: members.clone(),
                    voters: voters.clone(),
                    tablets: tablets.clone(),
                    mine: mine.0,
                    learner: mine.1,
                    transition,
                });
            }
        }
        groups.sort_by_key(|group| group.id);
        groups
    }

    /// Every group of one table, with its members and its tablets
    ///
    /// What a repair or a move record is filled with at apply: the same sets every node builds
    /// its own groups from, over every node rather than one, each under the identity the rule
    /// minted and the members that serve it now
    /// ([F44](../../../docs/src/features/repair.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    #[must_use]
    pub fn groups_of(&self, table: TableId) -> Vec<(GroupId, Vec<ShardAddr>, Vec<u16>)> {
        let mut groups: Vec<(GroupId, Vec<ShardAddr>, Vec<u16>)> = self
            .rule_sets()
            .into_iter()
            .map(|(rule, tablets)| {
                let members = self.replicas_of(usize::from(tablets[0]));
                (GroupId::of(table, &rule), members, tablets)
            })
            .collect();
        groups.sort_by_key(|(id, _, _)| *id);
        groups
    }

    /// Whether a node holds a replica of a tablet
    ///
    /// # Arguments
    ///
    /// * `me` - The node
    /// * `tablet` - The tablet
    #[must_use]
    pub fn holds(&self, me: NodeId, tablet: usize) -> bool {
        self.replicas_of(tablet)
            .iter()
            .any(|member| member.node == me)
    }

    /// Which of a build's tables the cluster has not committed, by the build's table order
    ///
    /// A query of one is refused `UncommittedTable` at the front door, since no group serves it
    /// until an `ExtendSchema` commits it (F93). Empty when every table is committed, which a
    /// build whose schema is the committed one always is, so the door's check is one length load,
    /// and when the map is not initialized, since nothing is uncommitted before a placement
    /// records tables. A shard takes it from the map it starts with as well as from every map
    /// pushed after, or it routes such a query until its first push and answers `StaleTopology`
    /// (item 325).
    ///
    /// # Arguments
    ///
    /// * `names` - The build's tables, in its order
    #[must_use]
    pub fn uncommitted(&self, names: &[&str]) -> Vec<bool> {
        // nothing is committed or uncommitted before a placement records tables
        if !self.initialized {
            return Vec::new();
        }
        // each of the build's tables the committed record does not name
        let flags: Vec<bool> = names
            .iter()
            .map(|name| {
                let id = TableId::of(name);
                !self.tables.iter().any(|(_, committed)| *committed == id)
            })
            .collect();
        // every table committed costs the door one length load
        if flags.iter().any(|flag| *flag) {
            flags
        } else {
            Vec::new()
        }
    }

    /// Whether this node holds tablets: under the placement, under a configuration, or as
    /// the learner of a move
    ///
    /// # Arguments
    ///
    /// * `me` - This node
    #[must_use]
    pub fn places(&self, me: NodeId) -> bool {
        self.routing_counts().iter().any(|(node, _)| *node == me)
    }

    /// Whether a node coordinates the data queries it is sent
    ///
    /// A node a ring names does, and so does every other member once an operator initialized
    /// the placement: it routes with every tablet remote. Before that only the bootstrapper
    /// serves, and a joiner refuses by name
    /// ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md)).
    ///
    /// # Arguments
    ///
    /// * `me` - The node
    #[must_use]
    pub fn coordinates(&self, me: NodeId) -> bool {
        self.places(me) || (self.initialized && !self.placement.is_empty())
    }

    /// Every node a ring names: the placement, then every node a configuration or a move
    /// not yet published brings in that the placement does not, each with its shard count
    ///
    /// A member admitted after the placement was initialized is brought in by a move, and is
    /// routed to from then on ([F45](../../../docs/src/features/replica-migration.md)); it
    /// coordinates queries from its admission, with a ring over this list that names it nowhere
    /// ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md)).
    #[must_use]
    pub fn routing_counts(&self) -> Vec<(NodeId, u16)> {
        let mut counts = self.placement_counts();
        // the nodes the configurations and the moves name, in node order, once each
        let mut extra: Vec<NodeId> = self
            .configurations
            .iter()
            .flat_map(|configuration| configuration.members.iter().map(|member| member.node))
            .chain(
                self.moves
                    .iter()
                    .filter(|record| !record.is_queued())
                    .map(|record| record.to.node),
            )
            .filter(|node| !self.placement.contains(node))
            .collect();
        extra.sort_unstable();
        extra.dedup();
        for node in extra {
            if let Some(member) = self.members.get(&node) {
                counts.push((node, member.shards));
            }
        }
        counts
    }

    /// The placement as the ring builder takes it: each placed node with its shard count
    #[must_use]
    pub fn placement_counts(&self) -> Vec<(NodeId, u16)> {
        self.placement
            .iter()
            .filter_map(|node| self.members.get(node).map(|member| (*node, member.shards)))
            .collect()
    }

    /// The ring this node routes with under the placement, or none if it coordinates nothing
    ///
    /// A node the placement names routes its own tablets to its own executors. A member it
    /// does not name - one admitted after initialization and not yet brought in by a move -
    /// coordinates with every tablet remote, sending each to exactly the slot a placed node
    /// would ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md)).
    /// A joiner before initialization has none.
    ///
    /// # Arguments
    ///
    /// * `me` - This node
    /// * `hosting` - Its slots, executors, and which executor hosts each slot
    ///
    /// # Errors
    ///
    /// Fails if the placement names this node with another slot count.
    pub fn ring_for(&self, me: NodeId, hosting: &Hosting) -> Result<Option<Ring>, ServerError> {
        // every node a ring names, this one included if it is placed
        let counts = self.routing_counts();
        if self.places(me) {
            return Ring::with_placement(hosting, &counts, me).map(Some);
        }
        // a member the placement does not name coordinates over it once it is initialized
        if self.coordinates(me) {
            return Ring::coordinator(hosting, &counts, me).map(Some);
        }
        Ok(None)
    }

    /// The ring this node serves queries with: a tablet it holds a replica of is served locally
    ///
    /// The placement ring routes every tablet to its primary; this one routes a tablet this
    /// node holds a copy of to the shard holding it, and everything else to the primary. A
    /// `One` read is answered from the local copy ([C6](../../../docs/src/distributed/reads.md))
    /// and a write is proposed by it through the group's leader, which the replica knows
    /// whatever the placement says - so an unreachable primary takes no tablet down with it
    /// ([F40](../../../docs/src/features/replication.md)). At a placement of the desired size
    /// every query is served by a local replica.
    ///
    /// A local copy is served by the executor hosting its slot
    /// ([F47](../../../docs/src/features/local-rehome.md)). A member the placement does not
    /// name holds no copy, so every tablet goes to a holder that is up
    /// ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md)).
    ///
    /// # Arguments
    ///
    /// * `me` - This node
    /// * `hosting` - Its slots, executors, and which executor hosts each slot
    ///
    /// # Errors
    ///
    /// Fails as [`TabletMap::ring_for`] does.
    pub fn read_ring_for(
        &self,
        me: NodeId,
        hosting: &Hosting,
    ) -> Result<Option<Ring>, ServerError> {
        // start from the placement ring, or have none before the placement is initialized
        let Some(mut ring) = self.ring_for(me, hosting)? else {
            return Ok(None);
        };
        // the executor hosting one of this node's slots, as the ring indexes it
        //
        // truncation cannot happen: an executor count is bounded by a u16 at the ring
        #[allow(clippy::cast_possible_truncation)]
        let host = |slot: u16| hosting.host_of_slot(slot) as u16;
        for tablet in 0..TABLET_COUNT {
            // a learner's tablet read on its own shard, which only a test asks for, to reach the
            // learner's copy as no route does (Resolved #393)
            if crate::server::faults::reads_learners_here() {
                if let Some(learner) = self.learner_of(tablet).filter(|learner| learner.node == me) {
                    ring.set_owner(tablet, host(learner.shard));
                    continue;
                }
            }
            let replicas = self.replicas_of(tablet);
            // the slot this node's copy is on, if it holds one: the rule's, or the
            // configuration's ([F45](../../../docs/src/features/replica-migration.md))
            let local = replicas
                .iter()
                .find(|replica| replica.node == me)
                .map(|replica| replica.shard);
            // a copy this node holds and may serve is read here; a quarantined one is read
            // elsewhere while another holder is up, and here as the backstop, where the
            // refusal names the quarantine ([F44](../../../docs/src/features/repair.md))
            if let Some(local) = local.filter(|_| !self.is_quarantined(me, tablet)) {
                ring.set_owner(tablet, host(local));
            } else if let Some(holder) = self.preferred_holder(tablet, None) {
                // a tablet this node holds no copy of goes to a holder that is up, which is
                // the primary until the primary is called down
                if holder.node == me {
                    ring.set_owner(tablet, host(holder.shard));
                    continue;
                }
                let contact = ShardContact::Remote {
                    node: holder.node,
                    shard: holder.shard,
                };
                if let Some(index) = ring.index_of(&contact) {
                    ring.set_owner(tablet, index);
                }
            } else if let Some(local) = local {
                ring.set_owner(tablet, host(local));
            }
        }
        Ok(Some(ring))
    }

    /// Point every tablet whose copy on this node is installing at another holder that is up
    ///
    /// A copy installing a snapshot answers nothing until the install ends, and two other
    /// members of its group usually could. A tablet the ring sends to one of this node's own
    /// shards goes to the holder [`TabletMap::preferred_holder`] names without this node
    /// instead, as a tablet this node holds no copy of does; with no other holder up, it
    /// stays, and the copy's refusal says why
    /// ([#184](../../../docs/src/appendix/resolved/installing-copy-reads-elsewhere.md)).
    ///
    /// # Arguments
    ///
    /// * `ring` - The read ring to change
    /// * `me` - This node
    /// * `tablets` - The tablets whose copy here is installing
    pub fn steer_installing(&self, ring: &mut Ring, me: NodeId, tablets: &[usize]) {
        for tablet in tablets {
            // only a tablet served here moves: one already sent elsewhere is where it belongs
            let owner = usize::from(ring.owner(*tablet));
            let local = ring
                .shards
                .get(owner)
                .is_some_and(|info| matches!(info.contact, ShardContact::Local(_)));
            if !local {
                continue;
            }
            // another holder that is up, never this node
            let Some(holder) = self.preferred_holder(*tablet, Some(me)) else {
                continue;
            };
            let contact = ShardContact::Remote {
                node: holder.node,
                shard: holder.shard,
            };
            if let Some(index) = ring.index_of(&contact) {
                ring.set_owner(*tablet, index);
            }
        }
    }

    /// The frame a client is handed
    #[must_use]
    pub fn frame(&self) -> TopologyFrame {
        TopologyFrame {
            cluster: self.cluster.unwrap_or_default(),
            version: self.version,
            leader: self.leader,
            members: self
                .members
                .values()
                .map(|member| TopologyMember {
                    node: member.node,
                    client: member.client.clone(),
                    data: member.data.clone(),
                    control: member.control.clone(),
                    shards: member.shards,
                    role: member.role.name().to_string(),
                    health: member.health.name().to_string(),
                    phase: member.phase.name().to_string(),
                    state: member.state_name().to_string(),
                    incarnation: member.incarnation,
                    shards_failed: member.shards_failed.clone(),
                    quarantined: member
                        .quarantined
                        .iter()
                        .map(|copy| QuarantinedMember {
                            table: copy.table,
                            group: copy.group.0,
                            tablets: copy.tablets.clone(),
                            reason: copy.reason.as_str().to_string(),
                        })
                        .collect(),
                    lead_weight: member.lead_weight,
                })
                .collect(),
            placement: self.placement.clone(),
            desired_rf: self.desired_rf,
            active_rf: self.active_rf(),
            write_consistency: self.write_consistency.as_str().to_string(),
            read_consistency: self.read_consistency.as_str().to_string(),
            tables: self.tables.clone(),
            table_read_policy: self
                .table_read_policy
                .iter()
                .filter_map(|(id, level)| {
                    self.tables
                        .iter()
                        .find(|(_, table)| table == id)
                        .map(|(name, _)| (name.clone(), level.as_str().to_string()))
                })
                .collect(),
            configurations: self
                .configurations
                .iter()
                .map(|configuration| ConfiguredSet {
                    tablets: configuration.tablets.clone(),
                    members: configuration.members.clone(),
                    published_at: configuration.published_at,
                })
                .collect(),
            moves: self
                .moves
                .iter()
                .map(|record| MoveSummary {
                    op: record.op,
                    tablets: record.tablets.clone(),
                    from: record.from,
                    to: record.to,
                    phase: record.phase.name().to_string(),
                })
                .collect(),
            tombstones: self.tombstones.clone(),
        }
    }

    /// The policy the map carries, in the shape the bootstrap wrote it
    ///
    /// # Arguments
    ///
    /// * `base` - The rest of the policy, which the map does not carry
    #[must_use]
    pub fn policy_with(&self, base: &BootstrapPolicy) -> BootstrapPolicy {
        BootstrapPolicy {
            replication_factor: self.desired_rf,
            write_consistency: self.write_consistency,
            read_consistency: self.read_consistency,
            admins: self.admins.clone(),
            grants: self.grants.clone(),
            objects: self.objects.clone(),
            primary_failover_after: if self.primary_failover_ms > 0 {
                DurationSpec::from(Duration::from_millis(self.primary_failover_ms))
            } else {
                base.primary_failover_after.clone()
            },
            ..base.clone()
        }
    }
}

/// The map one executor holds, shared between everything on it that reads the cluster
///
/// A shard's links, its listener and its router all read the same cell, and the shard's
/// message loop is the only writer; the control thread has one of its own.
#[derive(Clone, Default)]
pub struct MapCell {
    /// The installed map
    inner: Rc<RefCell<Arc<TabletMap>>>,
}

impl MapCell {
    /// Hold a map
    ///
    /// # Arguments
    ///
    /// * `map` - The map to start with
    #[must_use]
    pub fn new(map: Arc<TabletMap>) -> Self {
        MapCell {
            inner: Rc::new(RefCell::new(map)),
        }
    }

    /// The installed map
    #[must_use]
    pub fn get(&self) -> Arc<TabletMap> {
        self.inner.borrow().clone()
    }

    /// Install a newer map, ignoring one at or below the installed version
    ///
    /// # Arguments
    ///
    /// * `map` - The map to install
    ///
    /// Returns whether it was installed.
    pub fn install(&self, map: Arc<TabletMap>) -> bool {
        let mut inner = self.inner.borrow_mut();
        if map.version <= inner.version && inner.version != 0 {
            return false;
        }
        *inner = map;
        true
    }
}

impl Admission for MapCell {
    /// Judge a peer against the installed map
    fn judge(&self, node: NodeId, incarnation: u64, shards: u16) -> Verdict {
        let map = self.inner.borrow();
        // a map with nobody in it is a node that has been told nothing yet, which trusts the
        // cluster the hello proved rather than refusing every peer it will ever have
        if map.members.is_empty() {
            return Verdict::Member;
        }
        // a removed identity never comes back, by this door or any other
        // ([F49](../../../docs/src/features/backup-and-recovery.md))
        if map.tombstones.contains(&node)
            || map
                .members
                .get(&node)
                .is_some_and(|member| member.phase == MemberPhase::Removed)
        {
            return Verdict::Removed;
        }
        match map.members.get(&node) {
            None => Verdict::Unknown,
            Some(member) if incarnation < member.incarnation => Verdict::Fenced {
                committed: member.incarnation,
            },
            Some(member) if member.shards != shards => Verdict::ShardCount {
                expected: member.shards,
            },
            Some(_) => Verdict::Member,
        }
    }

    /// The cluster the installed map names
    fn cluster(&self) -> Option<ClusterId> {
        self.inner.borrow().cluster
    }

    /// The wire version the installed map says the cluster activated
    fn activated_wire(&self) -> u8 {
        self.inner.borrow().activated_wire
    }

    /// The cluster the installed map says this one was restored from
    fn restored_from(&self) -> Option<ClusterId> {
        self.inner.borrow().restored_from
    }

    /// The schema the installed map says the cluster committed
    fn committed_schema(&self) -> Option<u64> {
        self.inner.borrow().schema
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::conf::Cluster;
    use crate::server::control::types::{ControlCommand, MemberRecord};
    use std::collections::BTreeSet;

    /// A map names a build's tables it has not committed, and none before it is initialized or once
    /// it commits them all (item 325)
    #[test]
    fn a_map_names_the_tables_a_build_appends_until_they_are_committed() {
        let mut map = TabletMap::default();
        map.tables = vec![("Note".to_string(), TableId::of("Note"))];
        // nothing before a placement records tables
        assert!(map.uncommitted(&["Note", "Clip"]).is_empty());
        // the appended table, once the map is the cluster's
        map.initialized = true;
        assert_eq!(map.uncommitted(&["Note", "Clip"]), vec![false, true]);
        // and nothing once every table is committed
        map.tables.push(("Clip".to_string(), TableId::of("Clip")));
        assert!(map.uncommitted(&["Note", "Clip"]).is_empty());
    }

    /// A member record for tests
    fn record(node: NodeId, shards: usize, incarnation: u64) -> MemberRecord {
        MemberRecord {
            node,
            client: "c".to_string(),
            data: "127.0.0.1:1".to_string(),
            control: "127.0.0.1:2".to_string(),
            control_core: 0,
            control_shared: false,
            shards,
            physical: 0,
            incarnation,
            weight: 0,
            lead_weight: 0,
            failure_domains: std::collections::BTreeMap::new(),
            wire_min: 0,
            wire_max: 0,
            capabilities: 0,
            schema_id: 0,
            schema_lineage: Vec::new(),
            // a test's record says nothing of what it requires, as a build before item 478's does
            requires_auth: None,
            build: String::new(),
        }
    }

    /// A bootstrapped state with the given policy and one member
    fn state_with(policy: crate::server::conf::cluster::BootstrapPolicy) -> (ControlState, NodeId) {
        let mut state = ControlState::default();
        let node = NodeId::mint();
        state.apply(&ControlCommand::Bootstrap {
            cluster: ClusterId::mint(),
            policy,
            member: record(node, 2, 1),
        });
        (state, node)
    }

    /// The quorum rule: One needs one, Quorum a majority of the desired factor, All every one
    #[test]
    fn write_admission_follows_the_policy_and_the_up_count() {
        // one node at the default policy: quorum of three is two, and one is up
        let (state, node) = state_with(Cluster::default().policy());
        let map = TabletMap::from_state(&state, Some(node), &[]);
        assert_eq!(map.quorum_for(Consistency::One), 1);
        assert_eq!(map.quorum_for(Consistency::Quorum), 2);
        assert_eq!(map.quorum_for(Consistency::All), 3);
        assert_eq!(
            map.write_admission(),
            Err(QuorumShortfall { have: 1, need: 2 })
        );
        // the bootstrapper places on itself before any initialization
        assert_eq!(map.placement, vec![node]);
        assert_eq!(map.active_rf(), 1);
        // at rf one, one is enough
        let (state, node) = state_with(Cluster::default().replication_factor(1).policy());
        let map = TabletMap::from_state(&state, Some(node), &[]);
        assert_eq!(map.write_admission(), Ok(()));
        // three up under rf three admits, and a down one is not counted
        let (mut state, node) = state_with(Cluster::default().policy());
        let (b, c) = (NodeId::mint(), NodeId::mint());
        for other in [b, c] {
            state.apply(&ControlCommand::Admit(record(other, 1, 1)));
            state.apply(&ControlCommand::ObserveMember(record(other, 1, 1)));
        }
        let map = TabletMap::from_state(&state, Some(node), &[]);
        assert_eq!(map.up(), 3);
        assert_eq!(map.write_admission(), Ok(()));
        state.apply(&ControlCommand::SetHealth {
            node: c,
            health: MemberHealth::Down,
            incarnation: 1,
            episode: None,
        });
        let map = TabletMap::from_state(&state, Some(node), &[]);
        assert_eq!(map.up(), 2);
        assert_eq!(map.write_admission(), Ok(()));
        state.apply(&ControlCommand::SetHealth {
            node: b,
            health: MemberHealth::Down,
            incarnation: 1,
            episode: None,
        });
        let map = TabletMap::from_state(&state, Some(node), &[]);
        assert_eq!(
            map.write_admission(),
            Err(QuorumShortfall { have: 1, need: 2 })
        );
    }

    /// A joiner holds no tablets before an initialization, and the bootstrapper holds them all
    #[test]
    fn a_joiner_is_unplaced_until_initialized() {
        let (mut state, node) = state_with(Cluster::default().replication_factor(1).policy());
        let joiner = NodeId::mint();
        state.apply(&ControlCommand::Admit(record(joiner, 3, 1)));
        state.apply(&ControlCommand::ObserveMember(record(joiner, 3, 1)));
        let map = TabletMap::from_state(&state, Some(node), &[]);
        assert!(map
            .ring_for(joiner, &Hosting::identity(3))
            .expect("a ring")
            .is_none());
        // before an operator initializes, the bootstrapper serves alone and a joiner refuses
        assert!(!map.initialized);
        assert!(!map.coordinates(joiner));
        assert!(map.coordinates(node));
        let ring = map
            .ring_for(node, &Hosting::identity(2))
            .expect("a ring")
            .expect("the bootstrapper is placed");
        // a one node placement is the standalone ring
        assert_eq!(ring.shards.len(), 2);
        // after initialization both are placed, in the order given
        state.apply(&ControlCommand::Initialize {
            op: uuid::Uuid::new_v4(),
            principal: String::new(),
            expected_version: state.topology_version,
            nodes: vec![joiner, node],
            tables: vec![("Row".to_string(), TableId::of("Row"))],
            buckets: Vec::new(),
            schema: Default::default(),
        });
        let map = TabletMap::from_state(&state, Some(node), &[]);
        assert_eq!(map.placement, vec![joiner, node]);
        assert_eq!(map.placement_counts(), vec![(joiner, 3), (node, 2)]);
        assert!(map
            .ring_for(joiner, &Hosting::identity(3))
            .expect("a ring")
            .is_some());
        // and a node claiming another shard count than the placement's is refused
        assert!(map.ring_for(node, &Hosting::identity(4)).is_err());
        // the frame carries the client endpoints and the tables
        let frame = map.frame();
        assert_eq!(frame.members.len(), 2);
        assert_eq!(frame.tables[0].0, "Row");
        assert_eq!(frame.placement, vec![joiner, node]);
        assert_eq!(frame.write_consistency, "quorum");
    }

    /// A map cell installs only newer versions, and judges peers by what it holds
    #[test]
    fn a_map_cell_installs_newer_maps_and_judges_by_them() {
        let (mut state, node) = state_with(Cluster::default().policy());
        let cell = MapCell::default();
        // an empty cell trusts anybody, which is the joiner before it has been told anything
        assert_eq!(cell.judge(NodeId::mint(), 1, 1), Verdict::Member);
        assert!(cell.install(Arc::new(TabletMap::from_state(&state, None, &[]))));
        assert_eq!(cell.get().version, 1);
        // the same version again is not installed
        assert!(!cell.install(Arc::new(TabletMap::from_state(&state, None, &[]))));
        // a member is judged by its record
        assert_eq!(cell.judge(node, 1, 2), Verdict::Member);
        assert_eq!(cell.judge(node, 0, 2), Verdict::Fenced { committed: 1 });
        assert_eq!(cell.judge(node, 1, 3), Verdict::ShardCount { expected: 2 });
        assert_eq!(cell.judge(NodeId::mint(), 1, 1), Verdict::Unknown);
        // a newer version is installed, an older is not
        let joiner = NodeId::mint();
        state.apply(&ControlCommand::Admit(record(joiner, 1, 1)));
        let newer = Arc::new(TabletMap::from_state(&state, None, &[]));
        assert!(cell.install(newer.clone()));
        assert!(!cell.install(Arc::new(TabletMap {
            version: 1,
            ..(*newer).clone()
        })));
        assert_eq!(cell.get().version, 2);
    }

    /// A placed cluster with nodes of the given shard counts, in placement order
    ///
    /// # Arguments
    ///
    /// * `shards` - Each node's shard count
    /// * `rf` - The desired replication factor
    fn placed(shards: &[usize], rf: u32) -> (TabletMap, Vec<NodeId>) {
        placed_with(shards, rf, &[("Row".to_string(), TableId::of("Row"))])
    }

    /// A placed cluster with nodes of the given shard counts, serving the given tables
    ///
    /// # Arguments
    ///
    /// * `shards` - Each node's shard count
    /// * `rf` - The desired replication factor
    /// * `tables` - The tables the initialization records
    fn placed_with(
        shards: &[usize],
        rf: u32,
        tables: &[(String, TableId)],
    ) -> (TabletMap, Vec<NodeId>) {
        let (mut state, node) = state_with(Cluster::default().replication_factor(rf).policy());
        let mut nodes = vec![node];
        for count in &shards[1..] {
            let other = NodeId::mint();
            state.apply(&ControlCommand::Admit(record(other, *count, 1)));
            state.apply(&ControlCommand::ObserveMember(record(other, *count, 1)));
            nodes.push(other);
        }
        state.apply(&ControlCommand::Initialize {
            op: uuid::Uuid::new_v4(),
            principal: String::new(),
            expected_version: state.topology_version,
            nodes: nodes.clone(),
            tables: tables.to_vec(),
            buckets: Vec::new(),
            schema: Default::default(),
        });
        // the bootstrapper's record says two shards; make it what the caller asked
        if let Some(member) = state.members.get_mut(&node) {
            member.record.shards = shards[0];
        }
        (TabletMap::from_state(&state, Some(node), &[]), nodes)
    }

    /// A bucket's two tables add their groups and no others (F79)
    ///
    /// The groups half of S2's `bucket_field_generates_its_two_tables`, at the lab's shape: three
    /// nodes of six at a factor of three. A schema of one table and a bucket records the bucket's
    /// two generated tables beside it, as `QuerySupport::table_ids` lists them, and the map gives
    /// each of them exactly the groups the declared table has - eighteen a table here, so the
    /// thirty-six a bucket S2 counts - and nothing else moves: the declared table's groups are
    /// the ones it had without the bucket.
    #[test]
    fn a_buckets_two_tables_add_their_groups_and_no_others() {
        // every distinct group the map derives, by table, over every node
        let groups = |map: &TabletMap, nodes: &[NodeId]| {
            let mut by_table: BTreeMap<TableId, BTreeSet<GroupId>> = BTreeMap::new();
            for node in nodes {
                for spec in map.replica_groups(*node) {
                    by_table.entry(spec.table).or_default().insert(spec.id);
                }
            }
            by_table
        };
        // the schema without its bucket, and with it
        let movie = ("Movie".to_string(), TableId::of("Movie"));
        let objects = (
            "PostersObjectMeta".to_string(),
            TableId::of("PostersObjectMeta"),
        );
        let stripes = (
            "PostersStripeMeta".to_string(),
            TableId::of("PostersStripeMeta"),
        );
        let (plain, plain_nodes) = placed_with(&[6, 6, 6], 3, &[movie.clone()]);
        let (bucketed, bucketed_nodes) = placed_with(
            &[6, 6, 6],
            3,
            &[movie.clone(), objects.clone(), stripes.clone()],
        );
        let plain = groups(&plain, &plain_nodes);
        let bucketed = groups(&bucketed, &bucketed_nodes);
        // the declared table has its groups whether a bucket is declared or not
        assert_eq!(plain.len(), 1);
        assert_eq!(
            plain[&movie.1].len(),
            18,
            "one group a rule set at the lab's shape"
        );
        // and the bucket adds its two tables' groups, as many each, and no other table's
        assert_eq!(bucketed.len(), 3);
        for (_, id) in [&movie, &objects, &stripes] {
            assert_eq!(
                bucketed[id].len(),
                18,
                "{id} did not get a group a rule set"
            );
        }
        let total: usize = bucketed.values().map(BTreeSet::len).sum();
        assert_eq!(
            total,
            18 * 3,
            "a bucket added groups beyond its two tables'"
        );
    }

    /// A node hosting four slots on two executors serves every local copy from the executor
    /// hosting its slot, builds only the groups those executors host, and routes every remote
    /// copy exactly as it did
    ///
    /// Three nodes at a factor of three: the first has four slots on two executors. Its read
    /// ring names two local contacts and every remote slot; each tablet it holds is served by
    /// `host_of_slot(slot)`; its groups split between the two executors by the same table, and
    /// their `mine` is still the slot, so the address a peer sees never moves
    /// ([F47](../../../docs/src/features/local-rehome.md)).
    #[test]
    fn a_placement_hosts_slots_on_executors() {
        let (map, nodes) = placed(&[4, 2, 2], 3);
        let me = nodes[0];
        let hosting = Hosting::identity(4).plan(2, true).expect("a plan");
        let ring = map
            .read_ring_for(me, &hosting)
            .expect("a ring")
            .expect("placed");
        // two local executors and every remote slot
        assert_eq!(
            ring.shards
                .iter()
                .filter(|info| info.contact.local_index().is_some())
                .count(),
            2
        );
        assert_eq!(ring.shards.len(), 2 + 2 + 2);
        for tablet in 0..TABLET_COUNT {
            let key = (tablet as u64) << (u64::BITS - super::super::ring::TABLET_BITS);
            let local = map
                .replicas_of(tablet)
                .into_iter()
                .find(|replica| replica.node == me)
                .expect("a factor of three holds everything");
            assert_eq!(
                ring.find_shard(key).contact,
                ShardContact::Local(hosting.host_of_slot(local.shard)),
                "tablet {tablet} on slot {}",
                local.shard
            );
        }
        // the placement ring routes a remote primary to its slot, untouched by the hosting
        let placement = map.ring_for(me, &hosting).expect("a ring").expect("placed");
        let identity = map
            .ring_for(me, &Hosting::identity(4))
            .expect("a ring")
            .expect("placed");
        for tablet in 0..TABLET_COUNT {
            let key = (tablet as u64) << (u64::BITS - super::super::ring::TABLET_BITS);
            let primary = map.replicas_of(tablet)[0];
            if primary.node != me {
                assert_eq!(
                    placement.find_shard(key).contact,
                    identity.find_shard(key).contact,
                    "tablet {tablet}"
                );
            } else {
                assert_eq!(
                    placement.find_shard(key).contact,
                    ShardContact::Local(hosting.host_of_slot(primary.shard))
                );
            }
        }
        // the groups keep their slot as `mine`, and split over the executors by the hosting
        let groups = map.replica_groups(me);
        assert!(!groups.is_empty());
        let by_executor: Vec<usize> = (0..2)
            .map(|executor| {
                groups
                    .iter()
                    .filter(|spec| hosting.host_of_slot(spec.mine) == executor)
                    .count()
            })
            .collect();
        assert!(
            by_executor.iter().all(|count| *count > 0),
            "{by_executor:?}"
        );
        assert_eq!(by_executor.iter().sum::<usize>(), groups.len());
        assert!(groups.iter().all(|spec| usize::from(spec.mine) < 4));
        // a hosting for another slot count is refused
        assert!(map.ring_for(me, &Hosting::identity(2)).is_err());
    }

    /// A tablet whose copy on this node is installing is routed to another holder that is up,
    /// a tablet not installing stays local, and with no other holder up the installing one
    /// stays local too, where the copy's refusal names the install (#184)
    #[test]
    fn installing_tablets_are_steered_to_another_holder() {
        let (mut map, nodes) = placed(&[1, 1, 1], 3);
        let me = nodes[0];
        // two tablets this node holds, and the keys that hash to them
        let held: Vec<usize> = (0..TABLET_COUNT).filter(|tablet| map.holds(me, *tablet)).take(2).collect();
        let key = |tablet: usize| (tablet as u64) << (u64::BITS - super::super::ring::TABLET_BITS);
        let ring = map
            .read_ring_for(me, &Hosting::identity(1))
            .expect("a ring")
            .expect("placed");
        assert!(matches!(ring.find_shard(key(held[0])).contact, ShardContact::Local(_)));
        // the first installing: it goes to the first other holder that is up
        let mut steered = ring.clone();
        map.steer_installing(&mut steered, me, &[held[0]]);
        let other = map.preferred_holder(held[0], Some(me)).expect("another holder");
        assert_ne!(other.node, me);
        assert_eq!(
            steered.find_shard(key(held[0])).contact,
            ShardContact::Remote { node: other.node, shard: other.shard }
        );
        // the second, not installing, is still read here
        assert!(matches!(steered.find_shard(key(held[1])).contact, ShardContact::Local(_)));
        // with every other holder down, the installing tablet stays here
        for node in &nodes[1..] {
            map.members.get_mut(node).expect("a member").health = MemberHealth::Down;
        }
        let mut alone = ring.clone();
        map.steer_installing(&mut alone, me, &[held[0]]);
        assert!(matches!(alone.find_shard(key(held[0])).contact, ShardContact::Local(_)));
    }

    /// A node holding no copy sends to a holder that is up, a never-sent share finds another
    /// holder, and the map carries the failover base
    ///
    /// Four nodes at a factor of three: the fourth holds three quarters of the tablets, and a
    /// tablet it does not hold is routed to that tablet's primary while the primary is up, to
    /// the next replica once the primary is `Down`, and to the primary again when nobody is
    /// up, since health is advice and not authority. A share the link to the primary never
    /// wrote finds the next replica that is up and neither the failed node nor this one, and
    /// none when nobody qualifies. The policy overlay carries the map's failover base and
    /// leaves the file's in force when the map has none
    /// ([F42](../../../docs/src/features/primary-failover.md)).
    #[test]
    fn routing_prefers_holders_that_are_up_and_reroutes_a_never_sent_share() {
        let (mut map, nodes) = placed(&[1, 1, 1, 1], 3);
        let me = nodes[3];
        // a tablet the fourth node holds no copy of, and the key that hashes to it
        let tablet = (0..TABLET_COUNT)
            .find(|tablet| !map.holds(me, *tablet))
            .expect("a tablet not held");
        let key = (tablet as u64) << (u64::BITS - super::super::ring::TABLET_BITS);
        assert_eq!(Ring::tablet_of(key), tablet);
        let replicas = map.replicas_of(tablet);
        let primary = replicas[0];
        // everybody up: the primary, on the ring too
        assert_eq!(map.preferred_holder(tablet, None), Some(primary));
        let ring = map
            .read_ring_for(me, &Hosting::identity(1))
            .expect("a ring")
            .expect("placed");
        assert_eq!(
            ring.find_shard(key).contact,
            ShardContact::Remote {
                node: primary.node,
                shard: primary.shard
            }
        );
        // the primary down: the next replica, on the ring too, and as the alternate for a share
        map.members.get_mut(&primary.node).expect("a member").health = MemberHealth::Down;
        assert_eq!(map.preferred_holder(tablet, None), Some(replicas[1]));
        let ring = map
            .read_ring_for(me, &Hosting::identity(1))
            .expect("a ring")
            .expect("placed");
        assert_eq!(
            ring.find_shard(key).contact,
            ShardContact::Remote {
                node: replicas[1].node,
                shard: replicas[1].shard
            }
        );
        assert_eq!(
            map.alternate_holder(&[key], me, primary.node),
            Some(replicas[1])
        );
        // the failed node is never named even while the map still calls it up
        map.members.get_mut(&primary.node).expect("a member").health = MemberHealth::Up;
        assert_eq!(
            map.alternate_holder(&[key], me, primary.node),
            Some(replicas[1])
        );
        assert_eq!(
            map.preferred_holder(tablet, Some(primary.node)),
            Some(replicas[1])
        );
        // nobody up: the primary anyway for routing, nobody for a reroute
        for replica in &replicas {
            map.members.get_mut(&replica.node).expect("a member").health = MemberHealth::Down;
        }
        assert_eq!(map.preferred_holder(tablet, None), Some(primary));
        assert_eq!(map.preferred_holder(tablet, Some(primary.node)), None);
        assert_eq!(map.alternate_holder(&[key], me, primary.node), None);
        // a tablet this node holds is never rerouted elsewhere by this rule
        assert!(map.alternate_holder(&[], me, primary.node).is_none());
        // the failover base rides the map, and an absent one leaves the file's
        let base = Cluster::default().policy();
        map.primary_failover_ms = 750;
        assert_eq!(
            map.policy_with(&base).primary_failover_after.duration(),
            Duration::from_millis(750)
        );
        map.primary_failover_ms = 0;
        assert_eq!(
            map.policy_with(&base).primary_failover_after,
            base.primary_failover_after
        );
    }

    /// Replicas land on distinct nodes, capacity follows shard counts, and the factor is feasible
    ///
    /// Three nodes at a factor of three hold every tablet each; four nodes at three hold three
    /// quarters each, give or take one, on distinct nodes with the primary first; a node with
    /// twice the shards holds every tablet across twice as many shards, each replica on the
    /// shard the primary rule picks; and a factor past the placement's size is the placement's
    /// size ([F40](../../../docs/src/features/replication.md)).
    #[test]
    fn placement_respects_distinct_nodes_and_feasible_capacity() {
        // every node holds every tablet at n equals rf
        let (map, nodes) = placed(&[1, 1, 1], 3);
        assert_eq!(map.active_rf(), 3);
        for tablet in 0..TABLET_COUNT {
            let replicas = map.replicas_of(tablet);
            let mut seen: Vec<NodeId> = replicas.iter().map(|addr| addr.node).collect();
            seen.sort_unstable();
            seen.dedup();
            assert_eq!(
                seen.len(),
                3,
                "tablet {tablet} repeats a node: {replicas:?}"
            );
            assert_eq!(
                replicas[0].node,
                nodes[tablet % 3],
                "tablet {tablet} has the wrong primary"
            );
        }
        for node in &nodes {
            assert_eq!(
                (0..TABLET_COUNT)
                    .filter(|tablet| map.holds(*node, *tablet))
                    .count(),
                TABLET_COUNT
            );
        }
        // four nodes at three: distinct nodes, and about three quarters of the tablets each
        let (map, nodes) = placed(&[1, 1, 1, 1], 3);
        for tablet in 0..TABLET_COUNT {
            let replicas = map.replicas_of(tablet);
            assert_eq!(replicas.len(), 3);
            let mut seen: Vec<NodeId> = replicas.iter().map(|addr| addr.node).collect();
            seen.sort_unstable();
            seen.dedup();
            assert_eq!(
                seen.len(),
                3,
                "tablet {tablet} repeats a node: {replicas:?}"
            );
        }
        for node in &nodes {
            let held = (0..TABLET_COUNT)
                .filter(|tablet| map.holds(*node, *tablet))
                .count();
            let share = TABLET_COUNT * 3 / 4;
            assert!(
                held.abs_diff(share) <= 1,
                "a node holds {held} tablets, not about {share}"
            );
        }
        // a node with twice the shards spreads its replicas over twice as many shards, and a
        // replica sits on the shard the primary rule would pick were the node primary
        let (map, nodes) = placed(&[2, 1, 1], 3);
        let mut on_shard = [0usize; 2];
        for tablet in 0..TABLET_COUNT {
            for replica in map.replicas_of(tablet) {
                if replica.node == nodes[0] {
                    on_shard[usize::from(replica.shard)] += 1;
                    assert_eq!(usize::from(replica.shard), (tablet / 3) % 2);
                } else {
                    assert_eq!(replica.shard, 0);
                }
            }
        }
        assert_eq!(on_shard[0] + on_shard[1], TABLET_COUNT);
        // three tablets in a row share a shard, so the split is even to within one such run
        assert!(
            on_shard[0].abs_diff(on_shard[1]) <= 3,
            "shards hold {on_shard:?}"
        );
        // the groups a node hosts name its own shard as a member, tablets ascending
        for group in map.replica_groups(nodes[0]) {
            assert!(group.members.contains(&group.me(nodes[0])));
            assert!(group.tablets.windows(2).all(|pair| pair[0] < pair[1]));
        }
        // a factor past the placement is the placement, not a node holding two copies
        let (map, _) = placed(&[1, 1], 3);
        assert_eq!(map.active_rf(), 2);
        assert!((0..TABLET_COUNT).all(|tablet| map.replicas_of(tablet).len() == 2));
    }

    /// Leads follow the voters' lead weights, and equal weights keep the placement primary
    ///
    /// Three nodes at a factor of three, so every node votes in every group. With no weights
    /// every group's lead belongs with its primary, as O63 had it. At 2:1:1 the first node's
    /// share of six thousand groups is about half and the others' about a quarter each, every
    /// answer is the same when asked again, and a node that is down is never chosen
    /// ([F58](../../../docs/src/features/weighted-leadership.md)).
    #[test]
    fn leads_follow_the_voters_lead_weights() {
        let (mut map, nodes) = placed(&[2, 2, 2], 3);
        for member in map.members.values_mut() {
            member.health = MemberHealth::Up;
        }
        let spec = map
            .replica_groups(nodes[0])
            .into_iter()
            .next()
            .expect("a group");
        assert_eq!(spec.voters.len(), 3);
        // no weights: the primary, whatever the group
        assert_eq!(map.preferred_leader(&spec), spec.voters.first().copied());
        // 2:1:1
        map.members.get_mut(&nodes[0]).expect("a member").lead_weight = 2;
        for other in &nodes[1..] {
            map.members.get_mut(other).expect("a member").lead_weight = 1;
        }
        let mut won = std::collections::HashMap::new();
        for id in 0..6_000u64 {
            let mut group = spec.clone();
            group.id = GroupId(id.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let leader = map.preferred_leader(&group).expect("a leader");
            // the same answer every time it is asked
            assert_eq!(map.preferred_leader(&group), Some(leader));
            *won.entry(leader.node).or_insert(0u64) += 1;
        }
        let share = |node: &NodeId| won.get(node).copied().unwrap_or(0);
        assert!((2_700..=3_300).contains(&share(&nodes[0])), "{won:?}");
        for other in &nodes[1..] {
            assert!((1_200..=1_800).contains(&share(other)), "{won:?}");
        }
        // a voter that is down is never handed a lead
        map.members.get_mut(&nodes[0]).expect("a member").health = MemberHealth::Down;
        for id in 0..600u64 {
            let mut group = spec.clone();
            group.id = GroupId(id);
            let leader = map.preferred_leader(&group).expect("a leader");
            assert_ne!(leader.node, nodes[0]);
        }
    }

    /// A member admitted after initialization coordinates every tablet remotely, to the slot a
    /// placed node sends it to, and reads through it follow the holders' health (item 169)
    ///
    /// Three placed nodes at a factor of three and a fourth member the placement never named.
    /// Its ring owns nothing locally and routes each tablet to the placed ring's primary; its
    /// read ring sends each tablet to a holder, and to another holder once the primary is down
    /// ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md)).
    #[test]
    fn an_unplaced_member_coordinates_every_tablet_remotely() {
        let (mut map, nodes) = placed(&[2, 1, 1], 3);
        assert!(map.initialized);
        // a fourth member, admitted after the placement, with two shards
        let fourth = NodeId::mint();
        map.members.insert(
            fourth,
            MapMember {
                node: fourth,
                client: "c".to_string(),
                data: "d".to_string(),
                control: "e".to_string(),
                shards: 2,
                role: MemberRole::Learner,
                health: MemberHealth::Up,
                incarnation: 1,
                shards_failed: Vec::new(),
                quarantined: Vec::new(),
                phase: super::MemberPhase::Member,
                lead_weight: 0,
            },
        );
        assert!(!map.places(fourth));
        assert!(map.coordinates(fourth));
        let hosting = Hosting::identity(2);
        let ring = map
            .ring_for(fourth, &hosting)
            .expect("a ring")
            .expect("an unplaced member coordinates");
        // its own executors first, owning nothing, then every placed slot
        assert_eq!(ring.shards.len(), 2 + 2 + 1 + 1);
        // and a placed node's ring, to compare the remote slots against
        let placed_ring = map
            .ring_for(nodes[1], &Hosting::identity(1))
            .expect("a ring")
            .expect("placed");
        for tablet in 0..TABLET_COUNT {
            let key = (tablet as u64) << (u64::BITS - super::super::ring::TABLET_BITS);
            let primary = map.replicas_of(tablet)[0];
            let contact = ring.find_shard(key).contact.clone();
            assert_eq!(
                contact,
                ShardContact::Remote {
                    node: primary.node,
                    shard: primary.shard,
                },
                "tablet {tablet}"
            );
            // the placed node sends it to the same slot, unless it is that slot's node
            if primary.node != nodes[1] {
                assert_eq!(
                    placed_ring.find_shard(key).contact,
                    contact,
                    "tablet {tablet}"
                );
            }
        }
        // reads go to the primary while it is up
        let read = map
            .read_ring_for(fourth, &hosting)
            .expect("a ring")
            .expect("an unplaced member coordinates");
        for tablet in 0..TABLET_COUNT {
            let key = (tablet as u64) << (u64::BITS - super::super::ring::TABLET_BITS);
            let primary = map.replicas_of(tablet)[0];
            assert_eq!(
                read.find_shard(key).contact,
                ShardContact::Remote {
                    node: primary.node,
                    shard: primary.shard,
                },
                "tablet {tablet}"
            );
        }
        // and to another holder once node zero is down
        if let Some(member) = map.members.get_mut(&nodes[0]) {
            member.health = MemberHealth::Down;
        }
        let read = map
            .read_ring_for(fourth, &hosting)
            .expect("a ring")
            .expect("an unplaced member coordinates");
        for tablet in 0..TABLET_COUNT {
            let key = (tablet as u64) << (u64::BITS - super::super::ring::TABLET_BITS);
            let ShardContact::Remote { node, shard } = read.find_shard(key).contact.clone() else {
                panic!("tablet {tablet} was routed locally");
            };
            assert_ne!(node, nodes[0], "tablet {tablet} went to a down holder");
            assert!(
                map.replicas_of(tablet)
                    .iter()
                    .any(|replica| replica.node == node && replica.shard == shard),
                "tablet {tablet} went to a node holding no copy"
            );
        }
    }

    /// A configuration overrides the rule for exactly its tablets and keeps the group's
    /// identity, a member outside the placement is placed by one, and a move's destination
    /// hosts the set as a learner until the move is published
    ///
    /// Three placed nodes at a factor of three and a fourth member the placement never named:
    /// one replica set is moved from node two to node three. Under the move the fourth node
    /// derives the set's groups as learner specs on the shard the record names, is placed,
    /// and holds nothing; under the configuration it is a member, node two is not, every other
    /// set is where the rule puts it, and every group's identity is the one the rule minted
    /// ([F45](../../../docs/src/features/replica-migration.md)).
    #[test]
    fn a_configuration_overrides_the_rule_and_keeps_the_id() {
        use crate::server::control::migrate::{
            DataConfiguration, GroupMove, MovePhase, MoveRecord,
        };
        let (mut map, nodes) = placed(&[1, 1, 1], 3);
        // a fourth member, admitted after the placement, with two shards
        let fourth = NodeId::mint();
        map.members.insert(
            fourth,
            MapMember {
                node: fourth,
                client: "c".to_string(),
                data: "d".to_string(),
                control: "e".to_string(),
                shards: 2,
                role: MemberRole::Learner,
                health: MemberHealth::Up,
                incarnation: 1,
                shards_failed: Vec::new(),
                quarantined: Vec::new(),
                phase: super::MemberPhase::Member,
                lead_weight: 0,
            },
        );
        assert!(!map.places(fourth));
        // unplaced, it still coordinates, with every tablet remote
        // ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md))
        let coordinating = map
            .ring_for(fourth, &Hosting::identity(2))
            .expect("a ring")
            .expect("an unplaced member coordinates");
        assert!((0..TABLET_COUNT).all(|tablet| {
            let key = (tablet as u64) << (u64::BITS - super::super::ring::TABLET_BITS);
            coordinating.find_shard(key).contact.local_index().is_none()
        }));
        // the set node two leads, and its tablets, from the groups the rule derives
        let before = map.groups_of(TableId::of("Row"));
        let (id, expected, tablets) = before
            .iter()
            .find(|(_, members, _)| members[0].node == nodes[2])
            .cloned()
            .expect("node two leads a set");
        assert_eq!(expected.len(), 3);
        let from = expected[0];
        let to = ShardAddr::new(fourth, 1);
        let mut target = expected.clone();
        target[0] = to;
        // the move, planned: the fourth node learns the set's groups on the shard named
        let record = MoveRecord {
            op: uuid::Uuid::new_v4(),
            tablets: tablets.clone(),
            from,
            to,
            expected: expected.clone(),
            target: target.clone(),
            phase: MovePhase::Planned,
            groups: [(id, GroupMove::default())].into_iter().collect(),
            principal: String::new(),
            requested_at: map.version,
            outcome: None,
        };
        map.moves.push(record.clone());
        assert!(map.places(fourth));
        assert!(!map.holds(fourth, usize::from(tablets[0])));
        assert_eq!(map.replicas_of(usize::from(tablets[0])), expected);
        assert_eq!(map.learner_of(usize::from(tablets[0])), Some(to));
        let learners = map.replica_groups(fourth);
        assert_eq!(learners.len(), 1, "one table, one set: {learners:?}");
        assert!(learners[0].learner);
        assert_eq!(learners[0].id, id);
        assert_eq!(learners[0].mine, 1);
        assert_eq!(learners[0].members, expected);
        assert_eq!(learners[0].transition, Some(record.op));
        assert!(!learners[0].is_primary(fourth));
        // the rings route: the fourth node is in them, and its learner tablets go to the source
        let ring = map
            .read_ring_for(fourth, &Hosting::identity(2))
            .expect("a ring")
            .expect("placed by the move");
        let key = (u64::from(tablets[0])) << (u64::BITS - super::super::ring::TABLET_BITS);
        assert_eq!(
            ring.find_shard(key).contact,
            ShardContact::Remote {
                node: from.node,
                shard: from.shard
            }
        );
        // the source still hosts the set as a member, under the move
        let sources = map.replica_groups(nodes[2]);
        let source = sources
            .iter()
            .find(|spec| spec.id == id)
            .expect("the source hosts it");
        assert!(!source.learner);
        assert_eq!(source.transition, Some(record.op));
        // published: the configuration overrides the rule for the set's tablets alone
        map.moves.clear();
        map.configurations.push(DataConfiguration {
            tablets: tablets.clone(),
            members: target.clone(),
            configs: [(id, 12)].into_iter().collect(),
            published_at: map.version + 1,
        });
        for tablet in 0..TABLET_COUNT {
            // truncation cannot happen: a tablet id is twelve bits
            #[allow(clippy::cast_possible_truncation)]
            let moved = tablets.contains(&(tablet as u16));
            assert_eq!(map.replicas_of(tablet) == target, moved, "tablet {tablet}");
            assert_eq!(
                map.rule_replicas_of(tablet) == expected,
                moved,
                "tablet {tablet}"
            );
            assert_eq!(map.holds(fourth, tablet), moved);
            assert_eq!(map.holds(nodes[2], tablet), !moved);
        }
        // the identity is the rule's, on every node, and the members are the target's
        let after = map.groups_of(TableId::of("Row"));
        assert_eq!(
            after.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
            before.iter().map(|(id, _, _)| *id).collect::<Vec<_>>()
        );
        let moved = after
            .iter()
            .find(|(found, _, _)| *found == id)
            .expect("the set is still there");
        assert_eq!(moved.1, target);
        assert_eq!(moved.2, tablets);
        let hosted = map.replica_groups(fourth);
        assert_eq!(hosted.len(), 1);
        assert!(!hosted[0].learner);
        assert_eq!(hosted[0].members, target);
        assert!(hosted[0].is_primary(fourth));
        assert_eq!(hosted[0].transition, None);
        assert!(map
            .replica_groups(nodes[2])
            .iter()
            .all(|spec| spec.id != id));
        // the fourth node reads its copy on its own shard; node two sends there
        let ring = map
            .read_ring_for(fourth, &Hosting::identity(2))
            .expect("a ring")
            .expect("placed");
        assert_eq!(ring.find_shard(key).contact, ShardContact::Local(1));
        let ring = map
            .read_ring_for(nodes[2], &Hosting::identity(1))
            .expect("a ring")
            .expect("placed");
        assert_eq!(
            ring.find_shard(key).contact,
            ShardContact::Remote {
                node: fourth,
                shard: 1
            }
        );
        assert_eq!(
            map.preferred_holder(usize::from(tablets[0]), None),
            Some(to)
        );
        // and the frame carries the configuration
        let frame = map.frame();
        assert_eq!(frame.configurations.len(), 1);
        assert_eq!(frame.configurations[0].members, target);
        assert!(frame.moves.is_empty());
    }

    /// SplitMix64's next value, for the seeded maps below
    ///
    /// # Arguments
    ///
    /// * `state` - The generator's state, advanced in place
    fn split_mix(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = *state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    /// A client's routes name the replicas, the holders and the leader the server's map names, for
    /// every table and every tablet (F74)
    ///
    /// The route table is built from the frame a client is pushed and nothing else, so this is
    /// what holds the frame to carrying everything placement reads: maps of one to six nodes at
    /// one to four shards and a factor of one to three, under equal and unequal lead weights,
    /// with a move's configuration, a tombstone, a member down and a quarantined copy. A
    /// disagreement would cost a routed query a hop rather than an answer, which is exactly what
    /// routing exists to remove ([F74](../../../docs/src/features/client-routing.md)).
    #[test]
    fn routes_agree_with_the_map_for_every_table_and_tablet() {
        use crate::shared::routes::RouteTable;
        let mut seed = 0x0d7_u64;
        for round in 0..120u32 {
            // a placement of one to six nodes, each at one to four shards
            let nodes = 1 + (split_mix(&mut seed) % 6) as usize;
            let shards: Vec<usize> = (0..nodes)
                .map(|_| 1 + (split_mix(&mut seed) % 4) as usize)
                .collect();
            let rf = 1 + (split_mix(&mut seed) % 3) as u32;
            let (mut map, ids) = placed(&shards, rf);
            // a second table, so a group's identity differs by table
            map.tables.push(("Other".to_string(), TableId::of("Other")));
            // unequal lead weights on every other round
            if round % 2 == 1 {
                for member in map.members.values_mut() {
                    member.lead_weight = (split_mix(&mut seed) % 4) as u32;
                }
            }
            // a member down on every third round
            if round % 3 == 1 {
                let down = ids[(split_mix(&mut seed) as usize) % ids.len()];
                if let Some(member) = map.members.get_mut(&down) {
                    member.health = MemberHealth::Down;
                }
            }
            // a configuration a move left: one rule set served with one member replaced
            if round % 4 == 2 && nodes > 1 {
                let tablet = (split_mix(&mut seed) as usize) % TABLET_COUNT;
                let (mut members, tablets) = map.rule_set_of(tablet);
                let last = members.len() - 1;
                let spare = ids
                    .iter()
                    .copied()
                    .find(|node| members.iter().all(|member| member.node != *node));
                // another node where one is free, else another shard of the last member's node
                members[last] = match spare {
                    Some(node) => ShardAddr::new(node, 0),
                    None => ShardAddr::new(members[last].node, members[last].shard + 1),
                };
                map.configurations.push(DataConfiguration {
                    tablets,
                    members,
                    configs: std::collections::BTreeMap::new(),
                    published_at: map.version,
                });
            }
            // a tombstone on every fifth round, and a quarantined copy on every seventh
            if round % 5 == 3 {
                map.tombstones
                    .push(ids[(split_mix(&mut seed) as usize) % ids.len()]);
            }
            if round % 7 == 4 {
                let holder = ids[(split_mix(&mut seed) as usize) % ids.len()];
                let first = (split_mix(&mut seed) % 4000) as u16;
                if let Some(member) = map.members.get_mut(&holder) {
                    member.quarantined.push(QuarantinedCopy {
                        table: TableId::of("Row"),
                        group: GroupId(7),
                        tablets: (first..first + 64).collect(),
                        reason: crate::server::control::repair::QuarantineReason::Operator,
                    });
                }
            }
            let routes = RouteTable::from_frame(&map.frame()).expect("a placed map routes");
            for (_, table) in &map.tables {
                // every group of the table, by the tablets it serves
                let mut spec_of: Vec<Option<GroupSpec>> = vec![None; TABLET_COUNT];
                for (id, members, tablets) in map.groups_of(*table) {
                    let voters: Vec<ShardAddr> = members
                        .iter()
                        .filter(|member| !map.tombstones.contains(&member.node))
                        .copied()
                        .collect();
                    let spec = GroupSpec {
                        id,
                        table: *table,
                        members,
                        voters,
                        tablets: tablets.clone(),
                        mine: 0,
                        learner: false,
                        transition: None,
                    };
                    for tablet in tablets {
                        spec_of[usize::from(tablet)] = Some(spec.clone());
                    }
                }
                for tablet in 0..TABLET_COUNT {
                    let spec = spec_of[tablet].as_ref().expect("every tablet has a group");
                    assert_eq!(
                        routes.leader(*table, tablet),
                        map.preferred_leader(spec),
                        "round {round}: the leader of tablet {tablet}"
                    );
                }
            }
            for tablet in 0..TABLET_COUNT {
                assert_eq!(
                    routes.replicas(tablet),
                    map.replicas_of(tablet).as_slice(),
                    "round {round}: the replicas of tablet {tablet}"
                );
                assert_eq!(
                    routes.fallback_holder(tablet),
                    map.preferred_holder(tablet, None),
                    "round {round}: the holder a forward picks for tablet {tablet}"
                );
                // the holders that can serve, by node, in replica order
                let holders: Vec<NodeId> = routes
                    .holders(tablet)
                    .map(|member| routes.members[usize::from(member)].node)
                    .collect();
                let expected: Vec<NodeId> = map
                    .replicas_of(tablet)
                    .iter()
                    .filter(|replica| {
                        map.is_up(replica.node) && !map.is_quarantined(replica.node, tablet)
                    })
                    .map(|replica| replica.node)
                    .collect();
                assert_eq!(
                    holders, expected,
                    "round {round}: the holders of tablet {tablet}"
                );
            }
        }
        // a map that places nothing routes nothing
        let (state, node) = state_with(Cluster::default().policy());
        let mut joiner = TabletMap::from_state(&state, Some(node), &[]);
        joiner.placement.clear();
        assert!(RouteTable::from_frame(&joiner.frame()).is_none());
    }
}
