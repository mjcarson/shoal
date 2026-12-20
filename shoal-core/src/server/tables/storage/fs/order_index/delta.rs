//! An order index's delta map: a B+ tree of encodings whose nodes are pooled
//! ([F162](../../../../../../../docs/src/features/order-index-storage.md))
//!
//! A `BTreeMap` allocates a node every few inserts and frees every node when it is dropped. A commit
//! drops a whole generation's map, about 3,200 nodes for 35,000 entries, and the allocator retires the
//! pages they emptied and purges them in whatever call comes next: on europa's in-process writes leg at
//! 256 in flight a drain's step of a commit held its shard 67 to 226 µs of its own cpu, and with the
//! allocator's purging turned off 25 to 108 µs.
//!
//! A map here is a B+ tree in arenas of its own: leaves of at most [`LEAF`] entries linked in key order,
//! and internal nodes of at most [`FAN`] children. Every node's vectors come from its index's pool and go
//! back to it when the map is drained, and the tree's arenas go back too, so once the pool holds a
//! generation's nodes an apply allocates nothing and a drain frees nothing. A split moves at most a node's
//! entries, whatever the map holds: a flat vector of leaves, tried first, moved a map's whole list of
//! leaves at every split, and a put cost 230 ns where a `BTreeMap`'s cost 150.

use std::ops::Bound;

use super::key::{OrderKey, OrderValue};

/// The most entries a leaf holds before it splits: 32 entries of 64 bytes, 2 KiB a leaf
pub const LEAF: usize = 32;

/// The most children an internal node holds before it splits
pub const FAN: usize = 32;

/// The most leaves a pool keeps: 256 MiB of leaves, past which a drained leaf is let go. A pool holds only
/// what drained maps gave back, so it grows to the largest generation's map and no further; the bound
/// is for a map no shard's delta comes near, since a leaf let go is a free in a drain's step
pub const POOLED_LEAVES: usize = 131_072;

/// The most internal nodes a pool keeps, a twentieth of its leaves and more
const POOLED_INTERNALS: usize = 8_192;

/// The items a chunk of a pool's stack holds, so the stack grows a chunk at a time and never moves
const STACK_CHUNK: usize = 1_024;

/// The most emptied trees a pool keeps, each holding its arenas' capacity for the next map
const POOLED_TREES: usize = 4;

/// The deepest a tree's path is kept for: 32 children a node over leaves of 16 entries or more holds far
/// more than any delta at eight levels, and a tree is never let grow past it
const MAX_HEIGHT: usize = 16;

/// No node: past a leaf's last link
const NONE: u32 = u32::MAX;

/// One leaf's entries, in key order, its capacity [`LEAF`] and never more
pub type Leaf = Vec<(OrderKey, OrderValue)>;

/// A stack held in chunks of [`STACK_CHUNK`], so a push never moves what it holds: a pool's one vector,
/// grown by doubling to a generation's ten thousand leaves, copied them all in one step of a drain
#[derive(Debug, Default)]
struct Stack<T> {
    /// The chunks, every one but the last full
    chunks: Vec<Vec<T>>,
    /// How many items it holds
    len: usize,
}

impl<T> Stack<T> {
    /// Push an item, a chunk of room made only when the last is full
    ///
    /// # Arguments
    ///
    /// * `item` - The item
    fn push(&mut self, item: T) {
        // the last chunk, or a new one past it
        if self.chunks.last().is_none_or(|chunk| chunk.len() == STACK_CHUNK) {
            self.chunks.push(Vec::with_capacity(STACK_CHUNK));
        }
        if let Some(chunk) = self.chunks.last_mut() {
            chunk.push(item);
            self.len += 1;
        }
    }

    /// Pop the last item pushed, if any
    fn pop(&mut self) -> Option<T> {
        // the last chunk's last, the chunk let go once it is empty and another is behind it
        let chunk = self.chunks.last_mut()?;
        let item = chunk.pop();
        if chunk.is_empty() && self.chunks.len() > 1 {
            self.chunks.pop();
        }
        if item.is_some() {
            self.len -= 1;
        }
        item
    }
}

/// Nodes and arenas drained maps gave back, for the next map's
#[derive(Debug, Default)]
pub struct LeafPool {
    /// Leaves' entries, each empty with its capacity kept
    leaves: Stack<Leaf>,
    /// Internal nodes' keys and children, each empty with its capacity kept
    internals: Stack<(Vec<OrderKey>, Vec<u32>)>,
    /// Emptied trees, their arenas' capacity kept
    trees: Vec<DeltaTree>,
}

impl LeafPool {
    /// An empty pool
    #[must_use]
    pub fn new() -> Self {
        // nothing held until a map is drained into it
        LeafPool {
            leaves: Stack::default(),
            internals: Stack::default(),
            trees: Vec::with_capacity(POOLED_TREES),
        }
    }

    /// A leaf's entries to fill: one the pool holds, or a new one of a leaf's capacity
    fn take_leaf(&mut self) -> Leaf {
        // the pool's first, a new one only while it holds none
        self.leaves.pop().unwrap_or_else(|| Vec::with_capacity(LEAF))
    }

    /// An internal node's keys and children to fill
    fn take_internal(&mut self) -> (Vec<OrderKey>, Vec<u32>) {
        // the pool's first, a new one only while it holds none
        self.internals
            .pop()
            .unwrap_or_else(|| (Vec::with_capacity(FAN), Vec::with_capacity(FAN + 1)))
    }

    /// An empty tree for a new map: one a drained map left, its arenas' capacity kept, or a new one
    #[must_use]
    pub fn take_tree(&mut self) -> DeltaTree {
        // the pool's first, a new one only while it holds none
        self.trees.pop().unwrap_or_default()
    }

    /// How many leaves the pool holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.leaves.len
    }
}

/// A leaf: its entries and the next leaf in key order
#[derive(Debug, Default)]
struct LeafNode {
    /// Its entries, in key order
    entries: Leaf,
    /// The next leaf, or [`NONE`]
    next: u32,
}

/// An internal node: its children and the keys between them
#[derive(Debug, Default)]
struct InternalNode {
    /// `keys[i]` is the least key under `children[i + 1]`
    keys: Vec<OrderKey>,
    /// Its children, by node id, leaves or internal nodes as its level says
    children: Vec<u32>,
}

/// Where a walk of a map is: a leaf and an entry of it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cursor {
    /// The leaf, by its id, or [`NONE`] past the map
    leaf: u32,
    /// The entry of that leaf
    at: usize,
}

/// A map of encodings to what they say, in key order
#[derive(Debug, Default)]
pub struct DeltaTree {
    /// Its leaves, by id
    leaves: Vec<LeafNode>,
    /// Its internal nodes, by id
    internals: Vec<InternalNode>,
    /// Its root: a leaf while it has one level, an internal node after
    root: u32,
    /// How many levels of internal nodes lie over its leaves
    height: usize,
    /// Its first leaf in key order, where a walk from nothing begins
    first: u32,
    /// How many entries it holds
    len: usize,
    /// A copy of its least encoding, kept in the tree so a range rules the map in or out by reading the delta's
    /// maps alone, never their leaves; none while it is empty, or when the encoding needs an allocation and is read
    /// from its leaf instead
    /// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md))
    least: Option<OrderKey>,
    /// A copy of its greatest encoding, the same way
    greatest: Option<OrderKey>,
}

impl DeltaTree {
    /// How many entries it holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// The child of an internal node a key lies under
    ///
    /// # Arguments
    ///
    /// * `node` - The internal node
    /// * `key` - The encoding
    fn child_for(node: &InternalNode, key: &[u8]) -> usize {
        // the children whose least key is at or below the key, the last of them
        node.keys.partition_point(|least| least.as_bytes() <= key)
    }

    /// The leaf a key is in or would be put in
    ///
    /// # Arguments
    ///
    /// * `key` - The encoding
    fn leaf_for(&self, key: &[u8]) -> u32 {
        // down from the root, one level at a time
        let mut node = self.root;
        for _ in 0..self.height {
            let internal = &self.internals[node as usize];
            node = internal.children[Self::child_for(internal, key)];
        }
        node
    }

    /// What an encoding says, if this map holds it
    ///
    /// # Arguments
    ///
    /// * `key` - The encoding
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<&OrderValue> {
        // its leaf, then a binary search of it
        if self.leaves.is_empty() {
            return None;
        }
        let leaf = &self.leaves[self.leaf_for(key) as usize].entries;
        leaf.binary_search_by(|(held, _)| held.as_bytes().cmp(key))
            .ok()
            .map(|at| &leaf[at].1)
    }

    /// Keep an entry, returning what it replaced; a node it fills splits into one from the pool
    ///
    /// # Arguments
    ///
    /// * `key` - The encoding, within its bound
    /// * `value` - What it says
    /// * `pool` - The nodes a split or a first entry takes from
    pub fn insert(&mut self, key: &[u8], value: OrderValue, pool: &mut LeafPool) -> Option<OrderValue> {
        // the first entry makes the first leaf, the root
        if self.leaves.is_empty() {
            let mut entries = pool.take_leaf();
            entries.push((OrderKey::new(key), value));
            self.leaves.push(LeafNode { entries, next: NONE });
            self.root = 0;
            self.first = 0;
            self.height = 0;
            self.len = 1;
            // the one entry is its least and its greatest
            self.least = OrderKey::inline(key);
            self.greatest = self.least.clone();
            return None;
        }
        // down from the root, the internal nodes passed and the child taken at each kept for a split
        let mut path = [(0u32, 0usize); MAX_HEIGHT];
        let mut node = self.root;
        for level in 0..self.height {
            let internal = &self.internals[node as usize];
            let child = Self::child_for(internal, key);
            path[level] = (node, child);
            node = internal.children[child];
        }
        // the entry replaced, or put in its place
        let leaf = &mut self.leaves[node as usize].entries;
        let at = match leaf.binary_search_by(|(held, _)| held.as_bytes().cmp(key)) {
            Ok(at) => return Some(std::mem::replace(&mut leaf[at].1, value)),
            Err(at) => at,
        };
        leaf.insert(at, (OrderKey::new(key), value));
        self.len += 1;
        // a new first entry of the first leaf is the least, and a new last entry of the last leaf the greatest (item 486)
        let (leaf_len, last_leaf) = (leaf.len(), self.leaves[node as usize].next == NONE);
        if node == self.first && at == 0 {
            self.least = OrderKey::inline(key);
        }
        if last_leaf && at + 1 == leaf_len {
            self.greatest = OrderKey::inline(key);
        }
        let leaf = &mut self.leaves[node as usize].entries;
        if leaf.len() < LEAF {
            return None;
        }
        // a full leaf gives its upper half to a new leaf after it, linked in
        let mut upper = pool.take_leaf();
        upper.extend(leaf.drain(LEAF / 2..));
        let mut separator = upper[0].0.clone();
        let mut right = self.add_leaf(LeafNode { entries: upper, next: self.leaves[node as usize].next });
        self.leaves[node as usize].next = right;
        // the separator and the new node put in each parent up the path while it overflows
        for level in (0..self.height).rev() {
            let (parent, child) = path[level];
            let internal = &mut self.internals[parent as usize];
            internal.keys.insert(child, separator);
            internal.children.insert(child + 1, right);
            if internal.children.len() <= FAN {
                return None;
            }
            // a full internal node gives its upper half to a new one, the key between them promoted
            let (mut keys, mut children) = pool.take_internal();
            let middle = internal.children.len() / 2;
            children.extend(internal.children.drain(middle..));
            keys.extend(internal.keys.drain(middle..));
            separator = internal.keys.pop().unwrap_or_else(|| OrderKey::new(&[]));
            right = self.add_internal(InternalNode { keys, children });
        }
        // the root split: a new root over the old one and its new sibling
        let (mut keys, mut children) = pool.take_internal();
        keys.push(separator);
        children.push(self.root);
        children.push(right);
        self.root = self.add_internal(InternalNode { keys, children });
        self.height += 1;
        None
    }

    /// Put a leaf in the arena, returning its id
    ///
    /// # Arguments
    ///
    /// * `leaf` - The leaf
    fn add_leaf(&mut self, leaf: LeafNode) -> u32 {
        // its id is its place
        // truncation cannot happen: a map's leaves are bounded far below u32 by its entries
        #[allow(clippy::cast_possible_truncation)]
        let id = self.leaves.len() as u32;
        self.leaves.push(leaf);
        id
    }

    /// Put an internal node in the arena, returning its id
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    fn add_internal(&mut self, node: InternalNode) -> u32 {
        // its id is its place
        // truncation cannot happen: a map's internal nodes are fewer than its leaves
        #[allow(clippy::cast_possible_truncation)]
        let id = self.internals.len() as u32;
        self.internals.push(node);
        id
    }

    /// Its least entry's encoding, if it holds any: the copy the tree keeps, or its first leaf's first, read with no
    /// search
    /// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md))
    #[must_use]
    pub fn first_key(&self) -> Option<&OrderKey> {
        // an empty map holds none, then the copy, then the first leaf's first entry, a leaf never being empty
        if self.len == 0 {
            return None;
        }
        if let Some(least) = &self.least {
            return Some(least);
        }
        self.leaves.get(self.first as usize).and_then(|leaf| leaf.entries.first()).map(|(key, _)| key)
    }

    /// Its greatest entry's encoding, if it holds any: the copy the tree keeps, or down every level's last child to
    /// its last leaf, read with no search (item 486)
    #[must_use]
    pub fn last_key(&self) -> Option<&OrderKey> {
        // an empty map holds none, then the copy
        if self.len == 0 || self.leaves.is_empty() {
            return None;
        }
        if let Some(greatest) = &self.greatest {
            return Some(greatest);
        }
        // the root's last child at every level, then that leaf's last entry
        let mut node = self.root;
        for _ in 0..self.height {
            node = *self.internals.get(node as usize)?.children.last()?;
        }
        self.leaves.get(node as usize).and_then(|leaf| leaf.entries.last()).map(|(key, _)| key)
    }

    /// Where a walk from a lower bound begins: the first entry at or past it
    ///
    /// # Arguments
    ///
    /// * `lower` - The bound
    #[must_use]
    pub fn seek(&self, lower: Bound<&[u8]>) -> Cursor {
        // an empty map, or no bound, begins at its first leaf
        if self.leaves.is_empty() {
            return Cursor { leaf: NONE, at: 0 };
        }
        let (key, inclusive) = match lower {
            Bound::Unbounded => return Cursor { leaf: self.first, at: 0 },
            Bound::Included(key) => (key, true),
            Bound::Excluded(key) => (key, false),
        };
        // the leaf the bound is in, and its first entry at or past it
        let leaf = self.leaf_for(key);
        let at = self.leaves[leaf as usize].entries.partition_point(|(held, _)| {
            if inclusive {
                held.as_bytes() < key
            } else {
                held.as_bytes() <= key
            }
        });
        self.normalize(Cursor { leaf, at })
    }

    /// A cursor moved off the end of its leaf onto the next leaf's first entry
    ///
    /// # Arguments
    ///
    /// * `cursor` - The cursor
    fn normalize(&self, mut cursor: Cursor) -> Cursor {
        // a leaf is never empty, so one step past its end is the next leaf's first
        if let Some(leaf) = self.leaves.get(cursor.leaf as usize) {
            if cursor.at >= leaf.entries.len() {
                cursor = Cursor { leaf: leaf.next, at: 0 };
            }
        }
        cursor
    }

    /// Where a walk of the whole map begins
    #[must_use]
    pub fn start(&self) -> Cursor {
        // its first leaf's first entry
        self.seek(Bound::Unbounded)
    }

    /// The entry a cursor is at, if it is not past the map
    ///
    /// # Arguments
    ///
    /// * `cursor` - The cursor
    #[must_use]
    pub fn at(&self, cursor: Cursor) -> Option<(&OrderKey, &OrderValue)> {
        // its leaf's entry, where the leaf holds one
        self.leaves
            .get(cursor.leaf as usize)
            .and_then(|leaf| leaf.entries.get(cursor.at))
            .map(|(key, value)| (key, value))
    }

    /// A cursor moved past the entry it is at
    ///
    /// # Arguments
    ///
    /// * `cursor` - The cursor
    #[must_use]
    pub fn next(&self, cursor: Cursor) -> Cursor {
        // the next entry of its leaf, or the next leaf's first
        self.normalize(Cursor {
            leaf: cursor.leaf,
            at: cursor.at + 1,
        })
    }

    /// Give up to some leaves back to the pool, then its internal nodes and at last the tree's own arenas;
    /// false once nothing is left, the tree then empty and gone back to the pool itself
    ///
    /// # Arguments
    ///
    /// * `pool` - Where they go
    /// * `leaves` - How many leaves at most
    pub fn drain_into(&mut self, pool: &mut LeafPool, leaves: usize) -> bool {
        // a tree being drained holds no bounds any longer (item 486)
        self.least = None;
        self.greatest = None;
        // from the end of the arena, so nothing is moved; past the pool's bound, let go
        for _ in 0..leaves {
            let Some(mut leaf) = self.leaves.pop() else {
                break;
            };
            self.len = self.len.saturating_sub(leaf.entries.len());
            leaf.entries.clear();
            if pool.leaves.len < POOLED_LEAVES && leaf.entries.capacity() == LEAF {
                pool.leaves.push(leaf.entries);
            }
        }
        if !self.leaves.is_empty() {
            return true;
        }
        // then the internal nodes, a twentieth of the leaves, a few times as many a call
        for _ in 0..leaves.saturating_mul(4) {
            let Some(mut node) = self.internals.pop() else {
                break;
            };
            node.keys.clear();
            node.children.clear();
            if pool.internals.len < POOLED_INTERNALS {
                pool.internals.push((node.keys, node.children));
            }
        }
        !self.internals.is_empty()
    }

    /// Give an emptied tree's arenas back to the pool for the next map, past its bound let go
    ///
    /// # Arguments
    ///
    /// * `pool` - Where it goes
    pub fn retire(self, pool: &mut LeafPool) {
        // only an empty tree is kept, its arenas' capacity with it
        if self.leaves.is_empty() && self.internals.is_empty() && pool.trees.len() < POOLED_TREES {
            pool.trees.push(DeltaTree {
                leaves: self.leaves,
                internals: self.internals,
                ..DeltaTree::default()
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DeltaTree, LeafPool, LEAF};
    use crate::server::tables::storage::fs::order_index::key::{Cover, OrderKey, OrderValue};
    use std::collections::BTreeMap;
    use std::ops::Bound;

    /// A value naming a partition
    ///
    /// # Arguments
    ///
    /// * `id` - The partition
    fn live(id: u64) -> OrderValue {
        OrderValue::Live { id, cover: Cover::new(&id.to_be_bytes()) }
    }

    /// A map agrees with a `BTreeMap` through random inserts and overwrites, by lookup and by every walk
    /// from every bound, deep enough for internal nodes to split, and gives its nodes back whole
    #[test]
    fn a_map_agrees_with_a_btree_by_lookup_and_walk() {
        let (mut tree, mut model, mut pool) = (DeltaTree::default(), BTreeMap::new(), LeafPool::new());
        let mut state = 0x1234_5678_9abc_def1u64;
        for step in 0..60_000u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            // keys of one to twelve bytes, so some are prefixes of others
            let len = 1 + (state % 12) as usize;
            let key: Vec<u8> = state.to_be_bytes().iter().cycle().take(len).copied().collect();
            let replaced = tree.insert(&key, live(step), &mut pool);
            assert_eq!(replaced.map(|value| format!("{value:?}")), model.insert(key.clone(), step).map(|id| format!("{:?}", live(id))));
        }
        assert_eq!(tree.len(), model.len());
        assert!(tree.height >= 2, "the tree grew {} levels", tree.height);
        // every key found, and keys nobody put absent
        for (key, id) in &model {
            assert_eq!(tree.get(key), Some(&live(*id)));
        }
        assert_eq!(tree.get(&[0xee; 20]), None);
        // a walk from each of a few bounds is the model's range from it
        for bound in [Bound::Unbounded, Bound::Included(&[0x40u8][..]), Bound::Excluded(&[0x80u8, 0x80][..]), Bound::Included(&[0xffu8; 13][..])] {
            let mut cursor = tree.seek(bound);
            let mut walked = Vec::new();
            while let Some((key, value)) = tree.at(cursor) {
                walked.push((key.as_bytes().to_vec(), format!("{value:?}")));
                cursor = tree.next(cursor);
            }
            let want: Vec<(Vec<u8>, String)> = model
                .range::<[u8], _>((bound, Bound::Unbounded))
                .map(|(key, id)| (key.clone(), format!("{:?}", live(*id))))
                .collect();
            assert_eq!(walked, want);
        }
        // its least and greatest encodings, read with no search, are the model's (item 486)
        assert_eq!(tree.first_key().map(|key| key.as_bytes().to_vec()), model.keys().next().cloned());
        assert_eq!(tree.last_key().map(|key| key.as_bytes().to_vec()), model.keys().next_back().cloned());
        // every leaf given back, the pool holding each one for the next map
        let leaves = tree.leaves.len();
        assert!(leaves > model.len() / LEAF, "{leaves} leaves for {} entries", model.len());
        while tree.drain_into(&mut pool, 7) {}
        assert!(tree.len() == 0 && tree.at(tree.start()).is_none());
        assert!(tree.first_key().is_none() && tree.last_key().is_none());
        assert_eq!(pool.len(), leaves);
        tree.retire(&mut pool);
        assert_eq!(pool.trees.len(), 1);
    }

    /// A map's least and greatest encodings are the model's after every insert, the copies it keeps of them or, for an
    /// encoding too long to keep in place, its leaves read, and an emptied map holds none
    /// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md))
    #[test]
    fn a_maps_bounds_are_its_least_and_greatest_held_in_place_or_not() {
        // an empty map holds no bounds
        let (mut tree, mut model, mut pool) = (DeltaTree::default(), BTreeMap::new(), LeafPool::new());
        assert!(tree.first_key().is_none() && tree.last_key().is_none());
        let mut state = 0x0bad_cafe_1234_5677u64;
        for step in 0..20_000u64 {
            // a xorshift's next state
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            // keys of one to sixty bytes, past the thirty held in place now and then
            let len = 1 + (state % 60) as usize;
            let key: Vec<u8> = state.to_be_bytes().iter().cycle().take(len).copied().collect();
            // the map and the model given the same key
            tree.insert(&key, live(step), &mut pool);
            model.insert(key, step);
            // its bounds read back and held to the model's
            let first = tree.first_key().map(|key| key.as_bytes().to_vec());
            let last = tree.last_key().map(|key| key.as_bytes().to_vec());
            assert_eq!(first.as_ref(), model.keys().next(), "the least after {step} inserts");
            assert_eq!(last.as_ref(), model.keys().next_back(), "the greatest after {step} inserts");
        }
        // the inserts grew the tree past one level of internal nodes
        assert!(tree.height >= 2, "the tree grew {} levels", tree.height);
        // an emptied map holds none, and one taken again from the pool holds its own
        while tree.drain_into(&mut pool, 7) {}
        assert!(tree.first_key().is_none() && tree.last_key().is_none());
        tree.retire(&mut pool);
        let mut again = pool.take_tree();
        assert!(again.first_key().is_none() && again.last_key().is_none());
        again.insert(&[5, 5], live(1), &mut pool);
        assert_eq!(again.first_key().map(OrderKey::as_bytes), Some(&[5u8, 5][..]));
        assert_eq!(again.last_key().map(OrderKey::as_bytes), Some(&[5u8, 5][..]));
    }

    /// A map from a pool a map of its size filled and gave back allocates nothing
    #[test]
    fn a_map_from_a_full_pool_allocates_nothing() {
        // a pool filled by one map and given back, its tree too
        let (mut first, mut pool) = (DeltaTree::default(), LeafPool::new());
        for at in 0..10_000u32 {
            first.insert(&at.to_be_bytes(), live(u64::from(at)), &mut pool);
        }
        while first.drain_into(&mut pool, 64) {}
        first.retire(&mut pool);
        // the second map of the same entries in another order takes every node and both arenas from the pool
        let mut second = pool.take_tree();
        let ((), made) = crate::server::alloc_count::allocations_of(|| {
            for at in 0..10_000u32 {
                second.insert(&(at * 7 % 10_000).to_be_bytes(), live(u64::from(at)), &mut pool);
            }
        });
        assert!(made <= 4, "10,000 inserts from a full pool allocated {made} times");
    }
}
