//! An encode step's serializer: every partition it copies off its loop written into a buffer of its
//! own reserved at the partition's counted size, through one arena and one sharing map for the whole
//! step
//! ([O188](../../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
//!
//! `rkyv::to_bytes` grows its buffer from empty, so a kibibyte row was allocated three times and its
//! body copied once more as the buffer doubled past it, and it built a serializer afresh for every
//! row: its thread's arena taken and shrunk and a sharing map made. On europa, side A of O188's
//! profile spent 74% of a kibibyte row's encode step in the system allocator (48% under mimalloc),
//! most of it `realloc`, and 8 to 16% building serializers.
//!
//! # Invariants
//!
//! **A value is written as `rkyv::to_bytes` writes it.** The serializer is the one `to_bytes` builds:
//! the same writer, an arena handle and a sharing map, the map cleared after each value so no
//! value's shared pointers reach the next. Only the buffer's capacity differs.
//!
//! **A step's serializer never outlives its step.** It borrows its thread's arena for the step, and
//! gives it back, shrunk, when the step ends.

use rkyv::api::high::HighSerializer;
use rkyv::rancor::Error;
use rkyv::ser::allocator::{Arena, ArenaHandle};
use rkyv::ser::sharing::Share;
use rkyv::ser::Serializer;
use rkyv::util::AlignedVec;
use rkyv::Serialize;

/// One step's serializer: each value into a buffer of its own, through one arena and one sharing map
/// for the whole step (O188)
pub struct StepSerializer<'arena> {
    /// The thread's arena, borrowed for the step
    arena: &'arena mut Arena,
    /// The sharing map, cleared after each value
    share: Share,
}

impl StepSerializer<'_> {
    /// Run a step with a serializer of its own, over its thread's arena
    ///
    /// # Arguments
    ///
    /// * `step` - The step, given the serializer
    pub fn with<T>(step: impl FnOnce(&mut StepSerializer<'_>) -> T) -> T {
        // the thread's arena for the whole step, given back shrunk once it ends, as to_bytes does for
        // each value
        rkyv::util::with_arena(|arena| {
            let mut serializer = StepSerializer {
                arena,
                share: Share::new(),
            };
            step(&mut serializer)
        })
    }

    /// Serialize a value into a buffer of its own reserved at a capacity, as `rkyv::to_bytes` writes it
    ///
    /// A capacity at least the value's archived bytes means its buffer is allocated once and never grown;
    /// a smaller one is grown as `to_bytes` grows its own.
    ///
    /// # Arguments
    ///
    /// * `value` - The value
    /// * `capacity` - The bytes its buffer is reserved at
    ///
    /// # Errors
    ///
    /// Fails if the value cannot be archived, as `to_bytes` fails.
    pub fn serialize<V>(&mut self, value: &V, capacity: usize) -> Result<AlignedVec, Error>
    where
        V: for<'a> Serialize<HighSerializer<AlignedVec, ArenaHandle<'a>, Error>>,
    {
        // the step's sharing map, held by the serializer while it writes this value
        let share = std::mem::take(&mut self.share);
        let mut serializer = Serializer::new(AlignedVec::with_capacity(capacity), self.arena.acquire(), share);
        let written = rkyv::api::serialize_using::<_, Error>(value, &mut serializer);
        // the map back for the next value, cleared so none of this value's pointers reach it
        let (writer, _, mut share) = serializer.into_raw_parts();
        share.clear();
        self.share = share;
        written.map(|_| writer)
    }
}

#[cfg(test)]
mod tests {
    use super::StepSerializer;
    use crate::server::alloc_count::allocations_of;
    use rkyv::{Archive, Deserialize, Serialize};

    /// A row of two strings out of line, as a table's row of a title and a body is
    #[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
    struct Row {
        /// Its key
        id: u64,
        /// Its title, out of line past eight bytes
        title: String,
        /// Its body
        body: String,
    }

    /// A row of a body of some bytes
    ///
    /// # Arguments
    ///
    /// * `id` - Its key
    /// * `body` - Its body's bytes
    fn row(id: u64, body: usize) -> Row {
        Row {
            id,
            title: format!("item {id:08}"),
            body: "i".repeat(body),
        }
    }

    /// A value a step's serializer writes is the bytes `to_bytes` writes, whatever its buffer's
    /// capacity, and one step's values are each their own (O188)
    #[test]
    fn a_value_serialized_in_a_step_is_its_to_bytes() {
        let rows: Vec<Row> = (0..20).map(|id| row(id, 37 * id as usize)).collect();
        StepSerializer::with(|step| {
            for row in &rows {
                let expected = rkyv::to_bytes::<rkyv::rancor::Error>(row).expect("archived");
                // reserved at more than it needs, at none, and at too little: the same bytes each way
                for capacity in [expected.len() + 64, 0, expected.len() / 2] {
                    let written = step.serialize(row, capacity).expect("archived");
                    assert_eq!(written.as_slice(), expected.as_slice(), "row {} at {capacity}", row.id);
                }
            }
        });
    }

    /// A value reserved at its size is one allocation, where `to_bytes` grows its buffer from empty
    /// and allocates again at each doubling (O188)
    #[test]
    fn a_value_reserved_at_its_size_allocates_once() {
        let kib = row(1, 1_000);
        let size = rkyv::to_bytes::<rkyv::rancor::Error>(&kib).expect("archived").len();
        // the thread's arena warmed, as a shard's is after its first step
        StepSerializer::with(|step| step.serialize(&kib, size).expect("archived"));
        let (_, grown) = allocations_of(|| rkyv::to_bytes::<rkyv::rancor::Error>(&kib).expect("archived"));
        let (_, reserved) = allocations_of(|| {
            StepSerializer::with(|step| {
                // a step of ten rows, each its own buffer
                (0..10).map(|_| step.serialize(&kib, size).expect("archived")).collect::<Vec<_>>()
            })
        });
        assert!(grown >= 3, "to_bytes allocated {grown} times for a kibibyte row");
        // ten buffers and the vector holding them
        assert_eq!(reserved, 11, "a step of ten rows reserved at their size allocated {reserved} times");
    }
}
