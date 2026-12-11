//! A request index's state, on cache lines of its own: its [`Node`], then the cell its response
//! comes back in, then the cell its payload goes out in. One record per index, aligned to the
//! line, so a request's state moves between the caller, the scheduler and the runner as one
//! line at each turn, and no other request's traffic lands on it.
//!
//! ## Why one line
//!
//! Every party touches all three at its turn. The caller writes the node and puts the payload
//! at submit, then reads the node and the response at its last poll, clears both cells and frees
//! the index. The scheduler reads and writes the node as it attaches the request, and finishes
//! and wakes it as it retires the group. The runner takes the payload and puts the response in
//! between. In a slab of nodes and one of each cell, packed side by side, every turn would
//! move three lines, each of which also held other requests' state. Together, a turn moves
//! one.
//!
//! ## Big payloads and responses
//!
//! The node comes first and each cell's state comes before its value, so the response cell's
//! state sits right after the node. On a 64-bit target the node is 64 bytes: half of a
//! 128-byte line, which the response cell's state then shares with it for any response aligned to
//! 64 bytes or less, and the whole of a 64-byte line, where the cells start the next. A
//! response aligned more strictly than the line starts its cell, state and all, on a later one,
//! and the record pads to its alignment: a response aligned to 256 puts the cell at byte 256 and
//! makes the record 1,024 bytes. A payload or a response too big to share the first line spills
//! onto the lines after it, which only that value's giver and consumer touch. The payload cell's
//! state shares the first line only while the response cell fits in what the node leaves of it.
//!
//! ## What an index costs
//!
//! The record is padded to whole lines, so an index costs the node, the two cells and the
//! padding to the next line boundary, plus its bit of the claim bitmap, a line per 64 indices.
//! On a 64-bit target with 128-byte lines that is one line, 128 bytes, while the two cells fit
//! the 64 bytes the node leaves: a `u64` payload and a `u64` response (16 each), or two
//! `String`s (32 each), which fill it. A byte more is a line more: a 48-byte payload and a
//! `u64` response make a record of 136 bytes, which costs 256.

use crate::{
    cache_padded::CachePadded,
    handoff::Handoff,
    node::Node,
    slab::Slab,
};

/// One request index: its node, its response cell, its payload cell, in that order.
#[repr(C)]
pub(crate) struct Record<Req, Res> {
    pub(crate) node: Node,
    /// What the runner hands the request back. Second: every reader of the response reads it in
    /// place, beside the node's reader word it counts itself on.
    pub(crate) response: Handoff<Res>,
    /// What the request carries to the runner.
    pub(crate) payload: Handoff<Req>,
}

impl<Req, Res> Record<Req, Res> {
    fn new() -> Record<Req, Res> {
        Record {
            node: Node::new(),
            response: Handoff::new(),
            payload: Handoff::new(),
        }
    }
}

/// The request slab: a [`Record`] per index, each on lines of its own, and the slab's bitmap
/// to claim and free them.
pub(crate) struct Records<Req, Res> {
    slab: Slab<CachePadded<Record<Req, Res>>>,
}

impl<Req, Res> Records<Req, Res> {
    /// What an index costs, in bytes: its record padded to whole lines, and its bit of the
    /// claim bitmap, which is a line per 64 indices.
    #[cfg(all(test, not(loom)))]
    pub(crate) const BYTES_PER_INDEX: usize =
        size_of::<CachePadded<Record<Req, Res>>>() + CachePadded::<u8>::SIZE / 64;

    /// `capacity` records, at indices `1..=capacity`.
    pub(crate) fn new(capacity: u16) -> Records<Req, Res> {
        Records {
            slab: Slab::new(capacity, |_| CachePadded(Record::new())),
        }
    }

    pub(crate) fn capacity(&self) -> u16 {
        self.slab.capacity()
    }

    /// The record at `index`: its node and both cells, for one bounds check.
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity.
    #[inline]
    pub(crate) fn record(&self, index: u16) -> &Record<Req, Res> {
        &self.slab.get(index).0
    }

    /// The node at `index`.
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity.
    #[inline]
    pub(crate) fn get(&self, index: u16) -> &Node {
        &self.record(index).node
    }

    /// The payload cell at `index`.
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity.
    #[inline]
    pub(crate) fn payload(&self, index: u16) -> &Handoff<Req> {
        &self.record(index).payload
    }

    /// The response cell at `index`.
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity.
    #[inline]
    pub(crate) fn response(&self, index: u16) -> &Handoff<Res> {
        &self.record(index).response
    }

    /// Claim a free index; see [`Slab::claim`]. For tests that stand in for a caller: a
    /// caller claims by its priority, [`claim_within`](Records::claim_within).
    #[cfg(test)]
    pub(crate) fn claim(&self) -> Option<u16> {
        self.slab.claim()
    }

    /// How many indices are claimed; see [`Slab::in_use`].
    #[cfg(feature = "metrics")]
    pub(crate) fn in_use(&self) -> u16 {
        self.slab.in_use()
    }

    /// Claim a free index no greater than `limit`; see [`Slab::claim_within`].
    #[inline]
    pub(crate) fn claim_within(&self, limit: u16) -> Option<u16> {
        self.slab.claim_within(limit)
    }

    /// Give `index` back; see [`Slab::release`].
    #[inline]
    pub(crate) fn release(&self, index: u16) {
        self.slab.release(index);
    }

    #[cfg(test)]
    pub(crate) fn is_claimed(&self, index: u16) -> bool {
        self.slab.is_claimed(index)
    }
}

/// The node is half a 128-byte line at most, so it leaves the other half to the cells, and a
/// `u64` payload and a `u64` response, the common small case, fit 128 bytes with it: on every
/// target. Where the line is that long or longer, that record is one line; where it is shorter
/// (64 bytes on most other targets, 32 on small ARM and MIPS), the record spans the lines its
/// size asks and still shares none of them, which the build does not pin. Loom's atomics are
/// bigger, so only the shipped build is pinned.
#[cfg(not(loom))]
const _: () = {
    assert!(
        size_of::<Node>() <= 64,
        "the node takes half a 128-byte line at most"
    );
    assert!(
        size_of::<Record<u64, u64>>() <= 128,
        "a u64 request fits 128 bytes"
    );
    if align_of::<CachePadded<()>>() >= 128 {
        assert!(
            size_of::<CachePadded<Record<u64, u64>>>() == align_of::<CachePadded<()>>(),
            "a u64 request is one line, where a line is 128 bytes or more"
        );
    }
};

#[cfg(all(test, not(loom)))]
mod tests {
    use core::mem::offset_of;

    use super::*;

    /// Whole lines, rounding up: what `n` bytes of record take on this target.
    fn lines(n: usize) -> usize {
        n.div_ceil(CachePadded::<u8>::SIZE) * CachePadded::<u8>::SIZE
    }

    #[test]
    fn each_record_starts_a_line_of_its_own() {
        let records = Records::<u64, u64>::new(5);
        let line = CachePadded::<u8>::SIZE;
        for index in 1..=5 {
            let at = core::ptr::from_ref(records.record(index)).addr();
            assert_eq!(at % line, 0, "index {index} starts a line");
            assert_eq!(
                core::ptr::from_ref(records.get(index)).addr(),
                at,
                "the node first"
            );
        }
        let next = core::ptr::from_ref(records.record(2)).addr();
        assert_eq!(
            next - core::ptr::from_ref(records.record(1)).addr(),
            lines(size_of::<Record<u64, u64>>()),
            "whole lines apiece: one, where a line is 128 bytes"
        );
    }

    #[test]
    fn the_cells_states_sit_on_the_first_line_beside_the_node() {
        type R = Record<u64, u64>;
        let line = CachePadded::<u8>::SIZE;
        assert_eq!(offset_of!(R, node), 0);
        assert_eq!(
            offset_of!(R, response),
            size_of::<Node>(),
            "right after the node"
        );
        assert!(
            offset_of!(R, response) < line,
            "the response's state on the node's line"
        );
        if line >= 128 {
            assert!(
                offset_of!(R, payload) + size_of::<Handoff<u64>>() <= line,
                "both cells whole on the node's line"
            );
        }
        // A big payload spills past the first line; the response's state stays on it, and so
        // does the payload's, where the line is long enough for the response cell too.
        type Big = Record<[u64; 64], u64>;
        assert!(offset_of!(Big, response) < line);
        if line >= 128 {
            assert!(
                offset_of!(Big, payload) < line,
                "its state, first in the cell"
            );
        }
        assert_eq!(size_of::<CachePadded<Big>>(), lines(size_of::<Big>()));
    }

    #[test]
    fn an_index_costs_its_padded_record_and_its_bit() {
        let line = CachePadded::<u8>::SIZE;
        let bit = line / 64;
        assert_eq!(
            Records::<u64, u64>::BYTES_PER_INDEX,
            lines(size_of::<Record<u64, u64>>()) + bit
        );
        assert_eq!(
            Records::<String, String>::BYTES_PER_INDEX,
            lines(size_of::<Record<String, String>>()) + bit
        );
        if line >= 128 {
            assert_eq!(Records::<u64, u64>::BYTES_PER_INDEX, line + bit, "one line");
            assert_eq!(
                Records::<String, String>::BYTES_PER_INDEX,
                line + bit,
                "two strings still fit"
            );
        }
    }

    /// The figures the module docs give, on the target they are for: 64-bit, 128-byte lines.
    #[cfg(all(
        target_pointer_width = "64",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    #[test]
    fn the_figures_the_docs_give() {
        fn costs<Req, Res>() -> (usize, usize) {
            (
                size_of::<Record<Req, Res>>(),
                size_of::<CachePadded<Record<Req, Res>>>(),
            )
        }
        assert_eq!(size_of::<Node>(), 64, "half a line");
        assert_eq!(costs::<u64, u64>(), (96, 128));
        assert_eq!(costs::<String, String>(), (128, 128), "which fill it");
        assert_eq!(costs::<[u64; 6], u64>(), (136, 256), "a byte more");
        // A response aligned past the line leaves the node's.
        #[repr(align(256))]
        struct Over(#[allow(dead_code)] u64);
        type R = Record<u64, Over>;
        assert_eq!(
            (
                offset_of!(R, response),
                offset_of!(R, payload),
                size_of::<CachePadded<R>>()
            ),
            (256, 768, 1024)
        );
    }
}
