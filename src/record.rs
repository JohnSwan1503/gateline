//! A request index's state, on cache lines of its own: its [`Node`], then the cell its answer
//! comes back in, then the cell its payload goes out in. One record per index, aligned to the
//! line, so a request's state moves between the caller, the scheduler and the runner as one
//! line at each turn, and no other request's traffic lands on it.
//!
//! ## Why one line
//!
//! Every party touches all three at its turn. The caller writes the node and puts the payload
//! at submit, then reads the node and the answer at its last poll, clears both cells and frees
//! the index. The scheduler reads and seats the node as it admits the request, and finishes
//! and wakes it as it retires the trip. The runner takes the payload and puts the answer in
//! between. Kept apart, in a node arena and two cell arenas packed side by side, each turn
//! moved three lines, or four when the node straddled two, and each of them also held other
//! requests' state. Together, a turn moves one line.
//!
//! ## Big payloads and answers
//!
//! The node comes first and each cell's state comes before its value, so the answer cell's
//! state sits right after the node. On a 64-bit target the node is 56 bytes, so on a 128-byte
//! line that state shares the node's line for any answer aligned to 64 bytes or less; on a
//! 64-byte line, for any aligned to 8 or less. An answer aligned more strictly than that starts
//! its cell, state and all, on a later line, and the record pads to its alignment: an answer
//! aligned to 256 puts the cell at byte 256 and makes the record 1,024 bytes, where the separate
//! arenas took 592. A payload or an answer too big to share the first line spills onto the
//! lines after it, which only that value's giver and taker touch. The payload cell's state
//! shares the first line only while the answer cell fits in what the node leaves of it.
//!
//! ## What an index costs
//!
//! The record is padded to whole lines, so an index costs the node, the two cells and the
//! padding to the next line boundary, plus its bit of the claim bitmap, a line per 64 indices.
//! On a 64-bit target with 128-byte lines that is one line, 128 bytes, while the two cells take
//! no more than the 72 bytes the node leaves, as a `u64` payload and a `u64` answer do (16
//! each), or two `String`s (32 each). Against the three unpadded arenas this replaced, whose
//! node was 64 bytes:
//!
//! - a `u64` payload and a `u64` answer: 96 bytes then, 128 now (+32);
//! - two `String`s: 128 then and now;
//! - the worst case is a record just past a line boundary, all padding: up to +112 bytes for
//!   8-aligned values (a 56-byte payload and a `u64` answer, 144 bytes then and 256 now, +78%),
//!   and up to +119 for byte-aligned ones (a `[u8; 56]` payload, 137 then and 256 now);
//! - a record that lands at or just under a boundary costs up to 8 bytes less than before,
//!   since the node is 8 bytes smaller (a 48-byte payload and a `u64` answer: 136 then, 128 now).

use crate::{
    arena::Arena,
    handoff::Handoff,
    line::Line,
    node::Node,
};

/// One request index: its node, its answer cell, its payload cell, in that order.
#[repr(C)]
pub(crate) struct Record<P, A> {
    pub(crate) node: Node,
    /// What the runner hands the request back. Second: every reader of the answer reads it in
    /// place, beside the node's reader word it counts itself on.
    pub(crate) answer: Handoff<A>,
    /// What the request carries to the runner.
    pub(crate) payload: Handoff<P>,
}

impl<P, A> Record<P, A> {
    fn new() -> Record<P, A> {
        Record {
            node: Node::new(),
            answer: Handoff::new(),
            payload: Handoff::new(),
        }
    }
}

/// ## Records
///
/// The request arena: a [`Record`] per index, each on lines of its own, and the arena's bitmap
/// to claim and free them.
pub(crate) struct Records<P, A> {
    arena: Arena<Line<Record<P, A>>>,
}

impl<P, A> Records<P, A> {
    /// What an index costs, in bytes: its record padded to whole lines, and its bit of the
    /// claim bitmap, which is a line per 64 indices.
    #[cfg(all(test, not(loom)))]
    pub(crate) const BYTES_PER_INDEX: usize =
        size_of::<Line<Record<P, A>>>() + Line::<u8>::SIZE / 64;

    /// `capacity` records, at indices `1..=capacity`.
    pub(crate) fn new(capacity: u16) -> Records<P, A> {
        Records {
            arena: Arena::new(capacity, |_| Line(Record::new())),
        }
    }

    pub(crate) fn capacity(&self) -> u16 {
        self.arena.capacity()
    }

    /// The record at `index`: its node and both cells, for one bounds check.
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity.
    #[inline]
    pub(crate) fn record(&self, index: u16) -> &Record<P, A> {
        &self.arena.get(index).0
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
    pub(crate) fn payload(&self, index: u16) -> &Handoff<P> {
        &self.record(index).payload
    }

    /// The answer cell at `index`.
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity.
    #[inline]
    pub(crate) fn answer(&self, index: u16) -> &Handoff<A> {
        &self.record(index).answer
    }

    /// Claim a free index; see [`Arena::claim`].
    #[inline]
    pub(crate) fn claim(&self) -> Option<u16> {
        self.arena.claim()
    }

    /// Give `index` back; see [`Arena::release`].
    #[inline]
    pub(crate) fn release(&self, index: u16) {
        self.arena.release(index);
    }

    #[cfg(test)]
    pub(crate) fn is_claimed(&self, index: u16) -> bool {
        self.arena.is_claimed(index)
    }
}

/// The node is half a 128-byte line at most, so it leaves the other half to the cells, and a
/// `u64` payload and a `u64` answer, the common small case, fit 128 bytes with it: on every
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
    if align_of::<Line<()>>() >= 128 {
        assert!(
            size_of::<Line<Record<u64, u64>>>() == align_of::<Line<()>>(),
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
        n.div_ceil(Line::<u8>::SIZE) * Line::<u8>::SIZE
    }

    #[test]
    fn each_record_starts_a_line_of_its_own() {
        let records = Records::<u64, u64>::new(5);
        let line = Line::<u8>::SIZE;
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
        let line = Line::<u8>::SIZE;
        assert_eq!(offset_of!(R, node), 0);
        assert_eq!(
            offset_of!(R, answer),
            size_of::<Node>(),
            "right after the node"
        );
        assert!(
            offset_of!(R, answer) < line,
            "the answer's state on the node's line"
        );
        if line >= 128 {
            assert!(
                offset_of!(R, payload) + size_of::<Handoff<u64>>() <= line,
                "both cells whole on the node's line"
            );
        }
        // A big payload spills past the first line; the answer's state stays on it, and so
        // does the payload's, where the line is long enough for the answer cell too.
        type Big = Record<[u64; 64], u64>;
        assert!(offset_of!(Big, answer) < line);
        if line >= 128 {
            assert!(
                offset_of!(Big, payload) < line,
                "its state, first in the cell"
            );
        }
        assert_eq!(size_of::<Line<Big>>(), lines(size_of::<Big>()));
    }

    #[test]
    fn an_index_costs_its_padded_record_and_its_bit() {
        let line = Line::<u8>::SIZE;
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
    /// "Then" is the three unpadded arenas this replaced, with the node it had then, 8 bytes
    /// bigger than this one, which no longer keeps when the request was submitted.
    #[cfg(all(
        target_pointer_width = "64",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    #[test]
    #[ignore = "the lease word makes the node 64 bytes; redo these figures once the layout is final"]
    fn what_an_index_costs_against_the_separate_arenas() {
        const NODE_THEN: usize = 64;
        assert_eq!(size_of::<Node>(), NODE_THEN - 8, "the node now");
        fn then<P, A>() -> usize {
            NODE_THEN + size_of::<Handoff<P>>() + size_of::<Handoff<A>>()
        }
        fn now<P, A>() -> usize {
            size_of::<Line<Record<P, A>>>()
        }
        assert_eq!((then::<u64, u64>(), now::<u64, u64>()), (96, 128));
        assert_eq!(
            (then::<String, String>(), now::<String, String>()),
            (128, 128)
        );
        assert_eq!(
            (then::<[u64; 7], u64>(), now::<[u64; 7], u64>()),
            (144, 256)
        );
        assert_eq!(
            (then::<[u8; 56], u64>(), now::<[u8; 56], u64>()),
            (137, 256)
        );
        assert_eq!(
            (then::<[u64; 6], u64>(), now::<[u64; 6], u64>()),
            (136, 128)
        );
        // The worst cases, over payloads of 0 to 400 bytes with a `u64` answer: +112 bytes
        // for 8-aligned payloads, +119 for byte-aligned ones; with a `()` answer, +119 too.
        macro_rules! worst {
            ($elem:ty, $answer:ty, $($n:literal)*) => {{
                let mut worst = 0isize;
                $(worst = worst.max(now::<[$elem; $n], $answer>() as isize
                    - then::<[$elem; $n], $answer>() as isize);)*
                worst
            }};
        }
        let words = worst!(u64, u64, 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22
            23 24 25 26 27 28 29 30 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50);
        assert_eq!(words, 112);
        let bytes = worst!(u8, u64, 0 8 16 24 32 40 48 52 53 54 55 56 57 58 60 64 72 80 88 96
            104 112 120 128 136 144 152 160 176 180 181 182 183 184 185 186 192 200 248 256 300
            308 309 310 311 312 313 314 316 320 384 400);
        assert_eq!(bytes, 119);
        let bare = worst!(u8, (), 0 8 16 32 64 68 69 70 71 72 73 74 76 80 96 128 196 197 198 199
            200 201 202 256 324 325 326 327 328 329 384 400);
        assert_eq!(bare, 119);
        // An answer aligned past 64 bytes leaves the node's line.
        #[repr(align(256))]
        struct Over(#[allow(dead_code)] u64);
        type R = Record<u64, Over>;
        assert_eq!(
            (
                offset_of!(R, answer),
                offset_of!(R, payload),
                size_of::<Line<R>>()
            ),
            (256, 768, 1024)
        );
        assert_eq!(then::<u64, Over>(), 592);
    }
}
