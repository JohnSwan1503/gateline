//! A fixed table of words indexed by `u16`, with zero reserved to mean none, so an index can
//! sit in a lane of another word: the trip lane of a request, the leader of a trip.
//!
//! Claiming an index is one `fetch_or` on a bitmap word: the first to set a bit owns it, and
//! a claimer whose `fetch_or` finds the bit already set moves to the next clear one, so a
//! claim is bounded by the bitmap and never loops on contention. Releasing is one `fetch_and`.
//! Each thread starts its scan at an offset of its own, and each bitmap word has a cache line
//! to itself, so concurrent claimers seldom meet on a word or a line at all.
//! [`Arena::claim_from`] takes the starting index instead, for a caller with a better idea,
//! such as the index it last released.
//!
//! There is no generation counter. An index may be released only once nothing live refers to
//! it, which for a trip means after every member's request has been finished, and the leader
//! does that before releasing the trip.
#![cfg_attr(feature = "internals", doc = "```")]
#![cfg_attr(not(feature = "internals"), doc = "```ignore")]
//! use gateline::{
//!     internals::{
//!         Arena,
//!         AtomicTrip,
//!         Trip,
//!     },
//!     profile::Sharing,
//! };
//!
//! let trips = Arena::new(64, |_| AtomicTrip::new(Trip::new(Sharing::Singular, 0)));
//! let index = trips.claim().expect("room");
//! assert_ne!(index, 0, "zero means none");
//! trips.get(index).reset(Trip::new(Sharing::Any, 2));
//! // ... publish `index` in a request word, run the trip, finish its members ...
//! trips.release(index);
//! ```

#[cfg(test)]
mod tests;

use core::{
    cell::Cell,
    sync::atomic::{
        AtomicU64,
        AtomicUsize,
        Ordering,
    },
};

use crate::line::Line;

/// ## Arena
///
/// `capacity` entries at indices `1..=capacity`, and a bitmap of which are claimed.
pub struct Arena<T> {
    /// One word per 64 entries, each on a cache line of its own, so threads scanning
    /// different words do not share a line either. Costs a cache line per 64 entries.
    claimed: Box<[Line<AtomicU64>]>,
    entries: Box<[T]>,
    /// This arena's number, never reused, by which a thread knows the home it kept is this
    /// arena's. Zero is none.
    id: usize,
}

const BITS: usize = u64::BITS as usize;

/// The next arena's number.
static ARENAS: AtomicUsize = AtomicUsize::new(1);

thread_local! {
    /// The arenas this thread last claimed from, by the low bit of their number, and its home
    /// in each. Two, so that the two arenas a pool makes one after the other, its trips and
    /// its slots, which the scheduler claims from in turn, keep a home each.
    static HOMES: [Cell<(usize, u16)>; 2] = const { [Cell::new((0, 0)), Cell::new((0, 0))] };
}

impl<T> Arena<T> {
    /// `capacity` entries, each built by `entry` from its index, `1..=capacity`.
    pub fn new(capacity: u16, entry: impl FnMut(u16) -> T) -> Arena<T> {
        let entries = (1..=capacity)
            .map(entry)
            .collect::<Vec<T>>()
            .into_boxed_slice();
        let words = (capacity as usize).div_ceil(BITS);
        let claimed = (0..words)
            .map(|word| {
                // Bits past the capacity are claimed forever.
                let first_past = (capacity as usize).saturating_sub(word * BITS).min(BITS);
                let past = if first_past == BITS {
                    0
                } else {
                    u64::MAX << first_past
                };
                Line(AtomicU64::new(past))
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Arena {
            claimed,
            entries,
            id: ARENAS.fetch_add(1, Ordering::Relaxed),
        }
    }

    pub fn capacity(&self) -> u16 {
        self.entries.len() as u16
    }

    /// The entry at `index`.
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity.
    #[inline]
    pub fn get(&self, index: u16) -> &T {
        assert!(index != 0, "index zero means none");
        &self.entries[index as usize - 1]
    }

    /// Claim a free index, or `None` if every one is taken.
    ///
    /// Starts the scan at this thread's own offset; see [`Arena::claim_from`].
    #[inline]
    pub fn claim(&self) -> Option<u16> {
        self.claim_from(self.home())
    }

    /// Claim the first free index at or after `near`, wrapping round, or `None` if every one
    /// is taken.
    ///
    /// For each bitmap word, the lowest clear bit, by one `fetch_or`. A bit someone else set
    /// first just moves on, so this is bounded by the bitmap, not by contention. `near` is
    /// clamped to `1..=capacity`.
    #[inline]
    pub fn claim_from(&self, near: u16) -> Option<u16> {
        let words = self.claimed.len();
        if words == 0 {
            return None;
        }
        let (first_word, first_bit) = Self::locate(near.clamp(1, self.capacity()));
        let low = (1u64 << first_bit) - 1;
        // One pass per word, then back to the first for the bits before `near`.
        for step in 0..=words {
            // Past the end at most once, so a subtraction wraps it rather than a division.
            let word = match first_word + step {
                past if past >= words => past - words,
                word => word,
            };
            let skip = match step {
                0 => low,
                _ if step == words => !low,
                _ => 0,
            };
            let claimed = &self.claimed[word].0;
            let mut seen = claimed.load(Ordering::Relaxed) | skip;
            while seen != u64::MAX {
                let bit = (!seen).trailing_zeros() as usize;
                let mask = 1 << bit;
                let prior = claimed.fetch_or(mask, Ordering::AcqRel);
                if prior & mask == 0 {
                    return Some((word * BITS + bit + 1) as u16);
                }
                seen = prior | skip;
            }
        }
        None
    }

    /// Where this thread starts its scans: threads number themselves on first use, and
    /// successive threads start 67 indices apart, which is a different word and a different
    /// bit of it. Worked out once per thread and arena and kept, so a claim pays one
    /// thread-local read for it, and no division. A thread keeps two, by the low bit of the
    /// arena's number; one that claims from two arenas of the same bit in turn works its home
    /// out each time, a division, which is what every claim used to cost.
    #[inline]
    fn home(&self) -> u16 {
        HOMES.with(|homes| {
            let kept = &homes[self.id & 1];
            match kept.get() {
                (arena, home) if arena == self.id => home,
                _ => {
                    let capacity = self.capacity() as usize;
                    let home = match capacity {
                        0 => 0,
                        _ => (thread_ordinal() * 67 % capacity) as u16 + 1,
                    };
                    kept.set((self.id, home));
                    home
                }
            }
        })
    }

    /// Give `index` back. One `fetch_and`.
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity. Releasing an index that was not
    /// claimed is a bug, caught in debug builds.
    #[inline]
    pub fn release(&self, index: u16) {
        assert!(index != 0 && index <= self.capacity(), "no such index");
        let (word, bit) = Self::locate(index);
        let prior = self.claimed[word]
            .0
            .fetch_and(!(1 << bit), Ordering::AcqRel);
        debug_assert!(prior & (1 << bit) != 0, "released an index nobody held");
    }

    /// Is `index` claimed right now?
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity.
    #[cfg(any(test, feature = "internals"))]
    pub fn is_claimed(&self, index: u16) -> bool {
        assert!(index != 0 && index <= self.capacity(), "no such index");
        let (word, bit) = Self::locate(index);
        self.claimed[word].0.load(Ordering::Acquire) & (1 << bit) != 0
    }

    fn locate(index: u16) -> (usize, usize) {
        let bit = index as usize - 1;
        (bit / BITS, bit % BITS)
    }
}

/// This thread's number, handed out on first use.
fn thread_ordinal() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static ORDINAL: Cell<usize> = const { Cell::new(usize::MAX) };
    }
    ORDINAL.with(|ordinal| {
        let mut n = ordinal.get();
        if n == usize::MAX {
            n = NEXT.fetch_add(1, Ordering::Relaxed);
            ordinal.set(n);
        }
        n
    })
}
