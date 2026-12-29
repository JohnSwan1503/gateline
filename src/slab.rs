//! A fixed table of words indexed by `u16`, with zero reserved to mean none, so an index can
//! sit in a field of another word: the group field of a request, the leader of a group.
//!
//! Claiming an index is one `fetch_or` on a bitmap word: the first to set a bit owns it, and
//! a claimer whose `fetch_or` finds the bit already set moves to the next clear one, so a
//! claim is bounded by the bitmap and never loops on contention. Releasing is one `fetch_and`.
//! Each thread starts its scan at an offset of its own, and each bitmap word has a cache line
//! to itself, so concurrent claimers seldom meet on a word or a line at all.
//! [`Slab::claim_from`] takes the starting index instead, for a caller with a better idea,
//! such as the index it last released.
//!
//! There is no generation counter. An index may be released only once nothing live refers to
//! it, which for a group means after every member's request has been finished: the scheduler
//! does that as it retires the group, before it releases the index.
#![cfg_attr(feature = "internals", doc = "```")]
#![cfg_attr(not(feature = "internals"), doc = "```ignore")]
//! use gateline::{
//!     internals::{
//!         Slab,
//!         AtomicGroup,
//!         Group,
//!     },
//!     profile::Sharing,
//! };
//!
//! let groups = Slab::new(64, |_| AtomicGroup::new(Group::new(Sharing::Unshared, 0)));
//! let index = groups.claim().expect("room");
//! assert_ne!(index, 0, "zero means none");
//! groups.get(index).reset(Group::new(Sharing::Any, 2));
//! // ... publish `index` in a request word, run the group, finish its members ...
//! groups.release(index);
//! ```

#[cfg(all(test, not(loom)))]
mod tests;

use core::{
    cell::Cell,
    sync::atomic::{
        AtomicU64,
        AtomicUsize,
        Ordering,
    },
};

use crate::cache_padded::CachePadded;

/// `capacity` entries at indices `1..=capacity`, and a bitmap of which are claimed.
pub struct Slab<T> {
    /// One word per 64 entries, or fewer for a [spread](Slab::spread) slab, each on a cache
    /// line of its own, so threads scanning different words do not share a line either. Costs
    /// a cache line per word.
    claimed: Box<[CachePadded<AtomicU64>]>,
    entries: Box<[T]>,
    /// This slab's number, never reused, by which a thread knows the home it kept is this
    /// slab's. Zero is none.
    id: usize,
    /// How many entries a bitmap word holds, as a power of two: 6 for 64.
    shift: u32,
}

const BITS: usize = u64::BITS as usize;

/// The next slab's number.
static SLABS: AtomicUsize = AtomicUsize::new(1);

thread_local! {
    /// The slabs this thread last claimed from, by the low two bits of their number, and its
    /// home in each. Four, so that the three slabs a pool makes one after the other, its
    /// requests, its groups and its slots, keep a home each: the scheduler claims from the last
    /// two in turn, and a caller that takes its own slot from the first and the last.
    static HOMES: [Cell<(usize, u16)>; 4] = const {
        [
            Cell::new((0, 0)),
            Cell::new((0, 0)),
            Cell::new((0, 0)),
            Cell::new((0, 0)),
        ]
    };
}

impl<T> Slab<T> {
    /// `capacity` entries, each built by `entry` from its index, `1..=capacity`.
    pub fn new(capacity: u16, entry: impl FnMut(u16) -> T) -> Slab<T> {
        Slab::spread(capacity, BITS, entry)
    }

    /// As [`new`](Slab::new), with `per_word` entries to a bitmap word rather than 64, so the
    /// slab spreads over more cache lines: for a small slab that many threads claim from at
    /// once, whose homes then fall in words of their own, and whose claims and releases stay on
    /// lines no other thread is moving. `per_word` is rounded up to a power of two, at most 64.
    pub fn spread(capacity: u16, per_word: usize, entry: impl FnMut(u16) -> T) -> Slab<T> {
        let per_word = per_word.clamp(1, BITS).next_power_of_two();
        let entries = (1..=capacity)
            .map(entry)
            .collect::<Vec<T>>()
            .into_boxed_slice();
        let words = (capacity as usize).div_ceil(per_word);
        let claimed = (0..words)
            .map(|word| {
                // Bits past the word's share, and past the capacity, are claimed forever.
                let first_past = (capacity as usize)
                    .saturating_sub(word * per_word)
                    .min(per_word);
                let past = if first_past == BITS {
                    0
                } else {
                    u64::MAX << first_past
                };
                CachePadded(AtomicU64::new(past))
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Slab {
            claimed,
            entries,
            id: SLABS.fetch_add(1, Ordering::Relaxed),
            shift: per_word.trailing_zeros(),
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
    /// Starts the scan at this thread's own offset; see [`Slab::claim_from`].
    #[inline]
    pub fn claim(&self) -> Option<u16> {
        self.claim_from(self.home())
    }

    /// Claim a free index, trying this thread's home first with no look: one `fetch_or`, which
    /// on a word other threads are moving costs less than a load and then a `fetch_or`, since
    /// the load pulls the line in only for the `fetch_or` to take it away again. Threads keep
    /// homes apart, so the home is usually free; if not, the word the `fetch_or` returned says
    /// so, and this scans on as [`claim`](Slab::claim) does.
    #[inline]
    pub fn claim_home(&self) -> Option<u16> {
        let home = self.home();
        if home == 0 {
            return None;
        }
        let (word, bit) = self.locate(home);
        let mask = 1 << bit;
        if self.claimed[word].0.fetch_or(mask, Ordering::AcqRel) & mask == 0 {
            return Some(home);
        }
        self.claim_past(home)
    }

    /// [`claim_from`](Slab::claim_from), for a thread that found its home taken. Out of line,
    /// so that the claim of a home that is free is all [`claim_home`](Slab::claim_home)
    /// compiles into its caller.
    #[inline(never)]
    fn claim_past(&self, home: u16) -> Option<u16> {
        self.claim_from(home)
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
        let (first_word, first_bit) = self.locate(near.clamp(1, self.capacity()));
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
                    return Some(((word << self.shift) + bit + 1) as u16);
                }
                seen = prior | skip;
            }
        }
        None
    }

    /// Claim the lowest free index of a slab that one party alone claims from and gives back to,
    /// as the scheduler does of a pool's groups: a load and a store for each, with nobody to
    /// race, where [`claim`](Slab::claim) and [`release`](Slab::release) are moves other
    /// threads could be making. Not beside either of those.
    #[inline]
    pub(crate) fn claim_alone(&self) -> Option<u16> {
        self.claimed.iter().enumerate().find_map(|(word, claimed)| {
            let seen = claimed.0.load(Ordering::Relaxed);
            (seen != u64::MAX).then(|| {
                let bit = (!seen).trailing_zeros() as usize;
                claimed.0.store(seen | 1 << bit, Ordering::Relaxed);
                ((word << self.shift) + bit + 1) as u16
            })
        })
    }

    /// Give back an index [`claim_alone`](Slab::claim_alone) claimed, by the same party.
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity, as [`release`](Slab::release) does.
    #[inline]
    pub(crate) fn release_alone(&self, index: u16) {
        assert!(index != 0 && index <= self.capacity(), "no such index");
        let (word, bit) = self.locate(index);
        let seen = self.claimed[word].0.load(Ordering::Relaxed);
        debug_assert!(seen & (1 << bit) != 0, "released an index nobody held");
        self.claimed[word]
            .0
            .store(seen & !(1 << bit), Ordering::Relaxed);
    }

    /// [`claim`](Slab::claim), of an index no greater than `limit`: what lies past it is
    /// left for claims with a higher limit, or with none.
    #[inline]
    pub fn claim_within(&self, limit: u16) -> Option<u16> {
        self.claim_from_within(self.home(), limit)
    }

    /// [`claim_from`](Slab::claim_from), of an index no greater than `limit`. A limit at the
    /// capacity or past it is no limit, and this is `claim_from`: one compare more. A limit
    /// of zero claims nothing.
    ///
    /// Otherwise the scan goes round the words that hold `1..=limit`, and passes over the
    /// bits past `limit` in the last of them. `near` is brought into that range first: a
    /// thread's home may lie past the limit, and is folded back by a subtraction while the
    /// limit is at least half the capacity, as the limits a policy sets by default are, so
    /// that threads whose homes lie past it start apart as the rest do.
    #[inline]
    pub fn claim_from_within(&self, near: u16, limit: u16) -> Option<u16> {
        if limit >= self.capacity() {
            return self.claim_from(near);
        }
        if limit == 0 {
            return None;
        }
        let (last_word, last_bit) = self.locate(limit);
        let words = last_word + 1;
        // The bits past `limit` in its word are not this claim's to take.
        let past = if last_bit + 1 == BITS {
            0
        } else {
            u64::MAX << (last_bit + 1)
        };
        let near = match near {
            0 => 1,
            near if near <= limit => near,
            near if near - limit <= limit => near - limit,
            near => (near - 1) % limit + 1,
        };
        let (first_word, first_bit) = self.locate(near);
        let low = (1u64 << first_bit) - 1;
        // As `claim_from` goes: one pass per word, then back to the first for the bits
        // before `near`.
        for step in 0..=words {
            let word = match first_word + step {
                round if round >= words => round - words,
                word => word,
            };
            let mut skip = match step {
                0 => low,
                _ if step == words => !low,
                _ => 0,
            };
            if word == last_word {
                skip |= past;
            }
            let claimed = &self.claimed[word].0;
            let mut seen = claimed.load(Ordering::Relaxed) | skip;
            while seen != u64::MAX {
                let bit = (!seen).trailing_zeros() as usize;
                let mask = 1 << bit;
                let prior = claimed.fetch_or(mask, Ordering::AcqRel);
                if prior & mask == 0 {
                    return Some(((word << self.shift) + bit + 1) as u16);
                }
                seen = prior | skip;
            }
        }
        None
    }

    /// Where this thread starts its scans: threads number themselves on first use, and
    /// successive threads start 67 indices apart, which is a different word and a different
    /// bit of it. In a spread slab, successive threads take successive words instead, and the
    /// next bit of each once every word has one. Worked out once per thread and slab and
    /// kept, so a claim pays one thread-local read for it, and no division. A thread keeps
    /// four, by the low two bits of the slab's number; one that claims from two slabs of the
    /// same bits in turn works its home out each time, a division.
    ///
    /// Always inline, and by `try_with`, which the standard library marks for inlining where
    /// it does not mark `with`: a caller that claims from two slabs, as an entry does, was
    /// left with a call for the second read. The cells have nothing to drop, so the read
    /// never fails, and the error is matched only because the type has one.
    #[inline(always)]
    pub(crate) fn home(&self) -> u16 {
        match HOMES.try_with(|homes| homes[self.id & 3].get()) {
            Ok((slab, home)) if slab == self.id => home,
            _ => self.find_home(),
        }
    }

    /// Work this thread's home out and keep it: a thread's first claim from this slab, or
    /// its first since it claimed from another of the same low bits.
    #[cold]
    #[inline(never)]
    fn find_home(&self) -> u16 {
        let home = self.home_of(thread_ordinal());
        let _ = HOMES.try_with(|homes| homes[self.id & 3].set((self.id, home)));
        home
    }

    /// The home of the thread numbered `ordinal`; see [`home`](Slab::home).
    fn home_of(&self, ordinal: usize) -> u16 {
        let capacity = self.capacity() as usize;
        let words = self.claimed.len();
        match capacity {
            0 => 0,
            _ if self.shift < BITS.trailing_zeros() => {
                let per_word = 1 << self.shift;
                let spread = ((ordinal % words) << self.shift) + ordinal / words % per_word + 1;
                if spread <= capacity {
                    spread as u16
                } else {
                    (ordinal % capacity) as u16 + 1
                }
            }
            _ => (ordinal * 67 % capacity) as u16 + 1,
        }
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
        let (word, bit) = self.locate(index);
        let prior = self.claimed[word]
            .0
            .fetch_and(!(1 << bit), Ordering::AcqRel);
        debug_assert!(prior & (1 << bit) != 0, "released an index nobody held");
    }

    /// [`release`](Slab::release), by a thread that may claim again soon: the index becomes
    /// this thread's home, so its next [`claim_home`](Slab::claim_home) tries it first. A
    /// task that holds an index across an await leaves its thread's home taken, and the tasks
    /// that run there meanwhile scan for another; the index a thread has just given back is
    /// the one it knows is free. One thread-local read beside the `fetch_and`, and a store
    /// only if the home changes: a thread that takes and gives back the same index over and
    /// over writes nothing there, so its next claim does not wait on this give-back to know
    /// where to look.
    #[inline]
    pub fn release_home(&self, index: u16) {
        self.release(index);
        // By `try_with`, as `home` reads it, and as there it never fails.
        let _ = HOMES.try_with(|homes| {
            let kept = &homes[self.id & 3];
            if kept.get() != (self.id, index) {
                kept.set((self.id, index));
            }
        });
    }

    /// How many indices are claimed, as near as a look at each bitmap word in turn can say
    /// while claims and releases go on: for a gauge. One relaxed load a word, and nothing
    /// that a claim or a release pays for.
    #[cfg(any(test, feature = "metrics"))]
    pub fn in_use(&self) -> u16 {
        let set: usize = self
            .claimed
            .iter()
            .map(|word| word.0.load(Ordering::Relaxed).count_ones() as usize)
            .sum();
        // Less the bits past each word's share and past the capacity, claimed forever.
        let forever = self.claimed.len() * BITS - self.capacity() as usize;
        (set - forever) as u16
    }

    /// Is `index` claimed right now?
    ///
    /// ## Panics
    ///
    /// Panics if `index` is zero or past the capacity.
    #[cfg(any(test, feature = "internals"))]
    pub fn is_claimed(&self, index: u16) -> bool {
        assert!(index != 0 && index <= self.capacity(), "no such index");
        let (word, bit) = self.locate(index);
        self.claimed[word].0.load(Ordering::Acquire) & (1 << bit) != 0
    }

    #[inline(always)]
    fn locate(&self, index: u16) -> (usize, usize) {
        let bit = index as usize - 1;
        (bit >> self.shift, bit & ((1 << self.shift) - 1))
    }
}

/// This thread's number, handed out on first use.
pub(crate) fn thread_ordinal() -> usize {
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
