//! The pool word: how many slots are busy, which urgencies are admitted, and whether an
//! exclusive job has fenced the pool. One word for the whole pool, so taking a slot is a
//! `fetch_add`, releasing one is a `fetch_sub`, and the word either returns tells the caller
//! what it needs: whether the take stuck, or whether this release was the last one out from
//! under a fence.
//!
//! ## The word
//!
//! ```text
//! bits    lane      moves
//!  0..8   floor     the least Urgency admitted; raising is fetch_or, lowering is fetch_and
//!  8..16  fence     Open 0b00, Raised 0b01, Held 0b11; thermometer within one fence
//! 16..32  slots     how many slots there are; written once
//! 32..48  busy      slots held by work admitted the ordinary way; fetch_add, fetch_sub
//! 48..64  passing   slots held by work admitted past a fence; fetch_add, fetch_sub
//! ```
//!
//! The two counts sit on top. A carry or a borrow only runs up the word and off the end, so a
//! count moved too far, by a release of a slot nobody holds, say, is a wrong count and nothing
//! else: never a word that is not a pool, and never another number of slots.
//!
//! Taking a slot is optimistic: one `fetch_add`, and if the word it returns did not admit
//! the taker after all, one `fetch_sub` to put it back. Two instructions at worst and no
//! loop. The count may read one over the limit for the moment in between, which only ever
//! turns a rival away early. The counts go both ways, so unlike the request and trip words
//! nothing bounds a compare-and-swap loop here; nothing needs one.
//!
//! ## The fence
//!
//! An exclusive job raises the fence. From then on no ordinary take succeeds, work the policy
//! lets past takes a passing slot instead, and the ordinary count drains. The release that
//! takes it to zero sees that in the word `release` returns, so that releaser is the one who
//! starts the exclusive job: no drain check, no lock, no wakeup race. The job holds the fence
//! while it runs and lowers it after.
//!
//! ## The floor
//!
//! Load shedding. Raise the floor to turn away everything less urgent; lower it to let them
//! back in. Because urgency is a thermometer code, raising is OR and lowering is AND, and the
//! lane can never hold anything but an urgency. Critical work is never below the floor.
#![cfg_attr(feature = "internals", doc = "```")]
#![cfg_attr(not(feature = "internals"), doc = "```ignore")]
//! use gateline::{
//!     Fence,
//!     Ledger,
//!     internals::AtomicLedger,
//!     profile::Urgency,
//! };
//!
//! let pool = AtomicLedger::new(Ledger::new(4));
//! let reserve = 2; // the policy's limit for interactive work
//! assert!(pool.take(Urgency::Interactive, reserve).is_ok());
//! assert!(pool.take(Urgency::Interactive, reserve).is_ok());
//! assert!(
//!     pool.take(Urgency::Interactive, reserve).is_err(),
//!     "at the limit"
//! );
//!
//! // An exclusive job raises the fence and waits for the ordinary work to drain.
//! pool.raise();
//! assert!(pool.take(Urgency::Interactive, 4).is_err(), "fenced");
//! assert!(!pool.release().last_out());
//! assert!(
//!     pool.release().last_out(),
//!     "this releaser starts the exclusive job"
//! );
//! pool.hold();
//! assert!(
//!     pool.pass(1).is_ok(),
//!     "brief critical work may run beside it"
//! );
//! assert!(
//!     pool.pass(1).is_err(),
//!     "but only as much as the policy allows"
//! );
//! pool.release_passing();
//! pool.lower();
//! assert_eq!(pool.load().fence(), Fence::Open);
//!
//! // Under load, shed the opportunistic work.
//! pool.raise_floor(Urgency::Deferred);
//! assert!(pool.take(Urgency::Opportunistic, 4).is_err());
//! assert!(pool.take(Urgency::Deferred, 4).is_ok());
//! ```

pub mod fence;

#[cfg(test)]
mod tests;

use core::{
    fmt,
    hint::cold_path,
    sync::atomic::{
        AtomicU64,
        Ordering,
    },
};

pub use fence::Fence;

use crate::profile::Urgency;

/// ## Ledger
///
/// The floor, the fence, how many slots there are, how many are busy, and how many are taken
/// past a fence: eight bytes, in that order in memory, so [`Ledger::to_bits`] is free and an
/// [`AtomicLedger`] can hold one and move it in place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct Ledger {
    /// The least urgency admitted.
    floor: Urgency,
    /// Whether an exclusive job has the pool.
    fence: Fence,
    /// How many slots there are. Written once.
    slots: u16,
    /// Slots held by work admitted the ordinary way.
    busy: u16,
    /// Slots held by work admitted past a fence.
    passing: u16,
}

const _: () = {
    assert!(size_of::<Ledger>() == 8, "a pool is one word");
    assert!(
        align_of::<Ledger>() == 2,
        "and no stricter than its widest lane"
    );
};

// Constructors
impl Ledger {
    /// An empty, open pool of `slots` slots, admitting every urgency.
    pub const fn new(slots: u16) -> Ledger {
        Ledger::of(0, 0, Urgency::Opportunistic, Fence::Open, slots)
    }

    /// A pool in exactly this state.
    pub const fn of(busy: u16, passing: u16, floor: Urgency, fence: Fence, slots: u16) -> Ledger {
        Ledger {
            busy,
            passing,
            floor,
            fence,
            slots,
        }
    }

    /// One more ordinary slot held.
    pub const fn taken(self) -> Ledger {
        Ledger {
            busy: self.busy + 1,
            ..self
        }
    }

    /// One ordinary slot given back.
    pub const fn released(self) -> Ledger {
        Ledger {
            busy: self.busy - 1,
            ..self
        }
    }

    /// One more slot held past the fence.
    pub const fn passed(self) -> Ledger {
        Ledger {
            passing: self.passing + 1,
            ..self
        }
    }

    /// One passing slot given back.
    pub const fn passing_released(self) -> Ledger {
        Ledger {
            passing: self.passing - 1,
            ..self
        }
    }

    /// The floor at least `floor`. Never lowers it.
    pub const fn floor_raised(self, floor: Urgency) -> Ledger {
        if floor.discriminant() > self.floor.discriminant() {
            Ledger { floor, ..self }
        } else {
            self
        }
    }

    /// The floor at most `floor`. Never raises it.
    pub const fn floor_lowered(self, floor: Urgency) -> Ledger {
        if floor.discriminant() < self.floor.discriminant() {
            Ledger { floor, ..self }
        } else {
            self
        }
    }

    /// The fence raised, if it was open.
    pub const fn raised(self) -> Ledger {
        Ledger {
            fence: if self.fence.raised() {
                self.fence
            } else {
                Fence::Raised
            },
            ..self
        }
    }

    /// The fence held.
    pub const fn held(self) -> Ledger {
        Ledger {
            fence: Fence::Held,
            ..self
        }
    }

    /// The fence lowered.
    pub const fn lowered(self) -> Ledger {
        Ledger {
            fence: Fence::Open,
            ..self
        }
    }
}

// Bits
impl Ledger {
    /// The pool's bytes as one 64bit word. memory order: floor, fence, slots, busy, passing.
    #[inline(always)]
    pub const fn to_bits(self) -> u64 {
        let [b0, b1] = self.busy.to_ne_bytes();
        let [p0, p1] = self.passing.to_ne_bytes();
        let [s0, s1] = self.slots.to_ne_bytes();
        u64::from_ne_bytes([
            self.floor.discriminant(),
            self.fence.discriminant(),
            s0,
            s1,
            b0,
            b1,
            p0,
            p1,
        ])
    }

    /// `None` unless the floor is an urgency and the fence a fence. The counts may be
    /// anything: a take may leave one over the limit for a moment.
    #[inline(always)]
    pub const fn from_bits(bits: u64) -> Option<Ledger> {
        let [floor, fence, s0, s1, b0, b1, p0, p1] = bits.to_ne_bytes();
        if let Some(floor) = Urgency::try_from_discriminant(floor)
            && let Some(fence) = Fence::try_from_discriminant(fence)
        {
            Some(Ledger::of(
                u16::from_ne_bytes([b0, b1]),
                u16::from_ne_bytes([p0, p1]),
                floor,
                fence,
                u16::from_ne_bytes([s0, s1]),
            ))
        } else {
            cold_path();
            None
        }
    }

    /// Reinterpret a word as a pool. Free.
    ///
    /// ## Safety
    ///
    /// `bits` must decode under [`Ledger::from_bits`]: the floor an urgency and the fence a
    /// fence. A word from [`Ledger::to_bits`] qualifies, and so does one that has since had
    /// counts added or subtracted, however far, the floor OR'd up or AND'd down to another
    /// urgency, fence bits OR'd in or cleared, or a whole `Ledger` swapped in, which is all an
    /// [`AtomicLedger`] ever does to one.
    #[inline(always)]
    pub const unsafe fn from_bits_unchecked(bits: u64) -> Ledger {
        debug_assert!(Ledger::from_bits(bits).is_some());
        // SAFETY: `Ledger` is `repr(C)`, eight bytes with no padding, and the caller promises
        // every lane holds a value its type admits.
        unsafe { core::mem::transmute(bits) }
    }
}

// Getters
impl Ledger {
    pub const fn busy(&self) -> u16 {
        self.busy
    }

    pub const fn passing(&self) -> u16 {
        self.passing
    }

    pub const fn floor(&self) -> Urgency {
        self.floor
    }

    pub const fn fence(&self) -> Fence {
        self.fence
    }

    pub const fn slots(&self) -> u16 {
        self.slots
    }

    /// Slots nobody holds. Zero rather than negative in the moment a take is over.
    #[inline(always)]
    pub const fn free(&self) -> u16 {
        let held = self.busy as u32 + self.passing as u32;
        if held >= self.slots as u32 {
            0
        } else {
            self.slots - held as u16
        }
    }

    /// Would an ordinary take for `urgency` stick, with the policy allowing `limit` ordinary
    /// slots to its class? Open, at or above the floor, under the limit, and a slot free.
    #[inline(always)]
    pub const fn admits(&self, urgency: Urgency, limit: u16) -> bool {
        // Thermometer: at or above the floor means every bit of the floor is set.
        let above_floor = self.floor.discriminant() & !urgency.discriminant() == 0;
        matches!(self.fence, Fence::Open) && above_floor && self.busy < limit && self.free() > 0
    }

    /// Would a take past the fence stick, with the policy allowing `limit` slots beside the
    /// exclusive job? Fenced, under the limit, and a slot free.
    #[inline(always)]
    pub const fn admits_past(&self, limit: u16) -> bool {
        self.fence.raised() && self.passing < limit && self.free() > 0
    }

    /// For the word a release returns: was that the last ordinary slot out from under a
    /// fence? Then the releaser starts the exclusive job.
    #[inline(always)]
    pub const fn last_out(&self) -> bool {
        self.fence.raised() && self.busy == 1
    }
}

/// The word with `n` in the busy lane, to add to or subtract from a packed pool.
const fn busy_lane(n: u16) -> u64 {
    let [b0, b1] = n.to_ne_bytes();
    u64::from_ne_bytes([0, 0, 0, 0, b0, b1, 0, 0])
}

/// The word with `n` in the passing lane, to add to or subtract from a packed pool.
const fn passing_lane(n: u16) -> u64 {
    let [p0, p1] = n.to_ne_bytes();
    u64::from_ne_bytes([0, 0, 0, 0, 0, 0, p0, p1])
}

/// The word with only this urgency in the floor lane.
const fn floor_lane(floor: Urgency) -> u64 {
    u64::from_ne_bytes([floor.discriminant(), 0, 0, 0, 0, 0, 0, 0])
}

/// The word with only this fence in the fence lane.
const fn fence_lane(fence: Fence) -> u64 {
    u64::from_ne_bytes([0, fence.discriminant(), 0, 0, 0, 0, 0, 0])
}

/// Everything but the counts sits below them, so no carry or borrow can reach it; `decode` rests
/// on that. The lanes are bytes in memory order, which is significance only on a little-endian
/// target. A big-endian one would build them the other way up, and stops here.
const _: () = assert!(
    Ledger::of(0, 0, Urgency::Critical, Fence::Held, u16::MAX).to_bits() < busy_lane(1)
        && busy_lane(1) < passing_lane(1),
    "the counts sit on top"
);

/// ## Atomic Ledger
///
/// The pool word, moved in place. Every lane moves by one instruction, and every word ever
/// stored is a valid pool.
///
/// [`take`] and [`pass`] are one `fetch_add`, and one `fetch_sub` if the word that came back
/// turned the taker away after all. [`release`] and [`release_passing`] are one `fetch_sub`.
/// [`raise`], [`hold`] and [`raise_floor`] are one `fetch_or`; [`lower`] and [`lower_floor`]
/// one `fetch_and`. Each returns the pool as it was. The fence has one actor, the scheduler;
/// the counts and the floor may be moved from anywhere.
///
/// [`take`]: AtomicLedger::take
/// [`pass`]: AtomicLedger::pass
/// [`release`]: AtomicLedger::release
/// [`release_passing`]: AtomicLedger::release_passing
/// [`raise`]: AtomicLedger::raise
/// [`hold`]: AtomicLedger::hold
/// [`lower`]: AtomicLedger::lower
/// [`raise_floor`]: AtomicLedger::raise_floor
/// [`lower_floor`]: AtomicLedger::lower_floor
pub struct AtomicLedger(AtomicU64);

impl AtomicLedger {
    pub const fn new(pool: Ledger) -> AtomicLedger {
        AtomicLedger(AtomicU64::new(pool.to_bits()))
    }

    #[inline]
    pub fn load(&self) -> Ledger {
        Self::decode(self.0.load(Ordering::Acquire))
    }
}

// Counts
impl AtomicLedger {
    /// Take an ordinary slot for `urgency`, if the pool admits one; see [`Ledger::admits`].
    ///
    /// One load to turn away what cannot take, then one `fetch_add`, and one `fetch_sub` to
    /// give it back if the word that came back turned the taker away after all. `Ok` carries
    /// the pool as it was, with the slot not yet counted; `Err` carries the word that turned
    /// the taker away.
    #[inline]
    pub fn take(&self, urgency: Urgency, limit: u16) -> Result<Ledger, Ledger> {
        let seen = self.load();
        if !seen.admits(urgency, limit) {
            return Err(seen);
        }
        let prior = Self::decode(self.0.fetch_add(busy_lane(1), Ordering::AcqRel));
        if prior.admits(urgency, limit) {
            Ok(prior)
        } else {
            self.0.fetch_sub(busy_lane(1), Ordering::AcqRel);
            Err(prior)
        }
    }

    /// Give an ordinary slot back. One `fetch_sub`.
    ///
    /// Returns the pool as it was, so `prior.last_out()` says whether this release drained
    /// the pool under a raised fence, in which case the releaser starts the exclusive job.
    ///
    /// Giving back a slot nobody holds is a bug, caught in debug builds. Without them it borrows
    /// from the passing lane, which is then wrong too, and goes no further.
    #[inline]
    pub fn release(&self) -> Ledger {
        let prior = Self::decode(self.0.fetch_sub(busy_lane(1), Ordering::AcqRel));
        debug_assert!(prior.busy() > 0, "released a slot nobody held");
        prior
    }

    /// Take a slot past the fence, if the pool admits one; see [`Ledger::admits_past`]. Same
    /// shape as [`take`](AtomicLedger::take), in the passing lane.
    #[inline]
    pub fn pass(&self, limit: u16) -> Result<Ledger, Ledger> {
        let seen = self.load();
        if !seen.admits_past(limit) {
            return Err(seen);
        }
        let prior = Self::decode(self.0.fetch_add(passing_lane(1), Ordering::AcqRel));
        if prior.admits_past(limit) {
            Ok(prior)
        } else {
            self.0.fetch_sub(passing_lane(1), Ordering::AcqRel);
            Err(prior)
        }
    }

    /// Give a passing slot back. One `fetch_sub`. Returns the pool as it was. A bug if nobody
    /// holds one, as with [`release`](AtomicLedger::release).
    #[inline]
    pub fn release_passing(&self) -> Ledger {
        let prior = Self::decode(self.0.fetch_sub(passing_lane(1), Ordering::AcqRel));
        debug_assert!(prior.passing() > 0, "released a passing slot nobody held");
        prior
    }
}

// Floor
impl AtomicLedger {
    /// Admit nothing less urgent than `floor` from now on. One `fetch_or`; never lowers.
    /// Returns the pool as it was.
    #[inline]
    pub fn raise_floor(&self, floor: Urgency) -> Ledger {
        Self::decode(self.0.fetch_or(floor_lane(floor), Ordering::AcqRel))
    }

    /// Admit everything at least as urgent as `floor` from now on. One `fetch_and`; never
    /// raises. Returns the pool as it was.
    #[inline]
    pub fn lower_floor(&self, floor: Urgency) -> Ledger {
        // AND of two thermometer codes is the lower one; the rest of the word is kept.
        let keep = !floor_lane(Urgency::Critical) | floor_lane(floor);
        Self::decode(self.0.fetch_and(keep, Ordering::AcqRel))
    }
}

// Fence
impl AtomicLedger {
    /// Raise the fence: ordinary takes stop and the ordinary count drains. One `fetch_or`.
    ///
    /// Returns the pool as it was. If `prior.busy()` is zero there is nothing to drain and the
    /// raiser may hold at once; otherwise the release that drains it will.
    #[inline]
    pub fn raise(&self) -> Ledger {
        Self::decode(self.0.fetch_or(fence_lane(Fence::Raised), Ordering::AcqRel))
    }

    /// Hold the fence: the exclusive job runs. One `fetch_or`. Returns the pool as it was.
    #[inline]
    pub fn hold(&self) -> Ledger {
        Self::decode(self.0.fetch_or(fence_lane(Fence::Held), Ordering::AcqRel))
    }

    /// Lower the fence: the exclusive job is done. One `fetch_and`. Returns the pool as it
    /// was.
    #[inline]
    pub fn lower(&self) -> Ledger {
        Self::decode(self.0.fetch_and(!fence_lane(Fence::Held), Ordering::AcqRel))
    }
}

// Whole word
impl AtomicLedger {
    /// Store `new` if the pool is still `current`. One compare-and-swap.
    pub fn compare_exchange(&self, current: Ledger, new: Ledger) -> Result<Ledger, Ledger> {
        self.0
            .compare_exchange(
                current.to_bits(),
                new.to_bits(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(Self::decode)
            .map_err(Self::decode)
    }

    /// The pool itself, for when nobody else can be looking.
    pub fn get_mut(&mut self) -> &mut Ledger {
        // SAFETY: the word is a valid pool (see `decode`); `Ledger` is eight bytes with
        // alignment two, so a `u64`'s address suits it; and through `&mut Ledger` only a `Ledger`
        // can be written, so the word stays valid.
        unsafe { &mut *core::ptr::from_mut(self.0.get_mut()).cast::<Ledger>() }
    }

    pub fn into_inner(self) -> Ledger {
        Self::decode(self.0.into_inner())
    }

    fn decode(bits: u64) -> Ledger {
        // SAFETY: the word was written by `new` from a `Ledger`, then only ever had counts
        // added or subtracted, the floor OR'd up or AND'd down by another urgency, fence bits
        // OR'd in or cleared, or a whole `Ledger` swapped in. However far a count goes, its carry
        // or borrow runs up, away from the enums, and the number lanes admit anything.
        // Thermometer codes are closed under OR and AND, and the fence lane never reaches `0b10`.
        unsafe { Ledger::from_bits_unchecked(bits) }
    }
}

impl From<Ledger> for AtomicLedger {
    fn from(pool: Ledger) -> AtomicLedger {
        AtomicLedger::new(pool)
    }
}

impl fmt::Debug for AtomicLedger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Self::decode(self.0.load(Ordering::Relaxed)), f)
    }
}
