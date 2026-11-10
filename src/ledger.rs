//! The pool word: how many slots are busy, which urgencies are admitted, which have trips
//! waiting for a slot, and whether an exclusive job has fenced the pool. One word for the whole
//! pool, so taking a slot is a `fetch_add`, releasing one is a `fetch_sub`, and the word either
//! returns tells the caller what it needs: whether the take stuck, or whether this release was
//! the last one out from under a fence, or one the scheduler is waiting for.
//!
//! ## The word
//!
//! ```text
//! bits    lane      moves
//!  0..4   floor     the least Urgency admitted; raising is fetch_or, lowering is fetch_and
//!  4..8   queued    one bit per urgency, by Urgency::index: the scheduler has trips at that
//!                   rank it could not send; set by fetch_or, cleared by fetch_and, by the
//!                   scheduler alone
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
//!
//! ## The queue lane
//!
//! A caller that runs its own work takes its slot here, with no scheduler between: a
//! [`lease`](AtomicLedger::lease). It must not jump ahead of trips the scheduler is holding for
//! want of a slot, so the scheduler marks each rank it leaves trips waiting at, and a lease is
//! admitted only if nothing at its urgency or above is marked. The mark is in the word the
//! lease adds to, so the check and the take are one instruction, and a release that finds a
//! mark, or a raised fence, knows the scheduler is waiting on it and rings.
//!
//! The scheduler marks a rank before it gives up on a trip and looks once more after, so a
//! release either lands before the mark, and the second look sees it, or after, and rings.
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

#[cfg(all(test, not(loom)))]
mod tests;

use core::{
    fmt,
    hint::cold_path,
};

pub use fence::Fence;

use crate::{
    profile::Urgency,
    sync::{
        AtomicU64,
        Ordering,
    },
};

/// ## Ledger
///
/// The floor and the queue lane, the fence, how many slots there are, how many are busy, and
/// how many are taken past a fence: eight bytes, in that order in memory, so
/// [`Ledger::to_bits`] is free and an [`AtomicLedger`] can hold one and move it in place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct Ledger {
    /// The least urgency admitted, an [`Urgency`] discriminant, in the low four bits, and the
    /// queue lane in the high four: bit `4 + i` says the scheduler holds trips at the urgency
    /// whose [`Urgency::index`] is `i`. A plain byte, since any queue goes with any floor.
    urgency: u8,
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

    /// A pool in exactly this state, with nothing queued.
    pub const fn of(busy: u16, passing: u16, floor: Urgency, fence: Fence, slots: u16) -> Ledger {
        Ledger {
            busy,
            passing,
            urgency: floor.discriminant(),
            fence,
            slots,
        }
    }

    /// The same pool with exactly these ranks queued: a mask of [`queued_bit`]s.
    pub const fn with_queued(self, queued: u8) -> Ledger {
        Ledger {
            urgency: (self.urgency & FLOOR) | ((queued & QUEUED) << QUEUE_SHIFT),
            ..self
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
        Ledger {
            urgency: self.urgency | floor.discriminant(),
            ..self
        }
    }

    /// The floor at most `floor`. Never raises it.
    pub const fn floor_lowered(self, floor: Urgency) -> Ledger {
        Ledger {
            urgency: self.urgency & (!FLOOR | floor.discriminant()),
            ..self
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
    /// The pool's bytes as one 64bit word. memory order: floor and queue, fence, slots, busy,
    /// passing.
    #[inline(always)]
    pub const fn to_bits(self) -> u64 {
        let [b0, b1] = self.busy.to_ne_bytes();
        let [p0, p1] = self.passing.to_ne_bytes();
        let [s0, s1] = self.slots.to_ne_bytes();
        u64::from_ne_bytes([
            self.urgency,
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
    /// anything: a take may leave one over the limit for a moment. So may the queue lane.
    #[inline(always)]
    pub const fn from_bits(bits: u64) -> Option<Ledger> {
        let [urgency, fence, s0, s1, b0, b1, p0, p1] = bits.to_ne_bytes();
        if let Some(floor) = Urgency::try_from_discriminant(urgency & FLOOR)
            && let Some(fence) = Fence::try_from_discriminant(fence)
        {
            Some(
                Ledger::of(
                    u16::from_ne_bytes([b0, b1]),
                    u16::from_ne_bytes([p0, p1]),
                    floor,
                    fence,
                    u16::from_ne_bytes([s0, s1]),
                )
                .with_queued(urgency >> QUEUE_SHIFT),
            )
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
    /// urgency, queue bits OR'd in or cleared, fence bits OR'd in or cleared, or a whole
    /// `Ledger` swapped in, which is all an [`AtomicLedger`] ever does to one.
    #[inline(always)]
    pub const unsafe fn from_bits_unchecked(bits: u64) -> Ledger {
        debug_assert!(Ledger::from_bits(bits).is_some());
        // SAFETY: `Ledger` is `repr(C)`, eight bytes with no padding, and the caller promises
        // every lane holds a value its type admits: the fence a fence. The urgency byte is a
        // plain byte, whose floor bits the caller promises are an urgency too.
        unsafe { core::mem::transmute(bits) }
    }
}

/// The floor's bits in the urgency byte.
const FLOOR: u8 = 0b1111;
/// The queue lane's bits, once shifted down.
const QUEUED: u8 = 0b1111;
/// Where the queue lane sits in the urgency byte.
const QUEUE_SHIFT: u32 = 4;

/// The queue lane's bit for `urgency`: the scheduler holds trips at this rank.
#[inline(always)]
pub const fn queued_bit(urgency: Urgency) -> u8 {
    1 << urgency.index()
}

/// The queue lane's bits for `urgency` and every rank above it: the ranks a lease at `urgency`
/// must not jump.
#[inline(always)]
pub const fn queued_at_or_above(urgency: Urgency) -> u8 {
    (QUEUED << urgency.index()) & QUEUED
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
        match Urgency::try_from_discriminant(self.urgency & FLOOR) {
            Some(floor) => floor,
            // Never: every word an `AtomicLedger` stores keeps an urgency here.
            None => Urgency::Critical,
        }
    }

    /// Which ranks the scheduler holds trips at: a mask of [`queued_bit`]s.
    pub const fn queued(&self) -> u8 {
        self.urgency >> QUEUE_SHIFT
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
        let above_floor = self.urgency & FLOOR & !urgency.discriminant() == 0;
        matches!(self.fence, Fence::Open) && above_floor && self.busy < limit && self.free() > 0
    }

    /// Would a [`lease`](AtomicLedger::lease) for `urgency` stick? What an ordinary take asks,
    /// and nothing queued at `urgency` or above: a lease does not jump trips the scheduler
    /// holds at its rank or a higher one.
    #[inline(always)]
    pub const fn admits_lease(&self, urgency: Urgency, limit: u16) -> bool {
        self.queued() & queued_at_or_above(urgency) == 0 && self.admits(urgency, limit)
    }

    /// For the word a release returns: may the scheduler be waiting on releases? Trips queued
    /// for a slot, or a fence waiting for the drain. If not, nobody needs to hear of this one.
    /// If so, the releaser rings when the slot could serve what waits: any slot, under a fence,
    /// and otherwise one that would let a marked rank's take through.
    #[inline(always)]
    pub const fn awaited(&self) -> bool {
        self.queued() != 0 || self.fence.raised()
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

/// The word with only these ranks in the queue lane.
const fn queue_lane(queued: u8) -> u64 {
    u64::from_ne_bytes([(queued & QUEUED) << QUEUE_SHIFT, 0, 0, 0, 0, 0, 0, 0])
}

/// The word with only this fence in the fence lane.
const fn fence_lane(fence: Fence) -> u64 {
    u64::from_ne_bytes([0, fence.discriminant(), 0, 0, 0, 0, 0, 0])
}

/// Everything but the counts sits below them, so no carry or borrow can reach it; `decode` rests
/// on that. The lanes are bytes in memory order, which is significance only on a little-endian
/// target. A big-endian one would build them the other way up, and stops here.
const _: () = assert!(
    Ledger::of(0, 0, Urgency::Critical, Fence::Held, u16::MAX)
        .with_queued(QUEUED)
        .to_bits()
        < busy_lane(1)
        && busy_lane(1) < passing_lane(1),
    "the counts sit on top"
);

/// The floor and the queue lane share a byte and never overlap: the floor's moves leave the
/// queue as it was, and the queue's the floor.
const _: () = {
    assert!(
        Urgency::Critical.discriminant() & !FLOOR == 0,
        "the floor fits its bits"
    );
    assert!(
        queue_lane(QUEUED) & floor_lane(Urgency::Critical) == 0,
        "no overlap"
    );
    assert!(queued_at_or_above(Urgency::Opportunistic) == QUEUED);
    assert!(queued_at_or_above(Urgency::Critical) == queued_bit(Urgency::Critical));
};

/// ## Atomic Ledger
///
/// The pool word, moved in place. Every lane moves by one instruction, and every word ever
/// stored is a valid pool.
///
/// [`take`], [`lease`] and [`pass`] are one `fetch_add`, and one `fetch_sub` if the word that
/// came back turned the taker away after all. [`release`] and [`release_passing`] are one
/// `fetch_sub`. [`raise`], [`hold`], [`raise_floor`] and [`queue`] are one `fetch_or`;
/// [`lower`], [`lower_floor`] and [`dequeue`] one `fetch_and`. Each returns the pool as it was.
/// The fence has one actor, the scheduler, and so does the queue lane; the counts and the floor
/// may be moved from anywhere.
///
/// [`take`]: AtomicLedger::take
/// [`lease`]: AtomicLedger::lease
/// [`queue`]: AtomicLedger::queue
/// [`dequeue`]: AtomicLedger::dequeue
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
    #[cfg(not(loom))]
    pub const fn new(pool: Ledger) -> AtomicLedger {
        AtomicLedger(AtomicU64::new(pool.to_bits()))
    }

    #[cfg(loom)]
    pub fn new(pool: Ledger) -> AtomicLedger {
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

    /// Take an ordinary slot for a caller that runs its own work, with no scheduler between:
    /// as [`take`](AtomicLedger::take), but only if nothing is queued at `urgency` or above;
    /// see [`Ledger::admits_lease`].
    ///
    /// No load first: one `fetch_add`, and one `fetch_sub` to undo it if the word that came
    /// back turned the taker away. On a word many threads move, a load costs more than it
    /// saves: it pulls the line in only for the add to take it away again, while an add alone
    /// may be done where the line lives. The price is an add and an undo where a load would
    /// have turned the taker away, which is the contended case, where the taker queues anyway.
    ///
    /// `Ok` carries the pool as it was. `Err` carries the word the undo returned. An undo is a
    /// release, which the scheduler may have been turned away by meanwhile, so if that word is
    /// [`awaited`](Ledger::awaited), and the slot could serve what waits, the caller rings, or
    /// sees that someone does.
    #[inline]
    pub fn lease(&self, urgency: Urgency, limit: u16) -> Result<Ledger, Ledger> {
        let prior = Self::decode(self.0.fetch_add(busy_lane(1), Ordering::AcqRel));
        if prior.admits_lease(urgency, limit) {
            Ok(prior)
        } else {
            Err(Self::decode(
                self.0.fetch_sub(busy_lane(1), Ordering::AcqRel),
            ))
        }
    }

    /// Give an ordinary slot back. One `fetch_sub`.
    ///
    /// Returns the pool as it was, so `prior.last_out()` says whether this release drained
    /// the pool under a raised fence, in which case the releaser starts the exclusive job, and
    /// `prior.awaited()` whether the scheduler may be waiting on releases at all.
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

// Queue
impl AtomicLedger {
    /// Mark these ranks queued: the scheduler is leaving trips at them waiting for a slot. One
    /// `fetch_or`. Returns the pool as it was, which counts every release before the mark:
    /// one after it finds the mark, and rings.
    #[inline]
    pub fn queue(&self, queued: u8) -> Ledger {
        Self::decode(self.0.fetch_or(queue_lane(queued), Ordering::AcqRel))
    }

    /// Clear these ranks: the scheduler holds no trips at them any more. One `fetch_and`.
    /// Returns the pool as it was.
    #[inline]
    pub fn dequeue(&self, queued: u8) -> Ledger {
        Self::decode(self.0.fetch_and(!queue_lane(queued), Ordering::AcqRel))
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
    fn decode(bits: u64) -> Ledger {
        // SAFETY: the word was written by `new` from a `Ledger`, then only ever had counts
        // added or subtracted, the floor OR'd up or AND'd down by another urgency, queue bits
        // OR'd in or cleared, fence bits OR'd in or cleared, or a whole `Ledger` swapped in.
        // However far a count goes, its carry or borrow runs up, away from the enums, and the
        // number lanes admit anything. Thermometer codes are closed under OR and AND, the floor's
        // operations mask the queue lane out and the queue's the floor, and the fence lane never
        // reaches `0b10`.
        unsafe { Ledger::from_bits_unchecked(bits) }
    }
}

impl fmt::Debug for AtomicLedger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Self::decode(self.0.load(Ordering::Relaxed)), f)
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::{
        sync::Arc,
        thread,
    };

    use super::*;
    use crate::{
        lease::{
            Terms,
            wanted_under,
        },
        queue::AtomicBell,
    };

    const I: Urgency = Urgency::Interactive;
    const D: Urgency = Urgency::Deferred;

    /// A give-back, as a lease's: the release, then a ring only if the scheduler wants it,
    /// by the limits the terms hold when it looks. `true` if its ring woke the scheduler.
    fn give_back(ledger: &AtomicLedger, bell: &AtomicBell, terms: &Terms) -> bool {
        let prior = ledger.release();
        prior.awaited() && wanted_under(prior, terms.limits()) && bell.ring()
    }

    /// The scheduler, one pass at `urgency` under `limit`: look, try to take a slot, and if it
    /// cannot, mark the rank and look once more; if that fails too, ring itself if the ledger
    /// has room after all (its own add may have hidden a release's room), then park. `true` if
    /// it took the slot, and whether it parked.
    fn scheduler(
        ledger: &AtomicLedger,
        bell: &AtomicBell,
        urgency: Urgency,
        limit: u16,
    ) -> (bool, bool) {
        bell.looking();
        if ledger.take(urgency, limit).is_ok() {
            return (true, false);
        }
        ledger.queue(queued_bit(urgency));
        if ledger.take(urgency, limit).is_ok() {
            return (true, false);
        }
        if ledger.load().admits(urgency, limit) {
            bell.ring();
        }
        (false, bell.park())
    }

    fn terms(limits: [u16; 4]) -> Arc<Terms> {
        Arc::new(Terms::new(limits, |_| true))
    }

    /// A lessee gives the one slot back while the scheduler is turned away for want of it:
    /// either the scheduler's second look takes it, or the release finds the mark, sees the slot
    /// would let the rank through, and its ring wakes the parked scheduler. Never a parked
    /// scheduler beside a free slot and no ring.
    #[test]
    fn loom_a_release_the_scheduler_waits_for_is_taken_or_rung() {
        loom::model(|| {
            let ledger = Arc::new(AtomicLedger::new(Ledger::new(1).taken()));
            let bell = Arc::new(AtomicBell::new());
            let terms = terms([1; 4]);
            let lessee = {
                let (ledger, bell, terms) =
                    (Arc::clone(&ledger), Arc::clone(&bell), Arc::clone(&terms));
                thread::spawn(move || give_back(&ledger, &bell, &terms))
            };
            let (took, parked) = scheduler(&ledger, &bell, I, 1);
            let woke = lessee.join().unwrap();
            assert!(
                took || !parked || woke,
                "parked by a free slot, with nobody to wake it"
            );
        });
    }

    /// The same, with a second lessee racing for the slot the first gives back, at the
    /// scheduler's rank: its take is turned away by the mark or lands before it, and its undo
    /// or its own release rings if the scheduler waits on it.
    #[test]
    fn loom_a_lessee_racing_the_scheduler_neither_jumps_the_mark_nor_strands_it() {
        loom::model(|| {
            let ledger = Arc::new(AtomicLedger::new(Ledger::new(1).taken()));
            let bell = Arc::new(AtomicBell::new());
            let terms = terms([1; 4]);
            let first = {
                let (ledger, bell, terms) =
                    (Arc::clone(&ledger), Arc::clone(&bell), Arc::clone(&terms));
                thread::spawn(move || give_back(&ledger, &bell, &terms))
            };
            let second = {
                let (ledger, bell, terms) =
                    (Arc::clone(&ledger), Arc::clone(&bell), Arc::clone(&terms));
                thread::spawn(move || match ledger.lease(I, 1) {
                    Ok(prior) => {
                        assert_eq!(prior.queued(), 0, "a lease never jumps the mark");
                        give_back(&ledger, &bell, &terms)
                    }
                    Err(undone) => {
                        undone.awaited() && wanted_under(undone, terms.limits()) && bell.ring()
                    }
                })
            };
            let (took, parked) = scheduler(&ledger, &bell, I, 1);
            let woke = first.join().unwrap() | second.join().unwrap();
            assert!(
                took || !parked || woke,
                "parked by a free slot, with nobody to wake it"
            );
        });
    }

    /// Deferred work may hold one of two slots, and both are held. Two holders give theirs back
    /// while the scheduler is turned away: the first release leaves deferred work at its limit,
    /// so it need not ring; the one that brings the count under the limit must, or the
    /// scheduler's second look must see it.
    #[test]
    fn loom_the_release_that_lets_the_waiting_rank_through_rings() {
        loom::model(|| {
            let ledger = Arc::new(AtomicLedger::new(Ledger::new(2).taken().taken()));
            let bell = Arc::new(AtomicBell::new());
            let terms = terms([1, 1, 2, 2]);
            let holders: Vec<_> = (0..2)
                .map(|_| {
                    let (ledger, bell, terms) =
                        (Arc::clone(&ledger), Arc::clone(&bell), Arc::clone(&terms));
                    thread::spawn(move || give_back(&ledger, &bell, &terms))
                })
                .collect();
            let (took, parked) = scheduler(&ledger, &bell, D, 1);
            let woke = holders
                .into_iter()
                .fold(false, |woke, holder| holder.join().unwrap() | woke);
            assert!(
                took || !parked || woke,
                "parked under its limit, with nobody to wake it"
            );
        });
    }

    /// The scheduler raises deferred work's limit from one to two of three slots, with deferred
    /// work marked waiting from before, while a holder gives one of the two held slots back. The
    /// new limit lets deferred work through with that slot back and the old does not, so the
    /// give-back must read the new limit if it lands after the scheduler's look: the scheduler
    /// marks its ranks again after it stores the limits, and the give-back reads them after its
    /// release, which that mark orders.
    #[test]
    fn loom_a_release_after_new_limits_reads_them() {
        loom::model(|| {
            let ledger = Arc::new(AtomicLedger::new(
                Ledger::new(3).taken().taken().with_queued(queued_bit(D)),
            ));
            let bell = Arc::new(AtomicBell::new());
            let terms = terms([1, 1, 3, 3]);
            let holder = {
                let (ledger, bell, terms) =
                    (Arc::clone(&ledger), Arc::clone(&bell), Arc::clone(&terms));
                thread::spawn(move || give_back(&ledger, &bell, &terms))
            };
            bell.looking();
            terms.publish([1, 2, 3, 3], |_| true);
            ledger.queue(queued_bit(D));
            let took = ledger.take(D, 2).is_ok();
            if !took && ledger.load().admits(D, 2) {
                bell.ring();
            }
            let parked = !took && bell.park();
            let woke = holder.join().unwrap();
            assert!(
                took || !parked || woke,
                "parked under its new limit, with nobody to wake it"
            );
        });
    }
}
