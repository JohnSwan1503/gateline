//! The pool word: how many slots are busy, which priorities are admitted, which have groups
//! waiting for a slot, and whether an exclusive job has the pool. One word for the whole
//! pool, so taking a slot is a `fetch_add`, releasing one is a `fetch_sub`, and the word either
//! returns tells the caller what it needs: whether the take stuck, or whether the scheduler is
//! waiting for this release.
//!
//! ## The word
//!
//! ```text
//! bits    field     moves
//!  0..3   floor     the least Priority admitted; raising is fetch_or, lowering is fetch_and
//!  3..7   queued    one bit per priority, by Priority::index: the scheduler has groups at that
//!                   rank it could not send; set by fetch_or, cleared by fetch_and, by the
//!                   scheduler alone
//!  7..9   exclusive Open 0b00, Draining 0b01, Held 0b11; thermometer within one exclusive job
//!  9..25  busy      slots held by work admitted the ordinary way; fetch_add, fetch_sub
//! 25..33  bypass    slots held by work that bypasses the exclusive state; fetch_add, fetch_sub
//! 33..64  weight    the weight of the work that holds the busy slots; added and subtracted
//!                   with them, in the same instruction
//! ```
//!
//! How many slots there are never changes, so it is kept beside the word and not in it.
//!
//! The three counts sit on top. A carry or a borrow only runs up the word and off the end, so a
//! count moved too far, by a release of a slot nobody holds, say, is a wrong count and nothing
//! else: never a floor or an exclusive state that was not set. Every word is a pool: the floor is
//! as many priorities up as it has bits set, and the exclusive state is held if its high bit is.
//!
//! ## Weight
//!
//! A slot is one of a fixed number of places to run. Weight is how much the work that runs
//! there costs, in whatever unit the caller counts in, and a [`Limit`] bounds both: work at a
//! rank is admitted while the busy slots are below the rank's slot limit and the weight in
//! flight is below its weight limit. The weight limit is a high-water mark. What is admitted is
//! not weighed against it, so one rule serves a light group and a heavy one, a heavy group is
//! never starved by light ones that still fit, and a release can tell exactly whether it lets a
//! waiting rank through without knowing what waits. The price is that the weight in flight may go
//! over a weight limit, by less than the weight of one group.
//!
//! The field holds 31 bits. No weight limit is above [`Limit::WEIGHT_MAX`], half of that, so the
//! weight admitted never reaches the top of the field, whatever the policy asks, and the rest is
//! room for takes between their add and their undo. The bypass field holds eight, which is why
//! the policy's bypass slots are a `u8`.
//!
//! Taking a slot is optimistic: one `fetch_add`, and if the word it returns did not admit
//! the take after all, one `fetch_sub` to put it back. Two instructions at worst and no
//! loop. The count may read one over the limit for the moment in between, which only ever
//! rejects a rival early. The counts go both ways, so unlike the request and group words
//! nothing bounds a compare-and-swap loop here; nothing needs one.
//!
//! ## The exclusive state
//!
//! An exclusive job starts the drain. From then on no ordinary take succeeds, work the policy lets
//! bypass it takes a bypass slot instead, and the ordinary count drains. A release during the
//! drain reads that in the word it returns, and notifies the scheduler, which holds exclusive and
//! sends the job once the count is zero or the policy's drain timeout runs out. The job holds
//! exclusive while it runs, and its completion ends the exclusive state.
//!
//! ## The floor
//!
//! Load shedding. Raise the floor to reject everything less urgent; lower it to let them
//! back in. Because priority is a thermometer code, raising is OR and lowering is AND, and the
//! field can never hold anything but a priority. Critical work is never below the floor.
//!
//! ## The queue field
//!
//! A caller that runs its own work takes its slot here, with no scheduler between: a
//! [`take_fast`](AtomicPoolStatus::take_fast). It must not jump ahead of groups the scheduler is
//! holding for want of a slot, so the scheduler marks each rank it leaves groups waiting at, and
//! an acquire is admitted only if nothing at its priority or above is marked. The mark is in the
//! word the acquire adds to, so the check and the take are one instruction, and a release that
//! finds a mark, or a drain, knows the scheduler is waiting on it and notifies the scheduler.
//!
//! The scheduler marks a rank before it gives up on a group and looks once more after, so a
//! release either lands before the mark, and the second look sees it, or after, and notifies the
//! scheduler.
#![cfg_attr(feature = "internals", doc = "```")]
#![cfg_attr(not(feature = "internals"), doc = "```ignore")]
//! use gateline::{
//!     ExclusiveState,
//!     PoolStatus,
//!     Limit,
//!     internals::AtomicPoolStatus,
//!     profile::Priority,
//! };
//!
//! let pool = AtomicPoolStatus::new(PoolStatus::new(4));
//! let all = Limit::slots(4);
//! let reserve = Limit::slots(2); // the policy's limit for interactive work
//! assert!(pool.take(Priority::Interactive, 1, reserve).is_ok());
//! assert!(pool.take(Priority::Interactive, 1, reserve).is_ok());
//! assert!(
//!     pool.take(Priority::Interactive, 1, reserve).is_err(),
//!     "at the limit"
//! );
//!
//! // An exclusive job starts the drain and waits for the ordinary work to drain.
//! pool.begin_drain();
//! assert!(pool.take(Priority::Interactive, 1, all).is_err(), "draining");
//! assert!(!pool.release(1).drained());
//! assert!(
//!     pool.release(1).drained(),
//!     "the drain is over, and the scheduler sends the exclusive job"
//! );
//! pool.hold_exclusive();
//! assert!(
//!     pool.take_bypass(1).is_ok(),
//!     "brief critical work may bypass it"
//! );
//! assert!(
//!     pool.take_bypass(1).is_err(),
//!     "but only as much as the policy allows"
//! );
//! pool.release_bypass();
//! pool.end_exclusive();
//! assert_eq!(pool.load().exclusive(), ExclusiveState::Open);
//!
//! // Under load, shed the best-effort work.
//! pool.raise_floor(Priority::Background);
//! assert!(pool.take(Priority::BestEffort, 1, all).is_err());
//! assert!(pool.take(Priority::Background, 1, all).is_ok());
//!
//! // Work is admitted while the weight in flight is below its rank's weight limit, however heavy
//! // it is.
//! let limited = Limit::new(4, 10);
//! assert!(pool.take(Priority::Background, 12, limited).is_ok());
//! assert_eq!(pool.load().weight(), 13);
//! assert!(pool.take(Priority::Background, 1, limited).is_err(), "over the weight limit");
//! pool.release(12);
//! assert!(pool.take(Priority::Background, 1, limited).is_ok());
//! ```

pub mod exclusive;

#[cfg(all(test, not(loom)))]
mod tests;

use core::fmt;

pub use exclusive::ExclusiveState;

use crate::{
    cache_padded::CachePadded,
    profile::Priority,
    sync::{
        AtomicU64,
        Ordering,
    },
};

/// The floor's bits: a [`Priority`] discriminant, at the bottom of the word.
const FLOOR: u64 = 0b111;
/// The queue field's bits, once shifted down.
const QUEUED: u8 = 0b1111;
const QUEUE_SHIFT: u32 = 3;
const EXCLUSIVE_SHIFT: u32 = 7;
const BUSY_SHIFT: u32 = 9;
const BYPASS_SHIFT: u32 = 25;
const WEIGHT_SHIFT: u32 = 33;
/// How wide the weight field is: what is left of the word.
const WEIGHT_BITS: u32 = u64::BITS - WEIGHT_SHIFT;

/// What a rank may hold of the pool: ordinary slots, and weight in flight. Work at the rank is
/// admitted while the pool's busy slots are below the one and the weight of the work that holds
/// them is below the other; see [`PoolStatus::admits`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Limit {
    slots: u16,
    weight: u32,
}

impl Limit {
    /// The highest weight limit there is, and what no weight limit comes to: 2^30, half the weight
    /// field, or sixteen thousand of the heaviest groups there are in flight at once. Work is
    /// admitted below a weight limit, so the weight in flight stays under this and one group's
    /// weight more, which the field holds nearly twice over.
    pub const WEIGHT_MAX: u32 = 1 << (WEIGHT_BITS - 1);

    /// At most `slots` ordinary slots busy, and work admitted while the weight in flight is
    /// below `weight`, or below [`WEIGHT_MAX`](Limit::WEIGHT_MAX) if that is lower.
    pub const fn new(slots: u16, weight: u32) -> Limit {
        Limit {
            slots,
            weight: if weight > Limit::WEIGHT_MAX {
                Limit::WEIGHT_MAX
            } else {
                weight
            },
        }
    }

    /// At most `slots` ordinary slots busy, whatever they weigh.
    pub const fn slots(slots: u16) -> Limit {
        Limit::new(slots, u32::MAX)
    }

    /// Both numbers in one word, for an atomic to hold.
    pub(crate) const fn to_bits(self) -> u64 {
        self.slots as u64 | (self.weight as u64) << 16
    }

    /// The limit [`to_bits`](Limit::to_bits) packed, and nothing else's.
    pub(crate) const fn from_bits(bits: u64) -> Limit {
        Limit {
            slots: bits as u16,
            weight: (bits >> 16) as u32,
        }
    }
}

/// The pool as it stood at one moment: how many slots are busy and what their work weighs, how
/// many are bypass slots, the floor, the exclusive state, and which priorities the scheduler holds
/// groups at. [`Pool::status`](crate::Pool::status) reads one, with one load.
///
/// Sixteen bytes: the pool word, every field of it, and the slot count beside it.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct PoolStatus {
    /// Every field; see the module's table.
    bits: u64,
    /// How many slots there are. Written once.
    slots: u16,
}

// Constructors
impl PoolStatus {
    /// An empty, open pool of `slots` slots, admitting every priority.
    pub const fn new(slots: u16) -> PoolStatus {
        PoolStatus { bits: 0, slots }
    }

    /// A pool in exactly this state, with nothing queued and no weight.
    #[cfg(any(test, feature = "internals"))]
    pub const fn of(
        busy: u16,
        bypass: u8,
        floor: Priority,
        exclusive: ExclusiveState,
        slots: u16,
    ) -> PoolStatus {
        PoolStatus {
            bits: floor_field(floor)
                | exclusive_field(exclusive)
                | busy_field(busy)
                | bypass_field(bypass),
            slots,
        }
    }

    /// The same pool with exactly these ranks queued: a mask of [`queued_bit`]s.
    pub(crate) const fn with_queued(self, queued: u8) -> PoolStatus {
        PoolStatus {
            bits: (self.bits & !queue_field(QUEUED)) | queue_field(queued),
            ..self
        }
    }

    /// The same pool with its busy slots' work weighing exactly `weight`, or as much of it as
    /// the field holds.
    #[cfg(any(test, feature = "internals"))]
    pub const fn with_weight(self, weight: u32) -> PoolStatus {
        let field = !0 << WEIGHT_SHIFT;
        PoolStatus {
            bits: (self.bits & !field) | (weight as u64) << WEIGHT_SHIFT,
            ..self
        }
    }

    /// One more ordinary slot held, by work weighing `weight`.
    #[cfg(any(test, feature = "internals"))]
    pub const fn taken(self, weight: u16) -> PoolStatus {
        PoolStatus {
            bits: self.bits.wrapping_add(ordinary(weight)),
            ..self
        }
    }

    /// One ordinary slot given back, and the `weight` of the work that held it.
    pub(crate) const fn released(self, weight: u16) -> PoolStatus {
        PoolStatus {
            bits: self.bits.wrapping_sub(ordinary(weight)),
            ..self
        }
    }

    /// One more bypass slot held.
    #[cfg(any(test, feature = "internals"))]
    pub const fn bypass_taken(self) -> PoolStatus {
        PoolStatus {
            bits: self.bits.wrapping_add(bypass_field(1)),
            ..self
        }
    }

    /// One bypass slot given back.
    #[cfg(any(test, feature = "internals"))]
    pub const fn bypass_released(self) -> PoolStatus {
        PoolStatus {
            bits: self.bits.wrapping_sub(bypass_field(1)),
            ..self
        }
    }

    /// The floor at least `floor`. Never lowers it.
    #[cfg(any(test, feature = "internals"))]
    pub const fn floor_raised(self, floor: Priority) -> PoolStatus {
        PoolStatus {
            bits: self.bits | floor_field(floor),
            ..self
        }
    }

    /// The floor at most `floor`. Never raises it.
    #[cfg(any(test, feature = "internals"))]
    pub const fn floor_lowered(self, floor: Priority) -> PoolStatus {
        PoolStatus {
            bits: self.bits & (!FLOOR | floor_field(floor)),
            ..self
        }
    }

    /// The exclusive state draining, if it was open.
    #[cfg(any(test, feature = "internals"))]
    pub const fn draining(self) -> PoolStatus {
        PoolStatus {
            bits: self.bits | exclusive_field(ExclusiveState::Draining),
            ..self
        }
    }

    /// The exclusive state held.
    #[cfg(any(test, feature = "internals"))]
    pub const fn exclusive_held(self) -> PoolStatus {
        PoolStatus {
            bits: self.bits | exclusive_field(ExclusiveState::Held),
            ..self
        }
    }

    /// The exclusive state ended.
    #[cfg(any(test, feature = "internals"))]
    pub const fn opened(self) -> PoolStatus {
        PoolStatus {
            bits: self.bits & !exclusive_field(ExclusiveState::Held),
            ..self
        }
    }

    /// The word, as an [`AtomicPoolStatus`] holds it: every field, and not the slot count.
    #[cfg(any(test, feature = "internals"))]
    #[inline(always)]
    pub const fn to_bits(self) -> u64 {
        self.bits
    }
}

/// The queue field's bit for `priority`: the scheduler holds groups at this rank.
#[inline(always)]
pub const fn queued_bit(priority: Priority) -> u8 {
    1 << priority.index()
}

/// The queue field's bits for `priority` and every rank above it: the ranks an acquire at
/// `priority` must not jump.
#[inline(always)]
pub const fn queued_at_or_above(priority: Priority) -> u8 {
    (QUEUED << priority.index()) & QUEUED
}

// Getters
impl PoolStatus {
    /// Slots held by work admitted the ordinary way.
    #[inline(always)]
    pub const fn busy(&self) -> u16 {
        (self.bits >> BUSY_SHIFT) as u16
    }

    /// Slots held by work that bypasses the exclusive state.
    #[inline(always)]
    pub const fn bypass(&self) -> u8 {
        (self.bits >> BYPASS_SHIFT) as u8
    }

    /// The weight in flight: what the work that holds the busy slots weighs, together.
    #[inline(always)]
    pub const fn weight(&self) -> u32 {
        (self.bits >> WEIGHT_SHIFT) as u32
    }

    /// The least priority admitted: as many priorities up as the field has bits set.
    pub const fn floor(&self) -> Priority {
        Priority::ALL[(self.bits & FLOOR).count_ones() as usize]
    }

    /// Which priorities the scheduler holds groups at, for want of a slot: one bit each, at
    /// [`Priority::index`]. An [acquire](crate::Pool::acquire) at a marked priority, or a lower
    /// one, goes through the scheduler and not past them.
    #[inline(always)]
    pub const fn queued(&self) -> u8 {
        (self.bits >> QUEUE_SHIFT) as u8 & QUEUED
    }

    /// Whether an exclusive job has the pool: held if the field's high bit is set, and draining if
    /// only its low one is.
    #[inline(always)]
    pub const fn exclusive(&self) -> ExclusiveState {
        if self.bits
            & (exclusive_field(ExclusiveState::Held) & !exclusive_field(ExclusiveState::Draining))
            != 0
        {
            ExclusiveState::Held
        } else if self.exclusive_active() {
            ExclusiveState::Draining
        } else {
            ExclusiveState::Open
        }
    }

    /// Is an exclusive job waiting or running? One bit of the word.
    #[inline(always)]
    const fn exclusive_active(&self) -> bool {
        self.bits & exclusive_field(ExclusiveState::Draining) != 0
    }

    /// How many slots there are.
    pub const fn slots(&self) -> u16 {
        self.slots
    }

    /// Slots nobody holds. Zero, not negative, in the moment a take that will be undone has
    /// counted itself over.
    #[inline(always)]
    pub const fn free(&self) -> u16 {
        let held = self.busy() as u32 + self.bypass() as u32;
        if held >= self.slots as u32 {
            0
        } else {
            self.slots - held as u16
        }
    }

    /// Would work at `priority` be admitted now, under `limit`, its priority's in the policy
    /// ([`Policy::limit`](crate::Policy::limit))? No exclusive job, at or above the floor, fewer
    /// busy slots than the limit's, less weight in flight than its weight limit, and a slot free.
    /// What the work itself weighs is no part of it.
    #[inline(always)]
    pub const fn admits(&self, priority: Priority, limit: Limit) -> bool {
        // Thermometer: at or above the floor means every bit of the floor is set.
        let below_floor = self.bits & FLOOR & !(priority.discriminant() as u64) != 0;
        !self.exclusive_active()
            && !below_floor
            && self.busy() < limit.slots
            && self.weight() < limit.weight
            && self.free() > 0
    }

    /// Would a [`take_fast`](AtomicPoolStatus::take_fast) for `priority` stick? What an ordinary
    /// take asks, and nothing queued at `priority` or above: an acquire does not jump groups the
    /// scheduler holds at its rank or a higher one.
    #[inline(always)]
    pub(crate) const fn admits_fast(&self, priority: Priority, limit: Limit) -> bool {
        self.queued() & queued_at_or_above(priority) == 0 && self.admits(priority, limit)
    }

    /// For the word a release returns: may the scheduler be waiting on releases? Groups queued for
    /// a slot, or an exclusive job waiting for the drain. If not, nobody needs to hear of this
    /// one; if so, [`acquire::wanted`](crate::acquire) says whether this one is worth a
    /// notification.
    #[inline(always)]
    pub(crate) const fn awaited(&self) -> bool {
        self.queued() != 0 || self.exclusive_active()
    }

    /// Would a take of a bypass slot stick, with the policy allowing `limit` of them? Draining or
    /// held, under the limit, and a slot free.
    #[inline(always)]
    pub(crate) const fn admits_bypass(&self, limit: u8) -> bool {
        self.exclusive_active() && self.bypass() < limit && self.free() > 0
    }

    /// For the word a release returns: was that the last ordinary slot out from under an exclusive
    /// job? The drain is over.
    #[cfg(any(test, feature = "internals"))]
    #[inline(always)]
    pub const fn drained(&self) -> bool {
        self.exclusive_active() && self.busy() == 1
    }
}

impl fmt::Debug for PoolStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolStatus")
            .field("busy", &self.busy())
            .field("bypass", &self.bypass())
            .field("weight", &self.weight())
            .field("floor", &self.floor())
            .field("queued", &format_args!("{:#06b}", self.queued()))
            .field("exclusive", &self.exclusive())
            .field("slots", &self.slots)
            .finish()
    }
}

/// The word with `n` in the busy field, to add to or subtract from a packed pool.
const fn busy_field(n: u16) -> u64 {
    (n as u64) << BUSY_SHIFT
}

/// The word with `n` in the bypass field, to add to or subtract from a packed pool.
const fn bypass_field(n: u8) -> u64 {
    (n as u64) << BYPASS_SHIFT
}

/// The word with `weight` in the weight field, to add to or subtract from a packed pool.
const fn weight_field(weight: u16) -> u64 {
    (weight as u64) << WEIGHT_SHIFT
}

/// What one ordinary take adds and its release subtracts: a busy slot, and its work's weight.
const fn ordinary(weight: u16) -> u64 {
    busy_field(1) | weight_field(weight)
}

/// The word with only this priority in the floor field.
const fn floor_field(floor: Priority) -> u64 {
    floor.discriminant() as u64
}

/// The word with only these ranks in the queue field.
const fn queue_field(queued: u8) -> u64 {
    ((queued & QUEUED) as u64) << QUEUE_SHIFT
}

/// The word with only this exclusive state in the exclusive field.
const fn exclusive_field(exclusive: ExclusiveState) -> u64 {
    (exclusive.discriminant() as u64) << EXCLUSIVE_SHIFT
}

/// Everything but the counts sits below them, each field clear of the next, so no carry or borrow
/// reaches a field that is not a count, and the weight's runs off the end of the word.
const _: () = {
    assert!(
        floor_field(Priority::Critical) == FLOOR,
        "the floor fits its bits"
    );
    assert!(floor_field(Priority::Critical) < queue_field(1));
    assert!(queue_field(QUEUED) < exclusive_field(ExclusiveState::Draining));
    assert!(
        exclusive_field(ExclusiveState::Held) < busy_field(1),
        "the counts sit on top"
    );
    assert!(busy_field(u16::MAX) < bypass_field(1));
    assert!(bypass_field(u8::MAX) < weight_field(1));
    assert!(queued_at_or_above(Priority::BestEffort) == QUEUED);
    assert!(queued_at_or_above(Priority::Critical) == queued_bit(Priority::Critical));
};

/// The weight admitted stays in its field: admitted below a weight limit, so never past the
/// highest weight limit and one group's weight, with as much again to spare for takes between
/// an add and its undo.
const _: () = assert!(
    (Limit::WEIGHT_MAX as u64 + u16::MAX as u64) < (1 << WEIGHT_BITS),
    "a full pool's weight fits the field"
);

/// The pool word, moved in place, and the slot count beside it. Every field moves by one
/// instruction, and every word is a pool. It pads itself: the word has a cache line to itself,
/// so the callers' takes and releases take no other field's line from whoever reads it next.
///
/// [`take`], [`take_fast`] and [`take_bypass`] are one `fetch_add`, and one `fetch_sub` if the
/// word that came back rejected the take after all. [`release`] and [`release_bypass`] are one
/// `fetch_sub`. [`begin_drain`], [`hold_exclusive`], [`raise_floor`] and [`queue`] are one
/// `fetch_or`; [`end_exclusive`], [`lower_floor`] and [`dequeue`] one `fetch_and`. Each returns
/// the pool as it was. The exclusive state has one actor, the scheduler, and so does the queue
/// field; the counts and the floor may be moved from anywhere.
///
/// [`take`]: AtomicPoolStatus::take
/// [`take_fast`]: AtomicPoolStatus::take_fast
/// [`queue`]: AtomicPoolStatus::queue
/// [`dequeue`]: AtomicPoolStatus::dequeue
/// [`take_bypass`]: AtomicPoolStatus::take_bypass
/// [`release`]: AtomicPoolStatus::release
/// [`release_bypass`]: AtomicPoolStatus::release_bypass
/// [`begin_drain`]: AtomicPoolStatus::begin_drain
/// [`hold_exclusive`]: AtomicPoolStatus::hold_exclusive
/// [`end_exclusive`]: AtomicPoolStatus::end_exclusive
/// [`raise_floor`]: AtomicPoolStatus::raise_floor
/// [`lower_floor`]: AtomicPoolStatus::lower_floor
pub struct AtomicPoolStatus {
    /// On a line of its own: every take and every release writes it.
    word: CachePadded<AtomicU64>,
    /// How many slots there are. Never written again, and off the word's line: a take reads
    /// it after its add, by when the word's line may be another thread's again, and a read of
    /// that line would wait for it.
    slots: u16,
}

impl AtomicPoolStatus {
    #[cfg(not(loom))]
    pub const fn new(pool: PoolStatus) -> AtomicPoolStatus {
        AtomicPoolStatus {
            word: CachePadded(AtomicU64::new(pool.bits)),
            slots: pool.slots,
        }
    }

    #[cfg(loom)]
    pub fn new(pool: PoolStatus) -> AtomicPoolStatus {
        AtomicPoolStatus {
            word: CachePadded(AtomicU64::new(pool.bits)),
            slots: pool.slots,
        }
    }

    #[inline]
    pub fn load(&self) -> PoolStatus {
        self.pool(self.word.load(Ordering::Acquire))
    }

    /// The pool a word of this pool status's is.
    #[inline(always)]
    fn pool(&self, bits: u64) -> PoolStatus {
        PoolStatus {
            bits,
            slots: self.slots,
        }
    }
}

// Counts
impl AtomicPoolStatus {
    /// Take an ordinary slot for `priority`, for work weighing `weight`, if the pool admits one;
    /// see [`PoolStatus::admits`].
    ///
    /// One load to reject what cannot take, then one `fetch_add` of the slot and the weight
    /// together, and one `fetch_sub` to give them back if the word that came back rejected the
    /// take after all. `Ok` carries the pool as it was, with the slot not yet counted;
    /// `Err` carries the word that rejected the take.
    #[inline]
    pub fn take(
        &self,
        priority: Priority,
        weight: u16,
        limit: Limit,
    ) -> Result<PoolStatus, PoolStatus> {
        let seen = self.load();
        if !seen.admits(priority, limit) {
            return Err(seen);
        }
        let prior = self.pool(self.word.fetch_add(ordinary(weight), Ordering::AcqRel));
        if prior.admits(priority, limit) {
            Ok(prior)
        } else {
            self.word.fetch_sub(ordinary(weight), Ordering::AcqRel);
            Err(prior)
        }
    }

    /// Take an ordinary slot for a caller that runs its own work, with no scheduler between:
    /// as [`take`](AtomicPoolStatus::take), but only if nothing is queued at `priority` or above;
    /// see [`PoolStatus::admits_fast`].
    ///
    /// No load first: one `fetch_add`, and one `fetch_sub` to undo it if the word that came
    /// back rejected the take. On a word many threads move, a load costs more than it
    /// saves: it pulls the line in only for the add to take it away again, while an add alone
    /// may be done where the line lives. The price is an add and an undo where a load would
    /// have rejected the take, which is the contended case, where whoever takes queues anyway.
    ///
    /// `Ok` carries the pool as it was. `Err` carries the word the undo returned: an undo is a
    /// release, and the scheduler is notified for it as for one; see
    /// [`acquire::wanted`](crate::acquire).
    #[inline]
    pub fn take_fast(
        &self,
        priority: Priority,
        weight: u16,
        limit: Limit,
    ) -> Result<PoolStatus, PoolStatus> {
        let prior = self.pool(self.word.fetch_add(ordinary(weight), Ordering::AcqRel));
        if prior.admits_fast(priority, limit) {
            Ok(prior)
        } else {
            Err(self.pool(self.word.fetch_sub(ordinary(weight), Ordering::AcqRel)))
        }
    }

    /// Give an ordinary slot back, and the `weight` its work was taken with. One `fetch_sub`.
    ///
    /// Returns the pool as it was, which says whether the scheduler may be waiting on releases
    /// at all; see [`PoolStatus::awaited`].
    ///
    /// Giving back a slot nobody holds is a bug, caught in debug builds. Without them it borrows
    /// from the fields above, which are then wrong too, and goes no further.
    #[inline]
    pub fn release(&self, weight: u16) -> PoolStatus {
        let prior = self.pool(self.word.fetch_sub(ordinary(weight), Ordering::AcqRel));
        debug_assert!(prior.busy() > 0, "released a slot nobody held");
        prior
    }

    /// [`release`](AtomicPoolStatus::release), and clear every rank's mark by the same move, if the
    /// pool is still just as `seen`. One compare-and-swap. `false` if not, with nothing moved.
    #[inline]
    pub(crate) fn release_unmarked(&self, seen: PoolStatus, weight: u16) -> bool {
        debug_assert!(seen.busy() > 0, "released a slot nobody held");
        let from = seen.bits;
        self.word
            .compare_exchange(
                from,
                (from - ordinary(weight)) & !queue_field(QUEUED),
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
    }

    /// Take a bypass slot, if the pool admits one; see [`PoolStatus::admits_bypass`]. Same
    /// shape as [`take`](AtomicPoolStatus::take), in the bypass field, and with no weight: what
    /// bypasses the exclusive state is counted by the slot.
    #[inline]
    pub fn take_bypass(&self, limit: u8) -> Result<PoolStatus, PoolStatus> {
        let seen = self.load();
        if !seen.admits_bypass(limit) {
            return Err(seen);
        }
        let prior = self.pool(self.word.fetch_add(bypass_field(1), Ordering::AcqRel));
        if prior.admits_bypass(limit) {
            Ok(prior)
        } else {
            self.word.fetch_sub(bypass_field(1), Ordering::AcqRel);
            Err(prior)
        }
    }

    /// Give a bypass slot back. One `fetch_sub`. Returns the pool as it was. A bug if nobody
    /// holds one, as with [`release`](AtomicPoolStatus::release).
    #[inline]
    pub fn release_bypass(&self) -> PoolStatus {
        let prior = self.pool(self.word.fetch_sub(bypass_field(1), Ordering::AcqRel));
        debug_assert!(prior.bypass() > 0, "released a bypass slot nobody held");
        prior
    }
}

// Floor
impl AtomicPoolStatus {
    /// Admit nothing less urgent than `floor` from now on. One `fetch_or`; never lowers.
    /// Returns the pool as it was.
    #[inline]
    pub fn raise_floor(&self, floor: Priority) -> PoolStatus {
        self.pool(self.word.fetch_or(floor_field(floor), Ordering::AcqRel))
    }

    /// Admit everything at least as urgent as `floor` from now on. One `fetch_and`; never
    /// raises. Returns the pool as it was.
    #[inline]
    pub fn lower_floor(&self, floor: Priority) -> PoolStatus {
        // AND of two thermometer codes is the lower one; the rest of the word is kept.
        let keep = !FLOOR | floor_field(floor);
        self.pool(self.word.fetch_and(keep, Ordering::AcqRel))
    }
}

// Queue
impl AtomicPoolStatus {
    /// Look at the pool by a move that changes nothing: one `fetch_or` of no bits. Unlike a
    /// [`load`](AtomicPoolStatus::load) it has a place among the word's moves: every release
    /// before it is in the pool it returns, and whoever releases after it has acquired, with
    /// the word their release moved, whatever the looker wrote before it looked. For a waiter
    /// that writes itself somewhere a release looks only afterwards, and must not sleep
    /// beside a slot that went back in between; see [`acquire`](crate::acquire).
    #[inline]
    pub(crate) fn look(&self) -> PoolStatus {
        self.pool(self.word.fetch_or(0, Ordering::AcqRel))
    }

    /// Mark these ranks queued: the scheduler is leaving groups at them waiting for a slot. One
    /// `fetch_or`. Returns the pool as it was, which counts every release before the mark:
    /// one after it finds the mark, and notifies the scheduler.
    #[inline]
    pub fn queue(&self, queued: u8) -> PoolStatus {
        self.pool(self.word.fetch_or(queue_field(queued), Ordering::AcqRel))
    }

    /// Clear these ranks: the scheduler holds no groups at them any more. One `fetch_and`.
    /// Returns the pool as it was.
    #[inline]
    pub fn dequeue(&self, queued: u8) -> PoolStatus {
        self.pool(self.word.fetch_and(!queue_field(queued), Ordering::AcqRel))
    }
}

// Exclusive state
impl AtomicPoolStatus {
    /// Start the drain: ordinary takes stop and the ordinary count drains. One `fetch_or`.
    ///
    /// Returns the pool as it was. If `prior.busy()` is zero there is nothing to drain and the
    /// caller may hold exclusive at once; otherwise every release from then on notifies the
    /// scheduler, which holds exclusive once the count is zero.
    #[inline]
    pub fn begin_drain(&self) -> PoolStatus {
        self.pool(
            self.word
                .fetch_or(exclusive_field(ExclusiveState::Draining), Ordering::AcqRel),
        )
    }

    /// Hold exclusive: the exclusive job runs. One `fetch_or`. Returns the pool as it was.
    #[inline]
    pub fn hold_exclusive(&self) -> PoolStatus {
        self.pool(
            self.word
                .fetch_or(exclusive_field(ExclusiveState::Held), Ordering::AcqRel),
        )
    }

    /// End the exclusive state: the exclusive job is done. One `fetch_and`. Returns the pool as
    /// it was.
    #[inline]
    pub fn end_exclusive(&self) -> PoolStatus {
        self.pool(
            self.word
                .fetch_and(!exclusive_field(ExclusiveState::Held), Ordering::AcqRel),
        )
    }
}

impl fmt::Debug for AtomicPoolStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.pool(self.word.load(Ordering::Relaxed)), f)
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
        acquire::{
            PublishedPolicy,
            wanted_under,
        },
        queue::AtomicParkState,
    };

    const I: Priority = Priority::Interactive;
    const B: Priority = Priority::Background;

    /// A give-back, as a permit's: the release, then a notification only if the scheduler wants
    /// it, by the limits the published policy holds when it looks. `true` if its notification woke
    /// the scheduler.
    fn give_back(
        status: &AtomicPoolStatus,
        park_state: &AtomicParkState,
        published: &PublishedPolicy,
    ) -> bool {
        give_back_weighing(status, park_state, published, 1)
    }

    /// The same, for work that weighed `weight`.
    fn give_back_weighing(
        status: &AtomicPoolStatus,
        park_state: &AtomicParkState,
        published: &PublishedPolicy,
        weight: u16,
    ) -> bool {
        let prior = status.release(weight);
        prior.awaited() && wanted_under(prior, weight, published) && park_state.notify()
    }

    /// The scheduler, one tick at `priority` under `limit`: look, try to take a slot, and if it
    /// cannot, mark the rank and look once more; if that fails too, notify itself if the pool
    /// status has room after all (its own add may have hidden a release's room), then park. `true`
    /// if it took the slot, and whether it parked.
    fn scheduler(
        status: &AtomicPoolStatus,
        park_state: &AtomicParkState,
        priority: Priority,
        limit: Limit,
    ) -> (bool, bool) {
        park_state.begin_tick();
        if status.take(priority, 1, limit).is_ok() {
            return (true, false);
        }
        status.queue(queued_bit(priority));
        if status.take(priority, 1, limit).is_ok() {
            return (true, false);
        }
        if status.load().admits(priority, limit) {
            park_state.notify();
        }
        (false, park_state.park())
    }

    fn published_policy(limits: [u16; 4]) -> Arc<PublishedPolicy> {
        Arc::new(PublishedPolicy::new(limits.map(Limit::slots), |_| true))
    }

    /// A holder gives the one slot back while the scheduler is rejected for want of it: either the
    /// scheduler's second look takes it, or the release finds the mark, sees the slot would let
    /// the rank through, and its notification wakes the parked scheduler. Never a parked scheduler
    /// beside a free slot and no notification.
    #[test]
    fn loom_a_release_the_scheduler_waits_for_is_taken_or_notifies_it() {
        loom::model(|| {
            let status = Arc::new(AtomicPoolStatus::new(PoolStatus::new(1).taken(1)));
            let park_state = Arc::new(AtomicParkState::new());
            let published = published_policy([1; 4]);
            let holder = {
                let (status, park_state, published) = (
                    Arc::clone(&status),
                    Arc::clone(&park_state),
                    Arc::clone(&published),
                );
                thread::spawn(move || give_back(&status, &park_state, &published))
            };
            let (took, parked) = scheduler(&status, &park_state, I, Limit::slots(1));
            let woke = holder.join().unwrap();
            assert!(
                took || !parked || woke,
                "parked by a free slot, with nobody to wake it"
            );
        });
    }

    /// The same, with an acquire racing for the slot the holder gives back, at the scheduler's
    /// rank: its take is rejected by the mark or lands before it, and its undo or its own release
    /// notifies the scheduler if the scheduler waits on it.
    #[test]
    fn loom_an_acquire_racing_the_scheduler_neither_jumps_the_mark_nor_strands_it() {
        loom::model(|| {
            let status = Arc::new(AtomicPoolStatus::new(PoolStatus::new(1).taken(1)));
            let park_state = Arc::new(AtomicParkState::new());
            let published = published_policy([1; 4]);
            let first = {
                let (status, park_state, published) = (
                    Arc::clone(&status),
                    Arc::clone(&park_state),
                    Arc::clone(&published),
                );
                thread::spawn(move || give_back(&status, &park_state, &published))
            };
            let second = {
                let (status, park_state, published) = (
                    Arc::clone(&status),
                    Arc::clone(&park_state),
                    Arc::clone(&published),
                );
                thread::spawn(move || match status.take_fast(I, 1, Limit::slots(1)) {
                    Ok(prior) => {
                        assert_eq!(prior.queued(), 0, "an acquire never jumps the mark");
                        give_back(&status, &park_state, &published)
                    }
                    Err(undone) => {
                        undone.awaited()
                            && wanted_under(undone, 1, &published)
                            && park_state.notify()
                    }
                })
            };
            let (took, parked) = scheduler(&status, &park_state, I, Limit::slots(1));
            let woke = first.join().unwrap() | second.join().unwrap();
            assert!(
                took || !parked || woke,
                "parked by a free slot, with nobody to wake it"
            );
        });
    }

    /// Background work may hold one of two slots, and both are held. Two holders give theirs back
    /// while the scheduler is rejected: the first release leaves background work at its limit, so
    /// it need not notify the scheduler; the one that brings the count under the limit must, or
    /// the scheduler's second look must see it.
    #[test]
    fn loom_the_release_that_lets_the_waiting_rank_through_notifies_the_scheduler() {
        loom::model(|| {
            let status = Arc::new(AtomicPoolStatus::new(PoolStatus::new(2).taken(1).taken(1)));
            let park_state = Arc::new(AtomicParkState::new());
            let published = published_policy([1, 1, 2, 2]);
            let holders: Vec<_> = (0..2)
                .map(|_| {
                    let (status, park_state, published) = (
                        Arc::clone(&status),
                        Arc::clone(&park_state),
                        Arc::clone(&published),
                    );
                    thread::spawn(move || give_back(&status, &park_state, &published))
                })
                .collect();
            let (took, parked) = scheduler(&status, &park_state, B, Limit::slots(1));
            let woke = holders
                .into_iter()
                .fold(false, |woke, holder| holder.join().unwrap() | woke);
            assert!(
                took || !parked || woke,
                "parked under its limit, with nobody to wake it"
            );
        });
    }

    /// Background work goes while the weight in flight is below three, and two holders have five
    /// in flight between them, with slots to spare. They give theirs back while the scheduler is
    /// rejected: the release that leaves the weight at its limit need not notify the scheduler;
    /// the one that brings it under must, or the scheduler's second look must see it.
    #[test]
    fn loom_the_release_that_brings_the_weight_under_its_limit_notifies_the_scheduler() {
        loom::model(|| {
            let status = Arc::new(AtomicPoolStatus::new(PoolStatus::new(4).taken(2).taken(3)));
            let park_state = Arc::new(AtomicParkState::new());
            let limit = Limit::new(4, 3);
            let published = Arc::new(PublishedPolicy::new([limit; 4], |_| true));
            let holders: Vec<_> = [2, 3]
                .into_iter()
                .map(|weight| {
                    let (status, park_state, published) = (
                        Arc::clone(&status),
                        Arc::clone(&park_state),
                        Arc::clone(&published),
                    );
                    thread::spawn(move || {
                        give_back_weighing(&status, &park_state, &published, weight)
                    })
                })
                .collect();
            let (took, parked) = scheduler(&status, &park_state, B, limit);
            let woke = holders
                .into_iter()
                .fold(false, |woke, holder| holder.join().unwrap() | woke);
            assert!(
                took || !parked || woke,
                "parked under its weight limit, with nobody to wake it"
            );
        });
    }

    /// The scheduler raises background work's limit from one to two of three slots, with background
    /// work marked waiting from before, while a holder gives one of the two held slots back. The
    /// new limit lets background work through with that slot back and the old does not, so the
    /// give-back must read the new limit if it lands after the scheduler's look: the scheduler
    /// marks its ranks again after it stores the limits, and the give-back reads them after its
    /// release, which that mark orders.
    #[test]
    fn loom_a_release_after_new_limits_reads_them() {
        loom::model(|| {
            let status = Arc::new(AtomicPoolStatus::new(
                PoolStatus::new(3)
                    .taken(1)
                    .taken(1)
                    .with_queued(queued_bit(B)),
            ));
            let park_state = Arc::new(AtomicParkState::new());
            let published = published_policy([1, 1, 3, 3]);
            let holder = {
                let (status, park_state, published) = (
                    Arc::clone(&status),
                    Arc::clone(&park_state),
                    Arc::clone(&published),
                );
                thread::spawn(move || give_back(&status, &park_state, &published))
            };
            park_state.begin_tick();
            published.publish([1, 2, 3, 3].map(Limit::slots), |_| true);
            status.queue(queued_bit(B));
            let took = status.take(B, 1, Limit::slots(2)).is_ok();
            if !took && status.load().admits(B, Limit::slots(2)) {
                park_state.notify();
            }
            let parked = !took && park_state.park();
            let woke = holder.join().unwrap();
            assert!(
                took || !parked || woke,
                "parked under its new limit, with nobody to wake it"
            );
        });
    }
}
