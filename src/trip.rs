//! A trip is what takes a slot: a leader's work and whoever shares it. The leader's
//! [`Profile`](crate::profile::Profile) says what the work is; the trip word says who may
//! still join, how far along it is, how many are aboard and how heavy they are, and which
//! slot it holds.
//!
//! Every request leads a fresh trip at submission, so every seated request is on exactly one
//! trip and a solo request is a trip of one. Trips live in an [`Arena`](crate::arena::Arena),
//! indexed by the `u16` in the request word's trip lane, with zero reserved to mean none.
//!
//! ## The word
//!
//! ```text
//! bits    lane      moves
//!  0..8   open      who may still join, a Sharing; narrows only (fetch_and). Batching ends
//!                   at departure, riding when the policy's window does
//!  8..16  progress  0b01 departed, 0b10 over; each recorded once (fetch_or)
//! 16..32  tickets   one per member, the leader's first; fetch_add by joiners
//! 32..48  weight    the members' weight, in coarse units; fetch_add by joiners
//! 48..64  slot      the slot it holds; written once, with departed
//! ```
//!
//! Joining is one `fetch_add`, and the word it returns is the ticket. The ticket is good if
//! that word still admitted the joiner: open to its kind, not over, and below the cap. A
//! ticket that is not good is void. It costs nothing and is never undone, and the member who
//! fills the trip closes it, so a flood stops at the next load rather than the next add. The
//! cohort is therefore the tickets below the cap, and the exact figure at any moment is in
//! the word a lane operation returns.
//!
//! Open and progress are monotone, so like the request word they bound the changes they can
//! make. Tickets and weight are not, until the trip closes, so a compare-and-swap loop on a
//! forming trip retries once per join. Nothing here needs one: departure is a narrowing then
//! a record, two instructions, and the word is valid between them.
#![cfg_attr(feature = "internals", doc = "```")]
#![cfg_attr(not(feature = "internals"), doc = "```ignore")]
//! use gateline::{
//!     internals::{
//!         AtomicTrip,
//!         Progress,
//!         Trip,
//!     },
//!     profile::{
//!         Grant,
//!         Sharing,
//!     },
//! };
//!
//! let cap = 8;
//! // A leader whose work may be ridden or batched, weighing 2.
//! let trip = AtomicTrip::new(Trip::new(Sharing::Any, 2));
//!
//! // Two callers join: one rides, one batches. Each is one fetch_add.
//! assert_eq!(trip.join(Grant::Ride, cap, 1), Ok(1));
//! assert_eq!(trip.join(Grant::Batch, cap, 3), Ok(2));
//!
//! // The scheduler took slot 7 and sends it off. Batching ends here; riding may go on.
//! let before = trip.depart(7);
//! assert_eq!(before.cohort(cap), 3);
//! assert_eq!(trip.progress(), Progress::Underway);
//! assert!(
//!     trip.join(Grant::Batch, cap, 1).is_err(),
//!     "a batch never joins one in flight"
//! );
//! assert_eq!(
//!     trip.join(Grant::Ride, cap, 1),
//!     Ok(3),
//!     "a rider may, within the window"
//! );
//!
//! // The window closed.
//! trip.narrow(Grant::Ride);
//! assert!(trip.join(Grant::Ride, cap, 1).is_err());
//!
//! // The trip is over.
//! assert_eq!(trip.finish().weight(), 7);
//! assert_eq!(trip.progress(), Progress::Done);
//! ```

pub mod progress;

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

pub use progress::Progress;

use crate::profile::{
    Grant,
    Sharing,
};

/// ## Trip
///
/// Who may still join, how far along, how many aboard, how heavy, and which slot: eight
/// bytes, open, progress, tickets, weight, slot, in that order in memory, so
/// [`Trip::to_bits`] is free and an [`AtomicTrip`] can hold one and move it in place.
///
/// A trip exists only if it holds a slot exactly when it has departed, and is not open to
/// batching once it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct Trip {
    /// Who may still join. Only ever narrows.
    open: Sharing,
    /// What has happened that cannot unhappen. Only ever recorded.
    progress: Progress,
    /// Members so far, the leader's ticket first. Only ever grows.
    tickets: u16,
    /// The members' weight, in coarse units. Only ever grows.
    weight: u16,
    /// The slot it holds. Written once, with departed; zero means none.
    slot: u16,
}

const _: () = {
    assert!(size_of::<Trip>() == 8, "a trip is one word");
    assert!(
        align_of::<Trip>() == 2,
        "and no stricter than its widest lane"
    );
};

// Constructors
impl Trip {
    /// A trip of one, the leader, who weighs `weight`, open to whatever the leader's work
    /// may share.
    pub const fn new(open: Sharing, weight: u16) -> Trip {
        Trip {
            open,
            progress: Progress::Pending,
            tickets: 1,
            weight,
            slot: 0,
        }
    }

    /// `None` unless `slot` is set exactly when `progress` has departed, and `open` does not
    /// batch once it has.
    #[inline(always)]
    pub const fn try_new(
        open: Sharing,
        progress: Progress,
        tickets: u16,
        weight: u16,
        slot: u16,
    ) -> Option<Trip> {
        let departed = progress.departed();
        if departed == (slot != 0) && (!departed || !open.needs().batch()) {
            Some(Trip {
                open,
                progress,
                tickets,
                weight,
                slot,
            })
        } else {
            None
        }
    }

    /// The same trip, no longer open to these ways of joining.
    pub const fn narrowed(self, grant: Grant) -> Trip {
        Trip {
            open: self.open.without(grant),
            ..self
        }
    }

    /// The same trip, open to no one.
    pub const fn closed(self) -> Trip {
        self.narrowed(Grant::Both)
    }

    /// One more ticket handed out.
    pub const fn ticketed(self) -> Trip {
        Trip {
            tickets: self.tickets + 1,
            ..self
        }
    }

    /// `weight` more aboard.
    pub const fn weighed(self, weight: u16) -> Trip {
        Trip {
            weight: self.weight.saturating_add(weight),
            ..self
        }
    }

    /// Departed on `slot`. Batching ends; riding is the window's business.
    ///
    /// ## Panics
    ///
    /// Panics if `slot` is zero or the trip has already departed. In a `const` that panic is
    /// a build error.
    #[inline]
    pub const fn departed(self, slot: u16) -> Trip {
        assert!(slot != 0, "slot zero means none");
        assert!(!self.progress.departed(), "a trip departs once");
        Trip {
            open: self.open.without(Grant::Batch),
            progress: self.progress.record(Progress::Underway),
            slot,
            ..self
        }
    }

    /// Over: done if it departed, abandoned if not.
    pub const fn finished(self) -> Trip {
        Trip {
            progress: self.progress.record(Progress::Abandoned),
            ..self
        }
    }
}

// Bits
impl Trip {
    /// The trip's bytes as one 64bit word. memory order: open, progress, tickets, weight,
    /// slot.
    #[inline(always)]
    pub const fn to_bits(self) -> u64 {
        let [t0, t1] = self.tickets.to_ne_bytes();
        let [w0, w1] = self.weight.to_ne_bytes();
        let [s0, s1] = self.slot.to_ne_bytes();
        u64::from_ne_bytes([
            self.open.discriminant(),
            self.progress.discriminant(),
            t0,
            t1,
            w0,
            w1,
            s0,
            s1,
        ])
    }

    /// `None` unless open and progress name variants and the trip holds together; see
    /// [`Trip::try_new`].
    #[inline(always)]
    pub const fn from_bits(bits: u64) -> Option<Trip> {
        let [open, progress, t0, t1, w0, w1, s0, s1] = bits.to_ne_bytes();
        if let Some(open) = Sharing::try_from_discriminant(open)
            && let Some(progress) = Progress::try_from_discriminant(progress)
            && let Some(trip) = Trip::try_new(
                open,
                progress,
                u16::from_ne_bytes([t0, t1]),
                u16::from_ne_bytes([w0, w1]),
                u16::from_ne_bytes([s0, s1]),
            )
        {
            Some(trip)
        } else {
            cold_path();
            None
        }
    }

    /// Reinterpret a word as a trip. Free.
    ///
    /// ## Safety
    ///
    /// `bits` must decode under [`Trip::from_bits`]. A word from [`Trip::to_bits`] qualifies,
    /// and so does one that has since had open bits cleared, progress bits OR'd in, tickets or
    /// weight added within their lanes, a slot OR'd in once with departed after batching was
    /// cleared, or a whole `Trip` swapped in, which is all an [`AtomicTrip`] ever does to one.
    #[inline(always)]
    pub const unsafe fn from_bits_unchecked(bits: u64) -> Trip {
        debug_assert!(Trip::from_bits(bits).is_some());
        // SAFETY: `Trip` is `repr(C)`, eight bytes with no padding, and the caller promises
        // every lane holds a value its type admits.
        unsafe { core::mem::transmute(bits) }
    }
}

// Getters
impl Trip {
    pub const fn open(&self) -> Sharing {
        self.open
    }

    pub const fn progress(&self) -> Progress {
        self.progress
    }

    pub const fn tickets(&self) -> u16 {
        self.tickets
    }

    pub const fn weight(&self) -> u16 {
        self.weight
    }

    pub const fn slot(&self) -> u16 {
        self.slot
    }

    /// How many are aboard: the tickets below `cap`.
    #[inline(always)]
    pub const fn cohort(&self, cap: u16) -> u16 {
        if self.tickets < cap {
            self.tickets
        } else {
            cap
        }
    }

    /// Would a joiner of this `kind`, [`Grant::Ride`] or [`Grant::Batch`], get a good ticket?
    /// Open to it, not over, and room below `cap`.
    #[inline(always)]
    pub const fn admits(&self, kind: Grant, cap: u16) -> bool {
        !self.progress.over() && self.open.needs().covers(kind) && self.tickets < cap
    }
}

/// The word with only these open bits set, to clear from a packed trip.
const fn open_lane(grant: Grant) -> u64 {
    u64::from_ne_bytes([grant.discriminant(), 0, 0, 0, 0, 0, 0, 0])
}

/// The word with only this progress recorded, to OR into a packed trip.
const fn progress_lane(progress: Progress) -> u64 {
    u64::from_ne_bytes([0, progress.discriminant(), 0, 0, 0, 0, 0, 0])
}

/// The word with only `tickets` in the tickets lane, to add to a packed trip.
const fn tickets_lane(tickets: u16) -> u64 {
    let [t0, t1] = tickets.to_ne_bytes();
    u64::from_ne_bytes([0, 0, t0, t1, 0, 0, 0, 0])
}

/// The word with only `weight` in the weight lane, to add to a packed trip.
const fn weight_lane(weight: u16) -> u64 {
    let [w0, w1] = weight.to_ne_bytes();
    u64::from_ne_bytes([0, 0, 0, 0, w0, w1, 0, 0])
}

/// The word with only `slot` in the slot lane, to OR into a packed trip.
const fn slot_lane(slot: u16) -> u64 {
    let [s0, s1] = slot.to_ne_bytes();
    u64::from_ne_bytes([0, 0, 0, 0, 0, 0, s0, s1])
}

/// ## Atomic Trip
///
/// A trip that can change while others read it. Every lane moves by one instruction, and
/// every word ever stored is a valid trip.
///
/// [`join`] is one `fetch_add` on the tickets lane, and one more on the weight lane for a
/// member. [`narrow`] and [`close`] are one `fetch_and` on the open lane. [`depart`] is a
/// narrowing then a record; [`finish`] is a record. Each returns the trip as it was, so the
/// caller sees the cohort and weight at that moment. Tickets and weight must stay within
/// their lanes: a cap times the heaviest weight has to fit in sixteen bits, which is the
/// caller's bound to keep.
///
/// [`join`]: AtomicTrip::join
/// [`narrow`]: AtomicTrip::narrow
/// [`close`]: AtomicTrip::close
/// [`depart`]: AtomicTrip::depart
/// [`finish`]: AtomicTrip::finish
pub struct AtomicTrip(AtomicU64);

impl AtomicTrip {
    pub const fn new(trip: Trip) -> AtomicTrip {
        AtomicTrip(AtomicU64::new(trip.to_bits()))
    }

    #[inline]
    pub fn load(&self) -> Trip {
        Self::decode(self.0.load(Ordering::Acquire))
    }

    pub fn open(&self) -> Sharing {
        self.load().open()
    }

    pub fn progress(&self) -> Progress {
        self.load().progress()
    }

    /// Start over as `trip`. For the arena's claimer only, before the index is published:
    /// nothing else may be looking.
    #[inline]
    pub fn reset(&self, trip: Trip) {
        self.0.store(trip.to_bits(), Ordering::Release);
    }
}

// Open lane
impl AtomicTrip {
    /// No longer open to these ways of joining. One `fetch_and`; never widens. Returns the
    /// trip as it was.
    #[inline]
    pub fn narrow(&self, grant: Grant) -> Trip {
        Self::decode(self.0.fetch_and(!open_lane(grant), Ordering::AcqRel))
    }

    /// Open to no one. One `fetch_and`. Returns the trip as it was, so `prior.cohort(cap)`
    /// is the cohort that will travel.
    #[inline]
    pub fn close(&self) -> Trip {
        self.narrow(Grant::Both)
    }
}

// Tickets and weight
impl AtomicTrip {
    /// Join as a `kind` of member, [`Grant::Ride`] or [`Grant::Batch`], weighing `weight`,
    /// if the trip admits one; see [`Trip::admits`].
    ///
    /// One load to turn away what cannot join, then one `fetch_add`, whose returned word is
    /// the ticket. `Ok` carries a good ticket's number. `Err` carries the word that turned the
    /// joiner away, and the ticket, if one was taken, is void. The member who fills the trip
    /// closes it, as does a void ticket past the cap, so a flood stops at the load.
    #[inline]
    pub fn join(&self, kind: Grant, cap: u16, weight: u16) -> Result<u16, Trip> {
        debug_assert!(
            matches!(kind, Grant::Ride | Grant::Batch),
            "one kind at a time"
        );
        let seen = self.load();
        if !seen.admits(kind, cap) {
            return Err(seen);
        }
        let prior = Self::decode(self.0.fetch_add(tickets_lane(1), Ordering::AcqRel));
        if !prior.admits(kind, cap) {
            if prior.tickets() >= cap {
                self.close();
            }
            return Err(prior);
        }
        if prior.tickets() >= cap - 1 {
            // Admitted, so `cap` is at least one: this member filled the trip.
            self.close();
        }
        if weight != 0 {
            self.0.fetch_add(weight_lane(weight), Ordering::AcqRel);
        }
        Ok(prior.tickets())
    }
}

// Progress lane
impl AtomicTrip {
    /// Depart on `slot`. Ends batching with one `fetch_and`, then records departed and the
    /// slot with one `fetch_or`; the word is valid between them. Returns the trip as it was
    /// just before departing, so `prior.cohort(cap)` is the cohort that batched.
    ///
    /// ## Panics
    ///
    /// Panics if `slot` is zero. A trip departs once; a second departure is a bug, caught in
    /// debug builds.
    #[inline]
    pub fn depart(&self, slot: u16) -> Trip {
        assert!(slot != 0, "slot zero means none");
        self.narrow(Grant::Batch);
        let prior = Self::decode(self.0.fetch_or(
            progress_lane(Progress::Underway) | slot_lane(slot),
            Ordering::AcqRel,
        ));
        debug_assert!(!prior.progress().departed(), "a trip departs once");
        prior
    }

    /// Over. One `fetch_or` of the over bit, which reads as `Abandoned` on a trip that never
    /// departed and `Done` on one that did. Returns the trip as it was.
    #[inline]
    pub fn finish(&self) -> Trip {
        Self::decode(
            self.0
                .fetch_or(progress_lane(Progress::Abandoned), Ordering::AcqRel),
        )
    }
}

// Whole word
impl AtomicTrip {
    /// Store `new` if the trip is still `current`. One compare-and-swap.
    pub fn compare_exchange(&self, current: Trip, new: Trip) -> Result<Trip, Trip> {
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

    /// [`compare_exchange`](AtomicTrip::compare_exchange) that may also fail spuriously, for
    /// loops that retry anyway.
    pub fn compare_exchange_weak(&self, current: Trip, new: Trip) -> Result<Trip, Trip> {
        self.0
            .compare_exchange_weak(
                current.to_bits(),
                new.to_bits(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(Self::decode)
            .map_err(Self::decode)
    }

    /// Replace the trip with `f` of it, retrying until the swap sticks. `f` returning `None`
    /// stops with `Err` of the trip it declined. On a forming trip this retries once per
    /// join; reach for the lane operations first.
    pub fn try_update<F>(&self, mut f: F) -> Result<Trip, Trip>
    where
        F: FnMut(Trip) -> Option<Trip>,
    {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |bits| {
                f(Self::decode(bits)).map(Trip::to_bits)
            })
            .map(Self::decode)
            .map_err(Self::decode)
    }

    /// The trip itself, for when nobody else can be looking.
    pub fn get_mut(&mut self) -> &mut Trip {
        // SAFETY: the word is a valid trip (see `decode`); `Trip` is eight bytes with
        // alignment two, so a `u64`'s address suits it; and through `&mut Trip` only a `Trip`
        // can be written, so the word stays valid.
        unsafe { &mut *core::ptr::from_mut(self.0.get_mut()).cast::<Trip>() }
    }

    pub fn into_inner(self) -> Trip {
        Self::decode(self.0.into_inner())
    }

    fn decode(bits: u64) -> Trip {
        // SAFETY: the word was written by `new` or `reset` from a `Trip`, then only ever had
        // open bits cleared, progress bits OR'd in, tickets or weight added within their
        // lanes, the slot OR'd in by `depart` after it cleared batching, or a whole `Trip`
        // swapped in. Every two-bit value is a sharing and a progress, the number lanes admit
        // anything, and departed and the slot are only ever set together.
        unsafe { Trip::from_bits_unchecked(bits) }
    }
}

impl From<Trip> for AtomicTrip {
    fn from(trip: Trip) -> AtomicTrip {
        AtomicTrip::new(trip)
    }
}

impl fmt::Debug for AtomicTrip {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Self::decode(self.0.load(Ordering::Relaxed)), f)
    }
}
