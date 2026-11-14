//! A trip is what takes a slot: a leader's work and whoever shares it. The leader's
//! [`Profile`](crate::profile::Profile) says what the work is; the trip word says who may
//! still join, how far along it is, how many are aboard and how heavy they are, and which
//! slot it holds.
//!
//! A request that joins no open trip leads a fresh one, so every seated request is on exactly
//! one trip and a solo request is a trip of one. Trips live in an [`Arena`](crate::arena::Arena),
//! indexed by the `u16` in the request word's trip lane, with zero reserved to mean none.
//!
//! ## The word
//!
//! ```text
//! bits    lane      moves
//!  0..8   open      who may still join, a Sharing; narrows only (fetch_and). Batching ends
//!                   at departure, riding when the policy's window does
//!  8..16  progress  0b01 departed, 0b10 over; each recorded once (fetch_or). And 0b100
//!                   beside them, which no `Trip` carries: somebody boarded after the trip
//!                   left, whom its runner was not sent with; see `AtomicTrip::board_late`
//! 16..32  tickets   one per member, the leader's first; fetch_add by joiners
//! 32..48  weight    what the leader and the batch weigh; fetch_add by joiners. A rider
//!                   adds none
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
//! assert_eq!(trip.join(Grant::Ride, cap, 0, u16::MAX), Ok(1));
//! assert_eq!(trip.join(Grant::Batch, cap, 3, u16::MAX), Ok(2));
//! assert!(
//!     trip.join(Grant::Batch, cap, 3, 7).is_err(),
//!     "it would weigh more than this joiner will share"
//! );
//!
//! // The scheduler took slot 7 and sends it off. Batching ends here; riding may go on.
//! let before = trip.depart(7);
//! assert_eq!(before.cohort(cap), 3);
//! assert_eq!(trip.progress(), Progress::Underway);
//! assert!(
//!     trip.join(Grant::Batch, cap, 1, u16::MAX).is_err(),
//!     "a batch never joins one in flight"
//! );
//! assert_eq!(
//!     trip.join(Grant::Ride, cap, 0, u16::MAX),
//!     Ok(3),
//!     "a rider may, within the window"
//! );
//!
//! // The window closed.
//! trip.narrow(Grant::Ride);
//! assert!(trip.join(Grant::Ride, cap, 0, u16::MAX).is_err());
//!
//! // The trip is over, and the weight it took its slot with is the weight to give back.
//! assert_eq!(trip.finish().weight(), 5);
//! assert_eq!(trip.progress(), Progress::Done);
//! ```

pub mod progress;

#[cfg(test)]
mod tests;

use core::{
    fmt,
    hint::cold_path,
};

pub use progress::Progress;

use crate::{
    profile::{
        Grant,
        Sharing,
    },
    sync::{
        AtomicU64,
        Ordering,
    },
};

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
    /// What the leader and the members batched with it weigh. Settled at departure.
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
    #[cfg(any(test, feature = "internals"))]
    pub const fn narrowed(self, grant: Grant) -> Trip {
        Trip {
            open: self.open.without(grant),
            ..self
        }
    }

    /// The same trip, open to no one.
    #[cfg(any(test, feature = "internals"))]
    pub const fn closed(self) -> Trip {
        self.narrowed(Grant::Both)
    }

    /// One more ticket handed out.
    #[cfg(any(test, feature = "internals"))]
    pub const fn ticketed(self) -> Trip {
        Trip {
            tickets: self.tickets + 1,
            ..self
        }
    }

    /// `weight` more aboard.
    #[cfg(any(test, feature = "internals"))]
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
    #[cfg(any(test, feature = "internals"))]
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
    #[cfg(any(test, feature = "internals"))]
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

    /// What the members weigh together: what the trip takes its slot with, and gives back.
    pub const fn weight(&self) -> u16 {
        self.weight
    }

    #[cfg(any(test, feature = "internals"))]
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

    /// Would the trip weigh at most `most` with `weight` more aboard? What keeps a batch
    /// under its members' weight cap, and the weight within its lane.
    #[inline(always)]
    pub const fn bears(&self, weight: u16, most: u16) -> bool {
        self.weight as u32 + weight as u32 <= most as u32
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

/// Somebody boarded after the trip left: a bit beside the progress lane's two, which no
/// [`Trip`] carries and every [`AtomicTrip`] read takes off. Whoever ends the trip reads it in
/// the word its end returns ([`AtomicTrip::end`]), and whoever sets it reads there whether
/// the trip had ended ([`AtomicTrip::board_late`]): each moves the word once, so of an end
/// and a boarding at the same instant one sees the other.
const LATE: u64 = u64::from_ne_bytes([0, 0b100, 0, 0, 0, 0, 0, 0]);

/// The word with only `slot` in the slot lane, to OR into a packed trip.
const fn slot_lane(slot: u16) -> u64 {
    let [s0, s1] = slot.to_ne_bytes();
    u64::from_ne_bytes([0, 0, 0, 0, 0, 0, s0, s1])
}

/// A trip that can change while others read it. Every lane moves by one instruction, and
/// every word ever stored is a valid trip.
///
/// [`join`] is one `fetch_add` of a ticket and the joiner's weight. [`narrow`] and [`close`]
/// are one `fetch_and` on the open lane. [`depart`] is a narrowing then a record; [`finish`]
/// is a record. Each returns the trip as it was, so the caller sees the cohort and weight at
/// that moment. Tickets must stay within their lane, which is the caller's cap to keep; the
/// weight does, since a joiner the trip cannot bear is turned away.
///
/// [`join`]: AtomicTrip::join
/// [`narrow`]: AtomicTrip::narrow
/// [`close`]: AtomicTrip::close
/// [`depart`]: AtomicTrip::depart
/// [`finish`]: AtomicTrip::finish
pub struct AtomicTrip(AtomicU64);

impl AtomicTrip {
    #[cfg(not(loom))]
    pub const fn new(trip: Trip) -> AtomicTrip {
        AtomicTrip(AtomicU64::new(trip.to_bits()))
    }

    /// Under loom, whose atomics are made at run time.
    #[cfg(loom)]
    pub fn new(trip: Trip) -> AtomicTrip {
        AtomicTrip(AtomicU64::new(trip.to_bits()))
    }

    #[inline]
    pub fn load(&self) -> Trip {
        Self::decode(self.0.load(Ordering::Acquire))
    }

    #[cfg(any(test, feature = "internals"))]
    pub fn open(&self) -> Sharing {
        self.load().open()
    }

    #[cfg(any(test, feature = "internals"))]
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
    /// if the trip admits one, see [`Trip::admits`], and would weigh at most `most` with it
    /// aboard, see [`Trip::bears`].
    ///
    /// One load to turn away what cannot join, then one `fetch_add` of the ticket and the
    /// weight together, whose returned word is the ticket. `Ok` carries a good ticket's number.
    /// `Err` carries the word that turned the joiner away, and the ticket, if one was taken,
    /// is void: it stays, and its weight is taken back, one `fetch_sub`. The member who fills
    /// the trip closes it, as does a void ticket past the cap, so a flood stops at the load.
    ///
    /// The weight is asked of the load alone. The scheduler is the one joiner there is, and a
    /// runner that closes or finishes a trip under a join moves no weight, so what the load
    /// bears the add bears.
    #[inline]
    pub fn join(&self, kind: Grant, cap: u16, weight: u16, most: u16) -> Result<u16, Trip> {
        debug_assert!(
            matches!(kind, Grant::Ride | Grant::Batch),
            "one kind at a time"
        );
        let seen = self.load();
        if !(seen.admits(kind, cap) && seen.bears(weight, most)) {
            return Err(seen);
        }
        let joiner = tickets_lane(1) | weight_lane(weight);
        let prior = Self::decode(self.0.fetch_add(joiner, Ordering::AcqRel));
        debug_assert!(prior.bears(weight, most), "one joiner at a time");
        if !prior.admits(kind, cap) {
            if weight != 0 {
                self.0.fetch_sub(weight_lane(weight), Ordering::AcqRel);
            }
            if prior.tickets() >= cap {
                self.close();
            }
            return Err(prior);
        }
        if prior.tickets() >= cap - 1 {
            // Admitted, so `cap` is at least one: this member filled the trip.
            self.close();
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
        self.end().0
    }

    /// Over, as [`finish`](AtomicTrip::finish) is, the same one `fetch_or`; and whether
    /// somebody had boarded after it left ([`board_late`](AtomicTrip::board_late)), whom
    /// whoever ends the trip was not sent with and owes the scheduler word of.
    #[inline]
    pub fn end(&self) -> (Trip, bool) {
        let prior = self
            .0
            .fetch_or(progress_lane(Progress::Abandoned), Ordering::AcqRel);
        (Self::decode(prior), prior & LATE != 0)
    }

    /// Somebody boards a trip that has left, by the scheduler's hand. One `fetch_or`, which
    /// returns the trip as it was. If it was not over, whoever ends it reads of the boarder
    /// in the word its [`end`](AtomicTrip::end) returns. If it was, nobody will: the boarder
    /// is the scheduler's to see to.
    #[inline]
    pub fn board_late(&self) -> Trip {
        Self::decode(self.0.fetch_or(LATE, Ordering::AcqRel))
    }
}

// Whole word
impl AtomicTrip {
    fn decode(bits: u64) -> Trip {
        // SAFETY: the word was written by `new` or `reset` from a `Trip`, then only ever had
        // open bits cleared, progress bits OR'd in, tickets or weight added within their
        // lanes, the slot OR'd in by `depart` after it cleared batching, or a whole `Trip`
        // swapped in, or the bit for a late boarder OR'd in, which is taken off here. Every
        // two-bit value is a sharing and a progress, the number lanes admit anything, and
        // departed and the slot are only ever set together.
        unsafe { Trip::from_bits_unchecked(bits & !LATE) }
    }
}

impl fmt::Debug for AtomicTrip {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Self::decode(self.0.load(Ordering::Relaxed)), f)
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::{
        sync::{
            Arc,
            atomic::AtomicU64 as Cell,
        },
        thread,
    };

    use super::*;

    /// The scheduler seats a rider on a trip that has left, by name, as its runner ends the
    /// trip having finished whom it was sent with. One of the two sees the other: the
    /// runner reads of the rider in the word its end returns, and rings for the scheduler
    /// to finish it; or the scheduler reads that the trip is over in the word its boarding
    /// returns, and finishes the rider there and then, with the answer the runner put
    /// before the end there to read. Never neither, which strands the rider, and never
    /// both, which finishes it twice.
    #[test]
    fn loom_a_rider_that_boards_as_its_trip_ends_is_seen_by_one_side() {
        loom::model(|| {
            let trip = Arc::new(AtomicTrip::new(Trip::new(Sharing::Singular, 1)));
            trip.depart(3);
            let answer = Arc::new(Cell::new(0));
            let runner = {
                let (trip, answer) = (Arc::clone(&trip), Arc::clone(&answer));
                thread::spawn(move || {
                    answer.store(7, Ordering::Relaxed);
                    trip.close();
                    let (prior, late) = trip.end();
                    assert!(!prior.progress().over(), "ended once");
                    late
                })
            };
            let over = trip.board_late().progress().over();
            if over {
                assert_eq!(
                    answer.load(Ordering::Relaxed),
                    7,
                    "the answer is there to read"
                );
            }
            let rang = runner.join().unwrap();
            assert!(over != rang, "seen by one side: over {over}, rang {rang}");
            assert_eq!(trip.load().progress(), Progress::Done);
        });
    }
}
