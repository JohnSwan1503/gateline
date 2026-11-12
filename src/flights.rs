//! The keys in flight on trips no scheduler formed.
//!
//! A caller that [enters](crate::Pool::enter) with room, and nothing waiting at its urgency or
//! above, takes its slot itself, as a lease does, and leads at once: a *direct* departure, with
//! no trip, no pass and no wake. That is only right while no trip is open for its key, since a
//! request that could share a trip must join it, not lead another. The scheduler's own table
//! of open trips is its alone, so what both sides need to know is kept here: one word for each
//! of a fixed number of slots, a key's slot picked by a hash of the key.
//!
//! ```text
//! bits    lane      moves
//!  0..16  leader    the request leading a direct departure for a key that hashes here, or
//!                   zero; set by its caller's compare-and-swap from a word of zero, cleared
//!                   by its caller's compare-and-swap back to zero as it ends alone, or by
//!                   the scheduler's fetch_and as it adopts it
//! 16..32  held      how many keys the scheduler holds open trips for that hash here;
//!                   fetch_add, fetch_sub, by the scheduler alone
//! ```
//!
//! A caller claims a slot only from zero: no direct departure there, and nothing of the
//! scheduler's. The scheduler, before it leads a trip for a key it has no trip open for, holds
//! the key's slot, one `fetch_add`, and the word that returns names the direct departure there
//! at that instant, if any. So for one key, either the caller's claim comes first and the
//! scheduler sees its leader, or the hold comes first and the claim fails: never a trip led by
//! each. Two keys that hash to one slot only cost the second its fast path.
//!
//! The same word says who ends a direct departure. Its caller ends it alone only by a
//! compare-and-swap of the word from its leader alone, with nothing held, back to zero: so
//! only if no hold has seen it. A hold that does see a leader has adopted its departure in
//! that one instruction: the caller's compare-and-swap fails from then on, whatever the
//! scheduler has done about it yet, and the caller hands the end to the scheduler. So the
//! scheduler must give a trip to every leader a hold of its shows it, wanted or not; and the
//! leader it reads is never stale, since the departure cannot have ended alone after the hold.

use crate::sync::{
    AtomicU32,
    Ordering,
};

/// The leader's bits.
const LEADER: u32 = 0xFFFF;
/// One key held by the scheduler.
const HELD: u32 = 1 << 16;
/// 2^64 over the golden ratio, as the scheduler's own table hashes.
const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;

/// A slot's word for each of a power of two of slots.
pub(crate) struct Flights {
    slots: Box<[AtomicU32]>,
    /// How far to shift a hash right to leave an index into `slots`.
    shift: u32,
}

impl Flights {
    /// Slots for a pool of `requests` requests: four times as many, rounded up to a power of
    /// two, so two keys in flight seldom share one.
    pub(crate) fn for_requests(requests: u16) -> Flights {
        let len = (4 * usize::from(requests)).next_power_of_two().max(4);
        Flights {
            slots: (0..len).map(|_| AtomicU32::new(0)).collect(),
            shift: u64::BITS - len.trailing_zeros(),
        }
    }

    #[inline]
    fn slot(&self, key: u64) -> &AtomicU32 {
        &self.slots[(key.wrapping_mul(GOLDEN) >> self.shift) as usize]
    }

    /// Claim `key`'s slot for a direct departure led by `leader`. One compare-and-swap, from a
    /// word of zero. `false` if a departure is there already, for this key or another, or the
    /// scheduler holds a key there.
    #[inline]
    pub(crate) fn claim(&self, key: u64, leader: u16) -> bool {
        self.slot(key)
            .compare_exchange(0, u32::from(leader), Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// The departure `leader` leads, which claimed `key`'s slot, is over, says its caller: the
    /// word goes back to zero, if it is still what the claim made it. One compare-and-swap.
    /// `true` if it was, and the departure has ended alone. `false` if a hold has seen it
    /// since: it is the scheduler's to end.
    #[inline]
    pub(crate) fn end(&self, key: u64, leader: u16) -> bool {
        self.slot(key)
            .compare_exchange(u32::from(leader), 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// The scheduler has given the departure in `key`'s slot a trip: its leader's bits go. One
    /// `fetch_and`.
    #[inline]
    pub(crate) fn leave(&self, key: u64) {
        self.slot(key).fetch_and(!LEADER, Ordering::AcqRel);
    }

    /// The scheduler holds `key`: it has, or is about to have, a trip open for it. One
    /// `fetch_add`. Returns the leader of the direct departure in the slot at that instant, or
    /// zero; and a leader it returns is adopted by that, and must be given a trip.
    #[inline]
    pub(crate) fn hold(&self, key: u64) -> u16 {
        (self.slot(key).fetch_add(HELD, Ordering::AcqRel) & LEADER) as u16
    }

    /// The scheduler holds `key` no longer. One `fetch_sub`.
    #[inline]
    pub(crate) fn unhold(&self, key: u64) {
        let prior = self.slot(key).fetch_sub(HELD, Ordering::AcqRel);
        debug_assert!(prior >= HELD, "let go of a key nobody held");
    }

    /// The word for `key`, for tests.
    #[cfg(test)]
    pub(crate) fn load(&self, key: u64) -> (u16, u16) {
        let word = self.slot(key).load(Ordering::Acquire);
        ((word & LEADER) as u16, (word >> 16) as u16)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn a_slot_is_claimed_from_nothing_and_held_by_count() {
        let flights = Flights::for_requests(8);
        assert!(flights.claim(7, 3));
        assert!(!flights.claim(7, 4), "one departure a slot");
        assert!(!flights.end(7, 4), "not its departure");
        assert!(flights.end(7, 3), "nobody saw it: it ends alone");
        assert!(flights.claim(7, 3));
        assert_eq!(flights.hold(7), 3, "the scheduler sees its leader");
        assert!(!flights.end(7, 3), "seen: the scheduler ends it");
        flights.leave(7);
        assert_eq!(flights.load(7), (0, 1));
        assert!(!flights.claim(7, 4), "held: the scheduler decides");
        assert_eq!(flights.hold(7), 0);
        flights.unhold(7);
        flights.unhold(7);
        assert!(!flights.end(7, 3), "adopted, however long ago");
        assert!(flights.claim(7, 4), "free again");
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::{
        sync::Arc,
        thread,
    };

    use super::*;

    /// A caller claims a key's slot and ends its departure while the scheduler holds the key.
    /// The scheduler sees the leader exactly when the departure does not end alone: never a
    /// departure both ended by its caller and joined, never one neither of them ends, and
    /// never a leader seen of a claim that failed.
    #[test]
    fn loom_a_departure_ends_alone_exactly_when_no_hold_saw_it() {
        loom::model(|| {
            let flights = Arc::new(Flights::for_requests(1));
            let caller = {
                let flights = Arc::clone(&flights);
                thread::spawn(move || flights.claim(7, 3).then(|| flights.end(7, 3)))
            };
            let seen = flights.hold(7);
            if seen != 0 {
                // Adopted: its bits go, as the scheduler gives it a trip.
                flights.leave(7);
            }
            match caller.join().unwrap() {
                // The hold came first, and the request queues behind it.
                None => assert_eq!(seen, 0, "saw a claim that failed"),
                Some(alone) => assert_eq!(alone, seen == 0, "alone {alone}, and saw {seen}"),
            }
            assert_eq!(flights.load(7), (0, 1), "the hold is all that is left");
        });
    }

    /// A departure ends while the scheduler holds its key and a second caller claims the slot:
    /// every leader the hold sees is one whose own end fails, the first's or the second's, and
    /// no claim stands beside a hold that did not see it.
    #[test]
    fn loom_every_leader_a_hold_sees_is_the_schedulers_to_end() {
        loom::model(|| {
            let flights = Arc::new(Flights::for_requests(1));
            assert!(flights.claim(7, 3));
            let first = {
                let flights = Arc::clone(&flights);
                thread::spawn(move || flights.end(7, 3))
            };
            let second = {
                let flights = Arc::clone(&flights);
                thread::spawn(move || flights.claim(7, 4).then(|| flights.end(7, 4)))
            };
            let seen = flights.hold(7);
            if seen != 0 {
                flights.leave(7);
            }
            let first = first.join().unwrap();
            let second = second.join().unwrap();
            assert_eq!(
                first,
                seen != 3,
                "the first ends alone unless the hold saw it"
            );
            match second {
                None => assert_ne!(seen, 4, "saw a claim that failed"),
                Some(alone) => assert_eq!(alone, seen != 4, "the second likewise"),
            }
            assert_eq!(flights.load(7), (0, 1));
        });
    }
}
