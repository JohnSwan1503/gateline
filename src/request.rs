//! A request is a profile and a seat. The [`Profile`] says how the work behaves; the rest of
//! the word says where the request sits, waiting for the pool or seated on a trip, and whether
//! anyone still wants the answer. Whether the scheduler has finished it is kept on the
//! [reader word](crate::readers) instead, so that finishing is one move on one word.
//!
//! ## The word
//!
//! ```text
//! bits    lane      moves
//!  0..32  profile   urgency rises (fetch_or), sharing narrows (fetch_and); see profile
//! 32..40  history   0b1 cancelled; recorded once, never erased (fetch_or)
//! 40..48  role      0b001 on a trip, 0b011 and gets its own answer, 0b111 and leads it;
//!                   written once, with the trip, by the seating compare-and-swap, and
//!                   cleared with it, by one fetch_and, if the trip is abandoned
//! 48..64  trip      which trip; written once, with the role, and cleared with it
//! ```
//!
//! Every lane is set-once or set-only, except the seat, which is set once and may be cleared
//! once, so a word changes at most eight times in its life: three urgency bits can rise, two
//! sharing bits can fall, one event can be recorded, and the seat can be written and
//! cleared. Any compare-and-swap loop on the word therefore retries at most eight times: it is
//! wait-free with a constant bound, not merely lock-free. That is the property a counter cannot
//! have, since counts go both ways, which is why the pool word will use `fetch_add` with undo
//! rather than loops.
//!
//! State is not stored; it is read off the role and the [reader word](crate::readers)'s
//! finished bit, which the scheduler sets with one `fetch_or` as its last move on the request.
//! See [`Node::state`](crate::node::Node::state).
//!
//! ```text
//! role      finished    state
//! None      no          Waiting    in the queue; the scheduler may seat or refuse it
//! some      no          Seated     on a trip; the leader will finish it
//! None      yes         Refused    turned away before any trip
//! some      yes         Done       the trip is over
//! ```
//!
//! Cancellation is orthogonal to state: nobody wants the answer. Recorded while waiting, the
//! scheduler refuses the request instead of seating it; recorded once seated, the trip runs
//! regardless and the answer is dropped.
//!
//! Seating is the one place two lanes must be read together, so it is a compare-and-swap: the
//! scheduler loads the word, decides from the profile and history it saw, and swaps the seat in
//! only if the word is still exactly that. Anything that moved it in between, a promotion, a
//! narrowing, a cancellation, another seat, fails the swap and hands back the word to decide
//! from again.
#![cfg_attr(feature = "internals", doc = "```")]
#![cfg_attr(not(feature = "internals"), doc = "```ignore")]
//! use gateline::{
//!     State,
//!     internals::{
//!         Node,
//!         Role,
//!     },
//! };
//!
//! // A request's word, and the reader word beside it, as the arena holds them.
//! let node = Node::new();
//! let request = node.word();
//! let trip = 7;
//!
//! // The scheduler found a trip this request can ride.
//! let seen = request.load();
//! if node.state() == State::Waiting
//!     && !seen.history().cancelled()
//!     && seen.profile().needs().ride()
//! {
//!     match request.seat(seen, Role::Rider, trip) {
//!         Ok(_) => { /* it rides */ }
//!         Err(now) => { /* something moved it; decide again from `now` */ }
//!     }
//! }
//! assert_eq!(node.state(), State::Seated);
//! assert_eq!(request.load().role(), Role::Rider);
//!
//! // The leader, when the trip is over, finishes everyone on it: one `fetch_or` each, on the
//! // reader word. The request word does not move.
//! node.readers().finish();
//! assert_eq!(node.state(), State::Done);
//! assert_eq!(request.load(), seen.seated(Role::Rider, trip));
//! ```

pub mod atomic;
pub mod history;
pub mod role;
pub mod state;

#[cfg(test)]
mod tests;

use core::hint::cold_path;

pub use atomic::AtomicRequest;
pub use history::History;
pub use role::Role;
pub use state::State;

use crate::profile::{
    Grant,
    Profile,
    Urgency,
};

/// ## Request
///
/// A profile and a seat: eight bytes, profile, history, role, trip, in that order in memory, so
/// [`Request::to_bits`] is free and an [`AtomicRequest`] can hold one and move it in place.
///
/// A request exists only if it sits somewhere or nowhere: a role of `None` goes with trip zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct Request {
    /// How the work behaves. Urgency only rises; sharing only narrows.
    profile: Profile,
    /// What has happened that cannot unhappen.
    history: History,
    /// How it sits on its trip. Written once.
    role: Role,
    /// Which trip. Written once, with the role.
    trip: u16,
}

const _: () = {
    assert!(size_of::<Request>() == 8, "a request is one word");
    assert!(
        align_of::<Request>() == 2,
        "and no stricter than its widest lane"
    );
};

// Constructors
impl Request {
    /// A request that is waiting, sitting nowhere, wanted.
    pub const fn new(profile: Profile) -> Request {
        Request {
            profile,
            history: History::Empty,
            role: Role::None,
            trip: 0,
        }
    }

    /// `None` if `role` is `None` but `trip` is not zero.
    #[inline(always)]
    pub const fn try_new(
        profile: Profile,
        history: History,
        role: Role,
        trip: u16,
    ) -> Option<Request> {
        if role.on_trip() || trip == 0 {
            Some(Request {
                profile,
                history,
                role,
                trip,
            })
        } else {
            None
        }
    }

    /// Raise urgency to `urgency` if that is higher. Never lowers it.
    pub const fn promoted(self, urgency: Urgency) -> Request {
        Request {
            profile: self.profile.promoted(urgency),
            ..self
        }
    }

    /// The same work, giving up these ways of sharing.
    pub const fn narrowed(self, grant: Grant) -> Request {
        Request {
            profile: self.profile.narrowed(grant),
            ..self
        }
    }

    /// The same work, sharing nothing.
    pub const fn solo(self) -> Request {
        self.narrowed(Grant::Both)
    }

    /// Nobody wants the answer any more.
    pub const fn cancelled(self) -> Request {
        Request {
            history: self.history.record(History::Cancelled),
            ..self
        }
    }

    /// Seated on `trip` as `role`.
    ///
    /// ## Panics
    ///
    /// Panics unless the request sits nowhere and `role` is on a trip. In a `const` that panic
    /// is a build error:
    #[cfg_attr(feature = "internals", doc = "```compile_fail")]
    #[cfg_attr(not(feature = "internals"), doc = "```ignore")]
    /// use gateline::{profile::Profile, internals::{Request, Role}};
    /// let _ = const { Request::new(Profile::read()).seated(Role::Rider, 1).seated(Role::Leader, 2) };
    /// ```
    #[inline]
    pub const fn seated(self, role: Role, trip: u16) -> Request {
        assert!(
            !self.role.on_trip(),
            "only a request sitting nowhere can be seated"
        );
        assert!(role.on_trip(), "a seat is a role on a trip");
        Request { role, trip, ..self }
    }

    /// Off its trip, sitting nowhere, as if never seated: a finish after this reads refused,
    /// not done.
    pub const fn unseated(self) -> Request {
        Request {
            role: Role::None,
            trip: 0,
            ..self
        }
    }
}

// Bits
impl Request {
    /// The request's bytes as one 64bit word. memory order: profile, history, role, trip.
    #[inline(always)]
    pub const fn to_bits(self) -> u64 {
        let [p0, p1, p2, p3] = self.profile.to_bits().to_ne_bytes();
        let [t0, t1] = self.trip.to_ne_bytes();
        u64::from_ne_bytes([
            p0,
            p1,
            p2,
            p3,
            self.history.discriminant(),
            self.role.discriminant(),
            t0,
            t1,
        ])
    }

    /// `None` unless the profile decodes, the history and role name variants, and a request
    /// with no role sits at trip zero.
    #[inline(always)]
    pub const fn from_bits(bits: u64) -> Option<Request> {
        let [p0, p1, p2, p3, history, role, t0, t1] = bits.to_ne_bytes();
        if let Some(profile) = Profile::from_bits(u32::from_ne_bytes([p0, p1, p2, p3]))
            && let Some(history) = History::try_from_discriminant(history)
            && let Some(role) = Role::try_from_discriminant(role)
            && let Some(request) =
                Request::try_new(profile, history, role, u16::from_ne_bytes([t0, t1]))
        {
            Some(request)
        } else {
            cold_path();
            None
        }
    }

    /// Reinterpret a word as a request. Free.
    ///
    /// ## Safety
    ///
    /// `bits` must decode under [`Request::from_bits`]. A word from [`Request::to_bits`]
    /// qualifies, and so does one that has since had urgency bits or the cancelled bit OR'd
    /// in, sharing bits cleared, the role and trip cleared together, or a whole `Request`
    /// swapped in, which is all an [`AtomicRequest`] ever does to one.
    #[inline(always)]
    pub const unsafe fn from_bits_unchecked(bits: u64) -> Request {
        debug_assert!(Request::from_bits(bits).is_some());
        // SAFETY: `Request` is `repr(C)`, eight bytes with no padding, and the caller promises
        // every lane holds a value its type admits.
        unsafe { core::mem::transmute(bits) }
    }
}

// Getters
impl Request {
    pub const fn profile(&self) -> Profile {
        self.profile
    }

    pub const fn history(&self) -> History {
        self.history
    }

    pub const fn role(&self) -> Role {
        self.role
    }

    pub const fn trip(&self) -> u16 {
        self.trip
    }
}

/// A profile word, in the profile lane of a request word.
const fn profile_lane(word: u32) -> u64 {
    let [p0, p1, p2, p3] = word.to_ne_bytes();
    u64::from_ne_bytes([p0, p1, p2, p3, 0, 0, 0, 0])
}

/// The word with only this history recorded, to OR into a packed request.
const fn history_lane(history: History) -> u64 {
    u64::from_ne_bytes([0, 0, 0, 0, history.discriminant(), 0, 0, 0])
}

/// The word with every role and trip bit set, to clear from a packed request.
const fn seat_lane() -> u64 {
    u64::from_ne_bytes([0, 0, 0, 0, 0, u8::MAX, u8::MAX, u8::MAX])
}
