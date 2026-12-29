//! A request is a profile and an attachment. The [`Profile`] says how the work behaves; the rest
//! of the word says where the request sits, waiting for the pool or attached to a group, and
//! whether anyone still wants the response. Whether the scheduler has finished it is kept on the
//! [reader word](crate::readers) instead, so that finishing is one move on one word.
//!
//! ## The word
//!
//! ```text
//! bits    field     moves
//!  0..32  profile   priority rises (fetch_or); the rest is fixed; see profile
//! 32..40  history   0b1 cancelled; recorded once, never erased (fetch_or)
//! 40..48  role      0b001 in a group, 0b011 and gets its own response, 0b111 and leads it;
//!                   written once, with the group, by the attaching compare-and-swap, and
//!                   cleared with it, by one fetch_and, if the group is abandoned
//! 48..64  group     which group; written once, with the role, and cleared with it
//! ```
//!
//! Every field is set-once or set-only, except the attachment, which is set once and may be
//! cleared once, so a word changes at most eight times in its life: three priority bits can rise,
//! two sharing bits can fall, one event can be recorded, and the attachment can be written and
//! cleared. Any compare-and-swap loop on the word therefore retries at most eight times: it is
//! wait-free with a constant bound, not merely lock-free. That is the property a counter cannot
//! have, since counts go both ways, which is why the pool word, the [pool status](crate::status),
//! moves by `fetch_add` with an undo rather than by loops.
//!
//! State is not stored; it is read off the role and the [reader word](crate::readers)'s
//! finished bit, which the scheduler sets with one `fetch_or` as its last move on the request.
//! See [`Node::state`](crate::node::Node::state).
//!
//! ```text
//! role      finished    state
//! None      no          Queued     in the queue; the scheduler may attach or reject it
//! some      no          Scheduled  in a group; the scheduler finishes it as it retires the group
//! None      yes         Rejected   rejected before any group
//! some      yes         Done       the group is over
//! ```
//!
//! Cancellation is orthogonal to state: nobody wants the response. Recorded while waiting, the
//! scheduler rejects the request instead of attaching it; recorded once attached, the group runs
//! regardless and the response is dropped.
//!
//! Attaching is the one place two fields must be read together, so it is a compare-and-swap: the
//! scheduler loads the word, decides from the profile and history it saw, and swaps the attachment
//! in only if the word is still exactly that. Anything that moved it in between, a promotion, a
//! cancellation, another attachment, fails the swap and hands back the word to decide from again.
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
//! // A request's word, and the reader word beside it, as the slab holds them.
//! let node = Node::new();
//! let request = node.word();
//! let group = 7;
//!
//! // The scheduler found a group this request can follow.
//! let seen = request.load();
//! if node.state() == State::Queued
//!     && !seen.history().cancelled()
//!     && seen.profile().sharing().coalesces()
//! {
//!     match request.attach(seen, Role::Follower, group) {
//!         Ok(_) => { /* it follows */ }
//!         Err(now) => { /* something moved it; decide again from `now` */ }
//!     }
//! }
//! assert_eq!(node.state(), State::Scheduled);
//! assert_eq!(request.load().role(), Role::Follower);
//!
//! // The scheduler, when the group is over, finishes everyone on it: one `fetch_or` each, on
//! // the reader word. The request word does not move.
//! node.readers().finish();
//! assert_eq!(node.state(), State::Done);
//! assert_eq!(request.load(), seen.attached(Role::Follower, group));
//! ```

pub mod atomic;
pub mod history;
pub mod role;
pub mod state;

#[cfg(all(test, not(loom)))]
mod tests;

use core::hint::cold_path;

pub use atomic::AtomicRequest;
pub use history::History;
pub use role::Role;
pub use state::State;

use crate::profile::Profile;

/// A profile and an attachment: eight bytes, profile, history, role, group, in that order in
/// memory, so [`Request::to_bits`] is free and an [`AtomicRequest`] can hold one and move it in
/// place.
///
/// A request exists only if it sits somewhere or nowhere: a role of `None` goes with group zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct Request {
    /// How the work behaves. Priority only rises; the rest is fixed.
    profile: Profile,
    /// What has happened that cannot unhappen.
    history: History,
    /// How it sits in its group. Written once.
    role: Role,
    /// Which group. Written once, with the role.
    group: u16,
}

const _: () = {
    assert!(size_of::<Request>() == 8, "a request is one word");
    assert!(
        align_of::<Request>() == 2,
        "and no stricter than its widest field"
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
            group: 0,
        }
    }

    /// `None` if `role` is `None` but `group` is not zero.
    #[inline(always)]
    pub const fn try_new(
        profile: Profile,
        history: History,
        role: Role,
        group: u16,
    ) -> Option<Request> {
        if role.in_group() || group == 0 {
            Some(Request {
                profile,
                history,
                role,
                group,
            })
        } else {
            None
        }
    }

    /// Raise priority to `priority` if that is higher. Never lowers it.
    #[cfg(any(test, feature = "internals"))]
    pub const fn promoted(self, priority: crate::profile::Priority) -> Request {
        Request {
            profile: self.profile.promoted(priority),
            ..self
        }
    }

    /// Nobody wants the response any more.
    #[cfg(any(test, feature = "internals"))]
    pub const fn cancelled(self) -> Request {
        Request {
            history: self.history.record(History::Cancelled),
            ..self
        }
    }

    /// Attached to `group` as `role`.
    ///
    /// ## Panics
    ///
    /// Panics unless the request sits nowhere and `role` is in a group. In a `const` that panic
    /// is a build error:
    #[cfg_attr(feature = "internals", doc = "```compile_fail")]
    #[cfg_attr(not(feature = "internals"), doc = "```ignore")]
    /// use gateline::{profile::Profile, internals::{Request, Role}};
    /// let _ = const {
    ///     Request::new(Profile::read())
    ///         .attached(Role::Follower, 1)
    ///         .attached(Role::Leader, 2)
    /// };
    /// ```
    #[inline]
    pub const fn attached(self, role: Role, group: u16) -> Request {
        assert!(
            !self.role.in_group(),
            "only a request sitting nowhere can be attached"
        );
        assert!(role.in_group(), "an attachment is a role in a group");
        Request {
            role,
            group,
            ..self
        }
    }

    /// Off its group, sitting nowhere, as if never attached: a finish after this reads rejected,
    /// not done.
    #[cfg(any(test, feature = "internals"))]
    pub const fn detached(self) -> Request {
        Request {
            role: Role::None,
            group: 0,
            ..self
        }
    }
}

// Bits
impl Request {
    /// The request's bytes as one 64bit word. memory order: profile, history, role, group.
    #[inline(always)]
    pub const fn to_bits(self) -> u64 {
        let [p0, p1, p2, p3] = self.profile.to_bits().to_ne_bytes();
        let [t0, t1] = self.group.to_ne_bytes();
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
    /// with no role sits at group zero.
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
    /// qualifies, and so does one that has since had priority bits or the cancelled bit OR'd
    /// in, sharing bits cleared, the role and group cleared together, or a whole `Request`
    /// swapped in, which is all an [`AtomicRequest`] ever does to one.
    #[inline(always)]
    pub const unsafe fn from_bits_unchecked(bits: u64) -> Request {
        debug_assert!(Request::from_bits(bits).is_some());
        // SAFETY: `Request` is `repr(C)`, eight bytes with no padding, and the caller promises
        // every field holds a value its type admits.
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

    pub const fn group(&self) -> u16 {
        self.group
    }
}

/// A profile word, in the profile field of a request word.
const fn profile_field(word: u32) -> u64 {
    let [p0, p1, p2, p3] = word.to_ne_bytes();
    u64::from_ne_bytes([p0, p1, p2, p3, 0, 0, 0, 0])
}

/// The word with only this history recorded, to OR into a packed request.
const fn history_field(history: History) -> u64 {
    u64::from_ne_bytes([0, 0, 0, 0, history.discriminant(), 0, 0, 0])
}

/// The word with every role and group bit set, to clear from a packed request.
const fn attachment_field() -> u64 {
    u64::from_ne_bytes([0, 0, 0, 0, 0, u8::MAX, u8::MAX, u8::MAX])
}
