use core::{
    fmt,
    sync::atomic::{
        AtomicU64,
        Ordering,
    },
};

use crate::{
    profile::{
        Grant,
        Urgency,
        sharing_bits,
        urgency_bits,
    },
    request::{
        History,
        Request,
        Role,
        history_lane,
        profile_lane,
        seat_lane,
    },
};

/// ## Atomic Request
///
/// A request that can change while others read it. Every lane moves by one instruction, and
/// every word ever stored is a valid request.
///
/// The profile lane moves as an [`AtomicProfile`](crate::profile::AtomicProfile) does:
/// [`promote`] and [`narrow`] are one `fetch_or` and one `fetch_and`. The history lane only
/// records: [`cancel`] is one `fetch_or`. The seat is written once, by [`seat`], which is one
/// compare-and-swap against the word the scheduler decided from, and cleared at most once,
/// by [`unseat`], which is one `fetch_and`. All of these commute or fail cleanly, and because
/// every lane moves a bounded number of times a loop over the word retries a bounded number
/// of times. Finishing is not a move of this word: it is one `fetch_or` on the
/// [reader word](crate::readers).
///
/// [`promote`]: AtomicRequest::promote
/// [`narrow`]: AtomicRequest::narrow
/// [`cancel`]: AtomicRequest::cancel
/// [`seat`]: AtomicRequest::seat
/// [`unseat`]: AtomicRequest::unseat
pub struct AtomicRequest(AtomicU64);

impl AtomicRequest {
    pub const fn new(request: Request) -> AtomicRequest {
        AtomicRequest(AtomicU64::new(request.to_bits()))
    }

    #[inline]
    pub fn load(&self) -> Request {
        Self::decode(self.0.load(Ordering::Acquire))
    }

    /// Start over as `request`. For the arena's claimer only, before the index is published:
    /// nothing else may be looking. One store.
    #[inline]
    pub fn reset(&self, request: Request) {
        self.0.store(request.to_bits(), Ordering::Release);
    }
}

// Profile lane
impl AtomicRequest {
    /// Raise urgency to at least `urgency`. One `fetch_or`; never lowers. Returns the request
    /// as it was.
    #[inline]
    pub fn promote(&self, urgency: Urgency) -> Request {
        Self::decode(
            self.0
                .fetch_or(profile_lane(urgency_bits(urgency)), Ordering::AcqRel),
        )
    }

    /// Give up these ways of sharing from now on. One `fetch_and`; never widens. Returns the
    /// request as it was.
    #[inline]
    pub fn narrow(&self, grant: Grant) -> Request {
        Self::decode(
            self.0
                .fetch_and(!profile_lane(sharing_bits(grant)), Ordering::AcqRel),
        )
    }

    /// Share nothing from now on. One `fetch_and`.
    pub fn solo(&self) -> Request {
        self.narrow(Grant::Both)
    }
}

// History lane
impl AtomicRequest {
    /// Nobody wants the answer any more. One `fetch_or`.
    ///
    /// Returns the request as it was: with no seat, the scheduler will refuse it, if it has
    /// not already; with one, the trip runs regardless.
    #[inline]
    pub fn cancel(&self) -> Request {
        Self::decode(
            self.0
                .fetch_or(history_lane(History::Cancelled), Ordering::AcqRel),
        )
    }
}

// Seat lane
impl AtomicRequest {
    /// Seat the request on `trip` as `role`, if it is still exactly `waiting`. One
    /// compare-and-swap.
    ///
    /// `waiting` is the word the decision was made from. `Ok` carries it; `Err` carries what
    /// was found instead, to decide from again. Whatever moved it in between, a promotion, a
    /// narrowing, a cancellation or another seat, is in that word.
    ///
    /// ## Panics
    ///
    /// Panics unless `waiting` is waiting and `role` is on a trip; see [`Request::seated`].
    #[inline]
    pub fn seat(&self, waiting: Request, role: Role, trip: u16) -> Result<Request, Request> {
        self.compare_exchange(waiting, waiting.seated(role, trip))
    }

    /// Take the request off its trip. One `fetch_and` that clears the role and the trip
    /// together. Returns the request as it was.
    ///
    /// For the scheduler, when a trip is abandoned before it departs: the request sits
    /// nowhere again, and the finish that follows reads as a refusal rather than as done.
    /// Nothing else moves the seat lane, so this commutes with every other operation.
    #[inline]
    pub fn unseat(&self) -> Request {
        Self::decode(self.0.fetch_and(!seat_lane(), Ordering::AcqRel))
    }
}

// Whole word
impl AtomicRequest {
    /// Store `new` if the request is still `current`. One compare-and-swap.
    #[inline]
    pub fn compare_exchange(&self, current: Request, new: Request) -> Result<Request, Request> {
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

    /// [`compare_exchange`](AtomicRequest::compare_exchange) that may also fail spuriously,
    /// for loops that retry anyway.
    pub fn compare_exchange_weak(
        &self,
        current: Request,
        new: Request,
    ) -> Result<Request, Request> {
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

    /// Replace the request with `f` of it, retrying until the swap sticks. `f` returning
    /// `None` stops with `Err` of the request it declined. Bounded, since every lane is
    /// monotone, but reach for the lane operations first.
    pub fn try_update<F>(&self, mut f: F) -> Result<Request, Request>
    where
        F: FnMut(Request) -> Option<Request>,
    {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |bits| {
                f(Self::decode(bits)).map(Request::to_bits)
            })
            .map(Self::decode)
            .map_err(Self::decode)
    }

    /// The request itself, for when nobody else can be looking.
    pub fn get_mut(&mut self) -> &mut Request {
        // SAFETY: the word is a valid request (see `decode`); `Request` is eight bytes with
        // alignment two, so a `u64`'s address suits it; and through `&mut Request` only a
        // `Request` can be written, so the word stays valid.
        unsafe { &mut *core::ptr::from_mut(self.0.get_mut()).cast::<Request>() }
    }

    pub fn into_inner(self) -> Request {
        Self::decode(self.0.into_inner())
    }

    fn decode(bits: u64) -> Request {
        // SAFETY: the word was written by `new` or `reset` from a `Request`, then only ever had
        // urgency bits or the cancelled bit OR'd in, sharing bits cleared, the role and trip
        // cleared together, or a whole `Request` swapped in. The profile lane stays a profile
        // for the reasons `AtomicProfile` gives, the history lane is closed under OR, and the
        // seat is only ever swapped in whole or cleared whole, and no role with trip zero is a
        // request.
        unsafe { Request::from_bits_unchecked(bits) }
    }
}

impl From<Request> for AtomicRequest {
    fn from(request: Request) -> AtomicRequest {
        AtomicRequest::new(request)
    }
}

impl fmt::Debug for AtomicRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Self::decode(self.0.load(Ordering::Relaxed)), f)
    }
}
