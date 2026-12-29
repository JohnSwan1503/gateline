//! Why the pool gave a caller nothing.

use core::fmt;

/// Why the pool gave a caller nothing: what an acquire resolves to in place of a slot
/// ([`Pool::acquire`]), and shared work in place of its response ([`Pool::share`]).
///
/// More reasons may be added without a breaking release, so a `match` on this needs a wildcard
/// arm.
///
/// [`Pool::acquire`]: crate::Pool::acquire
/// [`Pool::share`]: crate::Pool::share
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// No slot was free, and the pool had no room for another request to wait for one: the moment
    /// to shed load, or to ask again later. [`Builder::max_requests`](crate::Builder::max_requests)
    /// sets the room.
    Full,
    /// The pool will not give this work a slot: best-effort work that found none free,
    /// which never waits; work the policy does not take
    /// ([`Policy::accepts`](crate::Policy::accepts)); or work below a floor that sheds
    /// ([`Pool::shed_below`]).
    ///
    /// [`Pool::shed_below`]: crate::Pool::shed_below
    Rejected,
    /// The pool is closed: its [`Scheduler`] has gone, stopped with its driver or dropped,
    /// and a pool gives nothing out without one. Said to whoever was waiting as it went,
    /// and to whoever asks after, whether or not a slot is free. A closed pool stays closed.
    ///
    /// [`Scheduler`]: crate::Scheduler
    Closed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Error::Full => "no slot free, and no room to wait for one",
            Error::Rejected => "rejected by the pool",
            Error::Closed => "the pool is closed: its scheduler was stopped or dropped",
        })
    }
}

impl std::error::Error for Error {}

/// Why [`Pool::try_acquire`] or [`Pool::try_acquire_owned`] did not immediately return a slot.
///
/// More reasons may be added without a breaking release, so a `match` on this needs a wildcard
/// arm.
///
/// [`Pool::try_acquire`]: crate::Pool::try_acquire
/// [`Pool::try_acquire_owned`]: crate::Pool::try_acquire_owned
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TryAcquireError {
    /// No slot could be taken immediately on the fast path: the pool is at its slot or weight
    /// limit for this priority, waiters are queued at or above this priority, a non-shedding
    /// floor is raised, an exclusive drain is active, or the profile requires the scheduler
    /// (such as [`Access::Exclusive`] or a drain bypass). Retry later or use [`Pool::acquire`].
    ///
    /// [`Access::Exclusive`]: crate::profile::Access::Exclusive
    /// [`Pool::acquire`]: crate::Pool::acquire
    Busy,
    /// Refused by the pool: the priority is below a shedding floor ([`Pool::shed_below`]) or
    /// [`Policy::accepts`] returns `false`.
    ///
    /// [`Policy::accepts`]: crate::Policy::accepts
    /// [`Pool::shed_below`]: crate::Pool::shed_below
    Rejected,
    /// The pool is closed, since its [`Scheduler`] has gone: [`Error::Closed`]. No slot is
    /// taken from a closed pool, free or not.
    ///
    /// [`Scheduler`]: crate::Scheduler
    Closed,
}

impl fmt::Display for TryAcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TryAcquireError::Busy => "no slot available immediately",
            TryAcquireError::Rejected => "rejected by the pool",
            TryAcquireError::Closed => "the pool is closed: its scheduler was stopped or dropped",
        })
    }
}

impl core::error::Error for TryAcquireError {}
