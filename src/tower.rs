//! [tower](https://docs.rs/tower) layers over a pool, with the `tower` feature.
//!
//! [`Admit`] takes a slot for each request before the service it wraps is called, and gives it
//! back as the response comes: what a concurrency limit does with a semaphore, in the pool's
//! order. A closure says what each request asks of the pool, so one limit sends a health check
//! ahead of a report, counts an upload for more than a ping, holds background work back while
//! the [floor](crate::Pool::raise_floor) is raised, and lets a migration fence everything else out.
//!
//! [`Share`] does the same and shares the call: requests that carry the same key at once take
//! one slot between them, the first calls the service, and the rest are handed its response.
//!
//! Neither is another way in. `Admit` is [`Pool::lease`](crate::Pool::lease) and `Share` is
//! [`Pool::enter`](crate::Pool::enter), so a request waits in the one order every lease, entry
//! and submission waits in, and a pool may stand behind a service and be used by hand at once.
//!
//! ```
//! use std::convert::Infallible;
//!
//! use gateline::{
//!     Policy,
//!     Pool,
//!     driver,
//!     profile::{
//!         Profile,
//!         Urgency,
//!     },
//!     tower::AdmitLayer,
//! };
//! use tower::{
//!     ServiceBuilder,
//!     ServiceExt,
//! };
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! // Eight requests at once, and room for 256 to wait their turn. The scheduler runs on a
//! // thread here; with the `tokio` feature, `driver::tokio::spawn` makes it a task.
//! let (pool, scheduler) = Pool::<(), ()>::new(8, 256, Policy::for_slots(8));
//! let scheduler = driver::spawn(pool.clone(), scheduler, |_| {
//!     unreachable!("a layer leases: nothing is dispatched")
//! });
//!
//! // A health check goes ahead of whatever else is waiting.
//! let admit = AdmitLayer::new(pool, |path: &&'static str| match *path {
//!     "/health" => Profile::read().with_urgency(Urgency::Critical),
//!     _ => Profile::read(),
//! });
//! let service = ServiceBuilder::new()
//!     .layer(admit)
//!     .service_fn(|path: &'static str| async move { Ok::<_, Infallible>(path.len()) });
//!
//! assert_eq!(service.oneshot("/health").await, Ok(7));
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! # });
//! ```
//!
//! ## What a request asks
//!
//! The closure is handed each request by reference and returns what the pool is told: a
//! [`Profile`], or a profile and a weight, or a [`Submission`], which names both and a key.
//! [`Admit`] reads no key: a lease shares nothing.
//!
//! ## Sharing a call
//!
//! [`Share`] is for work that is the same whoever asks: a lookup, a page to render. The
//! closure gives each request a key, with [`Submission::keyed`] or
//! [`keyed_by`](Submission::keyed_by), and requests that carry the same key at once are one
//! trip of the pool. The first to be admitted leads: it takes the slot and calls the service.
//! The rest wait, and are handed clones of its response out of the one cell the leader put it
//! in, so a response must be `Clone` and `Sync`. The pool's answers are those responses: a
//! `Pool<(), R>` stands behind a service that responds with `R`.
//!
//! ```
//! use std::convert::Infallible;
//!
//! use gateline::{
//!     Policy,
//!     Pool,
//!     Submission,
//!     driver,
//!     profile::Profile,
//!     tower::ShareLayer,
//! };
//! use tower::{
//!     ServiceBuilder,
//!     ServiceExt,
//! };
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! let (pool, scheduler) = Pool::<(), usize>::new(8, 256, Policy::for_slots(8));
//! let scheduler = driver::spawn(pool.clone(), scheduler, |_| {
//!     unreachable!("a layer enters: nothing is dispatched")
//! });
//!
//! // The same path, asked for at the same moment, is looked up once.
//! let share = ShareLayer::new(pool, |path: &&'static str| {
//!     Submission::from(Profile::read()).keyed_by(path)
//! });
//! let service = ServiceBuilder::new()
//!     .layer(share)
//!     .service_fn(|path: &'static str| async move { Ok::<_, Infallible>(path.len()) });
//!
//! let other = tokio::spawn(service.clone().oneshot("/users/7"));
//! assert_eq!(service.oneshot("/users/7").await, Ok(8));
//! assert_eq!(other.await.unwrap(), Ok(8));
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! # });
//! ```
//!
//! - A request may join a trip that has left, for as long after as the policy's
//!   [`ride_window`](crate::Policy::ride_window) says, a millisecond by default. Its response
//!   may be that much older than its asking.
//! - If the leader's call fails, the error is the leader's alone. The rest ask again, and one
//!   of them leads.
//! - If the leader's future is dropped under way, the policy's
//!   [`on_lost`](crate::Policy::on_lost) says what becomes of the trip. By default the next
//!   request aboard leads a read, on the slot the trip holds; a trip that changes state ends,
//!   and its requests ask again.
//! - A request with no key shares nothing. Neither does one whose profile does not
//!   [ride](crate::profile::Sharing::Rideable): a write runs once for each request, and work
//!   that batches is called for one request a trip, since a layer has one request to call the
//!   service with.
//!
//! ## Readiness
//!
//! A layer is ready when the service it wraps is. What a request asks is not known until it
//! is here, so the pool is asked in [`call`](tower_service::Service::call) and awaited by the
//! response's future; the service polled ready goes into that future, and a clone takes its
//! place, as tower's own filters do. So the service must be [`Clone`], and one that reserves
//! something as it is polled ready holds it while its request waits.
//!
//! ## What it costs
//!
//! [`Admit`] costs a lease, and one count on the pool's handle: a response's future owns a
//! clone of the handle, where a [`Lease`](crate::Lease) borrows it. With sixteen tasks on four
//! workers sharing one pool that count is the whole difference: 67 ns a request to 85 with a
//! slot for each task, where `tower::limit::ConcurrencyLimit` around the same service reads
//! 212, and 324 to 358 against 585 with four slots for the sixteen. [`Share`] costs an entry,
//! the same count, and a clone of the response for each request: with a key to each task, 108
//! ns to 123 with a slot for each, and 421 to 462 with four for the sixteen. Neither
//! allocates.

mod admit;
mod share;
#[cfg(all(test, not(loom)))]
mod share_tests;
#[cfg(all(test, not(loom)))]
mod tests;

use core::fmt;

pub use self::{
    admit::{
        Admit,
        AdmitFuture,
        AdmitLayer,
    },
    share::{
        Share,
        ShareFuture,
        ShareLayer,
    },
};
use crate::{
    Submission,
    profile::Profile,
};

/// Why a request behind [`Admit`] got no response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error<E> {
    /// The pool has no room for another request in flight:
    /// [`Error::Full`](crate::Error::Full), as a lease that has to wait is told. A request's place in the pool's table is its own until
    /// the scheduler has retired it, a pass after it is done, so a pool hard pressed can be
    /// full of requests that are over. Give it room for several times the requests expected
    /// at once, and take this as the moment to shed load, or to ask again.
    Full,
    /// The pool turned the request away: opportunistic work that found no room, or work the
    /// policy will not take.
    Refused,
    /// The service's own error.
    Service(E),
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Full => f.write_str("no room for another request in flight"),
            Error::Refused => f.write_str("turned away by the pool"),
            Error::Service(error) => error.fmt(f),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for Error<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Full | Error::Refused => None,
            Error::Service(error) => Some(error),
        }
    }
}

impl<E> From<crate::Error> for Error<E> {
    /// What the pool said of a request it gave no slot.
    fn from(error: crate::Error) -> Error<E> {
        match error {
            crate::Error::Full => Error::Full,
            crate::Error::Refused => Error::Refused,
        }
    }
}

impl From<Profile> for Submission<()> {
    /// `profile`, weighing one and keyed to nothing: what [`Pool::lease`](crate::Pool::lease) is told.
    fn from(profile: Profile) -> Submission<()> {
        Submission::new(profile, ())
    }
}

impl From<(Profile, u16)> for Submission<()> {
    /// `profile`, weighing `weight`: what
    /// [`Pool::lease_weighing`](crate::Pool::lease_weighing) is told.
    fn from((profile, weight): (Profile, u16)) -> Submission<()> {
        Submission::new(profile, ()).weighing(weight)
    }
}
