//! [tower](https://docs.rs/tower) layers over a pool, with the `tower` feature.
//!
//! [`Admit`] takes a slot for each request before the service it wraps is called, and gives it
//! back as the response comes: what a concurrency limit does with a semaphore, in the pool's
//! order. A closure says what each request asks of the pool, so one limit sends a health check
//! ahead of a report, counts an upload for more than a ping, holds background work back while
//! the [floor](crate::Pool::raise_floor) is raised, and lets a migration keep everything else out.
//!
//! [`Share`] does the same and shares the call: requests that carry the same key at once take
//! one slot between them, the first calls the service, and the rest are handed its response.
//!
//! Neither is another way in. `Admit` is [`Pool::acquire`](crate::Pool::acquire) and `Share` is
//! [`Pool::enter`](crate::Pool::enter), so a request waits in the one order every acquire, entry
//! and submission waits in, and a pool may stand behind a service and be used by hand at once.
//!
//! ```
//! use std::convert::Infallible;
//!
//! use gateline::{
//!     Pool,
//!     profile::{
//!         Priority,
//!         Profile,
//!     },
//!     tower::AdmitLayer,
//! };
//! use tower::{
//!     ServiceBuilder,
//!     ServiceExt,
//! };
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! // Eight requests at once. The scheduler runs on a thread here; with the `tokio` feature,
//! // `spawn_tokio` makes it a task. A layer acquires, so the pool needs no runner.
//! let (pool, scheduler) = Pool::<(), ()>::builder(8).spawn();
//!
//! // A health check goes ahead of whatever else is waiting.
//! let admit = AdmitLayer::new(pool, |path: &&'static str| match *path {
//!     "/health" => Profile::read().with_priority(Priority::Critical),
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
//! [`Profile`](crate::profile::Profile), or a profile and a weight, or a
//! [`Submission`](crate::Submission), which names both and a key. [`Admit`] reads no key: an
//! acquire shares nothing.
//!
//! ## Sharing a call
//!
//! [`Share`] is for work that is the same whoever asks: a lookup, a page to render. The closure
//! gives each request a key, with [`Submission::with_key`](crate::Submission::with_key) or
//! [`with_hashed_key`](crate::Submission::with_hashed_key), and requests that carry the same
//! key at once are one group of the pool. The first to be admitted leads: it takes the slot and
//! calls the service. The rest wait, and are handed clones of its response out of the one cell
//! the leader put it in, so a response must be `Clone` and `Sync`. The pool's responses are
//! those responses: a `Pool<(), Res>` stands behind a service that responds with `Res`.
//!
//! ```
//! use std::convert::Infallible;
//!
//! use gateline::{
//!     Pool,
//!     Submission,
//!     profile::Profile,
//!     tower::ShareLayer,
//! };
//! use tower::{
//!     ServiceBuilder,
//!     ServiceExt,
//! };
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! let (pool, scheduler) = Pool::<(), usize>::builder(8).spawn();
//!
//! // The same path, asked for at the same moment, is looked up once.
//! let share = ShareLayer::new(pool, |path: &&'static str| {
//!     Submission::from(Profile::read()).with_hashed_key(path)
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
//! - A request may join a group that has started, for as long after as the policy's
//!   [`coalesce_window`](crate::Policy::coalesce_window) says, a millisecond by default. Its
//!   response may be that much older than its asking.
//! - If the leader's call fails, the error is the leader's alone. The rest ask again, and one
//!   of them leads.
//! - If the leader's future is dropped under way, the policy's
//!   [`on_leader_lost`](crate::Policy::on_leader_lost) says what becomes of the group. By
//!   default the next request in the group leads a read, on the slot the group holds; a group
//!   that changes state ends, and its requests ask again.
//! - A request with no key shares nothing. Neither does one whose profile does not
//!   [coalesce](crate::profile::Sharing::Coalesce): a write runs once for each request, and work
//!   that batches is called for one request a group, since a layer has one request to call the
//!   service with.
//!
//! ## One pool behind several services
//!
//! A [`DynamicPool`](crate::DynamicPool) goes wherever a pool does. [`AdmitLayer::new`] takes
//! one as it takes a pool, and [`ShareLayer::new`] takes one for a service that responds with
//! any type that is `Clone`, `Send`, `Sync` and `'static` ([`SharePool`]). The response's type
//! is mixed into each key, as [`DynamicPool::share`](crate::DynamicPool::share) mixes it. So
//! services that respond with different types stand behind the one pool, share its slots and
//! its order, and never a call.
//!
//! ```
//! use std::convert::Infallible;
//!
//! use gateline::{
//!     DynamicPool,
//!     Submission,
//!     profile::Profile,
//!     tower::{
//!         AdmitLayer,
//!         ShareLayer,
//!     },
//! };
//! use tower::{
//!     ServiceBuilder,
//!     ServiceExt,
//! };
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! // Eight things at once, whatever they are.
//! let (pool, scheduler) = DynamicPool::builder(8).spawn();
//!
//! // Two lookups by number, of different things: user 7 and order 7 are never confused.
//! let by_id = |id: &u64| Submission::from(Profile::read()).with_key(*id);
//! let users = ServiceBuilder::new()
//!     .layer(ShareLayer::new(pool.clone(), by_id))
//!     .service_fn(|id: u64| async move { Ok::<_, Infallible>(format!("user {id}")) });
//! let orders = ServiceBuilder::new()
//!     .layer(ShareLayer::new(pool.clone(), by_id))
//!     .service_fn(|id: u64| async move { Ok::<_, Infallible>(id * 100) });
//! // And a write, which shares nothing, admitted through the same eight slots.
//! let writes = ServiceBuilder::new()
//!     .layer(AdmitLayer::new(pool, |_: &u64| Profile::write()))
//!     .service_fn(|id: u64| async move { Ok::<_, Infallible>(id) });
//!
//! assert_eq!(users.oneshot(7).await, Ok("user 7".to_owned()));
//! assert_eq!(orders.oneshot(7).await, Ok(700));
//! assert_eq!(writes.oneshot(7).await, Ok(7));
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! # });
//! ```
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
//! [`Admit`] costs an acquire, and one count on the pool's handle: a response's future owns a
//! clone of the handle, where a [`Permit`](crate::Permit) borrows it. With sixteen tasks on four
//! workers sharing one pool that count is the whole difference: 67 ns a request to 85 with a
//! slot for each task, where `tower::limit::ConcurrencyLimit` around the same service reads
//! 212, and 324 to 358 against 585 with four slots for the sixteen. [`Share`] costs an entry,
//! the same count, and a clone of the response for each request: with a key to each task, 108
//! ns to 123 with a slot for each, and 421 to 462 with four for the sixteen. Neither
//! allocates.

mod admit;
#[cfg(all(test, not(loom)))]
mod dynamic_tests;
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
        SharePool,
    },
};
/// Why a request behind [`Admit`] got no response.
///
/// More reasons may be added without a breaking release, so a `match` on this needs a wildcard
/// arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error<E> {
    /// The pool has no room for another request in flight: [`Error::Full`](crate::Error::Full),
    /// as an acquire that has to wait is told. A request's place in the pool's table is its own
    /// until the scheduler has retired it, a tick after it is done, so a pool hard pressed can
    /// be full of requests that are over. Give it room for several times the requests expected
    /// at once, and take this as the moment to shed load, or to ask again.
    Full,
    /// The pool rejected the request: best-effort work that found no room, work the policy
    /// will not take, or work below a floor that [sheds](crate::Pool::shed_below).
    Rejected,
    /// The pool is closed, since its scheduler has gone: [`Error::Closed`](crate::Error::Closed).
    /// The service takes no more requests.
    Closed,
    /// The service's own error.
    Service(E),
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Full => f.write_str("no room for another request in flight"),
            Error::Rejected => f.write_str("rejected by the pool"),
            Error::Closed => {
                f.write_str("the pool is closed: its scheduler was stopped or dropped")
            }
            Error::Service(error) => error.fmt(f),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for Error<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Full | Error::Rejected | Error::Closed => None,
            Error::Service(error) => Some(error),
        }
    }
}

impl<E> From<crate::Error> for Error<E> {
    /// What the pool said of a request it gave no slot.
    fn from(error: crate::Error) -> Error<E> {
        match error {
            crate::Error::Full => Error::Full,
            crate::Error::Rejected => Error::Rejected,
            crate::Error::Closed => Error::Closed,
        }
    }
}
