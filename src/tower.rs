//! [Tower](https://docs.rs/tower) middleware backed by a [`Pool`](crate::Pool) or
//! [`DynamicPool`](crate::DynamicPool), enabled by the `tower` feature.
//!
//! - [`AdmitLayer`] / [`Admit`]: priority-ordered, weighted concurrency limiting built on
//!   [`Pool::acquire`](crate::Pool::acquire). Supports slot caps, weight caps, load shedding,
//!   and exclusive drains across all routes sharing a pool.
//! - [`ShareLayer`] / [`Share`]: single-flight request deduplication plus concurrency limiting
//!   built on [`Pool::enter`](crate::Pool::enter). Concurrent requests with the same key share
//!   one call to the inner service under one slot.
//!
//! Both layers share the exact same admission order as direct pool calls, so HTTP handlers and
//! internal background tasks can share a single pool.
//!
//! ```
//! use std::convert::Infallible;
//!
//! use gateline::{
//!     Pool,
//!     profile::Profile,
//!     tower::AdmitLayer,
//! };
//! use tower::{
//!     ServiceBuilder,
//!     ServiceExt,
//! };
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! // 8 concurrent slots; with the `tokio` feature, use `.spawn_tokio()` instead.
//! let (pool, scheduler) = Pool::slots(8).spawn();
//!
//! let admit = AdmitLayer::new(pool, |path: &&'static str| match *path {
//!     "/health" => Profile::critical(),
//!     "/export" => Profile::background(),
//!     _ => Profile::interactive(),
//! });
//! let service = ServiceBuilder::new()
//!     .layer(admit)
//!     .service_fn(|path: &'static str| async move { Ok::<_, Infallible>(format!("200 {path}")) });
//!
//! assert_eq!(service.oneshot("/health").await, Ok("200 /health".into()));
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! # });
//! ```
//!
//! # Classifying requests
//!
//! The classification closure receives `&Request` and returns anything convertible to
//! [`Submission<()>`](crate::Submission): a [`Profile`](crate::profile::Profile), a
//! `(Profile, u16)` weight pair, a [`Priority`](crate::profile::Priority), or a full
//! [`Submission<()>`](crate::Submission) with a key. [`Admit`] ignores keys.
//!
//! # Sharing a call
//!
//! [`Share`] deduplicates identical in-flight calls (reads, rendered pages, upstream lookups).
//! The classifier assigns a key via [`Submission::with_key`](crate::Submission::with_key) or
//! [`Submission::with_hashed_key`](crate::Submission::with_hashed_key). The first admitted
//! caller calls the inner service under a slot; followers receive clones of the response (so
//! `S::Response` must be `Clone + Sync`).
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
//! let (pool, scheduler) = Pool::<(), String>::builder(8).spawn();
//!
//! let share = ShareLayer::new(pool, |path: &&'static str| {
//!     Submission::from(Profile::read()).with_hashed_key(path)
//! });
//! let service = ServiceBuilder::new()
//!     .layer(share)
//!     .service_fn(|path: &'static str| async move { Ok::<_, Infallible>(format!("row:{path}")) });
//!
//! let other = tokio::spawn(service.clone().oneshot("/users/7"));
//! assert_eq!(service.oneshot("/users/7").await, Ok("row:/users/7".into()));
//! assert_eq!(other.await.unwrap(), Ok("row:/users/7".into()));
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! # });
//! ```
//!
//! - Latecomers arriving within [`Policy::coalesce_window`](crate::Policy::coalesce_window) of
//!   start share the in-flight response.
//! - If the leader's inner service returns `Err`, only the leader receives [`Error::Service`];
//!   followers re-enter and retry.
//! - If the leader future is dropped mid-flight,
//!   [`Policy::on_leader_lost`](crate::Policy::on_leader_lost) promotes the next follower (for
//!   reads by default) or ends the group so followers re-enter.
//! - Unkeyed requests or profiles without [`Sharing::Coalesce`](crate::profile::Sharing::Coalesce)
//!   never share calls.
//!
//! # One pool across multiple services
//!
//! Pass a [`DynamicPool`](crate::DynamicPool) to both [`AdmitLayer::new`] and
//! [`ShareLayer::new`] (via [`SharePool`]) so heterogeneous services share one set of slots and
//! admission order. Each response type's `TypeId` is mixed into the key so distinct services
//! using the same numeric key never share responses:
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
//! let (pool, scheduler) = DynamicPool::builder(8).spawn();
//!
//! let by_id = |id: &u64| Submission::from(Profile::read()).with_key(*id);
//! let users = ServiceBuilder::new()
//!     .layer(ShareLayer::new(pool.clone(), by_id))
//!     .service_fn(|id: u64| async move { Ok::<_, Infallible>(format!("user-{id}")) });
//! let orders = ServiceBuilder::new()
//!     .layer(ShareLayer::new(pool.clone(), by_id))
//!     .service_fn(|id: u64| async move { Ok::<_, Infallible>(id * 100) });
//! let writes = ServiceBuilder::new()
//!     .layer(AdmitLayer::new(pool, |_: &u64| Profile::write()))
//!     .service_fn(|id: u64| async move { Ok::<_, Infallible>(id) });
//!
//! assert_eq!(users.oneshot(7).await, Ok("user-7".to_owned()));
//! assert_eq!(orders.oneshot(7).await, Ok(700));
//! assert_eq!(writes.oneshot(7).await, Ok(7));
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! # });
//! ```
//!
//! # Readiness and overhead
//!
//! Because a request's profile and key are only known in [`Service::call`](tower_service::Service::call),
//! `poll_ready` delegates directly to the inner service and `call` moves the ready service into
//! the response future while replacing `self.inner` with a clone (requiring `S: Clone`). Neither
//! [`Admit`] nor [`Share`] heap-allocates per request; each response future adds only one pool
//! handle clone (plus cloning `S::Response` on [`Share`]).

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

/// Error returned by [`Admit`] and [`Share`], distinguishing pool refusal from an inner service
/// error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error<E> {
    /// The request table had no room to queue this request; equivalent to
    /// [`gateline::Error::Full`](crate::Error::Full).
    ///
    /// Size [`Builder::max_requests`](crate::Builder::max_requests) with headroom for queued and
    /// recently finished requests awaiting retirement, and treat `Full` as backpressure.
    Full,
    /// Refused by the pool (best-effort backpressure, [`Policy::accepts`](crate::Policy::accepts),
    /// or [`Pool::shed_below`](crate::Pool::shed_below)); equivalent to
    /// [`gateline::Error::Rejected`](crate::Error::Rejected).
    Rejected,
    /// Error returned by the inner Tower service.
    Service(E),
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Full => f.write_str("no room for another request in flight"),
            Error::Rejected => f.write_str("rejected by the pool"),
            Error::Service(error) => error.fmt(f),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for Error<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Full | Error::Rejected => None,
            Error::Service(error) => Some(error),
        }
    }
}

impl<E> From<crate::Error> for Error<E> {
    /// Converts a pool [`gateline::Error`](crate::Error) into the matching Tower [`Error`].
    fn from(error: crate::Error) -> Error<E> {
        match error {
            crate::Error::Full => Error::Full,
            crate::Error::Rejected => Error::Rejected,
        }
    }
}
