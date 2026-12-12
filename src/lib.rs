//! Unified concurrency control for Rust services, built on lock-free atomics.
//!
//! A pool manages a fixed number of *slots* (database connections, upstream permits, worker lanes).
//! Each request carries a [`Profile`](profile::Profile) describing how it behaves, and one
//! admission order handles what usually takes four separate crates:
//!
//! - **Priority:** Higher priorities go first, each priority has its own slot cap, and background
//!   work is promoted once its starvation timeout elapses.
//! - **Weight:** Requests can carry a weight greater than one, checked against per-priority weight
//!   limits so heavy queries do not count the same as lightweight ones.
//! - **Coalescing and batching:** Identical keyed requests coalesce into one run and read the
//!   response in place without cloning. Distinct keyed requests batch into one run with a response
//!   per caller.
//! - **Exclusive drains:** Exclusive work stops new admissions, drains in-flight work, runs alone,
//!   and reopens the pool. Brief critical work (such as health checks) can bypass the drain.
//! - **Load shedding:** Raising the floor holds lower priorities in the queue; shedding mode
//!   rejects them immediately without queueing.
//! - **Headroom:** The request table has a fixed capacity, and lower priorities are capped to a
//!   prefix of it so high-priority work always has room to queue.
//!
//! ## Ways to run work
//!
//! - **Permits ([`Pool::acquire`], [`Pool::try_acquire`], [`Pool::acquire_owned`]):** Semaphore-like
//!   slots ordered by priority, weight, and drains. Uncontended acquire and release are two atomic
//!   instructions inlined into the caller; `try_acquire` returns immediately without queueing.
//! - **Caller-driven sharing and batching ([`Pool::share`], [`Pool::try_share`], [`Pool::batch`],
//!   [`Pool::try_batch`], [`Pool::enter`]):** Single-flight deduplication and DataLoader-style
//!   batching where the winning caller runs the work directly under its slot. [`DynamicPool`]
//!   exposes the same API with per-call payload and response types over one shared pool.
//! - **Runner-driven dispatch ([`Pool::submit`]):** Submit a payload and await a [`Ticket`]. The
//!   scheduler forms groups and hands each [`Dispatch`] to a dispatch closure, whose worker
//!   completes the work through a [`Job`].
//!
//! ## Example
//!
//! ```
//! use std::time::Duration;
//!
//! use gateline::{
//!     DynamicPool,
//!     Submission,
//!     TryAcquireError,
//!     profile::Profile,
//! };
//! # fn block_on<F: std::future::Future>(future: F) -> F::Output {
//! #     use std::{pin::pin, sync::Arc, task::{Context, Poll, Wake, Waker}, thread};
//! #     struct Unpark(thread::Thread);
//! #     impl Wake for Unpark {
//! #         fn wake(self: Arc<Self>) {
//! #             self.0.unpark();
//! #         }
//! #     }
//! #     let waker = Waker::from(Arc::new(Unpark(thread::current())));
//! #     let mut cx = Context::from_waker(&waker);
//! #     let mut future = pin!(future);
//! #     loop {
//! #         if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
//! #             return output;
//! #         }
//! #         thread::park();
//! #     }
//! # }
//!
//! // 4 slots for 4 database connections. Runs the scheduler on a background thread;
//! // with the `tokio` feature, use `.spawn_tokio()` instead.
//! let (pool, scheduler) = DynamicPool::builder(4)
//!     .batch_linger(Duration::from_millis(1))
//!     .spawn();
//!
//! // Priority-ordered permits (and non-blocking `try_acquire`).
//! let permit = pool.try_acquire(Profile::interactive()).expect("slot free");
//! assert!((1..=4).contains(&permit.slot()));
//! drop(permit);
//!
//! // Single-flight: concurrent callers for the same key share one query.
//! let count = pool.share(
//!     Submission::from(Profile::read()).with_hashed_key("orders:count"),
//!     |_slot| async { 1_204_u64 },
//! );
//! assert_eq!(block_on(count), Ok(1_204));
//!
//! // DataLoader batching: concurrent lookups under one key run in a single batch.
//! let user = pool.batch(
//!     Submission::new(Profile::read_batched(), 7_u64).with_hashed_key("users"),
//!     async |_slot, batch| {
//!         batch.respond_each(|id| format!("user-{id}"));
//!     },
//! );
//! assert_eq!(block_on(user).as_deref(), Ok("user-7"));
//!
//! // Exclusive migration drains the pool; critical health checks still bypass.
//! let migration = block_on(pool.acquire(Profile::exclusive())).expect("exclusive slot");
//! assert_eq!(
//!     pool.try_acquire(Profile::interactive()).unwrap_err(),
//!     TryAcquireError::Busy
//! );
//! let health = block_on(pool.acquire(Profile::critical())).expect("health check bypass");
//! drop((health, migration));
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! ```
//!
//! ## Components
//!
//! - [`Pool`] and [`DynamicPool`] are cloneable handles shared by callers and runners.
//!   [`Scheduler`] owns the queues and group table. [`Pool::builder`] and [`DynamicPool::builder`]
//!   configure both with sensible defaults and start a driver; [`Pool::new`] exposes every setting
//!   directly.
//! - [`driver`] runs the scheduler loop on a dedicated thread ([`driver::spawn`]) or on a Tokio
//!   task when the `tokio` feature is enabled. The core itself never sleeps, spawns, or reads a
//!   clock it was not handed; see [`Scheduler::tick`].
//! - [`profile`] defines how callers describe work ([`Profile`](profile::Profile),
//!   [`Priority`](profile::Priority), [`Sharing`](profile::Sharing), [`Access`](profile::Access)).
//!   [`Policy`] configures limits, starvation promotion, coalesce windows, batch linger, and
//!   exclusive drains.
//!
//! ## Performance
//!
//! All tables are sized once at pool creation, so steady-state operations do not allocate. The
//! pool and scheduler core are lock-free: uncontended permits take a slot directly in two atomics,
//! single-flight keys coalesce through a per-key atomic word, and responses are read in place so
//! `Res` does not need to be `Clone`. [`DynamicPool`] stores values inline up to three words
//! (word-aligned) and boxes only larger or over-aligned types. With the `tokio` feature,
//! `Builder::spawn_tokio` uses flat combining so callers and releasers tick inline when the
//! scheduler is parked.
//!
//! ## Features
//!
//! No dependencies are pulled in unless a feature is enabled.
//!
//! - `tokio`: Tokio task drivers (`driver::tokio::spawn` and `driver::tokio::spawn_combining`,
//!   plus `Builder::spawn_tokio*`).
//! - `tower`: Tower middleware (`AdmitLayer` and `ShareLayer`). Depends on `tower-layer`,
//!   `tower-service`, and `pin-project-lite`.
//! - `metrics`: `Pool::metrics` and `PoolMetrics` snapshots (queue depth by priority, coalesced,
//!   batched, rejected, full, and drain counters). Zero counter overhead when disabled.
//! - `internals`: exposes internal modules for benchmarks and layout tests. Not a stable API.

// A loom build compiles the models and not the tests that use the test-only observers.
#![cfg_attr(loom, allow(dead_code, unused_imports))]
// The public API is documented whole. With `internals` the crate's own modules are public too,
// and are not held to it.
#![cfg_attr(not(feature = "internals"), warn(missing_docs))]

/// Count an event, in a build made with `--cfg gateline_probe`; nothing otherwise.
macro_rules! probe {
    ($event:ident) => {
        #[cfg(gateline_probe)]
        $crate::probe::count($crate::probe::Event::$event);
    };
}

mod acquire;
mod bitfield;
mod builder;
mod cache_padded;
pub mod driver;
mod enter;
mod erased;
mod flights;
mod group;
mod handoff;
mod job;
#[cfg(feature = "metrics")]
mod metrics;
// The same names with nothing in them: what counts calls them, and they compile to nothing.
#[cfg(not(feature = "metrics"))]
#[path = "metrics/off.rs"]
mod metrics;
mod node;
mod policy;
mod pool;
#[cfg(gateline_probe)]
#[doc(hidden)]
pub mod probe;
pub mod profile;
mod queue;
mod readers;
mod record;
mod request;
mod scheduler;
mod slab;
mod status;
mod sync;
#[cfg(feature = "tower")]
pub mod tower;
mod waker;

pub use acquire::{
    Acquire,
    OwnedAcquire,
    OwnedPermit,
    Permit,
};
pub use builder::{
    Builder,
    DynamicBuilder,
};
pub use enter::{
    Batch,
    DynamicBatch,
    DynamicMember,
    Enter,
    Entered,
    Leader,
    Member,
    WorkError,
};
pub use erased::Erased;
pub use job::{
    Job,
    JobMember,
};
#[cfg(feature = "metrics")]
pub use metrics::PoolMetrics;
pub use node::Submission;
pub use policy::{
    LeaderLost,
    Policy,
};
pub use pool::{
    DynamicPool,
    Error,
    Outcome,
    Pool,
    Response,
    Ticket,
    TryAcquireError,
};
pub use request::State;
pub use scheduler::{
    Clock,
    Dispatch,
    Scheduler,
    Tick,
};
pub use status::{
    ExclusiveState,
    Limit,
    PoolStatus,
};

/// The README's programs, compiled and run with the doctests. They are spawned on tokio and
/// stand behind tower services, so they need both features.
#[cfg(all(doctest, feature = "tokio", feature = "tower"))]
#[doc = include_str!("../README.md")]
struct Readme;

/// The crate's own parts, for its benchmarks and layout tests. Not an API: anything here may
/// change or go without notice.
#[cfg(feature = "internals")]
#[doc(hidden)]
pub mod internals {
    pub use crate::{
        group::*,
        handoff::*,
        node::*,
        pool::Shared,
        queue::*,
        readers::*,
        request::*,
        slab::*,
        status::*,
        waker::*,
    };
}
