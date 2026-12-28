//! Unified concurrency control for Rust services: priority and weighted admission,
//! single-flight coalescing, request batching, exclusive drains, and load shedding, in one pool
//! of slots built from lock-free words.
//!
//! ## When to reach for it
//!
//! When different kinds of work share one bounded resource, a connection pool, an upstream, a
//! set of workers, and the rules about who gets it next would otherwise live in separate
//! pieces that know nothing of each other.
//!
//! | When | Use | |
//! |---|---|---|
//! | health checks and user requests must not wait behind background work | a [`Profile`](profile::Profile) for each kind of work | [recipe](recipes#priorities-in-a-tower-stack) |
//! | the service gets more load than it can serve | [`Pool::shed_below`] | [recipe](recipes#priorities-in-a-tower-stack) |
//! | many callers ask for the same thing at once, as after a cache miss | [`Pool::share`] | [recipe](recipes#single-flight) |
//! | a request makes many single lookups | [`Pool::batch`] | [recipe](recipes#batching) |
//! | a migration or a rebuild needs the resource to itself, and health checks must pass | [`Profile::exclusive`](profile::Profile::exclusive) | [recipe](recipes#an-exclusive-job) |
//! | some requests cost far more than others | [`Pool::acquire_weighted`] | [recipe](recipes#weights) |
//! | a semaphore or a concurrency limit shows in a profile | [`Pool::acquire`] | [recipe](recipes#a-limit) |
//!
//! [`recipes`] has a short program for each, and [`performance`] starts from what a profile
//! or a dashboard shows.
//!
//! Reach for something else when:
//!
//! - **The limit is a rate**, so many a second: a pool bounds how much runs at once. A rate
//!   limiter, such as `governor`, does the other.
//! - **A result should outlive its run.** Sharing covers the callers that ask while a run is
//!   in flight. A cache, such as `moka`, covers the ones that ask later, and the two go together.
//! - **The resource needs looking after**: opened, checked, recycled. A pool counts slots and
//!   holds nothing, so it goes in front of a connection pool and does not replace one.
//! - **One caller needs several permits at once**, as of `acquire_many`. A caller takes one
//!   slot; a weight says what its work costs, and does not take more slots.
//! - **Nothing may run in the background.** A pool gives out slots while its scheduler runs,
//!   on a thread or a task; see [`Builder`].
//! - **The limit spans processes**, or is past 65,535: a pool is in one process, and counts in
//!   sixteen bits.
//!
//! ## What it does
//!
//! A pool has a fixed number of *slots*: connections, workers, permits, whatever bounds how much
//! runs at once. A caller says how its work behaves, in a [`Profile`](profile::Profile), and the
//! pool decides who goes next. One admission decision does the work of a semaphore, a priority
//! queue, a single-flight group and a batcher:
//!
//! - **Priority.** The highest priority goes first, each priority has its own share of the
//!   slots, and background work cannot starve: past the policy's starvation timeout it is
//!   promoted ahead of interactive work.
//! - **Weight.** A request can weigh more than one, and each priority stops being admitted at
//!   its weight limit, so a few heavy jobs do not count the same as a few light ones.
//! - **Sharing.** Identical requests (same key) coalesce into one group and read one response
//!   in place, with no copy. Distinct requests with the same key batch into one group, with a
//!   response each.
//! - **Exclusion.** An exclusive job triggers a drain: admission stops for everything the
//!   policy does not let bypass it, in-flight work finishes, the job runs alone, and admission
//!   resumes.
//! - **Shedding.** A raised floor holds back everything below a priority, or rejects it: new
//!   arrivals are rejected immediately, and queued work is rejected by the scheduler.
//! - **Headroom.** A pool tracks a bounded number of requests, and lower priorities can use
//!   only part of that, so the highest-priority work always has room to queue.
//!
//! ## Three ways to run work
//!
//! - [`Pool::submit`] takes a payload and returns a [`Ticket`]. The scheduler forms groups and
//!   passes each to a dispatch closure, whose runner does the work and responds through a
//!   [`Job`]. For work done by workers or connections.
//! - [`Pool::acquire`] takes a slot for the caller to work under, like a semaphore permit, but
//!   in priority order with everything else, and behind a drain. Uncontended, it is two atomic
//!   instructions inlined into the caller, and it never reaches the scheduler.
//!   [`Pool::acquire_owned`] is the same with an owned permit, which borrows nothing and can
//!   move into a spawned task.
//!   [`Pool::try_acquire`] takes a slot only if one is free now, and never waits.
//! - [`Pool::enter`] is keyed work that callers run themselves: the first caller for a key
//!   leads and runs it once for everyone waiting on that key, and the rest read its response.
//!   Uncontended and with no group open for its key, the caller leads immediately, like an
//!   acquire, and skips the scheduler too. [`Pool::share`] handles the [`Entered`] for the
//!   caller: pass it a key and the work, and it returns the response.
//!
//! ## Example
//!
//! ```
//! use std::{
//!     sync::mpsc,
//!     thread,
//! };
//!
//! use gateline::{
//!     Outcome,
//!     Pool,
//!     Submission,
//!     profile::Profile,
//! };
//! # fn block_on<F: std::future::Future>(future: F) -> F::Output {
//! #     use std::{pin::pin, sync::Arc, task::{Context, Poll, Wake, Waker}};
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
//! // 4 slots. The scheduler runs on its own thread and dispatches work to a runner as slots
//! // free up.
//! let (send, work) = mpsc::channel();
//! let (pool, scheduler) = Pool::<String, usize>::builder(4).spawn_with(move |_pool, dispatch| {
//!     let _ = send.send(dispatch);
//! });
//! let runner = {
//!     let pool = pool.clone();
//!     thread::spawn(move || {
//!         for dispatch in work {
//!             // The job holds the slot and releases it on drop.
//!             let job = pool.job(dispatch);
//!             for member in job.members() {
//!                 if let Some(text) = member.payload() {
//!                     let _ = member.respond(text.len());
//!                 }
//!             }
//!         }
//!     })
//! };
//!
//! // A caller submits, then awaits its ticket on any executor.
//! let ticket = pool.submit(Submission::new(Profile::write(), "hello".to_string()));
//! let Outcome::Done(response) = block_on(ticket) else {
//!     panic!("responded to")
//! };
//! assert_eq!(*response, 5);
//! drop(response);
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! runner.join().unwrap();
//! ```
//!
//! ## Components
//!
//! - [`Pool`] is the handle callers and runners hold, and [`Scheduler`] is the single thread
//!   that forms groups and finds a slot for whatever has to wait. [`Pool::builder`] creates
//!   both, with a default for every setting, and starts the scheduler: see [`Builder`] for
//!   the ways to finish. [`Pool::new`] takes every setting explicitly, and starts nothing.
//! - [`driver`] runs the scheduler: on a thread, or on a task with the `tokio` feature. The
//!   core itself never sleeps, spawns, or reads a clock it was not handed; see
//!   [`Scheduler::tick`]. When the scheduler goes, stopped with its driver or dropped, the
//!   pool is closed: whoever is waiting is told [`Error::Closed`], and so is whoever asks
//!   afterwards.
//! - [`profile`] is the vocabulary for describing work, and [`Policy`] holds the scheduler's
//!   knobs: slots and weight per priority, the starvation timeout, the coalesce window, the
//!   batch linger, the exclusive state.
//! - [`DynamicPool`] is one pool for heterogeneous types: each call names its return type, and
//!   all of them share the same slots in the same order. [`DynamicPool::try_share`] is
//!   single-flight, and [`DynamicPool::try_batch`] batches concurrent requests into one run
//!   with a response for each.
//! - With the `metrics` feature, `Pool::metrics` returns a `PoolMetrics` snapshot: queue depth
//!   by priority, plus coalesced, batched, rejected, and full counts. Without the feature the
//!   pool keeps no counters.
//!
//! ## Performance
//!
//! Every table is sized when the pool is built, so a running pool never allocates, and neither
//! the pool nor the scheduler takes a lock; the one driver that does, and the one wait under
//! it, are in [`driver::tokio`](crate::driver). A submission is one index claim, a few stores,
//! one push, and one notification (none if it finds no room while the scheduler sleeps), and
//! the scheduler moves shared state with single atomic instructions. A response is read in
//! place, so `Res` does not need to be `Clone`. A [`DynamicPool`] allocates only for a payload
//! or response larger than three words, or aligned more strictly than a word, which it boxes.
//! `benches/primitives.rs` times each operation in isolation, and the `compare` crate
//! benchmarks the pool against the crates it replaces.
//!
//! ## Features
//!
//! - `tokio`: the task driver, [`driver::tokio`](crate::driver). Nothing else depends on tokio.
//! - `tower`: the `tower` module, with layers that take a slot per request of a tower service,
//!   or one slot for all concurrent requests with the same key. Depends on `tower-layer`,
//!   `tower-service`, and `pin-project-lite`.
//! - `internals`: exposes the crate's own modules to its benchmarks and layout tests. Not an
//!   API; anything behind it may change without notice.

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

// Each page's first paragraph is its summary in the list of modules, so no line of this file's
// goes before it: the two would run together as one paragraph.
#[cfg_attr(
    all(feature = "tokio", feature = "tower"),
    doc = include_str!("recipes.md")
)]
#[cfg_attr(
    not(all(feature = "tokio", feature = "tower")),
    doc = "Short programs for the things a pool is reached for.\n\nThey run on tokio and behind \
           tower services, so this page is built with the `tokio` and `tower` features, as it \
           is on docs.rs."
)]
pub mod recipes {}

#[cfg_attr(
    all(feature = "tokio", feature = "tower"),
    doc = include_str!("performance.md")
)]
#[cfg_attr(
    not(all(feature = "tokio", feature = "tower")),
    doc = "What a profile or a dashboard shows, why, and what to change.\n\nThis page names \
           what the `tokio` and `tower` features add, so it is built with them, as it is on \
           docs.rs."
)]
pub mod performance {}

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
