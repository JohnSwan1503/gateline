//! A pool of slots and the scheduler that hands them out, built from lock-free words.
//!
//! A pool has a fixed number of *slots*: connections, workers, permits, whatever bounds how much
//! runs at once. A caller says how its work behaves, in a [`Profile`](profile::Profile), and the
//! pool decides who goes next. One admission decision does the work of a semaphore, a priority
//! queue, a single-flight group and a batcher:
//!
//! - **Priority.** The most urgent work goes first, each priority has its share of the slots, and
//!   background work is not starved: past the policy's starvation timeout it goes ahead of
//!   interactive work.
//! - **Weight.** Work may weigh more than one, and each priority stops being admitted at its
//!   weight limit, so a few heavy jobs do not count the same as a few light ones.
//! - **Sharing.** Identical requests, by key, coalesce into one group and read one response, in
//!   place and uncopied. Distinct requests to the same key batch into one group with a response
//!   each.
//! - **Exclusion.** An exclusive job starts a drain: admission stops for all but what the policy
//!   lets bypass it, the work in flight drains, the job runs, and the exclusive state ends.
//! - **Shedding.** A floor holds back everything below a priority while it is raised, or
//!   rejects it: what arrives is turned away where it arrives, and what waits is told so.
//! - **Room.** A pool has room for so many requests at once, and each priority may use only so
//!   much of it, so the most urgent work always has somewhere to wait.
//!
//! ## Three ways to run work
//!
//! - [`Pool::submit`] hands the pool a payload and returns a [`Ticket`]. The scheduler forms
//!   groups and hands each to a dispatch closure, whose runner performs it and responds, through
//!   a [`Job`]. For work that workers or connections perform.
//! - [`Pool::acquire`] takes a slot for the caller to work under, as a semaphore permit is held,
//!   but in priority order with everything else, and behind a drain. With room and nothing
//!   waiting it is two atomic instructions, compiled into the caller, and never reaches the
//!   scheduler.
//!   [`Pool::acquire_owned`] is the same, for a permit that borrows nothing and so goes into a
//!   spawned task.
//! - [`Pool::enter`] is keyed work the callers run themselves: the first caller for a key leads
//!   and runs it once for everyone waiting on that key, and the rest read its response. With
//!   room, nothing waiting and no group open for its key, the caller leads at once, as an acquire
//!   would, and never reaches the scheduler either. [`Pool::share`] takes the [`Entered`] for the
//!   caller: it is handed a key and the work, and returns the response.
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
//! // Four slots. The scheduler runs on a thread of its own, and hands each piece of work it
//! // has a slot for to a runner.
//! let (send, work) = mpsc::channel();
//! let (pool, scheduler) = Pool::<String, usize>::builder(4).spawn_with(move |_pool, dispatch| {
//!     let _ = send.send(dispatch);
//! });
//! let runner = {
//!     let pool = pool.clone();
//!     thread::spawn(move || {
//!         for dispatch in work {
//!             // The job holds the slot, and gives it back as it drops.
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
//! // A caller submits, and awaits its ticket on whatever executor it has.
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
//! ## The parts
//!
//! - [`Pool`] is what callers and runners hold, and [`Scheduler`] is the one thread that forms
//!   groups and finds a slot for whatever has to wait. [`Pool::builder`] makes both, with a
//!   default for every setting, and can start the scheduler too; [`Pool::new`] takes each
//!   setting as given.
//! - [`driver`] runs the scheduler: on a thread, or, with the `tokio` feature, on a task. The
//!   core itself never sleeps, spawns or reads a clock it was not handed; see
//!   [`Scheduler::tick`].
//! - [`profile`] is the vocabulary work is described in, and [`Policy`] the knobs the scheduler
//!   decides by: slots and weight by priority, starvation timeout, the coalesce window, the batch
//!   linger, the exclusive state.
//! - [`DynamicPool`] is one pool for work of many types: each call names what it returns, and
//!   the same slots, in the same order, stand behind all of them. [`DynamicPool::try_share`]
//!   runs work once for everyone who asks for it at once, and [`DynamicPool::try_batch`] gathers
//!   the questions asked together into one run with a response for each.
//! - With the `metrics` feature, `Pool::metrics` says what a pool has done so far, as a
//!   `PoolMetrics`: what waits and at what priority, and how much was coalesced, batched,
//!   rejected and turned away for want of room. Without the feature the pool keeps no counter.
//!
//! ## What it costs
//!
//! Every table is sized when the pool is made, so a running pool allocates nothing, and neither
//! the pool nor the scheduler takes a lock; the one driver that does, and the one wait under
//! it, are in [`driver::tokio`](crate::driver). A submission is one index claim, a few stores, one
//! push and one notification, or no notification if it finds no room while the scheduler sleeps,
//! and the scheduler moves what it shares by single atomic instructions. A response is read where
//! the runner put it, so `Res` need not be `Clone`. A [`DynamicPool`] allocates only for a payload
//! or a response of more than three words, or one aligned more strictly than a word, which it
//! boxes. `benches/primitives.rs` times each operation by itself, and the `compare` crate beside
//! this one sets the pool against the crates it can stand in for.
//!
//! ## Features
//!
//! - `tokio`: the task driver, [`driver::tokio`](crate::driver). Nothing else depends on tokio.
//! - `tower`: the module `tower`, layers that take a slot for each request of a tower
//!   service, or one for all that ask for the same thing at once. It depends on
//!   `tower-layer`, `tower-service` and `pin-project-lite`.
//! - `internals`: opens the crate's own modules to its benchmarks and layout tests. Not an API;
//!   anything behind it may change without notice.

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
