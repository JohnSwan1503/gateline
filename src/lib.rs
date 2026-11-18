//! A pool of slots and the scheduler that hands them out, built from lock-free words.
//!
//! A pool has a fixed number of *slots*: connections, workers, permits, whatever bounds how much
//! runs at once. A caller says how its work behaves, in a [`Profile`](profile::Profile), and the
//! pool decides who goes next. One admission decision does the work of a semaphore, a priority
//! queue, a single-flight group and a batcher:
//!
//! - **Urgency.** The most urgent work goes first, each urgency has its share of the slots, and
//!   deferred work is not starved: past the policy's patience it goes ahead of interactive work.
//! - **Weight.** Work may weigh more than one, and each urgency stops being admitted at its
//!   weight mark, so a few heavy jobs do not count the same as a few light ones.
//! - **Sharing.** Identical requests, by key, ride one trip and read one answer, in place and
//!   uncopied. Distinct requests to the same key batch into one trip with an answer each.
//! - **Exclusion.** An exclusive job fences the pool: admission stops for all but what the
//!   policy lets past, the work in flight drains, the job runs, and the fence comes down.
//! - **Shedding.** A floor holds back everything below an urgency while it is raised.
//!
//! ## Three ways to run work
//!
//! - [`Pool::submit`] hands the pool a payload and returns a [`Ticket`]. The scheduler forms
//!   trips and hands each to a dispatch closure, whose runner performs it and answers, through
//!   a [`Job`]. For work that workers or connections perform.
//! - [`Pool::lease`] takes a slot for the caller to work under, as a semaphore permit is held,
//!   but in urgency order with everything else, and behind a fence. With room and nothing
//!   waiting it is two atomic instructions and never reaches the scheduler.
//! - [`Pool::enter`] is keyed work the callers run themselves: the first caller for a key leads
//!   and runs it once for everyone waiting on that key, and the rest read its answer. With
//!   room, nothing waiting and no trip open for its key, the caller leads at once, as a lease
//!   would, and never reaches the scheduler either. [`Pool::share`] takes those turns for
//!   the caller: it is handed a key and the work, and returns the answer.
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
//!     Policy,
//!     Pool,
//!     Submission,
//!     driver,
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
//! // Four slots, and room for 64 requests in flight at once.
//! let (pool, scheduler) = Pool::<String, usize>::new(4, 64, Policy::for_slots(4));
//!
//! // The scheduler runs on a thread of its own, and hands each trip it sends to a runner.
//! let (send, trips) = mpsc::channel();
//! let scheduler = driver::spawn(pool.clone(), scheduler, move |departure| {
//!     let _ = send.send(departure);
//! });
//! let runner = {
//!     let pool = pool.clone();
//!     thread::spawn(move || {
//!         for departure in trips {
//!             for member in pool.members(&departure) {
//!                 if let Some(text) = pool.payload(member) {
//!                     let _ = pool.answer(member, text.len());
//!                 }
//!             }
//!             pool.complete(&departure);
//!         }
//!     })
//! };
//!
//! // A caller submits, and awaits its ticket on whatever executor it has.
//! let ticket = pool.submit(Submission::new(Profile::write(), "hello".to_string()));
//! let Outcome::Done(answer) = block_on(ticket) else {
//!     panic!("answered")
//! };
//! assert_eq!(*answer, 5);
//! drop(answer);
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! runner.join().unwrap();
//! ```
//!
//! ## The parts
//!
//! - [`Pool`] is what callers and runners hold, and [`Scheduler`] is the one thread that forms
//!   trips and finds a slot for whatever has to wait. [`Pool::builder`] makes both, with a
//!   default for every setting, and can start the scheduler too; [`Pool::new`] takes each
//!   setting as given.
//! - [`driver`] runs the scheduler: on a thread, or, with the `tokio` feature, on a task. The
//!   core itself never sleeps, spawns or reads a clock it was not handed; see
//!   [`Scheduler::pass`].
//! - [`profile`] is the vocabulary work is described in, and [`Policy`] the knobs the scheduler
//!   decides by: slots and weight by urgency, patience, the ride window, the batch hold, the
//!   fence.
//!
//! ## What it costs
//!
//! Every table is sized when the pool is made, so a running pool allocates nothing, and neither
//! the pool nor the scheduler takes a lock; the one driver that does, and the one wait under
//! it, are in [`driver::tokio`](crate::driver). A submission is one index claim, a few stores, one
//! push and one ring, or no ring if it finds no room while the scheduler sleeps, and the
//! scheduler moves what it shares by single atomic instructions. An
//! answer is read where the runner put it, so `A` need not be `Clone`. The benchmarks in
//! `benches/` measure each word and the whole round trip.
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

/// Count an event, in a build made with `--cfg probe`; nothing otherwise.
macro_rules! probe {
    ($event:ident) => {
        #[cfg(probe)]
        $crate::probe::count($crate::probe::Event::$event);
    };
}

mod arena;
mod builder;
pub mod driver;
mod enter;
mod flights;
mod handoff;
mod job;
mod lane;
mod lease;
mod ledger;
mod line;
mod node;
mod policy;
mod pool;
#[cfg(probe)]
#[doc(hidden)]
pub mod probe;
pub mod profile;
mod queue;
mod readers;
mod record;
mod request;
mod scheduler;
mod sync;
#[cfg(feature = "tower")]
pub mod tower;
mod trip;
mod waker;

pub use builder::Builder;
pub use enter::{
    Entering,
    Lead,
    Member,
    Turn,
};
pub use job::{
    Job,
    JobMember,
};
pub use lease::{
    Lease,
    Leasing,
};
pub use ledger::{
    Fence,
    Ledger,
    Limit,
};
pub use node::Submission;
pub use policy::{
    Lost,
    Policy,
};
pub use pool::{
    Answer,
    Error,
    Outcome,
    Pool,
    Ticket,
};
pub use request::State;
pub use scheduler::{
    Clock,
    Departure,
    Passed,
    Scheduler,
};

/// The README's examples, compiled and run with the doctests. The tour needs the tokio driver,
/// and the layer's example the `tower` feature.
#[cfg(all(doctest, feature = "tokio", feature = "tower"))]
#[doc = include_str!("../README.md")]
struct Readme;

/// The crate's own parts, for its benchmarks and layout tests. Not an API: anything here may
/// change or go without notice.
#[cfg(feature = "internals")]
#[doc(hidden)]
pub mod internals {
    pub use crate::{
        arena::*,
        handoff::*,
        ledger::*,
        node::*,
        pool::Shared,
        queue::*,
        readers::*,
        request::*,
        trip::*,
        waker::*,
    };
}
