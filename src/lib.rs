//! A pool of slots, and the scheduler that hands them out.
//!
//! Two ways in: [`Pool::new`] makes a pool and its [`Scheduler`], and [`driver`] runs that
//! scheduler on a thread or a tokio task. [`profile`] is the vocabulary a caller describes its
//! work in. Everything else is the crate's own; the `internals` feature opens it to the
//! benchmarks and to the tests that pin its layout and auto traits, and is no part of the API.
//!
//! Test with and without it: `cargo test` checks that nothing private has gone unused, and
//! `cargo test --features internals` also runs the examples in the private modules' docs.

// A loom build compiles the models and not the tests that use the test-only observers.
#![cfg_attr(loom, allow(dead_code, unused_imports))]

mod arena;
pub mod driver;
mod enter;
mod handoff;
mod lane;
mod lease;
mod ledger;
mod line;
mod node;
mod policy;
mod pool;
pub mod profile;
mod queue;
mod readers;
mod record;
mod request;
mod scheduler;
mod sync;
mod trip;
mod waker;

pub use enter::{
    Entering,
    Lead,
    Member,
    Turn,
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
    Full,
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
