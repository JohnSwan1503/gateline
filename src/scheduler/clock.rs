//! Where a tick gets the time, and the one reading it decides by.

use std::time::Instant;

use crate::pool::Shared;

/// Where a tick gets the time. The core reads no clock of its own: a driver hands one to
/// [`Scheduler::tick`]. An [`Instant`] is a clock stopped there. A function, such as
/// `Instant::now`, is read at most once a tick, and only if the tick has something timed to
/// decide: a coalesce window, a batch linger, background work's starvation timeout, or the
/// drain timeout. Unkeyed work that is neither background nor lingering, and an idle tick, read
/// nothing.
///
/// Those two are the only clocks: the trait is sealed, so it names what `tick` accepts and
/// adds nothing anyone implements.
///
/// [`Scheduler::tick`]: crate::Scheduler::tick
pub trait Clock: sealed::Sealed {
    /// The time, for the tick that asks.
    fn now(&mut self) -> Instant;
}

mod sealed {
    use std::time::Instant;

    pub trait Sealed {}

    impl Sealed for Instant {}

    impl<F: FnMut() -> Instant> Sealed for F {}
}

impl Clock for Instant {
    #[inline]
    fn now(&mut self) -> Instant {
        *self
    }
}

impl<F: FnMut() -> Instant> Clock for F {
    #[inline]
    fn now(&mut self) -> Instant {
        self()
    }
}

/// A clock for tests, stopped: every reading is the same, a day after the first, which is later
/// than the beginning of any pool a run of the tests makes. Handed to a pool and ticked by, it
/// keeps what a test decides from turning on how long the machine took over it. A millisecond's
/// coalesce window is otherwise missed by a test the system takes off its processor between two
/// lines, and always under Miri, whose clock moves with the code it runs. A test that wants
/// time to have passed adds to it.
#[cfg(test)]
pub(crate) fn still() -> Instant {
    static AT: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *AT.get_or_init(|| Instant::now() + std::time::Duration::from_secs(86_400))
}

/// The time a tick decides by: read from its clock the first time a decision needs it, and
/// the same for the rest of the tick.
pub(super) struct Now<'c> {
    clock: &'c mut dyn Clock,
    at: Option<Instant>,
    /// `at` in nanoseconds since the pool began, once asked for.
    nanos: Option<u64>,
}

impl<'c> Now<'c> {
    pub(super) fn new(clock: &'c mut dyn Clock) -> Now<'c> {
        Now {
            clock,
            at: None,
            nanos: None,
        }
    }

    #[inline]
    pub(super) fn get(&mut self) -> Instant {
        match self.at {
            Some(at) => at,
            None => *self.at.insert(self.clock.now()),
        }
    }

    /// Nanoseconds since the pool began.
    #[inline]
    pub(super) fn nanos<Req, Res>(&mut self, shared: &Shared<Req, Res>) -> u64 {
        match self.nanos {
            Some(nanos) => nanos,
            None => {
                let nanos = shared.nanos(self.get());
                *self.nanos.insert(nanos)
            }
        }
    }
}
