//! What stands where the counters are in a build without the `metrics` feature: the same
//! names with nothing in them.
//!
//! The scheduler and the callers count where they always do, and each count is a call of an
//! empty function, which compiles to nothing. The pool keeps no counter, on no line, and has
//! no [`Pool::metrics`](crate::Pool) to read one with.

use crate::profile::Priority;

/// The scheduler's counts, of which there are none.
pub(crate) struct SchedulerCounters;

impl SchedulerCounters {
    pub(crate) const fn new() -> SchedulerCounters {
        SchedulerCounters
    }

    #[inline(always)]
    pub(crate) fn waits(&mut self, _: Priority) {}

    #[inline(always)]
    pub(crate) fn waits_no_longer(&mut self, _: Priority) {}

    #[inline(always)]
    pub(crate) fn moved_up(&mut self, _: Priority, _: Priority) {}

    #[inline(always)]
    pub(crate) fn coalesced(&mut self) {}

    #[inline(always)]
    pub(crate) fn batched(&mut self) {}

    #[inline(always)]
    pub(crate) fn overdue_went(&mut self) {}

    #[inline(always)]
    pub(crate) fn exclusive_drain(&mut self) {}

    #[inline(always)]
    pub(crate) fn drain_timeout(&mut self) {}
}

/// The pool's counters, of which there are none: no bytes, and no allocation for the box the
/// pool keeps them in.
pub(crate) struct Metrics;

impl Metrics {
    pub(crate) const fn new() -> Metrics {
        Metrics
    }

    #[inline(always)]
    pub(crate) fn flush(&self, _: &mut SchedulerCounters) {}

    #[inline(always)]
    pub(crate) fn coalesced(&self, _: u64) {}

    #[inline(always)]
    pub(crate) fn rejected(&self) {}

    #[inline(always)]
    pub(crate) fn full(&self) {}
}
