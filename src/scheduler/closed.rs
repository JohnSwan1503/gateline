//! The scheduler goes and the pool closes: what is rejected, and the tick made in its place.

use std::{
    sync::Arc,
    time::Instant,
};

use super::{
    Core,
    adopt_sole_waiter,
    clock::Now,
    pop,
};
use crate::{
    pool::Shared,
    profile::Priority,
    sync::{
        Ordering,
        fence,
    },
};

impl<Req, Res> Core<Req, Res> {
    /// The scheduler goes, and the pool is closed for good: what [`Scheduler`]'s drop comes
    /// to.
    ///
    /// The policy takes nothing from here, and callers are told so where they ask
    /// ([`Shared::close`]). Then the core is left with the pool ([`Shared::bury`]), and
    /// ticked there once more, in the way it is ticked from now on
    /// ([`tick_closed`](Core::tick_closed)): everything that waits is rejected, and reads
    /// closed.
    ///
    /// It stays because the pool still needs what it knows. A group that is running when the
    /// scheduler goes ends later, and somebody has to retire it, and finish whoever joined
    /// it after it left; a request that was on its way in as the pool closed is in a ring,
    /// or in the sole waiter's place, and somebody has to tell it. Whoever notifies a closed
    /// pool does that, by a tick of this core ([`Shared::tick_closed`]).
    ///
    /// A scheduler dropped by a panic, of the clock or of a dispatch, may have left a tick
    /// half done, and the tick here may find that and panic in its turn. A panic out of a
    /// drop that a panic began is an abort, so that one is caught, and what it left is left:
    /// the pool is closed, and takes nothing more, whatever else.
    ///
    /// [`Scheduler`]: crate::Scheduler
    pub(super) fn close(mut self) {
        let shared = Arc::clone(&self.shared);
        self.policy.accepts = nothing;
        shared
            .published
            .publish(self.policy.every_limit(), self.policy.accepts);
        shared.close();
        shared.bury(self);
        if std::thread::panicking() {
            let tick = core::panic::AssertUnwindSafe(|| shared.tick_closed());
            drop(std::panic::catch_unwind(tick));
        } else {
            shared.tick_closed();
        }
    }

    /// The pool this core holds, as [`Arc::as_ptr`] gives it.
    pub(crate) fn shared(&self) -> *const Shared<Req, Res> {
        Arc::as_ptr(&self.shared)
    }

    /// The core leaves the pool it was buried with, as that pool is dropped: everything of
    /// it is dropped here but its handle on the pool, which holds no count
    /// ([`Shared::bury`]) and so gives none back.
    pub(crate) fn exhume(self) {
        let Core { shared, .. } = self;
        core::mem::forget(shared);
    }

    /// A tick in the place of a scheduler that has gone, by whoever notified the closed pool
    /// and found nobody at it ([`Shared::tick_closed`]). What a tick does, for a policy that
    /// takes nothing and a pool that holds nothing back: whatever has ended is retired, and
    /// its late followers finished; whatever was pushed, or waits in the sole waiter's place,
    /// is rejected as it is attached; whatever waits for a slot is rejected; and no rank is
    /// left marked. Nothing is sent, the line and the rings stay closed, no batch is left
    /// open, and nothing is timed.
    ///
    /// In a tick's order, for a tick's reasons: the rings are closed and the batches' words
    /// taken back before anything is popped, so whoever went by either is in a ring by the
    /// pop; and the line is closed after the attaching and before anybody in it is rejected,
    /// so a slot that came back meanwhile went to whoever was first in it.
    pub(crate) fn tick_closed(&mut self) {
        let mut clock = Instant::now;
        let mut now = Now::new(&mut clock);
        (self.held, self.served) = (0, 0);
        if !self.close_rings() {
            // As a tick's: see `acquire::rests_on_mark`.
            fence(Ordering::SeqCst);
        }
        self.look_along_line();
        self.close_batches();
        if self.had_open_batches {
            self.had_open_batches = false;
            self.shared.published.publish_open_batches(false);
        }
        self.retire();
        self.attach_closed(&mut now);
        self.close_line();
        self.reject_waiting();
        if !self.clear_marks() {
            // Pushed by a mark that is gone now: tick again for it.
            self.shared.park_state.notify();
        }
        self.shared.metrics.flush(&mut self.counters);
        #[cfg(all(test, feature = "metrics"))]
        self.check_waiting();
    }

    /// [`attach_queued`](Core::attach_queued), for a closed pool: every entry is attached
    /// out of hand, which for anything that still waits is a rejection, the policy taking
    /// nothing; and so is whoever waits in the sole waiter's place, which nobody is left in.
    fn attach_closed(&mut self, now: &mut Now<'_>) {
        let mut left = self.shares;
        while let Some((priority, entry)) =
            pop(&mut self.consumer, &mut left).or_else(|| adopt_sole_waiter(&self.shared))
        {
            self.attach_entry(priority, entry, now);
        }
        if Priority::ALL.into_iter().any(|priority| {
            left[priority.index()] == 0 && self.consumer.peek_from(priority).is_some()
        }) {
            self.shared.park_state.notify();
        }
    }

    /// Reject every group that waits for a slot, as the pool closes: what
    /// `dispatch_waiting` does to a group the pool sheds, for all of them, whatever their
    /// rank. An exclusive job that had begun its drain and not started is one of them, and
    /// its drain is over.
    ///
    /// By the groups themselves and not by the queues, so that a group a tick left out of
    /// its queue as it panicked is found too. Whoever had joined a flight that waited is
    /// rejected with its leader, or sent on if it is critical, to be rejected by the tick its
    /// push brings.
    fn reject_waiting(&mut self) {
        if self.nothing_waits() && self.scratch.is_empty() {
            return;
        }
        for group in 1..self.groups.len() {
            if self.groups[group]
                .as_ref()
                .is_some_and(|info| info.started_at.is_none())
            {
                self.reject_group(group as u16, Priority::Critical);
            }
        }
        for queue in &mut self.waiting {
            queue.clear();
        }
        self.scratch.clear();
        if let Some((group, _)) = self.exclusive
            && self.groups[usize::from(group)].is_none()
        {
            self.exclusive = None;
            self.shared.status.end_exclusive();
        }
    }
}

/// What a closed pool's policy takes: nothing.
fn nothing(_: crate::profile::Profile) -> bool {
    false
}
