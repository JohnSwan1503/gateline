//! The marks a waiting group's rank carries in the pool status.

use super::Core;
use crate::{
    profile::Priority,
    status::queued_bit,
};

impl<Req, Res> Core<Req, Res> {
    /// The ranks a group waiting at `priority` marks queued: its own, which a give-back that
    /// could let its take through notifies the scheduler for, and holds back acquires at that
    /// rank and below. An `overdue` background group goes before interactive work, so it marks
    /// the interactive rank too, holding back interactive acquires as well, but only while it
    /// is next in line: while one slot given back would let its take through, at the weight in
    /// flight as it stands, since what a give-back will weigh is not known ahead. Otherwise the
    /// slot an interactive acquire takes is one it could not use, as when background work's
    /// share is full of background work, and sending interactive acquires through the scheduler
    /// would cost them two hops each for no change in order: the scheduler admits interactive
    /// groups past a background group it cannot send. One load, for an overdue background group
    /// only.
    pub(super) fn ranks(&self, priority: Priority, overdue: bool) -> u8 {
        let own = queued_bit(priority);
        if !overdue {
            return own;
        }
        let word = self.shared.status.load();
        let next_in_line = word.busy() > 0
            && word
                .released(0)
                .admits(priority, self.policy.limit(priority));
        if next_in_line {
            own | queued_bit(Priority::Interactive)
        } else {
            own
        }
    }

    /// A group at `priority` is left waiting: if the pool status has room for it after all,
    /// notify the scheduler, so the driver ticks again rather than sleeping. One load.
    ///
    /// The take adds before it looks closely and undoes what it should not have taken, as an
    /// acquire does. A give-back that lands between the add and the undo counts the add, may
    /// find no room this rank could use, and not notify the scheduler. The undo is then the
    /// release that leaves the room, and whoever undoes acts on it as a releaser would: an
    /// acquirer notifies the scheduler, or queues and notifies it; the scheduler notifies
    /// itself here. A give-back after the undo sees the mark and the room, and notifies the
    /// scheduler.
    pub(super) fn notify_if_room(&self, priority: Priority, exclusive_active: bool) {
        if !exclusive_active
            && self
                .shared
                .status
                .load()
                .admits(priority, self.policy.limit(priority))
        {
            self.shared.park_state.notify();
        }
    }

    /// Mark `ranks`, a mask of [`queued_bit`]s, queued in the pool status, those this scheduler has
    /// not marked already. `true` if this call marked any, and the caller looks once more for a
    /// release that came before.
    pub(super) fn mark(&mut self, ranks: u8) -> bool {
        let new = ranks & !self.queued;
        if new == 0 {
            return false;
        }
        self.shared.status.queue(new);
        self.queued |= new;
        true
    }
}
