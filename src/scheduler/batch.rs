//! Batches left open to grow, and when their linger is up.

use super::{
    Core,
    clock::Now,
};

impl<Req, Res> Core<Req, Res> {
    /// `group` is a batch left lingering to grow: say so in its key's word, with the places it
    /// has left, so that a request that would only be attached to it takes a place there and
    /// does not notify the scheduler (`Shared::joined_open_batch`). Whoever takes the last
    /// place notifies it, and the tick that brings finds the batch full; the linger's end
    /// brings a tick of its own.
    ///
    /// Only a batch whose weight is not capped, which the word has no room to say. A batch
    /// the word cannot say, or a slot with another key's flight in it, is left as it was,
    /// and whoever comes for it notifies the scheduler.
    ///
    /// And only a group its key still names. A request for the key that could not join the
    /// batch leads a group of its own, which takes the key's name and, with it, the key's one
    /// reservation: that goes when the newer group does, rejected in this very pass perhaps,
    /// and a batch said to be open then would stand in a slot nobody reserves. Nor would a
    /// request that took a place in it be attached to it: the scheduler attaches by the name.
    pub(super) fn open_batch(&mut self, group: u16) {
        let Some(info) = self.groups[usize::from(group)].as_ref() else {
            return;
        };
        if info.key == 0 || info.weight_cap != u16::MAX || info.passed {
            return;
        }
        let joined = self.shared.groups.get(group).load().members_up_to(info.cap);
        let room = info.cap.saturating_sub(joined);
        if room < 2 {
            // Whoever takes the last place notifies the scheduler, as it would with nothing said.
            return;
        }
        let rank = info.priority.index() as u8;
        if self
            .shared
            .flights
            .open_batch(info.key, rank, info.cap, room)
        {
            self.open_batches.push(info.key);
        }
    }

    /// Take back every word that says a batch is open, at the start of a tick, before the rings
    /// are looked at and before any group is retired: whoever took a place is in a ring by now,
    /// and is attached by this tick; whoever comes from here notifies the scheduler, until the
    /// tick says again which batches are open.
    pub(super) fn close_batches(&mut self) {
        for key in self.open_batches.drain(..) {
            self.shared.flights.close_batch(key);
        }
    }

    /// When the linger of `group` is up, if it is a batch still lingering to grow: one with
    /// room, for another member under its cap and for more weight under its weight cap, stamped
    /// as it was attached, whose linger has not run out. A batch attached while the policy let
    /// none linger was not stamped, and does not linger.
    pub(super) fn lingers_until(
        &self,
        group: u16,
        (cap, weight_cap): (u16, u16),
        since: Option<u64>,
        linger: u64,
        now: &mut Now<'_>,
    ) -> Option<u64> {
        if linger == 0 {
            return None;
        }
        let expiry = since?.saturating_add(linger);
        let word = self.shared.groups.get(group).load();
        (word.open().batches()
            && word.members_up_to(cap) < cap
            && word.weight() < weight_cap
            && now.nanos(&self.shared) < expiry)
            .then_some(expiry)
    }
}
