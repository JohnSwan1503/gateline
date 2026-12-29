//! Acquires the scheduler serves with no group: the sole waiter it settles, and the line and the
//! rings it opens as a tick ends.

use std::collections::VecDeque;

use super::{
    Attempt,
    Core,
    LOOKS,
    RunBy,
    clock::Now,
    hand_over,
    nanos,
    pop,
};
use crate::{
    acquire,
    acquire::{
        Settled,
        hand_slot,
        leave_sole_waiter,
    },
    profile::{
        Access,
        Priority,
    },
    queue::Entry,
    request::State,
    status::queued_bit,
    sync::{
        Ordering,
        fence,
    },
};

impl<Req, Res> Core<Req, Res> {
    /// The acquire at `index` waited as the sole waiter, and has just been attached at
    /// `priority`: its group goes to the front of that rank. A waiter writes itself in only
    /// while the scheduler sleeps with no notification, no rank marked and the exclusive state
    /// open (see [`acquire`](crate::acquire)), so nothing the rings have held since, and
    /// nothing left waiting at any rank, came before it: whatever stands in its rank's queue
    /// was pushed as it came or after, or is a batch that lingers to grow, which anything may
    /// pass. And every tick takes the waiter, so nothing is attached in a tick before the one
    /// that attaches it.
    pub(super) fn put_first(&mut self, priority: Priority, index: u16) {
        if self.lined.is_some() {
            // It wrote itself in and has yet to find its rank marked, behind whoever is in line.
            return;
        }
        let queue = &mut self.waiting[priority.index()];
        if let Some(&group) = queue.back()
            && self.groups[group as usize]
                .as_ref()
                .is_some_and(|info| info.leader == index)
        {
            queue.pop_back();
            queue.push_front(group);
        }
    }

    /// Does nothing wait for a slot, no exclusive job hold exclusive, and no rank stand marked
    /// queued for acquires? Then a tick has nothing to send, nothing timed, and no mark to
    /// clear.
    #[inline]
    pub(super) fn quiet(&self) -> bool {
        self.queued == 0 && self.nothing_waits()
    }

    /// Does nothing wait for a slot, and no exclusive job hold exclusive? Ranks may stand marked
    /// all the same, for what waited until a moment ago.
    #[inline]
    pub(super) fn nothing_waits(&self) -> bool {
        self.exclusive.is_none() && self.waiting.iter().all(VecDeque::is_empty)
    }

    /// Nothing waits with this scheduler, and ranks stand marked: clear them. `true` if nothing was
    /// pushed meanwhile that rests on one of those marks; see [`acquire::unmark`].
    #[cold]
    #[inline(never)]
    pub(super) fn clear_marks(&mut self) -> bool {
        let stale = self.queued | self.shared.status.load().queued();
        self.queued = 0;
        stale == 0
            || !acquire::unmark(&self.shared.status, stale, |priority| {
                self.consumer.peek_from(priority).is_some()
            })
    }

    /// Close the line, if it is open, before a slot is given to anybody here: the groups of the
    /// acquires that were handed their slots are forgotten, from the front of their rank's
    /// queue, and the rest wait there as they did. One swap.
    #[inline]
    pub(super) fn close_line(&mut self) {
        if self.lined.is_some() {
            let claimed = self.shared.line.close();
            self.settle_line(claimed);
            self.lined = None;
            self.settled = 0;
        }
    }

    /// Close the rings that are open, before anything is popped, and look at the marks again: while
    /// a ring was open, whoever gave a slot back to nobody cleared them. One `fetch_and` each, a
    /// fence and a load. `true` if any was open.
    ///
    /// The fence pairs with that of whoever clears them, `acquire::give_back_unmarked`: either
    /// this finds them gone, or that finds the ring closed, and puts them back.
    #[inline]
    pub(super) fn close_rings(&mut self) -> bool {
        if self.opened == 0 {
            return false;
        }
        for priority in [Priority::Critical, Priority::Interactive] {
            if self.opened & queued_bit(priority) != 0 {
                self.consumer.close(priority);
            }
        }
        self.opened = 0;
        fence(Ordering::SeqCst);
        self.queued = self.shared.status.load().queued();
        true
    }

    /// As a tick begins: forget whoever has been handed a slot along the line since the last, and
    /// close it if that was everyone. One load.
    #[inline]
    pub(super) fn look_along_line(&mut self) {
        let Some(priority) = self.lined else {
            return;
        };
        let claimed = self.shared.line.claimed();
        self.settle_line(claimed);
        if self.waiting[priority.index()].is_empty() {
            self.close_line();
        }
    }

    /// `claimed` of the line's acquires have been handed their slots by now: forget the groups of
    /// those not forgotten yet.
    #[inline]
    fn settle_line(&mut self, claimed: usize) {
        let Some(priority) = self.lined else {
            return;
        };
        for _ in self.settled..claimed {
            let group = self.waiting[priority.index()]
                .pop_front()
                .expect("the line is the front of its rank's queue");
            self.forget(group);
        }
        self.settled = claimed;
    }

    /// Claim a group. There is one for every request, and an acquire handed its slot along the line
    /// may have asked again already, while the group that kept its place still stands: so if none
    /// is free, those are forgotten first.
    #[inline]
    pub(super) fn claim_group(&mut self) -> Option<u16> {
        if let Some(group) = self.shared.groups.claim_alone() {
            return Some(group);
        }
        let claimed = self.shared.line.claimed();
        self.settle_line(claimed);
        self.shared.groups.claim_alone()
    }

    /// Forget `group`, the place an acquire kept in the queue: its request is somebody else's to
    /// see through, or has been. Nobody else ever knew of the group.
    #[inline]
    pub(super) fn forget(&mut self, group: u16) {
        let gone = self.groups[usize::from(group)]
            .take()
            .expect("a waiting group stands");
        debug_assert!(gone.bare && gone.started_at.is_none());
        self.counters.waits_no_longer(gone.priority);
        self.shared.groups.release_alone(group);
    }

    /// Open the line, as a tick ends with work left waiting: the acquires at the front of the most
    /// urgent rank that waits, in order, for whoever gives a slot back to hand it to. As far as
    /// they go: up to the first group that is anything but an acquire of the same weight.
    ///
    /// `overdue` says that background work goes before interactive work for now, and waits: then
    /// the next slot is not the line's. Nor is there a line while an exclusive job drains or
    /// runs.
    #[inline]
    pub(super) fn open_line(&mut self, overdue: bool) {
        if overdue || self.exclusive.is_some() || self.shared.clock.get().is_none() {
            return;
        }
        let Some(priority) = [Priority::Critical, Priority::Interactive]
            .into_iter()
            .find(|priority| !self.waiting[priority.index()].is_empty())
        else {
            return;
        };
        let line = &self.shared.line;
        let (mut end, mut weight) = (0, 0);
        for &group in self.waiting[priority.index()].iter().take(line.capacity()) {
            let Some(info) = self.live(group, priority).filter(|info| info.bare) else {
                break;
            };
            let weighs = self.shared.requests.get(info.leader).weight();
            if end == 0 {
                weight = weighs;
            } else if weighs != weight {
                break;
            }
            line.put(end, info.leader);
            end += 1;
        }
        if end == 0 {
            return;
        }
        // Whoever is handed a slot in line has nobody of its rank before it, and the ring behind
        // the line holds whoever comes next: as long as the line takes in all that wait here.
        let goes_on = end == self.waiting[priority.index()].len();
        self.openings += 1;
        line.open(end, priority, weight, goes_on, self.openings);
        self.lined = Some(priority);
        for rank in [Priority::Critical, Priority::Interactive] {
            if self.waiting[rank.index()].is_empty() || rank == priority && goes_on {
                self.consumer.open(rank);
                self.opened |= queued_bit(rank);
            }
        }
        // What was pushed since this tick looked may come before the line. Then there is
        // another tick to come at once, and that one opens it; see `Shared::notify_pushed`.
        fence(Ordering::SeqCst);
        if self.shared.park_state.is_notified() {
            self.close_rings();
            self.close_line();
        }
    }

    /// Is the request `entry` names, popped or adopted at `priority`, an acquire or the leader
    /// of a flight, and one the scheduler would simply hold until a slot came: interactive or
    /// critical, under a driver, with no exclusive job and no more than one group waiting?
    /// Then it may be all that waits, or come to be, and is not attached out of hand; see
    /// `settle_sole`. One load says no for anything that is not an acquire, which is nearly
    /// everything a tick pops, and a pool with several groups waiting comes no further than
    /// their count. The entry may be stale, and the rest is asked of the request itself there.
    #[inline]
    pub(super) fn sole(&self, priority: Priority, entry: Entry) -> bool {
        self.shared.requests.get(entry.index).grant().sole()
            && priority >= Priority::Interactive
            && self.exclusive.is_none()
            && self.waiting() <= 1
            && self.shared.clock.get().is_some()
    }

    /// An acquire has been popped at `priority` while one group waits ahead of it and nothing
    /// else: a caller's own, an acquire's or a flight's, at that priority or above. If the
    /// acquire is all that was pushed, that group is tried now, and `true` if it went: the
    /// acquire is then all that waits, and `settle_sole` may leave it in the sole waiter's place.
    ///
    /// Two callers that share a slot rest on slots handed from hand to hand, one of them
    /// waiting as the sole waiter ([`acquire`](crate::acquire)). Once both waited with the
    /// scheduler, nothing took them back there: whoever gave the slot up and asked again
    /// found the other's rank marked, queued behind it, and was attached by the tick that
    /// would have granted the other, while that one still waited. So there were always two,
    /// and every slot went through a group.
    ///
    /// Nothing is passed by this. The group that waits came before the acquire, which was
    /// popped from a ring and not adopted from the sole waiter's place, and it waits at the
    /// acquire's priority or a higher one; nobody stands in the sole waiter's place. The take
    /// is the one the pass would have made a moment later, and gives way to more urgent work
    /// that has queued as that one does; if it finds no slot the group goes back where it was,
    /// and the pass tries it again.
    ///
    /// Only if no ring holds anything else: one more entry is popped to see, and waits in
    /// `behind` to be attached in its turn. With more to attach the acquire would not be left
    /// in the place, and the pass sends the group as soon.
    ///
    /// The rank that group was marked at stays marked, with nothing waiting there any more:
    /// `served` says so, to `settle_sole`, which asks this of an acquire popped while something
    /// waits, and clears the marks before it looks for a slot.
    ///
    /// Not while [the line](crate::acquire::Line) is open: the one group that waits is in
    /// it then, and whoever gives a slot back may be handing it that slot at this instant. A
    /// tick gives nobody in line a slot before it has closed the line, and this is before
    /// that; the acquire is attached behind the group, and goes into the line the tick opens
    /// next. Out of line.
    #[cold]
    #[inline(never)]
    fn serve_one_ahead(
        &mut self,
        priority: Priority,
        left: &mut [usize; 4],
        behind: &mut Option<(Priority, Entry)>,
        now: &mut Now<'_>,
    ) -> bool {
        if self.exclusive.is_some()
            || self.lined.is_some()
            || self.waiting() != 1
            || self.shared.sole_waiter.waiter() != 0
        {
            return false;
        }
        let Some((ahead, group)) = Priority::ALL.into_iter().find_map(|rank| {
            let group = *self.waiting[rank.index()].front()?;
            Some((rank, group))
        }) else {
            return false;
        };
        let Some(info) = self.live(group, ahead) else {
            return false;
        };
        let (room, since) = ((info.cap, info.weight_cap), info.since);
        if !info.caller_runs || info.exclusive || ahead < priority {
            return false;
        }
        let linger = nanos(self.policy.batch_linger);
        if self
            .lingers_until(group, room, since, linger, now)
            .is_some()
        {
            return false;
        }
        if behind.is_none() {
            *behind = pop(&mut self.consumer, left);
        }
        if behind.is_some() {
            return false;
        }
        self.waiting[ahead.index()].pop_front();
        match self.attempt(group, ahead, false, now) {
            Attempt::Dispatched(work, RunBy::FlightLeader) => self.hand_flight(work, now),
            Attempt::Dispatched(work, runs) => {
                debug_assert!(runs == RunBy::Caller, "a caller's own group");
                hand_over(&self.shared, work, true, &mut |work| {
                    unreachable!("{work:?}: its caller runs it")
                });
            }
            // An acquire's own place in the queue, forgotten as it has its slot.
            Attempt::Handed {
                index,
                slot,
                weight,
            } => {
                probe!(Dispatched);
                if !hand_slot(&self.shared, index, slot) {
                    // Its caller gave up first, and it is finished: the slot goes back, for
                    // the acquire behind it to take.
                    self.shared.slots.release(slot);
                    self.shared.status.release(weight);
                }
            }
            Attempt::Reject | Attempt::Blocked => {
                self.waiting[ahead.index()].push_front(group);
                return false;
            }
        }
        self.early += 1;
        self.served = self.queued;
        true
    }

    /// An acquire that is the only thing waiting is not attached: it leads no group anybody
    /// joins, and with nothing to order it against, a group would only be something to retire.
    /// It is handed a slot now, bare, if the pool admits it, as the fast path would have taken
    /// one; and if there is none, it is left in the sole waiter's place
    /// ([`acquire`](crate::acquire)), where whoever gives a slot back hands it that slot with
    /// no tick. Either way its permit, when it comes, is as one the fast path took, and gives
    /// its slot back, or on, without the scheduler. So a pool with one waiter at a time comes
    /// to rest there whatever went before, and the scheduler sleeps.
    ///
    /// Only if nothing waits with the scheduler ([`nothing_waits`](Core::nothing_waits)),
    /// or one group did that has just gone ([`serve_one_ahead`](Core::serve_one_ahead)).
    /// Ranks may stand marked all the same, for whoever waited until a moment ago, in line or
    /// in a group: those marks are cleared here, before the look for a slot. That is asked
    /// here and not where the entry is popped, so the loop that attaches is as it would be
    /// without it. And only if nothing else is to be attached in this tick: one more entry is
    /// popped to see, and waits in `behind` while the acquire is attached first, in the order
    /// they came; and nobody may be waiting as the sole waiter, who came before an acquire
    /// that was pushed.
    ///
    /// `true` if the acquire has its slot or waits as the sole waiter. `false` if it is the
    /// scheduler's to attach after all: one of two; stale, cancelled, exclusive, or work the
    /// policy will not take; the leader of a flight that was moved up past its own priority,
    /// which waits on a group at the priority its word says, as the scheduler orders it; or not
    /// something a slot given back would serve, with the floor over it or more weight in flight
    /// than one holder leaving would clear, which the scheduler waits out as it always has; or
    /// a request that found the place taken, or a rank marked as it was left there.
    ///
    /// A slot may go back while this looks, and be gone again by the next look: whoever gave
    /// it back takes it again, since nothing is marked as waiting. An acquire attached for that
    /// would wait in a group with its rank marked, and the acquire that came next would find
    /// the mark and be attached behind it. With two tasks for one slot that is every handover
    /// through the scheduler for as long as they both keep asking, and it was seen: three
    /// times in 1,340 runs of two tasks on two processors, each from one such look. So it
    /// judges by the word that rejected its take, not by a later one, and when a slot goes
    /// back as the acquire is left in the place, it tries again, [`LOOKS`] times before it
    /// attaches the acquire.
    #[inline(never)]
    pub(super) fn settle_sole(
        &mut self,
        priority: Priority,
        entry: Entry,
        adopted: bool,
        left: &mut [usize; 4],
        behind: &mut Option<(Priority, Entry)>,
        now: &mut Now<'_>,
    ) -> bool {
        // Alone, or behind one group that goes now. That is not asked of the waiter adopted
        // from the sole waiter's place, which came before whatever waits.
        if !self.nothing_waits() && (adopted || !self.serve_one_ahead(priority, left, behind, now))
        {
            return false;
        }
        if behind.is_none() {
            *behind = pop(&mut self.consumer, left);
        }
        if behind.is_some() || self.shared.sole_waiter.waiter() != 0 {
            return false;
        }
        let node = self.shared.requests.get(entry.index);
        let Some((word, State::Queued)) = node.state_for(entry.generation) else {
            return false;
        };
        let profile = word.profile();
        if word.history().cancelled()
            || profile.priority() != priority
            || matches!(profile.access(), Access::Exclusive)
            || !self.policy.accepts(profile)
            || !node.grant().sole()
            || self.moved_up(entry.index, priority)
        {
            return false;
        }
        // The marks of whoever waited before would keep it out of the place, and whoever gives a
        // slot back from handing it on.
        if !self.clear_marks() {
            return false;
        }
        let weight = self.shared.requests.get(entry.index).weight();
        let limit = self.policy.limit(priority);
        for _ in 0..LOOKS {
            let rejected = match self.shared.status.take(priority, weight, limit) {
                Ok(prior)
                    if prior.queued() & !queued_bit(priority) != 0
                        && self.owed_ahead(prior, weight, priority) =>
                {
                    // Something more urgent has queued since the look at the rings: this one
                    // is attached, and the pass orders the two.
                    return false;
                }
                Ok(_) => {
                    if let Some(slot) = self.shared.slots.claim() {
                        if !hand_slot(&self.shared, entry.index, slot) {
                            // Its caller gave up first, and it is finished: the slot goes back.
                            self.shared.slots.release(slot);
                            self.shared.status.release(weight);
                        }
                        return true;
                    }
                    // Counted, but no index free at this instant: a releaser between its two
                    // moves.
                    self.shared.status.release(weight);
                    continue;
                }
                Err(rejected) => rejected,
            };
            // Would a slot given back serve it? By the pool that rejected the take.
            if rejected.busy() == 0
                || rejected.weight() < u32::from(weight)
                || !rejected.released(weight).admits(priority, limit)
            {
                return false;
            }
            match leave_sole_waiter(
                &self.shared,
                entry.index,
                priority,
                weight,
                entry.generation,
                queued_bit(priority) | self.served,
            ) {
                Settled::SoleWaiter => return true,
                // A slot went back in between, and the acquire is out of the place again.
                Settled::Room => {}
                Settled::Queue => return false,
            }
        }
        false
    }
}
