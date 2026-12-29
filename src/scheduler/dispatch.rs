//! Giving waiting groups slots: most urgent first, the exclusive job once the pool has drained, and
//! what is rejected for want of room.

use std::time::Instant;

use super::{
    Attempt,
    Core,
    Dispatch,
    GroupInfo,
    RunBy,
    clock::Now,
    each_member,
    hand_over,
    nanos,
    reject,
};
use crate::{
    acquire,
    acquire::hand_slot,
    pool::sent_with,
    profile::{
        Priority,
        Sharing,
    },
    status::{
        ExclusiveState,
        PoolStatus,
        queued_bit,
    },
};

impl<Req, Res> Core<Req, Res> {
    /// Give waiting groups slots, most urgent first, background first when it has waited long
    /// enough. Each queue is scanned in order: stale entries go as they are met, a batch that
    /// lingers to grow is passed over, and the scan stops at the first group that cannot take a
    /// slot. The scan pops the front and puts back what it keeps, so nothing is removed from
    /// the middle and a warm scheduler allocates nothing. Returns how many were dispatched, and
    /// when to look again if nothing notifies the scheduler.
    pub(super) fn dispatch_waiting(
        &mut self,
        now: &mut Now<'_>,
        dispatch: &mut dyn FnMut(Dispatch),
    ) -> (usize, Option<Instant>) {
        // A rank a submission marked for itself, having found no room
        // (`Shared::waits_unseen`), is this scheduler's to clear from here, as one it
        // marked: when nothing waits at it.
        self.queued |= self.shared.status.load().queued();
        if self.quiet() {
            // Nothing to send, nothing timed, and no mark to clear.
            return (0, None);
        }
        let mut dispatched = 0;
        let mut next = None;
        dispatched += self.drive_exclusive(now, dispatch, &mut next);
        let mut exclusive_active = self.shared.status.load().exclusive() != ExclusiveState::Open;
        let starvation_timeout = nanos(self.policy.starvation_timeout);
        let overdue = self.oldest_background().is_some_and(|since| {
            now.nanos(&self.shared) >= since.saturating_add(starvation_timeout)
        });
        let order = if overdue {
            [
                Priority::Critical,
                Priority::Background,
                Priority::Interactive,
                Priority::BestEffort,
            ]
        } else {
            [
                Priority::Critical,
                Priority::Interactive,
                Priority::Background,
                Priority::BestEffort,
            ]
        };
        let linger = nanos(self.policy.batch_linger);
        // What waits below this is rejected, not held: the lowest priority, which nothing is
        // below, unless the pool sheds.
        let shed = self.shed_floor();
        // The ranks left with a group waiting for a slot, to mark queued in the pool status.
        let mut blocked = 0;
        self.held = 0;
        for priority in order {
            let queue = priority.index();
            // An overdue background group goes before interactive work; see `ranks`.
            let overdue_here = overdue && priority == Priority::Background;
            // What stays, a lingering batch or the first group that cannot go, is parked in
            // the scratch and put back in front of the rest at the end, in order.
            while let Some(group) = self.waiting[queue].pop_front() {
                let Some(info) = self.live(group, priority) else {
                    continue;
                };
                let (exclusive, since) = (info.exclusive, info.since);
                let room = (info.cap, info.weight_cap);
                if priority < shed {
                    // Shed: whatever it is, a batch that lingers or an exclusive job that has
                    // yet to begin its drain, it is not kept waiting for a floor to come down.
                    self.reject_group(group, shed);
                    continue;
                }
                if exclusive {
                    if self.exclusive.is_some() || exclusive_active {
                        let ranks = self.ranks(priority, overdue_here);
                        blocked |= ranks;
                        self.mark(ranks);
                        self.scratch.push_back(group);
                        break;
                    }
                    self.exclusive = Some((group, now.get()));
                    exclusive_active = true;
                    self.shared.status.begin_drain();
                    self.counters.exclusive_drain();
                    dispatched += self.drive_exclusive(now, dispatch, &mut next);
                    continue;
                }
                if let Some(expiry) = self.lingers_until(group, room, since, linger, now) {
                    // Lingering to let the batch grow; the queue behind it is not.
                    sooner(&mut next, self.shared.at(expiry));
                    self.scratch.push_back(group);
                    self.open_batch(group);
                    continue;
                }
                let mut attempt = self.attempt(group, priority, exclusive_active, now);
                let mut ranks = queued_bit(priority);
                let again = match attempt {
                    // Marked just now. A release before the mark is in the pool status already,
                    // and one after it notifies the scheduler if the slot could serve this
                    // group; look once more, for the first kind.
                    Attempt::Blocked => {
                        ranks = self.ranks(priority, overdue_here);
                        self.mark(ranks)
                    }
                    // Best-effort work found no room. An acquire made without the scheduler
                    // adds before it looks and undoes what it should not have taken, so the
                    // count may have been one over for that moment: look once more before
                    // rejecting the work. An acquirer stopped between its add and its undo for
                    // longer still rejects it.
                    Attempt::Reject => true,
                    Attempt::Dispatched(..) | Attempt::Handed { .. } => false,
                };
                if again {
                    attempt = self.attempt(group, priority, exclusive_active, now);
                }
                match attempt {
                    Attempt::Dispatched(work, RunBy::FlightLeader) => {
                        self.hand_flight(work, now);
                        dispatched += 1;
                    }
                    Attempt::Dispatched(work, runs) => {
                        hand_over(&self.shared, work, runs == RunBy::Caller, dispatch);
                        dispatched += 1;
                        // Overdue background work that goes while interactive work waits
                        // went ahead of it. Not asked of a flight above: none waits as
                        // background work ([`leads_flights`](Core::leads_flights)).
                        if overdue_here {
                            self.counters.overdue_went();
                        }
                    }
                    Attempt::Handed {
                        index,
                        slot,
                        weight,
                    } => {
                        probe!(Dispatched);
                        if !hand_slot(&self.shared, index, slot) {
                            // Its caller gave up first, and it is finished: the slot goes back,
                            // and a group passed over in this tick may want it.
                            self.shared.slots.release(slot);
                            self.shared.status.release(weight);
                            self.shared.park_state.notify();
                        }
                        dispatched += 1;
                        if overdue_here {
                            self.counters.overdue_went();
                        }
                    }
                    // Best-effort work, which leads no flight: nobody joined it to be shed.
                    Attempt::Reject => self.reject_group(group, Priority::BestEffort),
                    Attempt::Blocked => {
                        blocked |= ranks;
                        self.held |= queued_bit(priority);
                        self.scratch.push_back(group);
                        self.notify_if_room(priority, exclusive_active);
                        break;
                    }
                }
            }
            while let Some(group) = self.scratch.pop_back() {
                self.waiting[queue].push_front(group);
            }
        }
        // Ranks marked before and with nothing waiting at them now: clear them, so acquires at
        // those ranks may go again, and releases stop notifying the scheduler for them.
        let stale = self.queued & !blocked;
        if stale != 0 {
            self.queued &= !stale;
            // A submission that marked one of those ranks for itself, and did not notify the
            // scheduler, may be in the rank's ring unseen: then tick again for it.
            if acquire::unmark(&self.shared.status, stale, |priority| {
                self.consumer.peek_from(priority).is_some()
            }) {
                self.shared.park_state.notify();
            }
        }
        // Background work still waiting after all that: when its starvation timeout runs out is
        // timed.
        if let Some(since) = self.oldest_background() {
            let deadline = since.saturating_add(starvation_timeout);
            if now.nanos(&self.shared) < deadline {
                sooner(&mut next, self.shared.at(deadline));
            }
        }
        self.open_line(overdue && !self.waiting[Priority::Background.index()].is_empty());
        (dispatched, next)
    }

    /// The groups counted as waiting are the groups that wait: a look at every group, for
    /// the end of every tick a test makes.
    #[cfg(all(test, feature = "metrics"))]
    pub(super) fn check_waiting(&self) {
        let mut waiting = [0u16; 4];
        for info in self.groups.iter().flatten() {
            if info.started_at.is_none() {
                waiting[info.priority.index()] += 1;
            }
        }
        assert_eq!(
            self.counters.waiting(),
            waiting,
            "the count of groups that wait"
        );
    }

    /// The priority below which what waits is rejected: the pool's floor, if whoever raised
    /// it said to shed what is below it ([`Pool::shed_below`](crate::Pool::shed_below)), and
    /// otherwise the lowest priority, which nothing is below. One load of a byte nothing
    /// writes but the raising and lowering of the floor, and the pool status only if it is up:
    /// work is shed only where both say so; see [`Shared::is_shed`].
    ///
    /// [`Shared::is_shed`]: crate::pool::Shared::is_shed
    fn shed_floor(&self) -> Priority {
        let byte = self
            .shared
            .shed_floor
            .load(core::sync::atomic::Ordering::Relaxed);
        if byte == 0 {
            return Priority::BestEffort;
        }
        let shed = Priority::ALL[byte.count_ones() as usize];
        shed.min(self.shared.status.load().floor())
    }

    /// The group, if it still waits in `priority`'s queue. An entry is stale, and `None`, once
    /// its group is gone, has started, or has moved up to a higher queue.
    pub(super) fn live(&self, group: u16, priority: Priority) -> Option<&GroupInfo> {
        self.groups[group as usize]
            .as_ref()
            .filter(|info| info.started_at.is_none() && info.priority == priority)
    }

    /// Send the exclusive group that began the drain, if it has not started, once the ordinary
    /// count has drained or the policy's drain timeout has run out, in which case it goes
    /// beside the stragglers. Returns how many were dispatched, and notes the drain deadline in
    /// `next` while it waits.
    fn drive_exclusive(
        &mut self,
        now: &mut Now<'_>,
        dispatch: &mut dyn FnMut(Dispatch),
        next: &mut Option<Instant>,
    ) -> usize {
        let Some((group, draining_since)) = self.exclusive else {
            return 0;
        };
        if self.groups[group as usize]
            .as_ref()
            .is_none_or(|info| info.started_at.is_some())
        {
            return 0;
        }
        let status = self.shared.status.load();
        if status.exclusive() == ExclusiveState::Draining
            && status.busy() != 0
            && now.get().saturating_duration_since(draining_since) < self.policy.drain_timeout
        {
            sooner(next, draining_since.checked_add(self.policy.drain_timeout));
            return 0;
        }
        // Drained, out of drain timeout, or held already and short of a slot index last time.
        if status.exclusive() == ExclusiveState::Draining && status.busy() != 0 {
            self.counters.drain_timeout();
        }
        self.shared.status.hold_exclusive();
        match self.start_group(group, now, true, false) {
            Some((work, runs)) => {
                debug_assert!(runs != RunBy::FlightLeader, "no flight is exclusive");
                hand_over(&self.shared, work, runs == RunBy::Caller, dispatch);
                1
            }
            None => 0,
        }
    }

    /// Try to send `group`, waiting at `priority`: take an ordinary slot, with the weight the
    /// group has gathered, or a bypass one past the exclusive state if the policy lets the
    /// leader's profile past, then a slot index. An ordinary slot that is owed to work ahead of
    /// this is not taken; see [`owed_ahead`](Core::owed_ahead).
    pub(super) fn attempt(
        &mut self,
        group: u16,
        priority: Priority,
        exclusive_active: bool,
        now: &mut Now<'_>,
    ) -> Attempt {
        let leader = self.groups[group as usize]
            .as_ref()
            .expect("a waiting group stands")
            .leader;
        let profile = self.shared.requests.get(leader).word().load().profile();
        // Settled: only this thread adds weight to a group, and none once it starts.
        let weight = self.shared.groups.get(group).load().weight();
        let taken: Result<bool, ()> = if exclusive_active {
            if self.policy.bypasses_exclusive(profile) {
                self.shared
                    .status
                    .take_bypass(self.policy.bypass_slots)
                    .map(|_| true)
                    .map_err(|_| ())
            } else {
                Err(())
            }
        } else {
            match self
                .shared
                .status
                .take(priority, weight, self.policy.limit(priority))
            {
                // One test of the word the take returned: a rank this pass has left waiting
                // is marked in it, and so is one that an acquire has queued at since.
                Ok(prior)
                    if prior.queued() & !queued_bit(priority) != 0
                        && self.owed_ahead(prior, weight, priority) =>
                {
                    // Given back. Best-effort work waits too, where with no room it would be
                    // rejected: there was room, and the tick after this one says whose.
                    return Attempt::Blocked;
                }
                Ok(_) => Ok(false),
                Err(_) => Err(()),
            }
        };
        match taken {
            // An acquire leads no group anybody joins, so its slot is handed to it bare, and it
            // gives the slot back, or on, without the scheduler.
            Ok(false)
                if self.groups[group as usize]
                    .as_ref()
                    .is_some_and(|info| info.bare) =>
            {
                let Some(slot) = self.shared.slots.claim() else {
                    self.shared.status.release(weight);
                    return Attempt::Blocked;
                };
                self.forget(group);
                Attempt::Handed {
                    index: leader,
                    slot,
                    weight,
                }
            }
            Ok(bypass) => match self.start_group(group, now, false, bypass) {
                Some((dispatch, runs)) => Attempt::Dispatched(dispatch, runs),
                None => {
                    // No slot index after all: give the count back and wait.
                    if bypass {
                        self.shared.status.release_bypass();
                    } else {
                        self.shared.status.release(weight);
                    }
                    Attempt::Blocked
                }
            },
            Err(()) if priority == Priority::BestEffort && !exclusive_active => Attempt::Reject,
            Err(()) => Attempt::Blocked,
        }
    }

    /// A take for work at `priority` has just counted a slot, of `weight`, in a pool that was
    /// `prior`, and `prior` shows another rank marked. Is the slot owed to work ahead of this
    /// ([`acquire::owed_ahead`])? Then it is given back here, and `true`.
    ///
    /// A pass tries the ranks in order, and a take reads the pool as it is then. So a slot given
    /// back while the pass goes on is found by whichever rank is tried next, though a rank
    /// tried a moment before, and left waiting for want of exactly that slot, comes first: one
    /// of `held` that `prior`, the pool the take found, would have admitted.
    ///
    /// And an acquire that has queued since this tick attached is in its ring, unseen, and may
    /// be more urgent than anything the pass holds. It marked its rank as it queued
    /// ([`acquire::push_marked`]), so `prior` shows that rank marked; a mark may also be one
    /// this scheduler has yet to clear, so the rank's ring is looked at, where its consumer
    /// reads it, and only an entry there holds the slot.
    ///
    /// Either way the work that found the slot stays where it waits, its caller notifies the
    /// scheduler since there is room, and the tick that follows attaches what was pushed and
    /// tries every rank in order, with the slot there to find.
    ///
    /// Judged by `prior`, the one word the take was decided by, so that a slot that went back
    /// and one that is counted here are the same slot: a rank whose share or weight limit still
    /// keeps its work out holds nothing back, as an overdue background group that cannot go
    /// holds back no interactive work.
    ///
    /// Out of line, and asked only if `prior` shows a rank marked that is not this work's own:
    /// a pool with work waiting at one priority, or none, tests the word it has in hand and
    /// comes no further. What has queued without marking its rank is not seen here: a
    /// submission pushed while the scheduler was awake, which waits in its ring for the next
    /// tick as it always has.
    #[cold]
    #[inline(never)]
    pub(super) fn owed_ahead(&self, prior: PoolStatus, weight: u16, priority: Priority) -> bool {
        let owed = acquire::owed_ahead(
            prior,
            priority,
            self.held,
            |ahead| self.policy.limit(ahead),
            |ahead| self.consumer.peek_from(ahead).is_some(),
        );
        if owed {
            self.shared.status.release(weight);
        }
        owed
    }

    /// When the background group at the front of its queue began to count its starvation
    /// timeout, in nanoseconds since the pool began, dropping stale entries ahead of it. Every
    /// background group is stamped, as it is attached or as it becomes background, so `None` is
    /// an empty queue.
    fn oldest_background(&mut self) -> Option<u64> {
        let priority = Priority::Background;
        let queue = priority.index();
        while let Some(&group) = self.waiting[queue].front() {
            if let Some(info) = self.live(group, priority) {
                debug_assert!(info.since.is_some(), "background work is timed");
                return info.since;
            }
            self.waiting[queue].pop_front();
        }
        None
    }

    /// Claim a slot index, start the group on it, and describe it for the runner.
    fn start_group(
        &mut self,
        group: u16,
        now: &mut Now<'_>,
        exclusive: bool,
        bypass: bool,
    ) -> Option<(Dispatch, RunBy)> {
        // When it went is read only for the coalesce window, which only a request joining by
        // key asks after: an unkeyed group stamps the pool's epoch rather than read the clock.
        // Read before anything moves, so the group word and the group info never disagree on
        // whether it started, should the clock panic.
        let keyed = self.groups[group as usize]
            .as_ref()
            .is_some_and(|info| info.key != 0);
        let started_at = if keyed { now.get() } else { self.shared.epoch };
        let slot = self.shared.slots.claim()?;
        let Some(info) = self.groups[group as usize].as_mut() else {
            self.shared.slots.release(slot);
            return None;
        };
        let runs = match (info.caller_runs, info.flight) {
            (_, true) => RunBy::FlightLeader,
            (true, false) => RunBy::Caller,
            (false, false) => RunBy::Runner,
        };
        // A group still open to followers as it leaves may take one by its key at any moment,
        // and the scheduler finishes its members as it always has.
        info.runs = runs == RunBy::Runner
            && self.spare
            && !self
                .shared
                .groups
                .get(group)
                .load()
                .open()
                .without(Sharing::Batch)
                .covers(Sharing::Coalesce);
        // Before the word says it started: whoever completes a group reads this once the
        // word has told it so.
        self.shared.heads[usize::from(group)].store(
            sent_with(info.leader, info.last, info.runs),
            core::sync::atomic::Ordering::Relaxed,
        );
        self.shared.groups.get(group).start(slot);
        info.started_at = Some(started_at);
        self.counters.waits_no_longer(info.priority);
        let dispatch = Dispatch {
            group,
            slot,
            leader: info.leader,
            last: info.last,
            exclusive,
            bypass,
        };
        info.sent = Some(dispatch);
        Some((dispatch, runs))
    }

    /// Best-effort work that found no room, or work the pool sheds: the group is abandoned
    /// and each member taken off it and rejected, so it reads as rejected, not done; the
    /// group's progress says it never went. Detaching is the scheduler's alone, and comes
    /// first, so the finish that follows reads rejected.
    ///
    /// Best-effort work leads no flight, but work that is shed may: then the flight is over
    /// before it left, as for a leader found given up. Whoever had joined it is judged by its
    /// own priority, against `shed`, the floor below which the pool rejects: one below it is
    /// rejected here with its leader, and one at it or above is sent back to be attached
    /// afresh, and leads a group of its own.
    pub(super) fn reject_group(&mut self, group: u16, shed: Priority) {
        let Some(gone) = self.groups[group as usize].take() else {
            return;
        };
        self.counters.waits_no_longer(gone.priority);
        if gone.flight {
            self.leading[usize::from(gone.leader)] = 0;
            let shared = &self.shared;
            let key = shared.requests.get(gone.leader).key();
            acquire::shed_on(shared, shared.flights.end(key), shed, |joined| {
                reject(shared, joined);
            });
        }
        self.shared.groups.get(group).finish();
        each_member(&self.shared, gone.leader, gone.last, |member| {
            self.shared.requests.get(member).word().detach();
            reject(&self.shared, member);
        });
        if gone.key != 0 && self.open.remove(gone.key, group) {
            self.shared.flights.unreserve(gone.key);
        }
        self.shared.groups.release_alone(group);
    }
}

/// Keep the earlier of `next` and `at`.
fn sooner(next: &mut Option<Instant>, at: Option<Instant>) {
    if let Some(at) = at {
        *next = Some(next.map_or(at, |next| next.min(at)));
    }
}
