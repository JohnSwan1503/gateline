//! A key's flight, from the scheduler's side: who may lead one, attaching its leader and whoever
//! follows it, and handing the leader its slot.

#[cfg(test)]
use super::clock::Clock;
use super::{
    Core,
    Dispatch,
    GroupInfo,
    LOOKS,
    attach_word,
    clock::Now,
    nanos,
    reattach,
    reject,
};
use crate::{
    acquire,
    flights::{
        CLOSED,
        FlightView,
    },
    group::Group,
    pool::finish,
    profile::{
        Access,
        Priority,
        Sharing,
    },
    request::{
        Request,
        Role,
    },
};

impl<Req, Res> Core<Req, Res> {
    /// Does the request at `index`, whose own priority is `priority`, lead a flight that waits
    /// at a higher one: moved up, for a more urgent request joined to it? One look at its
    /// key's word, for the leader of a flight, and nothing for an acquire.
    #[cold]
    #[inline(never)]
    pub(super) fn moved_up(&self, index: u16, priority: Priority) -> bool {
        let node = self.shared.requests.get(index);
        node.grant().leads_waiting_flight()
            && acquire::moved_up(&self.shared.flights, node.key(), priority)
    }

    /// May a request with this profile lead the flight in its key's slot while it waits for a
    /// slot of the pool? Work that coalesces and does not batch, that the scheduler would
    /// simply hold until a slot came: interactive or critical, not exclusive. Under a driver,
    /// whose clock the callers that join a flight read, and a policy that lets a follower of
    /// every priority join a group in flight. What `acquire::enter_flight` asks of a caller.
    pub(super) fn leads_flights(&self, profile: crate::profile::Profile) -> bool {
        // The clock first: a scheduler ticked by hand has none, and asks nothing more.
        self.shared.clock.get().is_some()
            && profile.sharing() == Sharing::Coalesce
            && profile.priority() >= Priority::Interactive
            && !matches!(profile.access(), Access::Exclusive)
            && self.policy.coalesces_in_flight()
    }

    /// Attach the request at `index`, which leads the flight in its key's slot and found no
    /// slot of the pool: in a group of its own, which is only its place in the queue. The
    /// group names no key and nothing joins it: whoever comes for the key joins the flight,
    /// in its slot, with no tick, or is joined to it by the scheduler ([`follow_flight`]).
    /// When the group is dispatched the slot it took is handed to the leader, whose dispatch is
    /// then as one it formed itself, and the group is forgotten ([`hand_flight`]).
    ///
    /// Queued at the priority the flight's word says it waits at: the leader's, or that of
    /// the most urgent request the scheduler joined to the flight before the leader came
    /// round ([`raise_flight`](Core::raise_flight)).
    ///
    /// [`follow_flight`]: Core::follow_flight
    /// [`hand_flight`]: Core::hand_flight
    #[inline(never)]
    pub(super) fn lead_flight(&mut self, index: u16, word: Request) {
        let group = self.claim_group().expect("a group for every leader");
        let shared = &self.shared;
        let node = shared.requests.get(index);
        shared
            .groups
            .get(group)
            .reset(Group::new(Sharing::Unshared, node.weight()));
        if !attach_word(shared, index, word, Role::Leader, group) {
            // Cancelled at this instant.
            shared.groups.release_alone(group);
            self.abandon(index);
            reject(&self.shared, index);
            return;
        }
        let mut priority = word.profile().priority();
        let seen = shared.flights.look(node.key());
        debug_assert!(
            seen.leader() == index && seen.waits() != 0,
            "it leads, and waits"
        );
        if seen.leader() == index && usize::from(seen.waits()) > priority.index() {
            priority = Priority::ALL[usize::from(seen.waits())];
        }
        self.groups[usize::from(group)] = Some(GroupInfo {
            key: 0,
            cap: u16::MAX,
            weight_cap: node.max_batch_weight(),
            leader: index,
            last: index,
            priority,
            since: None,
            started_at: None,
            exclusive: false,
            caller_runs: true,
            bare: false,
            sent: None,
            flight: true,
            runs: false,
            late: 0,
            passed: false,
        });
        self.leading[usize::from(index)] = group;
        self.waiting[priority.index()].push_back(group);
        self.counters.waits(priority);
    }

    /// The request at `index` led the flight in its key's slot and is rejected before any
    /// group: the flight is over before it left. Its list is closed, and whoever had joined
    /// is sent back to be attached afresh, as if it had found no flight, the first to have
    /// joined first.
    #[cold]
    #[inline(never)]
    pub(super) fn abandon(&mut self, index: u16) {
        let key = self.shared.requests.get(index).key();
        acquire::send_on(&self.shared, self.shared.flights.end(key));
    }

    /// The request at `index`, which the scheduler is attaching under the reservation whose
    /// word is `seen`, finds a flight in its key's slot. If the flight is one it may follow, it
    /// is joined to it as its own caller would have joined it: attached as a follower of no
    /// group, linked, and swapped onto the flight's list, to be responded to and woken by
    /// whoever ends the flight. `true` if the request is decided, joined or rejected. `false`
    /// if the flight is not its to follow, or ended first, and the request leads a group
    /// instead.
    ///
    /// What `join` asks of a group in flight: the same key, whole; work that coalesces; nothing
    /// capped; and the coalesce window of the request's own priority, from the moment the
    /// flight left. A flight whose leader still waits for a slot is joined whatever the window,
    /// as a group that waits is, and moves up to the request's priority if that is higher
    /// ([`raise_flight`](Core::raise_flight)).
    ///
    /// The swap is from a word read under the reservation, and no caller joins a reserved slot,
    /// so it fails only if the flight moved on: its leader came to wait, which is looked for
    /// first; it ended; or it left on a slot somebody gave back, with no tick. A flight that
    /// left is still the flight the reservation showed, since nothing leads in a reserved slot,
    /// and the request is judged again by the moment it left.
    #[inline(never)]
    pub(super) fn follow_flight(
        &mut self,
        mut seen: FlightView,
        key: u64,
        index: u16,
        word: Request,
        now: &mut Now<'_>,
    ) -> bool {
        let shared = &self.shared;
        let node = shared.requests.get(index);
        let profile = word.profile();
        let leader = seen.leader();
        if !seen.has_flight()
            || !profile.sharing().coalesces()
            || node.max_batch_size() != u16::MAX
            || shared.requests.get(leader).key() != key
        {
            return false;
        }
        // Does the flight wait for its slot? Its word says so. If not, it has left, and the
        // moment in the slot is what the window counts from; or its leader has claimed the
        // slot this instant and has yet to learn which, a few instructions.
        let mut looks = 0;
        loop {
            let waits = seen.waits() != 0;
            if !waits {
                let left = shared.flights.since(key);
                if left == CLOSED {
                    looks += 1;
                    if looks > LOOKS {
                        return false;
                    }
                    core::hint::spin_loop();
                    seen = shared.flights.look(key);
                    if !seen.has_flight() {
                        // Over, in that instant.
                        return false;
                    }
                    continue;
                }
                let window = nanos(self.policy.coalesce_window(profile.priority()));
                if now.nanos(shared).saturating_sub(left) > window {
                    return false;
                }
            }
            if !attach_word(shared, index, word, Role::Follower, 0) {
                reject(shared, index);
                return true;
            }
            node.set_next(seen.top());
            match shared.flights.join(key, seen, index) {
                Ok(()) => {
                    // Published: the request is the flight's from here, and may be finished
                    // and its index claimed again at any moment. Nothing more is read of it.
                    self.following[usize::from(index)] = leader;
                    if waits {
                        self.raise_flight(key, seen.joined(index), profile.priority(), now);
                    }
                    return true;
                }
                Err(moved) => {
                    // On no list, and waiting again.
                    node.word().detach();
                    node.set_next(0);
                    if !moved.has_flight() {
                        // The flight ended first.
                        return false;
                    }
                    // It left at that instant, on a slot somebody gave back: the same
                    // flight, since nothing leads here under a reservation, to be judged by its
                    // moment.
                    seen = moved;
                }
            }
        }
    }

    /// For tests: [`follow_flight`](Core::follow_flight) for the request at `index`, by
    /// `seen`, the word a reservation the test took returned. A reservation's word goes stale
    /// when whoever gives a slot back sends the flight off between the reservation and the
    /// join, which no tick by hand can stage.
    #[cfg(test)]
    pub(super) fn follow_under(
        &mut self,
        seen: FlightView,
        key: u64,
        index: u16,
        mut clock: impl Clock,
    ) -> bool {
        let word = self.shared.requests.get(index).word().load();
        let mut now = Now::new(&mut clock);
        self.follow_flight(seen, key, index, word, &mut now)
    }

    /// The group a flight's leader waited on has started: the slot it took is handed to the
    /// leader, as the grant of a dispatch with no group, which the leader ends itself as it
    /// ends one it formed, responding to whoever joined the flight; and the group is forgotten.
    /// The moment the flight left is stamped in its key's slot first, for the coalesce window
    /// of whoever comes from here.
    ///
    /// A leader that gave up while it waited left word, and nobody will run the flight: it
    /// is ended here, its slot given back, and whoever joined reads no response, as the
    /// members of a group whose leader went before its grant do.
    #[inline(never)]
    pub(super) fn hand_flight(&mut self, dispatch: Dispatch, now: &mut Now<'_>) {
        probe!(Dispatched);
        let (leader, group) = (dispatch.leader, dispatch.group);
        self.groups[usize::from(group)] = None;
        self.leading[usize::from(leader)] = 0;
        let shared = &self.shared;
        let weight = shared.groups.get(group).finish().weight();
        shared.groups.release_alone(group);
        let node = shared.requests.get(leader);
        let key = node.key();
        // The leader of no group again, as a caller that leads at once is.
        reattach(node, 0);
        shared.flights.start(key, acquire::stamp(now.nanos(shared)));
        if node
            .grant()
            .grant_flight(dispatch.slot, leader, dispatch.bypass)
        {
            probe!(WakeGrant);
            node.wake();
            return;
        }
        let followers = shared.flights.end(key);
        shared.slots.release(dispatch.slot);
        if dispatch.bypass {
            shared.status.release_bypass();
        } else {
            shared.status.release(weight);
        }
        acquire::finish_flight(shared, leader, key, followers);
        finish(shared, leader);
        // A slot is back that a group passed over in this tick may want.
        shared.park_state.notify();
    }
}
