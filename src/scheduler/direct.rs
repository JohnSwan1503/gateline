//! Direct dispatches the scheduler takes on: one that a request follows by name, and a flight lost
//! with requests that had joined it.

use super::{
    Core,
    Dispatch,
    GroupInfo,
    attach_word,
    clock::Now,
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
    pool::Shared,
    profile::{
        Priority,
        Sharing,
    },
    request::{
        Request,
        Role,
    },
};

impl<Req, Res> Core<Req, Res> {
    /// Give the direct dispatch the request at `leader` leads a group of the scheduler's own,
    /// as it stands, started on its slot with its leader attached, so that an explicit follower
    /// of it has a group to be attached to, and so that it is retired as any group is. Returns
    /// the group.
    ///
    /// For work that shares nothing, whose grant word the scheduler has just marked adopted:
    /// the dispatch stands until the scheduler ends it, since whoever runs it can no longer
    /// end it alone, and puts its end where the scheduler finds it; so the request's fields
    /// are its own, and its grant word keeps its slot. Nothing joins such a group by key.
    #[cold]
    #[inline(never)]
    fn adopt(&mut self, leader: u16) -> u16 {
        probe!(Adopted);
        // Every group has a leader, and no request leads two, so there is one for this leader.
        let group = self.claim_group().expect("a group for every leader");
        let shared = &self.shared;
        let node = shared.requests.get(leader);
        let (slot, runner) = node.grant().adopted_slot();
        let profile = reattach(node, group);
        shared
            .groups
            .get(group)
            .reset(Group::new(Sharing::Unshared, node.weight()));
        shared.groups.get(group).start(slot);
        shared.heads[usize::from(group)]
            .store(u64::from(leader), core::sync::atomic::Ordering::Relaxed);
        let dispatch = Dispatch {
            group,
            slot,
            leader,
            last: leader,
            exclusive: false,
            bypass: false,
        };
        self.groups[usize::from(group)] = Some(GroupInfo {
            key: 0,
            cap: node.max_batch_size(),
            weight_cap: node.max_batch_weight(),
            leader,
            last: leader,
            priority: profile.priority(),
            since: None,
            started_at: Some(shared.epoch),
            exclusive: false,
            caller_runs: !runner,
            bare: false,
            sent: Some(dispatch),
            flight: false,
            runs: false,
            late: 0,
            passed: false,
        });
        self.adopted[usize::from(leader)] = group;
        group
    }

    /// A flight was lost, its leader gone before finishing, after somebody joined: give it a
    /// group of the scheduler's own, as it stands, started on its slot, with its leader and
    /// everyone on its list attached, so that it is led again or ended as any lost group is,
    /// and retired as any group is. Returns the group.
    ///
    /// Its leader closed its list as it went, and left the head of it in its own link, with a
    /// reservation on the key in the scheduler's name, taken before the slot was freed: so no
    /// flight for the key has begun since, the moment this one left is still in the slot, and
    /// the group is named for the key under that reservation, as any group the scheduler leads
    /// for a key is. Each request on the list is attached to the group as a follower, as the
    /// scheduler attaches any follower: one more reader of the leader's cell, whose response it
    /// reads, and a link from the member before. One whose key is not the leader's, two keys
    /// with one tag, is sent back to be attached afresh.
    #[cold]
    #[inline(never)]
    pub(super) fn adopt_lost(&mut self, leader: u16) -> u16 {
        probe!(Adopted);
        let group = self.claim_group().expect("a group for every leader");
        let shared = &self.shared;
        let node = shared.requests.get(leader);
        let (slot, bypass) = node.grant().flight_lost();
        let (key, weight) = (node.key(), node.weight());
        let profile = reattach(node, group);
        shared
            .groups
            .get(group)
            .reset(Group::new(profile.sharing(), weight));
        shared.groups.get(group).start(slot);
        shared.heads[usize::from(group)]
            .store(u64::from(leader), core::sync::atomic::Ordering::Relaxed);
        let left = shared.flights.since(key);
        shared.flights.stamp(key, CLOSED);
        let mut last = leader;
        let mut follower = acquire::reversed(shared, node.next());
        while follower != 0 {
            let follower_node = shared.requests.get(follower);
            let next = follower_node.next();
            if follower_node.key() == key {
                reattach(follower_node, group);
                // SAFETY: for this index's one claim through its leader, which it has not
                // had. The leader is not finished while its group stands.
                unsafe { node.readers().add_unchecked() };
                follower_node.set_leader(leader);
                let _ = shared
                    .groups
                    .get(group)
                    .join(Sharing::Coalesce, u16::MAX, 0, u16::MAX);
                shared.requests.get(last).set_next(follower);
                last = follower;
            } else {
                acquire::send_on(shared, {
                    follower_node.set_next(0);
                    follower
                });
            }
            follower = next;
        }
        self.groups[usize::from(group)] = Some(GroupInfo {
            key,
            cap: u16::MAX,
            weight_cap: node.max_batch_weight(),
            leader,
            last,
            priority: profile.priority(),
            since: None,
            started_at: Some(shared.at(left).unwrap_or(shared.epoch)),
            exclusive: false,
            caller_runs: true,
            bare: false,
            sent: Some(Dispatch {
                group,
                slot,
                leader,
                last: leader,
                exclusive: false,
                bypass,
            }),
            flight: false,
            runs: false,
            late: 0,
            passed: false,
        });
        // One reservation for each key named in the table: the leader's, unless a group the
        // scheduler leads for the key has reserved it already.
        if self.open.get(key).is_some() {
            shared.flights.unreserve(key);
        } else {
            let named = self.open.insert(key, group);
            debug_assert!(named, "a slot for every group");
        }
        group
    }

    /// A request of `priority` has joined the flight `seen` shows in `key`'s slot, which waits
    /// for its slot of the pool; `seen` is the word as it stands, under this scheduler's
    /// reservation. The flight moves up to that priority if it is higher: in its word, and on
    /// the group its leader waits on, if it has come for one.
    ///
    /// The word is what every party goes by. A leader that has yet to come for its place in the
    /// queue is given a group at the priority its word says ([`lead_flight`]). A leader that
    /// waits as the sole waiter, where whoever gives a slot back hands it that slot, is taken
    /// from there by the tick that moved it up and attached at that priority (`settle_sole`),
    /// or finds its word moved up as it comes to rest there, and notifies the scheduler. And a
    /// caller no more urgent than the flight now waits at joins it by the word, with no tick.
    ///
    /// A swap that fails found the flight gone: it left at that instant, on a slot somebody
    /// gave back, or ended, and has nothing to move up.
    ///
    /// [`lead_flight`]: Core::lead_flight
    pub(super) fn raise_flight(
        &mut self,
        key: u64,
        seen: FlightView,
        priority: Priority,
        now: &mut Now<'_>,
    ) {
        let rank = priority.index() as u8;
        if rank <= seen.waits() || !self.shared.flights.raise(key, seen, rank) {
            return;
        }
        match self.leading[usize::from(seen.leader())] {
            0 => {}
            group => self.raise(group, priority, now),
        }
    }

    /// The request at `index`, which the scheduler joined to a flight
    /// ([`follow_flight`](Core::follow_flight)) and which is in no group, was promoted to
    /// `priority`: the flight moves up, if it still waits. Which flight, the scheduler noted
    /// as it joined the request, by its leader; the note may be of a flight that is over,
    /// so the list of the flight the reservation shows is walked for the request first, and the
    /// move is a swap from the word the reservation returned, as for a follower put beside it
    /// ([`follow_beside`](Core::follow_beside)).
    #[cold]
    #[inline(never)]
    pub(super) fn raise_joined(&mut self, index: u16, priority: Priority, now: &mut Now<'_>) {
        let leader = self.following[usize::from(index)];
        let key = self.shared.requests.get(leader).key();
        let seen = self.shared.flights.reserve(key);
        if seen.has_flight()
            && seen.leader() == leader
            && seen.waits() != 0
            && listed(&self.shared, seen.top(), index)
        {
            self.raise_flight(key, seen, priority, now);
        }
        self.shared.flights.unreserve(key);
    }

    /// `index` is an explicit follower of `target`, a request the scheduler joined to the
    /// flight in its key's slot ([`follow_flight`](Core::follow_flight)), which is still
    /// on that flight's list: it will read its leader's response, and nothing says whose yet.
    /// The follower is joined to the same flight, beside it, as one more request on the list
    /// for whoever ends the flight to respond to and wake; with no window, as a follower of a
    /// request in a group has none, and moving a flight that waits up to its own priority. It
    /// keeps its claim on `target`, and the word of it, until whoever ends the flight moves it
    /// to the leader's cell (`acquire::finish_flight`); so a follower that is sent back with a
    /// flight that will not carry it is a follower of `target` still.
    ///
    /// Which flight that is, the scheduler noted as it joined `target`: by its leader, whose
    /// key picks the slot. The note may be of a flight that is over, and the leader's index
    /// another request's by now, leading another flight. So the list of the flight the
    /// reservation shows is walked for `target` first, and the swap that follows is from the
    /// word the reservation returned: it takes only if that flight stood all the while, with
    /// `target` on it.
    ///
    /// If the flight ended first, `target` is getting its response at this instant, on another
    /// thread, or has been handed on to the scheduler, and its entry is on its way: the
    /// follower is pushed again, to be decided by the tick that finds `target` decided.
    #[cold]
    #[inline(never)]
    pub(super) fn follow_beside(
        &mut self,
        index: u16,
        word: Request,
        target: u16,
        now: &mut Now<'_>,
    ) {
        let shared = &self.shared;
        let cancelled = word.history().cancelled();
        if cancelled || !self.policy.accepts(word.profile()) {
            self.rejected[usize::from(index)] = !cancelled;
            reject(shared, index);
            return;
        }
        let node = shared.requests.get(index);
        let leader = self.following[usize::from(target)];
        let key = shared.requests.get(leader).key();
        let seen = shared.flights.reserve(key);
        if seen.has_flight() && seen.leader() == leader && listed(shared, seen.top(), target) {
            if !attach_word(shared, index, word, Role::Follower, 0) {
                // Cancelled at this instant.
                shared.flights.unreserve(key);
                reject(shared, index);
                return;
            }
            node.set_next(seen.top());
            if shared.flights.join(key, seen, index).is_ok() {
                shared.flights.unreserve(key);
                self.rejected[usize::from(index)] = false;
                self.following[usize::from(index)] = leader;
                if seen.waits() != 0 {
                    self.raise_flight(key, seen.joined(index), word.profile().priority(), now);
                }
                return;
            }
            node.word().detach();
            node.set_next(0);
        }
        shared.flights.unreserve(key);
        shared.push(index, word.profile().priority());
    }

    /// For a follower of the request at `owner`, which is attached to no group: the group of
    /// the direct dispatch it leads, adopted here if it is still in flight, or `None` if its
    /// end came first. Work that shares nothing, so its grant word arbitrates; a ticket holds
    /// the request, so the index is still its own.
    #[cold]
    #[inline(never)]
    pub(super) fn adopt_followed(&mut self, owner: u16) -> Option<u16> {
        self.shared
            .requests
            .get(owner)
            .grant()
            .adopt()
            .then(|| self.adopt(owner))
    }
}

/// Is `request` on the list `top` heads, the latest to join first? For the scheduler, of the
/// list a reservation's word shows. The links are read as they stand, and the flight may end
/// meanwhile, its list turned round and its requests claimed again: the answer is good only if
/// a swap from that word then takes, and the walk is no longer than the slab.
fn listed<Req, Res>(shared: &Shared<Req, Res>, top: u16, request: u16) -> bool {
    let mut at = top;
    for _ in 0..shared.requests.capacity() {
        if at == request {
            return true;
        }
        if at == 0 {
            return false;
        }
        at = shared.requests.get(at).next();
    }
    false
}
