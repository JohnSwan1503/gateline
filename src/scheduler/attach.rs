//! Attaching what callers pushed: each request leads a group, joins one, or follows another by
//! name.

use std::time::Duration;

use super::{
    Core,
    GroupInfo,
    adopt_sole_waiter,
    attach_word,
    clock::Now,
    pop,
    reject,
};
use crate::{
    group::Group,
    pool::{
        Shared,
        finish,
        leave,
    },
    profile::{
        Access,
        Priority,
        Sharing,
    },
    queue::Entry,
    request::{
        Request,
        Role,
        State,
    },
};

impl<Req, Res> Core<Req, Res> {
    /// Requests callers have pushed: attach each to a group, or act on its promotion, the most
    /// urgent ring first. Each ring gives a tick at most its share, its capacity: as many as it
    /// can hold, so whatever it held when the tick began, stale entries included, is swept
    /// every tick, whatever the rings above it hold. That is what the rings' sizing asks (see
    /// [`queue`](crate::queue)): a share any smaller lets stale entries build up in a lower
    /// ring, behind live ones that keep using the share above it, until a push finds it full.
    /// Past a share there can only be entries pushed during this tick, a flood refilling the
    /// ring as fast as the tick empties it. Those wait for the next tick, and the park state
    /// makes sure there is one: their producers notify the scheduler after this tick looked,
    /// and so does this.
    pub(super) fn attach_queued(&mut self, now: &mut Now<'_>) {
        let mut left = self.shares;
        // An entry popped to see whether an acquire was all there was to attach, which waits
        // its turn behind that acquire.
        let mut behind = None;
        // Whether the acquire that waits as the sole waiter has been looked for: once a tick,
        // when the rings have no more to give it.
        let mut looked = false;
        loop {
            let mut from_sole_waiter = false;
            let next = behind.take().or_else(|| pop(&mut self.consumer, &mut left));
            let (priority, entry) = match next {
                Some(next) => next,
                None if looked => break,
                None => {
                    looked = true;
                    let Some(waiter) = adopt_sole_waiter(&self.shared) else {
                        break;
                    };
                    from_sole_waiter = true;
                    waiter
                }
            };
            if self.sole(priority, entry)
                && self.settle_sole(
                    priority,
                    entry,
                    from_sole_waiter,
                    &mut left,
                    &mut behind,
                    now,
                )
            {
                // It has its slot, or waits as the sole waiter where this tick would only find
                // it again; and there was nothing else to attach. What is pushed from here
                // notifies the scheduler.
                break;
            }
            self.attach_entry(priority, entry, now);
            if from_sole_waiter {
                // Ahead of what was pushed since it came to wait. A leader whose flight was
                // moved up meanwhile is not at the back of its own rank's queue, and stays
                // where a group that is moved up goes: behind what waits at the new rank.
                self.put_first(priority, entry.index);
            }
        }
        if Priority::ALL.into_iter().any(|priority| {
            left[priority.index()] == 0 && self.consumer.peek_from(priority).is_some()
        }) {
            self.shared.notify();
        }
    }

    /// Attach one popped entry, act on its promotion, or skip it as stale.
    #[inline]
    pub(super) fn attach_entry(&mut self, priority: Priority, entry: Entry, now: &mut Now<'_>) {
        probe!(Attached);
        let index = entry.index;
        let Some((word, state)) = self.shared.requests.get(index).state_for(entry.generation)
        else {
            // The entry outlived its request: the index belongs to someone else now, or is
            // free.
            return;
        };
        match state {
            State::Queued => {
                if word.profile().priority() > priority {
                    // Promoted since: the higher ring has it.
                    return;
                }
                self.attach(index, word, now);
            }
            // A promotion of a request already in a group: the group moves up. One the
            // scheduler joined to a flight is in no group, and moves the flight up, if it
            // still waits.
            State::Scheduled => match word.group() {
                0 if word.role() == Role::Follower => {
                    self.raise_joined(index, word.profile().priority(), now);
                }
                group => self.raise(group, word.profile().priority(), now),
            },
            State::Rejected | State::Done => {}
        }
    }

    /// Attach a waiting request: an explicit follower in `attach_follower`, anything else in
    /// `join_or_lead`.
    ///
    /// A follower can come round before what it follows, which then still waits. That request's
    /// own entry is still to come: the follower was promoted past it into a higher ring, or it
    /// was promoted itself, so the entry in its first ring is left to the ring above, and that
    /// promotion's push has not landed. Then the follower is put off, in `first`, and what it
    /// follows is attached now, as its entry would have attached it; and if that is a follower
    /// of something that waits too, it is put off in turn, and so on down. Each follower put
    /// off is attached on the way back up, the deepest first. So every follower finds what it
    /// follows attached or finished, as it does when the rings hand them over in the order they
    /// were taken, and none is rejected for coming round early. The entries left behind find
    /// their requests attached or finished, and do what entries of such requests do: move a
    /// group up, or nothing.
    ///
    /// Down and back in this one loop, so a chain costs no stack however long it is, and a
    /// caller can make one as long as the slab. Each request on it is held by the claim of
    /// the follower above it, so none is released meanwhile, and only the scheduler attaches or
    /// rejects, so each still waits when its turn comes. How many are put off is counted
    /// here, so a request that puts nothing off, as nearly all do, looks at nothing more.
    fn attach(&mut self, mut index: u16, mut word: Request, now: &mut Now<'_>) {
        let mut put_off = 0_usize;
        loop {
            let target = self.shared.requests.get(index).leader();
            if target == 0 {
                self.join_or_lead(index, word, now);
            } else if !self.attach_follower(index, word, target, now) {
                // What it follows still waits: that first, then back to this.
                self.first.push(index);
                put_off += 1;
                index = target;
                word = self.shared.requests.get(index).word().load();
                continue;
            }
            if put_off == 0 {
                return;
            }
            put_off -= 1;
            index = self.first.pop().expect("as many as were put off");
            word = self.shared.requests.get(index).word().load();
        }
    }

    /// Attach a waiting request that follows nothing: join an open group for its key, or lead a
    /// new one. A cancelled request, or one the policy will not take, is rejected. A new group
    /// is stamped with the tick's time if anything will count from it: its starvation timeout,
    /// if it is background, or its linger, if it is a batch and the policy lets batches linger.
    /// Nothing else reads the clock here.
    fn join_or_lead(&mut self, index: u16, word: Request, now: &mut Now<'_>) {
        let profile = word.profile();
        let (key, weight, max_batch_size, max_batch_weight, caller_runs) = {
            let node = self.shared.requests.get(index);
            (
                node.key(),
                node.weight(),
                node.max_batch_size(),
                node.max_batch_weight(),
                node.grant().caller_runs(),
            )
        };
        // The leader of its key's flight, come for a slot of the pool; see `lead_flight`.
        // Only a request its caller runs leads one, so nothing more is read for the rest.
        let leads_flight = caller_runs
            && self
                .shared
                .requests
                .get(index)
                .grant()
                .leads_waiting_flight();
        if word.history().cancelled() || !self.policy.accepts(profile) {
            if leads_flight {
                self.abandon(index);
            }
            reject(&self.shared, index);
            return;
        }
        if leads_flight {
            self.lead_flight(index, word);
            return;
        }
        let open = if key != 0 {
            profile.sharing()
        } else {
            Sharing::Unshared
        };
        // Does this call have the key's slot reserved, for an entry in `open` it has yet to make?
        let mut reserved = false;
        if open != Sharing::Unshared {
            if let Some(group) = self.open.get(key) {
                if self.join(group, index, word, now) {
                    return;
                }
            } else {
                // No group of the scheduler's is open for the key. Reserve its slot: no caller
                // leads or joins a flight there from here, and the word that comes back
                // shows the one in the air, if any, for this request to join.
                reserved = true;
                let seen = self.shared.flights.reserve(key);
                if seen.leader() != 0 {
                    if self.follow_flight(seen, key, index, word, now) {
                        self.shared.flights.unreserve(key);
                        return;
                    }
                } else if seen.reserved() == 1
                    && caller_runs
                    && max_batch_size == u16::MAX
                    && self.leads_flights(profile)
                    && self
                        .shared
                        .flights
                        .yield_to(key, index, profile.priority().index() as u8)
                {
                    // Nothing in the slot but this reservation: the key goes back to its
                    // callers. This request leads the flight kept there, and waits for its slot
                    // of the pool as that flight's leader, so whoever comes for the key
                    // meanwhile joins it with no tick.
                    self.lead_flight(index, word);
                    return;
                }
            }
        }
        let Some(group) = self.claim_group() else {
            if reserved {
                self.shared.flights.unreserve(key);
            }
            reject(&self.shared, index);
            return;
        };
        self.shared
            .groups
            .get(group)
            .reset(Group::new(open, weight));
        if !attach_word(&self.shared, index, word, Role::Leader, group) {
            if reserved {
                self.shared.flights.unreserve(key);
            }
            self.shared.groups.release_alone(group);
            reject(&self.shared, index);
            return;
        }
        // Under a driver, as for every dispatch made without the scheduler: one ticked by hand
        // decides everything itself, and hands every acquire a group.
        let bare = caller_runs
            && !matches!(profile.access(), Access::Exclusive)
            && self.shared.requests.get(index).grant().bare()
            && self.shared.clock.get().is_some();
        let timed = profile.priority() == Priority::Background
            || (self.policy.batch_linger != Duration::ZERO && open.batches());
        self.groups[group as usize] = Some(GroupInfo {
            key,
            cap: max_batch_size,
            weight_cap: max_batch_weight,
            leader: index,
            last: index,
            priority: profile.priority(),
            since: timed.then(|| now.nanos(&self.shared)),
            started_at: None,
            exclusive: matches!(profile.access(), Access::Exclusive),
            caller_runs,
            bare,
            sent: None,
            flight: false,
            runs: false,
            late: 0,
            passed: false,
        });
        if open != Sharing::Unshared {
            // Keyed, or it would be unshared; and the table has room for every group's key.
            // One reservation of the key's slot for each key named here: this call's, which is
            // only taken while the key names no group.
            debug_assert!(!reserved || self.open.get(key).is_none());
            // The group the key named, which this request could not join, is passed.
            if let Some(was) = self.open.rename(key, group)
                && let Some(info) = self.groups[usize::from(was)].as_mut()
            {
                info.passed = true;
            }
        }
        self.waiting[profile.priority().index()].push_back(group);
        self.counters.waits(profile.priority());
    }

    /// Join `index` to `group` if the group admits its kind of sharing. `true` if it did.
    fn join(&mut self, group: u16, index: u16, word: Request, now: &mut Now<'_>) -> bool {
        let Some(info) = self.groups[group as usize].as_ref() else {
            return false;
        };
        let (cap, started_at, priority) = (info.cap, info.started_at, info.priority);
        let node = self.shared.requests.get(index);
        let profile = word.profile();
        let wants = profile.sharing();
        let cap = cap.min(node.max_batch_size());
        let weight_cap = info.weight_cap.min(node.max_batch_weight());
        for kind in [Sharing::Coalesce, Sharing::Batch] {
            // A follower adds no weight: no work is done for it. So a group weighs what its
            // leader and its batch do, which is settled when it starts, and the weight its
            // completion gives back is the weight its dispatch took.
            let (weight, most) = if kind == Sharing::Batch {
                (node.weight(), weight_cap)
            } else {
                (0, u16::MAX)
            };
            if !wants.covers(kind) {
                continue;
            }
            if let Some(at) = started_at
                && (kind != Sharing::Coalesce
                    || now.get().duration_since(at)
                        > self.policy.coalesce_window(profile.priority()))
            {
                continue;
            }
            // One load rejects what the group would reject anyway, a kind it is not open
            // to, no room left or too much weight, so only a runner closing it this instant
            // costs an attach and a detach.
            let seen = self.shared.groups.get(group).load();
            if !(seen.admits(kind, cap) && seen.fits_weight(weight, most)) {
                continue;
            }
            let role = if kind == Sharing::Coalesce {
                Role::Follower
            } else {
                Role::Member
            };
            // The attach comes before the join, so a cancel that lands here touches nothing
            // in the group: every member a group word counts is a member in its list.
            if !attach_word(&self.shared, index, word, role, group) {
                reject(&self.shared, index);
                return true;
            }
            if self
                .shared
                .groups
                .get(group)
                .join(kind, cap, weight, most)
                .is_err()
            {
                // Rejected: the group is full, closed by the member that filled it, or a
                // runner finished it this instant. The scheduler is the one actor on members,
                // so nothing else can. One `fetch_and` takes the attachment back, and the next
                // kind, or a new group, takes the request.
                node.word().detach();
                continue;
            }
            let info = self.groups[group as usize].as_mut().expect("checked above");
            if role == Role::Follower {
                // One more reader of the leader's cell, and whose it is. The leader is not
                // finished while its group stands, so it cannot be released under this add.
                // SAFETY: for this index's one claim through its leader, which it has not had:
                // a keyed request reads its own cell until now.
                unsafe {
                    self.shared
                        .requests
                        .get(info.leader)
                        .readers()
                        .add_unchecked()
                };
                node.set_leader(info.leader);
            }
            info.cap = cap;
            if kind == Sharing::Batch {
                info.weight_cap = weight_cap;
            }
            link(&self.shared, info, index);
            if started_at.is_none() && profile.priority() > priority {
                info.move_up(profile.priority(), now, &self.shared);
                self.waiting[profile.priority().index()].push_back(group);
                self.counters.moved_up(priority, profile.priority());
            }
            if role == Role::Follower {
                self.counters.coalesced();
            } else {
                self.counters.batched();
            }
            return true;
        }
        false
    }

    /// Attach an explicit follower of `target`, whose cell it already reads. First the follower
    /// is resolved to the cell `target` reads, if that is another's; see `resolve_target`. Then
    /// it goes by the request whose cell it reads now. If that request is attached, its group
    /// stands: the follower joins it, with no member counted in the group word, no weight and
    /// no window, to be finished with it, and moves it up to its own priority if that is
    /// higher, as a follower by key does. If it is done, its response is in the cell already:
    /// the follower is attached to the group it took, long since retired, and finished at once,
    /// so it reads done. If it was rejected, it has no response to read, and the follower is
    /// rejected, as it is for a cancel and by the policy. A rejection for anything but a cancel
    /// is marked in `rejected`, for a follower of this one: one plain store per follower, and
    /// no atomic.
    ///
    /// And if `target` still waits, nothing is decided and nothing moves: `false`, for `attach`
    /// to attach `target` first and come back. `true` once the follower is decided.
    fn attach_follower(
        &mut self,
        index: u16,
        word: Request,
        target: u16,
        now: &mut Now<'_>,
    ) -> bool {
        let shared = &self.shared;
        let (target_word, state) =
            resolve_target(shared, index, target, self.rejected[usize::from(target)]);
        if state == State::Queued {
            return false;
        }
        if state == State::Scheduled
            && target_word.group() == 0
            && target_word.role() == Role::Follower
        {
            // What it follows has joined a flight, and has yet to be told whose cell it reads.
            self.follow_beside(index, word, target, now);
            return true;
        }
        let cancelled = word.history().cancelled();
        // A request with a response of its own is in a group: attached or done, never rejected.
        let rejected = !cancelled
            && (!self.policy.accepts(word.profile()) || !target_word.role().own_response());
        self.rejected[usize::from(index)] = rejected;
        // A waiting follower's word is the scheduler's to attach, so the attach fails for a
        // cancel only, which marks nothing.
        if cancelled
            || rejected
            || !attach_word(shared, index, word, Role::Follower, target_word.group())
        {
            reject(shared, index);
        } else if state == State::Done {
            finish(shared, index);
        } else {
            // Attached to group zero is a direct dispatch, which has no group until something
            // comes to follow it: this does. If its end came first, its response is in its cell
            // already, put before the completion that ended it, and the follower reads it as
            // the follower of a finished request does.
            let group = match target_word.group() {
                0 => {
                    let owner = shared.requests.get(index).leader();
                    match self.adopt_followed(owner) {
                        Some(group) => group,
                        None => {
                            finish(&self.shared, index);
                            return true;
                        }
                    }
                }
                group => group,
            };
            let shared = &self.shared;
            let info = self.groups[group as usize]
                .as_mut()
                .expect("an attached request's group stands");
            // The first to join late says so in the group's word, and reads there whether
            // the runner has ended the group; whoever joins after it joins a list the
            // runner notifies the scheduler for already.
            if info.runs && info.late == 0 && shared.groups.get(group).join_late().progress().over()
            {
                // Its runner ended the group with no word of this follower, and notifies the
                // scheduler for nobody: but what the follower reads had its response before
                // that, or never will, so it is finished here, as the follower of a finished
                // request is.
                finish(shared, index);
                return true;
            }
            link(shared, info, index);
            // A follower queues at the priority of what it follows, so it is above its group
            // only if it was promoted since, and that promotion's entry found it waiting and
            // did nothing.
            let priority = word.profile().priority();
            if info.started_at.is_none() && priority > info.priority {
                let from = info.priority;
                info.move_up(priority, now, shared);
                self.waiting[priority.index()].push_back(group);
                self.counters.moved_up(from, priority);
            }
            self.counters.coalesced();
        }
        true
    }

    /// A member of `group` was promoted to `priority`: the group moves up if it is still waiting.
    pub(super) fn raise(&mut self, group: u16, priority: Priority, now: &mut Now<'_>) {
        if let Some(info) = self.groups[group as usize].as_mut()
            && info.started_at.is_none()
            && priority > info.priority
        {
            let from = info.priority;
            info.move_up(priority, now, &self.shared);
            self.waiting[priority.index()].push_back(group);
            self.counters.moved_up(from, priority);
        }
    }
}

/// `index`, an explicit follower the scheduler has come to, reads `target`'s cell. If `target`
/// has no response of its own, a follower or a request off a group, and reads another's cell,
/// move the follower's claim there: one add, one store, one leave, and no loop. Returns the
/// word and state of the request whose cell the follower reads now. Done before the follower is
/// attached or finished, so a caller that reads the follower in a group, or finished, reads the
/// new leader.
///
/// A `target` that still waits is not resolved, and nothing moves: its word and state come
/// back as they are, waiting, and the follower is resolved again once `target` is decided; see
/// `attach`.
///
/// So one step is enough: a target is decided before any follower of it is resolved past it. A
/// target attached as a follower was resolved in turn, or joined by key, so its leader owns its
/// response and reads its own cell; a target rejected was resolved before it was. A follower of
/// a follower is one link from a cell however it was taken. `release` walks any chain in a
/// loop.
///
/// A target that reads rejected on its own account, `rejected`, is not resolved: the follower
/// reads what the target reads, rejected, and keeps its claim on the target, given back as it
/// was taken, once. Only a follower is marked, as it is rejected, and a follower is decided
/// before it can read rejected, so the mark is that claim's. A mark left by an index's claim
/// before is read only of a keyed follower its group rejected, whose leader was rejected with
/// it, so resolving it reads rejected all the same. A target rejected for a cancel only,
/// dropped before it was popped, is resolved, as it would have been attached.
///
/// The add comes first: the follower holds a claim on `target`, so `target` is not released and
/// holds its claim on the leader, so the leader is not released under the add, finished or
/// not. The leave comes last, and may be the last out of a finished `target`, which this then
/// releases. The leader's word and state are the scheduler's to move, so they stay as read;
/// but for a leader whose caller dispatched it, which its runner may finish meanwhile, and
/// `attach_follower` asks its grant word which came first.
#[inline]
fn resolve_target<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    target: u16,
    rejected: bool,
) -> (Request, State) {
    let node = shared.requests.get(target);
    let (word, state) = node.word_and_state();
    // Only the scheduler moves a request's claim, or a claimer once it is released, which the
    // follower's claim keeps it from: so this is what `target` reads, for as long as this runs.
    let leader = node.leader();
    if word.role().own_response()
        || leader == 0
        || state == State::Queued
        || (rejected && state == State::Rejected)
    {
        return (word, state);
    }
    let node = shared.requests.get(leader);
    // SAFETY: for the follower's one claim through its leader, made under the claim `target`
    // holds on `leader`, which the follower's claim on `target` keeps; the follower's claim on
    // `target` goes just after.
    unsafe { node.readers().add_unchecked() };
    shared.requests.get(index).set_leader(leader);
    leave(shared, target);
    node.word_and_state()
}

/// Link `index` on as the latest to join `info`'s group. After the one before it, by that
/// one's link: but the first to join a group that has left for a runner that finishes whom it
/// was sent with heads a list of its own, since the one before it is that runner's to finish,
/// and its index may be another request's by now.
#[inline]
fn link<Req, Res>(shared: &Shared<Req, Res>, info: &mut GroupInfo, index: u16) {
    if info.runs && info.late == 0 {
        info.late = index;
    } else {
        shared.requests.get(info.last).set_next(index);
    }
    info.last = index;
}
