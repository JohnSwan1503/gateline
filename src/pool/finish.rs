//! How a group ends and a request is finished: the marks on what has ended, the slot that goes
//! back, and the last reader out.

use super::shared::{
    Notifier,
    Shared,
};
use crate::{
    acquire,
    scheduler::Dispatch,
};

/// The mark, on an entry of what has ended, for a group whose leader went away before finishing
/// it: the scheduler retries it or ends it, by the policy. Above the group index's sixteen
/// bits.
pub(crate) const LEADER_LOST: u32 = 1 << 16;

/// The mark for a direct dispatch whose end is the scheduler's to make: one it gave a group for a
/// request that follows it by name, or a flight lost with requests that had joined it. The entry
/// names its leader, a request, where any other names a group. Beside [`LED`] if its caller led it,
/// and [`LEADER_LOST`] if that caller went away.
pub(crate) const DIRECT: u32 = 1 << 18;

/// The mark for a group completed from its caller's side: by the caller that ran it, or for it
/// by the scheduler. A runner's [`Pool::complete`] puts none. The scheduler
/// retires a group only on its own side's word, so a `complete` of a dispatch no runner was
/// handed, which is a bug but one safe code can write, never finishes the members of a group a
/// caller leads: their payloads may be lent to it; see [`enter`](crate::enter).
///
/// [`Pool::complete`]: crate::Pool::complete
pub(crate) const LED: u32 = 1 << 17;

/// The caller leading `group` went away mid-flight. One put and one notification; the scheduler
/// does the rest on its next tick.
pub(crate) fn leader_lost<Req, Res>(shared: &Shared<Req, Res>, group: u16, notifier: Notifier) {
    shared.retire(u32::from(group) | LEADER_LOST);
    shared.notify_as(notifier);
}

/// A runner, or a permit's caller, or the scheduler for an acquire whose caller gave up, is done
/// with a group: close it, record it over, give the slot back, put it where the scheduler
/// finds it to retire, notify. The slot's index goes back before its count, so a take the
/// count admits finds an index, as a permit taken without the scheduler counts on. An ordinary
/// slot goes back with the weight it was taken with, the group's, which the word its finish
/// returns still holds: nothing adds weight to a group once it has started.
pub(crate) fn complete<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    notifier: Notifier,
) {
    conclude(shared, dispatch, LED, notifier);
}

/// What [`complete`] and a runner's [`Pool::complete`] both do, with the mark that says which
/// side it is from: [`LED`], or none.
///
/// A runner finishes the members it was sent with itself, and wakes them, if nobody can
/// still join the group by its key: [`finish_sent`]. Then the scheduler has only the group to
/// retire, whenever it next ticks, and is notified only for what cannot wait for that.
///
/// [`Pool::complete`]: crate::Pool::complete
pub(super) fn conclude<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    side: u32,
    notifier: Notifier,
) {
    if dispatch.group == 0 {
        // A dispatch its caller formed, with no group: its grant word says who ends it.
        acquire::end_direct(shared, dispatch, side != LED, false, notifier);
        return;
    }
    let group = shared.groups.get(dispatch.group);
    group.close();
    let (prior, late) = group.end();
    if side != LED && prior.progress().over() {
        // A runner's second `complete` of a group, or one that comes after the group's leader
        // ended it: over already. Whoever recorded that gave the slot back, and may still lie
        // where this would be put. A bug in whoever called, which a build that checks says.
        debug_assert!(false, "a group is completed once");
        return;
    }
    if side != LED && prior.progress().started() {
        // Read after the moves above found the group started, so it is this group's.
        let sent =
            shared.heads[usize::from(dispatch.group)].load(core::sync::atomic::Ordering::Relaxed);
        if sent & RUNS != 0 {
            finish_sent(shared, dispatch, sent, prior.weight(), late, notifier);
            return;
        }
    }
    shared.slots.release(dispatch.slot);
    if dispatch.exclusive {
        shared.status.end_exclusive();
    } else if dispatch.bypass {
        shared.status.release_bypass();
    } else {
        shared.status.release(prior.weight());
    }
    shared.retire(u32::from(dispatch.group) | side);
    shared.notify_as(notifier);
}

/// The mark, on an entry of what has ended, for a group whose runner finished the members it
/// was sent with: the scheduler finishes whoever joined after, and nobody else.
pub(crate) const DONE: u32 = 1 << 19;

/// In a group's word of [`Shared::heads`]: it went to a runner, which finishes the members it
/// was sent with as it completes the group.
pub(crate) const RUNS: u64 = 1 << 32;

/// What [`Shared::heads`] holds for a group sent with `leader` the first to join and `last` the
/// last.
#[inline]
pub(crate) const fn sent_with(leader: u16, last: u16, runs: bool) -> u64 {
    leader as u64 | (last as u64) << 16 | if runs { RUNS } else { 0 }
}

/// How many groups a pool of `requests` requests and `slots` slots keeps.
///
/// A group whose runner has finished its members stands until a tick retires it, while the
/// indices its members held may lead groups again: so a pool keeps more groups than
/// requests. Of the groups the scheduler has yet to retire, those that held a slot when it
/// last took what had ended are no more than slots, since a runner gives the slot back only
/// once it has put its group where the next take finds it. Any other started since, in the
/// tick that took, once that tick had attached all it attaches: so nothing attached since leads
/// from an index such a group's members freed, and those groups and the ones that stand each
/// have a leader of their own. A group for every request, then, and one more for every slot.
/// A pool so large that group indices would run out keeps one for each request, and its
/// scheduler finishes every member itself, as it always did.
pub(crate) fn groups_for(requests: u16, slots: u16) -> u16 {
    requests.checked_add(slots).unwrap_or(requests)
}

/// How many of a group's members whoever completes it wakes after the slot is back; the rest
/// it wakes as it finishes them.
const WAKES: usize = 16;

/// A runner is done with a group nobody can still join by its key: finish the members it was sent
/// with, `sent`, each by the one move that finishes a request; put the group where the scheduler
/// finds it to retire; give the slot back; wake the members; and notify the scheduler only if it
/// has something to do now.
///
/// The members are the pool's own record of the dispatch, not the caller's: a `Dispatch`
/// is plain data that safe code can write. They are finished before the group is put, so the
/// scheduler never retires a group a member still sits on. The slot goes back after the put,
/// which is what bounds the groups that stand with their members gone ([`groups_for`]). And
/// the members are woken after the slot is back, since a waker may take a while, and before
/// the notification, so that under a driver whose wake runs the scheduler next it is the scheduler
/// that runs next, with the slot to give away. A request is finished once its reader word
/// says so; the wake may come after its index has been freed and claimed again, as it may
/// for any finisher taken off its processor between the two, and then wakes the claimer for
/// nothing.
///
/// The notification is owed for what a permit given back owes it for ([`acquire::owed`]): a rank
/// marked that the slot lets through, an active exclusive state, an acquire that waits as the sole
/// waiter. And for a follower attached after the group left, which only the scheduler finishes:
/// `late`, read in the word this group's end returned. Otherwise the group waits where it lies for
/// the next tick, whatever brings it, and until then holds its index and its key, and nothing else.
#[inline]
pub(super) fn finish_sent<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    sent: u64,
    weight: u16,
    late: bool,
    notifier: Notifier,
) {
    let (leader, last) = (sent as u16, (sent >> 16) as u16);
    let mut wakes = [0_u16; WAKES];
    let mut waking = 0;
    let mut member = leader;
    loop {
        let node = shared.requests.get(member);
        // Read first: finishing it may free its index, and a claim clears the link.
        let next = node.next();
        if node.readers().finish().deserted() {
            release(shared, member);
        } else if waking < WAKES {
            wakes[waking] = member;
            waking += 1;
        } else {
            probe!(WakeFinish);
            node.wake();
        }
        if member == last {
            break;
        }
        member = next;
    }
    shared.retire(u32::from(dispatch.group) | DONE);
    shared.slots.release(dispatch.slot);
    let owed = if dispatch.exclusive {
        shared.status.end_exclusive();
        true
    } else if dispatch.bypass {
        shared.status.release_bypass();
        true
    } else {
        acquire::owed(shared, shared.status.release(weight), weight)
    };
    for &member in &wakes[..waking] {
        probe!(WakeFinish);
        shared.requests.get(member).wake();
    }
    if owed || late {
        shared.notify_as(notifier);
    }
}

/// The request's group is over, or it never had one: whoever decides that is done with it. One
/// `fetch_or` on the reader word, the only move that finishes a request. If nobody was
/// reading, the request is released here, its waker with it; otherwise its caller is woken in
/// place, by reference, and whoever is last out releases it, waker and all. The wake holds the
/// waker slot while the waker's `wake_by_ref` runs; see `UniqueWaker`.
///
/// By the scheduler, of every request it attaches; and by whoever ends a direct dispatch nobody
/// joined, of its one request. One finisher a request either way.
///
/// An acquire that waits still is told so in its grant word, which is all it reads, and has the
/// request to itself from then on.
pub(crate) fn finish<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    let node = shared.requests.get(index);
    if node.grant().bare() && node.grant().refuse(node.waker()) {
        probe!(WakeFinish);
        return;
    }
    if node.readers().finish().deserted() {
        release(shared, index);
    } else {
        probe!(WakeFinish);
        node.wake();
    }
}

/// One reader out of `index`, by the holder of one claim on it: one load if that settles it,
/// as it does for the last reader of a finished request, and one `fetch_sub` otherwise; see
/// [`AtomicReaders::leave_frees`](crate::readers::AtomicReaders::leave_frees). If it was the
/// last out of a finished request, this releases it.
#[inline]
pub(crate) fn leave<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    if shared.requests.get(index).readers().leave_frees() {
        release(shared, index);
    }
}

/// The last reader is out of a finished request, or the scheduler finished it with nobody
/// reading: drop the payload no runner took and the response no caller took, leave the leader's
/// cell if the request read it, take the waker out, and free the index, last; then drop the
/// waker, so a waker's drop that panics cannot keep the index. If that leave was the last out
/// of the leader, release the leader the same way. An empty cell costs a load, and the leave a
/// load if the request was its leader's last reader. All of it is on the request's record,
/// which the releaser has just read, so it moves no line.
///
/// The waker is taken out here so it is not kept past its request: a task that registered at
/// the index and went away is not held alive by the pool, and a request finished before its
/// first poll does not wake the task the index served before. One case keeps it: the finish's
/// wake still holding the slot, which it does for the length of the waker's `wake_by_ref`, when
/// the last reader, who saw the finish without waiting for the wake, gets here. The take then
/// leaves the waker, and the index's next claimer replaces it with its first registration, or
/// keeps it if it wakes the same task, and the next release takes it; until a claim comes, it
/// stays, one waker per index at most, as long as the pool.
///
/// Exactly once, whoever calls it. The reader word reads finished with nobody reading after
/// exactly one move, a [`leave`] that was the last out or a finish that found nobody, and only
/// that move's maker calls this; so each thing here is done once, with no flag to say by
/// whom. Nothing else touches the cells by then: the finish comes after the runner is done,
/// if there was one, and no reader is left.
///
/// A loop, not a call back through `leave`, so the stack is the same however long the chain
/// of leaders. The scheduler keeps a chain to one link, bar a race (see its `resolve_target`), but
/// nothing here leans on that. The leader is read before the index is freed, since a claim
/// resets it.
#[inline]
pub(crate) fn release<Req, Res>(shared: &Shared<Req, Res>, mut index: u16) {
    loop {
        let record = shared.requests.record(index);
        record.payload.clear();
        record.response.clear();
        let leader = record.node.leader();
        let last_out = leader != 0 && shared.requests.get(leader).readers().leave_frees();
        // SAFETY: the last claim is out, so nobody polls the index, and the next claimer's
        // registrations come after the release below, which its claim acquires.
        let waker = unsafe { record.node.take_waker() };
        shared.requests.release(index);
        drop(waker);
        if !last_out {
            return;
        }
        index = leader;
    }
}
