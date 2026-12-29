//! Going to the scheduler: how a request is pushed for it, and the mark its rank carries in the
//! pool status while it waits.

use crate::{
    profile::Priority,
    status::{
        AtomicPoolStatus,
        Limit,
        PoolStatus,
        queued_bit,
    },
    sync::{
        Ordering,
        fence,
    },
};

/// The words a request goes to the scheduler by: its rings, its park state, and the pool status.
#[derive(Clone, Copy)]
pub(crate) struct Inbox<'a> {
    pub(crate) queue: &'a crate::queue::Queue,
    pub(crate) park_state: &'a crate::queue::AtomicParkState,
    pub(crate) status: &'a AtomicPoolStatus,
}

/// Queue `entry` for the scheduler at `priority`, whose limit is `limit`: `true` if nobody
/// need notify the scheduler for it. With room, somebody must. With none, and if `may` says the
/// request is one that may wait unseen, in the pool as this found it, the request marks its rank
/// and waits ([`waits_marked`]). And with room or without, a request that joined an open batch,
/// as `joined_open_batch` says, by a place in its key's word that is not the last
/// ([`Flights::join_batch`](crate::flights::Flights::join_batch)), waits for the tick that
/// sends the batch off.
///
/// The push comes first. The scheduler clears a rank's mark when it holds nothing at that
/// rank, and then looks at the rank's ring ([`unmark`]): a request that marked before the
/// clearing pushed before that, and is in the ring by that look. And it takes back a
/// batch's word before it looks at its rings: a request that took a place before that is in
/// its ring by then.
///
/// A request looks at the pool status only if the scheduler sleeps, by `park_state`. Awake, it is
/// notified for nothing but a note to tick once more, which costs no wake; and the look would
/// be one more visit to the line every take moves, for every request that finds room.
/// Nothing rests on what the park state said: a scheduler that wakes the next instant is the
/// one the marks are for.
#[inline]
pub(crate) fn push_quietly(
    inbox: Inbox<'_>,
    priority: Priority,
    entry: crate::queue::Entry,
    limit: Limit,
    may: impl FnOnce(PoolStatus) -> bool,
    joined_open_batch: impl FnOnce() -> bool,
) -> bool {
    inbox.queue.push(priority, entry);
    joined_open_batch()
        || (inbox.park_state.is_asleep() && {
            let seen = inbox.status.load();
            !seen.admits(priority, limit)
                && may(seen)
                && waits_marked(inbox.status, priority, limit)
        })
}

/// Queue `entry` for the scheduler at `priority`, for an acquire the pool status refused a
/// slot: `true` if nobody need notify the scheduler for it, as `rests` says once it is pushed,
/// of an acquire that waits by a mark that stands at its rank or by one it makes there itself
/// ([`rests_on_mark`], [`marks_quietly`]). Otherwise the rank is marked, if `mark` says the word
/// that refused the take showed none, and whoever calls notifies the scheduler after. One push,
/// what `rests` does, and one `fetch_or` at most.
///
/// The mark says that something waits at this rank from the moment it queues, and not from
/// the tick that attaches it. An acquire that comes after, at this priority or a lower one,
/// finds it in the word its own take moves, and queues behind
/// ([`admits_fast`](PoolStatus::admits_fast)); a slot given back is not handed on past it to
/// whoever waits as the sole waiter ([`claim_for`]); and the scheduler finds it in the word a
/// take of its own returns, and looks at this rank's ring before it keeps a slot for less
/// urgent work ([`owed_ahead`]).
///
/// The push comes first, so that the scheduler, which clears a mark it holds nothing at and
/// then looks at that rank's ring ([`unmark`]), finds the entry by that look. And the
/// notification comes after the mark, so that the tick it brings reads the mark, and clears it
/// once nothing waits at the rank.
///
/// A rank marked already costs nothing more, which is every acquire of a pool that stays
/// full. If the scheduler clears that mark between the word that refused the take and this
/// push, the request waits unmarked until the next tick attaches it, as every queued acquire
/// did before there was this.
///
/// [`claim_for`]: super::sole_waiter::claim_for
#[inline]
pub(crate) fn push_marked(
    inbox: Inbox<'_>,
    priority: Priority,
    entry: crate::queue::Entry,
    mark: bool,
    rests: impl FnOnce() -> bool,
) -> bool {
    inbox.queue.push(priority, entry);
    if rests() {
        return true;
    }
    if mark {
        inbox.status.queue(queued_bit(priority));
    }
    false
}

/// A take for work at `priority` has counted a slot in a pool that was `prior`, which shows
/// another rank marked. Is the slot owed to work ahead of it?
///
/// To a rank of `held`, those the scheduler's pass has tried and left waiting, that `prior`
/// would have admitted: the slot came back after the pass had gone on. Or to a more urgent
/// rank that is marked, that `prior` would have admitted, and that has an entry in its ring,
/// which `pushed` answers: an acquire that queued since the tick attached
/// ([`push_marked`]). A mark alone holds nothing: it may be one the scheduler has yet to
/// clear.
#[inline]
pub(crate) fn owed_ahead(
    prior: PoolStatus,
    priority: Priority,
    held: u8,
    limit: impl Fn(Priority) -> Limit,
    mut pushed: impl FnMut(Priority) -> bool,
) -> bool {
    let marked = prior.queued();
    Priority::ALL.into_iter().any(|ahead| {
        let rank = queued_bit(ahead);
        ahead != priority
            && marked & rank != 0
            && prior.admits(ahead, limit(ahead))
            && (held & rank != 0 || (ahead > priority && pushed(ahead)))
    })
}

/// An acquire was pushed for the scheduler at `priority`, whose limit is `limit`, and its rank is
/// not marked: what [`push_quietly`] does next, for work that may wait unseen. `true` if nobody
/// need notify the scheduler for it.
#[inline]
pub(crate) fn marks_quietly(
    park_state: &crate::queue::AtomicParkState,
    status: &AtomicPoolStatus,
    priority: Priority,
    limit: Limit,
) -> bool {
    park_state.is_asleep()
        && holds(status.load(), priority, limit)
        && waits_marked(status, priority, limit)
}

/// A request that was pushed for the scheduler, and found no room for `priority` under
/// `limit`, marks its rank: `true` if it may wait without notifying the scheduler. One `fetch_or`.
/// It returns the pool as it was, so a slot given back before the mark is in that word, and
/// the request notifies the scheduler for it; one given back after it finds the mark, and whoever
/// gave it back notifies the scheduler ([`wanted`]). A drain started meanwhile is in the word too,
/// and is the scheduler's to decide by.
///
/// [`wanted`]: super::give_back::wanted
#[inline]
fn waits_marked(status: &AtomicPoolStatus, priority: Priority, limit: Limit) -> bool {
    let prior = status.queue(queued_bit(priority));
    holds(prior, priority, limit)
}

/// Is `pool` one that work at `priority`, under `limit`, simply waits in until a slot comes back?
/// No room, and nothing else that is the scheduler's to say: no exclusive job, and the floor not
/// over it, since work below a floor that sheds is rejected and not held.
#[inline]
pub(super) fn holds(pool: PoolStatus, priority: Priority, limit: Limit) -> bool {
    !pool.exclusive().is_active() && priority >= pool.floor() && !pool.admits(priority, limit)
}

/// An acquire was pushed for the scheduler at `priority`, whose limit is `limit`: `true` if it may
/// wait without notifying the scheduler, because its rank is marked already and there is no
/// room. What [`waits_marked`] says by a move on the pool status, for a rank somebody has marked
/// before: one fence and one load, so that while slots go from hand to hand, and the pool status
/// does not move, those who queue for them do not move it either.
///
/// The fence is what makes the load do. The push is before it, and the look at the pool after.
/// The scheduler's two looks at a ring that matter have a fence of the same kind before them:
/// a tick's, after it took the notifications it was woken for, and [`unmark`]'s, after it
/// cleared the mark. Of two such fences one comes first. If this one, the scheduler's look finds
/// the push. If the scheduler's, this load finds what the scheduler had moved, or knew of, by
/// then: the mark gone, or the slot that was given back, and the request notifies it.
#[inline]
pub(crate) fn rests_on_mark(status: &AtomicPoolStatus, priority: Priority, limit: Limit) -> bool {
    fence(Ordering::SeqCst);
    let seen = status.load();
    seen.queued() & queued_bit(priority) != 0 && holds(seen, priority, limit)
}

/// The scheduler clears `stale`, the marks of ranks it holds nothing at: `true` if it must
/// tick again. One `fetch_and`, and then a look at the ring of each rank cleared, which
/// `pushed` answers. A request that marked its rank before the clearing, and did not notify the
/// scheduler ([`waits_marked`]), pushed before it marked, so it is in its ring by that look; one
/// that marks after the clearing keeps its mark.
#[inline]
pub(crate) fn unmark(
    status: &AtomicPoolStatus,
    stale: u8,
    mut pushed: impl FnMut(Priority) -> bool,
) -> bool {
    status.dequeue(stale);
    // Pairs with the fence of an acquire that waits by its rank's mark; see `rests_on_mark`.
    fence(Ordering::SeqCst);
    Priority::ALL
        .into_iter()
        .any(|priority| stale & queued_bit(priority) != 0 && pushed(priority))
}
