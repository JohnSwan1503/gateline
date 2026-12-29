//! The fast path's take: a slot straight from the pool status and the slot slab, and what a refusal
//! tells its caller.

use super::give_back::owed;
use crate::{
    pool::Shared,
    profile::{
        Access,
        Priority,
        Profile,
    },
    status::{
        Limit,
        PoolStatus,
        queued_at_or_above,
        queued_bit,
    },
};

/// The fast path: a slot for `profile`, for work weighing `weight`, straight from the pool status,
/// if it admits the profile's priority with nothing queued at or above it, and a slot index: one
/// `fetch_add` and one `fetch_or`, with no load of either word before it. An exclusive job never
/// takes it: the drain is the scheduler's to start.
///
/// Only a caller that comes while the pool has just been full looks before it takes; see
/// [`still_full`].
///
/// `Err` sends the caller to the scheduler, and says whether it owes a notification: an add undone,
/// or a count given back, that the scheduler may want; see [`wanted`]. The caller's submission
/// notifies the scheduler anyway, after the undo, which settles it; a caller that cannot submit
/// notifies the scheduler itself.
///
/// It says too whether the pool is shedding work of this priority, which the scheduler would
/// only reject: the caller need not send it there. That is read from the word that refused
/// the take, and nothing is read for it by a take that succeeds.
///
/// [`wanted`]: super::give_back::wanted
#[inline(always)]
pub(crate) fn take<Req, Res>(
    shared: &Shared<Req, Res>,
    profile: Profile,
    weight: u16,
) -> Result<u16, TakeFailed> {
    let priority = profile.priority();
    // Up only for a take that the pool status refuses, here by a word that is only read.
    let mut mark = false;
    if matches!(profile.access(), Access::Exclusive)
        || !shared.published.accepts(profile)
        // While the line stands, a mark says that a take would only be undone.
        || shared.line.stands() && {
            let pool = shared.status.load();
            mark = unmarked(pool, priority);
            pool.queued() & queued_at_or_above(priority) != 0
        }
    {
        // Nothing was added and nothing undone, and the request is the scheduler's to
        // decide, unless the pool is shedding it.
        return Err(TakeFailed {
            owed: false,
            rejected: shared.is_shed(priority),
            mark,
        });
    }
    let limit = shared.published.limit(priority);
    if shared.line.was_full()
        && let Some(full) = still_full(shared, priority, limit)
    {
        return Err(TakeFailed {
            // Nothing was undone; but a second waiter is the scheduler's to order.
            owed: shared.sole_waiter.waiter() != 0,
            // The word that says the pool is full says where its floor is, too.
            rejected: shared.is_shed_by(priority, full),
            mark: unmarked(full, priority),
        });
    }
    if let Err(undone) = shared.status.take_fast(priority, weight, limit) {
        return Err(refused(shared, undone, priority, weight));
    }
    match shared.slots.claim_home() {
        Some(slot) => Ok(slot),
        None => Err(found_no_index(shared, priority, weight)),
    }
}

/// A take was refused not long ago: would this one be? Then the pool that would refuse it, as
/// the word a take undone returns would be. One load, where a take that is refused moves the
/// pool status twice, on a line that everybody moves. While slots go from hand to hand nobody
/// else moves it, so this is what lets it rest. With room to spare the pool is past that, and
/// takes go back to looking at nothing first.
#[inline(never)]
fn still_full<Req, Res>(
    shared: &Shared<Req, Res>,
    priority: Priority,
    limit: Limit,
) -> Option<PoolStatus> {
    let pool = shared.status.load();
    if !pool.admits_fast(priority, limit) {
        return Some(pool);
    }
    if pool.free() > 1 {
        shared.line.set_full(false);
    }
    None
}

/// What a take the pool status refused tells its caller; `undone` is the word the undo
/// returned. Out of line, with [`found_no_index`]: what is left of [`take`] is the take that
/// finds room, which is all its caller compiles in.
#[inline(never)]
pub(super) fn refused<Req, Res>(
    shared: &Shared<Req, Res>,
    undone: PoolStatus,
    priority: Priority,
    weight: u16,
) -> TakeFailed {
    if !shared.line.was_full() {
        shared.line.set_full(true);
    }
    TakeFailed {
        owed: owed(shared, undone, weight),
        // The byte first: it is down unless the pool sheds, and then the word that refused
        // the take is not looked at again.
        rejected: shared.sheds(priority) && priority < undone.floor(),
        mark: unmarked(undone, priority),
    }
}

/// Counted, but no index free at this instant: a releaser between its two moves. Give the
/// count back, and queue.
#[cold]
#[inline(never)]
fn found_no_index<Req, Res>(
    shared: &Shared<Req, Res>,
    priority: Priority,
    weight: u16,
) -> TakeFailed {
    let prior = shared.status.release(weight);
    TakeFailed {
        owed: owed(shared, prior, weight),
        rejected: false,
        mark: unmarked(prior, priority),
    }
}

/// Does `word`, which refused a take at `priority`, show that rank unmarked? Then a caller
/// that queues for a slot marks it; see [`push_marked`].
///
/// [`push_marked`]: super::queued::push_marked
#[inline]
pub(super) fn unmarked(word: PoolStatus, priority: Priority) -> bool {
    word.queued() & queued_bit(priority) == 0
}

/// Why the fast path took no slot, as far as its caller goes by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TakeFailed {
    /// A notification is owed: an add undone, or a count given back, that the scheduler may
    /// want; see [`wanted`].
    ///
    /// [`wanted`]: super::give_back::wanted
    pub(crate) owed: bool,
    /// The pool is shedding work of this priority: the scheduler would reject it.
    pub(crate) rejected: bool,
    /// The pool status refused the take, in a word that does not show the caller's rank
    /// marked: a caller that queues for a slot marks it, once it has pushed; see
    /// [`push_marked`]. Down for a take that was
    /// never the pool status's to decide, an exclusive job's or work the policy will not take.
    ///
    /// [`push_marked`]: super::queued::push_marked
    pub(crate) mark: bool,
}
