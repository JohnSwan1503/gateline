//! The sole waiter: the acquire that is the only thing waiting, which whoever gives a slot back
//! hands that slot to, with no push, no notification and no tick.
//!
//! Between the fast path and the scheduler there is a third way, for the acquire that is the only
//! thing waiting: one of two callers that share a slot, say. If the scheduler sleeps with no
//! notification since it looked, no rank is marked and the exclusive state is open, then it holds
//! nothing this request would have to be ordered against, and nothing has been pushed that it has
//! yet to see; and the request is not pushed. It writes itself into the pool's one place for such a
//! waiter, a word of its own ([`SoleWaiter`]), and whoever next gives a slot back hands that slot
//! straight on (`give_back::hand_on`): the count and the slot's index stay taken, the waiter's
//! grant word is swapped to say which slot, and its caller is woken. Two loads, one
//! compare-and-swap and one swap for the give-back; no push, no notification and no tick; and no
//! moment between the release and the grant in which a newcomer could take the slot. The permit
//! that comes of it is as one the fast path took, and hands its slot on in turn.
//!
//! The leader of a key's flight that found no room waits the same way ([`enter_flight`]), and is
//! handed its slot the same way: the flight leaves there and then, on the hander's thread,
//! and its leader is granted a dispatch with no group, to end as one it formed itself
//! ([`hand_flight`]). Whoever came for the key while it waited joined the flight in its
//! key's slot, and has its response from the leader. So two callers that take turns on one slot
//! under `enter` never meet the scheduler either.
//!
//! The scheduler would have decided the same. The slot is handed on only if the pool, with
//! that slot counted back, admits the waiter's priority under the limit the scheduler last
//! published; only while the scheduler still sleeps with no notification since it looked, since
//! what has been pushed for it meanwhile may be more urgent than the waiter, and which of the
//! two goes first is the scheduler's to say; and only work the scheduler would simply hold until
//! a slot came waits here at all: interactive or critical, and not exclusive. Background work, which is timed,
//! best-effort work, which is rejected, and exclusive jobs go to the scheduler as they
//! did. So does a second waiter, and the first with it: every tick takes whoever waits as the sole
//! waiter into the scheduler's own queues, ahead of whatever it popped. So the place is in use only
//! while the scheduler sleeps with nothing to order, and whatever wakes it puts the waiter
//! in its hands: a second waiter's push, a slot that could not be handed on, a floor
//! lowered.
//!
//! And the waiter keeps its place in the order requests came. What was pushed before it
//! came is ahead of it: that push notified the scheduler, and until a tick has attached what was
//! pushed and the scheduler has gone back to sleep, an acquire finds it awake or notified, and is
//! pushed like any other, behind it; and by then whatever was attached and could not go has its
//! rank marked. What is pushed once the waiter is in is behind it: the tick that pops it takes
//! the waiter too, once its rings are empty, and attaches the waiter at the front of its rank.
//! And a slot is handed on only while no rank is marked, which is before the scheduler has
//! had to leave anything waiting. What a sole waiter can pass is what the fast path can,
//! and less: a request whose push stands behind another's not yet finished, which the
//! scheduler cannot see either, and a batch the scheduler lets linger.
//!
//! No slot goes back unseen beside a waiter asleep, and no lock makes it so. The waiter
//! writes itself in, and then looks at the pool by a move on the pool status that changes nothing
//! ([`look`](crate::status::AtomicPoolStatus::look)), where a load would have no place among the
//! pool status's moves. A slot given back before that move is in the word it returns: the waiter
//! takes itself back out and takes the slot. One given back after it acquires the waiter's
//! word with the pool status's, and whoever gave it looks at the place again once the slot is
//! back, finds the waiter, and notifies the scheduler ([`owed`]). A count the fast path took and
//! gave back, rejecting its caller, is a give-back too, and looks the same way.
//!
//! A caller that gives up takes itself back out by the compare-and-swap whoever serves it
//! would make, so exactly one of them has the request. The caller: it is over. A give-back,
//! which hands it the slot, or finds in its grant word that it has gone and finishes it. Or
//! the scheduler, to which it is an acquire given up like any other.
//!
//! The scheduler keeps the same rule from its side. An acquire it pops, or takes from that
//! place, with nothing else waiting and nothing more to attach, it does not attach: an acquire
//! leads no group anybody joins, and with nothing to order it against a group would only be
//! something to retire. It hands the acquire a slot there and then if the pool admits one,
//! with no group; and if there is none, it leaves the acquire in the sole waiter's place,
//! by the same writing in and the same look. The marks that stand for whoever waited until
//! then, the acquire's own among them, it clears first; and a mark made at the acquire's rank
//! since, by one that queued behind it, is no bar to it. So a slot the scheduler
//! gives a lone acquire is one the permit gives back without it, and a pool with one waiter
//! at a time comes to rest on slots handed from hand to hand, whatever went before: two
//! callers at once, say, whom the scheduler had to attach to groups and grant. What a slot
//! given back would not serve is still the scheduler's to wait out: an acquire under a raised
//! floor, or behind more weight in flight than one holder leaving would clear.
//!
//! And two acquires the scheduler holds at once do not stay with it. A tick that pops an
//! acquire while one other waits, and nothing else was pushed, tries the one that waits first
//! (`Scheduler::serve_one_ahead`): whoever gave the slot up and queued behind it is then all
//! that waits in its turn, and is left in the sole waiter's place. Unless the one that waits
//! stands in [the line](super::line), where whoever gives a slot back finds it: then the
//! acquire is attached behind it, and goes into the line the tick opens next.
//!
//! Only once a driver drives the pool, as for every dispatch made without the scheduler: one
//! ticked by hand decides everything itself, tick by tick.
//!
//! [`enter_flight`]: super::flight::enter_flight
//! [`hand_flight`]: super::flight::hand_flight
//! [`owed`]: super::give_back::owed

use super::{
    give_back::CROSSINGS,
    published::PublishedPolicy,
    take::take,
};
use crate::{
    pool::Shared,
    profile::{
        Access,
        Priority,
        Profile,
    },
    status::AtomicPoolStatus,
    sync::{
        AtomicU64,
        Ordering,
    },
};

/// The pool's one place for a waiter the scheduler has not seen; see
/// [a sole waiter](self). One word, zero while nobody waits there:
///
/// ```text
/// bits    field       meaning
///  0..16  request     the waiter's request
/// 16..32  weight      what its work weighs
/// 32..34  priority    its priority's index
/// 48..64  generation  which claim of the request's index this is
/// ```
///
/// Everything a give-back decides by is in the word, and the generation makes the word one
/// waiter's: a compare-and-swap from a word read claims the waiter that was read, in the
/// place the whole time between, and not another that came since for the same index, of the
/// same priority and weight. A give-back decides by a look at the pool it takes between its
/// read and its compare-and-swap, and that look is good for the waiter that was waiting when
/// it was taken, not for one that came after.
///
/// The generation is the node's, sixteen bits, as a queue entry carries it
/// ([`Node::state_for`]). So a give-back that stood between its read and its
/// compare-and-swap while the index was claimed 65,536 times, and then found it waiting as
/// the sole waiter again with the same priority and weight, would hand that waiter a slot by a look
/// taken before it came: a slot the pool had room for then, and perhaps not since. Logic
/// only, as for the entry.
///
/// Every move on the word is one instruction, a load or a compare-and-swap from a word
/// already known, with no read ahead of a write in one thread: loom orders what it explores
/// by the last access to a word, and a thread's own read before its write would hide that
/// write's race with another thread's earlier read.
///
/// [`Node::state_for`]: crate::node::Node::state_for
pub(crate) struct SoleWaiter(AtomicU64);

impl SoleWaiter {
    pub(crate) fn new() -> SoleWaiter {
        SoleWaiter(AtomicU64::new(0))
    }

    /// The word for the acquire whose request is `index`, on the claim of it that `generation`
    /// names.
    #[inline]
    pub(super) fn word(index: u16, priority: Priority, weight: u16, generation: u16) -> u64 {
        debug_assert!(index != 0, "request zero is nobody");
        u64::from(index)
            | u64::from(weight) << 16
            | (priority.index() as u64) << 32
            | u64::from(generation) << 48
    }

    /// The request, the priority and the weight of the waiter in `word`.
    #[inline]
    pub(super) fn read(word: u64) -> (u16, Priority, u16) {
        (
            word as u16,
            Priority::ALL[(word >> 32) as usize & 0b11],
            (word >> 16) as u16,
        )
    }

    /// The waiter's word, or zero if nobody waits here. One load.
    #[inline]
    pub(crate) fn waiter(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    /// The priority of the acquire that waits here, if one does. One load.
    #[cfg(feature = "metrics")]
    pub(crate) fn waits_at(&self) -> Option<Priority> {
        match self.waiter() {
            0 => None,
            word => Some(SoleWaiter::read(word).1),
        }
    }

    /// Write `word` in, if nobody is here: one compare-and-swap, by the waiter itself.
    #[inline]
    pub(super) fn publish(&self, word: u64) -> bool {
        self.0
            .compare_exchange(0, word, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }

    /// Take `word` out, if it is still here: one compare-and-swap. By the waiter, which
    /// withdraws; by whoever hands it a slot; and by the scheduler, which adopts it. For each
    /// time a waiter writes itself in, exactly one of them succeeds, and the request is that
    /// one's to see through.
    #[inline]
    pub(crate) fn claim(&self, word: u64) -> bool {
        self.0
            .compare_exchange(word, 0, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }
}

/// For the scheduler, of an acquire it has popped or adopted and not attached, which is the only
/// thing waiting and has no slot to take: leave it in the sole waiter's place, as it
/// would have written itself in, by the same writing in and the same look ([`settle`]), and
/// with the same three ends. [`Settled::SoleWaiter`] if it waits there now, and whoever gives a
/// slot back hands it that slot. Otherwise it is out of the place again:
/// [`Settled::Room`] if the look found a slot back in the pool, which the scheduler may take
/// for it, and [`Settled::Queue`] if the place is taken or there is something to order, and
/// the acquire is the scheduler's to attach.
///
/// `own` is the marks that order nothing against the acquire. The one at its own rank: it
/// put that there itself as it queued ([`push_marked`]), or one that queued behind it did.
/// And those the scheduler still holds for a group it has just sent off, with nothing
/// waiting behind them. A mark at any other rank is something to order, as before. The
/// scheduler clears the marks that stand before it comes here, so what this finds of them
/// was made since.
///
/// [`push_marked`]: super::queued::push_marked
#[inline]
pub(crate) fn leave_sole_waiter<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    priority: Priority,
    weight: u16,
    generation: u16,
    own: u8,
) -> Settled {
    let word = SoleWaiter::word(index, priority, weight, generation);
    settle(
        &shared.sole_waiter,
        &shared.status,
        &shared.published,
        word,
        own,
    )
}

/// `give_back::hand_on`'s decision and its claim, on the words they read and move: would the
/// scheduler grant `waiter` a slot that weighs `weight` as it comes back, and is the waiter still
/// there to be claimed? One load of the park state, one of the pool, its rank's limit, and one
/// compare-and-swap.
///
/// The park state is read first. Asleep, the scheduler has been notified of nothing since the
/// waiter came to the place, so nothing has been pushed for it to order the waiter against. A
/// push that notifies it after that load came as the slot went back, and no later.
#[inline]
pub(super) fn claim_for(
    sole_waiter: &SoleWaiter,
    status: &AtomicPoolStatus,
    park_state: &crate::queue::AtomicParkState,
    published: &PublishedPolicy,
    weight: u16,
    waiter: u64,
) -> bool {
    let (_, priority, wants) = SoleWaiter::read(waiter);
    if wants != weight || !park_state.is_asleep() {
        return false;
    }
    let pool = status.load();
    !pool.awaited()
        && pool
            .released(weight)
            .admits(priority, published.limit(priority))
        && sole_waiter.claim(waiter)
}

/// How an acquire that found no room waits; see [`wait_as_sole_waiter`].
pub(crate) enum Wait {
    /// In the pool's place for the sole waiter, or claimed from it already: whoever gives a
    /// slot back, or the scheduler, sees it through.
    SoleWaiter,
    /// Room came as it wrote itself in, and it took this slot itself. Nobody ever saw the
    /// request.
    Took(u16),
    /// Not a wait for one: the scheduler's, by a push. `owed` is a notification it owes whatever
    /// the push finds.
    Queue { owed: bool },
}

/// The acquire whose request is `index`, claimed and reset and not yet published, found no room.
/// If it is the only thing that waits, it waits in the pool's one place for such a waiter,
/// and never meets the scheduler: no push, no notification, no tick.
///
/// Only work the scheduler would simply hold until a slot comes: interactive or critical,
/// not exclusive, that the policy takes. Background work is timed and best-effort work with no
/// room is rejected, and both are the scheduler's to do. Only with nothing marked and the
/// exclusive state open, since what the scheduler holds goes in its order. Only while the scheduler
/// sleeps with no notification since it looked: awake, it may be attaching what came first, and
/// notified, something was pushed that it has not seen, and a waiter here would be handed a
/// slot ahead of either. And only once a driver drives the pool: a scheduler ticked by hand
/// decides everything itself, tick by tick.
///
/// It writes itself in, and then looks at the pool once more, by a move on the pool status
/// ([`look`](crate::status::AtomicPoolStatus::look)) and not a load. A release before that move is
/// in the word it returns: there is room, the waiter takes itself back out, and takes the
/// slot as the fast path does. A release after it acquires the waiter's word with the pool
/// status's, and finds the waiter; see [`owed`]. So no slot goes back unseen beside a waiter
/// asleep. A rank marked or a drain started meanwhile is in the same word, and the waiter queues.
///
/// [`owed`]: super::give_back::owed
#[inline]
pub(crate) fn wait_as_sole_waiter<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    weight: u16,
    owes: bool,
) -> Wait {
    // What sends most waiters to the scheduler, first: a notification owed, which the push makes,
    // and a rank marked or the exclusive state active. One load, of the line the fast path has just
    // moved.
    if owes || shared.status.load().awaited() {
        return Wait::Queue { owed: owes };
    }
    write_in(shared, index, profile, weight)
}

/// [`wait_as_sole_waiter`], once the pool looks quiet. Out of line: the waiter that queues goes
/// nowhere near it.
#[inline(never)]
fn write_in<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    weight: u16,
) -> Wait {
    let priority = profile.priority();
    if priority < Priority::Interactive
        || matches!(profile.access(), Access::Exclusive)
        || shared.clock.get().is_none()
        || !shared.published.accepts(profile)
    {
        return Wait::Queue { owed: false };
    }
    let word = SoleWaiter::word(
        index,
        priority,
        weight,
        shared.requests.get(index).generation(),
    );
    // Room that is gone again by the time it is out: it goes back in, as if it had just come.
    for _ in 0..CROSSINGS {
        if !shared.park_state.is_asleep() {
            break;
        }
        match settle(
            &shared.sole_waiter,
            &shared.status,
            &shared.published,
            word,
            0,
        ) {
            Settled::SoleWaiter => {
                // A pool closed as this wrote itself in has nobody to adopt it but the tick
                // this brings: asked after the look `settle` made; see `Shared::close`.
                if shared.is_closed() {
                    shared.notify();
                }
                return Wait::SoleWaiter;
            }
            // Taken back out, so the request is this caller's alone again, to free or to push.
            Settled::Room => match take(shared, profile, weight) {
                Ok(slot) => return Wait::Took(slot),
                Err(failed) if failed.owed || failed.rejected => {
                    return Wait::Queue { owed: failed.owed };
                }
                Err(_) => {}
            },
            Settled::Queue => break,
        }
    }
    Wait::Queue { owed: false }
}

/// Where a waiter stands once it has tried the pool's place for the sole waiter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Settled {
    /// Written in, with no room and nothing for the scheduler to order: it waits there. Or
    /// claimed from there already, by a give-back or by the scheduler, which see it through.
    SoleWaiter,
    /// Written in and taken back out: a slot went back in between, and is in the pool.
    Room,
    /// Not written in, because somebody waits there already; or written in and taken back
    /// out, because a rank was marked or a drain started in between. The scheduler's.
    Queue,
}

/// [`wait_as_sole_waiter`]'s writing in and its look, on the words they move: `word` goes in if the
/// place is empty, and then the pool is looked at by a move on the pool status, so that every
/// release is before the look, and in the word it returns, or after it, and finds the waiter.
/// One compare-and-swap and one `fetch_or`, and one compare-and-swap more to take the word
/// back out if the look says this is not a wait for one after all.
///
/// `own` is the marks that hold nothing against the waiter: none for an acquire that writes
/// itself in, which has marked nothing, and its own rank's for one the scheduler leaves here.
#[inline]
pub(super) fn settle(
    sole_waiter: &SoleWaiter,
    status: &AtomicPoolStatus,
    published: &PublishedPolicy,
    word: u64,
    own: u8,
) -> Settled {
    if !sole_waiter.publish(word) {
        return Settled::Queue;
    }
    let (_, priority, _) = SoleWaiter::read(word);
    let pool = status.look();
    let room = pool.admits(priority, published.limit(priority));
    let awaited = pool.queued() & !own != 0 || pool.exclusive().is_active();
    if !(room || awaited) || !sole_waiter.claim(word) {
        return Settled::SoleWaiter;
    }
    // A drain or a marked rank comes first: what the scheduler holds goes in its order, room
    // or no room.
    if awaited {
        Settled::Queue
    } else {
        Settled::Room
    }
}

/// The scheduler takes whoever waits as the sole waiter: its request, its priority and its
/// generation, as an entry of its rank's ring would carry them, or `None` if nobody waits, or if
/// somebody else took the waiter first. One load, and one compare-and-swap if somebody waits. The
/// request is the scheduler's from here, to attach as one popped from its ring, and its caller
/// cannot free it: one that gives up now leaves word in the grant word and cancels, as the caller
/// of any acquire the scheduler holds does.
#[inline]
pub(crate) fn adopt(sole_waiter: &SoleWaiter) -> Option<(u16, Priority, u16)> {
    let waiter = sole_waiter.waiter();
    if waiter == 0 || !sole_waiter.claim(waiter) {
        return None;
    }
    let (index, priority, _) = SoleWaiter::read(waiter);
    Some((index, priority, (waiter >> 48) as u16))
}
