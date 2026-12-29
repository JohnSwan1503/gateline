//! A slot goes back: to the pool, or on to whoever waits for it, and whether the scheduler is owed
//! a notification for it.

use super::{
    flight::hand_flight,
    line::{
        Offered,
        hand_along,
    },
    published::PublishedPolicy,
    sole_waiter::{
        SoleWaiter,
        claim_for,
    },
};
use crate::{
    pool::{
        Notifier,
        Shared,
        finish,
    },
    profile::Priority,
    status::{
        AtomicPoolStatus,
        PoolStatus,
        queued_bit,
    },
};

/// Give back a slot the fast path took, and the `weight` it took it with. If an acquire waits
/// as the sole waiter for exactly that, the slot goes straight on to it, count and all: three
/// loads, one compare-and-swap, one swap and a wake; see [`hand_on`]. Otherwise the index goes back,
/// then the count, so a take the count admits finds an index: one `fetch_and` and one
/// `fetch_sub`, with a load of the waiter's place before the two and another after, and a
/// notification only if one is owed; see [`owed`].
#[inline]
pub(super) fn give_back<Req, Res>(shared: &Shared<Req, Res>, slot: u16, weight: u16) {
    if let Some(prior) = hand_back(shared, slot, weight)
        && owed(shared, prior, weight)
    {
        settle_owed(shared, prior, weight);
    }
}

/// What a give-back owes, by a caller that runs on; `prior` is the pool as it found it, and
/// `weight` what it gave back. Out of line: a give-back that owes nothing, as one beside nothing
/// that waits, compiles in nothing of it.
///
/// A notification, if the scheduler wants the slot. But if it is owed for a sole waiter that wrote
/// itself in as the slot went back, the two only crossed, and there is nothing to decide: this
/// takes a slot for the waiter, as it would have itself, and hands it that ([`take_for`]). With
/// about as many callers as slots, on several processors, that is one give-back in eight, and
/// each was a wake of the scheduler. If the waiter is gone by now, somebody has seen it through, and
/// what this took for it is given back in its turn, and may owe what any give-back does.
#[inline(never)]
fn settle_owed<Req, Res>(shared: &Shared<Req, Res>, mut prior: PoolStatus, mut weight: u16) {
    for _ in 0..CROSSINGS {
        if wanted(prior, weight, &shared.published) {
            break;
        }
        let waiter = shared.sole_waiter.waiter();
        if waiter == 0 {
            return;
        }
        let (index, _, wants) = SoleWaiter::read(waiter);
        prior = match take_for(
            &shared.sole_waiter,
            &shared.status,
            &shared.park_state,
            &shared.published,
            waiter,
            || shared.slots.claim_home(),
            |slot| shared.slots.release_home(slot),
        ) {
            Taken::For(slot) => {
                if hand_slot(shared, index, slot) {
                    return;
                }
                // It gave up, and the slot is nobody's again.
                shared.slots.release_home(slot);
                shared.status.release(wants)
            }
            Taken::Back(prior) => prior,
            Taken::Not => break,
        };
        weight = wants;
    }
    shared.notify_as(Notifier::RunsOn);
}

/// How often a caller that crosses with another tries again before it leaves the two of them to the
/// scheduler.
pub(super) const CROSSINGS: usize = 4;

/// What came of [`take_for`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Taken {
    /// This slot, and the waiter with it, is the caller's to hand over.
    For(u16),
    /// A slot was taken and has gone back, to the pool as it was then: the waiter had gone.
    Back(PoolStatus),
    /// No slot was taken, and the waiter is the scheduler's to look at.
    Not,
}

/// [`settle_owed`]'s decision for `waiter`, and its two claims, on the words they read: a slot of
/// the pool, by the fast path's own take, and then the waiter. The scheduler sleeps with nothing
/// marked, as for a slot handed straight on ([`claim_for`]).
#[inline]
pub(super) fn take_for(
    sole_waiter: &SoleWaiter,
    status: &AtomicPoolStatus,
    park_state: &crate::queue::AtomicParkState,
    published: &PublishedPolicy,
    waiter: u64,
    claim_slot: impl FnOnce() -> Option<u16>,
    release_slot: impl FnOnce(u16),
) -> Taken {
    let (_, priority, weight) = SoleWaiter::read(waiter);
    if !park_state.is_asleep()
        || status.load().awaited()
        || status
            .take_fast(priority, weight, published.limit(priority))
            .is_err()
    {
        return Taken::Not;
    }
    if let Some(slot) = claim_slot() {
        if sole_waiter.claim(waiter) {
            return Taken::For(slot);
        }
        release_slot(slot);
    }
    Taken::Back(status.release(weight))
}

/// An ordinary slot and the `weight` it was taken with go back: on to the sole waiter, if
/// there is one they can go straight to, and `None`; or to the pool, and `Some` of the pool
/// as the release found it, for the notification that may be [`owed`].
///
/// What is compiled into whoever gives a slot back is the give-back beside nobody that
/// waits: the two looks, and the two moves, with the pool as it was left in registers. A
/// sole waiter written in, or a line that stands, goes out of line ([`hand_back_to`]). With
/// both in here this was a call for every give-back, and its answer came back through
/// memory: four tenths of a nanosecond of the 4.7 an acquire and a give-back with room cost.
#[inline(always)]
pub(super) fn hand_back<Req, Res>(
    shared: &Shared<Req, Res>,
    slot: u16,
    weight: u16,
) -> Option<PoolStatus> {
    let waiter = shared.sole_waiter.waiter();
    if waiter != 0 || shared.line.stands() {
        return hand_back_to(shared, slot, weight, waiter);
    }
    shared.slots.release_home(slot);
    Some(shared.status.release(weight))
}

/// [`hand_back`], for a slot that somebody may be waiting to be handed: `waiter` is the sole
/// waiter's word as `hand_back` read it, and zero says that it read none and then saw the
/// line stand. The same looks in the same order as when this was `hand_back`'s own: the
/// line is looked at here only by a give-back that read a sole waiter, which has not looked
/// at it yet.
#[inline(never)]
fn hand_back_to<Req, Res>(
    shared: &Shared<Req, Res>,
    slot: u16,
    weight: u16,
    waiter: u64,
) -> Option<PoolStatus> {
    if waiter != 0 && hand_on(shared, slot, weight, waiter) {
        return None;
    }
    if (waiter == 0 || shared.line.stands()) && shared.status.load().queued() != 0 {
        match hand_along(shared, slot, weight) {
            Offered::Handed => return None,
            Offered::Back(prior) => return Some(prior),
            Offered::Kept => {}
        }
    }
    shared.slots.release_home(slot);
    Some(shared.status.release(weight))
}

/// Hand a slot that is being given back to `waiter`, the acquire that waits as the sole waiter, if
/// the scheduler would grant it that slot: `true`, and the slot, its count and its weight are the
/// waiter's, with nothing released and nothing taken. `false` if not, with nothing changed
/// but, at most, a waiter that gave up finished.
///
/// What the scheduler would grant, with one waiter and nothing else to order: the pool admits
/// the waiter's priority once this slot is counted back, under the limit the scheduler last
/// published, with the exclusive state open and no rank marked, while the scheduler sleeps with
/// no notification since it looked. A marked rank means the scheduler holds groups of its own,
/// and a notification that something was pushed for it since the waiter came, which no tick
/// has attached yet: either way which goes first is its to say, and the slot goes back to the
/// pool for the tick that orders them. The slot goes on with the weight it
/// was taken with, so only to work that weighs the same. The pool is read once, with a load:
/// if the answer is yes then, the handover is a release and a take at that instant, which no
/// take in between can tell from the two, since the count never moved. And the waiter it is
/// for was waiting at that instant: the word carries its request's generation, so the
/// compare-and-swap takes the waiter that was read before the look, and not one that came
/// after it for the same index.
///
/// The compare-and-swap is the claim: from then on nobody else grants the waiter anything,
/// and the grant is one swap on its grant word, which finds either the caller, who is woken,
/// or word that it gave up. Then its request is finished here, as the scheduler finishes an
/// acquire it finds given up, and the slot goes back the ordinary way.
#[inline(never)]
fn hand_on<Req, Res>(shared: &Shared<Req, Res>, slot: u16, weight: u16, waiter: u64) -> bool {
    if !claim_for(
        &shared.sole_waiter,
        &shared.status,
        &shared.park_state,
        &shared.published,
        weight,
        waiter,
    ) {
        return false;
    }
    let (index, ..) = SoleWaiter::read(waiter);
    hand_slot(shared, index, slot)
}

/// Hand `slot`, taken and counted, to the acquire whose request is `index`, with no group. By
/// whoever has that request to itself: a give-back that claimed it from the sole waiter's
/// place, or the scheduler, of one it has popped or adopted and not attached. One swap on
/// its grant word. `true` if its caller is there, and is woken: the slot is the caller's, as
/// one the fast path took, and so is the request, to finish as it takes the slot. `false`
/// if the caller gave up first: the request is finished here, as the scheduler finishes an
/// acquire it finds given up, and the slot is still the hander's, to give back.
#[inline]
pub(crate) fn hand_slot<Req, Res>(shared: &Shared<Req, Res>, index: u16, slot: u16) -> bool {
    let node = shared.requests.get(index);
    if node.grant().leads_waiting_flight() {
        return hand_flight(shared, index, slot);
    }
    if node.grant().hand(node.waker(), slot) {
        probe!(WakeGrant);
        true
    } else {
        finish(shared, index);
        false
    }
}

/// Does the scheduler want to hear of a slot given back, and the `weight` given back with it?
/// `prior` is the word the give-back returned, from before it: a release, or the undo of a fast
/// path's add. Only if the scheduler
/// may be waiting on it ([`PoolStatus::awaited`]), and then only if the slot could serve what it
/// waits for:
///
/// - an active exclusive state: the scheduler waits on the drain, and on room for work that
///   bypasses it;
/// - a rank the scheduler has marked, whose ordinary take the pool status would admit with this
///   slot and this weight back, under the limit the scheduler takes it under. A take is admitted
///   below its rank's limit whatever it weighs, so this is exact, with no word of what waits.
///
/// Anything else cannot use the slot, and a notification would wake the scheduler for nothing: an
/// interactive permit given back beside background work that waits at its share, say. The scheduler
/// marks a rank before it leaves a group waiting at it, then looks once more, so a give-back that
/// finds no mark landed before that second look, which sees the slot. A give-back may also count
/// another take's add that is about to be undone, a caller's or the scheduler's own, and find
/// no room where the undo leaves some: whoever undoes acts on that as a releaser would, a caller
/// by this same test, and the scheduler by looking at the pool status once more before it sleeps.
///
/// The limits are the ones the scheduler last published. It publishes new ones, then moves the
/// pool status before it takes under them, so a give-back whose word comes after that move reads
/// them; one whose word came before is seen by the take. One load for each rank that waits, and
/// only when something is marked or the exclusive state is active.
#[inline]
pub(super) fn wanted(prior: PoolStatus, weight: u16, published: &PublishedPolicy) -> bool {
    prior.awaited() && wanted_under(prior, weight, published)
}

/// Does a slot that went back to the pool owe the scheduler a notification? `prior` is the word the
/// give-back returned, a release's or an undo's. If the scheduler wants the slot
/// ([`wanted`]); or if an acquire waits as the sole waiter, read after the release: one that wrote
/// itself in as the slot went back, or one this slot could not be handed to. The scheduler adopts
/// it on its next tick, and from then on it waits as anything waits.
///
/// That second read is what [`wait_as_sole_waiter`]'s look pairs with, and it is one load of a line
/// nobody writes while nobody waits as the sole waiter. Whoever gives a count back and does not
/// come here, or does not push after, strands such a waiter beside a free slot.
///
/// [`wait_as_sole_waiter`]: super::sole_waiter::wait_as_sole_waiter
#[inline]
pub(crate) fn owed<Req, Res>(shared: &Shared<Req, Res>, prior: PoolStatus, weight: u16) -> bool {
    owed_by(&shared.sole_waiter, &shared.published, prior, weight)
}

/// [`owed`], on the words it reads.
#[inline]
pub(super) fn owed_by(
    sole_waiter: &SoleWaiter,
    published: &PublishedPolicy,
    prior: PoolStatus,
    weight: u16,
) -> bool {
    wanted(prior, weight, published) || sole_waiter.waiter() != 0
}

/// [`wanted`], once the word says the scheduler may be waiting: an active exclusive state, or a
/// marked rank the slot and the weight would let through under the limit `published` holds for it.
///
/// Out of line: [`wanted`]'s one test of the word is all that a give-back beside nothing that
/// waits compiles in.
#[inline(never)]
pub(crate) fn wanted_under(prior: PoolStatus, weight: u16, published: &PublishedPolicy) -> bool {
    if prior.exclusive().is_active() {
        return true;
    }
    let (queued, after) = (prior.queued(), prior.released(weight));
    Priority::ALL.into_iter().any(|priority| {
        queued & queued_bit(priority) != 0 && after.admits(priority, published.limit(priority))
    })
}
