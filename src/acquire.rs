//! Permits: the caller runs its own work under a slot, with no runner between.
//!
//! [`Pool::acquire`](crate::Pool::acquire) asks for a slot at a [`Profile`]. If the pool status
//! admits the profile's priority and nothing at that priority or above is queued, the caller takes
//! the slot there and then: one `fetch_add` on the pool status and one `fetch_or` on the slot slab,
//! at the caller's home, on a line other threads seldom touch, with no load before either, no
//! request index, no queue, no scheduler tick and no wake. That is the fast path. The
//! [`Permit`] it gets gives the slot back when it drops: one `fetch_and` and one `fetch_sub`,
//! and a notification only if the scheduler waits for a slot this one could fill: a drain, or
//! a rank it has marked whose take the slot would let through.
//!
//! Otherwise the request goes through the scheduler as whatever waits does: it queues at its
//! priority, is attached to a group of its own, and starts when the scheduler finds it a slot, in
//! priority order with everything else that waits. The dispatch is handed to the caller rather
//! than to the dispatch closure: the scheduler writes it into the request's grant word and
//! wakes the caller, whose [`Acquire`] future resolves to a [`Permit`] that completes the group
//! when it drops.
//!
//! Its rank is marked in the pool status from the moment it queues ([`push_marked`]), as the
//! scheduler marks the rank of a group it leaves waiting: by a mark it finds there and rests on,
//! or by one it makes. So nothing at its priority or below takes a slot past it before a tick
//! has attached it: not the fast path of an acquire that comes after, not a slot given back
//! and handed on, and not a take the scheduler makes for less urgent work it already holds
//! ([`owed_ahead`]).
//!
//! ## A sole waiter
//!
//! Between the two there is a third way, for the acquire that is the only thing waiting: one
//! of two callers that share a slot, say. If the scheduler sleeps with no notification since it
//! looked, no rank is marked and the exclusive state is open, then it holds nothing this request
//! would have to be ordered against, and nothing has been pushed that it has yet to see; and the
//! request is not pushed. It writes itself into the pool's one place for such a waiter, a
//! word of its own ([`SoleWaiter`]), and whoever next gives a slot back hands that slot straight on
//! ([`hand_on`]): the count and the slot's index stay taken, the waiter's grant word is
//! swapped to say which slot, and its caller is woken. Two loads, one compare-and-swap and one
//! swap for the give-back; no push, no notification and no tick; and no moment between the release
//! and the grant in which a newcomer could take the slot. The permit that comes of it is as
//! one the fast path took, and hands its slot on in turn.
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
//! stands in [the line](self#the-line), where whoever gives a slot back finds it: then the
//! acquire is attached behind it, and goes into the line the tick opens next.
//!
//! Only once a driver drives the pool, as for every dispatch made without the scheduler: one
//! ticked by hand decides everything itself, tick by tick.
//!
//! ## The line
//!
//! When several acquires wait, the scheduler orders them, and then gets out of the way. As a tick
//! ends with acquires at the front of the most urgent rank that waits, it writes them into the
//! [`Line`], in order, and opens it; and whoever gives a slot back hands it to the next in line
//! ([`hand_along`]), as it would to a sole waiter: the count and the slot's index stay taken, one
//! compare-and-swap claims the place, and the waiter's grant word says which slot.
//!
//! Where the line ends, the rank's own ring goes on. If everyone who waits at the rank is in line,
//! whoever is in the ring came after them, in the order they came; so the scheduler
//! [opens the ring](crate::queue::Queue) too, and when the line is used up a slot goes to whoever
//! is at the ring's front, by one compare-and-swap of its head. The more urgent rank's ring is
//! opened beside it, if nobody waits there, so that critical work pushed meanwhile has the next
//! slot. And so a pool of nothing but acquires of one weight is ordered by one tick, and then by
//! nobody, for as long as slots go from hand to hand.
//!
//! The order is the scheduler's. What is in line is the front of its rank's queue, so what came
//! later at that rank is behind it. Nothing else may be ahead: there is no line while an
//! exclusive job has the pool, or while background work has waited out its starvation timeout. What
//! comes later and is more urgent marks its rank as it is pushed, whether the scheduler is
//! awake to see it or not, and is looked for first. And whatever a slot cannot simply be handed to,
//! because it is not an acquire, or weighs something else, or the limit or the policy would not
//! let it through, stops the slot where it stands: that is [`Along::Ordered`], the slot goes back
//! to the pool, and the tick that brings decides.
//!
//! Who comes while the line stands is pushed, and finds its rank marked and no room. It moves
//! nothing and notifies nobody ([`rests_on_mark`]): the pool status, which every take and release
//! would move, is only read for as long as slots go from hand to hand.
//!
//! And when nobody is left, whoever gives the last slot back says so: it clears the marks by the
//! move that gives the slot back ([`give_back_unmarked`]), so the next to come takes a slot as if
//! nobody had ever waited, with no tick in between.
//!
//! A tick takes it all back. It closes the rings before it pops anything, and the line once it has
//! attached what it popped, so that slots go on along the line meanwhile; then it orders what is
//! left, and opens them again as it ends.
//!
//! Only under a driver, as for the sole waiter.
//!
//! ## The grant word
//!
//! One word per request, beside its node: zero for a request whose dispatch goes to the
//! dispatch closure, `WANTED` for one whose caller runs it, or `BARE` if that caller wants a
//! slot and leads nothing, then either the grant that is swapped in or `GONE`, which a
//! caller that gave up swaps in. Whoever swaps second finds the other's value, so exactly
//! one of them completes a grant that nobody will run: the caller, if
//! it finds a grant, or the scheduler, if it finds `GONE`. Nobody leaks the slot.
//!
//! For an acquire the word says one thing more: whose the waker's slot is. The caller puts its
//! waker there and sets a bit; whoever resolves the acquire moves the word on from that, takes the
//! waker out, and swaps in the resolution, after which it touches nothing of the request, and
//! wakes. So the waker's own state word is not moved for each wait, and the caller may free its
//! request the moment it reads its slot; see [`AtomicGrant::hand`] and [`AtomicGrant::wait`].
//!
//! ```text
//! bits    field     meaning
//!  0..11  tag       0 dispatch, 1 wanted, 2 gone, 3 wanted and a slot alone will do; or
//!                   0b100 granted with 0b1000 exclusive and 0b10000 bypass; and, of a
//!                   grant with no group, 0b100000 a dispatch its caller formed, with its
//!                   own three bits above, or bit 9, a slot handed over; and bit 10, the
//!                   request leads the flight in its key's slot, wanted or granted
//! 11..14            of an acquire: its waker is in the slot; whoever resolves it is at the
//!                   slot still; it was refused
//! 16..32  group     the group that started
//! 32..48  slot      the slot it holds
//! 48..64  last      the last member that had joined when it started
//! ```

#[cfg(all(test, not(loom)))]
mod line_tests;
#[cfg(all(test, not(loom)))]
mod owned_tests;
#[cfg(all(test, not(loom)))]
mod regression_tests;
#[cfg(all(test, not(loom)))]
mod sole_waiter_tests;
#[cfg(all(test, not(loom)))]
mod tests;

use core::{
    fmt,
    future::Future,
    pin::Pin,
    sync::atomic::{
        AtomicBool,
        AtomicPtr,
    },
    task::{
        Context,
        Poll,
        Waker,
    },
};
use std::time::Instant;

use crate::{
    flights::{
        Admits,
        Claimed,
    },
    node::Node,
    pool::{
        DIRECT as RETIRED_DIRECT,
        Error,
        LEADER_LOST,
        LED,
        Notifier,
        Pool,
        Shared,
        complete,
        finish,
        leave,
        release,
    },
    profile::{
        Access,
        Priority,
        Profile,
        Sharing,
    },
    queue::{
        Entry,
        ring,
    },
    request::{
        Request,
        Role,
    },
    scheduler::Dispatch,
    status::{
        AtomicPoolStatus,
        Limit,
        PoolStatus,
        queued_at_or_above,
        queued_bit,
    },
    sync::{
        AtomicU16,
        AtomicU64,
        Ordering,
        fence,
    },
    waker::UniqueWaker,
};

/// A request whose dispatch goes to the dispatch closure.
const DISPATCH: u64 = 0;
/// A request whose caller runs it, waiting for its grant.
const WANTED: u64 = 1;
/// A request whose caller gave up before taking its grant.
const GONE: u64 = 2;
/// A request whose caller runs it under a slot and nothing more, waiting for its grant: an
/// acquire, which leads no group anybody joins. Wanted as [`WANTED`] is, and a slot with no
/// group will do.
const BARE: u64 = 3;
/// A grant is in the word.
const GRANTED: u64 = 0b100;
const EXCLUSIVE: u64 = 0b1000;
const BYPASS: u64 = 0b1_0000;
/// The grant is of a dispatch the request's own caller formed, with no group; see
/// [`dispatch_direct`].
const DIRECT: u64 = 0b10_0000;
/// That dispatch is over: whoever ran it has ended it. The rest of the word stays, for a
/// scheduler that adopted the dispatch to read its slot from.
const ENDED: u64 = 0b100_0000;
/// That dispatch is a runner's to perform, not its caller's.
const RUNNER: u64 = 0b1000_0000;
/// The scheduler has given that dispatch a group, for a follower of it, and ends it. Only for work
/// that shares nothing, which has no key's slot to say so.
const ADOPTED: u64 = 0b1_0000_0000;
/// The grant is of a slot alone, with no group: whoever gave the slot back handed it on to an
/// acquire that waited as the sole waiter, or the scheduler handed it to an acquire that was all
/// that waited; see [`hand_slot`].
const HANDED: u64 = 0b10_0000_0000;
/// The request leads the flight in its key's [slot](crate::flights): beside [`WANTED`] while
/// it waits for a slot of the pool, and beside [`DIRECT`] once it has one. Whoever ends such
/// a dispatch ends the flight, and finishes whoever joined it.
const FLIGHT: u64 = 0b100_0000_0000;
/// Beside [`BARE`]: the caller's waker is in the request's slot, for whoever resolves the acquire
/// to take. It stays beside the resolution.
const ARMED: u64 = 0b1000_0000_0000;
/// Beside a resolution: whoever made it is at the request still, and has yet to take the waker.
const TAKING: u64 = 0b1_0000_0000_0000;
/// The acquire will have no slot: the scheduler rejected it.
const REFUSED: u64 = 0b10_0000_0000_0000;

/// What an acquire's caller finds granted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Granted {
    /// A group the scheduler formed and sent, which the caller completes.
    Group(Dispatch),
    /// A slot handed over with no group: the caller's as one the fast path took is.
    Slot(u16),
    /// Nothing: the scheduler rejected it.
    Refused,
}

/// What `word` grants the acquire whose request is `leader`, if anything yet.
fn granted_as(word: u64, leader: u16) -> Option<Granted> {
    if word & TAKING != 0 {
        None
    } else if word & HANDED != 0 {
        Some(Granted::Slot((word >> 32) as u16))
    } else if word & REFUSED != 0 {
        Some(Granted::Refused)
    } else {
        decode(word, leader).map(Granted::Group)
    }
}

/// What the scheduler hands a caller that runs its own group: a dispatch, less the leader,
/// which is the caller's own request.
fn encode(dispatch: &Dispatch) -> u64 {
    GRANTED
        | if dispatch.exclusive { EXCLUSIVE } else { 0 }
        | if dispatch.bypass { BYPASS } else { 0 }
        | u64::from(dispatch.group) << 16
        | u64::from(dispatch.slot) << 32
        | u64::from(dispatch.last) << 48
}

/// The dispatch in `word`, led by `leader`, if `word` holds a grant.
fn decode(word: u64, leader: u16) -> Option<Dispatch> {
    (word & GRANTED != 0).then_some(Dispatch {
        group: (word >> 16) as u16,
        slot: (word >> 32) as u16,
        leader,
        last: (word >> 48) as u16,
        exclusive: word & EXCLUSIVE != 0,
        bypass: word & BYPASS != 0,
    })
}

/// A request's grant word; see the module docs. Every move is one store, one load or one swap.
pub(crate) struct AtomicGrant(AtomicU64);

impl AtomicGrant {
    pub(crate) fn new() -> AtomicGrant {
        AtomicGrant(AtomicU64::new(DISPATCH))
    }

    /// Start over: the caller runs the request, or the dispatch closure does. For the slab's
    /// claimer only, before the index is published. One store.
    #[inline]
    pub(crate) fn reset(&self, caller_runs: bool) {
        self.0.store(
            if caller_runs { WANTED } else { DISPATCH },
            Ordering::Relaxed,
        );
    }

    /// Does the caller run this request? For the scheduler as it attaches it: the push and pop
    /// order the claimer's reset before this. One load.
    #[inline]
    pub(crate) fn caller_runs(&self) -> bool {
        self.0.load(Ordering::Relaxed) != DISPATCH
    }

    /// The caller wants a slot and no group: an acquire. For the slab's claimer only, after the
    /// reset and before the request is published. One store.
    #[inline]
    pub(crate) fn want_slot(&self) {
        self.0.store(BARE, Ordering::Relaxed);
    }

    /// Does the caller wait for a slot and nothing more: an acquire, neither granted nor given
    /// up? For the scheduler, as it attaches the request. One load.
    #[inline]
    pub(crate) fn bare(&self) -> bool {
        self.0.load(Ordering::Relaxed) & !ARMED == BARE
    }

    /// Does the caller wait for a slot that may come with no group of the scheduler's: an
    /// acquire, or the leader of its key's flight? For the scheduler, of a request it has
    /// popped or adopted and not attached, which orders the claimer's stores before this as
    /// the pop does. One load. `false` once anything is granted, or its caller has gone.
    #[inline]
    pub(crate) fn sole(&self) -> bool {
        let word = self.0.load(Ordering::Relaxed);
        word & !ARMED == BARE || word == WANTED | FLIGHT
    }

    /// Hand `dispatch` to the caller. One swap. `true` if the caller is still there, and the
    /// scheduler wakes it; `false` if it gave up first, and the scheduler completes the group
    /// itself, since nobody else will.
    #[inline]
    pub(crate) fn grant(&self, dispatch: &Dispatch) -> bool {
        let prior = self.0.swap(encode(dispatch), Ordering::AcqRel);
        debug_assert!(
            prior == WANTED || prior == BARE || prior == GONE,
            "granted once, to an acquire"
        );
        prior != GONE
    }

    /// The caller, which has just led its key's flight and found no slot, waits for one as
    /// that flight's leader. For the slab's claimer only, before the request is pushed.
    /// One store.
    #[inline]
    pub(crate) fn wait_flight(&self) {
        self.0.store(WANTED | FLIGHT, Ordering::Relaxed);
    }

    /// Does the request wait for a slot as the leader of its key's flight, by its own
    /// caller's word, or did it until its caller gave up? For the scheduler, of a request it
    /// has popped and not attached, which orders the claimer's stores before this. One load.
    #[inline]
    pub(crate) fn leads_waiting_flight(&self) -> bool {
        let word = self.0.load(Ordering::Relaxed);
        word == WANTED | FLIGHT || word == GONE | FLIGHT
    }

    /// Hand `slot` to the caller that leads its key's flight and waited for it: a dispatch
    /// with no group, the caller's to end as one it formed itself. For the scheduler, as the
    /// group that kept the request's place starts. One swap. `true` if the caller is still
    /// there, to be woken; `false` if it gave up first, and the flight is the scheduler's
    /// to end.
    #[inline]
    pub(crate) fn grant_flight(&self, slot: u16, leader: u16, bypass: bool) -> bool {
        let bypass = if bypass { BYPASS } else { 0 };
        let word =
            GRANTED | DIRECT | FLIGHT | bypass | u64::from(slot) << 32 | u64::from(leader) << 48;
        let prior = self.0.swap(word, Ordering::AcqRel);
        debug_assert!(
            prior & !FLIGHT == WANTED || prior & !FLIGHT == GONE,
            "granted once, to the leader of a flight"
        );
        prior & !FLIGHT != GONE
    }

    /// The dispatch granted to the caller, if there is one yet. One load, which pairs with
    /// the grant's swap, so the dispatch is the scheduler's whole.
    #[inline]
    pub(crate) fn granted(&self, leader: u16) -> Option<Dispatch> {
        decode(self.0.load(Ordering::Acquire), leader)
    }

    /// The last request that had joined the group the word grants, for the caller that leads
    /// it and has read its grant: nothing moves the grant word of a request that leads a
    /// group, so this is what [`granted`](AtomicGrant::granted) told it. One load.
    #[inline]
    pub(crate) fn last(&self) -> u16 {
        (self.0.load(Ordering::Acquire) >> 48) as u16
    }

    /// The caller gives up before taking a grant. One swap. Returns the dispatch the
    /// scheduler granted meanwhile, which the caller then completes; `None` if there was none,
    /// and the scheduler will complete whatever it grants from now on.
    ///
    /// A caller that waits as the leader of its key's flight leaves that word too, so the
    /// scheduler, which may not have attached it yet, still ends the flight it began: the load
    /// ahead of the swap says which, and only a grant can come between the two, which the
    /// swap then returns.
    #[inline]
    pub(crate) fn leave(&self, leader: u16) -> Option<Dispatch> {
        let gone = if self.0.load(Ordering::Relaxed) == WANTED | FLIGHT {
            GONE | FLIGHT
        } else {
            GONE
        };
        decode(self.0.swap(gone, Ordering::AcqRel), leader)
    }

    /// Hand `slot` to the caller with no group; see [`resolve`](AtomicGrant::resolve). For whoever
    /// has the request to itself: a give-back that claimed it from the sole waiter's place or
    /// the line, or the scheduler.
    #[inline]
    pub(crate) fn hand(&self, waker: &UniqueWaker, slot: u16) -> bool {
        self.resolve(waker, GRANTED | HANDED | u64::from(slot) << 32)
    }

    /// Tell an acquire that it will have no slot; see [`resolve`](AtomicGrant::resolve).
    #[inline]
    pub(crate) fn refuse(&self, waker: &UniqueWaker) -> bool {
        self.resolve(waker, REFUSED)
    }

    /// Grant `dispatch` to an acquire; see [`resolve`](AtomicGrant::resolve).
    #[inline]
    pub(crate) fn grant_bare(&self, waker: &UniqueWaker, dispatch: &Dispatch) -> bool {
        self.resolve(waker, encode(dispatch))
    }

    /// Resolve an acquire that waits, and wake its caller: `true`, and what `word` says is the
    /// caller's, and so is the request, unless the word names a group. `false` if the caller
    /// gave up first: what `word` says is still the resolver's, and the request its to finish.
    /// For whoever has the request to itself, so that nobody else resolves it.
    ///
    /// Two swaps, and the waker's wake after them. The first takes the waker's slot from the
    /// caller, which put the waker there and said so in this word ([`ARMED`]); then the waker is
    /// taken out; and the second gives the slot back, empty, with the word. From then on the
    /// request is the caller's, to free if it likes, and the wake touches nothing of it. A caller
    /// that polls in between comes back, and one that gives up in between is found by the
    /// second swap. An acquire nobody has polled yet has no waker there, and is one
    /// compare-and-swap.
    #[inline]
    fn resolve(&self, waker: &UniqueWaker, word: u64) -> bool {
        let mut seen = self.0.load(Ordering::Relaxed);
        loop {
            let next = match seen {
                BARE => word,
                _ if seen == BARE | ARMED => word | ARMED | TAKING,
                _ => {
                    debug_assert_eq!(seen, GONE, "resolved once");
                    return false;
                }
            };
            match self
                .0
                .compare_exchange(seen, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(BARE) => return true,
                Ok(_) => break,
                Err(now) => seen = now,
            }
        }
        // SAFETY: the caller held the slot and gave it to whoever moves the word on from armed,
        // which is this, until the swap below.
        let taken = unsafe { waker.take_held() };
        if self.0.swap(word | ARMED, Ordering::AcqRel) == GONE {
            // It gave up in between, and left its waker to this.
            return false;
        }
        if let Some(taken) = taken {
            taken.wake();
        }
        true
    }

    /// Wait to be resolved, with `cx`'s waker: `None`, and whoever resolves the acquire wakes it.
    /// `Some`, and the word, if it has been resolved. `word` is what the caller has just read:
    /// [`BARE`], armed or not. Two compare-and-swaps, for a first poll and for any other.
    ///
    /// ## Safety
    ///
    /// The caller is the request's one poller.
    #[inline]
    unsafe fn wait(&self, slot: &UniqueWaker, word: u64, waker: &Waker) -> Option<u64> {
        /// Empties a slot that is held and not armed.
        struct Held<'a>(&'a UniqueWaker);
        impl Drop for Held<'_> {
            fn drop(&mut self) {
                // SAFETY: held, and nobody has been given it.
                drop(unsafe { self.0.take_held() });
            }
        }

        if word == BARE {
            if !slot.hold() {
                // A finisher of the index's last life is at the slot for an instant more.
                waker.wake_by_ref();
                return None;
            }
        } else if self
            .0
            .compare_exchange(BARE | ARMED, BARE, Ordering::Acquire, Ordering::Acquire)
            .is_err()
        {
            return Some(self.0.load(Ordering::Acquire));
        }
        let held = Held(slot);
        // SAFETY: held, by this caller: just now, or since it was armed, and the word was moved
        // back before anybody else moved it on.
        let old = unsafe { slot.put_held(waker) };
        match self
            .0
            .compare_exchange(BARE, BARE | ARMED, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => {
                core::mem::forget(held);
                drop(old);
                None
            }
            // Resolved in between, by somebody who found no waker to take.
            Err(now) => Some(now),
        }
    }

    /// The caller of an acquire gives up before it has taken what it was granted. One swap.
    /// Returns what that is, and whether the request is the caller's to free; `None` if there was
    /// nothing, and whoever resolves the acquire from now on finds that it went, and finishes
    /// the request.
    ///
    /// ## Safety
    ///
    /// The caller is the request's one poller, and polls it no more.
    #[inline]
    pub(crate) unsafe fn give_up(&self, slot: &UniqueWaker, leader: u16) -> Option<Granted> {
        let prior = self.0.swap(GONE, Ordering::AcqRel);
        if prior & TAKING != 0 {
            // Whoever is resolving it has the slot, and finds this swap with its own.
            return None;
        }
        if prior & ARMED != 0 {
            // SAFETY: held since this caller armed it. If it was resolved, whoever did is done
            // with the slot; and if not, nobody will come to it now.
            drop(unsafe { slot.take_held() });
        }
        granted_as(prior, leader)
    }

    /// The word. One load.
    #[inline]
    fn load(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    /// [`granted`](AtomicGrant::granted), for an acquire, which may be handed a slot with no
    /// group. One load.
    #[cfg(all(test, loom))]
    pub(crate) fn taken(&self, leader: u16) -> Option<Granted> {
        granted_as(self.0.load(Ordering::Acquire), leader)
    }

    /// The request at `leader` starts on `slot` with no group, formed by its own caller: the
    /// grant is in the word from the start. For the slab's claimer only, before the request is
    /// published. One store.
    #[inline]
    pub(crate) fn reset_direct(&self, slot: u16, leader: u16, runner: bool) {
        let side = if runner { RUNNER } else { 0 };
        let word = GRANTED | DIRECT | side | u64::from(slot) << 32 | u64::from(leader) << 48;
        self.0.store(word, Ordering::Release);
    }

    /// [`reset_direct`](AtomicGrant::reset_direct), for a caller that leads its key's flight
    /// and has just taken `slot` for it. By that caller alone: nobody else moves the grant
    /// word of a request that was never pushed. One store.
    #[inline]
    pub(crate) fn reset_flight(&self, slot: u16, leader: u16) {
        let word = GRANTED | DIRECT | FLIGHT | u64::from(slot) << 32 | u64::from(leader) << 48;
        self.0.store(word, Ordering::Release);
    }

    /// Does the word hold a direct dispatch? One load.
    #[inline]
    pub(crate) fn is_direct(&self) -> bool {
        self.0.load(Ordering::Acquire) & DIRECT != 0
    }

    /// For the scheduler, of a direct dispatch it has just adopted, which therefore stands
    /// until the scheduler ends it: the slot it holds, and whether a runner performs it. One
    /// load. Its end, which may come meanwhile, leaves both in the word.
    #[inline]
    pub(crate) fn adopted_slot(&self) -> (u16, bool) {
        let word = self.0.load(Ordering::Acquire);
        debug_assert!(
            word & (GRANTED | DIRECT) == GRANTED | DIRECT,
            "a direct dispatch"
        );
        ((word >> 32) as u16, word & RUNNER != 0)
    }

    /// The grant of a flight that [`leave`](AtomicGrant::leave) took out of the word goes
    /// back in, marked over: for the caller that found it there as it gave up, and ends the
    /// flight itself. One store, by the one party the word then belongs to.
    #[inline]
    pub(crate) fn restore_ended(&self, dispatch: &Dispatch) {
        let bypass = if dispatch.bypass { BYPASS } else { 0 };
        let word = GRANTED
            | DIRECT
            | FLIGHT
            | ENDED
            | bypass
            | u64::from(dispatch.slot) << 32
            | u64::from(dispatch.leader) << 48;
        self.0.store(word, Ordering::Release);
    }

    /// For the scheduler, of a lost flight that somebody has joined, which stands until the
    /// scheduler ends it: the slot it holds, and whether that slot was a bypass one. One
    /// load.
    #[inline]
    pub(crate) fn flight_lost(&self) -> (u16, bool) {
        let word = self.0.load(Ordering::Acquire);
        debug_assert!(
            word & (GRANTED | DIRECT | FLIGHT | ENDED) == GRANTED | DIRECT | FLIGHT | ENDED,
            "a flight that is over"
        );
        ((word >> 32) as u16, word & BYPASS != 0)
    }

    /// For the scheduler, for a follower of work that shares nothing: adopt the direct dispatch
    /// in the word, if one stands there neither adopted nor over. One load and one
    /// compare-and-swap. `true`, and whoever ends it finds it adopted, and ends it through the
    /// scheduler. `false` if its end came first.
    #[inline]
    pub(crate) fn adopt(&self) -> bool {
        let word = self.0.load(Ordering::Acquire);
        word & (GRANTED | DIRECT | ADOPTED | ENDED) == GRANTED | DIRECT
            && self
                .0
                .compare_exchange(word, word | ADOPTED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }

    /// The direct dispatch in the word is over, says whoever ran it: its `runner`, or its
    /// caller. One compare-and-swap, and one more if the scheduler adopted it between the load
    /// and the swap, which it does once. `Some`: whether the scheduler adopted it by this
    /// word, and whether it led its key's flight. `None` if the word holds no direct
    /// dispatch of that side's still to end: nothing to do.
    #[inline]
    pub(crate) fn conclude(&self, runner: bool) -> Option<Concluded> {
        let side = if runner { RUNNER } else { 0 };
        let mut word = self.0.load(Ordering::Acquire);
        loop {
            if word & (GRANTED | DIRECT | ENDED) != GRANTED | DIRECT || word & RUNNER != side {
                return None;
            }
            match self
                .0
                .compare_exchange(word, word | ENDED, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    return Some(Concluded {
                        adopted: word & ADOPTED != 0,
                        flight: word & FLIGHT != 0,
                    });
                }
                Err(now) => word = now,
            }
        }
    }
}

impl Default for AtomicGrant {
    fn default() -> AtomicGrant {
        AtomicGrant::new()
    }
}

/// What the end of a direct dispatch found in its grant word; see
/// [`AtomicGrant::conclude`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Concluded {
    /// The scheduler gave it a group, for a follower of work that shares nothing, and ends it.
    pub(crate) adopted: bool,
    /// It led the flight in its key's slot, which ends with it.
    pub(crate) flight: bool,
}

/// The pool's one place for a waiter the scheduler has not seen; see
/// [a sole waiter](self#a-sole-waiter). One word, zero while nobody waits there:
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
pub(crate) struct SoleWaiter(AtomicU64);

impl SoleWaiter {
    pub(crate) fn new() -> SoleWaiter {
        SoleWaiter(AtomicU64::new(0))
    }

    /// The word for the acquire whose request is `index`, on the claim of it that `generation`
    /// names.
    #[inline]
    fn word(index: u16, priority: Priority, weight: u16, generation: u16) -> u64 {
        debug_assert!(index != 0, "request zero is nobody");
        u64::from(index)
            | u64::from(weight) << 16
            | (priority.index() as u64) << 32
            | u64::from(generation) << 48
    }

    /// The request, the priority and the weight of the waiter in `word`.
    #[inline]
    fn read(word: u64) -> (u16, Priority, u16) {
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
    fn publish(&self, word: u64) -> bool {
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

/// The most acquires a [`Line`] holds. Its two positions are bytes.
pub(crate) const LINE: usize = 128;

/// The acquires that go next, in order, for whoever gives a slot back to hand it to without the
/// scheduler; see [the line](self#the-line). One word, zero while the line is closed:
///
/// ```text
/// bits    field     meaning
///  0..8   next      the first place nobody has claimed
///  8..16  end       the places filled
/// 16..18  priority  the rank they all wait at
/// 18      goes on   the rank's ring is open, and goes on where the line ends
/// 19..64  opening   which opening of the line this is, from one
/// ```
///
/// The scheduler alone opens and closes it. The places and the weight are written while it is
/// closed, and published by the word. Whoever claims the place at `next` reads the place first
/// and then moves the word on by one compare-and-swap from the word it read: if that takes, the
/// line stood open, at that opening, the whole time between, so what it read is that opening's.
pub(crate) struct Line {
    word: AtomicU64,
    /// What each of them weighs: a slot goes on with the weight it was taken with.
    weight: AtomicU16,
    /// Was the pool full when a take was last refused? A hint for the next to come, which looks
    /// before it moves the pool status while this is up; see [`still_full`]. Here because every take
    /// reads this line already, and it seldom moves.
    full: AtomicBool,
    /// The requests, in order.
    places: Box<[AtomicU16]>,
}

/// The front of an open [`Line`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct Front {
    word: u64,
    index: u16,
    weight: u16,
    /// Is this the place that, once claimed, leaves the line short enough to fill again?
    runs_low: bool,
}

impl Line {
    const END: u32 = 8;
    const PRIORITY: u32 = 16;
    const GOES_ON: u32 = 18;
    const OPENING: u32 = 19;

    /// A closed line with room for `places`, and never more than [`LINE`].
    pub(crate) fn new(places: usize) -> Line {
        Line {
            word: AtomicU64::new(0),
            weight: AtomicU16::new(0),
            full: AtomicBool::new(false),
            places: (0..places.min(LINE)).map(|_| AtomicU16::new(0)).collect(),
        }
    }

    /// Was the pool full when somebody last found out? One load, of the line [`stands`](Line::stands)
    /// is on.
    #[inline(always)]
    pub(crate) fn was_full(&self) -> bool {
        self.full.load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Say whether the pool is full. One store.
    pub(crate) fn set_full(&self, full: bool) {
        self.full.store(full, core::sync::atomic::Ordering::Relaxed);
    }

    /// How many it has room for.
    pub(crate) fn capacity(&self) -> usize {
        self.places.len()
    }

    /// Put `index` at `place`. By the scheduler, while the line is closed. One store.
    #[inline]
    pub(crate) fn put(&self, place: usize, index: u16) {
        self.places[place].store(index, Ordering::Relaxed);
    }

    /// Open the line on its first `end` places, for the `opening`th time. By the scheduler, once
    /// they are filled. Two stores.
    #[inline]
    pub(crate) fn open(
        &self,
        end: usize,
        priority: Priority,
        weight: u16,
        goes_on: bool,
        opening: u64,
    ) {
        debug_assert!(end > 0 && end <= self.places.len());
        self.weight.store(weight, Ordering::Relaxed);
        self.word.store(
            (end as u64) << Self::END
                | (priority.index() as u64) << Self::PRIORITY
                | u64::from(goes_on) << Self::GOES_ON
                | opening << Self::OPENING,
            Ordering::Release,
        );
    }

    /// Close the line: from here nobody claims from it. By the scheduler, which has everyone past
    /// the places claimed back. One swap. Returns how many were claimed, whose requests are
    /// their claimers' to see through.
    #[inline]
    pub(crate) fn close(&self) -> usize {
        (self.word.swap(0, Ordering::AcqRel) & 0xff) as usize
    }

    /// How many have been claimed so far. By the scheduler, of the line it has open. One load.
    #[inline]
    pub(crate) fn claimed(&self) -> usize {
        (self.word.load(Ordering::Acquire) & 0xff) as usize
    }

    /// Does the line stand: are slots given back handed along, by whoever gives them back? One load,
    /// of a word only the scheduler and whoever is in line move, which is all that a give-back
    /// or a take beside a closed line makes.
    #[inline(always)]
    pub(crate) fn stands(&self) -> bool {
        self.word.load(Ordering::Acquire) != 0
    }

    /// The word, if everyone in line has been claimed, or nobody was in it. One load.
    #[inline]
    fn used_up(&self) -> Option<u64> {
        let word = self.word.load(Ordering::Acquire);
        (word & 0xff >= word >> Self::END & 0xff).then_some(word)
    }

    /// Who is next, if the line stands at `priority` and is not used up. Three loads.
    #[inline]
    fn front(&self, priority: Priority) -> Option<Front> {
        let word = self.word.load(Ordering::Acquire);
        let (next, end) = (word & 0xff, word >> Self::END & 0xff);
        let stands = (word >> Self::PRIORITY) as usize & 0b11 == priority.index();
        (stands && next < end).then(|| Front {
            word,
            index: self.places[next as usize].load(Ordering::Relaxed),
            weight: self.weight.load(Ordering::Relaxed),
            // With a quarter of it left, and so while slots still go from hand to hand: filled
            // only once a slot had come back to nobody, it would leave slots idle for as long
            // as the scheduler takes to wake. A short line, as the last of it is claimed: the
            // tick that brings finds more to put in one, or clears the rank's mark. One that the
            // ring goes on from is not filled at all.
            runs_low: word >> Self::GOES_ON & 1 == 0 && end - next - 1 == end / 4,
        })
    }

    /// Claim `front`, if it is still next. One compare-and-swap. The request is the claimer's
    /// alone to grant or to finish if it takes.
    #[inline]
    fn claim(&self, front: Front) -> bool {
        self.word
            .compare_exchange(
                front.word,
                front.word + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
    }
}

/// What a caller acquiring without the scheduler goes by: the scheduler's limits and `accepts`,
/// as of its last tick. Plain atomics; the scheduler stores them, callers load them. The limits
/// go through `sync`, so loom checks that a give-back reads the ones its decision to notify needs;
/// see [`wanted`].
pub(crate) struct PublishedPolicy {
    /// `Policy::limit` for each priority, by its index, each packed into a word of its own: an
    /// acquire loads its own rank's, and a give-back those of the ranks that wait.
    limits: [AtomicU64; 4],
    /// `Policy::accepts`, as a pointer.
    accepts: AtomicPtr<()>,
    /// Does the policy let a follower of every priority join a group in flight, for some while?
    /// Only then may work that coalesces start without the scheduler: whoever asks for the
    /// same while it is in flight can still join it.
    coalesces_in_flight: AtomicBool,
    /// `Policy::coalesce_window` for each priority, by its index, in nanoseconds: how long after a
    /// flight left a caller at that priority may still join it.
    windows: [core::sync::atomic::AtomicU64; 4],
    /// Does no priority's window ever close? Then nobody counts from the moment a flight
    /// left, and nobody reads the clock for it; see [`leaves`].
    windows_never_close: AtomicBool,
    /// Does the policy let a batch linger? Then a batch's linger counts from the tick
    /// that attaches its first request, and a request that batches notifies the scheduler for that
    /// tick. `true` until the scheduler has said.
    lingers: AtomicBool,
    /// Does some batch say in its key's word that it is open? A hint, for a request that
    /// batches to go by before it looks at that word, which the scheduler moves for every
    /// group of the key: the scheduler stores it as a tick ends, when it has changed.
    open_batches: AtomicBool,
    /// `Policy::reject_below_floor`: does raising the floor shed what is below it? Read by
    /// whoever raises it.
    reject_below_floor: core::sync::atomic::AtomicBool,
    /// `Policy::resolved_request_limits`: the last request index work at each priority may
    /// claim, by the priority's index. Read by whoever claims one.
    request_limits: [core::sync::atomic::AtomicU16; 4],
}

impl PublishedPolicy {
    pub(crate) fn new(limits: [Limit; 4], may_take: fn(Profile) -> bool) -> PublishedPolicy {
        PublishedPolicy {
            limits: limits.map(|limit| AtomicU64::new(limit.to_bits())),
            accepts: AtomicPtr::new(may_take as *mut ()),
            coalesces_in_flight: AtomicBool::new(false),
            windows: [const { core::sync::atomic::AtomicU64::new(0) }; 4],
            windows_never_close: AtomicBool::new(false),
            lingers: AtomicBool::new(true),
            open_batches: AtomicBool::new(false),
            reject_below_floor: core::sync::atomic::AtomicBool::new(false),
            request_limits: [const { core::sync::atomic::AtomicU16::new(u16::MAX) }; 4],
        }
    }

    /// How much of the pool's room for requests each priority may use. Stored as the limits
    /// are.
    pub(crate) fn publish_request_limits(&self, limits: [u16; 4]) {
        for (stored, limit) in self.request_limits.iter().zip(limits) {
            stored.store(limit, core::sync::atomic::Ordering::Relaxed);
        }
    }

    /// The last request index work at `priority` may claim: one load.
    #[inline(always)]
    pub(crate) fn request_limit(&self, priority: Priority) -> u16 {
        self.request_limits[priority.index()].load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Whether a raised floor rejects what is below it. Stored as the limits are.
    pub(crate) fn publish_reject_below_floor(&self, reject: bool) {
        self.reject_below_floor
            .store(reject, core::sync::atomic::Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn reject_below_floor(&self) -> bool {
        self.reject_below_floor
            .load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Whether the policy lets batches linger. Stored as the limits are.
    pub(crate) fn publish_lingers(&self, lingers: bool) {
        self.lingers
            .store(lingers, core::sync::atomic::Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn lingers(&self) -> bool {
        self.lingers.load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Whether some batch may say in its key's word that it is open. Stored by the scheduler
    /// as a tick ends, when it has changed; a request that reads it wrong only notifies the
    /// scheduler where it need not have, or looks where it need not have.
    pub(crate) fn publish_open_batches(&self, open_batches: bool) {
        self.open_batches
            .store(open_batches, core::sync::atomic::Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn open_batches(&self) -> bool {
        self.open_batches
            .load(core::sync::atomic::Ordering::Relaxed)
    }

    /// What a flight goes by besides: each priority's coalesce window, in nanoseconds, and with
    /// them whether the policy lets followers of every priority join in flight at all. Stored as
    /// the limits are.
    pub(crate) fn publish_coalesce_windows(&self, windows: [u64; 4]) {
        for (stored, window) in self.windows.iter().zip(windows) {
            stored.store(window, core::sync::atomic::Ordering::Relaxed);
        }
        self.coalesces_in_flight.store(
            windows.iter().all(|&window| window != 0),
            core::sync::atomic::Ordering::Relaxed,
        );
        self.windows_never_close.store(
            windows.iter().all(|&window| window == u64::MAX),
            core::sync::atomic::Ordering::Relaxed,
        );
    }

    /// How long after a flight left a caller at `priority` may still join it, in nanoseconds.
    #[inline]
    fn window(&self, priority: Priority) -> u64 {
        self.windows[priority.index()].load(core::sync::atomic::Ordering::Relaxed)
    }

    #[inline]
    fn coalesces_in_flight(&self) -> bool {
        self.coalesces_in_flight
            .load(core::sync::atomic::Ordering::Relaxed)
    }

    #[inline]
    fn windows_never_close(&self) -> bool {
        self.windows_never_close
            .load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Store the new published policy. For the scheduler, at the start of a tick that finds its
    /// policy changed since it last stored it; so a change waits for the next tick, which a parked
    /// scheduler makes only when something notifies it or its deadline comes.
    pub(crate) fn publish(&self, limits: [Limit; 4], may_take: fn(Profile) -> bool) {
        for (stored, limit) in self.limits.iter().zip(limits) {
            stored.store(limit.to_bits(), Ordering::Relaxed);
        }
        self.accepts
            .store(may_take as *mut (), core::sync::atomic::Ordering::Release);
    }

    /// `priority`'s limit: one load.
    #[inline]
    pub(crate) fn limit(&self, priority: Priority) -> Limit {
        Limit::from_bits(self.limits[priority.index()].load(Ordering::Relaxed))
    }

    #[inline]
    pub(crate) fn accepts(&self, profile: Profile) -> bool {
        let may_take = self.accepts.load(core::sync::atomic::Ordering::Acquire);
        // SAFETY: only `new` and `publish` store here, each a `fn(Profile) -> bool` cast to a
        // pointer, so this is that function pointer back.
        let may_take = unsafe { core::mem::transmute::<*mut (), fn(Profile) -> bool>(may_take) };
        may_take(profile)
    }
}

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
fn refused<Req, Res>(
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
#[inline]
fn unmarked(word: PoolStatus, priority: Priority) -> bool {
    word.queued() & queued_bit(priority) == 0
}

/// Why the fast path took no slot, as far as its caller goes by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TakeFailed {
    /// A notification is owed: an add undone, or a count given back, that the scheduler may
    /// want; see [`wanted`].
    pub(crate) owed: bool,
    /// The pool is shedding work of this priority: the scheduler would reject it.
    pub(crate) rejected: bool,
    /// The pool status refused the take, in a word that does not show the caller's rank
    /// marked: a caller that queues for a slot marks it, once it has pushed; see
    /// [`push_marked`]. Down for a take that was
    /// never the pool status's to decide, an exclusive job's or work the policy will not take.
    pub(crate) mark: bool,
}

/// Give back a slot the fast path took, and the `weight` it took it with. If an acquire waits
/// as the sole waiter for exactly that, the slot goes straight on to it, count and all: three
/// loads, one compare-and-swap, one swap and a wake; see [`hand_on`]. Otherwise the index goes back,
/// then the count, so a take the count admits finds an index: one `fetch_and` and one
/// `fetch_sub`, with a load of the waiter's place before the two and another after, and a
/// notification only if one is owed; see [`owed`].
#[inline]
fn give_back<Req, Res>(shared: &Shared<Req, Res>, slot: u16, weight: u16) {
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
const CROSSINGS: usize = 4;

/// What came of [`take_for`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Taken {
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
fn take_for(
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
fn hand_back<Req, Res>(shared: &Shared<Req, Res>, slot: u16, weight: u16) -> Option<PoolStatus> {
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

/// What became of a slot that was to be [handed along](hand_along).
enum Offered {
    /// It is somebody's, with its count and its weight: nothing was released and nothing taken.
    Handed,
    /// Nobody waited, and it is back in the pool, which was this, but for marks that stood for
    /// nobody and are cleared.
    Back(PoolStatus),
    /// It is still the giver's, to give back the ordinary way.
    Kept,
}

/// Hand a slot that is being given back to whoever is next, in [the line](self#the-line) or in
/// the open ring behind it, if the scheduler would grant it that slot. Whoever is next and has
/// given up is finished here, and the slot offered to the one behind. Whoever leaves a line
/// short that no ring goes on from notifies the scheduler, which fills it again; and whoever finds
/// that nobody waits any more clears the marks.
#[inline(never)]
fn hand_along<Req, Res>(shared: &Shared<Req, Res>, slot: u16, weight: u16) -> Offered {
    let mut runs_low = false;
    let offered = loop {
        match look_along(shared, weight) {
            Along::Next(next) => {
                runs_low |= next.runs_low;
                if hand_slot(shared, next.index, slot) {
                    break Offered::Handed;
                }
            }
            Along::Nobody { pool, line } => {
                break give_back_unmarked(shared, slot, weight, pool, line);
            }
            Along::Ordered => break Offered::Kept,
        }
    };
    if runs_low {
        shared.notify_as(Notifier::RunsOn);
    }
    offered
}

/// What [`look_along`] finds.
enum Along {
    /// Claimed, and the caller's alone to resolve.
    Next(Next),
    /// Ranks are marked in `pool`, and nobody waits at them: neither with the scheduler, nor in
    /// line, whose word is `line`, nor in their rings.
    Nobody { pool: PoolStatus, line: u64 },
    /// Who goes next is the scheduler's to say.
    Ordered,
}

/// Whom [`look_along`] claimed.
struct Next {
    index: u16,
    /// The line is short now, and the scheduler is to fill it.
    runs_low: bool,
}

/// [`hand_along`]'s decision and its claim. One load of the pool says which ranks are marked, and
/// the most urgent of them goes first: the line, if it stands at that rank; then whoever waits
/// as the sole waiter; then the rank's ring, if the scheduler has opened it. That is the order
/// they came in. The scheduler opens a ring only while it holds nobody of that rank who is not in
/// line; and nobody comes to wait as the sole waiter beside a mark, nor does the line stand past
/// the moment its rank's mark is cleared, but used up.
///
/// The scheduler's to say, if a marked rank's ring is closed; or if whoever is next is not an
/// acquire of this very weight, or not to be admitted once this slot is counted back, under
/// the limit the scheduler last published. Then the slot goes back to the pool, and the marks see
/// to it that the scheduler is notified.
///
/// The ring is looked at first, and claimed last: a claim that takes says that the ring stood
/// open from the one to the other, and while it does nobody joins the line; and whoever is
/// found at the front of a ring was pushed after the sole waiter that is looked for then.
#[inline]
fn look_along<Req, Res>(shared: &Shared<Req, Res>, weight: u16) -> Along {
    'look: loop {
        let pool = shared.status.load();
        if pool.exclusive().is_active() {
            return Along::Ordered;
        }
        for priority in [Priority::Critical, Priority::Interactive] {
            let marked = pool.queued() & queued_bit(priority) != 0;
            let admitted = || {
                pool.released(weight)
                    .admits(priority, shared.published.limit(priority))
            };
            let ring = shared.queue.ring(priority);
            let behind = if marked {
                ring.front()
            } else {
                ring::Front::Empty
            };
            if marked && let Some(front) = shared.line.front(priority) {
                if front.weight != weight || !admitted() {
                    return Along::Ordered;
                }
                if shared.line.claim(front) {
                    return Along::Next(Next {
                        index: front.index,
                        runs_low: front.runs_low,
                    });
                }
                // Somebody else took that place, or the scheduler closed the line.
                continue 'look;
            }
            let waiter = shared.sole_waiter.waiter();
            if waiter != 0 {
                let (index, rank, wants) = SoleWaiter::read(waiter);
                if rank == priority {
                    if wants != weight || !admitted() {
                        return Along::Ordered;
                    }
                    if shared.sole_waiter.claim(waiter) {
                        return Along::Next(Next {
                            index,
                            runs_low: false,
                        });
                    }
                    continue 'look;
                }
            }
            match behind {
                ring::Front::Closed => return Along::Ordered,
                ring::Front::Empty => {}
                ring::Front::At(at) => {
                    let entry = Entry::from_bits(at.value);
                    if !takes_a_slot(shared, entry, weight) || !admitted() {
                        return Along::Ordered;
                    }
                    if ring.claim(at) {
                        return Along::Next(Next {
                            index: entry.index,
                            runs_low: false,
                        });
                    }
                    continue 'look;
                }
            }
        }
        let theirs = queued_bit(Priority::Critical) | queued_bit(Priority::Interactive);
        return match shared.line.used_up() {
            Some(line) if line != 0 && pool.queued() & !theirs == 0 => Along::Nobody { pool, line },
            _ => Along::Ordered,
        };
    }
}

/// Nobody waits at the ranks marked in `pool`, as [`look_along`] found: give the slot back and
/// clear the marks, by one move, so that the next to come takes a slot as if nobody ever had
/// waited, and no tick is made to say so. If the pool has moved since, the slot goes back the
/// ordinary way, and the marks stay.
///
/// Somebody may have been pushed meanwhile who rests on a mark ([`rests_on_mark`]), or the scheduler
/// may have begun to tick, and count on one. So this looks again, past a fence. Whoever was pushed
/// has one between its push and its look at the pool, and the scheduler one between its closing of
/// the rings and its look at the marks: of two such fences one comes first, and either this finds
/// the push, or the ring closed, or the other finds the mark gone. What this finds, it puts
/// right: the marks go back, and the scheduler is notified.
fn give_back_unmarked<Req, Res>(
    shared: &Shared<Req, Res>,
    slot: u16,
    weight: u16,
    pool: PoolStatus,
    line: u64,
) -> Offered {
    shared.slots.release_home(slot);
    if !shared.status.release_unmarked(pool, weight) {
        return Offered::Back(shared.status.release(weight));
    }
    if !still_nobody(&shared.line, line, pool.queued(), |priority| {
        shared.queue.ring(priority).front()
    }) {
        shared.status.queue(pool.queued());
        shared.notify_as(Notifier::RunsOn);
    }
    Offered::Back(pool.with_queued(0))
}

/// [`give_back_unmarked`]'s second look: does the line stand as it did, used up, and is there
/// nobody in the open rings of the ranks `marks` says?
#[inline]
fn still_nobody(
    line: &Line,
    word: u64,
    marks: u8,
    front: impl Fn(Priority) -> ring::Front,
) -> bool {
    fence(Ordering::SeqCst);
    line.word.load(Ordering::Acquire) == word
        && [Priority::Critical, Priority::Interactive]
            .into_iter()
            .all(|priority| {
                marks & queued_bit(priority) == 0 || front(priority) == ring::Front::Empty
            })
}

/// Is the request `entry` names an acquire that a slot taken with `weight` will do for, as it
/// is: one that shares the pool, and that the policy takes? Of the entry at the front of an
/// open ring, whose request stands for as long as nobody claims it. If somebody has, what this
/// reads may be another's, and the claim that follows fails.
#[inline]
fn takes_a_slot<Req, Res>(shared: &Shared<Req, Res>, entry: Entry, weight: u16) -> bool {
    let node = shared.requests.get(entry.index);
    let profile = node.word().load().profile();
    node.grant().bare()
        && node.generation() == entry.generation
        && node.weight() == weight
        && !matches!(profile.access(), Access::Exclusive)
        && shared.published.accepts(profile)
}

/// [`hand_slot`], for a request that leads its key's flight and waited for a slot of the
/// pool: the flight leaves now, on `slot`, and its leader is granted a dispatch with no
/// group, which it ends as one it formed itself. What the scheduler does as the group that
/// kept such a leader's place starts, and by the same moves: the leader attached as the
/// leader of no group, the moment the flight left in its key's slot and the wait out of its
/// word, then the grant. The clock is the driver's, read once.
///
/// `false` if its caller gave up while it waited. Nobody will run the flight: it is ended
/// here, whoever joined it reads no response, as the members of a group whose leader went
/// before its grant do, and the slot is still the hander's.
#[cold]
#[inline(never)]
fn hand_flight<Req, Res>(shared: &Shared<Req, Res>, leader: u16, slot: u16) -> bool {
    let node = shared.requests.get(leader);
    let key = node.key();
    let mut word = node.word().load();
    // A caller that gave up cancelled first, and the grant finds that it went.
    while !word.history().cancelled() {
        match node.word().attach(word, Role::Leader, 0) {
            Ok(_) => break,
            Err(now) => word = now,
        }
    }
    let clock = shared
        .clock
        .get()
        .expect("nobody waits as the sole waiter with no driver");
    shared.flights.start(key, leaves(shared, *clock));
    if node.grant().grant_flight(slot, leader, false) {
        probe!(WakeGrant);
        node.wake();
        return true;
    }
    let followers = shared.flights.end(key);
    finish_flight(shared, leader, key, followers);
    finish(shared, leader);
    false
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

/// [`hand_on`]'s decision and its claim, on the words they read and move: would the scheduler
/// grant `waiter` a slot that weighs `weight` as it comes back, and is the waiter still there
/// to be claimed? One load of the park state, one of the pool, its rank's limit, and one
/// compare-and-swap.
///
/// The park state is read first. Asleep, the scheduler has been notified of nothing since the
/// waiter came to the place, so nothing has been pushed for it to order the waiter against. A
/// push that notifies it after that load came as the slot went back, and no later.
#[inline]
fn claim_for(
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
fn settle(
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

/// May a request with this key and profile share a group: join one open for its key, or be
/// joined on its own?
#[inline]
pub(crate) fn shares(profile: Profile, key: u64) -> bool {
    key != 0 && profile.sharing() != Sharing::Unshared
}

/// A direct dispatch of work that shares nothing: the request at `index`, which its caller
/// has claimed and reset and not yet published, takes its slot as an acquire's fast path does,
/// [`take`], and starts at once with no group, no tick and no wake. Its caller leads it, or
/// its `runner` performs it. `Ok` is the slot. `Err` sends the request to the scheduler, with
/// nothing changed, and says whether a notification is owed for a take that was undone ([`take`]):
/// a push that notifies the scheduler settles it, and one that would not must notify the scheduler
/// for it.
///
/// So it passes what an acquire may pass: a request pushed and not yet popped, for at most the
/// scheduler's next tick.
///
/// Only once a driver has handed the pool its clock; see [`Pool::hand_clock`]. A scheduler
/// ticked by hand decides everything itself, tick by tick, by whatever clock it is given.
///
/// The request is attached as it stands, the leader of group zero: no group. The scheduler gives
/// it one only for an explicit [follow](Pool::follow) of it, by its grant word; see
/// [`end_direct`]. Work that may share a group by its key starts by [`enter_flight`] instead.
#[inline]
pub(crate) fn dispatch_direct<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    weight: u16,
    runner: bool,
) -> Result<u16, bool> {
    match shared.clock.get() {
        Some(_) => dispatch_direct_by(shared, index, profile, weight, runner),
        None => Err(false),
    }
}

/// What [`dispatch_direct`] does once a driver drives the pool: [`take`], which is small now
/// that all it does without room is a call, and two stores.
#[inline]
fn dispatch_direct_by<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    weight: u16,
    runner: bool,
) -> Result<u16, bool> {
    // A runner's work looks before it takes: one load of the pool status, and no take that would be
    // undone. With every slot busy a submission's add and undo cost it far more than the two
    // instructions, measured at 40 to 50 ns in 650 with four slots for sixteen tasks, and the
    // look takes most of that back for a few nanoseconds where there is room. A caller that
    // leads its own work does not look: its undone take costs it under 10 ns, less than the
    // look costs it with room, where the load and the add are two visits to a contended line.
    if runner {
        let priority = profile.priority();
        let limit = shared.published.limit(priority);
        if !shared.status.load().admits_fast(priority, limit) {
            return Err(false);
        }
    }
    // An undo that owes a notification gets it from the push that follows.
    let slot = take(shared, profile, weight).map_err(|failed| failed.owed)?;
    let node = shared.requests.get(index);
    node.word()
        .reset(Request::new(profile).attached(Role::Leader, 0));
    node.grant().reset_direct(slot, index, runner);
    Ok(slot)
}

/// How many times a caller looks at its key's slot again, after a compare-and-swap that lost
/// to another caller's or a flight between two stamps, before it goes to the scheduler. Each
/// loss is somebody else's gain, so the callers of a key make progress together; the bound
/// only keeps one of them from spinning behind a leader the system has taken off its
/// processor.
const TRIES: usize = 16;

/// The request at `index`, entered for `key` with work that coalesces, and claimed and reset and
/// not yet published, takes its place in the key's flight with no scheduler: it leads the
/// flight, if none is in the key's [slot](crate::flights), or joins the one that is.
/// `Ok` if it leads with its slot taken, or has joined: its caller has nothing more to do
/// but poll. `Err` sends the request to the scheduler: as it stands, or as the leader of
/// the flight, waiting for a slot of the pool, which its grant word then says.
///
/// What the scheduler would have decided, each from words published for it:
///
/// - a leader takes its slot as an acquire does, [`take`]: room under its priority's limit,
///   nothing waiting at its priority or above, the exclusive state open. With no room it waits
///   its turn with the scheduler, while its flight gathers whoever comes for the key meanwhile;
/// - a request joins a flight in the air only within the policy's coalesce window for its own
///   priority, counted from the moment the flight left, by the clock the driver handed over;
/// - a request joins a flight that still waits for its slot whatever the window, but only
///   at a priority no higher than its leader's: a more urgent one moves the flight up the
///   scheduler's queue, which is the scheduler's to do;
/// - work the policy will not take, and a request capped in how many it will share with,
///   are the scheduler's to decide, and so is any key the scheduler holds a group of its
///   own for.
///
/// Only work that coalesces takes a place here, and of that only what does not batch leads: a
/// batch forms before its group starts, among requests the scheduler attaches together, and
/// work that batches and does not coalesce is the scheduler's whatever is in flight for its key, as
/// the scheduler itself joins no such request to a flight. Only once a driver has handed the
/// pool its clock, and only while the policy lets a follower of every priority join a group in
/// flight for some while.
#[inline]
pub(crate) fn enter_flight<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
) -> Result<(), ()> {
    match shared.clock.get() {
        Some(&clock) => enter_flight_by(shared, index, profile, key, weight, clock),
        None => Err(()),
    }
}

/// What [`enter_flight`] does once it has the driver's clock.
#[inline(never)]
fn enter_flight_by<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    clock: fn() -> Instant,
) -> Result<(), ()> {
    let node = shared.requests.get(index);
    let sharing = profile.sharing();
    // Work that only batches follows nothing: each member of a batch reads a response of its
    // own, and a flight has one response for everyone on it.
    if !shared.published.coalesces_in_flight()
        || !sharing.coalesces()
        || node.max_batch_size() != u16::MAX
        || matches!(profile.access(), Access::Exclusive)
    {
        return Err(());
    }
    let flights = &shared.flights;
    let leads = !sharing.batches();
    // The claim is the first look: it takes the slot, or returns what stands there. Whether
    // the policy takes the work at all is asked by the take that follows, as of an acquire: a
    // leader it rejects is rejected by the scheduler, and its flight ended with it.
    let mut seen = if leads {
        match flights.claim(key, index) {
            Ok(claimed) => return lead_flight(shared, index, profile, key, weight, clock, claimed),
            Err(seen) => seen,
        }
    } else {
        flights.look(key)
    };
    // Nobody follows a flight with work the policy will not take: the scheduler rejects it.
    if !shared.published.accepts(profile) {
        return Err(());
    }
    let priority = profile.priority();
    // The clock is read once, for the first flight that asks it: a later look in this call
    // goes by the same moment, as every request a tick attaches goes by the tick's one read.
    let mut now = None;
    // Attached as a follower of no group while it tries to join, and as it was before it leaves
    // here any other way: nobody reads the word of a request that is on no list.
    let mut attached = false;
    let detach = |attached: bool| {
        if attached {
            node.word().reset(Request::new(profile));
            node.set_next(0);
        }
    };
    for _ in 0..TRIES {
        if seen.free() {
            if !leads {
                break;
            }
            detach(attached);
            attached = false;
            match flights.claim(key, index) {
                Ok(claimed) => {
                    return lead_flight(shared, index, profile, key, weight, clock, claimed);
                }
                Err(now) => seen = now,
            }
            continue;
        }
        // Another key's flight, or a key the scheduler has reserved: the scheduler's to decide.
        if !seen.open() {
            break;
        }
        match flights.admits(key, seen, priority.index() as u8, |left| {
            // A window that never closes is asked nothing, and the clock is not read.
            let window = shared.published.window(priority);
            window == u64::MAX || {
                let now = *now.get_or_insert_with(|| shared.nanos(clock()));
                now.saturating_sub(left) <= window
            }
        }) {
            Admits::Join => {}
            Admits::Look => {
                core::hint::spin_loop();
                seen = flights.look(key);
                continue;
            }
            Admits::No => break,
        }
        // Attached, and linked to whoever joined last, before the swap that publishes both.
        if !attached {
            node.word()
                .reset(Request::new(profile).attached(Role::Follower, 0));
            attached = true;
        }
        node.set_next(seen.top());
        match flights.join(key, seen, index) {
            Ok(()) => {
                probe!(Joined);
                return Ok(());
            }
            Err(now) => seen = now,
        }
    }
    detach(attached);
    Err(())
}

/// The request at `index` has just claimed `key`'s slot, and leads the flight there. It
/// takes its slot of the pool as an acquire does, stamps when it left, and is granted its
/// own dispatch: `Ok`. With no room, work the scheduler would simply hold until a slot
/// came, interactive or critical, stays the flight's leader and waits its turn with the
/// scheduler, and its grant word says so; anything else ends the flight it began, sends
/// on whoever joined in that moment, and goes to the scheduler as any request does. Both
/// are `Err`: the caller pushes the request.
#[inline]
fn lead_flight<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    clock: fn() -> Instant,
    claimed: Claimed<'_>,
) -> Result<(), ()> {
    let node = shared.requests.get(index);
    match take(shared, profile, weight) {
        Ok(slot) => {
            node.word()
                .reset(Request::new(profile).attached(Role::Leader, 0));
            claimed.stamp(leaves(shared, clock));
            node.grant().reset_flight(slot, index);
            Ok(())
        }
        // A leader the pool is shedding goes to the scheduler all the same, which rejects it
        // and sends on whoever joined it meanwhile.
        Err(failed) => wait_or_finish(shared, index, profile, key, weight, failed.owed, clock),
    }
}

/// [`lead_flight`], for a leader that found no room. Out of line: a leader with room goes nowhere
/// near it. `Ok` if nothing is left for its caller to do but poll: it waits as the sole waiter,
/// where whoever gives a slot back hands it that slot, or room came as it wrote itself in and it
/// leads after all. `Err` if the request is the scheduler's, by a push, which also notifies
/// the scheduler for an undo that `owes` a notification.
///
/// Its flight says that it waits before anybody can hand it a slot, so whoever does finds
/// a flight to send off ([`hand_flight`]).
#[cold]
#[inline(never)]
fn wait_or_finish<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    owes: bool,
    clock: fn() -> Instant,
) -> Result<(), ()> {
    if profile.priority() < Priority::Interactive {
        // Background work is timed and best-effort work with no room is rejected, each
        // with its group and everyone on it: the scheduler's to do, in a group of its own.
        send_on(shared, shared.flights.end(key));
        return Err(());
    }
    shared.flights.wait(key, profile.priority().index() as u8);
    shared.requests.get(index).grant().wait_flight();
    wait_alone_or_finish(shared, index, profile, key, weight, owes, clock)
}

/// [`wait_or_finish`], for a leader whose flight says that it waits: as the sole waiter if it may,
/// where whoever gives a slot back hands it that slot, and otherwise with the scheduler.
///
/// The scheduler moves a flight up for a more urgent request it joins to it, in the
/// flight's word, and the tick that does so takes the leader out of the place to attach it at
/// that priority. A leader that was not there yet for that tick to find looks at its word
/// once it is, and notifies the scheduler if it was moved up: one of the two sees the other, so no
/// flight rests in the sole waiter's place at a priority below the one it waits at.
fn wait_alone_or_finish<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    owes: bool,
    clock: fn() -> Instant,
) -> Result<(), ()> {
    let node = shared.requests.get(index);
    match wait_as_sole_waiter(shared, index, profile, weight, owes) {
        Wait::SoleWaiter => {
            if moved_up(&shared.flights, key, profile.priority()) {
                shared.notify();
            }
            Ok(())
        }
        Wait::Took(slot) => {
            // Nobody ever saw the request wait: it leaves now, as one that found room.
            node.word()
                .reset(Request::new(profile).attached(Role::Leader, 0));
            shared.flights.start(key, leaves(shared, clock));
            node.grant().reset_flight(slot, index);
            Ok(())
        }
        // Its push notifies the scheduler, owed or not.
        Wait::Queue { .. } => Err(()),
    }
}

/// Does the flight in `key`'s slot, whose leader's own priority is `priority`, wait at a
/// higher one: moved up by the scheduler, for a more urgent request it joined to it? For
/// the flight's leader, and for the scheduler of a leader it has to itself; the flight is
/// that leader's for as long as it waits.
///
/// One look at the slot's word, by a move and not a load, as a sole waiter looks at the
/// pool ([`wait_as_sole_waiter`]): the leader wrote itself into the sole waiter's place before it,
/// and the scheduler looks in that place after it has moved the word. A move that came first
/// is in the word this returns; one that comes after has acquired the leader's writing in,
/// and finds the leader.
#[inline]
pub(crate) fn moved_up(flights: &crate::flights::Flights, key: u64, priority: Priority) -> bool {
    usize::from(flights.look_after(key).waits()) > priority.index()
}

/// A moment a flight left at, as its slot keeps it: never the value that means no moment.
#[inline]
pub(crate) fn stamp(nanos: u64) -> u64 {
    nanos.min(crate::flights::CLOSED - 1)
}

/// The moment a flight leaves at, by a caller that sends it off: `clock`'s, unless no
/// priority's window ever closes. Then nobody counts from it, and the clock is not read,
/// which is 18 ns of the 39 a caller that leads alone pays: the flight is said to have left
/// as the pool began.
///
/// A window the policy closes later is published by a tick. A flight that left before that
/// stands as one older than it is, so whoever joins it by the new window would have been in
/// time by its true moment too.
#[inline]
fn leaves<Req, Res>(shared: &Shared<Req, Res>, clock: fn() -> Instant) -> u64 {
    if shared.published.windows_never_close() {
        0
    } else {
        stamp(shared.nanos(clock()))
    }
}

/// The requests on the list `top` heads joined a flight that will not carry them: each is
/// taken off it and pushed to the scheduler, to be attached as if it had found no flight, the
/// first to have joined first. By whoever closed the list.
#[cold]
#[inline(never)]
pub(crate) fn send_on<Req, Res>(shared: &Shared<Req, Res>, top: u16) {
    let mut follower = reversed(shared, top);
    while follower != 0 {
        let next = shared.requests.get(follower).next();
        send_one_on(shared, follower);
        follower = next;
    }
}

/// [`send_on`], for a flight the pool sheds before it left. A request on the list that is
/// below `floor` is rejected here, by `reject`: sent on, it would only come back a tick
/// later to lead the rest and be rejected then, and a flight many had joined would be shed
/// one caller a tick. A request at `floor` or above is sent on as ever, to lead a group of
/// its own.
#[cold]
#[inline(never)]
pub(crate) fn shed_on<Req, Res>(
    shared: &Shared<Req, Res>,
    top: u16,
    floor: Priority,
    mut reject: impl FnMut(u16),
) {
    let mut follower = reversed(shared, top);
    while follower != 0 {
        let node = shared.requests.get(follower);
        let next = node.next();
        node.set_next(0);
        let priority = node.word().detach().profile().priority();
        if priority < floor {
            reject(follower);
        } else {
            shared.push(follower, priority);
        }
        follower = next;
    }
}

/// [`send_on`], for one request, whose link has been read.
#[cold]
#[inline(never)]
fn send_one_on<Req, Res>(shared: &Shared<Req, Res>, follower: u16) {
    let node = shared.requests.get(follower);
    node.set_next(0);
    let priority = node.word().detach().profile().priority();
    shared.push(follower, priority);
}

/// The list `top` heads, latest first, turned round in place: returns its head, the first
/// to have joined. By whoever closed the list, to which the links are then private.
pub(crate) fn reversed<Req, Res>(shared: &Shared<Req, Res>, top: u16) -> u16 {
    let (mut follower, mut before) = (top, 0);
    while follower != 0 {
        let node = shared.requests.get(follower);
        let next = node.next();
        node.set_next(before);
        before = follower;
        follower = next;
    }
    before
}

/// The flight `leader` led for `key` is over, and its list, which `top` heads, is closed:
/// each request on it reads the leader's response, in the leader's cell, and is finished and
/// woken here. By whoever closed the list, while the leader's request is still claimed: its
/// own leader's claim, which goes after this.
///
/// A request is given the response only if its key is the leader's, whole. The slot's tag let
/// it join, a few bits of a hash, and two keys in one slot may share those: such a request
/// is sent on to the scheduler instead, as if it had found no flight.
///
/// A request with no key is a follower by name, of a request on this list, which the
/// scheduler joined here beside it. It came with a claim on that request's cell, and reads
/// the leader's from here as that request does: the claim it came with goes, once it has
/// the other.
///
/// One more reader of the leader's cell for each, counted here, under the leader's claim;
/// then whose response the request reads; then its finish, which is what its caller's poll
/// reads first. Its link is read before that, since the finish may free its index for a
/// claimer to reset.
pub(crate) fn finish_flight<Req, Res>(shared: &Shared<Req, Res>, leader: u16, key: u64, top: u16) {
    let cell = shared.requests.get(leader);
    let mut follower = top;
    // How many read the leader's response: counted once, after the last, and by nobody else.
    let mut coalesced = 0;
    while follower != 0 {
        let node = shared.requests.get(follower);
        let next = node.next();
        let own = node.key();
        if own != key && own != 0 {
            send_one_on(shared, follower);
        } else {
            // Read before the finish, which may free the follower's index for a claimer.
            let followed = if own == 0 { node.leader() } else { 0 };
            let readers = share_response(cell, node, leader);
            coalesced += 1;
            if followed != 0 {
                leave(shared, followed);
            }
            if readers.deserted() {
                // Its caller had gone: nobody reads it, and it is released here.
                release(shared, follower);
            } else {
                probe!(WakeFinish);
                node.wake();
            }
        }
        follower = next;
    }
    if coalesced != 0 {
        shared.metrics.coalesced(coalesced);
    }
}

/// The request at `follower` reads the response in the cell of the request at `cell`, which is
/// `leader`, and is finished: one more reader of that cell, then whose cell it is, then the
/// finish, in that order, which is the order its caller's poll leans on. Returns the
/// follower's reader word as the finish found it: deserted, and the request is the caller's
/// to release; otherwise its caller is there to be woken.
///
/// By whoever holds the leader's request claimed and has the follower to itself: the party that
/// closed the list the follower was on.
#[inline]
pub(crate) fn share_response(cell: &Node, follower: &Node, leader: u16) -> crate::readers::Readers {
    // SAFETY: for the follower's one claim through its leader, which it has not had: it read
    // its own cell until now. Made under a claim on the leader's request.
    unsafe { cell.readers().add_unchecked() };
    follower.set_leader(leader);
    follower.readers().finish()
}

/// A direct dispatch is over: finished or completed, or `leader_lost` by a caller that led it and
/// went away. By whoever ran it: its `runner`, or its caller.
///
/// A dispatch that led its key's flight ends the flight: the list of whoever joined is
/// closed in the instruction that frees the key's slot, and each request on it is responded to
/// and woken here ([`finish_flight`]), after the slot of the pool has gone back, so that one of
/// them that asks again at once finds room. No tick is made at all. A notification only if the
/// scheduler waits for the slot; see [`wanted`].
///
/// A flight that is lost after somebody joined it is the scheduler's to lead again or to end,
/// by the policy: it is handed over whole, under a reservation of its key taken before the slot is
/// freed, so that no flight for the key begins meanwhile, and the scheduler gives it a group
/// as it retires it.
///
/// Work that shares nothing has no flight. The scheduler gives its dispatch a group only
/// for an explicit follow of it, by its grant word, and then ends it, on a word put here.
#[inline]
pub(crate) fn end_direct<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    runner: bool,
    leader_lost: bool,
    notifier: Notifier,
) {
    let node = shared.requests.get(dispatch.leader);
    let Some(ended) = node.grant().conclude(runner) else {
        return;
    };
    if ended.adopted || ended.flight || runner {
        end_concluded(shared, dispatch, runner, leader_lost, notifier, ended);
    } else {
        // Nobody joined it, and the scheduler never gave it a group: all there is to end is
        // its slot and its own request, lost or not, and that is compiled into its caller.
        end_held(shared, dispatch, 0, node.weight(), 0, false, notifier);
    }
}

/// [`end_direct`], once the grant word says the dispatch is this party's to end: by its
/// conclusion, or for a caller that gave up as it was granted, by the swap that took the
/// grant.
pub(crate) fn end_concluded<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    runner: bool,
    leader_lost: bool,
    notifier: Notifier,
    ended: Concluded,
) {
    let leader = dispatch.leader;
    let node = shared.requests.get(leader);
    let (key, weight) = (node.key(), node.weight());
    let mut followers = 0;
    let handed = ended.adopted
        || (ended.flight && {
            if leader_lost {
                followers = shared.flights.lose(key);
                if followers == 0 {
                    // Nobody joined: over, as a flight that ends is.
                    shared.flights.stamp(key, crate::flights::CLOSED);
                    shared.flights.unreserve(key);
                }
            } else {
                followers = shared.flights.end(key);
            }
            leader_lost && followers != 0
        });
    if handed {
        let mut entry = u32::from(leader) | RETIRED_DIRECT;
        if !runner {
            if followers != 0 {
                // Whoever joined, for the scheduler to attach to the group it gives the flight.
                node.set_next(followers);
            }
            // Out of the request first, as a permit is; see `Permit`'s drop.
            leave(shared, leader);
            entry |= LED;
        }
        if leader_lost {
            entry |= LEADER_LOST;
        }
        shared.retire(entry);
        shared.notify_as(notifier);
        return;
    }
    end_held(shared, dispatch, key, weight, followers, runner, notifier);
}

/// The rest of [`end_concluded`], for a dispatch that is not handed to the scheduler: its
/// slot back, whoever joined its flight finished, its own request finished, and the
/// notification a slot given back may owe. Always inline: [`end_direct`] compiles it into a
/// caller whose dispatch nobody joined, with no followers and no runner, and what is left of
/// it there is the give-back and the request's two moves.
#[inline(always)]
fn end_held<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    key: u64,
    weight: u16,
    followers: u16,
    runner: bool,
    notifier: Notifier,
) {
    probe!(Direct);
    let leader = dispatch.leader;
    let prior = if dispatch.bypass {
        // Admitted to bypass the exclusive state, which the scheduler waits behind.
        shared.slots.release(dispatch.slot);
        shared.status.release_bypass();
        shared.notify_as(notifier);
        None
    } else {
        hand_back(shared, dispatch.slot, weight)
    };
    if followers != 0 {
        finish_flight(shared, leader, key, followers);
    }
    if runner {
        finish(shared, leader);
    } else {
        // The leader's claim is the one left of its own: finished, then out, which frees the
        // index once nobody reads its response.
        shared.requests.get(leader).readers().finish();
        leave(shared, leader);
    }
    if prior.is_some_and(|prior| owed(shared, prior, weight)) {
        shared.notify_as(notifier);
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
fn wanted(prior: PoolStatus, weight: u16, published: &PublishedPolicy) -> bool {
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
#[inline]
pub(crate) fn owed<Req, Res>(shared: &Shared<Req, Res>, prior: PoolStatus, weight: u16) -> bool {
    owed_by(&shared.sole_waiter, &shared.published, prior, weight)
}

/// [`owed`], on the words it reads.
#[inline]
fn owed_by(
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
#[inline]
fn waits_marked(status: &AtomicPoolStatus, priority: Priority, limit: Limit) -> bool {
    let prior = status.queue(queued_bit(priority));
    holds(prior, priority, limit)
}

/// Is `pool` one that work at `priority`, under `limit`, simply waits in until a slot comes back?
/// No room, and nothing else that is the scheduler's to say: no exclusive job, and the floor not
/// over it, since work below a floor that sheds is rejected and not held.
#[inline]
fn holds(pool: PoolStatus, priority: Priority, limit: Limit) -> bool {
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

/// Offer `dispatch`, a group whose leader went away, to the member at `node`: if its caller
/// runs its own work and has not gone, the group is its to lead, by one swap on its grant word.
/// `true` if it has it, and the scheduler wakes it; `false` for a member no caller will run
/// the group for, and the scheduler offers it to the next.
///
/// A caller that gives up cancels before it swaps `GONE` in ([`give_up`]), so one that goes at
/// this instant is either passed over here, or finds the grant in its swap and reports the group
/// lost again, or left `GONE` first and the grant's swap finds it: the group is some one
/// caller's to lead, or nobody's, and never two's.
pub(crate) fn offer(node: &Node, dispatch: &Dispatch) -> bool {
    node.grant().caller_runs()
        && !node.word().load().history().cancelled()
        && node.grant().grant(dispatch)
}

/// The caller that runs the request at `index` gives it up before taking a grant: cancel it, so
/// the scheduler rejects it if it still waits; swap `GONE` into its grant word; then leave, as a
/// ticket does. Returns the dispatch the scheduler granted meanwhile, if it had: nobody else
/// will run that group, so it is the caller's to complete, or to report lost.
pub(crate) fn give_up<Req, Res>(shared: &Shared<Req, Res>, index: u16) -> Option<Dispatch> {
    let node = shared.requests.get(index);
    if node.grant().leads_waiting_flight() && withdraw(shared, index) {
        return None;
    }
    node.word().cancel();
    let granted = node.grant().leave(index);
    if let Some(dispatch) = granted
        && dispatch.group == 0
    {
        // The leader of its key's flight, granted its slot as it gave up. The swap that left
        // word took the grant, so the flight is this caller's to end, and lost: the grant
        // goes back in the word, over, for a scheduler that takes the flight on to read its
        // slot from, and the end leaves the request as a leader's does.
        node.grant().restore_ended(&dispatch);
        let ended = Concluded {
            adopted: false,
            flight: true,
        };
        end_concluded(shared, &dispatch, false, true, Notifier::RunsOn, ended);
        return None;
    }
    leave(shared, index);
    granted
}

/// [`give_up`], for the leader of a flight that may wait as the sole waiter: if it does, and nobody
/// has come for it, it takes itself back out of the place, and `true`. The request is its
/// caller's alone again, and the flight is over before it left: whoever joined it is sent
/// to the scheduler, to be attached as if it had found no flight, as the scheduler does for a
/// leader it finds given up before any group; and the request is finished and left.
/// `false` if it is not in the place: the scheduler has it, or whoever is handing it a slot.
#[cold]
#[inline(never)]
fn withdraw<Req, Res>(shared: &Shared<Req, Res>, index: u16) -> bool {
    let node = shared.requests.get(index);
    // The request's own fields, read while the index is this claim's: they make the word it
    // wrote, if it wrote itself in.
    let weight = node.weight();
    let priority = node.word().load().profile().priority();
    if !shared
        .sole_waiter
        .claim(SoleWaiter::word(index, priority, weight, node.generation()))
    {
        return false;
    }
    node.word().cancel();
    send_on(shared, shared.flights.end(node.key()));
    node.readers().finish();
    leave(shared, index);
    true
}

/// A slot the caller holds and runs its own work under. Dropping it gives the slot back: as a
/// semaphore permit does, if the fast path took it, or by completing the group the scheduler
/// granted, which also ends the exclusive state if it was an exclusive job's. Every drop gives it
/// back, a panic's unwinding included.
///
/// Forgetting it keeps the slot for ever, as forgetting a permit does. Forgetting an exclusive
/// one keeps exclusive held for ever, so nothing ordinary is admitted again, as forgetting a
/// `MutexGuard` keeps its mutex locked: nothing can tell a forgotten guard from a long job.
#[must_use = "dropping a permit gives its slot back at once"]
pub struct Permit<'a, Req = (), Res = ()> {
    shared: &'a Shared<Req, Res>,
    /// The slot, and what gives it back.
    held: RawPermit,
}

/// What a [`Permit`] holds beside its borrow of the pool, in one word: the permit is then a
/// pointer and a word, and is made, handed over and dropped in two registers, with nothing
/// written to memory for a caller that takes a slot and gives it back.
///
/// The slot, always. For a slot the fast path took, or one handed on with no group, the weight
/// it was taken with, to give back with it. For a dispatch the scheduler granted, its group
/// and its leader, the caller's own request, and whether it is exclusive or bypasses; its
/// weight is in its group word. Such a group has one member: nobody joins an acquire's.
///
/// It is also a permit with its borrow taken off, for a holder that owns its pool handle and
/// so cannot also borrow it, as an [`OwnedPermit`] does. The slot stays held until the permit
/// is put back together, by [`Permit::from_raw`], and dropped.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawPermit(u64);

impl RawPermit {
    /// The scheduler granted it: a group to complete. Clear for a slot to give back.
    const GRANTED: u64 = 1;
    const EXCLUSIVE: u64 = 1 << 1;
    const BYPASS: u64 = 1 << 2;
    // Bits 3 to 15 are clear: an [`Acquire`] that holds a slot keeps this word with its own
    // mark there.
    const SLOT: u32 = 16;
    /// The weight of a slot to give back, or the group of a dispatch to complete.
    const WEIGHT_OR_GROUP: u32 = 32;
    const LEADER: u32 = 48;

    /// A slot the fast path took with `weight`, or one handed on.
    #[inline(always)]
    const fn taken(slot: u16, weight: u16) -> RawPermit {
        RawPermit((slot as u64) << Self::SLOT | (weight as u64) << Self::WEIGHT_OR_GROUP)
    }

    /// A dispatch the scheduler granted an acquire.
    fn granted(dispatch: &Dispatch) -> RawPermit {
        debug_assert_eq!(
            dispatch.last, dispatch.leader,
            "nobody joins an acquire's group"
        );
        RawPermit(
            Self::GRANTED
                | if dispatch.exclusive {
                    Self::EXCLUSIVE
                } else {
                    0
                }
                | if dispatch.bypass { Self::BYPASS } else { 0 }
                | u64::from(dispatch.slot) << Self::SLOT
                | u64::from(dispatch.group) << Self::WEIGHT_OR_GROUP
                | u64::from(dispatch.leader) << Self::LEADER,
        )
    }

    #[inline(always)]
    const fn slot(self) -> u16 {
        (self.0 >> Self::SLOT) as u16
    }

    #[inline(always)]
    const fn is_granted(self) -> bool {
        self.0 & Self::GRANTED != 0
    }

    /// The weight a slot to give back was taken with.
    #[inline(always)]
    const fn weight(self) -> u16 {
        (self.0 >> Self::WEIGHT_OR_GROUP) as u16
    }

    /// The dispatch the scheduler granted, if it granted one.
    fn dispatch(self) -> Option<Dispatch> {
        let leader = (self.0 >> Self::LEADER) as u16;
        self.is_granted().then_some(Dispatch {
            group: (self.0 >> Self::WEIGHT_OR_GROUP) as u16,
            slot: self.slot(),
            leader,
            last: leader,
            exclusive: self.0 & Self::EXCLUSIVE != 0,
            bypass: self.0 & Self::BYPASS != 0,
        })
    }
}

impl<'a, Req, Res> Permit<'a, Req, Res> {
    /// The slot held, `1..=slots`: which connection, say, the work goes through. No other
    /// permit or runner holds it until this one drops.
    #[inline]
    pub fn slot(&self) -> u16 {
        self.held.slot()
    }

    /// A slot taken directly on the fast path with `weight`.
    #[inline(always)]
    pub(crate) fn fast(
        shared: &'a Shared<Req, Res>,
        slot: u16,
        weight: u16,
    ) -> Permit<'a, Req, Res> {
        Permit {
            shared,
            held: RawPermit::taken(slot, weight),
        }
    }

    /// Did the scheduler grant this permit, rather than the fast path take it?
    #[cfg(test)]
    pub(crate) fn queued(&self) -> bool {
        self.held.is_granted()
    }

    #[cfg(test)]
    pub(crate) fn exclusive(&self) -> bool {
        self.held
            .dispatch()
            .is_some_and(|dispatch| dispatch.exclusive)
    }

    #[cfg(test)]
    pub(crate) fn bypass(&self) -> bool {
        self.held.dispatch().is_some_and(|dispatch| dispatch.bypass)
    }
}

impl<Req, Res> Drop for Permit<'_, Req, Res> {
    #[inline]
    fn drop(&mut self) {
        let held = self.held;
        if held.is_granted() {
            complete_granted(self.shared, held);
        } else {
            give_back(self.shared, held.slot(), held.weight());
        }
    }
}

/// A permit the scheduler granted is dropped: its group is completed. Out of line, so that a
/// permit the fast path took drops into its caller, which is a give-back.
#[inline(never)]
fn complete_granted<Req, Res>(shared: &Shared<Req, Res>, held: RawPermit) {
    let Some(dispatch) = held.dispatch() else {
        return;
    };
    // Out of the request first: the group stands until the scheduler retires it, so the index
    // is not freed under the complete, and the finish then finds nobody reading and frees it
    // without waking a caller that has moved on.
    leave(shared, dispatch.leader);
    complete(shared, &dispatch, Notifier::RunsOn);
}

impl<Req, Res> fmt::Debug for Permit<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.held, f)
    }
}

impl fmt::Debug for RawPermit {
    /// As the permit it is of.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Permit")
            .field("slot", &self.slot())
            .field("queued", &self.is_granted())
            .finish()
    }
}

impl<'a, Req, Res> Permit<'a, Req, Res> {
    /// Take the borrow off. Nothing is given back: whoever has the raw permit owes it.
    #[inline]
    pub(crate) fn into_raw(self) -> RawPermit {
        let raw = self.held;
        core::mem::forget(self);
        raw
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Permit::into_raw) on a permit of `pool`, and is put back
    /// together once: a permit made twice gives its slot back twice, and one of another pool
    /// gives back a slot nobody took.
    #[inline]
    pub(crate) unsafe fn from_raw(
        pool: &'a Pool<Req, Res>,
        raw: RawPermit,
    ) -> Permit<'a, Req, Res> {
        Permit {
            shared: pool.shared(),
            held: raw,
        }
    }
}

/// What an [`Acquire`] has or waits for beside its borrow of the pool, in one word, as a
/// [`RawPermit`] is a permit's: the acquire is then a pointer and a word too, and one the
/// fast path took a slot for is made and polled out in registers.
///
/// A slot the fast path took, as the permit's own word with a mark on it; or the request
/// that waits, with the scheduler or as the sole waiter; or why there is neither, for the
/// first poll to say; or nothing, once it resolved.
///
/// It is also an acquire with its borrow taken off, as a [`RawPermit`] is a permit's.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawAcquire(u64);

impl RawAcquire {
    /// It resolved, or gave up: it holds nothing and waits for nothing.
    const RESOLVED: RawAcquire = RawAcquire(0);
    /// The pool had no room for its request to wait.
    const FULL: RawAcquire = RawAcquire(Self::UNQUEUED);
    /// The pool was shedding work of its priority.
    const REJECTED: RawAcquire = RawAcquire(Self::UNQUEUED | 1 << Self::INDEX);

    // The marks, in bits a permit's word leaves clear.
    /// The rest is a [`RawPermit`]: a slot the fast path took.
    const READY: u64 = 1 << 3;
    /// The rest is the index of a request that waits.
    const WAITING: u64 = 1 << 4;
    /// Neither: the rest says why.
    const UNQUEUED: u64 = 1 << 5;
    const INDEX: u32 = 16;

    #[inline(always)]
    const fn ready(slot: u16, weight: u16) -> RawAcquire {
        RawAcquire(RawPermit::taken(slot, weight).0 | Self::READY)
    }

    #[inline(always)]
    const fn waiting(index: u16) -> RawAcquire {
        RawAcquire((index as u64) << Self::INDEX | Self::WAITING)
    }

    /// The slot the fast path took, if it took one and it has not been polled out.
    #[inline(always)]
    const fn permit(self) -> Option<RawPermit> {
        if self.0 & Self::READY != 0 {
            Some(RawPermit(self.0 & !Self::READY))
        } else {
            None
        }
    }

    /// The request that waits, or zero.
    #[inline(always)]
    const fn index(self) -> u16 {
        if self.0 & Self::WAITING != 0 {
            (self.0 >> Self::INDEX) as u16
        } else {
            0
        }
    }

    /// Why there is neither a slot nor a request, if the caller has not been told yet.
    fn unqueued(self) -> Unqueued {
        if self == Self::FULL {
            Unqueued::Full
        } else if self == Self::REJECTED {
            Unqueued::Rejected
        } else {
            Unqueued::None
        }
    }
}

impl<'a, Req, Res> Acquire<'a, Req, Res> {
    /// Take the borrow off. Nothing is given up: the request keeps its place, and whoever has
    /// the raw acquire owes its poll or its drop.
    #[inline]
    pub(crate) fn into_raw(self) -> RawAcquire {
        let raw = self.state;
        core::mem::forget(self);
        raw
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Acquire::into_raw) on an acquire of `pool`, and is put back
    /// together once: the request it names has one poller, and is given up once, and a slot
    /// it holds is given back once.
    #[inline]
    pub(crate) unsafe fn from_raw(
        pool: &'a Pool<Req, Res>,
        raw: RawAcquire,
    ) -> Acquire<'a, Req, Res> {
        Acquire { pool, state: raw }
    }
}

/// Why an acquire has neither a slot nor a request that waits, for its first poll to say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unqueued {
    /// It has one or the other, or it has resolved.
    None,
    /// The pool had no room for a request to wait.
    Full,
    /// The pool was shedding work of its priority.
    Rejected,
}

/// A permit on its way: ready at once if the fast path took a slot, otherwise a request the
/// scheduler will grant a dispatch or reject. Poll it, or await it, for the [`Permit`], or
/// for why there is none: the pool had no room for the request to wait, or was shedding work
/// of its priority, either of which the first poll says, or the scheduler rejected it; see
/// [`Error`].
///
/// Dropping it gives up: a slot the fast path took goes back, a request still waiting is
/// cancelled, and a dispatch granted meanwhile is completed, by whichever of the caller and
/// the scheduler comes second.
///
/// Forgetting one that waits is forgetting the [`Permit`] it would have become: the scheduler
/// grants it in turn, and nobody gives the grant back. For an exclusive one that holds exclusive
/// for ever.
///
/// It spends nothing of tokio's cooperative budget: a task that takes permits in a loop with no
/// other await never yields. On a current-thread runtime that starves every other task, the
/// scheduler's among them; give such a loop an await that yields, or wrap the acquire in
/// something that spends the budget, as `tokio::sync::Semaphore::acquire` does.
#[must_use = "an acquire does nothing unless polled; dropping it gives up"]
pub struct Acquire<'a, Req = (), Res = ()> {
    pool: &'a Pool<Req, Res>,
    /// What the fast path took, until it is polled out; or the request that waits; or why
    /// there is neither, until the caller is told.
    state: RawAcquire,
}

/// What a poll of an acquire that waits finds.
enum Polled {
    Pending,
    Permit(RawPermit),
    Failed(Error),
}

impl<'a, Req, Res> Acquire<'a, Req, Res> {
    #[inline(always)]
    pub(crate) fn ready(pool: &'a Pool<Req, Res>, slot: u16, weight: u16) -> Acquire<'a, Req, Res> {
        Acquire {
            pool,
            state: RawAcquire::ready(slot, weight),
        }
    }

    pub(crate) fn queued(pool: &'a Pool<Req, Res>, index: u16) -> Acquire<'a, Req, Res> {
        Acquire {
            pool,
            state: RawAcquire::waiting(index),
        }
    }

    /// A permit that will not come: the pool had no room for its request to wait. Its first
    /// poll says so.
    #[cold]
    pub(crate) fn full(pool: &'a Pool<Req, Res>) -> Acquire<'a, Req, Res> {
        pool.shared().metrics.full();
        Acquire {
            pool,
            state: RawAcquire::FULL,
        }
    }

    /// A permit that will not come: the pool is shedding work of its priority. Its first poll
    /// says so. No request was claimed for it, and the scheduler never hears of it.
    #[cold]
    pub(crate) fn rejected(pool: &'a Pool<Req, Res>) -> Acquire<'a, Req, Res> {
        pool.shared().metrics.rejected();
        Acquire {
            pool,
            state: RawAcquire::REJECTED,
        }
    }

    /// The request that waits, or zero if the fast path took a slot.
    #[cfg(test)]
    pub(crate) fn index(&self) -> u16 {
        self.state.index()
    }

    /// Did the pool have no room for the request to wait, which the first poll is yet to say?
    #[cfg(test)]
    pub(crate) fn is_full(&self) -> bool {
        self.state == RawAcquire::FULL
    }

    /// Register the waker, then read the grant, then the state, in that order, so a grant or
    /// a rejection between them is not missed: the scheduler writes the grant before it wakes,
    /// and rejects before it wakes.
    ///
    /// ## Panics
    ///
    /// Panics if polled again after it resolved.
    #[inline]
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Permit<'a, Req, Res>, Error>> {
        let shared = self.pool.shared();
        if let Some(held) = self.state.permit() {
            self.state = RawAcquire::RESOLVED;
            return Poll::Ready(Ok(Permit { shared, held }));
        }
        match self.poll_waiting(cx) {
            Polled::Pending => Poll::Pending,
            Polled::Permit(held) => Poll::Ready(Ok(Permit { shared, held })),
            Polled::Failed(error) => Poll::Ready(Err(error)),
        }
    }

    /// [`poll`](Acquire::poll), of an acquire the fast path took no slot for. Out of line, so
    /// that polling one it did take a slot for is a move of the permit, in the caller; and
    /// what it finds is a few words, so that the caller keeps nothing in memory for it.
    #[inline(never)]
    fn poll_waiting(&mut self, cx: &mut Context<'_>) -> Polled {
        let index = self.state.index();
        if index == 0 {
            return self.unqueued();
        }
        let shared = self.pool.shared();
        let node = shared.requests.get(index);
        let mut word = node.grant().load();
        if word & !ARMED == BARE {
            // SAFETY: the one poller of this index: the `Acquire` that claimed it, by `&mut self`.
            match unsafe { node.grant().wait(node.waker(), word, cx.waker()) } {
                None => return Polled::Pending,
                Some(now) => word = now,
            }
        }
        if word & TAKING != 0 {
            // Whoever resolved it is at the slot for an instant more, with a waker this poll may
            // not be of.
            cx.waker().wake_by_ref();
            return Polled::Pending;
        }
        self.state = RawAcquire::RESOLVED;
        if word & HANDED != 0 {
            // Handed over with no group, so the request is over here and now, and the permit is
            // as one the fast path took: its slot goes back, or on, when it drops.
            let weight = node.weight();
            free(shared, index);
            return Polled::Permit(RawPermit::taken((word >> 32) as u16, weight));
        }
        if let Some(dispatch) = decode(word, index) {
            return Polled::Permit(RawPermit::granted(&dispatch));
        }
        debug_assert!(word & REFUSED != 0, "nothing else resolves an acquire");
        free(shared, index);
        Polled::Failed(shared.refusal())
    }

    /// Polled with no slot taken and no request waiting: the pool was full when the permit was
    /// asked for, or was shedding work of its priority, which this poll says, once.
    ///
    /// ## Panics
    ///
    /// Panics if it has said so already, or the acquire resolved any other way.
    #[cold]
    fn unqueued(&mut self) -> Polled {
        match core::mem::replace(&mut self.state, RawAcquire::RESOLVED).unqueued() {
            Unqueued::Full => Polled::Failed(Error::Full),
            Unqueued::Rejected => Polled::Failed(self.pool.shared().refusal()),
            Unqueued::None => panic!("polled after it resolved"),
        }
    }
}

impl<'a, Req, Res> Future for Acquire<'a, Req, Res> {
    type Output = Result<Permit<'a, Req, Res>, Error>;

    #[inline]
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Permit<'a, Req, Res>, Error>> {
        Acquire::poll(self.get_mut(), cx)
    }
}

impl<Req, Res> Drop for Acquire<'_, Req, Res> {
    /// A slot the fast path took and nobody polled out goes back with it. A request that
    /// waits as the sole waiter, with nobody come for it, is taken back out and is over. Any
    /// other is given up as `give_up` says, and what was granted already is given back here,
    /// since nobody else will: a group is completed, and a slot handed on goes back, or on
    /// again.
    #[inline]
    fn drop(&mut self) {
        if self.state != RawAcquire::RESOLVED {
            self.give_up();
        }
    }
}

impl<Req, Res> Acquire<'_, Req, Res> {
    /// The drop of an acquire that has not resolved: it holds a slot nobody polled out, or
    /// its request waits or was granted, or it was never told why it has neither. Out of
    /// line: one that resolved, as nearly every one has, drops as a test of its word.
    #[inline(never)]
    fn give_up(&mut self) {
        let state = core::mem::replace(&mut self.state, RawAcquire::RESOLVED);
        let shared = self.pool.shared();
        if let Some(held) = state.permit() {
            drop(Permit { shared, held });
            return;
        }
        let index = state.index();
        if index == 0 {
            // Full, or shed, and never told: nothing was taken and nothing waits.
            return;
        }
        let node = shared.requests.get(index);
        // The request's own fields, read while the index is this claim's: they make the
        // word it wrote, if it wrote itself in.
        let weight = node.weight();
        let priority = node.word().load().profile().priority();
        if shared
            .sole_waiter
            .claim(SoleWaiter::word(index, priority, weight, node.generation()))
        {
            // Nobody ever saw it, so nothing comes of this but the waker, out of its slot.
            // SAFETY: the one poller of this index, which is dropped here.
            let granted = unsafe { node.grant().give_up(node.waker(), index) };
            debug_assert!(granted.is_none(), "nobody claimed it");
            free(shared, index);
            return;
        }
        node.word().cancel();
        // SAFETY: as above.
        match unsafe { node.grant().give_up(node.waker(), index) } {
            Some(Granted::Group(dispatch)) => {
                leave(shared, index);
                complete(shared, &dispatch, Notifier::RunsOn);
            }
            Some(Granted::Slot(slot)) => {
                free(shared, index);
                give_back(shared, slot, weight);
            }
            Some(Granted::Refused) => free(shared, index),
            None => leave(shared, index),
        }
    }
}

/// Free the index of an acquire that was resolved with no group, or never seen: nobody but its
/// caller knows of the request any more. One store and one `fetch_and`. It never had a payload, a
/// response or a leader, and its waker is out of its slot, so there is nothing to clear.
#[inline]
pub(crate) fn free<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    shared.requests.get(index).readers().close();
    shared.requests.release(index);
}

impl<Req, Res> fmt::Debug for Acquire<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Acquire")
            .field("ready", &self.state.permit())
            .field("index", &self.state.index())
            .field("unqueued", &self.state.unqueued())
            .finish()
    }
}

/// A [`Permit`] that holds a handle to its pool where a permit borrows it. It has no lifetime,
/// so it goes where a borrow cannot: into a spawned task, into a struct beside what it guards,
/// down a channel. From [`Pool::acquire_owned`].
///
/// Dropping it gives the slot back, as dropping a permit does, a panic's unwinding included,
/// and forgetting it keeps the slot for ever, as forgetting a permit does. It keeps the pool
/// alive while it is held: the slot is a slot of that pool, and goes back to it.
#[must_use = "dropping a permit gives its slot back at once"]
pub struct OwnedPermit<Req = (), Res = ()> {
    /// The handle its [`OwnedAcquire`] was made with, moved in as that resolved.
    pool: Pool<Req, Res>,
    /// What a `Permit` holds beside its borrow, as it is there.
    held: RawPermit,
}

impl<Req, Res> OwnedPermit<Req, Res> {
    /// A slot taken directly on the fast path with `weight`, owning `pool`.
    #[inline(always)]
    pub(crate) fn fast(pool: Pool<Req, Res>, slot: u16, weight: u16) -> OwnedPermit<Req, Res> {
        OwnedPermit {
            pool,
            held: RawPermit::taken(slot, weight),
        }
    }

    /// The permit `raw` was, with `pool` for the borrow it had.
    ///
    /// ## Safety
    ///
    /// As [`Permit::from_raw`]: `raw` came from a permit of `pool`, and is put back together
    /// once, here.
    unsafe fn from_raw(pool: Pool<Req, Res>, raw: RawPermit) -> OwnedPermit<Req, Res> {
        OwnedPermit { pool, held: raw }
    }

    /// The slot held, `1..=slots`; see [`Permit::slot`].
    pub fn slot(&self) -> u16 {
        self.held.slot()
    }

    /// The pool the slot is of.
    pub fn pool(&self) -> &Pool<Req, Res> {
        &self.pool
    }

    /// Did the scheduler grant this permit, rather than the fast path take it?
    #[cfg(test)]
    pub(crate) fn queued(&self) -> bool {
        self.held.is_granted()
    }
}

impl<Req, Res> Drop for OwnedPermit<Req, Res> {
    /// Gives the slot back as a [`Permit`] does, and then lets the handle go.
    fn drop(&mut self) {
        // SAFETY: the word is a permit's of `self.pool`, by `from_raw`'s contract, and is
        // put back together here alone: a drop runs once.
        drop(unsafe { Permit::from_raw(&self.pool, self.held) });
    }
}

impl<Req, Res> fmt::Debug for OwnedPermit<Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedPermit")
            .field("slot", &self.held.slot())
            .field("queued", &self.held.is_granted())
            .finish()
    }
}

/// An [`Acquire`] that holds a handle to its pool where an acquire borrows it: an
/// [`OwnedPermit`] on its way, with no lifetime, as that has none. From
/// [`Pool::acquire_owned`].
///
/// What an [`Acquire`] says of itself holds here. The slot is asked for as this is made, not
/// at its first poll. Dropping it gives up. Forgetting one that waits is forgetting the permit
/// it would have become. And it spends nothing of tokio's cooperative budget.
#[must_use = "an acquire does nothing unless polled; dropping it gives up"]
pub struct OwnedAcquire<Req = (), Res = ()> {
    /// The handle, and the acquire with its borrow of the handle taken off; `None` once it
    /// resolved. The permit it resolves to takes the handle, so resolving clones nothing.
    asking: Option<(Pool<Req, Res>, RawAcquire)>,
}

impl<Req, Res> OwnedAcquire<Req, Res> {
    /// Ask `pool` for a slot for `profile` and `weight`, and keep the handle it was asked of.
    ///
    /// Inline, and [`poll`](OwnedAcquire::poll) with it, so that an owned acquire that finds
    /// room is the fast path in its caller, as a borrowed one is. Out of line the two were a
    /// call each, with the acquire and then the permit handed between them through memory,
    /// and an owned acquire with room cost 12 ns where 0.1.0's cost 6.2. It costs 6.3.
    #[inline]
    pub(crate) fn new(pool: Pool<Req, Res>, profile: Profile, weight: u16) -> Self {
        let raw = pool.acquire_weighted(profile, weight).into_raw();
        OwnedAcquire {
            asking: Some((pool, raw)),
        }
    }

    /// The request that waits, or zero if the fast path took a slot or the acquire resolved.
    #[cfg(test)]
    pub(crate) fn index(&self) -> u16 {
        self.asking.as_ref().map_or(0, |(_, raw)| raw.index())
    }

    /// [`Acquire::poll`], for the permit that owns its handle.
    ///
    /// ## Panics
    ///
    /// Panics if polled again after it resolved.
    #[inline]
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<OwnedPermit<Req, Res>, Error>> {
        let (pool, raw) = self.asking.take().expect("polled after it resolved");
        // SAFETY: `raw` came from an `Acquire` of this pool, in `new` or below, and is put back
        // on here once: `asking` was emptied of it above. A poll that unwinds drops the
        // acquire it put together, which gives up, and leaves nothing here to give up again.
        let mut acquire = unsafe { Acquire::from_raw(&pool, raw) };
        // Its permit comes apart at once, so that nothing borrows the handle but the acquire.
        let polled = acquire
            .poll(cx)
            .map(|resolved| resolved.map(Permit::into_raw));
        match polled {
            Poll::Pending => {
                let raw = acquire.into_raw();
                self.asking = Some((pool, raw));
                Poll::Pending
            }
            Poll::Ready(resolved) => {
                // Resolved: it holds nothing, and its drop does nothing.
                drop(acquire);
                // SAFETY: the raw permit is of the acquire's permit, of `pool`, taken apart
                // just above and put back together nowhere else.
                Poll::Ready(resolved.map(|raw| unsafe { OwnedPermit::from_raw(pool, raw) }))
            }
        }
    }
}

impl<Req, Res> Future for OwnedAcquire<Req, Res> {
    type Output = Result<OwnedPermit<Req, Res>, Error>;

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<OwnedPermit<Req, Res>, Error>> {
        OwnedAcquire::poll(self.get_mut(), cx)
    }
}

impl<Req, Res> Drop for OwnedAcquire<Req, Res> {
    /// Gives up as an [`Acquire`] does, and then lets the handle go.
    fn drop(&mut self) {
        if let Some((pool, raw)) = self.asking.take() {
            // SAFETY: as in `poll`: from an `Acquire` of this pool, and put back on once.
            drop(unsafe { Acquire::from_raw(&pool, raw) });
        }
    }
}

impl<Req, Res> fmt::Debug for OwnedAcquire<Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let asking = self.asking.as_ref().map(|(_, raw)| raw);
        f.debug_struct("OwnedAcquire")
            .field("ready", &asking.is_some_and(|raw| raw.permit().is_some()))
            .field("index", &asking.map_or(0, |raw| raw.index()))
            .field(
                "unqueued",
                &asking.map_or(Unqueued::None, |raw| raw.unqueued()),
            )
            .finish()
    }
}

/// An `Acquire` and a `Permit` cross threads as a ticket does: they hold a shared pool, and what
/// they touch is atomic. The owned ones hold a handle to it, and cross as the handle does.
const _: () = {
    const fn crosses<T: Send + Sync>() {}
    crosses::<Permit<'static, core::cell::Cell<u8>, u64>>();
    crosses::<Acquire<'static, core::cell::Cell<u8>, u64>>();
    crosses::<OwnedPermit<core::cell::Cell<u8>, u64>>();
    crosses::<OwnedAcquire<core::cell::Cell<u8>, u64>>();
};

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::{
        sync::{
            Arc,
            atomic::AtomicUsize,
        },
        thread,
    };

    use super::*;

    fn dispatch() -> Dispatch {
        Dispatch {
            group: 3,
            slot: 2,
            leader: 5,
            last: 5,
            exclusive: false,
            bypass: true,
        }
    }

    /// A direct dispatch the scheduler adopted is ended by its caller, and by a second end
    /// from the same side, while the scheduler reads what it stands on: one end takes, and the
    /// slot is in the word whichever comes first.
    #[test]
    fn loom_a_direct_dispatch_ends_once_and_keeps_its_slot() {
        loom::model(|| {
            let word = Arc::new(AtomicGrant::new());
            word.reset_direct(2, 5, false);
            let scheduler = {
                let word = Arc::clone(&word);
                thread::spawn(move || word.adopted_slot())
            };
            let again = {
                let word = Arc::clone(&word);
                thread::spawn(move || word.conclude(false))
            };
            let ended = word.conclude(false);
            assert_eq!(
                scheduler.join().unwrap(),
                (2, false),
                "its slot, ended or not"
            );
            assert!(
                ended.is_some() != again.join().unwrap().is_some(),
                "ended exactly once"
            );
            assert!(
                word.conclude(true).is_none(),
                "and never from the runner's side"
            );
            assert_eq!(word.adopted_slot(), (2, false));
        });
    }

    /// The scheduler adopts a direct dispatch of work that shares nothing, for a follower, while
    /// its runner ends it: the end finds it adopted exactly when the adoption took. Never a
    /// dispatch both ended alone and followed, never one neither of them ends.
    #[test]
    fn loom_a_followed_dispatch_is_adopted_or_ended_alone_never_both() {
        loom::model(|| {
            let word = Arc::new(AtomicGrant::new());
            word.reset_direct(2, 5, true);
            let scheduler = {
                let word = Arc::clone(&word);
                thread::spawn(move || word.adopt())
            };
            let ended = word.conclude(true).map(|ended| ended.adopted);
            let adopted = scheduler.join().unwrap();
            assert_eq!(ended, Some(adopted), "ended {ended:?}, adopted {adopted}");
            assert!(!word.adopt(), "over: nothing to adopt");
            assert_eq!(word.adopted_slot(), (2, true));
        });
    }

    /// The scheduler hands a slot to the leader of a flight that waited for it, while that
    /// leader's caller gives up: exactly one of them ends the flight. The caller, if its swap
    /// finds the grant, slot and all; or the scheduler, if its swap finds word that the
    /// caller went. And until it is granted the request reads as a flight's leader to the
    /// scheduler, gone or not, so the flight it began is never left standing.
    #[test]
    fn loom_a_flight_granted_as_its_leader_gives_up_is_ended_by_one_of_them() {
        loom::model(|| {
            let word = Arc::new(AtomicGrant::new());
            word.wait_flight();
            let scheduler = {
                let word = Arc::clone(&word);
                thread::spawn(move || {
                    let leads = word.leads_waiting_flight();
                    (leads, word.grant_flight(2, 5, true))
                })
            };
            let found = word.leave(5);
            let (leads, there) = scheduler.join().unwrap();
            assert!(leads, "a leader that gave up is still its flight's leader");
            assert_eq!(
                there,
                found.is_some(),
                "the scheduler found the caller there exactly if the caller found the grant"
            );
            if let Some(dispatch) = found {
                assert_eq!(
                    (
                        dispatch.group,
                        dispatch.slot,
                        dispatch.leader,
                        dispatch.bypass
                    ),
                    (0, 2, 5, true),
                    "the grant whole"
                );
                word.restore_ended(&dispatch);
                assert_eq!(word.flight_lost(), (2, true));
                assert!(word.conclude(false).is_none(), "over: ended once");
            }
        });
    }

    /// A flight ends while the caller of a request on its list polls or gives up. The
    /// request is counted as a reader of its leader's cell, and told whose cell it reads,
    /// before the finish its caller's poll goes by; so a caller that sees it finished reads
    /// the leader's cell under a claim, and takes that claim over for its response. Each of
    /// the two requests is freed exactly once, by whoever is last out, and the leader's
    /// never before the follower is done with its cell.
    #[test]
    fn loom_a_follower_reads_its_leaders_cell_under_a_claim_and_each_is_freed_once() {
        use crate::{
            node::Submission,
            profile::Profile,
        };

        loom::model(|| {
            let nodes: Arc<[Node; 2]> = Arc::new([Node::new(), Node::new()]);
            let asked = Submission::new(Profile::read(), ());
            // The leader's `Leader` holds its claim; the follower's ticket holds its own.
            nodes[0].reset_as(&asked, 0, true);
            nodes[1].reset_as(&asked, 0, true);
            let freed = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
            // What a caller does once it has seen its request finished: its response takes
            // over its claim on the leader's cell, its own index goes, and then the response.
            fn read(nodes: &[Node; 2], freed: &[AtomicUsize; 2]) {
                use loom::sync::atomic::Ordering::Relaxed;
                assert_eq!(
                    nodes[1].leader(),
                    1,
                    "finished before it was told whose cell"
                );
                assert_eq!(
                    freed[0].load(Relaxed),
                    0,
                    "the cell was freed under its reader"
                );
                // Its claim on the cell is its own, counted before it could come here: with
                // the leader's `Leader` still claimed beside it, or the leader finished and out.
                let cell = nodes[0].readers().load();
                assert!(
                    cell.finished || cell.count >= 2,
                    "it reads its leader's cell on the leader's own claim: {cell:?}"
                );
                nodes[1].set_leader(0);
                if nodes[1].readers().leave_frees() {
                    freed[1].fetch_add(1, Relaxed);
                }
                if nodes[0].readers().leave_frees() {
                    freed[0].fetch_add(1, Relaxed);
                }
            }
            let leader = {
                let (nodes, freed) = (Arc::clone(&nodes), Arc::clone(&freed));
                thread::spawn(move || {
                    use loom::sync::atomic::Ordering::Relaxed;
                    // `finish_flight`, for the one request on the list, then the leader's own end.
                    if share_response(&nodes[0], &nodes[1], 1).deserted() {
                        // Its caller had gone: released here, which leaves the leader's cell.
                        freed[1].fetch_add(1, Relaxed);
                        if nodes[0].readers().leave_frees() {
                            freed[0].fetch_add(1, Relaxed);
                        }
                    }
                    nodes[0].readers().finish();
                    if nodes[0].readers().leave_frees() {
                        freed[0].fetch_add(1, Relaxed);
                    }
                })
            };
            // The follower's caller: it polls, and reads if it finds the request finished; or,
            // in the other half of the runs loom makes, it gives up without a poll.
            let polled = nodes[1].readers().load().finished;
            if polled {
                read(&nodes, &freed);
            }
            leader.join().unwrap();
            if !polled {
                // Woken by the finish: it polls now.
                read(&nodes, &freed);
            }
            use loom::sync::atomic::Ordering::Relaxed;
            assert_eq!(freed[0].load(Relaxed), 1, "the leader's index, once");
            assert_eq!(freed[1].load(Relaxed), 1, "the follower's index, once");
        });
    }

    /// The same, for a caller that gives its request up as the flight ends: whoever is last
    /// out of the request frees it, its caller or the party that finishes it, and the
    /// leader's cell is left once on its account either way.
    #[test]
    fn loom_a_follower_that_gives_up_as_its_flight_ends_is_freed_once() {
        use loom::sync::atomic::Ordering::Relaxed;

        use crate::{
            node::Submission,
            profile::Profile,
        };

        loom::model(|| {
            let nodes: Arc<[Node; 2]> = Arc::new([Node::new(), Node::new()]);
            let asked = Submission::new(Profile::read(), ());
            nodes[0].reset_as(&asked, 0, true);
            nodes[1].reset_as(&asked, 0, true);
            let freed = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
            // `pool::release`, of the follower: out of its leader's cell, if it reads one.
            fn release(nodes: &[Node; 2], freed: &[AtomicUsize; 2]) {
                freed[1].fetch_add(1, Relaxed);
                if nodes[1].leader() != 0 && nodes[0].readers().leave_frees() {
                    freed[0].fetch_add(1, Relaxed);
                }
            }
            let leader = {
                let (nodes, freed) = (Arc::clone(&nodes), Arc::clone(&freed));
                thread::spawn(move || {
                    if share_response(&nodes[0], &nodes[1], 1).deserted() {
                        release(&nodes, &freed);
                    }
                    nodes[0].readers().finish();
                    if nodes[0].readers().leave_frees() {
                        freed[0].fetch_add(1, Relaxed);
                    }
                })
            };
            // The caller drops its entry: one leave, and the release if it was the last out.
            if nodes[1].readers().leave_frees() {
                release(&nodes, &freed);
            }
            leader.join().unwrap();
            assert_eq!(freed[0].load(Relaxed), 1, "the leader's index, once");
            assert_eq!(freed[1].load(Relaxed), 1, "the follower's index, once");
        });
    }

    /// The scheduler grants while the caller gives up: exactly one of them completes the
    /// dispatch, and the one that does has all of it.
    #[test]
    fn loom_a_grant_and_a_leave_complete_once() {
        loom::model(|| {
            let word = Arc::new(AtomicGrant::new());
            word.reset(true);
            let completed = Arc::new(AtomicUsize::new(0));
            let scheduler = {
                let (word, completed) = (Arc::clone(&word), Arc::clone(&completed));
                thread::spawn(move || {
                    if !word.grant(&dispatch()) {
                        completed.fetch_add(1, Ordering::AcqRel);
                    }
                })
            };
            if let Some(granted) = word.leave(5) {
                assert_eq!(granted, dispatch(), "the whole dispatch");
                completed.fetch_add(1, Ordering::AcqRel);
            }
            scheduler.join().unwrap();
            assert_eq!(completed.load(Ordering::Acquire), 1);
        });
    }

    /// A group's leader went away, and the scheduler offers the group to the two members still
    /// in it, in order, while the first gives up, as a caller dropping its request does:
    /// cancel, then leave. If the first found the grant in its leave, the group is lost again,
    /// and the scheduler offers it once more. Then exactly one thing has become of the group:
    /// the second member leads it, and holds the whole dispatch, and the first never runs it.
    ///
    /// A grant swapped in over a caller's `GONE` stays in its word. Nobody reads it: the
    /// caller's one look at the word after it cancels is the swap of its leave, which came
    /// before, and the scheduler was told by its own swap that the caller had gone.
    #[test]
    fn loom_a_lost_group_is_led_by_one_member_that_stays() {
        use crate::{
            node::Submission,
            profile::Profile,
        };

        /// The scheduler's walk over the members: the one that took the offer, if any did.
        fn offered(members: &[Node; 2]) -> Option<usize> {
            members.iter().position(|node| offer(node, &dispatch()))
        }

        loom::model(|| {
            let members = Arc::new([Node::new(), Node::new()]);
            for node in members.iter() {
                node.reset_as(&Submission::new(Profile::read(), ()), 0, true);
            }
            let first = {
                let members = Arc::clone(&members);
                thread::spawn(move || {
                    members[0].word().cancel();
                    members[0].grant().leave(5)
                })
            };
            let took = offered(&members);
            let found = first.join().unwrap();
            let leads = match (took, found) {
                // The first was offered the group and found it as it left: lost again, and its
                // to report. It is cancelled now, so the next offer passes it over.
                (Some(0), Some(granted)) => {
                    assert_eq!(granted, dispatch(), "the whole dispatch");
                    offered(&members)
                }
                // Gone first, or passed over as cancelled: the first offer went on to the
                // second.
                (took, None) => took,
                (took, Some(_)) => panic!("a grant found by a member offered nothing: {took:?}"),
            };
            assert_eq!(leads, Some(1), "the member that stayed leads");
            assert_eq!(members[1].grant().granted(5), Some(dispatch()));
            assert!(
                !offer(&members[0], &dispatch()),
                "and the one that went is never offered it again"
            );
        });
    }

    /// The same, with nobody else in it: the member that gives up either leaves before the
    /// offer, which then finds nobody and the scheduler ends the group, or finds the grant and
    /// reports the group lost, and the offer after that finds nobody. Ended once either way.
    #[test]
    fn loom_a_lost_group_nobody_stays_for_is_ended_once() {
        use crate::{
            node::Submission,
            profile::Profile,
        };

        loom::model(|| {
            let node = Arc::new(Node::new());
            node.reset_as(&Submission::new(Profile::read(), ()), 0, true);
            let caller = {
                let node = Arc::clone(&node);
                thread::spawn(move || {
                    node.word().cancel();
                    node.grant().leave(5).is_some()
                })
            };
            let took = offer(&node, &dispatch());
            let leader_lost_again = caller.join().unwrap();
            assert_eq!(
                took, leader_lost_again,
                "a grant taken is a grant found, and reported"
            );
            // The scheduler ends the group when an offer finds nobody: the first, or the one
            // the report asks for.
            assert!(!offer(&node, &dispatch()), "cancelled: passed over");
        });
    }

    /// The scheduler grants while the caller polls: a caller that reads no grant is woken, so
    /// it reads it on the poll after.
    #[test]
    fn loom_a_grant_is_seen_or_woken_for() {
        use std::{
            sync::atomic::AtomicBool,
            task::{
                Wake,
                Waker,
            },
        };

        use crate::waker::UniqueWaker;

        struct Flag(AtomicBool);

        impl Wake for Flag {
            fn wake(self: std::sync::Arc<Self>) {
                self.0.store(true, std::sync::atomic::Ordering::Release);
            }
        }

        loom::model(|| {
            let word = Arc::new(AtomicGrant::new());
            word.reset(true);
            let waker = Arc::new(UniqueWaker::new());
            let scheduler = {
                let (word, waker) = (Arc::clone(&word), Arc::clone(&waker));
                thread::spawn(move || {
                    assert!(word.grant(&dispatch()));
                    waker.wake();
                })
            };
            let flag = std::sync::Arc::new(Flag(AtomicBool::new(false)));
            // SAFETY: the one poller, registering once, with nothing before it.
            unsafe { waker.register(&Waker::from(std::sync::Arc::clone(&flag))) };
            let seen = word.granted(5).is_some();
            scheduler.join().unwrap();
            assert!(
                seen || flag.0.load(std::sync::atomic::Ordering::Acquire),
                "neither saw the grant nor was woken for it"
            );
        });
    }

    const I: Priority = Priority::Interactive;

    /// A give-back claims from the line while the first place is claimed by another, and the
    /// scheduler closes the line and opens it again with whoever was left and one more, as long as
    /// it was: everyone is claimed once, whichever opening they are claimed in, and nobody is
    /// lost between the two.
    #[test]
    fn loom_everyone_in_line_is_claimed_once_across_a_closing() {
        /// As `look_along` does, less its look at the pool, which moves nothing here.
        fn next(line: &Line) -> Option<u16> {
            loop {
                let front = line.front(I)?;
                if line.claim(front) {
                    return Some(front.index);
                }
            }
        }

        loom::model(|| {
            let line = Arc::new(Line::new(2));
            line.put(0, 5);
            line.put(1, 6);
            line.open(2, I, 1, false, 1);
            let giver = {
                let line = Arc::clone(&line);
                thread::spawn(move || next(&line))
            };
            let mut claimed: Vec<u16> = next(&line).into_iter().collect();
            let mut left: Vec<u16> = [5, 6][line.close()..].to_vec();
            if left.len() < 2 {
                left.push(7);
            }
            for (place, &index) in left.iter().enumerate() {
                line.put(place, index);
            }
            line.open(left.len(), I, 1, false, 2);
            claimed.extend(giver.join().unwrap());
            while let Some(index) = next(&line) {
                claimed.push(index);
            }
            claimed.sort_unstable();
            assert!(claimed == [5, 6] || claimed == [5, 6, 7], "{claimed:?}");
        });
    }

    /// An acquire is pushed behind a rank that is marked, and goes by the mark, while the one slot
    /// goes back and the scheduler ticks, finds nothing at the rank and clears it. Then the
    /// scheduler has seen the push, or has been woken to.
    #[test]
    fn loom_an_acquire_that_rests_on_a_mark_is_not_slept_beside() {
        loom::model(|| {
            let limit = Limit::slots(1);
            let words = Arc::new((
                AtomicPoolStatus::new(PoolStatus::new(1).taken(1).with_queued(queued_bit(I))),
                crate::queue::AtomicParkState::new(),
                PublishedPolicy::new([limit; 4], |_| true),
                AtomicUsize::new(0),
            ));
            let pusher = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    // The ring's publishing store.
                    words.3.store(1, Ordering::Release);
                    !rests_on_mark(&words.0, I, limit) && words.1.notify()
                })
            };
            let giver = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    let prior = words.0.release(1);
                    wanted(prior, 1, &words.2) && words.1.notify()
                })
            };
            let mut seen = false;
            // At most as many ticks as there may be notifications, and the first.
            for _ in 0..4 {
                words.1.begin_tick();
                fence(Ordering::SeqCst);
                seen |= words.3.load(Ordering::Acquire) == 1;
                if !seen
                    && unmark(&words.0, queued_bit(I), |_| {
                        words.3.load(Ordering::Acquire) == 1
                    })
                {
                    words.1.notify();
                }
                if words.1.park() {
                    break;
                }
            }
            let woken = pusher.join().unwrap() | giver.join().unwrap();
            assert!(seen || woken, "asleep beside a request, with a slot free");
        });
    }

    /// Critical work is pushed as a tick that has not seen it opens a line of interactive work.
    /// Once both are done the line is closed again, or the critical rank is marked, and either
    /// keeps the next slot from going along the line.
    #[test]
    fn loom_a_line_opened_past_critical_work_is_closed_or_held_up() {
        loom::model(|| {
            let words = Arc::new((
                Line::new(1),
                AtomicPoolStatus::new(PoolStatus::new(1).taken(1).with_queued(queued_bit(I))),
                crate::queue::AtomicParkState::new(),
                PublishedPolicy::new([Limit::slots(1); 4], |_| true),
            ));
            let pusher = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    // `Shared::notify_pushed`.
                    words.2.notify();
                    fence(Ordering::SeqCst);
                    if words.0.stands() {
                        words.1.queue(queued_bit(Priority::Critical));
                    }
                })
            };
            // The end of `Scheduler::open_line`.
            words.0.put(0, 5);
            words.0.open(1, I, 1, true, 1);
            fence(Ordering::SeqCst);
            if words.2.is_notified() {
                words.0.close();
            }
            pusher.join().unwrap();
            // `look_along` goes by the marks, the most urgent first.
            let marked = words.1.load().queued() & queued_bit(Priority::Critical) != 0;
            assert!(
                marked || words.0.front(I).is_none(),
                "a slot would go along the line past critical work"
            );
        });
    }

    /// A waker that says whether it was woken, and how many of it there are.
    struct Flag(std::sync::atomic::AtomicBool);

    impl std::task::Wake for Flag {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    impl Flag {
        fn new() -> (std::sync::Arc<Flag>, Waker) {
            let flag = std::sync::Arc::new(Flag(std::sync::atomic::AtomicBool::new(false)));
            let waker = Waker::from(std::sync::Arc::clone(&flag));
            (flag, waker)
        }

        fn is_up(&self) -> bool {
            self.0.load(std::sync::atomic::Ordering::Acquire)
        }
    }

    /// An acquire's grant word and its waker's slot.
    struct Waiting(AtomicGrant, UniqueWaker);

    impl Waiting {
        fn new() -> Arc<Waiting> {
            let waiting = Waiting(AtomicGrant::new(), UniqueWaker::new());
            waiting.0.want_slot();
            Arc::new(waiting)
        }

        /// As `poll_waiting` does: the word, once it says how the acquire came out.
        ///
        /// ## Safety
        ///
        /// The caller is the one poller.
        unsafe fn poll(&self, waker: &Waker) -> Option<u64> {
            let mut word = self.0.load();
            if word & !ARMED == BARE {
                // SAFETY: the caller's promise.
                word = unsafe { self.0.wait(&self.1, word, waker) }?;
            }
            if word & TAKING != 0 {
                waker.wake_by_ref();
                return None;
            }
            Some(word)
        }
    }

    /// An acquire is handed a slot as its caller polls it with one waker and then with another.
    /// The caller finds the slot, or the last waker it came with is woken. Once it has found it,
    /// the index is its own: it frees it, and the next acquire to claim it waits in the same
    /// slot, which loom checks nobody else still touches. No waker is kept anywhere.
    #[test]
    fn loom_an_acquire_handed_a_slot_sees_it_or_its_last_waker_is_woken() {
        loom::model(|| {
            let waiting = Waiting::new();
            let giver = {
                let waiting = Arc::clone(&waiting);
                thread::spawn(move || assert!(waiting.0.hand(&waiting.1, 1), "its caller stays"))
            };
            let flags = [Flag::new(), Flag::new()];
            let mut found = None;
            let mut last = 0;
            for (n, (_, waker)) in flags.iter().enumerate() {
                last = n;
                // SAFETY: the one poller.
                found = unsafe { waiting.poll(waker) };
                if found.is_some() {
                    break;
                }
            }
            let seen = found.is_some();
            if let Some(word) = found {
                assert_eq!(granted_as(word, 5), Some(Granted::Slot(1)));
                // The index's next life.
                let (_, next) = Flag::new();
                waiting.0.want_slot();
                // SAFETY: the one poller, and then no more.
                unsafe {
                    assert!(waiting.poll(&next).is_none());
                    assert!(waiting.0.give_up(&waiting.1, 5).is_none());
                }
            }
            giver.join().unwrap();
            assert!(
                seen || flags[last].0.is_up(),
                "neither saw the slot nor was woken"
            );
            for (flag, waker) in flags {
                drop(waker);
                assert_eq!(std::sync::Arc::strong_count(&flag), 1, "a waker was kept");
            }
        });
    }

    /// An acquire is handed a slot as its caller, which has polled it, gives up: one of the two has
    /// the slot and the request to see to, and never both or neither. No waker is kept.
    #[test]
    fn loom_an_acquire_handed_a_slot_as_it_gives_up_is_finished_once() {
        for polls in 0..=1 {
            loom::model(move || {
                let waiting = Waiting::new();
                let giver = {
                    let waiting = Arc::clone(&waiting);
                    thread::spawn(move || waiting.0.hand(&waiting.1, 1))
                };
                let (flag, waker) = Flag::new();
                // SAFETY: the one poller, which polls no more once it gave up.
                let had = unsafe {
                    if polls == 1 {
                        let _ = waiting.poll(&waker);
                    }
                    waiting.0.give_up(&waiting.1, 5)
                };
                let handed = giver.join().unwrap();
                assert_eq!(handed, had == Some(Granted::Slot(1)), "{had:?}");
                drop(waker);
                assert_eq!(std::sync::Arc::strong_count(&flag), 1, "a waker was kept");
            });
        }
    }

    /// A finisher of the index's last life comes to the waker's slot as an acquire that has claimed
    /// the index begins to wait in it. The acquire is woken once it is handed its slot, or was told
    /// to come back; and nothing of its waker is the finisher's to take.
    #[test]
    fn loom_a_late_finisher_takes_nothing_from_an_acquire() {
        loom::model(|| {
            let waiting = Waiting::new();
            let (_, stale) = Flag::new();
            // SAFETY: the one poller, of the last life and of this.
            unsafe { waiting.1.register(&stale) };
            let finisher = {
                let waiting = Arc::clone(&waiting);
                thread::spawn(move || waiting.1.wake())
            };
            let (flag, waker) = Flag::new();
            // SAFETY: the one poller.
            assert!(
                unsafe { waiting.poll(&waker) }.is_none(),
                "nobody has a slot for it"
            );
            assert!(waiting.0.hand(&waiting.1, 1));
            finisher.join().unwrap();
            assert!(flag.is_up(), "handed a slot, and never woken");
        });
    }

    /// The last in line has the one slot and gives it back to nobody, clearing the marks, as an
    /// acquire is pushed that rests on one, and the scheduler ticks. The acquire is handed the slot,
    /// or the scheduler sees it, or is woken to: it is never left beside a free slot and a
    /// scheduler that sleeps. `ticks` says whether the scheduler is awake to begin with.
    fn marks_cleared_as_an_acquire_comes(ticks: bool) {
        let mut model = loom::model::Builder::new();
        if ticks {
            // Three threads: a second at three preemptions, a minute and a half at five.
            model.preemption_bound = model.preemption_bound.or(Some(3));
        }
        model.check(move || {
            let limit = Limit::slots(1);
            let marked = PoolStatus::new(1).taken(1).with_queued(queued_bit(I));
            let words = Arc::new((
                AtomicPoolStatus::new(marked),
                crate::queue::AtomicParkState::new(),
                PublishedPolicy::new([limit; 4], |_| true),
                Line::new(1),
            ));
            let (queue, mut consumer) = crate::queue::Queue::new(2);
            let queue = Arc::new(queue);
            let (line, status) = (&words.3, &words.0);
            line.put(0, 4);
            line.open(1, I, 1, true, 1);
            assert!(line.claim(line.front(I).unwrap()), "it has the slot");
            consumer.open(I);
            if !ticks {
                assert!(words.1.park());
            }
            let pusher = {
                let (words, queue) = (Arc::clone(&words), Arc::clone(&queue));
                thread::spawn(move || {
                    // `Shared::push_acquire`.
                    let entry = Entry {
                        index: 6,
                        generation: 9,
                    };
                    queue.push(I, entry);
                    let quiet = rests_on_mark(&words.0, I, limit)
                        || marks_quietly(&words.1, &words.0, I, limit);
                    !quiet && words.1.notify()
                })
            };
            // `look_along` and `give_back_unmarked`: whether the acquire was handed the slot, and
            // whether the scheduler was woken.
            let give = {
                let (words, queue) = (Arc::clone(&words), Arc::clone(&queue));
                move || {
                    let (status, park_state, published, line) = &*words;
                    let ring = queue.ring(I);
                    loop {
                        let pool = status.load();
                        let behind = if pool.queued() == 0 {
                            ring::Front::Closed
                        } else {
                            ring.front()
                        };
                        let word = line.used_up();
                        match (behind, word) {
                            (ring::Front::At(at), _) => {
                                if ring.claim(at) {
                                    return (true, false);
                                }
                                continue;
                            }
                            (ring::Front::Empty, Some(word))
                                if word != 0 && status.release_unmarked(pool, 1) =>
                            {
                                let nobody =
                                    still_nobody(line, word, pool.queued(), |_| ring.front());
                                if !nobody {
                                    status.queue(pool.queued());
                                }
                                return (false, !nobody && park_state.notify());
                            }
                            _ => {
                                let prior = status.release(1);
                                let owed = wanted(prior, 1, published);
                                return (false, owed && park_state.notify());
                            }
                        }
                    }
                }
            };
            let (mut taken, mut waits) = (false, false);
            let (handed, mut woken);
            if ticks {
                let giver = thread::spawn(give);
                let mut open = true;
                // At most as many ticks as there may be notifications, and the first.
                for _ in 0..4 {
                    words.1.begin_tick();
                    if open {
                        // `close_rings`, and the line, which is used up.
                        consumer.close(I);
                        line.close();
                        open = false;
                    }
                    fence(Ordering::SeqCst);
                    let mut queued = status.load().queued();
                    waits |= consumer.pop_from(I).is_some();
                    if waits && !taken {
                        taken = status.take(I, 1, limit).is_ok();
                        if !taken {
                            status.queue(queued_bit(I));
                            queued = 0;
                            taken = status.take(I, 1, limit).is_ok();
                        }
                    }
                    if queued != 0
                        && (!waits || taken)
                        && unmark(status, queued, |_| consumer.peek_from(I).is_some())
                    {
                        words.1.notify();
                    }
                    if words.1.park() {
                        break;
                    }
                }
                (handed, woken) = giver.join().unwrap();
            } else {
                (handed, woken) = give();
            }
            woken |= pusher.join().unwrap();
            assert!(!(handed && waits), "had by the scheduler and by the giver");
            let busy = status.load().busy();
            assert_eq!(busy, u16::from(handed || taken), "the one slot, once");
            assert!(
                handed || taken || woken,
                "asleep beside an acquire and a free slot: {:?}",
                status.load()
            );
        });
    }

    #[test]
    fn loom_marks_cleared_as_an_acquire_rests_on_one_are_put_back() {
        marks_cleared_as_an_acquire_comes(false);
    }

    #[test]
    fn loom_marks_cleared_as_an_acquire_comes_and_the_scheduler_ticks_strand_nobody() {
        marks_cleared_as_an_acquire_comes(true);
    }

    /// The scheduler goes, and the pool closes, as an acquire that read it open comes to wait
    /// for its one slot, which is held and does not come back: by the sole waiter's place
    /// (`marked` and `occupied` both down), by its rank's mark (`marked`), or by a mark it
    /// makes itself, the place being somebody else's (`occupied`). However the two cross,
    /// the acquire is refused, once, and so is whoever stood in the place: by the tick the
    /// scheduler makes as it goes, or by one the acquire makes in its place, having found
    /// the pool closed once it waited and nobody to wake.
    fn a_pool_closes_as_an_acquire_comes_to_wait(marked: bool, occupied: bool) {
        /// `Shared::shed_floor`'s bit for a closed pool.
        const SHUT: u8 = 1 << 7;
        /// Somebody else's request, in the sole waiter's place.
        const OTHER: u64 = 7 | 1 << 16 | 2 << 32 | 3 << 48;
        loom::model(move || {
            let limit = Limit::slots(1);
            let held = PoolStatus::new(1).taken(1);
            let words = Arc::new((
                AtomicPoolStatus::new(if marked {
                    held.with_queued(queued_bit(I))
                } else {
                    held
                }),
                crate::queue::AtomicParkState::new(),
                PublishedPolicy::new([limit; 4], |_| true),
                SoleWaiter::new(),
                crate::sync::AtomicU8::new(0),
                // How many requests were refused.
                AtomicUsize::new(0),
            ));
            let (queue, consumer) = crate::queue::Queue::new(2);
            let queue = Arc::new(queue);
            let consumer = Arc::new(loom::sync::Mutex::new(consumer));
            if occupied {
                assert!(words.3.publish(OTHER));
            }
            // As under a driver that sleeps.
            assert!(words.1.park());
            // `Shared::tick_closed`, and `Core::tick_closed` for what there is here: whatever
            // was pushed is refused, and whoever waits in the sole waiter's place; then the
            // marks are cleared, and the ring looked at again.
            let tick_closed = {
                let (words, consumer) = (Arc::clone(&words), Arc::clone(&consumer));
                move || {
                    let (status, park_state, _, sole_waiter, _, refused) = &*words;
                    let mut consumer = consumer.lock().unwrap();
                    loop {
                        park_state.begin_closed();
                        fence(Ordering::SeqCst);
                        while consumer.pop_from(I).is_some() {
                            refused.fetch_add(1, Ordering::AcqRel);
                        }
                        if adopt(sole_waiter).is_some() {
                            refused.fetch_add(1, Ordering::AcqRel);
                        }
                        let stale = status.load().queued();
                        if stale != 0 && unmark(status, stale, |_| consumer.peek_from(I).is_some())
                        {
                            park_state.notify();
                        }
                        if park_state.park_closed() {
                            return;
                        }
                    }
                }
            };
            let comer = {
                let (words, queue) = (Arc::clone(&words), Arc::clone(&queue));
                let tick_closed = tick_closed.clone();
                thread::spawn(move || {
                    let (status, park_state, published, sole_waiter, shut, _) = &*words;
                    let is_closed = || shut.load(Ordering::Relaxed) & SHUT != 0;
                    let notify = || {
                        if park_state.notify_closed() == Some(true) {
                            tick_closed();
                        }
                    };
                    // `wait_as_sole_waiter` and `write_in`, by a caller that read the pool
                    // open: the policy takes its work, and the pool sheds nothing.
                    if !status.load().awaited()
                        && park_state.is_asleep()
                        && settle(sole_waiter, status, published, WAITER, 0) == Settled::SoleWaiter
                    {
                        if is_closed() {
                            notify();
                        }
                        return;
                    }
                    // `Shared::push_acquire`.
                    let entry = Entry {
                        index: 5,
                        generation: 9,
                    };
                    let quiet = push_marked(
                        Inbox {
                            queue: &queue,
                            park_state,
                            status,
                        },
                        I,
                        entry,
                        true,
                        || {
                            rests_on_mark(status, I, limit)
                                || (marks_quietly(park_state, status, I, limit) && !is_closed())
                        },
                    );
                    if !quiet {
                        notify();
                    }
                })
            };
            // `Shared::close`, and the tick the scheduler makes as it goes.
            {
                let (status, park_state, _, _, shut, _) = &*words;
                shut.fetch_or(SHUT, Ordering::AcqRel);
                park_state.close();
                status.look();
            }
            tick_closed();
            comer.join().unwrap();
            let (status, park_state, _, sole_waiter, _, refused) = &*words;
            assert_eq!(
                refused.load(Ordering::Acquire),
                1 + usize::from(occupied),
                "whoever came to wait is refused, once"
            );
            assert_eq!(sole_waiter.waiter(), 0, "nobody waits in the place");
            assert!(consumer.lock().unwrap().peek_from(I).is_none());
            assert_eq!(status.load().queued(), 0, "no rank is left marked");
            assert!(park_state.is_closed() && !park_state.is_asleep());
        });
    }

    #[test]
    fn loom_a_pool_that_closes_as_an_acquire_writes_itself_in_refuses_it() {
        a_pool_closes_as_an_acquire_comes_to_wait(false, false);
    }

    #[test]
    fn loom_a_pool_that_closes_as_an_acquire_rests_on_a_mark_refuses_it() {
        a_pool_closes_as_an_acquire_comes_to_wait(true, false);
    }

    #[test]
    fn loom_a_pool_that_closes_as_an_acquire_marks_its_rank_refuses_it() {
        a_pool_closes_as_an_acquire_comes_to_wait(false, true);
    }

    /// The words a sole waiter, a give-back and the scheduler move between them, for a pool
    /// of one slot that is held, and one request that wants a permit.
    struct Words {
        status: AtomicPoolStatus,
        sole_waiter: SoleWaiter,
        park_state: crate::queue::AtomicParkState,
        published: PublishedPolicy,
        /// The waiter's grant word, and where its waker goes. Nobody polls the waiter here.
        grant: AtomicGrant,
        waker: UniqueWaker,
        /// How often the waiter's request was finished.
        finished: AtomicUsize,
    }

    /// The waiter's request, by its word in the sole waiter's place: request five,
    /// weighing one, interactive, on the ninth claim of its index.
    const WAITER: u64 = 5 | 1 << 16 | 2 << 32 | 9 << 48;

    /// What a give-back did with the slot.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Gave {
        /// Handed it on to the waiter, who was there to have it.
        On,
        /// Gave it back to the pool, and notified the scheduler if it owed a notification: `woke`
        /// if that notification found the scheduler parked.
        Back { woke: bool },
    }

    /// How an acquire came out.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Acquired {
        /// It took a slot itself: the fast path, or room that came as it wrote itself in.
        Took,
        /// It waits in the sole waiter's place, or was claimed from it.
        SoleWaiter,
        /// It was pushed for the scheduler, and its push notified the scheduler: `woke` as above.
        Queued { woke: bool },
    }

    impl Words {
        fn new() -> Arc<Words> {
            assert_eq!(WAITER, SoleWaiter::word(5, I, 1, 9));
            let grant = AtomicGrant::new();
            grant.reset(true);
            grant.want_slot();
            Arc::new(Words {
                status: AtomicPoolStatus::new(PoolStatus::new(1).taken(1)),
                sole_waiter: SoleWaiter::new(),
                park_state: crate::queue::AtomicParkState::new(),
                published: PublishedPolicy::new([Limit::slots(1); 4], |_| true),
                grant,
                waker: UniqueWaker::new(),
                finished: AtomicUsize::new(0),
            })
        }

        /// As `give_back` does: on to the waiter if it may, and otherwise back to the pool,
        /// with a notification if one is owed.
        fn give_back(&self) -> Gave {
            let waiter = self.sole_waiter.waiter();
            if waiter != 0
                && claim_for(
                    &self.sole_waiter,
                    &self.status,
                    &self.park_state,
                    &self.published,
                    1,
                    waiter,
                )
            {
                if self.grant.hand(&self.waker, 1) {
                    return Gave::On;
                }
                // It gave up as it was claimed: finished here, and the slot goes back.
                self.finished.fetch_add(1, Ordering::AcqRel);
            }
            let mut prior = self.status.release(1);
            if !owed_by(&self.sole_waiter, &self.published, prior, 1) {
                return Gave::Back { woke: false };
            }
            // As `settle_owed` does.
            for _ in 0..CROSSINGS {
                if wanted(prior, 1, &self.published) {
                    break;
                }
                let waiter = self.sole_waiter.waiter();
                if waiter == 0 {
                    return Gave::Back { woke: false };
                }
                prior = match take_for(
                    &self.sole_waiter,
                    &self.status,
                    &self.park_state,
                    &self.published,
                    waiter,
                    || Some(1),
                    |_| {},
                ) {
                    Taken::For(_) => {
                        if self.grant.hand(&self.waker, 1) {
                            return Gave::On;
                        }
                        self.finished.fetch_add(1, Ordering::AcqRel);
                        self.status.release(1)
                    }
                    Taken::Back(prior) => prior,
                    Taken::Not => break,
                };
            }
            Gave::Back {
                woke: self.park_state.notify(),
            }
        }

        /// As `acquire` does for a request that may wait as the sole waiter: the fast path, and
        /// with no room the sole waiter's place, or a push, which notifies the scheduler.
        fn acquire(&self) -> Acquired {
            let limit = self.published.limit(I);
            let Err(undone) = self.status.take_fast(I, 1, limit) else {
                return Acquired::Took;
            };
            if owed_by(&self.sole_waiter, &self.published, undone, 1)
                || self.status.load().awaited()
            {
                return self.queue(undone);
            }
            for _ in 0..CROSSINGS {
                match settle(&self.sole_waiter, &self.status, &self.published, WAITER, 0) {
                    Settled::SoleWaiter => return Acquired::SoleWaiter,
                    Settled::Room => match self.status.take_fast(I, 1, limit) {
                        Ok(_) => return Acquired::Took,
                        Err(undone) if owed_by(&self.sole_waiter, &self.published, undone, 1) => {
                            break;
                        }
                        Err(_) => {}
                    },
                    Settled::Queue => break,
                }
            }
            self.queue(undone)
        }

        /// As `Shared::push_acquire` does for an acquire that owes a notification, with no ring
        /// here to push to: the rank marked, if the word that refused the take showed none, and
        /// then the notification.
        fn queue(&self, undone: PoolStatus) -> Acquired {
            if unmarked(undone, I) {
                self.status.queue(queued_bit(I));
            }
            Acquired::Queued {
                woke: self.park_state.notify(),
            }
        }

        /// Does the waiter hold the slot: taken by itself, handed on, or granted?
        fn has(&self, acquired: Acquired) -> bool {
            acquired == Acquired::Took || self.grant.taken(5).is_some()
        }
    }

    /// A slot is given back as an acquire that found no room writes itself in to wait as the sole
    /// waiter. The slot is handed on to it; or the release came first and is in the word its look
    /// returns, and it takes the slot itself; or it came after, finds the waiter, and notifies the
    /// scheduler. Never a sole waiter beside a free slot with nobody told, which a look by a load
    /// would leave, and never the slot twice.
    #[test]
    fn loom_a_slot_given_back_as_an_acquire_writes_itself_in_is_never_stranded() {
        loom::model(|| {
            let words = Words::new();
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || words.give_back())
            };
            let acquired = words.acquire();
            let gave = holder.join().unwrap();
            let busy = words.status.load().busy();
            match (gave, acquired) {
                (Gave::On, Acquired::SoleWaiter) => {
                    assert_eq!(words.grant.taken(5), Some(Granted::Slot(1)));
                    assert_eq!(busy, 1, "handed on with its count");
                    assert_eq!(words.sole_waiter.waiter(), 0);
                }
                (Gave::On, acquired) => panic!("handed on to an acquire that {acquired:?}"),
                (Gave::Back { .. }, Acquired::Took) => {
                    assert_eq!(busy, 1);
                    assert_eq!(words.sole_waiter.waiter(), 0, "taken back out");
                }
                (Gave::Back { .. }, Acquired::Queued { .. }) => {
                    assert_eq!(busy, 0);
                    assert_eq!(words.sole_waiter.waiter(), 0, "taken back out, or never in");
                    assert!(
                        words.park_state.is_notified(),
                        "its push notified the scheduler"
                    );
                }
                (Gave::Back { .. }, Acquired::SoleWaiter) => {
                    assert_eq!(busy, 0);
                    assert_eq!(words.sole_waiter.waiter(), WAITER);
                    assert!(
                        words.park_state.is_notified(),
                        "a sole waiter beside a free slot, and nobody told the scheduler"
                    );
                }
            }
        });
    }

    /// The same, with the scheduler ticking at once: it adopts the waiter if it finds one,
    /// grants it the slot if the slot is back, and otherwise marks its rank, looks once more
    /// and parks. Whoever claims the waiter sees it through: it is handed the slot, or takes
    /// it, or is granted it; or the scheduler holds it and a release notifies the scheduler for it;
    /// or the scheduler is told of it and does not sleep. Never asleep beside a waiter and a
    /// free slot.
    ///
    /// Bounded at seven preemptions. Three threads, and since the line an acquire may cross the
    /// sole waiter's place more than once and looks before it takes: unbounded, this model ran
    /// for over 70 minutes of one core without an end, where it took six before the line. One
    /// second at three preemptions, 41 at five, 145 at six, 430 at seven.
    #[test]
    fn loom_a_waiter_of_one_a_give_back_and_a_tick_strand_nobody() {
        let mut model = loom::model::Builder::new();
        model.preemption_bound = model.preemption_bound.or(Some(7));
        model.check(|| {
            let words = Words::new();
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || words.give_back())
            };
            let scheduler = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    let limit = Limit::slots(1);
                    words.park_state.begin_tick();
                    let waiter = words.sole_waiter.waiter();
                    if waiter == 0 || !words.sole_waiter.claim(waiter) {
                        return (false, words.park_state.park());
                    }
                    let mut took = words.status.take(I, 1, limit).is_ok();
                    if !took {
                        words.status.queue(queued_bit(I));
                        took = words.status.take(I, 1, limit).is_ok();
                        if !took && words.status.load().admits(I, limit) {
                            words.park_state.notify();
                        }
                    }
                    if took {
                        assert!(
                            words.grant.grant_bare(&words.waker, &dispatch()),
                            "its caller is there"
                        );
                    }
                    (true, !took && words.park_state.park())
                })
            };
            let acquired = words.acquire();
            let gave = holder.join().unwrap();
            let (adopted, parked) = scheduler.join().unwrap();
            let busy = words.status.load().busy();
            let woke = matches!(gave, Gave::Back { woke: true })
                || matches!(acquired, Acquired::Queued { woke: true });
            if words.has(acquired) {
                assert_eq!(busy, 1, "the one slot, once");
                assert_eq!(words.sole_waiter.waiter(), 0);
            } else {
                assert_eq!(busy, 0);
                assert_ne!(gave, Gave::On);
                // A push is the notification's to deliver. A sole waiter, or one the scheduler
                // adopted and could find no slot for, must not be slept beside.
                if !matches!(acquired, Acquired::Queued { .. }) {
                    assert!(
                        !parked || woke,
                        "the scheduler sleeps beside a free slot and a waiter: adopted \
                         {adopted}, {gave:?}"
                    );
                }
            }
        });
    }

    /// A submission finds no room, marks its rank and does not notify the scheduler, as the slot is
    /// given back and the scheduler ticks. The request is sent off by that tick; or somebody
    /// notified the scheduler, and it is awake or woken to tick again. Never the scheduler asleep
    /// beside a request nobody notified it for and a slot it could have.
    #[test]
    fn loom_a_request_that_marks_its_rank_and_does_not_notify_is_not_slept_beside() {
        loom::model(|| {
            let words = Words::new();
            let (queue, mut consumer) = crate::queue::Queue::new(2);
            let limit = Limit::slots(1);
            // The scheduler sleeps, as it does when a request comes that may wait unseen.
            assert!(words.park_state.park());
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    let prior = words.status.release(1);
                    wanted(prior, 1, &words.published) && words.park_state.notify()
                })
            };
            let scheduler = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    // A tick, in the order `Scheduler::tick` has: the rings, then the marks.
                    words.park_state.begin_tick();
                    let popped = consumer.pop_from(I).is_some();
                    let mut queued = words.status.load().queued();
                    let mut sent = false;
                    if popped {
                        sent = words.status.take(I, 1, limit).is_ok();
                        if !sent {
                            // A group left waiting: its rank marked, and one more look.
                            words.status.queue(queued_bit(I));
                            queued |= queued_bit(I);
                            sent = words.status.take(I, 1, limit).is_ok();
                        }
                    }
                    let blocked = if popped && !sent { queued_bit(I) } else { 0 };
                    let stale = queued & !blocked;
                    if stale != 0
                        && unmark(&words.status, stale, |priority| {
                            consumer.peek_from(priority).is_some()
                        })
                    {
                        words.park_state.notify();
                    }
                    (sent, words.park_state.park())
                })
            };
            let entry = crate::queue::Entry {
                index: 5,
                generation: 9,
            };
            let inbox = Inbox {
                queue: &queue,
                park_state: &words.park_state,
                status: &words.status,
            };
            let quiet = push_quietly(inbox, I, entry, limit, |_| true, || false);
            let mut woke = !quiet && words.park_state.notify();
            woke |= holder.join().unwrap();
            let (sent, parked) = scheduler.join().unwrap();
            if !sent {
                assert_eq!(words.status.load().busy(), 0, "the slot went back");
                assert!(
                    !parked || woke,
                    "asleep beside a free slot and a request nobody notified it for: quiet {quiet}"
                );
            }
        });
    }

    /// A critical acquire finds no room and queues, marking its rank, as the slot is given back
    /// and the scheduler's pass, which has not attached it, takes for an interactive group it
    /// holds. If the acquire had queued before the slot went back, the take does not keep the
    /// slot: it finds the mark in the word it took by, and the acquire in its ring.
    #[test]
    fn loom_a_slot_given_back_is_not_kept_past_a_more_urgent_acquire_that_queued_before_it() {
        const C: Priority = Priority::Critical;
        loom::model(|| {
            let words = Words::new();
            let (queue, consumer) = crate::queue::Queue::new(2);
            let queue = Arc::new(queue);
            let queued = Arc::new(AtomicUsize::new(0));
            let limit = Limit::slots(1);
            let acquirer = {
                let (words, queue, queued) =
                    (Arc::clone(&words), Arc::clone(&queue), Arc::clone(&queued));
                thread::spawn(move || {
                    let Err(undone) = words.status.take_fast(C, 1, limit) else {
                        return;
                    };
                    let inbox = Inbox {
                        queue: &queue,
                        park_state: &words.park_state,
                        status: &words.status,
                    };
                    let entry = crate::queue::Entry {
                        index: 5,
                        generation: 9,
                    };
                    push_marked(inbox, C, entry, unmarked(undone, C), || false);
                    queued.store(1, Ordering::Release);
                    words.park_state.notify();
                })
            };
            let holder = {
                let (words, queued) = (Arc::clone(&words), Arc::clone(&queued));
                thread::spawn(move || {
                    let was_queued = queued.load(Ordering::Acquire) != 0;
                    let prior = words.status.release(1);
                    if wanted(prior, 1, &words.published) {
                        words.park_state.notify();
                    }
                    was_queued
                })
            };
            // The pass, as `Scheduler::attempt` takes: no rank left waiting before this one.
            let kept = match words.status.take(I, 1, limit) {
                Ok(prior)
                    if prior.queued() & !queued_bit(I) != 0
                        && owed_ahead(
                            prior,
                            I,
                            0,
                            |_| limit,
                            |ahead| consumer.peek_from(ahead).is_some(),
                        ) =>
                {
                    words.status.release(1);
                    false
                }
                Ok(_) => true,
                Err(_) => false,
            };
            acquirer.join().unwrap();
            let was_queued = holder.join().unwrap();
            assert!(
                !(kept && was_queued),
                "a slot kept past a critical acquire that had queued before it went back"
            );
        });
    }

    /// An acquire finds no room and queues, marking its rank, as the slot is given back and
    /// another acquire comes at the same priority. If the first had queued before the slot
    /// went back, the one that comes after takes no slot: the mark is in the word its take
    /// moves.
    #[test]
    fn loom_an_acquire_that_queued_before_a_slot_went_back_is_not_passed_on_the_fast_path() {
        loom::model(|| {
            let words = Words::new();
            let (queue, _consumer) = crate::queue::Queue::new(2);
            let queue = Arc::new(queue);
            let queued = Arc::new(AtomicUsize::new(0));
            let limit = Limit::slots(1);
            let first = {
                let (words, queue, queued) =
                    (Arc::clone(&words), Arc::clone(&queue), Arc::clone(&queued));
                thread::spawn(move || {
                    let Err(undone) = words.status.take_fast(I, 1, limit) else {
                        return;
                    };
                    let inbox = Inbox {
                        queue: &queue,
                        park_state: &words.park_state,
                        status: &words.status,
                    };
                    let entry = crate::queue::Entry {
                        index: 5,
                        generation: 9,
                    };
                    push_marked(inbox, I, entry, unmarked(undone, I), || false);
                    queued.store(1, Ordering::Release);
                })
            };
            let holder = {
                let (words, queued) = (Arc::clone(&words), Arc::clone(&queued));
                thread::spawn(move || {
                    let was_queued = queued.load(Ordering::Acquire) != 0;
                    words.status.release(1);
                    was_queued
                })
            };
            let passed = words.status.take_fast(I, 1, limit).is_ok();
            first.join().unwrap();
            let was_queued = holder.join().unwrap();
            assert!(
                !(passed && was_queued),
                "a slot taken past an acquire that had queued before it went back"
            );
        });
    }

    /// An acquire queues and marks its rank as the scheduler, which holds nothing at that rank,
    /// reads the marks and clears what it finds there. A mark it cleared was put there after a
    /// push, so its look at the rank's ring finds the entry, and it ticks again: the order
    /// `push_marked` keeps.
    #[test]
    fn loom_a_mark_the_scheduler_clears_was_put_there_after_a_push_its_look_finds() {
        loom::model(|| {
            let words = Words::new();
            let (queue, consumer) = crate::queue::Queue::new(2);
            let acquirer = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    let inbox = Inbox {
                        queue: &queue,
                        park_state: &words.park_state,
                        status: &words.status,
                    };
                    let entry = crate::queue::Entry {
                        index: 5,
                        generation: 9,
                    };
                    push_marked(inbox, I, entry, true, || false);
                })
            };
            // The end of a pass that left nothing waiting: the marks it read, cleared.
            let stale = words.status.load().queued();
            let again = stale != 0
                && unmark(&words.status, stale, |priority| {
                    consumer.peek_from(priority).is_some()
                });
            acquirer.join().unwrap();
            assert!(
                stale == 0 || again,
                "a mark cleared, and the acquire that put it there not found in its ring"
            );
        });
    }

    /// An acquire queued and marked its rank, and the scheduler pops it with nothing else to
    /// attach, as the slot is given back. The scheduler hands it the slot, or leaves it in the
    /// sole waiter's place, its own mark no bar, and then clears the mark and parks. The
    /// acquire has the slot, from the scheduler or from the give-back; or the slot is in the
    /// pool, and the scheduler was woken for it or does not sleep.
    #[test]
    fn loom_an_acquire_left_in_the_place_under_its_own_mark_is_not_slept_beside() {
        left_in_the_place_under(0);
    }

    /// The same with a second rank marked: the scheduler's, for a group it sent off as it
    /// popped the acquire (`Scheduler::serve_one_ahead`), with nothing waiting at it any more.
    /// That mark is no bar either, and is cleared with the acquire's own as the pass ends.
    #[test]
    fn loom_an_acquire_left_in_the_place_under_a_mark_held_for_nothing_is_not_slept_beside() {
        left_in_the_place_under(queued_bit(Priority::Critical));
    }

    /// The scheduler pops a queued acquire, its rank marked, with nothing else to attach, as
    /// the slot is given back; `served` is what else stands marked, for nothing that waits.
    fn left_in_the_place_under(served: u8) {
        loom::model(move || {
            let words = Words::new();
            // Queued, and marked: the scheduler's to pop.
            words.status.queue(queued_bit(I) | served);
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || words.give_back())
            };
            let limit = Limit::slots(1);
            words.park_state.begin_tick();
            // As `Scheduler::settle_sole` does: a take, and the place if there is no room.
            let (mut handed, mut placed) = (false, false);
            for _ in 0..2 {
                if words.status.take(I, 1, limit).is_ok() {
                    assert!(words.grant.hand(&words.waker, 1), "its caller is there");
                    handed = true;
                    break;
                }
                let own = queued_bit(I) | served;
                match settle(
                    &words.sole_waiter,
                    &words.status,
                    &words.published,
                    WAITER,
                    own,
                ) {
                    Settled::SoleWaiter => {
                        placed = true;
                        break;
                    }
                    Settled::Room => {}
                    Settled::Queue => break,
                }
            }
            // The pass. Attached after all, the acquire waits in a group, its rank marked, and
            // is looked for once more. Otherwise nothing waits at the rank: the mark is cleared.
            let mut granted = false;
            if !handed && !placed {
                granted = words.status.take(I, 1, limit).is_ok();
                if granted {
                    assert!(
                        words.grant.grant_bare(&words.waker, &dispatch()),
                        "its caller is there"
                    );
                } else if words.status.load().admits(I, limit) {
                    words.park_state.notify();
                }
            } else if unmark(&words.status, queued_bit(I) | served, |_| false) {
                words.park_state.notify();
            }
            let parked = words.park_state.park();
            let gave = holder.join().unwrap();
            let busy = words.status.load().busy();
            if handed || granted || gave == Gave::On {
                assert_eq!(busy, 1, "the one slot, once");
                assert_eq!(words.sole_waiter.waiter(), 0);
            } else {
                assert_eq!(busy, 0);
                assert!(
                    !parked || matches!(gave, Gave::Back { woke: true }),
                    "the scheduler sleeps beside a free slot and a waiter: placed {placed}"
                );
            }
        });
    }

    /// A request joins an open batch, and does not notify the scheduler, as the scheduler
    /// takes the batch's word back and looks at its rings. A request with a place is found
    /// by that look; one with none notified the scheduler, which is awake or woken for it.
    #[test]
    fn loom_a_request_that_joins_an_open_batch_and_does_not_notify_is_found_by_the_tick() {
        use crate::flights::{
            BatchJoin,
            Flights,
        };
        loom::model(|| {
            let words = Words::new();
            let flights = Arc::new(Flights::for_requests(1));
            let (queue, mut consumer) = crate::queue::Queue::new(2);
            let limit = Limit::slots(1);
            assert!(words.park_state.park());
            flights.reserve(7);
            assert!(flights.open_batch(7, I.index() as u8, 3, 2));
            let scheduler = {
                let (words, flights) = (Arc::clone(&words), Arc::clone(&flights));
                thread::spawn(move || {
                    // A tick, in the order `Scheduler::tick` has.
                    words.park_state.begin_tick();
                    flights.close_batch(7);
                    let popped = consumer.pop_from(I).is_some();
                    (popped, words.park_state.park())
                })
            };
            let entry = crate::queue::Entry {
                index: 5,
                generation: 9,
            };
            let inbox = Inbox {
                queue: &queue,
                park_state: &words.park_state,
                status: &words.status,
            };
            let quiet = push_quietly(
                inbox,
                I,
                entry,
                limit,
                |_| false,
                || flights.join_batch(7, I.index() as u8, 3) == BatchJoin::Joined,
            );
            let woke = !quiet && words.park_state.notify();
            let (popped, parked) = scheduler.join().unwrap();
            if quiet {
                assert!(popped, "it took a place, and the tick did not find it");
            } else {
                assert!(
                    popped || !parked || woke,
                    "it notified the scheduler, and nobody heard"
                );
            }
        });
    }

    /// The scheduler moves a flight up, for a more urgent request it has joined to it, as
    /// the flight's leader comes to rest in the sole waiter's place. The tick that moved it up
    /// looks in the place afterwards, and the leader looks at its flight's word once it is
    /// in the place: one of the two sees the other. So a leader left there under a flight
    /// that waits at a higher priority than its own has notified the scheduler for a tick to
    /// attach it.
    #[test]
    fn loom_a_flight_moved_up_as_its_leader_comes_to_rest_is_found_or_notified_for() {
        loom::model(|| {
            let words = Words::new();
            let flights = Arc::new(crate::flights::Flights::for_requests(1));
            assert!(flights.claim(7, 5).is_ok());
            flights.wait(7, I.index() as u8);
            let scheduler = {
                let (words, flights) = (Arc::clone(&words), Arc::clone(&flights));
                thread::spawn(move || {
                    let seen = flights.reserve(7);
                    let raised = flights.raise(7, seen, Priority::Critical.index() as u8);
                    flights.unreserve(7);
                    let waiter = words.sole_waiter.waiter();
                    (raised, waiter != 0 && words.sole_waiter.claim(waiter))
                })
            };
            // The leader, as `wait_alone_or_finish` has it.
            let rested = settle(
                &words.sole_waiter,
                &words.status,
                &words.published,
                WAITER,
                0,
            ) == Settled::SoleWaiter;
            let notified = rested && moved_up(&flights, 7, I);
            let (raised, found) = scheduler.join().unwrap();
            assert!(raised, "nothing else moves the word");
            assert!(rested, "one slot, and it is held");
            assert!(
                found || notified,
                "it rests as the sole waiter under a flight moved up, and nobody will attach it"
            );
        });
    }

    /// An acquire that waits as the sole waiter gives up as a slot is given back. Its request is
    /// finished once: by its own caller, if it took itself back out or found the slot handed to it,
    /// and by the give-back, if that claimed it and found it gone. And the slot ends in the
    /// pool, whoever had it last.
    #[test]
    fn loom_a_waiter_of_one_that_gives_up_is_finished_once_and_keeps_no_slot() {
        loom::model(|| {
            let words = Words::new();
            assert!(words.sole_waiter.publish(WAITER));
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || words.give_back())
            };
            // As an `Acquire` dropped does.
            if words.sole_waiter.claim(WAITER) {
                words.finished.fetch_add(1, Ordering::AcqRel);
            // SAFETY: the waiter's one caller, which never polled it.
            } else if let Some(granted) = unsafe { words.grant.give_up(&words.waker, 5) } {
                assert_eq!(granted, Granted::Slot(1));
                words.finished.fetch_add(1, Ordering::AcqRel);
                // Its own give-back, with nobody waiting as the sole waiter now.
                words.status.release(1);
            }
            let gave = holder.join().unwrap();
            assert_eq!(words.finished.load(Ordering::Acquire), 1, "{gave:?}");
            assert_eq!(words.status.load().busy(), 0, "{gave:?}");
            assert_eq!(words.sole_waiter.waiter(), 0);
        });
    }

    /// A caller that finds no room, and no room in the request table to queue with, gives
    /// its count back and goes. That count, held for a moment, may be what a waiter writing
    /// itself in looked at and took for no room, after the slot's holder had given it back
    /// and looked for a waiter in vain. So the undo is a give-back too, and looks: the waiter
    /// is told of, or one of the two has the slot.
    #[test]
    fn loom_an_undo_with_nowhere_to_queue_notifies_for_a_sole_waiter() {
        loom::model(|| {
            let words = Words::new();
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || words.give_back())
            };
            let rejected = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    let Err(undone) = words.status.take_fast(I, 1, words.published.limit(I)) else {
                        return true;
                    };
                    // `Full`: no push, so the notification the undo owes is made here.
                    if owed_by(&words.sole_waiter, &words.published, undone, 1) {
                        words.park_state.notify();
                    }
                    false
                })
            };
            let acquired = words.acquire();
            let gave = holder.join().unwrap();
            let other = rejected.join().unwrap();
            let busy = words.status.load().busy();
            assert_eq!(
                busy,
                u16::from(other) + u16::from(words.has(acquired)),
                "{gave:?}, {acquired:?}"
            );
            assert!(busy <= 1, "the one slot, once");
            if acquired == Acquired::SoleWaiter && busy == 0 {
                assert!(
                    words.park_state.is_notified(),
                    "a sole waiter beside a free slot, and nobody told the scheduler: {gave:?}"
                );
            }
        });
    }

    /// Two requests pushed, in the order their pushes took a place: a ring, as far as the
    /// order of a sole waiter asks. A place taken and not yet written stops the pop, as
    /// a ring's does.
    struct Pushed {
        places: [AtomicUsize; 2],
        taken: AtomicUsize,
    }

    /// The request pushed beside the waiter: before it came, or once it was in.
    const OTHER: usize = 1;
    /// The waiter, however it reaches the scheduler: pushed, or adopted.
    const ACQUIRER: usize = 2;

    impl Pushed {
        fn new() -> Arc<Pushed> {
            Arc::new(Pushed {
                places: [AtomicUsize::new(0), AtomicUsize::new(0)],
                taken: AtomicUsize::new(0),
            })
        }

        fn push(&self, request: usize) {
            let place = self.taken.fetch_add(1, Ordering::AcqRel);
            self.places[place].store(request, Ordering::Release);
        }

        fn pop(&self, popped: &mut usize) -> Option<usize> {
            let request = self.places.get(*popped)?.load(Ordering::Acquire);
            (request != 0).then(|| {
                *popped += 1;
                request
            })
        }
    }

    /// The scheduler's side of the order: its ticks, and what waits with it, in the order it
    /// would be given slots.
    struct Attachments {
        popped: usize,
        order: Vec<usize>,
    }

    impl Attachments {
        fn new() -> Attachments {
            Attachments {
                popped: 0,
                order: Vec::new(),
            }
        }

        /// As a driver ticks, and once more if something notified the scheduler meanwhile. A tick
        /// looks, attaches what the ring holds, and then takes whoever waits as the sole waiter,
        /// ahead of the rest, as `Scheduler::attach_queued` does. Nothing here is ever given a
        /// slot, so what is attached waits, and its rank is marked before the scheduler sleeps.
        fn tick(&mut self, words: &Words, ring: &Pushed) {
            for _ in 0..2 {
                words.park_state.begin_tick();
                while let Some(request) = ring.pop(&mut self.popped) {
                    self.order.push(request);
                }
                if adopt(&words.sole_waiter).is_some() {
                    self.order.insert(0, ACQUIRER);
                }
                if !self.order.is_empty() {
                    words.status.queue(queued_bit(I));
                }
                if words.park_state.park() {
                    return;
                }
            }
        }

        fn attached(&self, request: usize) -> Option<usize> {
            self.order.iter().position(|&attached| attached == request)
        }
    }

    impl Words {
        /// As `wait_as_sole_waiter` does for an acquire that found no room: into the sole waiter's
        /// place if no rank is marked and the scheduler sleeps with no notification, and
        /// otherwise a push, which notifies the scheduler.
        fn wait(&self, ring: &Pushed) -> Settled {
            let settled = if !self.status.load().awaited() && self.park_state.is_asleep() {
                settle(&self.sole_waiter, &self.status, &self.published, WAITER, 0)
            } else {
                Settled::Queue
            };
            if settled != Settled::SoleWaiter {
                ring.push(ACQUIRER);
                self.park_state.notify();
            }
            settled
        }
    }

    /// A request is pushed and the scheduler notified for it, and then an acquire comes that finds
    /// no room, while the scheduler ticks. The acquire is never put ahead of the request: the
    /// scheduler puts a sole waiter at the front, and the acquire can be one only once the
    /// scheduler sleeps again, by when the request is attached and its rank marked, which sends the
    /// acquire to the ring behind it. With the scheduler asleep at first, and awake.
    #[test]
    fn loom_what_was_pushed_before_an_acquire_came_is_attached_ahead_of_it() {
        for asleep in [false, true] {
            loom::model(move || {
                let words = Words::new();
                let ring = Pushed::new();
                if asleep {
                    assert!(words.park_state.park());
                }
                ring.push(OTHER);
                words.park_state.notify();
                let waiter = {
                    let (words, ring) = (Arc::clone(&words), Arc::clone(&ring));
                    thread::spawn(move || words.wait(&ring))
                };
                let mut attachments = Attachments::new();
                attachments.tick(&words, &ring);
                let settled = waiter.join().unwrap();
                // The tick its push notified the scheduler for, if it was pushed.
                attachments.tick(&words, &ring);
                let other = attachments
                    .attached(OTHER)
                    .expect("pushed before any tick looked");
                match attachments.attached(ACQUIRER) {
                    Some(waiter) => assert!(
                        other < waiter,
                        "attached ahead of what was pushed before it came: {settled:?}"
                    ),
                    None => assert_eq!(settled, Settled::SoleWaiter, "pushed, and never popped"),
                }
            });
        }
    }

    /// An acquire comes while the scheduler sleeps, and once its call is over a request is
    /// pushed; and the scheduler ticks at a moment of its own, as a deadline would make
    /// it. The request is never ahead of the acquire: the tick that pops it takes the waiter
    /// too, once its ring is empty, and puts the waiter in front.
    #[test]
    fn loom_what_is_pushed_once_an_acquire_waits_as_the_sole_waiter_is_attached_behind_it() {
        loom::model(|| {
            let words = Words::new();
            let ring = Pushed::new();
            assert!(words.park_state.park());
            let came = Arc::new(loom::sync::atomic::AtomicBool::new(false));
            let waiter = {
                let (words, ring, came) =
                    (Arc::clone(&words), Arc::clone(&ring), Arc::clone(&came));
                thread::spawn(move || {
                    let settled = words.wait(&ring);
                    came.store(true, Ordering::Release);
                    settled
                })
            };
            let later = {
                let (words, ring) = (Arc::clone(&words), Arc::clone(&ring));
                thread::spawn(move || {
                    // Only once the acquire's call is over: otherwise the two came together,
                    // and either order is theirs.
                    let after = came.load(Ordering::Acquire);
                    if after {
                        ring.push(OTHER);
                        words.park_state.notify();
                    }
                    after
                })
            };
            let mut attachments = Attachments::new();
            attachments.tick(&words, &ring);
            let settled = waiter.join().unwrap();
            let after = later.join().unwrap();
            // The tick the push notified the scheduler for.
            attachments.tick(&words, &ring);
            if let Some(other) = attachments.attached(OTHER) {
                assert!(after);
                let waiter = attachments.attached(ACQUIRER);
                assert!(
                    waiter.is_some_and(|waiter| waiter < other),
                    "what came after the acquire is attached ahead of it: {settled:?}, {:?}",
                    attachments.order
                );
            }
        });
    }
}
