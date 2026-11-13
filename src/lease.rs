//! Leases: the caller runs its own work under a slot, with no runner between.
//!
//! [`Pool::lease`](crate::Pool::lease) asks for a slot at a [`Profile`]. If the ledger admits
//! the profile's urgency and nothing at that urgency or above is queued, the caller takes the
//! slot there and then: one `fetch_add` on the ledger and one `fetch_or` on the slot arena, at
//! the caller's home, on a line other threads seldom touch, with no load before either, no
//! request index, no queue, no scheduler pass and no wake. That is the fast path. The
//! [`Lease`] it gets gives the slot back when it drops: one `fetch_and` and one `fetch_sub`,
//! and a ring only if the scheduler waits for a slot this one could fill: a fence draining, or
//! a rank it has marked whose take the slot would let through.
//!
//! Otherwise the request goes through the scheduler as whatever waits does: it queues at its
//! urgency, is seated on a trip of its own, and departs when the scheduler finds it a slot, in
//! urgency order with everything else that waits. The departure is handed to the caller rather
//! than to the dispatch closure: the scheduler writes it into the request's lease word and
//! wakes the caller, whose [`Leasing`] future resolves to a [`Lease`] that completes the trip
//! when it drops.
//!
//! ## A waiter of one
//!
//! Between the two there is a third way, for the lease that is the only thing waiting: one
//! of two callers that share a slot, say. If the scheduler sleeps with nothing rung since it
//! looked, no rank is marked and no fence is up, then it holds nothing this request would
//! have to be ordered against, and nothing has been pushed that it has yet to see; and the
//! request is not pushed. It writes itself into the pool's one place for such a waiter, a
//! word of its own ([`Alone`]), and whoever next gives a slot back hands that slot straight on
//! ([`hand_on`]): the count and the slot's index stay taken, the waiter's lease word is
//! swapped to say which slot, and its caller is woken. One load, one compare-and-swap and one
//! swap for the give-back; no push, no ring and no pass; and no moment between the release
//! and the grant in which a newcomer could take the slot. The lease that comes of it is as
//! one the fast path took, and hands its slot on in turn.
//!
//! The scheduler would have decided the same. The slot is handed on only if the pool, with
//! that slot counted back, admits the waiter's urgency under the limit the scheduler last
//! published; and only work the scheduler would simply hold until a slot came waits here at
//! all: interactive or critical, and not exclusive. Deferred work, which is timed,
//! opportunistic work, which is turned away, and exclusive jobs go to the scheduler as they
//! did. So does a second waiter, and the first with it: every pass takes whoever waits alone
//! into the scheduler's own queues, ahead of whatever it popped. So the place is in use only
//! while the scheduler sleeps with nothing to order, and whatever wakes it puts the waiter
//! in its hands: a second waiter's push, a slot that could not be handed on, a floor
//! lowered.
//!
//! And the waiter keeps its place in the order requests came. What was pushed before it
//! came is ahead of it: that push rang, and until a pass has seated what was pushed and the
//! scheduler has gone back to sleep, a lease finds it awake or rung for, and is pushed like
//! any other, behind it; and by then whatever was seated and could not go has its rank
//! marked. What is pushed once the waiter is in is behind it: the pass that pops it takes
//! the waiter too, once its rings are empty, and seats the waiter at the front of its rank.
//! And a slot is handed on only while no rank is marked, which is before the scheduler has
//! had to leave anything waiting. What a waiter of one can pass is what the fast path can,
//! and less: a request whose push stands behind another's not yet finished, which the
//! scheduler cannot see either, and a batch the scheduler holds back to grow.
//!
//! No slot goes back unseen beside a waiter asleep, and no lock makes it so. The waiter
//! writes itself in, and then looks at the pool by a move on the ledger that changes nothing
//! ([`look`](crate::ledger::AtomicLedger::look)), where a load would have no place among the
//! ledger's moves. A slot given back before that move is in the word it returns: the waiter
//! takes itself back out and takes the slot. One given back after it acquires the waiter's
//! word with the ledger's, and whoever gave it looks at the place again once the slot is
//! back, finds the waiter, and rings ([`owed`]). A count the fast path took and gave back,
//! turning its caller away, is a give-back too, and looks the same way.
//!
//! A caller that gives up takes itself back out by the compare-and-swap whoever serves it
//! would make, so exactly one of them has the request. The caller: it is over. A give-back,
//! which hands it the slot, or finds in its lease word that it has gone and finishes it. Or
//! the scheduler, to which it is a lease given up like any other.
//!
//! The scheduler keeps the same rule from its side. A lease it pops, or takes from that
//! place, with nothing else waiting and nothing more to seat, it does not seat: a lease
//! leads no trip anybody joins, and with nothing to order it against a trip would only be
//! something to retire. It hands the lease a slot there and then if the pool admits one,
//! with no trip; and if there is none, it leaves the lease in the place for a waiter of
//! one, by the same writing in and the same look. So a slot the scheduler gives a lone
//! lease is one the lease gives back without it, and a pool with one waiter at a time comes
//! to rest on slots handed from hand to hand, whatever went before: two callers at once,
//! say, whom the scheduler had to seat and grant on trips. What a slot given back would not
//! serve is still the scheduler's to wait out: a lease under a raised floor, or behind more
//! weight in flight than one holder leaving would clear.
//!
//! Only once a driver drives the pool, as for every departure made without the scheduler: one
//! passed by hand decides everything itself, pass by pass.
//!
//! ## The lease word
//!
//! One word per request, beside its node: zero for a request whose departure goes to the
//! dispatch closure, `WANTED` for one whose caller runs it, or `BARE` if that caller wants a
//! slot and leads nothing, then either the grant that is swapped in or `GONE`, which a
//! caller that gave up swaps in. Whoever swaps second finds the other's value, so exactly
//! one of them completes a grant that nobody will run: the caller, if
//! it finds a grant, or the scheduler, if it finds `GONE`. Nobody leaks the slot.
//!
//! ```text
//! bits    lane      meaning
//!  0..10  tag       0 dispatch, 1 wanted, 2 gone, 3 wanted and a slot alone will do; or
//!                   0b100 granted with 0b1000 exclusive and 0b10000 passing; and, of a
//!                   grant with no trip, 0b100000 a departure its caller formed, with its
//!                   own three bits above, or bit 9, a slot handed over
//! 16..32  trip      the trip that departed
//! 32..48  slot      the slot it holds
//! 48..64  last      the last member aboard when it departed
//! ```

#[cfg(all(test, not(loom)))]
mod alone_tests;
#[cfg(all(test, not(loom)))]
mod regression_tests;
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
    },
};
use std::time::Instant;

use crate::{
    ledger::{
        AtomicLedger,
        Ledger,
        Limit,
        queued_bit,
    },
    node::Node,
    pool::{
        DIRECT as RETIRED_DIRECT,
        LED,
        LOST,
        Pool,
        Ringer,
        Shared,
        complete,
        finish,
        leave,
    },
    profile::{
        Effect,
        Profile,
        Sharing,
        Urgency,
    },
    request::{
        Request,
        Role,
        State,
    },
    scheduler::Departure,
    sync::{
        AtomicU64,
        Ordering,
    },
};

/// A request whose departure goes to the dispatch closure.
const DISPATCH: u64 = 0;
/// A request whose caller runs it, waiting for its grant.
const WANTED: u64 = 1;
/// A request whose caller gave up before taking its grant.
const GONE: u64 = 2;
/// A request whose caller runs it under a slot and nothing more, waiting for its grant: a
/// lease, which leads no trip anybody joins. Wanted as [`WANTED`] is, and a slot with no
/// trip will do.
const BARE: u64 = 3;
/// A grant is in the word.
const GRANTED: u64 = 0b100;
const EXCLUSIVE: u64 = 0b1000;
const PASSING: u64 = 0b1_0000;
/// The grant is of a departure the request's own caller formed, with no trip; see
/// [`depart_direct`].
const DIRECT: u64 = 0b10_0000;
/// That departure is over: whoever ran it has ended it. The rest of the word stays, for a
/// scheduler that adopted the departure to read its slot from.
const ENDED: u64 = 0b100_0000;
/// That departure is a runner's to perform, not its caller's.
const RUNNER: u64 = 0b1000_0000;
/// The scheduler has given that departure a trip, for a ride of it, and ends it. Only for work
/// that shares nothing, which has no key's slot to say so.
const ADOPTED: u64 = 0b1_0000_0000;
/// The grant is of a slot alone, with no trip: whoever gave the slot back handed it on to a
/// lease that waited alone, or the scheduler handed it to a lease that was all that waited;
/// see [`hand_slot`].
const HANDED: u64 = 0b10_0000_0000;

/// What a lease's caller finds granted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Granted {
    /// A trip the scheduler formed and sent, which the caller completes.
    Trip(Departure),
    /// A slot handed over with no trip: the caller's as one the fast path took is.
    Slot(u16),
}

/// What `word` grants the lease whose request is `leader`, if anything yet.
fn granted_as(word: u64, leader: u16) -> Option<Granted> {
    if word & HANDED != 0 {
        Some(Granted::Slot((word >> 32) as u16))
    } else {
        decode(word, leader).map(Granted::Trip)
    }
}

/// What the scheduler hands a caller that runs its own trip: a departure, less the leader,
/// which is the caller's own request.
fn encode(departure: &Departure) -> u64 {
    GRANTED
        | if departure.exclusive { EXCLUSIVE } else { 0 }
        | if departure.passing { PASSING } else { 0 }
        | u64::from(departure.trip) << 16
        | u64::from(departure.slot) << 32
        | u64::from(departure.last) << 48
}

/// The departure in `word`, led by `leader`, if `word` holds a grant.
fn decode(word: u64, leader: u16) -> Option<Departure> {
    (word & GRANTED != 0).then_some(Departure {
        trip: (word >> 16) as u16,
        slot: (word >> 32) as u16,
        leader,
        last: (word >> 48) as u16,
        exclusive: word & EXCLUSIVE != 0,
        passing: word & PASSING != 0,
    })
}

/// A request's lease word; see the module docs. Every move is one store, one load or one swap.
pub(crate) struct AtomicLease(AtomicU64);

impl AtomicLease {
    pub(crate) fn new() -> AtomicLease {
        AtomicLease(AtomicU64::new(DISPATCH))
    }

    /// Start over: the caller runs the request, or the dispatch closure does. For the arena's
    /// claimer only, before the index is published. One store.
    #[inline]
    pub(crate) fn reset(&self, leased: bool) {
        self.0
            .store(if leased { WANTED } else { DISPATCH }, Ordering::Relaxed);
    }

    /// Does the caller run this request? For the scheduler as it seats it: the push and pop
    /// order the claimer's reset before this. One load.
    #[inline]
    pub(crate) fn leased(&self) -> bool {
        self.0.load(Ordering::Relaxed) != DISPATCH
    }

    /// The caller wants a slot and no trip: a lease. For the arena's claimer only, after the
    /// reset and before the request is published. One store.
    #[inline]
    pub(crate) fn want_slot(&self) {
        self.0.store(BARE, Ordering::Relaxed);
    }

    /// Does the caller wait for a slot that may come with no trip? For the scheduler, of a
    /// request it has popped or adopted and not seated, which orders the claimer's stores
    /// before this as the pop does. One load. `false` once anything is granted, or its
    /// caller has gone.
    #[inline]
    pub(crate) fn bare(&self) -> bool {
        self.0.load(Ordering::Relaxed) == BARE
    }

    /// Hand `departure` to the caller. One swap. `true` if the caller is still there, and the
    /// scheduler wakes it; `false` if it gave up first, and the scheduler completes the trip
    /// itself, since nobody else will.
    #[inline]
    pub(crate) fn grant(&self, departure: &Departure) -> bool {
        let prior = self.0.swap(encode(departure), Ordering::AcqRel);
        debug_assert!(
            prior == WANTED || prior == BARE || prior == GONE,
            "granted once, to a lease"
        );
        prior != GONE
    }

    /// The departure granted to the caller, if there is one yet. One load, which pairs with
    /// the grant's swap, so the departure is the scheduler's whole.
    #[inline]
    pub(crate) fn granted(&self, leader: u16) -> Option<Departure> {
        decode(self.0.load(Ordering::Acquire), leader)
    }

    /// The caller gives up before taking a grant. One swap. Returns the departure the
    /// scheduler granted meanwhile, which the caller then completes; `None` if there was none,
    /// and the scheduler will complete whatever it grants from now on.
    #[inline]
    pub(crate) fn leave(&self, leader: u16) -> Option<Departure> {
        decode(self.0.swap(GONE, Ordering::AcqRel), leader)
    }

    /// Hand `slot` to the caller with no trip. For whoever has the request to itself, so
    /// nobody else grants it anything: a give-back that claimed it from the place it waited
    /// alone in, or the scheduler, of a lease it has not seated. One swap. `true` if the
    /// caller is still there, to be woken; `false` if it gave up first, and the request is
    /// the hander's to finish, since nobody else will.
    #[inline]
    pub(crate) fn hand(&self, slot: u16) -> bool {
        let prior = self
            .0
            .swap(GRANTED | HANDED | u64::from(slot) << 32, Ordering::AcqRel);
        debug_assert!(prior == BARE || prior == GONE, "handed once, to a lease");
        prior != GONE
    }

    /// [`granted`](AtomicLease::granted), for a lease, which may be handed a slot with no
    /// trip. One load.
    #[inline]
    pub(crate) fn taken(&self, leader: u16) -> Option<Granted> {
        granted_as(self.0.load(Ordering::Acquire), leader)
    }

    /// [`leave`](AtomicLease::leave), for a lease. One swap. A slot found handed is the
    /// caller's to give back, and the request its to finish.
    #[inline]
    pub(crate) fn leave_as(&self, leader: u16) -> Option<Granted> {
        granted_as(self.0.swap(GONE, Ordering::AcqRel), leader)
    }

    /// The request at `leader` departs on `slot` with no trip, formed by its own caller: the
    /// grant is in the word from the start. For the arena's claimer only, before the request is
    /// published. One store.
    #[inline]
    pub(crate) fn reset_direct(&self, slot: u16, leader: u16, runner: bool) {
        let side = if runner { RUNNER } else { 0 };
        let word = GRANTED | DIRECT | side | u64::from(slot) << 32 | u64::from(leader) << 48;
        self.0.store(word, Ordering::Release);
    }

    /// Does the word hold a direct departure? One load.
    #[inline]
    pub(crate) fn is_direct(&self) -> bool {
        self.0.load(Ordering::Acquire) & DIRECT != 0
    }

    /// For the scheduler, of a direct departure it has just adopted, which therefore stands
    /// until the scheduler ends it: the slot it holds, and whether a runner performs it. One
    /// load. Its end, which may come meanwhile, leaves both in the word.
    #[inline]
    pub(crate) fn standing(&self) -> (u16, bool) {
        let word = self.0.load(Ordering::Acquire);
        debug_assert!(
            word & (GRANTED | DIRECT) == GRANTED | DIRECT,
            "a direct departure"
        );
        ((word >> 32) as u16, word & RUNNER != 0)
    }

    /// For the scheduler, for a ride of work that shares nothing: adopt the direct departure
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

    /// The direct departure in the word is over, says whoever ran it: its `runner`, or its
    /// caller. One compare-and-swap, and one more if the scheduler adopted it between the load
    /// and the swap, which it does once. `Some(adopted)`: whether the scheduler adopted it by
    /// this word. `None` if the word holds no direct departure of that side's still to end:
    /// nothing to do.
    #[inline]
    pub(crate) fn conclude(&self, runner: bool) -> Option<bool> {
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
                Ok(_) => return Some(word & ADOPTED != 0),
                Err(now) => word = now,
            }
        }
    }
}

impl Default for AtomicLease {
    fn default() -> AtomicLease {
        AtomicLease::new()
    }
}

/// The pool's one place for a waiter the scheduler has not seen; see
/// [a waiter of one](self#a-waiter-of-one). One word, zero while nobody waits there:
///
/// ```text
/// bits    lane      meaning
///  0..16  request   the waiter's request
/// 16..32  weight    what its work weighs
/// 32..34  urgency   its urgency's index
/// 48..64  serial    which claim of the request's index this is
/// ```
///
/// Everything a give-back decides by is in the word, and the serial makes the word one
/// waiter's: a compare-and-swap from a word read claims the waiter that was read, in the
/// place the whole time between, and not another that came since for the same index, of the
/// same urgency and weight. A give-back decides by a look at the pool it takes between its
/// read and its compare-and-swap, and that look is good for the waiter that was waiting when
/// it was taken, not for one that came after.
///
/// The serial is the node's, sixteen bits, as a queue entry carries it
/// ([`Node::state_for`]). So a give-back that stood between its read and its
/// compare-and-swap while the index was claimed 65,536 times, and then found it waiting
/// alone again with the same urgency and weight, would hand that waiter a slot by a look
/// taken before it came: a slot the pool had room for then, and perhaps not since. Logic
/// only, as for the entry.
///
/// Every move on the word is one instruction, a load or a compare-and-swap from a word
/// already known, with no read ahead of a write in one thread: loom orders what it explores
/// by the last access to a word, and a thread's own read before its write would hide that
/// write's race with another thread's earlier read.
pub(crate) struct Alone(AtomicU64);

impl Alone {
    pub(crate) fn new() -> Alone {
        Alone(AtomicU64::new(0))
    }

    /// The word for the lease whose request is `index`, on the claim of it that `serial`
    /// names.
    #[inline]
    fn word(index: u16, urgency: Urgency, weight: u16, serial: u16) -> u64 {
        debug_assert!(index != 0, "request zero is nobody");
        u64::from(index)
            | u64::from(weight) << 16
            | (urgency.index() as u64) << 32
            | u64::from(serial) << 48
    }

    /// The request, the urgency and the weight of the waiter in `word`.
    #[inline]
    fn read(word: u64) -> (u16, Urgency, u16) {
        (
            word as u16,
            Urgency::ALL[(word >> 32) as usize & 0b11],
            (word >> 16) as u16,
        )
    }

    /// The waiter's word, or zero if nobody waits here. One load.
    #[inline]
    pub(crate) fn waiter(&self) -> u64 {
        self.0.load(Ordering::Acquire)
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

/// What a caller leasing without the scheduler goes by: the scheduler's limits and `may_take`,
/// as of its last pass. Plain atomics; the scheduler stores them, callers load them. The limits
/// go through `sync`, so loom checks that a give-back reads the ones its ring decision needs;
/// see [`wanted`].
pub(crate) struct Terms {
    /// `Policy::limit` for each urgency, by its index, each packed into a word of its own: a
    /// lease loads its own rank's, and a give-back those of the ranks that wait.
    limits: [AtomicU64; 4],
    /// `Policy::may_take`, as a pointer.
    may_take: AtomicPtr<()>,
    /// Does the policy let a rider of every urgency join a trip in flight, for some while?
    /// Only then may work that is ridden depart without the scheduler: whoever asks for the
    /// same while it flies can still join it.
    rides: AtomicBool,
}

impl Terms {
    pub(crate) fn new(limits: [Limit; 4], may_take: fn(Profile) -> bool) -> Terms {
        Terms {
            limits: limits.map(|limit| AtomicU64::new(limit.to_bits())),
            may_take: AtomicPtr::new(may_take as *mut ()),
            rides: AtomicBool::new(false),
        }
    }

    /// What a direct departure goes by besides: whether the policy lets riders join in flight.
    /// Stored as the limits are.
    pub(crate) fn publish_rides(&self, rides: bool) {
        self.rides
            .store(rides, core::sync::atomic::Ordering::Relaxed);
    }

    #[inline]
    fn rides(&self) -> bool {
        self.rides.load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Store new terms. For the scheduler, at the start of a pass that finds its policy
    /// changed since it last stored them; so a change waits for the next pass, which a parked
    /// scheduler makes only when something rings or its deadline comes.
    pub(crate) fn publish(&self, limits: [Limit; 4], may_take: fn(Profile) -> bool) {
        for (stored, limit) in self.limits.iter().zip(limits) {
            stored.store(limit.to_bits(), Ordering::Relaxed);
        }
        self.may_take
            .store(may_take as *mut (), core::sync::atomic::Ordering::Release);
    }

    /// `urgency`'s limit: one load.
    #[inline]
    pub(crate) fn limit(&self, urgency: Urgency) -> Limit {
        Limit::from_bits(self.limits[urgency.index()].load(Ordering::Relaxed))
    }

    #[inline]
    fn may_take(&self, profile: Profile) -> bool {
        let may_take = self.may_take.load(core::sync::atomic::Ordering::Acquire);
        // SAFETY: only `new` and `publish` store here, each a `fn(Profile) -> bool` cast to a
        // pointer, so this is that function pointer back.
        let may_take = unsafe { core::mem::transmute::<*mut (), fn(Profile) -> bool>(may_take) };
        may_take(profile)
    }
}

/// The fast path: a slot for `profile`, for work weighing `weight`, straight from the ledger, if
/// it admits the profile's urgency with nothing queued at or above it, and a slot index: one
/// `fetch_add` and one `fetch_or`, with no load before either. An exclusive job never takes it:
/// the fence is the scheduler's to raise.
///
/// `Err` sends the caller to the scheduler, and says whether it owes a ring: an add undone, or
/// a count given back, that the scheduler may want; see [`wanted`]. The caller's submission
/// rings anyway, after the undo, which settles it; a caller that cannot submit rings itself.
#[inline(always)]
pub(crate) fn take<P, A>(
    shared: &Shared<P, A>,
    profile: Profile,
    weight: u16,
) -> Result<u16, bool> {
    if matches!(profile.effect(), Effect::Exclusive) || !shared.terms.may_take(profile) {
        return Err(false);
    }
    let urgency = profile.urgency();
    let limit = shared.terms.limit(urgency);
    if let Err(undone) = shared.ledger.lease(urgency, weight, limit) {
        return Err(owed(shared, undone, weight));
    }
    match shared.slots.claim_home() {
        Some(slot) => Ok(slot),
        // Counted, but no index free at this instant: a releaser between its two moves. Give
        // the count back, and queue.
        None => Err(owed(shared, shared.ledger.release(weight), weight)),
    }
}

/// Give back a slot the fast path took, and the `weight` it took it with. If a lease waits
/// alone for exactly that, the slot goes straight on to it, count and all: two loads, one
/// compare-and-swap, one swap and a wake; see [`hand_on`]. Otherwise the index goes back,
/// then the count, so a taker the count admits finds an index: one `fetch_and` and one
/// `fetch_sub`, with a load of the waiter's place before the two and another after, and a
/// ring only if one is owed; see [`owed`].
#[inline]
fn give_back<P, A>(shared: &Shared<P, A>, slot: u16, weight: u16) {
    if hand_back(shared, slot, weight).is_some_and(|prior| owed(shared, prior, weight)) {
        shared.ring_as(Ringer::RunsOn);
    }
}

/// An ordinary slot and the `weight` it was taken with go back: on to the waiter of one, if
/// there is one they can go straight to, and `None`; or to the pool, and `Some` of the pool
/// as the release found it, for the ring that may be [`owed`].
#[inline]
fn hand_back<P, A>(shared: &Shared<P, A>, slot: u16, weight: u16) -> Option<Ledger> {
    let waiter = shared.alone.waiter();
    if waiter != 0 && hand_on(shared, slot, weight, waiter) {
        return None;
    }
    shared.slots.release_home(slot);
    Some(shared.ledger.release(weight))
}

/// Hand a slot that is being given back to `waiter`, the lease that waits alone, if the
/// scheduler would grant it that slot: `true`, and the slot, its count and its weight are the
/// waiter's, with nothing released and nothing taken. `false` if not, with nothing changed
/// but, at most, a waiter that gave up finished.
///
/// What the scheduler would grant, with one waiter and nothing else to order: the pool admits
/// the waiter's urgency once this slot is counted back, under the limit the scheduler last
/// published, with no fence up and no rank marked. A marked rank means the scheduler holds
/// trips of its own, and which goes first is its to say. The slot goes on with the weight it
/// was taken with, so only to work that weighs the same. The pool is read once, with a load:
/// if the answer is yes then, the handover is a release and a take at that instant, which no
/// taker in between can tell from the two, since the count never moved. And the waiter it is
/// for was waiting at that instant: the word carries its request's serial, so the
/// compare-and-swap takes the waiter that was read before the look, and not one that came
/// after it for the same index.
///
/// The compare-and-swap is the claim: from then on nobody else grants the waiter anything,
/// and the grant is one swap on its lease word, which finds either the caller, who is woken,
/// or word that it gave up. Then its request is finished here, as the scheduler finishes a
/// lease it finds given up, and the slot goes back the ordinary way.
#[inline(never)]
fn hand_on<P, A>(shared: &Shared<P, A>, slot: u16, weight: u16, waiter: u64) -> bool {
    if !claim_for(&shared.alone, &shared.ledger, &shared.terms, weight, waiter) {
        return false;
    }
    let (index, ..) = Alone::read(waiter);
    hand_slot(shared, index, slot)
}

/// Hand `slot`, taken and counted, to the lease whose request is `index`, with no trip. By
/// whoever has that request to itself: a give-back that claimed it from the place it waited
/// alone in, or the scheduler, of one it has popped or adopted and not seated. One swap on
/// its lease word. `true` if its caller is there, and is woken: the slot is the caller's, as
/// one the fast path took, and so is the request, to finish as it takes the slot. `false`
/// if the caller gave up first: the request is finished here, as the scheduler finishes a
/// lease it finds given up, and the slot is still the hander's, to give back.
#[inline]
pub(crate) fn hand_slot<P, A>(shared: &Shared<P, A>, index: u16, slot: u16) -> bool {
    let node = shared.requests.get(index);
    if node.lease().hand(slot) {
        probe!(WakeGrant);
        node.wake();
        true
    } else {
        finish(shared, index);
        false
    }
}

/// For the scheduler, of a lease it has popped or adopted and not seated, which is the only
/// thing waiting and has no slot to take: leave it in the place for a waiter of one, as it
/// would have written itself in, by the same writing in and the same look ([`settle`]), and
/// with the same three ends. [`Settled::Alone`] if it waits there now, and whoever gives a
/// slot back hands it that slot. Otherwise it is out of the place again:
/// [`Settled::Room`] if the look found a slot back in the pool, which the scheduler may take
/// for it, and [`Settled::Queue`] if the place is taken or there is something to order, and
/// the lease is the scheduler's to seat.
#[inline]
pub(crate) fn leave_alone<P, A>(
    shared: &Shared<P, A>,
    index: u16,
    urgency: Urgency,
    weight: u16,
    serial: u16,
) -> Settled {
    let word = Alone::word(index, urgency, weight, serial);
    settle(&shared.alone, &shared.ledger, &shared.terms, word)
}

/// [`hand_on`]'s decision and its claim, on the words they read and move: would the scheduler
/// grant `waiter` a slot that weighs `weight` as it comes back, and is the waiter still there
/// to be claimed? One load of the pool, its rank's limit, and one compare-and-swap.
#[inline]
fn claim_for(
    alone: &Alone,
    ledger: &AtomicLedger,
    terms: &Terms,
    weight: u16,
    waiter: u64,
) -> bool {
    let (_, urgency, wants) = Alone::read(waiter);
    let pool = ledger.load();
    wants == weight
        && !pool.awaited()
        && pool.released(weight).admits(urgency, terms.limit(urgency))
        && alone.claim(waiter)
}

/// How a lease that found no room waits; see [`wait_alone`].
pub(crate) enum Wait {
    /// In the pool's place for a waiter of one, or claimed from it already: whoever gives a
    /// slot back, or the scheduler, sees it through.
    Alone,
    /// Room came as it wrote itself in, and it took this slot itself. Nobody ever saw the
    /// request.
    Took(u16),
    /// Not a wait for one: the scheduler's, by a push.
    Queue,
}

/// The lease whose request is `index`, claimed and reset and not yet published, found no room.
/// If it is the only thing that waits, it waits in the pool's one place for such a waiter,
/// and never meets the scheduler: no push, no ring, no pass.
///
/// Only work the scheduler would simply hold until a slot comes: interactive or critical,
/// not exclusive, that the policy takes. Deferred work is timed and opportunistic work with no
/// room is turned away, and both are the scheduler's to do. Only with nothing marked and no
/// fence up, since what the scheduler holds goes in its order. Only while the scheduler
/// sleeps with nothing rung since it looked: awake, it may be seating what came first, and
/// rung for, something was pushed that it has not seen, and a waiter here would be handed a
/// slot ahead of either. And only once a driver drives the pool: a scheduler passed by hand
/// decides everything itself, pass by pass.
///
/// It writes itself in, and then looks at the pool once more, by a move on the ledger
/// ([`look`](crate::ledger::AtomicLedger::look)) and not a load. A release before that move is
/// in the word it returns: there is room, the waiter takes itself back out, and takes the
/// slot as the fast path does. A release after it acquires the waiter's word with the ledger's,
/// and finds the waiter; see [`owed`]. So no slot goes back unseen beside a waiter asleep.
/// A rank marked or a fence raised meanwhile is in the same word, and the waiter queues.
#[inline]
pub(crate) fn wait_alone<P, A>(
    shared: &Shared<P, A>,
    index: u16,
    profile: Profile,
    weight: u16,
    owes: bool,
) -> Wait {
    // What sends most waiters to the scheduler, first: a ring owed, which the push rings, and
    // a rank marked or a fence up. One load, of the line the fast path has just moved.
    if owes || shared.ledger.load().awaited() {
        return Wait::Queue;
    }
    write_in(shared, index, profile, weight)
}

/// [`wait_alone`], once the pool looks quiet. Out of line: the waiter that queues goes
/// nowhere near it.
#[inline(never)]
fn write_in<P, A>(shared: &Shared<P, A>, index: u16, profile: Profile, weight: u16) -> Wait {
    let urgency = profile.urgency();
    if urgency < Urgency::Interactive
        || matches!(profile.effect(), Effect::Exclusive)
        || shared.clock.get().is_none()
        || !shared.terms.may_take(profile)
        || !shared.bell.is_asleep()
    {
        return Wait::Queue;
    }
    let word = Alone::word(index, urgency, weight, shared.requests.get(index).serial());
    match settle(&shared.alone, &shared.ledger, &shared.terms, word) {
        Settled::Alone => Wait::Alone,
        // Taken back out, so the request is this caller's alone again, to free or to push.
        Settled::Room => match take(shared, profile, weight) {
            Ok(slot) => Wait::Took(slot),
            Err(_) => Wait::Queue,
        },
        Settled::Queue => Wait::Queue,
    }
}

/// Where a waiter stands once it has tried the pool's place for a waiter of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Settled {
    /// Written in, with no room and nothing for the scheduler to order: it waits there. Or
    /// claimed from there already, by a give-back or by the scheduler, which see it through.
    Alone,
    /// Written in and taken back out: a slot went back in between, and is in the pool.
    Room,
    /// Not written in, because somebody waits there already; or written in and taken back
    /// out, because a rank was marked or a fence raised in between. The scheduler's.
    Queue,
}

/// [`wait_alone`]'s writing in and its look, on the words they move: `word` goes in if the
/// place is empty, and then the pool is looked at by a move on the ledger, so that every
/// release is before the look, and in the word it returns, or after it, and finds the waiter.
/// One compare-and-swap and one `fetch_or`, and one compare-and-swap more to take the word
/// back out if the look says this is not a wait for one after all.
#[inline]
fn settle(alone: &Alone, ledger: &AtomicLedger, terms: &Terms, word: u64) -> Settled {
    if !alone.publish(word) {
        return Settled::Queue;
    }
    let (_, urgency, _) = Alone::read(word);
    let pool = ledger.look();
    let room = pool.admits(urgency, terms.limit(urgency));
    if !(room || pool.awaited()) || !alone.claim(word) {
        return Settled::Alone;
    }
    // A fence or a marked rank comes first: what the scheduler holds goes in its order, room
    // or no room.
    if pool.awaited() {
        Settled::Queue
    } else {
        Settled::Room
    }
}

/// The scheduler takes whoever waits alone: its request, its urgency and its serial, as an
/// entry of its rank's ring would carry them, or `None` if nobody waits, or if somebody else
/// took the waiter first. One load, and one compare-and-swap if somebody waits. The request
/// is the scheduler's from here, to seat as one popped from its ring, and its caller cannot
/// free it: one that gives up now leaves word in the lease word and cancels, as the caller
/// of any lease the scheduler holds does.
#[inline]
pub(crate) fn adopt(alone: &Alone) -> Option<(u16, Urgency, u16)> {
    let waiter = alone.waiter();
    if waiter == 0 || !alone.claim(waiter) {
        return None;
    }
    let (index, urgency, _) = Alone::read(waiter);
    Some((index, urgency, (waiter >> 48) as u16))
}

/// May a request with this key and profile share a trip: join one open for its key, or be
/// joined on its own?
#[inline]
fn shares(profile: Profile, key: u64) -> bool {
    key != 0 && profile.sharing() != Sharing::Singular
}

/// A direct departure: the request at `index`, which its caller has claimed and reset and not
/// yet published, takes its slot as a lease's fast path does, [`take`], and departs at once
/// with no trip, no pass and no wake. Its caller leads it, or its `runner` performs it. `Ok`
/// is the slot. `Err` sends the request to the scheduler, with nothing changed.
///
/// What [`take`] asks, and for work that may share a trip three things more:
///
/// - no trip is open for its key, which its claim of the key's [slot](crate::flights) says in
///   one compare-and-swap. A request that could join a trip must, and the scheduler seats it;
/// - it does not batch. A batch forms before its trip departs, among requests the scheduler
///   seats together, and a trip that departs the moment its leader asks would never have one;
/// - the policy lets a rider of any urgency join a trip in flight, so whoever asks for the
///   same while this flies still rides it.
///
/// So it passes what a lease may pass: a request pushed and not yet popped, for at most the
/// scheduler's next pass. One pushed for its own key then finds this departure and rides it:
/// what it would have found had the scheduler's pass come between the two.
///
/// Only once a driver has handed the pool its clock; see [`Pool::hand_clock`]. A scheduler
/// passed by hand decides everything itself, pass by pass, by whatever clock it is given.
///
/// The request is seated as it stands, the leader of trip zero: no trip. The scheduler gives
/// it one, [adopts](crate::scheduler) it, only if a request comes for a key in its key's slot,
/// and the slot's word says which of them ends it; see [`end_direct`]. A departure a rider may
/// join notes when it went, for the policy's ride window: the one clock read here, by the
/// clock the driver handed over.
#[inline]
pub(crate) fn depart_direct<P, A>(
    shared: &Shared<P, A>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    runner: bool,
) -> Result<u16, ()> {
    match shared.clock.get() {
        Some(&clock) => depart_by(shared, index, profile, key, weight, runner, clock),
        None => Err(()),
    }
}

/// What [`depart_direct`] does once it has the driver's clock. Out of line: [`take`] is a
/// lease's fast path first, and is inlined there.
#[inline(never)]
fn depart_by<P, A>(
    shared: &Shared<P, A>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    runner: bool,
    clock: fn() -> Instant,
) -> Result<u16, ()> {
    let shares = shares(profile, key);
    if shares && (profile.sharing().needs().batch() || !shared.terms.rides()) {
        return Err(());
    }
    // A runner's work looks before it takes: one load of the ledger, and no take that would be
    // undone. With every slot busy a submission's add and undo cost it far more than the two
    // instructions, measured at 40 to 50 ns in 650 with four slots for sixteen tasks, and the
    // look takes most of that back for a few nanoseconds where there is room. A caller that
    // leads its own work does not look: its undone take costs it under 10 ns, less than the
    // look costs it with room, where the load and the add are two visits to a contended line.
    if runner {
        let urgency = profile.urgency();
        let limit = shared.terms.limit(urgency);
        if !shared.ledger.load().admits_lease(urgency, limit) {
            return Err(());
        }
    }
    // An undo that owes a ring is rung for by the push that follows.
    let slot = take(shared, profile, weight).map_err(drop)?;
    let node = shared.requests.get(index);
    node.word()
        .reset(Request::new(profile).seated(Role::Leader, 0));
    if shares {
        shared.departed[usize::from(index)]
            .store(shared.nanos(clock()), core::sync::atomic::Ordering::Relaxed);
    }
    node.lease().reset_direct(slot, index, runner);
    // The claim publishes it, so it comes last: the scheduler adopts what it finds there.
    if shares && !shared.flights.claim(key, index) {
        undo_direct(shared, index, profile, slot, weight, runner);
        return Err(());
    }
    Ok(slot)
}

/// Take back a direct departure nobody has seen: the request waits again, as its caller reset
/// it, and its slot goes back. The push that follows rings for it.
#[inline]
fn undo_direct<P, A>(
    shared: &Shared<P, A>,
    index: u16,
    profile: Profile,
    slot: u16,
    weight: u16,
    runner: bool,
) {
    let node = shared.requests.get(index);
    node.lease().reset(!runner);
    node.word().reset(Request::new(profile));
    shared.slots.release(slot);
    shared.ledger.release(weight);
}

/// A direct departure is over: finished or completed, or `lost` by a caller that led it and
/// went away. By whoever ran it: its `runner`, or its caller.
///
/// Its key's slot says who ends it; see [`flights`](crate::flights). If a hold of the
/// scheduler's saw it there, the scheduler adopted it, and something joined it or may have:
/// the scheduler ends it, on a word pushed here, as it retires any trip. Otherwise nobody
/// else is aboard and nobody can come: the slot's word goes back to zero in the same
/// compare-and-swap that said so, its slot and its count go back here, as a lease gives its
/// slot back, the request is finished, and no pass is made at all. A ring only if the
/// scheduler waits for the slot; see [`wanted`]. Work that shares nothing has no key's slot,
/// and always ends here.
pub(crate) fn end_direct<P, A>(
    shared: &Shared<P, A>,
    departure: &Departure,
    runner: bool,
    lost: bool,
    ringer: Ringer,
) {
    let leader = departure.leader;
    let node = shared.requests.get(leader);
    let Some(adopted) = node.lease().conclude(runner) else {
        return;
    };
    let (key, weight) = (node.key(), node.weight());
    if adopted || (shares(node.word().load().profile(), key) && !shared.flights.end(key, leader)) {
        let mut entry = u32::from(leader) | RETIRED_DIRECT;
        if !runner {
            // Out of the request first, as a lease is; see `Lease`'s drop.
            leave(shared, leader);
            entry |= LED;
        }
        if lost {
            entry |= LOST;
        }
        shared.retire(entry);
        shared.ring_as(ringer);
        return;
    }
    probe!(Direct);
    let prior = hand_back(shared, departure.slot, weight);
    if runner {
        finish(shared, leader);
    } else {
        // The lead's claim is the one left: finished, then out, which frees the index.
        node.readers().finish();
        leave(shared, leader);
    }
    if prior.is_some_and(|prior| owed(shared, prior, weight)) {
        shared.ring_as(ringer);
    }
}

/// Does the scheduler want to hear of a slot given back, and the `weight` given back with it?
/// `prior` is the word the give-back returned, from before it: a release, or the undo of a fast
/// path's add. Only if the scheduler
/// may be waiting on it ([`Ledger::awaited`]), and then only if the slot could serve what it
/// waits for:
///
/// - a raised fence: the scheduler waits on the drain, and on room for work the fence lets past;
/// - a rank the scheduler has marked, whose ordinary take the ledger would admit with this slot
///   and this weight back, under the limit the scheduler takes it under. A take is admitted
///   below its rank's limit whatever it weighs, so this is exact, with no word of what waits.
///
/// Anything else cannot use the slot, and a ring would wake the scheduler for nothing: an
/// interactive lease given back beside deferred work that waits at its share, say. The scheduler
/// marks a rank before it leaves a trip waiting at it, then looks once more, so a give-back that
/// finds no mark landed before that second look, which sees the slot. A give-back may also count
/// another taker's add that is about to be undone, a lessee's or the scheduler's own, and find
/// no room where the undo leaves some: whoever undoes acts on that as a releaser would, a lessee
/// by this same test, and the scheduler by looking at the ledger once more before it sleeps.
///
/// The limits are the ones the scheduler last published. It publishes new ones, then moves the
/// ledger before it takes under them, so a give-back whose word comes after that move reads them;
/// one whose word came before is seen by the take. One load for each rank that waits, and only
/// when something is marked or fenced.
#[inline]
fn wanted(prior: Ledger, weight: u16, terms: &Terms) -> bool {
    prior.awaited() && wanted_under(prior, weight, terms)
}

/// Does a slot that went back to the pool owe the scheduler a ring? `prior` is the word the
/// give-back returned, a release's or an undo's. If the scheduler wants the slot
/// ([`wanted`]); or if a lease waits alone, read after the release: one that wrote itself in
/// as the slot went back, or one this slot could not be handed to. The scheduler adopts it
/// on its next pass, and from then on it waits as anything waits.
///
/// That second read is what [`wait_alone`]'s look pairs with, and it is one load of a line
/// nobody writes while nobody waits alone. Whoever gives a count back and does not come here,
/// or does not push after, strands such a waiter beside a free slot.
#[inline]
fn owed<P, A>(shared: &Shared<P, A>, prior: Ledger, weight: u16) -> bool {
    owed_by(&shared.alone, &shared.terms, prior, weight)
}

/// [`owed`], on the words it reads.
#[inline]
fn owed_by(alone: &Alone, terms: &Terms, prior: Ledger, weight: u16) -> bool {
    wanted(prior, weight, terms) || alone.waiter() != 0
}

/// [`wanted`], once the word says the scheduler may be waiting: the fence, or a marked rank the
/// slot and the weight would let through under the limit `terms` holds for it.
#[inline]
pub(crate) fn wanted_under(prior: Ledger, weight: u16, terms: &Terms) -> bool {
    if prior.fence().raised() {
        return true;
    }
    let (queued, after) = (prior.queued(), prior.released(weight));
    Urgency::ALL.into_iter().any(|urgency| {
        queued & queued_bit(urgency) != 0 && after.admits(urgency, terms.limit(urgency))
    })
}

/// Offer `departure`, a trip whose leader went away, to the member at `node`: if its caller
/// runs its own work and has not gone, the trip is its to lead, by one swap on its lease word.
/// `true` if it has it, and the scheduler wakes it; `false` for a member no caller will run
/// the trip for, and the scheduler offers it to the next.
///
/// A caller that gives up cancels before it swaps `GONE` in ([`give_up`]), so one that goes at
/// this instant is either passed over here, or finds the grant in its swap and reports the trip
/// lost again, or left `GONE` first and the grant's swap finds it: the trip is some one
/// caller's to lead, or nobody's, and never two's.
pub(crate) fn offer(node: &Node, departure: &Departure) -> bool {
    node.lease().leased()
        && !node.word().load().history().cancelled()
        && node.lease().grant(departure)
}

/// The caller of the leased request at `index` gives it up before taking a grant: cancel it, so
/// the scheduler refuses it if it still waits; swap `GONE` into its lease word; then leave, as a
/// ticket does. Returns the departure the scheduler granted meanwhile, if it had: nobody else
/// will run that trip, so it is the caller's to complete, or to report lost.
pub(crate) fn give_up<P, A>(shared: &Shared<P, A>, index: u16) -> Option<Departure> {
    let node = shared.requests.get(index);
    node.word().cancel();
    let granted = node.lease().leave(index);
    leave(shared, index);
    granted
}

/// A slot the caller holds and runs its own work under. Dropping it gives the slot back: as a
/// semaphore permit does, if the fast path took it, or by completing the trip the scheduler
/// granted, which also lowers the fence if it was an exclusive job's. Every drop gives it back,
/// a panic's unwinding included.
///
/// Forgetting it keeps the slot for ever, as forgetting a permit does. Forgetting an exclusive
/// one keeps the fence held for ever, so nothing ordinary is admitted again, as forgetting a
/// `MutexGuard` keeps its mutex locked: nothing can tell a forgotten guard from a long job.
#[must_use = "dropping a lease gives its slot back at once"]
pub struct Lease<'a, P, A> {
    shared: &'a Shared<P, A>,
    slot: u16,
    /// What the fast path took the slot with, to give back with it. A granted trip's weight is
    /// in its trip word.
    weight: u16,
    /// The departure the scheduler granted, led by the caller's own request; `None` if the
    /// fast path took the slot.
    granted: Option<Departure>,
}

impl<'a, P, A> Lease<'a, P, A> {
    fn fast(shared: &'a Shared<P, A>, slot: u16, weight: u16) -> Lease<'a, P, A> {
        Lease {
            shared,
            slot,
            weight,
            granted: None,
        }
    }

    fn granted(shared: &'a Shared<P, A>, departure: Departure) -> Lease<'a, P, A> {
        Lease {
            shared,
            slot: departure.slot,
            weight: 0,
            granted: Some(departure),
        }
    }

    /// The slot held, `1..=slots`: which connection, say, the work goes through. No other
    /// lease or runner holds it until this one drops.
    pub fn slot(&self) -> u16 {
        self.slot
    }

    /// Did the scheduler grant this lease, rather than the fast path take it?
    #[cfg(test)]
    pub(crate) fn queued(&self) -> bool {
        self.granted.is_some()
    }

    #[cfg(test)]
    pub(crate) fn exclusive(&self) -> bool {
        self.granted.is_some_and(|departure| departure.exclusive)
    }

    #[cfg(test)]
    pub(crate) fn passing(&self) -> bool {
        self.granted.is_some_and(|departure| departure.passing)
    }
}

impl<P, A> Drop for Lease<'_, P, A> {
    fn drop(&mut self) {
        let shared = self.shared;
        match self.granted {
            None => give_back(shared, self.slot, self.weight),
            Some(departure) => {
                // Out of the request first: the trip stands until the scheduler retires it, so
                // the index is not freed under the complete, and the finish then finds nobody
                // reading and frees it without waking a caller that has moved on.
                leave(shared, departure.leader);
                complete(shared, &departure, Ringer::RunsOn);
            }
        }
    }
}

impl<P, A> fmt::Debug for Lease<'_, P, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lease")
            .field("slot", &self.slot)
            .field("queued", &self.granted.is_some())
            .finish()
    }
}

/// A [`Lease`] with its borrow of the pool taken off: what it holds, as plain data, for a
/// holder that owns its pool handle and so cannot also borrow it, as the response of a
/// [tower service](crate::tower) does. The slot stays held until the lease is put back
/// together, by [`Lease::from_raw`], and dropped.
#[cfg(feature = "tower")]
pub(crate) struct RawLease {
    slot: u16,
    weight: u16,
    granted: Option<Departure>,
}

#[cfg(feature = "tower")]
impl<'a, P, A> Lease<'a, P, A> {
    /// Take the borrow off. Nothing is given back: whoever has the raw lease owes it.
    pub(crate) fn into_raw(self) -> RawLease {
        let raw = RawLease {
            slot: self.slot,
            weight: self.weight,
            granted: self.granted,
        };
        core::mem::forget(self);
        raw
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Lease::into_raw) on a lease of `pool`, and is put back
    /// together once: a lease made twice gives its slot back twice, and one of another pool
    /// gives back a slot nobody took.
    pub(crate) unsafe fn from_raw(pool: &'a Pool<P, A>, raw: RawLease) -> Lease<'a, P, A> {
        Lease {
            shared: pool.shared(),
            slot: raw.slot,
            weight: raw.weight,
            granted: raw.granted,
        }
    }
}

/// A [`Leasing`] with its borrow of the pool taken off, as a [`RawLease`] is a lease's.
#[cfg(feature = "tower")]
pub(crate) struct RawLeasing {
    ready: Option<RawLease>,
    index: u16,
}

#[cfg(feature = "tower")]
impl<'a, P, A> Leasing<'a, P, A> {
    /// Take the borrow off. Nothing is given up: the request keeps its place, and whoever has
    /// the raw leasing owes its poll or its drop.
    pub(crate) fn into_raw(mut self) -> RawLeasing {
        let raw = RawLeasing {
            ready: self.ready.take().map(Lease::into_raw),
            index: self.index,
        };
        core::mem::forget(self);
        raw
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Leasing::into_raw) on a leasing of `pool`, and is put back
    /// together once: the request it names has one poller, and is given up once.
    pub(crate) unsafe fn from_raw(pool: &'a Pool<P, A>, raw: RawLeasing) -> Leasing<'a, P, A> {
        Leasing {
            pool,
            // SAFETY: a raw lease inside a raw leasing came from that leasing's own, of `pool`.
            ready: raw
                .ready
                .map(|lease| unsafe { Lease::from_raw(pool, lease) }),
            index: raw.index,
        }
    }
}

/// A lease on its way: ready at once if the fast path took a slot, otherwise a request the
/// scheduler will grant a departure or refuse. Poll it, or await it, for `Some(lease)`, or
/// `None` if the scheduler refused the request (a cancelled one, one the policy will not take,
/// opportunistic work with no room).
///
/// Dropping it gives up: a slot the fast path took goes back, a request still waiting is
/// cancelled, and a departure granted meanwhile is completed, by whichever of the caller and
/// the scheduler comes second.
///
/// Forgetting one that waits is forgetting the [`Lease`] it would have become: the scheduler
/// grants it in turn, and nobody gives the grant back. For an exclusive one that holds the fence
/// for ever.
///
/// It spends nothing of tokio's cooperative budget: a task that takes leases in a loop with no
/// other await never yields. On a current-thread runtime that starves every other task, the
/// scheduler's among them; give such a loop an await that yields, or wrap the lease in
/// something that spends the budget, as `tokio::sync::Semaphore::acquire` does.
#[must_use = "a lease does nothing unless polled; dropping it gives up"]
pub struct Leasing<'a, P, A> {
    pool: &'a Pool<P, A>,
    /// What the fast path took, until it is polled out.
    ready: Option<Lease<'a, P, A>>,
    /// The request that waits, with the scheduler or alone, or zero.
    index: u16,
}

impl<'a, P, A> Leasing<'a, P, A> {
    pub(crate) fn ready(pool: &'a Pool<P, A>, slot: u16, weight: u16) -> Leasing<'a, P, A> {
        Leasing {
            pool,
            ready: Some(Lease::fast(pool.shared(), slot, weight)),
            index: 0,
        }
    }

    pub(crate) fn queued(pool: &'a Pool<P, A>, index: u16) -> Leasing<'a, P, A> {
        Leasing {
            pool,
            ready: None,
            index,
        }
    }

    /// The request that waits, or zero if the fast path took a slot.
    #[cfg(test)]
    pub(crate) fn index(&self) -> u16 {
        self.index
    }

    /// Register the waker, then read the grant, then the state, in that order, so a grant or
    /// a refusal between them is not missed: the scheduler writes the grant before it wakes,
    /// and refuses before it wakes.
    ///
    /// ## Panics
    ///
    /// Panics if polled again after it resolved.
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<Lease<'a, P, A>>> {
        if let Some(lease) = self.ready.take() {
            return Poll::Ready(Some(lease));
        }
        let index = self.index;
        assert!(index != 0, "polled after it resolved");
        let shared = self.pool.shared();
        let node = shared.requests.get(index);
        // SAFETY: the one poller of this index: the `Leasing` that claimed it, by `&mut self`.
        unsafe { node.register(cx.waker()) };
        match node.lease().taken(index) {
            Some(Granted::Trip(departure)) => {
                self.index = 0;
                return Poll::Ready(Some(Lease::granted(shared, departure)));
            }
            Some(Granted::Slot(slot)) => {
                // Handed on by whoever gave it back, or over by the scheduler. No trip
                // stands and the scheduler never seated the request, so it is over here and
                // now, and the lease is as one the fast path took: its slot goes back, or
                // on, when it drops.
                self.index = 0;
                let weight = node.weight();
                node.readers().finish();
                leave(shared, index);
                return Poll::Ready(Some(Lease::fast(shared, slot, weight)));
            }
            None => {}
        }
        match node.state() {
            State::Waiting | State::Seated => Poll::Pending,
            state => {
                // Refused. A leased request is done only after its grant is completed, which
                // only its caller does while it is here.
                debug_assert_eq!(state, State::Refused, "done without a grant");
                self.index = 0;
                leave(shared, index);
                Poll::Ready(None)
            }
        }
    }
}

impl<'a, P, A> Future for Leasing<'a, P, A> {
    type Output = Option<Lease<'a, P, A>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Lease<'a, P, A>>> {
        Leasing::poll(self.get_mut(), cx)
    }
}

impl<P, A> Drop for Leasing<'_, P, A> {
    /// A slot still held in `ready` goes back with it. A request that waits alone, with
    /// nobody come for it, is taken back out and is over. Any other is given up as `give_up`
    /// says, and what was granted already is given back here, since nobody else will: a trip
    /// is completed, and a slot handed on goes back, or on again.
    fn drop(&mut self) {
        let index = self.index;
        if index == 0 {
            return;
        }
        let shared = self.pool.shared();
        let node = shared.requests.get(index);
        // The request's own fields, read while the index is this claim's: they make the
        // word it wrote, if it wrote itself in.
        let weight = node.weight();
        let urgency = node.word().load().profile().urgency();
        if shared
            .alone
            .claim(Alone::word(index, urgency, weight, node.serial()))
        {
            // Nobody ever saw it: finished, then out, which frees the index.
            node.readers().finish();
            leave(shared, index);
            return;
        }
        node.word().cancel();
        match node.lease().leave_as(index) {
            Some(Granted::Trip(departure)) => {
                leave(shared, index);
                complete(shared, &departure, Ringer::RunsOn);
            }
            Some(Granted::Slot(slot)) => {
                // No scheduler will finish a request it never seated.
                node.readers().finish();
                leave(shared, index);
                give_back(shared, slot, weight);
            }
            None => leave(shared, index),
        }
    }
}

impl<P, A> fmt::Debug for Leasing<'_, P, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Leasing")
            .field("ready", &self.ready)
            .field("index", &self.index)
            .finish()
    }
}

/// A `Leasing` and a `Lease` cross threads as a ticket does: they hold a shared pool, and what
/// they touch is atomic.
const _: () = {
    const fn crosses<T: Send + Sync>() {}
    crosses::<Lease<'static, core::cell::Cell<u8>, u64>>();
    crosses::<Leasing<'static, core::cell::Cell<u8>, u64>>();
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

    fn departure() -> Departure {
        Departure {
            trip: 3,
            slot: 2,
            leader: 5,
            last: 5,
            exclusive: false,
            passing: true,
        }
    }

    /// A direct departure the scheduler adopted is ended by its caller, and by a second end
    /// from the same side, while the scheduler reads what it stands on: one end takes, and the
    /// slot is in the word whichever comes first.
    #[test]
    fn loom_a_direct_departure_ends_once_and_keeps_its_slot() {
        loom::model(|| {
            let word = Arc::new(AtomicLease::new());
            word.reset_direct(2, 5, false);
            let scheduler = {
                let word = Arc::clone(&word);
                thread::spawn(move || word.standing())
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
            assert_eq!(word.standing(), (2, false));
        });
    }

    /// The scheduler adopts a direct departure of work that shares nothing, for a ride, while
    /// its runner ends it: the end finds it adopted exactly when the adoption took. Never a
    /// departure both ended alone and ridden, never one neither of them ends.
    #[test]
    fn loom_a_ridden_departure_is_adopted_or_ended_alone_never_both() {
        loom::model(|| {
            let word = Arc::new(AtomicLease::new());
            word.reset_direct(2, 5, true);
            let scheduler = {
                let word = Arc::clone(&word);
                thread::spawn(move || word.adopt())
            };
            let ended = word.conclude(true);
            let adopted = scheduler.join().unwrap();
            assert_eq!(ended, Some(adopted), "ended {ended:?}, adopted {adopted}");
            assert!(!word.adopt(), "over: nothing to adopt");
            assert_eq!(word.standing(), (2, true));
        });
    }

    /// The scheduler grants while the caller gives up: exactly one of them completes the
    /// departure, and the one that does has all of it.
    #[test]
    fn loom_a_grant_and_a_leave_complete_once() {
        loom::model(|| {
            let word = Arc::new(AtomicLease::new());
            word.reset(true);
            let completed = Arc::new(AtomicUsize::new(0));
            let scheduler = {
                let (word, completed) = (Arc::clone(&word), Arc::clone(&completed));
                thread::spawn(move || {
                    if !word.grant(&departure()) {
                        completed.fetch_add(1, Ordering::AcqRel);
                    }
                })
            };
            if let Some(granted) = word.leave(5) {
                assert_eq!(granted, departure(), "the whole departure");
                completed.fetch_add(1, Ordering::AcqRel);
            }
            scheduler.join().unwrap();
            assert_eq!(completed.load(Ordering::Acquire), 1);
        });
    }

    /// A trip's leader went away, and the scheduler offers the trip to the two members still
    /// aboard, in order, while the first gives up, as a caller dropping its request does:
    /// cancel, then leave. If the first found the grant in its leave, the trip is lost again,
    /// and the scheduler offers it once more. Then exactly one thing has become of the trip:
    /// the second member leads it, and holds the whole departure, and the first never runs it.
    ///
    /// A grant swapped in over a caller's `GONE` stays in its word. Nobody reads it: the
    /// caller's one look at the word after it cancels is the swap of its leave, which came
    /// before, and the scheduler was told by its own swap that the caller had gone.
    #[test]
    fn loom_a_lost_trip_is_led_by_one_member_that_stays() {
        use crate::{
            node::Submission,
            profile::Profile,
        };

        /// The scheduler's walk over the members: the one that took the offer, if any did.
        fn offered(members: &[Node; 2]) -> Option<usize> {
            members.iter().position(|node| offer(node, &departure()))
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
                    members[0].lease().leave(5)
                })
            };
            let took = offered(&members);
            let found = first.join().unwrap();
            let leads = match (took, found) {
                // The first was offered the trip and found it as it left: lost again, and its
                // to report. It is cancelled now, so the next offer passes it over.
                (Some(0), Some(granted)) => {
                    assert_eq!(granted, departure(), "the whole departure");
                    offered(&members)
                }
                // Gone first, or passed over as cancelled: the first offer went on to the
                // second.
                (took, None) => took,
                (took, Some(_)) => panic!("a grant found by a member offered nothing: {took:?}"),
            };
            assert_eq!(leads, Some(1), "the member that stayed leads");
            assert_eq!(members[1].lease().granted(5), Some(departure()));
            assert!(
                !offer(&members[0], &departure()),
                "and the one that went is never offered it again"
            );
        });
    }

    /// The same, with nobody else aboard: the member that gives up either leaves before the
    /// offer, which then finds nobody and the scheduler ends the trip, or finds the grant and
    /// reports the trip lost, and the offer after that finds nobody. Ended once either way.
    #[test]
    fn loom_a_lost_trip_nobody_stays_for_is_ended_once() {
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
                    node.lease().leave(5).is_some()
                })
            };
            let took = offer(&node, &departure());
            let lost_again = caller.join().unwrap();
            assert_eq!(
                took, lost_again,
                "a grant taken is a grant found, and reported"
            );
            // The scheduler ends the trip when an offer finds nobody: the first, or the one
            // the report asks for.
            assert!(!offer(&node, &departure()), "cancelled: passed over");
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

        use crate::waker::AtomicWaker;

        struct Flag(AtomicBool);

        impl Wake for Flag {
            fn wake(self: std::sync::Arc<Self>) {
                self.0.store(true, std::sync::atomic::Ordering::Release);
            }
        }

        loom::model(|| {
            let word = Arc::new(AtomicLease::new());
            word.reset(true);
            let waker = Arc::new(AtomicWaker::new());
            let scheduler = {
                let (word, waker) = (Arc::clone(&word), Arc::clone(&waker));
                thread::spawn(move || {
                    assert!(word.grant(&departure()));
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

    const I: Urgency = Urgency::Interactive;

    /// The words a waiter of one, a give-back and the scheduler move between them, for a pool
    /// of one slot that is held, and one request that wants a lease.
    struct Words {
        ledger: AtomicLedger,
        alone: Alone,
        bell: crate::queue::AtomicBell,
        terms: Terms,
        /// The waiter's lease word.
        lease: AtomicLease,
        /// How often the waiter's request was finished.
        finished: AtomicUsize,
    }

    /// The waiter's request, by its word in the place it waits alone in: request five,
    /// weighing one, interactive, on the ninth claim of its index.
    const WAITER: u64 = 5 | 1 << 16 | 2 << 32 | 9 << 48;

    /// What a give-back did with the slot.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Gave {
        /// Handed it on to the waiter, who was there to have it.
        On,
        /// Gave it back to the pool, and rang if it owed a ring: `woke` if that ring found
        /// the scheduler parked.
        Back { woke: bool },
    }

    /// How a lease came out.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Leased {
        /// It took a slot itself: the fast path, or room that came as it wrote itself in.
        Took,
        /// It waits in the place for a waiter of one, or was claimed from it.
        Alone,
        /// It was pushed for the scheduler, and its push rang: `woke` as above.
        Queued { woke: bool },
    }

    impl Words {
        fn new() -> Arc<Words> {
            assert_eq!(WAITER, Alone::word(5, I, 1, 9));
            let lease = AtomicLease::new();
            lease.reset(true);
            lease.want_slot();
            Arc::new(Words {
                ledger: AtomicLedger::new(Ledger::new(1).taken(1)),
                alone: Alone::new(),
                bell: crate::queue::AtomicBell::new(),
                terms: Terms::new([Limit::slots(1); 4], |_| true),
                lease,
                finished: AtomicUsize::new(0),
            })
        }

        /// As `give_back` does: on to the waiter if it may, and otherwise back to the pool,
        /// with a ring if one is owed.
        fn give_back(&self) -> Gave {
            let waiter = self.alone.waiter();
            if waiter != 0 && claim_for(&self.alone, &self.ledger, &self.terms, 1, waiter) {
                if self.lease.hand(1) {
                    return Gave::On;
                }
                // It gave up as it was claimed: finished here, and the slot goes back.
                self.finished.fetch_add(1, Ordering::AcqRel);
            }
            let prior = self.ledger.release(1);
            Gave::Back {
                woke: owed_by(&self.alone, &self.terms, prior, 1) && self.bell.ring(),
            }
        }

        /// As `lease` does for a request that may wait alone: the fast path, and with no room
        /// the place for a waiter of one, or a push, which rings.
        fn lease(&self) -> Leased {
            let limit = self.terms.limit(I);
            let Err(undone) = self.ledger.lease(I, 1, limit) else {
                return Leased::Took;
            };
            if owed_by(&self.alone, &self.terms, undone, 1) || self.ledger.load().awaited() {
                return Leased::Queued {
                    woke: self.bell.ring(),
                };
            }
            match settle(&self.alone, &self.ledger, &self.terms, WAITER) {
                Settled::Alone => Leased::Alone,
                Settled::Room if self.ledger.lease(I, 1, limit).is_ok() => Leased::Took,
                Settled::Room | Settled::Queue => Leased::Queued {
                    woke: self.bell.ring(),
                },
            }
        }

        /// Does the waiter hold the slot: taken by itself, handed on, or granted?
        fn has(&self, leased: Leased) -> bool {
            leased == Leased::Took || self.lease.taken(5).is_some()
        }
    }

    /// A slot is given back as a lease that found no room writes itself in to wait alone. The
    /// slot is handed on to it; or the release came first and is in the word its look
    /// returns, and it takes the slot itself; or it came after, finds the waiter, and rings.
    /// Never a waiter alone beside a free slot with nobody told, which a look by a load would
    /// leave, and never the slot twice.
    #[test]
    fn loom_a_slot_given_back_as_a_lease_writes_itself_in_is_never_stranded() {
        loom::model(|| {
            let words = Words::new();
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || words.give_back())
            };
            let leased = words.lease();
            let gave = holder.join().unwrap();
            let busy = words.ledger.load().busy();
            match (gave, leased) {
                (Gave::On, Leased::Alone) => {
                    assert_eq!(words.lease.taken(5), Some(Granted::Slot(1)));
                    assert_eq!(busy, 1, "handed on with its count");
                    assert_eq!(words.alone.waiter(), 0);
                }
                (Gave::On, leased) => panic!("handed on to a lease that {leased:?}"),
                (Gave::Back { .. }, Leased::Took) => {
                    assert_eq!(busy, 1);
                    assert_eq!(words.alone.waiter(), 0, "taken back out");
                }
                (Gave::Back { .. }, Leased::Queued { .. }) => {
                    assert_eq!(busy, 0);
                    assert_eq!(words.alone.waiter(), 0, "taken back out, or never in");
                    assert!(words.bell.is_rung(), "its push rang");
                }
                (Gave::Back { .. }, Leased::Alone) => {
                    assert_eq!(busy, 0);
                    assert_eq!(words.alone.waiter(), WAITER);
                    assert!(
                        words.bell.is_rung(),
                        "it waits alone beside a free slot, and nobody told the scheduler"
                    );
                }
            }
        });
    }

    /// The same, with the scheduler passing at once: it adopts the waiter if it finds one,
    /// grants it the slot if the slot is back, and otherwise marks its rank, looks once more
    /// and parks. Whoever claims the waiter sees it through: it is handed the slot, or takes
    /// it, or is granted it; or the scheduler holds it and a release rings for it; or the
    /// scheduler is told of it and does not sleep. Never asleep beside a waiter and a free slot.
    #[test]
    fn loom_a_waiter_of_one_a_give_back_and_a_pass_strand_nobody() {
        loom::model(|| {
            let words = Words::new();
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || words.give_back())
            };
            let scheduler = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    let limit = Limit::slots(1);
                    words.bell.looking();
                    let waiter = words.alone.waiter();
                    if waiter == 0 || !words.alone.claim(waiter) {
                        return (false, words.bell.park());
                    }
                    let mut took = words.ledger.take(I, 1, limit).is_ok();
                    if !took {
                        words.ledger.queue(queued_bit(I));
                        took = words.ledger.take(I, 1, limit).is_ok();
                        if !took && words.ledger.load().admits(I, limit) {
                            words.bell.ring();
                        }
                    }
                    if took {
                        assert!(words.lease.grant(&departure()), "its caller is there");
                    }
                    (true, !took && words.bell.park())
                })
            };
            let leased = words.lease();
            let gave = holder.join().unwrap();
            let (adopted, parked) = scheduler.join().unwrap();
            let busy = words.ledger.load().busy();
            let woke = matches!(gave, Gave::Back { woke: true })
                || matches!(leased, Leased::Queued { woke: true });
            if words.has(leased) {
                assert_eq!(busy, 1, "the one slot, once");
                assert_eq!(words.alone.waiter(), 0);
            } else {
                assert_eq!(busy, 0);
                assert_ne!(gave, Gave::On);
                // A push is the ring's to deliver. A waiter alone, or one the scheduler
                // adopted and could find no slot for, must not be slept beside.
                if !matches!(leased, Leased::Queued { .. }) {
                    assert!(
                        !parked || woke,
                        "the scheduler sleeps beside a free slot and a waiter: adopted \
                         {adopted}, {gave:?}"
                    );
                }
            }
        });
    }

    /// A lease that waits alone gives up as a slot is given back. Its request is finished
    /// once: by its own caller, if it took itself back out or found the slot handed to it,
    /// and by the give-back, if that claimed it and found it gone. And the slot ends in the
    /// pool, whoever had it last.
    #[test]
    fn loom_a_waiter_of_one_that_gives_up_is_finished_once_and_keeps_no_slot() {
        loom::model(|| {
            let words = Words::new();
            assert!(words.alone.publish(WAITER));
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || words.give_back())
            };
            // As a `Leasing` dropped does.
            if words.alone.claim(WAITER) {
                words.finished.fetch_add(1, Ordering::AcqRel);
            } else if let Some(granted) = words.lease.leave_as(5) {
                assert_eq!(granted, Granted::Slot(1));
                words.finished.fetch_add(1, Ordering::AcqRel);
                // Its own give-back, with nobody waiting alone now.
                words.ledger.release(1);
            }
            let gave = holder.join().unwrap();
            assert_eq!(words.finished.load(Ordering::Acquire), 1, "{gave:?}");
            assert_eq!(words.ledger.load().busy(), 0, "{gave:?}");
            assert_eq!(words.alone.waiter(), 0);
        });
    }

    /// A caller that finds no room, and no room in the request table to queue with, gives
    /// its count back and goes. That count, held for a moment, may be what a waiter writing
    /// itself in looked at and took for no room, after the slot's holder had given it back
    /// and looked for a waiter in vain. So the undo is a give-back too, and looks: the waiter
    /// is told of, or one of the two has the slot.
    #[test]
    fn loom_an_undo_with_nowhere_to_queue_rings_for_a_waiter_alone() {
        loom::model(|| {
            let words = Words::new();
            let holder = {
                let words = Arc::clone(&words);
                thread::spawn(move || words.give_back())
            };
            let turned_away = {
                let words = Arc::clone(&words);
                thread::spawn(move || {
                    let Err(undone) = words.ledger.lease(I, 1, words.terms.limit(I)) else {
                        return true;
                    };
                    // `Full`: no push, so the ring the undo owes is rung here.
                    if owed_by(&words.alone, &words.terms, undone, 1) {
                        words.bell.ring();
                    }
                    false
                })
            };
            let leased = words.lease();
            let gave = holder.join().unwrap();
            let other = turned_away.join().unwrap();
            let busy = words.ledger.load().busy();
            assert_eq!(
                busy,
                u16::from(other) + u16::from(words.has(leased)),
                "{gave:?}, {leased:?}"
            );
            assert!(busy <= 1, "the one slot, once");
            if leased == Leased::Alone && busy == 0 {
                assert!(
                    words.bell.is_rung(),
                    "it waits alone beside a free slot, and nobody told the scheduler: {gave:?}"
                );
            }
        });
    }

    /// Two requests pushed, in the order their pushes took a place: a ring, as far as the
    /// order of a waiter of one asks. A place taken and not yet written stops the pop, as
    /// a ring's does.
    struct Pushed {
        places: [AtomicUsize; 2],
        taken: AtomicUsize,
    }

    /// The request pushed beside the waiter: before it came, or once it was in.
    const OTHER: usize = 1;
    /// The waiter, however it reaches the scheduler: pushed, or adopted.
    const LEASE: usize = 2;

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

    /// The scheduler's side of the order: its passes, and what waits with it, in the order it
    /// would be given slots.
    struct Seats {
        popped: usize,
        order: Vec<usize>,
    }

    impl Seats {
        fn new() -> Seats {
            Seats {
                popped: 0,
                order: Vec::new(),
            }
        }

        /// As a driver passes, and once more if something rang meanwhile. A pass looks, seats
        /// what the ring holds, and then takes whoever waits alone, ahead of the rest, as
        /// `Scheduler::admit` does. Nothing here is ever given a slot, so what is seated
        /// waits, and its rank is marked before the scheduler sleeps.
        fn pass(&mut self, words: &Words, ring: &Pushed) {
            for _ in 0..2 {
                words.bell.looking();
                while let Some(request) = ring.pop(&mut self.popped) {
                    self.order.push(request);
                }
                if adopt(&words.alone).is_some() {
                    self.order.insert(0, LEASE);
                }
                if !self.order.is_empty() {
                    words.ledger.queue(queued_bit(I));
                }
                if words.bell.park() {
                    return;
                }
            }
        }

        fn seated(&self, request: usize) -> Option<usize> {
            self.order.iter().position(|&seated| seated == request)
        }
    }

    impl Words {
        /// As `wait_alone` does for a lease that found no room: into the place for a waiter
        /// of one if no rank is marked and the scheduler sleeps with nothing rung, and
        /// otherwise a push, which rings.
        fn wait(&self, ring: &Pushed) -> Settled {
            let settled = if !self.ledger.load().awaited() && self.bell.is_asleep() {
                settle(&self.alone, &self.ledger, &self.terms, WAITER)
            } else {
                Settled::Queue
            };
            if settled != Settled::Alone {
                ring.push(LEASE);
                self.bell.ring();
            }
            settled
        }
    }

    /// A request is pushed and rung for, and then a lease comes that finds no room, while
    /// the scheduler passes. The lease is never put ahead of the request: the scheduler puts
    /// a waiter of one at the front, and the lease can be one only once the scheduler
    /// sleeps again, by when the request is seated and its rank marked, which sends the
    /// lease to the ring behind it. With the scheduler asleep at first, and awake.
    #[test]
    fn loom_what_was_pushed_before_a_lease_came_is_seated_ahead_of_it() {
        for asleep in [false, true] {
            loom::model(move || {
                let words = Words::new();
                let ring = Pushed::new();
                if asleep {
                    assert!(words.bell.park());
                }
                ring.push(OTHER);
                words.bell.ring();
                let lease = {
                    let (words, ring) = (Arc::clone(&words), Arc::clone(&ring));
                    thread::spawn(move || words.wait(&ring))
                };
                let mut seats = Seats::new();
                seats.pass(&words, &ring);
                let settled = lease.join().unwrap();
                // The pass its push rang for, if it was pushed.
                seats.pass(&words, &ring);
                let other = seats.seated(OTHER).expect("pushed before any pass looked");
                match seats.seated(LEASE) {
                    Some(lease) => assert!(
                        other < lease,
                        "seated ahead of what was pushed before it came: {settled:?}"
                    ),
                    None => assert_eq!(settled, Settled::Alone, "pushed, and never popped"),
                }
            });
        }
    }

    /// A lease comes while the scheduler sleeps, and once its call is over a request is
    /// pushed; and the scheduler passes at a moment of its own, as a deadline would make
    /// it. The request is never ahead of the lease: the pass that pops it takes the waiter
    /// too, once its ring is empty, and puts the waiter in front.
    #[test]
    fn loom_what_is_pushed_once_a_lease_waits_alone_is_seated_behind_it() {
        loom::model(|| {
            let words = Words::new();
            let ring = Pushed::new();
            assert!(words.bell.park());
            let came = Arc::new(loom::sync::atomic::AtomicBool::new(false));
            let lease = {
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
                    // Only once the lease's call is over: otherwise the two came together,
                    // and either order is theirs.
                    let after = came.load(Ordering::Acquire);
                    if after {
                        ring.push(OTHER);
                        words.bell.ring();
                    }
                    after
                })
            };
            let mut seats = Seats::new();
            seats.pass(&words, &ring);
            let settled = lease.join().unwrap();
            let after = later.join().unwrap();
            // The pass the push rang for.
            seats.pass(&words, &ring);
            if let Some(other) = seats.seated(OTHER) {
                assert!(after);
                let lease = seats.seated(LEASE);
                assert!(
                    lease.is_some_and(|lease| lease < other),
                    "what came after the lease is seated ahead of it: {settled:?}, {:?}",
                    seats.order
                );
            }
        });
    }
}
