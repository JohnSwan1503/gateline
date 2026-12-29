//! The grant word: what a request's caller waits on, and what whoever resolves it swaps in.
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

use core::task::Waker;

use crate::{
    scheduler::Dispatch,
    sync::{
        AtomicU64,
        Ordering,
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
pub(super) const BARE: u64 = 3;
/// A grant is in the word.
const GRANTED: u64 = 0b100;
const EXCLUSIVE: u64 = 0b1000;
const BYPASS: u64 = 0b1_0000;
/// The grant is of a dispatch the request's own caller formed, with no group; see
/// [`dispatch_direct`].
///
/// [`dispatch_direct`]: super::direct::dispatch_direct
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
///
/// [`hand_slot`]: super::give_back::hand_slot
pub(super) const HANDED: u64 = 0b10_0000_0000;
/// The request leads the flight in its key's [slot](crate::flights): beside [`WANTED`] while
/// it waits for a slot of the pool, and beside [`DIRECT`] once it has one. Whoever ends such
/// a dispatch ends the flight, and finishes whoever joined it.
const FLIGHT: u64 = 0b100_0000_0000;
/// Beside [`BARE`]: the caller's waker is in the request's slot, for whoever resolves the acquire
/// to take. It stays beside the resolution.
pub(super) const ARMED: u64 = 0b1000_0000_0000;
/// Beside a resolution: whoever made it is at the request still, and has yet to take the waker.
pub(super) const TAKING: u64 = 0b1_0000_0000_0000;
/// The acquire will have no slot: the scheduler rejected it.
pub(super) const REFUSED: u64 = 0b10_0000_0000_0000;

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
pub(super) fn granted_as(word: u64, leader: u16) -> Option<Granted> {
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
pub(super) fn decode(word: u64, leader: u16) -> Option<Dispatch> {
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
    pub(super) unsafe fn wait(&self, slot: &UniqueWaker, word: u64, waker: &Waker) -> Option<u64> {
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
    pub(super) fn load(&self) -> u64 {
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
