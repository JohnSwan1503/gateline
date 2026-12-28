//! A waker slot with no lock, which keeps its waker. The one poller registers, a finisher
//! wakes, and a wake that crosses a registration is never lost: whoever finds the other's bit set
//! does the other's job. The finisher wakes the waker in place, by reference, and leaves it
//! registered, so a poller that polls again with a waker of the same task registers nothing: one
//! read of the slot and one comparison, no atomic. Whoever is done with the slot for good takes
//! the waker out; the pool does as it frees a request index.
//!
//! Finishers may overlap, and none waits for another: a wake that finds one still at the slot
//! leaves word for it, a third bit, and goes, and the one at the slot wakes again before it
//! lets go; see [`UniqueWaker`]. The tokio driver's slot is the other kind, a `SharedWaker`,
//! the protocol `futures` uses: every producer whose notification finds the scheduler parked wakes
//! it, and the host that stops it, and each wake takes the waker out and wakes it after
//! letting go of the slot, so the slot is held for two instructions and a wake with nobody
//! registered wakes nobody.

#[cfg(all(test, loom))]
mod loom_tests;
#[cfg(all(test, not(loom)))]
mod tests;

use core::task::Waker;

use crate::{
    bitfield::{
        bitfield,
        or_closed,
    },
    sync::{
        AtomicU8,
        Ordering,
        UnsafeCell,
    },
};

/// Who is at the slot. Two bits: registering, the poller is writing its waker; waking, the
/// finisher is taking it. Every combination is a state, so the field is closed under OR, and
/// `Crossed` is the one that matters: a wake arrived while a registration was under way, so
/// the registrar, who holds the slot, wakes the waker itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum WakerState {
    /// Nobody. The slot may hold a waker.
    Idle = 0b00,
    /// The poller is writing its waker.
    Registering = 0b01,
    /// The finisher is taking the waker.
    Waking = 0b10,
    /// Both at once: the finisher left the slot to the registrar, who will wake.
    Crossed = 0b11,
}

bitfield!(WakerState {
    Idle,
    Registering,
    Waking,
    Crossed
});

impl WakerState {
    /// The state in the low two bits of `bits`. Every two-bit value is one.
    #[inline(always)]
    pub const fn from_bits(bits: u8) -> WakerState {
        match bits & 0b11 {
            0b00 => WakerState::Idle,
            0b01 => WakerState::Registering,
            0b10 => WakerState::Waking,
            _ => WakerState::Crossed,
        }
    }
}

// Recording is OR: the field is closed under it.
or_closed!(WakerState);

/// Word left for the finisher at the slot: wake again. A third bit, beside the field's two and
/// never without `Waking`. A wake that finds another finisher holding the slot sets it, by a
/// compare-and-swap from `Waking` alone, which lands only while the slot is still held; and
/// whoever holds the slot clears it as it lets go, in the same instruction: a wake, which
/// then wakes again, or a take, which has nobody to wake. So nothing but a holder ever reads
/// it, and [`WakerState::from_bits`] reads a slot with word left as `Waking`, which is what
/// it is to everyone else.
const AGAIN: u8 = 0b100;

/// One poller, and finishers that may overlap. [`wake`] is one `fetch_or` and one swap around a
/// `wake_by_ref` of the waker in the slot, which stays there. [`register`] reads the slot, and if
/// the waker in it wakes the same task, as `Waker::will_wake` says, it is done: no atomic at all.
/// Otherwise it clones the new waker, takes the slot with one compare-and-swap in and one out, and
/// drops the old waker once it is out. Neither loops. The protocol for a registration that writes
/// is the one `futures` uses: whichever side finds the other's bit already set leaves the slot to
/// the other and makes sure the wake still happens.
///
/// The read needs no atomic because only the poller writes the slot, under `Registering`, and
/// whoever [`take`]s the waker for good, under `Waking`, once no poller is left; the finisher
/// only reads it, under `Waking`, and two reads do not race. Nothing in the state byte orders
/// that read after the last write, though, so whoever hands the slot from one poller, or one
/// caller of `take`, to the next must: that is why [`register`] and [`take`] are `unsafe`. In
/// the pool the slab does it: a request index is freed with a release and claimed with an
/// acquire, and a ticket polls with `&mut self`.
///
/// No wake is lost between a registration and the poller's read of whatever the wake is for: a
/// registration that writes is ordered against the wake by the bits, and one that does not leaves
/// in the slot a waker the finisher will wake, since nothing but the poller can take it out.
///
/// The waker stays registered until the poller registers one that wakes another task, someone
/// [`take`]s it, or the slot is dropped. A wake with nobody new registered therefore wakes the last
/// one registered, which is spurious for it and harmless, as a `Future` must allow.
///
/// ## Wakes that overlap
///
/// A wake that found another under way and did nothing would be lost: that one may have woken
/// the waker already, before whatever the second is for, and the poller, back and registered
/// with no write, would wait for a wake that never comes. So a wake that finds another
/// finisher at the slot leaves word for it and goes: one compare-and-swap, from held to held
/// with word left, which lands only while the slot is still held. If it fails because the
/// slot was let go, the wake starts over and most likely holds the slot itself. And a wake
/// lets go by a swap, which hands it any word left as it frees the slot: if there was word,
/// it wakes once more, from the top, as any wake does. That wake comes after the word, and
/// the word after whatever its wake is for, so nothing is lost; several wakes that leave word
/// with one holder share one wake, which comes after them all.
///
/// Nobody waits. A wake's thread is never held up by another's: it leaves in a bounded
/// number of its own steps, unless slots are let go and taken under it, each time by a wake
/// that got through. What a finisher taken off its processor in the middle of a wake delays
/// is the wakes left with it, until it runs again, and no thread. A waker whose `wake_by_ref`
/// wakes this same slot is no trouble either: the inner wake leaves word, and the outer one
/// wakes again.
///
/// A request has one finisher for each life of its index: the scheduler, or whoever ends a
/// dispatch its caller formed. They are different threads, one after another, and a wake
/// overlaps the next only if its thread is still inside it when the index has been freed,
/// claimed again and finished again. That is rare.
///
/// Word left with a [`take`] is dropped: a take is for a slot whose poller has gone, so a
/// wake that overlaps it is for nobody. And word left with a wake whose waker panics goes
/// with the panic, as that wake's own waking did.
///
/// ## The hold
///
/// [`wake`] runs the waker's `wake_by_ref` while it holds `Waking`: not for two instructions,
/// as a wake that took the waker out first would, but for as long as that call runs. Meanwhile
/// a registration that has to
/// write finds the slot held and wakes its own waker instead of storing it, and a [`take`] finds
/// it held and leaves the waker in place. A thread's unpark is a futex call, some microseconds,
/// and a task polled again at once meanwhile goes round once per poll until the wake returns. So
/// a waker must not poll inline from its `wake_by_ref` a task that registers in this slot, nor
/// poll again inline a task it woke during that poll: the wake would never return, and the
/// finisher with it. tokio, the std drivers here and the `futures` executors poll from a queue,
/// never inline.
///
/// [`register`]: UniqueWaker::register
/// [`wake`]: UniqueWaker::wake
/// [`take`]: UniqueWaker::take
pub struct UniqueWaker(WakerSlot);

/// What both wakers are: the state byte, and the waker it guards.
struct WakerSlot {
    state: AtomicU8,
    waker: UnsafeCell<Option<Waker>>,
}

// SAFETY: the waker is written only by whoever holds `Registering` or `Waking` exclusively,
// which `enter` and `take` arrange. A `UniqueWaker` also reads it holding neither, from its
// one poller, after every write by the `unsafe` contracts of its `register` and `take`.
// `Waker` is `Send + Sync`.
unsafe impl Send for WakerSlot {}
unsafe impl Sync for WakerSlot {}

impl WakerSlot {
    fn new() -> WakerSlot {
        WakerSlot {
            state: AtomicU8::new(WakerState::Idle.discriminant()),
            waker: UnsafeCell::new(None),
        }
    }

    /// Take the slot to register in: idle to registering, one compare-and-swap. `Err` is who
    /// was there instead. Until [`leave`](WakerSlot::leave), a wake that arrives records `Crossed`
    /// and leaves the slot, and the wake, to the registrar.
    #[inline]
    fn enter(&self) -> Result<(), WakerState> {
        self.state
            .compare_exchange(
                WakerState::Idle.discriminant(),
                WakerState::Registering.discriminant(),
                Ordering::Acquire,
                Ordering::Acquire,
            )
            .map(drop)
            .map_err(WakerState::from_bits)
    }

    /// Let go after registering: registering to idle, one compare-and-swap. `false` if a wake
    /// crossed the registration: the slot is still the registrar's, who owes the wake, and
    /// lets go with [`leave_crossed`](WakerSlot::leave_crossed).
    #[inline]
    fn leave(&self) -> bool {
        self.state
            .compare_exchange(
                WakerState::Registering.discriminant(),
                WakerState::Idle.discriminant(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Let go after a wake crossed the registration. A swap, not a store, as `futures` does:
    /// it acquires every wake that crossed, the ones since the compare-and-swap failed too, so
    /// the poll the registrar's wake runs again sees what they were for. A store would leave a
    /// wake that came after the failure unacquired, and a `UniqueWaker`, which keeps its
    /// waker and registers again with no atomic, could miss it.
    #[inline]
    fn leave_crossed(&self) {
        self.state
            .swap(WakerState::Idle.discriminant(), Ordering::AcqRel);
    }

    /// Take the registered waker out, if any. One `fetch_or` and one `fetch_and`. `None` if a
    /// wake holds the slot, or a registration is under way, which will see `Crossed` and wake
    /// itself. Word a [`UniqueWaker`]'s wake leaves meanwhile is dropped as the slot is let
    /// go: the take has nobody to wake.
    ///
    /// ## Safety
    ///
    /// Nothing reads the waker without holding the slot meanwhile: so not the poller of an
    /// [`UniqueWaker`], whose `register` does.
    #[inline]
    unsafe fn take(&self) -> Option<Waker> {
        let waking = WakerState::Waking.discriminant();
        match WakerState::from_bits(self.state.fetch_or(waking, Ordering::AcqRel)) {
            WakerState::Idle => {
                // SAFETY: we hold `Waking`, which keeps every other finisher out and any
                // registration from entering, and by the caller's promise nothing else reads.
                let waker = self.waker.with_mut(|slot| unsafe { (*slot).take() });
                self.state.fetch_and(!(waking | AGAIN), Ordering::Release);
                waker
            }
            _ => None,
        }
    }

    /// Take the slot to wake in: one `fetch_or`. `false` if someone at the slot does the
    /// waking instead: a registration under way, which will see `Crossed` and wake itself, or
    /// another finisher, with whom word is left to wake again.
    #[inline]
    fn begin_wake(&self) -> bool {
        let found = self
            .state
            .fetch_or(WakerState::Waking.discriminant(), Ordering::AcqRel);
        found == WakerState::Idle.discriminant() || self.leave_word(found)
    }

    /// The slot was not idle, but `found`. Leave the wake to whoever is at it, and `false`; or
    /// `true` if they let go meanwhile and the slot is the caller's after all.
    ///
    /// Another finisher's wake may have woken the waker before whatever this wake is for, so
    /// it is told to wake again: `Waking` to `Waking` with [`AGAIN`], by a compare-and-swap,
    /// which fails if the slot was let go since, where a `fetch_or` would leave word for
    /// nobody and the slot held for ever. Word already left will do for this wake too: the
    /// holder clears it after this, and wakes after that.
    #[cold]
    fn leave_word(&self, mut found: u8) -> bool {
        let waking = WakerState::Waking.discriminant();
        loop {
            if found & WakerState::Registering.discriminant() != 0 || found & AGAIN != 0 {
                return false;
            }
            match self.state.compare_exchange(
                waking,
                waking | AGAIN,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return false,
                Err(now) if now == waking | AGAIN => return false,
                // Let go meanwhile, and perhaps taken again by a registration: from the top.
                Err(_) => {}
            }
            found = self.state.fetch_or(waking, Ordering::AcqRel);
            if found == WakerState::Idle.discriminant() {
                return true;
            }
        }
    }
}

impl UniqueWaker {
    pub fn new() -> UniqueWaker {
        UniqueWaker(WakerSlot::new())
    }

    #[cfg(any(test, feature = "internals"))]
    pub fn load(&self) -> WakerState {
        WakerState::from_bits(self.0.state.load(Ordering::Acquire))
    }

    /// Register `waker` as the one to wake, replacing any other. By the one poller.
    ///
    /// If the slot holds a waker that wakes the same task, this is one read and one comparison.
    /// If a wake is in progress, the new waker is woken at once instead of stored, so the poll
    /// that registered it runs again and sees what the wake was for.
    ///
    /// ## Safety
    ///
    /// The one poller, at the time of the call:
    ///
    /// - no other `register` and no [`take`](UniqueWaker::take) of this slot runs at the same
    ///   time; a [`wake`](UniqueWaker::wake) may, since it only reads;
    /// - every earlier `register` and `take` of this slot, by whoever made it, *happens before*
    ///   this call. Not overlapping it is not enough: the slot is first read with no atomic, and
    ///   nothing in the slot orders that read after an earlier write. One poller calling in
    ///   turn is ordered by its own program order, and the next poller after another by
    ///   whatever handed the slot over, as the slab's release and claim of a request index do.
    #[inline]
    pub unsafe fn register(&self, waker: &Waker) {
        // SAFETY: every write of the slot happens before this read, by the caller's promise,
        // and nothing writes it meanwhile: the caller is the only one who could, and a finisher
        // only reads it.
        let kept = self
            .0
            .waker
            .with(|slot| unsafe { (*slot).as_ref().is_some_and(|have| have.will_wake(waker)) });
        if !kept {
            self.replace(waker);
        }
    }

    /// Store `waker` in place of what the slot holds. The clone comes first, outside the slot,
    /// so a clone that panics leaves the slot as it was, and the old waker is dropped last,
    /// outside it too.
    #[inline(never)]
    fn replace(&self, waker: &Waker) {
        let new = waker.clone();
        match self.0.enter() {
            Ok(()) => {
                // SAFETY: we hold `Registering`, which keeps the finisher out of the slot.
                let old = self
                    .0
                    .waker
                    .with_mut(|slot| unsafe { (*slot).replace(new) });
                if !self.0.leave() {
                    // A wake crossed us, and left it to us: wake the waker we just stored.
                    self.0.leave_crossed();
                    waker.wake_by_ref();
                }
                drop(old);
            }
            // The finisher is mid-wake, with the old waker or none. Wake the new one now, so
            // its poll runs again and registers afresh.
            Err(WakerState::Waking) => {
                drop(new);
                waker.wake_by_ref();
            }
            // Another registration is under way: there is only ever one poller, so nothing
            // to do but let it finish.
            Err(_) => drop(new),
        }
    }

    /// Wake whoever registered, and leave them registered. By a finisher. One `fetch_or`
    /// and one swap, and a `wake_by_ref` between them, which takes no reference to the task:
    /// the slot's is enough. The slot is held for the length of that call; see
    /// [the hold](UniqueWaker#the-hold). A wake that finds another finisher at the slot
    /// leaves the waking to it, and one that is left such word wakes once more; see
    /// [wakes that overlap](UniqueWaker#wakes-that-overlap).
    #[inline]
    pub fn wake(&self) {
        if self.wake_once() {
            self.wake_again();
        }
    }

    /// One wake. `true` if word was left with it meanwhile: the slot is let go, and a wake is
    /// owed.
    #[inline(always)]
    fn wake_once(&self) -> bool {
        if !self.0.begin_wake() {
            return false;
        }
        // Lets go of the slot if the waker's wake panics.
        let guard = WakeGuard(&self.0.state);
        // SAFETY: we hold `Waking`, which keeps the poller from writing: a registration that
        // writes sees it and wakes its own waker instead of entering, and one that does not
        // only reads, as this does, and as another finisher never does: it leaves word and
        // goes.
        self.0.waker.with(|slot| {
            if let Some(waker) = unsafe { &*slot } {
                waker.wake_by_ref();
            }
        });
        guard.let_go()
    }

    /// Word was left with a wake that has let go: wake again, as often as word is left.
    #[cold]
    fn wake_again(&self) {
        while self.wake_once() {}
    }

    /// Take the registered waker, if any, without waking it. One `fetch_or` and one `fetch_and`.
    ///
    /// `None` if a wake holds the slot: the waker stays registered then, for whoever takes it
    /// next, or for the next registration that replaces it.
    ///
    /// A [`wake`](UniqueWaker::wake) that overlaps the take wakes nobody: it finds the slot
    /// empty, or leaves word with the take, which drops it. Whatever that wake was for is
    /// there to be read by a poll that registers after the take.
    ///
    /// ## Safety
    ///
    /// No [`register`](UniqueWaker::register) of this slot runs at the same time: the poller is
    /// gone, or is the caller. A `register` after this must come after it, as `register` says.
    #[inline]
    pub unsafe fn take(&self) -> Option<Waker> {
        // SAFETY: the caller's promise is the slot's.
        unsafe { self.0.take() }
    }

    /// Hold the slot, for a poller that waits by a word of its own and gives the slot away by
    /// that word: an acquire, whose waker goes to whoever resolves it; see
    /// [`AtomicGrant::hand`](crate::acquire::AtomicGrant::hand). One load if it is held
    /// already, and one compare-and-swap if not. `false` if a finisher of the index's last life
    /// is at the slot still: come back.
    ///
    /// A finisher that comes while the slot is held finds it so, and goes, as it does from a
    /// registration under way. So what is in the slot is the holder's.
    ///
    /// The hold goes with the index. An acquire leaves the slot empty and held as it frees its
    /// index, and the next to claim it holds it already; or [lets go](UniqueWaker::let_go), if it
    /// is not an acquire. Only the claimer of an index ever registers in its slot, so whoever
    /// finds a registration there finds its own.
    #[inline]
    pub(crate) fn hold(&self) -> bool {
        self.is_held() || self.0.enter().is_ok()
    }

    /// Is the slot held? For the claimer of its index. One load.
    #[inline]
    fn is_held(&self) -> bool {
        self.0.state.load(Ordering::Relaxed) & WakerState::Registering.discriminant() != 0
    }

    /// Let go of the slot, if the index's last claimer left it held: for a claimer that is not an
    /// acquire, before it publishes its request. One load, and one store after an acquire. A
    /// finisher that came meanwhile was of an earlier life, and its wake is for nobody.
    #[inline]
    pub(crate) fn let_go(&self) {
        if self.is_held() {
            self.0
                .state
                .store(WakerState::Idle.discriminant(), Ordering::Release);
        }
    }

    /// The waker in a slot that is held, out of it.
    ///
    /// ## Safety
    ///
    /// The slot is held, and the hold is the caller's: its own, or given to it.
    #[inline]
    pub(crate) unsafe fn take_held(&self) -> Option<Waker> {
        // SAFETY: the caller's promise: nobody else touches a slot that is held.
        self.0.waker.with_mut(|slot| unsafe { (*slot).take() })
    }

    /// Put `waker` in a slot that is held, unless one that wakes the same task is there. Returns
    /// what was there and is there no more, for the caller to drop once the slot is out of its
    /// hands.
    ///
    /// ## Safety
    ///
    /// [`take_held`](UniqueWaker::take_held)'s.
    #[inline]
    pub(crate) unsafe fn put_held(&self, waker: &Waker) -> Option<Waker> {
        // SAFETY: the caller's promise: nobody else touches a slot that is held.
        let kept = self
            .0
            .waker
            .with(|slot| unsafe { (*slot).as_ref().is_some_and(|have| have.will_wake(waker)) });
        if kept {
            return None;
        }
        // Cloned before the slot is touched: a clone that panics leaves it as it was.
        let new = waker.clone();
        // SAFETY: as above.
        self.0
            .waker
            .with_mut(|slot| unsafe { (*slot).replace(new) })
    }
}

/// A waker slot any number of wakers may wake at once: one poller, many finishers. Each
/// [`wake`](SharedWaker::wake) takes the waker out under the `Waking` bit, lets go, and only
/// then wakes it, by value, so the slot is held for two instructions, never for the waker's
/// own code. A wake that finds another under way does nothing: that one has the waker, and has
/// not woken it yet, so whatever the second wake is for comes before the wake that reaches the
/// poller. The poller registers with one compare-and-swap in and one out, every time, since a
/// wake may write the slot whenever the poller is not in it; a waker of the same task found
/// there is kept, and a wake that crosses the registration is done by the registrar. It is the
/// protocol `futures` uses.
///
/// For the tokio driver, whose wakers are every producer whose notification finds the scheduler
/// parked, and the host that stops it.
#[cfg(any(feature = "tokio", test))]
pub(crate) struct SharedWaker(WakerSlot);

#[cfg(any(feature = "tokio", test))]
impl SharedWaker {
    pub(crate) fn new() -> SharedWaker {
        SharedWaker(WakerSlot::new())
    }

    /// Register `waker` as the one to wake, replacing any other. By the one poller.
    ///
    /// If a wake is in progress, the new waker is woken at once instead, so the poll that
    /// registered it runs again and sees what the wake was for.
    #[inline]
    pub(crate) fn register(&self, waker: &Waker) {
        match self.0.enter() {
            Ok(()) => {
                // SAFETY: we hold `Registering`, which keeps the finishers out of the slot.
                self.0.waker.with_mut(|slot| unsafe {
                    let slot = &mut *slot;
                    match slot {
                        Some(have) if have.will_wake(waker) => {}
                        _ => *slot = Some(waker.clone()),
                    }
                });
                if !self.0.leave() {
                    // A wake crossed us. The slot is still ours: take the waker and wake it.
                    // SAFETY: as above; the finisher backed off on seeing `Registering`.
                    let waker = self.0.waker.with_mut(|slot| unsafe { (*slot).take() });
                    self.0.leave_crossed();
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                }
            }
            // A finisher is mid-take, with the old waker or none. Wake the new one now, so
            // its poll runs again and registers afresh.
            Err(WakerState::Waking) => waker.wake_by_ref(),
            // Another registration is under way: there is only ever one poller, so nothing
            // to do but let it finish.
            Err(_) => {}
        }
    }

    /// Wake whoever registered, once. By any finisher, at any time. One `fetch_or` and one
    /// `fetch_and`, and the waker's wake after both.
    #[inline]
    pub(crate) fn wake(&self) {
        if let Some(waker) = self.take() {
            waker.wake();
        }
    }

    /// Take the registered waker, if any, without waking it. A wake under way has it already,
    /// and `None` comes back.
    #[inline]
    pub(crate) fn take(&self) -> Option<Waker> {
        // SAFETY: a shared waker's poller reads the waker only inside `enter` and `leave`.
        unsafe { self.0.take() }
    }
}

/// A finisher's hold on the slot. Let go with [`let_go`](WakeGuard::let_go); dropped only by a
/// waker's wake that panics.
struct WakeGuard<'a>(&'a AtomicU8);

impl WakeGuard<'_> {
    /// Let go of the slot, and say whether word was left to wake again: one swap to idle,
    /// which takes the word with the hold, so no word is ever left with nobody.
    ///
    /// A swap acquires, as a registrar's swap out of `Crossed` does. Every wake that left
    /// word, or found it left, moved the state before this, so the poll the owed wake brings
    /// about sees what each of them was for.
    #[inline(always)]
    fn let_go(self) -> bool {
        let state = self.0;
        core::mem::forget(self);
        state.swap(WakerState::Idle.discriminant(), Ordering::AcqRel) & AGAIN != 0
    }
}

impl Drop for WakeGuard<'_> {
    /// The waker's wake panicked: let go of the slot, and of any word left, which wanted the
    /// same waker woken.
    #[cold]
    fn drop(&mut self) {
        self.0
            .swap(WakerState::Idle.discriminant(), Ordering::AcqRel);
    }
}

impl Default for UniqueWaker {
    fn default() -> UniqueWaker {
        UniqueWaker::new()
    }
}
