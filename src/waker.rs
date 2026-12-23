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

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        panic::{
            AssertUnwindSafe,
            catch_unwind,
        },
        sync::{
            Arc,
            atomic::{
                AtomicBool,
                AtomicUsize,
            },
        },
        task::{
            RawWaker,
            RawWakerVTable,
            Wake,
        },
        thread,
    };

    use super::*;

    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn counting() -> (Arc<Counter>, Waker) {
        let counter = Arc::new(Counter(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        (counter, waker)
    }

    fn woken(counter: &Counter) -> usize {
        counter.0.load(Ordering::Acquire)
    }

    #[test]
    fn waker_state_is_closed_under_or() {
        for state in WakerState::ALL {
            assert_eq!(WakerState::from_bits(state.discriminant()), state);
        }
        assert_eq!(
            WakerState::Registering.record(WakerState::Waking),
            WakerState::Crossed
        );
    }

    #[test]
    fn wakes_after_a_registration_and_keeps_the_waker() {
        let slot = UniqueWaker::new();
        let (counter, waker) = counting();
        slot.wake();
        assert_eq!(woken(&counter), 0, "nobody registered");
        // SAFETY: one poller, this thread.
        unsafe {
            slot.register(&waker);
            slot.register(&waker);
        }
        assert_eq!(slot.load(), WakerState::Idle);
        assert_eq!(Arc::strong_count(&counter), 3, "one clone in the slot");
        slot.wake();
        assert_eq!(woken(&counter), 1);
        slot.wake();
        assert_eq!(woken(&counter), 2, "kept: a second wake wakes it again");
        assert_eq!(Arc::strong_count(&counter), 3, "woken by reference");
        // SAFETY: as above.
        let stored = unsafe { slot.take() }.expect("registered");
        // SAFETY: as above.
        assert!(unsafe { slot.take() }.is_none(), "taken once");
        stored.wake();
        assert_eq!(woken(&counter), 3, "the stored waker is ours");
        assert_eq!(Arc::strong_count(&counter), 2);
    }

    #[test]
    fn another_task_replaces_the_waker_and_the_same_task_keeps_it() {
        let slot = UniqueWaker::new();
        let (first, first_waker) = counting();
        let (second, second_waker) = counting();
        // SAFETY: one poller, this thread.
        unsafe {
            slot.register(&first_waker);
            slot.register(&first_waker);
        }
        assert_eq!(
            (woken(&first), Arc::strong_count(&first)),
            (0, 3),
            "the same task: one clone in the slot, nothing woken"
        );
        // A finisher is mid-wake. The same task registers with no write, so it does not wait
        // for the finisher. Miri does not promise one address per vtable, so `will_wake` may say
        // no there, and the registration goes the long way, as for another task.
        slot.0
            .state
            .store(WakerState::Waking.discriminant(), Ordering::Release);
        if !cfg!(miri) {
            // SAFETY: as above.
            unsafe { slot.register(&first_waker) };
            assert_eq!(
                (woken(&first), slot.load()),
                (0, WakerState::Waking),
                "the same task: nothing written, nothing woken"
            );
        }
        // SAFETY: as above.
        unsafe { slot.register(&second_waker) };
        assert_eq!(
            (woken(&second), Arc::strong_count(&second)),
            (1, 2),
            "another task: woken rather than stored, its clone given back"
        );
        slot.0
            .state
            .store(WakerState::Idle.discriminant(), Ordering::Release);
        slot.wake();
        assert_eq!((woken(&first), woken(&second)), (1, 1), "the first is kept");
        // SAFETY: as above.
        unsafe { slot.register(&second_waker) };
        assert_eq!(
            Arc::strong_count(&first),
            2,
            "replaced: the old one dropped"
        );
        slot.wake();
        assert_eq!((woken(&first), woken(&second)), (1, 2));
    }

    #[test]
    fn a_registration_during_a_wake_is_woken_at_once() {
        let slot = UniqueWaker::new();
        let (counter, waker) = counting();
        // The finisher is mid-wake.
        slot.0
            .state
            .store(WakerState::Waking.discriminant(), Ordering::Release);
        // SAFETY: one poller, this thread.
        unsafe { slot.register(&waker) };
        assert_eq!(woken(&counter), 1, "woken rather than stored");
        assert_eq!(
            slot.load(),
            WakerState::Waking,
            "the finisher still holds the slot"
        );
        assert_eq!(Arc::strong_count(&counter), 2, "the clone given back");
        slot.0
            .state
            .store(WakerState::Idle.discriminant(), Ordering::Release);
        // SAFETY: as above.
        assert!(unsafe { slot.take() }.is_none(), "nothing was stored");
    }

    /// A take while a wake holds the slot takes nothing and leaves the waker where it is; once
    /// the wake lets go, the waker comes out.
    #[test]
    fn a_take_during_a_wake_leaves_the_waker() {
        let slot = UniqueWaker::new();
        let (counter, waker) = counting();
        // SAFETY: one poller, this thread, which takes too.
        unsafe { slot.register(&waker) };
        assert_eq!(Arc::strong_count(&counter), 3, "one clone in the slot");
        // A finisher is mid-wake.
        slot.0
            .state
            .store(WakerState::Waking.discriminant(), Ordering::Release);
        // SAFETY: as above.
        assert!(unsafe { slot.take() }.is_none(), "held: nothing taken");
        assert_eq!(Arc::strong_count(&counter), 3, "and the waker stays");
        slot.0
            .state
            .store(WakerState::Idle.discriminant(), Ordering::Release);
        // SAFETY: as above.
        let taken = unsafe { slot.take() };
        assert!(taken.is_some(), "let go: the waker comes out");
        drop(taken);
        assert_eq!(Arc::strong_count(&counter), 2);
    }

    /// A waker whose clone or wake panics, by its flag.
    fn fragile(panics: &'static AtomicBool) -> Waker {
        fn clone(data: *const ()) -> RawWaker {
            // SAFETY: `data` is the `&'static AtomicBool` the waker was made from.
            if unsafe { &*data.cast::<AtomicBool>() }.load(Ordering::Acquire) {
                panic!("a clone that panics");
            }
            RawWaker::new(data, &VTABLE)
        }
        fn wake(data: *const ()) {
            // SAFETY: as above.
            if unsafe { &*data.cast::<AtomicBool>() }.load(Ordering::Acquire) {
                panic!("a wake that panics");
            }
        }
        fn drop(_: *const ()) {}
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake, drop);
        // SAFETY: the vtable's functions honour the `RawWaker` contract for a static pointer.
        unsafe { Waker::new(core::ptr::from_ref(panics).cast(), &VTABLE) }
    }

    #[test]
    fn a_clone_that_panics_leaves_the_slot_as_it_was() {
        static PANICS: AtomicBool = AtomicBool::new(true);
        let slot = UniqueWaker::new();
        let waker = fragile(&PANICS);
        // SAFETY: one poller, this thread.
        assert!(catch_unwind(AssertUnwindSafe(|| unsafe { slot.register(&waker) })).is_err());
        assert_eq!(slot.load(), WakerState::Idle, "not wedged");
        let (counter, other) = counting();
        // SAFETY: as above.
        unsafe { slot.register(&other) };
        slot.wake();
        assert_eq!(woken(&counter), 1);
    }

    #[test]
    fn a_wake_that_panics_lets_go_of_the_slot() {
        static PANICS: AtomicBool = AtomicBool::new(false);
        let slot = UniqueWaker::new();
        // SAFETY: one poller, this thread.
        unsafe { slot.register(&fragile(&PANICS)) };
        PANICS.store(true, Ordering::Release);
        assert!(catch_unwind(AssertUnwindSafe(|| slot.wake())).is_err());
        assert_eq!(slot.load(), WakerState::Idle, "not wedged");
        PANICS.store(false, Ordering::Release);
        let (counter, other) = counting();
        // SAFETY: as above.
        unsafe { slot.register(&other) };
        slot.wake();
        assert_eq!(woken(&counter), 1);
    }

    /// A waker that wakes the slot it is registered in from inside its own wake, as often as
    /// its script says for each time it is woken: wakes that find another under way, on one
    /// thread. It notes what the slot's state read after each.
    struct Nested {
        slot: Arc<UniqueWaker>,
        script: Vec<usize>,
        woken: AtomicUsize,
        states: std::sync::Mutex<Vec<u8>>,
        panics: bool,
    }

    impl Nested {
        fn registered(script: &[usize], panics: bool) -> (Arc<UniqueWaker>, Arc<Nested>) {
            let slot = Arc::new(UniqueWaker::new());
            let nested = Arc::new(Nested {
                slot: Arc::clone(&slot),
                script: script.to_vec(),
                woken: AtomicUsize::new(0),
                states: std::sync::Mutex::new(Vec::new()),
                panics,
            });
            // SAFETY: one poller, the test's thread.
            unsafe { slot.register(&Waker::from(Arc::clone(&nested))) };
            (slot, nested)
        }
    }

    impl Wake for Nested {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let call = self.woken.fetch_add(1, Ordering::AcqRel);
            for _ in 0..self.script.get(call).copied().unwrap_or(0) {
                self.slot.wake();
                self.states
                    .lock()
                    .unwrap()
                    .push(self.slot.0.state.load(Ordering::Acquire));
            }
            if self.panics {
                panic!("a wake that panics");
            }
        }
    }

    const WAKING: u8 = WakerState::Waking.discriminant();

    /// A wake that finds another at the slot leaves word and returns, and the one at the slot
    /// wakes again for it before it lets go: here the other is the wake's own caller, which
    /// a wake that waited would wait on for ever.
    #[test]
    fn a_wake_during_a_wake_leaves_word_and_is_woken_for() {
        let (slot, nested) = Nested::registered(&[1], false);
        slot.wake();
        assert_eq!(woken_times(&nested), 2, "once, and again for the word left");
        assert_eq!(*nested.states.lock().unwrap(), [WAKING | AGAIN]);
        assert_eq!(slot.0.state.load(Ordering::Acquire), 0, "let go, no word");

        // Word left during the wake that word was left for: another round.
        let (again, nested_again) = Nested::registered(&[1, 1], false);
        again.wake();
        assert_eq!(woken_times(&nested_again), 3);
        assert_eq!(again.0.state.load(Ordering::Acquire), 0);

        // Two wakes that leave word with one holder share one wake, which comes after both.
        let (shared, nested_shared) = Nested::registered(&[2], false);
        shared.wake();
        assert_eq!(woken_times(&nested_shared), 2);
        assert_eq!(
            *nested_shared.states.lock().unwrap(),
            [WAKING | AGAIN, WAKING | AGAIN]
        );
        assert_eq!(shared.0.state.load(Ordering::Acquire), 0);

        // The slots hold their wakers, which hold the slots: take them out.
        for slot in [slot, again, shared] {
            // SAFETY: one poller, this thread, which registers no more.
            drop(unsafe { slot.take() });
        }
    }

    fn woken_times(nested: &Nested) -> usize {
        nested.woken.load(Ordering::Acquire)
    }

    /// With word left the slot is held as before to everyone but its holder: a registration
    /// that writes wakes itself, a take takes nothing, and more wakes add nothing. The holder
    /// finds the word as it lets go, once.
    #[test]
    fn word_left_is_the_holders_alone() {
        let slot = UniqueWaker::new();
        let (counter, waker) = counting();
        // SAFETY: one poller, this thread, which takes too.
        unsafe { slot.register(&waker) };
        // A finisher is mid-wake.
        slot.0.state.store(WAKING, Ordering::Release);
        slot.wake();
        assert_eq!(slot.0.state.load(Ordering::Acquire), WAKING | AGAIN);
        slot.wake();
        assert_eq!(slot.0.state.load(Ordering::Acquire), WAKING | AGAIN);
        assert_eq!(woken(&counter), 0, "left to the holder");
        assert_eq!(slot.load(), WakerState::Waking, "held, to anyone else");

        let (other, other_waker) = counting();
        // SAFETY: as above.
        unsafe { slot.register(&other_waker) };
        assert_eq!(
            (woken(&other), Arc::strong_count(&other)),
            (1, 2),
            "another task: woken rather than stored"
        );
        // SAFETY: as above.
        assert!(unsafe { slot.take() }.is_none(), "held: nothing taken");
        assert_eq!(slot.0.state.load(Ordering::Acquire), WAKING | AGAIN);

        // The holder, letting go.
        assert!(
            WakeGuard(&slot.0.state).let_go(),
            "word was left: a wake is owed"
        );
        assert_eq!(
            slot.0.state.load(Ordering::Acquire),
            0,
            "and taken with the hold"
        );
        // SAFETY: as above.
        assert!(unsafe { slot.take() }.is_some(), "and the waker comes out");
    }

    /// A wake whose waker panics lets go of the slot and of the word left with it: a slot
    /// with word and no holder would keep every registration and take out for good.
    #[test]
    fn a_wake_that_panics_drops_the_word_left_with_it() {
        let (slot, nested) = Nested::registered(&[1], true);
        assert!(catch_unwind(AssertUnwindSafe(|| slot.wake())).is_err());
        assert_eq!(
            woken_times(&nested),
            1,
            "the word's wake went with the panic"
        );
        assert_eq!(*nested.states.lock().unwrap(), [WAKING | AGAIN]);
        assert_eq!(slot.0.state.load(Ordering::Acquire), 0, "not wedged");
        let (counter, other) = counting();
        // SAFETY: one poller, this thread.
        unsafe { slot.register(&other) };
        slot.wake();
        assert_eq!(woken(&counter), 1);
    }

    #[test]
    fn a_shared_waker_wakes_once_after_a_registration_and_takes_it() {
        let slot = SharedWaker::new();
        let (counter, waker) = counting();
        slot.wake();
        assert_eq!(woken(&counter), 0, "nobody registered");
        slot.register(&waker);
        slot.register(&waker);
        assert_eq!(Arc::strong_count(&counter), 3, "one clone in the slot");
        slot.wake();
        assert_eq!(woken(&counter), 1);
        slot.wake();
        assert_eq!(woken(&counter), 1, "taken: a second wake finds nothing");
        assert_eq!(Arc::strong_count(&counter), 2, "woken by value");
        slot.register(&waker);
        let stored = slot.take().expect("registered, not yet woken");
        assert!(slot.take().is_none(), "taken once");
        stored.wake();
        assert_eq!(woken(&counter), 2, "the stored waker is ours");
        // A registration while a wake is mid-take is woken at once.
        slot.0
            .state
            .store(WakerState::Waking.discriminant(), Ordering::Release);
        slot.register(&waker);
        assert_eq!(woken(&counter), 3, "woken rather than stored");
        slot.0
            .state
            .store(WakerState::Idle.discriminant(), Ordering::Release);
        assert!(slot.take().is_none(), "nothing was stored");
    }

    /// Wakes from many threads at once, each after raising its own flag, and a poller that
    /// registers, then reads the flags, until it has seen them all: none is lost, however the
    /// wakes overlap one another and the registrations.
    #[test]
    fn a_shared_waker_loses_no_wake_among_many_wakers() {
        for _ in 0..if cfg!(miri) { 10 } else { 200 } {
            let slot = Arc::new(SharedWaker::new());
            let (counter, waker) = counting();
            let flags: Arc<[AtomicBool; 3]> = Arc::new(Default::default());
            let wakers: Vec<_> = (0..3)
                .map(|i| {
                    let (slot, flags) = (Arc::clone(&slot), Arc::clone(&flags));
                    thread::spawn(move || {
                        flags[i].store(true, Ordering::Release);
                        slot.wake();
                    })
                })
                .collect();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let before = woken(&counter);
                slot.register(&waker);
                if flags.iter().all(|flag| flag.load(Ordering::Acquire)) {
                    break;
                }
                while woken(&counter) == before {
                    assert!(std::time::Instant::now() < deadline, "a wake was lost");
                    thread::yield_now();
                }
            }
            for waker in wakers {
                waker.join().unwrap();
            }
        }
    }

    /// The finisher raises a flag, then wakes; the poller registers, then reads the flag. If
    /// it read nothing, it was woken: with an empty slot, a slot holding another task's waker,
    /// and a slot holding its own, which registers with no atomic at all.
    #[test]
    fn no_wake_is_lost_between_real_threads() {
        for kept in [None, Some(false), Some(true)] {
            for _ in 0..if cfg!(miri) { 10 } else { 200 } {
                let slot = Arc::new(UniqueWaker::new());
                let (counter, waker) = counting();
                let (_, other) = counting();
                // SAFETY: one poller, this thread, which also registers below.
                match kept {
                    Some(true) => unsafe { slot.register(&waker) },
                    Some(false) => unsafe { slot.register(&other) },
                    None => {}
                }
                let finished = Arc::new(AtomicBool::new(false));
                let finisher = {
                    let (slot, finished) = (Arc::clone(&slot), Arc::clone(&finished));
                    thread::spawn(move || {
                        finished.store(true, Ordering::Release);
                        slot.wake();
                    })
                };
                // SAFETY: as above.
                unsafe { slot.register(&waker) };
                let seen = finished.load(Ordering::Acquire);
                finisher.join().unwrap();
                assert!(
                    seen || woken(&counter) >= 1,
                    "{kept:?}: neither seen nor woken"
                );
            }
        }
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use std::{
        sync::{
            Arc,
            atomic::AtomicUsize,
        },
        task::Wake,
    };

    use loom::{
        sync::{
            Arc as Shared,
            atomic::AtomicBool,
        },
        thread,
    };

    use super::*;

    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn counting() -> (Arc<Counter>, Waker) {
        let counter = Arc::new(Counter(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        (counter, waker)
    }

    /// A registration races a finish: the finisher raises a flag and wakes, the poller registers
    /// and reads the flag. If the poller read nothing, its waker was woken. For an empty slot, a
    /// slot holding another task's waker, so the registration writes, and a slot holding the
    /// poller's own, so it writes nothing; loom also checks that no write meets a read.
    #[test]
    fn loom_no_wake_is_lost() {
        for kept in [None, Some(false), Some(true)] {
            loom::model(move || {
                let slot = Shared::new(UniqueWaker::new());
                let (counter, waker) = counting();
                let (other_counter, other) = counting();
                // SAFETY: one poller, this thread, which also registers below.
                match kept {
                    Some(true) => unsafe { slot.register(&waker) },
                    Some(false) => unsafe { slot.register(&other) },
                    None => {}
                }
                let finished = Shared::new(AtomicBool::new(false));
                let finisher = {
                    let (slot, finished) = (Shared::clone(&slot), Shared::clone(&finished));
                    thread::spawn(move || {
                        finished.store(true, Ordering::Release);
                        slot.wake();
                    })
                };
                // SAFETY: as above.
                unsafe { slot.register(&waker) };
                let seen = finished.load(Ordering::Acquire);
                finisher.join().unwrap();
                let woken = counter.0.load(Ordering::Acquire);
                assert!(seen || woken >= 1, "neither seen nor woken");
                assert!(
                    other_counter.0.load(Ordering::Acquire) <= 1,
                    "the old waker at most once"
                );
                // Whatever happened, the poller's waker is registered now, or was woken in
                // place of being stored: a wake from here reaches it.
                slot.wake();
                assert!(counter.0.load(Ordering::Acquire) > woken || woken >= 1);
            });
        }
    }

    /// The same poller across two requests: the second registration writes nothing and races
    /// the second finish, and is still woken unless it saw the finish.
    #[test]
    fn loom_a_kept_waker_is_woken_for_the_next_request() {
        loom::model(|| {
            let slot = Shared::new(UniqueWaker::new());
            let (counter, waker) = counting();
            // SAFETY: one poller, this thread.
            unsafe { slot.register(&waker) };
            slot.wake();
            assert_eq!(counter.0.load(Ordering::Acquire), 1);
            let finished = Shared::new(AtomicBool::new(false));
            let finisher = {
                let (slot, finished) = (Shared::clone(&slot), Shared::clone(&finished));
                thread::spawn(move || {
                    finished.store(true, Ordering::Release);
                    slot.wake();
                })
            };
            // SAFETY: as above.
            unsafe { slot.register(&waker) };
            let seen = finished.load(Ordering::Acquire);
            finisher.join().unwrap();
            assert!(seen || counter.0.load(Ordering::Acquire) == 2);
            assert_eq!(counter.0.load(Ordering::Acquire), 2, "the finisher woke it");
        });
    }

    /// The pool's hand-over of a slot from one claim of a request index to the next, with the
    /// finish of the last claim lingering: its wake still holds the slot while the last reader
    /// releases the index, whose take (`release`) finds the slot held and leaves the old waker,
    /// and while the next claimer, the same task or another, registers and polls. The next
    /// claimer must never wait for ever: each poll that reads pending is followed by a wake that
    /// came after the poll began, or reads finished; loom's branch bound catches a wait that never
    /// ends. And once the next claim is released in turn, with no finish lingering, nothing is
    /// left in the slot: a waker the first take left is replaced by the next registration that
    /// writes, or taken by the next release. `release_take: false` is the hand-over with no take
    /// at all, as if wakers were kept from one claim to the next.
    fn a_lingering_finish_and_the_next_claimer(same_task: bool, release_take: bool) {
        loom::model(move || {
            let slot = Shared::new(UniqueWaker::new());
            let (old, old_waker) = counting();
            let (new, new_waker) = if same_task {
                (Arc::clone(&old), old_waker.clone())
            } else {
                counting()
            };
            // SAFETY: one poller at a time, this thread: the last claim's, then the next one's,
            // which program order puts after every take here.
            unsafe { slot.register(&old_waker) };
            let finished = Shared::new(AtomicBool::new(false));
            let claimed = Shared::new(AtomicBool::new(false));
            let finished_next = Shared::new(AtomicBool::new(false));
            let finisher = {
                let (slot, finished, claimed, finished_next) = (
                    Shared::clone(&slot),
                    Shared::clone(&finished),
                    Shared::clone(&claimed),
                    Shared::clone(&finished_next),
                );
                thread::spawn(move || {
                    finished.store(true, Ordering::Release);
                    slot.wake();
                    while !claimed.load(Ordering::Acquire) {
                        thread::yield_now();
                    }
                    finished_next.store(true, Ordering::Release);
                    slot.wake();
                })
            };
            // The last reader sees the finish and releases the index: the take may find the
            // first wake still holding the slot.
            while !finished.load(Ordering::Acquire) {
                thread::yield_now();
            }
            if release_take {
                // SAFETY: the last claim's poller is done; the next registers after this.
                drop(unsafe { slot.take() });
            }
            claimed.store(true, Ordering::Release);
            loop {
                let before = new.0.load(Ordering::Acquire);
                // SAFETY: the one poller now.
                unsafe { slot.register(&new_waker) };
                if finished_next.load(Ordering::Acquire) {
                    break;
                }
                // Pending: an executor waits for a wake after `before`, then polls again. It
                // yields at least once, as a real one returns to its run queue.
                loop {
                    thread::yield_now();
                    if new.0.load(Ordering::Acquire) != before {
                        break;
                    }
                }
            }
            finisher.join().unwrap();
            // The next claim's release, with nothing lingering, so its take takes.
            // SAFETY: as above.
            let left = unsafe { slot.take() };
            if release_take {
                drop(left);
                // The test's own handles: `old` and `old_waker`, and for the same task `new` and
                // `new_waker` too.
                let mine = if same_task { 4 } else { 2 };
                assert_eq!(
                    Arc::strong_count(&old),
                    mine,
                    "nothing of the old claim is left"
                );
            }
            drop((old_waker, new_waker));
        });
    }

    #[test]
    fn loom_a_lingering_finish_and_the_next_claimer_of_another_task() {
        a_lingering_finish_and_the_next_claimer(false, true);
    }

    #[test]
    fn loom_a_lingering_finish_and_the_next_claimer_of_the_same_task() {
        a_lingering_finish_and_the_next_claimer(true, true);
    }

    #[test]
    fn loom_a_lingering_finish_and_the_next_claimer_with_no_take_between() {
        a_lingering_finish_and_the_next_claimer(false, false);
        a_lingering_finish_and_the_next_claimer(true, false);
    }

    /// A slot with two wakers, each raising its own flag before it wakes, and a poller that
    /// registers, then reads both flags, and while it has not seen both waits for a wake that
    /// came after its registration. With wakes that may overlap, an in-place slot whose second
    /// wake did nothing on finding the first would lose one: the first wakes the poller in
    /// place and still holds the slot when the second comes, after the poller, back and
    /// registered with no write, has read the second flag unset. Loom found the wait that
    /// never ends. So a wake of the in-place slot that finds another under way leaves word
    /// for it, and that one wakes again before it lets go; a [`SharedWaker`] takes the waker
    /// out first, and needs no word. Both pass the model.
    fn two_wakers_and_a_poller(shared: bool) {
        loom::model(move || {
            enum Slot {
                InPlace(UniqueWaker),
                Shared(SharedWaker),
            }
            impl Slot {
                fn register(&self, waker: &Waker) {
                    match self {
                        // SAFETY: one poller, the model's main thread.
                        Slot::InPlace(slot) => unsafe { slot.register(waker) },
                        Slot::Shared(slot) => slot.register(waker),
                    }
                }
                fn wake(&self) {
                    match self {
                        Slot::InPlace(slot) => slot.wake(),
                        Slot::Shared(slot) => slot.wake(),
                    }
                }
            }
            let slot = Shared::new(if shared {
                Slot::Shared(SharedWaker::new())
            } else {
                Slot::InPlace(UniqueWaker::new())
            });
            let flags = Shared::new([AtomicBool::new(false), AtomicBool::new(false)]);
            let (counter, waker) = counting();
            let wakers: Vec<_> = (0..2)
                .map(|i| {
                    let (slot, flags) = (Shared::clone(&slot), Shared::clone(&flags));
                    thread::spawn(move || {
                        flags[i].store(true, Ordering::Release);
                        slot.wake();
                    })
                })
                .collect();
            loop {
                let before = counter.0.load(Ordering::Acquire);
                slot.register(&waker);
                if flags.iter().all(|flag| flag.load(Ordering::Acquire)) {
                    break;
                }
                // Pending: wait for a wake after `before`, yielding at least once, as a woken
                // task goes back to its executor's queue before it is polled again.
                loop {
                    thread::yield_now();
                    if counter.0.load(Ordering::Acquire) != before {
                        break;
                    }
                }
            }
            for waker in wakers {
                waker.join().unwrap();
            }
        });
    }

    #[test]
    fn loom_a_shared_waker_loses_no_wake_to_overlapping_wakes() {
        two_wakers_and_a_poller(true);
    }

    /// It lost one, while a wake that found another under way did nothing: this model
    /// panicked. A finisher that leaves word for the other to wake again loses none.
    #[test]
    fn loom_overlapping_wakes_of_an_in_place_waker_lose_none() {
        two_wakers_and_a_poller(false);
    }

    /// Wakes at once and nobody else. If two overlap, the second leaves word and the first
    /// wakes again; if the first lets go as the second comes, the second's compare-and-swap
    /// fails and it takes the slot itself. Either way the waker is woken after each wake
    /// began: twice for two, and for three at least twice, since two that leave word with one
    /// holder share a wake. And the slot ends idle with no word in it. Word left with a wake
    /// that had let go would be read by nobody, and would keep every registration and take
    /// out for good.
    fn wakes_at_once(wakes: usize) {
        loom::model(move || {
            let slot = Shared::new(UniqueWaker::new());
            let (counter, waker) = counting();
            // SAFETY: one poller, this thread, which takes too, after every wake.
            unsafe { slot.register(&waker) };
            let wakers: Vec<_> = (0..wakes)
                .map(|_| {
                    let slot = Shared::clone(&slot);
                    thread::spawn(move || slot.wake())
                })
                .collect();
            for waker in wakers {
                waker.join().unwrap();
            }
            let woken = counter.0.load(Ordering::Acquire);
            assert!(
                (2..=wakes).contains(&woken),
                "woken {woken} times by {wakes} wakes"
            );
            assert_eq!(
                slot.0.state.load(Ordering::Acquire),
                0,
                "idle, and no word left"
            );
            // SAFETY: as above.
            assert!(unsafe { slot.take() }.is_some(), "and the waker comes out");
        });
    }

    #[test]
    fn loom_two_wakes_at_once_wake_twice_and_leave_no_word() {
        wakes_at_once(2);
    }

    #[test]
    fn loom_three_wakes_at_once_leave_no_word() {
        wakes_at_once(3);
    }

    /// A take among overlapping wakes, as the release of a request index is among the finish
    /// of its last claim and a lingering finish of the one before. A wake that finds the take
    /// at the slot leaves word with it, and the take drops the word as it lets go: it has
    /// nobody to wake. Whoever held the slot when, it ends idle with no word in it, the waker
    /// came out exactly once, and the next claim's registration goes in and is woken.
    #[test]
    fn loom_a_take_among_overlapping_wakes_leaves_no_word() {
        loom::model(|| {
            let slot = Shared::new(UniqueWaker::new());
            let (counter, waker) = counting();
            // SAFETY: one poller at a time, this thread: the last claim's, then the next one's,
            // which program order puts after every take here.
            unsafe { slot.register(&waker) };
            let wakers: Vec<_> = (0..2)
                .map(|_| {
                    let slot = Shared::clone(&slot);
                    thread::spawn(move || slot.wake())
                })
                .collect();
            // SAFETY: the last claim's poller is done; the next registers after this.
            let taken = unsafe { slot.take() };
            for waker in wakers {
                waker.join().unwrap();
            }
            assert!(counter.0.load(Ordering::Acquire) <= 2);
            assert_eq!(
                slot.0.state.load(Ordering::Acquire),
                0,
                "idle, and no word left"
            );
            // SAFETY: as above.
            let left = unsafe { slot.take() };
            assert!(
                taken.is_some() != left.is_some(),
                "the waker comes out once: at the take, or after a wake that held the slot"
            );
            let (next, next_waker) = counting();
            // SAFETY: as above.
            unsafe { slot.register(&next_waker) };
            slot.wake();
            assert_eq!(
                next.0.load(Ordering::Acquire),
                1,
                "the next claim's is woken"
            );
        });
    }

    /// Two claims of a request index and a finisher for each, on threads of their own, as a
    /// runner that ends a dispatch and the scheduler are. The first finish's wake may still
    /// hold the slot when the last reader has released the index, the next claimer has
    /// registered, and the second finisher comes to wake it: it leaves word, and the first
    /// wakes again. The next claimer, the same task or another, never waits for ever: each
    /// poll that reads pending is followed by a wake that came after the poll began, or
    /// reads finished. And nothing is left behind: no word, and once the next claim is
    /// released, no waker.
    fn finishes_of_two_claims_that_overlap(same_task: bool) {
        loom::model(move || {
            let slot = Shared::new(UniqueWaker::new());
            let (old, old_waker) = counting();
            let (new, new_waker) = if same_task {
                (Arc::clone(&old), old_waker.clone())
            } else {
                counting()
            };
            // SAFETY: one poller at a time, this thread: the last claim's, then the next one's,
            // which program order puts after every take here.
            unsafe { slot.register(&old_waker) };
            let finished = Shared::new(AtomicBool::new(false));
            let claimed = Shared::new(AtomicBool::new(false));
            let finished_next = Shared::new(AtomicBool::new(false));
            let first = {
                let (slot, finished) = (Shared::clone(&slot), Shared::clone(&finished));
                thread::spawn(move || {
                    finished.store(true, Ordering::Release);
                    slot.wake();
                })
            };
            let second = {
                let (slot, claimed, finished_next) = (
                    Shared::clone(&slot),
                    Shared::clone(&claimed),
                    Shared::clone(&finished_next),
                );
                thread::spawn(move || {
                    while !claimed.load(Ordering::Acquire) {
                        thread::yield_now();
                    }
                    finished_next.store(true, Ordering::Release);
                    slot.wake();
                })
            };
            // The last reader sees the finish and releases the index: the take may find the
            // first wake still holding the slot.
            while !finished.load(Ordering::Acquire) {
                thread::yield_now();
            }
            // SAFETY: the last claim's poller is done; the next registers after this.
            drop(unsafe { slot.take() });
            claimed.store(true, Ordering::Release);
            loop {
                let before = new.0.load(Ordering::Acquire);
                // SAFETY: the one poller now.
                unsafe { slot.register(&new_waker) };
                if finished_next.load(Ordering::Acquire) {
                    break;
                }
                // Pending: an executor waits for a wake after `before`, then polls again. It
                // yields at least once, as a real one returns to its run queue.
                loop {
                    thread::yield_now();
                    if new.0.load(Ordering::Acquire) != before {
                        break;
                    }
                }
            }
            first.join().unwrap();
            second.join().unwrap();
            assert_eq!(
                slot.0.state.load(Ordering::Acquire),
                0,
                "idle, and no word left"
            );
            // The next claim's release, with nothing lingering, so its take takes.
            // SAFETY: as above.
            drop(unsafe { slot.take() });
            // The test's own handles: `old` and `old_waker`, and for the same task `new` and
            // `new_waker` too.
            let mine = if same_task { 4 } else { 2 };
            assert_eq!(
                Arc::strong_count(&old),
                mine,
                "nothing of the old claim is left"
            );
            drop((old_waker, new_waker));
        });
    }

    #[test]
    fn loom_finishes_of_two_claims_that_overlap_for_another_task() {
        finishes_of_two_claims_that_overlap(false);
    }

    #[test]
    fn loom_finishes_of_two_claims_that_overlap_for_the_same_task() {
        finishes_of_two_claims_that_overlap(true);
    }

    /// The original model, for the shared slot: a registration races a wake, and exactly one of
    /// them lands, as a wake or as a stored waker, never neither and never both.
    #[test]
    fn loom_a_shared_waker_lands_a_wake_once() {
        loom::model(|| {
            let slot = Shared::new(SharedWaker::new());
            let (counter, waker) = counting();
            let finisher = {
                let slot = Shared::clone(&slot);
                thread::spawn(move || slot.wake())
            };
            slot.register(&waker);
            finisher.join().unwrap();
            let woken = counter.0.load(Ordering::Acquire);
            let stored = usize::from(slot.take().is_some());
            assert_eq!(woken + stored, 1, "woken {woken}, stored {stored}");
        });
    }
}
