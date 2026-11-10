//! A waker slot with no lock, which keeps its waker. The one poller registers, the one finisher
//! wakes, and a wake that crosses a registration is never lost: whoever finds the other's bit set
//! does the other's job. The finisher wakes the waker in place, by reference, and leaves it
//! registered, so a poller that polls again with a waker of the same task registers nothing: one
//! read of the slot and one comparison, no atomic. Whoever is done with the slot for good takes
//! the waker out; the pool does as it frees a request index.
//!
//! That slot asks for one finisher at a time. The tokio driver's slot has many, every producer
//! whose ring finds the scheduler parked and the host that stops it, so it is a
//! `SharedWaker`, the protocol `futures` uses: each wake takes the waker out and wakes it
//! after letting go of the slot.

use core::task::Waker;

use crate::sync::{
    AtomicU8,
    Ordering,
    UnsafeCell,
};

/// ## Attendance
///
/// Who is at the slot. Two bits: registering, the poller is writing its waker; waking, the
/// finisher is taking it. Every combination is a state, so the lane is closed under OR, and
/// `Crossed` is the one that matters: a wake arrived while a registration was under way, so
/// the registrar, who holds the slot, wakes the waker itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Attendance {
    /// Nobody. The slot may hold a waker.
    Idle = 0b00,
    /// The poller is writing its waker.
    Registering = 0b01,
    /// The finisher is taking the waker.
    Waking = 0b10,
    /// Both at once: the finisher left the slot to the registrar, who will wake.
    Crossed = 0b11,
}

impl Attendance {
    pub const ALL: [Attendance; 4] = [
        Attendance::Idle,
        Attendance::Registering,
        Attendance::Waking,
        Attendance::Crossed,
    ];

    #[inline(always)]
    pub const fn registering(self) -> bool {
        self.discriminant() & Attendance::Registering.discriminant() != 0
    }

    #[inline(always)]
    pub const fn waking(self) -> bool {
        self.discriminant() & Attendance::Waking.discriminant() != 0
    }

    /// This state with everything in `event` recorded too.
    #[inline(always)]
    pub const fn record(self, event: Attendance) -> Attendance {
        Attendance::from_bits(self.discriminant() | event.discriminant())
    }

    /// The state in the low two bits of `bits`. Every two-bit value is one.
    #[inline(always)]
    pub const fn from_bits(bits: u8) -> Attendance {
        match bits & 0b11 {
            0b00 => Attendance::Idle,
            0b01 => Attendance::Registering,
            0b10 => Attendance::Waking,
            _ => Attendance::Crossed,
        }
    }

    /// Position in [`Attendance::ALL`]: 0 to 3, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant() as usize
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Attendance> {
        if bits <= 0b11 {
            Some(Attendance::from_bits(bits))
        } else {
            None
        }
    }
}

/// Recording is OR: the lane is closed under it.
const _: () = {
    let mut i = 0;
    while i < Attendance::ALL.len() {
        let mut j = 0;
        while j < Attendance::ALL.len() {
            let (a, b) = (Attendance::ALL[i], Attendance::ALL[j]);
            assert!(
                a.record(b).discriminant() == a.discriminant() | b.discriminant(),
                "recording must be OR"
            );
            j += 1;
        }
        i += 1;
    }
};

/// ## Atomic Waker
///
/// One poller, one finisher. [`wake`] is one `fetch_or` and one `fetch_and` around a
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
/// taker, to the next must: that is why [`register`] and [`take`] are `unsafe`. In the pool the
/// arena does it: a request index is freed with a release and claimed with an acquire, and a
/// ticket polls with `&mut self`.
///
/// No wake is lost between a registration and the poller's read of whatever the wake is for: a
/// registration that writes is ordered against the wake by the bits, and one that does not leaves
/// in the slot a waker the finisher will wake, since nothing but the poller can take it out.
///
/// The waker stays registered until the poller registers one that wakes another task, someone
/// [`take`]s it, or the slot is dropped. A wake with nobody new registered therefore wakes the last
/// one registered, which is spurious for it and harmless, as a `Future` must allow.
///
/// One finisher at a time: wakes must not overlap. A wake that finds another under way does
/// nothing, and leaves the wake to that one; but that one may have woken the waker already,
/// before whatever the second is for, and the poller, back and registered with no write, waits
/// for a wake that never comes. The pool's finisher is the scheduler's one thread. A slot with
/// many wakers wants the crate's `SharedWaker`.
///
/// ## The hold
///
/// [`wake`] runs the waker's `wake_by_ref` while it holds `Waking`, where taking the waker out
/// first held it for two instructions. For as long as that call runs, a registration that has to
/// write finds the slot held and wakes its own waker instead of storing it, and a [`take`] finds
/// it held and leaves the waker in place. A thread's unpark is a futex call, some microseconds,
/// and a task polled again at once meanwhile goes round once per poll until the wake returns. So
/// a waker must not poll inline from its `wake_by_ref` a task that registers in this slot, nor
/// poll again inline a task it woke during that poll: the wake would never return, and the
/// finisher with it. tokio, the std drivers here and the `futures` executors poll from a queue,
/// never inline.
///
/// [`register`]: AtomicWaker::register
/// [`wake`]: AtomicWaker::wake
/// [`take`]: AtomicWaker::take
pub struct AtomicWaker {
    state: AtomicU8,
    waker: UnsafeCell<Option<Waker>>,
}

// SAFETY: the slot is written only by whoever holds `Registering` or `Waking` exclusively,
// which the compare-and-swaps below arrange, and read without either only by the one poller,
// after every write by the `unsafe` contracts of `register` and `take`; `Waker` is
// `Send + Sync`.
unsafe impl Send for AtomicWaker {}
unsafe impl Sync for AtomicWaker {}

impl AtomicWaker {
    #[cfg(not(loom))]
    pub const fn new() -> AtomicWaker {
        AtomicWaker {
            state: AtomicU8::new(Attendance::Idle.discriminant()),
            waker: UnsafeCell::new(None),
        }
    }

    #[cfg(loom)]
    pub fn new() -> AtomicWaker {
        AtomicWaker {
            state: AtomicU8::new(Attendance::Idle.discriminant()),
            waker: UnsafeCell::new(None),
        }
    }

    pub fn load(&self) -> Attendance {
        Attendance::from_bits(self.state.load(Ordering::Acquire))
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
    /// - no other `register` and no [`take`](AtomicWaker::take) of this slot runs at the same
    ///   time; a [`wake`](AtomicWaker::wake) may, since it only reads;
    /// - every earlier `register` and `take` of this slot, by whoever made it, *happens before*
    ///   this call. Not overlapping it is not enough: the slot is first read with no atomic, and
    ///   nothing in the slot orders that read after an earlier write. One poller calling in
    ///   turn is ordered by its own program order, and the next poller after another by
    ///   whatever handed the slot over, as the arena's release and claim of a request index do.
    #[inline]
    pub unsafe fn register(&self, waker: &Waker) {
        // SAFETY: every write of the slot happens before this read, by the caller's promise,
        // and nothing writes it meanwhile: the caller is the only one who could, and a finisher
        // only reads it.
        let kept = self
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
        let (idle, registering) = (
            Attendance::Idle.discriminant(),
            Attendance::Registering.discriminant(),
        );
        let new = waker.clone();
        match self
            .state
            .compare_exchange(idle, registering, Ordering::Acquire, Ordering::Acquire)
            .map_err(Attendance::from_bits)
        {
            Ok(_) => {
                // SAFETY: we hold `Registering`, which keeps the finisher out of the slot:
                // a wake that arrives now records `Crossed` and leaves the slot to us.
                let old = self.waker.with_mut(|slot| unsafe { (*slot).replace(new) });
                if self
                    .state
                    .compare_exchange(registering, idle, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    // A wake crossed us, and left it to us: wake the waker we just stored. Back
                    // to idle by a swap, not a store, as `futures` does: it acquires every wake
                    // that crossed us, the ones since the compare-and-swap failed too, so the
                    // poll that this wake runs again sees what they were for. A store would
                    // leave a wake that came after the failure unacquired, and with the waker
                    // kept, the poll after registers with no atomic and could miss it.
                    self.state.swap(idle, Ordering::AcqRel);
                    waker.wake_by_ref();
                }
                drop(old);
            }
            // The finisher is mid-wake, with the old waker or none. Wake the new one now, so
            // its poll runs again and registers afresh.
            Err(Attendance::Waking) => {
                drop(new);
                waker.wake_by_ref();
            }
            // Another registration is under way: there is only ever one poller, so nothing
            // to do but let it finish.
            Err(_) => drop(new),
        }
    }

    /// Wake whoever registered, and leave them registered. By the finisher. One `fetch_or`
    /// and one `fetch_and`, and a `wake_by_ref` between them, which takes no reference to the
    /// task: the slot's is enough. The slot is held for the length of that call; see
    /// [the hold](AtomicWaker#the-hold).
    #[inline]
    pub fn wake(&self) {
        let waking = Attendance::Waking.discriminant();
        if Attendance::from_bits(self.state.fetch_or(waking, Ordering::AcqRel)) != Attendance::Idle
        {
            // A registration is under way and will see `Crossed` and wake itself, or another
            // wake already holds the slot.
            return;
        }
        // Lets go of `Waking` on the way out, even if the waker's wake panics.
        let _hold = Hold(&self.state);
        // SAFETY: we hold `Waking`, which keeps the poller from writing: a registration that
        // writes sees it and wakes its own waker instead of entering, and one that does not
        // only reads, as this does.
        self.waker.with(|slot| {
            if let Some(waker) = unsafe { &*slot } {
                waker.wake_by_ref();
            }
        });
    }

    /// Take the registered waker, if any, without waking it. One `fetch_or` and one `fetch_and`.
    ///
    /// `None` if a wake holds the slot: the waker stays registered then, for whoever takes it
    /// next, or for the next registration that replaces it.
    ///
    /// ## Safety
    ///
    /// No [`register`](AtomicWaker::register) of this slot runs at the same time: the poller is
    /// gone, or is the caller. A `register` after this must come after it, as `register` says.
    #[inline]
    pub unsafe fn take(&self) -> Option<Waker> {
        let waking = Attendance::Waking.discriminant();
        match Attendance::from_bits(self.state.fetch_or(waking, Ordering::AcqRel)) {
            Attendance::Idle => {
                // SAFETY: we hold `Waking`, which keeps any finisher out, and the caller
                // promises no poller reads the slot meanwhile.
                let waker = self.waker.with_mut(|slot| unsafe { (*slot).take() });
                self.state.fetch_and(!waking, Ordering::Release);
                waker
            }
            // A wake holds the slot, or, against the contract, a registration is under way,
            // which will see `Crossed` and wake itself.
            _ => None,
        }
    }
}

/// ## Shared Waker
///
/// A waker slot any number of wakers may wake at once: one poller, many finishers. Each
/// [`wake`](SharedWaker::wake) takes the waker out under the `Waking` bit, lets go, and only
/// then wakes it, by value, so the slot is held for two instructions, never for the waker's
/// own code. A wake that finds another under way does nothing: that one has the waker, and has
/// not woken it yet, so whatever the second wake is for comes before the wake that reaches the
/// poller. The poller registers with one compare-and-swap in and one out, every time, since a
/// wake may write the slot whenever the poller is not in it; a waker of the same task found
/// there is kept, and a wake that crosses the registration is done by the registrar. The
/// protocol `futures` uses, and this crate's [`AtomicWaker`] used before it woke in place.
///
/// For the tokio driver, whose wakers are every producer whose ring finds the scheduler
/// parked, and the host that stops it.
#[cfg(any(feature = "tokio", test))]
pub(crate) struct SharedWaker {
    state: AtomicU8,
    waker: UnsafeCell<Option<Waker>>,
}

// SAFETY: the slot is only touched by whoever holds `Registering` or `Waking` exclusively,
// which the compare-and-swaps below arrange, and `Waker` is `Send + Sync`.
#[cfg(any(feature = "tokio", test))]
unsafe impl Send for SharedWaker {}
#[cfg(any(feature = "tokio", test))]
unsafe impl Sync for SharedWaker {}

#[cfg(any(feature = "tokio", test))]
impl SharedWaker {
    pub(crate) fn new() -> SharedWaker {
        SharedWaker {
            state: AtomicU8::new(Attendance::Idle.discriminant()),
            waker: UnsafeCell::new(None),
        }
    }

    /// Register `waker` as the one to wake, replacing any other. By the one poller.
    ///
    /// If a wake is in progress, the new waker is woken at once instead, so the poll that
    /// registered it runs again and sees what the wake was for.
    #[inline]
    pub(crate) fn register(&self, waker: &Waker) {
        let (idle, registering) = (
            Attendance::Idle.discriminant(),
            Attendance::Registering.discriminant(),
        );
        match self
            .state
            .compare_exchange(idle, registering, Ordering::Acquire, Ordering::Acquire)
            .map_err(Attendance::from_bits)
        {
            Ok(_) => {
                // SAFETY: we hold `Registering`, which keeps the finishers out of the slot:
                // a wake that arrives now records `Crossed` and leaves the slot to us.
                self.waker.with_mut(|slot| unsafe {
                    let slot = &mut *slot;
                    match slot {
                        Some(have) if have.will_wake(waker) => {}
                        _ => *slot = Some(waker.clone()),
                    }
                });
                if self
                    .state
                    .compare_exchange(registering, idle, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    // A wake crossed us. The slot is still ours: take the waker and wake it.
                    // SAFETY: as above; the finisher backed off on seeing `Registering`.
                    let waker = self.waker.with_mut(|slot| unsafe { (*slot).take() });
                    // A swap, not a store: it acquires every wake that crossed us, so the poll
                    // this wake runs again sees what they were for. See `AtomicWaker::replace`.
                    self.state.swap(idle, Ordering::AcqRel);
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                }
            }
            // A finisher is mid-take, with the old waker or none. Wake the new one now, so
            // its poll runs again and registers afresh.
            Err(Attendance::Waking) => waker.wake_by_ref(),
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
        let waking = Attendance::Waking.discriminant();
        match Attendance::from_bits(self.state.fetch_or(waking, Ordering::AcqRel)) {
            Attendance::Idle => {
                // SAFETY: we hold `Waking`, which keeps the poller out: a registration that
                // arrives now sees it and wakes its own waker instead of entering.
                let waker = self.waker.with_mut(|slot| unsafe { (*slot).take() });
                self.state.fetch_and(!waking, Ordering::Release);
                waker
            }
            // A registration is under way and will see `Crossed` and wake itself, or another
            // wake already holds the slot, and the waker.
            _ => None,
        }
    }
}

/// The finisher's hold on the slot, let go when dropped: one `fetch_and`.
struct Hold<'a>(&'a AtomicU8);

impl Drop for Hold<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0
            .fetch_and(!Attendance::Waking.discriminant(), Ordering::Release);
    }
}

impl Default for AtomicWaker {
    fn default() -> AtomicWaker {
        AtomicWaker::new()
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
    fn attendance_is_closed_under_or() {
        for (i, state) in Attendance::ALL.iter().enumerate() {
            assert_eq!(state.index(), i);
            assert_eq!(
                Attendance::try_from_discriminant(state.discriminant()),
                Some(*state)
            );
        }
        assert_eq!(Attendance::try_from_discriminant(0b100), None);
        assert!(Attendance::Crossed.registering() && Attendance::Crossed.waking());
        assert_eq!(
            Attendance::Registering.record(Attendance::Waking),
            Attendance::Crossed
        );
    }

    #[test]
    fn wakes_after_a_registration_and_keeps_the_waker() {
        let slot = AtomicWaker::new();
        let (counter, waker) = counting();
        slot.wake();
        assert_eq!(woken(&counter), 0, "nobody registered");
        // SAFETY: one poller, this thread.
        unsafe {
            slot.register(&waker);
            slot.register(&waker);
        }
        assert_eq!(slot.load(), Attendance::Idle);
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
        let slot = AtomicWaker::new();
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
        slot.state
            .store(Attendance::Waking.discriminant(), Ordering::Release);
        if !cfg!(miri) {
            // SAFETY: as above.
            unsafe { slot.register(&first_waker) };
            assert_eq!(
                (woken(&first), slot.load()),
                (0, Attendance::Waking),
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
        slot.state
            .store(Attendance::Idle.discriminant(), Ordering::Release);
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
        let slot = AtomicWaker::new();
        let (counter, waker) = counting();
        // The finisher is mid-wake.
        slot.state
            .store(Attendance::Waking.discriminant(), Ordering::Release);
        // SAFETY: one poller, this thread.
        unsafe { slot.register(&waker) };
        assert_eq!(woken(&counter), 1, "woken rather than stored");
        assert_eq!(
            slot.load(),
            Attendance::Waking,
            "the finisher still holds the slot"
        );
        assert_eq!(Arc::strong_count(&counter), 2, "the clone given back");
        slot.state
            .store(Attendance::Idle.discriminant(), Ordering::Release);
        // SAFETY: as above.
        assert!(unsafe { slot.take() }.is_none(), "nothing was stored");
    }

    /// A take while a wake holds the slot takes nothing and leaves the waker where it is; once
    /// the wake lets go, the waker comes out.
    #[test]
    fn a_take_during_a_wake_leaves_the_waker() {
        let slot = AtomicWaker::new();
        let (counter, waker) = counting();
        // SAFETY: one poller, this thread, which takes too.
        unsafe { slot.register(&waker) };
        assert_eq!(Arc::strong_count(&counter), 3, "one clone in the slot");
        // A finisher is mid-wake.
        slot.state
            .store(Attendance::Waking.discriminant(), Ordering::Release);
        // SAFETY: as above.
        assert!(unsafe { slot.take() }.is_none(), "held: nothing taken");
        assert_eq!(Arc::strong_count(&counter), 3, "and the waker stays");
        slot.state
            .store(Attendance::Idle.discriminant(), Ordering::Release);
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
        let slot = AtomicWaker::new();
        let waker = fragile(&PANICS);
        // SAFETY: one poller, this thread.
        assert!(catch_unwind(AssertUnwindSafe(|| unsafe { slot.register(&waker) })).is_err());
        assert_eq!(slot.load(), Attendance::Idle, "not wedged");
        let (counter, other) = counting();
        // SAFETY: as above.
        unsafe { slot.register(&other) };
        slot.wake();
        assert_eq!(woken(&counter), 1);
    }

    #[test]
    fn a_wake_that_panics_lets_go_of_the_slot() {
        static PANICS: AtomicBool = AtomicBool::new(false);
        let slot = AtomicWaker::new();
        // SAFETY: one poller, this thread.
        unsafe { slot.register(&fragile(&PANICS)) };
        PANICS.store(true, Ordering::Release);
        assert!(catch_unwind(AssertUnwindSafe(|| slot.wake())).is_err());
        assert_eq!(slot.load(), Attendance::Idle, "not wedged");
        PANICS.store(false, Ordering::Release);
        let (counter, other) = counting();
        // SAFETY: as above.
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
        slot.state
            .store(Attendance::Waking.discriminant(), Ordering::Release);
        slot.register(&waker);
        assert_eq!(woken(&counter), 3, "woken rather than stored");
        slot.state
            .store(Attendance::Idle.discriminant(), Ordering::Release);
        assert!(slot.take().is_none(), "nothing was stored");
    }

    /// Wakes from many threads at once, each after raising its own flag, and a poller that
    /// registers, then reads the flags, until it has seen them all: none is lost, however the
    /// wakes overlap one another and the registrations.
    #[test]
    fn a_shared_waker_loses_no_wake_among_many_wakers() {
        for _ in 0..200 {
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
            for _ in 0..200 {
                let slot = Arc::new(AtomicWaker::new());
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
                let slot = Shared::new(AtomicWaker::new());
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
            let slot = Shared::new(AtomicWaker::new());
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
    /// at all, as when wakers were kept from one claim to the next. After the l2 review's model.
    fn a_lingering_finish_and_the_next_claimer(same_task: bool, release_take: bool) {
        loom::model(move || {
            let slot = Shared::new(AtomicWaker::new());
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
    /// came after its registration. With wakes that may overlap, the in-place slot can lose
    /// one: the first wakes the poller in place and still holds the slot when the second comes,
    /// which leaves the wake to it, after the poller, back and registered with no write, has
    /// read the second flag unset. Loom finds the wait that never ends. So the in-place slot
    /// asks one finisher at a time, and a slot with many wakers is a [`SharedWaker`], which
    /// passes the same model.
    fn two_wakers_and_a_poller(shared: bool) {
        loom::model(move || {
            enum Slot {
                InPlace(AtomicWaker),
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
                Slot::InPlace(AtomicWaker::new())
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

    #[test]
    #[should_panic]
    fn loom_overlapping_wakes_of_an_in_place_waker_can_lose_one() {
        two_wakers_and_a_poller(false);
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
