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
