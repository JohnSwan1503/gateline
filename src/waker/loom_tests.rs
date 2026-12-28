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
