//! A cell handed from one party to another. The submitter puts a payload and the runner takes
//! it; the runner puts an answer and the callers read it in place, until the last of them
//! takes it or drops it. Nobody waits on it: the request word's lifecycle says whose turn it
//! is, and the cell's state catches a party out of turn.

use core::mem::MaybeUninit;

use crate::sync::{
    AtomicU8,
    Ordering,
    UnsafeCell,
};

/// ## Hand
///
/// Whose the cell is right now. A state machine rather than a bit lane: every move is one
/// compare-and-swap that only the party in turn can win.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Hand {
    /// Nothing in it.
    Empty = 0,
    /// The giver is writing.
    Filling = 1,
    /// Something in it, waiting to be taken.
    Full = 2,
    /// The taker is reading.
    Busy = 3,
}

impl Hand {
    pub const ALL: [Hand; 4] = [Hand::Empty, Hand::Filling, Hand::Full, Hand::Busy];

    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant() as usize
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Hand> {
        match bits {
            0 => Some(Hand::Empty),
            1 => Some(Hand::Filling),
            2 => Some(Hand::Full),
            3 => Some(Hand::Busy),
            _ => None,
        }
    }

    /// The hand in the low two bits of `bits`. Every two-bit value is one, so this cannot
    /// fail, and a cell's state, only ever stored from a hand, decodes with no check.
    #[inline(always)]
    pub const fn from_bits(bits: u8) -> Hand {
        match bits & 0b11 {
            0 => Hand::Empty,
            1 => Hand::Filling,
            2 => Hand::Full,
            _ => Hand::Busy,
        }
    }
}

/// Every hand is its own two bits.
const _: () = {
    let mut i = 0;
    while i < Hand::ALL.len() {
        let hand = Hand::ALL[i];
        assert!(
            Hand::from_bits(hand.discriminant()).discriminant() == hand.discriminant(),
            "a hand decodes to itself"
        );
        i += 1;
    }
};

/// ## Handoff
///
/// [`put`] is one compare-and-swap in and one store out; so are [`take`] and [`with`].
/// [`peek`] is one load. None of them loops: a party that finds the cell not in the state it
/// expects is simply told so, because by the protocol that never happens.
///
/// [`put`]: Handoff::put
/// [`take`]: Handoff::take
/// [`with`]: Handoff::with
/// [`peek`]: Handoff::peek
///
/// The state comes first in memory, so a cell whose value runs past a cache line keeps its
/// state on the line where the cell starts, which in the pool is the line its request's node
/// is on.
#[repr(C)]
pub struct Handoff<T> {
    state: AtomicU8,
    value: UnsafeCell<MaybeUninit<T>>,
}

// SAFETY: the value is only touched by whoever won the compare-and-swap into `Filling` or
// `Busy`, which is one party at a time, so sharing the cell is sharing a `T` by turns. `peek`
// alone is not by turns, and asks `T: Sync` for itself: a payload cell never peeks, and a
// payload need only be `Send`.
unsafe impl<T: Send> Send for Handoff<T> {}
unsafe impl<T: Send> Sync for Handoff<T> {}

impl<T> Handoff<T> {
    #[cfg(not(loom))]
    pub const fn new() -> Handoff<T> {
        Handoff {
            state: AtomicU8::new(Hand::Empty.discriminant()),
            value: UnsafeCell::new(MaybeUninit::uninit()),
        }
    }

    #[cfg(loom)]
    pub fn new() -> Handoff<T> {
        Handoff {
            state: AtomicU8::new(Hand::Empty.discriminant()),
            value: UnsafeCell::new(MaybeUninit::uninit()),
        }
    }

    pub fn state(&self) -> Hand {
        Hand::from_bits(self.state.load(Ordering::Acquire))
    }

    pub fn is_full(&self) -> bool {
        self.state() == Hand::Full
    }

    /// Put `value` in, if the cell is empty. `Err` hands it back otherwise.
    pub fn put(&self, value: T) -> Result<(), T> {
        if self.swing(Hand::Empty, Hand::Filling).is_err() {
            return Err(value);
        }
        // SAFETY: we hold `Filling`; nobody else reads or writes until we store `Full`.
        self.value.with_mut(|slot| unsafe { (*slot).write(value) });
        self.state
            .store(Hand::Full.discriminant(), Ordering::Release);
        Ok(())
    }

    /// Put `value` in, if the cell is empty, by its one giver: one load and two stores, no
    /// compare-and-swap. `Err` hands it back otherwise.
    ///
    /// Nobody but a giver moves a cell out of `Empty`, so with one giver a load that reads
    /// `Empty` stays true until the giver's own store of `Full`, and the value is written with
    /// nobody else at it: a taker part way through its take has not yet stored `Empty`, and one
    /// that has stored it is done with the cell, which the load acquires.
    ///
    /// ## Safety
    ///
    /// No other [`put`](Handoff::put) or `put_owned` of this cell runs at the same time.
    #[inline]
    pub(crate) unsafe fn put_owned(&self, value: T) -> Result<(), T> {
        if self.state.load(Ordering::Acquire) != Hand::Empty.discriminant() {
            return Err(value);
        }
        // SAFETY: empty, and only this giver can move it on, by the caller's promise.
        self.value.with_mut(|slot| unsafe { (*slot).write(value) });
        self.state
            .store(Hand::Full.discriminant(), Ordering::Release);
        Ok(())
    }

    /// Take the value out, if the cell is full.
    pub fn take(&self) -> Option<T> {
        self.swing(Hand::Full, Hand::Busy).ok()?;
        // SAFETY: we hold `Busy`, and `Full` meant the value was initialised; reading it out
        // leaves the cell uninitialised, which `Empty` records.
        let value = self
            .value
            .with_mut(|slot| unsafe { (*slot).assume_init_read() });
        self.state
            .store(Hand::Empty.discriminant(), Ordering::Release);
        Some(value)
    }

    /// Look at the value, if the cell is full, and leave it there.
    pub fn with<R>(&self, f: impl FnOnce(&T) -> R) -> Option<R> {
        self.swing(Hand::Full, Hand::Busy).ok()?;
        // SAFETY: we hold `Busy`, and `Full` meant the value was initialised.
        let result = self
            .value
            .with(|slot| f(unsafe { (*slot).assume_init_ref() }));
        self.state
            .store(Hand::Full.discriminant(), Ordering::Release);
        Some(result)
    }

    /// A reference to the value, if the cell is full, for reading it in place. One load.
    /// Readers on different threads hold one each, at once, hence `T: Sync`; a `Cell` does
    /// not compile:
    #[cfg_attr(feature = "internals", doc = "```compile_fail,E0277")]
    #[cfg_attr(not(feature = "internals"), doc = "```ignore")]
    /// use std::cell::Cell;
    ///
    /// use gateline::internals::Handoff;
    ///
    /// let cell = Handoff::<Cell<u64>>::new();
    /// // SAFETY: nothing takes from the cell.
    /// let _ = unsafe { cell.peek() };
    /// ```
    /// 
    /// ## Safety
    ///
    /// The cell must stay full, and untaken, for as long as the reference lives. The pool
    /// keeps that with a reader count on the request: a take happens only through
    /// [`Answer::try_unwrap`](crate::pool::Answer::try_unwrap), with the count at one, and
    /// an `add` to the count is made only by a holder of a claim on it, so no take can race a
    /// read. A [`with`](Handoff::with) in progress reads as empty here; nothing uses `with` on
    /// a cell that readers share.
    pub unsafe fn peek(&self) -> Option<&T>
    where
        T: Sync,
    {
        if self.state.load(Ordering::Acquire) != Hand::Full.discriminant() {
            return None;
        }
        // SAFETY: `Full` means initialised, and the caller promises it stays so, and untaken,
        // while the reference lives.
        Some(self.value.with(|slot| unsafe { (*slot).assume_init_ref() }))
    }

    /// Drop whatever is in it. One load if it is empty, as a cell whose value was taken is;
    /// a [`take`](Handoff::take) if it is full.
    #[inline]
    pub fn clear(&self) {
        if self.state.load(Ordering::Acquire) == Hand::Full.discriminant() {
            drop(self.take());
        }
    }

    /// One compare-and-swap from `from` to `to`.
    fn swing(&self, from: Hand, to: Hand) -> Result<(), Hand> {
        self.state
            .compare_exchange(
                from.discriminant(),
                to.discriminant(),
                Ordering::Acquire,
                Ordering::Acquire,
            )
            .map(drop)
            .map_err(Hand::from_bits)
    }
}

impl<T> Default for Handoff<T> {
    fn default() -> Handoff<T> {
        Handoff::new()
    }
}

impl<T> Drop for Handoff<T> {
    fn drop(&mut self) {
        if self.state.load(Ordering::Acquire) == Hand::Full.discriminant() {
            // SAFETY: `Full` means initialised, and `&mut self` means nobody else is here.
            self.value
                .with_mut(|slot| unsafe { (*slot).assume_init_drop() });
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        sync::Arc,
        thread,
    };

    use super::*;

    #[test]
    fn put_then_take_then_empty() {
        let cell = Handoff::new();
        assert_eq!(cell.state(), Hand::Empty);
        assert!(cell.take().is_none());
        assert_eq!(cell.put(String::from("a")), Ok(()));
        assert!(cell.is_full());
        assert_eq!(
            cell.put(String::from("b")),
            Err(String::from("b")),
            "handed back"
        );
        assert_eq!(cell.with(|s| s.len()), Some(1));
        assert!(cell.is_full(), "with leaves it there");
        // SAFETY: nothing takes it while the reference lives.
        assert_eq!(unsafe { cell.peek() }.map(String::as_str), Some("a"));
        assert_eq!(cell.take(), Some(String::from("a")));
        assert_eq!(cell.state(), Hand::Empty);
        assert_eq!(cell.with(|s: &String| s.len()), None);
        // SAFETY: as above.
        assert_eq!(unsafe { cell.peek() }, None, "empty: nothing to see");
    }

    #[test]
    fn the_one_giver_puts_with_a_load() {
        let cell = Handoff::new();
        // SAFETY: this thread is the cell's one giver.
        assert_eq!(unsafe { cell.put_owned(String::from("a")) }, Ok(()));
        assert!(cell.is_full());
        // SAFETY: as above.
        assert_eq!(
            unsafe { cell.put_owned(String::from("b")) },
            Err(String::from("b")),
            "full: handed back"
        );
        assert_eq!(cell.take(), Some(String::from("a")));
        cell.clear();
        assert_eq!(
            cell.state(),
            Hand::Empty,
            "clearing an empty cell is a load"
        );
        // SAFETY: as above.
        assert_eq!(unsafe { cell.put_owned(String::from("c")) }, Ok(()));
        assert_eq!(cell.take(), Some(String::from("c")));
    }

    #[test]
    fn a_full_cell_drops_its_value() {
        let dropped = Arc::new(());
        let cell = Handoff::new();
        cell.put(Arc::clone(&dropped)).unwrap();
        assert_eq!(Arc::strong_count(&dropped), 2);
        drop(cell);
        assert_eq!(Arc::strong_count(&dropped), 1);
        let cell = Handoff::new();
        cell.put(Arc::clone(&dropped)).unwrap();
        cell.clear();
        assert_eq!(Arc::strong_count(&dropped), 1);
        assert_eq!(cell.state(), Hand::Empty);
    }

    #[test]
    fn hands_across_threads() {
        for _ in 0..200 {
            let cell = Arc::new(Handoff::new());
            let giver = {
                let cell = Arc::clone(&cell);
                thread::spawn(move || cell.put(vec![1u8, 2, 3]).is_ok())
            };
            let mut got = None;
            while got.is_none() {
                got = cell.take();
                thread::yield_now();
            }
            assert!(giver.join().unwrap());
            assert_eq!(got, Some(vec![1, 2, 3]));
        }
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::{
        sync::Arc,
        thread,
    };

    use super::*;

    /// The one giver puts with a load while a taker takes the value before it: the giver
    /// writes only once the taker is done with the cell, or hands its value back.
    #[test]
    fn loom_the_one_giver_never_writes_under_a_taker() {
        loom::model(|| {
            let cell = Arc::new(Handoff::new());
            cell.put(1u8).unwrap();
            let taker = {
                let cell = Arc::clone(&cell);
                thread::spawn(move || cell.take())
            };
            // SAFETY: this thread is the cell's one giver.
            let put = unsafe { cell.put_owned(2u8) };
            let taken = taker.join().unwrap();
            assert_eq!(taken, Some(1), "the take came first or found it full");
            match put {
                Ok(()) => assert_eq!(cell.take(), Some(2)),
                Err(value) => assert_eq!(value, 2, "handed back"),
            }
        });
    }

    /// A put races a take: the value is handed over exactly once.
    #[test]
    fn loom_hands_once() {
        loom::model(|| {
            let cell = Arc::new(Handoff::new());
            let giver = {
                let cell = Arc::clone(&cell);
                thread::spawn(move || cell.put(7u8).is_ok())
            };
            let mut got = None;
            while got.is_none() {
                got = cell.take();
                thread::yield_now();
            }
            assert!(giver.join().unwrap());
            assert_eq!(got, Some(7));
            assert!(cell.take().is_none());
        });
    }
}
