//! A cell handed from one party to another. The submitter puts a payload and the runner takes
//! it, or a caller that leads the group reads it where it lies; the runner puts a response and the
//! callers read it in place, until the last of them takes it or drops it. Nobody waits on it:
//! the request word's lifecycle says whose turn it is, and the cell's state catches a party out
//! of turn.

use core::mem::MaybeUninit;

use crate::{
    bitfield::bitfield,
    sync::{
        AtomicU8,
        Ordering,
        UnsafeCell,
    },
};

/// Whose the cell is right now. A state machine rather than a bit field: every move is one
/// compare-and-swap that only the party in turn can win.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum HandoffState {
    /// Nothing in it.
    Empty = 0,
    /// The giver is writing.
    Filling = 1,
    /// Something in it, waiting to be taken.
    Full = 2,
    /// The consumer is reading.
    Busy = 3,
    /// Something in it, lent out to be read where it lies: it is never taken now, only
    /// dropped, by whoever clears the cell once nobody can be reading.
    Lent = 4,
}

bitfield!(HandoffState {
    Empty,
    Filling,
    Full,
    Busy,
    Lent
});

impl HandoffState {
    /// The state in the low three bits of `bits`. Every value reads as one, so this cannot
    /// fail, and a cell's state, only ever stored from one, decodes with no check.
    #[inline(always)]
    pub const fn from_bits(bits: u8) -> HandoffState {
        match bits & 0b111 {
            0 => HandoffState::Empty,
            1 => HandoffState::Filling,
            2 => HandoffState::Full,
            3 => HandoffState::Busy,
            _ => HandoffState::Lent,
        }
    }
}

/// Every state is its own three bits.
const _: () = {
    let mut i = 0;
    while i < HandoffState::ALL.len() {
        let state = HandoffState::ALL[i];
        assert!(
            HandoffState::from_bits(state.discriminant()).discriminant() == state.discriminant(),
            "a state decodes to itself"
        );
        i += 1;
    }
};

/// [`put`] is one compare-and-swap in and one store out; so is [`take`].
/// [`peek`] is one load, and [`lend`] one compare-and-swap. None of them loops: a party that
/// finds the cell not in the state it expects is simply told so, because by the protocol that
/// never happens.
///
/// [`put`]: Handoff::put
/// [`take`]: Handoff::take
/// [`peek`]: Handoff::peek
/// [`lend`]: Handoff::lend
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
// and `lend` alone are not by turns, and ask `T: Sync` for themselves: a payload that is taken
// need only be `Send`.
unsafe impl<T: Send> Send for Handoff<T> {}
unsafe impl<T: Send> Sync for Handoff<T> {}

impl<T> Handoff<T> {
    pub fn new() -> Handoff<T> {
        Handoff {
            state: AtomicU8::new(HandoffState::Empty.discriminant()),
            value: UnsafeCell::new(MaybeUninit::uninit()),
        }
    }

    pub fn state(&self) -> HandoffState {
        HandoffState::from_bits(self.state.load(Ordering::Acquire))
    }

    pub fn is_full(&self) -> bool {
        self.state() == HandoffState::Full
    }

    /// Put `value` in, if the cell is empty. `Err` hands it back otherwise.
    pub fn put(&self, value: T) -> Result<(), T> {
        if self
            .swing(HandoffState::Empty, HandoffState::Filling)
            .is_err()
        {
            return Err(value);
        }
        // SAFETY: we hold `Filling`; nobody else reads or writes until we store `Full`.
        self.value.with_mut(|slot| unsafe { (*slot).write(value) });
        self.state
            .store(HandoffState::Full.discriminant(), Ordering::Release);
        Ok(())
    }

    /// Put `value` in, if the cell is empty, by its one giver: one load and two stores, no
    /// compare-and-swap. `Err` hands it back otherwise.
    ///
    /// Nobody but a giver moves a cell out of `Empty`, so with one giver a load that reads
    /// `Empty` stays true until the giver's own store of `Full`, and the value is written with
    /// nobody else at it: a consumer part way through its take has not yet stored `Empty`, and one
    /// that has stored it is done with the cell, which the load acquires.
    ///
    /// ## Safety
    ///
    /// No other [`put`](Handoff::put) or `put_owned` of this cell runs at the same time.
    #[inline]
    pub(crate) unsafe fn put_owned(&self, value: T) -> Result<(), T> {
        if self.state.load(Ordering::Acquire) != HandoffState::Empty.discriminant() {
            return Err(value);
        }
        // SAFETY: empty, and only this giver can move it on, by the caller's promise.
        self.value.with_mut(|slot| unsafe { (*slot).write(value) });
        self.state
            .store(HandoffState::Full.discriminant(), Ordering::Release);
        Ok(())
    }

    /// Take the value out, if the cell is full. A cell whose value was lent is not: nothing
    /// takes a value from under a reference to it.
    pub fn take(&self) -> Option<T> {
        self.take_from(HandoffState::Full)
    }

    /// Take the value out, if the cell is in `from`, which says there is one: full, or lent.
    fn take_from(&self, from: HandoffState) -> Option<T> {
        self.swing(from, HandoffState::Busy).ok()?;
        // SAFETY: we hold `Busy`, and `from` meant the value was initialised; reading it out
        // leaves the cell uninitialised, which `Empty` records.
        let value = self
            .value
            .with_mut(|slot| unsafe { (*slot).assume_init_read() });
        self.state
            .store(HandoffState::Empty.discriminant(), Ordering::Release);
        Some(value)
    }

    // No empty line follows the example's closing fence: rustfmt does not see its opening,
    // which is in the attributes, and its versions disagree about an empty line there.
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
    /// ## Safety
    ///
    /// The cell must stay full, and untaken, for as long as the reference lives. The pool
    /// keeps that with a reader count on the request: a take happens only through
    /// [`Response::try_unwrap`](crate::pool::Response::try_unwrap), with the count at one, and
    /// an `add` to the count is made only by a holder of a claim on it, so no take can race a
    /// read.
    pub unsafe fn peek(&self) -> Option<&T>
    where
        T: Sync,
    {
        if self.state.load(Ordering::Acquire) != HandoffState::Full.discriminant() {
            return None;
        }
        // SAFETY: `Full` means initialised, and the caller promises it stays so, and untaken,
        // while the reference lives.
        Some(self.value.with(|slot| unsafe { (*slot).assume_init_ref() }))
    }

    /// [`peek`](Handoff::peek), for a caller that has already read the cell as full: no load.
    ///
    /// ## Safety
    ///
    /// As for `peek`, and the cell is full: this thread has read it so, since it held
    /// whatever keeps the cell full and untaken.
    #[inline]
    pub(crate) unsafe fn full(&self) -> &T
    where
        T: Sync,
    {
        debug_assert!(self.is_full(), "read as full by the caller");
        // SAFETY: full means initialised, and the caller promises it is, and stays so, and
        // untaken, while the reference lives.
        self.value.with(|slot| unsafe { (*slot).assume_init_ref() })
    }

    /// A reference to the value, if the cell is full, for reading it where it lies; and from
    /// then on the cell is lent: [`take`](Handoff::take) finds nothing in it, a later `lend`
    /// finds the value still, and [`clear`](Handoff::clear) drops it. One compare-and-swap. A
    /// take that came first leaves nothing to lend.
    ///
    /// Unlike [`peek`](Handoff::peek) this asks nothing of who else may take: the state rejects
    /// a consumer. It suits a cell some other party could take from at any time, as any
    /// holder of a pool can from a payload cell.
    ///
    /// ## Safety
    ///
    /// The cell must not be [cleared](Handoff::clear) or dropped while the reference lives.
    pub unsafe fn lend(&self) -> Option<&T>
    where
        T: Sync,
    {
        match self.swing(HandoffState::Full, HandoffState::Lent) {
            // SAFETY: full or lent means initialised, lent means no take moves it out, and the
            // caller promises nothing clears it while the reference lives.
            Ok(()) | Err(HandoffState::Lent) => {
                Some(self.value.with(|slot| unsafe { (*slot).assume_init_ref() }))
            }
            Err(_) => None,
        }
    }

    /// Drop whatever is in it. One load if it is empty, as a cell whose value was taken is;
    /// a take if it is full, or lent.
    #[inline]
    pub fn clear(&self) {
        let state = HandoffState::from_bits(self.state.load(Ordering::Acquire));
        if matches!(state, HandoffState::Full | HandoffState::Lent) {
            drop(self.take_from(state));
        }
    }

    /// One compare-and-swap from `from` to `to`.
    fn swing(&self, from: HandoffState, to: HandoffState) -> Result<(), HandoffState> {
        self.state
            .compare_exchange(
                from.discriminant(),
                to.discriminant(),
                Ordering::Acquire,
                Ordering::Acquire,
            )
            .map(drop)
            .map_err(HandoffState::from_bits)
    }
}

impl<T> Default for Handoff<T> {
    fn default() -> Handoff<T> {
        Handoff::new()
    }
}

impl<T> Drop for Handoff<T> {
    fn drop(&mut self) {
        let state = HandoffState::from_bits(self.state.load(Ordering::Acquire));
        if matches!(state, HandoffState::Full | HandoffState::Lent) {
            // SAFETY: full or lent means initialised, and `&mut self` means nobody else is
            // here.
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
        assert_eq!(cell.state(), HandoffState::Empty);
        assert!(cell.take().is_none());
        assert_eq!(cell.put(String::from("a")), Ok(()));
        assert!(cell.is_full());
        assert_eq!(
            cell.put(String::from("b")),
            Err(String::from("b")),
            "handed back"
        );
        // SAFETY: nothing takes it while the reference lives.
        assert_eq!(unsafe { cell.peek() }.map(String::as_str), Some("a"));
        assert_eq!(cell.take(), Some(String::from("a")));
        assert_eq!(cell.state(), HandoffState::Empty);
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
            HandoffState::Empty,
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
        assert_eq!(cell.state(), HandoffState::Empty);
    }

    #[test]
    fn a_lent_value_stays_where_it_lies_until_the_cell_is_cleared() {
        let dropped = Arc::new(());
        let cell = Handoff::new();
        // SAFETY: nothing clears the cell while a reference from here lives.
        assert!(unsafe { cell.lend() }.is_none(), "empty: nothing to lend");
        cell.put(Arc::clone(&dropped)).unwrap();
        // SAFETY: as above.
        let lent = unsafe { cell.lend() }.expect("full");
        assert_eq!(cell.state(), HandoffState::Lent);
        assert!(!cell.is_full());
        assert!(cell.take().is_none(), "nothing takes a lent value");
        assert!(
            cell.put(Arc::clone(&dropped)).is_err(),
            "nor puts one over it"
        );
        // SAFETY: as above.
        let again = unsafe { cell.lend() }.expect("lent: still there");
        assert!(core::ptr::eq(lent, again), "in place");
        assert_eq!(Arc::strong_count(&dropped), 2, "and not dropped");
        cell.clear();
        assert_eq!(cell.state(), HandoffState::Empty);
        assert_eq!(Arc::strong_count(&dropped), 1, "the clear drops it");

        // A take that came first leaves nothing to lend.
        cell.put(Arc::clone(&dropped)).unwrap();
        assert!(cell.take().is_some());
        // SAFETY: as above.
        assert!(unsafe { cell.lend() }.is_none());

        // A cell dropped with its value lent drops the value.
        let cell = Handoff::new();
        cell.put(Arc::clone(&dropped)).unwrap();
        // SAFETY: as above.
        assert!(unsafe { cell.lend() }.is_some());
        drop(cell);
        assert_eq!(Arc::strong_count(&dropped), 1);
    }

    #[test]
    fn hands_across_threads() {
        for _ in 0..if cfg!(miri) { 10 } else { 200 } {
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

    /// The one giver puts with a load while a consumer takes the value before it: the giver
    /// writes only once the consumer is done with the cell, or hands its value back.
    #[test]
    fn loom_the_one_giver_never_writes_under_a_consumer() {
        loom::model(|| {
            let cell = Arc::new(Handoff::new());
            cell.put(1u8).unwrap();
            let consumer = {
                let cell = Arc::clone(&cell);
                thread::spawn(move || cell.take())
            };
            // SAFETY: this thread is the cell's one giver.
            let put = unsafe { cell.put_owned(2u8) };
            let taken = consumer.join().unwrap();
            assert_eq!(taken, Some(1), "the take came first or found it full");
            match put {
                Ok(()) => assert_eq!(cell.take(), Some(2)),
                Err(value) => assert_eq!(value, 2, "handed back"),
            }
        });
    }

    /// A leader lends a value while someone takes it by index: one of them has it and the
    /// other finds nothing. Never a reference to a value that was taken, which the cell's
    /// access checks would catch as a read under the consumer's write.
    #[test]
    fn loom_a_take_and_a_lend_never_both_have_the_value() {
        loom::model(|| {
            let cell = Arc::new(Handoff::new());
            cell.put(7u8).unwrap();
            let consumer = {
                let cell = Arc::clone(&cell);
                thread::spawn(move || cell.take())
            };
            // SAFETY: nothing clears the cell before the reference is read, below.
            let lent = unsafe { cell.lend() }.copied();
            let taken = consumer.join().unwrap();
            assert!(lent.is_some() != taken.is_some(), "exactly one has it");
            assert_eq!(lent.or(taken), Some(7));
            if lent.is_some() {
                assert_eq!(cell.state(), HandoffState::Lent);
                // SAFETY: as above.
                assert_eq!(unsafe { cell.lend() }, Some(&7), "and it stays");
                cell.clear();
            }
            assert_eq!(cell.state(), HandoffState::Empty);
        });
    }

    /// Two threads that share a `Leader` lend the same value at once: each reads it, in place.
    #[test]
    fn loom_two_lends_both_read_the_value() {
        loom::model(|| {
            let cell = Arc::new(Handoff::new());
            cell.put(7u8).unwrap();
            let other = {
                let cell = Arc::clone(&cell);
                // SAFETY: nothing clears the cell until both have read.
                thread::spawn(move || unsafe { cell.lend() }.copied())
            };
            // SAFETY: as above.
            assert_eq!(unsafe { cell.lend() }.copied(), Some(7));
            assert_eq!(other.join().unwrap(), Some(7));
            assert_eq!(cell.state(), HandoffState::Lent);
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
