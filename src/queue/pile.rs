use std::sync::Arc;

use crate::{
    line::CachePadded,
    sync::{
        AtomicU64,
        Ordering,
    },
};

/// Set in a word whose value has another under it: its place holds that one's word.
const UNDER: u64 = 1 << 63;

/// What has ended and waits for the scheduler: a pile of `u32`s that any number of threads
/// put things on, and that the one [`Taker`] takes whole. A put is one read of the top and
/// one compare-and-swap, and a store between them when the pile is not empty. Taking the pile
/// is one swap, and each value off it that has another under it one load.
///
/// Every value is put at a place, a number that is its putter's alone until the taker has
/// handed the value over: a trip's index, say, for whoever completes the trip. The top is
/// one word, the value last put with its place, and a place holds the word that was on top
/// when its value went on, if one was. Nothing else is written, so a pile has no capacity to
/// run out of: it holds each place once at most.
///
/// No thread here can hold another up, which is why what has ended goes on a pile and not in
/// a [`Ring`](super::Ring). A putter the system takes off its processor before its
/// compare-and-swap has put nothing yet: the others go on over it, the taker takes what is
/// there, and all that waits for that thread is its own value. In a ring it would hold the
/// front, and everything behind it. The ring keeps the order things came in, which the
/// requests it carries are owed, and the pile does not: the last put is the first taken.
pub struct Pile {
    /// The value on top, in the low half, the place it was put at, plus one, above it, and
    /// [`UNDER`] if that place holds another: zero for an empty pile. Moved by a putter's
    /// compare-and-swap and by the taker's swap, and by nothing else.
    top: CachePadded<AtomicU64>,
    /// By place: the word its putter found on top, when it found one. Written by the place's
    /// putter before its compare-and-swap, and read by the taker after its swap, and only for
    /// a value put with [`UNDER`].
    places: Box<[AtomicU64]>,
}

/// The one handle that takes from a [`Pile`]. Taking takes `&mut self`, so there is exactly
/// one taker, enforced by the borrow checker rather than by convention.
pub struct Taker {
    pile: Arc<Pile>,
    /// What is left of the pile it took: the word of the next value, or zero.
    rest: u64,
}

impl Pile {
    /// A pile with `places` places, `0..places`, and its one taker.
    pub fn new(places: usize) -> (Arc<Pile>, Taker) {
        assert!(
            u32::try_from(places).is_ok_and(|places| places < 1 << 31),
            "a place and one more fit thirty-one bits"
        );
        let pile = Arc::new(Pile {
            top: CachePadded(AtomicU64::new(0)),
            places: (0..places).map(|_| AtomicU64::new(0)).collect(),
        });
        let taker = Taker {
            pile: Arc::clone(&pile),
            rest: 0,
        };
        (pile, taker)
    }

    /// How many places it has.
    #[cfg(any(test, feature = "internals"))]
    pub fn places(&self) -> usize {
        self.places.len()
    }

    /// Put `value` on, at `place`. Nobody else puts at `place` until the taker has popped this
    /// value: two puts at one place lose whatever lay under the first, or tie the pile in a
    /// loop.
    ///
    /// A value put on an empty pile is in the top word whole, and its place is neither
    /// written nor read: whoever puts it and the taker each ask for one line of memory, the
    /// top's. A value put over another costs each of them its place's line as well. With
    /// every value's place written and read, one thread putting and one taking as fast as
    /// they could read 29 ns a value against 14, and sixteen tasks submitting to four slots
    /// 680 ns a request against 663.
    ///
    /// ## Panics
    ///
    /// Panics if `place` is past the pile's places.
    #[inline]
    pub fn put(&self, place: usize, value: u32) {
        let cell = &self.places[place];
        let mine = u64::from(value) | (place as u64 + 1) << 32;
        let mut top = self.guess();
        loop {
            let word = if top == 0 {
                mine
            } else {
                cell.store(top, Ordering::Relaxed);
                mine | UNDER
            };
            // Released, for the taker's swap to acquire. Whoever takes this takes what lies
            // under it too, put by other threads, and reads their places as well: each of
            // their compare-and-swaps released its own, and every one since has carried
            // that on, as a read-modify-write does whatever its ordering.
            match self
                .top
                .compare_exchange(top, word, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(now) => top = now,
            }
        }
    }

    /// What a put takes to be on top, for its first compare-and-swap: a load.
    ///
    /// Any guess is a right one to begin with. The compare-and-swap puts a value over the
    /// top the putter took for it and over no other, and its place holds that same word; a
    /// refused one says what is on top instead. So what the load returns decides how many
    /// times a put goes round, and nothing about the pile it leaves.
    ///
    /// A load, and not a read that writes, which asks for the top's line to write twice
    /// where this asks once: 50 ns a value against 14 for the one thread putting and one
    /// taking, and 675 ns against 663 for the sixteen tasks. And not an empty pile taken on
    /// trust, with no read: a put over a value is then refused once, and a refusal costs, 61
    /// ns against 47 for a request submitted, scheduled and completed on one thread,
    /// sixty-four at a time.
    #[cfg(not(loom))]
    #[inline(always)]
    fn guess(&self) -> u64 {
        self.top.load(Ordering::Relaxed)
    }

    /// The same guess where loom can follow it, a `fetch_or` of no bits: the one instruction
    /// here that is not the one shipped. Loom goes by the last access a thread made to a
    /// word, so a load ahead of the compare-and-swap hides the compare-and-swap from every
    /// other thread's reads of the top, and the model of two putters and the taker ran 36
    /// executions with the load where it runs 328,739 with this.
    #[cfg(loom)]
    #[inline(always)]
    fn guess(&self) -> u64 {
        self.top.fetch_or(0, Ordering::Relaxed)
    }

    /// Is nothing on it, give or take the puts in flight?
    #[cfg(any(test, feature = "internals"))]
    pub fn is_empty(&self) -> bool {
        self.top.load(Ordering::Relaxed) == 0
    }
}

/// A putter caught before its compare-and-swap, for tests.
#[cfg(test)]
impl Pile {
    /// All that a put at `place` has done by then, and no more: the top it found, written in
    /// its place, if it found one. The put that follows, when the thread runs again, is
    /// [`put`](Pile::put) from the start.
    pub(crate) fn begin_put(&self, place: usize) {
        let top = self.top.load(Ordering::Relaxed);
        if top != 0 {
            self.places[place].store(top, Ordering::Relaxed);
        }
    }
}

impl Taker {
    /// Take the pile, whole: what is on it is this taker's to [`pop`](Taker::pop), and the
    /// pile is empty for whoever puts next. It does nothing while values of the last pile it
    /// took are left.
    #[inline]
    pub fn take(&mut self) {
        let pile = &*self.pile;
        // A look before the swap: a pass with nothing to retire leaves the line as it is.
        // Only a look: whoever puts rings the bell after, and the pass looked at the bell
        // before, so what this misses is rung for.
        if self.rest == 0 && pile.top.load(Ordering::Relaxed) != 0 {
            self.rest = pile.top.swap(0, Ordering::Acquire);
        }
    }

    /// The next value of the pile this taker took, the latest put first, and `None` once it
    /// has handed them all over. Nothing put since it took the pile is among them.
    ///
    /// The place a value was put at is free for the next put as this returns: what lay under
    /// it has been read already.
    #[inline]
    pub fn pop(&mut self) -> Option<u32> {
        let word = self.rest;
        if word == 0 {
            return None;
        }
        self.rest = if word & UNDER == 0 {
            0
        } else {
            let place = ((word & !UNDER) >> 32) as usize - 1;
            self.pile.places[place].load(Ordering::Relaxed)
        };
        Some(word as u32)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        collections::HashSet,
        thread,
    };

    use super::*;
    use crate::sync::AtomicU32;

    /// The next value, off a pile taken now if the last one is spent.
    fn next(taker: &mut Taker) -> Option<u32> {
        taker.take();
        taker.pop()
    }

    #[test]
    fn the_last_put_is_the_first_taken_and_a_pile_is_taken_whole() {
        let (pile, mut taker) = Pile::new(4);
        assert_eq!(pile.places(), 4);
        assert!(pile.is_empty());
        taker.take();
        assert_eq!(taker.pop(), None);
        pile.put(2, 20);
        pile.put(0, 10);
        pile.put(3, 30);
        assert!(!pile.is_empty());
        assert_eq!(taker.pop(), None, "nothing before the pile is taken");
        taker.take();
        assert!(pile.is_empty(), "taken whole");
        // What is put while a pile is being handed over waits for the next one.
        pile.put(1, 11);
        assert_eq!(taker.pop(), Some(30));
        taker.take();
        assert!(
            !pile.is_empty(),
            "and is not taken while values of the last are left"
        );
        assert_eq!(taker.pop(), Some(10));
        assert_eq!(taker.pop(), Some(20));
        assert_eq!(taker.pop(), None);
        taker.take();
        assert_eq!(taker.pop(), Some(11));
        assert_eq!(taker.pop(), None);
        assert!(pile.is_empty());
    }

    /// The scheduler pops a trip whose leader went away, hands the lead on, and the next
    /// leader ends the trip before the scheduler has popped what lay under it.
    #[test]
    fn a_place_is_free_again_once_its_value_is_popped() {
        let (pile, mut taker) = Pile::new(3);
        pile.put(0, 1);
        pile.put(1, 2);
        pile.put(2, 3);
        taker.take();
        assert_eq!(taker.pop(), Some(3));
        pile.put(2, 4);
        assert_eq!(taker.pop(), Some(2));
        pile.put(1, 5);
        assert_eq!(taker.pop(), Some(1), "what lay under them is still there");
        assert_eq!(taker.pop(), None);
        taker.take();
        assert_eq!(taker.pop(), Some(5));
        assert_eq!(taker.pop(), Some(4));
        assert_eq!(taker.pop(), None);
    }

    /// What a [`Ring`](crate::queue::Ring) cannot do: a producer there that has its ticket
    /// and has not published holds the front, and everything pushed behind it.
    #[test]
    fn a_put_caught_half_way_holds_up_nothing() {
        let (pile, mut taker) = Pile::new(4);
        // On an empty pile it has written nothing at all.
        pile.begin_put(0);
        assert!(pile.is_empty(), "nothing is put yet");
        pile.put(1, 11);
        // Over a value it has written its place.
        pile.begin_put(2);
        pile.put(3, 13);
        taker.take();
        assert_eq!(taker.pop(), Some(13));
        assert_eq!(taker.pop(), Some(11));
        assert_eq!(taker.pop(), None, "and the taker waits for nobody");
        // The threads run again. The second finds an empty pile now, and its place still
        // names the value that was on top when it first looked.
        pile.put(2, 12);
        pile.put(0, 10);
        taker.take();
        assert_eq!(taker.pop(), Some(10));
        assert_eq!(taker.pop(), Some(12));
        assert_eq!(
            taker.pop(),
            None,
            "which is not under it, and is not popped again"
        );
    }

    #[test]
    fn a_value_keeps_every_bit() {
        let (pile, mut taker) = Pile::new(2);
        pile.put(1, u32::MAX);
        pile.put(0, 0);
        taker.take();
        assert_eq!(taker.pop(), Some(0));
        assert_eq!(taker.pop(), Some(u32::MAX));
        assert_eq!(taker.pop(), None);
        // A zero at place zero, alone, is not an empty pile.
        pile.put(0, 0);
        assert!(!pile.is_empty());
        taker.take();
        assert_eq!(taker.pop(), Some(0));
        assert_eq!(taker.pop(), None);
    }

    #[test]
    #[should_panic]
    fn past_the_places_is_no_place() {
        let (pile, _taker) = Pile::new(2);
        pile.put(2, 0);
    }

    #[test]
    #[should_panic(expected = "thirty-one bits")]
    fn a_pile_has_places_a_word_can_name() {
        let _ = Pile::new(1 << 31);
    }

    /// Putters each with places of their own, putting again as soon as the taker has popped
    /// what they put: everything put is popped once.
    #[test]
    fn many_putters_and_one_taker_lose_nothing() {
        const PUTTERS: u32 = 8;
        const EACH: u32 = if cfg!(miri) { 40 } else { 20_000 };
        let (pile, mut taker) = Pile::new(PUTTERS as usize);
        let taken: Arc<[AtomicU32]> = (0..PUTTERS).map(|_| AtomicU32::new(0)).collect();
        let putters: Vec<_> = (0..PUTTERS)
            .map(|putter| {
                let (pile, taken) = (Arc::clone(&pile), Arc::clone(&taken));
                thread::spawn(move || {
                    for i in 0..EACH {
                        // Its place is its own again once the taker has popped the last.
                        while taken[putter as usize].load(Ordering::Acquire) != i {
                            thread::yield_now();
                        }
                        pile.put(putter as usize, putter << 24 | i);
                    }
                })
            })
            .collect();
        let mut seen = HashSet::new();
        while seen.len() < (PUTTERS * EACH) as usize {
            match next(&mut taker) {
                Some(value) => {
                    let (putter, i) = (value >> 24, value & 0xff_ffff);
                    assert!(seen.insert(value), "{putter}'s {i} twice");
                    assert_eq!(
                        taken[putter as usize].swap(i + 1, Ordering::AcqRel),
                        i,
                        "{putter}'s, in the order it put them"
                    );
                }
                None => thread::yield_now(),
            }
        }
        for putter in putters {
            putter.join().unwrap();
        }
        assert_eq!(next(&mut taker), None);
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::thread;

    use super::*;

    /// The next value, off a pile taken now if the last one is spent.
    fn next(taker: &mut Taker) -> Option<u32> {
        taker.take();
        taker.pop()
    }

    /// Two putters and the taker at once: everything put is popped once, whichever of them
    /// the taker's swap falls between.
    #[test]
    fn loom_what_is_put_on_a_pile_is_taken_once() {
        loom::model(|| {
            let (pile, mut taker) = Pile::new(3);
            let putters: Vec<_> = [vec![(0, 10)], vec![(1, 11), (2, 12)]]
                .into_iter()
                .map(|puts| {
                    let pile = Arc::clone(&pile);
                    thread::spawn(move || {
                        for (place, value) in puts {
                            pile.put(place, value);
                        }
                    })
                })
                .collect();
            let mut got = Vec::new();
            // Two looks while they put, and the rest once they are done.
            for _ in 0..2 {
                got.extend(next(&mut taker));
            }
            for putter in putters {
                putter.join().unwrap();
            }
            while let Some(value) = next(&mut taker) {
                got.push(value);
            }
            got.sort_unstable();
            assert_eq!(got, [10, 11, 12]);
        });
    }

    /// A place is put at again as soon as its value is popped, while the taker still holds
    /// what lay under it and another thread puts: nothing under it is lost, and nothing is
    /// popped twice. This is a trip whose leader went away, popped and led on, and ended by
    /// its next leader before the pass that popped it is over.
    #[test]
    fn loom_a_place_put_at_again_as_it_is_popped_loses_nothing_under_it() {
        loom::model(|| {
            let (pile, mut taker) = Pile::new(3);
            pile.put(0, 10);
            pile.put(1, 11);
            assert_eq!(next(&mut taker), Some(11));
            let again = {
                let pile = Arc::clone(&pile);
                thread::spawn(move || pile.put(1, 21))
            };
            let other = {
                let pile = Arc::clone(&pile);
                thread::spawn(move || pile.put(2, 12))
            };
            let mut got = vec![11];
            for _ in 0..2 {
                got.extend(next(&mut taker));
            }
            again.join().unwrap();
            other.join().unwrap();
            while let Some(value) = next(&mut taker) {
                got.push(value);
            }
            got.sort_unstable();
            assert_eq!(got, [10, 11, 12, 21]);
        });
    }

    /// A putter kept from its compare-and-swap while the value it found on top is taken,
    /// popped, and put again at the same place over another: the top is the word it found,
    /// its compare-and-swap goes through, and it is right to. Its place names the value under
    /// it, and what lies under that one is read from that one's place when the pile is taken.
    #[test]
    fn loom_a_put_over_a_value_taken_and_put_again_is_over_what_that_is_over_now() {
        loom::model(|| {
            let (pile, mut taker) = Pile::new(4);
            pile.put(0, 10);
            pile.put(1, 11);
            let slow = {
                let pile = Arc::clone(&pile);
                thread::spawn(move || pile.put(2, 12))
            };
            let mut got = Vec::new();
            while let Some(value) = next(&mut taker) {
                got.push(value);
            }
            pile.put(3, 13);
            pile.put(1, 11);
            slow.join().unwrap();
            while let Some(value) = next(&mut taker) {
                got.push(value);
            }
            got.sort_unstable();
            assert_eq!(got, [10, 11, 11, 12, 13]);
        });
    }

    /// A putter the system holds before its compare-and-swap holds nobody else: here it is a
    /// thread that has not yet run, and the other's put and the taker's pop both end without
    /// it.
    #[test]
    fn loom_a_put_under_way_holds_up_neither_another_put_nor_the_taker() {
        loom::model(|| {
            let (pile, mut taker) = Pile::new(2);
            let slow = {
                let pile = Arc::clone(&pile);
                thread::spawn(move || pile.put(0, 10))
            };
            pile.put(1, 11);
            let mut got = Vec::new();
            while let Some(value) = next(&mut taker) {
                got.push(value);
            }
            assert!(got.contains(&11), "what was put before the pop is popped");
            slow.join().unwrap();
            while let Some(value) = next(&mut taker) {
                got.push(value);
            }
            got.sort_unstable();
            assert_eq!(got, [10, 11]);
        });
    }
}
