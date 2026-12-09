use std::sync::Arc;

use crate::{
    cache_padded::CachePadded,
    sync::{
        AtomicU64,
        Ordering,
    },
};

/// Set in a word whose value has another under it: its place holds that one's word.
const UNDER: u64 = 1 << 63;

/// What has ended and waits for the scheduler: a stack of `u32`s that any number of threads
/// put things on, and that the one [`StackConsumer`] takes whole. A put is one read of the top and
/// one compare-and-swap, and a store between them when the stack is not empty. Taking the stack
/// is one swap, and each value off it that has another under it one load.
///
/// Every value is put at a place, a number that is its pusher's alone until the consumer has
/// handed the value over: a group's index, say, for whoever completes the group. The top is
/// one word, the value last put with its place, and a place holds the word that was on top
/// when its value went on, if one was. Nothing else is written, so a stack has no capacity to
/// run out of: it holds each place once at most.
///
/// No thread here can hold another up, which is why what has ended goes on a stack and not in
/// a [`Ring`](super::Ring). A pusher the system takes off its processor before its
/// compare-and-swap has put nothing yet: the others go on over it, the consumer takes what is
/// there, and all that waits for that thread is its own value. In a ring it would hold the
/// front, and everything behind it. The ring keeps the order things came in, which the
/// requests it carries are owed, and the stack does not: the last put is the first taken.
pub struct Stack {
    /// The value on top, in the low half, the place it was put at, plus one, above it, and
    /// [`UNDER`] if that place holds another: zero for an empty stack. Moved by a pusher's
    /// compare-and-swap and by the consumer's swap, and by nothing else.
    top: CachePadded<AtomicU64>,
    /// By place: the word its pusher found on top, when it found one. Written by the place's
    /// pusher before its compare-and-swap, and read by the consumer after its swap, and only for
    /// a value put with [`UNDER`].
    places: Box<[AtomicU64]>,
}

/// The one handle that takes from a [`Stack`]. Taking takes `&mut self`, so there is exactly
/// one consumer, enforced by the borrow checker rather than by convention.
pub struct StackConsumer {
    stack: Arc<Stack>,
    /// What is left of the stack it took: the word of the next value, or zero.
    rest: u64,
}

impl Stack {
    /// A stack with `places` places, `0..places`, and its one consumer.
    pub fn new(places: usize) -> (Arc<Stack>, StackConsumer) {
        assert!(
            u32::try_from(places).is_ok_and(|places| places < 1 << 31),
            "a place and one more fit thirty-one bits"
        );
        let stack = Arc::new(Stack {
            top: CachePadded(AtomicU64::new(0)),
            places: (0..places).map(|_| AtomicU64::new(0)).collect(),
        });
        let consumer = StackConsumer {
            stack: Arc::clone(&stack),
            rest: 0,
        };
        (stack, consumer)
    }

    /// How many places it has.
    #[cfg(any(test, feature = "internals"))]
    pub fn places(&self) -> usize {
        self.places.len()
    }

    /// Put `value` on, at `place`. Nobody else puts at `place` until the consumer has popped this
    /// value: two puts at one place lose whatever lay under the first, or tie the stack in a
    /// loop.
    ///
    /// A value put on an empty stack is in the top word whole, and its place is neither
    /// written nor read: whoever puts it and the consumer each ask for one line of memory, the
    /// top's. A value put over another costs each of them its place's line as well. With
    /// every value's place written and read, one thread putting and one taking as fast as
    /// they could read 29 ns a value against 14, and sixteen tasks submitting to four slots
    /// 680 ns a request against 663.
    ///
    /// ## Panics
    ///
    /// Panics if `place` is past the stack's places.
    #[inline]
    pub fn push(&self, place: usize, value: u32) {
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
            // Released, for the consumer's swap to acquire. Whoever takes this takes what lies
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
    /// top the pusher took for it and over no other, and its place holds that same word; a
    /// rejected one says what is on top instead. So what the load returns decides how many
    /// times a put goes round, and nothing about the stack it leaves.
    ///
    /// A load, and not a read that writes, which asks for the top's line to write twice
    /// where this asks once: 50 ns a value against 14 for the one thread putting and one
    /// taking, and 675 ns against 663 for the sixteen tasks. And not an empty stack taken on
    /// trust, with no read: a put over a value is then rejected once, and a rejection costs, 61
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
    /// other thread's reads of the top, and the model of two pushers and the consumer ran 36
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

/// A pusher caught before its compare-and-swap, for tests.
#[cfg(test)]
impl Stack {
    /// All that a put at `place` has done by then, and no more: the top it found, written in
    /// its place, if it found one. The put that follows, when the thread runs again, is
    /// [`push`](Stack::push) from the start.
    pub(crate) fn begin_push(&self, place: usize) {
        let top = self.top.load(Ordering::Relaxed);
        if top != 0 {
            self.places[place].store(top, Ordering::Relaxed);
        }
    }
}

impl StackConsumer {
    /// Take the stack, whole: what is on it is this consumer's to [`pop`](StackConsumer::pop), and
    /// the stack is empty for whoever puts next. It does nothing while values of the last stack it
    /// took are left.
    #[inline]
    pub fn take_all(&mut self) {
        let stack = &*self.stack;
        // A look before the swap: a tick with nothing to retire leaves the line as it is. Only a
        // look: whoever puts notifies the scheduler after, and the tick looked at the park state
        // before, so the scheduler is notified for what this misses.
        if self.rest == 0 && stack.top.load(Ordering::Relaxed) != 0 {
            self.rest = stack.top.swap(0, Ordering::Acquire);
        }
    }

    /// The next value of the stack this consumer took, the latest put first, and `None` once it
    /// has handed them all over. Nothing put since it took the stack is among them.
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
            self.stack.places[place].load(Ordering::Relaxed)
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

    /// The next value, off a stack taken now if the last one is spent.
    fn next(consumer: &mut StackConsumer) -> Option<u32> {
        consumer.take_all();
        consumer.pop()
    }

    #[test]
    fn the_last_put_is_the_first_taken_and_a_stack_is_taken_whole() {
        let (stack, mut consumer) = Stack::new(4);
        assert_eq!(stack.places(), 4);
        assert!(stack.is_empty());
        consumer.take_all();
        assert_eq!(consumer.pop(), None);
        stack.push(2, 20);
        stack.push(0, 10);
        stack.push(3, 30);
        assert!(!stack.is_empty());
        assert_eq!(consumer.pop(), None, "nothing before the stack is taken");
        consumer.take_all();
        assert!(stack.is_empty(), "taken whole");
        // What is put while a stack is being handed over waits for the next one.
        stack.push(1, 11);
        assert_eq!(consumer.pop(), Some(30));
        consumer.take_all();
        assert!(
            !stack.is_empty(),
            "and is not taken while values of the last are left"
        );
        assert_eq!(consumer.pop(), Some(10));
        assert_eq!(consumer.pop(), Some(20));
        assert_eq!(consumer.pop(), None);
        consumer.take_all();
        assert_eq!(consumer.pop(), Some(11));
        assert_eq!(consumer.pop(), None);
        assert!(stack.is_empty());
    }

    /// The scheduler pops a group whose leader went away, hands the lead on, and the next
    /// leader ends the group before the scheduler has popped what lay under it.
    #[test]
    fn a_place_is_free_again_once_its_value_is_popped() {
        let (stack, mut consumer) = Stack::new(3);
        stack.push(0, 1);
        stack.push(1, 2);
        stack.push(2, 3);
        consumer.take_all();
        assert_eq!(consumer.pop(), Some(3));
        stack.push(2, 4);
        assert_eq!(consumer.pop(), Some(2));
        stack.push(1, 5);
        assert_eq!(
            consumer.pop(),
            Some(1),
            "what lay under them is still there"
        );
        assert_eq!(consumer.pop(), None);
        consumer.take_all();
        assert_eq!(consumer.pop(), Some(5));
        assert_eq!(consumer.pop(), Some(4));
        assert_eq!(consumer.pop(), None);
    }

    /// What a [`Ring`](crate::queue::Ring) cannot do: a producer there that has its position
    /// and has not published holds the front, and everything pushed behind it.
    #[test]
    fn a_put_caught_half_way_holds_up_nothing() {
        let (stack, mut consumer) = Stack::new(4);
        // On an empty stack it has written nothing at all.
        stack.begin_push(0);
        assert!(stack.is_empty(), "nothing is put yet");
        stack.push(1, 11);
        // Over a value it has written its place.
        stack.begin_push(2);
        stack.push(3, 13);
        consumer.take_all();
        assert_eq!(consumer.pop(), Some(13));
        assert_eq!(consumer.pop(), Some(11));
        assert_eq!(consumer.pop(), None, "and the consumer waits for nobody");
        // The threads run again. The second finds an empty stack now, and its place still
        // names the value that was on top when it first looked.
        stack.push(2, 12);
        stack.push(0, 10);
        consumer.take_all();
        assert_eq!(consumer.pop(), Some(10));
        assert_eq!(consumer.pop(), Some(12));
        assert_eq!(
            consumer.pop(),
            None,
            "which is not under it, and is not popped again"
        );
    }

    #[test]
    fn a_value_keeps_every_bit() {
        let (stack, mut consumer) = Stack::new(2);
        stack.push(1, u32::MAX);
        stack.push(0, 0);
        consumer.take_all();
        assert_eq!(consumer.pop(), Some(0));
        assert_eq!(consumer.pop(), Some(u32::MAX));
        assert_eq!(consumer.pop(), None);
        // A zero at place zero, alone, is not an empty stack.
        stack.push(0, 0);
        assert!(!stack.is_empty());
        consumer.take_all();
        assert_eq!(consumer.pop(), Some(0));
        assert_eq!(consumer.pop(), None);
    }

    #[test]
    #[should_panic]
    fn past_the_places_is_no_place() {
        let (stack, _consumer) = Stack::new(2);
        stack.push(2, 0);
    }

    #[test]
    #[should_panic(expected = "thirty-one bits")]
    fn a_stack_has_places_a_word_can_name() {
        let _ = Stack::new(1 << 31);
    }

    /// Pushers each with places of their own, putting again as soon as the consumer has popped
    /// what they put: everything put is popped once.
    #[test]
    fn many_pushers_and_one_consumer_lose_nothing() {
        const PUSHERS: u32 = 8;
        const EACH: u32 = if cfg!(miri) { 40 } else { 20_000 };
        let (stack, mut consumer) = Stack::new(PUSHERS as usize);
        let taken: Arc<[AtomicU32]> = (0..PUSHERS).map(|_| AtomicU32::new(0)).collect();
        let pushers: Vec<_> = (0..PUSHERS)
            .map(|pusher| {
                let (stack, taken) = (Arc::clone(&stack), Arc::clone(&taken));
                thread::spawn(move || {
                    for i in 0..EACH {
                        // Its place is its own again once the consumer has popped the last.
                        while taken[pusher as usize].load(Ordering::Acquire) != i {
                            thread::yield_now();
                        }
                        stack.push(pusher as usize, pusher << 24 | i);
                    }
                })
            })
            .collect();
        let mut seen = HashSet::new();
        while seen.len() < (PUSHERS * EACH) as usize {
            match next(&mut consumer) {
                Some(value) => {
                    let (pusher, i) = (value >> 24, value & 0xff_ffff);
                    assert!(seen.insert(value), "{pusher}'s {i} twice");
                    assert_eq!(
                        taken[pusher as usize].swap(i + 1, Ordering::AcqRel),
                        i,
                        "{pusher}'s, in the order it put them"
                    );
                }
                None => thread::yield_now(),
            }
        }
        for pusher in pushers {
            pusher.join().unwrap();
        }
        assert_eq!(next(&mut consumer), None);
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::thread;

    use super::*;

    /// The next value, off a stack taken now if the last one is spent.
    fn next(consumer: &mut StackConsumer) -> Option<u32> {
        consumer.take_all();
        consumer.pop()
    }

    /// Two pushers and the consumer at once: everything put is popped once, whichever of them
    /// the consumer's swap falls between.
    #[test]
    fn loom_what_is_put_on_a_stack_is_taken_once() {
        loom::model(|| {
            let (stack, mut consumer) = Stack::new(3);
            let pushers: Vec<_> = [vec![(0, 10)], vec![(1, 11), (2, 12)]]
                .into_iter()
                .map(|puts| {
                    let stack = Arc::clone(&stack);
                    thread::spawn(move || {
                        for (place, value) in puts {
                            stack.push(place, value);
                        }
                    })
                })
                .collect();
            let mut got = Vec::new();
            // Two looks while they put, and the rest once they are done.
            for _ in 0..2 {
                got.extend(next(&mut consumer));
            }
            for pusher in pushers {
                pusher.join().unwrap();
            }
            while let Some(value) = next(&mut consumer) {
                got.push(value);
            }
            got.sort_unstable();
            assert_eq!(got, [10, 11, 12]);
        });
    }

    /// A place is put at again as soon as its value is popped, while the consumer still holds
    /// what lay under it and another thread puts: nothing under it is lost, and nothing is
    /// popped twice. This is a group whose leader went away, popped and led on, and ended by
    /// its next leader before the tick that popped it is over.
    #[test]
    fn loom_a_place_put_at_again_as_it_is_popped_loses_nothing_under_it() {
        loom::model(|| {
            let (stack, mut consumer) = Stack::new(3);
            stack.push(0, 10);
            stack.push(1, 11);
            assert_eq!(next(&mut consumer), Some(11));
            let again = {
                let stack = Arc::clone(&stack);
                thread::spawn(move || stack.push(1, 21))
            };
            let other = {
                let stack = Arc::clone(&stack);
                thread::spawn(move || stack.push(2, 12))
            };
            let mut got = vec![11];
            for _ in 0..2 {
                got.extend(next(&mut consumer));
            }
            again.join().unwrap();
            other.join().unwrap();
            while let Some(value) = next(&mut consumer) {
                got.push(value);
            }
            got.sort_unstable();
            assert_eq!(got, [10, 11, 12, 21]);
        });
    }

    /// A pusher kept from its compare-and-swap while the value it found on top is taken,
    /// popped, and put again at the same place over another: the top is the word it found,
    /// its compare-and-swap goes through, and it is right to. Its place names the value under
    /// it, and what lies under that one is read from that one's place when the stack is taken.
    #[test]
    fn loom_a_put_over_a_value_taken_and_put_again_is_over_what_that_is_over_now() {
        loom::model(|| {
            let (stack, mut consumer) = Stack::new(4);
            stack.push(0, 10);
            stack.push(1, 11);
            let slow = {
                let stack = Arc::clone(&stack);
                thread::spawn(move || stack.push(2, 12))
            };
            let mut got = Vec::new();
            while let Some(value) = next(&mut consumer) {
                got.push(value);
            }
            stack.push(3, 13);
            stack.push(1, 11);
            slow.join().unwrap();
            while let Some(value) = next(&mut consumer) {
                got.push(value);
            }
            got.sort_unstable();
            assert_eq!(got, [10, 11, 11, 12, 13]);
        });
    }

    /// A pusher the system holds before its compare-and-swap holds nobody else: here it is a
    /// thread that has not yet run, and the other's put and the consumer's pop both end without
    /// it.
    #[test]
    fn loom_a_put_under_way_holds_up_neither_another_put_nor_the_consumer() {
        loom::model(|| {
            let (stack, mut consumer) = Stack::new(2);
            let slow = {
                let stack = Arc::clone(&stack);
                thread::spawn(move || stack.push(0, 10))
            };
            stack.push(1, 11);
            let mut got = Vec::new();
            while let Some(value) = next(&mut consumer) {
                got.push(value);
            }
            assert!(got.contains(&11), "what was put before the pop is popped");
            slow.join().unwrap();
            while let Some(value) = next(&mut consumer) {
                got.push(value);
            }
            got.sort_unstable();
            assert_eq!(got, [10, 11]);
        });
    }
}
