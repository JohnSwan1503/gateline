use core::hint::spin_loop;
use std::sync::Arc;

use crate::{
    cache_padded::CachePadded,
    sync::{
        AtomicU32,
        AtomicUsize,
        Ordering,
    },
};

/// A bounded queue of `u32`s, each a request's [`Entry`](crate::queue::Entry) or a group's
/// index, with any number of producers and one consumer. A push is one `fetch_add` for a
/// position and two stores; a pop, through the one [`Head`], is two loads and two stores with
/// nobody to race. The head may also [open](Head::open) the ring to everybody for a while.
///
/// Each slot carries a sequence number. A producer with position `t` owns the slot `t / 2 mod
/// capacity` once its sequence reads `t`, writes the value, and publishes by storing `t + 1`.
/// The head at `h` takes the slot once its sequence reads `h + 1`, and frees it for the next lap
/// by storing `h + 2 * capacity`. Positions are handed out in order and published in whatever order
/// producers finish, so the head may find its slot not yet published while later ones are;
/// it reports nothing ready and the scheduler comes back.
///
/// A producer whose slot still holds an older lap has found the ring full. It cannot give its
/// position back, so it waits for the one consumer, and the ring counts the stall. Size rings so
/// that never happens; see the module docs.
///
/// Consecutive positions land on neighbouring slots on purpose. Spreading them across cache
/// lines was measured and lost: an uncontended push tripled, and the contended rows did not
/// move, because what they contend on is the position counter and the line the consumer is
/// reading, not each other's slots.
///
/// ## The open ring
///
/// The one head may [open](Head::open) the ring while it does not pop, and then anybody may take
/// what is at the front: [look](Ring::front), decide, and [claim](Ring::claim), one
/// compare-and-swap of the head's position from the one looked at. Closing it again is one
/// `fetch_and` of the same word, so whoever has not claimed by then does not. A position counts
/// in twos, and the bit that leaves says open.
///
/// Whoever claims frees the slot by a store right after. Should it be taken off its processor
/// between the two, a producer that comes round to that very slot waits for it: a whole
/// capacity of pushes later.
pub struct Ring {
    /// The next position. Producers' side.
    tail: CachePadded<AtomicUsize>,
    /// The next position to pop, and whether the ring is open. Written by the head, and while the
    /// ring is open by whoever claims.
    head: CachePadded<AtomicUsize>,
    /// How many pushes found the ring full and had to wait.
    stalls: CachePadded<AtomicUsize>,
    slots: Box<[RingSlot]>,
    mask: usize,
}

/// Beside the head's position: the ring is open.
const OPEN: usize = 1;

/// One position on.
const STEP: usize = OPEN << 1;

/// What [`Ring::front`] finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Front {
    /// The ring is not open: what is in it is the head's to pop.
    Closed,
    /// Open, and nothing at the front is published.
    Empty,
    /// Open, with this at the front.
    At(At),
}

/// The front of an open ring, for a [claim](Ring::claim).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct At {
    head: usize,
    pub value: u32,
}

struct RingSlot {
    seq: AtomicUsize,
    value: AtomicU32,
}

/// A `u32` value sits in the padding a `u16` left, so a slot is the size it was. Loom's atomics
/// are bigger, so only the shipped build is pinned.
#[cfg(not(loom))]
const _: () = assert!(
    size_of::<RingSlot>() == 2 * size_of::<usize>(),
    "a slot is a sequence and a value in two words"
);

/// The one pop handle of a [`Ring`]. Popping takes `&mut self`, so there is exactly one
/// consumer, enforced by the borrow checker rather than by convention.
pub struct Head {
    ring: Arc<Ring>,
}

impl Ring {
    /// A ring of at least `capacity` slots, rounded up to a power of two, and its one head.
    pub fn new(capacity: usize) -> (Arc<Ring>, Head) {
        let capacity = capacity.max(1).next_power_of_two();
        let slots = (0..capacity)
            .map(|seq| RingSlot {
                seq: AtomicUsize::new(seq * STEP),
                value: AtomicU32::new(0),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let ring = Arc::new(Ring {
            tail: CachePadded(AtomicUsize::new(0)),
            head: CachePadded(AtomicUsize::new(0)),
            stalls: CachePadded(AtomicUsize::new(0)),
            slots,
            mask: capacity - 1,
        });
        let head = Head {
            ring: Arc::clone(&ring),
        };
        (ring, head)
    }

    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Push `value` at the back. One `fetch_add` and two stores, unless the ring is full,
    /// in which case this waits for the consumer to free the slot and counts a stall.
    #[inline]
    pub fn push(&self, value: u32) {
        let position = self.tail.0.fetch_add(STEP, Ordering::Relaxed);
        let slot = self.slot(position);
        if slot.seq.load(Ordering::Acquire) != position {
            self.stalls.0.fetch_add(1, Ordering::Relaxed);
            while slot.seq.load(Ordering::Acquire) != position {
                spin_loop();
            }
        }
        slot.value.store(value, Ordering::Relaxed);
        slot.seq
            .store(position.wrapping_add(OPEN), Ordering::Release);
    }

    /// The slot of `position`.
    #[inline(always)]
    fn slot(&self, position: usize) -> &RingSlot {
        &self.slots[(position / STEP) & self.mask]
    }

    /// Free `slot`, whose value at `position` has been read, for the next lap. One store.
    #[inline(always)]
    fn free(&self, slot: &RingSlot, position: usize) {
        slot.seq.store(
            position.wrapping_add(self.capacity() * STEP),
            Ordering::Release,
        );
    }

    /// Look at the front of the ring, if it is open. Three loads at most.
    #[inline]
    pub fn front(&self) -> Front {
        let head = self.head.0.load(Ordering::Acquire);
        if head & OPEN == 0 {
            return Front::Closed;
        }
        let position = head & !OPEN;
        let slot = self.slot(position);
        // Published reads as the position and one, which an open head's word is.
        if slot.seq.load(Ordering::Acquire) != head {
            return Front::Empty;
        }
        Front::At(At {
            head,
            value: slot.value.load(Ordering::Relaxed),
        })
    }

    /// Take what [`front`](Ring::front) found, if it is still at the front of an open ring. One
    /// compare-and-swap and one store. `true`, and the value is the caller's alone.
    #[inline]
    pub fn claim(&self, at: At) -> bool {
        let claimed = self
            .head
            .0
            .compare_exchange(
                at.head,
                at.head.wrapping_add(STEP),
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok();
        if claimed {
            let position = at.head & !OPEN;
            self.free(self.slot(position), position);
        }
        claimed
    }

    /// How many are queued, give or take the pushes in flight.
    #[cfg(any(test, feature = "internals"))]
    pub fn len(&self) -> usize {
        self.tail
            .0
            .load(Ordering::Relaxed)
            .wrapping_sub(self.head.0.load(Ordering::Relaxed) & !OPEN)
            / STEP
    }

    #[cfg(any(test, feature = "internals"))]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How many pushes have found the ring full. Any at all means the ring is too small.
    #[cfg(any(test, feature = "internals"))]
    pub fn stalls(&self) -> usize {
        self.stalls.0.load(Ordering::Relaxed)
    }
}

/// A producer caught between its `fetch_add` and its stores, for tests.
#[cfg(test)]
impl Ring {
    /// Claim a position and publish nothing.
    pub(crate) fn claim_position(&self) -> usize {
        self.tail.0.fetch_add(STEP, Ordering::Relaxed)
    }

    /// The stores a producer with `position` would make.
    pub(crate) fn publish(&self, position: usize, value: u32) {
        let slot = self.slot(position);
        slot.value.store(value, Ordering::Relaxed);
        slot.seq
            .store(position.wrapping_add(OPEN), Ordering::Release);
    }
}

impl Head {
    #[cfg(any(test, feature = "internals"))]
    pub fn ring(&self) -> &Arc<Ring> {
        &self.ring
    }

    /// The value at the front, if it is published, without taking it.
    #[inline]
    pub fn peek(&self) -> Option<u32> {
        let position = self.ring.head.0.load(Ordering::Relaxed) & !OPEN;
        let slot = self.ring.slot(position);
        (slot.seq.load(Ordering::Acquire) == position | OPEN)
            .then(|| slot.value.load(Ordering::Relaxed))
    }

    /// Take the value at the front, if it is published. `None` means empty, or that the
    /// producer holding the front position has not published yet; either way, come back.
    #[inline]
    pub fn pop(&mut self) -> Option<u32> {
        let ring = &*self.ring;
        let position = ring.head.0.load(Ordering::Relaxed);
        debug_assert!(position & OPEN == 0, "popped from an open ring");
        let slot = ring.slot(position);
        if slot.seq.load(Ordering::Acquire) != position | OPEN {
            return None;
        }
        let value = slot.value.load(Ordering::Relaxed);
        ring.free(slot, position);
        ring.head
            .0
            .store(position.wrapping_add(STEP), Ordering::Relaxed);
        Some(value)
    }

    /// Open the ring: from here until it is [closed](Head::close), whoever likes may take what is
    /// at its front, and the head may not pop. One store.
    #[inline]
    pub fn open(&mut self) {
        let head = &self.ring.head.0;
        let position = head.load(Ordering::Relaxed);
        debug_assert!(position & OPEN == 0, "opened twice");
        head.store(position | OPEN, Ordering::Release);
    }

    /// Close the ring again: what is left in it is the head's to pop. One `fetch_and`.
    #[inline]
    pub fn close(&mut self) {
        let prior = self.ring.head.0.fetch_and(!OPEN, Ordering::AcqRel);
        debug_assert!(prior & OPEN != 0, "closed, and not open");
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::thread;

    use super::*;

    /// Two takers at an open ring of three while the head closes it and pops the rest: each value is
    /// had once, and in order by whoever has more than one.
    #[test]
    fn loom_an_open_ring_gives_each_value_once_across_its_closing() {
        loom::model(|| {
            let (ring, mut head) = Ring::new(4);
            for value in 0..3 {
                ring.push(value);
            }
            head.open();
            let taker = {
                let ring = Arc::clone(&ring);
                thread::spawn(move || {
                    let mut had = Vec::new();
                    while let Front::At(at) = ring.front() {
                        if ring.claim(at) {
                            had.push(at.value);
                        }
                    }
                    had
                })
            };
            head.close();
            let mut had = Vec::new();
            while let Some(value) = head.pop() {
                had.push(value);
            }
            let taken = taker.join().unwrap();
            assert_eq!(
                [taken, had].concat(),
                [0, 1, 2],
                "before the closing, then after"
            );
        });
    }

    /// Two producers, two pushes each, one consumer: everything arrives, in each producer's
    /// order.
    #[test]
    fn loom_fifo_per_producer() {
        loom::model(|| {
            let (ring, mut head) = Ring::new(4);
            let producers: Vec<_> = (0..2u32)
                .map(|producer| {
                    let ring = Arc::clone(&ring);
                    thread::spawn(move || {
                        ring.push(producer * 2);
                        ring.push(producer * 2 + 1);
                    })
                })
                .collect();
            let mut got = Vec::new();
            while got.len() < 4 {
                match head.pop() {
                    Some(value) => got.push(value),
                    None => thread::yield_now(),
                }
            }
            for producer in producers {
                producer.join().unwrap();
            }
            let first: Vec<u32> = got.iter().copied().filter(|v| *v < 2).collect();
            let second: Vec<u32> = got.iter().copied().filter(|v| *v >= 2).collect();
            assert_eq!(first, [0, 1]);
            assert_eq!(second, [2, 3]);
            assert!(head.pop().is_none());
        });
    }
}
