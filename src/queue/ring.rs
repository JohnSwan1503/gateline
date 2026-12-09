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
/// nobody to race.
///
/// Each slot carries a sequence number. A producer with position `t` owns slot `t mod capacity`
/// once its sequence reads `t`, writes the value, and publishes by storing `t + 1`. The head
/// at `h` takes the slot once its sequence reads `h + 1`, and frees it for the next lap by
/// storing `h + capacity`. Positions are handed out in order and published in whatever order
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
pub struct Ring {
    /// The next position. Producers' side.
    tail: CachePadded<AtomicUsize>,
    /// The next slot to pop. Written by the head only.
    head: CachePadded<AtomicUsize>,
    /// How many pushes found the ring full and had to wait.
    stalls: CachePadded<AtomicUsize>,
    slots: Box<[RingSlot]>,
    mask: usize,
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
                seq: AtomicUsize::new(seq),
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
        let position = self.tail.0.fetch_add(1, Ordering::Relaxed);
        let slot = &self.slots[position & self.mask];
        if slot.seq.load(Ordering::Acquire) != position {
            self.stalls.0.fetch_add(1, Ordering::Relaxed);
            while slot.seq.load(Ordering::Acquire) != position {
                spin_loop();
            }
        }
        slot.value.store(value, Ordering::Relaxed);
        slot.seq.store(position.wrapping_add(1), Ordering::Release);
    }

    /// How many are queued, give or take the pushes in flight.
    #[cfg(any(test, feature = "internals"))]
    pub fn len(&self) -> usize {
        self.tail
            .0
            .load(Ordering::Relaxed)
            .wrapping_sub(self.head.0.load(Ordering::Relaxed))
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
        self.tail.0.fetch_add(1, Ordering::Relaxed)
    }

    /// The stores a producer with `position` would make.
    pub(crate) fn publish(&self, position: usize, value: u32) {
        let slot = &self.slots[position & self.mask];
        slot.value.store(value, Ordering::Relaxed);
        slot.seq.store(position.wrapping_add(1), Ordering::Release);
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
        let head = self.ring.head.0.load(Ordering::Relaxed);
        let slot = &self.ring.slots[head & self.ring.mask];
        (slot.seq.load(Ordering::Acquire) == head.wrapping_add(1))
            .then(|| slot.value.load(Ordering::Relaxed))
    }

    /// Take the value at the front, if it is published. `None` means empty, or that the
    /// producer holding the front position has not published yet; either way, come back.
    #[inline]
    pub fn pop(&mut self) -> Option<u32> {
        let ring = &*self.ring;
        let head = ring.head.0.load(Ordering::Relaxed);
        let slot = &ring.slots[head & ring.mask];
        if slot.seq.load(Ordering::Acquire) != head.wrapping_add(1) {
            return None;
        }
        let value = slot.value.load(Ordering::Relaxed);
        slot.seq
            .store(head.wrapping_add(ring.capacity()), Ordering::Release);
        ring.head.0.store(head.wrapping_add(1), Ordering::Relaxed);
        Some(value)
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::thread;

    use super::*;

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
