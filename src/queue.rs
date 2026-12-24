//! What callers have submitted and the scheduler has not yet seen: an [`Entry`] per request, its
//! index and generation, by priority, in the order they came. One bounded [`Ring`] per priority,
//! with any number of producers and exactly one consumer, the scheduler.
//!
//! ## Why one consumer
//!
//! Admission is cheap next to a call, so one scheduler thread per pool has orders of
//! magnitude of headroom, and a single consumer is what makes the rings wait-free on the
//! producers' side and contention-free on the scheduler's. A push is one `fetch_add` for a
//! position and two stores. A pop is two loads and two stores with nobody to race. The pop
//! handle, [`Consumer`], takes `&mut self`, so the rule is the borrow checker's, not a
//! comment's.
//!
//! ## Promotion
//!
//! Nothing is ever removed from the middle of a ring. A promoted request is pushed again
//! into the higher ring and its entry in the lower one goes stale: when the scheduler pops
//! it, the request's word says so, already attached or more urgent than this ring, and it is
//! skipped. A ring therefore holds at most one live entry per request plus the stale ones not
//! yet swept. Sizing each ring at twice the request slab keeps it from ever filling, provided
//! the scheduler sweeps every ring each tick, which it does. Should a ring fill regardless,
//! the producer whose slot is still occupied waits for the one consumer, and the ring counts
//! the stall so that it can be seen.
//!
//! A stale entry can outlive its request, too. A pop stops at a slot whose producer has not
//! published yet, and what is behind it waits for a later tick, by when the request may be
//! finished, its index freed and claimed again. So an entry carries the request's generation
//! beside its index, and the scheduler skips one whose generation is not the node's.
//!
//! ## What has ended
//!
//! A group that is over goes back to the scheduler too, to be retired, and not through a
//! ring: a producer the system takes off its processor between its position and its stores
//! holds a ring's front, and everything pushed behind it, and what waits behind a group that
//! is over is every request finished since, each keeping its place in the table. Those go on
//! a [`Stack`], which a thread joins by one compare-and-swap and the scheduler takes whole by
//! one swap, so that no thread can hold another's up. It keeps no order, and what has ended
//! needs none.
//!
//! ## Waking the scheduler
//!
//! [`AtomicParkState`]: parked, set by the scheduler before it sleeps; notified, set by a producer
//! after it pushes. The producer whose notification finds it parked and not yet notified wakes the
//! scheduler, and a scheduler whose park finds it notified since its last look does not sleep. One
//! wake per idle period, no lost wakeups, no lock.
#![cfg_attr(feature = "internals", doc = "```")]
#![cfg_attr(not(feature = "internals"), doc = "```ignore")]
//! use gateline::{
//!     internals::{
//!         AtomicParkState,
//!         Entry,
//!         Queue,
//!     },
//!     profile::Priority,
//! };
//!
//! let (queue, mut consumer) = Queue::new(64);
//! let park_state = AtomicParkState::new();
//! let entry = |index| Entry { index, generation: 1 };
//!
//! // Callers push their requests' entries and notify the scheduler.
//! queue.push(Priority::Background, entry(7));
//! queue.push(Priority::Interactive, entry(9));
//! queue.push(Priority::Background, entry(8));
//! assert!(
//!     !park_state.notify(),
//!     "the scheduler is awake: it will see these on its next look"
//! );
//!
//! // The scheduler looks: the most urgent first, in order within a priority.
//! park_state.begin_tick();
//! assert_eq!(consumer.pop(), Some((Priority::Interactive, entry(9))));
//! assert_eq!(consumer.pop(), Some((Priority::Background, entry(7))));
//! assert_eq!(consumer.pop(), Some((Priority::Background, entry(8))));
//! assert_eq!(consumer.pop(), None);
//! assert!(
//!     park_state.park(),
//!     "nothing notified it since it looked: sleep until a producer does"
//! );
//! ```

pub mod park;
pub mod ring;
pub mod stack;

#[cfg(all(test, not(loom)))]
mod tests;

use std::sync::Arc;

pub use park::AtomicParkState;
#[cfg(any(test, feature = "internals"))]
pub use park::ParkState;
pub use ring::{
    Head,
    Ring,
};
pub use stack::{
    Stack,
    StackConsumer,
};

use crate::profile::Priority;

/// What a ring carries for a request: its index, and its
/// [generation](crate::node::Node::generation), which says which claim of the index it is. Four
/// bytes, the index in the low half, so a ring slot holds one as a `u32` and costs what it did
/// when it held an index alone.
///
/// The generation is how the scheduler tells an entry that outlived its request, its index since
/// freed and claimed again, from one of the request that holds the index now. Every claim
/// moves it on by one, so a stale entry passes for a live one only if its index is claimed
/// 65536 times, or a multiple of that, between the entry's push and its pop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    /// The request's index in the slab.
    pub index: u16,
    /// Which claim of the index the request is.
    pub generation: u16,
}

impl Entry {
    #[inline(always)]
    pub const fn to_bits(self) -> u32 {
        self.index as u32 | ((self.generation as u32) << u16::BITS)
    }

    #[inline(always)]
    pub const fn from_bits(bits: u32) -> Entry {
        Entry {
            index: bits as u16,
            generation: (bits >> u16::BITS) as u16,
        }
    }
}

/// The halves do not overlap, and an entry comes back from its bits unchanged at both ends.
const _: () = {
    let low = Entry::from_bits(
        Entry {
            index: u16::MAX,
            generation: 0,
        }
        .to_bits(),
    );
    assert!(low.index == u16::MAX && low.generation == 0);
    let high = Entry::from_bits(
        Entry {
            index: 0,
            generation: u16::MAX,
        }
        .to_bits(),
    );
    assert!(high.index == 0 && high.generation == u16::MAX);
};

/// One ring per priority. The producers' side; the one [`Consumer`] pops.
pub struct Queue {
    rings: [Arc<Ring>; 4],
}

/// The scheduler's side of a [`Queue`]: the one head of each ring.
pub struct Consumer {
    heads: [Head; 4],
}

const _: () = assert!(Priority::ALL.len() == 4, "one ring per priority");

impl Queue {
    /// Four rings of at least `capacity` slots each, and their one consumer.
    pub fn new(capacity: usize) -> (Queue, Consumer) {
        let [a, b, c, d] = [(); 4].map(|()| Ring::new(capacity));
        (
            Queue {
                rings: [a.0, b.0, c.0, d.0],
            },
            Consumer {
                heads: [a.1, b.1, c.1, d.1],
            },
        )
    }

    /// Push `entry` at the back of the ring for `priority`. One `fetch_add` and two stores.
    #[inline]
    pub fn push(&self, priority: Priority, entry: Entry) {
        self.rings[priority.index()].push(entry.to_bits());
    }

    pub fn ring(&self, priority: Priority) -> &Ring {
        &self.rings[priority.index()]
    }

    /// How many are queued across every priority, give or take the pushes in flight.
    #[cfg(any(test, feature = "internals"))]
    pub fn len(&self) -> usize {
        self.rings.iter().map(|ring| ring.len()).sum()
    }

    #[cfg(any(test, feature = "internals"))]
    pub fn is_empty(&self) -> bool {
        self.rings.iter().all(|ring| ring.is_empty())
    }

    /// How many pushes have found a ring full, across every priority.
    #[cfg(any(test, feature = "internals"))]
    pub fn stalls(&self) -> usize {
        self.rings.iter().map(|ring| ring.stalls()).sum()
    }
}

impl Consumer {
    /// The front of the most urgent ring that has one published, and which ring it is.
    #[cfg(any(test, feature = "internals"))]
    #[inline]
    pub fn pop(&mut self) -> Option<(Priority, Entry)> {
        Priority::ALL
            .into_iter()
            .rev()
            .find_map(|priority| self.pop_from(priority).map(|entry| (priority, entry)))
    }

    /// The front of the ring for `priority`, if one is published. For sweeping a lower ring,
    /// or honouring the starvation timeout.
    #[inline]
    pub fn pop_from(&mut self, priority: Priority) -> Option<Entry> {
        self.heads[priority.index()].pop().map(Entry::from_bits)
    }

    /// Open the ring for `priority` to everybody; see [`Head::open`].
    #[inline]
    pub(crate) fn open(&mut self, priority: Priority) {
        self.heads[priority.index()].open();
    }

    /// Close it again; see [`Head::close`].
    #[inline]
    pub(crate) fn close(&mut self, priority: Priority) {
        self.heads[priority.index()].close();
    }

    /// The front of the ring for `priority`, if one is published, without taking it.
    pub fn peek_from(&self, priority: Priority) -> Option<Entry> {
        self.heads[priority.index()].peek().map(Entry::from_bits)
    }

    #[cfg(any(test, feature = "internals"))]
    pub fn head(&self, priority: Priority) -> &Head {
        &self.heads[priority.index()]
    }
}
