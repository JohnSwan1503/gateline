//! What a pool counts of itself, for whoever watches it: [`PoolMetrics`], from
//! [`Pool::metrics`](crate::Pool::metrics).
//!
//! No protocol reads a word of this. So the counters are plain `core` atomics, outside what
//! loom models, each written with a relaxed store or add and read with a relaxed load; and
//! they are kept off every line a caller with room writes. What the scheduler counts it
//! counts in fields of its own, with no atomic, and stores once at the end of a tick that
//! changed any of them, to one line that only it writes. What callers count is counted where
//! they already left the fast path: a flight ended with callers joined to it, a pool that was
//! full, work that was rejected.

use core::sync::atomic::{
    AtomicU64,
    Ordering,
};

use crate::{
    cache_padded::CachePadded,
    profile::Priority,
    slab::thread_ordinal,
    status::PoolStatus,
};

/// A pool as it stands and what it has done so far, from
/// [`Pool::metrics`](crate::Pool::metrics): for a dashboard, an alert, or a log line when
/// something is slow.
///
/// The counts are totals since the pool was made, and only grow. They are read one word at a
/// time while the pool runs, so two of them may be a moment apart, and what the scheduler
/// counts is as of the end of its last tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolMetrics {
    /// The pool's slots, the weight in flight, the floor and the exclusive state.
    pub status: PoolStatus,
    /// How many requests the pool has room for at once.
    pub max_requests: u16,
    /// How many of them are in use: requests that wait, that run, or whose callers have yet to
    /// read their responses. A permit taken with room uses none. Counted by a look over the
    /// pool's room while requests come and go, so it is near the number at any one moment, and
    /// exact in a pool at rest.
    pub requests_in_use: u16,
    /// How many groups wait for a slot at each priority, by [`Priority::index`]: a request
    /// that shares nothing is a group of one, and callers that share a key wait as one. An
    /// acquire that waits alone, with no group, is counted with them.
    pub waiting: [u16; 4],
    /// Requests that joined another request's run of the work instead of running it: they
    /// asked for a key that already waited or was in flight, or followed a request by name,
    /// to read what its leader read. Counted whatever came of the run: a request whose leader
    /// gave no response, and which asked again, is counted here and again if it joins another.
    pub coalesced: u64,
    /// Requests that joined a batch another request had begun: each was run in that batch's
    /// slot, with a response of its own.
    pub batched: u64,
    /// Requests told they were rejected: best-effort work that found no room, work the policy
    /// does not take, and work below a floor that sheds. Not requests whose callers gave up.
    pub rejected: u64,
    /// Requests told the pool was full: it had no room, or none their priority may use.
    pub full: u64,
    /// Times background work, having waited out the policy's starvation timeout, was sent
    /// ahead of interactive work that waited.
    pub starvation_promotions: u64,
    /// Drains begun for an exclusive job.
    pub exclusive_drains: u64,
    /// Drains that ran out the policy's drain timeout, so that the exclusive job went beside
    /// work still in flight.
    pub drain_timeouts: u64,
}

impl PoolMetrics {
    /// How many groups wait for a slot at `priority`.
    #[inline]
    pub const fn waiting_for(&self, priority: Priority) -> u16 {
        self.waiting[priority.index()]
    }

    /// How many groups wait for a slot, at any priority.
    #[inline]
    pub const fn total_waiting(&self) -> usize {
        self.waiting[0] as usize
            + self.waiting[1] as usize
            + self.waiting[2] as usize
            + self.waiting[3] as usize
    }
}

/// What the scheduler counts, as it last stored it: one line, which only the scheduler
/// writes, so a tick that stores takes no line from anyone but a reader of the metrics.
struct SchedulerMetrics {
    /// The groups waiting at each priority, sixteen bits each, by the priority's index.
    waiting: AtomicU64,
    coalesced: AtomicU64,
    batched: AtomicU64,
    starvation_promotions: AtomicU64,
    exclusive_drains: AtomicU64,
    drain_timeouts: AtomicU64,
}

/// What the scheduler counts, where it counts it: its own fields, with no atomic. A tick
/// stores them at its end, if they moved ([`Metrics::flush`]).
#[derive(Default)]
pub(crate) struct SchedulerCounters {
    /// The groups that wait for a slot at each priority, by its index: kept as groups come to
    /// wait, move up, start and are rejected.
    waiting: [u16; 4],
    coalesced: u64,
    batched: u64,
    starvation_promotions: u64,
    exclusive_drains: u64,
    drain_timeouts: u64,
    /// `waiting`, packed, as it was last stored.
    stored_waiting: u64,
    /// Has a total moved since the totals were last stored?
    moved: bool,
}

impl SchedulerCounters {
    /// Nothing counted yet.
    pub(crate) fn new() -> SchedulerCounters {
        SchedulerCounters::default()
    }

    /// A group has come to wait for a slot at `priority`.
    #[inline]
    pub(crate) fn waits(&mut self, priority: Priority) {
        self.waiting[priority.index()] += 1;
    }

    /// A group that waited at `priority` waits no longer: it started, or was rejected.
    #[inline]
    pub(crate) fn waits_no_longer(&mut self, priority: Priority) {
        debug_assert!(self.waiting[priority.index()] > 0, "a group that waited");
        self.waiting[priority.index()] -= 1;
    }

    /// A group that waited at `from` waits at `to` now.
    #[inline]
    pub(crate) fn moved_up(&mut self, from: Priority, to: Priority) {
        self.waits_no_longer(from);
        self.waits(to);
    }

    /// How many groups wait at `priority`.
    #[inline]
    fn waiting_at(&self, priority: Priority) -> u16 {
        self.waiting[priority.index()]
    }

    /// The groups that wait, by priority.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> [u16; 4] {
        self.waiting
    }

    /// A request was attached to a group to read its leader's response.
    #[inline]
    pub(crate) fn coalesced(&mut self) {
        self.coalesced += 1;
        self.moved = true;
    }

    /// A request joined a batch another had begun.
    #[inline]
    pub(crate) fn batched(&mut self) {
        self.batched += 1;
        self.moved = true;
    }

    /// Overdue background work went: ahead of interactive work, if any waits, and that is
    /// counted.
    #[inline]
    pub(crate) fn overdue_went(&mut self) {
        if self.waiting_at(Priority::Interactive) != 0 {
            self.starvation_promotions += 1;
            self.moved = true;
        }
    }

    /// A drain began.
    #[inline]
    pub(crate) fn exclusive_drain(&mut self) {
        self.exclusive_drains += 1;
        self.moved = true;
    }

    /// A drain ran out its timeout.
    #[inline]
    pub(crate) fn drain_timeout(&mut self) {
        self.drain_timeouts += 1;
        self.moved = true;
    }
}

/// How many lines the counters that callers write are spread over, by the number of the
/// thread that writes: a power of two.
const STRIPES: usize = 8;

/// One count, written from many threads at once, spread over [`STRIPES`] lines so that the
/// threads that count do not take one line from each other: a thread adds to the line its
/// number picks, and the total is their sum.
struct Striped([CachePadded<AtomicU64>; STRIPES]);

impl Striped {
    const fn new() -> Striped {
        Striped([const { CachePadded(AtomicU64::new(0)) }; STRIPES])
    }

    #[inline]
    fn add(&self, count: u64) {
        self.0[thread_ordinal() & (STRIPES - 1)]
            .0
            .fetch_add(count, Ordering::Relaxed);
    }

    fn total(&self) -> u64 {
        self.0
            .iter()
            .map(|stripe| stripe.0.load(Ordering::Relaxed))
            .fold(0, u64::wrapping_add)
    }
}

/// The counters themselves, beside what every party to the pool shares.
pub(crate) struct Metrics {
    scheduler: CachePadded<SchedulerMetrics>,
    /// Callers finished with a flight they had joined, counted by whoever ended it.
    coalesced: Striped,
    /// Requests told they were rejected, counted by whoever told them: the caller itself,
    /// turned away as it arrived, or the scheduler.
    rejected: Striped,
    /// Requests told the pool was full, counted by the caller that was told.
    full: Striped,
}

/// The counters, read: what [`Pool::metrics`](crate::Pool::metrics) puts beside the pool's
/// status and its room.
pub(crate) struct Counted {
    pub(crate) waiting: [u16; 4],
    pub(crate) coalesced: u64,
    pub(crate) batched: u64,
    pub(crate) rejected: u64,
    pub(crate) full: u64,
    pub(crate) starvation_promotions: u64,
    pub(crate) exclusive_drains: u64,
    pub(crate) drain_timeouts: u64,
}

impl Metrics {
    pub(crate) const fn new() -> Metrics {
        Metrics {
            scheduler: CachePadded(SchedulerMetrics {
                waiting: AtomicU64::new(0),
                coalesced: AtomicU64::new(0),
                batched: AtomicU64::new(0),
                starvation_promotions: AtomicU64::new(0),
                exclusive_drains: AtomicU64::new(0),
                drain_timeouts: AtomicU64::new(0),
            }),
            coalesced: Striped::new(),
            rejected: Striped::new(),
            full: Striped::new(),
        }
    }

    /// Store what the scheduler counted, at the end of a tick: the groups that wait, if
    /// their numbers moved, and the totals, if one did. Stores, with nothing read back: the
    /// scheduler is the one writer. A tick that moved nothing stores nothing.
    #[inline]
    pub(crate) fn flush(&self, counters: &mut SchedulerCounters) {
        let waiting = pack(counters.waiting);
        if waiting != counters.stored_waiting {
            counters.stored_waiting = waiting;
            self.scheduler.waiting.store(waiting, Ordering::Relaxed);
        }
        if counters.moved {
            counters.moved = false;
            self.store_totals(counters);
        }
    }

    #[cold]
    fn store_totals(&self, counters: &SchedulerCounters) {
        let stored = &self.scheduler;
        stored
            .coalesced
            .store(counters.coalesced, Ordering::Relaxed);
        stored.batched.store(counters.batched, Ordering::Relaxed);
        stored
            .starvation_promotions
            .store(counters.starvation_promotions, Ordering::Relaxed);
        stored
            .exclusive_drains
            .store(counters.exclusive_drains, Ordering::Relaxed);
        stored
            .drain_timeouts
            .store(counters.drain_timeouts, Ordering::Relaxed);
    }

    /// `count` callers were finished with the flight they had joined. By whoever ended the
    /// flight, and only one that had callers joined: a flight nobody joined counts nothing.
    #[inline]
    pub(crate) fn coalesced(&self, count: u64) {
        self.coalesced.add(count);
    }

    /// A request was told it was rejected.
    #[cold]
    pub(crate) fn rejected(&self) {
        self.rejected.add(1);
    }

    /// A request was told the pool was full.
    #[cold]
    pub(crate) fn full(&self) {
        self.full.add(1);
    }

    /// Every counter, one relaxed load each.
    pub(crate) fn read(&self) -> Counted {
        let stored = &self.scheduler;
        Counted {
            waiting: unpack(stored.waiting.load(Ordering::Relaxed)),
            coalesced: stored
                .coalesced
                .load(Ordering::Relaxed)
                .wrapping_add(self.coalesced.total()),
            batched: stored.batched.load(Ordering::Relaxed),
            rejected: self.rejected.total(),
            full: self.full.total(),
            starvation_promotions: stored.starvation_promotions.load(Ordering::Relaxed),
            exclusive_drains: stored.exclusive_drains.load(Ordering::Relaxed),
            drain_timeouts: stored.drain_timeouts.load(Ordering::Relaxed),
        }
    }
}

/// Four counts in one word, sixteen bits each, the first lowest.
const fn pack(counts: [u16; 4]) -> u64 {
    counts[0] as u64
        | (counts[1] as u64) << 16
        | (counts[2] as u64) << 32
        | (counts[3] as u64) << 48
}

const fn unpack(word: u64) -> [u16; 4] {
    [
        word as u16,
        (word >> 16) as u16,
        (word >> 32) as u16,
        (word >> 48) as u16,
    ]
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn the_scheduler_s_line_is_one_line() {
        assert_eq!(size_of::<SchedulerMetrics>(), 48);
        assert!(size_of::<CachePadded<SchedulerMetrics>>() <= 128);
    }

    #[test]
    fn four_counts_pack_into_a_word_and_come_back() {
        for counts in [[0; 4], [1, 2, 3, 4], [u16::MAX; 4], [0, u16::MAX, 0, 7]] {
            assert_eq!(unpack(pack(counts)), counts);
        }
    }

    #[test]
    fn a_flush_stores_what_moved_and_nothing_when_nothing_did() {
        let metrics = Metrics::new();
        let mut counters = SchedulerCounters::default();
        metrics.flush(&mut counters);
        assert_eq!(metrics.read().waiting, [0; 4]);

        counters.waits(Priority::Interactive);
        counters.waits(Priority::Interactive);
        counters.waits(Priority::Background);
        counters.coalesced();
        counters.batched();
        counters.batched();
        assert_eq!(metrics.read().waiting, [0; 4], "not until the tick ends");
        metrics.flush(&mut counters);
        let read = metrics.read();
        assert_eq!(read.waiting, [0, 1, 2, 0]);
        assert_eq!((read.coalesced, read.batched), (1, 2));
        assert!(!counters.moved);

        counters.moved_up(Priority::Background, Priority::Critical);
        counters.waits_no_longer(Priority::Interactive);
        assert_eq!(counters.waiting_at(Priority::Critical), 1);
        counters.overdue_went();
        counters.exclusive_drain();
        counters.drain_timeout();
        metrics.flush(&mut counters);
        let read = metrics.read();
        assert_eq!(read.waiting, [0, 0, 1, 1]);
        assert_eq!(
            (
                read.starvation_promotions,
                read.exclusive_drains,
                read.drain_timeouts
            ),
            (1, 1, 1)
        );
    }

    #[test]
    fn what_callers_count_is_summed_over_the_threads_that_counted() {
        let metrics = std::sync::Arc::new(Metrics::new());
        let threads: Vec<_> = (0..12)
            .map(|_| {
                let metrics = std::sync::Arc::clone(&metrics);
                std::thread::spawn(move || {
                    for _ in 0..100 {
                        metrics.coalesced(3);
                        metrics.rejected();
                        metrics.full();
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        let read = metrics.read();
        assert_eq!(
            (read.coalesced, read.rejected, read.full),
            (3_600, 1_200, 1_200)
        );
    }

    #[test]
    fn a_snapshot_sums_what_waits() {
        let metrics = PoolMetrics {
            status: PoolStatus::new(4),
            max_requests: 64,
            requests_in_use: 9,
            waiting: [u16::MAX, 1, 2, u16::MAX],
            coalesced: 0,
            batched: 0,
            rejected: 0,
            full: 0,
            starvation_promotions: 0,
            exclusive_drains: 0,
            drain_timeouts: 0,
        };
        assert_eq!(metrics.waiting_for(Priority::Interactive), 2);
        assert_eq!(metrics.total_waiting(), 2 * usize::from(u16::MAX) + 3);
    }
}
