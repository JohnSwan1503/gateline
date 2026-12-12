use crate::bitfield::{
    bitfield,
    thermometer,
};

/// Admission priority tier for a request.
///
/// Ordered from lowest to highest (`BestEffort < Background < Interactive < Critical`). Each
/// priority has its own slot cap, weight cap, request-table cap, and coalesce window in
/// [`Policy`](crate::Policy).
///
/// Discriminants use a thermometer encoding (`0b000`, `0b001`, `0b011`, `0b111`), so bitwise OR
/// produces the higher priority and lock-free promotion is a single `fetch_or`. Use
/// [`Priority::index`] (`0..=3`) rather than [`Priority::discriminant`] to index per-priority
/// arrays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Priority {
    /// Optional work such as cache warming or prefetching.
    ///
    /// Rejected immediately rather than queued when no slot is available.
    BestEffort = 0b000,
    /// Deferred work with no active caller waiting (compaction, cleanup, async sync).
    ///
    /// Queues behind [`Priority::Interactive`] until it has waited
    /// [`Policy::starvation_timeout`](crate::Policy::starvation_timeout), then runs ahead of it.
    Background = 0b001,
    /// Standard user-facing request with a caller waiting on the response.
    Interactive = 0b011,
    /// Pool housekeeping such as health checks, lease renewals, and cache invalidations.
    ///
    /// Admitted ahead of user work and, when brief under the default policy, bypasses active
    /// exclusive drains via [`Policy::bypass_slots`](crate::Policy::bypass_slots).
    Critical = 0b111,
}

bitfield!(Priority {
    BestEffort,
    Background,
    Interactive,
    Critical
});

impl Priority {
    /// Returns the 0-based index (`0..=3`) of this priority in [`Priority::ALL`], for indexing
    /// per-priority arrays on [`Policy`](crate::Policy).
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant().count_ones() as usize
    }
}

// The OR of any two priorities is the higher one. Promotion depends on it, so the build does.
thermometer!(Priority);
