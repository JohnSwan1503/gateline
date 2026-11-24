use crate::bitfield::{
    bitfield,
    thermometer,
};

/// How soon the work needs a slot, and whether anyone is waiting for it.
///
/// A more urgent variant ranks after a less urgent one, so `>=` reads "at least as urgent". The
/// scheduler sends the most urgent work first, each priority has its own share of the slots and
/// its own weight limit in the [`Policy`](crate::Policy), and a request's priority only ever
/// rises, by [`Ticket::promote`](crate::Ticket::promote).
///
/// The discriminants are a thermometer code: each level keeps the bits of the one below and
/// adds its own, `0b001` it must run, `0b010` someone is waiting, `0b100` it is the pool's own.
/// So the OR of two priorities is the higher one, and raising a request's priority is one
/// `fetch_or` on its word. [`Priority::index`] is the position in [`Priority::ALL`], not the
/// discriminant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Priority {
    /// Nice to have, and not required to run: a prefetch, cache warming.
    ///
    /// The first work rejected when the pool is busy: best-effort work that finds no room
    /// is rejected, not queued.
    BestEffort = 0b000,
    /// Nobody is waiting, but it must run eventually: compaction, garbage collection.
    ///
    /// It goes after interactive work until it has waited the policy's
    /// [`starvation_timeout`](crate::Policy::starvation_timeout), and before it from then on.
    Background = 0b001,
    /// A caller is waiting on the response. What most work is.
    Interactive = 0b011,
    /// The pool's own housekeeping: health probes, lease renewals, cache coherence.
    ///
    /// It never queues behind user work, or a busy pool would look like a dead one. Brief
    /// critical work also bypasses the exclusive state while the pool drains for an exclusive
    /// job, as far as the policy makes room for it in bypass slots; see
    /// [`Policy::bypasses_exclusive`](crate::Policy::bypasses_exclusive).
    Critical = 0b111,
}

bitfield!(Priority {
    BestEffort,
    Background,
    Interactive,
    Critical
});

impl Priority {
    /// Position in [`Priority::ALL`]: 0 to 3, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant().count_ones() as usize
    }
}

// The OR of any two priorities is the higher one. Promotion depends on it, so the build does.
thermometer!(Priority);
