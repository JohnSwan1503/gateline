/// ## Urgency
///
/// How soon does this request need to run? Are there callers waiting?
///
/// ## Notes:
///
/// - **Ordering**: A more urgent variant ranks after a less urgent one, so `>=` is "at least".
/// - **Encoding**: Discriminants are a thermometer code: each level keeps the bits of the one
///   below and adds its own. `0b001` it must run, `0b010` someone is waiting, `0b100` it is the
///   pool's own. So the bitwise OR of any two urgencies is the higher one and raising urgency is
///   a single `fetch_or`; [`AtomicProfile`](crate::profile::AtomicProfile) relies on this.
///   [`Urgency::index`] is the position in [`Urgency::ALL`], not the discriminant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Urgency {
    /// ## Opportunistic
    ///
    /// Nice to have, but not required to run
    ///
    /// ### Examples:
    ///
    /// - Prefetch
    /// - Cache warming
    ///
    /// ### Notes:
    ///
    /// This will be the first thing turned away or refused while the pool is overloaded.
    Opportunistic = 0b000,
    /// ## Deferred
    ///
    /// Nobody is waiting right now, but it must eventually run.
    ///
    /// ### Examples:
    /// - Compaction
    /// - Garbage collection
    ///
    /// ### Notes:
    ///
    /// A policy's `patience` bounds how long steady foreground traffic may keep it waiting; without one, it
    /// waits as long as foreground work keeps the slots it may take busy.
    Deferred = 0b001,
    /// ## Interactive
    ///
    /// A caller is blocked on the answer.
    ///
    /// ## Examples:
    ///
    /// ## Notes:
    Interactive = 0b011,
    /// ## Critical
    ///
    /// Reserved for the pool's own internal house keeping.
    ///
    /// ### Examples:
    ///
    /// - Health probes,
    /// - Lease renewals,
    /// - Cache coherence
    ///
    /// ### Notes:
    ///
    /// Never sits in line behind user work, otherwise a busy pool looks dead. Brief critical
    /// work goes past an exclusive fence by default while other work drains; once only such
    /// work is left, more of it waits for the exclusive job to run, unless the policy makes
    /// room beside it.
    Critical = 0b111,
}

impl Urgency {
    pub const ALL: [Urgency; 4] = [
        Urgency::Opportunistic,
        Urgency::Deferred,
        Urgency::Interactive,
        Urgency::Critical,
    ];

    /// Position in [`Urgency::ALL`]: 0 to 3, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant().count_ones() as usize
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Urgency> {
        match bits {
            0b000 => Some(Urgency::Opportunistic),
            0b001 => Some(Urgency::Deferred),
            0b011 => Some(Urgency::Interactive),
            0b111 => Some(Urgency::Critical),
            _ => None,
        }
    }
}

/// The OR of any two urgencies is the higher one. Promotion depends on it, so the build does.
const _: () = {
    let mut i = 0;
    while i < Urgency::ALL.len() {
        let mut j = 0;
        while j < Urgency::ALL.len() {
            let (a, b) = (Urgency::ALL[i], Urgency::ALL[j]);
            let higher = if a.index() > b.index() { a } else { b };
            assert!(
                a.discriminant() | b.discriminant() == higher.discriminant(),
                "urgency discriminants must be a thermometer code"
            );
            j += 1;
        }
        i += 1;
    }
};
