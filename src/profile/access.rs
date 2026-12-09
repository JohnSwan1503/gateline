use crate::{
    bitfield::{
        bitfield,
        thermometer,
    },
    profile::sharing::Sharing,
};

/// What the work does to the resource behind the pool.
///
/// A stronger access ranks after a weaker one, so `>=` reads "at least".
///
/// The low two bits of the discriminant are what the access *withholds* from sharers, in
/// [`Sharing`] bits, and [`Access::WRITES`] is set when state changes. Each variant keeps the bits
/// of the one before it, so like [`Priority`](crate::profile::Priority) this is a thermometer
/// code: the OR of two accesses is the stronger one, and [`Access::allows`] is the complement of
/// the low bits, not a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Access {
    /// Nothing changes. Callers may follow it or batch it.
    Read = 0b000,
    /// State changes. Callers may batch it, and may follow it too: an identical write following
    /// one already in flight is applied once and responded to twice, which is what an idempotent
    /// commit wants, and a caller that marks a write as coalescing vouches for exactly that.
    Write = 0b100,
    /// Needs the pool to itself: a schema change, a migration. Nothing shares it.
    ///
    /// It waits its turn like any other request. When its turn comes the scheduler starts the
    /// drain: nothing new is admitted but what the policy lets bypass, the work in flight drains,
    /// the job runs, and the exclusive state ends. The policy says what may bypass, how much of
    /// it may run in bypass slots, and how long the job waits for the drain; see
    /// [`Policy::bypasses_exclusive`](crate::Policy::bypasses_exclusive),
    /// [`Policy::bypass_slots`](crate::Policy::bypass_slots) and
    /// [`Policy::drain_timeout`](crate::Policy::drain_timeout).
    Exclusive = 0b111,
}

bitfield!(Access {
    Read,
    Write,
    Exclusive
});

impl Access {
    /// The bit set when state changes.
    pub const WRITES: u8 = 0b100;

    /// What callers may share of this work: everything the low bits do not withhold.
    #[inline(always)]
    pub const fn allows(self) -> Sharing {
        Sharing::from_bits(self.discriminant()).complement()
    }

    /// Does state change?
    #[inline(always)]
    pub const fn writes(self) -> bool {
        self.discriminant() & Access::WRITES != 0
    }

    /// Position in [`Access::ALL`]: 0 to 2, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        match self {
            Access::Read => 0,
            Access::Write => 1,
            Access::Exclusive => 2,
        }
    }
}

// The OR of any two accesses is the stronger one, and the bits allow what the docs say.
thermometer!(Access);

const _: () = {
    assert!(matches!(Access::Read.allows(), Sharing::Any));
    assert!(!Access::Read.writes());
    assert!(matches!(Access::Write.allows(), Sharing::Any));
    assert!(Access::Write.writes());
    assert!(matches!(Access::Exclusive.allows(), Sharing::Unshared));
    assert!(Access::Exclusive.writes());
};
