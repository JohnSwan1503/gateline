use crate::{
    bitfield::{
        bitfield,
        thermometer,
    },
    profile::sharing::Sharing,
};

/// How a request affects the resource behind the pool.
///
/// Ordered from weakest to strongest (`Read < Write < Exclusive`) with thermometer-encoded
/// discriminants: bitwise OR yields the stronger access, and the low two bits encode which
/// [`Sharing`] modes are withheld.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Access {
    /// Does not mutate state; allows both coalescing and batching.
    Read = 0b000,
    /// Mutates state; allows batching, and allows coalescing when the caller vouches for
    /// idempotency (identical concurrent writes share one execution).
    Write = 0b100,
    /// Requires exclusive access to the pool (for example, a schema migration or checkpoint);
    /// cannot be shared.
    ///
    /// When its turn arrives, the scheduler stops normal admissions, drains in-flight work, runs
    /// the exclusive request alone, and reopens the pool. See
    /// [`Policy::bypasses_exclusive`](crate::Policy::bypasses_exclusive),
    /// [`Policy::bypass_slots`](crate::Policy::bypass_slots), and
    /// [`Policy::drain_timeout`](crate::Policy::drain_timeout).
    Exclusive = 0b111,
}

bitfield!(Access {
    Read,
    Write,
    Exclusive
});

impl Access {
    /// Discriminant bit set for state-mutating access modes ([`Access::Write`] and
    /// [`Access::Exclusive`]).
    pub const WRITES: u8 = 0b100;

    /// Returns the [`Sharing`] modes permitted by this access level.
    #[inline(always)]
    pub const fn allows(self) -> Sharing {
        Sharing::from_bits(self.discriminant()).complement()
    }

    /// Returns `true` if this access level mutates state (`Write` or `Exclusive`).
    #[inline(always)]
    pub const fn writes(self) -> bool {
        self.discriminant() & Access::WRITES != 0
    }

    /// Returns the 0-based index (`0..=2`) of this variant in [`Access::ALL`].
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
