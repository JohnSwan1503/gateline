use crate::{
    bitfield::bitfield,
    profile::sharing::Sharing,
};

/// How long a request keeps its slot and whether the caller controls when the hold ends.
///
/// Unlike [`Priority`](crate::profile::Priority) and [`Access`](crate::profile::Access), holds
/// are not ordered. The low two discriminant bits encode which [`Sharing`] modes are withheld,
/// and [`Hold::RELEASE`] marks holds that require explicit caller release.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Hold {
    /// Short single-step call (point lookup, single write); allows both coalescing and batching.
    Brief = 0b000,
    /// Long-running single call (table scan, bulk export); allows coalescing, disallows batching.
    Long = 0b010,
    /// Held by one caller across multiple operations (transaction, multi-part upload); cannot be
    /// shared and requires explicit release.
    Pinned = 0b111,
    /// Open-ended stream or subscription (`LISTEN/NOTIFY`, change feed); allows sharing and
    /// requires explicit release.
    ///
    /// Rejected by the default [`Policy::accepts`](crate::Policy::accepts) so subscriptions do
    /// not pin general pool slots indefinitely; isolate open-ended holds into a dedicated pool.
    OpenEnded = 0b100,
}

bitfield!(Hold {
    Brief,
    Long,
    Pinned,
    OpenEnded
});

impl Hold {
    /// Discriminant bit set when the caller explicitly ends the hold ([`Hold::Pinned`] and
    /// [`Hold::OpenEnded`]).
    pub const RELEASE: u8 = 0b100;

    /// Returns the [`Sharing`] modes permitted by this hold class.
    #[inline(always)]
    pub const fn allows(self) -> Sharing {
        Sharing::from_bits(self.discriminant()).complement()
    }

    /// Returns `true` if the caller must release the slot explicitly (`Pinned` or `OpenEnded`).
    #[inline(always)]
    pub const fn needs_release(self) -> bool {
        self.discriminant() & Hold::RELEASE != 0
    }

    /// Returns the 0-based index (`0..=3`) of this variant in [`Hold::ALL`].
    #[inline(always)]
    pub const fn index(self) -> usize {
        match self {
            Hold::Brief => 0,
            Hold::Long => 1,
            Hold::Pinned => 2,
            Hold::OpenEnded => 3,
        }
    }
}

/// The bits allow and require what the docs say.
const _: () = {
    assert!(matches!(Hold::Brief.allows(), Sharing::Any));
    assert!(!Hold::Brief.needs_release());
    assert!(matches!(Hold::Long.allows(), Sharing::Coalesce));
    assert!(!Hold::Long.needs_release());
    assert!(matches!(Hold::Pinned.allows(), Sharing::Unshared));
    assert!(Hold::Pinned.needs_release());
    assert!(matches!(Hold::OpenEnded.allows(), Sharing::Any));
    assert!(Hold::OpenEnded.needs_release());
};
