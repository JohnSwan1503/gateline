use crate::{
    bitfield::bitfield,
    profile::sharing::Sharing,
};

/// How long the work keeps its slot, and whether the resource can tell when it is done.
///
/// Holds are not ordered: an open-ended subscription can be shared where a pinned transaction
/// cannot, so unlike [`Priority`](crate::profile::Priority) the OR of two holds is not a hold.
///
/// The low two bits of the discriminant are what the hold *withholds* from sharers, in
/// [`Sharing`] bits, and [`Hold::RELEASE`] is set when the resource cannot tell when the slot is
/// done, so the caller must say. So [`Hold::allows`] and [`Hold::needs_release`] are masks, not
/// tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Hold {
    /// One round group, cheap to perform: a single statement, an insert, an update, a delete.
    /// Callers may ride it or batch it.
    Brief = 0b000,
    /// One round group that takes seconds to minutes: a table scan, a bulk load. Callers may
    /// ride it, but nothing is batched into it.
    Long = 0b010,
    /// Held by the caller across several calls, which says when it is done: a multi-statement
    /// transaction, a multi-part upload. Nothing shares it.
    Pinned = 0b111,
    /// Ends only when the client goes away: LISTEN/NOTIFY, a change feed, a subscription.
    /// Callers may ride it or batch it.
    ///
    /// Keep these out of the general slots, as the default
    /// [`Policy::accepts`](crate::Policy::accepts) does; a policy that replaces it must do
    /// the same, or a few subscriptions hold the pool for good.
    OpenEnded = 0b100,
}

bitfield!(Hold {
    Brief,
    Long,
    Pinned,
    OpenEnded
});

impl Hold {
    /// The bit set when the caller, not the resource, ends the hold.
    pub const RELEASE: u8 = 0b100;

    /// What callers may share of this work: everything the low bits do not withhold.
    #[inline(always)]
    pub const fn allows(self) -> Sharing {
        Sharing::from_bits(self.discriminant()).complement()
    }

    /// Must the caller release the slot? The resource cannot tell when a pinned or open-ended
    /// hold is done.
    #[inline(always)]
    pub const fn needs_release(self) -> bool {
        self.discriminant() & Hold::RELEASE != 0
    }

    /// Position in [`Hold::ALL`]: 0 to 3, for tables.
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

/// The bits grant and require what the docs say.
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
