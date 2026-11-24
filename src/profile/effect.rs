use crate::{
    lane::{
        lane,
        thermometer,
    },
    profile::sharing::Sharing,
};

/// What the work does to the resource behind the pool.
///
/// A stronger effect ranks after a weaker one, so `>=` reads "at least".
///
/// The low two bits of the discriminant are what the effect *withholds* from sharers, in
/// [`Sharing`] bits, and [`Effect::WRITES`] is set when state changes. Each variant keeps the bits
/// of the one before it, so like [`Priority`](crate::profile::Priority) this is a thermometer
/// code: the OR of two effects is the stronger one, and [`Effect::allows`] is the complement of
/// the low bits, not a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Effect {
    /// Nothing changes. Callers may ride it or batch it.
    ReadOnly = 0b000,
    /// State changes. Callers may batch it, and may ride it too: an identical write riding one
    /// already in flight is applied once and answered twice, which is what an idempotent commit
    /// wants, and a caller that marks a write rideable vouches for exactly that.
    Write = 0b100,
    /// Needs the pool to itself: a schema change, a migration. Nothing shares it.
    ///
    /// It waits its turn like any other request. When its turn comes the scheduler raises the
    /// fence: nothing new is admitted but what the policy lets past, the work in flight drains,
    /// the job runs, and the fence comes down. The policy says what may pass, how much of it
    /// may run beside the job, and how long the job waits for the drain; see
    /// [`Policy::passes_fence`](crate::Policy::passes_fence),
    /// [`Policy::beside`](crate::Policy::beside) and
    /// [`Policy::fence_patience`](crate::Policy::fence_patience).
    Exclusive = 0b111,
}

lane!(Effect {
    ReadOnly,
    Write,
    Exclusive
});

impl Effect {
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
        self.discriminant() & Effect::WRITES != 0
    }

    /// Position in [`Effect::ALL`]: 0 to 2, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        match self {
            Effect::ReadOnly => 0,
            Effect::Write => 1,
            Effect::Exclusive => 2,
        }
    }
}

// The OR of any two effects is the stronger one, and the bits grant what the docs say.
thermometer!(Effect);

const _: () = {
    assert!(matches!(Effect::ReadOnly.allows(), Sharing::Any));
    assert!(!Effect::ReadOnly.writes());
    assert!(matches!(Effect::Write.allows(), Sharing::Any));
    assert!(Effect::Write.writes());
    assert!(matches!(Effect::Exclusive.allows(), Sharing::Unshared));
    assert!(Effect::Exclusive.writes());
};
