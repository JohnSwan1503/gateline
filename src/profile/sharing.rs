use crate::{
    lane::lane,
    profile::grant::Grant,
};

/// Whether requests with the same [key](crate::Submission::key) may share a trip, and whether
/// they share its answer.
///
/// Riding and batching are different things, not more and less of one, so sharings are not
/// ordered.
///
/// The discriminant is what the sharing *needs*, in [`Grant`] bits, the same two positions
/// [`Effect`](crate::profile::Effect) and [`Hold`](crate::profile::Hold) use for what they
/// withhold. Every grant is a sharing and back ([`Sharing::from_grant`], [`Sharing::needs`]).
/// `Singular` needs nothing, so it is zero, and giving up a way of sharing is clearing its bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Sharing {
    /// One request, one trip, one answer.
    Singular = 0b00,
    /// Identical requests (same key, same kind of work) share one trip *and one answer*.
    /// Callers who join while it waits share a trip that starts after all of them arrived. A
    /// later caller may ride a trip already under way if the policy lets its urgency
    /// ([`Policy::ride_window`](crate::Policy::ride_window)); its answer can then predate its
    /// arrival by up to that window, and for a read, miss a write acknowledged just before it
    /// asked.
    ///
    /// For a write this is a claim of idempotency: a commit that rides an identical commit
    /// already in flight is applied once and answered twice, which is how a retried commit is
    /// absorbed rather than repeated.
    Rideable = 0b01,
    /// Distinct requests (same key, same kind of work) share one trip, and each gets its own
    /// answer. A batch forms while waiting for a slot, never joins one in flight, may be held
    /// back briefly to let it grow ([`Policy::batch_hold`](crate::Policy::batch_hold)), and
    /// never holds more members, or more weight, than any member asked for
    /// ([`Submission::sharing_at_most`](crate::Submission::sharing_at_most),
    /// [`Submission::carrying_at_most`](crate::Submission::carrying_at_most)). A batchable
    /// request submitted without a key shares nothing: it goes as a trip of its own.
    Batchable = 0b10,
    /// Whichever of the two the pool can arrange: ride an identical request already in flight
    /// or waiting, else batch with distinct ones waiting. What a keyed idempotent write wants.
    Any = 0b11,
}

lane!(Sharing {
    Singular,
    Rideable,
    Batchable,
    Any
});

impl Sharing {
    /// The sharing that needs exactly `grant`. Every grant is one.
    #[inline(always)]
    pub const fn from_grant(grant: Grant) -> Sharing {
        match (grant.ride(), grant.batch()) {
            (false, false) => Sharing::Singular,
            (true, false) => Sharing::Rideable,
            (false, true) => Sharing::Batchable,
            (true, true) => Sharing::Any,
        }
    }

    /// What this sharing asks of the effect and hold: the bits themselves.
    #[inline(always)]
    pub const fn needs(self) -> Grant {
        Grant::from_bits(self.discriminant())
    }

    /// The same sharing, giving up these ways of sharing. Needing less never fails.
    #[inline(always)]
    pub const fn without(self, grant: Grant) -> Sharing {
        Sharing::from_grant(self.needs().without(grant))
    }

    /// Position in [`Sharing::ALL`]: 0 to 3, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant() as usize
    }
}

/// The bits need what the docs say, and the byte is exactly a grant.
const _: () = {
    assert!(matches!(Sharing::Singular.needs(), Grant::None));
    assert!(matches!(Sharing::Rideable.needs(), Grant::Ride));
    assert!(matches!(Sharing::Batchable.needs(), Grant::Batch));
    assert!(matches!(Sharing::Any.needs(), Grant::Both));
    let mut i = 0;
    while i < Sharing::ALL.len() {
        let sharing = Sharing::ALL[i];
        assert!(
            Sharing::from_grant(sharing.needs()).discriminant() == sharing.discriminant(),
            "every sharing is its own grant"
        );
        i += 1;
    }
};
