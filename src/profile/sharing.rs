use crate::profile::grant::Grant;

/// ## Sharing
///
/// Can requests ride together?
///
/// ## Notes:
///
/// - **Ordering**: None. Riding and batching are different things, not more and less of one.
/// - **Encoding**: The discriminant is what the sharing *needs*, in [`Grant`] bits, the same
///   two positions [`Effect`](crate::profile::Effect) and [`Hold`](crate::profile::Hold) use
///   for what they withhold. Every grant is a sharing and back ([`Sharing::from_grant`],
///   [`Sharing::needs`]). `Singular` needs nothing, so it is zero, and giving up a way of
///   sharing is clearing its bit, which is all [`AtomicProfile`](crate::profile::AtomicProfile)
///   ever does to the byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Sharing {
    /// One request, one trip, one answer.
    Singular = 0b00,
    /// Identical requests (same key, same kind of work) share one trip *and one answer*.
    /// Callers who join while it waits share a trip that starts after all of them arrived. A
    /// later caller may ride a trip already under way if the policy lets its class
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
    /// back briefly to let it grow, and never holds more members than any member's class allows,
    /// or than any member asked for ([`Submission::batch_max`](crate::Submission::batch_max)). A
    /// batchable request submitted without a key shares nothing: it goes as a trip of its own.
    Batchable = 0b10,
    /// Whichever of the two the pool can arrange: ride an identical request already in flight
    /// or waiting, else batch with distinct ones waiting. What a keyed idempotent write wants.
    Any = 0b11,
}

impl Sharing {
    pub const ALL: [Sharing; 4] = [
        Sharing::Singular,
        Sharing::Rideable,
        Sharing::Batchable,
        Sharing::Any,
    ];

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

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Sharing> {
        match bits {
            0b00 => Some(Sharing::Singular),
            0b01 => Some(Sharing::Rideable),
            0b10 => Some(Sharing::Batchable),
            0b11 => Some(Sharing::Any),
            _ => None,
        }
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
