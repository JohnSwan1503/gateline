use crate::bitfield::bitfield;

/// Whether requests with the same [key](crate::Submission::key) may share a group, and whether
/// they share its response: they *coalesce* (share the group and the response) or *batch*
/// (share the group, keep their own responses). Two bits, so four sharings.
///
/// Coalescing and batching are different things, not more and less of one, so sharings are not
/// ordered. `0b01` coalesces, `0b10` batches, and every two-bit value is a sharing, so
/// [`Sharing::from_bits`] is total and the set operations here are the bit operations on the
/// discriminants.
///
/// A [`Profile`] carries the sharing its request asks for, and each [`Access`] and [`Hold`]
/// variant allows one. A profile exists only when what its effect and hold allow covers what
/// it asks for. The three enums carry these same two bits in the same two positions of their
/// discriminants, effect and hold as what they *withhold* and sharing as what it asks for, so
/// the check is one mask on the packed word, not a table. `Unshared` asks for nothing, so it
/// is zero, and giving up a way of sharing is clearing its bit.
///
/// [`Access`]: crate::profile::Access
/// [`Hold`]: crate::profile::Hold
/// [`Profile`]: crate::profile::Profile
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Sharing {
    /// One request, one group, one response.
    Unshared = 0b00,
    /// Identical requests (same key, same kind of work) share one group *and one response*.
    /// Callers who join while it waits share a group that starts after all of them arrived. A
    /// later caller may ride a group already under way if the policy lets its priority
    /// ([`Policy::coalesce_window`](crate::Policy::coalesce_window)); its response can then predate its
    /// arrival by up to that window, and for a read, miss a write acknowledged just before it
    /// asked.
    ///
    /// For a write this is a claim of idempotency: a commit that rides an identical commit
    /// already in flight is applied once and answered twice, which is how a retried commit is
    /// absorbed rather than repeated.
    Coalesce = 0b01,
    /// Distinct requests (same key, same kind of work) share one group, and each gets its own
    /// answer. A batch forms while waiting for a slot, never joins one in flight, may be held
    /// back briefly to let it grow ([`Policy::batch_linger`](crate::Policy::batch_linger)), and
    /// never holds more members, or more weight, than any member asked for
    /// ([`Submission::with_max_batch_size`](crate::Submission::with_max_batch_size),
    /// [`Submission::with_max_batch_weight`](crate::Submission::with_max_batch_weight)). A batchable
    /// request submitted without a key shares nothing: it goes as a group of its own.
    Batch = 0b10,
    /// Whichever of the two the pool can arrange: ride an identical request already in flight
    /// or waiting, else batch with distinct ones waiting. What a keyed idempotent write wants.
    Any = 0b11,
}

bitfield!(Sharing {
    Unshared,
    Coalesce,
    Batch,
    Any
});

impl Sharing {
    /// The sharing in the low two bits of `bits`; anything above is dropped. How the enums
    /// turn a discriminant into a sharing.
    #[inline(always)]
    pub const fn from_bits(bits: u8) -> Sharing {
        match bits & 0b11 {
            0b00 => Sharing::Unshared,
            0b01 => Sharing::Coalesce,
            0b10 => Sharing::Batch,
            _ => Sharing::Any,
        }
    }

    /// The sharing that lets callers do exactly this.
    #[inline(always)]
    pub const fn of(coalesce: bool, batch: bool) -> Sharing {
        let coalesce = if coalesce {
            Sharing::Coalesce.discriminant()
        } else {
            0
        };
        let batch = if batch {
            Sharing::Batch.discriminant()
        } else {
            0
        };
        Sharing::from_bits(coalesce | batch)
    }

    /// May callers coalesce?
    #[inline(always)]
    pub const fn coalesces(self) -> bool {
        self.discriminant() & Sharing::Coalesce.discriminant() != 0
    }

    /// May callers batch?
    #[inline(always)]
    pub const fn batches(self) -> bool {
        self.discriminant() & Sharing::Batch.discriminant() != 0
    }

    /// This, and coalescing.
    pub const fn with_coalesce(self) -> Sharing {
        self.or(Sharing::Coalesce)
    }

    /// This, and batching.
    pub const fn with_batch(self) -> Sharing {
        self.or(Sharing::Batch)
    }

    /// What both allow.
    #[inline(always)]
    pub const fn and(self, other: Sharing) -> Sharing {
        Sharing::from_bits(self.discriminant() & other.discriminant())
    }

    /// What either allows.
    #[inline(always)]
    pub const fn or(self, other: Sharing) -> Sharing {
        Sharing::from_bits(self.discriminant() | other.discriminant())
    }

    /// The same sharing, giving up the ways of sharing in `other`. Asking for less never
    /// fails.
    #[inline(always)]
    pub const fn without(self, other: Sharing) -> Sharing {
        Sharing::from_bits(self.discriminant() & !other.discriminant())
    }

    /// Every way of sharing this is not.
    #[inline(always)]
    pub const fn complement(self) -> Sharing {
        Sharing::from_bits(!self.discriminant())
    }

    /// Does this allow everything `asked` asks for?
    #[inline(always)]
    pub const fn covers(self, asked: Sharing) -> bool {
        asked.discriminant() & !self.discriminant() == 0
    }

    /// Position in [`Sharing::ALL`]: 0 to 3, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant() as usize
    }
}

/// The bits are what the docs say: one for coalescing, one for batching.
const _: () = {
    assert!(Sharing::Unshared.discriminant() == 0b00);
    assert!(Sharing::Coalesce.discriminant() == 0b01);
    assert!(Sharing::Batch.discriminant() == 0b10);
    assert!(Sharing::Any.discriminant() == 0b11);
    assert!(!Sharing::Unshared.coalesces() && !Sharing::Unshared.batches());
    assert!(Sharing::Coalesce.coalesces() && !Sharing::Coalesce.batches());
    assert!(!Sharing::Batch.coalesces() && Sharing::Batch.batches());
    assert!(Sharing::Any.coalesces() && Sharing::Any.batches());
};

/// Each set operation is the bit operation on the discriminants, so the mask on the packed
/// word and the methods here cannot disagree.
const _: () = {
    let mut i = 0;
    while i < Sharing::ALL.len() {
        let a = Sharing::ALL[i];
        let x = a.discriminant();
        let mut j = 0;
        while j < Sharing::ALL.len() {
            let b = Sharing::ALL[j];
            let y = b.discriminant();
            assert!(a.and(b).discriminant() == x & y, "and is AND");
            assert!(a.or(b).discriminant() == x | y, "or is OR");
            assert!(a.without(b).discriminant() == x & !y, "without is AND NOT");
            assert!(
                a.covers(b) == ((a.coalesces() || !b.coalesces()) && (a.batches() || !b.batches())),
                "covers is: everything asked for is allowed"
            );
            j += 1;
        }
        assert!(
            a.complement().discriminant() == !x & 0b11,
            "complement is NOT"
        );
        assert!(
            Sharing::from_bits(x).discriminant() == x,
            "from_bits is the identity"
        );
        assert!(
            Sharing::from_bits(x | 0b100).discriminant() == x,
            "above the two bits"
        );
        assert!(
            Sharing::of(a.coalesces(), a.batches()).discriminant() == x,
            "of is the inverse"
        );
        i += 1;
    }
};
