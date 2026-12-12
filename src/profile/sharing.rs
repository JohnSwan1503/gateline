use crate::bitfield::bitfield;

/// Two-bit set describing whether keyed requests may coalesce (share one response) or batch
/// (share one execution with per-caller responses).
///
/// Encoded as `0b01` for coalescing and `0b10` for batching, so set operations (`and`, `or`,
/// `without`, `complement`, `covers`) map directly to bit operations on discriminants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Sharing {
    /// No sharing: each request runs in its own group with its own response.
    Unshared = 0b00,
    /// Single-flight deduplication: requests sharing a key share one run and read the same
    /// response in place.
    ///
    /// Latecomers arriving within [`Policy::coalesce_window`](crate::Policy::coalesce_window)
    /// may attach to an in-flight run (observing a response that may predate their arrival by
    /// up to that window). For writes, selecting `Coalesce` asserts idempotency.
    Coalesce = 0b01,
    /// DataLoader-style batching: requests sharing a key share one slot and one run, while each
    /// receives its own response.
    ///
    /// Batches form while queued and during [`Policy::batch_linger`](crate::Policy::batch_linger),
    /// bounded by [`Submission::with_max_batch_size`](crate::Submission::with_max_batch_size)
    /// and [`Submission::with_max_batch_weight`](crate::Submission::with_max_batch_weight). A
    /// batched request without a key runs alone.
    Batch = 0b10,
    /// Allows either coalescing or batching (for example, an idempotent keyed write).
    Any = 0b11,
}

bitfield!(Sharing {
    Unshared,
    Coalesce,
    Batch,
    Any
});

impl Sharing {
    /// Decodes a [`Sharing`] value from the low two bits of `bits`, ignoring higher bits.
    #[inline(always)]
    pub const fn from_bits(bits: u8) -> Sharing {
        match bits & 0b11 {
            0b00 => Sharing::Unshared,
            0b01 => Sharing::Coalesce,
            0b10 => Sharing::Batch,
            _ => Sharing::Any,
        }
    }

    /// Constructs a [`Sharing`] value from `coalesce` and `batch` flags.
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

    /// Returns `true` if coalescing is enabled (`Coalesce` or `Any`).
    #[inline(always)]
    pub const fn coalesces(self) -> bool {
        self.discriminant() & Sharing::Coalesce.discriminant() != 0
    }

    /// Returns `true` if batching is enabled (`Batch` or `Any`).
    #[inline(always)]
    pub const fn batches(self) -> bool {
        self.discriminant() & Sharing::Batch.discriminant() != 0
    }

    /// Returns a copy with coalescing enabled.
    pub const fn with_coalesce(self) -> Sharing {
        self.or(Sharing::Coalesce)
    }

    /// Returns a copy with batching enabled.
    pub const fn with_batch(self) -> Sharing {
        self.or(Sharing::Batch)
    }

    /// Returns the intersection of `self` and `other`.
    #[inline(always)]
    pub const fn and(self, other: Sharing) -> Sharing {
        Sharing::from_bits(self.discriminant() & other.discriminant())
    }

    /// Returns the union of `self` and `other`.
    #[inline(always)]
    pub const fn or(self, other: Sharing) -> Sharing {
        Sharing::from_bits(self.discriminant() | other.discriminant())
    }

    /// Returns `self` with all modes present in `other` cleared.
    #[inline(always)]
    pub const fn without(self, other: Sharing) -> Sharing {
        Sharing::from_bits(self.discriminant() & !other.discriminant())
    }

    /// Returns the two-bit complement of `self`.
    #[inline(always)]
    pub const fn complement(self) -> Sharing {
        Sharing::from_bits(!self.discriminant())
    }

    /// Returns `true` if `self` includes every sharing mode requested by `asked`.
    #[inline(always)]
    pub const fn covers(self, asked: Sharing) -> bool {
        asked.discriminant() & !self.discriminant() == 0
    }

    /// Returns the 0-based index (`0..=3`) of this variant in [`Sharing::ALL`].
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
