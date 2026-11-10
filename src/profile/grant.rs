/// ## Grant
///
/// The ways callers may share a piece of work: *ride* it (share the trip and the answer) or
/// *batch* it (share the trip, keep their own answers). Two bits, so four grants.
///
/// Each [`Effect`] and [`Hold`] variant grants one of these and each [`Sharing`] variant needs
/// one. A [`Profile`] exists only when what it grants covers what it needs. The three enums
/// carry these same two bits in the same two positions of their discriminants, effect and hold
/// as what they *withhold* and sharing as what it *needs*, so the check is one mask on the
/// packed word, not a table.
///
/// ## Notes:
///
/// - **Ordering**: None. Riding and batching are different things, not more and less of one.
/// - **Encoding**: `0b01` may ride, `0b10` may batch. Every two-bit value is a grant, so
///   [`Grant::from_bits`] is total and the set operations below are the bit operations on the
///   discriminants, run through it. A `const` block checks that each is the bit operation it
///   claims to be, and the optimiser sees `from_bits` as the identity it is.
///
/// [`Effect`]: crate::profile::effect::Effect
/// [`Hold`]: crate::profile::hold::Hold
/// [`Sharing`]: crate::profile::sharing::Sharing
/// [`Profile`]: crate::profile::Profile
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Grant {
    /// Grants nothing.
    None = 0b00,
    /// Callers may share the trip and the answer.
    Ride = 0b01,
    /// Callers may share the trip.
    Batch = 0b10,
    /// Grants both.
    Both = 0b11,
}

impl Grant {
    pub const ALL: [Grant; 4] = [Grant::None, Grant::Ride, Grant::Batch, Grant::Both];

    /// The grant in the low two bits of `bits`; anything above is dropped. How the enums turn
    /// a discriminant into a grant.
    #[inline(always)]
    pub const fn from_bits(bits: u8) -> Grant {
        match bits & 0b11 {
            0b00 => Grant::None,
            0b01 => Grant::Ride,
            0b10 => Grant::Batch,
            _ => Grant::Both,
        }
    }

    /// The grant that lets callers do exactly this.
    #[inline(always)]
    pub const fn of(ride: bool, batch: bool) -> Grant {
        let ride = if ride { Grant::Ride.discriminant() } else { 0 };
        let batch = if batch {
            Grant::Batch.discriminant()
        } else {
            0
        };
        Grant::from_bits(ride | batch)
    }

    #[inline(always)]
    pub const fn ride(self) -> bool {
        self.discriminant() & Grant::Ride.discriminant() != 0
    }

    #[inline(always)]
    pub const fn batch(self) -> bool {
        self.discriminant() & Grant::Batch.discriminant() != 0
    }

    pub const fn riding(self) -> Grant {
        self.or(Grant::Ride)
    }

    pub const fn batching(self) -> Grant {
        self.or(Grant::Batch)
    }

    /// What both grant.
    #[inline(always)]
    pub const fn and(self, other: Grant) -> Grant {
        Grant::from_bits(self.discriminant() & other.discriminant())
    }

    /// What either grants.
    #[inline(always)]
    pub const fn or(self, other: Grant) -> Grant {
        Grant::from_bits(self.discriminant() | other.discriminant())
    }

    /// What this grants that `other` does not.
    #[inline(always)]
    pub const fn without(self, other: Grant) -> Grant {
        Grant::from_bits(self.discriminant() & !other.discriminant())
    }

    /// Everything this does not grant.
    #[inline(always)]
    pub const fn complement(self) -> Grant {
        Grant::from_bits(!self.discriminant())
    }

    /// Does this grant everything `needs` asks for?
    #[inline(always)]
    pub const fn covers(self, needs: Grant) -> bool {
        needs.discriminant() & !self.discriminant() == 0
    }

    /// Position in [`Grant::ALL`]: 0 to 3, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant() as usize
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Grant> {
        match bits {
            0b00 => Some(Grant::None),
            0b01 => Some(Grant::Ride),
            0b10 => Some(Grant::Batch),
            0b11 => Some(Grant::Both),
            _ => None,
        }
    }
}

/// Each set operation is the bit operation on the discriminants, so the mask on the packed
/// word and the methods here cannot disagree.
const _: () = {
    let mut i = 0;
    while i < Grant::ALL.len() {
        let a = Grant::ALL[i];
        let x = a.discriminant();
        let mut j = 0;
        while j < Grant::ALL.len() {
            let b = Grant::ALL[j];
            let y = b.discriminant();
            assert!(a.and(b).discriminant() == x & y, "and is AND");
            assert!(a.or(b).discriminant() == x | y, "or is OR");
            assert!(a.without(b).discriminant() == x & !y, "without is AND NOT");
            assert!(
                a.covers(b) == ((a.ride() || !b.ride()) && (a.batch() || !b.batch())),
                "covers is: everything needed is granted"
            );
            j += 1;
        }
        assert!(
            a.complement().discriminant() == !x & 0b11,
            "complement is NOT"
        );
        assert!(
            Grant::from_bits(x).discriminant() == x,
            "from_bits is the identity"
        );
        assert!(
            Grant::from_bits(x | 0b100).discriminant() == x,
            "above the two bits"
        );
        assert!(
            Grant::of(a.ride(), a.batch()).discriminant() == x,
            "of is the inverse"
        );
        i += 1;
    }
};
