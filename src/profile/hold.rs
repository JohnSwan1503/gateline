use crate::profile::grant::Grant;

/// ## Hold
///
/// How long does a request keep its slot, and can the resource tell when it is done?
///
/// ## Notes:
///
/// - **Ordering**: None. Holds are not a chain: an open-ended subscription can be shared where
///   a pinned transaction cannot, so unlike [`Urgency`](crate::profile::Urgency) the OR of two
///   holds is not a hold.
/// - **Encoding**: The low two bits are what the hold *withholds* from sharers, in [`Grant`]
///   bits, and [`Hold::RELEASE`] is set when the resource cannot tell when the slot is done, so
///   the caller must say. What the bits buy is that [`Hold::grants`] and
///   [`Hold::needs_release`] are masks, not tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Hold {
    /// ## Brief
    ///
    /// One round trip. Cheap to perform.
    ///
    /// ### Examples:
    ///
    /// - Single statement transactions
    /// - Inserts
    /// - Updates
    /// - Deletes
    ///
    /// ### Notes:
    ///
    /// - **Slot requires release notification**: false
    /// - **Callers may batch**: true
    /// - **Callers may ride**: true
    Brief = 0b000,
    /// ## Long
    ///
    /// One round trip. Seconds to minutes to perform.
    ///
    /// ### Examples:
    ///
    /// - Table scans
    /// - Bulk loads
    ///
    /// ### Notes:
    ///
    /// - **Slot requires release notification**: false
    /// - **Callers may batch**: false
    /// - **Callers may ride**: true
    Long = 0b010,
    /// ## Pinned
    ///
    /// Held by the caller across several calls.
    ///
    /// ### Examples:
    ///
    /// - Multi-statement transactions
    /// - Multi-part uploads
    ///
    /// ### Notes:
    ///
    /// - **Slot requires release notification**: true
    /// - **Callers may batch**: false
    /// - **Callers may ride**: false
    Pinned = 0b111,
    /// ## Open Ended
    ///
    /// Ends only when the client goes away.
    ///
    /// ### Examples:
    ///
    /// - LISTEN/NOTIFY
    /// - Change feeds
    /// - subscriptions
    ///
    /// ### Notes
    ///
    /// - Keep these out of the general slots. A custom [`Policy`](crate::Policy)
    ///   must do the same in [`Policy::may_take`](crate::Policy::may_take).
    /// - **Slot requires release notification**: true
    /// - **Callers may batch**: true
    /// - **Callers may ride**: true
    OpenEnded = 0b100,
}

impl Hold {
    /// The bit set when the caller, not the resource, ends the hold.
    pub const RELEASE: u8 = 0b100;

    pub const ALL: [Hold; 4] = [Hold::Brief, Hold::Long, Hold::Pinned, Hold::OpenEnded];

    /// What callers may share of this work: everything the low bits do not withhold.
    #[inline(always)]
    pub const fn grants(self) -> Grant {
        Grant::from_bits(self.discriminant()).complement()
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

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Hold> {
        match bits {
            0b000 => Some(Hold::Brief),
            0b010 => Some(Hold::Long),
            0b111 => Some(Hold::Pinned),
            0b100 => Some(Hold::OpenEnded),
            _ => None,
        }
    }
}

/// The bits grant and require what the docs say.
const _: () = {
    assert!(matches!(Hold::Brief.grants(), Grant::Both));
    assert!(!Hold::Brief.needs_release());
    assert!(matches!(Hold::Long.grants(), Grant::Ride));
    assert!(!Hold::Long.needs_release());
    assert!(matches!(Hold::Pinned.grants(), Grant::None));
    assert!(Hold::Pinned.needs_release());
    assert!(matches!(Hold::OpenEnded.grants(), Grant::Both));
    assert!(Hold::OpenEnded.needs_release());
};
