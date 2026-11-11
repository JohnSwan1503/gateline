/// ## Role
///
/// How a request sits on its trip. The bits nest: a member is a rider with an answer of its
/// own, and a leader is a member who took the slot, so like [`Urgency`](crate::profile::Urgency) this is a thermometer
/// code, and [`Role::on_trip`], [`Role::own_answer`] and [`Role::leads`] are each one bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Role {
    /// Not on a trip: waiting, or refused.
    None = 0b000,
    /// Shares the trip and its answer.
    Rider = 0b001,
    /// Shares the trip, gets its own answer.
    Member = 0b011,
    /// Took the slot, runs the trip, finishes everyone on it.
    Leader = 0b111,
}

impl Role {
    #[cfg(any(test, feature = "internals"))]
    pub const ALL: [Role; 4] = [Role::None, Role::Rider, Role::Member, Role::Leader];

    #[inline(always)]
    pub const fn on_trip(self) -> bool {
        self.discriminant() & 0b001 != 0
    }

    #[inline(always)]
    pub const fn own_answer(self) -> bool {
        self.discriminant() & 0b010 != 0
    }

    #[cfg(any(test, feature = "internals"))]
    #[inline(always)]
    pub const fn leads(self) -> bool {
        self.discriminant() & 0b100 != 0
    }

    /// Position in [`Role::ALL`]: 0 to 3, for tables.
    #[cfg(any(test, feature = "internals"))]
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant().count_ones() as usize
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Role> {
        match bits {
            0b000 => Some(Role::None),
            0b001 => Some(Role::Rider),
            0b011 => Some(Role::Member),
            0b111 => Some(Role::Leader),
            _ => None,
        }
    }
}
