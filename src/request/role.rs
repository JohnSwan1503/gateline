use crate::bitfield::{
    bitfield,
    thermometer,
};

/// How a request sits in its group. The bits nest: a member is a follower with a response of its
/// own, and a leader is a member who took the slot, so like [`Priority`](crate::profile::Priority)
/// this is a thermometer code, and [`Role::in_group`], [`Role::own_response`] and [`Role::leads`]
/// are each one bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Role {
    /// Not in a group: waiting, or rejected.
    None = 0b000,
    /// Shares the group and its response.
    Follower = 0b001,
    /// Shares the group, gets its own response.
    Member = 0b011,
    /// Took the slot, runs the group, finishes everyone on it.
    Leader = 0b111,
}

bitfield!(Role {
    None,
    Follower,
    Member,
    Leader
});
thermometer!(Role);

impl Role {
    #[inline(always)]
    pub const fn in_group(self) -> bool {
        self.discriminant() & 0b001 != 0
    }

    #[inline(always)]
    pub const fn own_response(self) -> bool {
        self.discriminant() & 0b010 != 0
    }

    #[cfg(any(test, feature = "internals"))]
    #[inline(always)]
    pub const fn leads(self) -> bool {
        self.discriminant() & 0b100 != 0
    }
}
