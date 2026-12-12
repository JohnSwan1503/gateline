use crate::bitfield::{
    bitfield,
    thermometer,
};

/// Exclusive drain lifecycle of a pool.
///
/// Advances `Open -> Draining -> Held` via bitwise OR (thermometer-encoded discriminants) and
/// returns to `Open` when the exclusive job completes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum ExclusiveState {
    /// No exclusive job is active; ordinary work is admitted normally.
    Open = 0b00,
    /// An exclusive job is waiting for in-flight ordinary work to finish; only policy-permitted
    /// bypass work may enter.
    Draining = 0b01,
    /// The exclusive job is running with exclusive ownership of the pool.
    Held = 0b11,
}

bitfield!(ExclusiveState {
    Open,
    Draining,
    Held
});

impl ExclusiveState {
    /// Returns `true` if an exclusive drain is underway or held (`Draining` or `Held`).
    #[inline(always)]
    pub const fn is_active(self) -> bool {
        self.discriminant() & ExclusiveState::Draining.discriminant() != 0
    }

    /// Returns `true` if an exclusive job is currently running (`Held`).
    #[inline(always)]
    pub const fn is_held(self) -> bool {
        self.discriminant() & 0b10 != 0
    }
}

// The OR of any two states is the further one along. Starting the drain and holding depend on it.
thermometer!(ExclusiveState);
