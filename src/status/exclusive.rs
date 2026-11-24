use crate::bitfield::{
    bitfield,
    thermometer,
};

/// Whether an exclusive job has the pool. Open; then draining while the ordinary work drains; then
/// held while the job runs; then open again. Within one exclusive job the bits only ever go on, so
/// starting the drain and holding are each a `fetch_or`, and ending the exclusive state clears
/// both with one `fetch_and`. Like [`Priority`](crate::profile::Priority) this is a thermometer
/// code: held keeps the draining bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum ExclusiveState {
    /// No exclusive job. Ordinary work takes slots.
    Open = 0b00,
    /// An exclusive job is waiting for the ordinary work to drain. Nothing new takes a slot unless
    /// the policy lets it bypass the exclusive state.
    Draining = 0b01,
    /// The exclusive job is running. The pool is its.
    Held = 0b11,
}

bitfield!(ExclusiveState {
    Open,
    Draining,
    Held
});

impl ExclusiveState {
    /// Is an exclusive job waiting or running?
    #[inline(always)]
    pub const fn is_active(self) -> bool {
        self.discriminant() & ExclusiveState::Draining.discriminant() != 0
    }

    /// Is the exclusive job running?
    #[inline(always)]
    pub const fn is_held(self) -> bool {
        self.discriminant() & 0b10 != 0
    }
}

// The OR of any two states is the further one along. Starting the drain and holding depend on it.
thermometer!(ExclusiveState);
