use crate::lane::{
    lane,
    thermometer,
};

/// ## Fence
///
/// Whether an exclusive job has the pool. Open; then raised while the ordinary work drains;
/// then held while the job runs; then open again. Within one fence the bits only ever go on,
/// so raising and holding are each a `fetch_or`, and lowering clears both with one
/// `fetch_and`. Like [`Urgency`](crate::profile::Urgency) this is a thermometer code: held
/// keeps the raised bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Fence {
    /// No exclusive job. Ordinary work takes slots.
    Open = 0b00,
    /// An exclusive job is waiting for the ordinary work to drain. Nothing new takes a slot
    /// unless the policy lets it past.
    Raised = 0b01,
    /// The exclusive job is running. The pool is its.
    Held = 0b11,
}

lane!(Fence { Open, Raised, Held });

impl Fence {
    /// Is an exclusive job waiting or running?
    #[inline(always)]
    pub const fn raised(self) -> bool {
        self.discriminant() & Fence::Raised.discriminant() != 0
    }

    /// Is the exclusive job running?
    #[inline(always)]
    pub const fn held(self) -> bool {
        self.discriminant() & 0b10 != 0
    }
}

// The OR of any two fences is the further one along. Raising and holding depend on it.
thermometer!(Fence);
