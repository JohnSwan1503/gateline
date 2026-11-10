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

impl Fence {
    pub const ALL: [Fence; 3] = [Fence::Open, Fence::Raised, Fence::Held];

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

    /// Position in [`Fence::ALL`]: 0 to 2, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant().count_ones() as usize
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Fence> {
        match bits {
            0b00 => Some(Fence::Open),
            0b01 => Some(Fence::Raised),
            0b11 => Some(Fence::Held),
            _ => None,
        }
    }
}

/// The OR of any two fences is the further one along. Raising and holding depend on it.
const _: () = {
    let mut i = 0;
    while i < Fence::ALL.len() {
        let mut j = 0;
        while j < Fence::ALL.len() {
            let (a, b) = (Fence::ALL[i], Fence::ALL[j]);
            let further = if a.index() > b.index() { a } else { b };
            assert!(
                a.discriminant() | b.discriminant() == further.discriminant(),
                "fence discriminants must be a thermometer code"
            );
            j += 1;
        }
        i += 1;
    }
};
