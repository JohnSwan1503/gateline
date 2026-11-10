use crate::profile::grant::Grant;

/// ## Effect
///
/// How does this request affect the resource? Does the request change anything?
///
/// ## Notes:
///
/// - **Ordering**: A stronger effect ranks after a weaker one, so `>=` is "at least".
/// - **Encoding**: The low two bits are what the effect *withholds* from sharers, in [`Grant`]
///   bits, and [`Effect::WRITES`] is set when state changes. A write withholds nothing: an
///   identical write riding one already in flight is applied once, which is what an idempotent
///   commit wants, and a caller who marks a write rideable is vouching for exactly that.
///   Exclusive work withholds both. Each variant keeps the bits of the one before it, so like
///   [`Urgency`](crate::profile::Urgency) this is a thermometer code: the OR of two effects is
///   the stronger one, and [`Effect::grants`] is the complement of the low bits, not a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Effect {
    /// ## Read Only
    ///
    /// Nothing changes.
    ///
    /// Callers may batch: true
    /// Callers may ride: true
    ReadOnly = 0b000,
    /// ## Write
    ///
    /// State changes.
    ///
    /// Callers may batch: true
    /// Callers may ride: true, between identical writes. The caller is vouching that applying
    /// one of them is applying all of them.
    Write = 0b100,
    /// ## Exclusive
    ///
    /// Needs the pool to itself (schema changes, migrations).
    ///
    /// It will wait its turn like any other request. When its turn comes the scheduler
    /// fences: it grants nothing new except work the policy lets past and work nested in
    /// a job the fence waits for, waits for the rest to finish, runs this, then resumes.
    ///
    /// A policy may let a few jobs that passed run alongside it, and bounds how long the
    /// fence waits; see [`Policy::passes_fence`](crate::Policy::passes_fence).
    ///
    /// Callers may batch: false
    /// Callers may ride: false
    Exclusive = 0b111,
}

impl Effect {
    /// The bit set when state changes.
    pub const WRITES: u8 = 0b100;

    pub const ALL: [Effect; 3] = [Effect::ReadOnly, Effect::Write, Effect::Exclusive];

    /// What callers may share of this work: everything the low bits do not withhold.
    #[inline(always)]
    pub const fn grants(self) -> Grant {
        Grant::from_bits(self.discriminant()).complement()
    }

    /// Does state change?
    #[inline(always)]
    pub const fn writes(self) -> bool {
        self.discriminant() & Effect::WRITES != 0
    }

    /// Position in [`Effect::ALL`]: 0 to 2, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        match self {
            Effect::ReadOnly => 0,
            Effect::Write => 1,
            Effect::Exclusive => 2,
        }
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Effect> {
        match bits {
            0b000 => Some(Effect::ReadOnly),
            0b100 => Some(Effect::Write),
            0b111 => Some(Effect::Exclusive),
            _ => None,
        }
    }
}

/// The OR of any two effects is the stronger one, and the bits grant what the docs say.
const _: () = {
    let mut i = 0;
    while i < Effect::ALL.len() {
        let mut j = 0;
        while j < Effect::ALL.len() {
            let (a, b) = (Effect::ALL[i], Effect::ALL[j]);
            let stronger = if a.index() > b.index() { a } else { b };
            assert!(
                a.discriminant() | b.discriminant() == stronger.discriminant(),
                "effect discriminants must be a thermometer code"
            );
            j += 1;
        }
        i += 1;
    }
    assert!(matches!(Effect::ReadOnly.grants(), Grant::Both));
    assert!(!Effect::ReadOnly.writes());
    assert!(matches!(Effect::Write.grants(), Grant::Both));
    assert!(Effect::Write.writes());
    assert!(matches!(Effect::Exclusive.grants(), Grant::None));
    assert!(Effect::Exclusive.writes());
};
