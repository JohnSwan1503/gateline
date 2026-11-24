//! Lanes: the one-byte enums the words are made of.
//!
//! A word is a few lanes side by side, and each lane moves by one instruction: a `fetch_or`
//! to record something, a `fetch_and` to give something up. That only works if the lane's
//! variants are chosen so the instruction always lands on another variant. The macros here
//! write out what every lane has, and check at compile time what each one claims.

/// What every lane has: its variants in the order declared, its bits, and the way back from
/// bits. `bitfield!(ExclusiveState { Open, Draining, Held })`, after the `#[repr(u8)]` enum itself.
macro_rules! bitfield {
    ($name:ident { $($variant:ident),+ $(,)? }) => {
        impl $name {
            /// Every variant, in the order declared.
            #[allow(dead_code)]
            pub const ALL: [$name; [$($name::$variant),+].len()] = [$($name::$variant),+];

            /// The variant's bits, as they sit in a word.
            #[inline(always)]
            pub const fn discriminant(self) -> u8 {
                self as u8
            }

            /// The variant with exactly these bits, if there is one.
            #[allow(dead_code)]
            #[inline(always)]
            pub const fn try_from_discriminant(bits: u8) -> Option<$name> {
                match bits {
                    $(bits if bits == $name::$variant as u8 => Some($name::$variant),)+
                    _ => None,
                }
            }
        }
    };
}

/// A lane whose variants, in the order declared, each keep the bits of the one before and add
/// their own. So the OR of any two is the later one and the AND the earlier: raising the lane
/// is one `fetch_or`, lowering it one `fetch_and`, and it never holds anything but a variant.
macro_rules! thermometer {
    ($name:ident) => {
        const _: () = {
            let mut i = 1;
            while i < $name::ALL.len() {
                let below = $name::ALL[i - 1].discriminant();
                let above = $name::ALL[i].discriminant();
                assert!(
                    below & above == below && below != above,
                    concat!(
                        stringify!($name),
                        " discriminants must be a thermometer code"
                    )
                );
                i += 1;
            }
        };
    };
}

/// A lane closed under OR: any two variants' bits together are a variant's. So recording an
/// event is one `fetch_or`, and `record` is that OR, by value.
macro_rules! or_closed {
    ($name:ident) => {
        impl $name {
            /// This with `event` recorded as well: the OR of the two.
            #[allow(dead_code)]
            #[inline(always)]
            pub const fn record(self, event: $name) -> $name {
                match $name::try_from_discriminant(self.discriminant() | event.discriminant()) {
                    Some(both) => both,
                    None => unreachable!(),
                }
            }
        }

        const _: () = {
            let mut i = 0;
            while i < $name::ALL.len() {
                let mut j = 0;
                while j < $name::ALL.len() {
                    let both = $name::ALL[i].discriminant() | $name::ALL[j].discriminant();
                    assert!(
                        $name::try_from_discriminant(both).is_some(),
                        concat!(stringify!($name), " must be closed under OR")
                    );
                    j += 1;
                }
                i += 1;
            }
        };
    };
}

pub(crate) use bitfield;
pub(crate) use or_closed;
pub(crate) use thermometer;
