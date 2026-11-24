use std::{
    collections::HashSet,
    panic::catch_unwind,
};

use super::*;

/// How many of the 48 effect/hold/sharing triples hold together.
const CONSISTENT: usize = 26;

fn triples() -> impl Iterator<Item = (Effect, Hold, Sharing)> {
    Effect::ALL.into_iter().flat_map(|effect| {
        Hold::ALL.into_iter().flat_map(move |hold| {
            Sharing::ALL
                .into_iter()
                .map(move |sharing| (effect, hold, sharing))
        })
    })
}

fn profiles() -> impl Iterator<Item = Profile> {
    triples().flat_map(|(effect, hold, sharing)| {
        Priority::ALL
            .into_iter()
            .filter_map(move |urgency| Profile::try_new(effect, hold, sharing, urgency))
    })
}

#[test]
fn index_all_and_discriminant_agree() {
    for (i, v) in Effect::ALL.iter().enumerate() {
        assert_eq!(v.index(), i);
        assert_eq!(Effect::try_from_discriminant(v.discriminant()), Some(*v));
    }
    for (i, v) in Hold::ALL.iter().enumerate() {
        assert_eq!(v.index(), i);
        assert_eq!(Hold::try_from_discriminant(v.discriminant()), Some(*v));
    }
    for (i, v) in Sharing::ALL.iter().enumerate() {
        assert_eq!(v.index(), i);
        assert_eq!(Sharing::try_from_discriminant(v.discriminant()), Some(*v));
    }
    for (i, v) in Priority::ALL.iter().enumerate() {
        assert_eq!(v.index(), i);
        assert_eq!(Priority::try_from_discriminant(v.discriminant()), Some(*v));
    }
}

#[test]
fn urgency_is_a_thermometer_code() {
    for a in Priority::ALL {
        for b in Priority::ALL {
            assert_eq!(
                Priority::try_from_discriminant(a.discriminant() | b.discriminant()),
                Some(a.max(b))
            );
        }
    }
    assert_eq!(Priority::try_from_discriminant(0b010), None);
    assert_eq!(Priority::try_from_discriminant(0b100), None);
}

#[test]
fn effect_is_a_thermometer_code() {
    for a in Effect::ALL {
        for b in Effect::ALL {
            assert_eq!(
                Effect::try_from_discriminant(a.discriminant() | b.discriminant()),
                Some(a.max(b))
            );
            if a <= b {
                assert!(a.allows().covers(b.allows()), "stronger withholds more");
            }
        }
    }
    for junk in [0b001, 0b010, 0b011, 0b101, 0b110, 0b1000] {
        assert_eq!(
            Effect::try_from_discriminant(junk),
            None,
            "{junk:#05b} names no effect"
        );
    }
    assert!(!Effect::ReadOnly.writes());
    assert!(Effect::Write.writes());
    assert!(Effect::Exclusive.writes());
}

#[test]
fn what_each_effect_and_hold_allows_is_the_documented_table() {
    assert_eq!(Effect::ReadOnly.allows(), Sharing::Any);
    assert_eq!(
        Effect::Write.allows(),
        Sharing::Any,
        "an idempotent write rides"
    );
    assert_eq!(Effect::Exclusive.allows(), Sharing::Unshared);

    assert_eq!(Hold::Brief.allows(), Sharing::Any);
    assert_eq!(Hold::Long.allows(), Sharing::Coalesce);
    assert_eq!(Hold::Pinned.allows(), Sharing::Unshared);
    assert_eq!(Hold::OpenEnded.allows(), Sharing::Any);
    assert!(!Hold::Brief.needs_release());
    assert!(!Hold::Long.needs_release());
    assert!(Hold::Pinned.needs_release());
    assert!(Hold::OpenEnded.needs_release());

    assert_eq!(Sharing::Unshared.discriminant(), 0b00);
    assert_eq!(Sharing::Coalesce.discriminant(), 0b01);
    assert_eq!(Sharing::Batch.discriminant(), 0b10);
    assert_eq!(Sharing::Any.discriminant(), 0b11);
}

#[test]
fn sharing_is_its_two_bits() {
    for sharing in Sharing::ALL {
        assert_eq!(Sharing::from_bits(sharing.discriminant()), sharing);
        assert_eq!(Sharing::of(sharing.coalesces(), sharing.batches()), sharing);
    }
    assert_eq!(Sharing::Any.without(Sharing::Coalesce), Sharing::Batch);
    assert_eq!(Sharing::Any.without(Sharing::Batch), Sharing::Coalesce);
    assert_eq!(Sharing::Any.without(Sharing::Unshared), Sharing::Any);
    assert_eq!(Sharing::Coalesce.without(Sharing::Batch), Sharing::Coalesce);
    assert_eq!(Sharing::Unshared.without(Sharing::Any), Sharing::Unshared);
}

#[test]
fn sharing_is_a_two_bit_set() {
    assert_eq!(Sharing::Unshared.with_coalesce().with_batch(), Sharing::Any);
    assert_eq!(Sharing::Any.complement(), Sharing::Unshared);
    assert_eq!(Sharing::Coalesce.complement(), Sharing::Batch);
    assert_eq!(Sharing::Coalesce.and(Sharing::Batch), Sharing::Unshared);
    assert_eq!(Sharing::Coalesce.or(Sharing::Batch), Sharing::Any);
    assert_eq!(Sharing::Any.without(Sharing::Coalesce), Sharing::Batch);
    assert_eq!(Sharing::Coalesce.without(Sharing::Batch), Sharing::Coalesce);
    assert_eq!(
        Sharing::from_bits(0xFF),
        Sharing::Any,
        "high bits are dropped"
    );
    for a in Sharing::ALL {
        for b in Sharing::ALL {
            assert_eq!(a.covers(b), a.and(b) == b, "{a:?} covers {b:?}");
            assert_eq!(a.without(b), a.and(b.complement()));
        }
    }
    assert_eq!(format!("{:?}", Sharing::Any), "Any");
    assert_eq!(format!("{:?}", Sharing::Coalesce), "Coalesce");
}

#[test]
fn consistency_is_one_mask() {
    for (effect, hold, sharing) in triples() {
        let by_sharing = effect.allows().and(hold.allows()).covers(sharing);
        let by_mask = sharing.discriminant() & (effect.discriminant() | hold.discriminant()) == 0;
        assert_eq!(by_sharing, by_mask, "{effect:?} {hold:?} {sharing:?}");
        assert_eq!(
            Profile::try_new(effect, hold, sharing, Priority::Background).is_some(),
            by_mask
        );
    }
}

#[test]
fn only_exclusive_and_pinned_work_share_nothing() {
    let mut built = 0;
    for (effect, hold, sharing) in triples() {
        let profile = Profile::try_new(effect, hold, sharing, Priority::Interactive);
        if effect == Effect::Exclusive && sharing != Sharing::Unshared {
            assert!(profile.is_none(), "exclusive work shares nothing");
        }
        if hold == Hold::Pinned && sharing != Sharing::Unshared {
            assert!(profile.is_none(), "a pinned slot is one caller's");
        }
        if hold == Hold::Long && sharing.batches() {
            assert!(profile.is_none(), "a scan is not batched");
        }
        if sharing == Sharing::Unshared {
            assert!(profile.is_some(), "singular work needs nothing");
        }
        if effect != Effect::Exclusive && matches!(hold, Hold::Brief | Hold::OpenEnded) {
            assert!(
                profile.is_some(),
                "short of exclusive, brief work shares freely"
            );
        }
        built += profile.is_some() as usize;
    }
    assert_eq!(built, CONSISTENT);
    assert!(
        Profile::try_new(
            Effect::Write,
            Hold::Brief,
            Sharing::Coalesce,
            Priority::Interactive
        )
        .is_some(),
        "an idempotent commit rides"
    );
    assert!(
        Profile::try_new(
            Effect::Write,
            Hold::Brief,
            Sharing::Any,
            Priority::Interactive
        )
        .is_some(),
        "and batches"
    );
}

#[test]
fn the_ready_made_profiles_are_what_they_say() {
    let made = |effect, sharing| Profile::new(effect, Hold::Brief, sharing, Priority::Interactive);
    assert_eq!(Profile::read(), made(Effect::ReadOnly, Sharing::Coalesce));
    assert_eq!(
        Profile::read_batched(),
        made(Effect::ReadOnly, Sharing::Batch)
    );
    assert_eq!(Profile::write(), made(Effect::Write, Sharing::Unshared));
    assert_eq!(
        Profile::write_batched(),
        made(Effect::Write, Sharing::Batch)
    );
}

#[test]
fn new_panics_exactly_where_try_new_is_none() {
    for (effect, hold, sharing) in triples() {
        let strict = Profile::try_new(effect, hold, sharing, Priority::Critical);
        let loud = catch_unwind(|| Profile::new(effect, hold, sharing, Priority::Critical)).ok();
        assert_eq!(strict, loud, "{effect:?} {hold:?} {sharing:?}");
    }
}

#[test]
fn bits_round_trip_every_profile() {
    let mut seen = HashSet::new();
    for profile in profiles() {
        let bits = profile.to_bits();
        assert_eq!(Profile::from_bits(bits), Some(profile));
        assert_eq!(unsafe { Profile::from_bits_unchecked(bits) }, profile);
        assert!(seen.insert(bits), "two profiles share a word");
    }
    assert_eq!(seen.len(), CONSISTENT * Priority::ALL.len());
}

#[test]
fn from_bits_rejects_junk() {
    let word = |bytes: [u8; 4]| u32::from_ne_bytes(bytes);
    for effect in [0b001, 0b010, 0b011, 0b101, 0b110, 0b1000] {
        assert_eq!(
            Profile::from_bits(word([effect, 0, 0, 0])),
            None,
            "effect {effect:#05b} names no variant"
        );
    }
    for hold in [0b001, 0b011, 0b101, 0b110, 0b1000] {
        assert_eq!(
            Profile::from_bits(word([0, hold, 0, 0])),
            None,
            "hold {hold:#05b} names no variant"
        );
    }
    assert_eq!(
        Profile::from_bits(word([0, 0, 0b100, 0])),
        None,
        "sharing out of range"
    );
    assert_eq!(
        Profile::from_bits(word([0, 0, 0, 0b010])),
        None,
        "urgency not a thermometer code"
    );
    assert_eq!(
        Profile::from_bits(word([0b100, 0b010, 0b10, 0b001])),
        None,
        "batchable scan"
    );
    assert_eq!(
        Profile::from_bits(word([0b000, 0b010, 0b11, 0b001])),
        None,
        "a scan that batches as well as rides"
    );
    assert_eq!(
        Profile::from_bits(word([0b000, 0b111, 0b01, 0b011])),
        None,
        "rideable pinned read"
    );
    assert_eq!(
        Profile::from_bits(word([0b111, 0b000, 0b01, 0b111])),
        None,
        "rideable exclusive"
    );
    assert_eq!(
        Profile::from_bits(word([0b100, 0b000, 0b01, 0b011])),
        Some(Profile::new(
            Effect::Write,
            Hold::Brief,
            Sharing::Coalesce,
            Priority::Interactive
        )),
        "an idempotent write rides"
    );
    assert_eq!(
        Profile::from_bits(word([0b100, 0b000, 0b11, 0b011])),
        Some(Profile::new(
            Effect::Write,
            Hold::Brief,
            Sharing::Any,
            Priority::Interactive
        )),
        "and batches"
    );
    assert_eq!(
        Profile::from_bits(0),
        Some(Profile::new(
            Effect::ReadOnly,
            Hold::Brief,
            Sharing::Unshared,
            Priority::BestEffort
        ))
    );
}

#[test]
fn every_word_a_promotion_can_reach_is_a_profile() {
    for profile in profiles() {
        let bits = profile.to_bits();
        for urgency in Priority::ALL {
            assert_eq!(
                Profile::from_bits(bits | priority_bits(urgency)),
                Some(profile.promoted(urgency))
            );
        }
    }
}

#[test]
fn profile_is_one_word() {
    assert_eq!(size_of::<Profile>(), 4);
    assert_eq!(align_of::<Profile>(), 1);
}
