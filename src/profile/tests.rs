use std::{
    collections::HashSet,
    panic::catch_unwind,
    sync::Arc,
    thread,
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
        Urgency::ALL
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
    for (i, v) in Urgency::ALL.iter().enumerate() {
        assert_eq!(v.index(), i);
        assert_eq!(Urgency::try_from_discriminant(v.discriminant()), Some(*v));
    }
}

#[test]
fn urgency_is_a_thermometer_code() {
    for a in Urgency::ALL {
        for b in Urgency::ALL {
            assert_eq!(
                Urgency::try_from_discriminant(a.discriminant() | b.discriminant()),
                Some(a.max(b))
            );
        }
    }
    assert_eq!(Urgency::try_from_discriminant(0b010), None);
    assert_eq!(Urgency::try_from_discriminant(0b100), None);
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
                assert!(a.grants().covers(b.grants()), "stronger withholds more");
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
fn grants_and_needs_are_the_documented_tables() {
    assert_eq!(Effect::ReadOnly.grants(), Grant::Both);
    assert_eq!(
        Effect::Write.grants(),
        Grant::Both,
        "an idempotent write rides"
    );
    assert_eq!(Effect::Exclusive.grants(), Grant::None);

    assert_eq!(Hold::Brief.grants(), Grant::Both);
    assert_eq!(Hold::Long.grants(), Grant::Ride);
    assert_eq!(Hold::Pinned.grants(), Grant::None);
    assert_eq!(Hold::OpenEnded.grants(), Grant::Both);
    assert!(!Hold::Brief.needs_release());
    assert!(!Hold::Long.needs_release());
    assert!(Hold::Pinned.needs_release());
    assert!(Hold::OpenEnded.needs_release());

    assert_eq!(Sharing::Singular.needs(), Grant::None);
    assert_eq!(Sharing::Rideable.needs(), Grant::Ride);
    assert_eq!(Sharing::Batchable.needs(), Grant::Batch);
    assert_eq!(Sharing::Any.needs(), Grant::Both);
}

#[test]
fn sharing_is_the_grant_lane() {
    for sharing in Sharing::ALL {
        assert_eq!(Sharing::from_grant(sharing.needs()), sharing);
    }
    for grant in Grant::ALL {
        assert_eq!(Sharing::from_grant(grant).needs(), grant);
    }
    assert_eq!(Sharing::Any.without(Grant::Ride), Sharing::Batchable);
    assert_eq!(Sharing::Any.without(Grant::Batch), Sharing::Rideable);
    assert_eq!(Sharing::Any.without(Grant::None), Sharing::Any);
    assert_eq!(Sharing::Rideable.without(Grant::Batch), Sharing::Rideable);
    assert_eq!(Sharing::Singular.without(Grant::Both), Sharing::Singular);
}

#[test]
fn grant_is_a_two_bit_set() {
    assert_eq!(Grant::None.riding().batching(), Grant::Both);
    assert_eq!(Grant::Both.complement(), Grant::None);
    assert_eq!(Grant::Ride.complement(), Grant::Batch);
    assert_eq!(Grant::Ride.and(Grant::Batch), Grant::None);
    assert_eq!(Grant::Ride.or(Grant::Batch), Grant::Both);
    assert_eq!(Grant::Both.without(Grant::Ride), Grant::Batch);
    assert_eq!(Grant::Ride.without(Grant::Batch), Grant::Ride);
    assert_eq!(Grant::from_bits(0xFF), Grant::Both, "high bits are dropped");
    for a in Grant::ALL {
        for b in Grant::ALL {
            assert_eq!(a.covers(b), a.and(b) == b, "{a:?} covers {b:?}");
            assert_eq!(a.without(b), a.and(b.complement()));
        }
    }
    assert_eq!(format!("{:?}", Grant::Both), "Both");
    assert_eq!(format!("{:?}", Grant::Ride), "Ride");
}

#[test]
fn consistency_is_one_mask() {
    for (effect, hold, sharing) in triples() {
        let by_grant = effect.grants().and(hold.grants()).covers(sharing.needs());
        let by_mask = sharing.discriminant() & (effect.discriminant() | hold.discriminant()) == 0;
        assert_eq!(by_grant, by_mask, "{effect:?} {hold:?} {sharing:?}");
        assert_eq!(
            Profile::try_new(effect, hold, sharing, Urgency::Deferred).is_some(),
            by_mask
        );
    }
}

#[test]
fn only_exclusive_and_pinned_work_share_nothing() {
    let mut built = 0;
    for (effect, hold, sharing) in triples() {
        let profile = Profile::try_new(effect, hold, sharing, Urgency::Interactive);
        if effect == Effect::Exclusive && sharing != Sharing::Singular {
            assert!(profile.is_none(), "exclusive work shares nothing");
        }
        if hold == Hold::Pinned && sharing != Sharing::Singular {
            assert!(profile.is_none(), "a pinned slot is one caller's");
        }
        if hold == Hold::Long && sharing.needs().batch() {
            assert!(profile.is_none(), "a scan is not batched");
        }
        if sharing == Sharing::Singular {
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
            Sharing::Rideable,
            Urgency::Interactive
        )
        .is_some(),
        "an idempotent commit rides"
    );
    assert!(
        Profile::try_new(
            Effect::Write,
            Hold::Brief,
            Sharing::Any,
            Urgency::Interactive
        )
        .is_some(),
        "and batches"
    );
}

#[test]
fn new_panics_exactly_where_try_new_is_none() {
    for (effect, hold, sharing) in triples() {
        let strict = Profile::try_new(effect, hold, sharing, Urgency::Critical);
        let loud = catch_unwind(|| Profile::new(effect, hold, sharing, Urgency::Critical)).ok();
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
    assert_eq!(seen.len(), CONSISTENT * Urgency::ALL.len());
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
            Sharing::Rideable,
            Urgency::Interactive
        )),
        "an idempotent write rides"
    );
    assert_eq!(
        Profile::from_bits(word([0b100, 0b000, 0b11, 0b011])),
        Some(Profile::new(
            Effect::Write,
            Hold::Brief,
            Sharing::Any,
            Urgency::Interactive
        )),
        "and batches"
    );
    assert_eq!(
        Profile::from_bits(0),
        Some(Profile::new(
            Effect::ReadOnly,
            Hold::Brief,
            Sharing::Singular,
            Urgency::Opportunistic
        ))
    );
}

#[test]
fn every_word_an_atomic_can_reach_is_a_profile() {
    for profile in profiles() {
        let bits = profile.to_bits();
        for grant in Grant::ALL {
            let narrowed = bits & !sharing_bits(grant);
            assert_eq!(Profile::from_bits(narrowed), Some(profile.narrowed(grant)));
            for urgency in Urgency::ALL {
                let promoted = bits | urgency_bits(urgency);
                assert_eq!(
                    Profile::from_bits(promoted),
                    Some(profile.promoted(urgency))
                );
                assert_eq!(
                    Profile::from_bits(promoted & !sharing_bits(grant)),
                    Some(profile.promoted(urgency).narrowed(grant))
                );
            }
        }
    }
}

#[test]
fn promotion_only_rises_and_solo_only_narrows() {
    const START: Profile = Profile::write_batched().with_urgency(Urgency::Opportunistic);
    let profile = AtomicProfile::new(START);

    assert_eq!(
        profile.promote(Urgency::Deferred),
        START,
        "returns what it replaced"
    );
    assert_eq!(profile.urgency(), Urgency::Deferred);
    assert_eq!(
        profile.promote(Urgency::Opportunistic).urgency(),
        Urgency::Deferred
    );
    assert_eq!(profile.urgency(), Urgency::Deferred, "never lowers");
    assert!(profile.promote(Urgency::Interactive).urgency() < Urgency::Interactive);
    assert_eq!(profile.urgency(), Urgency::Interactive);

    assert_eq!(
        profile.solo().sharing(),
        Sharing::Batchable,
        "the call that sealed it sees what it sealed"
    );
    assert_eq!(
        profile.solo().sharing(),
        Sharing::Singular,
        "a second call sees it already sealed"
    );
    assert_eq!(profile.sharing(), Sharing::Singular);

    assert_eq!(profile.load(), START.promoted(Urgency::Interactive).solo());
    assert_eq!(profile.load(), Profile::write());
}

#[test]
fn narrowing_gives_up_one_way_at_a_time() {
    const START: Profile = Profile::new(
        Effect::Write,
        Hold::Brief,
        Sharing::Any,
        Urgency::Interactive,
    );
    assert_eq!(START.narrowed(Grant::None), START);
    assert_eq!(START.narrowed(Grant::Ride).sharing(), Sharing::Batchable);
    assert_eq!(START.narrowed(Grant::Batch).sharing(), Sharing::Rideable);
    assert_eq!(START.narrowed(Grant::Both), START.solo());

    let profile = AtomicProfile::new(START);
    assert_eq!(
        profile.narrow(Grant::Ride),
        START,
        "returns what it replaced"
    );
    assert_eq!(profile.sharing(), Sharing::Batchable);
    assert_eq!(
        profile.narrow(Grant::Ride).sharing(),
        Sharing::Batchable,
        "nothing left to give up"
    );
    assert_eq!(profile.narrow(Grant::Batch).sharing(), Sharing::Batchable);
    assert_eq!(profile.sharing(), Sharing::Singular);
    assert_eq!(profile.load(), START.solo());
}

#[test]
fn compare_exchange_swaps_only_what_it_saw() {
    let profile = AtomicProfile::new(Profile::read());
    let seen = profile.load();
    let claimed = seen.solo().promoted(Urgency::Critical);
    assert_eq!(profile.compare_exchange(seen, claimed), Ok(seen));
    assert_eq!(profile.load(), claimed);

    assert_eq!(
        profile.compare_exchange(seen, Profile::read()),
        Err(claimed),
        "a stale view loses"
    );
    assert_eq!(profile.load(), claimed);

    let profile = AtomicProfile::new(Profile::read().with_urgency(Urgency::Deferred));
    let seen = profile.load();
    profile.promote(Urgency::Interactive);
    assert_eq!(
        profile.compare_exchange(seen, seen.solo()),
        Err(seen.promoted(Urgency::Interactive)),
        "a promotion in between fails the swap"
    );
    assert_eq!(
        profile.sharing(),
        Sharing::Rideable,
        "so the claim did not go through"
    );
}

#[test]
fn try_update_applies_or_declines() {
    let claim = |profile: Profile| (profile.sharing() == Sharing::Rideable).then(|| profile.solo());
    let profile = AtomicProfile::new(Profile::read());
    assert_eq!(profile.try_update(claim), Ok(Profile::read()));
    assert_eq!(profile.load(), Profile::read().solo());
    assert_eq!(profile.try_update(claim), Err(Profile::read().solo()));
    assert_eq!(profile.load(), Profile::read().solo());
}

#[test]
fn exclusive_access_skips_the_atomics() {
    let mut profile = AtomicProfile::from(Profile::read());
    *profile.get_mut() = Profile::write();
    assert_eq!(profile.load(), Profile::write());
    assert_eq!(profile.into_inner(), Profile::write());
}

#[test]
fn concurrent_promotion_and_narrowing_stay_consistent() {
    const START: Profile = Profile::new(
        Effect::Write,
        Hold::Brief,
        Sharing::Any,
        Urgency::Opportunistic,
    );
    let profile = Arc::new(AtomicProfile::new(START));
    let threads: Vec<_> = (0..8)
        .map(|i| {
            let profile = Arc::clone(&profile);
            thread::spawn(move || {
                for _ in 0..1000 {
                    match i % 4 {
                        0 => profile.promote(Urgency::ALL[i / 4 + 1]),
                        1 => profile.narrow(Grant::Ride),
                        2 => profile.narrow(Grant::Batch),
                        _ => profile.solo(),
                    };
                    assert!(Profile::from_bits(profile.load().to_bits()).is_some());
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    let end = profile.load();
    assert_eq!(
        end.urgency(),
        Urgency::Interactive,
        "the highest any thread asked for"
    );
    assert_eq!(end, START.promoted(Urgency::Interactive).solo());
}

#[test]
fn only_one_claim_wins() {
    let profile = Arc::new(AtomicProfile::new(Profile::write_batched()));
    let winners: usize = (0..8)
        .map(|_| {
            let profile = Arc::clone(&profile);
            thread::spawn(move || (profile.solo().sharing() == Sharing::Batchable) as usize)
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .sum();
    assert_eq!(winners, 1, "exactly one caller sees the byte it cleared");
}

#[test]
fn profile_is_one_word() {
    assert_eq!(size_of::<Profile>(), 4);
    assert_eq!(size_of::<AtomicProfile>(), 4);
    assert_eq!(align_of::<Profile>(), 1);
}

#[test]
fn debug_shows_the_profile_not_the_word() {
    let profile = AtomicProfile::new(Profile::read());
    assert_eq!(format!("{profile:?}"), format!("{:?}", Profile::read()));
}
