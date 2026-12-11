use std::{
    collections::HashSet,
    sync::Arc,
    thread,
};

use super::*;

#[test]
fn zero_is_never_an_index_and_the_rest_are_distinct() {
    let slab = Slab::new(5, |index| index);
    assert_eq!(slab.capacity(), 5);
    let claimed: Vec<u16> = (0..5).map(|_| slab.claim_from(1).unwrap()).collect();
    assert_eq!(claimed, vec![1, 2, 3, 4, 5]);
    assert_eq!(slab.claim(), None, "full");
    for index in claimed {
        assert!(slab.is_claimed(index));
        assert_eq!(
            *slab.get(index),
            index,
            "entries are built from their index"
        );
    }
}

#[test]
fn release_makes_room() {
    let slab = Slab::new(3, |_| ());
    let a = slab.claim_from(1).unwrap();
    let b = slab.claim_from(1).unwrap();
    let c = slab.claim_from(1).unwrap();
    assert_eq!(slab.claim(), None);
    slab.release(b);
    assert!(!slab.is_claimed(b));
    assert_eq!(slab.claim(), Some(b), "the one free index, from any start");
    slab.release(a);
    slab.release(c);
    assert_eq!(
        slab.claim_from(1),
        Some(a),
        "the first free at or after the start"
    );
}

#[test]
fn bits_past_the_capacity_are_never_claimed() {
    for capacity in [1, 63, 64, 65, 70, 128, 130] {
        let slab = Slab::new(capacity, |_| ());
        let mut seen = HashSet::new();
        while let Some(index) = slab.claim() {
            assert!((1..=capacity).contains(&index), "{index} of {capacity}");
            assert!(seen.insert(index), "{index} twice");
        }
        assert_eq!(seen.len(), capacity as usize, "capacity {capacity}");
    }
    let empty: Slab<()> = Slab::new(0, |_| ());
    assert_eq!(empty.claim(), None);
}

#[test]
fn concurrent_claims_are_distinct() {
    let slab = Arc::new(Slab::new(200, |_| ()));
    let claimed: Vec<u16> = (0..8)
        .map(|_| {
            let slab = Arc::clone(&slab);
            thread::spawn(move || (0..25).map(|_| slab.claim().unwrap()).collect::<Vec<_>>())
        })
        .collect::<Vec<_>>()
        .into_iter()
        .flat_map(|thread| thread.join().unwrap())
        .collect();
    let distinct: HashSet<u16> = claimed.iter().copied().collect();
    assert_eq!(distinct.len(), 200, "every claim got its own index");
    assert!(distinct.iter().all(|index| (1..=200).contains(index)));
    assert_eq!(slab.claim(), None);
}

#[test]
#[should_panic(expected = "index zero means none")]
fn index_zero_is_not_an_entry() {
    let slab = Slab::new(1, |_| ());
    slab.get(0);
}

#[test]
#[should_panic(expected = "no such index")]
fn past_the_capacity_is_not_an_entry() {
    let slab = Slab::new(1, |_| ());
    slab.release(2);
}

#[test]
fn claim_from_starts_where_asked_and_wraps() {
    // Two words: indices 1..=64, then 65..=70.
    let slab = Slab::new(70, |_| ());
    assert_eq!(slab.claim_from(67), Some(67));
    assert_eq!(slab.claim_from(67), Some(68), "the next free at or after");
    assert_eq!(slab.claim_from(70), Some(70), "the last index");
    assert_eq!(slab.claim_from(70), Some(1), "wraps to the first word");
    assert_eq!(slab.claim_from(0), Some(2), "zero is clamped to one");
    assert_eq!(
        slab.claim_from(u16::MAX),
        Some(3),
        "past the end is clamped to the end, which is taken, so it wraps"
    );
    assert_eq!(
        slab.claim_from(66),
        Some(66),
        "free, just before the first ones taken"
    );
    assert_eq!(slab.claim_from(69), Some(69));
    assert_eq!(
        slab.claim_from(69),
        Some(4),
        "the rest of the last word is taken, so it wraps"
    );
    let mut seen = HashSet::from([67, 68, 70, 1, 2, 3, 66, 69, 4]);
    while let Some(index) = slab.claim_from(40) {
        assert!(seen.insert(index), "{index} twice");
    }
    assert_eq!(seen.len(), 70, "every index, from any start");
    slab.release(40);
    assert_eq!(
        slab.claim_from(41),
        Some(40),
        "all the way round to just before the start"
    );
}

#[test]
fn a_thread_keeps_its_home_in_each_slab_it_claims_from_in_turn() {
    let slabs = [70, 300, 1000, 0].map(|capacity| Slab::new(capacity, |_| ()));
    let homes = slabs.each_ref().map(|slab| match slab.capacity() as usize {
        0 => 0,
        capacity => (thread_ordinal() * 67 % capacity) as u16 + 1,
    });
    for _ in 0..3 {
        assert_eq!(
            slabs.each_ref().map(Slab::home),
            homes,
            "kept, or worked out again, never another slab's"
        );
    }
}

#[test]
fn threads_start_in_different_places() {
    let slab = Arc::new(Slab::new(1024, |_| ()));
    let firsts: Vec<u16> = (0..8)
        .map(|_| {
            let slab = Arc::clone(&slab);
            thread::spawn(move || slab.claim().unwrap())
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    let words: HashSet<usize> = firsts
        .iter()
        .map(|&index| (index as usize - 1) / 64)
        .collect();
    assert!(
        words.len() >= 4,
        "eight threads, {} words: {firsts:?}",
        words.len()
    );
}

#[test]
fn claim_home_takes_this_threads_home_blind_and_scans_on_if_it_is_taken() {
    let slab = Slab::new(64, |_| ());
    let home = slab.claim_home().expect("room");
    assert_eq!(home, slab.home(), "its home, when free");
    slab.release(home);
    assert_eq!(slab.claim_home(), Some(home), "again, once released");
    let next = slab.claim_home().expect("room");
    assert_ne!(next, home, "taken: the scan goes on from it");
    assert_eq!(next, home % 64 + 1, "to the next free index");
    let mut held = vec![home, next];
    while let Some(index) = slab.claim_home() {
        held.push(index);
    }
    held.sort_unstable();
    assert_eq!(held, (1..=64).collect::<Vec<_>>(), "every index, once each");
    for index in held {
        slab.release(index);
    }
    let empty = Slab::new(0, |_| ());
    assert_eq!(empty.claim_home(), None);
}

#[test]
fn a_spread_slab_hands_out_every_index_once_and_no_bit_past_each_words_share() {
    for (capacity, per_word) in [(64, 4), (64, 1), (10, 4), (100, 8), (64, 64), (3, 2)] {
        let slab = Slab::spread(capacity, per_word, |index| index);
        let mut held: Vec<u16> = std::iter::from_fn(|| slab.claim()).collect();
        held.sort_unstable();
        assert_eq!(
            held,
            (1..=capacity).collect::<Vec<_>>(),
            "{capacity}/{per_word}"
        );
        for &index in &held {
            assert!(slab.is_claimed(index));
            assert_eq!(*slab.get(index), index);
        }
        let words = usize::from(capacity).div_ceil(per_word.next_power_of_two());
        assert_eq!(slab.claimed.len(), words, "a word per {per_word}");
        for index in held {
            slab.release(index);
        }
        assert_eq!(slab.claim_from(capacity), Some(capacity), "the last one");
        assert!(slab.claim_home().is_some());
    }
    let slab = Slab::spread(64, 4, |_| ());
    assert_eq!(slab.locate(1), (0, 0));
    assert_eq!(slab.locate(5), (1, 0), "four to a word");
    assert_eq!(slab.locate(64), (15, 3));
}

#[test]
fn threads_take_words_of_their_own_in_a_spread_slab() {
    let slab = Slab::spread(64, 4, |_| ());
    let words: HashSet<usize> = (0..16)
        .map(|ordinal| slab.locate(slab.home_of(ordinal)).0)
        .collect();
    assert_eq!(words.len(), 16, "sixteen threads in turn, sixteen words");
    let second: Vec<usize> = (16..32)
        .map(|ordinal| slab.locate(slab.home_of(ordinal)).1)
        .collect();
    assert!(
        second.iter().all(|&bit| bit == 1),
        "then the next bit of each"
    );
    let small = Slab::spread(10, 4, |_| ());
    assert!(
        (0..64).all(|ordinal| (1..=10).contains(&small.home_of(ordinal))),
        "a home is always an index, even where the last word is short"
    );
    let packed = Slab::new(64, |_| ());
    assert_eq!(
        packed.home_of(1),
        68 % 64,
        "a packed slab keeps the old homes"
    );
}

/// Every claim within a limit, of every slab shape, limit and start: it takes an index no
/// greater than the limit, takes each of those once, and then takes none, with whatever lies
/// past the limit untouched and still there for a claim with no limit.
#[test]
fn a_claim_within_a_limit_takes_every_index_up_to_it_and_none_past_it() {
    let shapes: &[(u16, usize)] = if cfg!(miri) {
        &[(1, 64), (5, 64), (70, 64), (20, 4)]
    } else {
        &[
            (1, 64),
            (5, 64),
            (64, 64),
            (65, 64),
            (130, 64),
            (200, 64),
            (20, 4),
            (33, 8),
            (64, 1),
        ]
    };
    for &(capacity, per_word) in shapes {
        let limits: Vec<u16> = if cfg!(miri) {
            vec![0, 1, capacity / 2, capacity.saturating_sub(1), capacity]
        } else {
            (0..=capacity + 1).collect()
        };
        for limit in limits {
            for near in [
                0,
                1,
                limit / 2,
                limit,
                limit.saturating_add(1),
                capacity,
                capacity + 7,
            ] {
                let slab = Slab::spread(capacity, per_word, |_| ());
                let within = limit.min(capacity);
                let mut taken = HashSet::new();
                for _ in 0..within {
                    let index = slab
                        .claim_from_within(near, limit)
                        .unwrap_or_else(|| panic!("room: {capacity}/{per_word}, {limit}, {near}"));
                    assert!((1..=within).contains(&index), "{index} of {limit}");
                    assert!(taken.insert(index), "{index} twice");
                }
                assert_eq!(slab.claim_from_within(near, limit), None, "all taken");
                assert!(
                    (within + 1..=capacity).all(|index| !slab.is_claimed(index)),
                    "{capacity}/{per_word}, {limit}, {near}: past the limit"
                );
                // What is past the limit is there for a claim with none, and only that.
                let rest: HashSet<u16> = (within..capacity)
                    .map(|_| slab.claim().expect("the rest"))
                    .collect();
                assert_eq!(rest, (within + 1..=capacity).collect());
                assert_eq!(slab.claim(), None);
            }
        }
    }
}

#[test]
fn a_claim_within_a_limit_starts_where_asked_and_wraps_at_the_limit() {
    let slab = Slab::new(200, |_| ());
    assert_eq!(slab.claim_from_within(70, 100), Some(70));
    assert_eq!(slab.claim_from_within(70, 100), Some(71));
    assert_eq!(slab.claim_from_within(100, 100), Some(100));
    assert_eq!(slab.claim_from_within(100, 100), Some(1), "round, not on");
    // A start past the limit is folded back into range, by as much as it is past.
    assert_eq!(slab.claim_from_within(130, 100), Some(30));
    assert_eq!(slab.claim_from_within(199, 100), Some(99));
    assert_eq!(
        slab.claim_from_within(190, 60),
        Some(10),
        "by a division, if far past"
    );
    // The index found is free again once it is released, for either kind of claim.
    slab.release(30);
    assert_eq!(slab.claim_from(30), Some(30));
    // A limit at the capacity, or past it, is none.
    assert_eq!(slab.claim_from_within(150, 200), Some(150));
    assert_eq!(slab.claim_from_within(150, u16::MAX), Some(151));
    assert_eq!(
        slab.claim_from_within(1, 0),
        None,
        "and a limit of none claims none"
    );
    assert_eq!(Slab::new(0, |_| ()).claim_within(5), None);
}

/// Threads claim within a limit from homes of their own, some of them past it: every claim
/// is distinct and within the limit.
#[test]
fn concurrent_claims_within_a_limit_are_distinct_and_within_it() {
    const LIMIT: u16 = 48;
    let slab = Arc::new(Slab::new(64, |_| ()));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let slab = Arc::clone(&slab);
            thread::spawn(move || {
                (0..LIMIT / 8)
                    .map(|_| slab.claim_within(LIMIT).expect("room for all"))
                    .collect::<Vec<u16>>()
            })
        })
        .collect();
    let mut all = HashSet::new();
    for thread in threads {
        for index in thread.join().unwrap() {
            assert!((1..=LIMIT).contains(&index));
            assert!(all.insert(index), "{index} twice");
        }
    }
    assert_eq!(all.len(), usize::from(LIMIT));
    assert_eq!(slab.claim_within(LIMIT), None);
    assert!(slab.claim().is_some_and(|index| index > LIMIT));
}

#[test]
fn in_use_counts_what_is_claimed_and_none_of_the_bits_nobody_can_claim() {
    let shapes = [
        (0, 64),
        (1, 64),
        (63, 64),
        (64, 64),
        (65, 64),
        (130, 64),
        (64, 4),
        (10, 4),
        (100, 8),
        (3, 2),
        (64, 1),
    ];
    for (capacity, per_word) in shapes {
        let slab = Slab::spread(capacity, per_word, |_| ());
        assert_eq!(slab.in_use(), 0, "{capacity}/{per_word}");
        let mut held = Vec::new();
        while let Some(index) = slab.claim() {
            held.push(index);
            assert_eq!(
                usize::from(slab.in_use()),
                held.len(),
                "{capacity}/{per_word}"
            );
        }
        assert_eq!(slab.in_use(), capacity, "{capacity}/{per_word}");
        for (given_back, index) in held.into_iter().enumerate() {
            slab.release(index);
            assert_eq!(slab.in_use(), capacity - 1 - given_back as u16);
        }
    }
    // The most a slab holds, all of it claimed, is still a `u16`.
    if !cfg!(miri) {
        let slab = Slab::new(u16::MAX, |_| ());
        for index in 1..=u16::MAX {
            assert_eq!(slab.claim_from(index), Some(index));
        }
        assert_eq!(slab.in_use(), u16::MAX);
    }
}

/// A look while claims and releases go on is of no one moment: an index given back and
/// another claimed as the look passes may both be counted, or neither. It is never past the
/// capacity nor short of nothing, since the bits nobody can claim are set in every look.
#[test]
fn in_use_read_beside_claims_and_releases_stays_within_the_capacity() {
    let slab = Slab::spread(24, 4, |_| ());
    let rounds = if cfg!(miri) { 50 } else { 20_000 };
    thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                for _ in 0..rounds {
                    let held = [slab.claim(), slab.claim_home()];
                    for index in held.into_iter().flatten() {
                        slab.release(index);
                    }
                }
            });
        }
        scope.spawn(|| {
            for _ in 0..rounds {
                assert!(slab.in_use() <= slab.capacity());
            }
        });
    });
    assert_eq!(slab.in_use(), 0);
}
