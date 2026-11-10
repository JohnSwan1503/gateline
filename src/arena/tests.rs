use std::{
    collections::HashSet,
    sync::Arc,
    thread,
};

use super::*;

#[test]
fn zero_is_never_an_index_and_the_rest_are_distinct() {
    let arena = Arena::new(5, |index| index);
    assert_eq!(arena.capacity(), 5);
    let claimed: Vec<u16> = (0..5).map(|_| arena.claim_from(1).unwrap()).collect();
    assert_eq!(claimed, vec![1, 2, 3, 4, 5]);
    assert_eq!(arena.claim(), None, "full");
    for index in claimed {
        assert!(arena.is_claimed(index));
        assert_eq!(
            *arena.get(index),
            index,
            "entries are built from their index"
        );
    }
}

#[test]
fn release_makes_room() {
    let arena = Arena::new(3, |_| ());
    let a = arena.claim_from(1).unwrap();
    let b = arena.claim_from(1).unwrap();
    let c = arena.claim_from(1).unwrap();
    assert_eq!(arena.claim(), None);
    arena.release(b);
    assert!(!arena.is_claimed(b));
    assert_eq!(arena.claim(), Some(b), "the one free index, from any start");
    arena.release(a);
    arena.release(c);
    assert_eq!(
        arena.claim_from(1),
        Some(a),
        "the first free at or after the start"
    );
}

#[test]
fn bits_past_the_capacity_are_never_claimed() {
    for capacity in [1, 63, 64, 65, 70, 128, 130] {
        let arena = Arena::new(capacity, |_| ());
        let mut seen = HashSet::new();
        while let Some(index) = arena.claim() {
            assert!((1..=capacity).contains(&index), "{index} of {capacity}");
            assert!(seen.insert(index), "{index} twice");
        }
        assert_eq!(seen.len(), capacity as usize, "capacity {capacity}");
    }
    let empty: Arena<()> = Arena::new(0, |_| ());
    assert_eq!(empty.claim(), None);
}

#[test]
fn concurrent_claims_are_distinct() {
    let arena = Arc::new(Arena::new(200, |_| ()));
    let claimed: Vec<u16> = (0..8)
        .map(|_| {
            let arena = Arc::clone(&arena);
            thread::spawn(move || (0..25).map(|_| arena.claim().unwrap()).collect::<Vec<_>>())
        })
        .collect::<Vec<_>>()
        .into_iter()
        .flat_map(|thread| thread.join().unwrap())
        .collect();
    let distinct: HashSet<u16> = claimed.iter().copied().collect();
    assert_eq!(distinct.len(), 200, "every claim got its own index");
    assert!(distinct.iter().all(|index| (1..=200).contains(index)));
    assert_eq!(arena.claim(), None);
}

#[test]
#[should_panic(expected = "index zero means none")]
fn index_zero_is_not_an_entry() {
    let arena = Arena::new(1, |_| ());
    arena.get(0);
}

#[test]
#[should_panic(expected = "no such index")]
fn past_the_capacity_is_not_an_entry() {
    let arena = Arena::new(1, |_| ());
    arena.release(2);
}

#[test]
fn claim_from_starts_where_asked_and_wraps() {
    // Two words: indices 1..=64, then 65..=70.
    let arena = Arena::new(70, |_| ());
    assert_eq!(arena.claim_from(67), Some(67));
    assert_eq!(arena.claim_from(67), Some(68), "the next free at or after");
    assert_eq!(arena.claim_from(70), Some(70), "the last index");
    assert_eq!(arena.claim_from(70), Some(1), "wraps to the first word");
    assert_eq!(arena.claim_from(0), Some(2), "zero is clamped to one");
    assert_eq!(
        arena.claim_from(u16::MAX),
        Some(3),
        "past the end is clamped to the end, which is taken, so it wraps"
    );
    assert_eq!(
        arena.claim_from(66),
        Some(66),
        "free, just before the first ones taken"
    );
    assert_eq!(arena.claim_from(69), Some(69));
    assert_eq!(
        arena.claim_from(69),
        Some(4),
        "the rest of the last word is taken, so it wraps"
    );
    let mut seen = HashSet::from([67, 68, 70, 1, 2, 3, 66, 69, 4]);
    while let Some(index) = arena.claim_from(40) {
        assert!(seen.insert(index), "{index} twice");
    }
    assert_eq!(seen.len(), 70, "every index, from any start");
    arena.release(40);
    assert_eq!(
        arena.claim_from(41),
        Some(40),
        "all the way round to just before the start"
    );
}

#[test]
fn a_thread_keeps_its_home_in_each_arena_it_claims_from_in_turn() {
    let arenas = [70, 300, 1000, 0].map(|capacity| Arena::new(capacity, |_| ()));
    let homes = arenas
        .each_ref()
        .map(|arena| match arena.capacity() as usize {
            0 => 0,
            capacity => (thread_ordinal() * 67 % capacity) as u16 + 1,
        });
    for _ in 0..3 {
        assert_eq!(
            arenas.each_ref().map(Arena::home),
            homes,
            "kept, or worked out again, never another arena's"
        );
    }
}

#[test]
fn threads_start_in_different_places() {
    let arena = Arc::new(Arena::new(1024, |_| ()));
    let firsts: Vec<u16> = (0..8)
        .map(|_| {
            let arena = Arc::clone(&arena);
            thread::spawn(move || arena.claim().unwrap())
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
    let arena = Arena::new(64, |_| ());
    let home = arena.claim_home().expect("room");
    assert_eq!(home, arena.home(), "its home, when free");
    arena.release(home);
    assert_eq!(arena.claim_home(), Some(home), "again, once released");
    let next = arena.claim_home().expect("room");
    assert_ne!(next, home, "taken: the scan goes on from it");
    assert_eq!(next, home % 64 + 1, "to the next free index");
    let mut held = vec![home, next];
    while let Some(index) = arena.claim_home() {
        held.push(index);
    }
    held.sort_unstable();
    assert_eq!(held, (1..=64).collect::<Vec<_>>(), "every index, once each");
    for index in held {
        arena.release(index);
    }
    let empty = Arena::new(0, |_| ());
    assert_eq!(empty.claim_home(), None);
}

#[test]
fn a_spread_arena_hands_out_every_index_once_and_no_bit_past_each_words_share() {
    for (capacity, per_word) in [(64, 4), (64, 1), (10, 4), (100, 8), (64, 64), (3, 2)] {
        let arena = Arena::spread(capacity, per_word, |index| index);
        let mut held: Vec<u16> = std::iter::from_fn(|| arena.claim()).collect();
        held.sort_unstable();
        assert_eq!(
            held,
            (1..=capacity).collect::<Vec<_>>(),
            "{capacity}/{per_word}"
        );
        for &index in &held {
            assert!(arena.is_claimed(index));
            assert_eq!(*arena.get(index), index);
        }
        let words = usize::from(capacity).div_ceil(per_word.next_power_of_two());
        assert_eq!(arena.claimed.len(), words, "a word per {per_word}");
        for index in held {
            arena.release(index);
        }
        assert_eq!(arena.claim_from(capacity), Some(capacity), "the last one");
        assert!(arena.claim_home().is_some());
    }
    let arena = Arena::spread(64, 4, |_| ());
    assert_eq!(arena.locate(1), (0, 0));
    assert_eq!(arena.locate(5), (1, 0), "four to a word");
    assert_eq!(arena.locate(64), (15, 3));
}

#[test]
fn threads_take_words_of_their_own_in_a_spread_arena() {
    let arena = Arena::spread(64, 4, |_| ());
    let words: HashSet<usize> = (0..16)
        .map(|ordinal| arena.locate(arena.home_of(ordinal)).0)
        .collect();
    assert_eq!(words.len(), 16, "sixteen threads in turn, sixteen words");
    let second: Vec<usize> = (16..32)
        .map(|ordinal| arena.locate(arena.home_of(ordinal)).1)
        .collect();
    assert!(
        second.iter().all(|&bit| bit == 1),
        "then the next bit of each"
    );
    let small = Arena::spread(10, 4, |_| ());
    assert!(
        (0..64).all(|ordinal| (1..=10).contains(&small.home_of(ordinal))),
        "a home is always an index, even where the last word is short"
    );
    let packed = Arena::new(64, |_| ());
    assert_eq!(
        packed.home_of(1),
        68 % 64,
        "a packed arena keeps the old homes"
    );
}
