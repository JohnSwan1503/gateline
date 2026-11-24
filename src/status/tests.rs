use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::AtomicUsize,
    },
    thread,
};

use super::*;

const I: Priority = Priority::Interactive;
/// The weight field, full.
const WEIGHT_ALL: u32 = (1 << WEIGHT_BITS) - 1;

fn pools() -> impl Iterator<Item = PoolStatus> {
    Priority::ALL.into_iter().flat_map(|floor| {
        ExclusiveState::ALL.into_iter().flat_map(move |exclusive| {
            [
                (0, 0, 0),
                (1, 0, 8),
                (8, 0, 8),
                (3, 2, 8),
                (u16::MAX, u8::MAX, u16::MAX),
            ]
            .into_iter()
            .map(move |(busy, bypass, slots)| PoolStatus::of(busy, bypass, floor, exclusive, slots))
        })
    })
}

#[test]
fn the_word_is_one_word_and_the_slots_sit_beside_it() {
    assert_eq!(size_of::<PoolStatus>(), 16);
    // The word alone on its line, and the slots on the next.
    assert_eq!(align_of::<AtomicPoolStatus>(), CachePadded::<()>::SIZE);
    assert_eq!(size_of::<AtomicPoolStatus>(), 2 * CachePadded::<()>::SIZE);
    let pool = AtomicPoolStatus::new(PoolStatus::new(8));
    let (word, slots) = (&raw const pool.word, &raw const pool.slots);
    assert!(word.addr().abs_diff(slots.addr()) >= CachePadded::<()>::SIZE);
}

#[test]
fn the_exclusive_state_is_a_thermometer_within_one_exclusive_job() {
    for exclusive in ExclusiveState::ALL.iter() {
        assert_eq!(
            ExclusiveState::try_from_discriminant(exclusive.discriminant()),
            Some(*exclusive)
        );
    }
    for a in ExclusiveState::ALL {
        for b in ExclusiveState::ALL {
            assert_eq!(
                ExclusiveState::try_from_discriminant(a.discriminant() | b.discriminant()),
                Some(a.max(b))
            );
        }
    }
    assert_eq!(
        ExclusiveState::try_from_discriminant(0b10),
        None,
        "held without draining"
    );
    assert!(!ExclusiveState::Open.is_active() && !ExclusiveState::Open.is_held());
    assert!(ExclusiveState::Draining.is_active() && !ExclusiveState::Draining.is_held());
    assert!(ExclusiveState::Held.is_active() && ExclusiveState::Held.is_held());
}

#[test]
fn new_is_empty_open_and_admits_everything() {
    let pool = PoolStatus::new(8);
    assert_eq!((pool.busy(), pool.bypass(), pool.slots()), (0, 0, 8));
    assert_eq!(pool.weight(), 0);
    assert_eq!(pool.floor(), Priority::BestEffort);
    assert_eq!(pool.exclusive(), ExclusiveState::Open);
    assert_eq!(pool.free(), 8);
    for priority in Priority::ALL {
        assert!(pool.admits(priority, Limit::slots(8)), "{priority:?}");
        assert!(!pool.admits(priority, Limit::slots(0)), "a limit of none");
    }
    assert!(!pool.admits_bypass(8), "nothing to bypass while open");
    assert!(!pool.drained());
}

#[test]
fn admits_checks_floor_exclusive_state_limit_and_room() {
    let pool = PoolStatus::new(4).floor_raised(Priority::Background);
    assert!(
        !pool.admits(Priority::BestEffort, Limit::slots(4)),
        "below the floor"
    );
    assert!(
        pool.admits(Priority::Background, Limit::slots(4)),
        "at the floor"
    );
    assert!(
        pool.admits(Priority::Critical, Limit::slots(4)),
        "never below it"
    );
    assert!(
        !pool.taken(1).taken(1).admits(I, Limit::slots(2)),
        "at the limit"
    );
    assert!(pool.taken(1).taken(1).admits(I, Limit::slots(3)));
    assert!(
        !pool
            .taken(1)
            .taken(1)
            .taken(1)
            .bypass_taken()
            .admits(I, Limit::slots(8)),
        "no slot free"
    );
    assert_eq!(pool.taken(1).taken(1).taken(1).bypass_taken().free(), 0);
    assert_eq!(
        PoolStatus::of(9, 0, I, ExclusiveState::Open, 8).free(),
        0,
        "over for a moment"
    );
    let draining = pool.taken(1).draining();
    assert!(
        !draining.admits(Priority::Critical, Limit::slots(4)),
        "draining"
    );
    assert!(draining.admits_bypass(1));
    assert!(
        !draining.bypass_taken().admits_bypass(1),
        "the bypass slots are the policy's"
    );
    assert!(
        draining.exclusive_held().admits_bypass(1),
        "while the job runs too"
    );
    assert!(draining.drained(), "one busy, draining");
    assert!(!draining.taken(1).drained());
    assert!(!draining.released(1).drained());
    assert!(!pool.taken(1).drained(), "no drain, no one to start");
}

#[test]
fn value_moves_match_the_atomic_ones() {
    let pool = PoolStatus::new(4);
    assert_eq!(pool.taken(1).busy(), 1);
    assert_eq!(pool.taken(1).released(1), pool);
    assert_eq!(pool.bypass_taken().bypass(), 1);
    assert_eq!(pool.bypass_taken().bypass_released(), pool);
    assert_eq!(pool.floor_raised(I).floor(), I);
    assert_eq!(
        pool.floor_raised(I)
            .floor_raised(Priority::Background)
            .floor(),
        I,
        "never lowers"
    );
    assert_eq!(
        pool.floor_raised(I)
            .floor_lowered(Priority::Background)
            .floor(),
        Priority::Background
    );
    assert_eq!(
        pool.floor_lowered(I).floor(),
        Priority::BestEffort,
        "never raises"
    );
    assert_eq!(pool.draining().exclusive(), ExclusiveState::Draining);
    assert_eq!(
        pool.draining().exclusive_held().exclusive(),
        ExclusiveState::Held
    );
    assert_eq!(
        pool.draining().exclusive_held().draining().exclusive(),
        ExclusiveState::Held,
        "draining held is held"
    );
    assert_eq!(
        pool.exclusive_held().opened().exclusive(),
        ExclusiveState::Open
    );
}

#[test]
fn every_pool_has_a_word_of_its_own_and_reads_back() {
    let mut seen = HashSet::new();
    let mut count = 0;
    for pool in pools() {
        let atomic = AtomicPoolStatus::new(pool);
        assert_eq!(atomic.load(), pool);
        assert_eq!(atomic.pool(pool.to_bits()), pool);
        // The slot count is no part of the word, so it tells two pools apart beside it.
        assert!(
            seen.insert((pool.to_bits(), pool.slots())),
            "two pools share a word"
        );
        count += 1;
    }
    assert_eq!(count, 4 * 3 * 5);
}

/// No word is junk: the floor is as many priorities up as it has bits set, and the exclusive state
/// is held if its high bit is. The moves only ever store thermometer codes, and a word that is not
/// one still reads as a pool.
#[test]
fn every_word_is_a_pool() {
    let pool = AtomicPoolStatus::new(PoolStatus::new(8));
    for (bits, floor) in [
        (0b000, Priority::BestEffort),
        (0b001, Priority::Background),
        (0b010, Priority::Background),
        (0b100, Priority::Background),
        (0b011, I),
        (0b101, I),
        (0b110, I),
        (0b111, Priority::Critical),
    ] {
        assert_eq!(pool.pool(bits).floor(), floor, "{bits:#05b}");
    }
    for (bits, exclusive) in [
        (0b00, ExclusiveState::Open),
        (0b01, ExclusiveState::Draining),
        (0b10, ExclusiveState::Held),
        (0b11, ExclusiveState::Held),
    ] {
        assert_eq!(
            pool.pool(bits << EXCLUSIVE_SHIFT).exclusive(),
            exclusive,
            "{bits:#04b}"
        );
    }
    let full = pool.pool(u64::MAX);
    assert_eq!(
        (full.busy(), full.bypass(), full.weight(), full.queued()),
        (u16::MAX, u8::MAX, WEIGHT_ALL, 0b1111)
    );
    assert_eq!(
        (full.floor(), full.exclusive()),
        (Priority::Critical, ExclusiveState::Held)
    );
}

#[test]
fn fields_sit_where_the_docs_say() {
    let pool = PoolStatus::new(8);
    assert_eq!(pool.to_bits(), 0, "an empty, open pool is zero");
    assert_eq!(pool.taken(0).to_bits(), busy_field(1));
    assert_eq!(pool.taken(5).to_bits(), busy_field(1) | weight_field(5));
    assert_eq!(pool.bypass_taken().to_bits(), bypass_field(1));
    assert_eq!(pool.floor_raised(I).to_bits(), floor_field(I));
    assert_eq!(
        pool.draining().to_bits(),
        exclusive_field(ExclusiveState::Draining)
    );
    assert_eq!(
        PoolStatus::of(3, 2, Priority::Critical, ExclusiveState::Held, 8)
            .with_queued(0b1010)
            .with_weight(9)
            .to_bits(),
        busy_field(3)
            | bypass_field(2)
            | floor_field(Priority::Critical)
            | exclusive_field(ExclusiveState::Held)
            | queue_field(0b1010)
            | weight_field(9)
    );
    assert_eq!(floor_field(Priority::Critical), 0b111, "bits 0..3");
    assert_eq!(queue_field(0b1111), 0b1111 << 3, "bits 3..7");
    assert_eq!(
        exclusive_field(ExclusiveState::Held),
        0b11 << 7,
        "bits 7..9"
    );
    assert_eq!(busy_field(1), 1 << 9);
    assert_eq!(bypass_field(1), 1 << 25);
    assert_eq!(bypass_field(u8::MAX) + bypass_field(1), weight_field(1));
    assert_eq!(weight_field(1), 1 << 33);
    assert_eq!(WEIGHT_BITS, 31);
    assert_eq!((u64::from(WEIGHT_ALL) << 33) | ((1 << 33) - 1), u64::MAX);
}

/// What a release and a take do to the word, without the debug assertions that catch a count
/// going too far: the carry or the borrow stays among the counts, and runs off the end.
#[test]
fn a_carry_or_a_borrow_stays_among_the_counts() {
    for floor in Priority::ALL {
        for exclusive in ExclusiveState::ALL {
            for queued in [0, 0b1111] {
                let of = |busy, bypass, weight| {
                    PoolStatus::of(busy, bypass, floor, exclusive, 8)
                        .with_queued(queued)
                        .with_weight(weight)
                };
                let after = |pool: PoolStatus, add: bool, field: u64| {
                    let pool = AtomicPoolStatus::new(pool);
                    if add {
                        pool.word.fetch_add(field, Ordering::AcqRel);
                    } else {
                        pool.word.fetch_sub(field, Ordering::AcqRel);
                    }
                    pool.load()
                };
                let (top, bypass_slots) = (u16::MAX, u8::MAX);
                assert_eq!(
                    after(of(0, 0, 0), false, busy_field(1)),
                    of(top, bypass_slots, WEIGHT_ALL)
                );
                assert_eq!(
                    after(of(0, 0, 0), false, bypass_field(1)),
                    of(0, bypass_slots, WEIGHT_ALL)
                );
                assert_eq!(
                    after(of(0, 0, 0), false, weight_field(1)),
                    of(0, 0, WEIGHT_ALL)
                );
                assert_eq!(
                    after(of(top, bypass_slots, WEIGHT_ALL), true, busy_field(1)),
                    of(0, 0, 0)
                );
                assert_eq!(
                    after(of(0, bypass_slots, WEIGHT_ALL), true, bypass_field(1)),
                    of(0, 0, 0)
                );
                assert_eq!(
                    after(of(0, 0, WEIGHT_ALL), true, weight_field(1)),
                    of(0, 0, 0)
                );
            }
        }
    }
}

#[test]
fn take_is_rejected_at_the_load_or_undone_after_the_add() {
    let pool = AtomicPoolStatus::new(PoolStatus::new(8));
    assert_eq!(pool.take(I, 1, Limit::slots(2)).map(|p| p.busy()), Ok(0));
    assert_eq!(pool.take(I, 1, Limit::slots(2)).map(|p| p.busy()), Ok(1));
    let rejected = pool.take(I, 1, Limit::slots(2)).expect_err("at the limit");
    assert_eq!(rejected.busy(), 2, "rejected at the load");
    assert_eq!(pool.load().busy(), 2, "nothing added");

    // A rival lands between a take's load and its add: the add comes back over the limit
    // and is undone.
    let pool = AtomicPoolStatus::new(PoolStatus::new(8));
    pool.take(I, 1, Limit::slots(2)).unwrap();
    let seen = pool.load();
    assert!(seen.admits(I, Limit::slots(2)), "what the take saw");
    pool.take(I, 1, Limit::slots(2)).unwrap();
    let prior = pool.pool(pool.word.fetch_add(busy_field(1), Ordering::AcqRel));
    assert!(
        !prior.admits(I, Limit::slots(2)),
        "the add came back over the limit"
    );
    assert_eq!(pool.load().busy(), 3, "over for a moment");
    pool.word.fetch_sub(busy_field(1), Ordering::AcqRel);
    assert_eq!(pool.load().busy(), 2, "and put back");

    assert_eq!(pool.release(1).busy(), 2, "returns what it replaced");
    assert_eq!(pool.release(1).busy(), 1);
    assert_eq!(pool.load().busy(), 0);
}

#[test]
fn the_release_that_completes_the_drain_knows_it() {
    let pool = AtomicPoolStatus::new(PoolStatus::new(4));
    pool.take(I, 1, Limit::slots(4)).unwrap();
    pool.take(I, 1, Limit::slots(4)).unwrap();
    assert_eq!(
        pool.begin_drain().exclusive(),
        ExclusiveState::Open,
        "returns what it replaced"
    );
    assert_eq!(pool.load().exclusive(), ExclusiveState::Draining);
    assert!(
        pool.take(Priority::Critical, 1, Limit::slots(4)).is_err(),
        "draining, even for critical"
    );
    assert!(!pool.release(1).drained(), "one still in");
    assert!(
        pool.release(1).drained(),
        "this one starts the exclusive job"
    );
    assert_eq!(pool.hold_exclusive().exclusive(), ExclusiveState::Draining);
    assert_eq!(pool.load().exclusive(), ExclusiveState::Held);
    assert_eq!(pool.take_bypass(1).map(|p| p.bypass()), Ok(0));
    assert!(
        pool.take_bypass(1).is_err(),
        "only as many bypass slots as the policy allows"
    );
    assert_eq!(pool.release_bypass().bypass(), 1);
    assert_eq!(pool.end_exclusive().exclusive(), ExclusiveState::Held);
    assert_eq!(pool.load(), PoolStatus::new(4));
    assert!(
        pool.take(Priority::BestEffort, 1, Limit::slots(4)).is_ok(),
        "open again"
    );
    assert!(pool.take_bypass(1).is_err(), "nothing to bypass while open");

    let empty = AtomicPoolStatus::new(PoolStatus::new(4));
    assert_eq!(
        empty.begin_drain().busy(),
        0,
        "nothing to drain: the caller holds exclusive at once"
    );
}

#[test]
fn the_floor_moves_both_ways_and_stays_a_priority() {
    let pool = AtomicPoolStatus::new(PoolStatus::new(4));
    assert_eq!(
        pool.raise_floor(Priority::Background).floor(),
        Priority::BestEffort
    );
    assert!(
        pool.take(Priority::BestEffort, 1, Limit::slots(4)).is_err(),
        "shed"
    );
    assert!(pool.take(Priority::Background, 1, Limit::slots(4)).is_ok());
    pool.raise_floor(I);
    assert_eq!(pool.load().floor(), I);
    assert_eq!(pool.raise_floor(Priority::Background).floor(), I);
    assert_eq!(pool.load().floor(), I, "raising lower is a no-op");
    assert_eq!(pool.lower_floor(Priority::Critical).floor(), I);
    assert_eq!(pool.load().floor(), I, "lowering higher is a no-op");
    pool.lower_floor(Priority::Background);
    assert_eq!(pool.load().floor(), Priority::Background);
    assert_eq!(pool.load().busy(), 1, "the rest of the word is kept");
    for a in Priority::ALL {
        for b in Priority::ALL {
            let pool = AtomicPoolStatus::new(PoolStatus::new(1).floor_raised(a));
            pool.raise_floor(b);
            assert_eq!(pool.load().floor(), a.max(b), "OR is max");
            let pool = AtomicPoolStatus::new(PoolStatus::new(1).floor_raised(a));
            pool.lower_floor(b);
            assert_eq!(pool.load().floor(), a.min(b), "AND is min");
        }
    }
}

#[test]
fn concurrent_takes_never_hold_more_than_the_limit() {
    const LIMIT: u16 = 4;
    let (rounds, takes) = if cfg!(miri) { (2, 50) } else { (20, 500) };
    for _ in 0..rounds {
        let pool = Arc::new(AtomicPoolStatus::new(PoolStatus::new(8)));
        let holding = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let taken: usize = (0..8)
            .map(|_| {
                let (pool, holding, peak) =
                    (Arc::clone(&pool), Arc::clone(&holding), Arc::clone(&peak));
                thread::spawn(move || {
                    let mut mine = 0;
                    for _ in 0..takes {
                        if let Ok(prior) = pool.take(I, 1, Limit::slots(LIMIT)) {
                            assert!(prior.busy() < LIMIT, "a take that stuck saw room");
                            let now = holding.fetch_add(1, Ordering::AcqRel) + 1;
                            peak.fetch_max(now, Ordering::AcqRel);
                            holding.fetch_sub(1, Ordering::AcqRel);
                            pool.release(1);
                            mine += 1;
                        }
                    }
                    mine
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .sum();
        assert!(taken > 0);
        assert!(
            peak.load(Ordering::Acquire) <= LIMIT as usize,
            "never over the limit"
        );
        assert_eq!(pool.load(), PoolStatus::new(8), "everything given back");
    }
}

#[test]
#[cfg(debug_assertions)] // only a debug assertion catches it
#[should_panic(expected = "released a slot nobody held")]
fn release_without_take_is_a_bug() {
    AtomicPoolStatus::new(PoolStatus::new(1)).release(0);
}

/// The same bug in a build with no debug assertions to catch it: a wrong count, and a valid word.
#[test]
#[cfg(not(debug_assertions))] // a debug assertion catches it first
fn a_release_nobody_holds_leaves_a_wrong_count_and_a_valid_word() {
    let raised = PoolStatus::new(8).floor_raised(I).draining();
    let pool = AtomicPoolStatus::new(raised);
    assert_eq!(pool.release(0), raised, "returns what it replaced");
    assert_eq!(
        pool.load(),
        PoolStatus::of(u16::MAX, u8::MAX, I, ExclusiveState::Draining, 8).with_weight(WEIGHT_ALL)
    );
    let pool = AtomicPoolStatus::new(raised);
    assert_eq!(pool.release_bypass(), raised);
    assert_eq!(
        pool.load(),
        PoolStatus::of(0, u8::MAX, I, ExclusiveState::Draining, 8).with_weight(WEIGHT_ALL)
    );
}

#[test]
fn debug_shows_the_pool_not_the_word() {
    let pool = AtomicPoolStatus::new(PoolStatus::new(4));
    assert_eq!(format!("{pool:?}"), format!("{:?}", PoolStatus::new(4)));
}

#[test]
fn the_queue_field_sits_above_the_floor_and_each_moves_alone() {
    for floor in Priority::ALL {
        for queued in 0..16u8 {
            let pool = PoolStatus::new(8).floor_raised(floor).with_queued(queued);
            assert_eq!((pool.floor(), pool.queued()), (floor, queued));
            assert_eq!(
                pool.to_bits(),
                u64::from(floor.discriminant()) | u64::from(queued) << 3
            );
            let atomic = AtomicPoolStatus::new(pool);
            atomic.raise_floor(Priority::Critical);
            assert_eq!(
                atomic.load().queued(),
                queued,
                "raising the floor keeps the queue"
            );
            atomic.lower_floor(Priority::BestEffort);
            assert_eq!(atomic.load().queued(), queued, "lowering it too");
            assert_eq!(atomic.load().floor(), Priority::BestEffort);
            atomic.raise_floor(floor);
            assert_eq!(
                atomic.queue(0b1111).queued(),
                queued,
                "returns the prior word"
            );
            assert_eq!(atomic.load().floor(), floor, "queueing keeps the floor");
            atomic.dequeue(0b1111);
            assert_eq!(atomic.load(), pool.with_queued(0), "and so does dequeueing");
            assert_eq!(
                pool.floor_raised(Priority::Critical)
                    .floor_lowered(floor)
                    .queued(),
                queued,
                "the value moves keep it too"
            );
        }
    }
}

#[test]
fn an_acquire_is_admitted_only_with_nothing_queued_at_or_above_it() {
    let pool = PoolStatus::new(8);
    for priority in Priority::ALL {
        assert!(
            pool.admits_fast(priority, Limit::slots(8)),
            "nothing queued"
        );
        assert_eq!(
            queued_at_or_above(priority) & queued_bit(priority),
            queued_bit(priority)
        );
    }
    let background = pool.with_queued(queued_bit(Priority::Background));
    assert!(!background.admits_fast(Priority::BestEffort, Limit::slots(8)));
    assert!(
        !background.admits_fast(Priority::Background, Limit::slots(8)),
        "its own rank"
    );
    assert!(background.admits_fast(I, Limit::slots(8)), "above it");
    assert!(background.admits_fast(Priority::Critical, Limit::slots(8)));
    assert!(
        background.admits(Priority::Background, Limit::slots(8)),
        "the scheduler's own take ignores it"
    );
    let critical = pool.with_queued(queued_bit(Priority::Critical));
    assert!(
        Priority::ALL
            .iter()
            .all(|&u| !critical.admits_fast(u, Limit::slots(8)))
    );
    assert!(
        !pool
            .draining()
            .admits_fast(Priority::Critical, Limit::slots(8)),
        "draining"
    );
    assert!(
        !pool
            .floor_raised(I)
            .admits_fast(Priority::Background, Limit::slots(8)),
        "below the floor"
    );
    assert!(
        !pool.taken(1).taken(1).admits_fast(I, Limit::slots(2)),
        "at the limit"
    );

    let atomic = AtomicPoolStatus::new(PoolStatus::new(2));
    assert_eq!(
        atomic.take_fast(I, 1, Limit::slots(2)).map(|p| p.busy()),
        Ok(0)
    );
    atomic.queue(queued_bit(I));
    let undone = atomic
        .take_fast(I, 1, Limit::slots(2))
        .expect_err("marked at its rank");
    assert_eq!(undone.busy(), 2, "added, then undone");
    assert!(undone.awaited(), "an undo the scheduler may wait on");
    assert!(
        atomic
            .take_fast(Priority::Background, 1, Limit::slots(2))
            .is_err()
    );
    assert_eq!(atomic.load().busy(), 1, "every undo undone");
    assert_eq!(
        atomic
            .take_fast(Priority::Critical, 1, Limit::slots(2))
            .map(|p| p.busy()),
        Ok(1)
    );
    assert_eq!(atomic.load().busy(), 2);
    let undone = atomic
        .take_fast(Priority::Critical, 1, Limit::slots(2))
        .expect_err("full");
    assert_eq!(undone.busy(), 3, "over for a moment, and put back");
    assert_eq!(atomic.load().busy(), 2);
}

#[test]
fn a_release_is_awaited_while_groups_are_queued_or_the_pool_drains() {
    let pool = PoolStatus::new(4).taken(1);
    assert!(!pool.awaited(), "nobody waits on it");
    assert!(pool.with_queued(queued_bit(Priority::BestEffort)).awaited());
    assert!(
        pool.draining().awaited(),
        "an exclusive job waits for the drain"
    );
    assert!(pool.draining().exclusive_held().awaited());

    // An acquire's add that comes back rejected is undone, and the undo says whether it was
    // awaited: the scheduler may have been rejected by the add.
    let atomic = AtomicPoolStatus::new(PoolStatus::new(2).taken(1));
    let seen = atomic.load();
    assert!(seen.admits_fast(I, Limit::slots(2)), "what the caller saw");
    atomic.queue(queued_bit(I));
    let prior = atomic.pool(atomic.word.fetch_add(busy_field(1), Ordering::AcqRel));
    assert!(
        !prior.admits_fast(I, Limit::slots(2)),
        "the add came back marked"
    );
    let undone = atomic.release(1);
    assert!(undone.awaited(), "so the undo notifies the scheduler");
    assert_eq!(atomic.load().busy(), 1);
}

#[test]
fn no_weight_limit_is_above_the_highest() {
    assert_eq!(Limit::WEIGHT_MAX, 1 << 30);
    assert_eq!(Limit::slots(4), Limit::new(4, u32::MAX));
    assert_eq!(Limit::slots(4), Limit::new(4, Limit::WEIGHT_MAX));
    assert_ne!(Limit::slots(4), Limit::new(4, Limit::WEIGHT_MAX - 1));
    for limit in [
        Limit::new(0, 0),
        Limit::new(7, 1),
        Limit::new(u16::MAX, Limit::WEIGHT_MAX - 1),
        Limit::slots(u16::MAX),
    ] {
        assert_eq!(
            Limit::from_bits(limit.to_bits()),
            limit,
            "packs and reads back"
        );
    }
    // Admitted below the highest weight limit, the heaviest group there is leaves the field half
    // empty.
    let most = Limit::WEIGHT_MAX - 1 + u32::from(u16::MAX);
    assert!(most < WEIGHT_ALL / 2 + u32::from(u16::MAX) + 1);
    let pool = PoolStatus::new(u16::MAX).with_weight(Limit::WEIGHT_MAX - 1);
    assert!(
        pool.admits(I, Limit::slots(u16::MAX)),
        "below every weight limit"
    );
    assert_eq!(pool.taken(u16::MAX).weight(), most, "and counted whole");
    assert!(
        !pool.taken(1).admits(I, Limit::slots(u16::MAX)),
        "at the highest weight limit, whatever the limit asked"
    );
}

#[test]
fn work_is_admitted_while_the_weight_in_flight_is_below_its_weight_limit() {
    let pool = PoolStatus::new(8);
    let limit = Limit::new(8, 10);
    assert!(pool.admits(I, limit));
    assert!(!pool.admits(I, Limit::new(8, 0)), "a weight limit of none");
    assert!(pool.taken(9).admits(I, limit), "below it");
    assert!(!pool.taken(10).admits(I, limit), "at it");
    assert!(
        pool.taken(10).admits(I, Limit::slots(8)),
        "no weight limit, no matter"
    );
    assert!(
        !pool.taken(3).taken(3).admits(I, Limit::new(2, 10)),
        "the slots still count"
    );
    assert!(pool.taken(10).released(10).admits(I, limit));
    assert!(!pool.taken(9).admits_fast(I, Limit::new(8, 9)));
    assert!(pool.taken(9).admits_fast(I, limit));

    // What is admitted is not weighed against the weight limit: it goes whole, and the next waits.
    let atomic = AtomicPoolStatus::new(pool);
    assert_eq!(atomic.take(I, 25, limit).map(|p| p.weight()), Ok(0));
    assert_eq!(atomic.load().weight(), 25);
    let rejected = atomic.take(I, 1, limit).expect_err("over the weight limit");
    assert_eq!((rejected.busy(), rejected.weight()), (1, 25));
    let undone = atomic
        .take_fast(I, 2, limit)
        .expect_err("for an acquire too");
    assert_eq!(
        (undone.busy(), undone.weight()),
        (2, 27),
        "added, then undone"
    );
    assert_eq!(atomic.load(), pool.taken(25), "and put back whole");
    assert_eq!(
        atomic
            .take_fast(I, 2, Limit::new(8, 26))
            .map(|p| p.weight()),
        Ok(25)
    );
    assert_eq!(atomic.release(25).weight(), 27, "returns what it replaced");
    assert_eq!(atomic.release(2).weight(), 2);
    assert_eq!(atomic.load(), pool);

    // Bypassing the exclusive state moves no weight.
    atomic.begin_drain();
    atomic.take_bypass(1).unwrap();
    assert_eq!(atomic.load().weight(), 0);
    atomic.release_bypass();
    assert_eq!(atomic.end_exclusive().weight(), 0);
}

/// Takes of unequal weight race for a pool whose weight limit only some of them fit under at
/// once. A take that stuck saw the weight below the limit, so it never goes over the limit by a
/// whole take's weight; and every weight taken is given back.
#[test]
fn concurrent_weighted_takes_stay_within_a_group_of_the_weight_limit() {
    const WEIGHT_LIMIT: u32 = 12;
    const HEAVIEST: u16 = 7;
    let (rounds, takes) = if cfg!(miri) { (2, 50) } else { (20, 500) };
    for _ in 0..rounds {
        let pool = Arc::new(AtomicPoolStatus::new(PoolStatus::new(8)));
        let carried = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let taken: usize = (1..=HEAVIEST)
            .map(|weight| {
                let (pool, carried, peak) =
                    (Arc::clone(&pool), Arc::clone(&carried), Arc::clone(&peak));
                thread::spawn(move || {
                    let mut mine = 0;
                    for _ in 0..takes {
                        if let Ok(prior) = pool.take(I, weight, Limit::new(8, WEIGHT_LIMIT)) {
                            assert!(prior.weight() < WEIGHT_LIMIT, "a take that stuck saw room");
                            let weight = usize::from(weight);
                            let now = carried.fetch_add(weight, Ordering::AcqRel) + weight;
                            peak.fetch_max(now, Ordering::AcqRel);
                            carried.fetch_sub(weight, Ordering::AcqRel);
                            pool.release(weight as u16);
                            mine += 1;
                        }
                    }
                    mine
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .sum();
        assert!(taken > 0);
        assert!(
            peak.load(Ordering::Acquire) < WEIGHT_LIMIT as usize + usize::from(HEAVIEST),
            "never a whole group over the weight limit"
        );
        assert_eq!(pool.load(), PoolStatus::new(8), "everything given back");
    }
}
