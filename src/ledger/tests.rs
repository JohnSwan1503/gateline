use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::AtomicUsize,
    },
    thread,
};

use super::*;

const I: Urgency = Urgency::Interactive;

fn pools() -> impl Iterator<Item = Ledger> {
    Urgency::ALL.into_iter().flat_map(|floor| {
        Fence::ALL.into_iter().flat_map(move |fence| {
            [
                (0, 0, 0),
                (1, 0, 8),
                (8, 0, 8),
                (3, 2, 8),
                (u16::MAX, u16::MAX, u16::MAX),
            ]
            .into_iter()
            .map(move |(busy, passing, slots)| Ledger::of(busy, passing, floor, fence, slots))
        })
    })
}

#[test]
fn pool_is_one_word() {
    assert_eq!(size_of::<Ledger>(), 8);
    assert_eq!(align_of::<Ledger>(), 2);
    assert_eq!(size_of::<AtomicLedger>(), 8);
}

#[test]
fn fence_is_a_thermometer_within_one_fence() {
    for fence in Fence::ALL.iter() {
        assert_eq!(
            Fence::try_from_discriminant(fence.discriminant()),
            Some(*fence)
        );
    }
    for a in Fence::ALL {
        for b in Fence::ALL {
            assert_eq!(
                Fence::try_from_discriminant(a.discriminant() | b.discriminant()),
                Some(a.max(b))
            );
        }
    }
    assert_eq!(
        Fence::try_from_discriminant(0b10),
        None,
        "held without raised"
    );
    assert!(!Fence::Open.raised() && !Fence::Open.held());
    assert!(Fence::Raised.raised() && !Fence::Raised.held());
    assert!(Fence::Held.raised() && Fence::Held.held());
}

#[test]
fn new_is_empty_open_and_admits_everything() {
    let pool = Ledger::new(8);
    assert_eq!((pool.busy(), pool.passing(), pool.slots()), (0, 0, 8));
    assert_eq!(pool.floor(), Urgency::Opportunistic);
    assert_eq!(pool.fence(), Fence::Open);
    assert_eq!(pool.free(), 8);
    for urgency in Urgency::ALL {
        assert!(pool.admits(urgency, 8), "{urgency:?}");
        assert!(!pool.admits(urgency, 0), "a limit of none");
    }
    assert!(!pool.admits_past(8), "nothing to pass while open");
    assert!(!pool.last_out());
}

#[test]
fn admits_checks_floor_fence_limit_and_room() {
    let pool = Ledger::new(4).floor_raised(Urgency::Deferred);
    assert!(!pool.admits(Urgency::Opportunistic, 4), "below the floor");
    assert!(pool.admits(Urgency::Deferred, 4), "at the floor");
    assert!(pool.admits(Urgency::Critical, 4), "never below it");
    assert!(!pool.taken().taken().admits(I, 2), "at the limit");
    assert!(pool.taken().taken().admits(I, 3));
    assert!(
        !pool.taken().taken().taken().passed().admits(I, 8),
        "no slot free"
    );
    assert_eq!(pool.taken().taken().taken().passed().free(), 0);
    assert_eq!(
        Ledger::of(9, 0, I, Fence::Open, 8).free(),
        0,
        "over for a moment"
    );
    let fenced = pool.taken().raised();
    assert!(!fenced.admits(Urgency::Critical, 4), "fenced");
    assert!(fenced.admits_past(1));
    assert!(
        !fenced.passed().admits_past(1),
        "beside-room is the policy's"
    );
    assert!(fenced.held().admits_past(1), "while the job runs too");
    assert!(fenced.last_out(), "one busy, fence raised");
    assert!(!fenced.taken().last_out());
    assert!(!fenced.released().last_out());
    assert!(!pool.taken().last_out(), "no fence, no one to start");
}

#[test]
fn value_moves_match_the_atomic_ones() {
    let pool = Ledger::new(4);
    assert_eq!(pool.taken().busy(), 1);
    assert_eq!(pool.taken().released(), pool);
    assert_eq!(pool.passed().passing(), 1);
    assert_eq!(pool.passed().passing_released(), pool);
    assert_eq!(pool.floor_raised(I).floor(), I);
    assert_eq!(
        pool.floor_raised(I).floor_raised(Urgency::Deferred).floor(),
        I,
        "never lowers"
    );
    assert_eq!(
        pool.floor_raised(I)
            .floor_lowered(Urgency::Deferred)
            .floor(),
        Urgency::Deferred
    );
    assert_eq!(
        pool.floor_lowered(I).floor(),
        Urgency::Opportunistic,
        "never raises"
    );
    assert_eq!(pool.raised().fence(), Fence::Raised);
    assert_eq!(pool.raised().held().fence(), Fence::Held);
    assert_eq!(
        pool.raised().held().raised().fence(),
        Fence::Held,
        "raising held is held"
    );
    assert_eq!(pool.held().lowered().fence(), Fence::Open);
}

#[test]
fn bits_round_trip_every_pool() {
    let mut seen = HashSet::new();
    let mut count = 0;
    for pool in pools() {
        let bits = pool.to_bits();
        assert_eq!(Ledger::from_bits(bits), Some(pool));
        assert_eq!(unsafe { Ledger::from_bits_unchecked(bits) }, pool);
        assert!(seen.insert(bits), "two pools share a word");
        count += 1;
    }
    assert_eq!(count, 4 * 3 * 5);
}

#[test]
fn from_bits_rejects_junk() {
    let word = |bytes: [u8; 8]| u64::from_ne_bytes(bytes);
    assert_eq!(
        Ledger::from_bits(word([0b010, 0, 8, 0, 0, 0, 0, 0])),
        None,
        "floor not a thermometer code"
    );
    assert_eq!(
        Ledger::from_bits(word([0, 0b10, 8, 0, 0, 0, 0, 0])),
        None,
        "held without raised"
    );
    assert_eq!(Ledger::from_bits(0), Some(Ledger::new(0)));
}

#[test]
fn lanes_sit_where_the_docs_say() {
    let pool = Ledger::new(8);
    let bits = pool.to_bits();
    assert_eq!(pool.taken().to_bits(), bits + busy_lane(1));
    assert_eq!(pool.passed().to_bits(), bits + passing_lane(1));
    assert_eq!(pool.floor_raised(I).to_bits(), bits | floor_lane(I));
    assert_eq!(pool.raised().to_bits(), bits | fence_lane(Fence::Raised));
    assert_eq!(
        Ledger::of(3, 2, Urgency::Critical, Fence::Held, 8).to_bits(),
        busy_lane(3)
            | passing_lane(2)
            | floor_lane(Urgency::Critical)
            | fence_lane(Fence::Held)
            | (Ledger::new(8).to_bits())
    );
    assert_eq!(floor_lane(Urgency::Critical), 0b111);
    assert_eq!(fence_lane(Fence::Held), 0b11 << 8);
    assert_eq!(Ledger::new(1).to_bits(), 1 << 16);
    assert_eq!(busy_lane(1), 1 << 32);
    assert_eq!(passing_lane(1), 1 << 48);
}

/// What a release and a take do to the word, without the debug assertions that catch a count
/// going too far: the carry or the borrow stays among the counts, and runs off the end.
#[test]
fn a_carry_or_a_borrow_stays_among_the_counts() {
    for floor in Urgency::ALL {
        for fence in Fence::ALL {
            let pool = AtomicLedger::new(Ledger::of(0, 0, floor, fence, 8));
            pool.0.fetch_sub(busy_lane(1), Ordering::AcqRel);
            assert_eq!(pool.load(), Ledger::of(u16::MAX, u16::MAX, floor, fence, 8));
            let pool = AtomicLedger::new(Ledger::of(0, 0, floor, fence, 8));
            pool.0.fetch_sub(passing_lane(1), Ordering::AcqRel);
            assert_eq!(pool.load(), Ledger::of(0, u16::MAX, floor, fence, 8));
            let pool = AtomicLedger::new(Ledger::of(u16::MAX, u16::MAX, floor, fence, 8));
            pool.0.fetch_add(busy_lane(1), Ordering::AcqRel);
            assert_eq!(pool.load(), Ledger::of(0, 0, floor, fence, 8));
            let pool = AtomicLedger::new(Ledger::of(0, u16::MAX, floor, fence, 8));
            pool.0.fetch_add(passing_lane(1), Ordering::AcqRel);
            assert_eq!(pool.load(), Ledger::of(0, 0, floor, fence, 8));
        }
    }
}

#[test]
fn take_is_turned_away_at_the_load_or_undone_after_the_add() {
    let pool = AtomicLedger::new(Ledger::new(8));
    assert_eq!(pool.take(I, 2).map(|p| p.busy()), Ok(0));
    assert_eq!(pool.take(I, 2).map(|p| p.busy()), Ok(1));
    let refused = pool.take(I, 2).expect_err("at the limit");
    assert_eq!(refused.busy(), 2, "turned away at the load");
    assert_eq!(pool.load().busy(), 2, "nothing added");

    // A rival lands between a taker's load and its add: the add comes back over the limit
    // and is undone.
    let pool = AtomicLedger::new(Ledger::new(8));
    pool.take(I, 2).unwrap();
    let seen = pool.load();
    assert!(seen.admits(I, 2), "what the taker saw");
    pool.take(I, 2).unwrap();
    let prior = Ledger::from_bits(pool.0.fetch_add(busy_lane(1), Ordering::AcqRel)).unwrap();
    assert!(!prior.admits(I, 2), "the add came back over the limit");
    assert_eq!(pool.load().busy(), 3, "over for a moment");
    pool.0.fetch_sub(busy_lane(1), Ordering::AcqRel);
    assert_eq!(pool.load().busy(), 2, "and put back");

    assert_eq!(pool.release().busy(), 2, "returns what it replaced");
    assert_eq!(pool.release().busy(), 1);
    assert_eq!(pool.load().busy(), 0);
}

#[test]
fn the_release_that_drains_a_raised_fence_knows_it() {
    let pool = AtomicLedger::new(Ledger::new(4));
    pool.take(I, 4).unwrap();
    pool.take(I, 4).unwrap();
    assert_eq!(
        pool.raise().fence(),
        Fence::Open,
        "returns what it replaced"
    );
    assert_eq!(pool.load().fence(), Fence::Raised);
    assert!(
        pool.take(Urgency::Critical, 4).is_err(),
        "fenced, even for critical"
    );
    assert!(!pool.release().last_out(), "one still in");
    assert!(
        pool.release().last_out(),
        "this one starts the exclusive job"
    );
    assert_eq!(pool.hold().fence(), Fence::Raised);
    assert_eq!(pool.load().fence(), Fence::Held);
    assert_eq!(pool.pass(1).map(|p| p.passing()), Ok(0));
    assert!(
        pool.pass(1).is_err(),
        "only as much beside it as the policy allows"
    );
    assert_eq!(pool.release_passing().passing(), 1);
    assert_eq!(pool.lower().fence(), Fence::Held);
    assert_eq!(pool.load(), Ledger::new(4));
    assert!(pool.take(Urgency::Opportunistic, 4).is_ok(), "open again");
    assert!(pool.pass(1).is_err(), "nothing to pass while open");

    let empty = AtomicLedger::new(Ledger::new(4));
    assert_eq!(
        empty.raise().busy(),
        0,
        "nothing to drain: the raiser holds at once"
    );
}

#[test]
fn the_floor_moves_both_ways_and_stays_an_urgency() {
    let pool = AtomicLedger::new(Ledger::new(4));
    assert_eq!(
        pool.raise_floor(Urgency::Deferred).floor(),
        Urgency::Opportunistic
    );
    assert!(pool.take(Urgency::Opportunistic, 4).is_err(), "shed");
    assert!(pool.take(Urgency::Deferred, 4).is_ok());
    pool.raise_floor(I);
    assert_eq!(pool.load().floor(), I);
    assert_eq!(pool.raise_floor(Urgency::Deferred).floor(), I);
    assert_eq!(pool.load().floor(), I, "raising lower is a no-op");
    assert_eq!(pool.lower_floor(Urgency::Critical).floor(), I);
    assert_eq!(pool.load().floor(), I, "lowering higher is a no-op");
    pool.lower_floor(Urgency::Deferred);
    assert_eq!(pool.load().floor(), Urgency::Deferred);
    assert_eq!(pool.load().busy(), 1, "the rest of the word is kept");
    for a in Urgency::ALL {
        for b in Urgency::ALL {
            let pool = AtomicLedger::new(Ledger::new(1).floor_raised(a));
            pool.raise_floor(b);
            assert_eq!(pool.load().floor(), a.max(b), "OR is max");
            let pool = AtomicLedger::new(Ledger::new(1).floor_raised(a));
            pool.lower_floor(b);
            assert_eq!(pool.load().floor(), a.min(b), "AND is min");
        }
    }
}

#[test]
fn concurrent_takes_never_hold_more_than_the_limit() {
    const LIMIT: u16 = 4;
    for _ in 0..20 {
        let pool = Arc::new(AtomicLedger::new(Ledger::new(8)));
        let holding = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let taken: usize = (0..8)
            .map(|_| {
                let (pool, holding, peak) =
                    (Arc::clone(&pool), Arc::clone(&holding), Arc::clone(&peak));
                thread::spawn(move || {
                    let mut mine = 0;
                    for _ in 0..500 {
                        if let Ok(prior) = pool.take(I, LIMIT) {
                            assert!(prior.busy() < LIMIT, "a take that stuck saw room");
                            let now = holding.fetch_add(1, Ordering::AcqRel) + 1;
                            peak.fetch_max(now, Ordering::AcqRel);
                            holding.fetch_sub(1, Ordering::AcqRel);
                            pool.release();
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
        assert_eq!(pool.load(), Ledger::new(8), "everything given back");
    }
}

#[test]
#[cfg(debug_assertions)] // only a debug assertion catches it
#[should_panic(expected = "released a slot nobody held")]
fn release_without_take_is_a_bug() {
    AtomicLedger::new(Ledger::new(1)).release();
}

/// The same bug in a build with no debug assertions to catch it: a wrong count, and a valid word.
#[test]
#[cfg(not(debug_assertions))] // a debug assertion catches it first
fn a_release_nobody_holds_leaves_a_wrong_count_and_a_valid_word() {
    let raised = Ledger::new(8).floor_raised(I).raised();
    let pool = AtomicLedger::new(raised);
    assert_eq!(pool.release(), raised, "returns what it replaced");
    assert_eq!(
        pool.load(),
        Ledger::of(u16::MAX, u16::MAX, I, Fence::Raised, 8)
    );
    let pool = AtomicLedger::new(raised);
    assert_eq!(pool.release_passing(), raised);
    assert_eq!(pool.load(), Ledger::of(0, u16::MAX, I, Fence::Raised, 8));
}

#[test]
fn debug_shows_the_pool_not_the_word() {
    let pool = AtomicLedger::new(Ledger::new(4));
    assert_eq!(format!("{pool:?}"), format!("{:?}", Ledger::new(4)));
}

#[test]
fn the_queue_lane_sits_above_the_floor_and_each_moves_alone() {
    for floor in Urgency::ALL {
        for queued in 0..16u8 {
            let pool = Ledger::new(8).floor_raised(floor).with_queued(queued);
            assert_eq!((pool.floor(), pool.queued()), (floor, queued));
            assert_eq!(Ledger::from_bits(pool.to_bits()), Some(pool), "round trips");
            assert_eq!(
                pool.to_bits() & 0xff,
                u64::from(floor.discriminant() | queued << 4)
            );
            let atomic = AtomicLedger::new(pool);
            atomic.raise_floor(Urgency::Critical);
            assert_eq!(
                atomic.load().queued(),
                queued,
                "raising the floor keeps the queue"
            );
            atomic.lower_floor(Urgency::Opportunistic);
            assert_eq!(atomic.load().queued(), queued, "lowering it too");
            assert_eq!(atomic.load().floor(), Urgency::Opportunistic);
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
                pool.floor_raised(Urgency::Critical)
                    .floor_lowered(floor)
                    .queued(),
                queued,
                "the value moves keep it too"
            );
        }
    }
    assert_eq!(queue_lane(0b1111), 0xf0, "bits 4..8");
    assert_eq!(
        Ledger::from_bits(u64::from_ne_bytes([0b1000, 0, 8, 0, 0, 0, 0, 0])),
        None,
        "the floor's spare bit is not an urgency"
    );
}

#[test]
fn a_lease_is_admitted_only_with_nothing_queued_at_or_above_it() {
    let pool = Ledger::new(8);
    for urgency in Urgency::ALL {
        assert!(pool.admits_lease(urgency, 8), "nothing queued");
        assert_eq!(
            queued_at_or_above(urgency) & queued_bit(urgency),
            queued_bit(urgency)
        );
    }
    let deferred = pool.with_queued(queued_bit(Urgency::Deferred));
    assert!(!deferred.admits_lease(Urgency::Opportunistic, 8));
    assert!(!deferred.admits_lease(Urgency::Deferred, 8), "its own rank");
    assert!(deferred.admits_lease(I, 8), "above it");
    assert!(deferred.admits_lease(Urgency::Critical, 8));
    assert!(
        deferred.admits(Urgency::Deferred, 8),
        "the scheduler's own take ignores it"
    );
    let critical = pool.with_queued(queued_bit(Urgency::Critical));
    assert!(Urgency::ALL.iter().all(|&u| !critical.admits_lease(u, 8)));
    assert!(!pool.raised().admits_lease(Urgency::Critical, 8), "fenced");
    assert!(
        !pool.floor_raised(I).admits_lease(Urgency::Deferred, 8),
        "below the floor"
    );
    assert!(!pool.taken().taken().admits_lease(I, 2), "at the limit");

    let atomic = AtomicLedger::new(Ledger::new(2));
    assert_eq!(atomic.lease(I, 2).map(|p| p.busy()), Ok(0));
    atomic.queue(queued_bit(I));
    let undone = atomic.lease(I, 2).expect_err("marked at its rank");
    assert_eq!(undone.busy(), 2, "added, then undone");
    assert!(undone.awaited(), "an undo the scheduler may wait on");
    assert!(atomic.lease(Urgency::Deferred, 2).is_err());
    assert_eq!(atomic.load().busy(), 1, "every undo undone");
    assert_eq!(atomic.lease(Urgency::Critical, 2).map(|p| p.busy()), Ok(1));
    assert_eq!(atomic.load().busy(), 2);
    let undone = atomic.lease(Urgency::Critical, 2).expect_err("full");
    assert_eq!(undone.busy(), 3, "over for a moment, and put back");
    assert_eq!(atomic.load().busy(), 2);
}

#[test]
fn a_release_is_awaited_while_trips_are_queued_or_a_fence_drains() {
    let pool = Ledger::new(4).taken();
    assert!(!pool.awaited(), "nobody waits on it");
    assert!(
        pool.with_queued(queued_bit(Urgency::Opportunistic))
            .awaited()
    );
    assert!(
        pool.raised().awaited(),
        "an exclusive job waits for the drain"
    );
    assert!(pool.raised().held().awaited());

    // A lease's add that comes back turned away is undone, and the undo says whether it was
    // awaited: the scheduler may have been turned away by the add.
    let atomic = AtomicLedger::new(Ledger::new(2).taken());
    let seen = atomic.load();
    assert!(seen.admits_lease(I, 2), "what the lessee saw");
    atomic.queue(queued_bit(I));
    let prior = Ledger::from_bits(atomic.0.fetch_add(busy_lane(1), Ordering::AcqRel)).unwrap();
    assert!(!prior.admits_lease(I, 2), "the add came back marked");
    let undone = atomic.release();
    assert!(undone.awaited(), "so the undo rings");
    assert_eq!(atomic.load().busy(), 1);
}
