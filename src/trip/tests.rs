use std::{
    collections::HashSet,
    panic::catch_unwind,
    sync::Arc,
    thread,
};

use super::*;

const CAP: u16 = 4;

fn trips() -> impl Iterator<Item = Trip> {
    Sharing::ALL.into_iter().flat_map(|open| {
        Progress::ALL.into_iter().flat_map(move |progress| {
            [
                (1, 0, 0),
                (1, 2, 7),
                (3, 9, 0),
                (3, 9, 7),
                (u16::MAX, u16::MAX, u16::MAX),
            ]
            .into_iter()
            .filter_map(move |(tickets, weight, slot)| {
                Trip::try_new(open, progress, tickets, weight, slot)
            })
        })
    })
}

#[test]
fn trip_is_one_word() {
    assert_eq!(size_of::<Trip>(), 8);
    assert_eq!(align_of::<Trip>(), 2);
    assert_eq!(size_of::<AtomicTrip>(), 8);
}

#[test]
fn progress_only_accumulates() {
    for (i, progress) in Progress::ALL.iter().enumerate() {
        assert_eq!(progress.index(), i);
        assert_eq!(
            Progress::try_from_discriminant(progress.discriminant()),
            Some(*progress)
        );
    }
    assert_eq!(Progress::try_from_discriminant(0b100), None);
    assert!(!Progress::Pending.departed() && !Progress::Pending.over());
    assert!(Progress::Underway.departed() && !Progress::Underway.over());
    assert!(!Progress::Abandoned.departed() && Progress::Abandoned.over());
    assert!(Progress::Done.departed() && Progress::Done.over());
    for a in Progress::ALL {
        for b in Progress::ALL {
            assert_eq!(
                Progress::try_from_discriminant(a.discriminant() | b.discriminant()),
                Some(a.record(b)),
                "recording is OR"
            );
            assert_eq!(a.record(b), b.record(a));
            assert_eq!(a.record(a), a);
        }
    }
    assert_eq!(
        Progress::Pending.record(Progress::Abandoned),
        Progress::Abandoned
    );
    assert_eq!(
        Progress::Underway.record(Progress::Abandoned),
        Progress::Done
    );
}

#[test]
fn new_is_a_trip_of_one() {
    let trip = Trip::new(Sharing::Any, 5);
    assert_eq!(trip.tickets(), 1, "the leader's ticket");
    assert_eq!(trip.weight(), 5);
    assert_eq!(trip.slot(), 0);
    assert_eq!(trip.progress(), Progress::Pending);
    assert_eq!(trip.cohort(CAP), 1);
    assert_eq!(trip.cohort(1), 1);
    assert!(trip.admits(Grant::Ride, CAP));
    assert!(trip.admits(Grant::Batch, CAP));
    assert!(!trip.admits(Grant::Ride, 1), "full at a cap of one");
    let solo = Trip::new(Sharing::Singular, 5);
    assert!(!solo.admits(Grant::Ride, CAP) && !solo.admits(Grant::Batch, CAP));
    let rideable = Trip::new(Sharing::Rideable, 5);
    assert!(rideable.admits(Grant::Ride, CAP) && !rideable.admits(Grant::Batch, CAP));
}

#[test]
fn value_moves_match_the_atomic_ones() {
    let trip = Trip::new(Sharing::Any, 2);
    assert_eq!(trip.ticketed().tickets(), 2);
    assert_eq!(trip.weighed(3).weight(), 5);
    assert_eq!(
        trip.weighed(u16::MAX).weight(),
        u16::MAX,
        "saturates at the value level"
    );
    assert_eq!(trip.narrowed(Grant::Ride).open(), Sharing::Batchable);
    assert_eq!(trip.closed().open(), Sharing::Singular);
    let departed = trip.departed(7);
    assert_eq!(departed.slot(), 7);
    assert_eq!(departed.progress(), Progress::Underway);
    assert_eq!(
        departed.open(),
        Sharing::Rideable,
        "batching ended, riding did not"
    );
    assert!(!departed.admits(Grant::Batch, CAP));
    assert!(departed.admits(Grant::Ride, CAP));
    assert_eq!(departed.finished().progress(), Progress::Done);
    assert_eq!(trip.finished().progress(), Progress::Abandoned);
    assert!(
        !trip.finished().admits(Grant::Ride, CAP),
        "nothing joins what is over"
    );
    assert!(
        catch_unwind(|| trip.departed(0)).is_err(),
        "slot zero means none"
    );
    assert!(
        catch_unwind(|| departed.departed(8)).is_err(),
        "departs once"
    );
}

#[test]
fn bits_round_trip_every_trip() {
    let mut seen = HashSet::new();
    let mut count = 0;
    for trip in trips() {
        let bits = trip.to_bits();
        assert_eq!(Trip::from_bits(bits), Some(trip));
        assert_eq!(unsafe { Trip::from_bits_unchecked(bits) }, trip);
        assert!(seen.insert(bits), "two trips share a word");
        count += 1;
    }
    // 4 opens x 2 pending-or-abandoned x 2 unslotted samples, plus departed: slotted samples
    // x 2 progresses x the 2 opens that do not batch.
    assert_eq!(count, 4 * 2 * 2 + 3 * 2 * 2);
}

#[test]
fn lanes_sit_where_the_docs_say() {
    let trip = Trip::new(Sharing::Any, 2);
    let bits = trip.to_bits();
    assert_eq!(trip.ticketed().to_bits(), bits + tickets_lane(1));
    assert_eq!(trip.weighed(3).to_bits(), bits + weight_lane(3));
    assert_eq!(
        trip.narrowed(Grant::Ride).to_bits(),
        bits & !open_lane(Grant::Ride)
    );
    assert_eq!(
        trip.finished().to_bits(),
        bits | progress_lane(Progress::Abandoned)
    );
    assert_eq!(
        trip.departed(7).to_bits(),
        (bits & !open_lane(Grant::Batch)) | progress_lane(Progress::Underway) | slot_lane(7)
    );
    let [open, progress, _, _, _, _, s0, s1] = trip.departed(0x1234).to_bits().to_ne_bytes();
    assert_eq!(open, Sharing::Rideable.discriminant());
    assert_eq!(progress, Progress::Underway.discriminant());
    assert_eq!(u16::from_ne_bytes([s0, s1]), 0x1234);
}

#[test]
fn from_bits_rejects_junk() {
    let word = |bytes: [u8; 8]| u64::from_ne_bytes(bytes);
    assert_eq!(
        Trip::from_bits(word([0b100, 0, 1, 0, 0, 0, 0, 0])),
        None,
        "open out of range"
    );
    assert_eq!(
        Trip::from_bits(word([0, 0b100, 1, 0, 0, 0, 0, 0])),
        None,
        "progress out of range"
    );
    assert_eq!(
        Trip::try_new(Sharing::Singular, Progress::Underway, 1, 0, 0),
        None,
        "departed without a slot"
    );
    assert_eq!(
        Trip::try_new(Sharing::Singular, Progress::Pending, 1, 0, 7),
        None,
        "a slot without departing"
    );
    assert_eq!(
        Trip::try_new(Sharing::Batchable, Progress::Underway, 1, 0, 7),
        None,
        "open to batching while under way"
    );
    assert!(Trip::try_new(Sharing::Rideable, Progress::Underway, 1, 0, 7).is_some());
    assert_eq!(
        Trip::from_bits(0),
        Trip::try_new(Sharing::Singular, Progress::Pending, 0, 0, 0)
    );
}

#[test]
fn join_hands_out_tickets_and_the_filler_closes() {
    let trip = AtomicTrip::new(Trip::new(Sharing::Any, 2));
    assert_eq!(trip.join(Grant::Ride, 3, 1), Ok(1));
    assert_eq!(trip.open(), Sharing::Any, "room for one more");
    assert_eq!(trip.join(Grant::Batch, 3, 4), Ok(2));
    assert_eq!(trip.open(), Sharing::Singular, "the filler closed it");
    let full = trip.join(Grant::Ride, 3, 1).expect_err("closed");
    assert_eq!(
        full.tickets(),
        3,
        "turned away at the load, no ticket taken"
    );
    assert_eq!(full.cohort(3), 3);
    assert_eq!(full.weight(), 7);
}

#[test]
fn join_checks_the_kind() {
    let trip = AtomicTrip::new(Trip::new(Sharing::Rideable, 0));
    assert!(trip.join(Grant::Batch, CAP, 0).is_err());
    assert_eq!(trip.join(Grant::Ride, CAP, 0), Ok(1));
    trip.narrow(Grant::Ride);
    assert!(trip.join(Grant::Ride, CAP, 0).is_err(), "the window closed");
    assert_eq!(trip.load().tickets(), 2, "no void tickets at the load");
}

#[test]
fn a_void_ticket_costs_nothing_but_closes_a_full_trip() {
    // A joiner that loaded before the trip filled, and added after.
    let trip = AtomicTrip::new(Trip::try_new(Sharing::Any, Progress::Pending, CAP, 0, 0).unwrap());
    let seen = Trip::new(Sharing::Any, 0);
    assert!(seen.admits(Grant::Ride, CAP), "what the late joiner saw");
    let prior = Trip::from_bits(trip.0.fetch_add(tickets_lane(1), Ordering::AcqRel)).unwrap();
    assert!(!prior.admits(Grant::Ride, CAP), "the ticket is void");
    assert_eq!(trip.load().tickets(), CAP + 1, "and never undone");
    assert_eq!(trip.load().cohort(CAP), CAP, "but counts for nothing");
    // Through the API the same late joiner closes the trip.
    let trip = AtomicTrip::new(Trip::try_new(Sharing::Any, Progress::Pending, CAP, 0, 0).unwrap());
    assert!(trip.join(Grant::Ride, CAP, 1).is_err());
    assert_eq!(trip.load().weight(), 0, "no weight for a void ticket");
}

#[test]
fn departure_ends_batching_not_riding() {
    let trip = AtomicTrip::new(Trip::new(Sharing::Any, 2));
    assert_eq!(trip.join(Grant::Batch, CAP, 3), Ok(1));
    let before = trip.depart(7);
    assert_eq!(before.cohort(CAP), 2);
    assert_eq!(before.progress(), Progress::Pending);
    let now = trip.load();
    assert_eq!(now.progress(), Progress::Underway);
    assert_eq!(now.slot(), 7);
    assert_eq!(now.open(), Sharing::Rideable);
    assert!(trip.join(Grant::Batch, CAP, 1).is_err());
    assert_eq!(trip.join(Grant::Ride, CAP, 1), Ok(2));
    assert_eq!(trip.finish().weight(), 6);
    assert_eq!(trip.progress(), Progress::Done);
    assert!(
        trip.join(Grant::Ride, CAP, 1).is_err(),
        "nothing joins what is over"
    );
}

#[test]
fn finish_is_done_or_abandoned() {
    let never_left = AtomicTrip::new(Trip::new(Sharing::Singular, 0));
    assert_eq!(never_left.finish().progress(), Progress::Pending);
    assert_eq!(never_left.progress(), Progress::Abandoned);
    let left = AtomicTrip::new(Trip::new(Sharing::Singular, 0).departed(3));
    assert_eq!(left.finish().progress(), Progress::Underway);
    assert_eq!(left.progress(), Progress::Done);
    assert_eq!(
        left.finish().progress(),
        Progress::Done,
        "finishing twice is once"
    );
}

#[test]
fn concurrent_joins_hand_out_distinct_tickets_up_to_the_cap() {
    for _ in 0..20 {
        let trip = Arc::new(AtomicTrip::new(Trip::new(Sharing::Any, 1)));
        let tickets: Vec<u16> = (0..16)
            .map(|i| {
                let trip = Arc::clone(&trip);
                let kind = if i % 2 == 0 {
                    Grant::Ride
                } else {
                    Grant::Batch
                };
                thread::spawn(move || trip.join(kind, 8, 1).ok())
            })
            .collect::<Vec<_>>()
            .into_iter()
            .filter_map(|thread| thread.join().unwrap())
            .collect();
        let distinct: HashSet<u16> = tickets.iter().copied().collect();
        assert_eq!(
            distinct.len(),
            7,
            "seven joiners plus the leader is the cap"
        );
        assert_eq!(distinct, (1..8).collect());
        let end = trip.load();
        assert_eq!(end.open(), Sharing::Singular, "the filler closed it");
        assert_eq!(end.cohort(8), 8);
        assert_eq!(end.weight(), 8, "one per member, none for a void ticket");
        assert!(end.tickets() >= 8);
    }
}

#[test]
fn reset_and_exclusive_access_skip_the_lanes() {
    let mut trip = AtomicTrip::from(Trip::new(Sharing::Any, 9).departed(2));
    trip.reset(Trip::new(Sharing::Singular, 0));
    assert_eq!(trip.load(), Trip::new(Sharing::Singular, 0));
    *trip.get_mut() = Trip::new(Sharing::Rideable, 1);
    assert_eq!(trip.into_inner(), Trip::new(Sharing::Rideable, 1));
}

#[test]
fn try_update_declines_or_applies() {
    let trip = AtomicTrip::new(Trip::new(Sharing::Any, 0));
    let send_if_two = |trip: Trip| (trip.cohort(CAP) >= 2).then(|| trip.departed(5));
    assert_eq!(
        trip.try_update(send_if_two),
        Err(Trip::new(Sharing::Any, 0))
    );
    trip.join(Grant::Ride, CAP, 0).unwrap();
    assert!(trip.try_update(send_if_two).is_ok());
    assert_eq!(trip.load().slot(), 5);
}

#[test]
fn debug_shows_the_trip_not_the_word() {
    let trip = AtomicTrip::new(Trip::new(Sharing::Any, 1));
    assert_eq!(
        format!("{trip:?}"),
        format!("{:?}", Trip::new(Sharing::Any, 1))
    );
}
