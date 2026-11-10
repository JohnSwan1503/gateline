use std::{
    collections::HashSet,
    panic::catch_unwind,
    sync::Arc,
    thread,
};

use super::*;
use crate::{
    node::Node,
    profile::{
        Effect,
        Hold,
        Sharing,
        sharing_bits,
        urgency_bits,
    },
};

const SEATS: [(Role, u16); 4] = [
    (Role::None, 0),
    (Role::Rider, 1),
    (Role::Member, 0xBEEF),
    (Role::Leader, u16::MAX),
];

const COMMIT: Profile = Profile::new(
    Effect::Write,
    Hold::Brief,
    Sharing::Any,
    Urgency::Opportunistic,
);

fn profiles() -> impl Iterator<Item = Profile> {
    Effect::ALL.into_iter().flat_map(|effect| {
        Hold::ALL.into_iter().flat_map(move |hold| {
            Sharing::ALL.into_iter().flat_map(move |sharing| {
                Urgency::ALL
                    .into_iter()
                    .filter_map(move |urgency| Profile::try_new(effect, hold, sharing, urgency))
            })
        })
    })
}

fn requests() -> impl Iterator<Item = Request> {
    profiles().flat_map(|profile| {
        History::ALL.into_iter().flat_map(move |history| {
            SEATS
                .into_iter()
                .filter_map(move |(role, trip)| Request::try_new(profile, history, role, trip))
        })
    })
}

#[test]
fn request_is_one_word() {
    assert_eq!(size_of::<Request>(), 8);
    assert_eq!(align_of::<Request>(), 2);
    assert_eq!(size_of::<AtomicRequest>(), 8);
}

#[test]
fn role_is_a_thermometer_code() {
    for (i, role) in Role::ALL.iter().enumerate() {
        assert_eq!(role.index(), i);
        assert_eq!(
            Role::try_from_discriminant(role.discriminant()),
            Some(*role)
        );
    }
    for a in Role::ALL {
        for b in Role::ALL {
            assert_eq!(
                Role::try_from_discriminant(a.discriminant() | b.discriminant()),
                Some(a.max(b))
            );
        }
    }
    for junk in [0b010, 0b100, 0b101, 0b110, 0b1000] {
        assert_eq!(Role::try_from_discriminant(junk), None, "{junk:#05b}");
    }
    assert!(!Role::None.on_trip() && !Role::None.own_answer() && !Role::None.leads());
    assert!(Role::Rider.on_trip() && !Role::Rider.own_answer() && !Role::Rider.leads());
    assert!(Role::Member.on_trip() && Role::Member.own_answer() && !Role::Member.leads());
    assert!(Role::Leader.on_trip() && Role::Leader.own_answer() && Role::Leader.leads());
}

#[test]
fn history_only_accumulates() {
    for (i, history) in History::ALL.iter().enumerate() {
        assert_eq!(history.index(), i);
        assert_eq!(
            History::try_from_discriminant(history.discriminant()),
            Some(*history)
        );
    }
    assert_eq!(History::try_from_discriminant(0b10), None);
    assert!(!History::Empty.cancelled());
    assert!(History::Cancelled.cancelled());
    for a in History::ALL {
        for b in History::ALL {
            assert_eq!(
                History::try_from_discriminant(a.discriminant() | b.discriminant()),
                Some(a.record(b)),
                "recording is OR"
            );
            assert_eq!(a.record(b), b.record(a), "in either order");
            assert_eq!(a.record(a), a, "and twice is once");
        }
    }
    assert_eq!(
        History::Empty.record(History::Cancelled),
        History::Cancelled
    );
    assert_eq!(
        History::Cancelled.record(History::Empty),
        History::Cancelled
    );
}

#[test]
fn state_is_read_off_the_role_and_the_reader_word() {
    let [waiting, seated, refused, done, turned_away] = [(); 5].map(|()| Node::new());
    for node in [&seated, &done, &turned_away] {
        let seen = node.word().load();
        assert_eq!(node.word().seat(seen, Role::Rider, 3), Ok(seen));
    }
    turned_away.word().unseat();
    for node in [&refused, &done, &turned_away] {
        node.readers().finish();
    }
    assert_eq!(waiting.state(), State::Waiting);
    assert_eq!(seated.state(), State::Seated);
    assert_eq!(refused.state(), State::Refused);
    assert_eq!(done.state(), State::Done);
    assert_eq!(
        turned_away.state(),
        State::Refused,
        "a seat taken back before the finish comes off as a refusal"
    );
    for node in [&waiting, &seated, &refused, &done] {
        let state = node.state();
        node.word().cancel();
        assert!(node.word().load().history().cancelled());
        assert_eq!(node.state(), state, "cancellation is not a state");
    }
    let seated = Request::new(COMMIT).seated(Role::Member, 9);
    assert_eq!(seated.role(), Role::Member);
    assert_eq!(seated.trip(), 9);
    assert_eq!(seated.profile(), COMMIT);
}

#[test]
fn unseating_puts_a_seated_request_back_in_the_queue() {
    let seated = Request::new(COMMIT).seated(Role::Member, 9);
    let back = seated.unseated();
    assert_eq!((back.role(), back.trip()), (Role::None, 0));
    assert_eq!(back.profile(), COMMIT);
    assert_eq!(
        seated.cancelled().unseated().history(),
        History::Cancelled,
        "the history stays"
    );
    assert_eq!(Request::new(COMMIT).unseated(), Request::new(COMMIT));
}

#[test]
fn seating_is_off_the_queue_only() {
    let waiting = Request::new(COMMIT);
    assert!(
        catch_unwind(|| waiting.seated(Role::None, 0)).is_err(),
        "no role"
    );
    assert!(
        catch_unwind(|| waiting.seated(Role::Rider, 1).seated(Role::Leader, 2)).is_err(),
        "already seated"
    );
    assert!(
        catch_unwind(|| waiting.cancelled().seated(Role::Rider, 1)).is_ok(),
        "cancelled but waiting: the scheduler's call"
    );
}

#[test]
fn bits_round_trip_every_request() {
    let mut seen = HashSet::new();
    let mut count = 0;
    for request in requests() {
        let bits = request.to_bits();
        assert_eq!(Request::from_bits(bits), Some(request));
        assert_eq!(unsafe { Request::from_bits_unchecked(bits) }, request);
        assert!(seen.insert(bits), "two requests share a word");
        count += 1;
    }
    assert_eq!(count, 104 * 2 * 4);
}

#[test]
fn lanes_sit_where_the_docs_say() {
    let waiting = Request::new(COMMIT);
    assert_eq!(waiting.to_bits(), profile_lane(COMMIT.to_bits()));
    assert_eq!(
        waiting.cancelled().to_bits(),
        waiting.to_bits() | history_lane(History::Cancelled)
    );
    assert_eq!(
        waiting.promoted(Urgency::Critical).to_bits(),
        waiting.to_bits() | profile_lane(urgency_bits(Urgency::Critical))
    );
    assert_eq!(
        waiting.narrowed(Grant::Ride).to_bits(),
        waiting.to_bits() & !profile_lane(sharing_bits(Grant::Ride))
    );
    let seated = waiting.seated(Role::Leader, 0x1234);
    let [_, _, _, _, history, role, t0, t1] = seated.to_bits().to_ne_bytes();
    assert_eq!(history, History::Empty.discriminant());
    assert_eq!(role, Role::Leader.discriminant());
    assert_eq!(u16::from_ne_bytes([t0, t1]), 0x1234);
    assert_eq!(seated.unseated().to_bits(), seated.to_bits() & !seat_lane());
}

#[test]
fn from_bits_rejects_junk() {
    let word = |bytes: [u8; 8]| u64::from_ne_bytes(bytes);
    assert_eq!(
        Request::from_bits(word([0b010, 0, 0, 0, 0, 0, 0, 0])),
        None,
        "bad profile"
    );
    assert_eq!(
        Request::from_bits(word([0, 0, 0, 0, 0b100, 0, 0, 0])),
        None,
        "history out of range"
    );
    assert_eq!(
        Request::from_bits(word([0, 0, 0, 0, 0, 0b010, 0, 0])),
        None,
        "role names no variant"
    );
    assert_eq!(
        Request::from_bits(word([0, 0, 0, 0, 0, 0, 1, 0])),
        None,
        "sits nowhere but at a trip"
    );
    assert_eq!(
        Request::from_bits(0),
        Some(Request::new(Profile::from_bits(0).unwrap()))
    );
}

#[test]
fn profile_lane_moves_without_touching_the_seat() {
    let request = AtomicRequest::new(Request::new(COMMIT).seated(Role::Member, 42));
    assert_eq!(request.promote(Urgency::Interactive).profile(), COMMIT);
    assert_eq!(
        request.narrow(Grant::Ride).profile().urgency(),
        Urgency::Interactive
    );
    assert_eq!(request.solo().profile().sharing(), Sharing::Batchable);
    let now = request.load();
    assert_eq!(now.profile(), COMMIT.promoted(Urgency::Interactive).solo());
    assert_eq!(now.role(), Role::Member);
    assert_eq!(now.trip(), 42);
}

#[test]
fn only_one_seat_wins() {
    let request = Arc::new(AtomicRequest::new(Request::new(COMMIT)));
    let waiting = request.load();
    let winners: Vec<u16> = (1..=8u16)
        .map(|trip| {
            let request = Arc::clone(&request);
            thread::spawn(move || request.seat(waiting, Role::Rider, trip).ok().map(|_| trip))
        })
        .collect::<Vec<_>>()
        .into_iter()
        .filter_map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(winners.len(), 1, "exactly one swap lands");
    assert_eq!(request.load().trip(), winners[0]);
    assert_eq!(request.load().role(), Role::Rider);
}

#[test]
fn a_cancel_fails_the_seat_decided_before_it() {
    let request = AtomicRequest::new(Request::new(COMMIT));
    let seen = request.load();
    assert_eq!(request.cancel(), seen, "cancelled in the queue");
    let now = request
        .seat(seen, Role::Rider, 1)
        .expect_err("the word moved");
    assert!(now.history().cancelled());
    assert_eq!(
        now.role(),
        Role::None,
        "still sitting nowhere, so the scheduler refuses it instead"
    );
}

#[test]
fn unseat_clears_the_seat_in_one_move_and_leaves_a_valid_word() {
    let request = AtomicRequest::new(Request::new(COMMIT).seated(Role::Rider, 7));
    let prior = request.unseat();
    assert_eq!(prior, Request::new(COMMIT).seated(Role::Rider, 7));
    assert_eq!(
        request.load(),
        Request::new(COMMIT),
        "sitting nowhere again"
    );
    assert!(Request::from_bits(request.load().to_bits()).is_some());

    let cancelled = AtomicRequest::new(Request::new(COMMIT).seated(Role::Leader, 3));
    cancelled.cancel();
    let prior = cancelled.unseat();
    assert_eq!(prior.role(), Role::Leader);
    assert_eq!(cancelled.load().role(), Role::None);
    assert_eq!(
        cancelled.load().history(),
        History::Cancelled,
        "the history stays"
    );
    assert!(Request::from_bits(cancelled.load().to_bits()).is_some());
    assert_eq!(
        cancelled.unseat(),
        cancelled.load(),
        "unseating twice is once"
    );
}

#[test]
fn monotone_lanes_bound_the_retries() {
    for _ in 0..50 {
        let request = Arc::new(AtomicRequest::new(Request::new(COMMIT)));
        let movers: Vec<_> = [
            Box::new(|r: &AtomicRequest| r.promote(Urgency::Deferred))
                as Box<dyn Fn(&AtomicRequest) -> Request + Send>,
            Box::new(|r: &AtomicRequest| r.promote(Urgency::Interactive)),
            Box::new(|r: &AtomicRequest| r.promote(Urgency::Critical)),
            Box::new(|r: &AtomicRequest| r.narrow(Grant::Ride)),
            Box::new(|r: &AtomicRequest| r.narrow(Grant::Batch)),
            Box::new(|r: &AtomicRequest| r.cancel()),
        ]
        .into_iter()
        .map(|mv| {
            let request = Arc::clone(&request);
            thread::spawn(move || {
                mv(&request);
            })
        })
        .collect();
        let mut failures = 0;
        let mut seen = request.load();
        loop {
            match request.compare_exchange(seen, seen.seated(Role::Rider, 1)) {
                Ok(_) => break,
                Err(now) => {
                    failures += 1;
                    seen = now;
                }
            }
        }
        for mover in movers {
            mover.join().unwrap();
        }
        assert!(
            failures <= 6,
            "one retry per move the word had left, at most"
        );
        let end = request.load();
        assert_eq!(end.role(), Role::Rider);
        assert_eq!(end.profile(), COMMIT.promoted(Urgency::Critical).solo());
        assert!(end.history().cancelled());
    }
}

#[test]
fn exclusive_access_skips_the_atomics() {
    let mut request = AtomicRequest::from(Request::new(COMMIT));
    *request.get_mut() = Request::new(Profile::read());
    assert_eq!(request.load(), Request::new(Profile::read()));
    assert_eq!(request.into_inner(), Request::new(Profile::read()));
}

#[test]
fn a_reset_starts_the_word_over_whatever_it_held() {
    let request = AtomicRequest::new(Request::new(COMMIT).seated(Role::Leader, 3));
    request.promote(Urgency::Critical);
    request.cancel();
    request.reset(Request::new(Profile::read()));
    assert_eq!(
        request.load(),
        Request::new(Profile::read()),
        "nothing of the last life is left"
    );
}

#[test]
fn debug_shows_the_request_not_the_word() {
    let request = AtomicRequest::new(Request::new(COMMIT));
    assert_eq!(
        format!("{request:?}"),
        format!("{:?}", Request::new(COMMIT))
    );
}
