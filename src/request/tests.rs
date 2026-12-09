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
        Access,
        Hold,
        Priority,
        Sharing,
        priority_bits,
    },
};

const ATTACHMENTS: [(Role, u16); 4] = [
    (Role::None, 0),
    (Role::Follower, 1),
    (Role::Member, 0xBEEF),
    (Role::Leader, u16::MAX),
];

const COMMIT: Profile = Profile::new(
    Access::Write,
    Hold::Brief,
    Sharing::Any,
    Priority::BestEffort,
);

fn profiles() -> impl Iterator<Item = Profile> {
    Access::ALL.into_iter().flat_map(|access| {
        Hold::ALL.into_iter().flat_map(move |hold| {
            Sharing::ALL.into_iter().flat_map(move |sharing| {
                Priority::ALL
                    .into_iter()
                    .filter_map(move |priority| Profile::try_new(access, hold, sharing, priority))
            })
        })
    })
}

fn requests() -> impl Iterator<Item = Request> {
    profiles().flat_map(|profile| {
        History::ALL.into_iter().flat_map(move |history| {
            ATTACHMENTS
                .into_iter()
                .filter_map(move |(role, group)| Request::try_new(profile, history, role, group))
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
    for role in Role::ALL.iter() {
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
    assert!(!Role::None.in_group() && !Role::None.own_response() && !Role::None.leads());
    assert!(Role::Follower.in_group() && !Role::Follower.own_response() && !Role::Follower.leads());
    assert!(Role::Member.in_group() && Role::Member.own_response() && !Role::Member.leads());
    assert!(Role::Leader.in_group() && Role::Leader.own_response() && Role::Leader.leads());
}

#[test]
fn history_only_accumulates() {
    for history in History::ALL.iter() {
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
    let [queued, scheduled, rejected, done, detached] = [(); 5].map(|()| Node::new());
    for node in [&scheduled, &done, &detached] {
        let seen = node.word().load();
        assert_eq!(node.word().attach(seen, Role::Follower, 3), Ok(seen));
    }
    detached.word().detach();
    for node in [&rejected, &done, &detached] {
        node.readers().finish();
    }
    assert_eq!(queued.state(), State::Queued);
    assert_eq!(scheduled.state(), State::Scheduled);
    assert_eq!(rejected.state(), State::Rejected);
    assert_eq!(done.state(), State::Done);
    assert_eq!(
        detached.state(),
        State::Rejected,
        "an attachment taken back before the finish comes off as a rejection"
    );
    for node in [&queued, &scheduled, &rejected, &done] {
        let state = node.state();
        node.word().cancel();
        assert!(node.word().load().history().cancelled());
        assert_eq!(node.state(), state, "cancellation is not a state");
    }
    let attached = Request::new(COMMIT).attached(Role::Member, 9);
    assert_eq!(attached.role(), Role::Member);
    assert_eq!(attached.group(), 9);
    assert_eq!(attached.profile(), COMMIT);
}

#[test]
fn detaching_puts_an_attached_request_back_in_the_queue() {
    let attached = Request::new(COMMIT).attached(Role::Member, 9);
    let back = attached.detached();
    assert_eq!((back.role(), back.group()), (Role::None, 0));
    assert_eq!(back.profile(), COMMIT);
    assert_eq!(
        attached.cancelled().detached().history(),
        History::Cancelled,
        "the history stays"
    );
    assert_eq!(Request::new(COMMIT).detached(), Request::new(COMMIT));
}

#[test]
fn attaching_is_off_the_queue_only() {
    let waiting = Request::new(COMMIT);
    assert!(
        catch_unwind(|| waiting.attached(Role::None, 0)).is_err(),
        "no role"
    );
    assert!(
        catch_unwind(|| waiting
            .attached(Role::Follower, 1)
            .attached(Role::Leader, 2))
        .is_err(),
        "already attached"
    );
    assert!(
        catch_unwind(|| waiting.cancelled().attached(Role::Follower, 1)).is_ok(),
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
fn fields_sit_where_the_docs_say() {
    let waiting = Request::new(COMMIT);
    assert_eq!(waiting.to_bits(), profile_field(COMMIT.to_bits()));
    assert_eq!(
        waiting.cancelled().to_bits(),
        waiting.to_bits() | history_field(History::Cancelled)
    );
    assert_eq!(
        waiting.promoted(Priority::Critical).to_bits(),
        waiting.to_bits() | profile_field(priority_bits(Priority::Critical))
    );
    let attached = waiting.attached(Role::Leader, 0x1234);
    let [_, _, _, _, history, role, t0, t1] = attached.to_bits().to_ne_bytes();
    assert_eq!(history, History::Empty.discriminant());
    assert_eq!(role, Role::Leader.discriminant());
    assert_eq!(u16::from_ne_bytes([t0, t1]), 0x1234);
    assert_eq!(
        attached.detached().to_bits(),
        attached.to_bits() & !attachment_field()
    );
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
        "sits nowhere but at a group"
    );
    assert_eq!(
        Request::from_bits(0),
        Some(Request::new(Profile::from_bits(0).unwrap()))
    );
}

#[test]
fn profile_field_moves_without_touching_the_attachment() {
    let request = AtomicRequest::new(Request::new(COMMIT).attached(Role::Member, 42));
    assert_eq!(request.promote(Priority::Interactive).profile(), COMMIT);
    let now = request.load();
    assert_eq!(now.profile(), COMMIT.promoted(Priority::Interactive));
    assert_eq!(now.role(), Role::Member);
    assert_eq!(now.group(), 42);
}

#[test]
fn only_one_attach_wins() {
    let request = Arc::new(AtomicRequest::new(Request::new(COMMIT)));
    let waiting = request.load();
    let winners: Vec<u16> = (1..=8u16)
        .map(|group| {
            let request = Arc::clone(&request);
            thread::spawn(move || {
                request
                    .attach(waiting, Role::Follower, group)
                    .ok()
                    .map(|_| group)
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .filter_map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(winners.len(), 1, "exactly one swap lands");
    assert_eq!(request.load().group(), winners[0]);
    assert_eq!(request.load().role(), Role::Follower);
}

#[test]
fn a_cancel_fails_the_attach_decided_before_it() {
    let request = AtomicRequest::new(Request::new(COMMIT));
    let seen = request.load();
    assert_eq!(request.cancel(), seen, "cancelled in the queue");
    let now = request
        .attach(seen, Role::Follower, 1)
        .expect_err("the word moved");
    assert!(now.history().cancelled());
    assert_eq!(
        now.role(),
        Role::None,
        "still sitting nowhere, so the scheduler rejects it instead"
    );
}

#[test]
fn detach_clears_the_attachment_in_one_move_and_leaves_a_valid_word() {
    let request = AtomicRequest::new(Request::new(COMMIT).attached(Role::Follower, 7));
    let prior = request.detach();
    assert_eq!(prior, Request::new(COMMIT).attached(Role::Follower, 7));
    assert_eq!(
        request.load(),
        Request::new(COMMIT),
        "sitting nowhere again"
    );
    assert!(Request::from_bits(request.load().to_bits()).is_some());

    let cancelled = AtomicRequest::new(Request::new(COMMIT).attached(Role::Leader, 3));
    cancelled.cancel();
    let prior = cancelled.detach();
    assert_eq!(prior.role(), Role::Leader);
    assert_eq!(cancelled.load().role(), Role::None);
    assert_eq!(
        cancelled.load().history(),
        History::Cancelled,
        "the history stays"
    );
    assert!(Request::from_bits(cancelled.load().to_bits()).is_some());
    assert_eq!(
        cancelled.detach(),
        cancelled.load(),
        "detaching twice is once"
    );
}

#[test]
fn monotone_fields_bound_the_retries() {
    for _ in 0..if cfg!(miri) { 5 } else { 50 } {
        let request = Arc::new(AtomicRequest::new(Request::new(COMMIT)));
        let movers: Vec<_> = [
            Box::new(|r: &AtomicRequest| r.promote(Priority::Background))
                as Box<dyn Fn(&AtomicRequest) -> Request + Send>,
            Box::new(|r: &AtomicRequest| r.promote(Priority::Interactive)),
            Box::new(|r: &AtomicRequest| r.promote(Priority::Critical)),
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
            match request.compare_exchange(seen, seen.attached(Role::Follower, 1)) {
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
            failures <= 4,
            "one retry per move the word had left, at most"
        );
        let end = request.load();
        assert_eq!(end.role(), Role::Follower);
        assert_eq!(end.profile(), COMMIT.promoted(Priority::Critical));
        assert!(end.history().cancelled());
    }
}

#[test]
fn a_reset_starts_the_word_over_whatever_it_held() {
    let request = AtomicRequest::new(Request::new(COMMIT).attached(Role::Leader, 3));
    request.promote(Priority::Critical);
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
