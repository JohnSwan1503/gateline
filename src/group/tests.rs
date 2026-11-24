use std::{
    collections::HashSet,
    panic::catch_unwind,
    sync::Arc,
    thread,
};

use super::*;

const CAP: u16 = 4;

fn groups() -> impl Iterator<Item = Group> {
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
            .filter_map(move |(members, weight, slot)| {
                Group::try_new(open, progress, members, weight, slot)
            })
        })
    })
}

#[test]
fn group_is_one_word() {
    assert_eq!(size_of::<Group>(), 8);
    assert_eq!(align_of::<Group>(), 2);
    assert_eq!(size_of::<AtomicGroup>(), 8);
}

#[test]
fn progress_only_accumulates() {
    for progress in Progress::ALL.iter() {
        assert_eq!(
            Progress::try_from_discriminant(progress.discriminant()),
            Some(*progress)
        );
    }
    assert_eq!(Progress::try_from_discriminant(0b100), None);
    assert!(!Progress::Pending.started() && !Progress::Pending.over());
    assert!(Progress::Underway.started() && !Progress::Underway.over());
    assert!(!Progress::Abandoned.started() && Progress::Abandoned.over());
    assert!(Progress::Done.started() && Progress::Done.over());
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
fn new_is_a_group_of_one() {
    let group = Group::new(Sharing::Any, 5);
    assert_eq!(group.member_count(), 1, "the leader's ticket");
    assert_eq!(group.weight(), 5);
    assert_eq!(group.slot(), 0);
    assert_eq!(group.progress(), Progress::Pending);
    assert_eq!(group.members_up_to(CAP), 1);
    assert_eq!(group.members_up_to(1), 1);
    assert!(group.admits(Sharing::Coalesce, CAP));
    assert!(group.admits(Sharing::Batch, CAP));
    assert!(!group.admits(Sharing::Coalesce, 1), "full at a cap of one");
    let unshared = Group::new(Sharing::Unshared, 5);
    assert!(!unshared.admits(Sharing::Coalesce, CAP) && !unshared.admits(Sharing::Batch, CAP));
    let coalesce = Group::new(Sharing::Coalesce, 5);
    assert!(coalesce.admits(Sharing::Coalesce, CAP) && !coalesce.admits(Sharing::Batch, CAP));
}

#[test]
fn value_moves_match_the_atomic_ones() {
    let group = Group::new(Sharing::Any, 2);
    assert_eq!(group.with_member().member_count(), 2);
    assert_eq!(group.weighed(3).weight(), 5);
    assert_eq!(
        group.weighed(u16::MAX).weight(),
        u16::MAX,
        "saturates at the value level"
    );
    assert_eq!(group.narrowed(Sharing::Coalesce).open(), Sharing::Batch);
    assert_eq!(group.closed().open(), Sharing::Unshared);
    let started = group.started(7);
    assert_eq!(started.slot(), 7);
    assert_eq!(started.progress(), Progress::Underway);
    assert_eq!(
        started.open(),
        Sharing::Coalesce,
        "batching ended, riding did not"
    );
    assert!(!started.admits(Sharing::Batch, CAP));
    assert!(started.admits(Sharing::Coalesce, CAP));
    assert_eq!(started.finished().progress(), Progress::Done);
    assert_eq!(group.finished().progress(), Progress::Abandoned);
    assert!(
        !group.finished().admits(Sharing::Coalesce, CAP),
        "nothing joins what is over"
    );
    assert!(
        catch_unwind(|| group.started(0)).is_err(),
        "slot zero means none"
    );
    assert!(catch_unwind(|| started.started(8)).is_err(), "departs once");
}

#[test]
fn bits_round_group_every_group() {
    let mut seen = HashSet::new();
    let mut count = 0;
    for group in groups() {
        let bits = group.to_bits();
        assert_eq!(Group::from_bits(bits), Some(group));
        assert_eq!(unsafe { Group::from_bits_unchecked(bits) }, group);
        assert!(seen.insert(bits), "two groups share a word");
        count += 1;
    }
    // 4 opens x 2 pending-or-abandoned x 2 unslotted samples, plus departed: slotted samples
    // x 2 progresses x the 2 opens that do not batch.
    assert_eq!(count, 4 * 2 * 2 + 3 * 2 * 2);
}

#[test]
fn fields_sit_where_the_docs_say() {
    let group = Group::new(Sharing::Any, 2);
    let bits = group.to_bits();
    assert_eq!(group.with_member().to_bits(), bits + members_field(1));
    assert_eq!(group.weighed(3).to_bits(), bits + weight_field(3));
    assert_eq!(
        group.narrowed(Sharing::Coalesce).to_bits(),
        bits & !open_field(Sharing::Coalesce)
    );
    assert_eq!(
        group.finished().to_bits(),
        bits | progress_field(Progress::Abandoned)
    );
    assert_eq!(
        group.started(7).to_bits(),
        (bits & !open_field(Sharing::Batch)) | progress_field(Progress::Underway) | slot_field(7)
    );
    let [open, progress, _, _, _, _, s0, s1] = group.started(0x1234).to_bits().to_ne_bytes();
    assert_eq!(open, Sharing::Coalesce.discriminant());
    assert_eq!(progress, Progress::Underway.discriminant());
    assert_eq!(u16::from_ne_bytes([s0, s1]), 0x1234);
}

#[test]
fn from_bits_rejects_junk() {
    let word = |bytes: [u8; 8]| u64::from_ne_bytes(bytes);
    assert_eq!(
        Group::from_bits(word([0b100, 0, 1, 0, 0, 0, 0, 0])),
        None,
        "open out of range"
    );
    assert_eq!(
        Group::from_bits(word([0, 0b100, 1, 0, 0, 0, 0, 0])),
        None,
        "progress out of range"
    );
    assert_eq!(
        Group::try_new(Sharing::Unshared, Progress::Underway, 1, 0, 0),
        None,
        "departed without a slot"
    );
    assert_eq!(
        Group::try_new(Sharing::Unshared, Progress::Pending, 1, 0, 7),
        None,
        "a slot without departing"
    );
    assert_eq!(
        Group::try_new(Sharing::Batch, Progress::Underway, 1, 0, 7),
        None,
        "open to batching while under way"
    );
    assert!(Group::try_new(Sharing::Coalesce, Progress::Underway, 1, 0, 7).is_some());
    assert_eq!(
        Group::from_bits(0),
        Group::try_new(Sharing::Unshared, Progress::Pending, 0, 0, 0)
    );
}

#[test]
fn join_hands_out_tickets_and_the_filler_closes() {
    let group = AtomicGroup::new(Group::new(Sharing::Any, 2));
    assert_eq!(group.join(Sharing::Coalesce, 3, 1, u16::MAX), Ok(1));
    assert_eq!(group.open(), Sharing::Any, "room for one more");
    assert_eq!(group.join(Sharing::Batch, 3, 4, u16::MAX), Ok(2));
    assert_eq!(group.open(), Sharing::Unshared, "the filler closed it");
    let full = group
        .join(Sharing::Coalesce, 3, 1, u16::MAX)
        .expect_err("closed");
    assert_eq!(
        full.member_count(),
        3,
        "turned away at the load, no ticket taken"
    );
    assert_eq!(full.members_up_to(3), 3);
    assert_eq!(full.weight(), 7);
}

#[test]
fn join_checks_the_kind() {
    let group = AtomicGroup::new(Group::new(Sharing::Coalesce, 0));
    assert!(group.join(Sharing::Batch, CAP, 0, u16::MAX).is_err());
    assert_eq!(group.join(Sharing::Coalesce, CAP, 0, u16::MAX), Ok(1));
    group.narrow(Sharing::Coalesce);
    assert!(
        group.join(Sharing::Coalesce, CAP, 0, u16::MAX).is_err(),
        "the window closed"
    );
    assert_eq!(
        group.load().member_count(),
        2,
        "no void tickets at the load"
    );
}

#[test]
fn a_void_ticket_costs_nothing_but_closes_a_full_group() {
    // A joiner that loaded before the group filled, and added after.
    let group =
        AtomicGroup::new(Group::try_new(Sharing::Any, Progress::Pending, CAP, 0, 0).unwrap());
    let seen = Group::new(Sharing::Any, 0);
    assert!(
        seen.admits(Sharing::Coalesce, CAP),
        "what the late joiner saw"
    );
    let prior = Group::from_bits(group.0.fetch_add(members_field(1), Ordering::AcqRel)).unwrap();
    assert!(!prior.admits(Sharing::Coalesce, CAP), "the ticket is void");
    assert_eq!(group.load().member_count(), CAP + 1, "and never undone");
    assert_eq!(
        group.load().members_up_to(CAP),
        CAP,
        "but counts for nothing"
    );
    // Through the API the same late joiner closes the group.
    let group =
        AtomicGroup::new(Group::try_new(Sharing::Any, Progress::Pending, CAP, 0, 0).unwrap());
    assert!(group.join(Sharing::Coalesce, CAP, 1, u16::MAX).is_err());
    assert_eq!(group.load().weight(), 0, "no weight for a void ticket");
}

#[test]
fn dispatch_ends_batching_not_riding() {
    let group = AtomicGroup::new(Group::new(Sharing::Any, 2));
    assert_eq!(group.join(Sharing::Batch, CAP, 3, u16::MAX), Ok(1));
    let before = group.start(7);
    assert_eq!(before.members_up_to(CAP), 2);
    assert_eq!(before.progress(), Progress::Pending);
    let now = group.load();
    assert_eq!(now.progress(), Progress::Underway);
    assert_eq!(now.slot(), 7);
    assert_eq!(now.open(), Sharing::Coalesce);
    assert!(group.join(Sharing::Batch, CAP, 1, u16::MAX).is_err());
    assert_eq!(group.join(Sharing::Coalesce, CAP, 1, u16::MAX), Ok(2));
    assert_eq!(group.finish().weight(), 6);
    assert_eq!(group.progress(), Progress::Done);
    assert!(
        group.join(Sharing::Coalesce, CAP, 1, u16::MAX).is_err(),
        "nothing joins what is over"
    );
}

#[test]
fn finish_is_done_or_abandoned() {
    let never_left = AtomicGroup::new(Group::new(Sharing::Unshared, 0));
    assert_eq!(never_left.finish().progress(), Progress::Pending);
    assert_eq!(never_left.progress(), Progress::Abandoned);
    let left = AtomicGroup::new(Group::new(Sharing::Unshared, 0).started(3));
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
    for _ in 0..if cfg!(miri) { 2 } else { 20 } {
        let group = Arc::new(AtomicGroup::new(Group::new(Sharing::Any, 1)));
        let members: Vec<u16> = (0..16)
            .map(|i| {
                let group = Arc::clone(&group);
                let kind = if i % 2 == 0 {
                    Sharing::Coalesce
                } else {
                    Sharing::Batch
                };
                thread::spawn(move || group.join(kind, 8, 1, u16::MAX).ok())
            })
            .collect::<Vec<_>>()
            .into_iter()
            .filter_map(|thread| thread.join().unwrap())
            .collect();
        let distinct: HashSet<u16> = members.iter().copied().collect();
        assert_eq!(
            distinct.len(),
            7,
            "seven joiners plus the leader is the cap"
        );
        assert_eq!(distinct, (1..8).collect());
        let end = group.load();
        assert_eq!(end.open(), Sharing::Unshared, "the filler closed it");
        assert_eq!(end.members_up_to(8), 8);
        assert_eq!(end.weight(), 8, "one per member, none for a void ticket");
        assert!(end.member_count() >= 8);
    }
}

#[test]
fn a_reset_starts_the_word_over_whatever_it_held() {
    let group = AtomicGroup::new(Group::new(Sharing::Any, 9).started(2));
    group.reset(Group::new(Sharing::Unshared, 0));
    assert_eq!(group.load(), Group::new(Sharing::Unshared, 0));
}

#[test]
fn debug_shows_the_group_not_the_word() {
    let group = AtomicGroup::new(Group::new(Sharing::Any, 1));
    assert_eq!(
        format!("{group:?}"),
        format!("{:?}", Group::new(Sharing::Any, 1))
    );
}
