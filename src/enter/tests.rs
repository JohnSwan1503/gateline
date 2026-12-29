use core::fmt;
use std::{
    cell::Cell,
    pin::pin,
    task::{
        Context,
        Poll,
        Waker,
    },
    time::Instant,
};

use super::*;
use crate::{
    Policy,
    Scheduler,
    Submission,
    policy::LeaderLost,
    pool::{
        Error,
        Pool,
    },
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
        Sharing,
    },
    scheduler::Dispatch,
};

fn tick<Req, Res>(scheduler: &mut Scheduler<Req, Res>) {
    scheduler.tick(Instant::now, &mut |_| {
        unreachable!("callers run their own work")
    });
}

fn poll<'a>(enter: &mut Enter<'a, u64, u64>) -> Poll<Entered<'a, u64, u64>> {
    enter.poll(&mut Context::from_waker(Waker::noop()))
}

fn lead<'a>(enter: &mut Enter<'a, u64, u64>) -> Leader<'a, u64, u64> {
    match poll(enter) {
        Poll::Ready(Entered::Leader(leader)) => leader,
        _ => panic!("leads"),
    }
}

fn read() -> Submission<u64> {
    Submission::new(Profile::read(), 7).with_key(7)
}

/// A noop context, for futures polled by hand between ticks.
fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

/// A leader and an entered request are a pointer and a word each, and what a poll found
/// is two scalars, so that a caller with room enters, leads and finishes in registers;
/// see [`RawLeader`]. A field added to any of them puts it back in memory, in pieces
/// that are then read whole, and costs every such caller a few nanoseconds.
#[test]
fn a_leader_and_an_entry_are_two_words_each() {
    use core::mem::size_of;
    let two_words = 2 * size_of::<usize>();
    assert_eq!(size_of::<Leader<'static, u64, u64>>(), two_words);
    assert_eq!(size_of::<Enter<'static, u64, u64>>(), two_words);
    assert_eq!(size_of::<Polled>(), two_words);
    assert_eq!(size_of::<RawLeader>(), size_of::<u64>());
}

#[test]
fn a_leaders_word_keeps_what_ends_its_group() {
    let widest = u16::MAX;
    for exclusive in [false, true] {
        for bypass in [false, true] {
            for (group, slot, leader, last) in [
                (0, 1, 1, 1),
                (1, 2, 3, 9),
                (widest, 1, 2, 2),
                (1, widest, widest, 1),
                (widest, widest, widest, widest),
            ] {
                let dispatch = Dispatch {
                    group,
                    slot,
                    leader,
                    last,
                    exclusive,
                    bypass,
                };
                let held = RawLeader::leading(&dispatch);
                assert_eq!(
                    (held.slot(), held.group(), held.leader()),
                    (slot, group, leader)
                );
                // Who joined last is not kept: the leader reads it where it lies.
                assert_eq!(
                    held.dispatch(),
                    Dispatch {
                        last: leader,
                        ..dispatch
                    }
                );
            }
        }
    }
}

/// A group led a second time: its new leader is neither the first member nor the last,
/// and reads both where the scheduler wrote them, the first for the cell its response
/// goes in and the two for the walk of its members.
#[test]
fn a_leader_of_a_group_led_before_finds_its_first_member_and_its_last() {
    // A read, which the default policy leads again when its leader goes.
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let mut entries: Vec<_> = (0..3).map(|_| pool.enter(read())).collect();
    tick(&mut scheduler);
    let first = lead(&mut entries[0]);
    let members: Vec<u16> = first.members().map(|member| member.index()).collect();
    assert_eq!(members.len(), 3);
    assert_eq!(
        (first.index(), first.head(), first.last()),
        (members[0], members[0], members[2])
    );
    // The first leader goes, and the second member leads what it left.
    drop(first);
    tick(&mut scheduler);
    let second = lead(&mut entries[1]);
    assert_eq!(second.index(), members[1]);
    assert_eq!((second.head(), second.last()), (members[0], members[2]));
    let again: Vec<u16> = second.members().map(|member| member.index()).collect();
    assert_eq!(again, members);
    // Its response goes in the first member's cell, where every member reads it.
    second.respond(11).unwrap();
    second.finish();
    tick(&mut scheduler);
    let Poll::Ready(Entered::Done(response)) = poll(&mut entries[2]) else {
        panic!("responded to")
    };
    assert_eq!(*response, 11);
}

#[test]
fn shared_work_runs_once_for_callers_that_ask_together() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let runs = &Cell::new(0);
    let asked = Submission::new(Profile::read(), 0).with_key(7);
    let work = |slot| async move {
        assert_eq!(slot, 1, "told the slot it holds");
        runs.set(runs.get() + 1);
        42
    };
    // Both are in line before either is polled.
    let mut first = pin!(pool.share(asked, work));
    let mut second = pin!(pool.share(asked, work));
    tick(&mut scheduler);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
    assert_eq!(runs.get(), 1, "run by the first, read by the second");
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

#[test]
fn shared_work_with_no_key_runs_for_each_caller() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
    let runs = Cell::new(0);
    let work = |_| async {
        runs.set(runs.get() + 1);
        runs.get()
    };
    let asked = Submission::new(Profile::read(), 0);
    let mut first = pin!(pool.share(asked, work));
    let mut second = pin!(pool.share(asked, work));
    tick(&mut scheduler);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(1)));
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(2)));
}

#[test]
fn a_read_shared_whose_runner_goes_away_is_run_by_the_next_caller() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let asked = Submission::new(Profile::read(), 0).with_key(7);
    // The first caller's work never ends.
    let mut first = Box::pin(pool.share(asked, |_| std::future::pending::<u64>()));
    let mut second = pin!(pool.share(asked, |_| async { 9 }));
    tick(&mut scheduler);
    assert!(first.as_mut().poll(&mut cx()).is_pending(), "running");
    assert!(
        second.as_mut().poll(&mut cx()).is_pending(),
        "waiting on it"
    );
    drop(first);
    tick(&mut scheduler);
    // Led again, on the slot the work holds: the second caller runs its own.
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(9)));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

#[test]
fn a_write_shared_whose_runner_goes_away_is_asked_for_again() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    // A write that vouches it may be shared: by default one that is lost is not led
    // again, since it may have applied.
    let write = Profile::new(
        Access::Write,
        Hold::Brief,
        Sharing::Coalesce,
        Priority::Interactive,
    );
    let asked = Submission::new(write, 0).with_key(7);
    let mut first = Box::pin(pool.share(asked, |_| std::future::pending::<u64>()));
    let mut second = pin!(pool.share(asked, |_| async { 9 }));
    tick(&mut scheduler);
    assert!(first.as_mut().poll(&mut cx()).is_pending());
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    drop(first);
    tick(&mut scheduler);
    // No response, so it asks again, and waits its turn as anyone does.
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(9)));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

#[test]
fn shared_work_says_why_the_pool_gave_no_response() {
    // One slot, and at most one request.
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 1, Policy::for_slots(1));
    let work = |_| async { 1 };
    let asked = Submission::new(Profile::read(), 0).with_key(7);
    let mut first = pin!(pool.share(asked, work));
    let mut full = pin!(pool.share(asked, work));
    assert_eq!(full.as_mut().poll(&mut cx()), Poll::Ready(Err(Error::Full)));
    tick(&mut scheduler);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(1)));
    tick(&mut scheduler);

    // Best-effort work does not wait for a busy pool.
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let Poll::Ready(Ok(held)) = pool.acquire(Profile::write()).poll(&mut cx()) else {
        panic!("the pool is empty")
    };
    let prefetch = Profile::read().with_priority(Priority::BestEffort);
    let mut rejected = pin!(pool.share(Submission::new(prefetch, 0).with_key(7), work));
    tick(&mut scheduler);
    assert_eq!(
        rejected.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    );
    drop(held);
}

#[test]
fn an_entry_the_pool_has_no_room_for_says_so_at_its_first_poll_and_holds_nothing() {
    // One slot, and at most one request.
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 1, Policy::for_slots(1));
    let mut first = pool.enter(Submission::new(Profile::write(), 1));
    assert!(!first.is_full());
    let mut full = pool.enter(Submission::new(Profile::write(), 2));
    assert!(full.is_full());
    assert!(matches!(poll(&mut full), Poll::Ready(Entered::Full)));
    assert!(!full.is_full(), "said once");
    drop(full);
    // One dropped before it is polled gives nothing up, and is in nobody's way.
    let unpolled = pool.enter(Submission::new(Profile::write(), 3));
    assert!(unpolled.is_full());
    drop(unpolled);
    tick(&mut scheduler);
    let Poll::Ready(Entered::Leader(leader)) = poll(&mut first) else {
        panic!("the one request the pool has room for leads")
    };
    leader.finish();
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    // And there is room again.
    assert!(!pool.enter(Submission::new(Profile::write(), 4)).is_full());
}

#[test]
#[should_panic(expected = "polled after it resolved")]
fn an_entry_that_said_the_pool_was_full_is_not_polled_again() {
    let (pool, _scheduler) = Pool::<u64, u64>::new(1, 1, Policy::for_slots(1));
    let _first = pool.enter(Submission::new(Profile::write(), 1));
    let mut full = pool.enter(Submission::new(Profile::write(), 2));
    assert!(poll(&mut full).is_ready());
    let _ = poll(&mut full);
}

#[test]
fn the_first_caller_leads_and_the_rest_read_its_response() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let mut a = pool.enter(read());
    let mut b = pool.enter(read());
    tick(&mut scheduler);
    assert!(poll(&mut b).is_pending(), "a follower waits for its leader");
    let leader = lead(&mut a);
    assert_eq!(leader.members().count(), 2);
    assert_eq!(leader.payload(), Some(&7), "lent, not taken");
    assert_eq!(leader.respond(8), Ok(()));
    leader.finish();
    tick(&mut scheduler);
    let Poll::Ready(Entered::Done(response)) = poll(&mut b) else {
        panic!("the follower reads the leader's response")
    };
    assert_eq!(*response, 8);
    drop(response);
    assert_eq!(pool.status().busy(), 0, "the slot is back");
}

#[test]
fn a_read_whose_leader_goes_away_is_led_by_the_next_caller() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let mut a = pool.enter(read());
    let mut b = pool.enter(read());
    let mut c = pool.enter(read());
    tick(&mut scheduler);
    let first = lead(&mut a);
    let slot = first.slot();
    drop(first);
    drop(a);
    tick(&mut scheduler);
    let second = lead(&mut b);
    assert_eq!(second.slot(), slot, "the group keeps its slot");
    assert_eq!(pool.status().busy(), 1, "and holds it throughout");
    assert_eq!(second.payload(), Some(&7));
    assert_eq!(second.respond(9), Ok(()));
    second.finish();
    tick(&mut scheduler);
    let Poll::Ready(Entered::Done(response)) = poll(&mut c) else {
        panic!("the last follower reads the second leader's response")
    };
    assert_eq!(*response, 9);
    drop(response);
    drop((b, c));
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn a_member_that_gives_up_as_it_is_made_leader_passes_the_group_on() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let mut a = pool.enter(read());
    let b = pool.enter(read());
    let mut c = pool.enter(read());
    tick(&mut scheduler);
    drop(lead(&mut a));
    tick(&mut scheduler);
    // `b` was granted the group, and goes away without ever polling.
    drop(b);
    tick(&mut scheduler);
    let third = lead(&mut c);
    assert_eq!(third.respond(3), Ok(()));
    third.finish();
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn a_lost_group_with_nobody_left_gives_its_slot_back() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let mut a = pool.enter(read());
    let b = pool.enter(read());
    tick(&mut scheduler);
    drop(b);
    drop(lead(&mut a));
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0, "abandoned, and the slot is back");
    let mut next = pool.enter(read());
    tick(&mut scheduler);
    lead(&mut next).finish();
}

#[test]
fn a_write_whose_leader_goes_away_reads_no_response_unless_the_policy_retries_it() {
    let write = || Submission::new(Profile::write_batched(), 1).with_key(5);
    for (on_leader_lost, retries) in [
        (Policy::for_slots(1).on_leader_lost, false),
        ((|_| LeaderLost::Retry) as fn(Profile) -> LeaderLost, true),
    ] {
        let mut policy = Policy::for_slots(1);
        policy.on_leader_lost = on_leader_lost;
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, policy);
        let mut a = pool.enter(write());
        let mut b = pool.enter(write());
        tick(&mut scheduler);
        drop(lead(&mut a));
        tick(&mut scheduler);
        match poll(&mut b) {
            Poll::Ready(Entered::Leader(second)) => {
                assert!(retries, "the default ends a lost write");
                second.finish();
            }
            Poll::Ready(Entered::NoResponse) => assert!(!retries, "asked to retry"),
            _ => panic!("resolved one way or the other"),
        }
        tick(&mut scheduler);
        assert_eq!(pool.status().busy(), 0);
    }
}

#[test]
fn a_leader_is_lent_each_members_payload_and_responds_to_each() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let write = |payload| Submission::new(Profile::write_batched(), payload).with_key(5);
    let mut a = pool.enter(write(10));
    let mut b = pool.enter(write(20));
    let mut c = pool.enter(write(30));
    tick(&mut scheduler);
    let leader = lead(&mut a);
    assert_eq!(leader.payload(), Some(&10), "its own");
    let members: Vec<_> = leader.members().collect();
    assert_eq!(members.len(), 3);
    assert_eq!(members[0].index(), leader.index(), "the leader is a member");
    // The references last as long as the leader is borrowed, not the member handles.
    let asked: Vec<&u64> = leader
        .members()
        .filter_map(|member| member.payload())
        .collect();
    assert_eq!(asked, [&10, &20, &30]);
    for member in &members {
        let payload = *member.payload().expect("lent again: still there");
        assert_eq!(member.respond(payload + 1), Ok(()));
    }
    assert_eq!(members[1].respond(0), Err(0), "one response each");
    leader.finish();
    tick(&mut scheduler);
    for (enter, responded) in [(&mut b, 21), (&mut c, 31)] {
        let Poll::Ready(Entered::Done(response)) = poll(enter) else {
            panic!("each member reads its own response")
        };
        assert_eq!(*response, responded);
    }
    drop((a, b, c));
    assert_eq!(pool.status(), crate::PoolStatus::new(1));
}

#[test]
fn a_payload_lent_to_a_leader_is_not_taken_from_under_it() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let mut a = pool.enter(read());
    let mut b = pool.enter(read());
    tick(&mut scheduler);
    let first = lead(&mut a);
    let follower = first.members().nth(1).expect("the follower is a member");
    // Anyone with the pool may ask for a payload by index. Taken before it is lent, it is
    // gone, and there is nothing to lend.
    assert_eq!(pool.payload(follower.index()), Some(7));
    assert_eq!(follower.payload(), None);
    // Lent first, it stays: the take finds nothing, and the reference is still good.
    let lent = first.payload().expect("its own");
    assert_eq!(pool.payload(first.index()), None, "lent: not to be taken");
    assert_eq!(*lent, 7);
    // And it is still there for whoever leads the group next.
    let index = first.index();
    drop(first);
    drop(a);
    tick(&mut scheduler);
    let second = lead(&mut b);
    let gone = second
        .members()
        .next()
        .expect("the first leader is a member");
    assert_eq!(gone.index(), index);
    assert_eq!(gone.payload(), Some(&7), "lent again, by the leader after");
    assert_eq!(second.payload(), None, "its own was taken");
    second.finish();
    tick(&mut scheduler);
    drop(b);
    assert_eq!(pool.status(), crate::PoolStatus::new(1));
}

/// A runner's `complete`, made up for a group a caller leads: safe code, and a bug. If the
/// scheduler acted on it, it would finish the group's members under their leader, and free
/// the one whose caller has gone, payload and all, with the payload lent. It does not: the
/// group is retired on its leader's word alone.
#[test]
fn a_runners_complete_of_a_group_a_caller_leads_is_not_acted_on() {
    use std::sync::Arc;

    use crate::scheduler::Dispatch;

    let (pool, mut scheduler) = Pool::<Arc<u64>, u64>::new(2, 8, Policy::for_slots(2));
    let payload = Arc::new(7);
    let read = || Submission::new(Profile::read(), Arc::clone(&payload)).with_key(7);
    let mut a = pool.enter(read());
    let b = pool.enter(read());
    scheduler.tick(Instant::now, &mut |_| unreachable!());
    let Poll::Ready(Entered::Leader(leader)) = a.poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("leads")
    };
    let follower = leader.members().nth(1).expect("the follower is a member");
    let lent = follower.payload().expect("lent");
    // The follower's caller goes: nobody reads its request now, and its finish would free it.
    drop(b);
    // A slot held and never given back, for the made-up complete to give back, so that the
    // counts come out even and only the completion itself is wrong.
    let Poll::Ready(Ok(permit)) = pool
        .acquire(Profile::write())
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("a second slot")
    };
    let other = permit.slot();
    core::mem::forget(permit);
    pool.complete(&Dispatch {
        group: pool
            .shared()
            .requests
            .get(leader.index())
            .word()
            .load()
            .group(),
        slot: other,
        leader: leader.index(),
        last: follower.index(),
        exclusive: false,
        bypass: false,
    });
    scheduler.tick(Instant::now, &mut |_| unreachable!());
    assert!(
        pool.shared().requests.is_claimed(follower.index()),
        "the member is not finished under its leader"
    );
    assert_eq!(Arc::strong_count(&payload), 3, "and no payload is dropped");
    assert_eq!(**lent, 7, "so what was lent is still there to read");
    // The leader's own word retires it.
    assert_eq!(leader.respond(8), Ok(()));
    let index = follower.index();
    leader.finish();
    scheduler.tick(Instant::now, &mut |_| unreachable!());
    assert!(!pool.shared().requests.is_claimed(index));
    drop(a);
    assert_eq!(Arc::strong_count(&payload), 1, "each payload dropped once");
    assert_eq!(pool.status(), crate::PoolStatus::new(2));
}

#[test]
fn a_submitted_request_shares_a_group_a_caller_leads_and_is_never_asked_to_lead() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let cx = &mut Context::from_waker(Waker::noop());
    let mut a = pool.enter(read());
    let mut submitted = pool.submit(read());
    tick(&mut scheduler);
    let leader = lead(&mut a);
    assert_eq!(leader.members().count(), 2);
    assert_eq!(leader.respond(8), Ok(()));
    leader.finish();
    tick(&mut scheduler);
    let Poll::Ready(crate::Outcome::Done(response)) = submitted.poll(cx) else {
        panic!("a ticket reads the leader's response")
    };
    assert_eq!(*response, 8);
    drop((response, submitted, a));

    // A lost group is offered to members whose callers run their own work, and to no
    // other: with only a submitted member left, it ends, and the member reads no response.
    let mut a = pool.enter(read());
    let mut submitted = pool.submit(read());
    tick(&mut scheduler);
    drop(lead(&mut a));
    drop(a);
    tick(&mut scheduler);
    assert!(matches!(
        submitted.poll(cx),
        Poll::Ready(crate::Outcome::NoResponse)
    ));
    drop(submitted);
    assert_eq!(pool.status(), crate::PoolStatus::new(1));
}

#[test]
fn an_entered_request_shares_a_group_a_runner_runs() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let cx = &mut Context::from_waker(Waker::noop());
    let mut submitted = pool.submit(read());
    let mut entered = pool.enter(read());
    let mut dispatches = Vec::new();
    scheduler.tick(Instant::now, &mut |dispatch| dispatches.push(dispatch));
    assert_eq!(dispatches.len(), 1, "led by a submission: a runner's");
    assert!(poll(&mut entered).is_pending(), "a member, and not leading");
    let members: Vec<u16> = pool.members(&dispatches[0]).collect();
    assert_eq!(members.len(), 2);
    assert_eq!(pool.payload(members[1]), Some(7), "the runner takes it");
    assert_eq!(pool.respond(dispatches[0].leader, 8), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler);
    let Poll::Ready(Entered::Done(response)) = poll(&mut entered) else {
        panic!("it reads the runner's response")
    };
    assert_eq!(*response, 8);
    assert!(matches!(
        submitted.poll(cx),
        Poll::Ready(crate::Outcome::Done(_))
    ));
    drop((response, submitted, entered));
    assert_eq!(pool.status(), crate::PoolStatus::new(1));
}

#[test]
fn a_batch_led_again_keeps_the_responses_and_the_payloads_it_had() {
    let mut policy = Policy::for_slots(1);
    policy.on_leader_lost = |_| LeaderLost::Retry;
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, policy);
    let write = |payload| Submission::new(Profile::write_batched(), payload).with_key(5);
    let mut a = pool.enter(write(10));
    let mut b = pool.enter(write(20));
    let mut c = pool.enter(write(30));
    tick(&mut scheduler);
    // The first leader does one member's work, and goes.
    let first = lead(&mut a);
    let done = first.members().nth(2).expect("the third member");
    assert_eq!(done.payload(), Some(&30));
    assert_eq!(done.respond(31), Ok(()));
    drop(first);
    drop(a);
    tick(&mut scheduler);
    // The second finds that response put, and every payload still lent.
    let second = lead(&mut b);
    assert_eq!(second.members().count(), 3, "the one that went is a member");
    let mut put = Vec::new();
    for member in second.members() {
        let payload = *member.payload().expect("still in its cell");
        put.push(member.respond(payload + 1).is_ok());
    }
    assert_eq!(put, [true, true, false], "the third had a response already");
    second.finish();
    tick(&mut scheduler);
    let Poll::Ready(Entered::Done(response)) = poll(&mut c) else {
        panic!("the first leader responded to it")
    };
    assert_eq!(*response, 31);
    drop((response, b, c));
    assert_eq!(pool.status(), crate::PoolStatus::new(1));
}

#[test]
fn work_that_fails_is_told_only_to_the_caller_that_ran_it() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let asked = Submission::new(Profile::read(), 0).with_key(7);
    let runs = &Cell::new(0);
    let mut first = pin!(pool.try_share(asked, |_| async move {
        runs.set(runs.get() + 1);
        Err::<u64, _>("the connection dropped")
    }));
    let mut second = pin!(pool.try_share(asked, |slot| async move {
        runs.set(runs.get() + 1);
        Ok::<_, &str>(u64::from(slot) + 41)
    }));
    tick(&mut scheduler);
    assert_eq!(
        first.as_mut().poll(&mut cx()),
        Poll::Ready(Err(WorkError::Work("the connection dropped")))
    );
    tick(&mut scheduler);
    // No response to read, and nobody else's failure to be handed: it asks again.
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
    assert_eq!(runs.get(), 2, "each ran its own");
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

#[test]
fn work_that_may_fail_and_does_not_is_shared_as_any_is() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    let asked = Submission::new(Profile::read(), 0).with_key(7);
    let runs = &Cell::new(0);
    let work = |_| async move {
        runs.set(runs.get() + 1);
        Ok::<u64, ()>(42)
    };
    let mut first = pin!(pool.try_share(asked, work));
    let mut second = pin!(pool.try_share(asked, work));
    tick(&mut scheduler);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
    assert_eq!(runs.get(), 1, "run by the first, read by the second");

    // And the pool's own reasons come through as they are.
    let (pool, _scheduler) = Pool::<u64, u64>::new(1, 1, Policy::for_slots(1));
    let _held = pool.try_share(asked, work);
    let mut full = pin!(pool.try_share(asked, work));
    assert_eq!(
        full.as_mut().poll(&mut cx()),
        Poll::Ready(Err(WorkError::Full))
    );
}

#[test]
fn a_work_error_is_the_pools_reason_or_the_works_own() {
    #[derive(Debug, PartialEq)]
    struct Refused;
    impl fmt::Display for Refused {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("refused")
        }
    }
    impl core::error::Error for Refused {}

    assert_eq!(WorkError::<Refused>::from(Error::Full), WorkError::Full);
    assert_eq!(
        WorkError::<Refused>::from(Error::Rejected),
        WorkError::Rejected
    );
    assert_eq!(WorkError::Work(Refused).into_work(), Ok(Refused));
    assert_eq!(
        WorkError::<Refused>::Rejected.into_work(),
        Err(Error::Rejected)
    );
    assert_eq!(
        WorkError::Work(2).map_work(|n: u8| n * 2),
        WorkError::Work(4)
    );
    assert_eq!(
        WorkError::<u8>::Full.map_work(|n| n * 2),
        WorkError::<u8>::Full
    );
    // Said as the pool says it, or as the work does; and only the work's is a source.
    assert_eq!(
        WorkError::<Refused>::Full.to_string(),
        Error::Full.to_string()
    );
    assert_eq!(
        WorkError::<Refused>::Rejected.to_string(),
        Error::Rejected.to_string()
    );
    assert_eq!(WorkError::Work(Refused).to_string(), "refused");
    let source =
        |error: &WorkError<Refused>| core::error::Error::source(error).map(ToString::to_string);
    assert_eq!(source(&WorkError::Work(Refused)), Some("refused".into()));
    assert_eq!(source(&WorkError::Full), None);
}

/// A response that is nobody's to copy.
#[derive(Debug, PartialEq)]
struct Row(u64);

fn lookup(id: u64) -> Submission<u64> {
    Submission::new(Profile::read_batched(), id).with_key(5)
}

#[test]
fn a_batch_runs_once_and_hands_each_caller_its_own_response_by_value() {
    let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
    let runs = &Cell::new(0);
    let work = async move |slot: u16, batch: &Batch<'_, u64, Row>| {
        assert_eq!((slot, batch.slot()), (1, 1), "told the slot it holds");
        runs.set(runs.get() + 1);
        assert_eq!(batch.payloads().copied().collect::<Vec<_>>(), [10, 20, 30]);
        assert_eq!(batch.members().count(), 3);
        assert_eq!(format!("{batch:?}"), "Batch { slot: 1, members: 3 }");
        batch.respond_each(|id| Row(id + 1));
    };
    // All three are in line before any is polled.
    let mut a = pin!(pool.batch(lookup(10), work));
    let mut b = pin!(pool.batch(lookup(20), work));
    let mut c = pin!(pool.batch(lookup(30), work));
    tick(&mut scheduler);
    assert_eq!(a.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(11))));
    tick(&mut scheduler);
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(21))));
    assert_eq!(c.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(31))));
    assert_eq!(runs.get(), 1, "one run for the three");
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(
        (1..=8).all(|index| !pool.shared().requests.is_claimed(index)),
        "every request given back"
    );
}

#[test]
fn a_batch_asked_for_with_a_profile_that_would_coalesce_batches_only() {
    let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
    // A keyed idempotent write: it would follow an identical one in flight, and read its
    // response, which here is nobody's to share.
    let either = Profile::new(
        Access::Write,
        Hold::Brief,
        Sharing::Any,
        Priority::Interactive,
    );
    let work = async |_, batch: &Batch<'_, u64, Row>| batch.respond_each(|id| Row(*id));
    let asked = Submission::new(either, 10).with_key(5);
    // The same question twice: two members, and a response each.
    let mut a = pin!(pool.batch(asked, work));
    let mut b = pin!(pool.batch(asked, work));
    tick(&mut scheduler);
    assert_eq!(a.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(10))));
    tick(&mut scheduler);
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(10))));
}

#[test]
fn a_member_the_work_put_nothing_for_asks_again_and_is_in_the_next_batch() {
    let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
    // Work that responds to its own caller and nobody else.
    let selfish = async |_, batch: &Batch<'_, u64, Row>| {
        let own = batch.members().next().expect("the first to join leads");
        let _ = own.respond(Row(*own.payload().expect("its own")));
    };
    let mut a = pin!(pool.batch(lookup(10), selfish));
    let mut b = pin!(pool.batch(lookup(20), selfish));
    tick(&mut scheduler);
    assert_eq!(a.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(10))));
    tick(&mut scheduler);
    assert!(b.as_mut().poll(&mut cx()).is_pending(), "asked again");
    tick(&mut scheduler);
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

#[test]
fn a_batch_whose_work_fails_tells_its_runner_and_keeps_what_was_put() {
    let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
    // The query came back short: one row, and then an error.
    let short = async |_, batch: &Batch<'_, u64, Row>| {
        let second = batch.members().nth(1).expect("two joined");
        let _ = second.respond(Row(*second.payload().expect("lent")));
        Err("the query was cut off")
    };
    let whole = async |_, batch: &Batch<'_, u64, Row>| {
        batch.respond_each(|id| Row(*id));
        Ok::<(), &str>(())
    };
    let mut a = pin!(pool.try_batch(lookup(10), short));
    let mut b = pin!(pool.try_batch(lookup(20), whole));
    let mut c = pin!(pool.try_batch(lookup(30), whole));
    tick(&mut scheduler);
    assert_eq!(
        a.as_mut().poll(&mut cx()),
        Poll::Ready(Err(WorkError::Work("the query was cut off")))
    );
    tick(&mut scheduler);
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
    // Nothing was put for the third: it asks again, and runs the next batch itself.
    assert!(c.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(c.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(30))));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

#[test]
fn work_that_puts_nothing_for_its_own_caller_panics_once_the_batch_is_finished() {
    let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
    let forgetful = async |_, batch: &Batch<'_, u64, Row>| {
        let second = batch.members().nth(1).expect("two joined");
        let _ = second.respond(Row(*second.payload().expect("lent")));
    };
    let mut a = Box::pin(pool.batch(lookup(10), forgetful));
    let mut b = pin!(pool.batch(lookup(20), forgetful));
    tick(&mut scheduler);
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = a.as_mut().poll(&mut cx());
    }));
    assert!(
        panicked.is_err(),
        "nothing was put for the caller that ran it"
    );
    // The batch was finished all the same: the other member reads its response, and the
    // slot is back.
    tick(&mut scheduler);
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

#[test]
fn a_batch_whose_runner_goes_away_is_run_by_the_next_member() {
    let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
    let never = async |_, _: &Batch<'_, u64, Row>| std::future::pending::<()>().await;
    let whole = async |_, batch: &Batch<'_, u64, Row>| {
        // The one that went is a member still, and its question is still lent.
        assert_eq!(batch.payloads().copied().collect::<Vec<_>>(), [10, 20]);
        batch.respond_each(|id| Row(*id));
    };
    let mut a = Box::pin(pool.batch(lookup(10), never));
    let mut b = pin!(pool.batch(lookup(20), whole));
    tick(&mut scheduler);
    assert!(a.as_mut().poll(&mut cx()).is_pending(), "running");
    assert!(b.as_mut().poll(&mut cx()).is_pending(), "waiting on it");
    drop(a);
    tick(&mut scheduler);
    // A read: led again, on the slot the batch holds.
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

/// The futures are `Send` when what they carry is, so a task on any runtime can own one.
#[cfg(feature = "tokio")]
#[test]
fn shared_and_batched_work_runs_in_tasks_of_a_multi_thread_runtime() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (pool, scheduler) = Pool::<u64, Row>::builder(2)
            .batch_linger(std::time::Duration::from_millis(1))
            .spawn_tokio();
        let lookups: Vec<_> = (0..32u64)
            .map(|id| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    pool.try_batch(lookup(id), async |_, batch: &Batch<'_, u64, Row>| {
                        tokio::task::yield_now().await;
                        batch.respond_each(|id| Row(*id));
                        Ok::<(), ()>(())
                    })
                    .await
                })
            })
            .collect();
        for (id, lookup) in lookups.into_iter().enumerate() {
            assert_eq!(lookup.await.unwrap(), Ok(Row(id as u64)));
        }
        let (shared, scheduler_too) = Pool::<(), u64>::builder(2).spawn_tokio();
        let reads: Vec<_> = (0..32u64)
            .map(|_| {
                let pool = shared.clone();
                tokio::spawn(async move {
                    let asked = Submission::new(Profile::read(), ()).with_key(9);
                    pool.try_share(asked, |_| async {
                        tokio::task::yield_now().await;
                        Ok::<u64, ()>(9)
                    })
                    .await
                })
            })
            .collect();
        for read in reads {
            assert_eq!(read.await.unwrap(), Ok(9));
        }
        for handle in [scheduler, scheduler_too] {
            handle.stop();
            handle.join().await.unwrap();
        }
    });
}

/// Callers on a multi-thread runtime crowd onto a few keys, and leaders go away mid-flight
/// at random: every caller still resolves, every response is the key's, and the slots all
/// come back.
#[cfg(feature = "tokio")]
#[test]
fn stress_leaders_that_go_away_strand_nobody() {
    use std::sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering,
        },
    };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(4, 256, Policy::for_slots(4));
        let handle = crate::driver::tokio::spawn_combining(pool.clone(), scheduler, |_| {
            unreachable!("callers run their own work")
        });
        let (led, leaders_lost, followed) = (
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
        );
        let tasks: Vec<_> = (0..16u64)
            .map(|task| {
                let pool = pool.clone();
                let (led, leaders_lost, followed) = (
                    Arc::clone(&led),
                    Arc::clone(&leaders_lost),
                    Arc::clone(&followed),
                );
                tokio::spawn(async move {
                    let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ (task + 1);
                    for _ in 0..if cfg!(miri) { 12 } else { 2_000 } {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        let key = 1 + seed % 3;
                        let enter = loop {
                            let asked = Submission::new(Profile::read(), key).with_key(key);
                            let enter = pool.enter(asked);
                            if !enter.is_full() {
                                break enter;
                            }
                            tokio::task::yield_now().await;
                        };
                        match enter.await {
                            Entered::Leader(leader) => {
                                tokio::task::yield_now().await;
                                if seed.is_multiple_of(4) {
                                    // Gone mid-flight.
                                    drop(leader);
                                    leaders_lost.fetch_add(1, Ordering::Relaxed);
                                } else {
                                    let _ = leader.respond(key * 10);
                                    leader.finish();
                                    led.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Entered::Done(response) => {
                                assert_eq!(*response, key * 10, "the key's response");
                                followed.fetch_add(1, Ordering::Relaxed);
                            }
                            // Every leader of its group went away.
                            Entered::NoResponse => {}
                            Entered::Rejected => panic!("nothing rejects a read with room"),
                            Entered::Closed => panic!("the scheduler has not gone"),
                            Entered::Full => panic!("the pool had room"),
                        }
                    }
                })
            })
            .collect();
        for task in tasks {
            // Miri's clock moves with the code it runs: a minute of it is not long.
            let timeout = std::time::Duration::from_secs(if cfg!(miri) { 900 } else { 60 });
            tokio::time::timeout(timeout, task)
                .await
                .expect("a caller was stranded")
                .unwrap();
        }
        // The last completions may still be on their way to the scheduler.
        for _ in 0..200 {
            if pool.status().busy() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(pool.status().busy(), 0, "every slot came back");
        assert!(led.load(Ordering::Relaxed) > 0 && leaders_lost.load(Ordering::Relaxed) > 0);
        handle.stop();
        handle.join().await.unwrap();
    });
}

/// Callers on a multi-thread runtime crowd onto more keys than there are slots, some of
/// them two keys to one slot of the key table, at mixed priorities, entered and
/// submitted. Leaders go away mid-flight, and callers give up while they wait to lead or
/// for a response, at random. Every caller that stays resolves, every response read is
/// its own key's, the slots all come back, and so does every request index.
///
/// With one slot and three callers there is mostly one waiter at a time, which waits
/// where a slot given back is handed to it; with three slots and sixteen callers the
/// scheduler orders them.
///
/// Whether a caller finds its key in flight turns on the runtime running callers side
/// by side, which a machine busy with other tests may not do for the few milliseconds a
/// round takes: then every caller leads. A round in which nobody joined a flight is run
/// again, up to three rounds, so a pool in which joining never works still fails.
#[cfg(feature = "tokio")]
fn flights_under_callers_that_come_and_go(combining: bool, slots: u16, callers: u64) {
    flights_lingering(combining, slots, callers, std::time::Duration::ZERO);
}

/// The same, under a policy that lets a batch linger for `linger`, so that the
/// requests that batch join open batches.
#[cfg(feature = "tokio")]
fn flights_lingering(combining: bool, slots: u16, callers: u64, linger: std::time::Duration) {
    assert!(
        (0..3).any(|_| flights_round(combining, slots, callers, linger)),
        "nobody joined a flight in three rounds"
    );
}

/// One round of [`flights_under_callers_that_come_and_go`]: whether anybody joined.
#[cfg(feature = "tokio")]
fn flights_round(combining: bool, slots: u16, callers: u64, linger: std::time::Duration) -> bool {
    use std::{
        future::poll_fn,
        sync::{
            Arc,
            atomic::{
                AtomicU64,
                Ordering,
            },
        },
    };

    use crate::{
        Outcome,
        profile::Priority,
    };

    const REQUESTS: u16 = 32;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(
            slots,
            REQUESTS,
            Policy {
                batch_linger: linger,
                ..Policy::for_slots(slots)
            },
        );
        // A runner for what is submitted and leads a group of its own: the key's response.
        let run = pool.clone();
        let dispatch = move |work: crate::Dispatch| {
            let pool = run.clone();
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                for member in pool.members(&work) {
                    if let Some(key) = pool.payload(member) {
                        let _ = pool.respond(member, key * 10);
                    }
                }
                pool.complete(&work);
            });
        };
        let handle = if combining {
            crate::driver::tokio::spawn_combining(pool.clone(), scheduler, dispatch)
        } else {
            crate::driver::tokio::spawn(pool.clone(), scheduler, dispatch)
        };
        // Six keys for three slots, and with them a key that shares the first one's slot
        // of the key table and its tag, and one that shares the slot alone.
        let flights = &pool.shared().flights;
        assert!(flights.claim(1, 1).is_ok());
        let twin = (7..).find(|&key| flights.look(key).open()).unwrap();
        let beside = (7..)
            .find(|&key| {
                let seen = flights.look(key);
                !seen.free() && !seen.open()
            })
            .unwrap();
        flights.end(1);
        let keys = Arc::new([1, 2, 3, 4, 5, 6, twin, beside]);
        let (led, followed, went) = (
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
        );
        let tasks: Vec<_> = (0..callers)
            .map(|task| {
                let pool = pool.clone();
                let keys = Arc::clone(&keys);
                let (led, followed, went) =
                    (Arc::clone(&led), Arc::clone(&followed), Arc::clone(&went));
                tokio::spawn(async move {
                    let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ (task + 1);
                    for _ in 0..if cfg!(miri) { 12 } else { 3_000 } {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        let key = keys[(seed >> 8) as usize % keys.len()];
                        let priority = match (seed >> 16) % 8 {
                            0 => Priority::Critical,
                            1 => Priority::Background,
                            _ => Priority::Interactive,
                        };
                        let asked = Submission::new(Profile::read().with_priority(priority), key)
                            .with_key(key);
                        if (seed >> 24).is_multiple_of(8) {
                            // Submitted: a runner responds to it, or a leader it follows. Or
                            // work that shares nothing, or that batches, whose runner
                            // finishes whom it was sent with.
                            let asked = match (seed >> 44) % 3 {
                                0 => asked,
                                1 => Submission {
                                    profile: Profile::write().with_priority(priority),
                                    ..asked
                                },
                                _ => Submission {
                                    profile: Profile::new(
                                        crate::profile::Access::Read,
                                        crate::profile::Hold::Brief,
                                        crate::profile::Sharing::Batch,
                                        priority,
                                    ),
                                    ..asked
                                },
                            };
                            let mut ticket = loop {
                                let ticket = pool.submit(asked);
                                if ticket.index() != 0 {
                                    break ticket;
                                }
                                tokio::task::yield_now().await;
                            };
                            // Now and then with a follower of it, taken by name, which
                            // reads what it reads, or is given up on the way.
                            let mut follower = match (seed >> 28) % 4 {
                                // A follower of index zero is one the pool had no room for.
                                0 | 1 => Some(pool.follow(&ticket))
                                    .filter(|follower| follower.index() != 0),
                                _ => None,
                            };
                            if (seed >> 28) % 4 == 1 {
                                tokio::task::yield_now().await;
                                follower = None;
                            }
                            match poll_fn(|cx| ticket.poll(cx)).await {
                                Outcome::Done(response) => {
                                    assert_eq!(*response, key * 10, "the key's response");
                                }
                                Outcome::NoResponse => {}
                                Outcome::Rejected => panic!("nothing rejects a read"),
                                Outcome::Closed => panic!("the scheduler has not gone"),
                                Outcome::Full => panic!("the pool had room"),
                            }
                            if let Some(mut follower) = follower {
                                match poll_fn(|cx| follower.poll(cx)).await {
                                    Outcome::Done(response) => {
                                        assert_eq!(*response, key * 10, "the key's response");
                                    }
                                    Outcome::NoResponse => {}
                                    Outcome::Rejected => panic!("nothing rejects a read"),
                                    Outcome::Closed => panic!("the scheduler has not gone"),
                                    Outcome::Full => panic!("the pool had room"),
                                }
                            }
                            continue;
                        }
                        let mut enter = loop {
                            let enter = pool.enter(asked);
                            if !enter.is_full() {
                                break enter;
                            }
                            tokio::task::yield_now().await;
                        };
                        if (seed >> 32).is_multiple_of(8) {
                            // Gives up: at once, or after a poll or two of waiting.
                            for _ in 0..(seed >> 40) % 3 {
                                let resolved =
                                    poll_fn(|cx| Poll::Ready(enter.poll(cx).is_ready())).await;
                                if resolved {
                                    break;
                                }
                                tokio::task::yield_now().await;
                            }
                            went.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        match enter.await {
                            Entered::Leader(leader) => {
                                assert_eq!(leader.payload(), Some(&key));
                                tokio::task::yield_now().await;
                                if (seed >> 48).is_multiple_of(6) {
                                    // Gone mid-flight.
                                    drop(leader);
                                } else {
                                    let _ = leader.respond(key * 10);
                                    leader.finish();
                                    led.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Entered::Done(response) => {
                                assert_eq!(*response, key * 10, "the key's response");
                                followed.fetch_add(1, Ordering::Relaxed);
                            }
                            // Every leader of its flight went away.
                            Entered::NoResponse => {}
                            Entered::Rejected => panic!("nothing rejects a read"),
                            Entered::Closed => panic!("the scheduler has not gone"),
                            Entered::Full => panic!("the pool had room"),
                        }
                    }
                })
            })
            .collect();
        for task in tasks {
            let timeout = std::time::Duration::from_secs(if cfg!(miri) { 900 } else { 60 });
            tokio::time::timeout(timeout, task)
                .await
                .expect("a caller was stranded")
                .unwrap();
        }
        // The last ends may still be on their way to the scheduler. And a batch whose runner
        // finished it with nothing waiting for its slot notified the scheduler for nobody, so
        // its key is the scheduler's until a tick retires the group: notify it for one.
        pool.lower_floor(Priority::BestEffort);
        let at_rest =
            || pool.status().busy() == 0 && keys.iter().all(|&key| flights.load(key) == (0, 0, 0));
        for _ in 0..200 {
            if at_rest() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(pool.status().busy(), 0, "every slot came back");
        for &key in keys.iter() {
            assert_eq!(flights.load(key), (0, 0, 0), "key {key} is free");
        }
        assert!(led.load(Ordering::Relaxed) > 0);
        assert!(went.load(Ordering::Relaxed) > 0);
        handle.stop();
        handle.join().await.unwrap();
        // Every index is free: as many requests as the pool has room for are taken.
        let all: Vec<_> = (0..REQUESTS)
            .map(|_| pool.enter(Submission::new(Profile::read(), 1).with_key(1)))
            .collect();
        drop(all);
        followed.load(Ordering::Relaxed) > 0
    })
}

#[cfg(feature = "tokio")]
#[test]
fn stress_flights_under_callers_that_come_and_go() {
    flights_under_callers_that_come_and_go(false, 3, 16);
}

#[cfg(feature = "tokio")]
#[test]
fn stress_flights_under_callers_that_come_and_go_combining() {
    flights_under_callers_that_come_and_go(true, 3, 16);
}

#[cfg(feature = "tokio")]
#[test]
fn stress_flights_with_one_waiter_at_a_time() {
    flights_under_callers_that_come_and_go(false, 1, 3);
}

#[cfg(feature = "tokio")]
#[test]
fn stress_flights_with_one_waiter_at_a_time_combining() {
    flights_under_callers_that_come_and_go(true, 1, 3);
}

#[cfg(feature = "tokio")]
#[test]
fn stress_flights_beside_open_batches() {
    flights_lingering(false, 3, 16, std::time::Duration::from_micros(200));
}

#[cfg(feature = "tokio")]
#[test]
fn stress_flights_beside_open_batches_combining() {
    flights_lingering(true, 3, 16, std::time::Duration::from_micros(200));
}

/// Sixteen tasks share work by four keys under the tokio driver, where callers join one
/// another's flights with no tick, and now and then one gives up part way: as the caller
/// running the work, or as one waiting on it. Everyone who stays has the response for its own
/// key, the work runs less often than it is asked for, and nothing is left held.
#[cfg(feature = "tokio")]
#[test]
fn stress_shared_work_under_callers_that_give_up() {
    use std::{
        sync::{
            Arc,
            atomic::{
                AtomicU64,
                Ordering,
            },
        },
        time::Duration,
    };

    const TASKS: u64 = 16;
    const ROUNDS: u64 = if cfg!(miri) { 20 } else { 400 };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (pool, scheduler) = Pool::<(), u64>::builder(3)
            .max_requests(256)
            .coalesce_window(Duration::from_secs(1))
            .spawn_tokio();
        let (ran, responded) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let tasks: Vec<_> = (0..TASKS)
            .map(|task| {
                let (pool, ran, responded) = (pool.clone(), ran.clone(), responded.clone());
                tokio::spawn(async move {
                    for round in 0..ROUNDS {
                        let key = (task + round) % 4 + 1;
                        let asked = Submission::new(Profile::read(), ()).with_key(key);
                        let shared = pool.share(asked, |_| async {
                            ran.fetch_add(1, Ordering::Relaxed);
                            tokio::task::yield_now().await;
                            tokio::task::yield_now().await;
                            key * 10
                        });
                        if (task + round) % 7 == 3 {
                            // Polled once at least, then dropped where it stands.
                            let _ = tokio::time::timeout(Duration::ZERO, shared).await;
                            continue;
                        }
                        match shared.await {
                            Ok(response) => {
                                assert_eq!(response, key * 10, "another key's response");
                                responded.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(Error::Full) => tokio::task::yield_now().await,
                            Err(Error::Rejected) => panic!("a read is not rejected"),
                            Err(Error::Closed) => panic!("the scheduler has not gone"),
                        }
                    }
                })
            })
            .collect();
        let all = async {
            for task in tasks {
                task.await.expect("a caller panicked");
            }
        };
        tokio::time::timeout(Duration::from_secs(60), all)
            .await
            .expect("a caller was left waiting");
        let (ran, responded) = (
            ran.load(Ordering::Relaxed),
            responded.load(Ordering::Relaxed),
        );
        println!(
            "shared: {ran} runs, {responded} responses, of {} asked",
            TASKS * ROUNDS
        );
        assert!(responded > 0);
        assert!(ran < TASKS * ROUNDS, "work was shared: {ran} runs");
        // Everything given back: the slots at once, the table as the scheduler retires.
        for _ in 0..2_000 {
            if pool.status().busy() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(pool.status().busy(), 0, "a slot is still held");
        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
