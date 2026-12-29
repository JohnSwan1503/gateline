use core::{
    pin::Pin,
    task::{
        Context,
        Poll,
    },
};
use std::{
    panic::{
        AssertUnwindSafe,
        catch_unwind,
    },
    ptr,
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
    },
    task::{
        Wake,
        Waker,
    },
    thread,
    time::{
        Duration,
        Instant,
    },
};

use super::{
    finish::*,
    shared::*,
    ticket::*,
    *,
};
use crate::{
    group::Progress,
    node::Submission,
    policy::Policy,
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
        Sharing,
    },
    queue::Entry,
    readers::{
        LIMIT,
        Readers,
    },
    request::{
        Request,
        Role,
        State,
    },
    scheduler::{
        Dispatch,
        Scheduler,
        Tick,
    },
    status::{
        ExclusiveState,
        PoolStatus,
        queued_bit,
    },
};

/// Callers hand over a name and get a number back.
type Req = &'static str;
type Res = u32;

fn pool(slots: u16) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    Pool::new(slots, 32, Policy::for_slots(slots))
}

fn tick<Req, Res>(scheduler: &mut Scheduler<Req, Res>, now: Instant) -> Vec<Dispatch> {
    timed(scheduler, now).1
}

fn timed<Req, Res>(scheduler: &mut Scheduler<Req, Res>, now: Instant) -> (Tick, Vec<Dispatch>) {
    let mut dispatches = Vec::new();
    let ticked = scheduler.tick(now, &mut |dispatch| dispatches.push(dispatch));
    (ticked, dispatches)
}

/// The response `poll` carries, by value; `None` for anything else. The reader it hands out is
/// dropped here.
fn responded(poll: Poll<Outcome<'_, Req, Res>>) -> Option<Res> {
    match poll {
        Poll::Ready(Outcome::Done(response)) => Some(*response),
        _ => None,
    }
}

/// Who reads the request at `index`, and whether the scheduler is done with it.
fn readers(pool: &Pool<Req, Res>, index: u16) -> Readers {
    pool.shared().requests.get(index).readers().load()
}

const EXCLUSIVE: Profile = Profile::new(
    Access::Exclusive,
    Hold::Brief,
    Sharing::Unshared,
    Priority::Interactive,
);

#[test]
fn unshared_requests_each_take_a_slot_and_finish_as_their_runner_completes() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let a = pool.submit(Submission::new(Profile::write(), "work"));
    let b = pool.submit(Submission::new(Profile::write(), "work"));
    let c = pool.submit(Submission::new(Profile::write(), "work"));
    assert_eq!(a.state(), State::Queued);

    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 2, "two slots");
    assert_eq!(pool.status().busy(), 2);
    assert_eq!(a.state(), State::Scheduled);
    assert_eq!(
        c.state(),
        State::Scheduled,
        "leading a group that waits for a slot"
    );
    assert_eq!(scheduler.waiting(), 1);
    for dispatch in &dispatches {
        assert_eq!(pool.members(dispatch).count(), 1);
        assert_eq!(pool.members(dispatch).next(), Some(dispatch.leader));
        assert_eq!(dispatch.last, dispatch.leader, "a group of one");
        assert!(!dispatch.exclusive && !dispatch.bypass);
        assert_eq!(pool.group(dispatch.group).progress(), Progress::Underway);
        pool.complete(dispatch);
    }
    assert_eq!(pool.status().busy(), 0);
    assert_eq!(
        (a.state(), b.state()),
        (State::Done, State::Done),
        "finished by their runners, with no tick"
    );

    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1, "the third goes once a slot is back");
    assert_eq!((a.state(), b.state()), (State::Done, State::Done));
    assert_eq!(dispatches[0].leader, c.index());
    pool.complete(&dispatches[0]);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(c.state(), State::Done);

    let index = a.index();
    assert!(pool.shared().requests.is_claimed(index));
    drop(a);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the caller was last to touch it"
    );
    assert_eq!(pool.status(), PoolStatus::new(2));
}

#[test]
fn identical_reads_coalesce_into_one_group() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let read = Submission::new(Profile::read(), "work").with_key(7);
    let tickets: Vec<Ticket<'_, Req, Res>> = (0..3).map(|_| pool.submit(read)).collect();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    let dispatch = &dispatches[0];
    assert_eq!(pool.members(dispatch).count(), 3);
    assert_eq!(dispatch.leader, tickets[0].index());
    assert_eq!(pool.group(dispatch.group).members_up_to(u16::MAX), 3);
    assert_eq!(tickets[0].request().role(), Role::Leader);
    assert_eq!(tickets[1].request().role(), Role::Follower);
    assert_eq!(tickets[2].request().role(), Role::Follower);
    assert!(
        tickets
            .iter()
            .all(|t| t.request().group() == dispatch.group)
    );
    pool.complete(dispatch);
    tick(&mut scheduler, now);
    assert!(tickets.iter().all(|t| t.state() == State::Done));
}

#[test]
fn keys_made_by_hashing_agree_across_threads_and_share_a_group() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let read = |path: &str| Submission::new(Profile::read(), "work").with_hashed_key(path);
    // The same key from another thread, and from an owned string, is the same number.
    let elsewhere = std::thread::spawn(move || read(&String::from("rows/7")).key)
        .join()
        .unwrap();
    assert_eq!(read("rows/7").key, elsewhere);
    assert_ne!(read("rows/7").key, read("rows/8").key);
    assert_ne!(read("").key, 0, "zero is no key");

    let same: Vec<Ticket<'_, Req, Res>> = (0..3).map(|_| pool.submit(read("rows/7"))).collect();
    let other = pool.submit(read("rows/8"));
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1, "one slot, and one group for the key");
    assert_eq!(pool.members(&dispatches[0]).count(), 3);
    assert_eq!(
        other.request().role(),
        Role::Leader,
        "another key follows nothing"
    );
    assert!(
        same.iter()
            .all(|t| t.request().group() == dispatches[0].group)
    );
    pool.complete(&dispatches[0]);
    let dispatches = tick(&mut scheduler, now);
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(other.state(), State::Done);
}

#[test]
fn distinct_writes_batch_up_to_the_smallest_cap() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let write = Submission::new(Profile::write_batched(), "work").with_key(9);
    let tickets: Vec<Ticket<'_, Req, Res>> = (0..5)
        .map(|i| {
            pool.submit(if i == 1 {
                write.with_max_batch_size(3)
            } else {
                write
            })
        })
        .collect();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 2);
    assert_eq!(
        pool.members(&dispatches[0]).count(),
        3,
        "the second member asked for three at most"
    );
    assert_eq!(pool.members(&dispatches[1]).count(), 2);
    assert_eq!(tickets[0].request().role(), Role::Leader);
    assert_eq!(tickets[1].request().role(), Role::Member);
    assert_eq!(tickets[3].request().role(), Role::Leader);
    assert_eq!(tickets[4].request().role(), Role::Member);
    assert_eq!(pool.group(dispatches[0].group).weight(), 3);
}

#[test]
fn a_key_of_zero_shares_nothing() {
    let (pool, mut scheduler) = pool(4);
    let a = pool.submit(Submission::new(Profile::read(), "work"));
    let b = pool.submit(Submission::new(Profile::read(), "work"));
    let dispatches = tick(&mut scheduler, Instant::now());
    assert_eq!(dispatches.len(), 2);
    assert_ne!(a.request().group(), b.request().group());
}

#[test]
fn a_follower_may_join_in_flight_within_the_window() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let read = Submission::new(Profile::read(), "work").with_key(7);
    let a = pool.submit(read);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    let b = pool.submit(read);
    assert!(tick(&mut scheduler, now).is_empty(), "no new group");
    assert_eq!(b.request().role(), Role::Follower);
    assert_eq!(b.request().group(), a.request().group());
    assert_eq!(pool.group(dispatches[0].group).members_up_to(u16::MAX), 2);
    assert_eq!(
        pool.members(&dispatches[0]).collect::<Vec<_>>(),
        [a.index()],
        "linked after the dispatch's last member, where its walk stops"
    );
    let late = pool.submit(read);
    let after_window = now + scheduler.policy().coalesce_window(Priority::Interactive) * 2;
    assert!(
        tick(&mut scheduler, after_window).is_empty(),
        "no slot for a new group"
    );
    assert_eq!(
        late.request().role(),
        Role::Leader,
        "too late to follow: leads its own"
    );
    pool.complete(&dispatches[0]);
    let dispatches = tick(&mut scheduler, after_window);
    assert_eq!(
        (a.state(), b.state()),
        (State::Done, State::Done),
        "the follower too"
    );
    assert_eq!(dispatches.len(), 1, "and the late one goes");
    assert_eq!(dispatches[0].leader, late.index());
}

#[test]
fn a_follower_cancelled_before_it_is_attached_is_no_member_of_the_group() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let read = Submission::new(Profile::read(), "work").with_key(7);
    let leader = pool.submit(read);
    let follower = pool.submit(read);
    let index = follower.index();
    drop(follower);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1, "the leader is still dispatched");
    assert_eq!(
        pool.members(&dispatches[0]).collect::<Vec<_>>(),
        [leader.index()]
    );
    let group = pool.group(dispatches[0].group);
    assert_eq!(
        group.member_count(),
        1,
        "every member counted is in the list"
    );
    assert_eq!(group.members_up_to(u16::MAX), 1);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "rejected and freed"
    );
}

#[test]
fn a_follower_whose_group_closes_as_it_joins_leads_a_new_one() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let read = Submission::new(Profile::read(), "work").with_key(7);
    let leader = pool.submit(read);
    let first = tick(&mut scheduler, now);
    assert_eq!(first.len(), 1);
    let follower = pool.submit(read);
    // A runner's `complete` closes the group word first and pushes it to be retired last.
    // This is the instant between: closed, and still the open group for its key.
    pool.shared().groups.get(first[0].group).close();
    let second = tick(&mut scheduler, now);
    assert_eq!(second.len(), 1, "kept out of the group: it leads");
    assert_eq!(second[0].leader, follower.index());
    assert_eq!(follower.request().role(), Role::Leader);
    assert_ne!(follower.request().group(), first[0].group);
    assert_eq!(
        pool.group(first[0].group).member_count(),
        1,
        "it is no member of the closed group"
    );
    pool.complete(&first[0]);
    pool.complete(&second[0]);
    tick(&mut scheduler, now);
    assert_eq!(
        (leader.state(), follower.state()),
        (State::Done, State::Done)
    );
}

#[test]
fn cancelled_while_waiting_is_rejected_and_freed() {
    let (pool, mut scheduler) = pool(1);
    let ticket = pool.submit(Submission::new(Profile::write(), "work"));
    let index = ticket.index();
    drop(ticket);
    assert!(
        pool.shared().requests.is_claimed(index),
        "the scheduler has the last touch"
    );
    assert!(tick(&mut scheduler, Instant::now()).is_empty());
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn cancelled_in_a_group_runs_regardless_and_is_freed_at_the_end() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let ticket = pool.submit(Submission::new(Profile::write(), "work"));
    let index = ticket.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    drop(ticket);
    assert!(pool.shared().requests.is_claimed(index));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_promotion_moves_a_waiting_group_up() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let busy = pool.submit(Submission::new(Profile::write(), "work"));
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    let background = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Background),
        "work",
    ));
    let interactive = pool.submit(Submission::new(Profile::write(), "work"));
    assert!(tick(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(scheduler.waiting(), 2);

    background.promote(Priority::Critical);
    assert_eq!(
        background.request().profile().priority(),
        Priority::Critical
    );
    pool.complete(&dispatches[0]);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(
        dispatches[0].leader,
        background.index(),
        "promoted past the interactive one"
    );
    assert_eq!(busy.state(), State::Done);
    assert_eq!(interactive.state(), State::Scheduled);
}

#[test]
fn an_entry_that_outlives_its_request_is_not_taken_for_the_next_claim_of_its_index() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let best_effort = pool.shared().queue.ring(Priority::BestEffort);
    let low = Profile::write().with_priority(Priority::BestEffort);
    // A producer has taken the front position of the best-effort ring and not yet published.
    let blocked = best_effort.claim_position();
    let a = pool.submit(Submission::new(low, "a"));
    let (index, generation) = (
        a.index(),
        pool.shared().requests.get(a.index()).generation(),
    );
    a.promote(Priority::Interactive);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1, "attached from the interactive ring");
    assert_eq!(dispatches[0].leader, index);
    assert_eq!(
        best_effort.len(),
        2,
        "the stale entry waits behind the unpublished front"
    );
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(a.state(), State::Done);
    drop(a);
    assert!(!pool.shared().requests.is_claimed(index), "freed");

    // Another producer is caught the same way, so the next claim's own entry waits behind it.
    let held = best_effort.claim_position();
    let b = pool.submit(Submission::new(low, "b"));
    assert_eq!(b.index(), index, "one thread claims the same index again");
    assert_ne!(pool.shared().requests.get(index).generation(), generation);

    // The front is published at last, as an entry of the index under the old generation.
    best_effort.publish(blocked, Entry { index, generation }.to_bits());
    assert!(
        tick(&mut scheduler, now).is_empty(),
        "neither entry of the old request attaches the new one"
    );
    assert_eq!(b.state(), State::Queued);
    assert_eq!(scheduler.waiting(), 0);
    assert_eq!(
        best_effort.len(),
        2,
        "the held slot, and the new entry behind it"
    );

    // The held slot is published, stale too; behind it, the new request's own entry.
    best_effort.publish(held, Entry { index, generation }.to_bits());
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1, "attached once, from its own entry");
    assert_eq!(dispatches[0].leader, index);
    assert_eq!(pool.members(&dispatches[0]).collect::<Vec<_>>(), [index]);
    assert_eq!(b.state(), State::Scheduled);
    assert_eq!(b.request().group(), dispatches[0].group);
    assert_eq!(
        pool.group(dispatches[0].group).progress(),
        Progress::Underway,
        "in a fresh group"
    );
    assert!(best_effort.is_empty());
}

#[test]
fn an_entry_whose_generation_is_not_the_nodes_is_skipped_without_touching_the_node() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let busy = pool.submit(Submission::new(Profile::write(), "busy"));
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1, "the one slot is taken");
    // The request's own entry waits behind a producer that has not published.
    let interactive = pool.shared().queue.ring(Priority::Interactive);
    let blocked = interactive.claim_position();
    let ticket = pool.submit(Submission::new(Profile::write(), "work"));
    let node = pool.shared().requests.get(ticket.index());
    let generation = node.generation();
    let wrong = Entry {
        index: ticket.index(),
        generation: generation.wrapping_add(1),
    };
    pool.shared().queue.push(Priority::Critical, wrong);
    assert!(tick(&mut scheduler, now).is_empty());
    assert!(
        pool.shared().queue.ring(Priority::Critical).is_empty(),
        "popped"
    );
    assert_eq!(
        scheduler.waiting(),
        0,
        "and nothing attached to wait for the slot"
    );
    assert_eq!(ticket.state(), State::Queued);
    assert_eq!(
        ticket.request(),
        Request::new(Profile::write()),
        "the word as it was"
    );
    assert_eq!(node.generation(), generation);

    // Once its producer publishes and the slot is back, the request's own entry attaches it.
    interactive.publish(blocked, wrong.to_bits());
    pool.complete(&dispatches[0]);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, ticket.index());
    assert_eq!(busy.state(), State::Done);
}

#[test]
fn background_goes_first_once_starvation_timeout_runs_out() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let busy = pool.submit(Submission::new(Profile::write(), "work"));
    let dispatches = tick(&mut scheduler, now);
    let background = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Background),
        "work",
    ));
    let interactive = pool.submit(Submission::new(Profile::write(), "work"));
    tick(&mut scheduler, now);
    pool.complete(&dispatches[0]);
    let later = now + scheduler.policy().starvation_timeout * 2;
    let dispatches = tick(&mut scheduler, later);
    assert_eq!(
        dispatches[0].leader,
        background.index(),
        "it has waited long enough"
    );
    assert_eq!(busy.state(), State::Done);
    assert_eq!(interactive.state(), State::Scheduled);
}

/// Overdue background work goes before interactive work, but only where it can go: a
/// background group kept out by its priority's own share holds no slot back from the
/// interactive group the pass tries after it.
#[test]
fn an_overdue_background_group_that_cannot_go_holds_back_no_interactive_work() {
    // Two slots, of which background work may hold one.
    let (pool, mut scheduler) = pool(2);
    assert_eq!(
        scheduler.policy().slot_limits[Priority::Background.index()],
        1
    );
    let now = Instant::now();
    let background = Profile::write().with_priority(Priority::Background);
    let running = pool.submit(Submission::new(background, "work"));
    let first = tick(&mut scheduler, now);
    assert_eq!(first.len(), 1, "in background work's one slot");
    let waiting = pool.submit(Submission::new(background, "work"));
    assert!(tick(&mut scheduler, now).is_empty(), "its share is full");

    let later = now + scheduler.policy().starvation_timeout * 2;
    let interactive = pool.submit(Submission::new(Profile::write(), "work"));
    let sent = tick(&mut scheduler, later);
    assert_eq!(
        sent.len(),
        1,
        "the free slot is not background work's to have"
    );
    assert_eq!(sent[0].leader, interactive.index());
    assert_eq!(waiting.state(), State::Scheduled);

    pool.complete(&first[0]);
    pool.complete(&sent[0]);
    let last = tick(&mut scheduler, later);
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].leader, waiting.index());
    pool.complete(&last[0]);
    drop((running, waiting, interactive));
    tick(&mut scheduler, later);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(2));
}

#[test]
fn an_exclusive_job_starts_the_drain_waits_for_it_and_runs_alone() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let busy = pool.submit(Submission::new(Profile::write(), "work"));
    let running = tick(&mut scheduler, now);
    assert_eq!(running.len(), 1);

    let exclusive = pool.submit(Submission::new(EXCLUSIVE, "work"));
    assert!(
        tick(&mut scheduler, now).is_empty(),
        "waiting for the drain"
    );
    assert_eq!(pool.status().exclusive(), ExclusiveState::Draining);
    assert_eq!(exclusive.state(), State::Scheduled);

    let kept_out = pool.submit(Submission::new(Profile::write(), "work"));
    assert!(
        tick(&mut scheduler, now).is_empty(),
        "nothing ordinary bypasses the exclusive state"
    );
    let probe = pool.submit(Submission::new(
        Profile::read().with_priority(Priority::Critical),
        "work",
    ));
    let bypassing = tick(&mut scheduler, now);
    assert_eq!(bypassing.len(), 1, "brief critical work bypasses it");
    assert!(bypassing[0].bypass);
    assert_eq!(bypassing[0].leader, probe.index());
    assert_eq!(pool.status().bypass(), 1);

    pool.complete(&running[0]);
    assert_eq!(pool.status().busy(), 0, "drained");
    let alone = tick(&mut scheduler, now);
    assert_eq!(alone.len(), 1, "the exclusive job goes");
    assert!(alone[0].exclusive);
    assert_eq!(alone[0].leader, exclusive.index());
    assert_eq!(pool.status().exclusive(), ExclusiveState::Held);
    assert_eq!(busy.state(), State::Done);
    assert!(tick(&mut scheduler, now).is_empty(), "still exclusive");

    pool.complete(&bypassing[0]);
    pool.complete(&alone[0]);
    assert_eq!(pool.status().exclusive(), ExclusiveState::Open);
    let after = tick(&mut scheduler, now);
    assert_eq!(after.len(), 1, "the one kept out goes at last");
    assert_eq!(after[0].leader, kept_out.index());
    assert_eq!(
        (exclusive.state(), probe.state()),
        (State::Done, State::Done)
    );
}

#[test]
fn best_effort_work_is_rejected_when_there_is_no_room() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    assert_eq!(
        scheduler.policy().slot_limits[Priority::BestEffort.index()],
        1
    );
    let busy = pool.submit(Submission::new(Profile::write(), "work"));
    let dispatches = tick(&mut scheduler, now);
    let best_effort =
        Submission::new(Profile::read().with_priority(Priority::BestEffort), "work").with_key(5);
    let prefetch = pool.submit(best_effort);
    let follower = pool.submit(best_effort);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(
        (prefetch.state(), follower.state()),
        (State::Rejected, State::Rejected),
        "rejected, its follower too: it never went"
    );
    assert_eq!(prefetch.request().group(), 0, "and is attached nowhere");
    assert_eq!(follower.request().group(), 0);
    let abandoned = (1..=pool.shared().groups.capacity())
        .filter(|&group| pool.group(group).progress() == Progress::Abandoned)
        .count();
    assert_eq!(abandoned, 1, "the group's progress says it never went");
    assert_eq!(scheduler.waiting(), 0);
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(busy.state(), State::Done);
}

#[test]
fn a_raised_floor_holds_work_below_it_until_it_is_lowered() {
    let (pool, mut scheduler) = pool(4);
    let now = Instant::now();
    assert_eq!(
        pool.raise_floor(Priority::Interactive).floor(),
        Priority::BestEffort
    );
    assert_eq!(pool.status().floor(), Priority::Interactive);
    let at = |priority| Submission::new(Profile::write().with_priority(priority), "work");
    let background = pool.submit(at(Priority::Background));
    let prefetch = pool.submit(at(Priority::BestEffort));
    let interactive = pool.submit(at(Priority::Interactive));
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1, "only what is at or above the floor");
    assert_eq!(dispatches[0].leader, interactive.index());
    assert_eq!(
        background.state(),
        State::Scheduled,
        "below the floor: it waits"
    );
    assert_eq!(prefetch.state(), State::Rejected, "best-effort: rejected");
    assert!(
        scheduler.try_park(),
        "nothing more to do until the floor moves"
    );

    pool.raise_floor(Priority::Background);
    assert_eq!(
        pool.status().floor(),
        Priority::Interactive,
        "a raise never lowers"
    );
    pool.lower_floor(Priority::Critical);
    assert_eq!(
        pool.status().floor(),
        Priority::Interactive,
        "a lower never raises"
    );

    pool.lower_floor(Priority::Background);
    assert!(
        !scheduler.try_park(),
        "lowering the floor notifies the scheduler"
    );
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1, "and what waited goes");
    assert_eq!(dispatches[0].leader, background.index());
}

#[test]
fn a_lingering_batch_lets_the_queue_behind_it_go_and_starts_when_its_linger_is_up() {
    let (pool, mut scheduler) = pool(1);
    // The linger counts from the tick that attaches the batch, whose instant is made up, so this
    // costs no time.
    let linger = Duration::from_secs(1);
    scheduler.policy_mut().batch_linger = linger;
    let now = Instant::now();
    let batch = pool.submit(
        Submission::new(Profile::write_batched(), "batch")
            .with_key(9)
            .with_max_batch_size(3),
    );
    let unshared = pool.submit(Submission::new(Profile::write(), "unshared"));

    let (ticked, dispatches) = timed(&mut scheduler, now);
    assert_eq!(
        dispatches.len(),
        1,
        "the batch lingers; the unshared one behind it does not"
    );
    assert_eq!(dispatches[0].leader, unshared.index());
    assert_eq!(batch.state(), State::Scheduled);
    assert_eq!(scheduler.waiting(), 1);
    assert_eq!(
        ticked.wake_at,
        Some(now + linger),
        "next is the linger expiry, from the tick that attached it"
    );
    pool.complete(&dispatches[0]);
    let (ticked, dispatches) = timed(&mut scheduler, now + linger / 2);
    assert!(dispatches.is_empty(), "still lingering");
    assert_eq!(ticked.wake_at, Some(now + linger));

    let (ticked, dispatches) = timed(&mut scheduler, now + linger);
    assert_eq!(dispatches.len(), 1, "the linger is up");
    assert_eq!(dispatches[0].leader, batch.index());
    assert_eq!(pool.members(&dispatches[0]).count(), 1, "it grew by nobody");
    assert_eq!(ticked.wake_at, None);
}

/// A pool of one slot, held by a permit, with a batch that lingers until `now + linger`: the
/// tick that attached it has stamped it and left it open. What a test hands a later tick for a
/// clock runs when that tick first needs the time, which is as its pass comes to the batch,
/// after it has tried whatever waits at a higher priority.
fn held_with_a_lingering_batch<'a>(
    pool: &'a Pool<Req, Res>,
    scheduler: &mut Scheduler<Req, Res>,
    now: Instant,
    linger: Duration,
) -> (crate::Permit<'a, Req, Res>, Ticket<'a, Req, Res>) {
    scheduler.policy_mut().batch_linger = linger;
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(Ok(held)) = pool.acquire(Profile::write()).poll(&mut cx) else {
        panic!("the pool is empty")
    };
    let batch = pool.submit(
        Submission::new(Profile::write_batched(), "batch")
            .with_key(9)
            .with_max_batch_size(3),
    );
    assert!(tick(scheduler, now).is_empty(), "no slot, and it lingers");
    (held, batch)
}

/// A pass tries the ranks in order, and each take reads the pool as it is then. A slot given
/// back while the pass goes on is still the most urgent waiting group's, though the pass tried
/// that group a moment before and has gone on to the next rank: the slot is left for the tick
/// the give-back brings.
#[test]
fn a_slot_given_back_during_a_pass_is_left_for_the_more_urgent_group_the_pass_has_tried() {
    let (pool, mut scheduler) = pool(1);
    let (now, linger) = (Instant::now(), Duration::from_secs(1));
    let (held, batch) = held_with_a_lingering_batch(&pool, &mut scheduler, now, linger);
    let critical = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Critical),
        "critical",
    ));
    assert!(tick(&mut scheduler, now).is_empty(), "no slot: both wait");
    assert_eq!(scheduler.waiting(), 2);

    // The critical group is tried and left, with the slot still held. Then the clock is read,
    // for the batch, whose linger is up; and as it is read, the slot goes back.
    let held = std::cell::Cell::new(Some(held));
    let mut dispatches = Vec::new();
    scheduler.tick(
        || {
            drop(held.take());
            now + linger
        },
        &mut |dispatch| dispatches.push(dispatch),
    );
    assert!(dispatches.is_empty(), "not the batch: the slot is owed");
    assert_eq!(pool.status().busy(), 0, "and is in the pool");
    assert!(
        !scheduler.try_park(),
        "with the scheduler told to tick again"
    );

    let dispatches = tick(&mut scheduler, now + linger);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, critical.index(), "by priority");
    pool.complete(&dispatches[0]);
    let dispatches = tick(&mut scheduler, now + linger);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, batch.index());
    pool.complete(&dispatches[0]);
    drop((critical, batch));
    tick(&mut scheduler, now + linger);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

/// A batch is said to be open only while its group is the one its key names. A request for
/// the key that cannot join the batch leads a group of its own, which takes the key's name
/// and the key's one reservation with it. When that group is rejected the reservation goes,
/// and no batch is left open in a slot the scheduler no longer reserves: the tick after would
/// take back a word that says nothing of the scheduler's.
#[test]
fn a_batch_is_not_left_open_as_the_group_that_names_its_key_is_rejected() {
    let (pool, mut scheduler) = pool(1);
    let (now, linger) = (Instant::now(), Duration::from_secs(1));
    let (held, batch) = held_with_a_lingering_batch(&pool, &mut scheduler, now, linger);
    let flights = &pool.shared().flights;
    assert_eq!(
        flights.load(9),
        (0, 3 << 8 | 2, 1),
        "open, with two places of three left, and the key reserved"
    );

    // The same key, coalescing and best-effort. It joins no batch, so it leads a group of its
    // own, which the key names from here; and with no room it is rejected.
    let mut other = pool.submit(
        Submission::new(Profile::read().with_priority(Priority::BestEffort), "other").with_key(9),
    );
    assert!(tick(&mut scheduler, now).is_empty());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        Pin::new(&mut other).poll(&mut cx),
        Poll::Ready(Outcome::Rejected)
    ));
    assert_eq!(scheduler.waiting(), 1, "the batch waits on");
    assert_eq!(
        flights.load(9),
        (0, 0, 0),
        "not said to be open, in a slot nothing reserves now"
    );
    assert!(tick(&mut scheduler, now).is_empty(), "nothing to take back");

    // The batch goes when its linger is up, as it would have.
    drop(held);
    let dispatches = tick(&mut scheduler, now + linger);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, batch.index());
    pool.complete(&dispatches[0]);
    drop((batch, other));
    tick(&mut scheduler, now + linger);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert_eq!(flights.load(9), (0, 0, 0));
}

/// An acquire that queues while a tick goes on is attached by the next one, and may be more
/// urgent than anything this one holds. It marked its rank as it queued, so a take that finds
/// a slot given back since sees the mark in the word it took by, finds the acquire in its
/// ring, and leaves the slot for it.
#[test]
fn a_slot_given_back_during_a_pass_is_left_for_a_more_urgent_acquire_queued_since_it_attached() {
    let (pool, mut scheduler) = pool(1);
    let (now, linger) = (Instant::now(), Duration::from_secs(1));
    let (held, batch) = held_with_a_lingering_batch(&pool, &mut scheduler, now, linger);

    // As the clock is read for the batch, whose linger is up: a critical acquire queues, with
    // the slot still held, and then the slot goes back.
    let held = std::cell::Cell::new(Some(held));
    let critical = std::cell::Cell::new(None);
    let mut dispatches = Vec::new();
    scheduler.tick(
        || {
            let mut acquire = pool.acquire(Profile::write().with_priority(Priority::Critical));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(acquire.poll(&mut cx).is_pending(), "no room");
            critical.set(Some(acquire));
            drop(held.take());
            now + linger
        },
        &mut |dispatch| dispatches.push(dispatch),
    );
    let mut critical = critical.take().expect("queued as the clock was read");
    assert!(dispatches.is_empty(), "not the batch: the slot is owed");
    assert_eq!(pool.status().busy(), 0, "and is in the pool");
    assert!(
        !scheduler.try_park(),
        "with the scheduler told to tick again"
    );

    assert!(tick(&mut scheduler, now + linger).is_empty());
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(Ok(permit)) = critical.poll(&mut cx) else {
        panic!("granted, by priority")
    };
    drop(permit);
    let dispatches = tick(&mut scheduler, now + linger);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, batch.index());
    pool.complete(&dispatches[0]);
    drop(batch);
    tick(&mut scheduler, now + linger);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

#[test]
fn the_waiting_queues_allocate_nothing_once_warm() {
    let (pool, mut scheduler) = pool(2);
    let cold = scheduler.waiting_capacity();
    // Lingering for the whole test: every tick uses one made-up instant, before the linger is up.
    scheduler.policy_mut().batch_linger = Duration::from_secs(1);
    let now = Instant::now();
    let batch = pool.submit(
        Submission::new(Profile::write_batched(), "batch")
            .with_key(9)
            .with_max_batch_size(3),
    );
    let mut warm = 0;
    for round in 1..=20 {
        // Three come on odd rounds and one on even, so one is left behind every other tick.
        let fresh: Vec<Ticket<'_, Req, Res>> = (0..if round % 2 == 1 { 3 } else { 1 })
            .map(|_| pool.submit(Submission::new(Profile::write(), "unshared")))
            .collect();
        let dispatches = tick(&mut scheduler, now);
        assert_eq!(dispatches.len(), 2, "the batch lingers; two behind it go");
        for dispatch in &dispatches {
            pool.complete(dispatch);
        }
        drop(fresh);
        if round == 2 {
            warm = scheduler.waiting_capacity();
        }
    }
    assert_eq!(batch.state(), State::Scheduled, "lingering throughout");
    assert_ne!(warm, 0);
    assert_eq!(
        scheduler.waiting_capacity(),
        warm,
        "a warm scheduler allocates nothing"
    );
    assert_eq!(
        warm, cold,
        "and is the cold one: the room is there from the start"
    );
}

/// Linger and starvation timeout count from the tick that attaches the request, not from its
/// submission: each deadline here is the attaching tick's `now`, which is made up, plus the linger
/// or the starvation timeout, whenever the request was submitted.
#[test]
fn next_is_the_earliest_of_the_linger_expiry_and_the_starvation_deadline() {
    let (pool, mut scheduler) = pool(1);
    let linger = Duration::from_millis(10);
    scheduler.policy_mut().batch_linger = linger;
    let starvation_timeout = scheduler.policy().starvation_timeout;
    assert!(linger < starvation_timeout);
    let now = Instant::now();
    let busy = pool.submit(Submission::new(Profile::write(), "busy"));
    let running = tick(&mut scheduler, now);
    assert_eq!(running.len(), 1);

    let background = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Background),
        "background",
    ));
    let attached_at = now + Duration::from_millis(1);
    let (ticked, dispatches) = timed(&mut scheduler, attached_at);
    assert!(dispatches.is_empty(), "no slot");
    assert_eq!(
        ticked.wake_at,
        Some(attached_at + starvation_timeout),
        "next is the starvation deadline, from the tick that attached it"
    );

    let batch = pool.submit(
        Submission::new(Profile::write_batched(), "batch")
            .with_key(9)
            .with_max_batch_size(3),
    );
    let batched = attached_at + Duration::from_millis(1);
    let (ticked, dispatches) = timed(&mut scheduler, batched);
    assert!(dispatches.is_empty());
    assert_eq!(
        ticked.wake_at,
        Some(batched + linger),
        "the linger expires first"
    );

    pool.complete(&running[0]);
    let (ticked, dispatches) = timed(&mut scheduler, batched + linger);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(
        dispatches[0].leader,
        batch.index(),
        "interactive, linger up, starvation timeout not yet out"
    );
    assert_eq!(
        ticked.wake_at,
        Some(attached_at + starvation_timeout),
        "back to the starvation deadline"
    );
    assert_eq!(busy.state(), State::Done);

    pool.complete(&dispatches[0]);
    let (ticked, dispatches) = timed(&mut scheduler, batched + linger);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, background.index());
    assert_eq!(ticked.wake_at, None, "nothing timed is left");
}

#[test]
fn drain_timeout_sends_the_exclusive_job_beside_a_straggler() {
    let (pool, mut scheduler) = pool(2);
    let drain_timeout = Duration::from_millis(10);
    scheduler.policy_mut().drain_timeout = drain_timeout;
    let now = Instant::now();
    let straggler = pool.submit(Submission::new(Profile::write(), "slow"));
    let running = tick(&mut scheduler, now);
    assert_eq!(running.len(), 1);

    let exclusive = pool.submit(Submission::new(EXCLUSIVE, "migrate"));
    let (ticked, dispatches) = timed(&mut scheduler, now);
    assert!(dispatches.is_empty(), "waiting for the drain");
    assert_eq!(pool.status().exclusive(), ExclusiveState::Draining);
    assert_eq!(
        ticked.wake_at,
        Some(now + drain_timeout),
        "the drain started at `now`"
    );

    let (ticked, dispatches) = timed(&mut scheduler, now + drain_timeout / 2);
    assert!(dispatches.is_empty(), "still waiting");
    assert_eq!(ticked.wake_at, Some(now + drain_timeout));

    let (ticked, dispatches) = timed(&mut scheduler, now + drain_timeout);
    assert_eq!(dispatches.len(), 1, "the drain timeout is out: it goes");
    assert!(dispatches[0].exclusive);
    assert_eq!(dispatches[0].leader, exclusive.index());
    assert_eq!(pool.status().exclusive(), ExclusiveState::Held);
    assert_eq!(pool.status().busy(), 1, "beside the straggler");
    assert_eq!(ticked.wake_at, None);
    assert_eq!(straggler.state(), State::Scheduled);

    pool.complete(&running[0]);
    pool.complete(&dispatches[0]);
    assert_eq!(pool.status().exclusive(), ExclusiveState::Open);
    tick(&mut scheduler, now + drain_timeout);
    assert_eq!(
        (straggler.state(), exclusive.state()),
        (State::Done, State::Done)
    );
}

#[test]
fn an_exclusive_job_with_endless_drain_timeout_reports_no_deadline() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let _busy = pool.submit(Submission::new(Profile::write(), "busy"));
    assert_eq!(tick(&mut scheduler, now).len(), 1);
    let _exclusive = pool.submit(Submission::new(EXCLUSIVE, "migrate"));
    let (ticked, dispatches) = timed(&mut scheduler, now);
    assert!(dispatches.is_empty());
    assert_eq!(
        ticked.wake_at, None,
        "a completion will notify the scheduler"
    );
    let (ticked, dispatches) = timed(&mut scheduler, now + Duration::from_secs(3600));
    assert!(dispatches.is_empty(), "still waiting for the drain");
    assert_eq!(ticked.wake_at, None);
}

#[test]
fn background_work_with_endless_starvation_timeout_reports_no_deadline() {
    let (pool, mut scheduler) = pool(1);
    scheduler.policy_mut().starvation_timeout = Duration::MAX;
    let now = Instant::now();
    let _busy = pool.submit(Submission::new(Profile::write(), "busy"));
    assert_eq!(tick(&mut scheduler, now).len(), 1);
    let _background = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Background),
        "background",
    ));
    let (ticked, dispatches) = timed(&mut scheduler, now);
    assert!(dispatches.is_empty(), "no slot");
    assert_eq!(
        ticked.wake_at, None,
        "a starvation timeout that never runs out names no moment to wake at"
    );
}

/// A tick whose clock counts its reads: what it dispatched, and how many reads.
fn counted<Req, Res>(scheduler: &mut Scheduler<Req, Res>, now: Instant) -> (Vec<Dispatch>, usize) {
    let mut reads = 0;
    let mut dispatches = Vec::new();
    scheduler.tick(
        || {
            reads += 1;
            now
        },
        &mut |dispatch| dispatches.push(dispatch),
    );
    (dispatches, reads)
}

#[test]
fn a_tick_reads_the_clock_only_for_what_is_timed() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    assert_eq!(
        counted(&mut scheduler, now).1,
        0,
        "an idle tick reads nothing"
    );

    // Unkeyed interactive writes: attached, sent, retired and sent again, untimed.
    let a = pool.submit(Submission::new(Profile::write(), "a"));
    let b = pool.submit(Submission::new(Profile::write(), "b"));
    let (dispatches, reads) = counted(&mut scheduler, now);
    assert_eq!((dispatches.len(), reads), (1, 0), "one slot, and no clock");
    pool.complete(&dispatches[0]);
    let (dispatches, reads) = counted(&mut scheduler, now);
    assert_eq!((dispatches.len(), reads), (1, 0), "a retired, b sent");
    assert_eq!(a.state(), State::Done);
    pool.complete(&dispatches[0]);
    assert_eq!(counted(&mut scheduler, now), (Vec::new(), 0));
    assert_eq!(b.state(), State::Done);

    // A keyed read is stamped as it starts, for the coalesce window; a follower joining in flight
    // reads the same stamp's clock once more, in its own tick.
    let leader = pool.submit(Submission::new(Profile::read(), "row").with_key(7));
    let (running, reads) = counted(&mut scheduler, now);
    assert_eq!((running.len(), reads), (1, 1), "stamped once");
    let follower = pool.submit(Submission::new(Profile::read(), "row").with_key(7));
    let (dispatches, reads) = counted(&mut scheduler, now);
    assert_eq!((dispatches.len(), reads), (0, 1), "the coalesce window");
    assert_eq!(follower.request().role(), Role::Follower);

    // Background work waiting for a slot: its starvation timeout is timed, once a tick however many
    // decisions use it.
    let _background = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Background),
        "later",
    ));
    let (dispatches, reads) = counted(&mut scheduler, now);
    assert_eq!(
        (dispatches.len(), reads),
        (0, 1),
        "starvation timeout, read once"
    );

    pool.complete(&running[0]);
    let (dispatches, _) = counted(&mut scheduler, now);
    assert_eq!(
        dispatches.len(),
        1,
        "the background write, now there is room"
    );
    assert_eq!(
        (leader.state(), follower.state()),
        (State::Done, State::Done)
    );
    pool.complete(&dispatches[0]);
    counted(&mut scheduler, now);
}

/// Background work and lingering batches are timed from the tick that attaches them, which reads
/// its clock once however many it attaches; the work beside them that needs no time costs nothing
/// more. The linger and the starvation timeout count from that tick's instant.
#[test]
fn timed_work_is_stamped_by_the_tick_that_attaches_it_with_one_read() {
    let (pool, mut scheduler) = pool(1);
    let linger = Duration::from_millis(5);
    scheduler.policy_mut().batch_linger = linger;
    let starvation_timeout = scheduler.policy().starvation_timeout;
    let now = Instant::now();
    let _busy = pool.submit(Submission::new(Profile::write(), "busy"));
    let (running, reads) = counted(&mut scheduler, now);
    assert_eq!(
        (running.len(), reads),
        (1, 0),
        "untimed, even with a linger set"
    );

    let background = Submission::new(
        Profile::write().with_priority(Priority::Background),
        "later",
    );
    let _later: Vec<Ticket<'_, Req, Res>> = (0..3).map(|_| pool.submit(background)).collect();
    let rows = Submission::new(Profile::write_batched(), "rows")
        .with_key(9)
        .with_max_batch_size(4);
    let _rows: Vec<Ticket<'_, Req, Res>> = (0..2).map(|_| pool.submit(rows)).collect();
    let _plain = pool.submit(Submission::new(Profile::write(), "plain"));
    let attached_at = now + Duration::from_millis(1);
    let mut reads = 0;
    let ticked = scheduler.tick(
        || {
            reads += 1;
            attached_at
        },
        &mut |_| panic!("no slot"),
    );
    assert_eq!(reads, 1, "three background groups and a batch: one read");
    assert_eq!(
        ticked.wake_at,
        Some(attached_at + linger),
        "the linger is up first, counted from the attaching tick"
    );
    // The linger runs out: the batch no longer lingers, though it still has no slot, and the
    // starvation timeout is what is timed now, from the same tick.
    let (ticked, dispatches) = timed(&mut scheduler, attached_at + linger);
    assert!(dispatches.is_empty(), "no slot");
    assert_eq!(ticked.wake_at, Some(attached_at + starvation_timeout));
    pool.complete(&running[0]);
}

/// Best-effort work needs no time, so it is attached untimed. Promoted to background while it
/// waits, here behind a drain, it counts its starvation timeout from the tick that moves it.
#[test]
fn work_promoted_to_background_counts_its_starvation_timeout_from_the_tick_that_moves_it() {
    let (pool, mut scheduler) = pool(1);
    let starvation_timeout = scheduler.policy().starvation_timeout;
    let now = Instant::now();
    let _busy = pool.submit(Submission::new(Profile::write(), "busy"));
    let running = tick(&mut scheduler, now);
    assert_eq!(running.len(), 1);
    // An exclusive job starts the drain and waits for it, for ever by default; the
    // best-effort write behind it waits too, untimed.
    let _exclusive = pool.submit(Submission::new(EXCLUSIVE, "migrate"));
    let low = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::BestEffort),
        "low",
    ));
    let (ticked, dispatches) = counted_timed(&mut scheduler, now);
    assert!(dispatches.is_empty());
    assert_eq!(pool.status().exclusive(), ExclusiveState::Draining);
    assert_eq!(low.state(), State::Scheduled, "waiting behind the drain");
    assert_eq!(ticked.wake_at, None, "nothing timed");

    low.promote(Priority::Background);
    let moved = now + Duration::from_millis(3);
    let (ticked, dispatches) = counted_timed(&mut scheduler, moved);
    assert!(dispatches.is_empty(), "still draining");
    assert_eq!(
        ticked.wake_at,
        Some(moved + starvation_timeout),
        "background now, from the tick that moved it"
    );
    let (ticked, _) = counted_timed(&mut scheduler, moved + starvation_timeout / 2);
    assert_eq!(
        ticked.wake_at,
        Some(moved + starvation_timeout),
        "and not again"
    );
    pool.complete(&running[0]);
}

/// A batch attached while the policy let no batches linger was not stamped, so it does not linger
/// for a linger set later: it goes as soon as there is a slot.
#[test]
fn a_batch_attached_while_the_policy_let_none_linger_does_not_linger_for_a_linger_set_since() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let _busy = pool.submit(Submission::new(Profile::write(), "busy"));
    let running = tick(&mut scheduler, now);
    let rows = pool.submit(
        Submission::new(Profile::write_batched(), "rows")
            .with_key(9)
            .with_max_batch_size(4),
    );
    let (dispatches, reads) = counted(&mut scheduler, now);
    assert_eq!((dispatches.len(), reads), (0, 0), "no linger, no stamp");
    scheduler.policy_mut().batch_linger = Duration::from_secs(1);
    pool.complete(&running[0]);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1, "it does not linger");
    assert_eq!(dispatches[0].leader, rows.index());
    pool.complete(&dispatches[0]);
}

/// `timed`, through a function clock, as the drivers pass it.
fn counted_timed<Req, Res>(
    scheduler: &mut Scheduler<Req, Res>,
    now: Instant,
) -> (Tick, Vec<Dispatch>) {
    let mut dispatches = Vec::new();
    let ticked = scheduler.tick(|| now, &mut |dispatch| dispatches.push(dispatch));
    (ticked, dispatches)
}

/// A tick takes at most a ring's capacity from each ring: all it can hold, so every ring is
/// swept every tick, but a ring refilled while the tick runs is not followed for ever. What
/// is left waits for the next tick, which the park state makes sure of.
#[test]
fn a_tick_takes_at_most_a_ring_from_each_ring_and_notifies_the_scheduler_for_the_rest() {
    const N: u16 = 4;
    let (pool, mut scheduler) = Pool::<Req, Res>::new(N, N, Policy::for_slots(N));
    let now = Instant::now();
    let queue = &pool.shared().queue;
    let ring = queue.ring(Priority::Background);
    let capacity = ring.capacity();
    // A ring full of entries that outlived their requests: the first index, at a generation it
    // never had.
    let stale = Entry {
        index: 1,
        generation: u16::MAX,
    };
    for _ in 0..capacity {
        queue.push(Priority::Background, stale);
    }
    let background = Submission::new(Profile::write().with_priority(Priority::Background), "work");
    thread::scope(|scope| {
        // Two more find it full, and wait for the scheduler to make room as it pops.
        let submitters: Vec<_> = (0..2)
            .map(|_| scope.spawn(|| pool.submit(background)))
            .collect();
        while queue.stalls() < 2 {
            thread::yield_now();
        }
        assert!(tick(&mut scheduler, now).is_empty(), "nothing live in it");
        // Each pushes once the tick has made room: while it runs, or as soon after as the
        // system gives its thread a processor.
        let tickets: Vec<Ticket<'_, Req, Res>> = submitters
            .into_iter()
            .map(|submitter| submitter.join().unwrap())
            .collect();
        assert_eq!(
            ring.len(),
            2,
            "a ring's worth taken and no more: the two pushed as the tick made room are left"
        );
        assert!(!scheduler.try_park(), "notified: there is more to take");
        let dispatches = tick(&mut scheduler, now);
        assert_eq!(dispatches.len(), 2, "the next tick takes them");
        assert!(queue.is_empty());
        for dispatch in &dispatches {
            pool.complete(dispatch);
        }
        assert!(tick(&mut scheduler, now).is_empty());
        assert!(scheduler.try_park(), "nothing more: it may sleep");
        assert!(tickets.iter().all(|ticket| ticket.state() == State::Done));
    });
}

/// A request promoted twice leaves a stale entry in each ring below the one that has it. The
/// tick sweeps them all, every tick, however many live entries the rings above hold, so they
/// never build up: a lower ring that filled with them would stall its next push, and for ever
/// if the push came from a runner inline on the scheduler's own thread.
#[test]
fn stale_entries_of_requests_promoted_twice_are_swept_every_tick() {
    const N: u16 = 4;
    let (pool, mut scheduler) = Pool::<Req, Res>::new(N, N, Policy::for_slots(N));
    let now = Instant::now();
    let background = Submission::new(Profile::write().with_priority(Priority::Background), "work");
    let queue = &pool.shared().queue;
    for _round in 0..3 {
        let tickets: Vec<Ticket<'_, Req, Res>> = (0..N).map(|_| pool.submit(background)).collect();
        for ticket in &tickets {
            ticket.promote(Priority::Interactive);
            ticket.promote(Priority::Critical);
        }
        assert_eq!(queue.len(), 3 * usize::from(N), "one entry in each ring");
        let dispatches = tick(&mut scheduler, now);
        assert_eq!(
            dispatches.len(),
            usize::from(N),
            "every request goes, at critical"
        );
        assert!(queue.is_empty(), "the stale entries went with them");
        for dispatch in &dispatches {
            pool.complete(dispatch);
        }
        assert!(tick(&mut scheduler, now).is_empty());
        assert!(tickets.iter().all(|ticket| ticket.state() == State::Done));
    }
    assert_eq!(queue.stalls(), 0, "no push ever found a ring full");
}

/// The same, with a runner inline in dispatch that submits a background follow-up on the
/// scheduler's own thread, in rounds that overlap. Were the stale entries left to build up, the
/// follow-up would find the background ring full and wait for its one consumer, the thread it
/// runs on, and the tick would never return.
#[test]
fn a_runner_inline_in_dispatch_that_submits_finds_room_in_its_ring() {
    let (done_tx, done_rx) = std::sync::mpsc::channel::<String>();
    let worker = thread::spawn(move || {
        const N: u16 = 4;
        let (pool, mut scheduler) = Pool::<Req, Res>::new(N, N, Policy::for_slots(N));
        let now = Instant::now();
        let background =
            Submission::new(Profile::write().with_priority(Priority::Background), "work");
        let follow_up = core::cell::Cell::new(false);
        let mut previous: Vec<Ticket<'_, Req, Res>> = Vec::new();
        for round in 0..4 {
            // Last round's tickets go now; this round's tick finishes their requests.
            previous.clear();
            let tickets: Vec<Ticket<'_, Req, Res>> =
                (0..N / 2).map(|_| pool.submit(background)).collect();
            for ticket in &tickets {
                ticket.promote(Priority::Interactive);
                ticket.promote(Priority::Critical);
            }
            // Only once the ring would have filled, had the stale entries been left: a
            // follow-up holds its index until the next tick rejects it, and the pool has four.
            follow_up.set(round == 3);
            let ring = pool.shared().queue.ring(Priority::Background);
            done_tx
                .send(format!(
                    "round {round}: background ring {} of {} before its tick",
                    ring.len(),
                    ring.capacity()
                ))
                .unwrap();
            let mut followed: Vec<Ticket<'_, Req, Res>> = Vec::new();
            scheduler.tick(now, &mut |dispatch| {
                for member in pool.members(&dispatch) {
                    let _ = pool.payload(member);
                    let _ = pool.respond(member, 1);
                }
                pool.complete(&dispatch);
                if follow_up.get() {
                    followed.push(pool.submit(background));
                }
            });
            drop(followed);
            previous = tickets;
        }
        drop(previous);
        while !(scheduler.tick(now, &mut |d| pool.complete(&d)).dispatched == 0
            && scheduler.try_park())
        {}
        assert_eq!(
            pool.shared().queue.stalls(),
            0,
            "no push ever found a ring full"
        );
        done_tx.send("finished".into()).unwrap();
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut log = Vec::new();
    loop {
        match done_rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(line) if line == "finished" => break,
            Ok(line) => log.push(line),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                panic!("the scenario panicked:\n{}", log.join("\n"))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!(
                "the tick never returned: its runner waits on a full ring for the tick\n{}",
                log.join("\n")
            ),
        }
    }
    worker.join().unwrap();
}

#[test]
fn a_tick_ends_under_a_flood_of_requests_submitted_and_dropped() {
    let (pool, mut scheduler) = pool(2);
    let stop = AtomicBool::new(false);
    let (pool, stop) = (&pool, &stop);
    thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    drop(pool.submit(Submission::new(Profile::write(), "flood")));
                }
            });
        }
        // Each tick returns, however fast the flood refills what it frees.
        let deadline = Instant::now() + Duration::from_secs(if cfg!(miri) { 600 } else { 10 });
        for _ in 0..if cfg!(miri) { 3 } else { 200 } {
            for dispatch in tick(&mut scheduler, Instant::now()) {
                pool.complete(&dispatch);
            }
            assert!(Instant::now() < deadline, "ticks did not end");
        }
        stop.store(true, Ordering::Relaxed);
    });
    while !(tick(&mut scheduler, Instant::now()).is_empty() && scheduler.try_park()) {}
    assert_eq!(pool.status().busy(), 0);
    assert!(pool.shared().queue.is_empty());
}

/// A runner the system takes off its processor half way through putting its group where the
/// scheduler finds it has put nothing yet, and holds up nobody: a group completed beside it is
/// retired without it, and its request's place in the table comes back. The groups went in a
/// ring once, where that runner held the front and everything completed behind it until it
/// ran again; with tasks acquiring a few slots in a loop the table filled with finished
/// requests, and the next caller was told `Full`.
#[test]
fn a_completion_caught_half_way_holds_up_no_other() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let a = pool.submit(Submission::new(Profile::write(), "work"));
    let b = pool.submit(Submission::new(Profile::write(), "work"));
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 2);
    let (caught, done) = if dispatches[0].leader == a.index() {
        (&a, &b)
    } else {
        (&b, &a)
    };
    // The first group's runner has seen the other's group on top and written its place, and
    // not yet put its own on.
    pool.complete(&dispatches[1]);
    pool.shared()
        .retired
        .begin_push(usize::from(dispatches[0].group));
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(done.state(), State::Done, "retired past the one caught");
    assert_eq!(caught.state(), State::Scheduled, "which is not over yet");
    // It runs again.
    pool.complete(&dispatches[0]);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(caught.state(), State::Done);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn open_ended_holds_are_rejected_by_the_default_policy() {
    let (pool, mut scheduler) = pool(2);
    let feed = Profile::new(
        Access::Read,
        Hold::OpenEnded,
        Sharing::Coalesce,
        Priority::Interactive,
    );
    let ticket = pool.submit(Submission::new(feed, "work"));
    assert!(tick(&mut scheduler, Instant::now()).is_empty());
    assert_eq!(ticket.state(), State::Rejected);
}

#[test]
fn the_pool_fills_and_frees() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(1, 2, Policy::for_slots(1));
    let a = pool.submit(Submission::new(Profile::write(), "work"));
    let b = pool.submit(Submission::new(Profile::write(), "work"));
    // No room for a third: its ticket names no request, and says so however often it is
    // polled.
    let mut full = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Background),
        "back",
    ));
    assert_eq!(full.index(), 0);
    assert_eq!(full.state(), State::Rejected);
    assert_eq!(full.profile().priority(), Priority::Background);
    full.promote(Priority::Critical);
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(full.poll(&mut cx), Poll::Ready(Outcome::Full));
    assert_eq!(full.poll(&mut cx), Poll::Ready(Outcome::Full), "and again");
    assert_eq!(
        full.profile().priority(),
        Priority::Background,
        "as submitted"
    );
    // A follower of it has no response to come either, and takes nothing.
    let mut follower = pool.follow(&full);
    assert_eq!(follower.index(), 0);
    assert_eq!(follower.profile().priority(), Priority::Background);
    assert_eq!(follower.poll(&mut cx), Poll::Ready(Outcome::Full));
    drop((follower, full));
    let dispatches = tick(&mut scheduler, Instant::now());
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, Instant::now());
    drop(a);
    assert_ne!(
        pool.submit(Submission::new(Profile::write(), "work"))
            .index(),
        0,
        "room again"
    );
    drop(b);
}

#[test]
fn the_payload_of_a_submission_the_pool_has_no_room_for_is_dropped_as_it_is_submitted() {
    let (pool, _scheduler) = Pool::<Arc<()>, Res>::new(1, 1, Policy::for_slots(1));
    let payload = Arc::new(());
    let held = pool.submit(Submission::new(Profile::write(), Arc::clone(&payload)));
    assert_eq!(Arc::strong_count(&payload), 2);
    let full = pool.submit(Submission::new(Profile::write(), Arc::clone(&payload)));
    assert_eq!(full.index(), 0);
    assert_eq!(Arc::strong_count(&payload), 2, "not kept by the ticket");
    let entered = pool.enter(Submission::new(Profile::write(), Arc::clone(&payload)));
    assert!(entered.is_full());
    assert_eq!(Arc::strong_count(&payload), 2, "nor by an entry");
    drop((full, entered, held));
}

struct Counter(AtomicUsize);

impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}

#[test]
fn a_ticket_wakes_its_waker_once_when_finished() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&counter));
    let mut cx = Context::from_waker(&waker);
    let mut ticket = pool.submit(Submission::new(Profile::write(), "work"));
    assert!(Pin::new(&mut ticket).poll(&mut cx).is_pending());
    assert!(
        Pin::new(&mut ticket).poll(&mut cx).is_pending(),
        "registering again is free"
    );
    let dispatches = tick(&mut scheduler, now);
    assert!(
        Pin::new(&mut ticket).poll(&mut cx).is_pending(),
        "under way"
    );
    assert_eq!(counter.0.load(Ordering::Acquire), 0);
    assert_eq!(pool.respond(dispatches[0].leader, 7), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(counter.0.load(Ordering::Acquire), 1, "woken when finished");
    assert_eq!(
        Arc::strong_count(&counter),
        3,
        "woken by reference: the slot keeps its clone"
    );
    assert_eq!(responded(Pin::new(&mut ticket).poll(&mut cx)), Some(7));
    assert_eq!(counter.0.load(Ordering::Acquire), 1);
    assert_eq!(
        responded(Pin::new(&mut ticket).poll(&mut cx)),
        Some(7),
        "the response stays put: polling again reads it again"
    );
    drop(ticket);
    assert_eq!(
        Arc::strong_count(&counter),
        2,
        "taken out and dropped as the index is freed"
    );
}

/// A waker is kept across the polls of one ticket and woken in place, and goes as the index is
/// freed, whoever frees it: the last reader out, or the scheduler finishing a request whose
/// caller gave up, which wakes nobody. The next claimer of the index, the same task or another,
/// registers afresh.
#[test]
fn a_waker_is_kept_for_its_ticket_and_dropped_as_the_index_is_freed() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let first = Arc::new(Counter(AtomicUsize::new(0)));
    let first_waker = std::task::Waker::from(Arc::clone(&first));
    let second = Arc::new(Counter(AtomicUsize::new(0)));
    let second_waker = std::task::Waker::from(Arc::clone(&second));
    let woken = |counter: &Counter| counter.0.load(Ordering::Acquire);
    let round = |waker: &std::task::Waker, scheduler: &mut Scheduler<Req, Res>| {
        let mut ticket = pool.submit(Submission::new(Profile::write(), "work"));
        let index = ticket.index();
        assert!(ticket.poll(&mut Context::from_waker(waker)).is_pending());
        assert!(
            ticket.poll(&mut Context::from_waker(waker)).is_pending(),
            "registered once"
        );
        let dispatches = tick(scheduler, now);
        assert_eq!(pool.respond(dispatches[0].leader, 7), Ok(()));
        pool.complete(&dispatches[0]);
        tick(scheduler, now);
        assert_eq!(
            responded(ticket.poll(&mut Context::from_waker(waker))),
            Some(7)
        );
        drop(ticket);
        index
    };
    let index = round(&first_waker, &mut scheduler);
    assert_eq!(
        (woken(&first), Arc::strong_count(&first)),
        (1, 2),
        "woken once, in place, and dropped as the index was freed"
    );
    assert_eq!(
        round(&first_waker, &mut scheduler),
        index,
        "the same thread claims the same index"
    );
    assert_eq!((woken(&first), Arc::strong_count(&first)), (2, 2));
    assert_eq!(round(&second_waker, &mut scheduler), index);
    assert_eq!(
        (woken(&first), Arc::strong_count(&first)),
        (2, 2),
        "not the first's"
    );
    assert_eq!((woken(&second), Arc::strong_count(&second)), (1, 2));

    // A caller that gives up before the finish: the scheduler frees the index, and drops the
    // waker as it does, without waking it.
    let mut ticket = pool.submit(Submission::new(Profile::write(), "work"));
    assert!(
        ticket
            .poll(&mut Context::from_waker(&second_waker))
            .is_pending()
    );
    let dispatches = tick(&mut scheduler, now);
    drop(ticket);
    assert_eq!(Arc::strong_count(&second), 3, "kept until the finish");
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(
        (woken(&second), Arc::strong_count(&second)),
        (1, 2),
        "the caller gave up: dropped, not woken"
    );
    assert!(!pool.shared().requests.is_claimed(index));
}

/// A request that finishes before its first poll wakes nobody: the task the index served
/// before had its waker taken out as the index was freed. (A waker kept from one claim to
/// the next would wake that task, spuriously.)
#[test]
fn a_finish_before_the_first_poll_wakes_nobody() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let previous = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&previous));
    let run = |scheduler: &mut Scheduler<Req, Res>| {
        let dispatches = tick(scheduler, now);
        for dispatch in &dispatches {
            assert_eq!(pool.respond(dispatch.leader, 1), Ok(()));
            pool.complete(dispatch);
        }
        tick(scheduler, now);
    };
    let mut ticket = pool.submit(Submission::new(Profile::write(), "one"));
    let index = ticket.index();
    assert!(ticket.poll(&mut Context::from_waker(&waker)).is_pending());
    run(&mut scheduler);
    assert_eq!(
        responded(ticket.poll(&mut Context::from_waker(&waker))),
        Some(1)
    );
    drop(ticket);
    assert_eq!(previous.0.load(Ordering::Acquire), 1);
    // Another task submits, and its request finishes before it polls.
    let ticket = pool.submit(Submission::new(Profile::write(), "two"));
    assert_eq!(ticket.index(), index, "the same index");
    run(&mut scheduler);
    assert_eq!(ticket.state(), State::Done);
    assert_eq!(
        previous.0.load(Ordering::Acquire),
        1,
        "the previous task is not woken for another's request"
    );
    drop(ticket);
}

#[test]
fn a_rejection_wakes_too() {
    let (pool, mut scheduler) = pool(1);
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&counter));
    let mut cx = Context::from_waker(&waker);
    let feed = Profile::new(
        Access::Read,
        Hold::OpenEnded,
        Sharing::Unshared,
        Priority::Interactive,
    );
    let mut ticket = pool.submit(Submission::new(feed, "work"));
    assert!(Pin::new(&mut ticket).poll(&mut cx).is_pending());
    tick(&mut scheduler, Instant::now());
    assert_eq!(counter.0.load(Ordering::Acquire), 1);
    assert_eq!(
        Pin::new(&mut ticket).poll(&mut cx),
        Poll::Ready(Outcome::Rejected)
    );
}

#[test]
fn a_caller_sees_the_finish_as_one_step_and_one_wake() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&counter));
    let mut ticket = pool.submit(Submission::new(Profile::write(), "work"));
    let index = ticket.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(pool.respond(index, 7), Ok(()));
    assert!(
        ticket.poll(&mut Context::from_waker(&waker)).is_pending(),
        "registered, and finished as its runner completes the group"
    );
    let word = ticket.request();
    let mut seen = vec![ticket.state()];
    let completed = AtomicBool::new(false);
    thread::scope(|scope| {
        // The caller polls all through the completion that finishes it, noting each state it
        // reads.
        scope.spawn(|| {
            let mut cx = Context::from_waker(&waker);
            loop {
                let over = completed.load(Ordering::Acquire);
                let _ = ticket.poll(&mut cx);
                let state = ticket.state();
                if seen.last() != Some(&state) {
                    seen.push(state);
                }
                if over {
                    break;
                }
                thread::yield_now();
            }
        });
        pool.complete(&dispatches[0]);
        completed.store(true, Ordering::Release);
    });
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(seen, [State::Scheduled, State::Done], "nothing between");
    // One wake, since each poll finds its own waker registered, as `will_wake` says. Miri does
    // not promise one address per vtable, so `will_wake` says no there, and each poll registers
    // afresh, as for another task: one that finds the finisher mid-wake wakes itself as well.
    let wakes = counter.0.load(Ordering::Acquire);
    if cfg!(miri) {
        assert!(wakes >= 1, "and a wake");
    } else {
        assert_eq!(wakes, 1, "and one wake");
    }
    assert_eq!(ticket.request(), word, "the request word never moved");
    assert_eq!(
        readers(&pool, index),
        Readers {
            count: 1,
            finished: true
        },
        "one bit of the reader word did"
    );
}

#[test]
fn the_runner_takes_each_members_payload_once() {
    let (pool, mut scheduler) = pool(1);
    let write = Submission::new(Profile::write_batched(), "").with_key(9);
    let tickets: Vec<Ticket<'_, Req, Res>> = ["one", "two", "three"]
        .into_iter()
        .map(|name| {
            pool.submit(Submission {
                payload: name,
                ..write
            })
        })
        .collect();
    let dispatches = tick(&mut scheduler, Instant::now());
    assert_eq!(dispatches.len(), 1);
    assert_eq!(pool.members(&dispatches[0]).count(), 3);
    let payloads: Vec<Option<Req>> = pool
        .members(&dispatches[0])
        .map(|member| pool.payload(member))
        .collect();
    assert_eq!(payloads, vec![Some("one"), Some("two"), Some("three")]);
    assert_eq!(
        pool.payload(tickets[0].index()),
        None,
        "taken: the cell is empty"
    );
}

#[test]
fn responses_reach_callers_as_done() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::write(), "work"));
    assert!(ticket.poll(&mut cx).is_pending());
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(pool.respond(dispatches[0].leader, 42), Ok(()));
    assert_eq!(
        pool.respond(dispatches[0].leader, 43),
        Err(43),
        "one response per request"
    );
    assert!(
        ticket.poll(&mut cx).is_pending(),
        "responded to but not finished"
    );
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(ticket.poll(&mut cx)), Some(42));
}

#[test]
fn followers_read_the_leaders_response_in_place() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").with_key(7);
    let mut leader = pool.submit(read);
    let mut follower = pool.submit(read);
    let index = leader.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    let mut late = pool.submit(read);
    assert!(tick(&mut scheduler, now).is_empty(), "follows in flight");
    assert_eq!(late.request().role(), Role::Follower);
    assert_eq!(
        readers(&pool, index),
        Readers {
            count: 3,
            finished: false
        },
        "the leader's ticket and two followers"
    );
    assert_eq!(pool.respond(dispatches[0].leader, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(
        readers(&pool, index),
        Readers {
            count: 3,
            finished: true
        }
    );
    let Poll::Ready(Outcome::Done(a)) = leader.poll(&mut cx) else {
        panic!("responded to")
    };
    let Poll::Ready(Outcome::Done(b)) = follower.poll(&mut cx) else {
        panic!("the follower too")
    };
    let Poll::Ready(Outcome::Done(c)) = late.poll(&mut cx) else {
        panic!("and the one that joined in flight")
    };
    assert_eq!((*a, *b, *c), (42, 42, 42));
    assert!(
        ptr::eq(&*a, &*b) && ptr::eq(&*b, &*c),
        "one value, read by all three"
    );
    assert_eq!(
        readers(&pool, index).count,
        6,
        "three tickets' claims and three responses"
    );
    assert!(
        !pool.shared().requests.response(follower.index()).is_full(),
        "a follower's own cell holds nothing"
    );
    assert_eq!(
        readers(&pool, follower.index()),
        Readers {
            count: 1,
            finished: true
        },
        "and only its ticket reads it"
    );
}

#[test]
fn try_unwrap_takes_the_response_only_for_the_sole_reader() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").with_key(7);
    let mut leader = pool.submit(read);
    let mut follower = pool.submit(read);
    let index = leader.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(a)) = leader.poll(&mut cx) else {
        panic!("responded to")
    };
    let Poll::Ready(Outcome::Done(b)) = follower.poll(&mut cx) else {
        panic!("the follower too")
    };
    let b = b
        .try_unwrap()
        .expect_err("the leader's response and both tickets read it too");
    drop(a);
    drop(leader);
    let b = b
        .try_unwrap()
        .expect_err("the follower's ticket still reads it");
    drop(follower);
    assert!(pool.shared().requests.is_claimed(index));
    assert_eq!(b.try_unwrap(), Ok(42), "the sole reader takes it");
    assert!(
        !pool.shared().requests.is_claimed(index),
        "and frees the index"
    );
}

/// `try_unwrap` frees the index while it runs, and another thread claims it at once and has a
/// response written into the very cell the value came out of. Nothing of the response is borrowed
/// into the cell by then, so under Miri this is neither a protector violation nor a race.
#[test]
fn try_unwrap_frees_the_index_with_nothing_borrowed_from_the_cell() {
    let (pool, mut scheduler) = Pool::<(), Box<u64>>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::read(), ()));
    let index = ticket.index();
    let dispatches = tick(&mut scheduler, now);
    assert!(pool.respond(index, Box::new(7)).is_ok());
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(response)) = ticket.poll(&mut cx) else {
        panic!("responded to")
    };
    drop(ticket);
    thread::scope(|scope| {
        let pool = &pool;
        scope.spawn(move || {
            // The next claimer, as soon as there is room, and its runner responding into the
            // same cell.
            let next = loop {
                let next = pool.submit(Submission::new(Profile::read(), ()));
                if next.index() != 0 {
                    break next;
                }
                thread::yield_now();
            };
            assert_eq!(next.index(), index, "one index: the same cell");
            let dispatches = tick(&mut scheduler, now);
            assert!(pool.respond(index, Box::new(8)).is_ok());
            pool.complete(&dispatches[0]);
        });
        assert_eq!(response.try_unwrap().map(|value| *value), Ok(7));
    });
}

#[test]
fn a_follower_dropped_in_flight_leaves_the_count_exact() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").with_key(7);
    let mut leader = pool.submit(read);
    let follower = pool.submit(read);
    let (index, gone) = (leader.index(), follower.index());
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(readers(&pool, index).count, 2);
    drop(follower);
    assert_eq!(
        readers(&pool, index).count,
        2,
        "its claim on the leader is the scheduler's to leave"
    );
    assert_eq!(
        readers(&pool, gone),
        Readers {
            count: 0,
            finished: false
        }
    );
    assert!(
        pool.shared().requests.is_claimed(gone),
        "not finished: the scheduler frees it"
    );
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert!(
        !pool.shared().requests.is_claimed(gone),
        "freed at the finish, once"
    );
    assert_eq!(
        readers(&pool, index),
        Readers {
            count: 1,
            finished: true
        },
        "left on the follower's behalf"
    );
    assert_eq!(responded(leader.poll(&mut cx)), Some(42));
    drop(leader);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_leader_dropped_in_flight_leaves_its_response_to_its_followers() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").with_key(7);
    let leader = pool.submit(read);
    let mut follower = pool.submit(read);
    let index = leader.index();
    let dispatches = tick(&mut scheduler, now);
    drop(leader);
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert!(
        pool.shared().requests.is_claimed(index),
        "the follower still reads it"
    );
    let Poll::Ready(Outcome::Done(response)) = follower.poll(&mut cx) else {
        panic!("responded to")
    };
    assert_eq!(*response, 42);
    drop(follower);
    assert!(
        pool.shared().requests.is_claimed(index),
        "and so does the response"
    );
    drop(response);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the last reader out frees it"
    );
}

#[test]
fn the_index_is_freed_when_the_last_response_drops() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::write(), "work"));
    let index = ticket.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(first)) = ticket.poll(&mut cx) else {
        panic!("responded to")
    };
    let second = first.clone();
    let Poll::Ready(Outcome::Done(third)) = ticket.poll(&mut cx) else {
        panic!("polling again hands out another")
    };
    assert_eq!(
        readers(&pool, index),
        Readers {
            count: 4,
            finished: true
        }
    );
    drop(ticket);
    assert_eq!(readers(&pool, index).count, 3);
    assert!(pool.shared().requests.is_claimed(index));
    drop(first);
    drop(second);
    assert_eq!(
        readers(&pool, index),
        Readers {
            count: 1,
            finished: true
        }
    );
    assert_eq!(*third, 42);
    drop(third);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the last reader out frees it"
    );
    assert!(
        !pool.shared().requests.response(index).is_full(),
        "and drops the response"
    );
}

/// The ticket, a response and 2^17 - 1 clones of it: more readers than sixteen bits hold, none of
/// them forgotten, and as many as would have read as last out with a live response in the cell.
#[test]
#[cfg_attr(
    miri,
    ignore = "ten minutes of Miri for a count: the cell is freed the way a fan-out of two frees it"
)]
fn a_fan_out_past_sixteen_bits_keeps_its_response_and_frees_it_once() {
    let (pool, mut scheduler) = Pool::<(), Box<u64>>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::read(), ()));
    let index = ticket.index();
    let dispatches = tick(&mut scheduler, now);
    assert!(pool.respond(index, Box::new(7)).is_ok());
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(response)) = ticket.poll(&mut cx) else {
        panic!("responded to")
    };
    let clones: Vec<_> = (0..131_071).map(|_| response.clone()).collect();
    assert_eq!(ticket.state(), State::Done, "finished, whatever the count");
    drop(ticket);
    assert_eq!(**response, 7, "not freed by the ticket going");
    drop(clones);
    assert!(pool.shared().requests.is_claimed(index));
    assert_eq!(**response, 7, "nor by the clones");
    drop(response);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the last reader out frees it"
    );
}

/// 2^30 readers, the cheap way, of a request with one ticket and one response. A clone, a poll and
/// a follower are each rejected on the thread that asked, and leave the word as they found it.
#[test]
fn a_request_at_the_limit_rejects_readers_and_carries_on() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::write(), "work"));
    let index = ticket.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(response)) = ticket.poll(&mut cx) else {
        panic!("responded to")
    };
    let word = pool.shared().requests.get(index).readers();
    word.reset(LIMIT);
    word.finish();
    assert!(catch_unwind(AssertUnwindSafe(|| response.clone())).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| ticket.poll(&mut cx))).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| pool.follow(&ticket))).is_err());
    assert_eq!(
        readers(&pool, index),
        Readers {
            count: LIMIT,
            finished: true
        },
        "each took itself back"
    );
    word.reset(2);
    word.finish();
    assert_eq!(*response.clone(), 42, "and nothing else was any the worse");
    drop(ticket);
    drop(response);
    assert!(!pool.shared().requests.is_claimed(index));
}

/// A runner completes a group it has already completed, and someone completes a group that never
/// was. Only a build with no debug assertions gets past either. The second complete of a group
/// finds it over and gives nothing back: the slot and the weight went with the first, and the
/// group is where the scheduler finds it already. The made-up one finds wrong counts, still a
/// pool, and a scheduler that goes on.
#[test]
#[cfg(not(debug_assertions))] // a debug assertion catches it first
fn a_second_complete_is_nothing_and_a_made_up_one_is_wrong_counts_and_nothing_worse() {
    /// The pool status's weight field, full: thirty-one bits.
    const WEIGHT_ALL: u32 = (1 << 31) - 1;
    let best_effort = Priority::BestEffort;
    let now = Instant::now();
    {
        let (pool, mut scheduler) = pool(2);
        let ticket = pool.submit(Submission::new(Profile::write(), "work"));
        let dispatches = tick(&mut scheduler, now);
        pool.complete(&dispatches[0]);
        pool.complete(&dispatches[0]);
        assert_eq!(pool.status(), PoolStatus::new(2), "one slot back, not two");
        assert!(tick(&mut scheduler, now).is_empty());
        assert_eq!(ticket.state(), State::Done, "finished once");
        // Nor after the group is retired, while its index names no other.
        pool.complete(&dispatches[0]);
        assert_eq!(pool.status(), PoolStatus::new(2));
        assert!(tick(&mut scheduler, now).is_empty());
    }
    let (pool, mut scheduler) = pool(2);
    pool.complete(&Dispatch {
        group: 1,
        slot: 1,
        leader: 1,
        last: 1,
        exclusive: false,
        bypass: true,
    });
    assert_eq!(
        pool.status(),
        PoolStatus::of(0, u8::MAX, best_effort, ExclusiveState::Open, 2).with_weight(WEIGHT_ALL)
    );
    assert!(tick(&mut scheduler, now).is_empty());
}

/// A group completed under its runner: its members read no response, the runner's response lands
/// late in a cell that still holds readers, and its own complete comes second. Each value is
/// still dropped once, and each index freed once, with boxes in the cells to show it.
#[test]
#[cfg(not(debug_assertions))] // a debug assertion catches it first
fn a_complete_under_the_runner_finishes_early_and_frees_each_index_once() {
    let (pool, mut scheduler) = Pool::<Box<u64>, Box<u64>>::new(1, 2, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = || Submission::new(Profile::read(), Box::new(1)).with_key(7);
    let mut leader = pool.submit(read());
    let mut follower = pool.submit(read());
    let (first, second) = (leader.index(), follower.index());
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    pool.complete(&dispatches[0]);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(leader.state(), State::Done);
    assert!(matches!(
        leader.poll(&mut cx),
        Poll::Ready(Outcome::NoResponse)
    ));
    assert!(pool.respond(first, Box::new(9)).is_ok());
    let Poll::Ready(Outcome::Done(response)) = follower.poll(&mut cx) else {
        panic!("it reads the cell as it finds it")
    };
    assert_eq!(**response, 9);
    assert_eq!(pool.payload(first).as_deref(), Some(&1));
    pool.complete(&dispatches[0]);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(pool.status().floor(), Priority::BestEffort);
    drop(leader);
    assert_eq!(**response, 9);
    drop(follower);
    assert!(pool.shared().requests.is_claimed(first));
    assert!(!pool.shared().requests.is_claimed(second));
    drop(response);
    assert!(!pool.shared().requests.is_claimed(first));
    assert!(!pool.shared().requests.response(first).is_full());
    assert!(!pool.shared().requests.payload(second).is_full());
}

#[test]
fn a_follower_of_a_ticket_in_flight_resolves_with_its_response() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut a = pool.submit(Submission::new(Profile::write(), "work"));
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    let mut e = pool.follow(&a);
    assert_eq!(
        readers(&pool, a.index()).count,
        2,
        "the follower reads it from the start"
    );
    assert!(tick(&mut scheduler, now).is_empty(), "no group of its own");
    assert_eq!(e.request().role(), Role::Follower);
    assert_eq!(e.request().group(), a.request().group());
    assert_eq!(e.state(), State::Scheduled);
    assert_eq!(pool.respond(a.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(x)) = a.poll(&mut cx) else {
        panic!("responded to")
    };
    let Poll::Ready(Outcome::Done(y)) = e.poll(&mut cx) else {
        panic!("the follower too")
    };
    assert_eq!(*y, 42);
    assert!(ptr::eq(&*x, &*y), "an unshared write, shared all the same");
}

#[test]
fn a_follower_of_a_finished_ticket_resolves_at_once() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let a = pool.submit(Submission::new(Profile::write(), "work"));
    let index = a.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(a.state(), State::Done);
    let mut e = pool.follow(&a);
    assert!(
        tick(&mut scheduler, now).is_empty(),
        "no group: finished as it is attached"
    );
    assert_eq!(e.state(), State::Done);
    assert_eq!(responded(e.poll(&mut cx)), Some(42));
    drop(a);
    assert!(
        pool.shared().requests.is_claimed(index),
        "the follower still reads it"
    );
    drop(e);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_follower_of_a_follower_reads_the_leader() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").with_key(7);
    let leader = pool.submit(read);
    let follower = pool.submit(read);
    let index = leader.index();
    let dispatches = tick(&mut scheduler, now);
    let leader_of =
        |ticket: &Ticket<'_, Req, Res>| pool.shared().requests.get(ticket.index()).leader();
    let mut attached = pool.follow(&follower);
    assert_eq!(leader_of(&attached), index, "straight to the leader");
    assert_eq!(
        (
            readers(&pool, index).count,
            readers(&pool, follower.index()).count
        ),
        (3, 1)
    );
    // A follower of a follower not yet attached targets that follower, and follows it to the leader
    // when the scheduler attaches them both.
    let late = pool.submit(read);
    let mut following = pool.follow(&late);
    assert_eq!(leader_of(&following), late.index());
    assert_eq!(readers(&pool, late.index()).count, 2);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(late.request().role(), Role::Follower);
    assert_eq!(leader_of(&following), index, "followed");
    assert_eq!(
        (
            readers(&pool, index).count,
            readers(&pool, late.index()).count
        ),
        (5, 1),
        "the claim moved"
    );
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(attached.poll(&mut cx)), Some(42));
    assert_eq!(responded(following.poll(&mut cx)), Some(42));
}

/// A follower of a follower not yet attached targets that follower, not the request it names: the
/// scheduler moves that follower's claim as it attaches it, so what it named may be released under
/// a later add. The scheduler follows both to the leader, and a follower of the attached follower
/// goes straight there.
#[test]
fn a_follower_of_a_waiting_follower_targets_that_follower() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").with_key(7);
    let leader = pool.submit(read);
    let follower = pool.submit(read);
    let leader_of =
        |ticket: &Ticket<'_, Req, Res>| pool.shared().requests.get(ticket.index()).leader();
    let following = pool.follow(&follower);
    let mut second = pool.follow(&following);
    assert_eq!(leader_of(&following), follower.index());
    assert_eq!(
        leader_of(&second),
        following.index(),
        "that follower, not what it names"
    );
    assert_eq!(
        (
            readers(&pool, follower.index()).count,
            readers(&pool, following.index()).count
        ),
        (2, 2)
    );
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(
        (leader_of(&following), leader_of(&second)),
        (leader.index(), leader.index()),
        "both followed"
    );
    assert_eq!(
        (
            readers(&pool, leader.index()).count,
            readers(&pool, follower.index()).count,
            readers(&pool, following.index()).count
        ),
        (4, 1, 1),
        "the claims moved"
    );
    let mut third = pool.follow(&following);
    assert_eq!(leader_of(&third), leader.index(), "straight to the leader");
    drop(follower);
    assert_eq!(pool.respond(leader.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(second.poll(&mut cx)), Some(42));
    assert_eq!(responded(third.poll(&mut cx)), Some(42));
}

/// A follower of a follower not yet attached, of a request already done: the scheduler finishes
/// the first follower at once and follows the second through it to the cell it reads.
#[test]
fn a_follower_of_a_waiting_follower_of_a_finished_request_reads_the_response() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let leader = pool.submit(Submission::new(Profile::read(), "row"));
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(pool.respond(leader.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    let mut first = pool.follow(&leader);
    let mut second = pool.follow(&first);
    tick(&mut scheduler, now);
    assert_eq!(
        (
            responded(first.poll(&mut cx)),
            responded(second.poll(&mut cx))
        ),
        (Some(42), Some(42))
    );
    assert_eq!(
        (
            readers(&pool, leader.index()).count,
            readers(&pool, first.index()).count
        ),
        (3, 1),
        "the second's claim moved to the leader"
    );
}

/// The same with both followers taken while the group is in flight, and the group retired in the
/// tick that attaches them: retiring comes before attaching, so both find the leader done.
#[test]
fn a_follower_of_a_waiting_follower_of_a_group_that_retires_first_reads_the_response() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let leader = pool.submit(Submission::new(Profile::read(), "row"));
    let dispatches = tick(&mut scheduler, now);
    let mut first = pool.follow(&leader);
    let mut second = pool.follow(&first);
    assert_eq!(pool.respond(leader.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(
        (
            responded(first.poll(&mut cx)),
            responded(second.poll(&mut cx))
        ),
        (Some(42), Some(42))
    );
    let index = first.index();
    drop(first);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "nobody reads through it"
    );
    assert_eq!(responded(second.poll(&mut cx)), Some(42));
}

/// A follower of a follower not yet attached, whose ticket drops before the scheduler pops it: the
/// first follower is rejected, and the second still follows it to the cell it read.
#[test]
fn a_follower_of_a_follower_dropped_before_it_is_attached_reads_the_response() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let leader = pool.submit(Submission::new(Profile::read(), "row"));
    let dispatches = tick(&mut scheduler, now);
    let first = pool.follow(&leader);
    let mut second = pool.follow(&first);
    let index = first.index();
    drop(first);
    tick(&mut scheduler, now);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "rejected, and nobody reads through it"
    );
    assert_eq!(second.state(), State::Scheduled, "in the leader's group");
    assert_eq!(pool.respond(leader.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(second.poll(&mut cx)), Some(42));
}

/// A follower promoted past its target is popped while the target still waits in a lower ring. The
/// scheduler attaches the target first and the follower in its group, and the follower's priority
/// moves the group up, past work that was ahead of the target.
#[test]
fn a_follower_promoted_past_its_target_is_attached_after_it() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let busy = pool.submit(Submission::new(Profile::write(), "work"));
    let running = tick(&mut scheduler, now);
    assert_eq!(running.len(), 1);
    let ahead = pool.submit(Submission::new(Profile::write(), "work"));
    let target = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Background),
        "row",
    ));
    let mut follower = pool.follow(&target);
    follower.promote(Priority::Critical);
    assert!(tick(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(target.request().role(), Role::Leader);
    assert_eq!(follower.request().role(), Role::Follower);
    assert_eq!(follower.request().group(), target.request().group());
    assert_eq!(readers(&pool, target.index()).count, 2);
    pool.complete(&running[0]);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(
        dispatches[0].leader,
        target.index(),
        "the follower's priority took the group past the interactive one"
    );
    assert_eq!(
        pool.members(&dispatches[0]).collect::<Vec<_>>(),
        [target.index(), follower.index()]
    );
    assert_eq!(pool.respond(target.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(follower.poll(&mut cx)), Some(42));
    assert_eq!(busy.state(), State::Done);
    assert_eq!(ahead.state(), State::Scheduled);
}

/// The window [`Ticket::promote`] leaves open, by hand: the priority is raised in the word, a
/// follower is taken at it, and the scheduler ticks before the promotion's push. The follower is
/// popped from a ring its target is not in yet, and attached after it all the same.
#[test]
fn a_follower_taken_mid_promotion_of_its_target_is_attached_after_it() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool.submit(Submission::new(
        Profile::read().with_priority(Priority::Background),
        "row",
    ));
    let shared = pool.shared();
    shared
        .requests
        .get(target.index())
        .word()
        .promote(Priority::Critical);
    let mut follower = pool.follow(&target);
    assert_eq!(follower.request().profile().priority(), Priority::Critical);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(
        dispatches.len(),
        1,
        "the target leads, at the priority it has"
    );
    assert_eq!(dispatches[0].leader, target.index());
    assert_eq!(follower.state(), State::Scheduled);
    // The promotion's push, late: the request it names is long attached.
    shared.push(target.index(), Priority::Critical);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(pool.respond(target.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(follower.poll(&mut cx)), Some(42));
}

/// The same window, with the follower taken before it opens: the follower sits behind its target in
/// the ring they share, the target's priority is raised in the word, and the scheduler ticks before
/// the promotion's push. The target's entry is left to the ring above, and the follower behind it
/// is attached after the target all the same.
#[test]
fn a_follower_popped_mid_promotion_of_its_target_is_attached_after_it() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool.submit(Submission::new(
        Profile::read().with_priority(Priority::Background),
        "row",
    ));
    let mut follower = pool.follow(&target);
    assert_eq!(
        follower.request().profile().priority(),
        Priority::Background
    );
    let shared = pool.shared();
    shared
        .requests
        .get(target.index())
        .word()
        .promote(Priority::Critical);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, target.index());
    assert_eq!(follower.state(), State::Scheduled);
    shared.push(target.index(), Priority::Critical);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(pool.respond(target.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(follower.poll(&mut cx)), Some(42));
}

/// A follower's promotion, the other way round, by hand: the priority is raised in the word, the
/// scheduler pops the follower's first entry and leaves it to the ring above, and the promotion's
/// push comes after the target is attached. The follower is attached from that entry, above its
/// group, and takes the group up with it: no entry of it is left to.
#[test]
fn a_follower_attached_above_its_group_moves_the_group_up() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let busy = pool.submit(Submission::new(Profile::write(), "work"));
    let running = tick(&mut scheduler, now);
    let ahead = pool.submit(Submission::new(Profile::write(), "work"));
    let target = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Background),
        "row",
    ));
    let mut follower = pool.follow(&target);
    let shared = pool.shared();
    shared
        .requests
        .get(follower.index())
        .word()
        .promote(Priority::Critical);
    assert!(tick(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(target.state(), State::Scheduled);
    assert_eq!(follower.state(), State::Queued, "left to the ring above");
    shared.push(follower.index(), Priority::Critical);
    assert!(tick(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(follower.request().group(), target.request().group());
    pool.complete(&running[0]);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(
        dispatches[0].leader,
        target.index(),
        "past the interactive one"
    );
    assert_eq!(pool.respond(target.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(follower.poll(&mut cx)), Some(42));
    assert_eq!(busy.state(), State::Done);
    assert_eq!(ahead.state(), State::Scheduled);
}

/// A follower of a follower of a follower, none attached, and the last promoted: it is popped
/// first, and the scheduler attaches the target and each follower below it before it, the deepest
/// first, so each finds what it follows attached and all read the target's cell.
#[test]
fn a_follower_promoted_past_a_chain_of_waiting_followers_is_attached_after_them_all() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool.submit(Submission::new(Profile::read(), "row"));
    let mut first = pool.follow(&target);
    let mut second = pool.follow(&first);
    let mut third = pool.follow(&second);
    third.promote(Priority::Critical);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    let leader_of =
        |ticket: &Ticket<'_, Req, Res>| pool.shared().requests.get(ticket.index()).leader();
    for follower in [&first, &second, &third] {
        assert_eq!(follower.state(), State::Scheduled);
        assert_eq!(
            leader_of(follower),
            target.index(),
            "followed to the target"
        );
    }
    assert_eq!(
        (
            readers(&pool, target.index()).count,
            readers(&pool, first.index()).count,
            readers(&pool, second.index()).count
        ),
        (4, 1, 1),
        "every claim moved to the cell they read"
    );
    assert_eq!(
        pool.members(&dispatches[0]).collect::<Vec<_>>(),
        [target.index(), first.index(), second.index(), third.index()],
        "in the order they were taken"
    );
    assert_eq!(pool.respond(target.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    for follower in [&mut first, &mut second, &mut third] {
        assert_eq!(responded(follower.poll(&mut cx)), Some(42));
    }
}

/// The same sixty thousand long, on a thread with a small stack: the scheduler goes down the
/// chain and back up it in a loop, with room it had from the start.
#[test]
fn a_follower_promoted_past_a_long_chain_is_attached_on_a_small_stack() {
    const LINKS: u16 = if cfg!(miri) { 500 } else { 60_000 };
    let chain = || {
        // A chain as long as the pool has room for: none of the room is kept back.
        let policy = Policy {
            request_limits: [Some(u16::MAX); 4],
            ..Policy::for_slots(1)
        };
        let (pool, mut scheduler) = Pool::<(), Box<u64>>::new(1, LINKS + 1, policy);
        let now = Instant::now();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let target = pool.submit(Submission::new(Profile::read(), ()));
        let mut followers = Vec::with_capacity(LINKS.into());
        followers.push(pool.follow(&target));
        for _ in 1..LINKS {
            let next = pool.follow(followers.last().expect("one at least"));
            followers.push(next);
        }
        followers
            .last()
            .expect("one at least")
            .promote(Priority::Critical);
        let dispatches = tick(&mut scheduler, now);
        assert_eq!(dispatches.len(), 1);
        assert_eq!(
            pool.shared()
                .requests
                .get(target.index())
                .readers()
                .load()
                .count,
            u32::from(LINKS) + 1,
            "every follower reads the target's cell"
        );
        assert!(pool.respond(target.index(), Box::new(42)).is_ok());
        pool.complete(&dispatches[0]);
        tick(&mut scheduler, now);
        for follower in &mut followers {
            let Poll::Ready(Outcome::Done(response)) = follower.poll(&mut cx) else {
                panic!("every follower reads the response")
            };
            assert_eq!(**response, 42);
        }
        drop((target, followers));
        assert!(
            (1..=LINKS + 1).all(|index| !pool.shared().requests.is_claimed(index)),
            "every index freed"
        );
    };
    thread::Builder::new()
        .stack_size(64 << 10)
        .spawn(chain)
        .unwrap()
        .join()
        .unwrap();
}

/// A follower promoted past a keyed request that still waits: the request is attached first, as a
/// follower of the group its key names, and the promoted one follows it to that group's leader.
#[test]
fn a_follower_promoted_past_a_waiting_keyed_follower_follows_it_to_the_leader() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let busy = pool.submit(Submission::new(Profile::write(), "work"));
    let running = tick(&mut scheduler, now);
    let read = Submission::new(Profile::read(), "row").with_key(7);
    let leader = pool.submit(read);
    assert!(tick(&mut scheduler, now).is_empty(), "no slot");
    let late = pool.submit(read);
    let mut follower = pool.follow(&late);
    follower.promote(Priority::Critical);
    assert!(tick(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(late.request().role(), Role::Follower);
    assert_eq!(follower.request().group(), leader.request().group());
    assert_eq!(
        pool.shared().requests.get(follower.index()).leader(),
        leader.index()
    );
    assert_eq!(
        (
            readers(&pool, leader.index()).count,
            readers(&pool, late.index()).count
        ),
        (3, 1)
    );
    pool.complete(&running[0]);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(pool.respond(leader.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(follower.poll(&mut cx)), Some(42));
    drop(busy);
}

/// A follower promoted past a target whose ticket drops before either is popped: the target is
/// rejected as it would have been in its turn, the follower with it, and every claim is given back.
#[test]
fn a_follower_promoted_past_a_dropped_target_is_rejected_with_it() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool.submit(Submission::new(Profile::read(), "row"));
    let mut follower = pool.follow(&target);
    follower.promote(Priority::Critical);
    let index = target.index();
    drop(target);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(follower.poll(&mut cx), Poll::Ready(Outcome::Rejected));
    assert_eq!(
        readers(&pool, index).count,
        1,
        "the follower reads it still"
    );
    drop(follower);
    assert!(!pool.shared().requests.is_claimed(index));
    assert!(tick(&mut scheduler, now).is_empty(), "stale entries only");
}

/// A follower the policy will not take is rejected on its own account, and a follower of it reads
/// what it reads, rejected, though the target is dispatched and has its response meanwhile and the
/// first's ticket drops before the scheduler pops its follower. A follower dropped before it is
/// popped is still followed, here to the first, so a follower of that reads rejected too.
#[test]
fn a_follower_of_a_rejected_follower_is_rejected() {
    let policy = Policy {
        accepts: |profile| profile.priority() != Priority::Critical,
        ..Policy::for_slots(1)
    };
    let (pool, mut scheduler) = Pool::<Req, Res>::new(1, 32, policy);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool.submit(Submission::new(Profile::read(), "row"));
    let mut first = pool.follow(&target);
    first.promote(Priority::Critical);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(
        dispatches.len(),
        1,
        "the target is dispatched, attached before its follower"
    );
    assert_eq!(first.poll(&mut cx), Poll::Ready(Outcome::Rejected));
    let mut second = pool.follow(&first);
    let dropped = pool.follow(&first);
    let mut third = pool.follow(&dropped);
    let index = first.index();
    drop((first, dropped));
    tick(&mut scheduler, now);
    assert_eq!(pool.respond(target.index(), 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(second.poll(&mut cx), Poll::Ready(Outcome::Rejected));
    assert_eq!(third.poll(&mut cx), Poll::Ready(Outcome::Rejected));
    assert_eq!(
        readers(&pool, index).count,
        2,
        "the second reads the first, and the third followed the dropped follower to it"
    );
    drop((second, third));
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(
        readers(&pool, target.index()).count,
        1,
        "every claim given back"
    );
}

/// A follower of a follower not yet attached, of a batch member: the first follower reads the
/// member's cell, and so does the second, not the cell of the member's group leader.
#[test]
fn a_follower_of_a_waiting_follower_of_a_member_reads_the_members_response() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let write = Submission::new(Profile::write_batched(), "row").with_key(9);
    let leader = pool.submit(write);
    let member = pool.submit(write);
    let mut first = pool.follow(&member);
    let mut second = pool.follow(&first);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(member.request().role(), Role::Member);
    assert_eq!(pool.respond(leader.index(), 1), Ok(()));
    assert_eq!(pool.respond(member.index(), 2), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(
        (
            responded(first.poll(&mut cx)),
            responded(second.poll(&mut cx))
        ),
        (Some(2), Some(2))
    );
}

/// Sixty thousand followers, each of the one before, all taken before the scheduler attaches any,
/// on a thread with a small stack. Each is followed to the leader as it is attached, so the last
/// ticket out frees one index, not the chain.
#[test]
fn a_long_chain_of_followers_drops_on_a_small_stack() {
    const LINKS: u16 = if cfg!(miri) { 500 } else { 60_000 };
    let chain = || {
        // A chain as long as the pool has room for: none of the room is kept back.
        let policy = Policy {
            request_limits: [Some(u16::MAX); 4],
            ..Policy::for_slots(1)
        };
        let (pool, mut scheduler) = Pool::<(), Box<u64>>::new(1, LINKS + 1, policy);
        let now = Instant::now();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let leader = pool.submit(Submission::new(Profile::read(), ()));
        let dispatches = tick(&mut scheduler, now);
        assert!(pool.respond(leader.index(), Box::new(42)).is_ok());
        pool.complete(&dispatches[0]);
        tick(&mut scheduler, now);
        let mut followers = Vec::with_capacity(LINKS.into());
        followers.push(pool.follow(&leader));
        for _ in 1..LINKS {
            let next = pool.follow(followers.last().expect("one at least"));
            followers.push(next);
        }
        tick(&mut scheduler, now);
        let mut last = followers.pop().expect("one at least");
        let Poll::Ready(Outcome::Done(response)) = last.poll(&mut cx) else {
            panic!("the last reads the leader's response")
        };
        assert_eq!(**response, 42);
        drop(response);
        drop(leader);
        drop(followers);
        drop(last);
        assert!(
            (1..=LINKS + 1).all(|index| !pool.shared().requests.is_claimed(index)),
            "every index freed"
        );
    };
    thread::Builder::new()
        .stack_size(64 << 10)
        .spawn(chain)
        .unwrap()
        .join()
        .unwrap();
}

/// A chain of leaders sixty thousand long, made by hand, as no tick now leaves one: the last
/// reader out of its far end releases the whole chain, in a loop, on a small stack.
#[test]
fn a_release_walks_a_chain_of_any_length_in_a_loop() {
    const LINKS: u16 = if cfg!(miri) { 500 } else { 60_000 };
    let chain = || {
        let (pool, _scheduler) = Pool::<(), Box<u64>>::new(1, LINKS, Policy::for_slots(1));
        let shared = pool.shared();
        let mut leader = 0;
        for _ in 0..LINKS {
            let index = shared.requests.claim().expect("room for the chain");
            if leader != 0 {
                shared.requests.get(leader).readers().add();
            }
            let node = shared.requests.get(index);
            node.reset(&Submission::new(Profile::read(), ()), leader);
            leader = index;
        }
        assert!(shared.requests.response(leader).put(Box::new(7)).is_ok());
        for index in 1..=LINKS {
            let readers = shared.requests.get(index).readers();
            assert!(!readers.finish().deserted(), "its ticket reads it");
            if index != leader {
                assert!(
                    !readers.leave().last_out(),
                    "the next in the chain reads it"
                );
            }
        }
        leave(shared, leader);
        assert!(
            (1..=LINKS).all(|index| !shared.requests.is_claimed(index)),
            "every index freed"
        );
    };
    thread::Builder::new()
        .stack_size(64 << 10)
        .spawn(chain)
        .unwrap()
        .join()
        .unwrap();
}

/// The scheduler's adds do not look for the limit: a follower it follows to a leader at 2^30
/// readers, attached or done, is attached or finished all the same, and no tick panics.
#[test]
fn a_follower_followed_to_a_leader_at_the_limit_does_not_panic_the_scheduler() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let leader = pool.submit(Submission::new(Profile::write(), "work"));
    let index = leader.index();
    let word = pool.shared().requests.get(index).readers();
    let leader_of =
        |ticket: &Ticket<'_, Req, Res>| pool.shared().requests.get(ticket.index()).leader();
    let dispatches = tick(&mut scheduler, now);
    let first = pool.follow(&leader);
    let mut second = pool.follow(&first);
    word.reset(LIMIT);
    tick(&mut scheduler, now);
    assert_eq!(leader_of(&second), index, "followed while attached");
    assert_eq!(readers(&pool, index).count, LIMIT + 1);
    word.reset(3);
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(second.poll(&mut cx)), Some(42));

    let third = pool.follow(&leader);
    let mut fourth = pool.follow(&third);
    word.reset(LIMIT);
    word.finish();
    tick(&mut scheduler, now);
    assert_eq!(leader_of(&fourth), index, "followed while done");
    assert_eq!(fourth.state(), State::Done);
    assert_eq!(readers(&pool, index).count, LIMIT + 1);
    word.reset(5);
    word.finish();
    assert_eq!(responded(fourth.poll(&mut cx)), Some(42));
    drop((leader, first, second, third, fourth));
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_follower_dropped_before_it_is_attached_is_rejected_and_leaves_its_target() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let a = pool.submit(Submission::new(Profile::write(), "work"));
    let e = pool.follow(&a);
    let index = e.index();
    assert_eq!(readers(&pool, a.index()).count, 2);
    drop(e);
    assert_eq!(
        readers(&pool, a.index()).count,
        2,
        "the scheduler leaves on its behalf"
    );
    assert_eq!(
        tick(&mut scheduler, now).len(),
        1,
        "the target is dispatched"
    );
    assert!(
        !pool.shared().requests.is_claimed(index),
        "rejected and freed"
    );
    assert_eq!(readers(&pool, a.index()).count, 1);
}

#[test]
fn a_follower_of_a_rejected_ticket_is_rejected() {
    let (pool, mut scheduler) = pool(1);
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let feed = Profile::new(
        Access::Read,
        Hold::OpenEnded,
        Sharing::Unshared,
        Priority::Interactive,
    );
    let rejected = pool.submit(Submission::new(feed, "work"));
    let index = rejected.index();
    assert!(tick(&mut scheduler, Instant::now()).is_empty());
    assert_eq!(rejected.state(), State::Rejected);
    let mut e = pool.follow(&rejected);
    assert!(tick(&mut scheduler, Instant::now()).is_empty());
    assert_eq!(e.poll(&mut cx), Poll::Ready(Outcome::Rejected));
    assert_eq!(
        readers(&pool, index).count,
        2,
        "read until the follower drops"
    );
    drop(e);
    assert_eq!(readers(&pool, index).count, 1);
    drop(rejected);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_follower_with_no_room_leaves_its_target_as_it_was() {
    let (pool, _scheduler) = Pool::<Req, Res>::new(1, 1, Policy::for_slots(1));
    let a = pool.submit(Submission::new(Profile::write(), "work"));
    let mut follower = pool.follow(&a);
    assert_eq!(follower.index(), 0, "a ticket for no request");
    assert_eq!(
        follower.poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Outcome::Full)
    );
    drop(follower);
    assert_eq!(
        readers(&pool, a.index()),
        Readers {
            count: 1,
            finished: false
        }
    );
}

#[test]
fn a_batch_member_gets_its_own_response() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let write = Submission::new(Profile::write_batched(), "row").with_key(9);
    let mut leader = pool.submit(write);
    let mut member = pool.submit(write);
    let mut no_response = pool.submit(write);
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(member.request().role(), Role::Member);
    assert_eq!(pool.respond(leader.index(), 1), Ok(()));
    assert_eq!(pool.respond(member.index(), 2), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(responded(leader.poll(&mut cx)), Some(1));
    assert_eq!(responded(member.poll(&mut cx)), Some(2));
    assert_eq!(
        no_response.poll(&mut cx),
        Poll::Ready(Outcome::NoResponse),
        "not a follower: it reads its own cell"
    );
}

#[test]
fn a_group_the_runner_does_not_respond_to_has_no_response() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").with_key(7);
    let mut leader = pool.submit(read);
    let mut follower = pool.submit(read);
    let (index, gone) = (leader.index(), follower.index());
    let dispatches = tick(&mut scheduler, now);
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(leader.poll(&mut cx), Poll::Ready(Outcome::NoResponse));
    assert_eq!(follower.poll(&mut cx), Poll::Ready(Outcome::NoResponse));
    drop(follower);
    assert!(!pool.shared().requests.is_claimed(gone));
    assert!(
        pool.shared().requests.is_claimed(index),
        "the leader's ticket still reads it"
    );
    drop(leader);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_ticket_dropped_while_waiting_frees_its_payload_when_rejected() {
    let (pool, mut scheduler) = Pool::<Arc<()>, Res>::new(1, 1, Policy::for_slots(1));
    let payload = Arc::new(());
    let ticket = pool.submit(Submission::new(Profile::write(), Arc::clone(&payload)));
    let index = ticket.index();
    drop(ticket);
    assert_eq!(
        Arc::strong_count(&payload),
        2,
        "in the cell, awaiting the scheduler"
    );
    assert!(tick(&mut scheduler, Instant::now()).is_empty(), "rejected");
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(
        Arc::strong_count(&payload),
        1,
        "dropped at release, before any reuse"
    );
}

#[test]
fn a_ticket_dropped_with_its_response_untaken_frees_the_response() {
    let (pool, mut scheduler) = Pool::<Arc<()>, Arc<()>>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let payload = Arc::new(());
    let response = Arc::new(());
    let ticket = pool.submit(Submission::new(Profile::write(), Arc::clone(&payload)));
    let index = ticket.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    // The runner responds without ever taking the payload.
    assert_eq!(pool.respond(index, Arc::clone(&response)), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert_eq!(ticket.state(), State::Done);
    assert_eq!(
        (Arc::strong_count(&payload), Arc::strong_count(&response)),
        (2, 2),
        "both in their cells"
    );
    drop(ticket);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the caller was last to touch it"
    );
    assert_eq!(
        (Arc::strong_count(&payload), Arc::strong_count(&response)),
        (1, 1),
        "dropped at release, before any reuse"
    );
}

#[test]
fn a_ticket_dropped_in_flight_has_its_payload_dropped_by_the_finish() {
    let (pool, mut scheduler) = Pool::<Arc<()>, Res>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let payload = Arc::new(());
    let ticket = pool.submit(Submission::new(Profile::write(), Arc::clone(&payload)));
    let index = ticket.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    drop(ticket);
    assert_eq!(
        Arc::strong_count(&payload),
        2,
        "in the cell: the runner may still take it"
    );
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(
        Arc::strong_count(&payload),
        1,
        "dropped by the finish, which found nobody reading"
    );
}

#[test]
fn a_leader_dropped_in_flight_has_its_payload_dropped_once_its_last_reader_is_out() {
    let (pool, mut scheduler) = Pool::<Arc<()>, Res>::new(1, 4, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let payload = Arc::new(());
    let read = Submission::new(Profile::read(), Arc::clone(&payload)).with_key(7);
    let leader = pool.submit(read.clone());
    let mut follower = pool.submit(read);
    let index = leader.index();
    let dispatches = tick(&mut scheduler, now);
    assert_eq!(
        pool.members(&dispatches[0]).collect::<Vec<_>>(),
        [index, follower.index()]
    );
    drop(leader);
    // The runner responds to the leader and takes no payload.
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(response)) = follower.poll(&mut cx) else {
        panic!("responded to")
    };
    drop(follower);
    assert_eq!(*response, 42);
    drop(response);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the last reader out frees it"
    );
    assert_eq!(
        Arc::strong_count(&payload),
        1,
        "and both payloads are dropped, before any reuse"
    );
}

#[test]
fn an_untaken_payload_is_dropped_by_the_time_the_last_response_drops() {
    let (pool, mut scheduler) = Pool::<Arc<()>, Res>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let payload = Arc::new(());
    let mut ticket = pool.submit(Submission::new(Profile::write(), Arc::clone(&payload)));
    let index = ticket.index();
    let dispatches = tick(&mut scheduler, now);
    // The runner responds without ever taking the payload.
    assert_eq!(pool.respond(index, 42), Ok(()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(response)) = ticket.poll(&mut cx) else {
        panic!("responded to")
    };
    drop(ticket);
    assert!(
        pool.shared().requests.is_claimed(index),
        "the response still reads it"
    );
    assert_eq!(*response, 42);
    drop(response);
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(
        Arc::strong_count(&payload),
        1,
        "dropped at release, before any reuse"
    );
}

#[test]
fn a_submission_notifies_the_parked_scheduler_once() {
    let (pool, scheduler) = pool(1);
    let notified = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&notified);
    pool.on_notify(move || flag.store(true, Ordering::Release));
    assert!(scheduler.try_park(), "nothing to do");
    let _a = pool.submit(Submission::new(Profile::write(), "work"));
    assert!(
        notified.swap(false, Ordering::AcqRel),
        "the first submission wakes it"
    );
    let _b = pool.submit(Submission::new(Profile::write(), "work"));
    assert!(
        !notified.load(Ordering::Acquire),
        "the second finds it already notified"
    );
}

#[test]
fn a_scheduler_thread_serves_callers_until_told_to_stop() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(2, 64, Policy::for_slots(2));
    let stop = Arc::new(AtomicBool::new(false));
    let thread = {
        let (pool, stop) = (pool.clone(), Arc::clone(&stop));
        thread::spawn(move || {
            let mut done = Vec::new();
            let mut dispatched = 0;
            loop {
                dispatched += scheduler
                    .tick(Instant::now(), &mut |d| done.push(d))
                    .dispatched;
                for dispatch in done.drain(..) {
                    pool.complete(&dispatch);
                }
                if stop.load(Ordering::Acquire) {
                    return dispatched;
                }
                if scheduler.try_park() {
                    thread::park_timeout(Duration::from_millis(10));
                }
            }
        })
    };
    let handle = thread.thread().clone();
    pool.on_notify(move || handle.unpark());
    let tickets: Vec<Ticket<'_, Req, Res>> = (0..20u64)
        .map(|i| pool.submit(Submission::new(Profile::read(), "work").with_key(i % 4)))
        .collect();
    for ticket in &tickets {
        while ticket.state() != State::Done {
            thread::yield_now();
        }
    }
    stop.store(true, Ordering::Release);
    thread.thread().unpark();
    let dispatched = thread.join().unwrap();
    assert!(
        (4..=20).contains(&dispatched),
        "{dispatched} groups for 20 reads on 4 keys"
    );
    assert_eq!(pool.status().busy(), 0);
}

/// A pool a driver has handed its clock, whose scheduler sleeps, as a driver's does between
/// ticks.
fn driven(policy: Policy) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    let (pool, scheduler) = Pool::new(policy.slot_limits[Priority::Critical.index()], 32, policy);
    pool.hand_clock(Instant::now);
    assert!(scheduler.try_park());
    (pool, scheduler)
}

/// With no room the scheduler could only attach a submission and leave its group waiting. So
/// the submission marks its rank, as the scheduler would have, and notifies nobody: whoever
/// gives the slot back notifies the scheduler, and one tick attaches the request and sends it off.
#[test]
fn a_submission_that_finds_no_room_marks_its_rank_and_notifies_nobody() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let rank = queued_bit(Profile::write().priority());
    let _first = pool.submit(Submission::new(Profile::write(), "a"));
    assert!(
        scheduler.notified(),
        "with room, there is a dispatch to make"
    );
    let running = tick(&mut scheduler, now);
    assert_eq!(running.len(), 1);
    assert!(scheduler.try_park());

    let second = pool.submit(Submission::new(Profile::write(), "b"));
    assert!(
        !scheduler.notified(),
        "nothing to decide until a slot is back"
    );
    assert_eq!(pool.status().queued(), rank, "its rank is marked");
    assert_eq!(pool.shared().queue.len(), 1, "and it waits in its ring");

    pool.complete(&running[0]);
    assert!(scheduler.notified(), "by whoever gave the slot back");
    let next = tick(&mut scheduler, now);
    assert_eq!(next.len(), 1, "attached and sent off by the one tick");
    assert_eq!(next[0].leader, second.index());
    assert_eq!(pool.status().queued(), 0, "and nothing waits at its rank");
    pool.complete(&next[0]);
    tick(&mut scheduler, now);
    assert_eq!(pool.status().busy(), 0);
}

/// The slot may be a permit's, whose give-back notifies the scheduler only for what is marked.
#[test]
fn a_permit_given_back_notifies_the_scheduler_for_a_submission_that_marked_its_rank() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let mut cx = Context::from_waker(Waker::noop());
    let mut acquire = pool.acquire(Profile::write());
    let Poll::Ready(Ok(permit)) = Pin::new(&mut acquire).poll(&mut cx) else {
        panic!("room")
    };
    // A tick since the acquire took the slot has said that the pool is full.
    assert!(tick(&mut scheduler, Instant::now()).is_empty());
    assert!(scheduler.try_park());
    let submitted = pool.submit(Submission::new(Profile::write(), "b"));
    assert!(!scheduler.notified());
    // An acquire that comes now does not pass it: the rank is marked, and it queues behind.
    let mut behind = pool.acquire(Profile::write());
    assert!(Pin::new(&mut behind).poll(&mut cx).is_pending());
    assert!(
        !scheduler.notified(),
        "nor is there anything to decide for it until a slot is back"
    );

    drop(permit);
    assert!(scheduler.notified(), "the give-back finds the mark");
    let sent = tick(&mut scheduler, Instant::now());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].leader, submitted.index(), "in the order they came");
    assert!(Pin::new(&mut behind).poll(&mut cx).is_pending());
    pool.complete(&sent[0]);
    tick(&mut scheduler, Instant::now());
    assert!(matches!(
        Pin::new(&mut behind).poll(&mut cx),
        Poll::Ready(Ok(_))
    ));
}

/// A submission goes by what the last tick said of the pool before it looks for itself. A
/// pool that has filled since, under acquires no tick saw, is one it notifies the scheduler in,
/// as it always did; the tick it notifies the scheduler for says the pool is full, and the next
/// submission notifies nobody.
#[test]
fn a_submission_to_a_pool_full_since_the_last_tick_notifies_the_scheduler_and_the_next_does_not() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let mut cx = Context::from_waker(Waker::noop());
    let mut acquire = pool.acquire(Profile::write());
    let Poll::Ready(Ok(permit)) = Pin::new(&mut acquire).poll(&mut cx) else {
        panic!("room")
    };
    let first = pool.submit(Submission::new(Profile::write(), "a"));
    assert!(scheduler.notified(), "no tick has seen the pool full");
    assert!(tick(&mut scheduler, Instant::now()).is_empty());
    assert!(scheduler.try_park());
    let _second = pool.submit(Submission::new(Profile::write(), "b"));
    assert!(
        !scheduler.notified(),
        "the tick it notified the scheduler for has"
    );

    drop(permit);
    assert!(scheduler.notified(), "the give-back finds the rank marked");
    let sent = tick(&mut scheduler, Instant::now());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].leader, first.index());
}

/// A caller whose own take of a slot was undone may owe the scheduler a notification for the slot
/// it gave back. Its push settles that only if it notifies the scheduler, so it does, room or none.
#[test]
fn a_submission_that_owes_a_notification_notifies_the_scheduler_though_it_finds_no_room() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let _first = pool.submit(Submission::new(Profile::write(), "a"));
    assert_eq!(tick(&mut scheduler, now).len(), 1);
    assert!(scheduler.try_park());
    let second = pool.submit(Submission::new(Profile::write(), "b"));
    assert!(!scheduler.notified());
    // Pushed again as a caller that owes a notification pushes it. A second entry for a request is
    // one the scheduler meets as stale, or as a promotion that moves nothing.
    let asked = RequestMeta {
        profile: Profile::write(),
        key: 0,
        max_batch_size: u16::MAX,
        max_batch_weight: u16::MAX,
    };
    pool.shared().push_submitted(second.index(), &asked, true);
    assert!(scheduler.notified());
}

/// A tick says whether it leaves the pool with no room for interactive work, which a
/// submission goes by before it looks for itself; and says so again once there is room.
#[test]
fn a_tick_says_when_it_leaves_the_pool_full_and_when_it_leaves_room() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let tight = || pool.shared().tight.load(Ordering::Relaxed);
    assert!(!tight());
    let _first = pool.submit(Submission::new(Profile::write(), "a"));
    let sent = tick(&mut scheduler, now);
    assert_eq!(sent.len(), 1);
    assert!(tight(), "the tick took the one slot");
    pool.complete(&sent[0]);
    tick(&mut scheduler, now);
    assert!(!tight(), "and the tick after found it back");
}

/// A runner finishes every member it was sent with as it completes the group, and wakes
/// them: with nothing waiting for the slot it notifies nobody, and the group waits to be
/// retired by whatever tick comes next.
#[test]
fn a_batch_is_finished_by_its_runner_with_no_tick_and_no_notification() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let batched = Profile::new(
        Access::Read,
        Hold::Brief,
        Sharing::Batch,
        Priority::Interactive,
    );
    let mut tickets: Vec<_> = ["a", "b", "c"]
        .into_iter()
        .map(|name| pool.submit(Submission::new(batched, name).with_key(9)))
        .collect();
    let sent = tick(&mut scheduler, now);
    assert_eq!(sent.len(), 1);
    let members: Vec<u16> = pool.members(&sent[0]).collect();
    assert_eq!(members.len(), 3, "one batch");
    for &member in &members {
        assert_eq!(pool.respond(member, Res::from(member)), Ok(()));
    }
    assert!(scheduler.try_park());
    pool.complete(&sent[0]);
    assert!(!scheduler.notified(), "nothing waits for the slot");
    assert_eq!(pool.status().busy(), 0);
    for ticket in &mut tickets {
        let index = ticket.index();
        assert_eq!(
            responded(Pin::new(ticket).poll(&mut cx)),
            Some(Res::from(index))
        );
    }
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(pool.group(sent[0].group).progress(), Progress::Done);
}

/// A group still open to followers as it starts may take one by its key at any moment, as a
/// reader of its leader's cell: its runner leaves its members to the scheduler, which
/// finishes them on the tick the completion notifies it for, as it always did.
#[test]
fn a_group_open_to_followers_is_finished_by_the_scheduler() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::read(), "a").with_key(5));
    let sent = tick(&mut scheduler, now);
    assert_eq!(sent.len(), 1);
    assert!(scheduler.try_park());
    assert_eq!(pool.respond(ticket.index(), 7), Ok(()));
    pool.complete(&sent[0]);
    assert!(scheduler.notified());
    assert!(Pin::new(&mut ticket).poll(&mut cx).is_pending());
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(responded(Pin::new(&mut ticket).poll(&mut cx)), Some(7));
}

/// A follower, by name, of a request whose group has started for a runner that finishes whom it
/// was sent with joins after them, on a list of its own: the runner was not sent with it, and
/// notifies the scheduler for it as it completes the group, and the tick that comes finishes it,
/// reading the response the runner put.
#[test]
fn the_scheduler_is_notified_for_a_follower_attached_after_its_group_started_and_finishes_it() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let mut followed = pool.submit(Submission::new(Profile::write(), "a"));
    let sent = tick(&mut scheduler, now);
    assert_eq!(sent.len(), 1);
    let mut follower = pool.follow(&followed);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(
        follower.state(),
        State::Scheduled,
        "joined the group in flight"
    );
    assert!(scheduler.try_park());
    assert_eq!(pool.respond(followed.index(), 7), Ok(()));
    pool.complete(&sent[0]);
    assert!(scheduler.notified(), "for the follower");
    assert_eq!(
        responded(Pin::new(&mut followed).poll(&mut cx)),
        Some(7),
        "finished by its runner"
    );
    assert!(Pin::new(&mut follower).poll(&mut cx).is_pending());
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(responded(Pin::new(&mut follower).poll(&mut cx)), Some(7));
}

/// A runner ends its group and then finishes whom it was sent with. A follower, by name, attached
/// in the group between the two finds the group over in the word its join returns, and the
/// scheduler finishes it there and then: the runner read no word of it, and notifies the scheduler
/// for nobody. Here the runner's completion is taken in its two halves, with a tick between.
#[test]
fn a_follower_that_joins_as_its_runner_ends_the_group_is_finished_by_the_scheduler() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let mut followed = pool.submit(Submission::new(Profile::write(), "a"));
    let sent = tick(&mut scheduler, now);
    let dispatch = sent[0];
    assert_eq!(pool.respond(followed.index(), 7), Ok(()));
    let shared = pool.shared();
    let group = shared.groups.get(dispatch.group);
    group.close();
    let (prior, late) = group.end();
    assert!(!late);
    let mut follower = pool.follow(&followed);
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(
        responded(Pin::new(&mut follower).poll(&mut cx)),
        Some(7),
        "finished at once"
    );
    let sent_with = shared.heads[usize::from(dispatch.group)].load(Ordering::Relaxed);
    finish_sent(
        shared,
        &dispatch,
        sent_with,
        prior.weight(),
        late,
        Notifier::Waits,
    );
    assert_eq!(responded(Pin::new(&mut followed).poll(&mut cx)), Some(7));
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(pool.status().busy(), 0);
}

/// A `Dispatch` is plain data, and safe code can hand `complete` one it made up. What a
/// runner finishes is the pool's own record of whom the group was sent with, never the
/// members a dispatch names, so a made-up one finishes nobody who has not joined.
#[test]
fn a_runner_finishes_whom_its_group_was_sent_with_not_whom_its_dispatch_names() {
    let (pool, mut scheduler) = driven(Policy::for_slots(2));
    let now = Instant::now();
    let a = pool.submit(Submission::new(Profile::write(), "a"));
    let b = pool.submit(Submission::new(Profile::write(), "b"));
    let sent = tick(&mut scheduler, now);
    assert_eq!(sent.len(), 2);
    let (of_a, of_b) = if sent[0].leader == a.index() {
        (sent[0], sent[1])
    } else {
        (sent[1], sent[0])
    };
    pool.complete(&Dispatch {
        leader: b.index(),
        last: b.index(),
        ..of_a
    });
    assert_eq!((a.state(), b.state()), (State::Done, State::Scheduled));
    pool.complete(&of_b);
    assert_eq!(b.state(), State::Done);
}

/// A pool keeps a group to spare for every slot, so that groups whose runners have finished
/// their members can wait for a tick to retire them. One too large for that, whose group
/// indices would run out, keeps one for each request, and its scheduler finishes every
/// member, as it always did.
#[test]
#[cfg_attr(miri, ignore = "a pool of 65,534 requests")]
fn a_pool_with_no_groups_to_spare_has_its_scheduler_finish_every_member() {
    assert_eq!(groups_for(32, 4), 36);
    assert_eq!(groups_for(u16::MAX - 1, 2), u16::MAX - 1);
    let (pool, mut scheduler) = Pool::<Req, Res>::new(2, u16::MAX - 1, Policy::for_slots(2));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::write(), "a"));
    let sent = tick(&mut scheduler, now);
    assert_eq!(pool.respond(ticket.index(), 7), Ok(()));
    pool.complete(&sent[0]);
    assert!(Pin::new(&mut ticket).poll(&mut cx).is_pending());
    assert!(tick(&mut scheduler, now).is_empty());
    assert_eq!(responded(Pin::new(&mut ticket).poll(&mut cx)), Some(7));
}

/// What the scheduler has something to decide for notifies it as it always has: with room; with
/// no driver; work that is timed, rejected or exclusive; work that coalesces, which may have its
/// response from a group in flight; and a batch when the policy lets batches linger to grow.
#[test]
fn a_submission_the_scheduler_has_something_to_decide_for_notifies_it() {
    fn quiet(policy: Policy, driver: bool, asked: Submission<Req>) -> bool {
        let (pool, mut scheduler) =
            Pool::<Req, Res>::new(policy.slot_limits[Priority::Critical.index()], 32, policy);
        if driver {
            pool.hand_clock(Instant::now);
        }
        let _first = pool.submit(Submission::new(Profile::write(), "a"));
        assert_eq!(tick(&mut scheduler, Instant::now()).len(), 1);
        assert!(scheduler.try_park());
        let _second = pool.submit(asked);
        !scheduler.notified()
    }
    let one = || Policy::for_slots(1);
    let write = Profile::write();
    let batch = Profile::new(
        Access::Read,
        Hold::Brief,
        Sharing::Batch,
        Priority::Interactive,
    );
    assert!(quiet(one(), true, Submission::new(write, "b")));
    assert!(quiet(one(), true, Submission::new(write, "b").with_key(7)));
    assert!(quiet(one(), true, Submission::new(batch, "b").with_key(7)));
    let urgent = write.with_priority(Priority::Critical);
    assert!(quiet(one(), true, Submission::new(urgent, "b")));

    assert!(
        !quiet(one(), false, Submission::new(write, "b")),
        "no driver"
    );
    let background = write.with_priority(Priority::Background);
    assert!(
        !quiet(one(), true, Submission::new(background, "b")),
        "timed"
    );
    let spare = write.with_priority(Priority::BestEffort);
    assert!(!quiet(one(), true, Submission::new(spare, "b")), "rejected");
    assert!(
        !quiet(one(), true, Submission::new(EXCLUSIVE, "b")),
        "starts a drain"
    );
    let read = Profile::read();
    assert!(
        !quiet(one(), true, Submission::new(read, "b").with_key(7)),
        "coalesces"
    );
    let mut lingers = one();
    lingers.batch_linger = Duration::from_millis(1);
    assert!(
        !quiet(lingers, true, Submission::new(batch, "b").with_key(7)),
        "a batch's linger counts from the tick that attaches it"
    );
    let mut picky = one();
    picky.accepts = |profile| profile.priority() != Priority::Critical;
    assert!(
        !quiet(picky, true, Submission::new(urgent, "b")),
        "rejected"
    );
}

/// A mark with nothing behind it is cleared by the next tick: a submission's own, whose
/// request a tick had popped before the mark landed.
#[test]
fn a_mark_with_nothing_waiting_behind_it_is_cleared_by_the_next_tick() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    pool.shared()
        .status
        .queue(queued_bit(Priority::Interactive));
    assert!(tick(&mut scheduler, Instant::now()).is_empty());
    assert_eq!(pool.status().queued(), 0);
    assert!(scheduler.try_park());
}

/// A pool of two slots whose policy lets batches linger a second to grow, under a driver.
fn lingering() -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    let mut policy = Policy::for_slots(2);
    policy.batch_linger = Duration::from_secs(1);
    driven(policy)
}

/// A batched write for key nine, in a batch of three at most.
fn row() -> Submission<Req> {
    Submission::new(Profile::write_batched(), "row")
        .with_key(9)
        .with_max_batch_size(3)
}

/// A tick says whether it leaves an open batch, for a request that batches to go by
/// before it looks at its key's word; and says so again once none is open.
#[test]
fn a_tick_says_when_it_leaves_an_open_batch_and_when_it_leaves_none() {
    let (pool, mut scheduler) = lingering();
    let now = Instant::now();
    assert!(!pool.shared().published.open_batches());
    let _first = pool.submit(row());
    assert!(tick(&mut scheduler, now).is_empty(), "it lingers to grow");
    assert!(pool.shared().published.open_batches());
    let _second = pool.submit(row());
    let _third = pool.submit(row());
    assert_eq!(tick(&mut scheduler, now).len(), 1, "full, and sent off");
    assert!(
        !pool.shared().published.open_batches(),
        "and no batch is open"
    );
}

/// A batch with one place left says nothing in its key's word: whoever takes the last place
/// notifies the scheduler, as it would with nothing said, so the word would only cost it a move.
#[test]
fn a_batch_with_one_place_left_is_not_open() {
    let (pool, mut scheduler) = lingering();
    let now = Instant::now();
    let pair = || {
        Submission::new(Profile::write_batched(), "row")
            .with_key(9)
            .with_max_batch_size(2)
    };
    let _first = pool.submit(pair());
    assert!(tick(&mut scheduler, now).is_empty(), "it lingers to grow");
    assert!(scheduler.try_park());
    assert!(!pool.shared().flights.look(9).batch_open());
    let _second = pool.submit(pair());
    assert!(scheduler.notified());
    assert_eq!(tick(&mut scheduler, now).len(), 1, "full, and sent off");
}

/// A batch the scheduler lets linger to grow says so in its key's word. A request that
/// would only be attached to it takes a place there, and notifies nobody; the last place notifies
/// the scheduler, and the tick it brings attaches everyone and sends the batch off.
#[test]
fn a_request_for_an_open_batch_takes_a_place_and_notifies_nobody() {
    let (pool, mut scheduler) = lingering();
    let now = Instant::now();
    let first = pool.submit(row());
    assert!(
        scheduler.notified(),
        "the first of a batch is attached at once"
    );
    assert!(tick(&mut scheduler, now).is_empty(), "it lingers to grow");
    assert!(scheduler.try_park());
    assert!(pool.shared().flights.look(9).batch_open());

    let second = pool.submit(row());
    assert!(
        !scheduler.notified(),
        "a place, and nothing to notify the scheduler for"
    );
    assert_eq!(second.state(), State::Queued, "in its ring, unseen");
    let third = pool.submit(row());
    assert!(scheduler.notified(), "the last place: a full batch starts");

    let dispatches = tick(&mut scheduler, now);
    assert_eq!(dispatches.len(), 1);
    let joined: Vec<u16> = pool.members(&dispatches[0]).collect();
    assert_eq!(joined, [first.index(), second.index(), third.index()]);
    assert!(
        !pool.shared().flights.look(9).batch_open(),
        "it has started"
    );
    for member in joined {
        assert!(pool.respond(member, 1).is_ok());
    }
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now);
    assert!(
        pool.shared().flights.look(9).free(),
        "and the key is nobody's"
    );
    assert_eq!(pool.status().busy(), 0);
}

/// With places to spare the batch starts when its linger is up, with whoever took one: the
/// linger's end brings the tick, and the tick finds them in their rings.
#[test]
fn an_open_batch_starts_with_whoever_joined_when_its_linger_is_up() {
    let (pool, mut scheduler) = lingering();
    let now = Instant::now();
    let linger = Duration::from_secs(1);
    // No cap: it takes whoever comes.
    let asked = || Submission::new(Profile::write_batched(), "row").with_key(9);
    let first = pool.submit(asked());
    let (ticked, dispatches) = timed(&mut scheduler, now);
    assert!(dispatches.is_empty());
    assert_eq!(ticked.wake_at, Some(now + linger));
    assert!(scheduler.try_park());
    let rest: Vec<_> = (0..5).map(|_| pool.submit(asked())).collect();
    assert!(!scheduler.notified(), "none of them notifies the scheduler");
    // A tick for something else attaches them, and says again that the batch is open.
    let (ticked, dispatches) = timed(&mut scheduler, now + linger / 2);
    assert!(dispatches.is_empty(), "still lingering");
    assert_eq!(ticked.wake_at, Some(now + linger));
    assert!(rest.iter().all(|ticket| ticket.state() == State::Scheduled));
    assert!(scheduler.try_park());
    let late = pool.submit(asked());
    assert!(!scheduler.notified());

    let dispatches = tick(&mut scheduler, now + linger);
    assert_eq!(dispatches.len(), 1, "the linger is up");
    let joined: Vec<u16> = pool.members(&dispatches[0]).collect();
    assert_eq!(joined.len(), 7);
    assert_eq!((joined[0], joined[6]), (first.index(), late.index()));
    pool.complete(&dispatches[0]);
    tick(&mut scheduler, now + linger);
    assert!(pool.shared().flights.look(9).free());
}

/// A request the scheduler must do more for than attach it to the batch notifies the scheduler,
/// as it always has: one for another key; one more urgent than the batch, which moves it up; one
/// that asks for fewer in it, or for less weight, which caps it.
#[test]
fn a_request_an_open_batch_must_change_for_notifies_the_scheduler() {
    fn notifies(asked: Submission<Req>) -> bool {
        let (pool, mut scheduler) = lingering();
        let _first = pool.submit(row());
        assert!(tick(&mut scheduler, Instant::now()).is_empty());
        assert!(scheduler.try_park());
        let _second = pool.submit(asked);
        scheduler.notified()
    }
    assert!(!notifies(row()));
    assert!(notifies(
        Submission::new(Profile::write_batched(), "row")
            .with_key(8)
            .with_max_batch_size(3)
    ));
    let urgent = Profile::write_batched().with_priority(Priority::Critical);
    assert!(notifies(
        Submission::new(urgent, "row")
            .with_key(9)
            .with_max_batch_size(3)
    ));
    assert!(notifies(row().with_max_batch_size(2)));
    assert!(notifies(row().with_max_batch_weight(8)));
    // And less urgent work joins it as it stands.
    let later = Profile::write_batched().with_priority(Priority::Background);
    assert!(!notifies(
        Submission::new(later, "row")
            .with_key(9)
            .with_max_batch_size(3)
    ));
}

/// A batch capped by weight is not open by its word, which has no room to say how much
/// it still carries: whoever comes for it notifies the scheduler, and the scheduler attaches it
/// at once.
#[test]
fn a_batch_capped_by_weight_is_joined_through_the_scheduler() {
    let (pool, mut scheduler) = lingering();
    let _first = pool.submit(row().with_max_batch_weight(2));
    assert!(tick(&mut scheduler, Instant::now()).is_empty(), "lingering");
    assert!(scheduler.try_park());
    assert!(!pool.shared().flights.look(9).batch_open());
    let _second = pool.submit(row());
    assert!(scheduler.notified());
    let dispatches = tick(&mut scheduler, Instant::now());
    assert_eq!(dispatches.len(), 1, "full, by weight");
    assert_eq!(pool.members(&dispatches[0]).count(), 2);
}

/// A ticket is a pointer and a word, so that a submission hands it back in two registers,
/// and whoever awaits it moves it as two; see [`RawTicket`]. A field added puts it back in
/// memory, in pieces that are then read whole.
#[test]
fn a_ticket_is_two_words() {
    use core::mem::size_of;
    let two_words = 2 * size_of::<usize>();
    assert_eq!(size_of::<Ticket<'static, u64, u64>>(), two_words);
    assert_eq!(size_of::<Option<Ticket<'static, u64, u64>>>(), two_words);
    assert_eq!(size_of::<RawTicket>(), size_of::<u64>());
}

#[test]
fn a_tickets_word_keeps_its_request_and_what_it_has_seen() {
    for index in [1, 7, u16::MAX] {
        let live = RawTicket::live(index);
        assert_eq!((live.index(), live.phase()), (index, TicketPhase::Live));
        assert!(live.is_live());
        let finished = RawTicket(live.0 | RawTicket::FINISHED);
        assert_eq!(
            (finished.index(), finished.phase()),
            (index, TicketPhase::Finished)
        );
        assert!(!finished.is_live());
    }
    // A ticket of no request keeps the profile that was asked for, whatever it is.
    let profiles = [
        Profile::read(),
        Profile::read_batched(),
        Profile::exclusive(),
        Profile::critical(),
        Profile::background(),
        Profile::best_effort(),
    ];
    for profile in profiles {
        let full = RawTicket::none(RawTicket::FULL, profile);
        assert_eq!(
            (full.index(), full.phase()),
            (0, TicketPhase::Full(profile))
        );
        let rejected = RawTicket::none(RawTicket::REJECTED, profile);
        assert_eq!(
            (rejected.index(), rejected.phase()),
            (0, TicketPhase::Rejected(profile))
        );
        assert!(!full.is_live() && !rejected.is_live());
    }
}

/// The counters of the `metrics` feature are kept out of the state every party shares, in an
/// allocation of their own. Inside it they were laid out ahead of the words a caller reads on
/// its way in, and put those words past a page from the status: a caller that led its own
/// flight paid for it. This pins what that undid, with the feature and without: the shared
/// state is within a page, whatever it comes to count.
#[test]
fn what_callers_read_is_within_a_page() {
    use core::mem::{
        offset_of,
        size_of,
    };
    type Whole = Shared<u64, u64>;
    assert!(size_of::<Whole>() <= 2048, "{} bytes", size_of::<Whole>());
    assert!(offset_of!(Whole, shed_floor) < 2048);
    assert!(offset_of!(Whole, flights) < 2048);
    assert!(offset_of!(Whole, requests) < 2048);
}
