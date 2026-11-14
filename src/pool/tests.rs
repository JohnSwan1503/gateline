use std::{
    panic::{
        AssertUnwindSafe,
        catch_unwind,
    },
    ptr,
    sync::atomic::{
        AtomicBool,
        AtomicUsize,
        Ordering,
    },
    task::{
        Wake,
        Waker,
    },
    thread,
    time::Duration,
};

use super::*;
use crate::{
    ledger::{
        Fence,
        queued_bit,
    },
    profile::{
        Effect,
        Hold,
        Profile,
        Sharing,
        Urgency,
    },
    readers::{
        LIMIT,
        Readers,
    },
    request::{
        Request,
        Role,
    },
    scheduler::Passed,
    trip::Progress,
};

/// Callers hand over a name and get a number back.
type P = &'static str;
type A = u32;

fn pool(slots: u16) -> (Pool<P, A>, Scheduler<P, A>) {
    Pool::new(slots, 32, Policy::for_slots(slots))
}

fn pass<P, A>(scheduler: &mut Scheduler<P, A>, now: Instant) -> Vec<Departure> {
    timed(scheduler, now).1
}

fn timed<P, A>(scheduler: &mut Scheduler<P, A>, now: Instant) -> (Passed, Vec<Departure>) {
    let mut departures = Vec::new();
    let passed = scheduler.pass(now, &mut |departure| departures.push(departure));
    (passed, departures)
}

/// The answer `poll` carries, by value; `None` for anything else. The reader it hands out is
/// dropped here.
fn answered(poll: Poll<Outcome<'_, P, A>>) -> Option<A> {
    match poll {
        Poll::Ready(Outcome::Done(answer)) => Some(*answer),
        _ => None,
    }
}

/// Who reads the request at `index`, and whether the scheduler is done with it.
fn readers(pool: &Pool<P, A>, index: u16) -> Readers {
    pool.shared().requests.get(index).readers().load()
}

const EXCLUSIVE: Profile = Profile::new(
    Effect::Exclusive,
    Hold::Brief,
    Sharing::Singular,
    Urgency::Interactive,
);

#[test]
fn solo_requests_each_take_a_slot_and_finish_as_their_runner_completes() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let a = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let b = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let c = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert_eq!(a.state(), State::Waiting);

    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 2, "two slots");
    assert_eq!(pool.ledger().busy(), 2);
    assert_eq!(a.state(), State::Seated);
    assert_eq!(
        c.state(),
        State::Seated,
        "leading a trip that waits for a slot"
    );
    assert_eq!(scheduler.waiting(), 1);
    for departure in &departures {
        assert_eq!(pool.members(departure).count(), 1);
        assert_eq!(pool.members(departure).next(), Some(departure.leader));
        assert_eq!(departure.last, departure.leader, "a trip of one");
        assert!(!departure.exclusive && !departure.passing);
        assert_eq!(pool.trip(departure.trip).progress(), Progress::Underway);
        pool.complete(departure);
    }
    assert_eq!(pool.ledger().busy(), 0);
    assert_eq!(
        (a.state(), b.state()),
        (State::Done, State::Done),
        "finished by their runners, with no pass"
    );

    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "the third goes once a slot is back");
    assert_eq!((a.state(), b.state()), (State::Done, State::Done));
    assert_eq!(departures[0].leader, c.index());
    pool.complete(&departures[0]);
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(c.state(), State::Done);

    let index = a.index();
    assert!(pool.shared().requests.is_claimed(index));
    drop(a);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the caller was last to touch it"
    );
    assert_eq!(pool.ledger(), Ledger::new(2));
}

#[test]
fn identical_reads_ride_one_trip() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let read = Submission::new(Profile::read(), "work").keyed(7);
    let tickets: Vec<Ticket<'_, P, A>> = (0..3).map(|_| pool.submit(read).unwrap()).collect();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    let departure = &departures[0];
    assert_eq!(pool.members(departure).count(), 3);
    assert_eq!(departure.leader, tickets[0].index());
    assert_eq!(pool.trip(departure.trip).cohort(u16::MAX), 3);
    assert_eq!(tickets[0].request().role(), Role::Leader);
    assert_eq!(tickets[1].request().role(), Role::Rider);
    assert_eq!(tickets[2].request().role(), Role::Rider);
    assert!(tickets.iter().all(|t| t.request().trip() == departure.trip));
    pool.complete(departure);
    pass(&mut scheduler, now);
    assert!(tickets.iter().all(|t| t.state() == State::Done));
}

#[test]
fn keys_made_by_hashing_agree_across_threads_and_share_a_trip() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let read = |path: &str| Submission::new(Profile::read(), "work").keyed_by(path);
    // The same key from another thread, and from an owned string, is the same number.
    let elsewhere = std::thread::spawn(move || read(&String::from("rows/7")).key)
        .join()
        .unwrap();
    assert_eq!(read("rows/7").key, elsewhere);
    assert_ne!(read("rows/7").key, read("rows/8").key);
    assert_ne!(read("").key, 0, "zero is no key");

    let same: Vec<Ticket<'_, P, A>> = (0..3)
        .map(|_| pool.submit(read("rows/7")).unwrap())
        .collect();
    let other = pool.submit(read("rows/8")).unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "one slot, and one trip for the key");
    assert_eq!(pool.members(&departures[0]).count(), 3);
    assert_eq!(
        other.request().role(),
        Role::Leader,
        "another key rides nothing"
    );
    assert!(
        same.iter()
            .all(|t| t.request().trip() == departures[0].trip)
    );
    pool.complete(&departures[0]);
    let departures = pass(&mut scheduler, now);
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(other.state(), State::Done);
}

#[test]
fn distinct_writes_batch_up_to_the_smallest_cap() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let write = Submission::new(Profile::write_batched(), "work").keyed(9);
    let tickets: Vec<Ticket<'_, P, A>> = (0..5)
        .map(|i| {
            pool.submit(if i == 1 {
                write.sharing_at_most(3)
            } else {
                write
            })
            .unwrap()
        })
        .collect();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 2);
    assert_eq!(
        pool.members(&departures[0]).count(),
        3,
        "the second member asked for three at most"
    );
    assert_eq!(pool.members(&departures[1]).count(), 2);
    assert_eq!(tickets[0].request().role(), Role::Leader);
    assert_eq!(tickets[1].request().role(), Role::Member);
    assert_eq!(tickets[3].request().role(), Role::Leader);
    assert_eq!(tickets[4].request().role(), Role::Member);
    assert_eq!(pool.trip(departures[0].trip).weight(), 3);
}

#[test]
fn a_key_of_zero_shares_nothing() {
    let (pool, mut scheduler) = pool(4);
    let a = pool
        .submit(Submission::new(Profile::read(), "work"))
        .unwrap();
    let b = pool
        .submit(Submission::new(Profile::read(), "work"))
        .unwrap();
    let departures = pass(&mut scheduler, Instant::now());
    assert_eq!(departures.len(), 2);
    assert_ne!(a.request().trip(), b.request().trip());
}

#[test]
fn a_rider_may_join_in_flight_within_the_window() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let read = Submission::new(Profile::read(), "work").keyed(7);
    let a = pool.submit(read).unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    let b = pool.submit(read).unwrap();
    assert!(pass(&mut scheduler, now).is_empty(), "no new trip");
    assert_eq!(b.request().role(), Role::Rider);
    assert_eq!(b.request().trip(), a.request().trip());
    assert_eq!(pool.trip(departures[0].trip).cohort(u16::MAX), 2);
    assert_eq!(
        pool.members(&departures[0]).collect::<Vec<_>>(),
        [a.index()],
        "linked after the departure's last member, where its walk stops"
    );
    let late = pool.submit(read).unwrap();
    let after_window = now + scheduler.policy().ride_window(Urgency::Interactive) * 2;
    assert!(
        pass(&mut scheduler, after_window).is_empty(),
        "no slot for a new trip"
    );
    assert_eq!(
        late.request().role(),
        Role::Leader,
        "too late to ride: leads its own"
    );
    pool.complete(&departures[0]);
    let departures = pass(&mut scheduler, after_window);
    assert_eq!(
        (a.state(), b.state()),
        (State::Done, State::Done),
        "the rider too"
    );
    assert_eq!(departures.len(), 1, "and the late one goes");
    assert_eq!(departures[0].leader, late.index());
}

#[test]
fn a_rider_cancelled_before_it_is_seated_leaves_no_ticket_on_the_trip() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let read = Submission::new(Profile::read(), "work").keyed(7);
    let leader = pool.submit(read).unwrap();
    let rider = pool.submit(read).unwrap();
    let index = rider.index();
    drop(rider);
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "the leader still departs");
    assert_eq!(
        pool.members(&departures[0]).collect::<Vec<_>>(),
        [leader.index()]
    );
    let trip = pool.trip(departures[0].trip);
    assert_eq!(
        trip.tickets(),
        1,
        "every ticket belongs to a member in the list"
    );
    assert_eq!(trip.cohort(u16::MAX), 1);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "refused and freed"
    );
}

#[test]
fn a_rider_whose_trip_closes_as_it_joins_leads_a_new_one() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let read = Submission::new(Profile::read(), "work").keyed(7);
    let leader = pool.submit(read).unwrap();
    let first = pass(&mut scheduler, now);
    assert_eq!(first.len(), 1);
    let rider = pool.submit(read).unwrap();
    // A runner's `complete` closes the trip word first and pushes it to be retired last.
    // This is the instant between: closed, and still the open trip for its key.
    pool.shared().trips.get(first[0].trip).close();
    let second = pass(&mut scheduler, now);
    assert_eq!(second.len(), 1, "turned away from the trip: it leads");
    assert_eq!(second[0].leader, rider.index());
    assert_eq!(rider.request().role(), Role::Leader);
    assert_ne!(rider.request().trip(), first[0].trip);
    assert_eq!(
        pool.trip(first[0].trip).tickets(),
        1,
        "no ticket on the closed trip"
    );
    pool.complete(&first[0]);
    pool.complete(&second[0]);
    pass(&mut scheduler, now);
    assert_eq!((leader.state(), rider.state()), (State::Done, State::Done));
}

#[test]
fn cancelled_while_waiting_is_refused_and_freed() {
    let (pool, mut scheduler) = pool(1);
    let ticket = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let index = ticket.index();
    drop(ticket);
    assert!(
        pool.shared().requests.is_claimed(index),
        "the scheduler has the last touch"
    );
    assert!(pass(&mut scheduler, Instant::now()).is_empty());
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(pool.ledger().busy(), 0);
}

#[test]
fn cancelled_on_a_trip_runs_regardless_and_is_freed_at_the_end() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let ticket = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let index = ticket.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    drop(ticket);
    assert!(pool.shared().requests.is_claimed(index));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_promotion_moves_a_waiting_trip_up() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let busy = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    let deferred = pool
        .submit(Submission::new(
            Profile::write().with_urgency(Urgency::Deferred),
            "work",
        ))
        .unwrap();
    let interactive = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert!(pass(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(scheduler.waiting(), 2);

    deferred.promote(Urgency::Critical);
    assert_eq!(deferred.request().profile().urgency(), Urgency::Critical);
    pool.complete(&departures[0]);
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    assert_eq!(
        departures[0].leader,
        deferred.index(),
        "promoted past the interactive one"
    );
    assert_eq!(busy.state(), State::Done);
    assert_eq!(interactive.state(), State::Seated);
}

#[test]
fn an_entry_that_outlives_its_request_is_not_taken_for_the_next_claim_of_its_index() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let opportunistic = pool.shared().queue.ring(Urgency::Opportunistic);
    let low = Profile::write().with_urgency(Urgency::Opportunistic);
    // A producer has taken the front ticket of the opportunistic ring and not yet published.
    let blocked = opportunistic.take_ticket();
    let a = pool.submit(Submission::new(low, "a")).unwrap();
    let (index, serial) = (a.index(), pool.shared().requests.get(a.index()).serial());
    a.promote(Urgency::Interactive);
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "seated from the interactive ring");
    assert_eq!(departures[0].leader, index);
    assert_eq!(
        opportunistic.len(),
        2,
        "the stale entry waits behind the unpublished front"
    );
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(a.state(), State::Done);
    drop(a);
    assert!(!pool.shared().requests.is_claimed(index), "freed");

    // Another producer is caught the same way, so the next claim's own entry waits behind it.
    let held = opportunistic.take_ticket();
    let b = pool.submit(Submission::new(low, "b")).unwrap();
    assert_eq!(b.index(), index, "one thread claims the same index again");
    assert_ne!(pool.shared().requests.get(index).serial(), serial);

    // The front is published at last, as an entry of the index under the old serial.
    opportunistic.publish(blocked, Entry { index, serial }.to_bits());
    assert!(
        pass(&mut scheduler, now).is_empty(),
        "neither entry of the old request seats the new one"
    );
    assert_eq!(b.state(), State::Waiting);
    assert_eq!(scheduler.waiting(), 0);
    assert_eq!(
        opportunistic.len(),
        2,
        "the held slot, and the new entry behind it"
    );

    // The held slot is published, stale too; behind it, the new request's own entry.
    opportunistic.publish(held, Entry { index, serial }.to_bits());
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "seated once, from its own entry");
    assert_eq!(departures[0].leader, index);
    assert_eq!(pool.members(&departures[0]).collect::<Vec<_>>(), [index]);
    assert_eq!(b.state(), State::Seated);
    assert_eq!(b.request().trip(), departures[0].trip);
    assert_eq!(
        pool.trip(departures[0].trip).progress(),
        Progress::Underway,
        "on a fresh trip"
    );
    assert!(opportunistic.is_empty());
}

#[test]
fn an_entry_whose_serial_is_not_the_nodes_is_skipped_without_touching_the_node() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let busy = pool
        .submit(Submission::new(Profile::write(), "busy"))
        .unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "the one slot is taken");
    // The request's own entry waits behind a producer that has not published.
    let interactive = pool.shared().queue.ring(Urgency::Interactive);
    let blocked = interactive.take_ticket();
    let ticket = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let node = pool.shared().requests.get(ticket.index());
    let serial = node.serial();
    let wrong = Entry {
        index: ticket.index(),
        serial: serial.wrapping_add(1),
    };
    pool.shared().queue.push(Urgency::Critical, wrong);
    assert!(pass(&mut scheduler, now).is_empty());
    assert!(
        pool.shared().queue.ring(Urgency::Critical).is_empty(),
        "popped"
    );
    assert_eq!(
        scheduler.waiting(),
        0,
        "and nothing seated to wait for the slot"
    );
    assert_eq!(ticket.state(), State::Waiting);
    assert_eq!(
        ticket.request(),
        Request::new(Profile::write()),
        "the word as it was"
    );
    assert_eq!(node.serial(), serial);

    // Once its producer publishes and the slot is back, the request's own entry seats it.
    interactive.publish(blocked, wrong.to_bits());
    pool.complete(&departures[0]);
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    assert_eq!(departures[0].leader, ticket.index());
    assert_eq!(busy.state(), State::Done);
}

#[test]
fn deferred_goes_first_once_patience_runs_out() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let busy = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let departures = pass(&mut scheduler, now);
    let deferred = pool
        .submit(Submission::new(
            Profile::write().with_urgency(Urgency::Deferred),
            "work",
        ))
        .unwrap();
    let interactive = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    pass(&mut scheduler, now);
    pool.complete(&departures[0]);
    let later = now + scheduler.policy().patience * 2;
    let departures = pass(&mut scheduler, later);
    assert_eq!(
        departures[0].leader,
        deferred.index(),
        "it has waited long enough"
    );
    assert_eq!(busy.state(), State::Done);
    assert_eq!(interactive.state(), State::Seated);
}

#[test]
fn an_exclusive_job_fences_drains_and_runs_alone() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let busy = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let running = pass(&mut scheduler, now);
    assert_eq!(running.len(), 1);

    let exclusive = pool.submit(Submission::new(EXCLUSIVE, "work")).unwrap();
    assert!(
        pass(&mut scheduler, now).is_empty(),
        "waiting for the drain"
    );
    assert_eq!(pool.ledger().fence(), Fence::Raised);
    assert_eq!(exclusive.state(), State::Seated);

    let fenced_out = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert!(
        pass(&mut scheduler, now).is_empty(),
        "nothing ordinary passes a fence"
    );
    let probe = pool
        .submit(Submission::new(
            Profile::read().with_urgency(Urgency::Critical),
            "work",
        ))
        .unwrap();
    let passing = pass(&mut scheduler, now);
    assert_eq!(passing.len(), 1, "brief critical work passes");
    assert!(passing[0].passing);
    assert_eq!(passing[0].leader, probe.index());
    assert_eq!(pool.ledger().passing(), 1);

    pool.complete(&running[0]);
    assert_eq!(pool.ledger().busy(), 0, "drained");
    let alone = pass(&mut scheduler, now);
    assert_eq!(alone.len(), 1, "the exclusive job goes");
    assert!(alone[0].exclusive);
    assert_eq!(alone[0].leader, exclusive.index());
    assert_eq!(pool.ledger().fence(), Fence::Held);
    assert_eq!(busy.state(), State::Done);
    assert!(pass(&mut scheduler, now).is_empty(), "still fenced");

    pool.complete(&passing[0]);
    pool.complete(&alone[0]);
    assert_eq!(pool.ledger().fence(), Fence::Open);
    let after = pass(&mut scheduler, now);
    assert_eq!(after.len(), 1, "the fenced-out one goes at last");
    assert_eq!(after[0].leader, fenced_out.index());
    assert_eq!(
        (exclusive.state(), probe.state()),
        (State::Done, State::Done)
    );
}

#[test]
fn opportunistic_work_is_turned_away_when_there_is_no_room() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    assert_eq!(scheduler.policy().limits[Urgency::Opportunistic.index()], 1);
    let busy = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let departures = pass(&mut scheduler, now);
    let opportunistic =
        Submission::new(Profile::read().with_urgency(Urgency::Opportunistic), "work").keyed(5);
    let prefetch = pool.submit(opportunistic).unwrap();
    let rider = pool.submit(opportunistic).unwrap();
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(
        (prefetch.state(), rider.state()),
        (State::Refused, State::Refused),
        "turned away, its rider too: it never went"
    );
    assert_eq!(prefetch.request().trip(), 0, "and sits nowhere");
    assert_eq!(rider.request().trip(), 0);
    let abandoned = (1..=pool.shared().trips.capacity())
        .filter(|&trip| pool.trip(trip).progress() == Progress::Abandoned)
        .count();
    assert_eq!(abandoned, 1, "the trip's progress says it never went");
    assert_eq!(scheduler.waiting(), 0);
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(busy.state(), State::Done);
}

#[test]
fn a_raised_floor_holds_work_below_it_until_it_is_lowered() {
    let (pool, mut scheduler) = pool(4);
    let now = Instant::now();
    assert_eq!(
        pool.raise_floor(Urgency::Interactive).floor(),
        Urgency::Opportunistic
    );
    assert_eq!(pool.ledger().floor(), Urgency::Interactive);
    let at = |urgency| Submission::new(Profile::write().with_urgency(urgency), "work");
    let deferred = pool.submit(at(Urgency::Deferred)).unwrap();
    let prefetch = pool.submit(at(Urgency::Opportunistic)).unwrap();
    let interactive = pool.submit(at(Urgency::Interactive)).unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "only what is at or above the floor");
    assert_eq!(departures[0].leader, interactive.index());
    assert_eq!(deferred.state(), State::Seated, "below the floor: it waits");
    assert_eq!(
        prefetch.state(),
        State::Refused,
        "opportunistic: turned away"
    );
    assert!(scheduler.park(), "nothing more to do until the floor moves");

    pool.raise_floor(Urgency::Deferred);
    assert_eq!(
        pool.ledger().floor(),
        Urgency::Interactive,
        "a raise never lowers"
    );
    pool.lower_floor(Urgency::Critical);
    assert_eq!(
        pool.ledger().floor(),
        Urgency::Interactive,
        "a lower never raises"
    );

    pool.lower_floor(Urgency::Deferred);
    assert!(!scheduler.park(), "lowering the floor rings");
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "and what waited goes");
    assert_eq!(departures[0].leader, deferred.index());
}

#[test]
fn a_held_back_batch_lets_the_queue_behind_it_go_and_departs_when_the_hold_is_up() {
    let (pool, mut scheduler) = pool(1);
    // The hold counts from the pass that admits the batch, whose instant is made up, so this
    // costs no time.
    let hold = Duration::from_secs(1);
    scheduler.policy_mut().batch_hold = hold;
    let now = Instant::now();
    let batch = pool
        .submit(
            Submission::new(Profile::write_batched(), "batch")
                .keyed(9)
                .sharing_at_most(3),
        )
        .unwrap();
    let solo = pool
        .submit(Submission::new(Profile::write(), "solo"))
        .unwrap();

    let (passed, departures) = timed(&mut scheduler, now);
    assert_eq!(
        departures.len(),
        1,
        "the batch is held; the solo behind it is not"
    );
    assert_eq!(departures[0].leader, solo.index());
    assert_eq!(batch.state(), State::Seated);
    assert_eq!(scheduler.waiting(), 1);
    assert_eq!(
        passed.next,
        Some(now + hold),
        "next is the hold expiry, from the pass that admitted it"
    );
    pool.complete(&departures[0]);
    let (passed, departures) = timed(&mut scheduler, now + hold / 2);
    assert!(departures.is_empty(), "still held");
    assert_eq!(passed.next, Some(now + hold));

    let (passed, departures) = timed(&mut scheduler, now + hold);
    assert_eq!(departures.len(), 1, "the hold is up");
    assert_eq!(departures[0].leader, batch.index());
    assert_eq!(pool.members(&departures[0]).count(), 1, "it grew by nobody");
    assert_eq!(passed.next, None);
}

#[test]
fn the_waiting_queues_allocate_nothing_once_warm() {
    let (pool, mut scheduler) = pool(2);
    let cold = scheduler.waiting_capacity();
    // Held for the whole test: every pass uses one made-up instant, before the hold is up.
    scheduler.policy_mut().batch_hold = Duration::from_secs(1);
    let now = Instant::now();
    let batch = pool
        .submit(
            Submission::new(Profile::write_batched(), "batch")
                .keyed(9)
                .sharing_at_most(3),
        )
        .unwrap();
    let mut warm = 0;
    for round in 1..=20 {
        // Three come on odd rounds and one on even, so one is left behind every other pass.
        let fresh: Vec<Ticket<'_, P, A>> = (0..if round % 2 == 1 { 3 } else { 1 })
            .map(|_| {
                pool.submit(Submission::new(Profile::write(), "solo"))
                    .unwrap()
            })
            .collect();
        let departures = pass(&mut scheduler, now);
        assert_eq!(departures.len(), 2, "the batch is held; two behind it go");
        for departure in &departures {
            pool.complete(departure);
        }
        drop(fresh);
        if round == 2 {
            warm = scheduler.waiting_capacity();
        }
    }
    assert_eq!(batch.state(), State::Seated, "held throughout");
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

/// Holds and patience count from the pass that admits the request, not from its submission:
/// each deadline here is the admitting pass's `now`, which is made up, plus the hold or the
/// patience, whenever the request was submitted.
#[test]
fn next_is_the_earliest_of_the_hold_expiry_and_the_patience_deadline() {
    let (pool, mut scheduler) = pool(1);
    let hold = Duration::from_millis(10);
    scheduler.policy_mut().batch_hold = hold;
    let patience = scheduler.policy().patience;
    assert!(hold < patience);
    let now = Instant::now();
    let busy = pool
        .submit(Submission::new(Profile::write(), "busy"))
        .unwrap();
    let running = pass(&mut scheduler, now);
    assert_eq!(running.len(), 1);

    let deferred = pool
        .submit(Submission::new(
            Profile::write().with_urgency(Urgency::Deferred),
            "deferred",
        ))
        .unwrap();
    let admitted = now + Duration::from_millis(1);
    let (passed, departures) = timed(&mut scheduler, admitted);
    assert!(departures.is_empty(), "no slot");
    assert_eq!(
        passed.next,
        Some(admitted + patience),
        "next is the patience deadline, from the pass that admitted it"
    );

    let batch = pool
        .submit(
            Submission::new(Profile::write_batched(), "batch")
                .keyed(9)
                .sharing_at_most(3),
        )
        .unwrap();
    let batched = admitted + Duration::from_millis(1);
    let (passed, departures) = timed(&mut scheduler, batched);
    assert!(departures.is_empty());
    assert_eq!(passed.next, Some(batched + hold), "the hold expires first");

    pool.complete(&running[0]);
    let (passed, departures) = timed(&mut scheduler, batched + hold);
    assert_eq!(departures.len(), 1);
    assert_eq!(
        departures[0].leader,
        batch.index(),
        "interactive, hold up, patience not yet out"
    );
    assert_eq!(
        passed.next,
        Some(admitted + patience),
        "back to the patience deadline"
    );
    assert_eq!(busy.state(), State::Done);

    pool.complete(&departures[0]);
    let (passed, departures) = timed(&mut scheduler, batched + hold);
    assert_eq!(departures.len(), 1);
    assert_eq!(departures[0].leader, deferred.index());
    assert_eq!(passed.next, None, "nothing timed is left");
}

#[test]
fn fence_patience_sends_the_exclusive_job_beside_a_straggler() {
    let (pool, mut scheduler) = pool(2);
    let patience = Duration::from_millis(10);
    scheduler.policy_mut().fence_patience = patience;
    let now = Instant::now();
    let straggler = pool
        .submit(Submission::new(Profile::write(), "slow"))
        .unwrap();
    let running = pass(&mut scheduler, now);
    assert_eq!(running.len(), 1);

    let exclusive = pool.submit(Submission::new(EXCLUSIVE, "migrate")).unwrap();
    let (passed, departures) = timed(&mut scheduler, now);
    assert!(departures.is_empty(), "waiting for the drain");
    assert_eq!(pool.ledger().fence(), Fence::Raised);
    assert_eq!(passed.next, Some(now + patience), "raised at `now`");

    let (passed, departures) = timed(&mut scheduler, now + patience / 2);
    assert!(departures.is_empty(), "still waiting");
    assert_eq!(passed.next, Some(now + patience));

    let (passed, departures) = timed(&mut scheduler, now + patience);
    assert_eq!(departures.len(), 1, "out of patience: it goes");
    assert!(departures[0].exclusive);
    assert_eq!(departures[0].leader, exclusive.index());
    assert_eq!(pool.ledger().fence(), Fence::Held);
    assert_eq!(pool.ledger().busy(), 1, "beside the straggler");
    assert_eq!(passed.next, None);
    assert_eq!(straggler.state(), State::Seated);

    pool.complete(&running[0]);
    pool.complete(&departures[0]);
    assert_eq!(pool.ledger().fence(), Fence::Open);
    pass(&mut scheduler, now + patience);
    assert_eq!(
        (straggler.state(), exclusive.state()),
        (State::Done, State::Done)
    );
}

#[test]
fn an_exclusive_job_with_endless_patience_reports_no_deadline() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let _busy = pool
        .submit(Submission::new(Profile::write(), "busy"))
        .unwrap();
    assert_eq!(pass(&mut scheduler, now).len(), 1);
    let _exclusive = pool.submit(Submission::new(EXCLUSIVE, "migrate")).unwrap();
    let (passed, departures) = timed(&mut scheduler, now);
    assert!(departures.is_empty());
    assert_eq!(passed.next, None, "a completion will ring");
    let (passed, departures) = timed(&mut scheduler, now + Duration::from_secs(3600));
    assert!(departures.is_empty(), "still waiting for the drain");
    assert_eq!(passed.next, None);
}

#[test]
fn deferred_work_with_endless_patience_reports_no_deadline() {
    let (pool, mut scheduler) = pool(1);
    scheduler.policy_mut().patience = Duration::MAX;
    let now = Instant::now();
    let _busy = pool
        .submit(Submission::new(Profile::write(), "busy"))
        .unwrap();
    assert_eq!(pass(&mut scheduler, now).len(), 1);
    let _deferred = pool
        .submit(Submission::new(
            Profile::write().with_urgency(Urgency::Deferred),
            "deferred",
        ))
        .unwrap();
    let (passed, departures) = timed(&mut scheduler, now);
    assert!(departures.is_empty(), "no slot");
    assert_eq!(
        passed.next, None,
        "a patience that never runs out names no moment to wake at"
    );
}

/// A pass whose clock counts its reads: what departed, and how many reads.
fn counted<P, A>(scheduler: &mut Scheduler<P, A>, now: Instant) -> (Vec<Departure>, usize) {
    let mut reads = 0;
    let mut departures = Vec::new();
    scheduler.pass(
        || {
            reads += 1;
            now
        },
        &mut |departure| departures.push(departure),
    );
    (departures, reads)
}

#[test]
fn a_pass_reads_the_clock_only_for_what_is_timed() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    assert_eq!(
        counted(&mut scheduler, now).1,
        0,
        "an idle pass reads nothing"
    );

    // Unkeyed interactive writes: admitted, sent, retired and sent again, untimed.
    let a = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
    let b = pool.submit(Submission::new(Profile::write(), "b")).unwrap();
    let (departures, reads) = counted(&mut scheduler, now);
    assert_eq!((departures.len(), reads), (1, 0), "one slot, and no clock");
    pool.complete(&departures[0]);
    let (departures, reads) = counted(&mut scheduler, now);
    assert_eq!((departures.len(), reads), (1, 0), "a retired, b sent");
    assert_eq!(a.state(), State::Done);
    pool.complete(&departures[0]);
    assert_eq!(counted(&mut scheduler, now), (Vec::new(), 0));
    assert_eq!(b.state(), State::Done);

    // A keyed read is stamped as it departs, for the ride window; a rider joining in flight
    // reads the same stamp's clock once more, in its own pass.
    let leader = pool
        .submit(Submission::new(Profile::read(), "row").keyed(7))
        .unwrap();
    let (running, reads) = counted(&mut scheduler, now);
    assert_eq!((running.len(), reads), (1, 1), "stamped once");
    let rider = pool
        .submit(Submission::new(Profile::read(), "row").keyed(7))
        .unwrap();
    let (departures, reads) = counted(&mut scheduler, now);
    assert_eq!((departures.len(), reads), (0, 1), "the ride window");
    assert_eq!(rider.request().role(), Role::Rider);

    // Deferred work waiting for a slot: its patience is timed, once a pass however many
    // decisions use it.
    let _deferred = pool
        .submit(Submission::new(
            Profile::write().with_urgency(Urgency::Deferred),
            "later",
        ))
        .unwrap();
    let (departures, reads) = counted(&mut scheduler, now);
    assert_eq!((departures.len(), reads), (0, 1), "patience, read once");

    pool.complete(&running[0]);
    let (departures, _) = counted(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "the deferred write, now there is room");
    assert_eq!((leader.state(), rider.state()), (State::Done, State::Done));
    pool.complete(&departures[0]);
    counted(&mut scheduler, now);
}

/// Deferred work and held batches are timed from the pass that admits them, which reads its
/// clock once however many it admits; the work beside them that needs no time costs nothing
/// more. The hold and the patience count from that pass's instant.
#[test]
fn timed_work_is_stamped_by_the_pass_that_admits_it_with_one_read() {
    let (pool, mut scheduler) = pool(1);
    let hold = Duration::from_millis(5);
    scheduler.policy_mut().batch_hold = hold;
    let patience = scheduler.policy().patience;
    let now = Instant::now();
    let _busy = pool
        .submit(Submission::new(Profile::write(), "busy"))
        .unwrap();
    let (running, reads) = counted(&mut scheduler, now);
    assert_eq!(
        (running.len(), reads),
        (1, 0),
        "untimed, even with a hold set"
    );

    let deferred = Submission::new(Profile::write().with_urgency(Urgency::Deferred), "later");
    let _later: Vec<Ticket<'_, P, A>> = (0..3).map(|_| pool.submit(deferred).unwrap()).collect();
    let rows = Submission::new(Profile::write_batched(), "rows")
        .keyed(9)
        .sharing_at_most(4);
    let _rows: Vec<Ticket<'_, P, A>> = (0..2).map(|_| pool.submit(rows).unwrap()).collect();
    let _plain = pool
        .submit(Submission::new(Profile::write(), "plain"))
        .unwrap();
    let admitted = now + Duration::from_millis(1);
    let mut reads = 0;
    let passed = scheduler.pass(
        || {
            reads += 1;
            admitted
        },
        &mut |_| panic!("no slot"),
    );
    assert_eq!(reads, 1, "three deferred trips and a batch: one read");
    assert_eq!(
        passed.next,
        Some(admitted + hold),
        "the hold is up first, counted from the admitting pass"
    );
    // The hold runs out: the batch is no longer held, though it still has no slot, and the
    // patience is what is timed now, from the same pass.
    let (passed, departures) = timed(&mut scheduler, admitted + hold);
    assert!(departures.is_empty(), "no slot");
    assert_eq!(passed.next, Some(admitted + patience));
    pool.complete(&running[0]);
}

/// Opportunistic work needs no time, so it is admitted untimed. Promoted to deferred while it
/// waits, here behind a raised fence, it counts its patience from the pass that moves it.
#[test]
fn work_promoted_to_deferred_counts_its_patience_from_the_pass_that_moves_it() {
    let (pool, mut scheduler) = pool(1);
    let patience = scheduler.policy().patience;
    let now = Instant::now();
    let _busy = pool
        .submit(Submission::new(Profile::write(), "busy"))
        .unwrap();
    let running = pass(&mut scheduler, now);
    assert_eq!(running.len(), 1);
    // An exclusive job raises the fence and waits for the drain, for ever by default; the
    // opportunistic write behind it waits too, untimed.
    let _exclusive = pool.submit(Submission::new(EXCLUSIVE, "migrate")).unwrap();
    let low = pool
        .submit(Submission::new(
            Profile::write().with_urgency(Urgency::Opportunistic),
            "low",
        ))
        .unwrap();
    let (passed, departures) = counted_timed(&mut scheduler, now);
    assert!(departures.is_empty());
    assert_eq!(pool.ledger().fence(), Fence::Raised);
    assert_eq!(low.state(), State::Seated, "waiting behind the fence");
    assert_eq!(passed.next, None, "nothing timed");

    low.promote(Urgency::Deferred);
    let moved = now + Duration::from_millis(3);
    let (passed, departures) = counted_timed(&mut scheduler, moved);
    assert!(departures.is_empty(), "still fenced");
    assert_eq!(
        passed.next,
        Some(moved + patience),
        "deferred now, from the pass that moved it"
    );
    let (passed, _) = counted_timed(&mut scheduler, moved + patience / 2);
    assert_eq!(passed.next, Some(moved + patience), "and not again");
    pool.complete(&running[0]);
}

/// A batch admitted while the policy held no batches was not stamped, so a hold set later does
/// not hold it: it goes as soon as there is a slot.
#[test]
fn a_batch_admitted_while_the_policy_held_none_is_not_held_by_a_hold_set_since() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let _busy = pool
        .submit(Submission::new(Profile::write(), "busy"))
        .unwrap();
    let running = pass(&mut scheduler, now);
    let rows = pool
        .submit(
            Submission::new(Profile::write_batched(), "rows")
                .keyed(9)
                .sharing_at_most(4),
        )
        .unwrap();
    let (departures, reads) = counted(&mut scheduler, now);
    assert_eq!((departures.len(), reads), (0, 0), "no hold, no stamp");
    scheduler.policy_mut().batch_hold = Duration::from_secs(1);
    pool.complete(&running[0]);
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1, "not held");
    assert_eq!(departures[0].leader, rows.index());
    pool.complete(&departures[0]);
}

/// `timed`, through a function clock, as the drivers pass it.
fn counted_timed<P, A>(scheduler: &mut Scheduler<P, A>, now: Instant) -> (Passed, Vec<Departure>) {
    let mut departures = Vec::new();
    let passed = scheduler.pass(|| now, &mut |departure| departures.push(departure));
    (passed, departures)
}

/// A pass takes at most a ring's capacity from each ring: all it can hold, so every ring is
/// swept every pass, but a ring refilled while the pass runs is not followed for ever. What
/// is left waits for the next pass, which the bell makes sure of.
#[test]
fn a_pass_takes_at_most_a_ring_from_each_ring_and_rings_for_the_rest() {
    const N: u16 = 4;
    let (pool, mut scheduler) = Pool::<P, A>::new(N, N, Policy::for_slots(N));
    let now = Instant::now();
    let queue = &pool.shared().queue;
    let ring = queue.ring(Urgency::Deferred);
    let capacity = ring.capacity();
    // A ring full of entries that outlived their requests: the first index, at a serial it
    // never had.
    let stale = Entry {
        index: 1,
        serial: u16::MAX,
    };
    for _ in 0..capacity {
        queue.push(Urgency::Deferred, stale);
    }
    let deferred = Submission::new(Profile::write().with_urgency(Urgency::Deferred), "work");
    thread::scope(|scope| {
        // Two more find it full, and wait for the scheduler to make room as it pops.
        let submitters: Vec<_> = (0..2)
            .map(|_| scope.spawn(|| pool.submit(deferred).unwrap()))
            .collect();
        while queue.stalls() < 2 {
            thread::yield_now();
        }
        assert!(pass(&mut scheduler, now).is_empty(), "nothing live in it");
        // Each pushes once the pass has made room: while it runs, or as soon after as the
        // system gives its thread a processor.
        let tickets: Vec<Ticket<'_, P, A>> = submitters
            .into_iter()
            .map(|submitter| submitter.join().unwrap())
            .collect();
        assert_eq!(
            ring.len(),
            2,
            "a ring's worth taken and no more: the two pushed as the pass made room are left"
        );
        assert!(!scheduler.park(), "rung: there is more to take");
        let departures = pass(&mut scheduler, now);
        assert_eq!(departures.len(), 2, "the next pass takes them");
        assert!(queue.is_empty());
        for departure in &departures {
            pool.complete(departure);
        }
        assert!(pass(&mut scheduler, now).is_empty());
        assert!(scheduler.park(), "nothing more: it may sleep");
        assert!(tickets.iter().all(|ticket| ticket.state() == State::Done));
    });
}

/// A request promoted twice leaves a stale entry in each ring below the one that has it. The
/// pass sweeps them all, every pass, however many live entries the rings above hold, so they
/// never pile up: a lower ring that filled with them would stall its next push, and for ever
/// if the push came from a runner inline on the scheduler's own thread.
#[test]
fn stale_entries_of_requests_promoted_twice_are_swept_every_pass() {
    const N: u16 = 4;
    let (pool, mut scheduler) = Pool::<P, A>::new(N, N, Policy::for_slots(N));
    let now = Instant::now();
    let deferred = Submission::new(Profile::write().with_urgency(Urgency::Deferred), "work");
    let queue = &pool.shared().queue;
    for _round in 0..3 {
        let tickets: Vec<Ticket<'_, P, A>> =
            (0..N).map(|_| pool.submit(deferred).unwrap()).collect();
        for ticket in &tickets {
            ticket.promote(Urgency::Interactive);
            ticket.promote(Urgency::Critical);
        }
        assert_eq!(queue.len(), 3 * usize::from(N), "one entry in each ring");
        let departures = pass(&mut scheduler, now);
        assert_eq!(
            departures.len(),
            usize::from(N),
            "every request goes, at critical"
        );
        assert!(queue.is_empty(), "the stale entries went with them");
        for departure in &departures {
            pool.complete(departure);
        }
        assert!(pass(&mut scheduler, now).is_empty());
        assert!(tickets.iter().all(|ticket| ticket.state() == State::Done));
    }
    assert_eq!(queue.stalls(), 0, "no push ever found a ring full");
}

/// The same, with a runner inline in dispatch that submits a deferred follow-up on the
/// scheduler's own thread, in rounds that overlap. Were the stale entries left to pile up, the
/// follow-up would find the deferred ring full and wait for its one consumer, the thread it
/// runs on, and the pass would never return.
#[test]
fn a_runner_inline_in_dispatch_that_submits_finds_room_in_its_ring() {
    let (done_tx, done_rx) = std::sync::mpsc::channel::<String>();
    let worker = thread::spawn(move || {
        const N: u16 = 4;
        let (pool, mut scheduler) = Pool::<P, A>::new(N, N, Policy::for_slots(N));
        let now = Instant::now();
        let deferred = Submission::new(Profile::write().with_urgency(Urgency::Deferred), "work");
        let follow_up = core::cell::Cell::new(false);
        let mut previous: Vec<Ticket<'_, P, A>> = Vec::new();
        for round in 0..4 {
            // Last round's tickets go now; this round's pass finishes their requests.
            previous.clear();
            let tickets: Vec<Ticket<'_, P, A>> =
                (0..N / 2).map(|_| pool.submit(deferred).unwrap()).collect();
            for ticket in &tickets {
                ticket.promote(Urgency::Interactive);
                ticket.promote(Urgency::Critical);
            }
            // Only once the ring would have filled, had the stale entries been left: a
            // follow-up holds its index until the next pass refuses it, and the pool has four.
            follow_up.set(round == 3);
            let ring = pool.shared().queue.ring(Urgency::Deferred);
            done_tx
                .send(format!(
                    "round {round}: deferred ring {} of {} before its pass",
                    ring.len(),
                    ring.capacity()
                ))
                .unwrap();
            let mut followed: Vec<Ticket<'_, P, A>> = Vec::new();
            scheduler.pass(now, &mut |departure| {
                for member in pool.members(&departure) {
                    let _ = pool.payload(member);
                    let _ = pool.answer(member, 1);
                }
                pool.complete(&departure);
                if follow_up.get() {
                    followed.push(pool.submit(deferred).expect("a free index"));
                }
            });
            drop(followed);
            previous = tickets;
        }
        drop(previous);
        while !(scheduler.pass(now, &mut |d| pool.complete(&d)).departed == 0 && scheduler.park()) {
        }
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
                "the pass never returned: its runner waits on a full ring for the pass\n{}",
                log.join("\n")
            ),
        }
    }
    worker.join().unwrap();
}

#[test]
fn a_pass_ends_under_a_flood_of_requests_submitted_and_dropped() {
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
        // Each pass returns, however fast the flood refills what it frees.
        let deadline = Instant::now() + Duration::from_secs(if cfg!(miri) { 600 } else { 10 });
        for _ in 0..if cfg!(miri) { 3 } else { 200 } {
            for departure in pass(&mut scheduler, Instant::now()) {
                pool.complete(&departure);
            }
            assert!(Instant::now() < deadline, "passes did not end");
        }
        stop.store(true, Ordering::Relaxed);
    });
    while !(pass(&mut scheduler, Instant::now()).is_empty() && scheduler.park()) {}
    assert_eq!(pool.ledger().busy(), 0);
    assert!(pool.shared().queue.is_empty());
}

/// A runner the system takes off its processor half way through putting its trip where the
/// scheduler finds it has put nothing yet, and holds up nobody: a trip completed beside it is
/// retired without it, and its request's place in the table comes back. The trips went in a
/// ring once, where that runner held the front and everything completed behind it until it
/// ran again; with tasks leasing a few slots in a loop the table filled with finished
/// requests, and the next caller was told `Full`.
#[test]
fn a_completion_caught_half_way_holds_up_no_other() {
    let (pool, mut scheduler) = pool(2);
    let now = Instant::now();
    let a = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let b = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 2);
    let (caught, done) = if departures[0].leader == a.index() {
        (&a, &b)
    } else {
        (&b, &a)
    };
    // The first trip's runner has seen the other's trip on top and written its place, and
    // not yet put its own on.
    pool.complete(&departures[1]);
    pool.shared()
        .retired
        .begin_put(usize::from(departures[0].trip));
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(done.state(), State::Done, "retired past the one caught");
    assert_eq!(caught.state(), State::Seated, "which is not over yet");
    // It runs again.
    pool.complete(&departures[0]);
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(caught.state(), State::Done);
    assert_eq!(pool.ledger().busy(), 0);
}

#[test]
fn open_ended_holds_are_refused_by_the_default_policy() {
    let (pool, mut scheduler) = pool(2);
    let feed = Profile::new(
        Effect::ReadOnly,
        Hold::OpenEnded,
        Sharing::Rideable,
        Urgency::Interactive,
    );
    let ticket = pool.submit(Submission::new(feed, "work")).unwrap();
    assert!(pass(&mut scheduler, Instant::now()).is_empty());
    assert_eq!(ticket.state(), State::Refused);
}

#[test]
fn the_pool_fills_and_frees() {
    let (pool, mut scheduler) = Pool::<P, A>::new(1, 2, Policy::for_slots(1));
    let a = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let b = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert_eq!(
        pool.submit(Submission::new(Profile::write(), "work")).err(),
        Some(Full)
    );
    let departures = pass(&mut scheduler, Instant::now());
    pool.complete(&departures[0]);
    pass(&mut scheduler, Instant::now());
    drop(a);
    assert!(
        pool.submit(Submission::new(Profile::write(), "work"))
            .is_ok(),
        "room again"
    );
    drop(b);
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
    let mut ticket = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert!(Pin::new(&mut ticket).poll(&mut cx).is_pending());
    assert!(
        Pin::new(&mut ticket).poll(&mut cx).is_pending(),
        "registering again is free"
    );
    let departures = pass(&mut scheduler, now);
    assert!(
        Pin::new(&mut ticket).poll(&mut cx).is_pending(),
        "under way"
    );
    assert_eq!(counter.0.load(Ordering::Acquire), 0);
    assert_eq!(pool.answer(departures[0].leader, 7), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(counter.0.load(Ordering::Acquire), 1, "woken when finished");
    assert_eq!(
        Arc::strong_count(&counter),
        3,
        "woken by reference: the slot keeps its clone"
    );
    assert_eq!(answered(Pin::new(&mut ticket).poll(&mut cx)), Some(7));
    assert_eq!(counter.0.load(Ordering::Acquire), 1);
    assert_eq!(
        answered(Pin::new(&mut ticket).poll(&mut cx)),
        Some(7),
        "the answer stays put: polling again reads it again"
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
    let round = |waker: &std::task::Waker, scheduler: &mut Scheduler<P, A>| {
        let mut ticket = pool
            .submit(Submission::new(Profile::write(), "work"))
            .unwrap();
        let index = ticket.index();
        assert!(ticket.poll(&mut Context::from_waker(waker)).is_pending());
        assert!(
            ticket.poll(&mut Context::from_waker(waker)).is_pending(),
            "registered once"
        );
        let departures = pass(scheduler, now);
        assert_eq!(pool.answer(departures[0].leader, 7), Ok(()));
        pool.complete(&departures[0]);
        pass(scheduler, now);
        assert_eq!(
            answered(ticket.poll(&mut Context::from_waker(waker))),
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
    let mut ticket = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert!(
        ticket
            .poll(&mut Context::from_waker(&second_waker))
            .is_pending()
    );
    let departures = pass(&mut scheduler, now);
    drop(ticket);
    assert_eq!(Arc::strong_count(&second), 3, "kept until the finish");
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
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
    let run = |scheduler: &mut Scheduler<P, A>| {
        let departures = pass(scheduler, now);
        for departure in &departures {
            assert_eq!(pool.answer(departure.leader, 1), Ok(()));
            pool.complete(departure);
        }
        pass(scheduler, now);
    };
    let mut ticket = pool
        .submit(Submission::new(Profile::write(), "one"))
        .unwrap();
    let index = ticket.index();
    assert!(ticket.poll(&mut Context::from_waker(&waker)).is_pending());
    run(&mut scheduler);
    assert_eq!(
        answered(ticket.poll(&mut Context::from_waker(&waker))),
        Some(1)
    );
    drop(ticket);
    assert_eq!(previous.0.load(Ordering::Acquire), 1);
    // Another task submits, and its request finishes before it polls.
    let ticket = pool
        .submit(Submission::new(Profile::write(), "two"))
        .unwrap();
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
fn a_refusal_wakes_too() {
    let (pool, mut scheduler) = pool(1);
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&counter));
    let mut cx = Context::from_waker(&waker);
    let feed = Profile::new(
        Effect::ReadOnly,
        Hold::OpenEnded,
        Sharing::Singular,
        Urgency::Interactive,
    );
    let mut ticket = pool.submit(Submission::new(feed, "work")).unwrap();
    assert!(Pin::new(&mut ticket).poll(&mut cx).is_pending());
    pass(&mut scheduler, Instant::now());
    assert_eq!(counter.0.load(Ordering::Acquire), 1);
    assert_eq!(
        Pin::new(&mut ticket).poll(&mut cx),
        Poll::Ready(Outcome::Refused)
    );
}

#[test]
fn a_caller_sees_the_finish_as_one_step_and_one_wake() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&counter));
    let mut ticket = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let index = ticket.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(pool.answer(index, 7), Ok(()));
    assert!(
        ticket.poll(&mut Context::from_waker(&waker)).is_pending(),
        "registered, and finished as its runner completes the trip"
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
        pool.complete(&departures[0]);
        completed.store(true, Ordering::Release);
    });
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(seen, [State::Seated, State::Done], "nothing between");
    assert_eq!(counter.0.load(Ordering::Acquire), 1, "and one wake");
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
    let write = Submission::new(Profile::write_batched(), "").keyed(9);
    let tickets: Vec<Ticket<'_, P, A>> = ["one", "two", "three"]
        .into_iter()
        .map(|name| {
            pool.submit(Submission {
                payload: name,
                ..write
            })
            .unwrap()
        })
        .collect();
    let departures = pass(&mut scheduler, Instant::now());
    assert_eq!(departures.len(), 1);
    assert_eq!(pool.members(&departures[0]).count(), 3);
    let payloads: Vec<Option<P>> = pool
        .members(&departures[0])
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
fn answers_reach_callers_as_done() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert!(ticket.poll(&mut cx).is_pending());
    let departures = pass(&mut scheduler, now);
    assert_eq!(pool.answer(departures[0].leader, 42), Ok(()));
    assert_eq!(
        pool.answer(departures[0].leader, 43),
        Err(43),
        "one answer per request"
    );
    assert!(
        ticket.poll(&mut cx).is_pending(),
        "answered but not finished"
    );
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(ticket.poll(&mut cx)), Some(42));
}

#[test]
fn riders_read_the_leaders_answer_in_place() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").keyed(7);
    let mut leader = pool.submit(read).unwrap();
    let mut rider = pool.submit(read).unwrap();
    let index = leader.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    let mut late = pool.submit(read).unwrap();
    assert!(pass(&mut scheduler, now).is_empty(), "rides in flight");
    assert_eq!(late.request().role(), Role::Rider);
    assert_eq!(
        readers(&pool, index),
        Readers {
            count: 3,
            finished: false
        },
        "the leader's ticket and two riders"
    );
    assert_eq!(pool.answer(departures[0].leader, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(
        readers(&pool, index),
        Readers {
            count: 3,
            finished: true
        }
    );
    let Poll::Ready(Outcome::Done(a)) = leader.poll(&mut cx) else {
        panic!("answered")
    };
    let Poll::Ready(Outcome::Done(b)) = rider.poll(&mut cx) else {
        panic!("the rider too")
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
        "three tickets' claims and three answers"
    );
    assert!(
        !pool.shared().requests.answer(rider.index()).is_full(),
        "a rider's own cell holds nothing"
    );
    assert_eq!(
        readers(&pool, rider.index()),
        Readers {
            count: 1,
            finished: true
        },
        "and only its ticket reads it"
    );
}

#[test]
fn try_unwrap_takes_the_answer_only_for_the_sole_reader() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").keyed(7);
    let mut leader = pool.submit(read).unwrap();
    let mut rider = pool.submit(read).unwrap();
    let index = leader.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(a)) = leader.poll(&mut cx) else {
        panic!("answered")
    };
    let Poll::Ready(Outcome::Done(b)) = rider.poll(&mut cx) else {
        panic!("the rider too")
    };
    let b = b
        .try_unwrap()
        .expect_err("the leader's answer and both tickets read it too");
    drop(a);
    drop(leader);
    let b = b
        .try_unwrap()
        .expect_err("the rider's ticket still reads it");
    drop(rider);
    assert!(pool.shared().requests.is_claimed(index));
    assert_eq!(b.try_unwrap(), Ok(42), "the sole reader takes it");
    assert!(
        !pool.shared().requests.is_claimed(index),
        "and frees the index"
    );
}

/// `try_unwrap` frees the index while it runs, and another thread claims it at once and has an
/// answer written into the very cell the value came out of. Nothing of the answer is borrowed
/// into the cell by then, so under Miri this is neither a protector violation nor a race.
#[test]
fn try_unwrap_frees_the_index_with_nothing_borrowed_from_the_cell() {
    let (pool, mut scheduler) = Pool::<(), Box<u64>>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::read(), ())).unwrap();
    let index = ticket.index();
    let departures = pass(&mut scheduler, now);
    assert!(pool.answer(index, Box::new(7)).is_ok());
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(answer)) = ticket.poll(&mut cx) else {
        panic!("answered")
    };
    drop(ticket);
    thread::scope(|scope| {
        let pool = &pool;
        scope.spawn(move || {
            // The next claimer, as soon as there is room, and its runner answering into the
            // same cell.
            let next = loop {
                match pool.submit(Submission::new(Profile::read(), ())) {
                    Ok(next) => break next,
                    Err(Full) => thread::yield_now(),
                }
            };
            assert_eq!(next.index(), index, "one index: the same cell");
            let departures = pass(&mut scheduler, now);
            assert!(pool.answer(index, Box::new(8)).is_ok());
            pool.complete(&departures[0]);
        });
        assert_eq!(answer.try_unwrap().map(|value| *value), Ok(7));
    });
}

#[test]
fn a_rider_dropped_in_flight_leaves_the_count_exact() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").keyed(7);
    let mut leader = pool.submit(read).unwrap();
    let rider = pool.submit(read).unwrap();
    let (index, gone) = (leader.index(), rider.index());
    let departures = pass(&mut scheduler, now);
    assert_eq!(readers(&pool, index).count, 2);
    drop(rider);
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
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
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
        "left on the rider's behalf"
    );
    assert_eq!(answered(leader.poll(&mut cx)), Some(42));
    drop(leader);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_leader_dropped_in_flight_leaves_its_answer_to_its_riders() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").keyed(7);
    let leader = pool.submit(read).unwrap();
    let mut rider = pool.submit(read).unwrap();
    let index = leader.index();
    let departures = pass(&mut scheduler, now);
    drop(leader);
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert!(
        pool.shared().requests.is_claimed(index),
        "the rider still reads it"
    );
    let Poll::Ready(Outcome::Done(answer)) = rider.poll(&mut cx) else {
        panic!("answered")
    };
    assert_eq!(*answer, 42);
    drop(rider);
    assert!(
        pool.shared().requests.is_claimed(index),
        "and so does the answer"
    );
    drop(answer);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the last reader out frees it"
    );
}

#[test]
fn the_index_is_freed_when_the_last_answer_drops() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let index = ticket.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(first)) = ticket.poll(&mut cx) else {
        panic!("answered")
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
        !pool.shared().requests.answer(index).is_full(),
        "and drops the answer"
    );
}

/// The ticket, an answer and 2^17 - 1 clones of it: more readers than sixteen bits hold, none of
/// them forgotten, and as many as would have read as last out with a live answer in the cell.
#[test]
#[cfg_attr(
    miri,
    ignore = "ten minutes of Miri for a count: the cell is freed the way a fan-out of two frees it"
)]
fn a_fan_out_past_sixteen_bits_keeps_its_answer_and_frees_it_once() {
    let (pool, mut scheduler) = Pool::<(), Box<u64>>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::read(), ())).unwrap();
    let index = ticket.index();
    let departures = pass(&mut scheduler, now);
    assert!(pool.answer(index, Box::new(7)).is_ok());
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(answer)) = ticket.poll(&mut cx) else {
        panic!("answered")
    };
    let clones: Vec<_> = (0..131_071).map(|_| answer.clone()).collect();
    assert_eq!(ticket.state(), State::Done, "finished, whatever the count");
    drop(ticket);
    assert_eq!(**answer, 7, "not freed by the ticket going");
    drop(clones);
    assert!(pool.shared().requests.is_claimed(index));
    assert_eq!(**answer, 7, "nor by the clones");
    drop(answer);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the last reader out frees it"
    );
}

/// 2^30 readers, the cheap way, of a request with one ticket and one answer. A clone, a poll and
/// a ride are each turned away on the thread that asked, and leave the word as they found it.
#[test]
fn a_request_at_the_limit_turns_readers_away_and_carries_on() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ticket = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let index = ticket.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(answer)) = ticket.poll(&mut cx) else {
        panic!("answered")
    };
    let word = pool.shared().requests.get(index).readers();
    word.reset(LIMIT);
    word.finish();
    assert!(catch_unwind(AssertUnwindSafe(|| answer.clone())).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| ticket.poll(&mut cx))).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| pool.ride(&ticket))).is_err());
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
    assert_eq!(*answer.clone(), 42, "and nothing else was any the worse");
    drop(ticket);
    drop(answer);
    assert!(!pool.shared().requests.is_claimed(index));
}

/// A runner completes a trip it has already completed, and someone completes a trip that never
/// was. Only a build with no debug assertions gets past either. The second complete of a trip
/// finds it over and gives nothing back: the slot and the weight went with the first, and the
/// trip is where the scheduler finds it already. The made-up one finds wrong counts, still a
/// pool, and a scheduler that goes on.
#[test]
#[cfg(not(debug_assertions))] // a debug assertion catches it first
fn a_second_complete_is_nothing_and_a_made_up_one_is_wrong_counts_and_nothing_worse() {
    /// The ledger's weight lane, full: thirty-one bits.
    const WEIGHT_ALL: u32 = (1 << 31) - 1;
    let opportunistic = Urgency::Opportunistic;
    let now = Instant::now();
    {
        let (pool, mut scheduler) = pool(2);
        let ticket = pool
            .submit(Submission::new(Profile::write(), "work"))
            .unwrap();
        let departures = pass(&mut scheduler, now);
        pool.complete(&departures[0]);
        pool.complete(&departures[0]);
        assert_eq!(pool.ledger(), Ledger::new(2), "one slot back, not two");
        assert!(pass(&mut scheduler, now).is_empty());
        assert_eq!(ticket.state(), State::Done, "finished once");
        // Nor after the trip is retired, while its index names no other.
        pool.complete(&departures[0]);
        assert_eq!(pool.ledger(), Ledger::new(2));
        assert!(pass(&mut scheduler, now).is_empty());
    }
    let (pool, mut scheduler) = pool(2);
    pool.complete(&Departure {
        trip: 1,
        slot: 1,
        leader: 1,
        last: 1,
        exclusive: false,
        passing: true,
    });
    assert_eq!(
        pool.ledger(),
        Ledger::of(0, u8::MAX, opportunistic, Fence::Open, 2).with_weight(WEIGHT_ALL)
    );
    assert!(pass(&mut scheduler, now).is_empty());
}

/// A trip completed under its runner: its members read unanswered, the runner's answer lands
/// late in a cell that still holds readers, and its own complete comes second. Each value is
/// still dropped once, and each index freed once, with boxes in the cells to show it.
#[test]
#[cfg(not(debug_assertions))] // a debug assertion catches it first
fn a_complete_under_the_runner_finishes_early_and_frees_each_index_once() {
    let (pool, mut scheduler) = Pool::<Box<u64>, Box<u64>>::new(1, 2, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = || Submission::new(Profile::read(), Box::new(1)).keyed(7);
    let mut leader = pool.submit(read()).unwrap();
    let mut rider = pool.submit(read()).unwrap();
    let (first, second) = (leader.index(), rider.index());
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    pool.complete(&departures[0]);
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(leader.state(), State::Done);
    assert!(matches!(
        leader.poll(&mut cx),
        Poll::Ready(Outcome::Unanswered)
    ));
    assert!(pool.answer(first, Box::new(9)).is_ok());
    let Poll::Ready(Outcome::Done(answer)) = rider.poll(&mut cx) else {
        panic!("it reads the cell as it finds it")
    };
    assert_eq!(**answer, 9);
    assert_eq!(pool.payload(first).as_deref(), Some(&1));
    pool.complete(&departures[0]);
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(pool.ledger().floor(), Urgency::Opportunistic);
    drop(leader);
    assert_eq!(**answer, 9);
    drop(rider);
    assert!(pool.shared().requests.is_claimed(first));
    assert!(!pool.shared().requests.is_claimed(second));
    drop(answer);
    assert!(!pool.shared().requests.is_claimed(first));
    assert!(!pool.shared().requests.answer(first).is_full());
    assert!(!pool.shared().requests.payload(second).is_full());
}

#[test]
fn a_ride_of_a_ticket_in_flight_resolves_with_its_answer() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut a = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    let mut e = pool.ride(&a).unwrap();
    assert_eq!(
        readers(&pool, a.index()).count,
        2,
        "the ride reads it from the start"
    );
    assert!(pass(&mut scheduler, now).is_empty(), "no trip of its own");
    assert_eq!(e.request().role(), Role::Rider);
    assert_eq!(e.request().trip(), a.request().trip());
    assert_eq!(e.state(), State::Seated);
    assert_eq!(pool.answer(a.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(x)) = a.poll(&mut cx) else {
        panic!("answered")
    };
    let Poll::Ready(Outcome::Done(y)) = e.poll(&mut cx) else {
        panic!("the ride too")
    };
    assert_eq!(*y, 42);
    assert!(ptr::eq(&*x, &*y), "a singular write, shared all the same");
}

#[test]
fn a_ride_of_a_finished_ticket_resolves_at_once() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let a = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let index = a.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(a.state(), State::Done);
    let mut e = pool.ride(&a).unwrap();
    assert!(
        pass(&mut scheduler, now).is_empty(),
        "no trip: finished as it is seated"
    );
    assert_eq!(e.state(), State::Done);
    assert_eq!(answered(e.poll(&mut cx)), Some(42));
    drop(a);
    assert!(
        pool.shared().requests.is_claimed(index),
        "the ride still reads it"
    );
    drop(e);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_ride_of_a_rider_reads_the_leader() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").keyed(7);
    let leader = pool.submit(read).unwrap();
    let rider = pool.submit(read).unwrap();
    let index = leader.index();
    let departures = pass(&mut scheduler, now);
    let leader_of = |ticket: &Ticket<'_, P, A>| pool.shared().requests.get(ticket.index()).leader();
    let mut seated = pool.ride(&rider).unwrap();
    assert_eq!(leader_of(&seated), index, "straight to the leader");
    assert_eq!(
        (
            readers(&pool, index).count,
            readers(&pool, rider.index()).count
        ),
        (3, 1)
    );
    // A ride of a rider not yet seated targets the rider, and follows it to the leader when
    // the scheduler seats them both.
    let late = pool.submit(read).unwrap();
    let mut following = pool.ride(&late).unwrap();
    assert_eq!(leader_of(&following), late.index());
    assert_eq!(readers(&pool, late.index()).count, 2);
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(late.request().role(), Role::Rider);
    assert_eq!(leader_of(&following), index, "followed");
    assert_eq!(
        (
            readers(&pool, index).count,
            readers(&pool, late.index()).count
        ),
        (5, 1),
        "the claim moved"
    );
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(seated.poll(&mut cx)), Some(42));
    assert_eq!(answered(following.poll(&mut cx)), Some(42));
}

/// A ride of a ride not yet seated targets that ride, not the request it names: the scheduler
/// moves the ride's claim as it seats it, so what it named may be released under a later add.
/// The scheduler follows both to the leader, and a ride of the seated ride goes straight there.
#[test]
fn a_ride_of_a_waiting_ride_targets_the_ride() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").keyed(7);
    let leader = pool.submit(read).unwrap();
    let rider = pool.submit(read).unwrap();
    let leader_of = |ticket: &Ticket<'_, P, A>| pool.shared().requests.get(ticket.index()).leader();
    let ride = pool.ride(&rider).unwrap();
    let mut second = pool.ride(&ride).unwrap();
    assert_eq!(leader_of(&ride), rider.index());
    assert_eq!(
        leader_of(&second),
        ride.index(),
        "the ride, not what it names"
    );
    assert_eq!(
        (
            readers(&pool, rider.index()).count,
            readers(&pool, ride.index()).count
        ),
        (2, 2)
    );
    let departures = pass(&mut scheduler, now);
    assert_eq!(
        (leader_of(&ride), leader_of(&second)),
        (leader.index(), leader.index()),
        "both followed"
    );
    assert_eq!(
        (
            readers(&pool, leader.index()).count,
            readers(&pool, rider.index()).count,
            readers(&pool, ride.index()).count
        ),
        (4, 1, 1),
        "the claims moved"
    );
    let mut third = pool.ride(&ride).unwrap();
    assert_eq!(leader_of(&third), leader.index(), "straight to the leader");
    drop(rider);
    assert_eq!(pool.answer(leader.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(second.poll(&mut cx)), Some(42));
    assert_eq!(answered(third.poll(&mut cx)), Some(42));
}

/// A ride of a ride not yet seated, of a request already done: the scheduler finishes the first
/// ride at once and follows the second through it to the cell it reads.
#[test]
fn a_ride_of_a_waiting_ride_of_a_finished_request_reads_the_answer() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let leader = pool
        .submit(Submission::new(Profile::read(), "row"))
        .unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(pool.answer(leader.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    let mut first = pool.ride(&leader).unwrap();
    let mut second = pool.ride(&first).unwrap();
    pass(&mut scheduler, now);
    assert_eq!(
        (
            answered(first.poll(&mut cx)),
            answered(second.poll(&mut cx))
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

/// The same with both rides taken while the trip is in flight, and the trip retired in the
/// pass that seats them: retiring comes before admitting, so both find the leader done.
#[test]
fn a_ride_of_a_waiting_ride_of_a_trip_that_retires_first_reads_the_answer() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let leader = pool
        .submit(Submission::new(Profile::read(), "row"))
        .unwrap();
    let departures = pass(&mut scheduler, now);
    let mut first = pool.ride(&leader).unwrap();
    let mut second = pool.ride(&first).unwrap();
    assert_eq!(pool.answer(leader.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(
        (
            answered(first.poll(&mut cx)),
            answered(second.poll(&mut cx))
        ),
        (Some(42), Some(42))
    );
    let index = first.index();
    drop(first);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "nobody reads through it"
    );
    assert_eq!(answered(second.poll(&mut cx)), Some(42));
}

/// A ride of a ride not yet seated, whose ticket drops before the scheduler pops it: the first
/// ride is refused, and the second still follows it to the cell it read.
#[test]
fn a_ride_of_a_ride_dropped_before_it_is_seated_reads_the_answer() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let leader = pool
        .submit(Submission::new(Profile::read(), "row"))
        .unwrap();
    let departures = pass(&mut scheduler, now);
    let first = pool.ride(&leader).unwrap();
    let mut second = pool.ride(&first).unwrap();
    let index = first.index();
    drop(first);
    pass(&mut scheduler, now);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "refused, and nobody reads through it"
    );
    assert_eq!(second.state(), State::Seated, "on the leader's trip");
    assert_eq!(pool.answer(leader.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(second.poll(&mut cx)), Some(42));
}

/// A ride promoted past its target is popped while the target still waits in a lower ring. The
/// scheduler seats the target first and the ride on its trip, and the ride's urgency moves the
/// trip up, past work that was ahead of the target.
#[test]
fn a_ride_promoted_past_its_target_is_seated_after_it() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let busy = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let running = pass(&mut scheduler, now);
    assert_eq!(running.len(), 1);
    let ahead = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let target = pool
        .submit(Submission::new(
            Profile::write().with_urgency(Urgency::Deferred),
            "row",
        ))
        .unwrap();
    let mut ride = pool.ride(&target).unwrap();
    ride.promote(Urgency::Critical);
    assert!(pass(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(target.request().role(), Role::Leader);
    assert_eq!(ride.request().role(), Role::Rider);
    assert_eq!(ride.request().trip(), target.request().trip());
    assert_eq!(readers(&pool, target.index()).count, 2);
    pool.complete(&running[0]);
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    assert_eq!(
        departures[0].leader,
        target.index(),
        "the ride's urgency took the trip past the interactive one"
    );
    assert_eq!(
        pool.members(&departures[0]).collect::<Vec<_>>(),
        [target.index(), ride.index()]
    );
    assert_eq!(pool.answer(target.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(ride.poll(&mut cx)), Some(42));
    assert_eq!(busy.state(), State::Done);
    assert_eq!(ahead.state(), State::Seated);
}

/// The window [`Ticket::promote`] leaves open, by hand: the urgency is raised in the word, a
/// ride is taken at it, and the scheduler passes before the promotion's push. The ride is
/// popped from a ring its target is not in yet, and seated after it all the same.
#[test]
fn a_ride_taken_mid_promotion_of_its_target_is_seated_after_it() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool
        .submit(Submission::new(
            Profile::read().with_urgency(Urgency::Deferred),
            "row",
        ))
        .unwrap();
    let shared = pool.shared();
    shared
        .requests
        .get(target.index())
        .word()
        .promote(Urgency::Critical);
    let mut ride = pool.ride(&target).unwrap();
    assert_eq!(ride.request().profile().urgency(), Urgency::Critical);
    let departures = pass(&mut scheduler, now);
    assert_eq!(
        departures.len(),
        1,
        "the target leads, at the urgency it has"
    );
    assert_eq!(departures[0].leader, target.index());
    assert_eq!(ride.state(), State::Seated);
    // The promotion's push, late: the request it names is long seated.
    shared.push(target.index(), Urgency::Critical);
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(pool.answer(target.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(ride.poll(&mut cx)), Some(42));
}

/// The same window, with the ride taken before it opens: the ride sits behind its target in the
/// ring they share, the target's urgency is raised in the word, and the scheduler passes before
/// the promotion's push. The target's entry is left to the ring above, and the ride behind it is
/// seated after the target all the same.
#[test]
fn a_ride_popped_mid_promotion_of_its_target_is_seated_after_it() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool
        .submit(Submission::new(
            Profile::read().with_urgency(Urgency::Deferred),
            "row",
        ))
        .unwrap();
    let mut ride = pool.ride(&target).unwrap();
    assert_eq!(ride.request().profile().urgency(), Urgency::Deferred);
    let shared = pool.shared();
    shared
        .requests
        .get(target.index())
        .word()
        .promote(Urgency::Critical);
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    assert_eq!(departures[0].leader, target.index());
    assert_eq!(ride.state(), State::Seated);
    shared.push(target.index(), Urgency::Critical);
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(pool.answer(target.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(ride.poll(&mut cx)), Some(42));
}

/// A ride's promotion, the other way round, by hand: the urgency is raised in the word, the
/// scheduler pops the ride's first entry and leaves it to the ring above, and the promotion's
/// push comes after the target is seated. The ride is seated from that entry, above its trip,
/// and takes the trip up with it: no entry of it is left to.
#[test]
fn a_ride_seated_above_its_trip_moves_the_trip_up() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let busy = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let running = pass(&mut scheduler, now);
    let ahead = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let target = pool
        .submit(Submission::new(
            Profile::write().with_urgency(Urgency::Deferred),
            "row",
        ))
        .unwrap();
    let mut ride = pool.ride(&target).unwrap();
    let shared = pool.shared();
    shared
        .requests
        .get(ride.index())
        .word()
        .promote(Urgency::Critical);
    assert!(pass(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(target.state(), State::Seated);
    assert_eq!(ride.state(), State::Waiting, "left to the ring above");
    shared.push(ride.index(), Urgency::Critical);
    assert!(pass(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(ride.request().trip(), target.request().trip());
    pool.complete(&running[0]);
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    assert_eq!(
        departures[0].leader,
        target.index(),
        "past the interactive one"
    );
    assert_eq!(pool.answer(target.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(ride.poll(&mut cx)), Some(42));
    assert_eq!(busy.state(), State::Done);
    assert_eq!(ahead.state(), State::Seated);
}

/// A ride of a ride of a ride, none seated, and the last promoted: it is popped first, and the
/// scheduler seats the target and each ride below it before it, the deepest first, so each
/// finds what it rides seated and all read the target's cell.
#[test]
fn a_ride_promoted_past_a_chain_of_waiting_rides_is_seated_after_them_all() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool
        .submit(Submission::new(Profile::read(), "row"))
        .unwrap();
    let mut first = pool.ride(&target).unwrap();
    let mut second = pool.ride(&first).unwrap();
    let mut third = pool.ride(&second).unwrap();
    third.promote(Urgency::Critical);
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    let leader_of = |ticket: &Ticket<'_, P, A>| pool.shared().requests.get(ticket.index()).leader();
    for ride in [&first, &second, &third] {
        assert_eq!(ride.state(), State::Seated);
        assert_eq!(leader_of(ride), target.index(), "followed to the target");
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
        pool.members(&departures[0]).collect::<Vec<_>>(),
        [target.index(), first.index(), second.index(), third.index()],
        "in the order they were taken"
    );
    assert_eq!(pool.answer(target.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    for ride in [&mut first, &mut second, &mut third] {
        assert_eq!(answered(ride.poll(&mut cx)), Some(42));
    }
}

/// The same sixty thousand long, on a thread with a small stack: the scheduler goes down the
/// chain and back up it in a loop, with room it had from the start.
#[test]
fn a_ride_promoted_past_a_long_chain_is_seated_on_a_small_stack() {
    const LINKS: u16 = if cfg!(miri) { 500 } else { 60_000 };
    let chain = || {
        let (pool, mut scheduler) = Pool::<(), Box<u64>>::new(1, LINKS + 1, Policy::for_slots(1));
        let now = Instant::now();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let target = pool.submit(Submission::new(Profile::read(), ())).unwrap();
        let mut rides = Vec::with_capacity(LINKS.into());
        rides.push(pool.ride(&target).unwrap());
        for _ in 1..LINKS {
            let next = pool.ride(rides.last().expect("one at least")).unwrap();
            rides.push(next);
        }
        rides
            .last()
            .expect("one at least")
            .promote(Urgency::Critical);
        let departures = pass(&mut scheduler, now);
        assert_eq!(departures.len(), 1);
        assert_eq!(
            pool.shared()
                .requests
                .get(target.index())
                .readers()
                .load()
                .count,
            u32::from(LINKS) + 1,
            "every ride reads the target's cell"
        );
        assert!(pool.answer(target.index(), Box::new(42)).is_ok());
        pool.complete(&departures[0]);
        pass(&mut scheduler, now);
        for ride in &mut rides {
            let Poll::Ready(Outcome::Done(answer)) = ride.poll(&mut cx) else {
                panic!("every ride reads the answer")
            };
            assert_eq!(**answer, 42);
        }
        drop((target, rides));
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

/// A ride promoted past a keyed request that still waits: the request is seated first, as a
/// rider of the trip its key names, and the ride follows it to that trip's leader.
#[test]
fn a_ride_promoted_past_a_waiting_keyed_rider_follows_it_to_the_leader() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let busy = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let running = pass(&mut scheduler, now);
    let read = Submission::new(Profile::read(), "row").keyed(7);
    let leader = pool.submit(read).unwrap();
    assert!(pass(&mut scheduler, now).is_empty(), "no slot");
    let late = pool.submit(read).unwrap();
    let mut ride = pool.ride(&late).unwrap();
    ride.promote(Urgency::Critical);
    assert!(pass(&mut scheduler, now).is_empty(), "no slot");
    assert_eq!(late.request().role(), Role::Rider);
    assert_eq!(ride.request().trip(), leader.request().trip());
    assert_eq!(
        pool.shared().requests.get(ride.index()).leader(),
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
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    assert_eq!(pool.answer(leader.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(ride.poll(&mut cx)), Some(42));
    drop(busy);
}

/// A ride promoted past a target whose ticket drops before either is popped: the target is
/// refused as it would have been in its turn, the ride with it, and every claim is given back.
#[test]
fn a_ride_promoted_past_a_dropped_target_is_refused_with_it() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool
        .submit(Submission::new(Profile::read(), "row"))
        .unwrap();
    let mut ride = pool.ride(&target).unwrap();
    ride.promote(Urgency::Critical);
    let index = target.index();
    drop(target);
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(ride.poll(&mut cx), Poll::Ready(Outcome::Refused));
    assert_eq!(readers(&pool, index).count, 1, "the ride reads it still");
    drop(ride);
    assert!(!pool.shared().requests.is_claimed(index));
    assert!(pass(&mut scheduler, now).is_empty(), "stale entries only");
}

/// A ride the policy will not take is refused on its own account, and a ride of it reads what
/// it reads, refused, though the target departs and is answered meanwhile and the first's
/// ticket drops before the scheduler pops the ride. A ride dropped before it is popped is still
/// followed, here to the first, so a ride of that reads refused too.
#[test]
fn a_ride_of_a_refused_ride_is_refused() {
    let policy = Policy {
        may_take: |profile| profile.urgency() != Urgency::Critical,
        ..Policy::for_slots(1)
    };
    let (pool, mut scheduler) = Pool::<P, A>::new(1, 32, policy);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let target = pool
        .submit(Submission::new(Profile::read(), "row"))
        .unwrap();
    let mut first = pool.ride(&target).unwrap();
    first.promote(Urgency::Critical);
    let departures = pass(&mut scheduler, now);
    assert_eq!(
        departures.len(),
        1,
        "the target departs, seated before the ride"
    );
    assert_eq!(first.poll(&mut cx), Poll::Ready(Outcome::Refused));
    let mut second = pool.ride(&first).unwrap();
    let dropped = pool.ride(&first).unwrap();
    let mut third = pool.ride(&dropped).unwrap();
    let index = first.index();
    drop((first, dropped));
    pass(&mut scheduler, now);
    assert_eq!(pool.answer(target.index(), 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(second.poll(&mut cx), Poll::Ready(Outcome::Refused));
    assert_eq!(third.poll(&mut cx), Poll::Ready(Outcome::Refused));
    assert_eq!(
        readers(&pool, index).count,
        2,
        "the second reads the first, and the third followed the dropped ride to it"
    );
    drop((second, third));
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(
        readers(&pool, target.index()).count,
        1,
        "every claim given back"
    );
}

/// A ride of a ride not yet seated, of a batch member: the first ride reads the member's cell,
/// and so does the second, not the cell of the member's trip leader.
#[test]
fn a_ride_of_a_waiting_ride_of_a_member_reads_the_members_answer() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let write = Submission::new(Profile::write_batched(), "row").keyed(9);
    let leader = pool.submit(write).unwrap();
    let member = pool.submit(write).unwrap();
    let mut first = pool.ride(&member).unwrap();
    let mut second = pool.ride(&first).unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    assert_eq!(member.request().role(), Role::Member);
    assert_eq!(pool.answer(leader.index(), 1), Ok(()));
    assert_eq!(pool.answer(member.index(), 2), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(
        (
            answered(first.poll(&mut cx)),
            answered(second.poll(&mut cx))
        ),
        (Some(2), Some(2))
    );
}

/// Sixty thousand rides, each of the one before, all taken before the scheduler seats any, on a
/// thread with a small stack. Each is followed to the leader as it is seated, so the last
/// ticket out frees one index, not the chain.
#[test]
fn a_long_chain_of_rides_drops_on_a_small_stack() {
    const LINKS: u16 = if cfg!(miri) { 500 } else { 60_000 };
    let chain = || {
        let (pool, mut scheduler) = Pool::<(), Box<u64>>::new(1, LINKS + 1, Policy::for_slots(1));
        let now = Instant::now();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let leader = pool.submit(Submission::new(Profile::read(), ())).unwrap();
        let departures = pass(&mut scheduler, now);
        assert!(pool.answer(leader.index(), Box::new(42)).is_ok());
        pool.complete(&departures[0]);
        pass(&mut scheduler, now);
        let mut rides = Vec::with_capacity(LINKS.into());
        rides.push(pool.ride(&leader).unwrap());
        for _ in 1..LINKS {
            let next = pool.ride(rides.last().expect("one at least")).unwrap();
            rides.push(next);
        }
        pass(&mut scheduler, now);
        let mut last = rides.pop().expect("one at least");
        let Poll::Ready(Outcome::Done(answer)) = last.poll(&mut cx) else {
            panic!("the last reads the leader's answer")
        };
        assert_eq!(**answer, 42);
        drop(answer);
        drop(leader);
        drop(rides);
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

/// A chain of leaders sixty thousand long, made by hand, as no pass now leaves one: the last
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
        assert!(shared.requests.answer(leader).put(Box::new(7)).is_ok());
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

/// The scheduler's adds do not look for the limit: a ride it follows to a leader at 2^30 readers,
/// seated or done, is seated or finished all the same, and no pass panics.
#[test]
fn a_ride_followed_to_a_leader_at_the_limit_does_not_panic_the_scheduler() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let leader = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let index = leader.index();
    let word = pool.shared().requests.get(index).readers();
    let leader_of = |ticket: &Ticket<'_, P, A>| pool.shared().requests.get(ticket.index()).leader();
    let departures = pass(&mut scheduler, now);
    let first = pool.ride(&leader).unwrap();
    let mut second = pool.ride(&first).unwrap();
    word.reset(LIMIT);
    pass(&mut scheduler, now);
    assert_eq!(leader_of(&second), index, "followed while seated");
    assert_eq!(readers(&pool, index).count, LIMIT + 1);
    word.reset(3);
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(second.poll(&mut cx)), Some(42));

    let third = pool.ride(&leader).unwrap();
    let mut fourth = pool.ride(&third).unwrap();
    word.reset(LIMIT);
    word.finish();
    pass(&mut scheduler, now);
    assert_eq!(leader_of(&fourth), index, "followed while done");
    assert_eq!(fourth.state(), State::Done);
    assert_eq!(readers(&pool, index).count, LIMIT + 1);
    word.reset(5);
    word.finish();
    assert_eq!(answered(fourth.poll(&mut cx)), Some(42));
    drop((leader, first, second, third, fourth));
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_ride_dropped_before_it_is_seated_is_refused_and_leaves_its_target() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let a = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    let e = pool.ride(&a).unwrap();
    let index = e.index();
    assert_eq!(readers(&pool, a.index()).count, 2);
    drop(e);
    assert_eq!(
        readers(&pool, a.index()).count,
        2,
        "the scheduler leaves on its behalf"
    );
    assert_eq!(pass(&mut scheduler, now).len(), 1, "the target departs");
    assert!(
        !pool.shared().requests.is_claimed(index),
        "refused and freed"
    );
    assert_eq!(readers(&pool, a.index()).count, 1);
}

#[test]
fn a_ride_of_a_refused_ticket_is_refused() {
    let (pool, mut scheduler) = pool(1);
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let feed = Profile::new(
        Effect::ReadOnly,
        Hold::OpenEnded,
        Sharing::Singular,
        Urgency::Interactive,
    );
    let refused = pool.submit(Submission::new(feed, "work")).unwrap();
    let index = refused.index();
    assert!(pass(&mut scheduler, Instant::now()).is_empty());
    assert_eq!(refused.state(), State::Refused);
    let mut e = pool.ride(&refused).unwrap();
    assert!(pass(&mut scheduler, Instant::now()).is_empty());
    assert_eq!(e.poll(&mut cx), Poll::Ready(Outcome::Refused));
    assert_eq!(readers(&pool, index).count, 2, "read until the ride drops");
    drop(e);
    assert_eq!(readers(&pool, index).count, 1);
    drop(refused);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_ride_with_no_room_leaves_its_target_as_it_was() {
    let (pool, _scheduler) = Pool::<P, A>::new(1, 1, Policy::for_slots(1));
    let a = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert_eq!(pool.ride(&a).err(), Some(Full));
    assert_eq!(
        readers(&pool, a.index()),
        Readers {
            count: 1,
            finished: false
        }
    );
}

#[test]
fn a_batch_member_gets_its_own_answer() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let write = Submission::new(Profile::write_batched(), "row").keyed(9);
    let mut leader = pool.submit(write).unwrap();
    let mut member = pool.submit(write).unwrap();
    let mut unanswered = pool.submit(write).unwrap();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    assert_eq!(member.request().role(), Role::Member);
    assert_eq!(pool.answer(leader.index(), 1), Ok(()));
    assert_eq!(pool.answer(member.index(), 2), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(answered(leader.poll(&mut cx)), Some(1));
    assert_eq!(answered(member.poll(&mut cx)), Some(2));
    assert_eq!(
        unanswered.poll(&mut cx),
        Poll::Ready(Outcome::Unanswered),
        "not a rider: it reads its own cell"
    );
}

#[test]
fn a_trip_the_runner_does_not_answer_is_unanswered() {
    let (pool, mut scheduler) = pool(1);
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let read = Submission::new(Profile::read(), "row").keyed(7);
    let mut leader = pool.submit(read).unwrap();
    let mut rider = pool.submit(read).unwrap();
    let (index, gone) = (leader.index(), rider.index());
    let departures = pass(&mut scheduler, now);
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(leader.poll(&mut cx), Poll::Ready(Outcome::Unanswered));
    assert_eq!(rider.poll(&mut cx), Poll::Ready(Outcome::Unanswered));
    drop(rider);
    assert!(!pool.shared().requests.is_claimed(gone));
    assert!(
        pool.shared().requests.is_claimed(index),
        "the leader's ticket still reads it"
    );
    drop(leader);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_ticket_dropped_while_waiting_frees_its_payload_when_refused() {
    let (pool, mut scheduler) = Pool::<Arc<()>, A>::new(1, 1, Policy::for_slots(1));
    let payload = Arc::new(());
    let ticket = pool
        .submit(Submission::new(Profile::write(), Arc::clone(&payload)))
        .unwrap();
    let index = ticket.index();
    drop(ticket);
    assert_eq!(
        Arc::strong_count(&payload),
        2,
        "in the cell, awaiting the scheduler"
    );
    assert!(pass(&mut scheduler, Instant::now()).is_empty(), "refused");
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(
        Arc::strong_count(&payload),
        1,
        "dropped at release, before any reuse"
    );
}

#[test]
fn a_ticket_dropped_with_its_answer_untaken_frees_the_answer() {
    let (pool, mut scheduler) = Pool::<Arc<()>, Arc<()>>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let payload = Arc::new(());
    let answer = Arc::new(());
    let ticket = pool
        .submit(Submission::new(Profile::write(), Arc::clone(&payload)))
        .unwrap();
    let index = ticket.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    // The runner answers without ever taking the payload.
    assert_eq!(pool.answer(index, Arc::clone(&answer)), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert_eq!(ticket.state(), State::Done);
    assert_eq!(
        (Arc::strong_count(&payload), Arc::strong_count(&answer)),
        (2, 2),
        "both in their cells"
    );
    drop(ticket);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "the caller was last to touch it"
    );
    assert_eq!(
        (Arc::strong_count(&payload), Arc::strong_count(&answer)),
        (1, 1),
        "dropped at release, before any reuse"
    );
}

#[test]
fn a_ticket_dropped_in_flight_has_its_payload_dropped_by_the_finish() {
    let (pool, mut scheduler) = Pool::<Arc<()>, A>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let payload = Arc::new(());
    let ticket = pool
        .submit(Submission::new(Profile::write(), Arc::clone(&payload)))
        .unwrap();
    let index = ticket.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    drop(ticket);
    assert_eq!(
        Arc::strong_count(&payload),
        2,
        "in the cell: the runner may still take it"
    );
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(
        Arc::strong_count(&payload),
        1,
        "dropped by the finish, which found nobody reading"
    );
}

#[test]
fn a_leader_dropped_in_flight_has_its_payload_dropped_once_its_last_reader_is_out() {
    let (pool, mut scheduler) = Pool::<Arc<()>, A>::new(1, 4, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let payload = Arc::new(());
    let read = Submission::new(Profile::read(), Arc::clone(&payload)).keyed(7);
    let leader = pool.submit(read.clone()).unwrap();
    let mut rider = pool.submit(read).unwrap();
    let index = leader.index();
    let departures = pass(&mut scheduler, now);
    assert_eq!(
        pool.members(&departures[0]).collect::<Vec<_>>(),
        [index, rider.index()]
    );
    drop(leader);
    // The runner answers the leader and takes no payload.
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(answer)) = rider.poll(&mut cx) else {
        panic!("answered")
    };
    drop(rider);
    assert_eq!(*answer, 42);
    drop(answer);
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
fn an_untaken_payload_is_dropped_by_the_time_the_last_answer_drops() {
    let (pool, mut scheduler) = Pool::<Arc<()>, A>::new(1, 1, Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let payload = Arc::new(());
    let mut ticket = pool
        .submit(Submission::new(Profile::write(), Arc::clone(&payload)))
        .unwrap();
    let index = ticket.index();
    let departures = pass(&mut scheduler, now);
    // The runner answers without ever taking the payload.
    assert_eq!(pool.answer(index, 42), Ok(()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    let Poll::Ready(Outcome::Done(answer)) = ticket.poll(&mut cx) else {
        panic!("answered")
    };
    drop(ticket);
    assert!(
        pool.shared().requests.is_claimed(index),
        "the answer still reads it"
    );
    assert_eq!(*answer, 42);
    drop(answer);
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(
        Arc::strong_count(&payload),
        1,
        "dropped at release, before any reuse"
    );
}

#[test]
fn a_submission_rings_the_parked_scheduler_once() {
    let (pool, scheduler) = pool(1);
    let rung = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&rung);
    pool.on_ring(move || flag.store(true, Ordering::Release));
    assert!(scheduler.park(), "nothing to do");
    let _a = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert!(
        rung.swap(false, Ordering::AcqRel),
        "the first submission wakes it"
    );
    let _b = pool
        .submit(Submission::new(Profile::write(), "work"))
        .unwrap();
    assert!(
        !rung.load(Ordering::Acquire),
        "the second finds it already rung"
    );
}

#[test]
fn a_scheduler_thread_serves_callers_until_told_to_stop() {
    let (pool, mut scheduler) = Pool::<P, A>::new(2, 64, Policy::for_slots(2));
    let stop = Arc::new(AtomicBool::new(false));
    let thread = {
        let (pool, stop) = (pool.clone(), Arc::clone(&stop));
        thread::spawn(move || {
            let mut done = Vec::new();
            let mut departed = 0;
            loop {
                departed += scheduler
                    .pass(Instant::now(), &mut |d| done.push(d))
                    .departed;
                for departure in done.drain(..) {
                    pool.complete(&departure);
                }
                if stop.load(Ordering::Acquire) {
                    return departed;
                }
                if scheduler.park() {
                    thread::park_timeout(Duration::from_millis(10));
                }
            }
        })
    };
    let handle = thread.thread().clone();
    pool.on_ring(move || handle.unpark());
    let tickets: Vec<Ticket<'_, P, A>> = (0..20u64)
        .map(|i| {
            pool.submit(Submission::new(Profile::read(), "work").keyed(i % 4))
                .unwrap()
        })
        .collect();
    for ticket in &tickets {
        while ticket.state() != State::Done {
            thread::yield_now();
        }
    }
    stop.store(true, Ordering::Release);
    thread.thread().unpark();
    let departed = thread.join().unwrap();
    assert!(
        (4..=20).contains(&departed),
        "{departed} trips for 20 reads on 4 keys"
    );
    assert_eq!(pool.ledger().busy(), 0);
}

/// A pool a driver has handed its clock, whose scheduler sleeps, as a driver's does between
/// passes.
fn driven(policy: Policy) -> (Pool<P, A>, Scheduler<P, A>) {
    let (pool, scheduler) = Pool::new(policy.limits[Urgency::Critical.index()], 32, policy);
    pool.hand_clock(Instant::now);
    assert!(scheduler.park());
    (pool, scheduler)
}

/// With no room the scheduler could only seat a submission and leave its trip waiting. So
/// the submission marks its rank, as the scheduler would have, and rings nobody: whoever
/// gives the slot back rings, and one pass seats the request and sends it off.
#[test]
fn a_submission_that_finds_no_room_marks_its_rank_and_rings_nobody() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let rank = queued_bit(Profile::write().urgency());
    let _first = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
    assert!(scheduler.rung(), "with room, there is a departure to make");
    let running = pass(&mut scheduler, now);
    assert_eq!(running.len(), 1);
    assert!(scheduler.park());

    let second = pool.submit(Submission::new(Profile::write(), "b")).unwrap();
    assert!(!scheduler.rung(), "nothing to decide until a slot is back");
    assert_eq!(pool.ledger().queued(), rank, "its rank is marked");
    assert_eq!(pool.shared().queue.len(), 1, "and it waits in its ring");

    pool.complete(&running[0]);
    assert!(scheduler.rung(), "by whoever gave the slot back");
    let next = pass(&mut scheduler, now);
    assert_eq!(next.len(), 1, "seated and sent off by the one pass");
    assert_eq!(next[0].leader, second.index());
    assert_eq!(pool.ledger().queued(), 0, "and nothing waits at its rank");
    pool.complete(&next[0]);
    pass(&mut scheduler, now);
    assert_eq!(pool.ledger().busy(), 0);
}

/// The slot may be a lease's, whose give-back rings only for what is marked.
#[test]
fn a_lease_given_back_rings_for_a_submission_that_marked_its_rank() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let mut cx = Context::from_waker(Waker::noop());
    let mut leasing = pool.lease(Profile::write()).unwrap();
    let Poll::Ready(Some(lease)) = Pin::new(&mut leasing).poll(&mut cx) else {
        panic!("room")
    };
    // A pass since the lease took the slot has said that the pool is full.
    assert!(pass(&mut scheduler, Instant::now()).is_empty());
    assert!(scheduler.park());
    let submitted = pool.submit(Submission::new(Profile::write(), "b")).unwrap();
    assert!(!scheduler.rung());
    // A lease that comes now does not pass it: the rank is marked, and it queues behind.
    let mut behind = pool.lease(Profile::write()).unwrap();
    assert!(Pin::new(&mut behind).poll(&mut cx).is_pending());
    assert!(
        scheduler.rung(),
        "a lease behind a marked rank is the scheduler's"
    );
    assert!(pass(&mut scheduler, Instant::now()).is_empty());
    assert!(scheduler.park());

    drop(lease);
    assert!(scheduler.rung(), "the give-back finds the mark");
    let sent = pass(&mut scheduler, Instant::now());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].leader, submitted.index(), "in the order they came");
    assert!(Pin::new(&mut behind).poll(&mut cx).is_pending());
    pool.complete(&sent[0]);
    pass(&mut scheduler, Instant::now());
    assert!(matches!(
        Pin::new(&mut behind).poll(&mut cx),
        Poll::Ready(Some(_))
    ));
}

/// A submission goes by what the last pass said of the pool before it looks for itself. A
/// pool that has filled since, under leases no pass saw, is one it rings in, as it always
/// did; the pass it rings for says the pool is full, and the next submission rings nobody.
#[test]
fn a_submission_to_a_pool_that_filled_since_the_last_pass_rings_and_the_next_does_not() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let mut cx = Context::from_waker(Waker::noop());
    let mut leasing = pool.lease(Profile::write()).unwrap();
    let Poll::Ready(Some(lease)) = Pin::new(&mut leasing).poll(&mut cx) else {
        panic!("room")
    };
    let first = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
    assert!(scheduler.rung(), "no pass has seen the pool full");
    assert!(pass(&mut scheduler, Instant::now()).is_empty());
    assert!(scheduler.park());
    let _second = pool.submit(Submission::new(Profile::write(), "b")).unwrap();
    assert!(!scheduler.rung(), "the pass it rang for has");

    drop(lease);
    assert!(scheduler.rung(), "the give-back finds the rank marked");
    let sent = pass(&mut scheduler, Instant::now());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].leader, first.index());
}

/// A caller whose own take of a slot was undone may owe the scheduler a ring for the slot it
/// gave back. Its push settles that only if it rings, so it does, room or none.
#[test]
fn a_submission_that_owes_a_ring_rings_though_it_finds_no_room() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let _first = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
    assert_eq!(pass(&mut scheduler, now).len(), 1);
    assert!(scheduler.park());
    let second = pool.submit(Submission::new(Profile::write(), "b")).unwrap();
    assert!(!scheduler.rung());
    // Pushed again as a caller that owes a ring pushes it. A second entry for a request is
    // one the scheduler meets as stale, or as a promotion that moves nothing.
    let asked = Asked {
        profile: Profile::write(),
        key: 0,
        batch_max: u16::MAX,
        weight_max: u16::MAX,
    };
    pool.shared().push_submitted(second.index(), &asked, true);
    assert!(scheduler.rung());
}

/// A pass says whether it leaves the pool with no room for interactive work, which a
/// submission goes by before it looks for itself; and says so again once there is room.
#[test]
fn a_pass_says_when_it_leaves_the_pool_full_and_when_it_leaves_room() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let tight = || pool.shared().tight.load(Ordering::Relaxed);
    assert!(!tight());
    let _first = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
    let sent = pass(&mut scheduler, now);
    assert_eq!(sent.len(), 1);
    assert!(tight(), "the pass took the one slot");
    pool.complete(&sent[0]);
    pass(&mut scheduler, now);
    assert!(!tight(), "and the pass after found it back");
}

/// A runner finishes every member it was sent with as it completes the trip, and wakes
/// them: with nothing waiting for the slot it rings nobody, and the trip waits to be
/// retired by whatever pass comes next.
#[test]
fn a_batch_is_finished_by_its_runner_with_no_pass_and_no_ring() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let batched = Profile::new(
        Effect::ReadOnly,
        Hold::Brief,
        Sharing::Batchable,
        Urgency::Interactive,
    );
    let mut tickets: Vec<_> = ["a", "b", "c"]
        .into_iter()
        .map(|name| {
            pool.submit(Submission::new(batched, name).keyed(9))
                .unwrap()
        })
        .collect();
    let sent = pass(&mut scheduler, now);
    assert_eq!(sent.len(), 1);
    let members: Vec<u16> = pool.members(&sent[0]).collect();
    assert_eq!(members.len(), 3, "one batch");
    for &member in &members {
        assert_eq!(pool.answer(member, A::from(member)), Ok(()));
    }
    assert!(scheduler.park());
    pool.complete(&sent[0]);
    assert!(!scheduler.rung(), "nothing waits for the slot");
    assert_eq!(pool.ledger().busy(), 0);
    for ticket in &mut tickets {
        let index = ticket.index();
        assert_eq!(
            answered(Pin::new(ticket).poll(&mut cx)),
            Some(A::from(index))
        );
    }
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(pool.trip(sent[0].trip).progress(), Progress::Done);
}

/// A trip still open to riders as it leaves may take one by its key at any moment, as a
/// reader of its leader's cell: its runner leaves its members to the scheduler, which
/// finishes them on the pass the completion rings for, as it always did.
#[test]
fn a_trip_open_to_riders_is_finished_by_the_scheduler() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let mut ticket = pool
        .submit(Submission::new(Profile::read(), "a").keyed(5))
        .unwrap();
    let sent = pass(&mut scheduler, now);
    assert_eq!(sent.len(), 1);
    assert!(scheduler.park());
    assert_eq!(pool.answer(ticket.index(), 7), Ok(()));
    pool.complete(&sent[0]);
    assert!(scheduler.rung());
    assert!(Pin::new(&mut ticket).poll(&mut cx).is_pending());
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(answered(Pin::new(&mut ticket).poll(&mut cx)), Some(7));
}

/// A ride, by name, of a request whose trip has left for a runner that finishes whom it was
/// sent with boards after them, on a list of its own: the runner was not sent with it, and
/// rings for it as it completes the trip, and the pass that comes finishes it, reading the
/// answer the runner put.
#[test]
fn a_ride_seated_after_its_trip_left_is_rung_for_and_finished_by_the_scheduler() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let mut ridden = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
    let sent = pass(&mut scheduler, now);
    assert_eq!(sent.len(), 1);
    let mut ride = pool.ride(&ridden).unwrap();
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(ride.state(), State::Seated, "aboard the trip in flight");
    assert!(scheduler.park());
    assert_eq!(pool.answer(ridden.index(), 7), Ok(()));
    pool.complete(&sent[0]);
    assert!(scheduler.rung(), "for the ride");
    assert_eq!(
        answered(Pin::new(&mut ridden).poll(&mut cx)),
        Some(7),
        "finished by its runner"
    );
    assert!(Pin::new(&mut ride).poll(&mut cx).is_pending());
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(answered(Pin::new(&mut ride).poll(&mut cx)), Some(7));
}

/// A runner ends its trip and then finishes whom it was sent with. A ride, by name, seated
/// on the trip between the two finds the trip over in the word its boarding returns, and the
/// scheduler finishes it there and then: the runner read no word of it, and rings for
/// nobody. Here the runner's completion is taken in its two halves, with a pass between.
#[test]
fn a_ride_that_boards_as_its_runner_ends_the_trip_is_finished_by_the_scheduler() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let mut ridden = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
    let sent = pass(&mut scheduler, now);
    let departure = sent[0];
    assert_eq!(pool.answer(ridden.index(), 7), Ok(()));
    let shared = pool.shared();
    let trip = shared.trips.get(departure.trip);
    trip.close();
    let (prior, late) = trip.end();
    assert!(!late);
    let mut ride = pool.ride(&ridden).unwrap();
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(
        answered(Pin::new(&mut ride).poll(&mut cx)),
        Some(7),
        "finished at once"
    );
    let sent_with = shared.heads[usize::from(departure.trip)].load(Ordering::Relaxed);
    finish_sent(
        shared,
        &departure,
        sent_with,
        prior.weight(),
        late,
        Ringer::Waits,
    );
    assert_eq!(answered(Pin::new(&mut ridden).poll(&mut cx)), Some(7));
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(pool.ledger().busy(), 0);
}

/// A `Departure` is plain data, and safe code can hand `complete` one it made up. What a
/// runner finishes is the pool's own record of whom the trip was sent with, never the
/// members a departure names, so a made-up one finishes nobody who is not aboard.
#[test]
fn a_runner_finishes_whom_its_trip_was_sent_with_not_whom_its_departure_names() {
    let (pool, mut scheduler) = driven(Policy::for_slots(2));
    let now = Instant::now();
    let a = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
    let b = pool.submit(Submission::new(Profile::write(), "b")).unwrap();
    let sent = pass(&mut scheduler, now);
    assert_eq!(sent.len(), 2);
    let (of_a, of_b) = if sent[0].leader == a.index() {
        (sent[0], sent[1])
    } else {
        (sent[1], sent[0])
    };
    pool.complete(&Departure {
        leader: b.index(),
        last: b.index(),
        ..of_a
    });
    assert_eq!((a.state(), b.state()), (State::Done, State::Seated));
    pool.complete(&of_b);
    assert_eq!(b.state(), State::Done);
}

/// A pool keeps a trip to spare for every slot, so that trips whose runners have finished
/// their members can wait for a pass to retire them. One too large for that, whose trip
/// indices would run out, keeps one for each request, and its scheduler finishes every
/// member, as it always did.
#[test]
#[cfg_attr(miri, ignore = "a pool of 65,534 requests")]
fn a_pool_with_no_trips_to_spare_has_its_scheduler_finish_every_member() {
    assert_eq!(trips_for(32, 4), 36);
    assert_eq!(trips_for(u16::MAX - 1, 2), u16::MAX - 1);
    let (pool, mut scheduler) = Pool::<P, A>::new(2, u16::MAX - 1, Policy::for_slots(2));
    let now = Instant::now();
    let mut cx = Context::from_waker(Waker::noop());
    let mut ticket = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
    let sent = pass(&mut scheduler, now);
    assert_eq!(pool.answer(ticket.index(), 7), Ok(()));
    pool.complete(&sent[0]);
    assert!(Pin::new(&mut ticket).poll(&mut cx).is_pending());
    assert!(pass(&mut scheduler, now).is_empty());
    assert_eq!(answered(Pin::new(&mut ticket).poll(&mut cx)), Some(7));
}

/// What the scheduler has something to decide for rings as it always has: with room; with
/// no driver; work that is timed, turned away or exclusive; work that rides, which may be
/// answered by a trip in flight; and a batch when the policy holds batches to grow.
#[test]
fn a_submission_the_scheduler_has_something_to_decide_for_rings() {
    fn quiet(policy: Policy, driver: bool, asked: Submission<P>) -> bool {
        let (pool, mut scheduler) =
            Pool::<P, A>::new(policy.limits[Urgency::Critical.index()], 32, policy);
        if driver {
            pool.hand_clock(Instant::now);
        }
        let _first = pool.submit(Submission::new(Profile::write(), "a")).unwrap();
        assert_eq!(pass(&mut scheduler, Instant::now()).len(), 1);
        assert!(scheduler.park());
        let _second = pool.submit(asked).unwrap();
        !scheduler.rung()
    }
    let one = || Policy::for_slots(1);
    let write = Profile::write();
    let batch = Profile::new(
        Effect::ReadOnly,
        Hold::Brief,
        Sharing::Batchable,
        Urgency::Interactive,
    );
    assert!(quiet(one(), true, Submission::new(write, "b")));
    assert!(quiet(one(), true, Submission::new(write, "b").keyed(7)));
    assert!(quiet(one(), true, Submission::new(batch, "b").keyed(7)));
    let urgent = write.with_urgency(Urgency::Critical);
    assert!(quiet(one(), true, Submission::new(urgent, "b")));

    assert!(
        !quiet(one(), false, Submission::new(write, "b")),
        "no driver"
    );
    let deferred = write.with_urgency(Urgency::Deferred);
    assert!(!quiet(one(), true, Submission::new(deferred, "b")), "timed");
    let spare = write.with_urgency(Urgency::Opportunistic);
    assert!(
        !quiet(one(), true, Submission::new(spare, "b")),
        "turned away"
    );
    assert!(
        !quiet(one(), true, Submission::new(EXCLUSIVE, "b")),
        "fences"
    );
    let read = Profile::read();
    assert!(
        !quiet(one(), true, Submission::new(read, "b").keyed(7)),
        "rides"
    );
    let mut holds = one();
    holds.batch_hold = Duration::from_millis(1);
    assert!(
        !quiet(holds, true, Submission::new(batch, "b").keyed(7)),
        "a batch's hold counts from the pass that seats it"
    );
    let mut picky = one();
    picky.may_take = |profile| profile.urgency() != Urgency::Critical;
    assert!(!quiet(picky, true, Submission::new(urgent, "b")), "refused");
}

/// A mark with nothing behind it is cleared by the next pass: a submission's own, whose
/// request a pass had popped before the mark landed.
#[test]
fn a_mark_with_nothing_waiting_behind_it_is_cleared_by_the_next_pass() {
    let (pool, mut scheduler) = driven(Policy::for_slots(1));
    pool.shared().ledger.queue(queued_bit(Urgency::Interactive));
    assert!(pass(&mut scheduler, Instant::now()).is_empty());
    assert_eq!(pool.ledger().queued(), 0);
    assert!(scheduler.park());
}

/// A pool of two slots whose policy holds batches back a second to grow, under a driver.
fn holding() -> (Pool<P, A>, Scheduler<P, A>) {
    let mut policy = Policy::for_slots(2);
    policy.batch_hold = Duration::from_secs(1);
    driven(policy)
}

/// A batched write for key nine, in a batch of three at most.
fn row() -> Submission<P> {
    Submission::new(Profile::write_batched(), "row")
        .keyed(9)
        .sharing_at_most(3)
}

/// A pass says whether it leaves a batch that boards, for a request that batches to go by
/// before it looks at its key's word; and says so again once none does.
#[test]
fn a_pass_says_when_it_leaves_a_batch_that_boards_and_when_it_leaves_none() {
    let (pool, mut scheduler) = holding();
    let now = Instant::now();
    assert!(!pool.shared().terms.boards());
    let _first = pool.submit(row()).unwrap();
    assert!(pass(&mut scheduler, now).is_empty(), "held back to grow");
    assert!(pool.shared().terms.boards());
    let _second = pool.submit(row()).unwrap();
    let _third = pool.submit(row()).unwrap();
    assert_eq!(pass(&mut scheduler, now).len(), 1, "full, and sent off");
    assert!(!pool.shared().terms.boards(), "and nothing boards");
}

/// A batch with one seat left says nothing in its key's word: whoever takes the last seat
/// rings, as it would with nothing said, so the word would only cost it a move.
#[test]
fn a_batch_with_one_seat_left_does_not_board() {
    let (pool, mut scheduler) = holding();
    let now = Instant::now();
    let pair = || {
        Submission::new(Profile::write_batched(), "row")
            .keyed(9)
            .sharing_at_most(2)
    };
    let _first = pool.submit(pair()).unwrap();
    assert!(pass(&mut scheduler, now).is_empty(), "held back to grow");
    assert!(scheduler.park());
    assert!(!pool.shared().flights.look(9).boards());
    let _second = pool.submit(pair()).unwrap();
    assert!(scheduler.rung());
    assert_eq!(pass(&mut scheduler, now).len(), 1, "full, and sent off");
}

/// A batch the scheduler holds back to grow says so in its key's word. A request that
/// would only be seated on it takes a seat there, and rings nobody; the last seat rings,
/// and the pass that brings seats everyone and sends the batch off.
#[test]
fn a_request_for_a_batch_that_boards_takes_a_seat_and_rings_nobody() {
    let (pool, mut scheduler) = holding();
    let now = Instant::now();
    let first = pool.submit(row()).unwrap();
    assert!(scheduler.rung(), "the first of a batch is seated at once");
    assert!(pass(&mut scheduler, now).is_empty(), "held back to grow");
    assert!(scheduler.park());
    assert!(pool.shared().flights.look(9).boards());

    let second = pool.submit(row()).unwrap();
    assert!(!scheduler.rung(), "a seat, and nothing to ring for");
    assert_eq!(second.state(), State::Waiting, "in its ring, unseen");
    let third = pool.submit(row()).unwrap();
    assert!(scheduler.rung(), "the last seat: a full batch leaves");

    let departures = pass(&mut scheduler, now);
    assert_eq!(departures.len(), 1);
    let aboard: Vec<u16> = pool.members(&departures[0]).collect();
    assert_eq!(aboard, [first.index(), second.index(), third.index()]);
    assert!(!pool.shared().flights.look(9).boards(), "it has left");
    for member in aboard {
        assert!(pool.answer(member, 1).is_ok());
    }
    pool.complete(&departures[0]);
    pass(&mut scheduler, now);
    assert!(
        pool.shared().flights.look(9).free(),
        "and the key is nobody's"
    );
    assert_eq!(pool.ledger().busy(), 0);
}

/// With seats to spare the batch leaves when its hold is up, with whoever took one: the
/// hold's end brings the pass, and the pass finds them in their rings.
#[test]
fn a_batch_that_boards_leaves_with_whoever_took_a_seat_when_its_hold_is_up() {
    let (pool, mut scheduler) = holding();
    let now = Instant::now();
    let hold = Duration::from_secs(1);
    // No cap: it takes whoever comes.
    let asked = || Submission::new(Profile::write_batched(), "row").keyed(9);
    let first = pool.submit(asked()).unwrap();
    let (passed, departures) = timed(&mut scheduler, now);
    assert!(departures.is_empty());
    assert_eq!(passed.next, Some(now + hold));
    assert!(scheduler.park());
    let rest: Vec<_> = (0..5).map(|_| pool.submit(asked()).unwrap()).collect();
    assert!(!scheduler.rung(), "none of them rings");
    // A pass for something else seats them, and says again that the batch boards.
    let (passed, departures) = timed(&mut scheduler, now + hold / 2);
    assert!(departures.is_empty(), "still held");
    assert_eq!(passed.next, Some(now + hold));
    assert!(rest.iter().all(|ticket| ticket.state() == State::Seated));
    assert!(scheduler.park());
    let late = pool.submit(asked()).unwrap();
    assert!(!scheduler.rung());

    let departures = pass(&mut scheduler, now + hold);
    assert_eq!(departures.len(), 1, "the hold is up");
    let aboard: Vec<u16> = pool.members(&departures[0]).collect();
    assert_eq!(aboard.len(), 7);
    assert_eq!((aboard[0], aboard[6]), (first.index(), late.index()));
    pool.complete(&departures[0]);
    pass(&mut scheduler, now + hold);
    assert!(pool.shared().flights.look(9).free());
}

/// A request the scheduler must do more for than seat it on the batch rings, as it always
/// has: one for another key; one more urgent than the batch, which moves it up; one that
/// asks for fewer aboard, or for less weight, which caps it.
#[test]
fn a_request_a_boarding_batch_must_change_for_rings() {
    fn rings(asked: Submission<P>) -> bool {
        let (pool, mut scheduler) = holding();
        let _first = pool.submit(row()).unwrap();
        assert!(pass(&mut scheduler, Instant::now()).is_empty());
        assert!(scheduler.park());
        let _second = pool.submit(asked).unwrap();
        scheduler.rung()
    }
    assert!(!rings(row()));
    assert!(rings(
        Submission::new(Profile::write_batched(), "row")
            .keyed(8)
            .sharing_at_most(3)
    ));
    let urgent = Profile::write_batched().with_urgency(Urgency::Critical);
    assert!(rings(
        Submission::new(urgent, "row").keyed(9).sharing_at_most(3)
    ));
    assert!(rings(row().sharing_at_most(2)));
    assert!(rings(row().carrying_at_most(8)));
    // And less urgent work boards it as it stands.
    let later = Profile::write_batched().with_urgency(Urgency::Deferred);
    assert!(!rings(
        Submission::new(later, "row").keyed(9).sharing_at_most(3)
    ));
}

/// A batch capped by weight does not board by its word, which has no room to say how much
/// it still carries: whoever comes for it rings, and the scheduler seats it at once.
#[test]
fn a_batch_capped_by_weight_boards_through_the_scheduler() {
    let (pool, mut scheduler) = holding();
    let _first = pool.submit(row().carrying_at_most(2)).unwrap();
    assert!(pass(&mut scheduler, Instant::now()).is_empty(), "held");
    assert!(scheduler.park());
    assert!(!pool.shared().flights.look(9).boards());
    let _second = pool.submit(row()).unwrap();
    assert!(scheduler.rung());
    let departures = pass(&mut scheduler, Instant::now());
    assert_eq!(departures.len(), 1, "full, by weight");
    assert_eq!(pool.members(&departures[0]).count(), 2);
}
